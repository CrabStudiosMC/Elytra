package backup

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"emperror.dev/errors"

	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

const (
	DefaultTimeout = 30 * time.Minute
	TempPrefix     = "elytra-rustic-"
	SecureFileMode = 0600
	SecureDirMode  = 0700
)

// Config represents a complete rustic backup configuration
type Config struct {
	BackupUUID     string
	ServerUUID     string
	Password       string
	BackupType     string            // "local" or "s3"
	S3Config       *S3Config         `json:"s3_config,omitempty"`
	LocalPath      string            `json:"local_path,omitempty"`
	IgnorePatterns string            `json:"ignore_patterns,omitempty"`
	Tags           map[string]string `json:"tags,omitempty"`
}

// S3Config holds S3-specific configuration
type S3Config struct {
	Bucket          string `json:"bucket"`
	Region          string `json:"region"`
	Endpoint        string `json:"endpoint,omitempty"`
	ReadEndpoint    string `json:"read_endpoint,omitempty"`
	AccessKeyID     string `json:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key"`
	SessionToken    string `json:"session_token,omitempty"`
	ForcePathStyle  bool   `json:"force_path_style"`
	DisableSSL      bool   `json:"disable_ssl,omitempty"`
	CACertPath      string `json:"ca_cert_path,omitempty"`
}

// Repository defines the interface for rustic repository operations
type Repository interface {
	// Repository lifecycle
	Initialize(ctx context.Context) error
	Exists(ctx context.Context) (bool, error)
	Info(ctx context.Context) (*RepositoryInfo, error)

	// Snapshot operations
	CreateSnapshot(ctx context.Context, path string, tags map[string]string, ignoreFile string) (*Snapshot, error)
	GetSnapshot(ctx context.Context, id string) (*Snapshot, error)
	ListSnapshots(ctx context.Context, filter map[string]string) ([]*Snapshot, error)
	DeleteSnapshot(ctx context.Context, id string) error
	// DeleteSnapshots forgets multiple snapshots in a single Rustic invocation
	// (one `forget` per repository) instead of one call per ID.
	// Every supplied identifier must resolve uniquely before deletion begins.
	DeleteSnapshots(ctx context.Context, ids []string) error

	// Data operations
	RestoreSnapshot(ctx context.Context, snapshotID string, targetPath string, sourcePath string) error
	GetRepositorySize(ctx context.Context) (int64, error)
	GetSnapshotSizes(ctx context.Context) (map[string]int64, error)

	// Maintenance
	Destroy(ctx context.Context) error
	Check(ctx context.Context, opts CheckOptions) (*CheckResult, error)
	Prune(ctx context.Context) error

	// Cleanup
	Close() error
}

// RepositoryInfo contains repository metadata
type RepositoryInfo struct {
	TotalSize     int64     `json:"total_size"`
	SnapshotCount int       `json:"snapshot_count"`
	LastUpdate    time.Time `json:"last_update"`
}

// RusticBackup implements BackupInterface using rustic
type RusticBackup struct {
	Backup
	config     Config
	repository Repository
	snapshot   *Snapshot
}

// NewRusticBackup creates a new rustic backup with the given configuration
func NewRusticBackup(client remote.Client, cfg Config) (*RusticBackup, error) {
	if err := validateConfig(cfg); err != nil {
		return nil, errors.Wrap(err, "invalid configuration")
	}

	var repo Repository
	var err error

	switch cfg.BackupType {
	case "local":
		repo, err = NewLocalRepository(cfg)
	case "s3":
		repo, err = NewS3Repository(cfg)
	default:
		return nil, errors.Errorf("unsupported backup type: %s", cfg.BackupType)
	}

	if err != nil {
		return nil, errors.Wrap(err, "failed to create repository")
	}

	backup := &RusticBackup{
		Backup: Backup{
			client:  client,
			Uuid:    cfg.BackupUUID,
			Ignore:  cfg.IgnorePatterns,
			adapter: AdapterType("rustic_" + cfg.BackupType),
		},
		config:     cfg,
		repository: repo,
	}

	runtime.SetFinalizer(backup, (*RusticBackup).finalize)

	return backup, nil
}

// GetRepository returns the underlying repository for this backup
func (b *RusticBackup) GetRepository() Repository {
	return b.repository
}

// LocateRusticBackup finds an existing backup by snapshot ID
func LocateRusticBackup(client remote.Client, cfg Config, snapshotID string) (*RusticBackup, error) {
	backup, err := NewRusticBackup(client, cfg)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	snapshot, err := backup.repository.GetSnapshot(ctx, snapshotID)
	if err != nil {
		backup.Close()
		return nil, errors.Wrap(err, "snapshot not found")
	}

	backup.snapshot = snapshot
	return backup, nil
}

// WithLogContext attaches additional context to the log output for this backup
func (r *RusticBackup) WithLogContext(ctx map[string]interface{}) {
	r.logContext = ctx
}

// Generate creates a new backup
// NOTE: The caller is responsible for calling Close() after using the backup and repository
func (r *RusticBackup) Generate(ctx context.Context, fsys *filesystem.Filesystem, ignore string) (*ArchiveDetails, error) {
	if err := validatePath(fsys.Path()); err != nil {
		return nil, errors.Wrap(err, "invalid filesystem path")
	}

	if err := r.repository.Initialize(ctx); err != nil {
		return nil, errors.Wrap(err, "failed to initialize repository")
	}

	ignoreFile, err := createIgnoreFile(ignore)
	if err != nil {
		return nil, errors.Wrap(err, "failed to create ignore file")
	}
	if ignoreFile != "" {
		defer os.Remove(ignoreFile)
	}

	tags := map[string]string{
		"backup_uuid": r.config.BackupUUID,
		"server_uuid": r.config.ServerUUID,
		"type":        "server_backup",
	}
	maps.Copy(tags, r.config.Tags)

	snapshot, err := r.repository.CreateSnapshot(ctx, fsys.Path(), tags, ignoreFile)
	if err != nil {
		return nil, errors.Wrap(err, "failed to create snapshot")
	}

	r.snapshot = snapshot
	r.log().WithField("snapshot_id", snapshot.ID).Info("backup created successfully")

	return r.Details(ctx, nil)
}

// Remove deletes a backup
func (r *RusticBackup) Remove() error {
	ctx, cancel := context.WithTimeout(context.Background(), DefaultTimeout)
	defer cancel()
	return r.RemoveContext(ctx)
}

// RemoveContext deletes the selected snapshot using the caller's cancellation
// and deadline. Jobs use this instead of the legacy background-context method.
func (r *RusticBackup) RemoveContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.snapshot == nil {
		// Failed backup with no snapshot - nothing to delete in rustic
		r.log().Info("no snapshot to remove (failed backup)")
		return nil
	}
	if r.repository == nil {
		return errors.New("backup repository is closed")
	}

	err := r.repository.DeleteSnapshot(ctx, r.snapshot.ID)
	if err != nil {
		// If the stored ID is a backup UUID rather than a rustic snapshot ID,
		// the repository will have rejected it at the format check.
		if len(r.snapshot.ID) == 36 && strings.Count(r.snapshot.ID, "-") == 4 {
			r.log().WithField("backup_uuid", r.snapshot.ID).Warn("attempting deletion with backup UUID instead of snapshot ID")
			return errors.Wrap(err, "deletion failed - backup UUID used instead of snapshot ID")
		}
		return errors.Wrap(err, "failed to delete snapshot")
	}

	r.log().WithField("snapshot_id", r.snapshot.ID).Info("snapshot deleted successfully")
	return nil
}

// Size returns the backup size
func (r *RusticBackup) Size() (int64, error) {
	if r.snapshot == nil {
		return 0, errors.New("no snapshot available")
	}

	if r.snapshot.Size > 0 {
		return r.snapshot.Size, nil
	}

	return 1024, nil // Minimum size for empty snapshots
}

// Checksum returns a checksum for the backup
func (r *RusticBackup) Checksum() ([]byte, error) {
	if r.snapshot == nil {
		return nil, errors.New("no snapshot available")
	}

	h := sha1.New()
	h.Write([]byte(r.snapshot.ID))
	return h.Sum(nil), nil
}

// Details returns backup details
func (r *RusticBackup) Details(ctx context.Context, parts []remote.BackupPart) (*ArchiveDetails, error) {
	checksum, err := r.Checksum()
	if err != nil {
		return nil, err
	}

	size, err := r.Size()
	if err != nil {
		return nil, err
	}

	return &ArchiveDetails{
		Checksum:     hex.EncodeToString(checksum),
		ChecksumType: "sha1",
		Size:         size,
		Parts:        parts,
		SnapshotId:   r.snapshot.ID,
	}, nil
}

// Path returns a placeholder path for rustic backups
func (r *RusticBackup) Path() string {
	if r.snapshot == nil {
		return fmt.Sprintf("rustic-backup-%s", r.config.BackupUUID)
	}
	return fmt.Sprintf("rustic-snapshot-%s", r.snapshot.ID)
}

// Close cleans up resources
func (r *RusticBackup) Close() error {
	var err error
	if r.repository != nil {
		err = r.repository.Close()
		r.repository = nil
	}
	runtime.SetFinalizer(r, nil)
	return err
}

// finalize is called by the runtime finalizer
func (r *RusticBackup) finalize() {
	if r.repository != nil {
		r.log().Warn("finalizer cleaning up rustic backup - Close() was not called")
		r.repository.Close()
	}
}

// Only creation requires a backup UUID. Deletion and restore use snapshot IDs.
func validateConfig(cfg Config) error {
	if cfg.Password == "" {
		return errors.New("repository password is required")
	}

	switch cfg.BackupType {
	case "local":
		if cfg.LocalPath == "" {
			return errors.New("local path is required for local backups")
		}
	case "s3":
		if cfg.S3Config == nil {
			return errors.New("S3 configuration is required for S3 backups")
		}
		if cfg.S3Config.Bucket == "" {
			return errors.New("S3 bucket is required")
		}
		if cfg.S3Config.AccessKeyID == "" || cfg.S3Config.SecretAccessKey == "" {
			return errors.New("S3 credentials are required")
		}
		if cfg.ServerUUID == "" {
			return errors.New("server UUID is required for S3 backups")
		}
	default:
		return errors.Errorf("unsupported backup type: %s", cfg.BackupType)
	}

	return nil
}

// validatePath validates filesystem paths for security
func validatePath(path string) error {
	if path == "" {
		return errors.New("path cannot be empty")
	}

	if strings.Contains(path, "..") {
		return errors.New("path contains directory traversal")
	}

	if !filepath.IsAbs(path) {
		return errors.New("path must be absolute")
	}

	if _, err := os.Stat(path); err != nil {
		return errors.Wrap(err, "path not accessible")
	}

	return nil
}

// createIgnoreFile creates a temporary ignore file
func createIgnoreFile(ignore string) (string, error) {
	if ignore == "" {
		return "", nil // No ignore patterns
	}

	tempFile, err := os.CreateTemp("", TempPrefix+"ignore-")
	if err != nil {
		return "", err
	}
	defer tempFile.Close()

	if err := os.Chmod(tempFile.Name(), SecureFileMode); err != nil {
		os.Remove(tempFile.Name())
		return "", err
	}

	if _, err := tempFile.WriteString(ignore); err != nil {
		os.Remove(tempFile.Name())
		return "", err
	}

	return tempFile.Name(), nil
}
