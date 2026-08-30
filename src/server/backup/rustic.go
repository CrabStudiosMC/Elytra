package backup

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/google/uuid"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/rustic"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

// Constants for rustic operations
const (
	DefaultTimeout        = 30 * time.Minute
	SnapshotIDPattern     = `^[a-f0-9]{8}([a-f0-9]{56})?$`
	SnapshotSavedPattern  = `snapshot\s+([a-f0-9]{8,64})\s+successfully\s+saved`
	TempPrefix            = "elytra-rustic-"
	SecureFileMode        = 0600
	SecureDirMode         = 0700
	rusticDumpStderrLimit = 16 * 1024

	downloadEntrySpaceAllowance int64 = 4096
	minimumDownloadRestoreSpace int64 = 1024 * 1024
)

// ErrSnapshotNotFound is returned only when the repository was reached
// successfully and the requested snapshot does not exist. Callers must not
// infer this state from a rustic process exit code: authentication, network,
// and repository-corruption failures use the same generic non-zero statuses.
var ErrSnapshotNotFound = errors.New("snapshot not found")

// ErrSnapshotIdentifierAmbiguous means a short hash or historical backup UUID
// identifies more than one snapshot. Destructive and restore operations must
// fail closed rather than choosing one repository object arbitrarily.
var ErrSnapshotIdentifierAmbiguous = errors.New("snapshot identifier is ambiguous")

// ErrInvalidSnapshotIdentifier means the caller supplied neither a full
// Rustic hash, an eight-character hash prefix, nor a canonical backup UUID.
var ErrInvalidSnapshotIdentifier = errors.New("invalid snapshot identifier")

var (
	snapshotIDRegex    = regexp.MustCompile(SnapshotIDPattern)
	snapshotSavedRegex = regexp.MustCompile(SnapshotSavedPattern)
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
	AccessKeyID     string `json:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key"`
	SessionToken    string `json:"session_token,omitempty"`
	ForcePathStyle  bool   `json:"force_path_style"`
	DisableSSL      bool   `json:"disable_ssl,omitempty"`
	CACertPath      string `json:"ca_cert_path,omitempty"`
}

// Snapshot represents a backup snapshot
type Snapshot struct {
	ID                   string            `json:"id"`
	BackupUUID           string            `json:"backup_uuid"`
	Size                 int64             `json:"size"`
	CreatedAt            time.Time         `json:"created_at"`
	Tags                 map[string]string `json:"tags"`
	Paths                []string          `json:"paths"`
	RestoreBytes         int64             `json:"-"`
	RestoreEntries       int64             `json:"-"`
	RestoreMetadataKnown bool              `json:"-"`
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

// CheckOptions controls the depth of an integrity check.
// ReadDataSubsetPercent: 0 = index-only (fast), 5 = read 5% of packs, 100 = read everything.
type CheckOptions struct {
	ReadDataSubsetPercent int
}

// CheckResult is the outcome of a Check run.
type CheckResult struct {
	OK        bool
	Mode      string // "index" | "subset-5" | "full" etc.
	Error     string // sanitized error description when OK is false
	CheckedAt time.Time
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

// rusticArchiveStreamer is implemented by rustic repositories that can dump a
// snapshot directly to a tar.gz stream. It deliberately remains separate from
// Repository: maintenance-only repository users do not need to implement a
// download operation, while RusticBackup can still require it at runtime.
type rusticArchiveStreamer interface {
	streamSnapshotTarGz(context.Context, string, io.Writer) error
}

// SnapshotInfo represents detailed snapshot metadata from rustic JSON output
type SnapshotInfo struct {
	ID             string    `json:"id"`
	Time           time.Time `json:"time"`
	ProgramVersion string    `json:"program_version"`
	Tree           string    `json:"tree"`
	Paths          []string  `json:"paths"`
	Hostname       string    `json:"hostname"`
	Username       string    `json:"username"`
	UID            int       `json:"uid"`
	GID            int       `json:"gid"`
	Tags           []string  `json:"tags,omitempty"`
	Summary        *struct {
		DataAdded           int64 `json:"data_added"`
		DataAddedPacked     int64 `json:"data_added_packed"`
		TotalBytesProcessed int64 `json:"total_bytes_processed"`
		TotalFilesProcessed int64 `json:"total_files_processed"`
		TotalDirsProcessed  int64 `json:"total_dirs_processed"`
	} `json:"summary,omitempty"`
}

// === FACTORY FUNCTIONS ===

// NewRusticBackup creates a new rustic backup with the given configuration
func NewRusticBackup(client remote.Client, cfg Config) (*RusticBackup, error) {
	if err := validateConfig(cfg); err != nil {
		return nil, errors.Wrap(err, "invalid configuration")
	}

	// Create repository based on backup type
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
			adapter: AdapterType(fmt.Sprintf("rustic_%s", cfg.BackupType)),
		},
		config:     cfg,
		repository: repo,
	}

	// Set finalizer for cleanup
	runtime.SetFinalizer(backup, (*RusticBackup).finalize)

	return backup, nil
}

// GetRepository returns the underlying repository for this backup
func (b *RusticBackup) GetRepository() Repository {
	return b.repository
}

// ValidateSnapshotForRestore verifies that the repository lookup resolved the
// requested snapshot and, when present, that its identity tags belong to this
// server and Panel backup record.
func (b *RusticBackup) ValidateSnapshotForRestore(serverUUID, backupUUID, requestedSnapshotID string) error {
	if b.snapshot == nil {
		return errors.New("no snapshot to restore")
	}
	if !snapshotMatchesIdentifier(b.snapshot, requestedSnapshotID) {
		return errors.New("repository returned a different snapshot than requested")
	}
	if taggedServer := b.snapshot.Tags["server_uuid"]; taggedServer != "" && taggedServer != serverUUID {
		return errors.New("snapshot belongs to a different server")
	}
	if b.snapshot.BackupUUID != "" && backupUUID != "" && b.snapshot.BackupUUID != backupUUID {
		return errors.New("snapshot belongs to a different backup")
	}
	if len(b.snapshot.Paths) != 1 || !filepath.IsAbs(b.snapshot.Paths[0]) {
		return errors.New("snapshot does not contain exactly one absolute source path")
	}
	return nil
}

// LocateRusticBackup finds an existing backup by snapshot ID
func LocateRusticBackup(client remote.Client, cfg Config, snapshotID string) (*RusticBackup, error) {
	backup, err := NewRusticBackup(client, cfg)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Get the snapshot
	snapshot, err := backup.repository.GetSnapshot(ctx, snapshotID)
	if err != nil {
		backup.Close()
		return nil, errors.Wrap(err, "snapshot not found")
	}

	backup.snapshot = snapshot
	return backup, nil
}

// === BACKUP INTERFACE IMPLEMENTATION ===

// WithLogContext attaches additional context to the log output for this backup
func (r *RusticBackup) WithLogContext(ctx map[string]interface{}) {
	r.logContext = ctx
}

// Generate creates a new backup
// NOTE: The caller is responsible for calling Close() after using the backup and repository
func (r *RusticBackup) Generate(ctx context.Context, fsys *filesystem.Filesystem, ignore string) (*ArchiveDetails, error) {
	// Validate filesystem path
	if err := validatePath(fsys.Path()); err != nil {
		return nil, errors.Wrap(err, "invalid filesystem path")
	}

	// Initialize repository
	if err := r.repository.Initialize(ctx); err != nil {
		return nil, errors.Wrap(err, "failed to initialize repository")
	}

	// Create ignore file
	ignoreFile, err := createIgnoreFile(ignore)
	if err != nil {
		return nil, errors.Wrap(err, "failed to create ignore file")
	}
	defer os.Remove(ignoreFile)

	// Prepare tags
	tags := map[string]string{
		"backup_uuid": r.config.BackupUUID,
		"server_uuid": r.config.ServerUUID,
		"type":        "server_backup",
	}

	// Add custom tags
	for k, v := range r.config.Tags {
		tags[k] = v
	}

	// Create snapshot
	snapshot, err := r.repository.CreateSnapshot(ctx, fsys.Path(), tags, ignoreFile)
	if err != nil {
		return nil, errors.Wrap(err, "failed to create snapshot")
	}

	r.snapshot = snapshot
	r.log().WithField("snapshot_id", snapshot.ID).Info("backup created successfully")

	// Return details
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

	snapshotID := ""
	if r.snapshot != nil {
		snapshotID = r.snapshot.ID
	}

	return &ArchiveDetails{
		Checksum:     hex.EncodeToString(checksum),
		ChecksumType: "sha1",
		Size:         size,
		Parts:        parts,
		SnapshotId:   snapshotID,
	}, nil
}

// Path returns a placeholder path for rustic backups
func (r *RusticBackup) Path() string {
	if r.snapshot == nil {
		return fmt.Sprintf("rustic-backup-%s", r.config.BackupUUID)
	}
	return fmt.Sprintf("rustic-snapshot-%s", r.snapshot.ID)
}

// Restore restores files from backup
func (r *RusticBackup) Restore(ctx context.Context, reader io.Reader, callback RestoreCallback) error {
	defer r.Close()

	if r.snapshot == nil {
		return errors.New("no snapshot to restore")
	}

	// Create temp directory for restoration
	tempDir, err := os.MkdirTemp("", TempPrefix+"restore-")
	if err != nil {
		return errors.Wrap(err, "failed to create temp directory")
	}
	defer os.RemoveAll(tempDir)

	// Get original backup path (first path in snapshot)
	if len(r.snapshot.Paths) == 0 {
		return errors.New("no paths found in snapshot")
	}
	originalPath := r.snapshot.Paths[0]

	// Restore snapshot
	err = r.repository.RestoreSnapshot(ctx, r.snapshot.ID, tempDir, originalPath)
	if err != nil {
		return errors.Wrap(err, "failed to restore snapshot")
	}

	// Walk restored files and call callback
	return filepath.Walk(tempDir, func(path string, info fs.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}

		relPath, err := filepath.Rel(tempDir, path)
		if err != nil {
			return err
		}

		if strings.Contains(relPath, "..") {
			return nil // Skip unsafe paths
		}

		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer file.Close()

		return callback(relPath, info, file)
	})
}

// RestoreToDirectory restores the selected snapshot directly into a caller-
// provided clean staging directory. Unlike Restore, this method does not walk
// the output and open entries for callback-based writes into the live tree.
func (r *RusticBackup) RestoreToDirectory(ctx context.Context, target string, budget *filesystem.RestoreBudget) error {
	if ctx == nil {
		return errors.New("restore context is required")
	}
	if r.snapshot == nil {
		return errors.New("no snapshot to restore")
	}
	if r.repository == nil {
		return errors.New("backup repository is closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	target = filepath.Clean(target)
	if !filepath.IsAbs(target) {
		return errors.New("restore target must be absolute")
	}
	st, err := os.Lstat(target)
	if err != nil {
		return errors.Wrap(err, "failed to inspect restore target")
	}
	if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
		return errors.New("restore target must be a real directory")
	}
	entries, err := os.ReadDir(target)
	if err != nil {
		return errors.Wrap(err, "failed to inspect restore target")
	}
	if len(entries) != 0 {
		return errors.New("restore target must be empty")
	}
	if len(r.snapshot.Paths) != 1 || !filepath.IsAbs(r.snapshot.Paths[0]) {
		return errors.New("snapshot does not contain exactly one absolute source path")
	}
	if budget == nil {
		return errors.New("restore budget is required")
	}

	dumpTarget, err := rusticDumpTarget(r.snapshot.ID, r.snapshot.Paths[0])
	if err != nil {
		return err
	}
	streamer, ok := r.repository.(rusticArchiveStreamer)
	if !ok {
		return errors.New("backup repository does not support safe restore streaming")
	}

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	reader, writer := io.Pipe()
	producerDone := make(chan error, 1)
	go func() {
		streamErr := streamer.streamSnapshotTarGz(streamCtx, dumpTarget, writer)
		_ = writer.CloseWithError(streamErr)
		producerDone <- streamErr
	}()

	extractErr := filesystem.ExtractRestoreTarGz(streamCtx, target, reader, budget)
	if extractErr != nil {
		// Closing the pipe makes streamRusticCommand's io.Copy fail, which kills
		// and then reaps rustic. Canceling also covers producers blocked outside
		// a pipe write. Always wait before returning so no subprocess/goroutine is
		// left reconstructing the rejected snapshot in the background.
		_ = reader.CloseWithError(extractErr)
		cancel()
		<-producerDone
		return errors.Wrap(extractErr, "failed to safely extract snapshot")
	}
	_ = reader.Close()
	if streamErr := <-producerDone; streamErr != nil {
		return errors.Wrap(streamErr, "failed to stream snapshot")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := filesystem.ValidateRestoreTree(target); err != nil {
		return errors.Wrap(err, "restored snapshot contains unsafe entries")
	}
	return nil
}

// CanDownload returns true if this backup can be downloaded as a tar.gz
func (r *RusticBackup) CanDownload() bool {
	return r.snapshot != nil && r.snapshot.ID != ""
}

// DownloadTarGz restores the snapshot to a private temporary directory before
// writing a tar.gz archive to the client. This intentionally uses Rustic's
// restore command instead of its dump stream: restore has proven to be the more
// reliable compatibility path for repositories created by older Rustic builds.
// The temporary restore is removed on every return path.
func (r *RusticBackup) DownloadTarGz(ctx context.Context, writer io.Writer) error {
	if !r.CanDownload() {
		return errors.New("backup cannot be downloaded")
	}
	if ctx == nil {
		return errors.New("download context is required")
	}
	if writer == nil {
		return errors.New("download writer is required")
	}
	if r.repository == nil {
		return errors.New("backup repository is closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(r.snapshot.Paths) != 1 {
		return errors.New("snapshot does not contain exactly one source path")
	}

	// Apply the same strict metadata validation used by the streaming restore
	// path before creating anything or invoking Rustic.
	if _, err := rusticDumpTarget(r.snapshot.ID, r.snapshot.Paths[0]); err != nil {
		return err
	}

	tempBase := config.Get().System.TmpDirectory
	if tempBase == "" {
		tempBase = os.TempDir()
	}
	if err := os.MkdirAll(tempBase, SecureDirMode); err != nil {
		return errors.Wrap(err, "failed to create backup download staging directory")
	}
	restoreBytes, restoreEntries, err := downloadRestoreReservation(r.snapshot)
	if err != nil {
		return err
	}
	releaseReservation, err := filesystem.ReserveRestoreSpace(tempBase, restoreBytes, restoreEntries)
	if err != nil {
		return errors.Wrap(err, "cannot stage backup download")
	}
	tempDir, err := os.MkdirTemp(tempBase, TempPrefix+"download-")
	if err != nil {
		releaseReservation()
		return errors.Wrap(err, "failed to create temporary backup restore directory")
	}
	defer func() {
		if cleanupErr := os.RemoveAll(tempDir); cleanupErr != nil {
			r.log().WithError(cleanupErr).Warn("failed to remove temporary backup download restore")
		}
		releaseReservation()
	}()

	if err := r.repository.RestoreSnapshot(ctx, r.snapshot.ID, tempDir, r.snapshot.Paths[0]); err != nil {
		return errors.Wrap(err, "failed to restore snapshot for download")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return createTarGzArchive(ctx, tempDir, writer)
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

// === UTILITY FUNCTIONS ===

// downloadRestoreReservation converts Rustic's logical snapshot summary into
// a conservative host-space reservation. File payload bytes alone are not
// sufficient because directories and small files each consume filesystem
// metadata and at least one allocation unit.
func downloadRestoreReservation(snapshot *Snapshot) (int64, uint64, error) {
	if snapshot == nil || !snapshot.RestoreMetadataKnown {
		return 0, 0, errors.New("snapshot does not include restore-size metadata required for a safe download")
	}
	if snapshot.RestoreBytes < 0 || snapshot.RestoreEntries < 0 {
		return 0, 0, errors.New("snapshot contains invalid restore-size metadata")
	}
	if snapshot.RestoreEntries == math.MaxInt64 {
		return 0, 0, errors.New("snapshot restore entry count is too large")
	}
	entries := snapshot.RestoreEntries + 1 // Include the staging root itself.
	if entries > math.MaxInt64/downloadEntrySpaceAllowance {
		return 0, 0, errors.New("snapshot restore metadata overflows host-space accounting")
	}
	metadataBytes := entries * downloadEntrySpaceAllowance
	if snapshot.RestoreBytes > math.MaxInt64-metadataBytes {
		return 0, 0, errors.New("snapshot restore size overflows host-space accounting")
	}
	requiredBytes := snapshot.RestoreBytes + metadataBytes
	if requiredBytes < minimumDownloadRestoreSpace {
		requiredBytes = minimumDownloadRestoreSpace
	}
	return requiredBytes, uint64(entries), nil
}

// createTarGzArchive writes sourceDir as a gzip-compressed tar archive without
// materializing a second archive file. sourceDir itself is omitted so archive
// entries are rooted at the restored server filesystem.
func createTarGzArchive(ctx context.Context, sourceDir string, writer io.Writer) error {
	if ctx == nil {
		return errors.New("archive context is required")
	}
	if writer == nil {
		return errors.New("archive writer is required")
	}
	root, err := filepath.Abs(sourceDir)
	if err != nil {
		return errors.Wrap(err, "failed to resolve backup restore directory")
	}
	rootInfo, err := os.Lstat(root)
	if err != nil {
		return errors.Wrap(err, "failed to inspect backup restore directory")
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return errors.New("backup restore source must be a real directory")
	}

	gzipWriter := gzip.NewWriter(writer)
	tarWriter := tar.NewWriter(gzipWriter)
	copyBuffer := make([]byte, 128*1024)
	walkErr := filepath.Walk(root, func(path string, info fs.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		relativePath, err := filepath.Rel(root, path)
		if err != nil {
			return errors.Wrap(err, "failed to resolve backup archive path")
		}
		if relativePath == "." {
			return nil
		}
		if relativePath == ".." || filepath.IsAbs(relativePath) || strings.HasPrefix(relativePath, ".."+string(filepath.Separator)) {
			return errors.New("backup archive path escapes restore directory")
		}

		var linkTarget string
		if info.Mode()&os.ModeSymlink != 0 {
			linkTarget, err = os.Readlink(path)
			if err != nil {
				return errors.Wrap(err, "failed to read backup archive symlink")
			}
		} else if !info.IsDir() && !info.Mode().IsRegular() {
			return errors.Errorf("unsupported file type in backup archive: %s", filepath.ToSlash(relativePath))
		}

		header, err := tar.FileInfoHeader(info, linkTarget)
		if err != nil {
			return errors.Wrap(err, "failed to create backup archive header")
		}
		header.Name = filepath.ToSlash(relativePath)
		if info.IsDir() {
			header.Name += "/"
		}
		if err := tarWriter.WriteHeader(header); err != nil {
			return errors.Wrap(err, "failed to write backup archive header")
		}
		if !info.Mode().IsRegular() {
			return nil
		}

		file, err := os.Open(path)
		if err != nil {
			return errors.Wrap(err, "failed to open restored backup file")
		}
		copyErr := copyArchiveFile(ctx, tarWriter, file, copyBuffer)
		closeErr := file.Close()
		if copyErr != nil {
			return errors.Wrap(copyErr, "failed to write restored backup file")
		}
		if closeErr != nil {
			return errors.Wrap(closeErr, "failed to close restored backup file")
		}
		return nil
	})
	if walkErr != nil {
		_ = tarWriter.Close()
		_ = gzipWriter.Close()
		return walkErr
	}
	if err := tarWriter.Close(); err != nil {
		_ = gzipWriter.Close()
		return errors.Wrap(err, "failed to finalize backup tar archive")
	}
	if err := gzipWriter.Close(); err != nil {
		return errors.Wrap(err, "failed to finalize compressed backup archive")
	}
	return nil
}

func copyArchiveFile(ctx context.Context, writer io.Writer, reader io.Reader, buffer []byte) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		read, readErr := reader.Read(buffer)
		if read > 0 {
			written, writeErr := writer.Write(buffer[:read])
			if writeErr != nil {
				return writeErr
			}
			if written != read {
				return io.ErrShortWrite
			}
		}
		if readErr == io.EOF {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

// buildCheckArgs returns the rustic argv and a short mode label for the given options.
func buildCheckArgs(opts CheckOptions) ([]string, string) {
	args := []string{"check"}
	pct := opts.ReadDataSubsetPercent
	switch {
	case pct <= 0:
		return args, "index"
	case pct >= 100:
		args = append(args, "--read-data")
		return args, "full"
	default:
		// rustic v0.10+ requires --read-data when narrowing with --read-data-subset.
		args = append(args, "--read-data", "--read-data-subset", fmt.Sprintf("%d%%", pct))
		return args, fmt.Sprintf("subset-%d", pct)
	}
}

// runCheckCommand executes a rustic check command and returns a CheckResult.
// Failure modes are surfaced via CheckResult.OK=false rather than a Go error so
// the caller can persist the result regardless of outcome.
func runCheckCommand(cmd *exec.Cmd, mode string, logger *log.Entry) *CheckResult {
	started := time.Now()
	output, err := cmd.CombinedOutput()
	if err == nil {
		return &CheckResult{OK: true, Mode: mode, CheckedAt: started}
	}
	msg := summarizeCheckFailure(string(output), err)
	logger.WithFields(log.Fields{"mode": mode, "summary": msg}).Error("rustic check failed")
	return &CheckResult{OK: false, Mode: mode, Error: msg, CheckedAt: started}
}

// summarizeCheckFailure produces a short, non-secret-bearing description of why
// rustic check failed. Falls back to the exit error if no signature matches.
func summarizeCheckFailure(output string, runErr error) string {
	switch {
	case strings.Contains(output, "MAC check failed"), strings.Contains(output, "Data decryption failed"):
		return "decryption failed (wrong password or rustic version drift)"
	case strings.Contains(output, "pack") && strings.Contains(output, "not found"):
		return "missing pack file referenced by index"
	case strings.Contains(output, "incompatible with current rustic version"):
		return "repository format incompatible with current rustic binary"
	case strings.Contains(output, "no repository") || strings.Contains(output, "No repository config file found"):
		return "repository does not exist or is unreachable"
	default:
		return fmt.Sprintf("rustic check exit error: %s", runErr.Error())
	}
}

// validateConfig validates the backup configuration
func validateConfig(cfg Config) error {
	// BackupUUID is only required for backup creation, not for deletion/restore operations
	// For deletion/restore, we use snapshot ID instead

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

// isValidSnapshotID validates snapshot ID format
func isValidSnapshotID(id string) bool {
	// Historical Panel rows can hold the backup UUID in snapshot_id. Only its
	// lowercase hyphenated canonical form is accepted so alternate UUID parser
	// representations cannot cross the repository lookup boundary.
	if len(id) == 36 {
		parsed, err := uuid.Parse(id)
		return err == nil && parsed.String() == id
	}
	// Standard Rustic snapshot identifiers are either a full hash or its
	// conventional eight-character prefix.
	return snapshotIDRegex.MatchString(id)
}

// extractSnapshotID extracts snapshot ID from rustic output
func extractSnapshotID(output string) string {
	matches := snapshotSavedRegex.FindStringSubmatch(output)
	if len(matches) >= 2 {
		return matches[1]
	}
	return ""
}

// parseTags converts rustic tag slice to map
func parseTags(tags []string) map[string]string {
	result := make(map[string]string)
	for _, tag := range tags {
		if parts := strings.SplitN(tag, ":", 2); len(parts) == 2 {
			result[parts[0]] = parts[1]
		} else {
			result[tag] = ""
		}
	}
	return result
}

// formatTags converts tag map to rustic tag slice
func formatTags(tags map[string]string) []string {
	result := make([]string, 0, len(tags))
	for k, v := range tags {
		if v == "" {
			result = append(result, k)
		} else {
			result = append(result, fmt.Sprintf("%s:%s", k, v))
		}
	}
	sort.Strings(result)
	return result
}

// appendSnapshotTagFilter adds one comma-separated tag group. rustic treats
// repeated --filter-tags flags as alternatives (OR), while tags within one
// comma-separated group must all match (AND). Backup reconciliation relies on
// the latter: a matching server_uuid or type must never make a snapshot with a
// different backup_uuid look like the requested Panel backup.
func appendSnapshotTagFilter(args []string, filter map[string]string) []string {
	tags := formatTags(filter)
	if len(tags) == 0 {
		return args
	}
	return append(args, "--filter-tags", strings.Join(tags, ","))
}

// getRusticBinary returns the path to the rustic binary
func getRusticBinary() (string, error) {
	// Try system PATH first
	if path, err := rustic.GetBinaryPath(); err == nil {
		return path, nil
	}

	// Fall back to configured path
	cfg := config.Get().System.Backups.Rustic
	if cfg.BinaryPath != "" {
		return cfg.BinaryPath, nil
	}

	return "", errors.New("rustic binary not found")
}

// getCacheDir returns the cache directory for rustic
func getCacheDir() string {
	cfg := config.Get().System.Backups.Rustic
	if cfg.Local.RepositoryPath != "" {
		repoBasePath := filepath.Dir(cfg.Local.RepositoryPath)
		return filepath.Join(repoBasePath, "rustic-cache")
	}
	// Always use a dedicated rustic-cache directory for S3 backups
	return "/var/lib/elytra/rustic-cache"
}

// rusticDumpTarget validates repository metadata before it is included in a
// rustic snapshot:path argument. exec.Cmd does not invoke a shell, but strict
// validation prevents malformed or cross-snapshot metadata from changing what
// the user downloads.
func rusticDumpTarget(snapshotID, sourcePath string) (string, error) {
	if !snapshotIDRegex.MatchString(snapshotID) {
		return "", errors.New("a valid rustic snapshot ID is required for download")
	}
	if sourcePath == "" || strings.IndexByte(sourcePath, 0) >= 0 {
		return "", errors.New("snapshot source path is invalid")
	}
	if !filepath.IsAbs(sourcePath) {
		return "", errors.New("snapshot source path must be absolute")
	}
	for _, component := range strings.Split(filepath.ToSlash(sourcePath), "/") {
		if component == ".." {
			return "", errors.New("snapshot source path contains parent traversal")
		}
	}

	return fmt.Sprintf("%s:%s", snapshotID, filepath.Clean(sourcePath)), nil
}

func rusticDumpArgs(target string) []string {
	return []string{"--no-progress", "dump", "--archive", "targz", target}
}

// boundedStderr captures enough rustic stderr for classification while making
// it impossible for a noisy or malicious subprocess to consume unbounded RAM.
// Its contents are never returned verbatim because rustic diagnostics may
// include repository endpoints or credentials.
type boundedStderr struct {
	data      []byte
	truncated bool
}

func (b *boundedStderr) Write(p []byte) (int, error) {
	written := len(p)
	remaining := rusticDumpStderrLimit - len(b.data)
	if remaining > 0 {
		if len(p) > remaining {
			p = p[:remaining]
		}
		b.data = append(b.data, p...)
	}
	if written > remaining {
		b.truncated = true
	}
	return written, nil
}

func summarizeRusticDumpFailure(stderr string) string {
	lower := strings.ToLower(stderr)
	switch {
	case strings.Contains(lower, "mac check failed"), strings.Contains(lower, "data decryption failed"), strings.Contains(lower, "no suitable key found"):
		return "rustic archive stream failed because repository decryption failed"
	case strings.Contains(lower, "snapshot") && strings.Contains(lower, "not found"):
		return "rustic archive stream failed because the snapshot was not found"
	case strings.Contains(lower, "no repository config file found"):
		return "rustic archive stream failed because the repository is unavailable"
	default:
		return "rustic archive stream failed"
	}
}

// streamRusticCommand copies stdout to the HTTP writer while rustic is still
// running. A writer failure terminates rustic immediately so it cannot keep
// downloading S3 packs after the client has disconnected. CommandContext kills
// rustic on request cancellation; waiting afterwards reaps the process.
func streamRusticCommand(ctx context.Context, cmd *exec.Cmd, writer io.Writer) error {
	if ctx == nil {
		return errors.New("download context is required")
	}
	if cmd == nil {
		return errors.New("rustic archive command is required")
	}
	if writer == nil {
		return errors.New("download writer is required")
	}

	var stderr boundedStderr
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return errors.Wrap(err, "failed to open rustic archive stream")
	}
	if err := cmd.Start(); err != nil {
		return errors.Wrap(err, "failed to start rustic archive stream")
	}

	_, copyErr := io.Copy(writer, stdout)
	if copyErr != nil && cmd.Process != nil {
		// Best effort: the process may already have exited. Wait below always
		// reaps it regardless of whether this kill succeeds.
		_ = cmd.Process.Kill()
	}
	waitErr := cmd.Wait()

	if copyErr != nil && ctx.Err() == nil {
		return errors.Wrap(copyErr, "failed to write rustic archive stream")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if copyErr != nil {
		return errors.Wrap(copyErr, "failed to copy rustic archive stream")
	}
	if waitErr != nil {
		return errors.Wrap(waitErr, summarizeRusticDumpFailure(string(stderr.data)))
	}
	return nil
}
