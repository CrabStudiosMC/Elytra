package backup

import (
	"archive/tar"
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/hex"
	stderrors "errors"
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
	"strconv"
	"strings"
	"sync"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/google/uuid"
	"github.com/klauspost/pgzip"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/rustic"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

// Constants for rustic operations
const (
	DefaultTimeout              = 30 * time.Minute
	defaultPruneTimeout         = 6 * time.Hour
	defaultPruneCleanupTimeout  = time.Hour
	s3PrunePreflightTimeout     = 30 * time.Second
	SnapshotIDPattern           = `^[a-f0-9]{8}([a-f0-9]{56})?$`
	SnapshotSavedPattern        = `snapshot\s+([a-f0-9]{8,64})\s+successfully\s+saved`
	TempPrefix                  = "elytra-rustic-"
	SecureFileMode              = 0600
	SecureDirMode               = 0700
	rusticDumpStderrLimit       = 16 * 1024
	rusticDiagnosticOutputLimit = 64 * 1024
	rusticSummaryLineLimit      = 1024 * 1024

	downloadEntrySpaceAllowance int64 = 4096
	minimumDownloadRestoreSpace int64 = 1024 * 1024
)

// pruneTimeout returns the node-local maintenance ceiling. Tests and legacy
// configurations may construct Configuration directly instead of applying
// struct defaults, so zero retains the production default rather than causing
// an immediate cancellation.
func pruneTimeout() time.Duration {
	seconds := config.Get().System.Backups.Rustic.PruneTimeout
	if seconds <= 0 {
		return defaultPruneTimeout
	}

	return time.Duration(seconds) * time.Second
}

// pruneCleanupTimeout gives native S3 reclamation a fresh, bounded budget
// after Rustic finishes. It is intentionally separate from pruneTimeout:
// otherwise a successful long-running Rustic pass can leave only milliseconds
// for version/delete-marker cleanup and turn success into a replay loop.
func pruneCleanupTimeout() time.Duration {
	seconds := config.Get().System.Backups.Rustic.PruneCleanupTimeout
	if seconds <= 0 {
		return defaultPruneCleanupTimeout
	}

	return time.Duration(seconds) * time.Second
}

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
	snapshotIDRegex            = regexp.MustCompile(SnapshotIDPattern)
	snapshotSavedRegex         = regexp.MustCompile(SnapshotSavedPattern)
	rusticSnapshotSummaryRegex = regexp.MustCompile(`^total: ([0-9]+) dirs, ([0-9]+) files, ([0-9]+) bytes$`)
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

// PreparedRusticDownload owns a fully restored, private staging tree that can
// be archived without any further access to the Rustic repository. Callers
// must close it after WriteTarGz returns so the staging tree, host-space
// reservation, and staging ownership lease are released.
//
// Keeping this ownership separate from RusticBackup lets the HTTP layer close
// the repository and release its per-server repository lease before a slow
// client starts consuming the tar.gz stream.
type PreparedRusticDownload struct {
	mu                  sync.Mutex
	sourceDir           string
	stagingRoot         string
	stageDir            string
	releaseReservation  func()
	releaseStagingLease func()
	logger              *log.Entry
	closed              bool
	cleanupErr          error
}

// backupCompressionOutputGate isolates pgzip from downstream writer failures
// for both staged and direct backup downloads. pgzip must still be closed to
// drain its workers; switching this gate to discard prevents Close from
// publishing buffered bytes or a clean gzip footer after a known failure.
type backupCompressionOutputGate struct {
	mu        sync.Mutex
	ctx       context.Context
	cancel    context.CancelFunc
	target    io.Writer
	discard   bool
	outputErr error
}

func (g *backupCompressionOutputGate) Write(p []byte) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.discard {
		return len(p), nil
	}
	if g.ctx != nil {
		if err := g.ctx.Err(); err != nil {
			g.failLocked(err)
			return len(p), nil
		}
	}
	written, err := g.target.Write(p)
	if written < 0 || written > len(p) {
		written = 0
		err = io.ErrShortWrite
	}
	if written != len(p) && err == nil {
		err = io.ErrShortWrite
	}
	if err != nil {
		g.failLocked(err)
	}
	// pgzip v1.2.6 can leave its result-listener goroutine blocked when its
	// destination returns an error. Record the real transport failure, cancel
	// Rustic, and report successful consumption to pgzip so Close can drain all
	// workers into this gate's discard mode and close its results channel.
	return len(p), nil
}

func (g *backupCompressionOutputGate) Discard() {
	g.mu.Lock()
	g.discard = true
	g.mu.Unlock()
}

func (g *backupCompressionOutputGate) Error() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.outputErr
}

func (g *backupCompressionOutputGate) failLocked(err error) {
	if g.outputErr == nil {
		g.outputErr = err
	}
	g.discard = true
	if g.cancel != nil {
		g.cancel()
	}
}

// rusticArchiveStreamer is implemented by rustic repositories that can dump a
// snapshot directly to a tar.gz stream. It deliberately remains separate from
// Repository: maintenance-only repository users do not need to implement a
// download operation, while RusticBackup can still require it at runtime.
type rusticArchiveStreamer interface {
	streamSnapshotTarGz(context.Context, string, io.Writer) error
}

// rusticTarStreamer is used only by the opt-in download path. Rustic's native
// targz encoder is single-threaded; requesting raw tar lets Elytra apply its
// existing bounded parallel gzip configuration without staging the snapshot.
type rusticTarStreamer interface {
	streamSnapshotTar(context.Context, string, io.Writer) error
}

// rusticRestoreMetadataReader is implemented by Rustic repositories that can
// calculate logical restore requirements for historical snapshots whose JSON
// summary is absent or incomplete. Keeping this separate from Repository lets
// test and alternate implementations fail closed without inventing metadata.
type rusticRestoreMetadataReader interface {
	snapshotRestoreMetadata(context.Context, string, string) (int64, int64, error)
}

// SnapshotSummaryInfo is deliberately presence-aware. Historical Rustic
// versions and partially written metadata can omit individual summary fields;
// a missing total must never be confused with a real zero-byte snapshot.
type SnapshotSummaryInfo struct {
	DataAdded           *int64 `json:"data_added"`
	DataAddedPacked     *int64 `json:"data_added_packed"`
	TotalBytesProcessed *int64 `json:"total_bytes_processed"`
	TotalFilesProcessed *int64 `json:"total_files_processed"`
	TotalDirsProcessed  *int64 `json:"total_dirs_processed"`
}

// SnapshotInfo represents detailed snapshot metadata from rustic JSON output
type SnapshotInfo struct {
	ID             string               `json:"id"`
	Time           time.Time            `json:"time"`
	ProgramVersion string               `json:"program_version"`
	Tree           string               `json:"tree"`
	Paths          []string             `json:"paths"`
	Hostname       string               `json:"hostname"`
	Username       string               `json:"username"`
	UID            int                  `json:"uid"`
	GID            int                  `json:"gid"`
	Tags           []string             `json:"tags,omitempty"`
	Summary        *SnapshotSummaryInfo `json:"summary,omitempty"`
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

// PrepareDownload restores the snapshot to a private temporary directory and
// returns a disk-backed download that no longer needs the Rustic repository.
// This intentionally uses Rustic's restore command instead of its dump stream:
// restore has proven to be the more reliable compatibility path for
// repositories created by older Rustic builds.
//
// The caller must close the returned download. It is then safe to close this
// RusticBackup and release its repository lease before calling WriteTarGz.
func (r *RusticBackup) PrepareDownload(ctx context.Context) (*PreparedRusticDownload, error) {
	if !r.CanDownload() {
		return nil, errors.New("backup cannot be downloaded")
	}
	if ctx == nil {
		return nil, errors.New("download context is required")
	}
	if r.repository == nil {
		return nil, errors.New("backup repository is closed")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(r.snapshot.Paths) != 1 {
		return nil, errors.New("snapshot does not contain exactly one source path")
	}

	// Apply the same strict metadata validation used by the streaming restore
	// path before creating anything or invoking Rustic.
	if _, err := rusticDumpTarget(r.snapshot.ID, r.snapshot.Paths[0]); err != nil {
		return nil, err
	}

	restoreBytes, restoreEntries, err := r.resolveDownloadRestoreReservation(ctx)
	if err != nil {
		return nil, err
	}
	releaseStagingLease := acquireDownloadStagingLease()
	stagingRoot, stagingOwner, err := prepareDownloadStagingRoot()
	if err != nil {
		releaseStagingLease()
		return nil, errors.Wrap(err, "failed to prepare backup download staging directory")
	}
	releaseReservation, err := filesystem.ReserveRestoreSpace(stagingRoot, restoreBytes, restoreEntries)
	if err != nil {
		releaseStagingLease()
		return nil, errors.Wrap(err, "cannot stage backup download")
	}
	stageDir, tempDir, err := createDownloadStage(stagingRoot, stagingOwner)
	if err != nil {
		releaseReservation()
		releaseStagingLease()
		return nil, errors.Wrap(err, "failed to create temporary backup restore directory")
	}
	prepared := &PreparedRusticDownload{
		sourceDir:           tempDir,
		stagingRoot:         stagingRoot,
		stageDir:            stageDir,
		releaseReservation:  releaseReservation,
		releaseStagingLease: releaseStagingLease,
		logger:              r.log(),
	}
	runtime.SetFinalizer(prepared, (*PreparedRusticDownload).finalize)

	if err := r.repository.RestoreSnapshot(ctx, r.snapshot.ID, tempDir, r.snapshot.Paths[0]); err != nil {
		_ = prepared.Close()
		return nil, errors.Wrap(err, "failed to restore snapshot for download")
	}
	if err := ctx.Err(); err != nil {
		_ = prepared.Close()
		return nil, err
	}
	return prepared, nil
}

// WriteTarGz archives the already-restored staging tree. It performs no
// repository access and may therefore run after the RusticBackup is closed.
// A concurrent Close waits for the active archive write to return before it
// removes the staging tree.
func (d *PreparedRusticDownload) WriteTarGz(ctx context.Context, writer io.Writer) error {
	if d == nil {
		return errors.New("prepared download is required")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.sourceDir == "" {
		return errors.New("prepared download is closed")
	}
	return createTarGzArchive(ctx, d.sourceDir, writer)
}

// Close removes the restored staging tree and releases all of its host-space
// accounting. It is safe to call more than once.
func (d *PreparedRusticDownload) Close() error {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return d.cleanupErr
	}
	d.closed = true
	runtime.SetFinalizer(d, nil)

	if d.stageDir != "" {
		d.cleanupErr = removeDownloadStage(d.stagingRoot, d.stageDir)
		if d.cleanupErr != nil && d.logger != nil {
			d.logger.WithError(d.cleanupErr).Warn("failed to remove temporary backup download restore")
		}
	}
	if d.releaseReservation != nil {
		d.releaseReservation()
		d.releaseReservation = nil
	}
	if d.releaseStagingLease != nil {
		d.releaseStagingLease()
		d.releaseStagingLease = nil
	}
	d.sourceDir = ""
	return d.cleanupErr
}

func (d *PreparedRusticDownload) finalize() {
	if d.logger != nil {
		d.logger.Warn("finalizer cleaning up prepared backup download - Close() was not called")
	}
	_ = d.Close()
}

// DownloadTarGz is the compatibility helper for non-HTTP callers. HTTP
// downloads use PrepareDownload directly so repository resources can be
// released before the client delivery begins.
func (r *RusticBackup) DownloadTarGz(ctx context.Context, writer io.Writer) error {
	if writer == nil {
		return errors.New("download writer is required")
	}
	prepared, err := r.PrepareDownload(ctx)
	if err != nil {
		return err
	}
	defer prepared.Close()
	return prepared.WriteTarGz(ctx, writer)
}

// StreamDownloadTarGz is the opt-in direct-download path. Rustic reconstructs
// the selected snapshot as raw tar and Elytra applies bounded parallel gzip
// while forwarding it, without materializing a restore tree or archive on
// local disk.
//
// Unlike DownloadTarGz, this method needs the repository for the entire write.
// The HTTP caller must therefore retain the server's backup repository lease
// and keep this RusticBackup open until the method returns.
func (r *RusticBackup) StreamDownloadTarGz(ctx context.Context, writer io.Writer) error {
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

	target, err := rusticDumpTarget(r.snapshot.ID, r.snapshot.Paths[0])
	if err != nil {
		return err
	}
	streamer, ok := r.repository.(rusticTarStreamer)
	if !ok {
		return errors.New("backup repository does not support streaming downloads")
	}

	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()
	outputGate := &backupCompressionOutputGate{ctx: streamCtx, cancel: cancelStream, target: writer}
	gzipWriter, err := pgzip.NewWriterLevel(outputGate, backupDownloadCompressionLevel(config.Get().System.Backups.CompressionLevel))
	if err != nil {
		return errors.Wrap(err, "failed to initialize streaming backup compression")
	}
	if err := gzipWriter.SetConcurrency(1<<20, backupDownloadCompressionConcurrency(runtime.GOMAXPROCS(0))); err != nil {
		outputGate.Discard()
		closeErr := gzipWriter.Close()
		return stderrors.Join(
			errors.Wrap(err, "failed to configure streaming backup compression"),
			errors.Wrap(closeErr, "failed to close streaming backup compression"),
			outputGate.Error(),
		)
	}

	streamErr := streamer.streamSnapshotTar(streamCtx, target, gzipWriter)
	if streamErr == nil {
		streamErr = streamCtx.Err()
	}
	gateErr := outputGate.Error()
	if gateErr != nil && ctx.Err() == nil && errors.Is(streamErr, context.Canceled) {
		// The gate canceled only the child process after a downstream write
		// failed. Return that actionable write/deadline error rather than also
		// classifying it as a harmless request cancellation.
		streamErr = nil
	}
	if streamErr != nil || gateErr != nil {
		outputGate.Discard()
	}
	closeErr := gzipWriter.Close()
	return stderrors.Join(
		streamErr,
		outputGate.Error(),
		errors.Wrap(closeErr, "failed to finalize streaming backup compression"),
		ctx.Err(),
	)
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
func (r *RusticBackup) resolveDownloadRestoreReservation(ctx context.Context) (int64, uint64, error) {
	if r.snapshot == nil {
		return 0, 0, errors.New("snapshot does not include restore-size metadata required for a safe download")
	}
	if r.snapshot.RestoreMetadataKnown {
		return downloadRestoreReservation(r.snapshot)
	}

	reader, ok := r.repository.(rusticRestoreMetadataReader)
	if !ok {
		return 0, 0, errors.New("snapshot does not include complete restore-size metadata and the repository cannot calculate it safely")
	}
	restoreBytes, restoreEntries, err := reader.snapshotRestoreMetadata(ctx, r.snapshot.ID, r.snapshot.Paths[0])
	if err != nil {
		return 0, 0, errors.Wrap(err, "snapshot summary is incomplete and Rustic could not safely calculate restore-size metadata; run an integrity check and retry")
	}

	// Do not mutate shared snapshot metadata here. A RusticBackup is normally
	// request-scoped, but calculating against a temporary value also keeps this
	// path race-free if a caller attempts concurrent downloads.
	return downloadRestoreReservation(&Snapshot{
		RestoreBytes:         restoreBytes,
		RestoreEntries:       restoreEntries,
		RestoreMetadataKnown: true,
	})
}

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

// snapshotFromInfo applies one metadata interpretation for local and S3
// repositories. Only a complete, non-negative set of logical restore totals is
// accepted. Incomplete historical summaries are resolved lazily via `rustic
// ls --summary --recursive` immediately before a download is staged.
func snapshotFromInfo(info SnapshotInfo) *Snapshot {
	size := int64(1024)
	if info.Summary != nil && info.Summary.DataAdded != nil && *info.Summary.DataAdded > 0 {
		size = *info.Summary.DataAdded
	}
	restoreBytes, restoreEntries, restoreMetadataKnown := snapshotRestoreMetadataFromSummary(info.Summary)
	tags := parseTags(info.Tags)

	return &Snapshot{
		ID:                   info.ID,
		BackupUUID:           tags["backup_uuid"],
		Size:                 size,
		CreatedAt:            info.Time,
		Tags:                 tags,
		Paths:                info.Paths,
		RestoreBytes:         restoreBytes,
		RestoreEntries:       restoreEntries,
		RestoreMetadataKnown: restoreMetadataKnown,
	}
}

func snapshotRestoreMetadataFromSummary(summary *SnapshotSummaryInfo) (int64, int64, bool) {
	if summary == nil || summary.TotalBytesProcessed == nil || summary.TotalFilesProcessed == nil || summary.TotalDirsProcessed == nil {
		return 0, 0, false
	}
	bytes := *summary.TotalBytesProcessed
	files := *summary.TotalFilesProcessed
	dirs := *summary.TotalDirsProcessed
	if bytes < 0 || files < 0 || dirs < 0 || files > math.MaxInt64-dirs {
		return 0, 0, false
	}
	return bytes, files + dirs, true
}

// createTarGzArchive writes sourceDir as a gzip-compressed tar archive without
// materializing a second archive file. sourceDir itself is omitted so archive
// entries are rooted at the restored server filesystem.
func backupDownloadCompressionLevel(configured string) int {
	switch configured {
	case "none":
		return pgzip.NoCompression
	case "best_compression":
		return pgzip.BestCompression
	default:
		return pgzip.BestSpeed
	}
}

func backupDownloadCompressionConcurrency(maxProcs int) int {
	if maxProcs < 1 {
		return 1
	}
	// Keep browser downloads from monopolizing large production nodes while
	// still allowing gzip to use enough cores to avoid becoming the bottleneck.
	return min(maxProcs, 8)
}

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

	archiveCtx, cancelArchive := context.WithCancel(ctx)
	defer cancelArchive()
	outputGate := &backupCompressionOutputGate{ctx: archiveCtx, cancel: cancelArchive, target: writer}
	gzipWriter, err := pgzip.NewWriterLevel(outputGate, backupDownloadCompressionLevel(config.Get().System.Backups.CompressionLevel))
	if err != nil {
		return errors.Wrap(err, "failed to initialize backup archive compression")
	}
	if err := gzipWriter.SetConcurrency(1<<20, backupDownloadCompressionConcurrency(runtime.GOMAXPROCS(0))); err != nil {
		outputGate.Discard()
		closeErr := gzipWriter.Close()
		return stderrors.Join(
			errors.Wrap(err, "failed to configure backup archive compression"),
			errors.Wrap(closeErr, "failed to close backup archive compression"),
			outputGate.Error(),
		)
	}
	tarWriter := tar.NewWriter(gzipWriter)
	copyBuffer := make([]byte, 128*1024)
	walkErr := filepath.Walk(root, func(path string, info fs.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := archiveCtx.Err(); err != nil {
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
		copyErr := copyArchiveFile(archiveCtx, tarWriter, file, copyBuffer)
		closeErr := file.Close()
		if copyErr != nil {
			return errors.Wrap(copyErr, "failed to write restored backup file")
		}
		if closeErr != nil {
			return errors.Wrap(closeErr, "failed to close restored backup file")
		}
		return nil
	})
	gateErr := outputGate.Error()
	if gateErr != nil && ctx.Err() == nil && errors.Is(walkErr, context.Canceled) {
		// The child archive context was canceled by the compression output gate,
		// not by the request. Preserve the original writer/deadline error as the
		// failure classification returned to the HTTP layer.
		walkErr = nil
	}
	if walkErr != nil {
		outputGate.Discard()
	}
	tarCloseErr := tarWriter.Close()
	if tarCloseErr != nil {
		outputGate.Discard()
	}
	gzipCloseErr := gzipWriter.Close()
	return stderrors.Join(
		walkErr,
		errors.Wrap(tarCloseErr, "failed to finalize backup tar archive"),
		errors.Wrap(gzipCloseErr, "failed to finalize compressed backup archive"),
		outputGate.Error(),
		ctx.Err(),
	)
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
	output, err := runRusticWithBoundedDiagnostics(cmd)
	if err == nil {
		return &CheckResult{OK: true, Mode: mode, CheckedAt: started}
	}
	msg := summarizeCheckFailure(output, err)
	logger.WithFields(log.Fields{"mode": mode, "summary": msg}).Error("rustic check failed")
	return &CheckResult{OK: false, Mode: mode, Error: msg, CheckedAt: started}
}

// boundedDiagnosticCapture keeps the beginning and end of command output,
// where Rustic normally emits its operation context and terminal failure,
// while discarding the unbounded middle. Both stdout and stderr may write from
// separate os/exec copy goroutines, so access is synchronized.
type boundedDiagnosticCapture struct {
	mu        sync.Mutex
	prefix    []byte
	tail      []byte
	total     int64
	truncated bool
}

func (b *boundedDiagnosticCapture) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	written := len(p)
	b.total += int64(written)
	half := rusticDiagnosticOutputLimit / 2
	if remaining := half - len(b.prefix); remaining > 0 {
		take := len(p)
		if take > remaining {
			take = remaining
		}
		b.prefix = append(b.prefix, p[:take]...)
		p = p[take:]
	}
	if len(p) > 0 {
		if len(p) >= half {
			b.tail = append(b.tail[:0], p[len(p)-half:]...)
		} else {
			overflow := len(b.tail) + len(p) - half
			if overflow > 0 {
				copy(b.tail, b.tail[overflow:])
				b.tail = b.tail[:len(b.tail)-overflow]
			}
			b.tail = append(b.tail, p...)
		}
	}
	b.truncated = b.total > int64(rusticDiagnosticOutputLimit)
	return written, nil
}

func (b *boundedDiagnosticCapture) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	contents := make([]byte, 0, len(b.prefix)+len(b.tail))
	contents = append(contents, b.prefix...)
	contents = append(contents, b.tail...)
	return string(contents)
}

func (b *boundedDiagnosticCapture) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.prefix) + len(b.tail)
}

// runRusticWithBoundedDiagnostics consumes both output streams without ever
// buffering more than rusticDiagnosticOutputLimit bytes. Callers must use the
// returned text only for signature-based sanitization and must never expose or
// log it verbatim because Rustic may include endpoints or credentials.
func runRusticWithBoundedDiagnostics(cmd *exec.Cmd) (string, error) {
	if cmd == nil {
		return "", errors.New("rustic command is required")
	}
	var capture boundedDiagnosticCapture
	cmd.Stdout = &capture
	cmd.Stderr = &capture
	err := cmd.Run()
	return capture.String(), err
}

// summarizeCheckFailure produces a short, non-secret-bearing description of why
// rustic check failed. Falls back to the exit error if no signature matches.
func summarizeCheckFailure(output string, runErr error) string {
	return summarizeRusticFailure("check", output, runErr)
}

func summarizeRusticFailure(operation, output string, runErr error) string {
	lower := strings.ToLower(output)
	switch {
	case strings.Contains(lower, "mac check failed"), strings.Contains(lower, "data decryption failed"), strings.Contains(lower, "no suitable key found"):
		return "decryption failed (wrong password or rustic version drift)"
	case strings.Contains(lower, "accessdenied"), strings.Contains(lower, "access denied"),
		strings.Contains(lower, "invalidaccesskeyid"), strings.Contains(lower, "signaturedoesnotmatch"),
		strings.Contains(lower, "status code: 401"), strings.Contains(lower, "status code: 403"):
		return "repository authentication or authorization failed"
	case strings.Contains(lower, "timed out"), strings.Contains(lower, "timeout"),
		strings.Contains(lower, "connection refused"), strings.Contains(lower, "connection reset"),
		strings.Contains(lower, "network is unreachable"), strings.Contains(lower, "dns error"),
		strings.Contains(lower, "failed to lookup"), strings.Contains(lower, "dispatch failure"):
		return "repository transport failed or timed out"
	case strings.Contains(lower, "pack") && strings.Contains(lower, "not found"):
		return "missing pack file referenced by index"
	case strings.Contains(lower, "tree") && strings.Contains(lower, "not found"):
		return "missing tree referenced by snapshot or index"
	case strings.Contains(lower, "error loading index"), strings.Contains(lower, "loadindex returned errors"),
		strings.Contains(lower, "index") && strings.Contains(lower, "invalid data"):
		return "repository index is corrupt or unreadable"
	case strings.Contains(lower, "pack") && (strings.Contains(lower, "invalid data") || strings.Contains(lower, "verification failed") || strings.Contains(lower, "decrypt")):
		return "repository data pack failed integrity verification"
	case strings.Contains(lower, "incompatible with current rustic version"):
		return "repository format incompatible with current rustic binary"
	case strings.Contains(lower, "no repository") || strings.Contains(lower, "repository does not exist"):
		return "repository does not exist or is unreachable"
	default:
		return fmt.Sprintf("rustic %s exit error: %s", operation, runErr.Error())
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

// buildBackupArgs keeps the documented rustic backup option ordering shared by
// every repository implementation. --custom-ignorefile is a backup option and
// therefore must be placed before the positional source path.
func buildBackupArgs(sourcePath string, tags map[string]string, ignoreFile string) []string {
	args := []string{"backup"}
	for _, tag := range formatTags(tags) {
		args = append(args, "--tag", tag)
	}
	if ignoreFile != "" {
		args = append(args, "--custom-ignorefile", ignoreFile)
	}
	return append(args, sourcePath)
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
	cfg := config.Get().System.Backups.Rustic
	return rustic.ResolveBinaryPath(cfg.BinaryPath)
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

func rusticDumpTarArgs(target string) []string {
	return []string{"--no-progress", "dump", "--archive", "tar", target}
}

func rusticSnapshotSummaryArgs(target string) []string {
	return []string{"--no-progress", "ls", "--summary", "--recursive", target}
}

// runRusticSnapshotSummary consumes Rustic's listing as a stream and retains
// only its final summary line. `rustic ls` emits one path per entry, so using
// Output or CombinedOutput here would let a large repository exhaust daemon
// memory. A per-line cap also prevents an adversarial historical filename from
// forcing unbounded allocation.
func runRusticSnapshotSummary(ctx context.Context, cmd *exec.Cmd) (int64, int64, error) {
	if ctx == nil {
		return 0, 0, errors.New("snapshot metadata context is required")
	}
	if cmd == nil {
		return 0, 0, errors.New("rustic snapshot metadata command is required")
	}

	var stderr boundedStderr
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return 0, 0, errors.Wrap(err, "failed to open Rustic snapshot metadata stream")
	}
	if err := cmd.Start(); err != nil {
		return 0, 0, errors.Wrap(err, "failed to start Rustic snapshot metadata scan")
	}

	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 64*1024), rusticSummaryLineLimit)
	lastLine := ""
	for scanner.Scan() {
		lastLine = scanner.Text()
	}
	scanErr := scanner.Err()
	if scanErr != nil && cmd.Process != nil {
		// The process may still be writing after the scanner rejects a line.
		// Kill it and always Wait below so no child or pipe is leaked.
		_ = cmd.Process.Kill()
	}
	waitErr := cmd.Wait()

	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	if scanErr != nil {
		return 0, 0, errors.Wrap(scanErr, "Rustic snapshot metadata output exceeded the safe line limit")
	}
	if waitErr != nil {
		return 0, 0, errors.Wrap(waitErr, summarizeRusticFailure("snapshot metadata scan", string(stderr.data), waitErr))
	}

	matches := rusticSnapshotSummaryRegex.FindStringSubmatch(lastLine)
	if len(matches) != 4 {
		return 0, 0, errors.New("Rustic snapshot metadata scan did not return a valid final summary")
	}
	dirs, err := parseRusticSummaryCount(matches[1], "directory")
	if err != nil {
		return 0, 0, err
	}
	files, err := parseRusticSummaryCount(matches[2], "file")
	if err != nil {
		return 0, 0, err
	}
	bytes, err := parseRusticSummaryCount(matches[3], "byte")
	if err != nil {
		return 0, 0, err
	}
	if files > math.MaxInt64-dirs {
		return 0, 0, errors.New("Rustic snapshot entry total exceeds safe host-space accounting")
	}
	return bytes, files + dirs, nil
}

func parseRusticSummaryCount(value, field string) (int64, error) {
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil || parsed > math.MaxInt64 {
		return 0, errors.Errorf("Rustic snapshot %s total exceeds safe host-space accounting", field)
	}
	return int64(parsed), nil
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
		return errors.Wrap(waitErr, summarizeRusticFailure("archive stream", string(stderr.data), waitErr))
	}
	return nil
}
