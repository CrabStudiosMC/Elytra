package backup

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"

	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

// LocalRepository implements Repository for local filesystem storage
type LocalRepository struct {
	config   Config
	repoPath string
	logger   *log.Entry
}

// NewLocalRepository creates a new local repository instance
func NewLocalRepository(cfg Config) (*LocalRepository, error) {
	if cfg.LocalPath == "" {
		return nil, errors.New("local path is required")
	}

	// Clean and validate repository path
	repoPath := filepath.Clean(cfg.LocalPath)
	if !filepath.IsAbs(repoPath) {
		return nil, errors.New("repository path must be absolute")
	}

	return &LocalRepository{
		config:   cfg,
		repoPath: repoPath,
		logger:   log.WithField("component", "rustic_local"),
	}, nil
}

// Initialize creates the local repository if it doesn't exist
func (r *LocalRepository) Initialize(ctx context.Context) error {
	// Check if repository already exists
	exists, err := r.Exists(ctx)
	if err != nil {
		return errors.Wrap(err, "failed to check repository existence")
	}

	if exists {
		r.logger.WithField("path", r.repoPath).Debug("repository already exists")
		return nil
	}

	// Create repository directory
	if err := os.MkdirAll(r.repoPath, 0750); err != nil {
		return errors.Wrap(err, "failed to create repository directory")
	}

	// Initialize repository
	cmd, err := r.buildCommand(ctx, "init")
	if err != nil {
		return errors.Wrap(err, "failed to build init command")
	}

	_, err = cmd.CombinedOutput()
	if err != nil {
		return errors.New("repository initialization failed")
	}

	r.logger.WithField("path", r.repoPath).Info("local repository initialized")
	return nil
}

// Exists checks if the repository exists and is accessible
func (r *LocalRepository) Exists(ctx context.Context) (bool, error) {
	// Quick filesystem check first
	configPath := filepath.Join(r.repoPath, "config")
	if _, err := os.Stat(configPath); err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, errors.Wrap(err, "failed to inspect repository config")
	}

	// Verify with rustic
	cmd, err := r.buildCommand(ctx, "snapshots", "--json")
	if err != nil {
		return false, err
	}

	if _, err = cmd.Output(); err != nil {
		// A repository that exists but cannot be opened is not equivalent to a
		// missing repository. In particular, callers use a false result as
		// evidence that a create/delete operation did not commit. Fail closed on
		// authentication, corruption, permission, timeout, and process failures.
		return false, errors.Wrap(err, "failed to access repository")
	}

	return true, nil
}

// Info returns repository information
func (r *LocalRepository) Info(ctx context.Context) (*RepositoryInfo, error) {
	cmd, err := r.buildCommand(ctx, "repoinfo", "--json")
	if err != nil {
		return nil, err
	}

	output, err := cmd.Output()
	if err != nil {
		return nil, errors.Wrap(err, "failed to get repository info")
	}

	var info struct {
		Index struct {
			Blobs []struct {
				BlobType string `json:"blob_type"`
				Count    int    `json:"count"`
				Size     int64  `json:"size"`
				DataSize int64  `json:"data_size"`
			} `json:"blobs"`
		} `json:"index"`
	}

	if err := json.Unmarshal(output, &info); err != nil {
		return nil, errors.Wrap(err, "failed to parse repository info")
	}

	var totalSize int64
	for _, blob := range info.Index.Blobs {
		totalSize += blob.DataSize
	}

	return &RepositoryInfo{
		TotalSize:     totalSize,
		SnapshotCount: len(info.Index.Blobs),
		LastUpdate:    time.Now(),
	}, nil
}

// CreateSnapshot creates a new backup snapshot
func (r *LocalRepository) CreateSnapshot(ctx context.Context, path string, tags map[string]string, ignoreFile string) (*Snapshot, error) {
	// Build backup command
	args := []string{"backup"}

	// Add tags
	for _, tag := range formatTags(tags) {
		args = append(args, "--tag", tag)
	}

	// Add path
	args = append(args, path)

	cmd, err := r.buildCommand(ctx, args...)
	if err != nil {
		return nil, errors.Wrap(err, "failed to build backup command")
	}

	// Set ignore file if provided
	if ignoreFile != "" {
		cmd.Env = append(cmd.Env, fmt.Sprintf("RUSTIC_IGNORE_FILE=%s", ignoreFile))
	}

	output, err := cmd.CombinedOutput()
	if err != nil {
		return nil, errors.New("backup failed")
	}

	// Extract snapshot ID from output
	snapshotID := extractSnapshotID(string(output))
	if snapshotID == "" {
		return nil, errors.New("failed to extract snapshot ID from output")
	}

	// Get detailed snapshot info
	return r.GetSnapshot(ctx, snapshotID)
}

// GetSnapshot retrieves a snapshot by ID
func (r *LocalRepository) GetSnapshot(ctx context.Context, id string) (*Snapshot, error) {
	return resolveRepositorySnapshot(ctx, r, id)
}

// ListSnapshots lists all snapshots matching the filter
func (r *LocalRepository) ListSnapshots(ctx context.Context, filter map[string]string) ([]*Snapshot, error) {
	args := appendSnapshotTagFilter([]string{"snapshots", "--json"}, filter)

	cmd, err := r.buildCommand(ctx, args...)
	if err != nil {
		return nil, err
	}

	output, err := cmd.Output()
	if err != nil {
		return nil, errors.Wrap(err, "failed to list snapshots")
	}

	// Handle grouped results
	var results []struct {
		GroupKey  json.RawMessage `json:"group_key"`
		Snapshots []SnapshotInfo  `json:"snapshots"`
	}

	if err := json.Unmarshal(output, &results); err != nil {
		return nil, errors.Wrap(err, "failed to parse snapshot list")
	}

	var snapshots []*Snapshot
	for _, result := range results {
		for _, info := range result.Snapshots {
			size := int64(1024)
			restoreBytes := int64(0)
			restoreEntries := int64(0)
			restoreMetadataKnown := info.Summary != nil
			if info.Summary != nil && info.Summary.DataAdded > 0 {
				size = info.Summary.DataAdded
			}
			if info.Summary != nil {
				restoreBytes = info.Summary.TotalBytesProcessed
				restoreEntries = info.Summary.TotalFilesProcessed + info.Summary.TotalDirsProcessed
			}

			tags := parseTags(info.Tags)
			backupUUID := tags["backup_uuid"]

			snapshots = append(snapshots, &Snapshot{
				ID:                   info.ID,
				BackupUUID:           backupUUID,
				Size:                 size,
				CreatedAt:            info.Time,
				Tags:                 tags,
				Paths:                info.Paths,
				RestoreBytes:         restoreBytes,
				RestoreEntries:       restoreEntries,
				RestoreMetadataKnown: restoreMetadataKnown,
			})
		}
	}

	return snapshots, nil
}

// snapshotExists checks whether a snapshot is present in the repository.
// Returns (false, nil) only when rustic returned a clean empty result;
// any rustic/transport failure is surfaced as an error so callers don't
// confuse "broken repo" with "already gone".
func (r *LocalRepository) snapshotExists(ctx context.Context, id string) (bool, error) {
	cmd, err := r.buildCommand(ctx, "snapshots", "--json", id)
	if err != nil {
		return false, err
	}
	output, err := cmd.Output()
	if err != nil {
		return false, errors.Wrap(err, "failed to query snapshot")
	}
	var snapshots []SnapshotInfo
	if err := json.Unmarshal(output, &snapshots); err != nil {
		return false, errors.Wrap(err, "failed to parse snapshot query result")
	}
	return len(snapshots) > 0, nil
}

// DeleteSnapshot deletes a snapshot by ID. Idempotent: if the snapshot is
// already absent, returns nil without invoking forget.
func (r *LocalRepository) DeleteSnapshot(ctx context.Context, id string) error {
	snapshot, err := resolveRepositorySnapshot(ctx, r, id)
	if stderrors.Is(err, ErrSnapshotNotFound) {
		r.logger.WithField("snapshot_id", id).Info("snapshot does not exist, nothing to delete")
		return nil
	}
	if err != nil {
		return errors.Wrap(err, "failed to verify snapshot before delete")
	}
	canonicalID := snapshot.ID

	// Create a timeout context for the deletion operation
	deleteCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	// Forget the snapshot only — NO --prune. Repack/space reclamation is decoupled
	// into the scheduled `rustic prune` maintenance job so deletes stay fast.
	cmd, err := r.buildCommand(deleteCtx, "forget", canonicalID)
	if err != nil {
		return errors.Wrap(err, "failed to build delete command")
	}

	if _, err := cmd.CombinedOutput(); err != nil {
		if deleteCtx.Err() == context.DeadlineExceeded {
			r.logger.Error("snapshot deletion timed out")
			return errors.New("snapshot deletion timed out after 60 seconds")
		}
		// Never expose raw rustic errors - they may contain credentials
		r.logger.WithField("snapshot_id", canonicalID).WithError(err).Error("snapshot deletion failed")
		return errors.New("failed to delete snapshot")
	}

	r.logger.WithField("snapshot_id", canonicalID).Info("snapshot deleted")
	return nil
}

// DeleteSnapshots forgets many snapshots with a SINGLE `forget` invocation.
// Every identifier must resolve before deletion begins; a missing or ambiguous
// historical reference fails the entire batch rather than reporting a partial
// delete as successful. Reuses DeleteSnapshot's 60s timeout treatment.
func (r *LocalRepository) DeleteSnapshots(ctx context.Context, ids []string) error {
	// Resolve which requested IDs still exist via a single snapshots query.
	existing, err := r.filterExistingSnapshots(ctx, ids)
	if err != nil {
		return errors.Wrap(err, "failed to resolve snapshots before bulk delete")
	}
	if len(existing) == 0 {
		r.logger.Info("no requested snapshots exist, nothing to delete")
		return nil
	}

	// Create a timeout context for the batched deletion operation.
	deleteCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	// forget <id1> <id2> … — NO --prune. Metadata-only, so large batches don't
	// time out. Repack/space reclamation is handled by the scheduled prune job.
	args := []string{"forget"}
	args = append(args, existing...)

	cmd, err := r.buildCommand(deleteCtx, args...)
	if err != nil {
		return errors.Wrap(err, "failed to build batched delete command")
	}

	if _, err := cmd.CombinedOutput(); err != nil {
		if deleteCtx.Err() == context.DeadlineExceeded {
			r.logger.Error("batched snapshot deletion timed out")
			return errors.New("batched snapshot deletion timed out after 60 seconds")
		}
		// Never expose raw rustic errors - they may contain credentials
		r.logger.WithField("snapshot_count", len(existing)).WithError(err).Error("batched snapshot deletion failed")
		return errors.New("failed to delete snapshots")
	}

	r.logger.WithField("snapshot_count", len(existing)).Info("batched snapshots deleted")
	return nil
}

// filterExistingSnapshots resolves every identifier using a SINGLE
// `snapshots --json` listing. The historical name is retained for nearby
// callers, but resolution is strict and all-or-nothing.
func (r *LocalRepository) filterExistingSnapshots(ctx context.Context, ids []string) ([]string, error) {
	return resolveRepositorySnapshotIDs(ctx, r, ids)
}

// Prune reclaims disk space from snapshots that have been forgotten.
// Used by the panel's scheduled / on-demand prune to clear chunks that
// the per-delete `forget --prune --keep-delete 1d` left behind once their
// grace period has elapsed.
func (r *LocalRepository) Prune(ctx context.Context) error {
	pruneCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()

	cmd, err := r.buildCommand(pruneCtx, "prune")
	if err != nil {
		return errors.Wrap(err, "failed to build prune command")
	}

	if _, err := cmd.CombinedOutput(); err != nil {
		if pruneCtx.Err() == context.DeadlineExceeded {
			r.logger.Error("repository prune timed out")
			return errors.New("repository prune timed out after 10 minutes")
		}
		r.logger.WithError(err).Error("repository prune failed")
		return errors.New("failed to prune repository")
	}

	r.logger.Info("repository pruned")
	return nil
}

// GetRepositorySize returns the total size of the repository in bytes
func (r *LocalRepository) GetRepositorySize(ctx context.Context) (int64, error) {
	// Create a timeout context for the size query
	sizeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	cmd, err := r.buildCommand(sizeCtx, "repoinfo", "--json")
	if err != nil {
		return 0, errors.Wrap(err, "failed to build size query command")
	}

	// Use Output() instead of CombinedOutput() to get only stdout (pure JSON)
	// This avoids log messages from stderr mixing into the JSON output
	output, err := cmd.Output()
	if err != nil {
		// Check for context timeout
		if sizeCtx.Err() == context.DeadlineExceeded {
			return 0, errors.New("repository size query timed out after 30 seconds")
		}
		return 0, errors.New("failed to get repository size")
	}

	// Parse JSON output to calculate repository size from all repository files
	var repoInfo struct {
		Files struct {
			Repo []struct {
				Type  string `json:"tpe"`
				Count int    `json:"count"`
				Size  int64  `json:"size"`
			} `json:"repo"`
		} `json:"files"`
	}

	if err := json.Unmarshal(output, &repoInfo); err != nil {
		return 0, errors.New("failed to parse repository info")
	}

	// Calculate total size from all repository files (actual disk usage)
	var totalSize int64
	for _, file := range repoInfo.Files.Repo {
		totalSize += file.Size
	}

	r.logger.WithField("total_size_bytes", totalSize).Info("local repository size retrieved")
	return totalSize, nil
}

// GetSnapshotSizes returns the actual size of each snapshot in the repository
func (r *LocalRepository) GetSnapshotSizes(ctx context.Context) (map[string]int64, error) {
	// Create a timeout context for the snapshot size query
	sizeCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	snapshots, err := r.ListSnapshots(sizeCtx, nil)
	if err != nil {
		if sizeCtx.Err() == context.DeadlineExceeded {
			return nil, errors.New("snapshot list query timed out after 60 seconds")
		}
		return nil, errors.Wrap(err, "failed to get snapshot list")
	}

	snapshotSizes := make(map[string]int64, len(snapshots))
	for _, snapshot := range snapshots {
		snapshotSizes[snapshot.ID] = snapshot.Size
	}

	r.logger.WithField("snapshot_count", len(snapshotSizes)).Info("local repository sizes retrieved")
	return snapshotSizes, nil
}

// RestoreSnapshot restores a snapshot to the target path
func (r *LocalRepository) RestoreSnapshot(ctx context.Context, snapshotID string, targetPath string, sourcePath string) error {
	snapshot, err := resolveRepositorySnapshot(ctx, r, snapshotID)
	if err != nil {
		return errors.Wrap(err, "failed to resolve snapshot before restore")
	}

	// Build restore target (snapshot:path format)
	restoreTarget := fmt.Sprintf("%s:%s", snapshot.ID, sourcePath)

	cmd, err := r.buildCommand(ctx, "restore", restoreTarget, targetPath)
	if err != nil {
		return errors.Wrap(err, "failed to build restore command")
	}

	if err := cmd.Run(); err != nil {
		return errors.Wrap(err, "restore failed")
	}

	return nil
}

// streamSnapshotTarGz asks rustic to reconstruct the selected snapshot directly
// as a gzip-compressed tar stream. Stdout is consumed as rustic produces it, so
// Elytra never creates a full temporary restore tree for downloads.
func (r *LocalRepository) streamSnapshotTarGz(ctx context.Context, target string, writer io.Writer) error {
	cmd, err := r.buildCommand(ctx, rusticDumpArgs(target)...)
	if err != nil {
		return errors.Wrap(err, "failed to build rustic archive command")
	}
	return streamRusticCommand(ctx, cmd, writer)
}

// Destroy completely removes the repository and all its data
func (r *LocalRepository) Destroy(ctx context.Context) error {
	r.logger.WithField("path", r.repoPath).Info("destroying local repository")

	// Inspect the final path component without following it. RemoveAll removes a
	// symlink itself rather than the directory it points at, which previously
	// allowed cleanup to report success while the real repository (and every
	// backup in it) remained on disk. Following an arbitrary link for recursive
	// deletion would be unsafe, so fail closed and require the operator to repair
	// the legacy layout explicitly.
	info, err := os.Lstat(r.repoPath)
	if os.IsNotExist(err) {
		r.logger.Info("repository does not exist, nothing to destroy")
		return nil
	}
	if err != nil {
		return errors.Wrap(err, "failed to inspect repository directory")
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return errors.New("refusing to recursively destroy a symlinked local repository")
	}
	if !info.IsDir() {
		return errors.New("local repository path is not a directory")
	}

	// Remove the entire repository directory
	if err := os.RemoveAll(r.repoPath); err != nil {
		return errors.Wrap(err, "failed to remove repository directory")
	}
	if err := serverfs.FsyncDirectory(filepath.Dir(r.repoPath)); err != nil {
		return errors.Wrap(err, "failed to persist repository removal")
	}
	if _, err := os.Lstat(r.repoPath); err == nil {
		return errors.New("local repository still exists after removal")
	} else if !os.IsNotExist(err) {
		return errors.Wrap(err, "failed to verify repository removal")
	}

	r.logger.Info("local repository destroyed successfully")
	return nil
}

// Close cleans up resources (no-op for local repository)
func (r *LocalRepository) Close() error {
	return nil
}

// Check runs `rustic check` against the repository to detect corruption.
func (r *LocalRepository) Check(ctx context.Context, opts CheckOptions) (*CheckResult, error) {
	args, mode := buildCheckArgs(opts)
	cmd, err := r.buildCommand(ctx, args...)
	if err != nil {
		return nil, errors.Wrap(err, "failed to build check command")
	}
	return runCheckCommand(cmd, mode, r.logger), nil
}

// buildCommand builds a rustic command for this repository
func (r *LocalRepository) buildCommand(ctx context.Context, args ...string) (*exec.Cmd, error) {
	binaryPath, err := getRusticBinary()
	if err != nil {
		return nil, err
	}

	cmd := exec.CommandContext(ctx, binaryPath, args...)

	// Set environment
	cmd.Env = os.Environ()
	cmd.Env = append(cmd.Env, fmt.Sprintf("RUSTIC_REPOSITORY=%s", r.repoPath))
	cmd.Env = append(cmd.Env, fmt.Sprintf("RUSTIC_PASSWORD=%s", r.config.Password))

	// Set cache directory
	if cacheDir := getCacheDir(); cacheDir != "" {
		cmd.Env = append(cmd.Env, fmt.Sprintf("RUSTIC_CACHE_DIR=%s", cacheDir))
	}

	return cmd, nil
}
