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
	args := buildBackupArgs(path, tags, ignoreFile)
	cmd, err := r.buildCommand(ctx, args...)
	if err != nil {
		return nil, errors.Wrap(err, "failed to build backup command")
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
			snapshots = append(snapshots, snapshotFromInfo(info))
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
// A complete authenticated listing resolves present targets to canonical IDs
// and skips clean absences, making interrupted batches idempotent. Invalid or
// ambiguous references still fail before Rustic receives a destructive command.
// Reuses DeleteSnapshot's 60s timeout treatment.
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
// callers; only clean absence is skipped, while malformed/ambiguous targets and
// repository query failures remain fatal.
func (r *LocalRepository) filterExistingSnapshots(ctx context.Context, ids []string) ([]string, error) {
	return resolveRepositorySnapshotIDs(ctx, r, ids)
}

// Prune performs one safe Rustic maintenance pass for forgotten snapshots.
// Rustic deletion is deliberately two phase: one pass marks unreferenced
// packs, and a later pass (after its keep-delete grace period) removes them.
// The Panel persists and schedules that required follow-up pass.
func (r *LocalRepository) Prune(ctx context.Context) error {
	timeout := pruneTimeout()
	pruneCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd, err := r.buildCommand(pruneCtx, "prune")
	if err != nil {
		return errors.Wrap(err, "failed to build prune command")
	}

	if _, err := cmd.CombinedOutput(); err != nil {
		if pruneCtx.Err() == context.DeadlineExceeded {
			r.logger.Error("repository prune timed out")
			return errors.Errorf("repository prune timed out after %s", timeout)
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

	output, err := runRusticWithBoundedDiagnostics(cmd)
	if err != nil {
		summary := summarizeRusticFailure("restore", output, err)
		r.logger.WithFields(log.Fields{
			"snapshot_id": snapshot.ID,
			"summary":     summary,
		}).Error("rustic restore command failed")
		return errors.Errorf("local restore failed: %s", summary)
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

// streamSnapshotTar emits Rustic's raw tar stream. The experimental HTTP
// download path applies Elytra's bounded parallel gzip encoder to this output.
func (r *LocalRepository) streamSnapshotTar(ctx context.Context, target string, writer io.Writer) error {
	cmd, err := r.buildCommand(ctx, rusticDumpTarArgs(target)...)
	if err != nil {
		return errors.Wrap(err, "failed to build rustic tar command")
	}
	return streamRusticCommand(ctx, cmd, writer)
}

func (r *LocalRepository) snapshotRestoreMetadata(ctx context.Context, snapshotID, sourcePath string) (int64, int64, error) {
	target, err := rusticDumpTarget(snapshotID, sourcePath)
	if err != nil {
		return 0, 0, err
	}
	cmd, err := r.buildCommand(ctx, rusticSnapshotSummaryArgs(target)...)
	if err != nil {
		return 0, 0, errors.Wrap(err, "failed to build Rustic snapshot metadata command")
	}
	return runRusticSnapshotSummary(ctx, cmd)
}

// Destroy completely removes the repository and all its data
func (r *LocalRepository) Destroy(ctx context.Context) error {
	r.logger.WithField("path", r.repoPath).Info("destroying local repository")
	removed, err := destroyLocalRepositoryAtConfiguredRoot(ctx, r.config.ServerUUID, r.repoPath)
	if err != nil {
		return err
	}
	if !removed {
		r.logger.Info("repository does not exist, nothing to destroy")
		return nil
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
