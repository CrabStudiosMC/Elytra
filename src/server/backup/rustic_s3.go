package backup

import (
	"bytes"
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
)

// S3Repository implements Repository for S3 storage
type S3Repository struct {
	config            Config
	s3Config          *S3Config
	tempDir           string
	configFile        string
	readProxy         *rusticS3ReadProxy
	configuredRoot    string
	legacyRoot        string
	configuredProfile string
	legacyProfile     string
	selectedRoot      string
	selectedProfile   string
	rootResolved      bool
	logger            *log.Entry
	mu                sync.RWMutex
	resolutionMu      sync.Mutex
}

// NewS3Repository creates a new S3 repository instance
func NewS3Repository(cfg Config) (*S3Repository, error) {
	if cfg.S3Config == nil {
		return nil, errors.New("S3 configuration is required")
	}

	if cfg.ServerUUID == "" {
		return nil, errors.New("server UUID is required for S3 repositories")
	}

	configuredRoot, err := s3RepositoryRoot(cfg.S3Config.Bucket, cfg.LocalPath, cfg.ServerUUID)
	if err != nil {
		return nil, errors.Wrap(err, "invalid S3 repository path")
	}
	legacyRoot := path.Join("rustic-repos", cfg.ServerUUID)

	repo := &S3Repository{
		config:         cfg,
		s3Config:       cfg.S3Config,
		configuredRoot: configuredRoot,
		legacyRoot:     legacyRoot,
		logger:         log.WithField("component", "rustic_s3"),
	}
	if configuredRoot == legacyRoot {
		repo.selectedRoot = configuredRoot
		repo.rootResolved = true
	}

	// Route object reads independently while keeping the original configuration
	// available to native S3 maintenance clients.
	if strings.TrimSpace(cfg.S3Config.ReadEndpoint) != "" {
		proxy, err := startRusticS3ReadProxy(cfg.S3Config, configuredRoot, legacyRoot)
		if err != nil {
			return nil, errors.Wrap(err, "failed to configure S3 read endpoint")
		}
		repo.readProxy = proxy
	}

	// Create config file immediately
	if err := repo.createConfigFile(); err != nil {
		if repo.readProxy != nil {
			_ = repo.readProxy.Close()
		}
		return nil, errors.Wrap(err, "failed to create S3 config file")
	}

	return repo, nil
}

// s3RepositoryRoot converts the Panel's bucket/prefix/server path into the
// OpenDAL root within the independently configured bucket. The final component
// must be the same server UUID so a compromised or stale Panel response cannot
// redirect one server's backup job into another server's repository.
func s3RepositoryRoot(bucket, repositoryPath, serverUUID string) (string, error) {
	legacy := path.Join("rustic-repos", serverUUID)
	if repositoryPath == "" {
		return legacy, nil
	}
	if strings.ContainsAny(repositoryPath, "\\\x00") || strings.Contains(repositoryPath, "://") {
		return "", errors.New("repository path must be a bucket-relative object path")
	}
	for _, segment := range strings.Split(repositoryPath, "/") {
		if segment == ".." {
			return "", errors.New("repository path must not contain parent traversal")
		}
	}

	cleaned := path.Clean(strings.TrimSpace(repositoryPath))
	cleaned = strings.TrimPrefix(cleaned, "/")
	parts := strings.Split(cleaned, "/")
	if len(parts) < 2 || parts[0] != bucket {
		return "", errors.New("repository path bucket does not match S3 credentials")
	}
	root := path.Join(parts[1:]...)
	if root == "." || root == "" || path.Base(root) != serverUUID {
		return "", errors.New("repository path is not scoped to this server")
	}
	return root, nil
}

// Initialize creates the S3 repository if it doesn't exist.
// MAC/decryption errors are surfaced rather than treated as corruption,
// because the dominant cause is a wrong password and the previous
// recovery path silently destroyed legitimate backup history.
func (r *S3Repository) Initialize(ctx context.Context) error {
	exists, err := r.Exists(ctx)
	if err != nil {
		if isDecryptionError(err.Error()) {
			return wrapDecryptionError(err, "repository check", r.repositoryRoot())
		}
		return errors.Wrap(err, "failed to check repository existence")
	}

	if exists {
		r.logger.WithField("bucket", r.s3Config.Bucket).Debug("repository already exists")
		return nil
	}

	return r.initializeFreshRepository(ctx)
}

// initializeFreshRepository creates a new repository (called after backup is complete)
func (r *S3Repository) initializeFreshRepository(ctx context.Context) error {
	r.logger.WithField("server_uuid", r.config.ServerUUID).Info("initializing fresh repository after backup")

	// Initialize fresh repository
	cmd, err := r.buildCommand(ctx, "init")
	if err != nil {
		return errors.Wrap(err, "failed to build init command")
	}

	output, err := cmd.CombinedOutput()
	if err != nil {
		// If init still fails due to existing config, the repository deletion didn't work completely
		if strings.Contains(string(output), "Config file already exists") {
			r.logger.WithFields(log.Fields{
				"server_uuid": r.config.ServerUUID,
				"error":       string(output),
			}).Error("repository config still exists after S3 deletion - S3 cleanup may have failed")
			return errors.New("repository in corrupted state, S3 deletion incomplete")
		}
		return errors.New("S3 repository initialization failed")
	}

	r.logger.WithFields(log.Fields{
		"bucket": r.s3Config.Bucket,
		"root":   r.repositoryRoot(),
	}).Info("S3 repository initialized successfully")

	return nil
}

// Exists checks if the S3 repository exists and is accessible
func (r *S3Repository) Exists(ctx context.Context) (bool, error) {
	cmd, err := r.buildCommand(ctx, "snapshots", "--json")
	if err != nil {
		return false, err
	}

	output, err := cmd.CombinedOutput()
	if err != nil {
		errorOutput := string(output)

		// Repository definitely doesn't exist
		if strings.Contains(errorOutput, "No repository config file found") {
			return false, nil
		}

		// For MAC check failures, the repository exists but we can't access it
		// This indicates a compatibility issue with existing repositories
		if strings.Contains(errorOutput, "MAC check failed") ||
			strings.Contains(errorOutput, "Data decryption failed") {
			return false, errors.New("repository exists but is incompatible with current rustic version - MAC check failed")
		}

		// Wrong password proves that something exists at this root, but the
		// caller still cannot safely operate on it.
		if strings.Contains(errorOutput, "password") ||
			strings.Contains(errorOutput, "No suitable key found") {
			return false, errors.Wrapf(err, "repository exists but password incorrect: %s", errorOutput)
		}

		// Other errors are not evidence of either existence or absence.
		return false, errors.Wrapf(err, "repository access failed: %s", errorOutput)
	}

	// Command succeeded - repository exists and is accessible
	return true, nil
}

func (r *S3Repository) repositoryRoot() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.selectedRoot != "" {
		return r.selectedRoot
	}
	return r.configuredRoot
}

// Info returns S3 repository information
func (r *S3Repository) Info(ctx context.Context) (*RepositoryInfo, error) {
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
func (r *S3Repository) CreateSnapshot(ctx context.Context, path string, tags map[string]string, ignoreFile string) (*Snapshot, error) {
	args := buildBackupArgs(path, tags, ignoreFile)
	cmd, err := r.buildCommand(ctx, args...)
	if err != nil {
		return nil, errors.Wrap(err, "failed to build backup command")
	}

	output, err := cmd.CombinedOutput()
	if err != nil {
		if isDecryptionError(string(output)) {
			return nil, wrapDecryptionError(err, "backup", r.repositoryRoot())
		}
		return nil, errors.New("S3 backup failed")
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
func (r *S3Repository) GetSnapshot(ctx context.Context, id string) (*Snapshot, error) {
	// A targeted Rustic S3 lookup maps absence to the same generic non-zero exit
	// used by endpoint and authentication failures. The shared resolver lists
	// through an authenticated repository read, then distinguishes exact hashes,
	// unique prefixes, historical backup UUID tags, absence, and ambiguity.
	snapshot, err := resolveRepositorySnapshot(ctx, r, id)
	if err != nil {
		return nil, errors.Wrap(err, "failed to resolve repository snapshot")
	}
	return snapshot, nil
}

// ListSnapshots lists all snapshots matching the filter
func (r *S3Repository) ListSnapshots(ctx context.Context, filter map[string]string) ([]*Snapshot, error) {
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
func (r *S3Repository) snapshotExists(ctx context.Context, id string) (bool, error) {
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

// DeleteSnapshot deletes a snapshot by ID with retry mechanism for pruning.
// Idempotent: if the snapshot is already absent, returns nil without invoking forget.
func (r *S3Repository) DeleteSnapshot(ctx context.Context, id string) error {
	snapshot, err := resolveRepositorySnapshot(ctx, r, id)
	if stderrors.Is(err, ErrSnapshotNotFound) {
		r.logger.WithField("snapshot_id", id).Info("snapshot does not exist, nothing to delete")
		return nil
	}
	if err != nil {
		return errors.Wrap(err, "failed to verify snapshot before delete")
	}
	canonicalID := snapshot.ID

	// Try deletion with pruning up to 3 times with 3-minute timeouts
	// Pruning requires scanning repository and deleting unreferenced S3 blobs which can take time
	maxRetries := 3
	timeout := 3 * time.Minute

	for attempt := 1; attempt <= maxRetries; attempt++ {
		r.logger.WithFields(log.Fields{
			"snapshot_id": canonicalID,
			"attempt":     attempt,
			"max_retries": maxRetries,
			"timeout":     timeout,
		}).Info("attempting S3 snapshot deletion with pruning")

		err := r.deleteSnapshotWithTimeout(ctx, canonicalID, timeout)
		if err == nil {
			r.logger.WithField("snapshot_id", canonicalID).Info("S3 snapshot deleted successfully")
			return nil
		}

		// Check if it's a timeout error
		if strings.Contains(err.Error(), "timed out") && attempt < maxRetries {
			r.logger.WithFields(log.Fields{
				"snapshot_id": canonicalID,
				"attempt":     attempt,
				"error":       err.Error(),
			}).Warn("deletion attempt timed out, retrying")
			continue
		}

		// For non-timeout errors or final attempt, return the error
		r.logger.WithFields(log.Fields{
			"snapshot_id": canonicalID,
			"attempt":     attempt,
			"error":       err.Error(),
		}).Error("deletion attempt failed")

		if attempt == maxRetries {
			return errors.Wrapf(err, "failed to delete snapshot after %d attempts", maxRetries)
		}
	}

	return errors.New("deletion failed after all retry attempts")
}

// deleteSnapshotWithTimeout performs a single deletion attempt with the specified timeout
func (r *S3Repository) deleteSnapshotWithTimeout(ctx context.Context, id string, timeout time.Duration) error {
	// Create a timeout context for this specific attempt
	deleteCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Forget the snapshot only — NO --prune. Removing a snapshot is fast and
	// metadata-only; the repack/prune is the expensive step and scales with how
	// much is forgotten, so it's decoupled into the scheduled `rustic prune`
	// maintenance job (panel: p:maintenance:prune-rustic-repos, daily 03:30)
	// instead of blocking — and timing out — the delete.
	cmd, err := r.buildCommand(deleteCtx, "forget", id)
	if err != nil {
		return errors.Wrap(err, "failed to build delete command")
	}

	// Capture output properly by setting up pipes
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	// Start the command and monitor for timeout
	if err := cmd.Start(); err != nil {
		return errors.Wrap(err, "failed to start delete command")
	}

	// Wait for completion or timeout in a goroutine
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()

	// Wait for either completion or timeout
	select {
	case err := <-done:
		if err != nil {
			// Never expose raw rustic errors - they may contain credentials
			r.logger.WithField("snapshot_id", id).WithError(err).Error("snapshot deletion failed")
			return errors.New("failed to delete snapshot")
		}
		return nil
	case <-deleteCtx.Done():
		// Kill the process if it's still running
		if cmd.Process != nil {
			cmd.Process.Kill()
		}
		// Never expose raw rustic errors - they may contain credentials
		r.logger.Error("snapshot deletion timed out")
		return errors.Errorf("snapshot deletion timed out after %v", timeout)
	}
}

// DeleteSnapshots forgets many snapshots with a SINGLE `forget` invocation.
// A complete authenticated listing resolves present targets to canonical IDs
// and skips clean absences, making interrupted batches idempotent. Invalid or
// ambiguous references still fail before Rustic receives a destructive command.
// The forget itself reuses DeleteSnapshot's retry and timeout treatment.
func (r *S3Repository) DeleteSnapshots(ctx context.Context, ids []string) error {
	// Resolve which requested IDs still exist via a single snapshots query.
	existing, err := r.filterExistingSnapshots(ctx, ids)
	if err != nil {
		return errors.Wrap(err, "failed to resolve snapshots before bulk delete")
	}
	if len(existing) == 0 {
		r.logger.Info("no requested snapshots exist, nothing to delete")
		return nil
	}

	// Try the metadata-only batched forget up to 3 times with 3-minute timeouts.
	// Mirrors DeleteSnapshot's retry treatment; storage reclamation is handled
	// separately by the durable prune job.
	maxRetries := 3
	timeout := 3 * time.Minute

	for attempt := 1; attempt <= maxRetries; attempt++ {
		r.logger.WithFields(log.Fields{
			"snapshot_count": len(existing),
			"attempt":        attempt,
			"max_retries":    maxRetries,
			"timeout":        timeout,
		}).Info("attempting batched S3 snapshot deletion")

		err := r.deleteSnapshotsWithTimeout(ctx, existing, timeout)
		if err == nil {
			r.logger.WithField("snapshot_count", len(existing)).Info("batched S3 snapshots deleted successfully")
			return nil
		}

		// Retry only on timeout, same as the single-delete path.
		if strings.Contains(err.Error(), "timed out") && attempt < maxRetries {
			r.logger.WithFields(log.Fields{
				"attempt": attempt,
				"error":   err.Error(),
			}).Warn("batched deletion attempt timed out, retrying")
			continue
		}

		r.logger.WithFields(log.Fields{
			"attempt": attempt,
			"error":   err.Error(),
		}).Error("batched deletion attempt failed")

		if attempt == maxRetries {
			return errors.Wrapf(err, "failed to delete snapshots after %d attempts", maxRetries)
		}
	}

	return errors.New("batched deletion failed after all retry attempts")
}

// filterExistingSnapshots resolves every identifier using a SINGLE
// `snapshots --json` listing. The historical name is retained for nearby
// callers; only clean absence is skipped, while malformed/ambiguous targets and
// repository query failures remain fatal.
func (r *S3Repository) filterExistingSnapshots(ctx context.Context, ids []string) ([]string, error) {
	return resolveRepositorySnapshotIDs(ctx, r, ids)
}

// deleteSnapshotsWithTimeout performs a single batched deletion attempt with
// the specified timeout. Mirrors deleteSnapshotWithTimeout but passes multiple
// snapshot IDs to one metadata-only forget command.
func (r *S3Repository) deleteSnapshotsWithTimeout(ctx context.Context, ids []string, timeout time.Duration) error {
	deleteCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// forget <id1> <id2> … — NO --prune. Forgetting is metadata-only, so even a
	// large batch completes fast and no longer times out. Repack/space
	// reclamation is handled out-of-band by the scheduled `rustic prune` job.
	args := []string{"forget"}
	args = append(args, ids...)

	cmd, err := r.buildCommand(deleteCtx, args...)
	if err != nil {
		return errors.Wrap(err, "failed to build batched delete command")
	}

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		return errors.Wrap(err, "failed to start batched delete command")
	}

	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()

	select {
	case err := <-done:
		if err != nil {
			// Never expose raw rustic errors - they may contain credentials
			r.logger.WithField("snapshot_count", len(ids)).WithError(err).Error("batched snapshot deletion failed")
			return errors.New("failed to delete snapshots")
		}
		return nil
	case <-deleteCtx.Done():
		if cmd.Process != nil {
			cmd.Process.Kill()
		}
		r.logger.Error("batched snapshot deletion timed out")
		return errors.Errorf("batched snapshot deletion timed out after %v", timeout)
	}
}

// Prune performs one safe Rustic maintenance pass for forgotten snapshots.
// Rustic deletion is deliberately two phase: one pass marks unreferenced
// packs, and a later pass (after its keep-delete grace period) removes them.
// The Panel persists and schedules that required follow-up pass. If bucket
// versioning is enabled, the native cleanup also permanently removes versions
// hidden behind delete markers so a successful prune really reclaims storage.
func (r *S3Repository) Prune(ctx context.Context) error {
	timeout := pruneTimeout()
	pruneCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Compatibility root selection is read-only but must happen first: legacy
	// repositories can live under a different IAM-scoped prefix than the newly
	// configured root. Probe the exact repository Rustic will actually prune.
	if err := r.ensureRepositoryRoot(pruneCtx); err != nil {
		return errors.Wrap(err, "failed to resolve S3 repository before prune permission preflight")
	}

	// Fail before Rustic mutates repository metadata when a deployment still
	// uses the older, narrower IAM policy. These read-only probes are separately
	// bounded so an unavailable provider cannot consume the six-hour prune
	// budget without ever starting Rustic. The observed versioning state is
	// reused by post-prune cleanup.
	preflightCtx, preflightCancel := context.WithTimeout(pruneCtx, s3PrunePreflightTimeout)
	preflight, err := r.inspectS3PruneCapabilities(preflightCtx)
	preflightCancel()
	if err != nil {
		return errors.Wrap(err, "S3 prune permission preflight failed before repository mutation")
	}

	cmd, err := r.buildCommand(pruneCtx, "prune")
	if err != nil {
		return errors.Wrap(err, "failed to build prune command")
	}

	// Prune output is not consumed. Discard it instead of retaining an
	// attacker/provider-controlled stream in RAM for a potentially multi-hour
	// command. Exit failures are deliberately reported without raw Rustic
	// diagnostics because profiles may contain repository credentials.
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard

	if err := cmd.Start(); err != nil {
		return errors.Wrap(err, "failed to start prune command")
	}

	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()

	select {
	case err := <-done:
		// Rustic no longer needs its timeout context. Native S3 cleanup receives
		// a fresh budget below, still bounded by the caller's parent context.
		cancel()
		if err != nil {
			r.logger.WithError(err).Error("repository prune failed")
			return errors.New("failed to prune repository")
		}
		cleanupTimeout := pruneCleanupTimeout()
		cleanupCtx, cleanupCancel := context.WithTimeout(ctx, cleanupTimeout)
		defer cleanupCancel()
		if err := r.purgePrunedObjectVersionsWithState(cleanupCtx, preflight.versioning); err != nil {
			// Do not attach the provider-controlled error: S3-compatible services
			// may reflect endpoint or credential material into their response text.
			r.logger.Error("repository prune could not permanently reclaim S3 objects; verify provider health and cleanup IAM permissions, then retry prune")
			if cleanupCtx.Err() == context.DeadlineExceeded {
				return errors.Errorf("failed to reclaim versioned S3 objects after prune: cleanup timed out after %s", cleanupTimeout)
			}
			// S3 exposes no read-only API that proves DeleteObjectVersion or
			// AbortMultipartUpload authorization. Listing permissions were proved
			// before mutation above, but these write permissions can only fail here.
			// Rustic prune is idempotent and the durable prune job is retry-safe, so
			// make the required operator action unambiguous.
			return errors.New("Rustic prune completed but S3 reclamation failed; verify provider health and s3:DeleteObjectVersion and s3:AbortMultipartUpload permissions, then retry prune")
		}
		r.logger.Info("repository pruned")
		return nil
	case <-pruneCtx.Done():
		if cmd.Process != nil {
			cmd.Process.Kill()
		}
		r.logger.Error("repository prune timed out")
		return errors.Errorf("repository prune timed out after %s", timeout)
	}
}

// GetRepositorySize returns the total size of the repository in bytes
func (r *S3Repository) GetRepositorySize(ctx context.Context) (int64, error) {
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

	r.logger.WithField("total_size_bytes", totalSize).Info("S3 repository size retrieved")
	return totalSize, nil
}

// GetSnapshotSizes returns the actual size of each snapshot in the repository
func (r *S3Repository) GetSnapshotSizes(ctx context.Context) (map[string]int64, error) {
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

	r.logger.WithField("snapshot_count", len(snapshotSizes)).Info("S3 snapshot sizes retrieved")
	return snapshotSizes, nil
}

// RestoreSnapshot restores a snapshot to the target path
func (r *S3Repository) RestoreSnapshot(ctx context.Context, snapshotID string, targetPath string, sourcePath string) error {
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
		return errors.Errorf("S3 restore failed: %s", summary)
	}

	return nil
}

// streamSnapshotTarGz asks rustic to reconstruct the selected S3 snapshot
// directly as a gzip-compressed tar stream. No full restore is written to the
// daemon's temporary filesystem before the response begins.
func (r *S3Repository) streamSnapshotTarGz(ctx context.Context, target string, writer io.Writer) error {
	cmd, err := r.buildCommand(ctx, rusticDumpArgs(target)...)
	if err != nil {
		return errors.Wrap(err, "failed to build rustic archive command")
	}
	return streamRusticCommand(ctx, cmd, writer)
}

// streamSnapshotTar emits Rustic's raw S3-backed tar stream. The experimental
// HTTP path compresses it with Elytra's bounded parallel gzip encoder.
func (r *S3Repository) streamSnapshotTar(ctx context.Context, target string, writer io.Writer) error {
	cmd, err := r.buildCommand(ctx, rusticDumpTarArgs(target)...)
	if err != nil {
		return errors.Wrap(err, "failed to build rustic tar command")
	}
	return streamRusticCommand(ctx, cmd, writer)
}

func (r *S3Repository) snapshotRestoreMetadata(ctx context.Context, snapshotID, sourcePath string) (int64, int64, error) {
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

// Destroy permanently purges all current objects, historical versions, delete
// markers, and incomplete uploads from both validated server-scoped roots via
// the native S3 API. Explicit repository destruction is authoritative and must
// not depend on Rustic being able to decrypt or parse repository metadata: a
// wrong password, corrupt index, split legacy/configured history, or missing
// Rustic binary must not prevent an otherwise authorized delete-all request
// from erasing the exact server prefixes.
func (r *S3Repository) Destroy(ctx context.Context) error {
	r.logger.WithFields(log.Fields{
		"configured_root": r.configuredRoot,
		"legacy_root":     r.legacyRoot,
	}).Info("destroying S3 repository with native exact-prefix purge")

	if err := r.purgeRepositoryObjects(ctx); err != nil {
		return errors.Wrap(err, "failed to permanently purge S3 repository objects")
	}
	r.logger.Info("S3 repository and all object versions destroyed successfully")
	return nil
}

// rusticS3RepositoryIsAbsent is intentionally narrow. It is used only while
// probing configured versus legacy roots: generic 404, authentication,
// transport, password, and corruption failures are not proof of absence.
func rusticS3RepositoryIsAbsent(output string) bool {
	lower := strings.ToLower(output)
	return strings.Contains(lower, "no repository config file found") ||
		strings.Contains(lower, "repository does not exist")
}

// Check runs `rustic check` against the repository to detect corruption.
func (r *S3Repository) Check(ctx context.Context, opts CheckOptions) (*CheckResult, error) {
	args, mode := buildCheckArgs(opts)
	cmd, err := r.buildCommand(ctx, args...)
	if err != nil {
		return nil, errors.Wrap(err, "failed to build check command")
	}
	return runCheckCommand(cmd, mode, r.logger), nil
}

// Close cleans up temporary files and directories
func (r *S3Repository) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.readProxy != nil {
		_ = r.readProxy.Close()
	}

	if r.tempDir != "" {
		if err := os.RemoveAll(r.tempDir); err != nil {
			r.logger.WithError(err).Error("failed to remove S3 temp directory")
			return err
		}
		r.tempDir = ""
		r.configFile = ""
	}

	return nil
}

// createConfigFile creates the rustic configuration file for S3
func (r *S3Repository) createConfigFile() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Only create once
	if r.tempDir != "" {
		return nil
	}

	// Create and durably mark a private temp directory before writing any
	// credential-bearing profiles. Startup cleanup can then distinguish stale
	// Elytra state from unrelated or operator-owned temporary data.
	tempDir, err := createRusticS3ProfileDirectory()
	if err != nil {
		return errors.Wrap(err, "failed to create temp directory")
	}

	// Keep immutable profiles for both roots. Commands can safely run in
	// parallel because compatibility selection never rewrites a live profile.
	configuredProfile := "elytra-configured"
	configuredFile := filepath.Join(tempDir, configuredProfile+".toml")
	if err := r.createConfigFileAtPath(configuredFile, r.configuredRoot); err != nil {
		os.RemoveAll(tempDir)
		return errors.Wrap(err, "failed to create configured-root profile")
	}
	legacyProfile := configuredProfile
	if r.legacyRoot != r.configuredRoot {
		legacyProfile = "elytra-legacy"
		legacyFile := filepath.Join(tempDir, legacyProfile+".toml")
		if err := r.createConfigFileAtPath(legacyFile, r.legacyRoot); err != nil {
			os.RemoveAll(tempDir)
			return errors.Wrap(err, "failed to create legacy-root profile")
		}
	}

	r.tempDir = tempDir
	r.configFile = configuredFile
	r.configuredProfile = configuredProfile
	r.legacyProfile = legacyProfile
	if r.rootResolved {
		r.selectedProfile = configuredProfile
	}
	return nil
}

// createConfigFileAtPath creates a rustic config file at the specified path with given repository root
func (r *S3Repository) createConfigFileAtPath(configPath, repoRoot string) error {
	// Validate inputs
	if configPath == "" {
		return errors.New("config path cannot be empty")
	}
	if repoRoot == "" {
		return errors.New("repository root cannot be empty")
	}
	if r.s3Config == nil {
		return errors.New("S3 configuration is missing")
	}
	endpoint, err := rusticS3Endpoint(r.s3Config.Endpoint, r.s3Config.DisableSSL)
	if err != nil {
		return errors.Wrap(err, "invalid S3 endpoint")
	}

	if r.readProxy != nil {
		endpoint = r.readProxy.endpoint
	}

	file, err := os.OpenFile(configPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, SecureFileMode)
	if err != nil {
		return errors.Wrap(err, "failed to create config file")
	}
	defer file.Close()

	// Generate config content with proper escaping
	configContent := fmt.Sprintf(`[repository]
repository = "opendal:s3"
password = "%s"

[repository.options]
bucket = "%s"
root = "%s"
access_key_id = "%s"
secret_access_key = "%s"
region = "%s"
`,
		escapeTomlString(r.config.Password),
		escapeTomlString(r.s3Config.Bucket),
		escapeTomlString(repoRoot),
		escapeTomlString(r.s3Config.AccessKeyID),
		escapeTomlString(r.s3Config.SecretAccessKey),
		escapeTomlString(r.s3Config.Region))

	// Add optional fields with validation
	if r.s3Config.SessionToken != "" {
		configContent += fmt.Sprintf(`session_token = "%s"
`, escapeTomlString(r.s3Config.SessionToken))
	}

	if endpoint != "" {
		configContent += fmt.Sprintf(`endpoint = "%s"
`, escapeTomlString(endpoint))
	}

	if r.s3Config.ForcePathStyle || r.readProxy != nil {
		configContent += `enable_virtual_host_style = "false"
`
	}

	// Write config content
	if _, err := file.WriteString(configContent); err != nil {
		return errors.Wrap(err, "failed to write config file")
	}

	return nil
}

func rusticS3Endpoint(raw string, disableSSL bool) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", nil
	}
	endpoint, secure, err := normalizeS3PurgeEndpoint(raw, disableSSL)
	if err != nil {
		return "", err
	}
	scheme := "http"
	if secure {
		scheme = "https"
	}
	return scheme + "://" + endpoint, nil
}

// escapeTomlString escapes special characters in TOML strings
func escapeTomlString(s string) string {
	// Replace backslashes and quotes to prevent TOML injection
	s = strings.ReplaceAll(s, "\\", "\\\\")
	s = strings.ReplaceAll(s, "\"", "\\\"")
	s = strings.ReplaceAll(s, "\n", "\\n")
	s = strings.ReplaceAll(s, "\r", "\\r")
	s = strings.ReplaceAll(s, "\t", "\\t")
	return s
}

// buildCommand builds a rustic command for S3 repository
func (r *S3Repository) buildCommand(ctx context.Context, args ...string) (*exec.Cmd, error) {
	if err := r.ensureRepositoryRoot(ctx); err != nil {
		return nil, err
	}
	r.mu.RLock()
	profile := r.selectedProfile
	r.mu.RUnlock()
	return r.buildCommandForProfile(ctx, profile, args...)
}

// ensureRepositoryRoot selects one repository without copying or moving data.
// A custom configured root wins only when it is the sole existing repository;
// the historical hard-coded root is used only when the configured root is
// cleanly absent. Split repositories and ambiguous access failures fail closed.
func (r *S3Repository) ensureRepositoryRoot(ctx context.Context) error {
	r.resolutionMu.Lock()
	defer r.resolutionMu.Unlock()

	r.mu.RLock()
	resolved := r.rootResolved
	configuredRoot := r.configuredRoot
	legacyRoot := r.legacyRoot
	configuredProfile := r.configuredProfile
	legacyProfile := r.legacyProfile
	r.mu.RUnlock()
	if resolved {
		return nil
	}

	configuredExists, err := r.probeRepositoryProfile(ctx, configuredProfile)
	if err != nil {
		return errors.Wrap(err, "configured S3 repository could not be inspected")
	}
	legacyExists, err := r.probeRepositoryProfile(ctx, legacyProfile)
	if err != nil {
		return errors.Wrap(err, "legacy S3 repository could not be inspected")
	}

	selectedRoot, selectionErr := selectS3RepositoryRoot(configuredRoot, legacyRoot, configuredExists, legacyExists)
	if selectionErr != nil {
		return selectionErr
	}
	selectedProfile := configuredProfile
	if selectedRoot == legacyRoot {
		selectedProfile = legacyProfile
	}

	r.mu.Lock()
	r.selectedRoot = selectedRoot
	r.selectedProfile = selectedProfile
	r.rootResolved = true
	r.mu.Unlock()

	if selectedRoot == legacyRoot && configuredRoot != legacyRoot {
		r.logger.WithFields(log.Fields{
			"configured_root": configuredRoot,
			"legacy_root":     legacyRoot,
		}).Warn("using legacy S3 repository root; no objects were migrated")
	}
	return nil
}

func selectS3RepositoryRoot(configuredRoot, legacyRoot string, configuredExists, legacyExists bool) (string, error) {
	if configuredRoot == legacyRoot {
		return configuredRoot, nil
	}
	if configuredExists && legacyExists {
		return "", errors.New("both configured and legacy S3 repositories exist; refusing to choose between split backup histories")
	}
	if legacyExists {
		return legacyRoot, nil
	}
	return configuredRoot, nil
}

// probeRepositoryProfile returns false only for rustic's explicit
// repository-config absence. Authentication, endpoint, transport, password,
// and repository-corruption failures remain errors and cannot trigger fallback.
func (r *S3Repository) probeRepositoryProfile(ctx context.Context, profile string) (bool, error) {
	cmd, err := r.buildCommandForProfile(ctx, profile, "snapshots", "--json")
	if err != nil {
		return false, err
	}
	// This probe is part of the first command on an unresolved S3 repository,
	// including restore. A repository with a very large snapshot listing must
	// not make root selection buffer unbounded JSON in daemon memory.
	output, runErr := runRusticWithBoundedDiagnostics(cmd)
	if runErr == nil {
		return true, nil
	}
	if rusticS3RepositoryIsAbsent(output) {
		return false, nil
	}
	return false, errors.Wrap(runErr, "rustic repository probe failed")
}

func (r *S3Repository) buildCommandForProfile(ctx context.Context, profile string, args ...string) (*exec.Cmd, error) {
	binaryPath, err := getRusticBinary()
	if err != nil {
		return nil, err
	}

	// Get the temp directory containing the config file
	r.mu.RLock()
	tempDir := r.tempDir
	r.mu.RUnlock()

	if tempDir == "" || profile == "" {
		return nil, errors.New("config file not initialized")
	}

	// Create command with the immutable profile in the repository temp dir.
	profileArgs := append([]string{"--use-profile", profile}, args...)
	cmd := exec.CommandContext(ctx, binaryPath, profileArgs...)

	// Set environment
	cmd.Env = os.Environ()
	// Note: Password is set in config file, not environment variable
	// to avoid conflicts with config file password

	// Set cache directory
	if cacheDir := getCacheDir(); cacheDir != "" {
		cmd.Env = append(cmd.Env, fmt.Sprintf("RUSTIC_CACHE_DIR=%s", cacheDir))
	}
	if r.s3Config.CACertPath != "" {
		// Rustic/OpenDAL ultimately uses the process TLS trust store. Propagate the
		// Panel-provided CA path to both common consumers so custom S3 endpoints
		// behave the same during ordinary backup work and native deletion cleanup.
		cmd.Env = append(cmd.Env,
			fmt.Sprintf("SSL_CERT_FILE=%s", r.s3Config.CACertPath),
			fmt.Sprintf("AWS_CA_BUNDLE=%s", r.s3Config.CACertPath),
		)
	}

	// IMPORTANT: Set working directory to temp directory containing config file
	// This allows rustic to find ./elytra.toml in the current directory
	cmd.Dir = tempDir

	return cmd, nil
}

// isDecryptionError reports whether the given rustic CLI output indicates a
// MAC or decryption failure. The typical causes are a wrong repository
// password or a rustic binary version mismatch with the repository on disk.
func isDecryptionError(output string) bool {
	return strings.Contains(output, "MAC check failed") ||
		strings.Contains(output, "Data decryption failed") ||
		strings.Contains(output, "incompatible with current rustic version")
}

// wrapDecryptionError annotates a rustic decryption error with operator-
// actionable context. It states explicitly that the S3 repository has not
// been modified, so an operator triaging the failure knows nothing was
// destroyed in response to the error.
func wrapDecryptionError(err error, op, repositoryRoot string) error {
	return errors.Wrapf(err,
		"rustic %s failed for %s: if this is a 'MAC check failed' or "+
			"'Data decryption failed' error, the repository password is likely incorrect "+
			"or the rustic binary version has changed since the repo was created. "+
			"The repository has NOT been modified. Verify the panel's stored repository "+
			"password and rustic binary version, then retry. To intentionally start fresh, "+
			"manually delete the %s prefix from the bucket and retry",
		op, repositoryRoot, repositoryRoot)
}
