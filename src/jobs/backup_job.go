package jobs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/google/uuid"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/backup"
)

// BackupCreateJob handles backup creation operations
type BackupCreateJob struct {
	id            string
	serverID      string
	backupUUID    string
	adapterType   string
	ignore        string
	name          string
	context       map[string]interface{}
	progress      int
	message       string
	serverManager *server.Manager
	client        remote.Client
}

// BackupDeleteJob handles backup deletion operations
type BackupDeleteJob struct {
	id            string
	serverID      string
	backupUUID    string
	snapshotID    string // For rustic backups, use this instead of UUID lookup
	adapterType   string
	progress      int
	message       string
	serverManager *server.Manager
	client        remote.Client
}

// BackupRestoreJob handles backup restoration operations
type BackupRestoreJob struct {
	id                string
	serverID          string
	backupUUID        string
	snapshotID        string // For rustic backups, use this instead of UUID lookup
	adapterType       string
	truncateDirectory bool
	downloadURL       string
	progress          int
	message           string
	serverManager     *server.Manager
	client            remote.Client
}

// NewBackupCreateJob creates a new backup creation job
func NewBackupCreateJob(data map[string]interface{}, serverManager *server.Manager, client remote.Client) (Job, error) {
	serverID, ok := data["server_id"].(string)
	if !ok || serverID == "" {
		return nil, fmt.Errorf("server_id is required")
	}

	backupUUID, ok := data["backup_uuid"].(string)
	if !ok || backupUUID == "" {
		return nil, fmt.Errorf("backup_uuid is required")
	}

	adapterType, _ := data["adapter_type"].(string)
	if adapterType == "" {
		adapterType = "rustic_local" // default
	}

	ignore, _ := data["ignore"].(string)
	name, _ := data["name"].(string)
	context, _ := data["context"].(map[string]interface{})

	return &BackupCreateJob{
		id:            uuid.New().String(),
		serverID:      serverID,
		backupUUID:    backupUUID,
		adapterType:   adapterType,
		ignore:        ignore,
		name:          name,
		context:       context,
		progress:      0,
		message:       "Backup creation queued",
		serverManager: serverManager,
		client:        client,
	}, nil
}

// NewBackupDeleteJob creates a new backup deletion job
func NewBackupDeleteJob(data map[string]interface{}, serverManager *server.Manager, client remote.Client) (Job, error) {
	serverID, ok := data["server_id"].(string)
	if !ok || serverID == "" {
		return nil, fmt.Errorf("server_id is required")
	}

	backupUUID, ok := data["backup_uuid"].(string)
	if !ok || backupUUID == "" {
		return nil, fmt.Errorf("backup_uuid is required")
	}

	adapterType, _ := data["adapter_type"].(string)
	if adapterType == "" {
		return nil, fmt.Errorf("adapter_type is required for deletion")
	}

	// Extract snapshot_id from data for rustic backups
	snapshotID, _ := data["snapshot_id"].(string)

	return &BackupDeleteJob{
		id:            uuid.New().String(),
		serverID:      serverID,
		backupUUID:    backupUUID,
		snapshotID:    snapshotID,
		adapterType:   adapterType,
		progress:      0,
		message:       "Backup deletion queued",
		serverManager: serverManager,
		client:        client,
	}, nil
}

// NewBackupRestoreJob creates a new backup restoration job
func NewBackupRestoreJob(data map[string]interface{}, serverManager *server.Manager, client remote.Client) (Job, error) {
	serverID, ok := data["server_id"].(string)
	if !ok || serverID == "" {
		return nil, fmt.Errorf("server_id is required")
	}

	backupUUID, ok := data["backup_uuid"].(string)
	if !ok || backupUUID == "" {
		return nil, fmt.Errorf("backup_uuid is required")
	}

	adapterType, _ := data["adapter_type"].(string)
	if adapterType == "" {
		return nil, fmt.Errorf("adapter_type is required for restoration")
	}

	truncateDirectory, _ := data["truncate_directory"].(bool)
	downloadURL, _ := data["download_url"].(string)

	// Extract snapshot_id from data for rustic backups
	snapshotID, _ := data["snapshot_id"].(string)

	return &BackupRestoreJob{
		id:                uuid.New().String(),
		serverID:          serverID,
		backupUUID:        backupUUID,
		snapshotID:        snapshotID,
		adapterType:       adapterType,
		truncateDirectory: truncateDirectory,
		downloadURL:       downloadURL,
		progress:          0,
		message:           "Backup restoration queued",
		serverManager:     serverManager,
		client:            client,
	}, nil
}

// BackupCreateJob implementation
func (j *BackupCreateJob) GetID() string      { return j.id }
func (j *BackupCreateJob) GetType() string    { return "backup_create" }
func (j *BackupCreateJob) GetProgress() int   { return j.progress }
func (j *BackupCreateJob) GetMessage() string { return j.message }

// WebSocketJob interface implementation for real-time backup status updates
func (j *BackupCreateJob) GetServerID() string           { return j.serverID }
func (j *BackupCreateJob) GetWebSocketEventType() string { return "backup.status" }
func (j *BackupCreateJob) GetWebSocketEventData() map[string]interface{} {
	return map[string]interface{}{
		"backup_uuid": j.backupUUID,
		"operation":   "create",
		"adapter":     j.adapterType,
		"name":        j.name,
	}
}

func (j *BackupCreateJob) Validate() error {
	if j.serverID == "" {
		return fmt.Errorf("server_id is required")
	}
	if j.backupUUID == "" {
		return fmt.Errorf("backup_uuid is required")
	}
	return nil
}

func (j *BackupCreateJob) Execute(ctx context.Context, reporter ProgressReporter) (interface{}, error) {
	logger := log.WithFields(log.Fields{
		"job_id":      j.id,
		"server_id":   j.serverID,
		"backup_uuid": j.backupUUID,
		"adapter":     j.adapterType,
	})

	reporter.ReportProgress(10, "Locating server...")

	s, exists := j.serverManager.Get(j.serverID)
	if !exists {
		return nil, errors.New("server not found: " + j.serverID)
	}

	lease, err := j.serverManager.AcquireBackupLeaseContext(ctx, j.serverID)
	if err != nil {
		return nil, errors.Wrap(err, "failed to acquire backup repository lease")
	}
	defer lease.Release()

	logger.Debug("acquired backup operation lock for server")

	reporter.ReportProgress(20, "Initializing backup adapter...")

	var adapter backup.BackupInterface
	switch backup.AdapterType(j.adapterType) {
	case backup.RusticLocalAdapter:
		rusticConfig, err := j.client.GetServerRusticConfig(ctx, s.ID(), "local")
		if err != nil {
			return nil, errors.Wrap(err, "failed to get server rustic config")
		}
		adapter = backup.NewRusticWithServerPath(j.client, s.ID(), j.backupUUID, j.ignore, "local", nil, rusticConfig.RepositoryPassword, rusticConfig.RepositoryPath)
	case backup.RusticS3Adapter:
		rusticConfig, err := j.client.GetServerRusticConfig(ctx, s.ID(), "s3")
		if err != nil {
			return nil, errors.Wrap(err, "failed to get server rustic config")
		}
		adapter = backup.NewRusticWithServerPath(j.client, s.ID(), j.backupUUID, j.ignore, "s3", rusticConfig.S3Credentials, rusticConfig.RepositoryPassword, rusticConfig.RepositoryPath)
	default:
		return nil, errors.New("unsupported backup adapter: " + j.adapterType)
	}

	if j.context != nil {
		adapter.WithLogContext(j.context)
	}

	reporter.ReportProgress(30, "Starting backup generation...")

	logger.Info("starting backup generation")

	result, err := j.performBackupWithProgress(ctx, reporter, s, adapter)
	if err != nil {
		logger.WithError(err).Error("backup generation failed")
		return nil, errors.Wrap(err, "backup generation failed")
	}

	// Don't report progress 100 here - let the job manager do it with the result
	// This prevents a race condition where progress 100 is sent before the result is ready

	logger.Info("backup generation completed successfully")
	return result, nil
}

// performBackupWithProgress performs a backup while reporting progress
func (j *BackupCreateJob) performBackupWithProgress(ctx context.Context, reporter ProgressReporter, s *server.Server, adapter backup.BackupInterface) (map[string]interface{}, error) {
	// Ensure the rustic backup's repository (and its temp dir holding S3 creds)
	// is cleaned up on every return path, including when Generate() fails below,
	// instead of waiting for the GC finalizer. Generate() no longer closes it.
	rusticBackup, isRustic := adapter.(*backup.RusticBackup)
	if !isRustic {
		return nil, errors.New("durable backup creation requires a rustic adapter")
	}
	defer rusticBackup.Close()

	durable, err := requireDurableOperationReporter(reporter)
	if err != nil {
		return nil, err
	}
	evidence := RusticCreateEvidence{
		ServerID: s.ID(), BackupUUID: j.backupUUID, Adapter: j.adapterType, SourcePath: s.Filesystem().Path(),
	}
	prepareOperation := func() error {
		now := time.Now().UTC()
		return durable.PrepareOperation(OperationCheckpoint{
			Version: operationCheckpointVersion, Kind: OperationRusticCreate, Phase: OperationPrepared,
			PreparedAt: now, UpdatedAt: now, Create: &evidence,
		})
	}

	repository := rusticBackup.GetRepository()
	if repository == nil {
		return nil, errors.New("rustic repository is unavailable")
	}
	// Preflight every execution by the stable Panel backup UUID. This turns a
	// replay after an interrupted terminal-state write into a lookup rather than
	// a second snapshot with the same logical identity.
	if err := repository.Initialize(ctx); err != nil {
		return nil, errors.Wrap(err, "failed to initialize repository for create preflight")
	}
	existing, err := observeRusticCreate(ctx, repository, evidence)
	if err != nil {
		return nil, errors.Wrap(err, "failed to preflight existing backup snapshot")
	}
	if len(existing) > 1 {
		return nil, errors.New("multiple rustic snapshots already match this backup UUID; refusing to create another")
	}
	if len(existing) == 1 {
		decision, err := ReconcileRusticCreate(evidence, existing)
		if err != nil {
			return nil, err
		}
		if decision.Disposition != RecoveryCompleted {
			return nil, errors.New("existing snapshot could not be reconciled safely")
		}
		// Claiming a previously committed snapshot is itself a durable success
		// path. Persist the identity immediately before recording its result.
		if err := prepareOperation(); err != nil {
			return nil, errors.Wrap(err, "failed to persist recovered backup creation checkpoint")
		}
		if err := durable.CommitOperation(decision.Result); err != nil {
			return nil, errors.Wrap(err, "failed to persist recovered backup creation result")
		}
		return addRepositorySizeToResult(ctx, repository, decision.Result, "backup creation"), nil
	}

	ignored := adapter.Ignored()
	if ignored == "" {
		reporter.ReportProgress(35, "Reading server ignore patterns...")
		if i, err := s.GetServerwideIgnoredFiles(); err != nil {
			log.WithField("server", s.ID()).WithField("error", err).Warn("failed to get server-wide ignored files")
		} else {
			ignored = i
		}
	}

	// Everything above this point is read-only (apart from harmless repository
	// initialization). Persist the ambiguous-operation marker only at the actual
	// snapshot mutation boundary, so deterministic preflight failures can report
	// a terminal failure instead of entering recovery forever.
	if err := prepareOperation(); err != nil {
		return nil, errors.Wrap(err, "failed to persist backup creation checkpoint")
	}

	reporter.ReportProgress(40, "Generating backup archive...")

	ad, err := adapter.Generate(ctx, s.Filesystem(), ignored)
	if err != nil {
		return nil, err
	}

	reporter.ReportProgress(80, "Finalizing backup...")

	result := map[string]interface{}{
		"checksum":    ad.Checksum,
		"snapshot_id": ad.SnapshotId,
		"adapter":     j.adapterType,
		"successful":  true,
		"size":        ad.Size, // Always include individual backup size (DataAdded for rustic, full size for legacy)
	}
	// The rustic command has committed the snapshot. Persist the exact essential
	// result before repository-size accounting or any other optional work.
	if err := durable.CommitOperation(result); err != nil {
		return nil, errors.Wrap(err, "failed to persist backup creation result")
	}

	// For rustic backups, also return total repository size
	adapterType := backup.AdapterType(j.adapterType)

	if adapterType == backup.RusticLocalAdapter || adapterType == backup.RusticS3Adapter {
		reporter.ReportProgress(90, "Calculating repository size...")

		addRepositorySizeToResult(ctx, repository, result, "backup creation")
	}

	return result, nil
}

// BackupDeleteJob implementation
func (j *BackupDeleteJob) GetID() string      { return j.id }
func (j *BackupDeleteJob) GetType() string    { return "backup_delete" }
func (j *BackupDeleteJob) GetProgress() int   { return j.progress }
func (j *BackupDeleteJob) GetMessage() string { return j.message }

// WebSocketJob interface implementation for real-time backup status updates
func (j *BackupDeleteJob) GetServerID() string           { return j.serverID }
func (j *BackupDeleteJob) GetWebSocketEventType() string { return "backup.status" }
func (j *BackupDeleteJob) GetWebSocketEventData() map[string]interface{} {
	return map[string]interface{}{
		"backup_uuid": j.backupUUID,
		"operation":   "delete",
		"adapter":     j.adapterType,
	}
}

func (j *BackupDeleteJob) Validate() error {
	if j.serverID == "" {
		return fmt.Errorf("server_id is required")
	}
	if j.backupUUID == "" {
		return fmt.Errorf("backup_uuid is required")
	}
	if j.adapterType == "" {
		return fmt.Errorf("adapter_type is required")
	}
	if !validRecoverySnapshotID(j.snapshotID) {
		return fmt.Errorf("a valid snapshot_id is required")
	}
	return nil
}

func (j *BackupDeleteJob) Execute(ctx context.Context, reporter ProgressReporter) (interface{}, error) {
	logger := log.WithFields(log.Fields{
		"job_id":      j.id,
		"server_id":   j.serverID,
		"backup_uuid": j.backupUUID,
		"adapter":     j.adapterType,
	})

	reporter.ReportProgress(10, "Locating server...")

	s, exists := j.serverManager.Get(j.serverID)
	if !exists {
		return nil, errors.New("server not found: " + j.serverID)
	}

	lease, err := j.serverManager.AcquireBackupLeaseContext(ctx, j.serverID)
	if err != nil {
		return nil, errors.Wrap(err, "failed to acquire backup repository lease")
	}
	defer lease.Release()

	logger.Debug("acquired backup operation lock for server")
	logger.Info("executing backup delete job")
	durable, err := requireDurableOperationReporter(reporter)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	if err := durable.PrepareOperation(OperationCheckpoint{
		Version: operationCheckpointVersion, Kind: OperationRusticDelete, Phase: OperationPrepared,
		PreparedAt: now, UpdatedAt: now,
		Delete: &RusticDeleteEvidence{ServerID: s.ID(), BackupUUID: j.backupUUID, SnapshotID: j.snapshotID, Adapter: j.adapterType},
	}); err != nil {
		return nil, errors.Wrap(err, "failed to persist backup deletion checkpoint")
	}

	switch backup.AdapterType(j.adapterType) {
	case backup.RusticLocalAdapter:
		return j.deleteRusticLocalBackup(ctx, reporter, durable, s, logger)

	case backup.RusticS3Adapter:
		return j.deleteRusticS3Backup(ctx, reporter, durable, s, logger)

	default:
		return nil, errors.New("unsupported backup adapter type: " + j.adapterType)
	}
}

// deleteRusticLocalBackup deletes a rustic local backup
func (j *BackupDeleteJob) deleteRusticLocalBackup(ctx context.Context, reporter ProgressReporter, durable DurableOperationReporter, s *server.Server, logger *log.Entry) (map[string]interface{}, error) {
	reporter.ReportProgress(30, "Getting rustic local configuration...")

	rusticConfig, err := j.client.GetServerRusticConfig(ctx, s.ID(), "local")
	if err != nil {
		return nil, errors.Wrap(err, "failed to get server rustic config")
	}

	reporter.ReportProgress(50, "Locating rustic local backup...")

	rusticBackup, err := backup.LocateRusticBySnapshotIDContext(ctx, j.client, s.ID(), j.snapshotID, "local", nil, rusticConfig.RepositoryPassword, rusticConfig.RepositoryPath)
	if err != nil {
		logger.WithError(err).Warn("LocateRusticBySnapshotID failed - snapshot may already be deleted")

		// Only a typed repository not-found response is idempotent. A generic
		// rustic exit status can also mean auth, network, or corruption failure.
		if snapshotLookupIsMissing(err) {
			logger.Info("Snapshot already deleted - treating as successful deletion for idempotent cleanup")

			// Still need to calculate repository size even though snapshot was already deleted
			reporter.ReportProgress(90, "Calculating repository size...")

			result := map[string]interface{}{
				"deleted":         true,
				"type":            "rustic_local",
				"successful":      true,
				"already_deleted": true,
			}
			if err := durable.CommitOperation(result); err != nil {
				return nil, errors.Wrap(err, "failed to persist idempotent local deletion result")
			}

			// Create repository directly to calculate size
			config := backup.Config{
				ServerUUID: s.ID(),
				Password:   rusticConfig.RepositoryPassword,
				BackupType: "local",
				LocalPath:  rusticConfig.RepositoryPath,
			}

			repository, repoErr := backup.NewLocalRepository(config)
			if repoErr != nil {
				return nil, errors.Wrap(repoErr, "failed to open rustic local repository after idempotent delete")
			}
			if repository == nil {
				return nil, errors.New("failed to open rustic local repository after idempotent delete")
			}
			defer repository.Close()

			sizeCalculationCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()

			repoSize, sizeErr := repository.GetRepositorySize(sizeCalculationCtx)
			if sizeErr != nil {
				logger.WithError(sizeErr).Warn("Failed to get repository size after already-deleted snapshot")
				result["repository_size_error"] = sizeErr.Error()
			} else {
				result["repository_size"] = repoSize
				logger.WithField("repository_size_bytes", repoSize).Info("Repository size retrieved after already-deleted snapshot")
			}

			reporter.ReportProgress(100, "Backup already deleted - cleanup successful")
			return result, nil
		}

		return nil, errors.Wrap(err, "failed to locate rustic local backup")
	}

	// Ensure cleanup happens on completion or failure
	defer rusticBackup.Close()

	// Get the repository reference - no longer need to capture before Remove() since we don't close early
	repository := rusticBackup.GetRepository()

	reporter.ReportProgress(70, "Deleting rustic local backup...")

	if removeErr := rusticBackup.RemoveContext(ctx); removeErr != nil {
		return nil, errors.Wrap(removeErr, "failed to delete rustic local backup")
	}

	reporter.ReportProgress(90, "Calculating repository size...")

	// Get repository size after deletion
	logger.Info("retrieving repository size after local deletion")

	result := map[string]interface{}{
		"deleted":    true,
		"type":       "rustic_local",
		"successful": true,
	}
	if err := durable.CommitOperation(result); err != nil {
		return nil, errors.Wrap(err, "failed to persist local deletion result")
	}

	if repository != nil {
		sizeCalculationCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		repoSize, sizeErr := repository.GetRepositorySize(sizeCalculationCtx)
		if sizeErr != nil {
			logger.WithError(sizeErr).Warn("Failed to get repository size after local deletion")
			result["repository_size_error"] = sizeErr.Error()
		} else {
			result["repository_size"] = repoSize
			logger.WithField("repository_size_bytes", repoSize).Info("Repository size retrieved after local deletion")
		}
	} else {
		logger.Warn("repository was nil after Remove() call - skipping size calculation")
	}

	reporter.ReportProgress(100, "Backup deleted successfully")

	logger.Info("successfully deleted rustic local backup")
	return result, nil
}

// deleteRusticS3Backup deletes a rustic S3 backup
func (j *BackupDeleteJob) deleteRusticS3Backup(ctx context.Context, reporter ProgressReporter, durable DurableOperationReporter, s *server.Server, logger *log.Entry) (map[string]interface{}, error) {
	reporter.ReportProgress(30, "Getting rustic S3 configuration...")

	rusticS3Config, err := j.client.GetServerRusticConfig(ctx, s.ID(), "s3")
	if err != nil {
		logger.WithError(err).Error("Failed to get server rustic config")
		return nil, errors.Wrap(err, "failed to get server rustic S3 config")
	}

	if rusticS3Config.S3Credentials == nil {
		logger.Error("rustic S3 credentials not configured")
		return nil, errors.New("rustic S3 credentials not configured")
	}

	reporter.ReportProgress(50, "Locating rustic S3 backup...")

	rusticBackup, err := backup.LocateRusticBySnapshotIDContext(ctx, j.client, s.ID(), j.snapshotID, "s3", rusticS3Config.S3Credentials, rusticS3Config.RepositoryPassword, rusticS3Config.RepositoryPath)
	if err != nil {
		logger.WithError(err).Warn("Failed to locate rustic backup - snapshot may already be deleted")

		// Only a typed repository not-found response is idempotent. A generic
		// rustic exit status can also mean auth, network, or corruption failure.
		if snapshotLookupIsMissing(err) {
			logger.Info("Snapshot already deleted - treating as successful deletion for idempotent cleanup")

			// Still need to calculate repository size even though snapshot was already deleted
			reporter.ReportProgress(90, "Calculating repository size...")

			result := map[string]interface{}{
				"deleted":         true,
				"type":            "rustic_s3",
				"successful":      true,
				"already_deleted": true,
			}
			if err := durable.CommitOperation(result); err != nil {
				return nil, errors.Wrap(err, "failed to persist idempotent S3 deletion result")
			}

			// Create repository directly to calculate size
			config := backup.Config{
				ServerUUID: s.ID(),
				Password:   rusticS3Config.RepositoryPassword,
				BackupType: "s3",
				LocalPath:  rusticS3Config.RepositoryPath,
				S3Config: &backup.S3Config{
					Bucket:          rusticS3Config.S3Credentials.Bucket,
					Region:          rusticS3Config.S3Credentials.Region,
					Endpoint:        rusticS3Config.S3Credentials.Endpoint,
					ReadEndpoint:    rusticS3Config.S3Credentials.ReadEndpoint,
					AccessKeyID:     rusticS3Config.S3Credentials.AccessKeyID,
					SecretAccessKey: rusticS3Config.S3Credentials.SecretAccessKey,
					SessionToken:    rusticS3Config.S3Credentials.SessionToken,
					ForcePathStyle:  rusticS3Config.S3Credentials.ForcePathStyle,
					DisableSSL:      rusticS3Config.S3Credentials.DisableSSL,
					CACertPath:      rusticS3Config.S3Credentials.CACertPath,
				},
			}

			repository, repoErr := backup.NewS3Repository(config)
			if repoErr != nil {
				return nil, errors.Wrap(repoErr, "failed to open rustic S3 repository after idempotent delete")
			}
			if repository == nil {
				return nil, errors.New("failed to open rustic S3 repository after idempotent delete")
			}
			defer repository.Close()

			sizeCalculationCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()

			repoSize, sizeErr := repository.GetRepositorySize(sizeCalculationCtx)
			if sizeErr != nil {
				logger.WithError(sizeErr).Warn("Failed to get repository size after already-deleted snapshot")
				result["repository_size_error"] = sizeErr.Error()
			} else {
				result["repository_size"] = repoSize
				logger.WithField("repository_size_bytes", repoSize).Info("Repository size retrieved after already-deleted snapshot")
			}

			reporter.ReportProgress(100, "Backup already deleted - cleanup successful")
			return result, nil
		}

		return nil, errors.Wrap(err, "failed to locate rustic S3 backup")
	}

	// Ensure cleanup happens on completion or failure
	defer rusticBackup.Close()

	// Get the repository reference - no longer need to capture before Remove() since we don't close early
	repository := rusticBackup.GetRepository()

	reporter.ReportProgress(70, "Deleting rustic S3 backup...")

	if removeErr := rusticBackup.RemoveContext(ctx); removeErr != nil {
		logger.WithError(removeErr).Error("Failed to remove rustic S3 backup")
		return nil, errors.Wrap(removeErr, "failed to delete rustic S3 backup")
	}

	reporter.ReportProgress(90, "Calculating repository size...")

	result := map[string]interface{}{
		"deleted":    true,
		"type":       "rustic_s3",
		"successful": true,
	}
	if err := durable.CommitOperation(result); err != nil {
		return nil, errors.Wrap(err, "failed to persist S3 deletion result")
	}

	if repository != nil {
		sizeCalculationCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		repoSize, sizeErr := repository.GetRepositorySize(sizeCalculationCtx)
		if sizeErr != nil {
			logger.WithError(sizeErr).Warn("Failed to get repository size after S3 deletion")
			result["repository_size_error"] = sizeErr.Error()
		} else {
			result["repository_size"] = repoSize
			logger.WithField("repository_size_bytes", repoSize).Info("Repository size retrieved after S3 deletion")
		}
	} else {
		logger.Warn("repository was nil after Remove() call - skipping size calculation")
	}

	logger.Info("successfully deleted rustic S3 backup")
	return result, nil
}

func snapshotLookupIsMissing(err error) bool {
	return errors.Is(err, backup.ErrSnapshotNotFound)
}

// BackupRestoreJob implementation
func (j *BackupRestoreJob) GetID() string      { return j.id }
func (j *BackupRestoreJob) GetType() string    { return "backup_restore" }
func (j *BackupRestoreJob) GetProgress() int   { return j.progress }
func (j *BackupRestoreJob) GetMessage() string { return j.message }

// WebSocketJob interface implementation for real-time backup status updates
func (j *BackupRestoreJob) GetServerID() string           { return j.serverID }
func (j *BackupRestoreJob) GetWebSocketEventType() string { return "backup.status" }
func (j *BackupRestoreJob) GetWebSocketEventData() map[string]interface{} {
	return map[string]interface{}{
		"backup_uuid":        j.backupUUID,
		"operation":          "restore",
		"adapter":            j.adapterType,
		"truncate_directory": j.truncateDirectory,
	}
}

func (j *BackupRestoreJob) Validate() error {
	if j.serverID == "" {
		return fmt.Errorf("server_id is required")
	}
	if j.backupUUID == "" {
		return fmt.Errorf("backup_uuid is required")
	}
	if !validRusticAdapter(j.adapterType) {
		return fmt.Errorf("a valid rustic adapter_type is required")
	}
	if !validRecoverySnapshotID(j.snapshotID) {
		return fmt.Errorf("a valid snapshot_id is required")
	}
	return nil
}

func (j *BackupRestoreJob) Execute(ctx context.Context, reporter ProgressReporter) (interface{}, error) {
	logger := log.WithFields(log.Fields{
		"job_id":      j.id,
		"server_id":   j.serverID,
		"backup_uuid": j.backupUUID,
		"adapter":     j.adapterType,
		"truncate":    j.truncateDirectory,
	})

	reporter.ReportProgress(10, "Preparing for backup restoration...")

	s, exists := j.serverManager.Get(j.serverID)
	if !exists {
		return nil, errors.New("server not found: " + j.serverID)
	}

	lease, err := j.serverManager.AcquireBackupLeaseContext(ctx, j.serverID)
	if err != nil {
		return nil, errors.Wrap(err, "failed to acquire backup repository lease")
	}
	defer lease.Release()

	logger.Debug("acquired backup operation lock for server")

	logger.Info("starting backup restoration")

	reporter.ReportProgress(20, "Preflighting backup restore...")
	logger.WithField("adapter_type", j.adapterType).Info("determining backup adapter type for restoration")

	switch backup.AdapterType(j.adapterType) {
	case backup.RusticLocalAdapter:
		logger.Info("calling restoreRusticBackup with local adapter")
		return j.restoreRusticBackup(ctx, reporter, s, "local", logger)
	case backup.RusticS3Adapter:
		logger.Info("calling restoreRusticBackup with s3 adapter")
		return j.restoreRusticBackup(ctx, reporter, s, "s3", logger)
	default:
		logger.WithField("adapter_type", j.adapterType).Error("unsupported backup adapter type")
		return nil, errors.New("unsupported backup adapter for restore: " + j.adapterType)
	}
}

// restoreRusticBackup restores a rustic backup (local or S3)
func (j *BackupRestoreJob) restoreRusticBackup(ctx context.Context, reporter ProgressReporter, s *server.Server, backupType string, logger *log.Entry) (map[string]interface{}, error) {
	reporter.ReportProgress(30, "Getting rustic configuration...")

	rusticConfig, err := j.client.GetServerRusticConfig(ctx, s.ID(), backupType)
	if err != nil {
		return nil, errors.Wrap(err, "failed to get server rustic config for restore")
	}
	if j.snapshotID == "" {
		return nil, errors.New("snapshot_id is required for rustic restore")
	}
	if backupType == "s3" && rusticConfig.S3Credentials == nil {
		return nil, errors.New("rustic S3 credentials not configured")
	}

	reporter.ReportProgress(40, "Locating and validating rustic snapshot...")

	var rusticBackup *backup.RusticBackup
	if backupType == "local" {
		rusticBackup, err = backup.LocateRusticBySnapshotIDContext(ctx, j.client, s.ID(), j.snapshotID, "local", nil, rusticConfig.RepositoryPassword, rusticConfig.RepositoryPath)
	} else {
		rusticBackup, err = backup.LocateRusticBySnapshotIDContext(ctx, j.client, s.ID(), j.snapshotID, "s3", rusticConfig.S3Credentials, rusticConfig.RepositoryPassword, rusticConfig.RepositoryPath)
	}
	if err != nil {
		return nil, errors.Wrap(err, "failed to locate rustic backup for restore")
	}
	// Ensure the backup's repository (and its temp dir holding S3 creds) is
	// cleaned up even if RestoreBackup returns before reaching Restore() (which
	// closes it itself). Close() is idempotent, so the double call is harmless.
	defer rusticBackup.Close()
	// LocateRusticBySnapshotID does not know the panel's backup UUID — it
	// only takes the rustic snapshot ID. Attach the UUID we already have on
	// the job so RestoreBackup's Identifier()-based callback URL is correct.
	rusticBackup.SetUuid(j.backupUUID)
	if err := rusticBackup.ValidateSnapshotForRestore(s.ID(), j.backupUUID, j.snapshotID); err != nil {
		return nil, errors.Wrap(err, "failed to validate rustic snapshot for restore")
	}

	reporter.ReportProgress(50, "Staging snapshot for atomic restoration...")

	logger.Info("starting restoration process for rustic backup")
	durable, err := requireDurableOperationReporter(reporter)
	if err != nil {
		return nil, err
	}
	result := j.successfulRestoreResult()
	recorder := &backupRestoreOperationRecorder{job: j, durable: durable, result: result}
	if err := s.RestoreRusticBackup(ctx, rusticBackup, nil, j.truncateDirectory, recorder); err != nil {
		logger.WithError(err).Error("failed to restore rustic backup")
		return nil, errors.Wrap(err, "failed to restore rustic backup")
	}

	reporter.ReportProgress(95, "Publishing completion events...")

	s.Events().Publish(server.DaemonMessageEvent, "Completed server restoration from rustic backup.")
	s.Events().Publish(server.BackupRestoreCompletedEvent, "")

	reporter.ReportProgress(100, "Backup restored successfully")

	logger.Info("completed server restoration from rustic backup")

	return result, nil
}

type backupRestoreOperationRecorder struct {
	job     *BackupRestoreJob
	durable DurableOperationReporter
	result  map[string]interface{}
}

func (r *backupRestoreOperationRecorder) PrepareRusticRestore(operation server.RusticRestoreOperation) error {
	now := time.Now().UTC()
	return r.durable.PrepareOperation(OperationCheckpoint{
		Version: operationCheckpointVersion, Kind: OperationRusticRestore, Phase: OperationPrepared,
		PreparedAt: now, UpdatedAt: now,
		Restore: &RusticRestoreEvidence{
			ServerID: r.job.serverID, BackupUUID: r.job.backupUUID, SnapshotID: r.job.snapshotID, Adapter: r.job.adapterType,
			LivePath: operation.LivePath, StagePath: operation.StagePath,
			LiveIdentity: operation.LiveIdentity, StageIdentity: operation.StageIdentity,
			WasSuspended: operation.WasSuspended, TruncateDirectory: operation.TruncateDirectory,
		},
	})
}

func (r *backupRestoreOperationRecorder) CommitRusticRestore() error {
	return r.durable.CommitOperation(r.result)
}

func (j *BackupRestoreJob) successfulRestoreResult() map[string]interface{} {
	return map[string]interface{}{
		"restored":   true,
		"type":       j.adapterType,
		"successful": true,
	}
}

var _ server.RusticRestoreOperationRecorder = (*backupRestoreOperationRecorder)(nil)

// BackupDeleteAllJob handles deletion of all backups and repository destruction
const defaultBackupDeleteAllTimeout = 24 * time.Hour

type BackupDeleteAllJob struct {
	id               string
	serverID         string
	backups          []map[string]interface{}
	executionTimeout time.Duration
	progress         int
	message          string
	serverManager    *server.Manager
	client           remote.Client
}

// NewBackupDeleteAllJob creates a new delete all backups job
func NewBackupDeleteAllJob(data map[string]interface{}, serverManager *server.Manager, client remote.Client, configuredTimeout ...time.Duration) (Job, error) {
	serverID, ok := data["server_id"].(string)
	if !ok || serverID == "" {
		return nil, fmt.Errorf("server_id is required")
	}

	// The list is optional because a repository can still exist after the last
	// Panel row has been removed. If it is supplied, however, parse it strictly:
	// delete-all is destructive and must never silently skip malformed or legacy
	// rows before destroying the Rustic repositories.
	var backups []map[string]interface{}
	if rawBackups, exists := data["backups"]; exists {
		backupsData, ok := rawBackups.([]interface{})
		if !ok {
			return nil, fmt.Errorf("backups must be an array")
		}
		for index, candidate := range backupsData {
			backupMap, ok := candidate.(map[string]interface{})
			if !ok {
				return nil, fmt.Errorf("backup %d must be an object", index)
			}
			if err := validateDeleteAllBackup(index, backupMap); err != nil {
				return nil, err
			}
			backups = append(backups, backupMap)
		}
	}

	executionTimeout := defaultBackupDeleteAllTimeout
	if len(configuredTimeout) > 0 && configuredTimeout[0] > 0 {
		executionTimeout = configuredTimeout[0]
	}

	return &BackupDeleteAllJob{
		id:               uuid.New().String(),
		serverID:         serverID,
		backups:          backups,
		executionTimeout: executionTimeout,
		progress:         0,
		message:          "Delete all backups queued",
		serverManager:    serverManager,
		client:           client,
	}, nil
}

// Job interface implementation
func (j *BackupDeleteAllJob) GetID() string      { return j.id }
func (j *BackupDeleteAllJob) GetType() string    { return "backup_delete_all" }
func (j *BackupDeleteAllJob) GetProgress() int   { return j.progress }
func (j *BackupDeleteAllJob) GetMessage() string { return j.message }

// WebSocketJob interface implementation
func (j *BackupDeleteAllJob) GetServerID() string           { return j.serverID }
func (j *BackupDeleteAllJob) GetWebSocketEventType() string { return "backup.status" }
func (j *BackupDeleteAllJob) GetWebSocketEventData() map[string]interface{} {
	return map[string]interface{}{
		"operation": "delete_all",
	}
}

func (j *BackupDeleteAllJob) Validate() error {
	if j.serverID == "" {
		return fmt.Errorf("server_id is required")
	}
	for index, candidate := range j.backups {
		if err := validateDeleteAllBackup(index, candidate); err != nil {
			return err
		}
	}
	return nil
}

func validateDeleteAllBackup(index int, candidate map[string]interface{}) error {
	backupUUID, ok := candidate["uuid"].(string)
	if !ok || backupUUID == "" {
		return fmt.Errorf("uuid is required for backup %d", index)
	}

	adapter, ok := candidate["adapter"].(string)
	if !ok || !validRusticAdapter(adapter) {
		return fmt.Errorf("unsupported adapter for backup %d: %q", index, adapter)
	}

	// Snapshot identity is intentionally not a delete-all prerequisite. The
	// authoritative operation never passes individual IDs to Rustic; it purges
	// the validated server-scoped repository prefixes. Historical Panel rows can
	// therefore carry a legacy/malformed/null snapshot_id without stranding the
	// repository. Single and bulk deletion remain strict about identifiers.

	return nil
}

func (j *BackupDeleteAllJob) Execute(ctx context.Context, reporter ProgressReporter) (interface{}, error) {
	if err := j.Validate(); err != nil {
		return nil, err
	}
	timeout := j.executionTimeout
	if timeout <= 0 {
		timeout = defaultBackupDeleteAllTimeout
	}
	executionCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ctx = executionCtx

	logger := log.WithFields(log.Fields{
		"job_id":       j.id,
		"server_id":    j.serverID,
		"backup_count": len(j.backups),
	})

	reporter.ReportProgress(5, "Locating server...")

	s, exists := j.serverManager.Get(j.serverID)
	if !exists {
		return nil, errors.New("server not found: " + j.serverID)
	}

	lease, err := j.serverManager.AcquireBackupLeaseContext(ctx, j.serverID)
	if err != nil {
		return nil, errors.Wrap(err, "failed to acquire backup repository lease")
	}
	defer lease.Release()

	// Capture and open every configured repository before the first deletion.
	// The checkpoint fingerprints only non-secret location fields; credentials
	// remain in these in-memory repository handles.
	repositories, err := j.openDeleteAllRepositories(ctx, s.ID())
	if err != nil {
		return nil, err
	}
	defer func() {
		for _, repository := range repositories {
			_ = repository.repo.Close()
		}
	}()
	if err := validateDeleteAllRepositoryCoverage(j.backups, repositories); err != nil {
		return nil, err
	}

	durable, err := requireDurableOperationReporter(reporter)
	if err != nil {
		return nil, err
	}
	repositoryEvidence := make([]RusticRepositoryEvidence, 0, len(repositories))
	for _, repository := range repositories {
		repositoryEvidence = append(repositoryEvidence, repository.evidence)
	}
	now := time.Now().UTC()
	if err := durable.PrepareOperation(OperationCheckpoint{
		Version: operationCheckpointVersion, Kind: OperationRusticDeleteAll, Phase: OperationPrepared,
		PreparedAt: now, UpdatedAt: now,
		DeleteAll: &RusticDeleteAllEvidence{ServerID: s.ID(), BackupCount: len(j.backups), Repositories: repositoryEvidence},
	}); err != nil {
		return nil, errors.Wrap(err, "failed to persist delete-all checkpoint")
	}

	deletedCount := 0
	failedCount := 0
	reporter.ReportProgress(15, "Permanently purging repository objects...")

	// Destroy all found repositories - MUST succeed for job to be successful
	destroyedRepos := 0
	var destroyErrors []error

	for index, repoStruct := range repositories {
		if err := ctx.Err(); err != nil {
			return nil, errors.Errorf("delete-all timed out or was cancelled before repository purge completed: %v", err)
		}
		progress := 15 + (70 * index / max(len(repositories), 1))
		reporter.ReportProgress(progress, fmt.Sprintf("Purging %s repository...", repoStruct.backupType))
		logger.WithField("backup_type", repoStruct.backupType).Info("destroying repository")

		if err := repoStruct.repo.Destroy(ctx); err != nil {
			logger.WithError(err).Error("failed to destroy repository")
			destroyErrors = append(destroyErrors, errors.Wrapf(err, "failed to destroy %s repository", repoStruct.backupType))
		} else {
			logger.WithField("backup_type", repoStruct.backupType).Info("repository destroyed successfully")
			destroyedRepos++
		}

	}

	// If any repository destruction failed, fail the entire job
	if len(destroyErrors) > 0 {
		reporter.ReportProgress(100, "Repository destruction failed")

		logger.WithFields(log.Fields{
			"deleted_count":   deletedCount,
			"failed_count":    failedCount,
			"destroyed_repos": destroyedRepos,
			"total_repos":     len(repositories),
			"destroy_errors":  len(destroyErrors),
		}).Error("delete all job failed - repository destruction incomplete")

		// Combine all errors
		errorMsg := "failed to destroy repositories: "
		for i, err := range destroyErrors {
			if i > 0 {
				errorMsg += "; "
			}
			errorMsg += err.Error()
		}

		result := map[string]interface{}{
			"deleted": false, "backup_count": len(j.backups), "deleted_count": deletedCount, "failed_count": failedCount,
			"repository_count": len(repositories), "destroyed_repos": destroyedRepos, "successful": false,
		}
		if ctx.Err() == context.DeadlineExceeded {
			return result, errors.Errorf("delete-all exceeded its %s deadline while purging repositories; repository deletion may be partial and will be recovered safely: %s", timeout, errorMsg)
		}
		return result, errors.New(errorMsg)
	}
	deletedCount = len(j.backups)

	result := map[string]interface{}{
		"deleted":          true,
		"backup_count":     len(j.backups),
		"deleted_count":    deletedCount,
		"failed_count":     failedCount,
		"repository_count": len(repositories),
		"destroyed_repos":  destroyedRepos,
		"successful":       true,
	}
	if err := durable.CommitOperation(result); err != nil {
		return nil, errors.Wrap(err, "failed to persist delete-all result")
	}

	reporter.ReportProgress(100, "All backups and repositories destroyed")
	logger.WithFields(log.Fields{
		"deleted_count": deletedCount, "failed_count": failedCount, "destroyed_repos": destroyedRepos,
	}).Info("all backups and repositories destroyed successfully")
	return result, nil
}

func validateDeleteAllRepositoryCoverage(backups []map[string]interface{}, repositories []deleteAllRepository) error {
	// The Panel always exposes at least the node's current Rustic adapter, even
	// when it has no live backup rows. Reaching this point with no repository
	// therefore means configuration discovery failed; reporting success would
	// falsely claim an orphaned repository had been purged.
	if len(repositories) == 0 {
		return errors.New("refusing delete-all: no Rustic repository is configured for this server")
	}
	if len(backups) == 0 {
		return nil
	}
	configured := make(map[string]struct{}, len(repositories))
	for _, repository := range repositories {
		configured[repository.evidence.Adapter] = struct{}{}
	}
	for _, candidate := range backups {
		adapter, _ := candidate["adapter"].(string)
		if _, ok := configured[adapter]; !ok {
			return errors.Errorf("refusing delete-all: %s backups exist but that repository is not configured on this node", adapter)
		}
	}
	return nil
}

// BackupPruneJob reclaims storage from rustic repositories. Per-delete
// Snapshot deletion only runs `forget`. This job performs one safe standalone
// `rustic prune` pass; the Panel schedules the required second pass after
// Rustic's keep-delete grace period.
type BackupPruneJob struct {
	id            string
	serverID      string
	adapterType   string
	progress      int
	message       string
	serverManager *server.Manager
	client        remote.Client
}

// NewBackupPruneJob creates a new prune job. adapter_type must be
// rustic_local or rustic_s3 — legacy adapters have nothing to prune.
func NewBackupPruneJob(data map[string]interface{}, serverManager *server.Manager, client remote.Client) (Job, error) {
	serverID, ok := data["server_id"].(string)
	if !ok || serverID == "" {
		return nil, fmt.Errorf("server_id is required")
	}

	adapterType, _ := data["adapter_type"].(string)
	if adapterType == "" {
		return nil, fmt.Errorf("adapter_type is required for prune")
	}

	return &BackupPruneJob{
		id:            uuid.New().String(),
		serverID:      serverID,
		adapterType:   adapterType,
		progress:      0,
		message:       "Repository prune queued",
		serverManager: serverManager,
		client:        client,
	}, nil
}

func (j *BackupPruneJob) GetID() string      { return j.id }
func (j *BackupPruneJob) GetType() string    { return "backup_prune" }
func (j *BackupPruneJob) GetProgress() int   { return j.progress }
func (j *BackupPruneJob) GetMessage() string { return j.message }

func (j *BackupPruneJob) GetServerID() string           { return j.serverID }
func (j *BackupPruneJob) GetWebSocketEventType() string { return "backup.status" }
func (j *BackupPruneJob) GetWebSocketEventData() map[string]interface{} {
	return map[string]interface{}{
		"operation": "prune",
		"adapter":   j.adapterType,
	}
}

func (j *BackupPruneJob) Validate() error {
	if j.serverID == "" {
		return fmt.Errorf("server_id is required")
	}
	if j.adapterType == "" {
		return fmt.Errorf("adapter_type is required")
	}
	adapterType := backup.AdapterType(j.adapterType)
	if adapterType != backup.RusticLocalAdapter && adapterType != backup.RusticS3Adapter {
		return fmt.Errorf("adapter_type %q does not support prune", j.adapterType)
	}
	return nil
}

func (j *BackupPruneJob) Execute(ctx context.Context, reporter ProgressReporter) (interface{}, error) {
	logger := log.WithFields(log.Fields{
		"job_id":    j.id,
		"server_id": j.serverID,
		"adapter":   j.adapterType,
	})

	reporter.ReportProgress(5, "Locating server...")

	s, exists := j.serverManager.Get(j.serverID)
	if !exists {
		return nil, errors.New("server not found: " + j.serverID)
	}

	lease, err := j.serverManager.AcquireBackupLeaseContext(ctx, j.serverID)
	if err != nil {
		return nil, errors.Wrap(err, "failed to acquire backup repository lease")
	}
	defer lease.Release()

	logger.Info("executing repository prune job")

	reporter.ReportProgress(15, "Loading repository configuration...")

	adapterType := backup.AdapterType(j.adapterType)
	repository, err := j.openRepository(ctx, s.ID(), adapterType)
	if err != nil {
		return nil, err
	}
	defer repository.Close()

	durable, err := requireDurableOperationReporter(reporter)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	if err := durable.PrepareOperation(OperationCheckpoint{
		Version: operationCheckpointVersion, Kind: OperationRusticPrune, Phase: OperationPrepared,
		PreparedAt: now, UpdatedAt: now,
		Prune: &RusticPruneEvidence{ServerID: s.ID(), Adapter: j.adapterType},
	}); err != nil {
		return nil, errors.Wrap(err, "failed to persist repository prune checkpoint")
	}

	reporter.ReportProgress(30, "Pruning repository (this can take a while)...")

	if err := repository.Prune(ctx); err != nil {
		logger.WithError(err).Error("repository prune failed")
		return nil, errors.Wrap(err, "repository prune failed")
	}

	reporter.ReportProgress(90, "Recalculating repository size...")

	result := map[string]interface{}{
		"pruned":     true,
		"successful": true,
		"adapter":    j.adapterType,
	}
	if err := durable.CommitOperation(result); err != nil {
		return nil, errors.Wrap(err, "failed to persist repository prune result")
	}

	sizeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	repoSize, sizeErr := repository.GetRepositorySize(sizeCtx)
	if sizeErr != nil {
		logger.WithError(sizeErr).Warn("Failed to get repository size after prune")
		result["repository_size_error"] = sizeErr.Error()
	} else {
		result["repository_size"] = repoSize
		logger.WithField("repository_size_bytes", repoSize).Info("Repository size retrieved after prune")
	}

	reporter.ReportProgress(100, "Repository pruned")
	return result, nil
}

// openRepository builds the right rustic repository for the given adapter
// using the server's stored rustic config (password, path, S3 creds).
func (j *BackupPruneJob) openRepository(ctx context.Context, serverID string, adapterType backup.AdapterType) (backup.Repository, error) {
	switch adapterType {
	case backup.RusticLocalAdapter:
		cfg, err := j.client.GetServerRusticConfig(ctx, serverID, "local")
		if err != nil {
			return nil, errors.Wrap(err, "failed to get server rustic config")
		}
		return backup.NewLocalRepository(backup.Config{
			ServerUUID: serverID,
			Password:   cfg.RepositoryPassword,
			BackupType: "local",
			LocalPath:  cfg.RepositoryPath,
		})
	case backup.RusticS3Adapter:
		cfg, err := j.client.GetServerRusticConfig(ctx, serverID, "s3")
		if err != nil {
			return nil, errors.Wrap(err, "failed to get server rustic S3 config")
		}
		if cfg.S3Credentials == nil {
			return nil, errors.New("rustic S3 credentials not configured")
		}
		return backup.NewS3Repository(backup.Config{
			ServerUUID: serverID,
			Password:   cfg.RepositoryPassword,
			BackupType: "s3",
			LocalPath:  cfg.RepositoryPath,
			S3Config: &backup.S3Config{
				Bucket:          cfg.S3Credentials.Bucket,
				Region:          cfg.S3Credentials.Region,
				Endpoint:        cfg.S3Credentials.Endpoint,
				ReadEndpoint:    cfg.S3Credentials.ReadEndpoint,
				AccessKeyID:     cfg.S3Credentials.AccessKeyID,
				SecretAccessKey: cfg.S3Credentials.SecretAccessKey,
				SessionToken:    cfg.S3Credentials.SessionToken,
				ForcePathStyle:  cfg.S3Credentials.ForcePathStyle,
				DisableSSL:      cfg.S3Credentials.DisableSSL,
				CACertPath:      cfg.S3Credentials.CACertPath,
			},
		})
	default:
		return nil, errors.New("unsupported adapter for prune: " + string(adapterType))
	}
}

// bulkDeleteBackup is a single backup entry within a bulk delete group.
type bulkDeleteBackup struct {
	backupUUID string
	snapshotID string
}

// bulkDeleteGroup is a set of backups pre-grouped by adapter/repo by the panel.
type bulkDeleteGroup struct {
	adapterType string
	backups     []bulkDeleteBackup
}

// BackupBulkDeleteJob forgets many rustic snapshots with ONE
// `forget … --prune` per repository instead of N separate delete jobs.
type BackupBulkDeleteJob struct {
	id            string
	serverID      string
	groups        []bulkDeleteGroup
	progress      int
	message       string
	serverManager *server.Manager
	client        remote.Client
}

// NewBackupBulkDeleteJob creates a new bulk backup deletion job from the
// panel's grouped payload (see the cross-repo contract).
func NewBackupBulkDeleteJob(data map[string]interface{}, serverManager *server.Manager, client remote.Client) (Job, error) {
	serverID, ok := data["server_id"].(string)
	if !ok || serverID == "" {
		return nil, fmt.Errorf("server_id is required")
	}

	groupsData, ok := data["groups"].([]interface{})
	if !ok {
		return nil, fmt.Errorf("groups is required")
	}

	var groups []bulkDeleteGroup
	for groupIndex, g := range groupsData {
		groupMap, ok := g.(map[string]interface{})
		if !ok {
			return nil, fmt.Errorf("group %d must be an object", groupIndex)
		}

		adapterType, _ := groupMap["adapter_type"].(string)
		if adapterType == "" {
			return nil, fmt.Errorf("adapter_type is required for each group")
		}

		backupsData, ok := groupMap["backups"].([]interface{})
		if !ok {
			return nil, fmt.Errorf("backups is required for group %d", groupIndex)
		}
		var backups []bulkDeleteBackup
		for backupIndex, b := range backupsData {
			backupMap, ok := b.(map[string]interface{})
			if !ok {
				return nil, fmt.Errorf("backup %d in group %d must be an object", backupIndex, groupIndex)
			}
			backupUUID, _ := backupMap["backup_uuid"].(string)
			snapshotID, _ := backupMap["snapshot_id"].(string)
			if backupUUID == "" {
				return nil, fmt.Errorf("backup_uuid is required for backup %d in group %d", backupIndex, groupIndex)
			}
			if snapshotID != "" && !validRecoverySnapshotID(snapshotID) {
				return nil, fmt.Errorf("snapshot_id is invalid for backup %d in group %d", backupIndex, groupIndex)
			}
			backups = append(backups, bulkDeleteBackup{
				backupUUID: backupUUID,
				snapshotID: snapshotID,
			})
		}

		// Skip empty groups - nothing to forget for this adapter.
		if len(backups) == 0 {
			continue
		}

		groups = append(groups, bulkDeleteGroup{
			adapterType: adapterType,
			backups:     backups,
		})
	}

	return &BackupBulkDeleteJob{
		id:            uuid.New().String(),
		serverID:      serverID,
		groups:        groups,
		progress:      0,
		message:       "Bulk backup deletion queued",
		serverManager: serverManager,
		client:        client,
	}, nil
}

// Job interface implementation
func (j *BackupBulkDeleteJob) GetID() string      { return j.id }
func (j *BackupBulkDeleteJob) GetType() string    { return "backup_bulk_delete" }
func (j *BackupBulkDeleteJob) GetProgress() int   { return j.progress }
func (j *BackupBulkDeleteJob) GetMessage() string { return j.message }

// WebSocketJob interface implementation
func (j *BackupBulkDeleteJob) GetServerID() string           { return j.serverID }
func (j *BackupBulkDeleteJob) GetWebSocketEventType() string { return "backup.status" }
func (j *BackupBulkDeleteJob) GetWebSocketEventData() map[string]interface{} {
	return map[string]interface{}{
		"operation": "bulk_delete",
	}
}

func (j *BackupBulkDeleteJob) Validate() error {
	if j.serverID == "" {
		return fmt.Errorf("server_id is required")
	}
	if len(j.groups) == 0 {
		return fmt.Errorf("at least one non-empty group is required")
	}
	for _, group := range j.groups {
		adapterType := backup.AdapterType(group.adapterType)
		if adapterType != backup.RusticLocalAdapter && adapterType != backup.RusticS3Adapter {
			return fmt.Errorf("unsupported adapter_type for bulk delete: %s", group.adapterType)
		}
	}
	return nil
}

func (j *BackupBulkDeleteJob) Execute(ctx context.Context, reporter ProgressReporter) (interface{}, error) {
	logger := log.WithFields(log.Fields{
		"job_id":      j.id,
		"server_id":   j.serverID,
		"group_count": len(j.groups),
	})

	reporter.ReportProgress(5, "Locating server...")

	s, exists := j.serverManager.Get(j.serverID)
	if !exists {
		return nil, errors.New("server not found: " + j.serverID)
	}

	// Acquire the backup lock ONCE for the whole batch (serialize per server).
	lease, err := j.serverManager.AcquireBackupLeaseContext(ctx, j.serverID)
	if err != nil {
		return nil, errors.Wrap(err, "failed to acquire backup repository lease")
	}
	defer lease.Release()

	logger.Debug("acquired backup operation lock for server")
	logger.Info("executing bulk backup delete job")
	durable, err := requireDurableOperationReporter(reporter)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	checkpoint := OperationCheckpoint{
		Version: operationCheckpointVersion, Kind: OperationRusticBulkDelete, Phase: OperationPrepared,
		PreparedAt: now, UpdatedAt: now,
		BulkDelete: &RusticBulkDeleteEvidence{ServerID: s.ID(), Groups: bulkDeleteRecoveryGroups(j.groups)},
	}
	if err := durable.PrepareOperation(checkpoint); err != nil {
		return nil, errors.Wrap(err, "failed to persist bulk deletion checkpoint")
	}

	// Emit a per-uuid "running" backup.status event for every selected backup
	// up front, BEFORE the blocking forget+prune begins. The single backup_delete
	// job's manager-driven lifecycle publishes a non-terminal running event with
	// operation "delete"; the bulk job's manager event only carries
	// operation "bulk_delete" (no backup_uuid), so we mirror the per-uuid running
	// shape here. This makes each row show its deleting bar immediately instead of
	// only flipping to completed at the end of the batch.
	for _, group := range j.groups {
		for _, b := range group.backups {
			j.emitBackupDeleteStart(s, b.backupUUID, group.adapterType)
		}
	}

	// Per-uuid results reported back to the panel per the cross-repo contract.
	results := make([]map[string]interface{}, 0)
	successfulCount := 0
	failedCount := 0
	type repositorySizeCheck struct {
		repository backup.Repository
		logger     *log.Entry
		adapter    string
	}
	repositoriesForSize := make([]repositorySizeCheck, 0, len(j.groups))
	defer func() {
		for _, candidate := range repositoriesForSize {
			_ = candidate.repository.Close()
		}
	}()

	totalGroups := len(j.groups)
	for i, group := range j.groups {
		// Spread group progress across 10..90.
		baseProgress := 10 + (80 * i / totalGroups)
		reporter.ReportProgress(baseProgress, fmt.Sprintf("Deleting %d backup(s) via %s...", len(group.backups), group.adapterType))

		groupLogger := logger.WithFields(log.Fields{
			"adapter":      group.adapterType,
			"backup_count": len(group.backups),
		})

		// Collect snapshot IDs to forget for this group, and a uuid->snapshot map
		// for events. Backups without a snapshot ID cannot be forgotten in rustic
		// (e.g. failed backups); treat them as already gone / successful cleanup.
		var snapshotIDs []string
		for _, b := range group.backups {
			if b.snapshotID != "" {
				snapshotIDs = append(snapshotIDs, b.snapshotID)
			}
		}

		repository, repoErr := j.openRepository(ctx, s.ID(), backup.AdapterType(group.adapterType))
		if repoErr != nil {
			// Whole group fails - mark every uuid in it failed and continue.
			groupLogger.WithError(repoErr).Error("failed to open repository for group")
			for _, b := range group.backups {
				results = append(results, j.emitBackupResult(s, b.backupUUID, group.adapterType, false, repoErr.Error()))
				failedCount++
			}
			continue
		}

		// Bump each uuid in this group to a mid-progress "running" state right
		// before the blocking forget so the bar advances past its start value.
		for _, b := range group.backups {
			j.emitBackupDeleteProgress(s, b.backupUUID, group.adapterType)
		}

		var deleteErr error
		if len(snapshotIDs) > 0 {
			deleteErr = repository.DeleteSnapshots(ctx, snapshotIDs)
		}

		if deleteErr != nil {
			groupLogger.WithError(deleteErr).Error("batched forget failed for group")
			for _, b := range group.backups {
				results = append(results, j.emitBackupResult(s, b.backupUUID, group.adapterType, false, deleteErr.Error()))
				failedCount++
			}
			repository.Close()
			continue
		}

		// Success for the whole batch - mark every uuid successful.
		for _, b := range group.backups {
			results = append(results, j.emitBackupResult(s, b.backupUUID, group.adapterType, true, ""))
			successfulCount++
		}

		// Repository size is optional and deliberately deferred until the durable
		// operation result has been persisted below.
		repositoriesForSize = append(repositoriesForSize, repositorySizeCheck{
			repository: repository,
			logger:     groupLogger,
			adapter:    group.adapterType,
		})
	}

	// The job manager spreads this result map into both the panel completion
	// notification and the job's WebSocket event, including on failure, so the
	// Panel can reconcile each successful deletion without calling the partially
	// failed batch globally successful.
	result := map[string]interface{}{
		"operation":        "bulk_delete",
		"successful":       failedCount == 0,
		"successful_count": successfulCount,
		"failed_count":     failedCount,
		"backups":          results,
	}
	if failedCount > 0 {
		return result, fmt.Errorf("bulk delete failed for %d backup(s)", failedCount)
	}
	if err := durable.CommitOperation(result); err != nil {
		return nil, errors.Wrap(err, "failed to persist bulk deletion result")
	}

	repositorySizes := make(map[string]int64, len(repositoriesForSize))
	for _, candidate := range repositoriesForSize {
		sizeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		repoSize, sizeErr := candidate.repository.GetRepositorySize(sizeCtx)
		cancel()
		if sizeErr != nil {
			candidate.logger.WithError(sizeErr).Warn("failed to get repository size after bulk delete")
		} else {
			repositorySizes[candidate.adapter] = repoSize
			candidate.logger.WithField("repository_size_bytes", repoSize).Info("repository size retrieved after bulk delete")
		}
	}
	if len(repositorySizes) > 0 {
		// A bulk delete can span both Rustic adapters. Report sizes by adapter so
		// the Panel never overwrites one repository's accounting with the last
		// repository observed. This metadata is intentionally collected after the
		// durable mutation commit: a size-query failure cannot make a completed
		// deletion ambiguous or unsafe to recover.
		result["repository_sizes"] = repositorySizes
	}

	reporter.ReportProgress(100, fmt.Sprintf("Bulk delete complete: %d succeeded, %d failed", successfulCount, failedCount))

	logger.WithFields(log.Fields{
		"successful_count": successfulCount,
		"failed_count":     failedCount,
	}).Info("bulk backup delete job complete")

	return result, nil
}

// emitBackupDeleteStart publishes a per-uuid NON-terminal backup.status event
// (status "running", progress 0) mirroring the single backup_delete job's
// in-progress lifecycle event so the panel shows a deleting bar for the backup
// immediately. Field names match emitBackupResult / the manager's terminal event.
func (j *BackupBulkDeleteJob) emitBackupDeleteStart(s *server.Server, backupUUID, adapterType string) {
	j.publishBackupDeleteProgress(s, backupUUID, adapterType, 0, "Deleting…")
}

// emitBackupDeleteProgress publishes a per-uuid intermediate "running" event so
// the row's bar advances before the single blocking forget completes.
func (j *BackupBulkDeleteJob) emitBackupDeleteProgress(s *server.Server, backupUUID, adapterType string) {
	j.publishBackupDeleteProgress(s, backupUUID, adapterType, 50, "Deleting backup…")
}

// publishBackupDeleteProgress is the shared non-terminal emitter for the bulk
// delete's per-uuid running events.
func (j *BackupBulkDeleteJob) publishBackupDeleteProgress(s *server.Server, backupUUID, adapterType string, progress int, message string) {
	s.Events().Publish("backup.status", map[string]interface{}{
		"job_id":      j.id,
		"job_type":    j.GetType(),
		"status":      string(StatusRunning),
		"progress":    progress,
		"message":     message,
		"timestamp":   time.Now().Unix(),
		"backup_uuid": backupUUID,
		"operation":   "delete",
		"adapter":     adapterType,
		"deleted":     false,
	})
}

// emitBackupResult publishes a per-uuid backup.status WebSocket event mirroring
// the single backup_delete job's completion event, and returns the per-uuid
// entry for the contract's completion "backups" list.
func (j *BackupBulkDeleteJob) emitBackupResult(s *server.Server, backupUUID, adapterType string, successful bool, errMsg string) map[string]interface{} {
	status := string(StatusCompleted)
	message := "Backup deleted successfully"
	if !successful {
		status = string(StatusFailed)
		message = "Backup deletion failed"
	}

	// Mirror the single backup_delete job's terminal backup.status event so the
	// panel UI's per-row delete toasts resolve identically (operation "delete").
	eventData := map[string]interface{}{
		"job_id":      j.id,
		"job_type":    j.GetType(),
		"status":      status,
		"progress":    100,
		"message":     message,
		"timestamp":   time.Now().Unix(),
		"backup_uuid": backupUUID,
		"operation":   "delete",
		"adapter":     adapterType,
		"deleted":     successful,
		"successful":  successful,
	}
	if errMsg != "" {
		eventData["error"] = errMsg
	}

	s.Events().Publish("backup.status", eventData)

	result := map[string]interface{}{
		"backup_uuid": backupUUID,
		"successful":  successful,
	}
	if errMsg != "" {
		result["error"] = errMsg
	}
	return result
}

// openRepository builds the right rustic repository for the given adapter
// using the server's stored rustic config (password, path, S3 creds).
func (j *BackupBulkDeleteJob) openRepository(ctx context.Context, serverID string, adapterType backup.AdapterType) (backup.Repository, error) {
	return openRusticJobRepository(ctx, j.client, serverID, string(adapterType))
}

func requireDurableOperationReporter(reporter ProgressReporter) (DurableOperationReporter, error) {
	durable, ok := reporter.(DurableOperationReporter)
	if !ok {
		return nil, errors.New("job manager does not support durable operation checkpoints")
	}
	return durable, nil
}

func addRepositorySizeToResult(ctx context.Context, repository backup.Repository, result map[string]interface{}, operation string) map[string]interface{} {
	repoSize, sizeErr := repository.GetRepositorySize(ctx)
	if sizeErr != nil {
		log.WithError(sizeErr).Warn("Failed to get repository size after " + operation)
		result["repository_size_error"] = sizeErr.Error()
	} else {
		result["repository_size"] = repoSize
		log.WithField("repository_size_bytes", repoSize).Info("Repository size retrieved after " + operation)
	}
	return result
}

func observeRusticCreate(ctx context.Context, repository backup.Repository, evidence RusticCreateEvidence) ([]RusticSnapshotObservation, error) {
	snapshots, err := repository.ListSnapshots(ctx, map[string]string{
		"server_uuid": evidence.ServerID,
		"backup_uuid": evidence.BackupUUID,
		"type":        "server_backup",
	})
	if err != nil {
		return nil, err
	}
	observations := make([]RusticSnapshotObservation, 0, len(snapshots))
	for _, snapshot := range snapshots {
		if snapshot == nil {
			continue
		}
		observation := RusticSnapshotObservation{
			ID: snapshot.ID, ServerID: snapshot.Tags["server_uuid"], BackupUUID: snapshot.BackupUUID,
			Type: snapshot.Tags["type"], Paths: append([]string(nil), snapshot.Paths...), Size: snapshot.Size,
		}
		// Treat repository-side filters as an optimization, not an identity
		// boundary. This also protects reconciliation if a backend broadens or
		// ignores tag filters in a future release.
		if rusticCreateSnapshotMatches(evidence, observation) {
			observations = append(observations, observation)
		}
	}
	return observations, nil
}

func openRusticJobRepository(ctx context.Context, client remote.Client, serverID, adapter string) (backup.Repository, error) {
	switch backup.AdapterType(adapter) {
	case backup.RusticLocalAdapter:
		cfg, err := client.GetServerRusticConfig(ctx, serverID, "local")
		if err != nil {
			return nil, errors.Wrap(err, "failed to get server rustic config")
		}
		return backup.NewLocalRepository(backup.Config{
			ServerUUID: serverID, Password: cfg.RepositoryPassword, BackupType: "local", LocalPath: cfg.RepositoryPath,
		})
	case backup.RusticS3Adapter:
		cfg, err := client.GetServerRusticConfig(ctx, serverID, "s3")
		if err != nil {
			return nil, errors.Wrap(err, "failed to get server rustic S3 config")
		}
		if cfg.S3Credentials == nil {
			return nil, errors.New("rustic S3 credentials not configured")
		}
		return backup.NewS3Repository(backup.Config{
			ServerUUID: serverID, Password: cfg.RepositoryPassword, BackupType: "s3", LocalPath: cfg.RepositoryPath,
			S3Config: &backup.S3Config{
				Bucket: cfg.S3Credentials.Bucket, Region: cfg.S3Credentials.Region, Endpoint: cfg.S3Credentials.Endpoint,
				ReadEndpoint: cfg.S3Credentials.ReadEndpoint,
				AccessKeyID:  cfg.S3Credentials.AccessKeyID, SecretAccessKey: cfg.S3Credentials.SecretAccessKey,
				SessionToken: cfg.S3Credentials.SessionToken, ForcePathStyle: cfg.S3Credentials.ForcePathStyle,
				DisableSSL: cfg.S3Credentials.DisableSSL, CACertPath: cfg.S3Credentials.CACertPath,
			},
		})
	default:
		return nil, errors.New("unsupported rustic adapter: " + adapter)
	}
}

func bulkDeleteRecoveryGroups(groups []bulkDeleteGroup) []RusticDeleteGroupEvidence {
	evidence := make([]RusticDeleteGroupEvidence, 0, len(groups))
	for _, group := range groups {
		backups := make([]RusticDeleteBackupEvidence, 0, len(group.backups))
		for _, item := range group.backups {
			backups = append(backups, RusticDeleteBackupEvidence{BackupUUID: item.backupUUID, SnapshotID: item.snapshotID})
		}
		evidence = append(evidence, RusticDeleteGroupEvidence{Adapter: group.adapterType, Backups: backups})
	}
	return evidence
}

type deleteAllRepository struct {
	backupType string
	repo       backup.Repository
	evidence   RusticRepositoryEvidence
}

func (j *BackupDeleteAllJob) openDeleteAllRepositories(ctx context.Context, serverID string) ([]deleteAllRepository, error) {
	repositories := make([]deleteAllRepository, 0, 2)
	closeOnError := func(err error) ([]deleteAllRepository, error) {
		for _, repository := range repositories {
			_ = repository.repo.Close()
		}
		return nil, err
	}

	localConfig, err := j.client.GetServerRusticConfig(ctx, serverID, "local")
	if err != nil {
		return nil, errors.Wrap(err, "failed to get rustic local configuration for repository destruction")
	}
	if localConfig.RepositoryPath != "" {
		localRepo, err := backup.NewLocalRepository(backup.Config{
			ServerUUID: serverID, Password: localConfig.RepositoryPassword, BackupType: "local", LocalPath: localConfig.RepositoryPath,
		})
		if err != nil {
			return nil, errors.Wrap(err, "failed to open rustic local repository for destruction")
		}
		repositories = append(repositories, deleteAllRepository{
			backupType: "local", repo: localRepo,
			evidence: RusticRepositoryEvidence{Adapter: string(backup.RusticLocalAdapter), ConfigFingerprint: repositoryRecoveryFingerprint(serverID, "local", localConfig)},
		})
	}

	s3Config, err := j.client.GetServerRusticConfig(ctx, serverID, "s3")
	if err != nil {
		return closeOnError(errors.Wrap(err, "failed to get rustic S3 configuration for repository destruction"))
	}
	// S3 repository identity is the bucket/endpoint rather than RepositoryPath.
	// Older Panel records may therefore contain a fully configured repository
	// with an empty local path.
	if s3Config.RepositoryPath != "" || s3Config.S3Credentials != nil {
		if s3Config.S3Credentials == nil {
			return closeOnError(errors.New("rustic S3 repository is configured but credentials are missing"))
		}
		if s3Config.S3Credentials.Bucket == "" {
			return closeOnError(errors.New("rustic S3 repository is configured but its bucket is missing"))
		}
		s3Repo, err := backup.NewS3Repository(backup.Config{
			ServerUUID: serverID, Password: s3Config.RepositoryPassword, BackupType: "s3", LocalPath: s3Config.RepositoryPath,
			S3Config: &backup.S3Config{
				Bucket: s3Config.S3Credentials.Bucket, Region: s3Config.S3Credentials.Region, Endpoint: s3Config.S3Credentials.Endpoint,
				ReadEndpoint: s3Config.S3Credentials.ReadEndpoint,
				AccessKeyID:  s3Config.S3Credentials.AccessKeyID, SecretAccessKey: s3Config.S3Credentials.SecretAccessKey,
				SessionToken: s3Config.S3Credentials.SessionToken, ForcePathStyle: s3Config.S3Credentials.ForcePathStyle,
				DisableSSL: s3Config.S3Credentials.DisableSSL, CACertPath: s3Config.S3Credentials.CACertPath,
			},
		})
		if err != nil {
			return closeOnError(errors.Wrap(err, "failed to open rustic S3 repository for destruction"))
		}
		repositories = append(repositories, deleteAllRepository{
			backupType: "s3", repo: s3Repo,
			evidence: RusticRepositoryEvidence{Adapter: string(backup.RusticS3Adapter), ConfigFingerprint: repositoryRecoveryFingerprint(serverID, "s3", s3Config)},
		})
	}
	return repositories, nil
}

func repositoryRecoveryFingerprint(serverID, backupType string, cfg remote.RusticBackupRequest) string {
	nonSecret := struct {
		ServerID       string `json:"server_id"`
		BackupType     string `json:"backup_type"`
		RepositoryPath string `json:"repository_path"`
		Endpoint       string `json:"endpoint,omitempty"`
		Bucket         string `json:"bucket,omitempty"`
		Region         string `json:"region,omitempty"`
		ForcePathStyle bool   `json:"force_path_style,omitempty"`
		DisableSSL     bool   `json:"disable_ssl,omitempty"`
		CACertPath     string `json:"ca_cert_path,omitempty"`
	}{ServerID: serverID, BackupType: backupType, RepositoryPath: cfg.RepositoryPath}
	if cfg.S3Credentials != nil {
		nonSecret.Endpoint = cfg.S3Credentials.Endpoint
		nonSecret.Bucket = cfg.S3Credentials.Bucket
		nonSecret.Region = cfg.S3Credentials.Region
		nonSecret.ForcePathStyle = cfg.S3Credentials.ForcePathStyle
		nonSecret.DisableSSL = cfg.S3Credentials.DisableSSL
		nonSecret.CACertPath = cfg.S3Credentials.CACertPath
	}
	encoded, _ := json.Marshal(nonSecret)
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

func (j *BackupCreateJob) RecoverOperation(ctx context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
	if checkpoint == nil {
		// Execute persists PrepareOperation before repository initialization or
		// Generate. Requeueing is safe, and Execute's exact-tag preflight still
		// prevents a duplicate if an older visible snapshot already exists.
		return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "backup creation stopped before its durable mutation checkpoint"}, nil
	}
	if checkpoint != nil {
		if err := checkpoint.Validate(); err != nil {
			return RecoveryDecision{}, err
		}
		if checkpoint.Kind != OperationRusticCreate || checkpoint.Create.ServerID != j.serverID ||
			checkpoint.Create.BackupUUID != j.backupUUID || checkpoint.Create.Adapter != j.adapterType {
			return RecoveryDecision{}, errors.New("backup create checkpoint does not match job identity")
		}
		if decision, handled, err := ReconcileCommittedOperation(*checkpoint); handled || err != nil {
			return decision, err
		}
	}

	s, exists := j.serverManager.Get(j.serverID)
	if !exists {
		return RecoveryDecision{}, errors.New("server not found: " + j.serverID)
	}
	lease, err := j.serverManager.AcquireBackupLeaseContext(ctx, j.serverID)
	if err != nil {
		return RecoveryDecision{}, errors.Wrap(err, "failed to acquire backup repository lease for create recovery")
	}
	defer lease.Release()

	evidence := RusticCreateEvidence{ServerID: j.serverID, BackupUUID: j.backupUUID, Adapter: j.adapterType, SourcePath: s.Filesystem().Path()}
	if checkpoint != nil && !sameRecoveryEvidence(checkpoint.Create, &evidence) {
		return RecoveryDecision{}, errors.New("backup create checkpoint source identity changed")
	}
	repository, err := openRusticJobRepository(ctx, j.client, j.serverID, j.adapterType)
	if err != nil {
		return RecoveryDecision{}, err
	}
	defer repository.Close()
	exists, err = repository.Exists(ctx)
	if err != nil {
		return RecoveryDecision{}, errors.Wrap(err, "failed to query repository during create recovery")
	}
	var snapshots []RusticSnapshotObservation
	if exists {
		snapshots, err = observeRusticCreate(ctx, repository, evidence)
		if err != nil {
			return RecoveryDecision{}, errors.Wrap(err, "failed to list snapshots during create recovery")
		}
	}
	return ReconcileRusticCreate(evidence, snapshots)
}

func (j *BackupRestoreJob) RecoverOperation(ctx context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
	if checkpoint == nil {
		// Restore persists its inode evidence immediately before the atomic
		// exchange. Without a checkpoint the live tree was never mutated.
		return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "backup restoration stopped before its durable mutation checkpoint"}, nil
	}
	if err := checkpoint.Validate(); err != nil {
		return RecoveryDecision{}, err
	}
	evidence := checkpoint.Restore
	if checkpoint.Kind != OperationRusticRestore || evidence.ServerID != j.serverID || evidence.BackupUUID != j.backupUUID ||
		evidence.SnapshotID != j.snapshotID || evidence.Adapter != j.adapterType || evidence.TruncateDirectory != j.truncateDirectory {
		return RecoveryDecision{}, errors.New("backup restore checkpoint does not match job identity")
	}
	if decision, handled, err := ReconcileCommittedOperation(*checkpoint); handled || err != nil {
		return decision, err
	}

	s, exists := j.serverManager.Get(j.serverID)
	if !exists {
		return RecoveryDecision{}, errors.New("server not found: " + j.serverID)
	}
	outcome, err := s.RecoverRusticRestore(ctx, server.RusticRestoreOperation{
		LivePath: evidence.LivePath, StagePath: evidence.StagePath,
		LiveIdentity: evidence.LiveIdentity, StageIdentity: evidence.StageIdentity,
		WasSuspended: evidence.WasSuspended, TruncateDirectory: evidence.TruncateDirectory,
	})
	if err != nil {
		return RecoveryDecision{}, err
	}

	switch outcome.Disposition {
	case server.RusticRestoreRecoveryCompleted:
		s.Events().Publish(server.DaemonMessageEvent, "Completed server restoration from rustic backup after daemon recovery.")
		s.Events().Publish(server.BackupRestoreCompletedEvent, "")
		return RecoveryDecision{Disposition: RecoveryCompleted, Result: j.successfulRestoreResult()}, nil
	case server.RusticRestoreRecoveryRetrySafe:
		return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: outcome.Reason}, nil
	case server.RusticRestoreRecoveryUnresolved:
		return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: outcome.Reason}, nil
	default:
		return RecoveryDecision{}, errors.New("server returned an invalid restore recovery outcome")
	}
}

func (j *BackupDeleteJob) RecoverOperation(ctx context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
	evidence := RusticDeleteEvidence{ServerID: j.serverID, BackupUUID: j.backupUUID, SnapshotID: j.snapshotID, Adapter: j.adapterType}
	if checkpoint != nil {
		if err := checkpoint.Validate(); err != nil {
			return RecoveryDecision{}, err
		}
		if checkpoint.Kind != OperationRusticDelete || !sameRecoveryEvidence(checkpoint.Delete, &evidence) {
			return RecoveryDecision{}, errors.New("backup delete checkpoint does not match job identity")
		}
		if decision, handled, err := ReconcileCommittedOperation(*checkpoint); handled || err != nil {
			return decision, err
		}
	}

	if _, exists := j.serverManager.Get(j.serverID); !exists {
		return RecoveryDecision{}, errors.New("server not found: " + j.serverID)
	}
	lease, err := j.serverManager.AcquireBackupLeaseContext(ctx, j.serverID)
	if err != nil {
		return RecoveryDecision{}, errors.Wrap(err, "failed to acquire backup repository lease for delete recovery")
	}
	defer lease.Release()
	repository, err := openRusticJobRepository(ctx, j.client, j.serverID, j.adapterType)
	if err != nil {
		return RecoveryDecision{}, err
	}
	defer repository.Close()
	_, err = repository.GetSnapshot(ctx, j.snapshotID)
	if errors.Is(err, backup.ErrSnapshotNotFound) {
		return ReconcileRusticDelete(evidence, false)
	}
	if err != nil {
		return RecoveryDecision{}, errors.Wrap(err, "failed to query snapshot during delete recovery")
	}
	return ReconcileRusticDelete(evidence, true)
}

func (j *BackupBulkDeleteJob) RecoverOperation(ctx context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
	evidence := RusticBulkDeleteEvidence{ServerID: j.serverID, Groups: bulkDeleteRecoveryGroups(j.groups)}
	if checkpoint != nil {
		if err := checkpoint.Validate(); err != nil {
			return RecoveryDecision{}, err
		}
		if checkpoint.Kind != OperationRusticBulkDelete || !sameRecoveryEvidence(checkpoint.BulkDelete, &evidence) {
			return RecoveryDecision{}, errors.New("bulk delete checkpoint does not match job identity")
		}
		if decision, handled, err := ReconcileCommittedOperation(*checkpoint); handled || err != nil {
			return decision, err
		}
	}
	if _, exists := j.serverManager.Get(j.serverID); !exists {
		return RecoveryDecision{}, errors.New("server not found: " + j.serverID)
	}
	lease, err := j.serverManager.AcquireBackupLeaseContext(ctx, j.serverID)
	if err != nil {
		return RecoveryDecision{}, errors.Wrap(err, "failed to acquire backup repository lease for bulk recovery")
	}
	defer lease.Release()

	present := make(map[string]map[string]bool)
	for _, group := range evidence.Groups {
		if _, alreadyQueried := present[group.Adapter]; alreadyQueried {
			continue
		}
		repository, err := openRusticJobRepository(ctx, j.client, j.serverID, group.Adapter)
		if err != nil {
			return RecoveryDecision{}, err
		}
		exists, queryErr := repository.Exists(ctx)
		if queryErr != nil {
			_ = repository.Close()
			return RecoveryDecision{}, errors.Wrap(queryErr, "failed to query repository during bulk recovery")
		}
		observed := make(map[string]bool)
		// Populate an explicit clean-absence observation for every persisted
		// target. Reconciliation rejects a missing key, so a partial/broken query
		// can never be confused with an absent snapshot.
		for _, candidateGroup := range evidence.Groups {
			if candidateGroup.Adapter != group.Adapter {
				continue
			}
			for _, item := range candidateGroup.Backups {
				if item.SnapshotID != "" {
					observed[item.SnapshotID] = false
				}
			}
		}
		if exists {
			snapshots, listErr := repository.ListSnapshots(ctx, nil)
			if listErr != nil {
				_ = repository.Close()
				return RecoveryDecision{}, errors.Wrap(listErr, "failed to list snapshots during bulk recovery")
			}
			for _, candidateGroup := range evidence.Groups {
				if candidateGroup.Adapter != group.Adapter {
					continue
				}
				for _, item := range candidateGroup.Backups {
					if item.SnapshotID == "" {
						continue
					}
					_, resolveErr := backup.ResolveSnapshotIdentifier(item.SnapshotID, snapshots)
					switch {
					case resolveErr == nil:
						observed[item.SnapshotID] = true
					case errors.Is(resolveErr, backup.ErrSnapshotNotFound):
						observed[item.SnapshotID] = false
					default:
						_ = repository.Close()
						return RecoveryDecision{}, errors.Wrap(resolveErr, "failed to resolve snapshot during bulk recovery")
					}
				}
			}
		}
		_ = repository.Close()
		present[group.Adapter] = observed
	}
	return ReconcileRusticBulkDelete(evidence, present)
}

func (j *BackupDeleteAllJob) RecoverOperation(ctx context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
	if checkpoint == nil {
		// Execute persists its checkpoint before the first DeleteSnapshot call.
		return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "delete-all stopped before its first durable mutation"}, nil
	}
	if err := checkpoint.Validate(); err != nil {
		return RecoveryDecision{}, err
	}
	if checkpoint.Kind != OperationRusticDeleteAll || checkpoint.DeleteAll.ServerID != j.serverID || checkpoint.DeleteAll.BackupCount != len(j.backups) {
		return RecoveryDecision{}, errors.New("delete-all checkpoint does not match job identity")
	}
	if decision, handled, err := ReconcileCommittedOperation(*checkpoint); handled || err != nil {
		return decision, err
	}

	repositories, err := j.openDeleteAllRepositories(ctx, j.serverID)
	if err != nil {
		return RecoveryDecision{}, err
	}
	defer func() {
		for _, repository := range repositories {
			_ = repository.repo.Close()
		}
	}()
	current := make([]RusticRepositoryEvidence, 0, len(repositories))
	for _, repository := range repositories {
		current = append(current, repository.evidence)
	}
	if !sameRecoveryEvidence(checkpoint.DeleteAll.Repositories, current) {
		return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "delete-all repository identity changed after restart"}, nil
	}
	return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "delete-all repository destruction is idempotent"}, nil
}

func (j *BackupPruneJob) RecoverOperation(_ context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
	evidence := RusticPruneEvidence{ServerID: j.serverID, Adapter: j.adapterType}
	if checkpoint != nil {
		if err := checkpoint.Validate(); err != nil {
			return RecoveryDecision{}, err
		}
		if checkpoint.Kind != OperationRusticPrune || !sameRecoveryEvidence(checkpoint.Prune, &evidence) {
			return RecoveryDecision{}, errors.New("prune checkpoint does not match job identity")
		}
		if decision, handled, err := ReconcileCommittedOperation(*checkpoint); handled || err != nil {
			return decision, err
		}
	}
	return ReconcileRusticPrune(evidence)
}

func sameRecoveryEvidence(first, second interface{}) bool {
	left, leftErr := json.Marshal(first)
	right, rightErr := json.Marshal(second)
	return leftErr == nil && rightErr == nil && string(left) == string(right)
}

var (
	_ RecoverableJob = (*BackupCreateJob)(nil)
	_ RecoverableJob = (*BackupRestoreJob)(nil)
	_ RecoverableJob = (*BackupDeleteJob)(nil)
	_ RecoverableJob = (*BackupBulkDeleteJob)(nil)
	_ RecoverableJob = (*BackupDeleteAllJob)(nil)
	_ RecoverableJob = (*BackupPruneJob)(nil)
)
