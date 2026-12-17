package jobs

import (
	"context"
	"fmt"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/google/uuid"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/backup"
)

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

// NewBackupDeleteJob creates a new backup deletion job
func NewBackupDeleteJob(data map[string]interface{}, serverManager *server.Manager, client remote.Client) (Job, error) {
	serverID, backupUUID, err := backupJobIDs(data)
	if err != nil {
		return nil, err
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

func (j *BackupDeleteJob) GetID() string      { return j.id }
func (j *BackupDeleteJob) GetType() string    { return "backup_delete" }
func (j *BackupDeleteJob) GetProgress() int   { return j.progress }
func (j *BackupDeleteJob) GetMessage() string { return j.message }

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

	s, lease, err := acquireBackupServer(ctx, j.serverManager, j.serverID)
	if err != nil {
		return nil, err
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
		return j.deleteRusticBackup(ctx, reporter, durable, s.ID(), "local", logger)
	case backup.RusticS3Adapter:
		return j.deleteRusticBackup(ctx, reporter, durable, s.ID(), "s3", logger)
	default:
		return nil, errors.New("unsupported backup adapter type: " + j.adapterType)
	}
}

func (j *BackupDeleteJob) deleteRusticBackup(ctx context.Context, reporter ProgressReporter, durable DurableOperationReporter, serverID, kind string, logger *log.Entry) (map[string]interface{}, error) {
	label := kind
	if kind == "s3" {
		label = "S3"
	}
	reporter.ReportProgress(30, "Getting rustic "+label+" configuration...")
	cfg, err := j.client.GetServerRusticConfig(ctx, serverID, kind)
	if err != nil {
		if kind == "s3" {
			logger.WithError(err).Error("Failed to get server rustic config")
			return nil, errors.Wrap(err, "failed to get server rustic S3 config")
		}
		return nil, errors.Wrap(err, "failed to get server rustic config")
	}
	if kind == "s3" && cfg.S3Credentials == nil {
		logger.Error("rustic S3 credentials not configured")
		return nil, errors.New("rustic S3 credentials not configured")
	}

	reporter.ReportProgress(50, "Locating rustic "+label+" backup...")
	snapshot, err := locateJobSnapshot(ctx, j.client, serverID, j.snapshotID, kind, cfg)
	// Only an explicit not-found response is idempotent. A failed Rustic
	// command can also mean an authentication, network or corruption error.
	if err != nil {
		if kind == "s3" {
			logger.WithError(err).Warn("Failed to locate rustic backup - snapshot may already be deleted")
		} else {
			logger.WithError(err).Warn("LocateRusticBySnapshotID failed - snapshot may already be deleted")
		}
		if !snapshotLookupIsMissing(err) {
			return nil, errors.Wrap(err, "failed to locate rustic "+label+" backup")
		}
	}

	result := map[string]interface{}{
		"deleted":    true,
		"type":       j.adapterType,
		"successful": true,
	}
	var repository backup.Repository
	alreadyDeleted := err != nil
	if alreadyDeleted {
		result["already_deleted"] = true
		logger.Info("Snapshot already deleted - treating as successful deletion for idempotent cleanup")
	} else {
		defer snapshot.Close()
		repository = snapshot.GetRepository()
		reporter.ReportProgress(70, "Deleting rustic "+label+" backup...")
		if err := snapshot.RemoveContext(ctx); err != nil {
			if kind == "s3" {
				logger.WithError(err).Error("Failed to remove rustic S3 backup")
			}
			return nil, errors.Wrap(err, "failed to delete rustic "+label+" backup")
		}
	}

	// Persist the mutation before opening another repository or measuring size.
	reporter.ReportProgress(90, "Calculating repository size...")
	if !alreadyDeleted && kind == "local" {
		logger.Info("retrieving repository size after local deletion")
	}
	if err := durable.CommitOperation(result); err != nil {
		if alreadyDeleted {
			return nil, errors.Wrap(err, "failed to persist idempotent "+label+" deletion result")
		}
		return nil, errors.Wrap(err, "failed to persist "+label+" deletion result")
	}

	operation := label + " deletion"
	if alreadyDeleted {
		// A failed lookup has already closed its repository. Reuse the original
		// configuration so that the size refers to the same repository.
		if kind == "s3" {
			repository, err = backup.NewS3Repository(backup.ConfigFromRemote(serverID, "s3", cfg))
		} else {
			repository, err = backup.NewLocalRepository(backup.ConfigFromRemote(serverID, "local", cfg))
		}
		if err != nil {
			return nil, errors.Wrap(err, "failed to open rustic "+label+" repository after idempotent delete")
		}
		defer repository.Close()
		operation = "already-deleted snapshot"
	}
	if repository != nil {
		sizeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		addRepositorySizeToResult(sizeCtx, repository, result, operation, logger)
	} else {
		logger.Warn("repository was nil after Remove() call - skipping size calculation")
	}

	if alreadyDeleted {
		reporter.ReportProgress(100, "Backup already deleted - cleanup successful")
	} else {
		if kind == "local" {
			reporter.ReportProgress(100, "Backup deleted successfully")
		}
		logger.Info("successfully deleted rustic " + label + " backup")
	}
	return result, nil
}

func snapshotLookupIsMissing(err error) bool {
	return errors.Is(err, backup.ErrSnapshotNotFound)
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
