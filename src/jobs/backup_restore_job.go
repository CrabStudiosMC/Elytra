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

// NewBackupRestoreJob creates a new backup restoration job
func NewBackupRestoreJob(data map[string]interface{}, serverManager *server.Manager, client remote.Client) (Job, error) {
	serverID, backupUUID, err := backupJobIDs(data)
	if err != nil {
		return nil, err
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

func (j *BackupRestoreJob) GetID() string      { return j.id }
func (j *BackupRestoreJob) GetType() string    { return "backup_restore" }
func (j *BackupRestoreJob) GetProgress() int   { return j.progress }
func (j *BackupRestoreJob) GetMessage() string { return j.message }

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

	s, lease, err := acquireBackupServer(ctx, j.serverManager, j.serverID)
	if err != nil {
		return nil, err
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

	rusticBackup, err := locateJobSnapshot(ctx, j.client, s.ID(), j.snapshotID, backupType, rusticConfig)
	if err != nil {
		return nil, errors.Wrap(err, "failed to locate rustic backup for restore")
	}
	defer rusticBackup.Close()
	// The panel's callback uses its backup UUID, not Rustic's snapshot ID.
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
