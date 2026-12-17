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

// NewBackupCreateJob creates a new backup creation job
func NewBackupCreateJob(data map[string]interface{}, serverManager *server.Manager, client remote.Client) (Job, error) {
	serverID, backupUUID, err := backupJobIDs(data)
	if err != nil {
		return nil, err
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

func (j *BackupCreateJob) GetID() string      { return j.id }
func (j *BackupCreateJob) GetType() string    { return "backup_create" }
func (j *BackupCreateJob) GetProgress() int   { return j.progress }
func (j *BackupCreateJob) GetMessage() string { return j.message }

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

	s, lease, err := acquireBackupServer(ctx, j.serverManager, j.serverID)
	if err != nil {
		return nil, err
	}
	defer lease.Release()

	logger.Debug("acquired backup operation lock for server")

	reporter.ReportProgress(20, "Initializing backup adapter...")

	adapter, err := j.openBackup(ctx, s.ID())
	if err != nil {
		return nil, err
	}
	defer adapter.Close()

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

func (j *BackupCreateJob) openBackup(ctx context.Context, serverID string) (*backup.RusticBackup, error) {
	var backend string
	switch backup.AdapterType(j.adapterType) {
	case backup.RusticLocalAdapter:
		backend = "local"
	case backup.RusticS3Adapter:
		backend = "s3"
	default:
		return nil, errors.New("unsupported backup adapter: " + j.adapterType)
	}

	settings, err := j.client.GetServerRusticConfig(ctx, serverID, backend)
	if err != nil {
		return nil, errors.Wrap(err, "failed to get server rustic config")
	}
	cfg := backup.ConfigFromRemote(serverID, backend, settings)
	cfg.BackupUUID = j.backupUUID
	cfg.IgnorePatterns = j.ignore
	return backup.NewRusticBackup(j.client, cfg)
}

func (j *BackupCreateJob) performBackupWithProgress(ctx context.Context, reporter ProgressReporter, s *server.Server, adapter *backup.RusticBackup) (map[string]interface{}, error) {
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

	repository := adapter.GetRepository()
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
		return addRepositorySizeToResult(ctx, repository, decision.Result, "backup creation", log.Log), nil
	}

	ignored := adapter.Ignored()
	if ignored == "" {
		reporter.ReportProgress(35, "Reading server ignore patterns...")
	}
	ignored, err = s.BackupIgnorePatterns(ctx, ignored)
	if err != nil {
		return nil, err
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
		"size":        ad.Size,
	}
	// The rustic command has committed the snapshot. Persist the exact essential
	// result before repository-size accounting or any other optional work.
	if err := durable.CommitOperation(result); err != nil {
		return nil, errors.Wrap(err, "failed to persist backup creation result")
	}

	reporter.ReportProgress(90, "Calculating repository size...")
	return addRepositorySizeToResult(ctx, repository, result, "backup creation", log.Log), nil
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
		// Treat repository-side filters as an optimisation, not an identity
		// boundary. This also protects reconciliation if a backend broadens or
		// ignores tag filters in a future release.
		if rusticCreateSnapshotMatches(evidence, observation) {
			observations = append(observations, observation)
		}
	}
	return observations, nil
}

func (j *BackupCreateJob) RecoverOperation(ctx context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
	if checkpoint == nil {
		// The preflight checks the backup UUID before generating a new snapshot.
		return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "backup creation stopped before its durable mutation checkpoint"}, nil
	}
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
	if !sameRecoveryEvidence(checkpoint.Create, &evidence) {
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
