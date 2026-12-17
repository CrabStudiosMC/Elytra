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

// BackupPruneJob reclaims storage from Rustic repositories.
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
	if !validRusticAdapter(j.adapterType) {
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

	s, lease, err := acquireBackupServer(ctx, j.serverManager, j.serverID)
	if err != nil {
		return nil, err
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

	addRepositorySizeToResult(sizeCtx, repository, result, "prune", logger)

	reporter.ReportProgress(100, "Repository pruned")
	return result, nil
}

func (j *BackupPruneJob) openRepository(ctx context.Context, serverID string, adapterType backup.AdapterType) (backup.Repository, error) {

	if !validRusticAdapter(string(adapterType)) {
		return nil, errors.New("unsupported adapter for prune: " + string(adapterType))
	}
	return openRusticJobRepository(ctx, j.client, serverID, string(adapterType))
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
