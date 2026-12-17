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

// BackupBulkDeleteJob forgets snapshots in batches. Pruning runs separately.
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

func (j *BackupBulkDeleteJob) GetID() string      { return j.id }
func (j *BackupBulkDeleteJob) GetType() string    { return "backup_bulk_delete" }
func (j *BackupBulkDeleteJob) GetProgress() int   { return j.progress }
func (j *BackupBulkDeleteJob) GetMessage() string { return j.message }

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
		if !validRusticAdapter(group.adapterType) {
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

	s, lease, err := acquireBackupServer(ctx, j.serverManager, j.serverID)
	if err != nil {
		return nil, err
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

	// The manager reports the whole batch. Emit a separate running event
	// for each row before waiting on the first repository.
	for _, group := range j.groups {
		for _, b := range group.backups {
			j.emitBackupDeleteStart(s, b.backupUUID, group.adapterType)
		}
	}

	results := make([]map[string]interface{}, 0)
	failedCount := 0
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

		repository, err := j.forgetGroup(ctx, s, group, groupLogger)
		if err != nil {
			for _, b := range group.backups {
				results = append(results, j.emitBackupResult(s, b.backupUUID, group.adapterType, false, err.Error()))
			}
			failedCount += len(group.backups)
			if repository != nil {
				_ = repository.Close()
			}
			continue
		}

		for _, b := range group.backups {
			results = append(results, j.emitBackupResult(s, b.backupUUID, group.adapterType, true, ""))
		}

		// Repository size is optional and deliberately deferred until the durable
		// operation result has been persisted below.
		repositoriesForSize = append(repositoriesForSize, repositorySizeCheck{
			repository: repository,
			logger:     groupLogger,
			adapter:    group.adapterType,
		})
	}

	// The panel still needs per-backup results when only some groups fail.
	successfulCount := len(results) - failedCount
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

	if sizes := bulkDeleteRepositorySizes(ctx, repositoriesForSize); len(sizes) > 0 {
		result["repository_sizes"] = sizes
	}

	reporter.ReportProgress(100, fmt.Sprintf("Bulk delete complete: %d succeeded, %d failed", successfulCount, failedCount))

	logger.WithFields(log.Fields{
		"successful_count": successfulCount,
		"failed_count":     failedCount,
	}).Info("bulk backup delete job complete")

	return result, nil
}

type repositorySizeCheck struct {
	repository backup.Repository
	logger     *log.Entry
	adapter    string
}

// The caller owns the repository once opened, including on a failed delete.
func (j *BackupBulkDeleteJob) forgetGroup(ctx context.Context, s *server.Server, group bulkDeleteGroup, logger *log.Entry) (backup.Repository, error) {
	// Failed backups without a snapshot ID are already absent.
	var snapshotIDs []string
	for _, b := range group.backups {
		if b.snapshotID != "" {
			snapshotIDs = append(snapshotIDs, b.snapshotID)
		}
	}

	repository, err := openRusticJobRepository(ctx, j.client, s.ID(), group.adapterType)
	if err != nil {
		logger.WithError(err).Error("failed to open repository for group")
		return nil, err
	}
	for _, b := range group.backups {
		j.emitBackupDeleteProgress(s, b.backupUUID, group.adapterType)
	}
	if len(snapshotIDs) > 0 {
		if err := repository.DeleteSnapshots(ctx, snapshotIDs); err != nil {
			logger.WithError(err).Error("batched forget failed for group")
			return repository, err
		}
	}
	return repository, nil
}

// Keep local and S3 accounting separate. A failed size query cannot undo a
// committed deletion.
func bulkDeleteRepositorySizes(ctx context.Context, checks []repositorySizeCheck) map[string]int64 {
	sizes := make(map[string]int64, len(checks))
	for _, check := range checks {
		sizeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		size, err := check.repository.GetRepositorySize(sizeCtx)
		cancel()
		if err != nil {
			check.logger.WithError(err).Warn("failed to get repository size after bulk delete")
			continue
		}
		sizes[check.adapter] = size
		check.logger.WithField("repository_size_bytes", size).Info("repository size retrieved after bulk delete")
	}
	return sizes
}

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
		observed, err := j.observeBulkDelete(ctx, group.Adapter, evidence.Groups)
		if err != nil {
			return RecoveryDecision{}, err
		}
		present[group.Adapter] = observed
	}
	return ReconcileRusticBulkDelete(evidence, present)
}

// Observe all groups using this adapter against a single repository listing.
// Record explicit absences so a partial query can never imply a successful delete.
func (j *BackupBulkDeleteJob) observeBulkDelete(ctx context.Context, adapter string, groups []RusticDeleteGroupEvidence) (map[string]bool, error) {
	repository, err := openRusticJobRepository(ctx, j.client, j.serverID, adapter)
	if err != nil {
		return nil, err
	}
	defer repository.Close()
	exists, err := repository.Exists(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "failed to query repository during bulk recovery")
	}
	var snapshots []*backup.Snapshot
	if exists {
		snapshots, err = repository.ListSnapshots(ctx, nil)
		if err != nil {
			return nil, errors.Wrap(err, "failed to list snapshots during bulk recovery")
		}
	}

	observed := make(map[string]bool)
	for _, group := range groups {
		if group.Adapter != adapter {
			continue
		}
		for _, item := range group.Backups {
			if item.SnapshotID == "" {
				continue
			}
			if !exists {
				observed[item.SnapshotID] = false
				continue
			}
			_, err := backup.ResolveSnapshotIdentifier(item.SnapshotID, snapshots)
			if err != nil && !snapshotLookupIsMissing(err) {
				return nil, errors.Wrap(err, "failed to resolve snapshot during bulk recovery")
			}
			observed[item.SnapshotID] = err == nil
		}
	}
	return observed, nil
}
