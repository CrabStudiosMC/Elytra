package jobs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/google/uuid"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/backup"
)

const defaultBackupDeleteAllTimeout = 24 * time.Hour

// BackupDeleteAllJob handles deletion of all backups and repository destruction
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

func (j *BackupDeleteAllJob) GetID() string      { return j.id }
func (j *BackupDeleteAllJob) GetType() string    { return "backup_delete_all" }
func (j *BackupDeleteAllJob) GetProgress() int   { return j.progress }
func (j *BackupDeleteAllJob) GetMessage() string { return j.message }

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
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	logger := log.WithFields(log.Fields{
		"job_id":       j.id,
		"server_id":    j.serverID,
		"backup_count": len(j.backups),
	})

	reporter.ReportProgress(5, "Locating server...")

	s, lease, err := acquireBackupServer(ctx, j.serverManager, j.serverID)
	if err != nil {
		return nil, err
	}
	defer lease.Release()

	// Capture and open every configured repository before the first deletion.
	// The checkpoint fingerprints only non-secret location fields; credentials
	// remain in these in-memory repository handles.
	repositories, err := j.openDeleteAllRepositories(ctx, s.ID())
	if err != nil {
		return nil, err
	}
	defer closeDeleteAllRepositories(repositories)
	if err := validateDeleteAllRepositoryCoverage(j.backups, repositories); err != nil {
		return nil, err
	}

	durable, err := requireDurableOperationReporter(reporter)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	if err := durable.PrepareOperation(OperationCheckpoint{
		Version: operationCheckpointVersion, Kind: OperationRusticDeleteAll, Phase: OperationPrepared,
		PreparedAt: now, UpdatedAt: now,
		DeleteAll: &RusticDeleteAllEvidence{ServerID: s.ID(), BackupCount: len(j.backups), Repositories: deleteAllRepositoryEvidence(repositories)},
	}); err != nil {
		return nil, errors.Wrap(err, "failed to persist delete-all checkpoint")
	}

	deletedCount := 0
	failedCount := 0
	reporter.ReportProgress(15, "Permanently purging repository objects...")

	// Destroy all found repositories - MUST succeed for job to be successful
	destroyedRepos := 0
	var destroyErrors []string

	for index, repository := range repositories {
		if err := ctx.Err(); err != nil {
			return nil, errors.Errorf("delete-all timed out or was cancelled before repository purge completed: %v", err)
		}
		progress := 15 + (70 * index / max(len(repositories), 1))
		reporter.ReportProgress(progress, fmt.Sprintf("Purging %s repository...", repository.backupType))
		logger.WithField("backup_type", repository.backupType).Info("destroying repository")

		if err := repository.repo.Destroy(ctx); err != nil {
			logger.WithError(err).Error("failed to destroy repository")
			destroyErrors = append(destroyErrors, fmt.Sprintf("failed to destroy %s repository: %s", repository.backupType, err))
		} else {
			logger.WithField("backup_type", repository.backupType).Info("repository destroyed successfully")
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

		errorMsg := "failed to destroy repositories: " + strings.Join(destroyErrors, "; ")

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

type deleteAllRepository struct {
	backupType string
	repo       backup.Repository
	evidence   RusticRepositoryEvidence
}

func closeDeleteAllRepositories(repositories []deleteAllRepository) {
	for _, repository := range repositories {
		_ = repository.repo.Close()
	}
}

func deleteAllRepositoryEvidence(repositories []deleteAllRepository) []RusticRepositoryEvidence {
	evidence := make([]RusticRepositoryEvidence, 0, len(repositories))
	for _, repository := range repositories {
		evidence = append(evidence, repository.evidence)
	}
	return evidence
}

func (j *BackupDeleteAllJob) openDeleteAllRepositories(ctx context.Context, serverID string) ([]deleteAllRepository, error) {
	repositories := make([]deleteAllRepository, 0, 2)
	closeOnError := func(err error) ([]deleteAllRepository, error) {
		closeDeleteAllRepositories(repositories)
		return nil, err
	}

	localConfig, err := j.client.GetServerRusticConfig(ctx, serverID, "local")
	if err != nil {
		return nil, errors.Wrap(err, "failed to get rustic local configuration for repository destruction")
	}
	if localConfig.RepositoryPath != "" {
		localRepo, err := backup.NewLocalRepository(backup.ConfigFromRemote(serverID, "local", localConfig))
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
		s3Repo, err := backup.NewS3Repository(backup.ConfigFromRemote(serverID, "s3", s3Config))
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

func (j *BackupDeleteAllJob) RecoverOperation(ctx context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
	if checkpoint == nil {
		// Execute persists its checkpoint before destroying the first repository.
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
	defer closeDeleteAllRepositories(repositories)
	if !sameRecoveryEvidence(checkpoint.DeleteAll.Repositories, deleteAllRepositoryEvidence(repositories)) {
		return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "delete-all repository identity changed after restart"}, nil
	}
	return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "delete-all repository destruction is idempotent"}, nil
}
