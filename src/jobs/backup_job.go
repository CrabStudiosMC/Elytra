package jobs

import (
	"context"
	"encoding/json"
	"fmt"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/backup"
)

func backupJobIDs(data map[string]interface{}) (string, string, error) {
	serverID, _ := data["server_id"].(string)
	if serverID == "" {
		return "", "", fmt.Errorf("server_id is required")
	}
	backupUUID, _ := data["backup_uuid"].(string)
	if backupUUID == "" {
		return "", "", fmt.Errorf("backup_uuid is required")
	}
	return serverID, backupUUID, nil
}

// The job holds the server's repository lease across the entire operation,
// including any durable checkpoints and final size queries.
func acquireBackupServer(ctx context.Context, manager *server.Manager, serverID string) (*server.Server, *server.BackupLease, error) {
	s, exists := manager.Get(serverID)
	if !exists {
		return nil, nil, errors.New("server not found: " + serverID)
	}
	lease, err := manager.AcquireBackupLeaseContext(ctx, serverID)
	if err != nil {
		return nil, nil, errors.Wrap(err, "failed to acquire backup repository lease")
	}
	return s, lease, nil
}

func requireDurableOperationReporter(reporter ProgressReporter) (DurableOperationReporter, error) {
	durable, ok := reporter.(DurableOperationReporter)
	if !ok {
		return nil, errors.New("job manager does not support durable operation checkpoints")
	}
	return durable, nil
}

func addRepositorySizeToResult(ctx context.Context, repository backup.Repository, result map[string]interface{}, operation string, logger log.Interface) map[string]interface{} {
	repoSize, sizeErr := repository.GetRepositorySize(ctx)
	if sizeErr != nil {
		logger.WithError(sizeErr).Warn("Failed to get repository size after " + operation)
		result["repository_size_error"] = sizeErr.Error()
	} else {
		result["repository_size"] = repoSize
		logger.WithField("repository_size_bytes", repoSize).Info("Repository size retrieved after " + operation)
	}
	return result
}

func openRusticJobRepository(ctx context.Context, client remote.Client, serverID, adapter string) (backup.Repository, error) {
	switch backup.AdapterType(adapter) {
	case backup.RusticLocalAdapter:
		cfg, err := client.GetServerRusticConfig(ctx, serverID, "local")
		if err != nil {
			return nil, errors.Wrap(err, "failed to get server rustic config")
		}
		return backup.NewLocalRepository(backup.ConfigFromRemote(serverID, "local", cfg))
	case backup.RusticS3Adapter:
		cfg, err := client.GetServerRusticConfig(ctx, serverID, "s3")
		if err != nil {
			return nil, errors.Wrap(err, "failed to get server rustic S3 config")
		}
		if cfg.S3Credentials == nil {
			return nil, errors.New("rustic S3 credentials not configured")
		}
		return backup.NewS3Repository(backup.ConfigFromRemote(serverID, "s3", cfg))
	default:
		return nil, errors.New("unsupported rustic adapter: " + adapter)
	}
}

func locateJobSnapshot(ctx context.Context, client remote.Client, serverID, snapshotID, kind string, cfg remote.RusticBackupRequest) (*backup.RusticBackup, error) {
	var credentials *remote.S3Credentials
	if kind == "s3" {
		credentials = cfg.S3Credentials
	}
	return backup.LocateRusticBySnapshotIDContext(ctx, client, serverID, snapshotID, kind, credentials, cfg.RepositoryPassword, cfg.RepositoryPath)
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
