package jobs

import (
	"time"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
)

// SetupJobs registers all available job types with the manager
func SetupJobs(manager *Manager, serverManager *server.Manager, client remote.Client) {
	manager.RegisterJobType("backup_create", func(data map[string]interface{}) (Job, error) {
		return NewBackupCreateJob(data, serverManager, client)
	})

	manager.RegisterJobType("backup_delete", func(data map[string]interface{}) (Job, error) {
		return NewBackupDeleteJob(data, serverManager, client)
	})

	manager.RegisterJobType("backup_restore", func(data map[string]interface{}) (Job, error) {
		return NewBackupRestoreJob(data, serverManager, client)
	})

	manager.RegisterJobType("backup_delete_all", func(data map[string]interface{}) (Job, error) {
		seconds := config.Get().System.Backups.Rustic.DeleteAllTimeout
		timeout := defaultBackupDeleteAllTimeout
		if seconds > 0 {
			timeout = time.Duration(seconds) * time.Second
		}
		return NewBackupDeleteAllJob(data, serverManager, client, timeout)
	})

	manager.RegisterJobType("backup_prune", func(data map[string]interface{}) (Job, error) {
		return NewBackupPruneJob(data, serverManager, client)
	})

	manager.RegisterJobType("backup_bulk_delete", func(data map[string]interface{}) (Job, error) {
		return NewBackupBulkDeleteJob(data, serverManager, client)
	})

	manager.RegisterJobType(backupIntegrityJobType, func(data map[string]interface{}) (Job, error) {
		seconds := config.Get().System.Backups.Rustic.IntegrityCheckTimeout
		timeout := defaultBackupIntegrityTimeout
		if seconds > 0 {
			timeout = time.Duration(seconds) * time.Second
			if timeout <= 0 {
				timeout = defaultBackupIntegrityTimeout
			}
		}

		return NewBackupIntegrityJob(data, serverManager, client, timeout)
	})
}
