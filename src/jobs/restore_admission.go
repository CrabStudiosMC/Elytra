package jobs

import (
	"context"
	"fmt"
	"sort"
)

// QuarantinePreparedRusticRestores closes filesystem and start admission for
// every server with a durable prepared restore checkpoint. Startup must call
// this after LoadState and before any server bootstrap, cron, SFTP, HTTP, or
// Panel state reset. Recovery later reactivates only a proven safe root.
func (m *Manager) QuarantinePreparedRusticRestores(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	serverManager := m.serverManager
	serverIDs := make(map[string]struct{})
	for jobID, record := range m.jobs {
		checkpoint := record.operation
		if checkpoint == nil || checkpoint.Phase != OperationPrepared || checkpoint.Kind != OperationRusticRestore || checkpoint.Restore == nil {
			continue
		}
		if record.serverID != "" && record.serverID != checkpoint.Restore.ServerID {
			m.mu.Unlock()
			return fmt.Errorf("prepared restore job %s checkpoint server does not match job server", jobID)
		}
		serverIDs[checkpoint.Restore.ServerID] = struct{}{}
	}
	m.mu.Unlock()

	if len(serverIDs) == 0 {
		return nil
	}
	if serverManager == nil {
		return fmt.Errorf("cannot quarantine prepared restores without a server manager")
	}
	ids := make([]string, 0, len(serverIDs))
	for id := range serverIDs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		s, exists := serverManager.Get(id)
		if !exists {
			return fmt.Errorf("cannot quarantine prepared restore for missing server %s", id)
		}
		if err := s.QuarantineFilesystemForRecovery(ctx); err != nil {
			return fmt.Errorf("quarantine prepared restore for server %s: %w", id, err)
		}
	}
	return nil
}
