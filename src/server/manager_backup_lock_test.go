package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBackupLeaseRemovalKeepsWaitersOnSameLock(t *testing.T) {
	m := NewEmptyManager(nil)
	first := m.AcquireBackupLease("server-1")

	type leaseResult struct {
		lease *BackupLease
		err   error
	}
	acquired := make(chan leaseResult, 1)
	go func() {
		lease, err := m.AcquireBackupLeaseContext(context.Background(), "server-1")
		acquired <- leaseResult{lease: lease, err: err}
	}()
	waitForBackupLockReferences(t, m, "server-1", 2)

	m.scheduleBackupLockRemoval("server-1")
	first.Release()

	result := <-acquired
	require.NoError(t, result.err)
	second := result.lease
	require.Same(t, first.lock, second.lock)
	second.Release()
	waitForBackupLockMissing(t, m, "server-1")
}

func TestRetiredBackupLeaseRejectsWaitingAndNewAccess(t *testing.T) {
	m := NewEmptyManager(nil)
	first := m.AcquireBackupLease("server-1")

	waiterResult := make(chan error, 1)
	go func() {
		_, err := m.AcquireBackupLeaseContext(context.Background(), "server-1")
		waiterResult <- err
	}()
	waitForBackupLockReferences(t, m, "server-1", 2)

	m.RetireBackupRepository("server-1")
	require.ErrorIs(t, <-waiterResult, ErrBackupRepositoryRetired)
	_, err := m.AcquireBackupLeaseContext(context.Background(), "server-1")
	require.ErrorIs(t, err, ErrBackupRepositoryRetired)

	first.Release()
	m.backupOperationsMu.Lock()
	_, retained := m.backupOperations["server-1"]
	m.backupOperationsMu.Unlock()
	require.True(t, retained, "retirement must remain after cleanup")
	_, err = m.AcquireBackupLeaseContext(context.Background(), "server-1")
	require.ErrorIs(t, err, ErrBackupRepositoryRetired, "cleanup completion must not admit a stalled request")

	m.ReactivateBackupRepository("server-1")
	waitForBackupLockMissing(t, m, "server-1")
	reactivated := m.AcquireBackupLease("server-1")
	reactivated.Release()
}

func TestBackupLeaseWaitHonorsCancellation(t *testing.T) {
	m := NewEmptyManager(nil)
	first := m.AcquireBackupLease("server-1")
	defer first.Release()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := m.AcquireBackupLeaseContext(ctx, "server-1")
	require.True(t, errors.Is(err, context.Canceled))
}

func waitForBackupLockReferences(t *testing.T, m *Manager, serverID string, references int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		m.backupOperationsMu.Lock()
		entry := m.backupOperations[serverID]
		matched := entry != nil && entry.references == references
		m.backupOperationsMu.Unlock()
		if matched {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("backup lock %q did not reach %d references", serverID, references)
}

func waitForBackupLockMissing(t *testing.T, m *Manager, serverID string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		m.backupOperationsMu.Lock()
		_, exists := m.backupOperations[serverID]
		m.backupOperationsMu.Unlock()
		if !exists {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("backup lock %q was not removed", serverID)
}
