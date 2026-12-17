package server

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
)

func testConfig(t *testing.T) *config.Configuration {
	t.Helper()
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	if previous := config.GetIfConfigured(); previous != nil {
		t.Cleanup(func() { config.Set(previous) })
	}
	cfg.AuthenticationToken = uuid.NewString()
	return cfg
}

func testServer(t *testing.T, client remote.Client) *Server {
	t.Helper()
	s, err := New(client)
	require.NoError(t, err)
	t.Cleanup(s.CtxCancel)
	return s
}

func configurationSecurityResponse(t *testing.T, id string, disk int64) remote.ServerConfigurationResponse {
	t.Helper()
	settings, err := json.Marshal(map[string]any{"uuid": id, "build": map[string]any{"disk_space": disk}})
	require.NoError(t, err)
	return remote.ServerConfigurationResponse{Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{}}
}

func TestConfigurationRejectsInvalidAndChangedServerIdentity(t *testing.T) {
	config.Set(testConfig(t))
	s := testServer(t, nil)
	for _, id := range []string{"", "../outside", "not-a-uuid", "/etc/passwd"} {
		require.Error(t, s.SyncWithConfiguration(configurationSecurityResponse(t, id, 1)))
		require.Empty(t, s.ID())
	}
	id := uuid.NewString()
	require.NoError(t, s.SyncWithConfiguration(configurationSecurityResponse(t, id, 1)))
	require.Error(t, s.SyncWithConfiguration(configurationSecurityResponse(t, uuid.NewString(), 2)))
	require.Equal(t, id, s.ID())
	require.EqualValues(t, 1024*1024, s.DiskSpace())
	require.NoError(t, s.SyncWithConfiguration(configurationSecurityResponse(t, id, 2)))
	require.EqualValues(t, 2*1024*1024, s.DiskSpace())
}

func TestConfigurationSnapshotDoesNotCopyLiveMutex(t *testing.T) {
	config.Set(testConfig(t))
	s := testServer(t, nil)
	id := uuid.NewString()
	responses := []remote.ServerConfigurationResponse{configurationSecurityResponse(t, id, 1), configurationSecurityResponse(t, id, 2)}
	require.NoError(t, s.SyncWithConfiguration(responses[0]))
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for j := 0; j < 100; j++ {
				if err := s.SyncWithConfiguration(responses[j%2]); err != nil {
					t.Error(err)
					return
				}
			}
		})
		wg.Go(func() {
			for range 100 {
				snapshot := s.cfg.snapshot()
				if snapshot.GetUuid() != id {
					t.Error("snapshot identity changed")
					return
				}
				snapshot.SetSuspended(true)
				if s.IsSuspended() {
					t.Error("snapshot mutation changed live suspension")
					return
				}
			}
		})
	}
	wg.Wait()
	encoded, err := json.Marshal(s.cfg.snapshot())
	require.NoError(t, err)
	var data map[string]any
	require.NoError(t, json.Unmarshal(encoded, &data))
	require.Equal(t, id, data["uuid"])
	require.Contains(t, data, "build")
}

func TestManagerRegistrationExcludesConcurrentCreators(t *testing.T) {
	m := NewEmptyManager(nil)
	release, acquired := m.ReserveServerID("server")
	require.True(t, acquired)
	_, acquired = m.ReserveServerID("server")
	require.False(t, acquired)
	otherRelease, acquired := m.ReserveServerID("other")
	require.True(t, acquired, "different servers must remain independent")
	otherRelease()
	release()
	release()
	release, acquired = m.ReserveServerID("server")
	require.True(t, acquired, "failed initialisation must permit a retry")
	defer release()
	s := testServer(t, nil)
	s.Config().Uuid = "server"
	require.True(t, m.AddIfMissing(s))
	_, acquired = m.ReserveServerID("server")
	require.False(t, acquired, "a registered server must never be initialised again")
}

func TestManagerAddIfMissingIsAtomic(t *testing.T) {
	m := NewEmptyManager(nil)
	var added atomic.Int32
	var workers sync.WaitGroup
	start := make(chan struct{})
	for range 32 {
		s := testServer(t, nil)
		s.Config().Uuid = "same-server"
		workers.Go(func() {
			<-start
			if m.AddIfMissing(s) {
				added.Add(1)
			}
		})
	}
	close(start)
	workers.Wait()
	require.EqualValues(t, 1, added.Load())
	require.Equal(t, 1, m.Len())
}

func TestInitServerForIDRejectsDifferentServerBeforeFilesystemCreation(t *testing.T) {
	cfg := testConfig(t)
	cfg.System.Data = filepath.Join(t.TempDir(), "volumes")
	config.Set(cfg)
	_, err := NewEmptyManager(nil).InitServerForID(uuid.NewString(), configurationSecurityResponse(t, uuid.NewString(), 1))
	require.Error(t, err)
	require.NoDirExists(t, cfg.System.Data)
}

func TestBackupLeaseRemovalKeepsWaitersOnSameLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewEmptyManager(nil)
		id := uuid.NewString()
		first := m.AcquireBackupLease(id)
		acquired := make(chan *BackupLease, 1)
		go func() { acquired <- m.AcquireBackupLease(id) }()
		synctest.Wait()
		require.Empty(t, acquired)

		m.scheduleBackupLockRemoval(id)
		first.Release()
		second := <-acquired
		require.Same(t, first.lock, second.lock)
		second.Release()
		require.NotContains(t, m.backupOperations, id)
	})
}

func TestRetiredBackupLeaseRejectsWaitingAndNewAccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewEmptyManager(nil)
		id := uuid.NewString()
		first := m.AcquireBackupLease(id)
		waiter := make(chan error, 1)
		go func() {
			_, err := m.AcquireBackupLeaseContext(t.Context(), id)
			waiter <- err
		}()
		synctest.Wait()
		require.Empty(t, waiter)

		m.RetireBackupRepository(id)
		require.ErrorIs(t, <-waiter, ErrBackupRepositoryRetired)
		_, err := m.AcquireBackupLeaseContext(t.Context(), id)
		require.ErrorIs(t, err, ErrBackupRepositoryRetired)
		first.Release()
		_, err = m.AcquireBackupLeaseContext(t.Context(), id)
		require.ErrorIs(t, err, ErrBackupRepositoryRetired, "cleanup must preserve retirement")

		m.ReactivateBackupRepository(id)
		require.NotContains(t, m.backupOperations, id)
		m.AcquireBackupLease(id).Release()
	})
}

func TestBackupLeaseWaitHonoursCancellation(t *testing.T) {
	m := NewEmptyManager(nil)
	id := uuid.NewString()
	first := m.AcquireBackupLease(id)
	defer first.Release()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := m.AcquireBackupLeaseContext(ctx, id)
	require.ErrorIs(t, err, context.Canceled)
}
