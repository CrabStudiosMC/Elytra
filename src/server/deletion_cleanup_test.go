package server

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/server/backup"
)

func cleanupQueue(t *testing.T) (*DeletionCleanupManager, DeletionCleanupTask) {
	t.Helper()
	base, id := t.TempDir(), uuid.NewString()
	root := filepath.Join(base, "volumes")
	manager := NewDeletionCleanupManager(filepath.Join(base, "state.json"), root)
	manager.removeRoot = func(string) error { return nil }
	return manager, DeletionCleanupTask{ServerID: id, RootPath: filepath.Join(root, id)}
}

func reloadCleanup(t *testing.T, m *DeletionCleanupManager) *DeletionCleanupManager {
	t.Helper()
	reloaded := newDeletionCleanupManager(m.statePath, m.dataRoot, m.destroyRepo, m.removeRoot)
	require.NoError(t, reloaded.Load())
	return reloaded
}

// Simulate a successful rename followed by a failed directory sync. The next
// write uses the real writer to confirm the published state.
func failCleanupSyncOnce(m *DeletionCleanupManager) {
	write := m.writeState
	m.writeState = func(path string, contents []byte) error {
		m.writeState = write
		if err := write(path, contents); err != nil {
			return err
		}
		return &deletionCleanupWriteError{err: errors.New("injected directory sync failure"), published: true}
	}
}

func TestDeletionCleanupLoadsAndReplaysLegacyCredentialState(t *testing.T) {
	m, task := cleanupQueue(t)
	id := task.ServerID
	require.NoError(t, os.MkdirAll(task.RootPath, 0o700))
	password, token := uuid.NewString(), uuid.NewString()
	task.Repositories = []DeletionCleanupRepository{
		{Type: "local", Password: password, LocalPath: filepath.Join(t.TempDir(), id)},
		{Type: "s3", Password: password, LocalPath: "bucket/" + id, S3Config: &backup.S3Config{
			Bucket: "bucket", Region: "eu-west-2", Endpoint: "https://s3.example.test",
			AccessKeyID: uuid.NewString(), SecretAccessKey: uuid.NewString(), SessionToken: token, ForcePathStyle: true,
		}},
	}
	task.Ready = true
	task.CreatedAt = time.Now().UTC()
	task.UpdatedAt = task.CreatedAt
	contents, err := json.Marshal(deletionCleanupState{Version: legacyDeletionCleanupStateVersion, Tasks: map[string]*DeletionCleanupTask{id: &task}, Deleted: map[string]time.Time{}})
	require.NoError(t, err)
	require.NoError(t, atomicWriteDeletionCleanupState(m.statePath, contents))
	info, err := os.Stat(m.statePath)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	contents, err = os.ReadFile(m.statePath)
	require.NoError(t, err)
	require.Contains(t, string(contents), token)

	calls := map[string]int{}
	m.destroyRepo = func(_ context.Context, serverID string, r DeletionCleanupRepository) error {
		require.Equal(t, id, serverID)
		calls[r.Type]++
		if r.Type == "s3" {
			require.Equal(t, password, r.Password)
			require.NotNil(t, r.S3Config)
			require.Equal(t, token, r.S3Config.SessionToken)
			require.True(t, r.S3Config.ForcePathStyle)
			if calls["s3"] == 1 {
				return errors.New("temporary S3 outage")
			}
		}
		return nil
	}
	m.removeRoot = func(path string) error {
		require.Equal(t, task.RootPath, path)
		calls["root"]++
		return nil
	}
	require.NoError(t, m.Load())
	m.processPendingOnce(t.Context())
	require.Equal(t, map[string]int{"local": 1, "s3": 1}, calls)

	// Retry S3 once across restart. A further restart must replay nothing.
	for range 2 {
		m = reloadCleanup(t, m)
		m.processPendingOnce(t.Context())
		require.Equal(t, map[string]int{"local": 1, "s3": 2, "root": 1}, calls)
		require.Empty(t, m.ReadyServerIDs())
		require.Equal(t, []string{id}, m.TombstonedServerIDs())
	}
	reactivated, err := m.Reactivate(id)
	require.NoError(t, err)
	require.True(t, reactivated)
	require.Empty(t, reloadCleanup(t, m).TombstonedServerIDs())
}

func TestDeletionCleanupReconcilesPreparedTasksSafely(t *testing.T) {
	m, task := cleanupQueue(t)
	active := uuid.NewString()
	require.NoError(t, m.Prepare(DeletionCleanupTask{ServerID: active, RootPath: filepath.Join(m.dataRoot, active)}))
	require.NoError(t, m.Prepare(task))
	require.NoError(t, m.Reconcile([]string{active}))
	require.Equal(t, []string{task.ServerID}, m.ReadyServerIDs())
	reloaded := reloadCleanup(t, m)
	require.NotContains(t, reloaded.tasks, active)
	require.Equal(t, []string{task.ServerID}, reloaded.ReadyServerIDs())
}

func TestDeletionCleanupRejectsUnsafeTasksAndNeverWritesSecrets(t *testing.T) {
	m, task := cleanupQueue(t)
	unsafe := task
	unsafe.RootPath = t.TempDir()
	require.Error(t, m.Prepare(unsafe))
	require.NoFileExists(t, m.statePath)
	unsafe = task
	unsafe.Repositories = []DeletionCleanupRepository{{
		Type: "s3", Password: uuid.NewString(), LocalPath: "bucket/prefix/" + task.ServerID,
		S3Config: &backup.S3Config{Bucket: "bucket", AccessKeyID: uuid.NewString(), SecretAccessKey: uuid.NewString(), SessionToken: uuid.NewString()},
	}}
	require.Error(t, m.Prepare(unsafe))
	require.NoFileExists(t, m.statePath)

	require.NoError(t, m.Prepare(task))
	contents, err := os.ReadFile(m.statePath)
	require.NoError(t, err)
	var state deletionCleanupState
	require.NoError(t, json.Unmarshal(contents, &state))
	require.Equal(t, deletionCleanupStateVersion, state.Version)
	for _, key := range []string{"repository_password", "password", "access_key_id", "secret_access_key", "session_token"} {
		require.NotContains(t, string(contents), key)
	}
}

func TestDeletionCleanupWorkerWaitsForHandoffBeforeCompletion(t *testing.T) {
	m, task := cleanupQueue(t)
	removed := make(chan struct{})
	m.removeRoot = func(string) error { close(removed); return nil }
	require.NoError(t, m.Prepare(task))
	m.Start(t.Context())
	defer m.Stop()
	entered, resume := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	completed := make(chan struct{})
	go func() {
		done <- m.ActivateWithHandoff(task.ServerID, func() { close(completed) }, func() {
			close(entered)
			<-resume
		})
	}()
	<-entered
	select {
	case <-removed:
		t.Error("cleanup crossed admission handoff")
	case <-completed:
		t.Error("callback ran before cleanup")
	case <-time.After(30 * time.Millisecond):
	}
	close(resume)
	require.NoError(t, <-done)
	select {
	case <-completed:
		select {
		case <-removed:
		default:
			t.Fatal("callback ran before root removal")
		}
		require.Equal(t, []string{task.ServerID}, reloadCleanup(t, m).TombstonedServerIDs())
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup worker did not complete after handoff")
	}
}

func TestDeletionCleanupPublishedPrepareFailureRemainsIdempotentlyRetryable(t *testing.T) {
	m, task := cleanupQueue(t)
	failCleanupSyncOnce(m)
	require.Error(t, m.Prepare(task))
	require.Contains(t, m.tasks, task.ServerID)
	require.False(t, m.tasks[task.ServerID].Ready)
	require.NoError(t, m.Prepare(task))
	loaded := reloadCleanup(t, m)
	require.Contains(t, loaded.tasks, task.ServerID)
	require.False(t, loaded.tasks[task.ServerID].Ready)
}

func TestDeletionCleanupPublishedActivationFailureBlocksWorkerUntilHandoffRetry(t *testing.T) {
	m, task := cleanupQueue(t)
	require.NoError(t, m.Prepare(task))
	handoffs, removals := 0, 0
	handoff := func() { handoffs++ }
	m.removeRoot = func(string) error { removals++; return nil }
	failCleanupSyncOnce(m)
	require.Error(t, m.ActivateWithHandoff(task.ServerID, nil, handoff))
	require.Zero(t, handoffs)
	m.processPendingOnce(t.Context())
	require.Zero(t, removals)
	require.Empty(t, m.ReadyServerIDs())

	require.NoError(t, m.ActivateWithHandoff(task.ServerID, nil, handoff))
	require.Equal(t, 1, handoffs)
	m.processPendingOnce(t.Context())
	require.Equal(t, 1, removals)
}

func TestDeletionCleanupPrePublicationActivationFailureRollsBackReadyState(t *testing.T) {
	m, task := cleanupQueue(t)
	require.NoError(t, m.Prepare(task))
	m.writeState = func(string, []byte) error { return errors.New("injected rename failure") }
	require.Error(t, m.Activate(task.ServerID, nil))
	require.False(t, m.tasks[task.ServerID].Ready)
	require.Empty(t, m.ReadyServerIDs())
}

func TestDeletionCleanupPublishedReactivationRequiresDurabilityConfirmation(t *testing.T) {
	m, task := cleanupQueue(t)
	require.NoError(t, m.Prepare(task))
	called := false
	require.NoError(t, m.Activate(task.ServerID, func() { called = true }))
	require.False(t, called)
	m.processPendingOnce(t.Context())
	require.True(t, called)
	failCleanupSyncOnce(m)
	_, err := m.Reactivate(task.ServerID)
	require.Error(t, err)
	changed, err := m.Reactivate(task.ServerID)
	require.NoError(t, err)
	require.False(t, changed)
	require.Empty(t, reloadCleanup(t, m).TombstonedServerIDs())
}

func TestDeletionCleanupPublishedFinishKeepsTombstoneAndReleasesCallback(t *testing.T) {
	m, task := cleanupQueue(t)
	require.NoError(t, m.Prepare(task))
	called := false
	require.NoError(t, m.Activate(task.ServerID, func() { called = true }))
	failCleanupSyncOnce(m)
	require.NoError(t, m.finishTask(task.ServerID))
	require.True(t, called)
	require.NotContains(t, m.tasks, task.ServerID)
	require.Contains(t, m.deleted, task.ServerID)
	m.processPendingOnce(t.Context())
	require.Equal(t, []string{task.ServerID}, reloadCleanup(t, m).TombstonedServerIDs())
}

func TestRemoveDeletionRootRejectsSymlinkAndRemovesRealDirectory(t *testing.T) {
	parent := t.TempDir()
	target, link := filepath.Join(parent, "server"), filepath.Join(parent, "link")
	require.NoError(t, os.Mkdir(target, 0o700))
	proof := filepath.Join(target, "server.properties")
	value := uuid.NewString()
	require.NoError(t, os.WriteFile(proof, []byte(value), 0o600))
	require.NoError(t, os.Symlink(target, link))
	require.Error(t, removeDeletionRoot(link))
	destination, err := os.Readlink(link)
	require.NoError(t, err)
	require.Equal(t, target, destination)
	contents, err := os.ReadFile(proof)
	require.NoError(t, err)
	require.Equal(t, value, string(contents))
	require.NoError(t, removeDeletionRoot(target))
	_, err = os.Lstat(target)
	require.ErrorIs(t, err, os.ErrNotExist)
}
