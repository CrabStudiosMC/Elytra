package server

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/remote"
	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

type actuallyRunningRecoveryEnvironment struct {
	environment.ProcessEnvironment
	waitedForStop bool
}

func (*actuallyRunningRecoveryEnvironment) State() string { return environment.ProcessOfflineState }
func (*actuallyRunningRecoveryEnvironment) IsRunning(context.Context) (bool, error) {
	return true, nil
}
func (e *actuallyRunningRecoveryEnvironment) WaitForStop(context.Context, time.Duration, bool) error {
	e.waitedForStop = true
	return nil
}

type restoreRecoveryClient struct {
	remote.Client
	legacyCallbacks []bool
}

func (c *restoreRecoveryClient) SendRestorationStatus(_ context.Context, _ string, successful bool) error {
	c.legacyCallbacks = append(c.legacyCallbacks, successful)
	return nil
}

type staticDirectoryRestore struct{}

func (staticDirectoryRestore) Identifier() string { return "backup-1" }
func (staticDirectoryRestore) RestoreToDirectory(_ context.Context, target string, _ *serverfs.RestoreBudget) error {
	return os.WriteFile(filepath.Join(target, "snapshot.txt"), []byte("snapshot"), 0o644)
}

type restoreRecorderStub struct {
	operation RusticRestoreOperation
	prepare   func(RusticRestoreOperation) error
	commit    func(RusticRestoreOperation) error
	prepared  bool
	committed bool
}

func (r *restoreRecorderStub) PrepareRusticRestore(operation RusticRestoreOperation) error {
	r.prepared = true
	r.operation = operation
	if r.prepare != nil {
		return r.prepare(operation)
	}
	return nil
}

func (r *restoreRecorderStub) CommitRusticRestore() error {
	r.committed = true
	if r.commit != nil {
		return r.commit(r.operation)
	}
	return nil
}

func newRestoreRecoveryTestServer(t *testing.T, liveRoot string, diskMiB int64, suspended bool, client remote.Client) *Server {
	t.Helper()
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "restore-recovery-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)

	fsys, err := serverfs.New(liveRoot, diskMiB*1024*1024, nil)
	require.NoError(t, err)
	s, err := New(client)
	require.NoError(t, err)
	s.cfg.Uuid = "server-1"
	s.cfg.Suspended = suspended
	s.cfg.Build.DiskSpace = diskMiB
	s.fs = fsys
	s.filesystemGeneration = 1
	s.Environment = offlineRestoreEnvironment{}
	t.Cleanup(func() {
		if current := s.Filesystem(); current != nil {
			_ = current.UnixFS().Close()
		}
	})
	return s
}

func createRestoreRoots(t *testing.T) (string, string, RusticRestoreOperation) {
	t.Helper()
	parent := t.TempDir()
	live := filepath.Join(parent, "server")
	require.NoError(t, os.Mkdir(live, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(live, "old.txt"), []byte("old"), 0o644))
	stage, err := os.MkdirTemp(parent, ".server.restore-")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(stage, "snapshot.txt"), []byte("snapshot"), 0o644))
	liveIdentity, err := serverfs.ReadDirectoryIdentity(live)
	require.NoError(t, err)
	stageIdentity, err := serverfs.ReadDirectoryIdentity(stage)
	require.NoError(t, err)
	return live, stage, RusticRestoreOperation{
		LivePath: live, StagePath: stage, LiveIdentity: liveIdentity, StageIdentity: stageIdentity,
	}
}

func TestRecoverRusticRestoreAfterProcessCrashCompletesCommittedExchange(t *testing.T) {
	live, stage, operation := createRestoreRoots(t)
	snapshotPath := filepath.Join(stage, "snapshot.txt")
	require.NoError(t, os.Chmod(snapshotPath, 0o755|os.ModeSetuid))
	require.NoError(t, serverfs.SyncRestoreTree(stage))
	require.NoError(t, serverfs.AtomicExchangeDirectories(live, stage))
	require.NoError(t, serverfs.FsyncDirectory(filepath.Dir(live)))

	// Constructing a fresh Server and Filesystem simulates daemon bootstrap
	// after the process stopped between exchange and terminal job persistence.
	// The Panel has since lifted the checkpoint's administrative suspension.
	operation.WasSuspended = true
	s := newRestoreRecoveryTestServer(t, live, 0, false, &restoreRecoveryClient{})
	outcome, err := s.RecoverRusticRestore(context.Background(), operation)
	require.NoError(t, err)
	require.Equal(t, RusticRestoreRecoveryCompleted, outcome.Disposition)
	require.FileExists(t, filepath.Join(live, "snapshot.txt"))
	restoredInfo, err := os.Stat(filepath.Join(live, "snapshot.txt"))
	require.NoError(t, err)
	require.NotZero(t, restoredInfo.Mode()&os.ModeSetuid, "recovery verification must not mutate committed metadata")
	require.NoFileExists(t, stage)
	require.False(t, s.IsSuspended(), "the current administrative suspension must be preserved")
	require.False(t, s.IsRestoring())

	lease, err := s.AcquireFilesystemLease()
	require.NoError(t, err)
	require.Equal(t, uint64(2), lease.Generation())
	require.Equal(t, live, lease.Filesystem().Path())
	lease.Release()
}

func TestRecoverRusticRestorePreservesCurrentAdministrativeSuspension(t *testing.T) {
	for _, committed := range []bool{false, true} {
		for _, suspended := range []bool{false, true} {
			name := "before_exchange"
			if committed {
				name = "after_exchange"
			}
			if suspended {
				name += "/suspended"
			} else {
				name += "/unsuspended"
			}
			t.Run(name, func(t *testing.T) {
				live, stage, operation := createRestoreRoots(t)
				operation.WasSuspended = !suspended
				disposition := RusticRestoreRecoveryRetrySafe
				if committed {
					require.NoError(t, serverfs.AtomicExchangeDirectories(live, stage))
					require.NoError(t, serverfs.FsyncDirectory(filepath.Dir(live)))
					disposition = RusticRestoreRecoveryCompleted
				}
				s := newRestoreRecoveryTestServer(t, live, 0, suspended, &restoreRecoveryClient{})

				outcome, err := s.RecoverRusticRestore(context.Background(), operation)
				require.NoError(t, err)
				require.Equal(t, disposition, outcome.Disposition)
				require.Equal(t, suspended, s.IsSuspended(), "a stale checkpoint must not override the current administrative suspension")
				require.False(t, s.IsRestoring())
			})
		}
	}
}

type suspensionUpdateRecoveryEnvironment struct {
	offlineRestoreEnvironment
	entered chan struct{}
	resume  chan struct{}
}

func (e *suspensionUpdateRecoveryEnvironment) IsRunning(ctx context.Context) (bool, error) {
	close(e.entered)
	select {
	case <-e.resume:
		return false, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

func TestRecoverRusticRestorePreservesConcurrentAdministrativeSuspensionUpdate(t *testing.T) {
	for _, suspended := range []bool{false, true} {
		name := "unsuspend"
		if suspended {
			name = "suspend"
		}
		t.Run(name, func(t *testing.T) {
			live, _, operation := createRestoreRoots(t)
			operation.WasSuspended = !suspended
			s := newRestoreRecoveryTestServer(t, live, 0, !suspended, &restoreRecoveryClient{})
			env := &suspensionUpdateRecoveryEnvironment{entered: make(chan struct{}), resume: make(chan struct{})}
			s.Environment = env
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			type result struct {
				outcome RusticRestoreRecoveryOutcome
				err     error
			}
			done := make(chan result, 1)
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				outcome, err := s.RecoverRusticRestore(ctx, operation)
				done <- result{outcome: outcome, err: err}
			}()
			defer func() {
				cancel()
				<-finished
			}()
			select {
			case <-env.entered:
			case <-ctx.Done():
				t.Fatal("recovery did not reach the container check")
			}

			s.cfg.mu.RLock()
			adminSuspended := s.cfg.Suspended
			s.cfg.mu.RUnlock()
			require.Equal(t, !suspended, adminSuspended, "temporary restore suspension must not alter administrative configuration")
			s.Config().SetSuspended(suspended)
			require.True(t, s.IsSuspended(), "recovery must remain effectively suspended during administrative updates")
			close(env.resume)

			select {
			case recovered := <-done:
				require.NoError(t, recovered.err)
				require.Equal(t, RusticRestoreRecoveryRetrySafe, recovered.outcome.Disposition)
			case <-ctx.Done():
				t.Fatal("recovery did not finish")
			}
			require.Equal(t, suspended, s.IsSuspended(), "recovery completion must preserve the concurrent administrative update")
			require.False(t, s.IsRestoring())
		})
	}
}

func TestRecoverRusticRestoreStopsActuallyRunningContainerBeforeReconciliation(t *testing.T) {
	live, stage, operation := createRestoreRoots(t)
	s := newRestoreRecoveryTestServer(t, live, 0, false, &restoreRecoveryClient{})
	env := &actuallyRunningRecoveryEnvironment{}
	s.Environment = env

	outcome, err := s.RecoverRusticRestore(context.Background(), operation)
	require.NoError(t, err)
	require.Equal(t, RusticRestoreRecoveryRetrySafe, outcome.Disposition)
	require.True(t, env.waitedForStop, "recovery must drain the actual container even when cached state says offline")
	require.NoFileExists(t, stage)
}

func TestRecoverRusticRestoreAfterOldRootCleanupCompletesPreparedResult(t *testing.T) {
	live, stage, operation := createRestoreRoots(t)
	require.NoError(t, serverfs.AtomicExchangeDirectories(live, stage))
	require.NoError(t, serverfs.FsyncDirectory(filepath.Dir(live)))
	require.NoError(t, removeProvenRestoreDirectory(stage, operation.LiveIdentity))

	s := newRestoreRecoveryTestServer(t, live, 0, false, &restoreRecoveryClient{})
	outcome, err := s.RecoverRusticRestore(context.Background(), operation)
	require.NoError(t, err)
	require.Equal(t, RusticRestoreRecoveryCompleted, outcome.Disposition)
	require.FileExists(t, filepath.Join(live, "snapshot.txt"))
	require.NoFileExists(t, stage)
	require.False(t, s.IsFilesystemQuarantined())
}

func TestRecoverRusticRestorePreExchangeCleansOnlyRecordedStageAndRetries(t *testing.T) {
	live, stage, operation := createRestoreRoots(t)
	s := newRestoreRecoveryTestServer(t, live, 0, false, &restoreRecoveryClient{})

	outcome, err := s.RecoverRusticRestore(context.Background(), operation)
	require.NoError(t, err)
	require.Equal(t, RusticRestoreRecoveryRetrySafe, outcome.Disposition)
	require.FileExists(t, filepath.Join(live, "old.txt"))
	require.NoFileExists(t, stage)
	require.False(t, s.IsSuspended())
	require.False(t, s.IsRestoring())
}

func TestRecoverRusticRestoreForeignIdentityStaysSuspended(t *testing.T) {
	live, stage, operation := createRestoreRoots(t)
	// Keep the recorded inode allocated while replacing the path. Removing the
	// directory first allows Linux filesystems to immediately reuse that inode,
	// which makes the replacement indistinguishable from the recorded directory
	// and turns this safety test into an allocator-dependent race.
	require.NoError(t, os.Rename(stage, stage+".displaced"))
	require.NoError(t, os.Mkdir(stage, 0o755))
	foreignIdentity, err := serverfs.ReadDirectoryIdentity(stage)
	require.NoError(t, err)
	require.False(t, operation.StageIdentity.Equal(foreignIdentity), "test replacement must have a foreign identity")
	require.NoError(t, os.WriteFile(filepath.Join(stage, "foreign.txt"), []byte("foreign"), 0o644))
	s := newRestoreRecoveryTestServer(t, live, 0, false, &restoreRecoveryClient{})

	outcome, err := s.RecoverRusticRestore(context.Background(), operation)
	require.NoError(t, err)
	require.Equal(t, RusticRestoreRecoveryUnresolved, outcome.Disposition)
	require.FileExists(t, filepath.Join(live, "old.txt"))
	require.FileExists(t, filepath.Join(stage, "foreign.txt"))
	require.True(t, s.IsSuspended())
	require.True(t, s.IsRestoring())
	require.False(t, s.Config().Suspended, "unresolved recovery must not alter administrative suspension")
	_, err = s.AcquireFilesystemLease()
	require.ErrorIs(t, err, ErrFilesystemQuarantined)
}

func TestRecoverRusticRestoreMissingStageEvidenceStaysSuspended(t *testing.T) {
	live, stage, operation := createRestoreRoots(t)
	require.NoError(t, os.RemoveAll(stage))
	s := newRestoreRecoveryTestServer(t, live, 0, false, &restoreRecoveryClient{})

	outcome, err := s.RecoverRusticRestore(context.Background(), operation)
	require.NoError(t, err)
	require.Equal(t, RusticRestoreRecoveryUnresolved, outcome.Disposition)
	require.FileExists(t, filepath.Join(live, "old.txt"))
	require.NoFileExists(t, stage)
	require.True(t, s.IsSuspended())
	require.True(t, s.IsRestoring())
	require.False(t, s.Config().Suspended, "unresolved recovery must not alter administrative suspension")
	_, err = s.AcquireFilesystemLease()
	require.ErrorIs(t, err, ErrFilesystemQuarantined)
}

func TestDurableRusticRestoreRecorderBracketsCommitAndSuppressesLegacyCallback(t *testing.T) {
	parent := t.TempDir()
	live := filepath.Join(parent, "server")
	require.NoError(t, os.Mkdir(live, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(live, "old.txt"), []byte("old"), 0o644))
	client := &restoreRecoveryClient{}
	s := newRestoreRecoveryTestServer(t, live, 0, false, client)
	recorder := &restoreRecorderStub{}
	recorder.prepare = func(operation RusticRestoreOperation) error {
		actualLive, err := serverfs.ReadDirectoryIdentity(operation.LivePath)
		require.NoError(t, err)
		actualStage, err := serverfs.ReadDirectoryIdentity(operation.StagePath)
		require.NoError(t, err)
		require.True(t, actualLive.Equal(operation.LiveIdentity), "prepare must run before exchange")
		require.True(t, actualStage.Equal(operation.StageIdentity), "prepare must capture the staged tree")
		return nil
	}
	recorder.commit = func(operation RusticRestoreOperation) error {
		actualLive, err := serverfs.ReadDirectoryIdentity(operation.LivePath)
		require.NoError(t, err)
		require.True(t, actualLive.Equal(operation.StageIdentity), "commit must run after exchange")
		_, err = os.Lstat(operation.StagePath)
		require.True(t, os.IsNotExist(err), "commit must run after old-root cleanup")
		return nil
	}

	require.NoError(t, s.RestoreRusticBackup(context.Background(), staticDirectoryRestore{}, nil, true, recorder))
	require.True(t, recorder.prepared)
	require.True(t, recorder.committed)
	require.Empty(t, client.legacyCallbacks, "durable restore status is owned by the terminal job callback")
	require.FileExists(t, filepath.Join(live, "snapshot.txt"))
	require.NoFileExists(t, filepath.Join(live, "old.txt"))
	shared, err := s.AcquireFilesystemLease()
	require.NoError(t, err)
	shared.Release()
}

func TestDurableRusticRestorePrepareFailureQuarantinesUntilClassified(t *testing.T) {
	parent := t.TempDir()
	live := filepath.Join(parent, "server")
	require.NoError(t, os.Mkdir(live, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(live, "old.txt"), []byte("old"), 0o644))
	client := &restoreRecoveryClient{}
	s := newRestoreRecoveryTestServer(t, live, 0, false, client)
	recorder := &restoreRecorderStub{prepare: func(RusticRestoreOperation) error {
		return errors.New("checkpoint storage unavailable")
	}}

	err := s.RestoreRusticBackup(context.Background(), staticDirectoryRestore{}, nil, true, recorder)
	require.ErrorContains(t, err, "failed to persist atomic restore checkpoint")
	require.True(t, recorder.prepared)
	require.False(t, recorder.committed)
	require.FileExists(t, filepath.Join(live, "old.txt"))
	require.FileExists(t, filepath.Join(recorder.operation.StagePath, "snapshot.txt"))
	require.True(t, s.IsFilesystemQuarantined())
	_, err = s.AcquireFilesystemLease()
	require.ErrorIs(t, err, ErrFilesystemQuarantined)
	require.Empty(t, client.legacyCallbacks)

	// If preparation was durable despite the returned storage error, recovery
	// sees the exact pre-exchange identities, cleans only that stage, and reopens
	// admission. The same classification is safe for an operator-triggered
	// retry when preparation was not durable.
	outcome, err := s.RecoverRusticRestore(context.Background(), recorder.operation)
	require.NoError(t, err)
	require.Equal(t, RusticRestoreRecoveryRetrySafe, outcome.Disposition)
	require.False(t, s.IsFilesystemQuarantined())
}

func TestDurableRusticRestoreRevalidatesRecorderMutationBeforeExchange(t *testing.T) {
	parent := t.TempDir()
	live := filepath.Join(parent, "server")
	require.NoError(t, os.Mkdir(live, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(live, "old.txt"), []byte("old"), 0o644))
	client := &restoreRecoveryClient{}
	s := newRestoreRecoveryTestServer(t, live, 1, false, client)
	recorder := &restoreRecorderStub{prepare: func(operation RusticRestoreOperation) error {
		// The staged tree passed its first durability check. Growing it from the
		// recorder hook must be caught and synced/rejected before any exchange.
		return os.WriteFile(filepath.Join(operation.StagePath, "too-large.bin"), make([]byte, 2*1024*1024), 0o644)
	}}

	err := s.RestoreRusticBackup(context.Background(), staticDirectoryRestore{}, nil, true, recorder)
	require.ErrorContains(t, err, "post-checkpoint stage revalidation")
	require.True(t, recorder.prepared)
	require.False(t, recorder.committed)
	require.Empty(t, client.legacyCallbacks)
	require.FileExists(t, filepath.Join(live, "old.txt"))
	require.FileExists(t, filepath.Join(recorder.operation.StagePath, "too-large.bin"))
	require.True(t, s.IsSuspended())
	require.True(t, s.IsRestoring())
	require.True(t, s.IsFilesystemQuarantined())
	_, leaseErr := s.AcquireFilesystemLease()
	require.ErrorIs(t, leaseErr, ErrFilesystemQuarantined)

	actualLive, err := serverfs.ReadDirectoryIdentity(live)
	require.NoError(t, err)
	actualStage, err := serverfs.ReadDirectoryIdentity(recorder.operation.StagePath)
	require.NoError(t, err)
	state, err := serverfs.ClassifyRestoreExchange(recorder.operation.LiveIdentity, recorder.operation.StageIdentity, &actualLive, &actualStage)
	require.NoError(t, err)
	require.Equal(t, serverfs.RestoreExchangeNotCommitted, state)

	outcome, err := s.RecoverRusticRestore(context.Background(), recorder.operation)
	require.NoError(t, err)
	require.Equal(t, RusticRestoreRecoveryRetrySafe, outcome.Disposition)
	require.NoFileExists(t, recorder.operation.StagePath)
	require.False(t, s.IsSuspended())
	require.False(t, s.IsRestoring())
	require.False(t, s.IsFilesystemQuarantined())
	shared, err := s.AcquireFilesystemLease()
	require.NoError(t, err)
	shared.Release()
}

func TestDurableRusticRestoreRejectsRecorderLiveRootSwapBeforeExchange(t *testing.T) {
	parent := t.TempDir()
	live := filepath.Join(parent, "server")
	replacement := filepath.Join(parent, "replacement")
	require.NoError(t, os.Mkdir(live, 0o755))
	require.NoError(t, os.Mkdir(replacement, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(live, "old.txt"), []byte("old"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(replacement, "foreign.txt"), []byte("foreign"), 0o644))
	s := newRestoreRecoveryTestServer(t, live, 0, false, &restoreRecoveryClient{})
	recorder := &restoreRecorderStub{prepare: func(RusticRestoreOperation) error {
		return serverfs.AtomicExchangeDirectories(live, replacement)
	}}

	err := s.RestoreRusticBackup(context.Background(), staticDirectoryRestore{}, nil, true, recorder)
	require.ErrorContains(t, err, "live directory identity changed after checkpoint preparation")
	require.True(t, recorder.prepared)
	require.False(t, recorder.committed)
	require.FileExists(t, filepath.Join(live, "foreign.txt"))
	require.FileExists(t, filepath.Join(replacement, "old.txt"))
	require.FileExists(t, filepath.Join(recorder.operation.StagePath, "snapshot.txt"))
	require.True(t, s.IsFilesystemQuarantined())

	// Restore the test fixture's live path so cleanup closes/removes the same
	// filesystem generation the server was initialized with.
	require.NoError(t, serverfs.AtomicExchangeDirectories(live, replacement))
	require.NoError(t, serverfs.FsyncDirectory(parent))
}

func TestRusticRestoreSyncFailureLeavesLiveTreeUntouched(t *testing.T) {
	parent := t.TempDir()
	live := filepath.Join(parent, "server")
	require.NoError(t, os.Mkdir(live, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(live, "old.txt"), []byte("old"), 0o644))
	s := newRestoreRecoveryTestServer(t, live, 0, false, &restoreRecoveryClient{})

	originalSync := syncRestoreTreeForCommit
	syncRestoreTreeForCommit = func(string) error { return errors.New("injected sync failure") }
	t.Cleanup(func() { syncRestoreTreeForCommit = originalSync })

	err := s.RestoreRusticBackup(context.Background(), staticDirectoryRestore{}, nil, true, nil)
	require.ErrorContains(t, err, "failed to sync staged tree")
	require.FileExists(t, filepath.Join(live, "old.txt"))
	require.NoFileExists(t, filepath.Join(live, "snapshot.txt"))
	require.False(t, s.IsFilesystemQuarantined())
	entries, readErr := os.ReadDir(parent)
	require.NoError(t, readErr)
	require.Len(t, entries, 1, "failed pre-exchange staging should be cleaned")
}

type oversizedDirectoryRestore struct{}

func (oversizedDirectoryRestore) Identifier() string { return "backup-large" }
func (oversizedDirectoryRestore) RestoreToDirectory(_ context.Context, target string, _ *serverfs.RestoreBudget) error {
	return os.WriteFile(filepath.Join(target, "too-large.bin"), make([]byte, 2*1024*1024), 0o600)
}

func TestRusticRestoreQuotaFailureOccursBeforeLiveMutation(t *testing.T) {
	parent := t.TempDir()
	live := filepath.Join(parent, "server")
	require.NoError(t, os.Mkdir(live, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(live, "old.txt"), []byte("old"), 0o644))
	s := newRestoreRecoveryTestServer(t, live, 1, false, &restoreRecoveryClient{})

	err := s.RestoreRusticBackup(context.Background(), oversizedDirectoryRestore{}, nil, true, nil)
	require.ErrorContains(t, err, "exceeding the 1048576 byte quota")
	require.FileExists(t, filepath.Join(live, "old.txt"))
	require.NoFileExists(t, filepath.Join(live, "too-large.bin"))
	require.False(t, s.IsFilesystemQuarantined())
}
