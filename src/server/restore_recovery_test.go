package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server/backup"
	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

type offlineRestoreEnvironment struct {
	environment.ProcessEnvironment
}

func (offlineRestoreEnvironment) State() string { return environment.ProcessOfflineState }
func (offlineRestoreEnvironment) IsRunning(context.Context) (bool, error) {
	return false, nil
}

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

func newFilesystemServer(t *testing.T, liveRoot string, diskMiB int64, suspended bool, client remote.Client) *Server {
	t.Helper()
	cfg := testConfig(t)
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)

	fsys, err := serverfs.New(liveRoot, diskMiB*1024*1024, nil)
	require.NoError(t, err)
	s := testServer(t, client)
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
	live := oldServerRoot(t)
	stage, err := os.MkdirTemp(filepath.Dir(live), ".server.restore-")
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
	s := newFilesystemServer(t, live, 0, false, &restoreRecoveryClient{})
	outcome, err := s.RecoverRusticRestore(context.Background(), operation)
	require.NoError(t, err)
	require.Equal(t, RusticRestoreRecoveryCompleted, outcome.Disposition)
	require.FileExists(t, filepath.Join(live, "snapshot.txt"))
	restoredInfo, err := os.Stat(filepath.Join(live, "snapshot.txt"))
	require.NoError(t, err)
	require.NotZero(t, restoredInfo.Mode()&os.ModeSetuid, "recovery verification must not mutate committed metadata")
	require.NoDirExists(t, stage)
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
			t.Run(fmt.Sprintf("committed=%t/suspended=%t", committed, suspended), func(t *testing.T) {
				live, stage, operation := createRestoreRoots(t)
				operation.WasSuspended = !suspended
				disposition := RusticRestoreRecoveryRetrySafe
				if committed {
					require.NoError(t, serverfs.AtomicExchangeDirectories(live, stage))
					require.NoError(t, serverfs.FsyncDirectory(filepath.Dir(live)))
					disposition = RusticRestoreRecoveryCompleted
				}
				s := newFilesystemServer(t, live, 0, suspended, &restoreRecoveryClient{})

				outcome, err := s.RecoverRusticRestore(context.Background(), operation)
				require.NoError(t, err)
				require.Equal(t, disposition, outcome.Disposition)
				require.Equal(t, suspended, s.IsSuspended(), "a stale checkpoint must not override the current administrative suspension")
				require.False(t, s.IsRestoring())

				require.NoDirExists(t, stage)
				if !committed {
					require.FileExists(t, filepath.Join(live, "old.txt"))
				}
			})
		}
	}
}

type suspensionTestBackup struct{ backup.BackupInterface }

func (suspensionTestBackup) Identifier() string { return "backup-1" }
func (suspensionTestBackup) Restore(context.Context, io.Reader, backup.RestoreCallback) error {
	return nil
}

// Stop a restore at the container check so an administrative change lands
// while the temporary restore suspension is in force.
type pausedRestoreEnvironment struct {
	environment.ProcessEnvironment
	recovery        bool
	entered, resume chan struct{}
}

func (e *pausedRestoreEnvironment) State() string {
	if e.recovery {
		return environment.ProcessOfflineState
	}
	return environment.ProcessRunningState
}
func (e *pausedRestoreEnvironment) IsRunning(ctx context.Context) (bool, error) {
	return false, e.WaitForStop(ctx, 0, false)
}
func (e *pausedRestoreEnvironment) WaitForStop(ctx context.Context, _ time.Duration, _ bool) error {
	close(e.entered)
	select {
	case <-e.resume:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestRestorePreservesConcurrentAdministrativeSuspension(t *testing.T) {
	for _, mode := range []string{"legacy", "rustic", "recovery"} {
		for _, suspended := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/suspended=%t", mode, suspended), func(t *testing.T) {
				live, _, op := createRestoreRoots(t)
				op.WasSuspended = !suspended
				s := newFilesystemServer(t, live, 0, !suspended, &restoreRecoveryClient{})
				env := &pausedRestoreEnvironment{recovery: mode == "recovery", entered: make(chan struct{}), resume: make(chan struct{})}
				s.Environment = env
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				done := make(chan error, 1)
				go func() {
					switch mode {
					case "legacy":
						done <- s.RestoreBackup(suspensionTestBackup{}, nil)
					case "rustic":
						done <- s.RestoreRusticBackup(ctx, staticDirectoryRestore{}, nil, true, nil)
					case "recovery":
						outcome, err := s.RecoverRusticRestore(ctx, op)
						if err == nil && outcome.Disposition != RusticRestoreRecoveryRetrySafe {
							err = fmt.Errorf("unexpected recovery status %s", outcome.Disposition)
						}
						done <- err
					}
				}()
				select {
				case <-env.entered:
				case err := <-done:
					t.Fatalf("restore finished before the barrier: %v", err)
				case <-ctx.Done():
					t.Fatal("restore never reached the barrier")
				}
				s.cfg.mu.RLock()
				adminSuspended := s.cfg.Suspended
				s.cfg.mu.RUnlock()
				require.Equal(t, !suspended, adminSuspended)
				s.Config().SetSuspended(suspended)
				require.True(t, s.IsSuspended(), "the restore remains protected during an administrative update")
				close(env.resume)
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatal("restore did not finish")
				}
				require.False(t, s.IsRestoring())
				require.Equal(t, suspended, s.IsSuspended())
			})
		}
	}
}

func TestRecoverRusticRestoreStopsActuallyRunningContainerBeforeReconciliation(t *testing.T) {
	live, stage, operation := createRestoreRoots(t)
	s := newFilesystemServer(t, live, 0, false, &restoreRecoveryClient{})
	env := &actuallyRunningRecoveryEnvironment{}
	s.Environment = env

	outcome, err := s.RecoverRusticRestore(context.Background(), operation)
	require.NoError(t, err)
	require.Equal(t, RusticRestoreRecoveryRetrySafe, outcome.Disposition)
	require.True(t, env.waitedForStop, "recovery must drain the actual container even when cached state says offline")
	require.NoDirExists(t, stage)
}

func TestRecoverRusticRestoreAfterOldRootCleanupCompletesPreparedResult(t *testing.T) {
	live, stage, operation := createRestoreRoots(t)
	require.NoError(t, serverfs.AtomicExchangeDirectories(live, stage))
	require.NoError(t, serverfs.FsyncDirectory(filepath.Dir(live)))
	require.NoError(t, removeProvenRestoreDirectory(stage, operation.LiveIdentity))

	s := newFilesystemServer(t, live, 0, false, &restoreRecoveryClient{})
	outcome, err := s.RecoverRusticRestore(context.Background(), operation)
	require.NoError(t, err)
	require.Equal(t, RusticRestoreRecoveryCompleted, outcome.Disposition)
	require.FileExists(t, filepath.Join(live, "snapshot.txt"))
	require.NoDirExists(t, stage)
	require.False(t, s.IsFilesystemQuarantined())
}

func TestRecoverRusticRestoreUnprovenStageStaysSuspended(t *testing.T) {
	for _, kind := range []string{"missing", "foreign"} {
		t.Run(kind, func(t *testing.T) {
			live, stage, op := createRestoreRoots(t)
			// Keep the original inode allocated so a replacement cannot reuse it.
			require.NoError(t, os.Rename(stage, stage+".displaced"))
			if kind == "foreign" {
				require.NoError(t, os.Mkdir(stage, 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(stage, "foreign.txt"), []byte("foreign"), 0o644))
			}
			s := newFilesystemServer(t, live, 0, false, &restoreRecoveryClient{})
			outcome, err := s.RecoverRusticRestore(t.Context(), op)
			require.NoError(t, err)
			require.Equal(t, RusticRestoreRecoveryUnresolved, outcome.Disposition)
			require.FileExists(t, filepath.Join(live, "old.txt"))
			if kind == "foreign" {
				require.FileExists(t, filepath.Join(stage, "foreign.txt"))
			} else {
				require.NoDirExists(t, stage)
			}
			require.True(t, s.IsSuspended())
			require.True(t, s.IsRestoring())
			require.False(t, s.Config().Suspended)
			_, err = s.AcquireFilesystemLease()
			require.ErrorIs(t, err, ErrFilesystemQuarantined)
		})
	}
}

func oldServerRoot(t *testing.T) string {
	t.Helper()
	live := filepath.Join(t.TempDir(), "server")
	require.NoError(t, os.Mkdir(live, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(live, "old.txt"), []byte("old"), 0o644))
	return live
}

func TestDurableRusticRestoreRecorderBracketsCommitAndSuppressesLegacyCallback(t *testing.T) {
	live := oldServerRoot(t)
	client := &restoreRecoveryClient{}
	s := newFilesystemServer(t, live, 0, false, client)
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

func TestDurableRusticRestoreQuarantinesUntilClassified(t *testing.T) {
	for _, tc := range []struct {
		name, message, stagedFile string
		prepare                   func(RusticRestoreOperation) error
	}{
		{"storage error", "failed to persist atomic restore checkpoint", "snapshot.txt", func(RusticRestoreOperation) error { return errors.New("checkpoint storage unavailable") }},
		{"stage changed", "post-checkpoint stage revalidation", "too-large.bin", func(op RusticRestoreOperation) error {
			return os.WriteFile(filepath.Join(op.StagePath, "too-large.bin"), make([]byte, 2*1024*1024), 0o644)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live := oldServerRoot(t)
			client := &restoreRecoveryClient{}
			s := newFilesystemServer(t, live, 1, false, client)
			recorder := &restoreRecorderStub{prepare: tc.prepare}
			err := s.RestoreRusticBackup(t.Context(), staticDirectoryRestore{}, nil, true, recorder)
			require.ErrorContains(t, err, tc.message)
			require.True(t, recorder.prepared)
			require.False(t, recorder.committed)
			require.Empty(t, client.legacyCallbacks)
			require.FileExists(t, filepath.Join(live, "old.txt"))
			require.FileExists(t, filepath.Join(recorder.operation.StagePath, tc.stagedFile))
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
			require.NoDirExists(t, recorder.operation.StagePath)
			require.False(t, s.IsSuspended())
			require.False(t, s.IsRestoring())
			require.False(t, s.IsFilesystemQuarantined())
			shared, err := s.AcquireFilesystemLease()
			require.NoError(t, err)
			shared.Release()
		})
	}
}

func TestDurableRusticRestoreRejectsRecorderLiveRootSwapBeforeExchange(t *testing.T) {
	live := oldServerRoot(t)
	parent := filepath.Dir(live)
	replacement := filepath.Join(parent, "replacement")
	require.NoError(t, os.Mkdir(replacement, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(replacement, "foreign.txt"), []byte("foreign"), 0o644))
	s := newFilesystemServer(t, live, 0, false, &restoreRecoveryClient{})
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
	live := oldServerRoot(t)
	s := newFilesystemServer(t, live, 0, false, &restoreRecoveryClient{})

	originalSync := syncRestoreTreeForCommit
	syncRestoreTreeForCommit = func(string) error { return errors.New("injected sync failure") }
	t.Cleanup(func() { syncRestoreTreeForCommit = originalSync })

	err := s.RestoreRusticBackup(context.Background(), staticDirectoryRestore{}, nil, true, nil)
	require.ErrorContains(t, err, "failed to sync staged tree")
	require.FileExists(t, filepath.Join(live, "old.txt"))
	require.NoFileExists(t, filepath.Join(live, "snapshot.txt"))
	require.False(t, s.IsFilesystemQuarantined())
	entries, readErr := os.ReadDir(filepath.Dir(live))
	require.NoError(t, readErr)
	require.Len(t, entries, 1, "failed pre-exchange staging should be cleaned")
}

type oversizedDirectoryRestore struct{}

func (oversizedDirectoryRestore) Identifier() string { return "backup-large" }
func (oversizedDirectoryRestore) RestoreToDirectory(_ context.Context, target string, _ *serverfs.RestoreBudget) error {
	return os.WriteFile(filepath.Join(target, "too-large.bin"), make([]byte, 2*1024*1024), 0o600)
}

func TestRusticRestoreQuotaFailureOccursBeforeLiveMutation(t *testing.T) {
	live := oldServerRoot(t)
	s := newFilesystemServer(t, live, 1, false, &restoreRecoveryClient{})

	err := s.RestoreRusticBackup(context.Background(), oversizedDirectoryRestore{}, nil, true, nil)
	require.ErrorContains(t, err, "exceeding the 1048576 byte quota")
	require.FileExists(t, filepath.Join(live, "old.txt"))
	require.NoFileExists(t, filepath.Join(live, "too-large.bin"))
	require.False(t, s.IsFilesystemQuarantined())
}
