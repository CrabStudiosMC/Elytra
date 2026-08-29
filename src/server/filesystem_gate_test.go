package server

import (
	"context"
	"io"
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

type offlineRestoreEnvironment struct {
	environment.ProcessEnvironment
}

func (offlineRestoreEnvironment) State() string { return environment.ProcessOfflineState }
func (offlineRestoreEnvironment) IsRunning(context.Context) (bool, error) {
	return false, nil
}

type restoreStatusClient struct {
	remote.Client
}

func (restoreStatusClient) SendRestorationStatus(context.Context, string, bool) error { return nil }

type stagedRestore struct {
	staged chan struct{}
}

func (b *stagedRestore) Identifier() string { return "backup-1" }

func (b *stagedRestore) RestoreToDirectory(_ context.Context, target string, _ *serverfs.RestoreBudget) error {
	if err := os.WriteFile(filepath.Join(target, "snapshot.txt"), []byte("snapshot"), 0o644); err != nil {
		return err
	}
	close(b.staged)
	return nil
}

func TestRusticOverlayRestoreDrainsAcknowledgedBackgroundWriter(t *testing.T) {
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "filesystem-gate-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)

	liveRoot := filepath.Join(t.TempDir(), "server")
	oldFS, err := serverfs.New(liveRoot, 0, nil)
	require.NoError(t, err)

	s, err := New(restoreStatusClient{})
	require.NoError(t, err)
	s.cfg.Uuid = "server-1"
	s.fs = oldFS
	s.filesystemGeneration = 1
	s.Environment = offlineRestoreEnvironment{}

	reader, writer := io.Pipe()
	writerStarted := make(chan struct{})
	writerDone := make(chan error, 1)
	go func() {
		lease, err := s.AcquireFilesystemLease()
		if err != nil {
			writerDone <- err
			return
		}
		defer lease.Release()
		close(writerStarted)
		writerDone <- lease.Filesystem().Write("concurrent.txt", reader, int64(len("acknowledged")), 0o644)
	}()
	<-writerStarted

	backup := &stagedRestore{staged: make(chan struct{})}
	restoreDone := make(chan error, 1)
	go func() {
		restoreDone <- s.RestoreRusticBackup(context.Background(), backup, nil, false, nil)
	}()
	<-backup.staged

	select {
	case err := <-restoreDone:
		t.Fatalf("restore completed before the admitted writer drained: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	_, err = writer.Write([]byte("acknowledged"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	require.NoError(t, <-writerDone)
	require.NoError(t, <-restoreDone)

	contents, err := os.ReadFile(filepath.Join(liveRoot, "concurrent.txt"))
	require.NoError(t, err)
	require.Equal(t, "acknowledged", string(contents))
	contents, err = os.ReadFile(filepath.Join(liveRoot, "snapshot.txt"))
	require.NoError(t, err)
	require.Equal(t, "snapshot", string(contents))

	lease, err := s.AcquireFilesystemLease()
	require.NoError(t, err)
	defer lease.Release()
	require.NotSame(t, oldFS, lease.Filesystem())
	require.Equal(t, uint64(2), lease.Generation())
	f, _, err := lease.Filesystem().File("snapshot.txt")
	require.NoError(t, err)
	defer f.Close()
	contents, err = io.ReadAll(f)
	require.NoError(t, err)
	require.Equal(t, "snapshot", string(contents), "a post-restore HTTP-style lease must resolve the replacement filesystem")
}

func TestFailedTransferTeardownDrainsAndRejectsStaleFilesystemRequests(t *testing.T) {
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "failed-transfer-gate-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)

	root := filepath.Join(t.TempDir(), "failed-transfer")
	fsys, err := serverfs.New(root, 0, nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(root, "partial.txt"), []byte("partial"), 0o644))

	s, err := New(nil)
	require.NoError(t, err)
	s.fs = fsys
	s.filesystemGeneration = 1

	staleActive, err := s.AcquireFilesystemLease()
	require.NoError(t, err)
	cleanupDone := make(chan error, 1)
	go func() {
		cleanupDone <- s.RetireFilesystemAndRemove(context.Background())
	}()

	require.Eventually(t, func() bool {
		s.filesystemGate.mu.Lock()
		defer s.filesystemGate.mu.Unlock()
		return s.filesystemGate.waitingWriters == 1
	}, time.Second, time.Millisecond)

	queuedStale := make(chan error, 1)
	go func() {
		lease, err := s.AcquireFilesystemLease()
		if lease != nil {
			lease.Release()
		}
		queuedStale <- err
	}()

	select {
	case err := <-cleanupDone:
		t.Fatalf("failed-transfer cleanup did not drain the active request: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	staleActive.Release()
	require.NoError(t, <-cleanupDone)
	require.ErrorIs(t, <-queuedStale, ErrFilesystemRetired)
	_, err = os.Stat(root)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestFilesystemQuarantineBlocksDataPlaneUntilRecoveryReactivates(t *testing.T) {
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "filesystem-quarantine-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)

	fsys, err := serverfs.New(filepath.Join(t.TempDir(), "server"), 0, nil)
	require.NoError(t, err)
	s, err := New(nil)
	require.NoError(t, err)
	s.fs = fsys
	s.filesystemGeneration = 1

	restoreLease, err := s.AcquireExclusiveFilesystemLease()
	require.NoError(t, err)
	require.NoError(t, restoreLease.Quarantine())
	restoreLease.Release()

	_, err = s.AcquireFilesystemLease()
	require.ErrorIs(t, err, ErrFilesystemQuarantined)

	recoveryLease, err := s.AcquireExclusiveFilesystemLease()
	require.NoError(t, err, "recovery must still enter a quarantined gate")
	require.NoError(t, recoveryLease.Reactivate())
	recoveryLease.Release()

	shared, err := s.AcquireFilesystemLease()
	require.NoError(t, err)
	shared.Release()
}
