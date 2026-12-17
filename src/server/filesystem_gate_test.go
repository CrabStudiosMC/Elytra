package server

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

func TestContextRWGateCancelledReadersLeaveNoWaiterGoroutines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var gate contextRWGate
		require.NoError(t, gate.acquireExclusive(t.Context()))
		defer gate.releaseExclusive()
		baseline := runtime.NumGoroutine()
		for range 64 {
			ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
			err := gate.acquireShared(ctx)
			cancel()
			require.ErrorIs(t, err, context.DeadlineExceeded)
		}
		// A goroutine per cancelled reader would leave 64 blocked here.
		require.LessOrEqual(t, runtime.NumGoroutine(), baseline+4)
	})
}

func TestContextRWGateDoesNotStarveQueuedWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var gate contextRWGate
		require.NoError(t, gate.acquireShared(t.Context()))
		writer, reader := make(chan error, 1), make(chan error, 1)
		go func() { writer <- gate.acquireExclusive(t.Context()) }()
		synctest.Wait()
		go func() { reader <- gate.acquireShared(t.Context()) }()
		synctest.Wait()
		require.Empty(t, reader, "a new reader bypassed the queued writer")
		gate.releaseShared()
		require.NoError(t, <-writer)
		require.Empty(t, reader)
		gate.releaseExclusive()
		require.NoError(t, <-reader)
		gate.releaseShared()
	})
}

func TestRetirementDrainsUsersAndRejectsStaleFilesystemRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "server")
		s := newFilesystemServer(t, root, 0, false, nil)
		require.NoError(t, os.WriteFile(filepath.Join(root, "partial.txt"), []byte("partial"), 0o644))
		active, err := s.AcquireFilesystemLease()
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() { done <- s.RetireFilesystemAndRemove(t.Context()) }()
		synctest.Wait()
		require.Empty(t, done, "retirement crossed an active request")
		require.DirExists(t, root)
		type result struct {
			lease *FilesystemLease
			err   error
		}
		queued := make(chan result, 1)
		go func() {
			lease, err := s.AcquireFilesystemLease()
			queued <- result{lease, err}
		}()
		synctest.Wait()
		require.Empty(t, queued)
		active.Release()
		require.NoError(t, <-done)
		stale := <-queued
		require.ErrorIs(t, stale.err, ErrFilesystemRetired)
		require.Nil(t, stale.lease)
		require.NoDirExists(t, root)
	})
}

func TestFilesystemQuarantineBlocksDataPlaneUntilRecoveryReactivates(t *testing.T) {
	s := newFilesystemServer(t, filepath.Join(t.TempDir(), "server"), 0, false, nil)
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

func TestRusticOverlayRestoreDrainsAcknowledgedBackgroundWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		liveRoot := filepath.Join(t.TempDir(), "server")
		s := newFilesystemServer(t, liveRoot, 0, false, &restoreRecoveryClient{})
		oldFS := s.Filesystem()
		reader, writer := io.Pipe()
		defer reader.Close()
		writerDone := make(chan error, 1)
		lease, err := s.AcquireFilesystemLease()
		require.NoError(t, err)
		go func() {
			defer lease.Release()
			writerDone <- lease.Filesystem().Write("concurrent.txt", reader, int64(len("acknowledged")), 0o644)
		}()
		synctest.Wait()
		restored := make(chan error, 1)
		go func() {
			restored <- s.RestoreRusticBackup(t.Context(), staticDirectoryRestore{}, nil, false, nil)
		}()
		synctest.Wait()
		require.Empty(t, restored, "restore crossed an active writer")
		_, err = writer.Write([]byte("acknowledged"))
		require.NoError(t, err)
		require.NoError(t, writer.Close())
		require.NoError(t, <-writerDone)
		require.NoError(t, <-restored)
		contents, err := os.ReadFile(filepath.Join(liveRoot, "concurrent.txt"))
		require.NoError(t, err)
		require.Equal(t, "acknowledged", string(contents))
		contents, err = os.ReadFile(filepath.Join(liveRoot, "snapshot.txt"))
		require.NoError(t, err)
		require.Equal(t, "snapshot", string(contents))

		lease, err = s.AcquireFilesystemLease()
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
	})
}

func TestBackupIgnorePatterns(t *testing.T) {
	root := t.TempDir()
	s := newFilesystemServer(t, root, 0, false, nil)
	ctx := context.Background()
	path := filepath.Join(root, ".pteroignore")

	got, err := s.BackupIgnorePatterns(ctx, "")
	require.NoError(t, err)
	require.Empty(t, got)

	for _, rules := range []string{
		"logs/\n*.tmp\n!keep.tmp\n",
		"#" + strings.Repeat("a", serverfs.MaxIgnoreLength-1),
	} {
		require.NoError(t, os.WriteFile(path, []byte(rules), 0o600))
		got, err = s.BackupIgnorePatterns(ctx, "")
		require.NoError(t, err)
		require.Equal(t, rules, got)
	}

	require.NoError(t, os.WriteFile(path, []byte(strings.Repeat("a", serverfs.MaxIgnoreLength+1)), 0o600))
	got, err = s.BackupIgnorePatterns(ctx, "")
	require.Error(t, err)
	require.Empty(t, got)

	got, err = s.BackupIgnorePatterns(ctx, "logs/\n")
	require.NoError(t, err)
	require.Equal(t, "logs/\n", got)

	tooManyPatterns := strings.Repeat("logs/\n", serverfs.MaxIgnorePatterns+1)
	require.NoError(t, os.WriteFile(path, []byte(tooManyPatterns), 0o600))
	for _, explicit := range []string{"", tooManyPatterns} {
		got, err = s.BackupIgnorePatterns(ctx, explicit)
		require.Error(t, err)
		require.Empty(t, got)
	}

	require.NoError(t, os.Remove(path))
	require.NoError(t, os.WriteFile(filepath.Join(root, "rules"), []byte("logs/\n"), 0o600))
	require.NoError(t, os.Symlink("rules", path))
	got, err = s.BackupIgnorePatterns(ctx, "")
	require.Error(t, err)
	require.Empty(t, got)
}

func TestBackupIgnorePatternsHonoursCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var s Server
	got, err := s.BackupIgnorePatterns(ctx, "")
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, got)
}
