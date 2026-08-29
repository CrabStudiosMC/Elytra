package server

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

func TestDeletionFilesystemGateDrainsUsersBeforeClose(t *testing.T) {
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "deletion-filesystem-gate-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)

	root := filepath.Join(t.TempDir(), "server")
	fsys, err := serverfs.New(root, 0, nil)
	require.NoError(t, err)
	s, err := New(nil)
	require.NoError(t, err)
	s.fs = fsys
	s.filesystemGeneration = 1

	// Represents a file request or SFTP handle which was acknowledged before
	// deletion began.
	shared, err := s.AcquireFilesystemLease()
	require.NoError(t, err)
	exclusiveAcquired := make(chan struct{})
	retireFinished := make(chan error, 1)
	releaseExclusive := make(chan struct{})
	go func() {
		exclusive, err := s.AcquireExclusiveFilesystemLease()
		if err != nil {
			retireFinished <- err
			return
		}
		close(exclusiveAcquired)
		if err := exclusive.Retire(); err != nil {
			retireFinished <- err
			return
		}
		if err := exclusive.Filesystem().UnixFS().Close(); err != nil {
			retireFinished <- err
			return
		}
		retireFinished <- os.RemoveAll(root)
		<-releaseExclusive
		exclusive.Release()
	}()

	select {
	case <-exclusiveAcquired:
		t.Fatal("deletion crossed an acknowledged filesystem user")
	case <-time.After(50 * time.Millisecond):
	}
	shared.Release()
	select {
	case <-exclusiveAcquired:
	case <-time.After(time.Second):
		t.Fatal("deletion did not acquire the filesystem gate after users drained")
	}
	require.NoError(t, <-retireFinished)

	// Queue a stale request which resolved the server before it was removed.
	// It must observe retirement after the exclusive lease is released, never a
	// pointer capable of recreating the root.
	type leaseResult struct {
		lease *FilesystemLease
		err   error
	}
	staleResult := make(chan leaseResult, 1)
	go func() {
		lease, err := s.AcquireFilesystemLease()
		staleResult <- leaseResult{lease: lease, err: err}
	}()
	select {
	case result := <-staleResult:
		t.Fatalf("stale request crossed the exclusive deletion gate early: %#v", result)
	case <-time.After(30 * time.Millisecond):
	}
	close(releaseExclusive)
	result := <-staleResult
	require.ErrorIs(t, result.err, ErrFilesystemRetired)
	require.Nil(t, result.lease)
	_, err = os.Stat(filepath.Join(root, "must-not-be-created.txt"))
	require.ErrorIs(t, err, os.ErrNotExist)
}
