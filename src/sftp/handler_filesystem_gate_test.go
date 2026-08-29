package sftp

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/apex/log"
	pkgsftp "github.com/pkg/sftp"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/models"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

type testFilesystemAccess struct {
	fs      *filesystem.Filesystem
	release func()
	once    sync.Once
}

func (a *testFilesystemAccess) Filesystem() *filesystem.Filesystem { return a.fs }
func (a *testFilesystemAccess) Release() {
	a.once.Do(a.release)
}

func requireGateBlocked(t *testing.T, acquired <-chan struct{}) {
	t.Helper()
	select {
	case <-acquired:
		t.Fatal("restore gate acquired while an SFTP handle was still open")
	case <-time.After(100 * time.Millisecond):
	}
}

func TestSFTPHandlesPinGenerationAndSubsequentOperationsRebind(t *testing.T) {
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "filesystem-gate-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)

	oldRoot := filepath.Join(t.TempDir(), "old")
	newRoot := filepath.Join(t.TempDir(), "new")
	oldFS, err := filesystem.New(oldRoot, 0, nil)
	require.NoError(t, err)
	newFS, err := filesystem.New(newRoot, 0, nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(newRoot, "generation.txt"), []byte("new-generation"), 0o644))

	srv, err := server.New(nil)
	require.NoError(t, err)

	var gate sync.RWMutex
	current := oldFS
	h := &Handler{
		server: srv,
		acquireFilesystem: func(context.Context) (filesystemAccess, error) {
			gate.RLock()
			return &testFilesystemAccess{fs: current, release: gate.RUnlock}, nil
		},
		permissions: []string{"*"},
		logger:      log.WithField("test", "filesystem-gate"),
		logEvent:    func(models.Event, FileAction) {},
	}

	writerAt, err := h.Filewrite(&pkgsftp.Request{Filepath: "held-open.txt"})
	require.NoError(t, err)
	writerCloser, ok := writerAt.(io.Closer)
	require.True(t, ok)

	writerRestoreAcquired := make(chan struct{})
	releaseWriterRestore := make(chan struct{})
	go func() {
		gate.Lock()
		current = newFS
		close(writerRestoreAcquired)
		<-releaseWriterRestore
		gate.Unlock()
	}()
	requireGateBlocked(t, writerRestoreAcquired)

	_, err = writerAt.WriteAt([]byte("acknowledged"), 0)
	require.NoError(t, err)
	require.NoError(t, writerCloser.Close())
	<-writerRestoreAcquired
	close(releaseWriterRestore)

	readerAt, err := h.Fileread(&pkgsftp.Request{Filepath: "generation.txt"})
	require.NoError(t, err)
	readerCloser, ok := readerAt.(io.Closer)
	require.True(t, ok)

	readerRestoreAcquired := make(chan struct{})
	releaseReaderRestore := make(chan struct{})
	go func() {
		gate.Lock()
		close(readerRestoreAcquired)
		<-releaseReaderRestore
		gate.Unlock()
	}()
	requireGateBlocked(t, readerRestoreAcquired)

	buf := make([]byte, len("new-generation"))
	_, err = readerAt.ReadAt(buf, 0)
	require.NoError(t, err)
	require.Equal(t, "new-generation", string(buf))
	require.NoError(t, readerCloser.Close())
	<-readerRestoreAcquired
	close(releaseReaderRestore)

	contents, err := os.ReadFile(filepath.Join(oldRoot, "held-open.txt"))
	require.NoError(t, err)
	require.Equal(t, "acknowledged", string(contents))
}
