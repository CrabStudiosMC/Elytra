package sftp

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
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

func newHandlerTest(t *testing.T, diskLimit int64) (*Handler, string, *atomic.Int32) {
	t.Helper()
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "sftp-handler-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)
	root := t.TempDir()
	fsys, err := filesystem.New(root, diskLimit, nil)
	require.NoError(t, err)
	srv, err := server.New(nil)
	require.NoError(t, err)
	leases := new(atomic.Int32)
	h := &Handler{
		server: srv,
		acquireFilesystem: func(context.Context) (filesystemAccess, error) {
			leases.Add(1)
			return &testFilesystemAccess{fs: fsys, release: func() { leases.Add(-1) }}, nil
		},
		permissions: []string{"*"},
		logger:      log.WithField("test", t.Name()),
		logEvent:    func(models.Event, FileAction) {},
	}
	return h, root, leases
}

func TestReadAndWriteHandlesShareLimitAndReleaseLeases(t *testing.T) {
	h, root, leases := newHandlerTest(t, 0)
	require.NoError(t, os.WriteFile(filepath.Join(root, "existing.txt"), []byte("data"), 0o644))
	var handles []io.Closer
	t.Cleanup(func() {
		for _, handle := range handles {
			_ = handle.Close()
		}
	})
	for i := 0; i < maxOpenFiles/2; i++ {
		reader, err := h.Fileread(pkgsftp.NewRequest("Get", "existing.txt"))
		require.NoError(t, err)
		handles = append(handles, reader.(io.Closer))
		writer, err := h.Filewrite(pkgsftp.NewRequest("Put", fmt.Sprintf("file-%d.txt", i)))
		require.NoError(t, err)
		handles = append(handles, writer.(io.Closer))
	}
	_, err := h.Fileread(pkgsftp.NewRequest("Get", "existing.txt"))
	require.ErrorIs(t, err, pkgsftp.ErrSSHFxFailure)
	_, err = h.Filewrite(pkgsftp.NewRequest("Put", "rejected.txt"))
	require.ErrorIs(t, err, pkgsftp.ErrSSHFxFailure)
	_, err = os.Stat(filepath.Join(root, "rejected.txt"))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.EqualValues(t, maxOpenFiles, leases.Load())

	require.NoError(t, handles[0].Close())
	require.NoError(t, handles[0].Close())
	require.EqualValues(t, maxOpenFiles-1, h.open.Load())
	require.EqualValues(t, maxOpenFiles-1, leases.Load())
	writer, err := h.Filewrite(pkgsftp.NewRequest("Put", "released.txt"))
	require.NoError(t, err)
	handles = append(handles, writer.(io.Closer))
	n, err := writer.WriteAt([]byte("accepted"), 0)
	require.NoError(t, err)
	require.Equal(t, 8, n)
	for _, handle := range handles {
		require.NoError(t, handle.Close())
	}
	require.Zero(t, leases.Load())
	require.Zero(t, h.open.Load())
}

func TestFailedFileOpensReleaseSlotsAndLeases(t *testing.T) {
	h, _, leases := newHandlerTest(t, 0)
	for i := 0; i < maxOpenFiles+1; i++ {
		_, err := h.Fileread(pkgsftp.NewRequest("Get", "missing.txt"))
		require.ErrorIs(t, err, pkgsftp.ErrSSHFxNoSuchFile)
	}
	h.permissions = []string{PermissionFileReadContent}
	_, err := h.Filewrite(pkgsftp.NewRequest("Put", "denied.txt"))
	require.ErrorIs(t, err, pkgsftp.ErrSSHFxPermissionDenied)
	require.Zero(t, leases.Load())
	require.Zero(t, h.open.Load())
}

func TestSFTPWriteEnforcesQuotaAndPreservesSuccessfulBytes(t *testing.T) {
	h, root, _ := newHandlerTest(t, 4)
	writer, err := h.Filewrite(pkgsftp.NewRequest("Put", "limited.txt"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.(io.Closer).Close() })
	n, err := writer.WriteAt([]byte("data"), 0)
	require.NoError(t, err)
	require.Equal(t, 4, n)
	n, err = writer.WriteAt([]byte("x"), 4)
	require.ErrorIs(t, err, ErrSSHQuotaExceeded)
	require.Zero(t, n)
	content, err := os.ReadFile(filepath.Join(root, "limited.txt"))
	require.NoError(t, err)
	require.Equal(t, "data", string(content))
}

func TestSFTPHandleRejectsWritesDuringProtectedState(t *testing.T) {
	states := map[string]func(*server.Server){
		"suspended":    func(s *server.Server) { s.Config().SetSuspended(true) },
		"installing":   func(s *server.Server) { s.SetInstalling(true) },
		"transferring": func(s *server.Server) { s.SetTransferring(true) },
		"restoring":    func(s *server.Server) { s.SetRestoring(true) },
	}
	for name, setState := range states {
		t.Run(name, func(t *testing.T) {
			h, root, _ := newHandlerTest(t, 0)
			writer, err := h.Filewrite(pkgsftp.NewRequest("Put", "protected.txt"))
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.(io.Closer).Close() })
			setState(h.server)
			require.False(t, h.can(PermissionFileCreate))
			n, err := writer.WriteAt([]byte("rejected"), 0)
			require.ErrorIs(t, err, pkgsftp.ErrSSHFxPermissionDenied)
			require.Zero(t, n)
			info, err := os.Stat(filepath.Join(root, "protected.txt"))
			require.NoError(t, err)
			require.Zero(t, info.Size())
		})
	}
}

func TestSetstatMode(t *testing.T) {
	h, root, _ := newHandlerTest(t, 0)
	path := filepath.Join(root, "file.txt")
	require.NoError(t, os.WriteFile(path, nil, 0o600))

	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() {
		_ = clientConn.Close()
		_ = serverConn.Close()
	})
	deadline := time.Now().Add(10 * time.Second)
	require.NoError(t, clientConn.SetDeadline(deadline))
	require.NoError(t, serverConn.SetDeadline(deadline))

	requestServer := pkgsftp.NewRequestServer(serverConn, h.Handlers())
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		_ = requestServer.Serve()
	}()
	t.Cleanup(func() {
		_ = requestServer.Close()
		<-finished
	})

	client, err := pkgsftp.NewClientPipe(clientConn, clientConn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	require.NoError(t, client.Chmod("file.txt", 0o640))
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.EqualValues(t, 0o640, info.Mode().Perm())

	var status *pkgsftp.StatusError
	require.ErrorAs(t, client.SetExtendedData("file.txt", nil), &status)
	require.Equal(t, pkgsftp.ErrSSHFxBadMessage, status.FxCode())
	info, err = os.Stat(path)
	require.NoError(t, err)
	require.EqualValues(t, 0o640, info.Mode().Perm())

	require.NoError(t, client.Chmod("file.txt", 0))
	info, err = os.Stat(path)
	require.NoError(t, err)
	require.EqualValues(t, 0o644, info.Mode().Perm())
}
