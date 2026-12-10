package sftp

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/apex/log"
	pkgsftp "github.com/pkg/sftp"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/models"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

// setSessionTestConfig installs the minimum configuration the SFTP handlers read.
func setSessionTestConfig(t *testing.T) {
	t.Helper()

	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "sftp-session-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.DiskCheckInterval = 150
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)
}

// startSessionHarness serves SSH connections through the SFTP server's own
// connection handler, so every channel goes through the real handle loop and
// the real Handle function. The server accepts any password.
func startSessionHarness(t *testing.T, c *SFTPServer, uuid string) string {
	t.Helper()

	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	signer, err := ssh.NewSignerFromKey(key)
	require.NoError(t, err)

	conf := &ssh.ServerConfig{
		PasswordCallback: func(ssh.ConnMetadata, []byte) (*ssh.Permissions, error) {
			return &ssh.Permissions{Extensions: map[string]string{
				"user":        "3f1c2a4e-5b6d-4e7f-8a9b-0c1d2e3f4a5b",
				"uuid":        uuid,
				"permissions": "*",
			}}, nil
		},
	}
	conf.AddHostKey(signer)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				sconn, chans, reqs, err := ssh.NewServerConn(conn, conf)
				if err != nil {
					_ = conn.Close()
					return
				}
				_ = c.handle(sconn, chans, reqs)
			}()
		}
	}()

	return listener.Addr().String()
}

// dialSessionHarness opens an authenticated SSH connection to the harness.
func dialSessionHarness(t *testing.T, addr string) *ssh.Client {
	t.Helper()

	client, err := ssh.Dial("tcp", addr, &ssh.ClientConfig{
		User:            "user.12345678",
		Auth:            []ssh.AuthMethod{ssh.Password("password")},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
		Timeout:         5 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	return client
}

// settledGoroutines waits until the goroutine count stops changing and returns it.
func settledGoroutines() int {
	prev := -1
	for i := 0; i < 50; i++ {
		time.Sleep(20 * time.Millisecond)
		runtime.GC()
		n := runtime.NumGoroutine()
		if n == prev {
			return n
		}
		prev = n
	}
	return prev
}

// heapInUse returns the bytes of heap currently allocated.
func heapInUse() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// A session that has ended releases what it held, rather than waiting for the
// user's access to be revoked.
func TestSFTPSessionsReleaseTheirWatcherWhenClientCloses(t *testing.T) {
	setSessionTestConfig(t)

	srv, err := server.New(nil)
	require.NoError(t, err)
	srv.Config().Uuid = "f38d608f-4605-44aa-bfff-ce0170898af6"
	t.Cleanup(func() { srv.Sftp().CancelAll() })

	manager := server.NewEmptyManager(nil)
	manager.Add(srv)
	c := &SFTPServer{manager: manager}
	client := dialSessionHarness(t, startSessionHarness(t, c, srv.ID()))

	openSession := func() {
		t.Helper()

		sess, err := client.NewSession()
		require.NoError(t, err)
		require.NoError(t, sess.RequestSubsystem("sftp"))
		require.NoError(t, sess.Close())
	}

	openSession()
	before := settledGoroutines()
	heapBefore := heapInUse()

	const sessions = 30
	for i := 0; i < sessions; i++ {
		openSession()
	}
	after := settledGoroutines()
	heapAfter := heapInUse()

	t.Logf("%d sessions ended: goroutines %d -> %d, heap in use %d -> %d bytes", sessions, before, after, heapBefore, heapAfter)
	require.LessOrEqual(t, after-before, 5, "a session that has ended should not leave a goroutine running")
}

// A channel for a server that is not registered on this node is refused.
func TestSFTPChannelsForMissingServerAreRefused(t *testing.T) {
	setSessionTestConfig(t)

	c := &SFTPServer{manager: server.NewEmptyManager(nil)}
	client := dialSessionHarness(t, startSessionHarness(t, c, "00000000-0000-0000-0000-000000000000"))

	before := settledGoroutines()
	accepted := 0
	for i := 0; i < 30; i++ {
		sess, err := client.NewSession()
		if err != nil {
			continue
		}
		accepted++
		t.Cleanup(func() { _ = sess.Close() })
	}
	after := settledGoroutines()

	t.Logf("%d channels accepted for a missing server, goroutines %d -> %d", accepted, before, after)
	require.Zero(t, accepted, "expected channels for a server that is not on this node to be refused")
}

// A session can only have a limited number of files open at once, and closing a
// file frees its slot.
func TestOpenedFileHandlesAreLimitedPerSession(t *testing.T) {
	setSessionTestConfig(t)

	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "file.txt"), []byte("data"), 0o644))
	fsys, err := filesystem.New(root, 0, nil)
	require.NoError(t, err)

	srv, err := server.New(nil)
	require.NoError(t, err)
	h := &Handler{
		server: srv,
		acquireFilesystem: func(context.Context) (filesystemAccess, error) {
			return &testFilesystemAccess{fs: fsys, release: func() {}}, nil
		},
		permissions: []string{"*"},
		events:      &eventHandler{},
		logEvent:    func(models.Event, FileAction) {},
		logger:      log.WithField("subsystem", "sftp"),
	}

	var handles []io.Closer
	t.Cleanup(func() {
		for _, f := range handles {
			_ = f.Close()
		}
	})

	for i := 0; i < maxOpenFiles*2; i++ {
		f, err := h.Fileread(&pkgsftp.Request{Filepath: "file.txt"})
		if err != nil {
			break
		}
		handles = append(handles, f.(io.Closer))
	}
	require.Len(t, handles, maxOpenFiles)

	require.NoError(t, handles[0].Close())
	f, err := h.Fileread(&pkgsftp.Request{Filepath: "file.txt"})
	require.NoError(t, err, "closing a file should free a slot")
	handles[0] = f.(io.Closer)
}

// Fallback usernames with different capitalisation share one limit.
func TestPerUserLimitNormalisesFallbackUsernames(t *testing.T) {
	limits := defaultLimits
	limits.maxPerUser = 2
	addr := startTestServerWithAuth(t, limits, func(ssh.ConnMetadata, []byte) (*ssh.Permissions, error) {
		return &ssh.Permissions{}, nil
	})

	connect := func(user string) (*ssh.Client, error) {
		return ssh.Dial("tcp", addr, &ssh.ClientConfig{
			User:            user,
			Auth:            []ssh.AuthMethod{ssh.Password("password")},
			HostKeyCallback: ssh.InsecureIgnoreHostKey(),
			Timeout:         5 * time.Second,
		})
	}
	closedWithin := func(client *ssh.Client, d time.Duration) bool {
		done := make(chan struct{})
		go func() {
			_ = client.Wait()
			close(done)
		}()
		select {
		case <-done:
			return true
		case <-time.After(d):
			return false
		}
	}

	for i := 0; i < 2; i++ {
		client, err := connect("user.12345678")
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })
	}

	third, err := connect("USER.12345678")
	if err == nil {
		t.Cleanup(func() { _ = third.Close() })
		require.True(t, closedWithin(third, 3*time.Second), "a third connection for the same account should be closed")
	}
}

// The Panel's authenticated account and server identify a session even if the
// client supplies a different login name for that same account.
func TestPerUserLimitUsesAuthenticatedAccount(t *testing.T) {
	limits := defaultLimits
	limits.maxPerUser = 1
	addr := startTestServerWithAuth(t, limits, func(conn ssh.ConnMetadata, _ []byte) (*ssh.Permissions, error) {
		account, serverID := "account-one", "server-one"
		switch conn.User() {
		case "other-account.12345678":
			account = "account-two"
		case "other-server.12345678":
			serverID = "server-two"
		}
		return &ssh.Permissions{Extensions: map[string]string{
			"user": account,
			"uuid": serverID,
		}}, nil
	})

	connect := func(user string) (*ssh.Client, error) {
		client, err := ssh.Dial("tcp", addr, &ssh.ClientConfig{
			User:            user,
			Auth:            []ssh.AuthMethod{ssh.Password("password")},
			HostKeyCallback: ssh.InsecureIgnoreHostKey(),
			Timeout:         5 * time.Second,
		})
		if err == nil {
			t.Cleanup(func() { _ = client.Close() })
		}
		return client, err
	}
	assertServing := func(client *ssh.Client) {
		t.Helper()
		response := make(chan error, 1)
		go func() {
			_, _, err := client.SendRequest("test-session-ready", true, nil)
			response <- err
		}()
		select {
		case err := <-response:
			require.NoError(t, err, "connection within its account limit should be served")
		case <-time.After(3 * time.Second):
			t.Fatal("server did not respond on an authenticated connection")
		}
	}

	first, err := connect("first-name.12345678")
	require.NoError(t, err)
	assertServing(first)

	alias, err := connect("different-name.12345678")
	if err == nil {
		closed := make(chan struct{})
		go func() {
			_ = alias.Wait()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(3 * time.Second):
			t.Fatal("a different login name bypassed the authenticated account limit")
		}
	}
	assertServing(first)

	otherAccount, err := connect("other-account.12345678")
	require.NoError(t, err)
	assertServing(otherAccount)
	otherServer, err := connect("other-server.12345678")
	require.NoError(t, err)
	assertServing(otherServer)
}

func newSFTPRevocationHarness(t *testing.T) (*server.Server, *ssh.Client) {
	t.Helper()
	setSessionTestConfig(t)
	srv, err := server.New(nil)
	require.NoError(t, err)
	srv.Config().Uuid = "10595c53-ec3a-4efb-a82c-5050aac2264b"
	t.Cleanup(func() { srv.Sftp().CancelAll() })
	manager := server.NewEmptyManager(nil)
	manager.Add(srv)
	client := dialSessionHarness(t, startSessionHarness(t, &SFTPServer{manager: manager}, srv.ID()))
	requireSFTPTransportReady(t, client)
	return srv, client
}

// A global request response confirms that handle has registered its transport
// revocation watcher, without creating an SFTP channel first.
func requireSFTPTransportReady(t *testing.T, client *ssh.Client) {
	t.Helper()
	response := make(chan error, 1)
	go func() {
		_, _, err := client.SendRequest("test-transport-ready", true, nil)
		response <- err
	}()
	select {
	case err := <-response:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		_ = client.Close()
		t.Fatal("authenticated SSH transport did not respond")
	}
}

func openSFTPRevocationSession(t *testing.T, client *ssh.Client) *pkgsftp.Client {
	t.Helper()
	type result struct {
		client *pkgsftp.Client
		err    error
	}
	opened := make(chan result, 1)
	go func() {
		session, err := pkgsftp.NewClient(client)
		opened <- result{client: session, err: err}
	}()
	select {
	case result := <-opened:
		require.NoError(t, result.err)
		t.Cleanup(func() { _ = result.client.Close() })
		return result.client
	case <-time.After(2 * time.Second):
		_ = client.Close()
		result := <-opened
		if result.client != nil {
			_ = result.client.Close()
		}
		t.Fatal("authenticated SSH transport did not open an SFTP session")
		return nil
	}
}

func requireSFTPTransportClosed(t *testing.T, client *ssh.Client) {
	t.Helper()
	closed := make(chan struct{})
	go func() {
		_ = client.Wait()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		_ = client.Close()
		<-closed
		t.Fatal("revoked SFTP permissions left the authenticated SSH transport open")
	}
	_, err := client.NewSession()
	require.Error(t, err, "a revoked transport must not create another session")
}

func TestSFTPRevocationClosesActiveTransport(t *testing.T) {
	srv, client := newSFTPRevocationHarness(t)
	openSFTPRevocationSession(t, client)

	srv.Sftp().Cancel("3f1c2a4e-5b6d-4e7f-8a9b-0c1d2e3f4a5b")
	requireSFTPTransportClosed(t, client)
}

func TestSFTPRevocationClosesIdleAuthenticatedTransport(t *testing.T) {
	srv, client := newSFTPRevocationHarness(t)

	srv.Sftp().Cancel("3f1c2a4e-5b6d-4e7f-8a9b-0c1d2e3f4a5b")
	requireSFTPTransportClosed(t, client)
}

func TestSFTPRevocationBetweenSessionsClosesTransport(t *testing.T) {
	srv, client := newSFTPRevocationHarness(t)
	first := openSFTPRevocationSession(t, client)
	require.NoError(t, first.Close())
	second := openSFTPRevocationSession(t, client)
	require.NoError(t, second.Close())

	srv.Sftp().Cancel("3f1c2a4e-5b6d-4e7f-8a9b-0c1d2e3f4a5b")
	requireSFTPTransportClosed(t, client)
}

func TestSFTPRevocationOfAnotherUserPreservesTransport(t *testing.T) {
	srv, client := newSFTPRevocationHarness(t)
	srv.Sftp().Context("another-user")
	srv.Sftp().Cancel("another-user")

	requireSFTPTransportReady(t, client)
	first := openSFTPRevocationSession(t, client)
	require.NoError(t, first.Close())
	second := openSFTPRevocationSession(t, client)
	require.NoError(t, second.Close())
}

func TestSFTPProtectedLifecycleCannotReuseAuthenticatedTransport(t *testing.T) {
	srv, client := newSFTPRevocationHarness(t)
	first := openSFTPRevocationSession(t, client)
	require.NoError(t, first.Close())

	srv.SetTransferring(true)
	srv.SetTransferring(false)
	requireSFTPTransportClosed(t, client)
}

func TestSFTPSuspensionCannotReuseAuthenticatedTransport(t *testing.T) {
	srv, client := newSFTPRevocationHarness(t)
	first := openSFTPRevocationSession(t, client)
	require.NoError(t, first.Close())

	// Server.Sync cancels all SFTP access after applying a suspension. Resuming
	// the server must still require this transport to authenticate again.
	srv.Config().SetSuspended(true)
	srv.Sftp().CancelAll()
	srv.Config().SetSuspended(false)
	requireSFTPTransportClosed(t, client)
}
