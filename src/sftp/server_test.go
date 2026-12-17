package sftp

import (
	"bufio"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	pkgsftp "github.com/pkg/sftp"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/server"
)

func setSFTPTestConfig(t *testing.T) {
	t.Helper()
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = rand.Text()
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.DiskCheckInterval = 150
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)
}

func startTestServer(t *testing.T, srv *SFTPServer, auth func(ssh.ConnMetadata, []byte) (*ssh.Permissions, error)) string {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	signer, err := ssh.NewSignerFromKey(key)
	require.NoError(t, err)
	if auth == nil {
		auth = func(ssh.ConnMetadata, []byte) (*ssh.Permissions, error) {
			return nil, errors.New("denied")
		}
	}
	conf := &ssh.ServerConfig{PasswordCallback: auth}
	conf.AddHostKey(signer)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	go func() { _ = srv.serve(listener, conf) }()
	return listener.Addr().String()
}

func dialSSH(t *testing.T, addr, user string) (*ssh.Client, error) {
	t.Helper()
	client, err := ssh.Dial("tcp", addr, &ssh.ClientConfig{
		User:            user,
		Auth:            []ssh.AuthMethod{ssh.Password(rand.Text())},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
		Timeout:         5 * time.Second,
	})
	if err == nil {
		t.Cleanup(func() { _ = client.Close() })
	}
	return client, err
}

func requireSSHClient(t *testing.T, addr, user string) *ssh.Client {
	t.Helper()
	client, err := dialSSH(t, addr, user)
	require.NoError(t, err)
	requireSFTPTransportReady(t, client)
	return client
}

func TestConfiguredLimits(t *testing.T) {
	require.Equal(t, defaultLimits, configuredLimits(config.SftpConfiguration{}))
	// A single proxy may account for all pending handshakes.
	limits := configuredLimits(config.SftpConfiguration{MaxConnectionsPerUser: 64, MaxAuthenticatingConnectionsPerIP: 200})
	require.Equal(t, connectionLimits{
		handshakeTimeout: defaultLimits.handshakeTimeout,
		maxPending:       200,
		maxPendingPerIP:  200,
		maxPerUser:       64,
	}, limits)
}

// dial opens a connection from the given loopback address and reports whether
// the server accepted it, which it signals by sending its version banner.
func dial(t *testing.T, addr string, from string) (net.Conn, bool) {
	t.Helper()
	d := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(from)}}
	conn, err := d.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetReadDeadline(time.Now().Add(time.Second * 2))
	line, err := bufio.NewReader(conn).ReadString('\n')
	_ = conn.SetReadDeadline(time.Time{})
	return conn, err == nil && strings.HasPrefix(line, "SSH-")
}

func TestUnauthenticatedConnectionsAreClosedAfterTimeout(t *testing.T) {
	limits := defaultLimits
	limits.handshakeTimeout = 250 * time.Millisecond
	addr := startTestServer(t, &SFTPServer{limits: limits}, nil)

	conn, ok := dial(t, addr, "127.0.0.1")
	if !ok {
		t.Fatal("expected connection to be accepted")
	}

	// Never send anything; the server must close the connection on its own.
	start := time.Now()
	_ = conn.SetReadDeadline(time.Now().Add(time.Second * 5))
	_, err := conn.Read(make([]byte, 1))
	if err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expected the server to close an idle unauthenticated connection, got %v after %s", err, time.Since(start))
	}
}

func TestUnauthenticatedConnectionsAreLimited(t *testing.T) {
	limits := connectionLimits{handshakeTimeout: time.Minute, maxPending: 3, maxPendingPerIP: 2}
	addr := startTestServer(t, &SFTPServer{limits: limits}, nil)

	first, ok := dial(t, addr, "127.0.0.1")
	require.True(t, ok)
	_, ok = dial(t, addr, "127.0.0.1")
	require.True(t, ok)
	_, ok = dial(t, addr, "127.0.0.1")
	require.False(t, ok, "per-address limit")
	_, ok = dial(t, addr, "127.0.0.2")
	require.True(t, ok, "another address has its own limit")
	_, ok = dial(t, addr, "127.0.0.3")
	require.False(t, ok, "global limit")

	require.NoError(t, first.Close())
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, accepted := dial(t, addr, "127.0.0.1"); accepted {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("closing a pending connection must free its slot")
}

// Every address in an IPv6 /64 network belongs to the same user, so they share a
// limit.
func TestConnectionKey(t *testing.T) {
	tests := map[string]string{
		"127.0.0.1:2022":                 "127.0.0.1",
		"[::ffff:10.0.0.1]:2022":         "10.0.0.1",
		"[2001:db8::1]:2022":             "2001:db8::/64",
		"[2001:db8::ffff:ffff]:2022":     "2001:db8::/64",
		"[2001:db8:0:1::1]:2022":         "2001:db8:0:1::/64",
		"[fe80::1%eth0]:2022":            "fe80::/64",
		"[2001:db8::abcd:1234:5678]:443": "2001:db8::/64",
	}
	for addr, want := range tests {
		a, err := net.ResolveTCPAddr("tcp", addr)
		require.NoError(t, err)
		require.Equal(t, want, connectionKey(a), addr)
	}
}

type failingListener struct {
	attempts int
}

func (l *failingListener) Accept() (net.Conn, error) {
	l.attempts++
	if l.attempts > 3 {
		return nil, net.ErrClosed
	}
	return nil, errors.New("too many open files")
}

func (*failingListener) Close() error   { return nil }
func (*failingListener) Addr() net.Addr { return &net.TCPAddr{} }

func TestListenerErrorsBackOffAndClosureStopsServing(t *testing.T) {
	listener := &failingListener{}
	started := time.Now()
	err := (&SFTPServer{}).serve(listener, nil)
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("expected listener closure to stop serving, got %v", err)
	}
	if time.Since(started) < 35*time.Millisecond {
		t.Fatal("repeated accept failures retried without the required backoff")
	}
}

// The handshake may finish just before serve rejects the authenticated connection.
func requireLoginRejected(t *testing.T, addr, user string) {
	t.Helper()
	if client, err := dialSSH(t, addr, user); err == nil {
		requireSFTPTransportClosed(t, client)
	}
}

func TestAuthenticatedConnectionsAreLimitedPerUser(t *testing.T) {
	limits := defaultLimits
	limits.maxPerUser = 2
	srv := &SFTPServer{limits: limits, manager: server.NewEmptyManager(nil)}
	addr := startTestServer(t, srv, func(ssh.ConnMetadata, []byte) (*ssh.Permissions, error) {
		return &ssh.Permissions{}, nil
	})
	first := requireSSHClient(t, addr, "user.12345678")
	second := requireSSHClient(t, addr, "user.12345678")
	requireLoginRejected(t, addr, "user.12345678")
	requireLoginRejected(t, addr, "USER.12345678")
	requireSFTPTransportReady(t, first)
	requireSFTPTransportReady(t, second)
	requireSSHClient(t, addr, "other.12345678")
}

// The Panel's authenticated account and server identify a session even if the
// client supplies a different login name for that same account.
func TestPerUserLimitUsesAuthenticatedAccount(t *testing.T) {
	limits := defaultLimits
	limits.maxPerUser = 1
	srv := &SFTPServer{limits: limits, manager: server.NewEmptyManager(nil)}
	addr := startTestServer(t, srv, func(conn ssh.ConnMetadata, _ []byte) (*ssh.Permissions, error) {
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

	first := requireSSHClient(t, addr, "first-name.12345678")
	requireLoginRejected(t, addr, "different-name.12345678")
	requireSFTPTransportReady(t, first)
	requireSSHClient(t, addr, "other-account.12345678")
	requireSSHClient(t, addr, "other-server.12345678")
}

const sessionUser = "3f1c2a4e-5b6d-4e7f-8a9b-0c1d2e3f4a5b"

func newSessionClient(t *testing.T, manager *server.Manager, serverID string) *ssh.Client {
	t.Helper()
	srv := &SFTPServer{manager: manager, limits: defaultLimits}
	addr := startTestServer(t, srv, func(ssh.ConnMetadata, []byte) (*ssh.Permissions, error) {
		return &ssh.Permissions{Extensions: map[string]string{
			"user": sessionUser, "uuid": serverID, "permissions": "*",
		}}, nil
	})
	return requireSSHClient(t, addr, "user.12345678")
}

func newSessionHarness(t *testing.T) (*server.Server, *ssh.Client) {
	t.Helper()
	setSFTPTestConfig(t)
	srv, err := server.New(nil)
	require.NoError(t, err)
	srv.Config().Uuid = uuid.NewString()
	t.Cleanup(func() { srv.Sftp().CancelAll() })
	manager := server.NewEmptyManager(nil)
	manager.Add(srv)
	return srv, newSessionClient(t, manager, srv.ID())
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

func TestSFTPSessionsReleaseTheirWatcherWhenClientCloses(t *testing.T) {
	_, client := newSessionHarness(t)
	openSession := func() {
		t.Helper()

		sess, err := client.NewSession()
		require.NoError(t, err)
		require.NoError(t, sess.RequestSubsystem("sftp"))
		require.NoError(t, sess.Close())
	}

	openSession()
	before := settledGoroutines()

	for range 30 {
		openSession()
	}
	require.LessOrEqual(t, settledGoroutines()-before, 5, "closed sessions must release their watchers")
}

func TestSFTPChannelsForMissingServerAreRefused(t *testing.T) {
	setSFTPTestConfig(t)
	client := newSessionClient(t, server.NewEmptyManager(nil), uuid.NewString())
	for range 30 {
		_, err := client.NewSession()
		require.Error(t, err)
	}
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

func openSFTPSession(t *testing.T, client *ssh.Client) *pkgsftp.Client {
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
		t.Fatal("expected the authenticated SSH transport to close")
	}
	_, err := client.NewSession()
	require.Error(t, err, "a closed transport must not create another session")
}

func TestSFTPRevocationClosesTransport(t *testing.T) {
	for _, state := range []string{"idle", "active", "between sessions"} {
		t.Run(state, func(t *testing.T) {
			srv, client := newSessionHarness(t)
			switch state {
			case "active":
				openSFTPSession(t, client)
			case "between sessions":
				for range 2 {
					require.NoError(t, openSFTPSession(t, client).Close())
				}
			}
			srv.Sftp().Cancel(sessionUser)
			requireSFTPTransportClosed(t, client)
		})
	}
}

func TestSFTPRevocationOfAnotherUserPreservesTransport(t *testing.T) {
	srv, client := newSessionHarness(t)
	srv.Sftp().Context("another-user")
	srv.Sftp().Cancel("another-user")
	requireSFTPTransportReady(t, client)
	for range 2 {
		require.NoError(t, openSFTPSession(t, client).Close())
	}
}

func TestSFTPProtectedLifecycleCannotReuseAuthenticatedTransport(t *testing.T) {
	for name, transition := range map[string]func(*server.Server){
		"transfer": func(s *server.Server) {
			s.SetTransferring(true)
			s.SetTransferring(false)
		},
		"suspension": func(s *server.Server) {
			// Server.Sync cancels SFTP access when applying a suspension.
			s.Config().SetSuspended(true)
			s.Sftp().CancelAll()
			s.Config().SetSuspended(false)
		},
	} {
		t.Run(name, func(t *testing.T) {
			srv, client := newSessionHarness(t)
			require.NoError(t, openSFTPSession(t, client).Close())
			transition(srv)
			requireSFTPTransportClosed(t, client)
		})
	}
}
