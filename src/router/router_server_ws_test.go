package router

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gbrlsnchs/jwt/v3"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	ws "github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/router/websocket"
	"github.com/pyrohost/elytra/src/server"
)

var (
	websocketTestServerUuid = uuid.NewString()
	websocketTestUserUuid   = uuid.NewString()
)

type runningEnvironment struct {
	environment.ProcessEnvironment
}

func (runningEnvironment) State() string {
	return environment.ProcessRunningState
}

func websocketTestURL(srv *httptest.Server) string {
	return "ws" + strings.TrimPrefix(srv.URL, "http") + "/api/servers/" + websocketTestServerUuid + "/ws"
}

func startWebsocketTestServer(t *testing.T, env environment.ProcessEnvironment) (string, *server.Server) {
	t.Helper()
	manager, s := newWebsocketTestManager(t)
	s.Environment = env
	srv := httptest.NewServer(Configure(manager, nil, nil))
	t.Cleanup(srv.Close)
	return websocketTestURL(srv), s
}

// newWebsocketTestManager returns a manager holding a single running server.
func newWebsocketTestManager(t *testing.T) (*server.Manager, *server.Server) {
	t.Helper()
	config.Set(newRouterConfig(t))
	s, err := server.New(nil)
	require.NoError(t, err)
	t.Cleanup(s.CtxCancel)
	settings, _ := json.Marshal(map[string]string{"uuid": websocketTestServerUuid})
	require.NoError(t, s.SyncWithConfiguration(remote.ServerConfigurationResponse{Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{}}))
	s.Environment = runningEnvironment{}
	manager := server.NewEmptyManager(nil)
	manager.Add(s)
	return manager, s
}

func dialWebsocket(t *testing.T, url string) (*ws.Conn, error) {
	t.Helper()
	conn, _, err := ws.DefaultDialer.Dial(url, http.Header{"Origin": []string{"http://panel.test"}})
	if err == nil {
		t.Cleanup(func() { _ = conn.Close() })
	}
	return conn, err
}

// authenticationMessage returns a message authenticating with a valid token.
func authenticationMessage(t *testing.T, permissions ...string) websocket.Message {
	t.Helper()
	// Tokens issued before Elytra booted are rejected, and the issued time only has
	// second precision.
	now := time.Now().Add(time.Second * 2)
	payload := tokens.WebsocketPayload{
		Payload: jwt.Payload{
			IssuedAt:       jwt.NumericDate(now),
			ExpirationTime: jwt.NumericDate(now.Add(time.Minute * 10)),
		},
		Scoped:      tokens.Scoped{Scope: string(tokens.Websocket)},
		UserUUID:    websocketTestUserUuid,
		ServerUUID:  websocketTestServerUuid,
		Permissions: append([]string{websocket.PermissionConnect}, permissions...),
	}
	token, err := jwt.Sign(&payload, config.GetJwtAlgorithm())
	require.NoError(t, err)
	return websocket.Message{Event: websocket.AuthenticationEvent, Args: []string{string(token)}}
}

// authenticate sends a valid token over the socket and reports whether the
// server accepted it.
func authenticate(t *testing.T, conn *ws.Conn) bool {
	t.Helper()
	if err := conn.WriteJSON(authenticationMessage(t)); err != nil {
		return false
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second * 5))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	for {
		var m websocket.Message
		if err := conn.ReadJSON(&m); err != nil {
			return false
		}
		switch m.Event {
		case websocket.AuthenticationSuccessEvent:
			return true
		case websocket.ErrorEvent, websocket.JwtErrorEvent:
			return false
		}
	}
}

func connectWebsocket(t *testing.T, url string) *ws.Conn {
	t.Helper()
	conn, err := dialWebsocket(t, url)
	require.NoError(t, err)
	return conn
}

func TestWebsocketSlotsAreReleasedWhenClosedWhileAuthenticating(t *testing.T) {
	url, s := startWebsocketTestServer(t, runningEnvironment{})
	msg := authenticationMessage(t)
	for range 200 {
		conn := connectWebsocket(t, url)
		_ = conn.WriteJSON(msg)
		_ = conn.UnderlyingConn().Close()
	}
	require.Eventually(t, func() bool { return s.Websockets().Len() == 0 }, 5*time.Second, 50*time.Millisecond)
	require.True(t, authenticate(t, connectWebsocket(t, url)))
}

func TestUnauthenticatedWebsocketsAreClosed(t *testing.T) {
	previous := websocketAuthenticationTimeout
	websocketAuthenticationTimeout = 300 * time.Millisecond
	t.Cleanup(func() { websocketAuthenticationTimeout = previous })
	url, _ := startWebsocketTestServer(t, runningEnvironment{})
	idle := connectWebsocket(t, url)
	authenticated := connectWebsocket(t, url)
	require.True(t, authenticate(t, authenticated))
	require.NoError(t, idle.SetReadDeadline(time.Now().Add(3*time.Second)))
	_, _, err := idle.ReadMessage()
	require.Error(t, err)
	require.False(t, isNetTimeout(err))
	time.Sleep(2 * websocketAuthenticationTimeout)
	require.True(t, authenticate(t, authenticated), "a signed-in socket should remain open")
}

func TestAuthenticatedWebsocketsAreLimited(t *testing.T) {
	previous := maxWebsocketConnections
	maxWebsocketConnections = 2
	t.Cleanup(func() { maxWebsocketConnections = previous })
	url, _ := startWebsocketTestServer(t, runningEnvironment{})
	// Connections waiting to authenticate must not use the two available slots.
	for range 30 {
		connectWebsocket(t, url)
	}
	first, second, third := connectWebsocket(t, url), connectWebsocket(t, url), connectWebsocket(t, url)
	require.True(t, authenticate(t, first))
	require.True(t, authenticate(t, second))
	require.False(t, authenticate(t, third))
	_, err := dialWebsocket(t, url)
	require.Error(t, err)
}

// Slow commands must not retain an unbounded number of message handlers.
type blockingCommandEnvironment struct {
	environment.ProcessEnvironment
	started chan string
	release chan struct{}
}

func (e *blockingCommandEnvironment) State() string {
	return environment.ProcessRunningState
}

func (e *blockingCommandEnvironment) SendCommand(command string) error {
	e.started <- command
	<-e.release
	// Avoid the database-dependent activity writer in this socket test.
	return errors.New("test command completed")
}

func TestWebsocketBoundsConcurrentSlowCommands(t *testing.T) {
	env := &blockingCommandEnvironment{started: make(chan string, maxWebsocketHandlers+16), release: make(chan struct{})}
	url, _ := startWebsocketTestServer(t, env)
	conn := connectWebsocket(t, url)
	t.Cleanup(func() { close(env.release) })

	message := authenticationMessage(t, websocket.PermissionSendCommand)
	require.NoError(t, conn.WriteJSON(message))
	require.NoError(t, conn.WriteJSON(websocket.Message{Event: websocket.SendCommandEvent, Args: []string{"first"}}))
	select {
	case command := <-env.started:
		if command != "first" {
			t.Fatalf("expected first command, got %q", command)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("first command was not handled")
	}
	// Stay within the global rate limit while filling the bounded handler slots.
	for i := 0; i < maxWebsocketHandlers; i++ {
		time.Sleep(210 * time.Millisecond)
		require.NoError(t, conn.WriteJSON(websocket.Message{Event: websocket.SendCommandEvent, Args: []string{"queued"}}))
	}
	for i := 1; i < maxWebsocketHandlers; i++ {
		select {
		case <-env.started:
		case <-time.After(3 * time.Second):
			t.Fatal("expected available handler slots to accept commands")
		}
	}
	select {
	case <-env.started:
		t.Fatal("a command exceeded the concurrent handler limit")
	case <-time.After(100 * time.Millisecond):
	}

	// Even when every action handler is busy, token refresh remains available.
	if !authenticate(t, conn) {
		t.Fatal("expected token refresh while command handlers are busy")
	}
}

// Termination must still bypass a graceful stop that is waiting on the process.
type stoppingEnvironment struct {
	runningEnvironment
	started    chan struct{}
	release    chan struct{}
	terminated chan string
}

func (e *stoppingEnvironment) WaitForStop(context.Context, time.Duration, bool) error {
	close(e.started)
	<-e.release
	return errors.New("test stop completed")
}

func (e *stoppingEnvironment) Terminate(_ context.Context, signal string) error {
	e.terminated <- signal
	return errors.New("test termination completed")
}

func TestWebsocketCanTerminateWhileGracefulStopIsPending(t *testing.T) {
	env := &stoppingEnvironment{
		started: make(chan struct{}), release: make(chan struct{}), terminated: make(chan string, 1),
	}
	url, _ := startWebsocketTestServer(t, env)
	conn := connectWebsocket(t, url)
	t.Cleanup(func() { close(env.release) })
	require.NoError(t, conn.WriteJSON(authenticationMessage(t, websocket.PermissionSendPowerStop)))
	require.NoError(t, conn.WriteJSON(websocket.Message{Event: websocket.SetStateEvent, Args: []string{"stop"}}))
	select {
	case <-env.started:
	case <-time.After(3 * time.Second):
		t.Fatal("graceful stop was not started")
	}
	require.NoError(t, conn.WriteJSON(websocket.Message{Event: websocket.SetStateEvent, Args: []string{"kill"}}))
	select {
	case signal := <-env.terminated:
		if signal != "SIGKILL" {
			t.Fatalf("expected termination signal, got %q", signal)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("termination waited behind the graceful stop")
	}
}

// blockingConn is a connection whose writes can be made to block until it is
// closed.
type blockingConn struct {
	net.Conn
	blocked   atomic.Bool
	closeOnce sync.Once
	closed    chan struct{}
}

func (c *blockingConn) Write(p []byte) (int, error) {
	if c.blocked.Load() {
		<-c.closed
		return 0, net.ErrClosed
	}
	return c.Conn.Write(p)
}

func (c *blockingConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

type blockingListener struct {
	net.Listener
	accepted chan *blockingConn
}

func (l *blockingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	sc := &blockingConn{Conn: conn, closed: make(chan struct{})}
	l.accepted <- sc
	return sc, nil
}

// syncBuffer is a bytes.Buffer that can be written to from several goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// startBlockingWebsocketServer starts the websocket test server with a listener
// whose connections can block writes. Panics recovered by the router are written
// to the returned buffer.
func startBlockingWebsocketServer(t *testing.T) (string, *blockingListener, *syncBuffer) {
	t.Helper()
	recovered := &syncBuffer{}
	previous := gin.DefaultErrorWriter
	gin.DefaultErrorWriter = recovered
	t.Cleanup(func() { gin.DefaultErrorWriter = previous })

	manager, _ := newWebsocketTestManager(t)

	srv := httptest.NewUnstartedServer(Configure(manager, nil, nil))
	listener := &blockingListener{Listener: srv.Listener, accepted: make(chan *blockingConn, 4)}
	srv.Listener = listener
	srv.Start()
	t.Cleanup(srv.Close)

	return websocketTestURL(srv), listener, recovered
}

func isNetTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// A socket that does not authenticate is closed once the authentication timeout
// passes.
func TestUnauthenticatedSocketIsClosedAfterTimeout(t *testing.T) {
	previous := websocketAuthenticationTimeout
	websocketAuthenticationTimeout = 300 * time.Millisecond
	t.Cleanup(func() { websocketAuthenticationTimeout = previous })

	url, listener, _ := startBlockingWebsocketServer(t)
	conn := connectWebsocket(t, url)
	serverSide := <-listener.accepted
	t.Cleanup(func() { _ = serverSide.Close() })

	// Ten messages pass the per-connection limiter. Each is answered with a JWT
	// error.
	for i := 0; i < 10; i++ {
		require.NoError(t, conn.WriteJSON(websocket.Message{Event: websocket.SendStatsEvent}))
	}
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	for i := 0; i < 10; i++ {
		var m websocket.Message
		require.NoError(t, conn.ReadJSON(&m), "reply %d", i)
	}

	// Block writes to the client, then send one more message, which is answered
	// with a throttling notice.
	serverSide.blocked.Store(true)
	require.NoError(t, conn.WriteJSON(websocket.Message{Event: websocket.SendStatsEvent}))

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
	_, _, err := conn.ReadMessage()
	require.Error(t, err)
	require.False(t, isNetTimeout(err), "expected the socket to be closed after the authentication timeout: %v", err)
}

// Only one write to a socket may be in progress at a time, including the
// throttling notice written by the read loop.
func TestWebsocketWritesAreSerialised(t *testing.T) {
	previous := websocketAuthenticationTimeout
	websocketAuthenticationTimeout = 500 * time.Millisecond
	t.Cleanup(func() { websocketAuthenticationTimeout = previous })

	url, listener, recovered := startBlockingWebsocketServer(t)
	conn := connectWebsocket(t, url)
	serverSide := <-listener.accepted
	t.Cleanup(func() { _ = serverSide.Close() })

	// Block the reply to the first message while it is being written.
	serverSide.blocked.Store(true)
	require.NoError(t, conn.WriteJSON(websocket.Message{Event: websocket.SendStatsEvent}))
	time.Sleep(100 * time.Millisecond)

	// Send more messages than the per-connection limiter allows while that write
	// is in progress.
	for i := 0; i < 12; i++ {
		require.NoError(t, conn.WriteJSON(websocket.Message{Event: websocket.SendStatsEvent}))
	}

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
	_, _, err := conn.ReadMessage()
	require.Error(t, err)
	// The connection can close before a recovered panic is logged.
	require.Never(t, func() bool {
		return strings.Contains(recovered.String(), "concurrent write")
	}, 500*time.Millisecond, 10*time.Millisecond, "expected writes to the socket not to overlap")
}
