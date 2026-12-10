package router

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gbrlsnchs/jwt/v3"
	ws "github.com/gorilla/websocket"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/router/websocket"
	"github.com/pyrohost/elytra/src/server"
)

const websocketTestServerUuid = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"

type runningEnvironment struct {
	environment.ProcessEnvironment
}

func (runningEnvironment) State() string {
	return environment.ProcessRunningState
}

func startWebsocketTestServer(t *testing.T) string {
	t.Helper()
	url, _ := startWebsocketTestServerFor(t)
	return url
}

func startWebsocketTestServerFor(t *testing.T) (string, *server.Server) {
	t.Helper()
	manager, s := newWebsocketTestManager(t)
	srv := httptest.NewServer(Configure(manager, nil, nil))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http") + "/api/servers/" + websocketTestServerUuid + "/ws", s
}

// newWebsocketTestManager returns a manager holding a single running server.
func newWebsocketTestManager(t *testing.T) (*server.Manager, *server.Server) {
	t.Helper()
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthenticationToken = "test-token"
	cfg.PanelLocation = "http://panel.test"
	config.Set(cfg)

	s, err := server.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.CtxCancel)
	settings, _ := json.Marshal(map[string]string{"uuid": websocketTestServerUuid})
	if err := s.SyncWithConfiguration(remote.ServerConfigurationResponse{Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{}}); err != nil {
		t.Fatal(err)
	}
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
		UserUUID:    "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
		ServerUUID:  websocketTestServerUuid,
		Permissions: append([]string{websocket.PermissionConnect}, permissions...),
	}
	token, err := jwt.Sign(&payload, config.GetJwtAlgorithm())
	if err != nil {
		t.Fatal(err)
	}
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

// A client that authenticates and disconnects straight away must not leave its
// slot behind.
func TestWebsocketSlotsAreReleasedWhenClosedWhileAuthenticating(t *testing.T) {
	url, s := startWebsocketTestServerFor(t)

	msg := authenticationMessage(t)
	for i := 0; i < 200; i++ {
		conn, err := dialWebsocket(t, url)
		if err != nil {
			t.Fatalf("unexpected error opening connection %d: %v", i, err)
		}
		_ = conn.WriteJSON(msg)
		_ = conn.UnderlyingConn().Close()
	}

	deadline := time.Now().Add(time.Second * 5)
	for s.Websockets().Len() > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("expected every slot to be released, %d are still held", s.Websockets().Len())
		}
		time.Sleep(time.Millisecond * 50)
	}

	conn, err := dialWebsocket(t, url)
	if err != nil {
		t.Fatalf("expected a user to be able to connect, got %v", err)
	}
	if !authenticate(t, conn) {
		t.Fatal("expected a user to be able to authenticate")
	}
}

func TestUnauthenticatedWebsocketsDoNotUseConnectionSlots(t *testing.T) {
	url := startWebsocketTestServer(t)

	// Connections that never authenticate.
	for i := 0; i < 30; i++ {
		if _, err := dialWebsocket(t, url); err != nil {
			t.Fatalf("unexpected error opening connection %d: %v", i, err)
		}
	}

	conn, err := dialWebsocket(t, url)
	if err != nil {
		t.Fatalf("expected a user to be able to connect, got %v", err)
	}
	if !authenticate(t, conn) {
		t.Fatal("expected a user to be able to authenticate")
	}
}

func TestUnauthenticatedWebsocketsAreClosed(t *testing.T) {
	previous := websocketAuthenticationTimeout
	websocketAuthenticationTimeout = time.Millisecond * 300
	t.Cleanup(func() { websocketAuthenticationTimeout = previous })
	url := startWebsocketTestServer(t)

	idle, err := dialWebsocket(t, url)
	if err != nil {
		t.Fatal(err)
	}
	authenticated, err := dialWebsocket(t, url)
	if err != nil {
		t.Fatal(err)
	}
	if !authenticate(t, authenticated) {
		t.Fatal("expected socket to authenticate")
	}

	_ = idle.SetReadDeadline(time.Now().Add(time.Second * 3))
	if _, _, err := idle.ReadMessage(); err == nil || strings.Contains(err.Error(), "i/o timeout") {
		t.Fatalf("expected the server to close an unauthenticated socket, got %v", err)
	}

	// The authenticated socket is not affected by the deadline.
	time.Sleep(websocketAuthenticationTimeout * 2)
	if !authenticate(t, authenticated) {
		t.Fatal("expected the authenticated socket to remain open")
	}
}

func TestAuthenticatedWebsocketsAreLimited(t *testing.T) {
	previous := maxWebsocketConnections
	maxWebsocketConnections = 2
	t.Cleanup(func() { maxWebsocketConnections = previous })
	url := startWebsocketTestServer(t)

	var conns []*ws.Conn
	for i := 0; i < 3; i++ {
		conn, err := dialWebsocket(t, url)
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, conn)
	}
	if !authenticate(t, conns[0]) || !authenticate(t, conns[1]) {
		t.Fatal("expected sockets within the limit to authenticate")
	}
	if authenticate(t, conns[2]) {
		t.Fatal("expected socket over the limit to fail to authenticate")
	}
	if _, err := dialWebsocket(t, url); err == nil {
		t.Fatal("expected new connections to be refused once the limit is reached")
	}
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
	manager, s := newWebsocketTestManager(t)
	env := &blockingCommandEnvironment{started: make(chan string, maxWebsocketHandlers+16), release: make(chan struct{})}
	s.Environment = env
	srv := httptest.NewServer(Configure(manager, nil, nil))
	t.Cleanup(srv.Close)
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/api/servers/" + websocketTestServerUuid + "/ws"
	conn, err := dialWebsocket(t, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { close(env.release) })

	message := authenticationMessage(t, websocket.PermissionSendCommand)
	if err := conn.WriteJSON(message); err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteJSON(websocket.Message{Event: websocket.SendCommandEvent, Args: []string{"first"}}); err != nil {
		t.Fatal(err)
	}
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
		if err := conn.WriteJSON(websocket.Message{Event: websocket.SendCommandEvent, Args: []string{"queued"}}); err != nil {
			t.Fatal(err)
		}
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
	manager, s := newWebsocketTestManager(t)
	env := &stoppingEnvironment{
		started: make(chan struct{}), release: make(chan struct{}), terminated: make(chan string, 1),
	}
	s.Environment = env
	srv := httptest.NewServer(Configure(manager, nil, nil))
	t.Cleanup(srv.Close)
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/api/servers/" + websocketTestServerUuid + "/ws"
	conn, err := dialWebsocket(t, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { close(env.release) })
	if err := conn.WriteJSON(authenticationMessage(t, websocket.PermissionSendPowerStop)); err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteJSON(websocket.Message{Event: websocket.SetStateEvent, Args: []string{"stop"}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-env.started:
	case <-time.After(3 * time.Second):
		t.Fatal("graceful stop was not started")
	}
	if err := conn.WriteJSON(websocket.Message{Event: websocket.SetStateEvent, Args: []string{"kill"}}); err != nil {
		t.Fatal(err)
	}
	select {
	case signal := <-env.terminated:
		if signal != "SIGKILL" {
			t.Fatalf("expected termination signal, got %q", signal)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("termination waited behind the graceful stop")
	}
}
