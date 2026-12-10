package websocket

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gbrlsnchs/jwt/v3"
	"github.com/gorilla/websocket"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server"
)

const (
	serverUUID      = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	otherServerUUID = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
)

var errCommandSent = errors.New("command sent")

type commandEnvironment struct {
	environment.ProcessEnvironment
	commands atomic.Int64
}

func (e *commandEnvironment) State() string { return environment.ProcessRunningState }

func (e *commandEnvironment) SendCommand(string) error {
	e.commands.Add(1)
	// Skip saving activity, which requires a database.
	return errCommandSent
}

func setupHandler(t *testing.T) (*Handler, *commandEnvironment) {
	t.Helper()
	previous := config.GetIfConfigured()
	if previous != nil {
		t.Cleanup(func() { config.Set(previous) })
	}
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthenticationToken = "test-token"
	config.Set(cfg)

	s, err := server.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.CtxCancel)
	settings, err := json.Marshal(map[string]string{"uuid": serverUUID})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SyncWithConfiguration(remote.ServerConfigurationResponse{Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{}}); err != nil {
		t.Fatal(err)
	}
	env := &commandEnvironment{}
	s.Environment = env

	conns := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		conns <- conn
	}))
	t.Cleanup(srv.Close)
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	conn := <-conns
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if _, _, err := client.ReadMessage(); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		s.CtxCancel()
		_ = conn.Close()
		_ = client.Close()
		<-done
	})
	return &Handler{Connection: conn, server: s, ra: s.NewRequestActivity("", "127.0.0.1")}, env
}

func signToken(t *testing.T, forServer, user string, permissions ...string) (string, *tokens.WebsocketPayload) {
	t.Helper()
	// Issued times have second precision; the token must postdate daemon startup.
	now := time.Now().Add(2 * time.Second)
	payload := tokens.WebsocketPayload{
		Payload: jwt.Payload{
			IssuedAt:       jwt.NumericDate(now),
			ExpirationTime: jwt.NumericDate(now.Add(10 * time.Minute)),
		},
		Scoped:      tokens.Scoped{Scope: string(tokens.Websocket)},
		UserUUID:    user,
		ServerUUID:  forServer,
		Permissions: permissions,
	}
	b, err := jwt.Sign(&payload, config.GetJwtAlgorithm())
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := NewTokenPayload(b)
	if err != nil {
		t.Fatal(err)
	}
	return string(b), parsed
}

func TestAuthenticationRejectsTokenForDifferentServer(t *testing.T) {
	for _, refresh := range []bool{false, true} {
		name := "initial"
		if refresh {
			name = "refresh"
		}
		t.Run(name, func(t *testing.T) {
			h, env := setupHandler(t)
			var current *tokens.WebsocketPayload
			if refresh {
				_, current = signToken(t, serverUUID, "current-user", PermissionConnect)
				h.setJwt(current)
			}
			var admitted atomic.Int64
			h.OnAuthenticated(func() error { admitted.Add(1); return nil })
			other, _ := signToken(t, otherServerUUID, "other-user", PermissionConnect, PermissionSendCommand)
			err := h.HandleInbound(h.server.Context(), Message{Event: AuthenticationEvent, Args: []string{other}})
			if !errors.Is(err, ErrJwtUuidMismatch) {
				t.Fatalf("expected server UUID mismatch, got %v", err)
			}
			if h.GetJwt() != current {
				t.Fatal("rejected authentication changed the socket token")
			}
			if admitted.Load() != 0 {
				t.Fatal("rejected authentication consumed a connection slot")
			}
			if err := h.HandleInbound(h.server.Context(), Message{Event: SendCommandEvent, Args: []string{"say hello"}}); err != nil {
				t.Fatal(err)
			}
			if env.commands.Load() != 0 {
				t.Fatal("command was authorised by a token for another server")
			}
		})
	}
}

func TestAuthenticationRefreshUpdatesPermissionsAndUser(t *testing.T) {
	h, env := setupHandler(t)
	var admitted atomic.Int64
	h.OnAuthenticated(func() error { admitted.Add(1); return nil })
	initial, _ := signToken(t, serverUUID, "initial-user", PermissionConnect)
	refreshed, _ := signToken(t, serverUUID, "refreshed-user", PermissionConnect, PermissionSendCommand)
	command := Message{Event: SendCommandEvent, Args: []string{"say hello"}}
	for _, step := range []struct {
		token string
		user  string
		want  error
	}{
		{initial, "initial-user", nil},
		{refreshed, "refreshed-user", errCommandSent},
		{initial, "initial-user", nil},
	} {
		if err := h.HandleInbound(h.server.Context(), Message{Event: AuthenticationEvent, Args: []string{step.token}}); err != nil {
			t.Fatal(err)
		}
		if h.User() != step.user {
			t.Fatalf("expected user %q, got %q", step.user, h.User())
		}
		if err := h.HandleInbound(h.server.Context(), command); !errors.Is(err, step.want) {
			t.Fatalf("unexpected command result after refresh: got %v, want %v", err, step.want)
		}
	}
	if env.commands.Load() != 1 {
		t.Fatalf("expected exactly one authorised command, got %d", env.commands.Load())
	}
	if admitted.Load() != 1 {
		t.Fatalf("refresh registered %d connections, expected one", admitted.Load())
	}
}

func TestValidatedTokenRetainsPermissionsAndActivityUserAfterRefresh(t *testing.T) {
	h, _ := setupHandler(t)
	_, authorising := signToken(t, serverUUID, "authorising-user", PermissionConnect, PermissionSendCommand)
	_, other := signToken(t, serverUUID, "other-user", PermissionConnect)
	h.setJwt(authorising)
	validated, err := h.validJwt()
	if err != nil {
		t.Fatal(err)
	}
	h.setJwt(other)
	if !validated.HasPermission(PermissionSendCommand) || h.GetJwt().HasPermission(PermissionSendCommand) {
		t.Fatal("refresh did not preserve the authorising token's permission snapshot")
	}
	activity := h.activity(validated).Event(server.ActivityConsoleCommand, nil)
	if activity.User.String != authorising.UserUUID {
		t.Fatalf("expected activity user %q, got %q", authorising.UserUUID, activity.User.String)
	}
	if activity.Server != serverUUID || activity.IP != "127.0.0.1" {
		t.Fatalf("activity lost request metadata: %+v", activity)
	}
}

func TestConcurrentAuthenticationRegistersOnlyOnce(t *testing.T) {
	h, _ := setupHandler(t)
	token, _ := signToken(t, serverUUID, "user", PermissionConnect)
	var admitted atomic.Int64
	h.OnAuthenticated(func() error { admitted.Add(1); return nil })
	const attempts = 32
	start := make(chan struct{})
	errs := make(chan error, attempts)
	var wg sync.WaitGroup
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- h.HandleInbound(h.server.Context(), Message{Event: AuthenticationEvent, Args: []string{token}})
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if admitted.Load() != 1 {
		t.Fatalf("concurrent authentication registered %d connections, expected one", admitted.Load())
	}
}

func TestAuthenticationAdmissionFailureDoesNotAcceptToken(t *testing.T) {
	h, _ := setupHandler(t)
	token, _ := signToken(t, serverUUID, "user", PermissionConnect)
	full := errors.New("connection limit reached")
	h.OnAuthenticated(func() error { return full })
	if err := h.HandleInbound(h.server.Context(), Message{Event: AuthenticationEvent, Args: []string{token}}); !errors.Is(err, full) {
		t.Fatalf("expected admission failure, got %v", err)
	}
	if h.GetJwt() != nil || h.User() != "" {
		t.Fatal("failed admission left the socket authenticated")
	}
}

func TestConcurrentCrossServerAuthenticationCannotAuthoriseCommands(t *testing.T) {
	h, env := setupHandler(t)
	_, current := signToken(t, serverUUID, "user", PermissionConnect)
	other, _ := signToken(t, otherServerUUID, "other-user", PermissionConnect, PermissionSendCommand)
	h.setJwt(current)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, message := range []Message{
		{Event: AuthenticationEvent, Args: []string{other}},
		{Event: SendCommandEvent, Args: []string{"say hello"}},
	} {
		wg.Add(1)
		go func(message Message) {
			defer wg.Done()
			<-start
			for i := 0; i < 2000; i++ {
				err := h.HandleInbound(h.server.Context(), message)
				if message.Event == AuthenticationEvent && !errors.Is(err, ErrJwtUuidMismatch) {
					t.Errorf("expected server UUID mismatch, got %v", err)
					return
				}
				if message.Event == SendCommandEvent && err != nil {
					t.Errorf("command should have been refused: %v", err)
					return
				}
			}
		}(message)
	}
	close(start)
	wg.Wait()
	if env.commands.Load() != 0 {
		t.Fatalf("cross-server token authorised %d commands", env.commands.Load())
	}
	if h.GetJwt() != current {
		t.Fatal("cross-server authentication replaced the valid token")
	}
}

type heldWriteConn struct {
	net.Conn
	blocked   atomic.Bool
	deadline  atomic.Int64
	started   chan struct{}
	release   chan struct{}
	closeOnce sync.Once
}

func (c *heldWriteConn) Write(b []byte) (int, error) {
	if c.blocked.Load() {
		c.started <- struct{}{}
		<-c.release
		return 0, net.ErrClosed
	}
	return c.Conn.Write(b)
}

func (c *heldWriteConn) SetWriteDeadline(deadline time.Time) error {
	c.deadline.Store(deadline.UnixNano())
	return c.Conn.SetWriteDeadline(deadline)
}

func (c *heldWriteConn) Close() error {
	c.closeOnce.Do(func() { close(c.release) })
	return c.Conn.Close()
}

type heldWriteListener struct {
	net.Listener
	accepted chan *heldWriteConn
}

func (l *heldWriteListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	held := &heldWriteConn{Conn: conn, started: make(chan struct{}, 1), release: make(chan struct{})}
	l.accepted <- held
	return held, nil
}

func TestBlockedWriteSetsDeadlineWithoutBlockingAuthentication(t *testing.T) {
	for _, tc := range []struct {
		name string
		send func(*Handler) error
	}{
		{"json", func(h *Handler) error { return h.unsafeSendJson(Message{Event: AuthenticationSuccessEvent}) }},
		{"throttled", func(h *Handler) error { return h.SendThrottled("commands") }},
		{"close", func(h *Handler) error { return h.SendClose(websocket.CloseNormalClosure, "closing") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conns := make(chan *websocket.Conn, 1)
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				conns <- conn
			}))
			listener := &heldWriteListener{Listener: srv.Listener, accepted: make(chan *heldWriteConn, 1)}
			srv.Listener = listener
			srv.Start()
			t.Cleanup(srv.Close)
			client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			conn := <-conns
			t.Cleanup(func() { _ = conn.Close() })
			held := <-listener.accepted
			held.blocked.Store(true)
			h := &Handler{Connection: conn}
			h.setJwt(&tokens.WebsocketPayload{UserUUID: "initial-user"})
			startedAt := time.Now()
			written := make(chan error, 1)
			go func() { written <- tc.send(h) }()
			select {
			case <-held.started:
			case <-time.After(5 * time.Second):
				t.Fatal("write did not reach the socket")
			}
			deadline := time.Unix(0, held.deadline.Load())
			if deadline.Before(startedAt) || deadline.After(startedAt.Add(11*time.Second)) {
				t.Fatalf("expected a bounded write deadline, got %v", deadline)
			}
			updated := make(chan string, 1)
			go func() {
				h.setJwt(&tokens.WebsocketPayload{UserUUID: "refreshed-user"})
				updated <- h.User()
			}()
			select {
			case user := <-updated:
				if user != "refreshed-user" {
					t.Fatalf("expected refreshed identity, got %q", user)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("blocked socket write held the authentication lock")
			}
			// A router notice must share the same writer as a pending event or
			// close frame. Any overlap would panic inside Gorilla.
			concurrent := make(chan interface{}, 1)
			go func() {
				defer func() { concurrent <- recover() }()
				_ = h.SendThrottled("concurrent")
			}()
			select {
			case panicValue := <-concurrent:
				t.Fatalf("second write overlapped the blocked writer (panic: %v)", panicValue)
			case <-time.After(50 * time.Millisecond):
			}
			_ = conn.Close()
			select {
			case <-written:
			case <-time.After(5 * time.Second):
				t.Fatal("socket write did not stop after closing the connection")
			}
			select {
			case panicValue := <-concurrent:
				if panicValue != nil {
					t.Fatalf("concurrent socket write panicked: %v", panicValue)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("waiting writer did not stop after closing the connection")
			}
		})
	}
}
