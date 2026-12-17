package websocket

import (
	"crypto/rand"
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
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server"
)

var errCommandSent = errors.New("command sent")

type commandEnvironment struct {
	environment.ProcessEnvironment
	commands atomic.Int64
}

func (e *commandEnvironment) State() string { return environment.ProcessRunningState }

func (e *commandEnvironment) SendCommand(string) error {
	e.commands.Add(1)
	return errCommandSent // Stop before the activity database write.
}

func setupHandler(t *testing.T) (*Handler, *commandEnvironment) {
	t.Helper()
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = rand.Text()
	config.Set(cfg)
	s, err := server.New(nil)
	require.NoError(t, err)
	t.Cleanup(s.CtxCancel)
	settings, err := json.Marshal(map[string]string{"uuid": uuid.NewString()})
	require.NoError(t, err)
	require.NoError(t, s.SyncWithConfiguration(remote.ServerConfigurationResponse{
		Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{},
	}))
	env := &commandEnvironment{}
	s.Environment = env
	return &Handler{Connection: socket(t), server: s, ra: s.NewRequestActivity("", "127.0.0.1")}, env
}

func authenticate(t *testing.T, serverID, user string, permissions ...string) Message {
	t.Helper()
	// JWT timestamps have second precision and must postdate daemon startup.
	now := time.Now().Add(2 * time.Second)
	payload := tokens.WebsocketPayload{
		Payload:    jwt.Payload{IssuedAt: jwt.NumericDate(now), ExpirationTime: jwt.NumericDate(now.Add(10 * time.Minute))},
		Scoped:     tokens.Scoped{Scope: string(tokens.Websocket)},
		ServerUUID: serverID, UserUUID: user,
		Permissions: append([]string{PermissionConnect}, permissions...),
	}
	signed, err := jwt.Sign(&payload, config.GetJwtAlgorithm())
	require.NoError(t, err)
	return Message{Event: AuthenticationEvent, Args: []string{string(signed)}}
}

func TestRefreshPermissionsAndActivity(t *testing.T) {
	h, env := setupHandler(t)
	serverID, first, second := h.server.ID(), uuid.NewString(), uuid.NewString()
	var admitted atomic.Int64
	h.OnAuthenticated(func() error { admitted.Add(1); return nil })
	send := func(m Message) error { return h.HandleInbound(h.server.Context(), m) }
	initial := authenticate(t, serverID, first)
	command := Message{Event: SendCommandEvent, Args: []string{rand.Text()}}

	require.NoError(t, send(initial))
	require.Equal(t, first, h.User())
	require.NoError(t, send(command))
	require.NoError(t, send(authenticate(t, serverID, second, PermissionSendCommand)))
	require.Equal(t, second, h.User())
	require.ErrorIs(t, send(command), errCommandSent)
	validated, err := h.validJwt()
	require.NoError(t, err)
	require.NoError(t, send(initial))
	require.Equal(t, first, h.User())
	require.NoError(t, send(command))
	require.EqualValues(t, 1, admitted.Load())
	require.EqualValues(t, 1, env.commands.Load())

	// Refresh must not reattribute an action already authorised by the old token.
	require.True(t, validated.HasPermission(PermissionSendCommand))
	require.False(t, h.GetJwt().HasPermission(PermissionSendCommand))
	activity := h.activity(validated).Event(server.ActivityConsoleCommand, nil)
	require.Equal(t, second, activity.User.String)
	require.Equal(t, serverID, activity.Server)
	require.Equal(t, "127.0.0.1", activity.IP)
}

func TestConcurrentAuthenticationRegistersOnlyOnce(t *testing.T) {
	h, _ := setupHandler(t)
	msg := authenticate(t, h.server.ID(), uuid.NewString())
	full := errors.New("connection limit reached")
	h.OnAuthenticated(func() error { return full })
	require.ErrorIs(t, h.HandleInbound(h.server.Context(), msg), full)
	require.Nil(t, h.GetJwt())
	require.Empty(t, h.User())

	var admitted atomic.Int64
	h.OnAuthenticated(func() error { admitted.Add(1); return nil })
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			<-start
			if err := h.HandleInbound(h.server.Context(), msg); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	require.EqualValues(t, 1, admitted.Load())
}

func TestCrossServerTokenCannotAuthoriseCommands(t *testing.T) {
	h, env := setupHandler(t)
	var admitted atomic.Int64
	h.OnAuthenticated(func() error { admitted.Add(1); return nil })
	other := authenticate(t, uuid.NewString(), uuid.NewString(), PermissionSendCommand)
	send := func(m Message) error { return h.HandleInbound(h.server.Context(), m) }
	cmd := Message{Event: SendCommandEvent, Args: []string{rand.Text()}}
	require.ErrorIs(t, send(other), ErrJwtUuidMismatch)
	require.Nil(t, h.GetJwt())
	require.Zero(t, admitted.Load())
	require.NoError(t, send(cmd))
	require.NoError(t, send(authenticate(t, h.server.ID(), uuid.NewString())))
	current := h.GetJwt()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, tc := range []struct {
		msg  Message
		want error
	}{{other, ErrJwtUuidMismatch}, {cmd, nil}} {
		wg.Go(func() {
			<-start
			for range 2000 {
				if err := send(tc.msg); !errors.Is(err, tc.want) {
					t.Errorf("%s returned %v, want %v", tc.msg.Event, err, tc.want)
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()
	require.EqualValues(t, 1, admitted.Load())
	require.Zero(t, env.commands.Load())
	require.Same(t, current, h.GetJwt())
}

type heldWriteConn struct {
	net.Conn
	blocked          atomic.Bool
	deadline         atomic.Int64
	started, release chan struct{}
	closeOnce        sync.Once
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

type heldWriteListener struct{ net.Listener }

func (l heldWriteListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &heldWriteConn{Conn: conn, started: make(chan struct{}, 1), release: make(chan struct{})}, nil
}

func socket(t *testing.T) *websocket.Conn {
	t.Helper()
	conns := make(chan *websocket.Conn, 1)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		conns <- conn
	}))
	srv.Listener = heldWriteListener{srv.Listener}
	srv.Start()
	t.Cleanup(srv.Close)
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	require.NoError(t, err)
	conn := <-conns
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			if _, _, err := client.ReadMessage(); err != nil {
				return
			}
		}
	})
	t.Cleanup(func() { _ = conn.Close(); _ = client.Close(); wg.Wait() })
	return conn
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for socket operation")
	}
	var zero T
	return zero
}

func TestBlockedWriteSetsDeadlineWithoutBlockingAuthentication(t *testing.T) {
	for name, send := range map[string]func(*Handler) error{
		"json":      func(h *Handler) error { return h.unsafeSendJson(Message{Event: AuthenticationSuccessEvent}) },
		"throttled": func(h *Handler) error { return h.SendThrottled("commands") },
		"close":     func(h *Handler) error { return h.SendClose(websocket.CloseNormalClosure, "closing") },
	} {
		t.Run(name, func(t *testing.T) {
			h := &Handler{Connection: socket(t)}
			held := h.Connection.NetConn().(*heldWriteConn)
			held.blocked.Store(true)
			h.setJwt(&tokens.WebsocketPayload{UserUUID: uuid.NewString()})
			start := time.Now()
			written := make(chan error, 1)
			go func() { written <- send(h) }()
			receive(t, held.started)
			deadline := time.Unix(0, held.deadline.Load())
			require.WithinRange(t, deadline, start, start.Add(11*time.Second))

			user := uuid.NewString()
			updated := make(chan string, 1)
			go func() {
				h.setJwt(&tokens.WebsocketPayload{UserUUID: user})
				updated <- h.User()
			}()
			require.Equal(t, user, receive(t, updated))

			// Gorilla only permits one writer, including while sending a close frame.
			concurrent := make(chan any, 1)
			go func() {
				defer func() { concurrent <- recover() }()
				_ = h.SendThrottled("concurrent")
			}()
			select {
			case v := <-concurrent:
				t.Fatalf("overlapping socket write, panic %v", v)
			case <-time.After(50 * time.Millisecond):
			}
			_ = h.Connection.Close()
			receive(t, written)
			require.Nil(t, receive(t, concurrent))
		})
	}
}
