package router

import (
	"context"
	"encoding/json"

	"net/http"
	"runtime/debug"
	"time"

	"emperror.dev/errors"

	"github.com/gin-gonic/gin"
	ws "github.com/gorilla/websocket"

	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/router/websocket"

	"github.com/pyrohost/elytra/src/server"
	"golang.org/x/time/rate"
)

// Leave room for normal bursts while bounding work retained by a slow client.
const maxWebsocketHandlers = 16

var expectedCloseCodes = []int{
	ws.CloseGoingAway,
	ws.CloseAbnormalClosure,
	ws.CloseNormalClosure,
	ws.CloseNoStatusReceived,
	ws.CloseServiceRestart,
}

var (
	// Only authenticated connections consume the server's shared allowance.
	maxWebsocketConnections        = 30
	websocketAuthenticationTimeout = 30 * time.Second
	errTooManyWebsockets           = errors.New("too many open websocket connections")
)

// getServerWebsocket captures the authenticated connection limit and auth timeout.
func getServerWebsocket(maxConnections int, authTimeout time.Duration) gin.HandlerFunc {
	return func(c *gin.Context) {
		handleServerWebsocket(c, maxConnections, authTimeout)
	}
}

// handleServerWebsocket upgrades a connection and passes events along it.
func handleServerWebsocket(c *gin.Context, maxConnections int, authTimeout time.Duration) {
	manager := middleware.ExtractManager(c)
	s, _ := manager.Get(c.Param("server"))

	// Limit the total number of authenticated websockets that can be open for
	// a server instance. This applies across all users connected to the server, and
	// is not applied on a per-user basis.
	//
	// todo: it would be great to make this per-user instead, but we need to modify
	//  how we even request this endpoint in order for that to be possible. Some type
	//  of signed identifier in the URL that is verified on this end and set by the
	//  panel using a shared secret is likely the easiest option. The benefit of that
	//  is that we can both scope things to the user before authentication, and also
	//  verify that the JWT provided by the panel is assigned to the same user.
	if s.Websockets().Len() >= maxConnections {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
			"error": "Too many open websocket connections.",
		})

		return
	}

	c.Header("Content-Security-Policy", "default-src 'self'")
	c.Header("X-Frame-Options", "DENY")

	// Create a context that can be canceled when the user disconnects from this
	// socket that will also cancel listeners running in separate threads. If the
	// connection itself is terminated listeners using this context will also be
	// closed.
	ctx, cancel := context.WithCancel(c.Request.Context())
	defer cancel()

	handler, err := websocket.GetHandler(s, c.Writer, c.Request, c)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	// Unauthenticated sockets cannot consume a slot indefinitely. The cancellation
	// goroutine closes the socket even when a client is blocking a response write.
	authTimer := time.AfterFunc(authTimeout, cancel)
	defer authTimer.Stop()
	handler.OnAuthenticated(func() error {
		if ctx.Err() != nil || !authTimer.Stop() {
			return context.Canceled
		}
		if !s.Websockets().TryPush(handler.Uuid(), &cancel, handler.User, maxConnections) {
			cancel()
			return errTooManyWebsockets
		}
		return nil
	})
	handler.Logger().Debug("opening connection to server websocket")
	defer s.Websockets().Remove(handler.Uuid())

	go func() {
		select {
		// When the main context is canceled (through disconnect, server deletion, or server
		// suspension) close the connection itself.
		case <-ctx.Done():
			handler.Logger().Debug("closing connection to server websocket")
			if err := handler.Connection.Close(); err != nil {
				handler.Logger().WithError(err).Error("failed to close websocket connection")
			}
			break
		}
	}()

	go func() {
		select {
		case <-ctx.Done():
			return
		// If the server is deleted we need to send a close message to the connected client
		// so that they disconnect since there will be no more events sent along. Listen for
		// the request context being closed to break this loop, otherwise this routine will
		// be left hanging in the background.
		case <-s.Context().Done():
			cancel()
			break
		}
	}()

	// Due to how websockets are handled we need to connect to the socket
	// and _then_ abort it if the server is suspended. You cannot capture
	// the HTTP response in the websocket client, thus we connect and then
	// immediately close with failure.
	if s.IsSuspended() {
		_ = handler.SendClose(4409, "server is suspended")

		return
	}

	// Bound JSON parsing to a burst of ten messages and five messages per second
	// thereafter, independently of the limit on concurrent actions.
	var throttled bool
	rl := rate.NewLimiter(rate.Every(time.Millisecond*200), 10)

	// Authentication runs in the reader so refresh is not queued behind slow
	// commands or power actions. Other actions have bounded concurrency, allowing
	// terminate to interrupt a pending graceful stop.
	slots := make(chan struct{}, maxWebsocketHandlers)
	handleMessage := func(msg websocket.Message) {
		// Retain explicit recovery for environment calls, logging the stack and
		// closing this connection if its inbound handler panics.
		defer func() {
			if r := recover(); r != nil {
				handler.Logger().WithField("panic", r).WithField("event", msg.Event).
					Errorf("recovered from panic in websocket inbound handler:\n%s", debug.Stack())
				cancel()
			}
		}()

		if err := handler.HandleInbound(ctx, msg); err != nil {
			if errors.Is(err, server.ErrSuspended) {
				cancel()
			} else {
				_ = handler.SendErrorJson(msg, err)
			}
		}
	}

	for {
		t, p, err := handler.Connection.ReadMessage()
		if err != nil {
			if ws.IsUnexpectedCloseError(err, expectedCloseCodes...) {
				handler.Logger().WithField("error", err).Warn("error handling websocket message for server")
			}
			break
		}

		if !rl.Allow() {
			if !throttled {
				throttled = true
				_ = handler.SendThrottled("global")
			}
			continue
		}

		throttled = false

		// If the message isn't a format we expect, drop it. Oversized frames are
		// already rejected at the frame layer by Conn.SetReadLimit(MaxMessageSize)
		// in the upgrader (which closes the connection before buffering the whole
		// frame), so this length check on the received frame is defense in depth.
		if t != ws.TextMessage || len(p) > websocket.MaxMessageSize {
			continue
		}

		// Discard and JSON parse errors into the void and don't continue processing this
		// specific socket request. If we did a break here the client would get disconnected
		// from the socket, which is NOT what we want to do.
		var j websocket.Message
		if err := json.Unmarshal(p, &j); err != nil {
			continue
		}

		if j.Event == websocket.AuthenticationEvent {
			handleMessage(j)
		} else {
			select {
			case <-ctx.Done():
				return
			case slots <- struct{}{}:
				go func(msg websocket.Message) {
					defer func() { <-slots }()
					handleMessage(msg)
				}(j)
			default:
				if err := handler.SendThrottled("inbound"); err != nil {
					return
				}
			}
		}
		if ctx.Err() != nil {
			return
		}
	}
}
