package router

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/server"
)

func timeoutConnection(t *testing.T) (net.Conn, *atomic.Int64) {
	t.Helper()
	prh, pit, pur := ReadHeaderTimeout, IdleTimeout, unauthenticatedTimeout
	ReadHeaderTimeout, IdleTimeout, unauthenticatedTimeout = time.Millisecond*300, time.Millisecond*300, time.Millisecond*500
	t.Cleanup(func() {
		ReadHeaderTimeout, IdleTimeout, unauthenticatedTimeout = prh, pit, pur
	})

	config.Set(newRouterConfig(t))
	manager := server.NewEmptyManager(configurationTestRemoteClient{credentials: make(chan [2]string, 1)})
	srv := httptest.NewUnstartedServer(nil)
	srv.Config = NewServer("", Configure(manager, nil, nil), nil)
	var closed atomic.Int64
	srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateClosed {
			closed.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn, &closed
}

func TestSlowUnauthenticatedRequestsTimeOut(t *testing.T) {
	for name, head := range map[string]string{
		"redirect":     "POST /upload/file/ HTTP/1.1\r\nHost: wings\r\nContent-Length: 1000\r\n\r\n",
		"chunked":      "POST /api/servers/ HTTP/1.1\r\nHost: wings\r\nTransfer-Encoding: chunked\r\n\r\n",
		"options":      "OPTIONS * HTTP/1.1\r\nHost: wings\r\nContent-Length: 1000\r\n\r\n",
		"headers":      "GET /api/system HTTP/1.1\r\nHost: wings\r\nX-Slow: ",
		"unauthorised": "POST /api/update HTTP/1.1\r\nHost: wings\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			conn, _ := timeoutConnection(t)
			_, err := io.WriteString(conn, head)
			require.NoError(t, err)
			body := strings.Repeat("a", 1000)
			if name == "chunked" {
				body = strings.Repeat("1\r\na\r\n", 200)
			}
			go trickle(conn, body, 50*time.Millisecond)
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
			_, err = io.Copy(io.Discard, conn)
			require.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the server must close the connection")
		})
	}
}

func TestSlowResponseReadsAreTimedOut(t *testing.T) {
	conn, closed := timeoutConnection(t)
	_ = conn.(*net.TCPConn).SetReadBuffer(4096)

	// Enough responses to fill the socket buffers, which are never read.
	go func() {
		req := []byte("GET /api/system HTTP/1.1\r\nHost: wings\r\n\r\n")
		for i := 0; i < 40000; i++ {
			if _, err := conn.Write(req); err != nil {
				return
			}
		}
	}()

	require.Eventually(t, func() bool { return closed.Load() != 0 }, 5*time.Second, 50*time.Millisecond)
}

// trickle writes the data to the connection one byte at a time.
func trickle(conn net.Conn, data string, interval time.Duration) {
	for i := 0; i < len(data); i++ {
		if _, err := conn.Write([]byte{data[i]}); err != nil {
			return
		}
		time.Sleep(interval)
	}
}

func TestSlowAuthenticatedRequestBodyIsAllowed(t *testing.T) {
	conn, _ := timeoutConnection(t)
	body := `{"token_id":"test-id","token":"test-token"}`
	_, err := fmt.Fprintf(conn, "POST /api/update HTTP/1.1\r\nHost: wings\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n", config.Get().Token.Token, len(body))
	require.NoError(t, err)
	start := time.Now()
	trickle(conn, body, 30*time.Millisecond)
	require.GreaterOrEqual(t, time.Since(start), unauthenticatedTimeout*2)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	defer res.Body.Close()
	require.Equal(t, http.StatusOK, res.StatusCode)
}

func partialAbortEngine(onCleanup func()) *gin.Engine {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.Use(transportAwareRecovery())
	engine.GET("/partial", func(c *gin.Context) {
		defer onCleanup()
		_, _ = c.Writer.Write([]byte(strings.Repeat("x", 16*1024)))
		c.Writer.Flush()
		panic(http.ErrAbortHandler)
	})
	engine.GET("/panic", func(*gin.Context) { panic("ordinary panic") })
	engine.GET("/ok", func(c *gin.Context) { c.String(http.StatusOK, "ok") })
	return engine
}

func TestTransportAwareRecoveryAbortsPartialResponse(t *testing.T) {
	for _, major := range []int{1, 2} {
		t.Run(fmt.Sprintf("HTTP%d", major), func(t *testing.T) {
			var cleaned atomic.Bool
			srv := httptest.NewUnstartedServer(partialAbortEngine(func() { cleaned.Store(true) }))
			if major == 2 {
				srv.EnableHTTP2 = true
				srv.StartTLS()
			} else {
				srv.Start()
			}
			defer srv.Close()
			res, err := srv.Client().Get(srv.URL + "/partial")
			if err == nil {
				defer res.Body.Close()
				require.Equal(t, major, res.ProtoMajor)
				_, err = io.ReadAll(res.Body)
			}
			require.Error(t, err)
			require.True(t, cleaned.Load())
		})
	}
}

func TestTransportAwareRecoveryReturns500AndKeepsServerUsable(t *testing.T) {
	healthy := httptest.NewServer(partialAbortEngine(func() {}))
	defer healthy.Close()

	response, err := healthy.Client().Get(healthy.URL + "/panic")
	require.NoError(t, err)
	response.Body.Close()
	if response.StatusCode != http.StatusInternalServerError {
		t.Fatalf("panic status = %d", response.StatusCode)
	}

	response, err = healthy.Client().Get(healthy.URL + "/ok")
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || string(body) != "ok" {
		t.Fatalf("server did not recover after panic: body=%q err=%v", body, err)
	}
}
