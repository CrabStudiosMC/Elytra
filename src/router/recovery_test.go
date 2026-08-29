package router

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
)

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

func TestTransportAwareRecoveryAbortsPartialHTTP1Response(t *testing.T) {
	var cleaned atomic.Bool
	server := httptest.NewServer(partialAbortEngine(func() { cleaned.Store(true) }))
	defer server.Close()

	response, err := server.Client().Get(server.URL + "/partial")
	if err == nil {
		defer response.Body.Close()
		_, err = io.ReadAll(response.Body)
	}
	if err == nil {
		t.Fatal("partial HTTP/1 response ended cleanly")
	}
	if !cleaned.Load() {
		t.Fatal("handler cleanup did not run before transport abort")
	}
}

func TestTransportAwareRecoveryResetsPartialHTTP2Stream(t *testing.T) {
	server := httptest.NewUnstartedServer(partialAbortEngine(func() {}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	response, err := server.Client().Get(server.URL + "/partial")
	if err == nil {
		defer response.Body.Close()
		if response.ProtoMajor != 2 {
			t.Fatalf("protocol = %s, want HTTP/2", response.Proto)
		}
		_, err = io.ReadAll(response.Body)
	}
	if err == nil {
		t.Fatal("partial HTTP/2 response ended cleanly")
	}
}

func TestTransportAwareRecoveryReturns500AndKeepsServerUsable(t *testing.T) {
	server := httptest.NewServer(partialAbortEngine(func() {}))
	defer server.Close()

	response, err := server.Client().Get(server.URL + "/panic")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusInternalServerError {
		t.Fatalf("panic status = %d", response.StatusCode)
	}

	response, err = server.Client().Get(server.URL + "/ok")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || string(body) != "ok" {
		t.Fatalf("server did not recover after panic: body=%q err=%v", body, err)
	}
}
