package middleware

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/apex/log"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
)

func TestPrivateNetworkPreflightGrantUsesResponseHeader(t *testing.T) {
	origin := "https://" + rand.Text() + ".invalid"
	config.Set(&config.Configuration{AuthenticationToken: rand.Text(), PanelLocation: origin, AllowCORSPrivateNetwork: true})
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodOptions, "/", nil)
	c.Request.Header.Set("Origin", origin)
	c.Request.Header.Set("Access-Control-Request-Private-Network", "true")
	SetAccessControlHeaders()(c)
	require.Equal(t, "true", rec.Header().Get("Access-Control-Allow-Private-Network"))
}

func TestRedactedRequestURL(t *testing.T) {
	require.Empty(t, RedactedRequestURL(nil))
	req := httptest.NewRequest(http.MethodGet, "/download/backup", nil)
	other := rand.Text()
	req.URL.RawQuery = "token=" + rand.Text() + "&other=" + other
	require.Equal(t, "/download/backup?other="+other+"&token=%2A%2A%2A", RedactedRequestURL(req))
	req.URL.RawQuery = "invalid=%zz&other=" + other
	require.Equal(t, "/download/backup", RedactedRequestURL(req))
}

func TestRequestErrorAbort(t *testing.T) {
	previous := log.Log
	t.Cleanup(func() { log.Log = previous })
	var loggedURL any
	log.Log = &log.Logger{Level: log.ErrorLevel, Handler: log.HandlerFunc(func(e *log.Entry) error {
		loggedURL = e.Fields["url"]
		return nil
	})}
	for cause, want := range map[error]int{
		context.DeadlineExceeded: http.StatusGatewayTimeout,
		context.Canceled:         http.StatusBadRequest,
		io.EOF:                   http.StatusInternalServerError,
	} {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodGet, "/download/backup?display="+rand.Text(), nil)
		NewError(fmt.Errorf("request failed: %w", cause)).Abort(c, http.StatusInternalServerError)
		require.Equal(t, want, rec.Code, "%v", cause)
		if want >= 500 {
			require.Equal(t, "/download/backup", loggedURL)
			loggedURL = nil
		}
	}
}
