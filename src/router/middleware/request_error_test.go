package middleware

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/apex/log"
	"github.com/gin-gonic/gin"
)

func TestRedactedRequestURLDoesNotLogSignedToken(t *testing.T) {
	request := httptest.NewRequest("GET", "/download/backup?token=secret.jwt.value&other=visible", nil)

	got := RedactedRequestURL(request)
	if strings.Contains(got, "secret.jwt.value") {
		t.Fatalf("redacted URL still contains signed token: %q", got)
	}
	if !strings.Contains(got, "token=%2A%2A%2A") {
		t.Fatalf("redacted URL does not contain the replacement marker: %q", got)
	}
	if !strings.Contains(got, "other=visible") {
		t.Fatalf("redacted URL unexpectedly removed non-sensitive query data: %q", got)
	}
}

func TestRedactedRequestURLHandlesMissingRequest(t *testing.T) {
	if got := RedactedRequestURL(nil); got != "" {
		t.Fatalf("redacted nil request URL = %q, want empty", got)
	}
}

func TestRedactedRequestURLOmitsMalformedQuery(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "/download/backup", nil)
	request.URL.RawQuery = "invalid=%zz&other=visible"

	if got := RedactedRequestURL(request); got != "/download/backup" {
		t.Fatalf("redacted URL = %q, want path only", got)
	}
}

func TestRequestErrorAbortUsesContextStatus(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want int
	}{
		{"deadline", context.DeadlineExceeded, http.StatusGatewayTimeout},
		{"cancelled", context.Canceled, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			c.Request = httptest.NewRequest(http.MethodGet, "/", nil)

			NewError(fmt.Errorf("request failed: %w", tc.err)).Abort(c, http.StatusInternalServerError)

			if recorder.Code != tc.want {
				t.Fatalf("response status = %d, want %d", recorder.Code, tc.want)
			}
		})
	}
}

type requestErrorLog struct {
	url any
}

func (h *requestErrorLog) HandleLog(entry *log.Entry) error {
	h.url = entry.Fields["url"]
	return nil
}

func TestRequestErrorAbortLogsPathWithoutQuery(t *testing.T) {
	previous := log.Log
	t.Cleanup(func() { log.Log = previous })
	handler := &requestErrorLog{}
	log.Log = &log.Logger{Level: log.ErrorLevel, Handler: handler}

	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodGet, "/download/backup?display=example", nil)
	NewError(fmt.Errorf("request failed")).Abort(c, http.StatusInternalServerError)

	if handler.url != "/download/backup" {
		t.Fatalf("logged URL = %v, want path only", handler.url)
	}
}
