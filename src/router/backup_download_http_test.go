package router

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/pyrohost/elytra/src/router/middleware"
)

func TestBackupDownloadPreStreamFailureIsJSONNotAttachment(t *testing.T) {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.Use(middleware.CaptureErrors())
	engine.GET("/download", func(c *gin.Context) {
		c.Header("Content-Disposition", `attachment; filename="backup.tar.gz"`)
		c.Header("Content-Type", "application/gzip")
		c.Header("X-Accel-Buffering", "no")
		clearBackupDownloadHeaders(c)
		middleware.CaptureAndAbort(c, errors.New("rustic failed before stdout"))
	})

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/download", nil)
	engine.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", recorder.Code)
	}
	if disposition := recorder.Header().Get("Content-Disposition"); disposition != "" {
		t.Fatalf("pre-stream error retained attachment header %q", disposition)
	}
	if contentType := recorder.Header().Get("Content-Type"); !strings.HasPrefix(contentType, "application/json") {
		t.Fatalf("content type = %q, want application/json", contentType)
	}
	if !strings.Contains(recorder.Body.String(), `"error"`) {
		t.Fatalf("response is not an error object: %s", recorder.Body.String())
	}
}
