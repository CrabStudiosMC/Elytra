package router

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/server/backup"
)

type rusticDownloadPreparerStub struct {
	events     *[]string
	prepareErr error
	closeErr   error
}

func (s *rusticDownloadPreparerStub) PrepareDownload(context.Context) (*backup.PreparedRusticDownload, error) {
	*s.events = append(*s.events, "prepare")
	if s.prepareErr != nil {
		return nil, s.prepareErr
	}
	return &backup.PreparedRusticDownload{}, nil
}

func (s *rusticDownloadPreparerStub) Close() error {
	*s.events = append(*s.events, "repository-close")
	return s.closeErr
}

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

func TestBackupDownloadBusyResponsesDistinguishRepositoryFromNodeCapacity(t *testing.T) {
	gin.SetMode(gin.TestMode)
	tests := []struct {
		name    string
		handler func(*gin.Context, time.Duration)
		want    string
	}{
		{name: "repository", handler: abortBackupRepositoryBusy, want: "repository is busy with another operation"},
		{name: "node capacity", handler: abortBackupDownloadAdmission, want: "download capacity is currently busy"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			engine := gin.New()
			engine.GET("/download", func(c *gin.Context) { tc.handler(c, 30*time.Second) })
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/download", nil))
			if recorder.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want %d", recorder.Code, http.StatusServiceUnavailable)
			}
			if retryAfter := recorder.Header().Get("Retry-After"); retryAfter != "30" {
				t.Fatalf("Retry-After = %q, want 30", retryAfter)
			}
			if !strings.Contains(recorder.Body.String(), tc.want) {
				t.Fatalf("response %q does not contain %q", recorder.Body.String(), tc.want)
			}
		})
	}
}

func TestPrepareRusticBackupDownloadReleasesRepositoryBeforeDelivery(t *testing.T) {
	events := []string{}
	source := &rusticDownloadPreparerStub{events: &events}
	prepared, err := prepareRusticBackupDownload(context.Background(), source, func() {
		events = append(events, "lease-release")
	})
	if err != nil {
		t.Fatalf("prepare failed: %v", err)
	}
	defer prepared.Close()

	want := []string{"prepare", "repository-close", "lease-release"}
	if strings.Join(events, ",") != strings.Join(want, ",") {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestPrepareRusticBackupDownloadDoesNotReleaseBeforeStagingSucceeds(t *testing.T) {
	events := []string{}
	prepareErr := errors.New("restore failed")
	source := &rusticDownloadPreparerStub{events: &events, prepareErr: prepareErr}
	prepared, err := prepareRusticBackupDownload(context.Background(), source, func() {
		events = append(events, "lease-release")
	})
	if !errors.Is(err, prepareErr) {
		t.Fatalf("error = %v, want %v", err, prepareErr)
	}
	if prepared != nil {
		t.Fatal("failed preparation returned a staged download")
	}
	if got := strings.Join(events, ","); got != "prepare" {
		t.Fatalf("events = %v, want preparation only", events)
	}
}

func TestPrepareRusticBackupDownloadReleasesLeaseWhenRepositoryCloseFails(t *testing.T) {
	events := []string{}
	closeErr := errors.New("repository cleanup failed")
	source := &rusticDownloadPreparerStub{events: &events, closeErr: closeErr}
	prepared, err := prepareRusticBackupDownload(context.Background(), source, func() {
		events = append(events, "lease-release")
	})
	if !errors.Is(err, closeErr) {
		t.Fatalf("error = %v, want %v", err, closeErr)
	}
	if prepared != nil {
		t.Fatal("repository close failure returned a staged download")
	}
	want := []string{"prepare", "repository-close", "lease-release"}
	if strings.Join(events, ",") != strings.Join(want, ",") {
		t.Fatalf("events = %v, want %v", events, want)
	}
}
