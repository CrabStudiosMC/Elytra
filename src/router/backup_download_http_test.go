package router

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gbrlsnchs/jwt/v3"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server"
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

func TestExperimentalBackupDeliverySuccessSetsStreamingHeadersWithoutLength(t *testing.T) {
	payload := validGzipPayload(t, []byte("experimental stream"))
	source := &experimentalBackupStreamerStub{stream: func(_ context.Context, writer io.Writer) error {
		_, err := writer.Write(payload)
		return err
	}}
	engine := experimentalBackupDeliveryTestEngine(source)
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/download", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	if !bytes.Equal(recorder.Body.Bytes(), payload) {
		t.Fatal("successful response changed gzip bytes")
	}
	if got := recorder.Header().Get("Content-Type"); got != "application/gzip" {
		t.Fatalf("Content-Type = %q", got)
	}
	if got := recorder.Header().Get("Content-Disposition"); got != `attachment; filename="11111111-1111-4111-8111-111111111111.tar.gz"` {
		t.Fatalf("Content-Disposition = %q", got)
	}
	if got := recorder.Header().Get("Content-Length"); got != "" {
		t.Fatalf("experimental stream advertised unknowable Content-Length %q", got)
	}
	if got := recorder.Header().Get("Content-Encoding"); got != "" {
		t.Fatalf("experimental archive must not use HTTP Content-Encoding: %q", got)
	}
	if got := recorder.Header().Get("X-Accel-Buffering"); got != "no" {
		t.Fatalf("X-Accel-Buffering = %q, want no", got)
	}
	if got := recorder.Header().Get("Accept-Ranges"); got != "none" {
		t.Fatalf("Accept-Ranges = %q, want none", got)
	}
}

func TestExperimentalBackupDeliveryEarlyFailureReturnsJSON(t *testing.T) {
	sourceErr := errors.New("rustic failed during preflight")
	source := &experimentalBackupStreamerStub{stream: func(_ context.Context, writer io.Writer) error {
		_, err := writer.Write([]byte{0x1f, 0x8b, 0x08, 0x00})
		if err != nil {
			return err
		}
		return sourceErr
	}}
	engine := experimentalBackupDeliveryTestEngine(source)
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/download", nil))

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500: %s", recorder.Code, recorder.Body.String())
	}
	if got := recorder.Header().Get("Content-Disposition"); got != "" {
		t.Fatalf("early failure retained attachment header %q", got)
	}
	if got := recorder.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Fatalf("Content-Type = %q, want JSON", got)
	}
	if !strings.Contains(recorder.Body.String(), `"error"`) {
		t.Fatalf("early failure body is not JSON error: %s", recorder.Body.String())
	}
}

func TestExperimentalBackupDeliveryLateFailureAbortsTransport(t *testing.T) {
	sourceErr := errors.New("rustic failed after preflight")
	payload := bytes.Repeat([]byte{0xaa}, experimentalBackupDownloadPreflightBytes+1)
	payload[0], payload[1] = 0x1f, 0x8b
	source := &experimentalBackupStreamerStub{stream: func(_ context.Context, writer io.Writer) error {
		_, err := writer.Write(payload)
		if err != nil {
			return err
		}
		return sourceErr
	}}
	engine := experimentalBackupDeliveryTestEngine(source)
	recorder := httptest.NewRecorder()

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		engine.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/download", nil))
	}()
	if recovered != http.ErrAbortHandler {
		t.Fatalf("panic = %#v, want http.ErrAbortHandler", recovered)
	}
	if recorder.Body.Len() <= experimentalBackupDownloadPreflightBytes {
		t.Fatalf("late-failure fixture wrote %d bytes before abort", recorder.Body.Len())
	}
	if strings.Contains(recorder.Body.String(), `"error"`) {
		t.Fatal("late failure appended JSON to archive response")
	}
}

func experimentalBackupDeliveryTestEngine(source experimentalBackupStreamer) *gin.Engine {
	engine := gin.New()
	engine.Use(middleware.AttachRequestID(), middleware.CaptureErrors())
	engine.GET("/download", func(c *gin.Context) {
		deliverExperimentalBackupDownload(c, c.Request.Context(), newBackupDownloadPolicy(config.Backups{}), source, experimentalBackupDownloadMetadata{
			serverID:       "22222222-2222-4222-8222-222222222222",
			backupID:       "11111111-1111-4111-8111-111111111111",
			snapshotID:     strings.Repeat("a", 64),
			repositoryType: "s3",
		})
	})
	return engine
}

func validGzipPayload(t *testing.T, contents []byte) []byte {
	t.Helper()
	var payload bytes.Buffer
	writer := gzip.NewWriter(&payload)
	if _, err := writer.Write(contents); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return payload.Bytes()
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

func TestConfigureRegistersSeparateExperimentalBackupDownloadRoute(t *testing.T) {
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthenticationToken = "experimental-route-test"
	config.Set(cfg)
	engine := Configure(server.NewEmptyManager(nil), nil, nil)
	wanted := map[string]bool{
		"/download/backup":        false,
		"/download/backup/stream": false,
	}
	for _, route := range engine.Routes() {
		if route.Method == http.MethodGet {
			if _, ok := wanted[route.Path]; ok {
				wanted[route.Path] = true
			}
		}
	}
	for path, found := range wanted {
		if !found {
			t.Fatalf("Configure did not register GET %s", path)
		}
	}
}

func TestBackupDownloadRoutesRequireDistinctScopesWithoutBurningWrongRouteToken(t *testing.T) {
	engine, manager, secret := newBackupDownloadScopeTestRouter(t)
	serverID := manager.Keys()[0]

	tests := []struct {
		name         string
		scope        tokens.JwtScope
		wrongPath    string
		correctPath  string
		wrongQuery   string
		correctQuery string
	}{
		{
			name:         "stream token cannot select streaming on stable route",
			scope:        tokens.BackupDownloadStream,
			wrongPath:    "/download/backup",
			correctPath:  "/download/backup/stream",
			wrongQuery:   "mode=stream",
			correctQuery: "mode=staged",
		},
		{
			name:         "stable token cannot select staging on stream route",
			scope:        tokens.BackupDownload,
			wrongPath:    "/download/backup/stream",
			correctPath:  "/download/backup",
			wrongQuery:   "mode=staged",
			correctQuery: "mode=stream",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			signed := signBackupDownloadScopeTestToken(t, secret, serverID, tc.scope)
			wrong := performBackupDownloadScopeRequest(engine, tc.wrongPath, signed, tc.wrongQuery, "")
			if wrong.Code != http.StatusNotFound {
				t.Fatalf("wrong-route status = %d, want 404: %s", wrong.Code, wrong.Body.String())
			}

			// The wrong endpoint and unsigned mode query must not consume or
			// reinterpret the token. The correct endpoint reaches UUID validation.
			correct := performBackupDownloadScopeRequest(engine, tc.correctPath, signed, tc.correctQuery, "")
			if correct.Code != http.StatusInternalServerError {
				t.Fatalf("correct-route status = %d, want 500 validation sentinel: %s", correct.Code, correct.Body.String())
			}
			replay := performBackupDownloadScopeRequest(engine, tc.correctPath, signed, "", "")
			if replay.Code != http.StatusNotFound {
				t.Fatalf("replay status = %d, want 404: %s", replay.Code, replay.Body.String())
			}
		})
	}
}

func TestExperimentalBackupDownloadRejectsRangeWithoutBurningToken(t *testing.T) {
	engine, manager, secret := newBackupDownloadScopeTestRouter(t)
	signed := signBackupDownloadScopeTestToken(t, secret, manager.Keys()[0], tokens.BackupDownloadStream)

	ranged := performBackupDownloadScopeRequest(engine, "/download/backup/stream", signed, "", "bytes=0-1023")
	if ranged.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("range status = %d, want 416: %s", ranged.Code, ranged.Body.String())
	}
	if got := ranged.Header().Get("Accept-Ranges"); got != "none" {
		t.Fatalf("Accept-Ranges = %q, want none", got)
	}
	accepted := performBackupDownloadScopeRequest(engine, "/download/backup/stream", signed, "", "")
	if accepted.Code != http.StatusInternalServerError {
		t.Fatalf("full retry status = %d, want validation sentinel 500: %s", accepted.Code, accepted.Body.String())
	}
}

func newBackupDownloadScopeTestRouter(t *testing.T) (*gin.Engine, *server.Manager, string) {
	t.Helper()
	const secret = "experimental-backup-scope-test"
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthenticationToken = secret
	config.Set(cfg)

	serverID := uuid.NewString()
	settings, err := json.Marshal(map[string]any{"uuid": serverID})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.SyncWithConfiguration(remote.ServerConfigurationResponse{
		Settings:             settings,
		ProcessConfiguration: &remote.ProcessConfiguration{},
	}); err != nil {
		t.Fatal(err)
	}
	manager := server.NewEmptyManager(nil)
	manager.Add(srv)
	policy := newBackupDownloadPolicy(config.Backups{})
	engine := gin.New()
	engine.Use(
		middleware.AttachRequestID(),
		middleware.CaptureErrors(),
		middleware.AttachServerManager(manager),
		middleware.AttachApiClient(remote.New("http://127.0.0.1")),
	)
	engine.GET("/download/backup", func(c *gin.Context) { getDownloadBackup(c, policy) })
	engine.GET("/download/backup/stream", func(c *gin.Context) { getDownloadBackupStream(c, policy) })
	return engine, manager, secret
}

func signBackupDownloadScopeTestToken(t *testing.T, secret, serverID string, scope tokens.JwtScope) string {
	t.Helper()
	// config.GetJwtAlgorithm reads the active configuration. Keep the explicit
	// secret argument as an assertion that the helper is using the intended one.
	if config.Get().AuthenticationToken != secret {
		t.Fatal("unexpected JWT signing secret")
	}
	now := time.Now().Add(2 * time.Second)
	payload := tokens.BackupPayload{
		Payload: jwt.Payload{
			IssuedAt:       jwt.NumericDate(now),
			ExpirationTime: jwt.NumericDate(now.Add(time.Hour)),
		},
		Scoped:     tokens.Scoped{Scope: string(scope)},
		ServerUuid: serverID,
		UserUuid:   uuid.NewString(),
		BackupUuid: "invalid-backup-uuid-test-sentinel",
		UniqueId:   uuid.NewString(),
	}
	signed, err := jwt.Sign(payload, config.GetJwtAlgorithm())
	if err != nil {
		t.Fatal(err)
	}
	return string(signed)
}

func performBackupDownloadScopeRequest(engine *gin.Engine, path, signed, extraQuery, rangeHeader string) *httptest.ResponseRecorder {
	query := "token=" + url.QueryEscape(signed)
	if extraQuery != "" {
		query += "&" + extraQuery
	}
	request := httptest.NewRequest(http.MethodGet, path+"?"+query, nil)
	if rangeHeader != "" {
		request.Header.Set("Range", rangeHeader)
	}
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, request)
	return recorder
}
