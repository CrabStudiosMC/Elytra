package router

import (
	"context"
	"encoding/json"
	"errors"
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

func (s *rusticDownloadPreparerStub) PrepareDownload(context.Context, []string) (*backup.PreparedRusticDownload, error) {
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
	prepared, err := prepareRusticBackupDownload(context.Background(), source, nil, func() {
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
	prepared, err := prepareRusticBackupDownload(context.Background(), source, nil, func() {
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
	prepared, err := prepareRusticBackupDownload(context.Background(), source, nil, func() {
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

func TestConfigureRegistersSeparateSelectiveBackupDownloadRoute(t *testing.T) {
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthenticationToken = uuid.NewString()
	config.Set(cfg)
	engine := Configure(server.NewEmptyManager(nil), nil, nil)
	wanted := map[string]bool{
		"/download/backup":       false,
		"/download/backup/files": false,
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
	engine, manager, secret := newBackupDownloadScopeTestRouter(t, remote.New("http://127.0.0.1"))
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
			name:         "selection token cannot download files on stable route",
			scope:        tokens.BackupFiles,
			wrongPath:    "/download/backup",
			correctPath:  "/download/backup/files",
			wrongQuery:   "snapshot_path=ignored",
			correctQuery: "browse=true",
		},
		{
			name:         "full token cannot use files route",
			scope:        tokens.BackupDownload,
			wrongPath:    "/download/backup/files",
			correctPath:  "/download/backup",
			wrongQuery:   "browse=true",
			correctQuery: "snapshot_path=ignored",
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

func TestSelectiveBackupDownloadRejectsRangeWithoutBurningToken(t *testing.T) {
	engine, manager, secret := newBackupDownloadScopeTestRouter(t, remote.New("http://127.0.0.1"))
	signed := signBackupDownloadScopeTestToken(t, secret, manager.Keys()[0], tokens.BackupFiles)

	ranged := performBackupDownloadScopeRequest(engine, "/download/backup/files", signed, "", "bytes=0-1023")
	if ranged.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("range status = %d, want 416: %s", ranged.Code, ranged.Body.String())
	}
	if got := ranged.Header().Get("Accept-Ranges"); got != "none" {
		t.Fatalf("Accept-Ranges = %q, want none", got)
	}
	accepted := performBackupDownloadScopeRequest(engine, "/download/backup/files", signed, "", "")
	if accepted.Code != http.StatusInternalServerError {
		t.Fatalf("full retry status = %d, want validation sentinel 500: %s", accepted.Code, accepted.Body.String())
	}
}

func newBackupDownloadScopeTestRouter(t *testing.T, client remote.Client) (*gin.Engine, *server.Manager, string) {
	t.Helper()
	secret := uuid.NewString()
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
		middleware.AttachApiClient(client),
	)
	engine.GET("/download/backup", func(c *gin.Context) { getDownloadBackup(c, policy) })
	engine.Match([]string{"GET", "POST"}, "/download/backup/files", func(c *gin.Context) { getBackupFiles(c, policy) })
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
