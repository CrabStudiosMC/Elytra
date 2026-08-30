package router

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/jobs"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/server"
)

func TestBackupIntegrityRouteQueuesScopedDurableJob(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthenticationToken = "integrity-route-test-token"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.Data = filepath.Join(t.TempDir(), "volumes")
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)

	serverID := uuid.NewString()
	settings, err := json.Marshal(map[string]interface{}{"uuid": serverID})
	if err != nil {
		t.Fatal(err)
	}
	serverManager := server.NewEmptyManager(nil)
	srv, err := serverManager.InitServer(remote.ServerConfigurationResponse{
		Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Filesystem().UnixFS().Close()

	jobManager := jobs.NewManager(0)
	registerRouterJobs(jobManager, "backup_integrity")
	router := gin.New()
	router.Use(middleware.AttachJobManager(jobManager), func(c *gin.Context) {
		c.Set("server", srv)
		c.Next()
	})
	router.POST("/api/servers/:server/backup/integrity-check", postServerBackupIntegrityCheck)

	body := map[string]interface{}{"mode": "full", "request_id": "integrity-request-1"}
	first := performJSONRequest(router, http.MethodPost, "/api/servers/"+serverID+"/backup/integrity-check", body)
	second := performJSONRequest(router, http.MethodPost, "/api/servers/"+serverID+"/backup/integrity-check", body)
	if first.Code != http.StatusAccepted || second.Code != http.StatusAccepted {
		t.Fatalf("integrity submission statuses = %d/%d, want 202/202: %s / %s", first.Code, second.Code, first.Body.String(), second.Body.String())
	}
	firstPayload := decodeJobResponse(t, first)
	secondPayload := decodeJobResponse(t, second)
	if firstPayload["job_id"] == "" || firstPayload["job_id"] != secondPayload["job_id"] {
		t.Fatalf("request replay changed integrity job binding: first=%#v second=%#v", firstPayload, secondPayload)
	}
	instance, ok := jobManager.GetJob(firstPayload["job_id"].(string))
	if !ok {
		t.Fatal("queued integrity job was not retained")
	}
	if instance.Job.GetType() != "backup_integrity" || instance.Job.(jobs.WebSocketJob).GetServerID() != serverID {
		t.Fatalf("integrity job escaped route server scope: %#v", instance)
	}
	conflictBody := map[string]interface{}{"mode": "index", "request_id": "integrity-request-1"}
	conflict := performJSONRequest(router, http.MethodPost, "/api/servers/"+serverID+"/backup/integrity-check", conflictBody)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("changed request replay status = %d, want 409: %s", conflict.Code, conflict.Body.String())
	}

	before := len(jobManager.ListJobs())
	response := performJSONRequest(router, http.MethodPost, "/api/servers/"+serverID+"/backup/integrity-check", map[string]interface{}{"mode": "unsafe"})
	if response.Code != http.StatusBadRequest {
		t.Fatalf("unknown mode status = %d, want 400: %s", response.Code, response.Body.String())
	}
	if len(jobManager.ListJobs()) != before {
		t.Fatal("unknown mode admitted an integrity job")
	}

	malformedRequest := httptest.NewRequest(http.MethodPost, "/api/servers/"+serverID+"/backup/integrity-check", bytes.NewBufferString(`{"mode":`))
	malformedRequest.Header.Set("Content-Type", "application/json")
	malformed := httptest.NewRecorder()
	router.ServeHTTP(malformed, malformedRequest)
	if malformed.Code != http.StatusBadRequest {
		t.Fatalf("malformed body status = %d, want 400: %s", malformed.Code, malformed.Body.String())
	}
	if len(jobManager.ListJobs()) != before {
		t.Fatal("malformed body admitted an integrity job")
	}
}
