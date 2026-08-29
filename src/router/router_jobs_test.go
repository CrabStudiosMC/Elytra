package router

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/jobs"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/server"
)

type routerJob struct {
	id       string
	jobType  string
	serverID string
}

func (j *routerJob) GetID() string                                 { return j.id }
func (j *routerJob) GetType() string                               { return j.jobType }
func (j *routerJob) GetProgress() int                              { return 0 }
func (j *routerJob) GetMessage() string                            { return "queued" }
func (j *routerJob) GetServerID() string                           { return j.serverID }
func (j *routerJob) GetWebSocketEventType() string                 { return "test.status" }
func (j *routerJob) GetWebSocketEventData() map[string]interface{} { return nil }
func (j *routerJob) Validate() error                               { return nil }
func (j *routerJob) Execute(context.Context, jobs.ProgressReporter) (interface{}, error) {
	return nil, nil
}

func registerRouterJobs(manager *jobs.Manager, jobTypes ...string) {
	var ids atomic.Int64
	for _, currentType := range jobTypes {
		jobType := currentType
		manager.RegisterJobType(jobType, func(data map[string]interface{}) (jobs.Job, error) {
			serverID, _ := data["server_id"].(string)
			return &routerJob{id: fmt.Sprintf("route-job-%d", ids.Add(1)), jobType: jobType, serverID: serverID}, nil
		})
	}
}

func performJSONRequest(router http.Handler, method, target string, body interface{}) *httptest.ResponseRecorder {
	encoded, _ := json.Marshal(body)
	request := httptest.NewRequest(method, target, bytes.NewReader(encoded))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	return response
}

func decodeJobResponse(t *testing.T, response *httptest.ResponseRecorder) map[string]interface{} {
	t.Helper()
	var payload map[string]interface{}
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response %q: %v", response.Body.String(), err)
	}
	return payload
}

func TestV2JobSubmissionRequiresAndReplaysExactRequestID(t *testing.T) {
	gin.SetMode(gin.TestMode)
	// The compatibility escape hatch is intentionally legacy-only and must
	// never weaken the durable v2 contract.
	setLegacyMutationCompatibility(t, true)
	manager := jobs.NewManager(0)
	registerRouterJobs(manager, "backup_delete")
	router := gin.New()
	router.Use(middleware.AttachJobManager(manager))
	router.POST("/api/v2/servers/:server/jobs", postCreateJobV2)

	missing := performJSONRequest(router, http.MethodPost, "/api/v2/servers/server-a/jobs", map[string]interface{}{
		"job_type": "backup_delete", "job_data": map[string]interface{}{"backup_uuid": "backup-a"},
	})
	if missing.Code != http.StatusBadRequest {
		t.Fatalf("missing request_id status = %d, want 400: %s", missing.Code, missing.Body.String())
	}

	body := map[string]interface{}{
		"job_type":   "backup_delete",
		"job_data":   map[string]interface{}{"server_id": "attacker-server", "backup_uuid": "backup-a"},
		"request_id": "panel-request-1",
	}
	first := performJSONRequest(router, http.MethodPost, "/api/v2/servers/server-a/jobs", body)
	second := performJSONRequest(router, http.MethodPost, "/api/v2/servers/server-a/jobs", body)
	if first.Code != http.StatusAccepted || second.Code != http.StatusAccepted {
		t.Fatalf("first/replay statuses = %d/%d, want 202/202", first.Code, second.Code)
	}
	firstPayload := decodeJobResponse(t, first)
	secondPayload := decodeJobResponse(t, second)
	if firstPayload["job_id"] == "" || firstPayload["job_id"] != secondPayload["job_id"] {
		t.Fatalf("replay changed durable binding: first=%#v second=%#v", firstPayload, secondPayload)
	}
	if firstPayload["request_id"] != "panel-request-1" || secondPayload["request_id"] != "panel-request-1" {
		t.Fatalf("response did not echo exact request ID: first=%#v second=%#v", firstPayload, secondPayload)
	}
	instance, ok := manager.GetJob(firstPayload["job_id"].(string))
	if !ok || instance.Job.(jobs.WebSocketJob).GetServerID() != "server-a" {
		t.Fatalf("body server_id escaped path scope: %#v", instance)
	}

	conflictBody := map[string]interface{}{
		"job_type": "backup_delete", "job_data": map[string]interface{}{"backup_uuid": "backup-b"}, "request_id": "panel-request-1",
	}
	conflict := performJSONRequest(router, http.MethodPost, "/api/v2/servers/server-a/jobs", conflictBody)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("fingerprint conflict status = %d, want 409: %s", conflict.Code, conflict.Body.String())
	}
}

func TestConfigureRegistersExactVersionedJobContractPath(t *testing.T) {
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthenticationToken = "router-v2-contract-test"
	config.Set(cfg)
	configured := Configure(server.NewEmptyManager(nil), nil, jobs.NewManager(0))
	for _, route := range configured.Routes() {
		if route.Method == http.MethodPost && route.Path == "/api/v2/servers/:server/jobs" {
			return
		}
	}
	t.Fatal("Configure did not register POST /api/v2/servers/:server/jobs")
}

func setLegacyMutationCompatibility(t *testing.T, enabled bool) {
	t.Helper()
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthenticationToken = "legacy-job-policy-test"
	cfg.Api.AllowLegacyRequestIDlessMutations = enabled
	config.Set(cfg)
}

func TestLegacyGenericJobRouteRequiresRequestIDByDefault(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setLegacyMutationCompatibility(t, false)
	manager := jobs.NewManager(0)
	registerRouterJobs(manager, "backup_delete")
	router := gin.New()
	router.Use(middleware.AttachJobManager(manager))
	router.POST("/api/servers/:server/jobs", postCreateJob)

	body := map[string]interface{}{"job_type": "backup_delete", "job_data": map[string]interface{}{"backup_uuid": "backup-a"}}
	missing := performJSONRequest(router, http.MethodPost, "/api/servers/server-a/jobs", body)
	if missing.Code != http.StatusBadRequest {
		t.Fatalf("request-ID-less legacy mutation status = %d, want 400: %s", missing.Code, missing.Body.String())
	}
	if got := len(manager.ListJobs()); got != 0 {
		t.Fatalf("rejected legacy mutation admitted %d jobs", got)
	}

	body["request_id"] = "legacy-optional-id"
	firstResponse := performJSONRequest(router, http.MethodPost, "/api/servers/server-a/jobs", body)
	secondResponse := performJSONRequest(router, http.MethodPost, "/api/servers/server-a/jobs", body)
	if firstResponse.Code != http.StatusAccepted || secondResponse.Code != http.StatusAccepted {
		t.Fatalf("supplied request ID statuses = %d/%d: %s / %s", firstResponse.Code, secondResponse.Code, firstResponse.Body.String(), secondResponse.Body.String())
	}
	dedupFirst := decodeJobResponse(t, firstResponse)
	dedupSecond := decodeJobResponse(t, secondResponse)
	if dedupFirst["job_id"] != dedupSecond["job_id"] || dedupSecond["request_id"] != "legacy-optional-id" {
		t.Fatalf("legacy supplied request ID was not honored: first=%#v second=%#v", dedupFirst, dedupSecond)
	}
}

func TestLegacyGenericJobRouteExplicitRequestIDlessCompatibility(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setLegacyMutationCompatibility(t, true)
	manager := jobs.NewManager(0)
	registerRouterJobs(manager, "backup_delete")
	router := gin.New()
	router.Use(middleware.AttachJobManager(manager))
	router.POST("/api/servers/:server/jobs", postCreateJob)

	body := map[string]interface{}{"job_type": "backup_delete", "job_data": map[string]interface{}{"backup_uuid": "backup-a"}}
	firstResponse := performJSONRequest(router, http.MethodPost, "/api/servers/server-a/jobs", body)
	secondResponse := performJSONRequest(router, http.MethodPost, "/api/servers/server-a/jobs", body)
	if firstResponse.Code != http.StatusAccepted || secondResponse.Code != http.StatusAccepted {
		t.Fatalf("compatibility statuses = %d/%d: %s / %s", firstResponse.Code, secondResponse.Code, firstResponse.Body.String(), secondResponse.Body.String())
	}
	first := decodeJobResponse(t, firstResponse)
	second := decodeJobResponse(t, secondResponse)
	if first["job_id"] == "" || first["job_id"] == second["job_id"] {
		t.Fatalf("explicit compatibility did not preserve fresh-job semantics: first=%#v second=%#v", first, second)
	}
}

func TestDedicatedBackupRoutesRequireRequestIDAndDedupe(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthenticationToken = "dedicated-backup-request-id-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.Data = filepath.Join(t.TempDir(), "volumes")
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	cfg.Api.AllowLegacyRequestIDlessMutations = false
	config.Set(cfg)

	serverID := uuid.NewString()
	settings, err := json.Marshal(map[string]interface{}{"uuid": serverID})
	if err != nil {
		t.Fatal(err)
	}
	serverManager := server.NewEmptyManager(nil)
	srv, err := serverManager.InitServer(remote.ServerConfigurationResponse{Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{}})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Filesystem().UnixFS().Close()

	jobManager := jobs.NewManager(0)
	registerRouterJobs(jobManager, "backup_create", "backup_restore", "backup_delete")
	router := gin.New()
	router.Use(middleware.AttachJobManager(jobManager), func(c *gin.Context) {
		c.Set("server", srv)
		c.Next()
	})
	router.POST("/api/servers/:server/backup", postServerBackup)
	router.POST("/api/servers/:server/backup/:backup/restore", postServerRestoreBackup)
	router.DELETE("/api/servers/:server/backup/:backup", deleteServerBackup)

	tests := []struct {
		name   string
		method string
		path   string
		body   map[string]interface{}
	}{
		{"create", http.MethodPost, "/api/servers/" + serverID + "/backup", map[string]interface{}{"adapter": "rustic_local", "uuid": "backup-a", "request_id": "dedupe-create"}},
		{"restore", http.MethodPost, "/api/servers/" + serverID + "/backup/backup-a/restore", map[string]interface{}{"adapter": "rustic_local", "snapshot_id": "snapshot-a", "request_id": "dedupe-restore"}},
		{"delete", http.MethodDelete, "/api/servers/" + serverID + "/backup/backup-a", map[string]interface{}{"adapter_type": "rustic_local", "snapshot_id": "snapshot-a", "request_id": "dedupe-delete"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			firstResponse := performJSONRequest(router, test.method, test.path, test.body)
			secondResponse := performJSONRequest(router, test.method, test.path, test.body)
			if firstResponse.Code != http.StatusAccepted || secondResponse.Code != http.StatusAccepted {
				t.Fatalf("first/replay statuses = %d/%d: %s / %s", firstResponse.Code, secondResponse.Code, firstResponse.Body.String(), secondResponse.Body.String())
			}
			first := decodeJobResponse(t, firstResponse)
			second := decodeJobResponse(t, secondResponse)
			if first["job_id"] == "" || first["job_id"] != second["job_id"] || first["request_id"] != test.body["request_id"] {
				t.Fatalf("dedupe response mismatch: first=%#v second=%#v", first, second)
			}
		})
	}

	withoutID := []struct {
		name   string
		method string
		path   string
		body   map[string]interface{}
	}{
		{"create", http.MethodPost, "/api/servers/" + serverID + "/backup", map[string]interface{}{"adapter": "rustic_local", "uuid": "backup-without-request-id"}},
		{"restore", http.MethodPost, "/api/servers/" + serverID + "/backup/backup-a/restore", map[string]interface{}{"adapter": "rustic_local", "snapshot_id": "snapshot-a"}},
		{"delete", http.MethodDelete, "/api/servers/" + serverID + "/backup/backup-a", map[string]interface{}{"adapter_type": "rustic_local", "snapshot_id": "snapshot-a"}},
	}
	for _, test := range withoutID {
		t.Run(test.name+" rejects missing request ID", func(t *testing.T) {
			response := performJSONRequest(router, test.method, test.path, test.body)
			if response.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400: %s", response.Code, response.Body.String())
			}
		})
	}
}

func TestDedicatedBackupRouteExplicitRequestIDlessCompatibility(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthenticationToken = "dedicated-backup-compatibility-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.Data = filepath.Join(t.TempDir(), "volumes")
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	cfg.Api.AllowLegacyRequestIDlessMutations = true
	config.Set(cfg)

	serverID := uuid.NewString()
	settings, err := json.Marshal(map[string]interface{}{"uuid": serverID})
	if err != nil {
		t.Fatal(err)
	}
	serverManager := server.NewEmptyManager(nil)
	srv, err := serverManager.InitServer(remote.ServerConfigurationResponse{Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{}})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Filesystem().UnixFS().Close()

	jobManager := jobs.NewManager(0)
	registerRouterJobs(jobManager, "backup_create")
	router := gin.New()
	router.Use(middleware.AttachJobManager(jobManager), func(c *gin.Context) {
		c.Set("server", srv)
		c.Next()
	})
	router.POST("/api/servers/:server/backup", postServerBackup)

	body := map[string]interface{}{"adapter": "rustic_local", "uuid": "backup-without-request-id"}
	firstResponse := performJSONRequest(router, http.MethodPost, "/api/servers/"+serverID+"/backup", body)
	secondResponse := performJSONRequest(router, http.MethodPost, "/api/servers/"+serverID+"/backup", body)
	if firstResponse.Code != http.StatusAccepted || secondResponse.Code != http.StatusAccepted {
		t.Fatalf("compatibility statuses = %d/%d: %s / %s", firstResponse.Code, secondResponse.Code, firstResponse.Body.String(), secondResponse.Body.String())
	}
	first := decodeJobResponse(t, firstResponse)
	second := decodeJobResponse(t, secondResponse)
	if first["job_id"] == "" || first["job_id"] == second["job_id"] {
		t.Fatalf("explicit dedicated compatibility did not preserve fresh-job semantics: first=%#v second=%#v", first, second)
	}
}
