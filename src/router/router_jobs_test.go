package router

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/jobs"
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

func TestJobSubmissionContract(t *testing.T) {
	const base = "/api/servers/:server"
	// Legacy compatibility permits fresh jobs without IDs, but v2 still requires one.
	for _, tc := range []struct {
		name, method, route, kind string
		body                      gin.H
		legacy, allowWithoutID    bool
	}{
		{"v2", http.MethodPost, "/api/v2/servers/:server/jobs", "backup_delete",
			gin.H{"job_type": "backup_delete", "job_data": gin.H{"server_id": uuid.NewString(), "backup_uuid": uuid.NewString()}}, true, false},
		{"integrity", http.MethodPost, base + "/backup/integrity-check", "backup_integrity",
			gin.H{"mode": "full"}, false, false},
		{"generic", http.MethodPost, base + "/jobs", "backup_delete",
			gin.H{"job_type": "backup_delete", "job_data": gin.H{"backup_uuid": uuid.NewString()}}, false, false},
		{"create", http.MethodPost, base + "/backup", "backup_create",
			gin.H{"uuid": uuid.NewString(), "adapter": "rustic_local"}, false, false},
		{"restore", http.MethodPost, base + "/backup/" + uuid.NewString() + "/restore", "backup_restore",
			gin.H{"snapshot_id": uuid.NewString(), "adapter": "rustic_local"}, false, false},
		{"delete", http.MethodDelete, base + "/backup/" + uuid.NewString(), "backup_delete",
			gin.H{"snapshot_id": uuid.NewString(), "adapter_type": "rustic_local"}, false, false},
		{"generic compatibility", http.MethodPost, base + "/jobs", "backup_delete",
			gin.H{"job_type": "backup_delete", "job_data": gin.H{"backup_uuid": uuid.NewString()}}, true, true},
		{"create compatibility", http.MethodPost, base + "/backup", "backup_create",
			gin.H{"uuid": uuid.NewString(), "adapter": "rustic_local"}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := newRouterConfig(t)
			cfg.Api.AllowLegacyRequestIDlessMutations = tc.legacy
			manager, s := newRouterServer(t, cfg, 0)
			queue := jobs.NewManager(0)
			queue.RegisterJobType(tc.kind, func(data map[string]any) (jobs.Job, error) {
				return &routerJob{id: uuid.NewString(), jobType: tc.kind, serverID: data["server_id"].(string)}, nil
			})
			router := Configure(manager, nil, queue)
			url := strings.Replace(tc.route, ":server", s.ID(), 1)
			submit := func(status int) string {
				t.Helper()
				body, err := json.Marshal(tc.body)
				require.NoError(t, err)
				res := panelRequest(router, tc.method, url, bytes.NewReader(body))
				require.Equal(t, status, res.Code, res.Body.String())
				if status != http.StatusAccepted {
					return ""
				}
				var result gin.H
				require.NoError(t, json.Unmarshal(res.Body.Bytes(), &result))
				require.NotEmpty(t, result["job_id"])
				require.Equal(t, tc.body["request_id"], result["request_id"])
				return result["job_id"].(string)
			}
			if tc.allowWithoutID {
				require.NotEqual(t, submit(http.StatusAccepted), submit(http.StatusAccepted))
				return
			}
			if tc.kind == "backup_integrity" {
				tc.body["mode"] = "unsafe"
				submit(http.StatusBadRequest)
				broken := panelRequest(router, http.MethodPost, url, strings.NewReader(`{"mode":`))
				require.Equal(t, http.StatusBadRequest, broken.Code)
				tc.body["mode"] = "full"
			} else {
				submit(http.StatusBadRequest)
			}
			require.Empty(t, queue.ListJobs())
			tc.body["request_id"] = uuid.NewString()
			id := submit(http.StatusAccepted)
			require.Equal(t, id, submit(http.StatusAccepted))
			require.Len(t, queue.ListJobs(), 1)
			job, ok := queue.GetJob(id)
			require.True(t, ok)
			require.Equal(t, s.ID(), job.Job.(jobs.WebSocketJob).GetServerID())
			require.Equal(t, tc.kind, job.Job.GetType())
			switch tc.name {
			case "integrity":
				tc.body["mode"] = "index"
				submit(http.StatusConflict)
			case "v2":
				tc.body["job_data"] = gin.H{"backup_uuid": uuid.NewString()}
				submit(http.StatusConflict)
			}
		})
	}
}
