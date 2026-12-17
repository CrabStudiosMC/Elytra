package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apex/log"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/backup"
)

type backupPanel struct {
	remote.Client
	s3                   remote.RusticBackupRequest
	configErr, reportErr error
	reportServer         string
	reports              []remote.BackupIntegrityStatusRequest
}

func (c *backupPanel) GetServerRusticConfig(_ context.Context, _ string, backend string) (remote.RusticBackupRequest, error) {
	if backend == "s3" {
		return c.s3, c.configErr
	}
	return remote.RusticBackupRequest{}, c.configErr
}

func (c *backupPanel) ReportBackupIntegrityStatus(_ context.Context, serverID string, report remote.BackupIntegrityStatusRequest) error {
	c.reportServer = serverID
	c.reports = append(c.reports, report)
	return c.reportErr
}

type integrityRepo struct {
	backup.Repository
	result  backup.CheckResult
	block   bool
	subsets []int
	closed  int
}

func (r *integrityRepo) Check(ctx context.Context, options backup.CheckOptions) (*backup.CheckResult, error) {
	r.subsets = append(r.subsets, options.ReadDataSubsetPercent)
	if r.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &r.result, nil
}

func (r *integrityRepo) Close() error {
	r.closed++
	return nil
}

func integrityRepos(repos ...backup.IntegrityRepository) integrityRepositoryOpener {
	return func(context.Context, backup.RusticConfigProvider, string, *log.Entry) ([]backup.IntegrityRepository, []string) {
		return repos, nil
	}
}

type integrityProgress []int

func (p *integrityProgress) ReportProgress(n int, _ string) { *p = append(*p, n) }
func (*integrityProgress) ReportStatus(Status, string)      {}

func integrityJob(t *testing.T, mode string, panel *backupPanel, timeout ...time.Duration) *BackupIntegrityJob {
	t.Helper()
	job, err := NewBackupIntegrityJob(map[string]any{"server_id": uuid.NewString(), "mode": mode}, server.NewEmptyManager(nil), panel, timeout...)
	require.NoError(t, err)
	return job.(*BackupIntegrityJob)
}

func TestIntegrityInputs(t *testing.T) {
	for _, data := range []map[string]any{{}, {"server_id": uuid.NewString(), "mode": 5}, {"server_id": uuid.NewString(), "mode": "subset-10"}} {
		_, err := NewBackupIntegrityJob(data, nil, nil)
		require.Error(t, err)
	}
}

func TestIntegrityReportsAllRepositories(t *testing.T) {
	panel := &backupPanel{}
	job := integrityJob(t, "full", panel)
	local := &integrityRepo{result: backup.CheckResult{Error: "missing pack"}}
	s3 := &integrityRepo{result: backup.CheckResult{OK: true}}
	job.openRepos = integrityRepos(backup.IntegrityRepository{Backend: "local", Repo: local}, backup.IntegrityRepository{Backend: "s3", Repo: s3})
	var progress integrityProgress
	value, err := job.Execute(t.Context(), &progress)
	require.NoError(t, err)
	for _, repo := range []*integrityRepo{local, s3} {
		require.Equal(t, []int{100}, repo.subsets)
		require.Equal(t, 1, repo.closed)
	}
	require.NotEmpty(t, progress)
	require.Equal(t, job.GetServerID(), panel.reportServer)
	require.Len(t, panel.reports, 1)
	report := panel.reports[0]
	require.Equal(t, "error", report.Status)
	require.Contains(t, report.Error, "local: missing pack")
	result := value.(map[string]any)
	require.Equal(t, 2, result["repositories_checked"])
	require.Equal(t, "backup.status", job.GetWebSocketEventType())
	require.Equal(t, map[string]any{"operation": "integrity", "mode": "full"}, job.GetWebSocketEventData())
	require.Equal(t, report.Status, result["status"])
	require.Equal(t, report.Status, result["integrity_status"])
	require.Equal(t, report.Error, result["integrity_error"])
}

func TestIntegrityCallbackFailurePreservesHealthyResult(t *testing.T) {
	panel := &backupPanel{reportErr: errors.New("panel unavailable")}
	job := integrityJob(t, "subset-5", panel)
	repo := &integrityRepo{result: backup.CheckResult{OK: true}}
	job.openRepos = integrityRepos(backup.IntegrityRepository{Backend: "s3", Repo: repo})
	value, err := job.Execute(t.Context(), &integrityProgress{})
	require.ErrorIs(t, err, panel.reportErr)
	require.Equal(t, "ok", value.(map[string]any)["integrity_status"])
	require.Equal(t, []int{5}, repo.subsets)
}

func TestIntegrityUnavailableRepositories(t *testing.T) {
	secret := uuid.NewString()
	for _, configErr := range []error{nil, errors.New(secret)} {
		panel := &backupPanel{configErr: configErr}
		job := integrityJob(t, "index", panel)
		value, err := job.Execute(t.Context(), &integrityProgress{})
		require.NoError(t, err)
		require.Len(t, panel.reports, 1)
		report := panel.reports[0]
		require.Equal(t, "error", report.Status)
		require.Equal(t, report.Error, value.(map[string]any)["error"])
		if configErr == nil {
			require.Contains(t, report.Error, "no rustic repositories configured")
		} else {
			require.Contains(t, report.Error, "configured local")
			require.Contains(t, report.Error, "configured s3")
			require.NotContains(t, report.Error, secret)
		}
	}
}

func TestIntegrityTimeoutClosesRepositoryWithoutReportingPartialHealth(t *testing.T) {
	panel := &backupPanel{}
	job := integrityJob(t, "full", panel, 25*time.Millisecond)
	repo := &integrityRepo{block: true}
	job.openRepos = integrityRepos(backup.IntegrityRepository{Backend: "s3", Repo: repo})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := job.Execute(ctx, &integrityProgress{})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "timed out after 25ms")
	require.Equal(t, 1, repo.closed)
	require.Empty(t, panel.reports)
}

func TestIntegrityCancellationWhileWaitingForLease(t *testing.T) {
	panel := &backupPanel{}
	job := integrityJob(t, "index", panel)
	held := job.serverManager.AcquireBackupLease(job.serverID)
	defer held.Release()
	job.openRepos = func(context.Context, backup.RusticConfigProvider, string, *log.Entry) ([]backup.IntegrityRepository, []string) {
		t.Fatal("opened repositories before acquiring the lease")
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	_, err := job.Execute(ctx, &integrityProgress{})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, panel.reports)
}

func TestInterruptedBackupIntegrityJobRetriesAfterManagerRestart(t *testing.T) {
	if previous := config.GetIfConfigured(); previous != nil {
		t.Cleanup(func() { config.Set(previous) })
	}
	cfg := &config.Configuration{AuthenticationToken: uuid.NewString()}
	cfg.System.Backups.Rustic.IntegrityCheckTimeout = -1
	config.Set(cfg)
	id, serverID := uuid.NewString(), uuid.NewString()
	now := time.Now().UTC()
	state := persistedState{Version: stateVersion, Jobs: []persistedJob{{
		ID: id, Type: backupIntegrityJobType, ServerID: serverID, Data: map[string]any{"server_id": serverID},
		Status: StatusRunning, CreatedAt: now, UpdatedAt: now,
	}}}
	contents, err := json.Marshal(state)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "jobs.json")
	require.NoError(t, os.WriteFile(path, contents, 0600))

	manager := NewManager(1)
	panel := &backupPanel{}
	SetupJobs(manager, server.NewEmptyManager(nil), panel)
	require.NoError(t, manager.SetStatePath(path))
	require.NoError(t, manager.LoadState())
	job := manager.jobs[id].job.(*managedJob).delegate.(*BackupIntegrityJob)
	require.Equal(t, defaultBackupIntegrityTimeout, job.executionTimeout)
	decision, err := job.RecoverOperation(t.Context(), &OperationCheckpoint{})
	require.NoError(t, err)
	require.Equal(t, RecoveryFailed, decision.Disposition)

	repo := &integrityRepo{result: backup.CheckResult{OK: true}}
	job.openRepos = integrityRepos(backup.IntegrityRepository{Backend: "local", Repo: repo})
	manager.Start()
	defer manager.Stop()
	completed := waitForStatus(t, manager, id, StatusCompleted)
	require.Equal(t, "ok", completed.Result.(map[string]any)["status"])
	require.Equal(t, []int{0}, repo.subsets)
	require.Len(t, panel.reports, 1)
	require.Equal(t, "index", panel.reports[0].Mode)
}

func TestMaintenanceRepositoryOpenersUseTheConfiguredReadEndpoint(t *testing.T) {
	serverID, bucket := uuid.NewString(), uuid.NewString()
	reader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.URL.Path)
	}))
	defer reader.Close()
	// An empty S3 path selects the historical layout, including for delete-all.
	panel := &backupPanel{s3: remote.RusticBackupRequest{
		BackupType: "s3", RepositoryPassword: uuid.NewString(),
		S3Credentials: &remote.S3Credentials{
			Bucket: bucket, Region: "us-east-1", Endpoint: "https://" + uuid.NewString() + ".invalid",
			ReadEndpoint: reader.URL, AccessKeyID: uuid.NewString(), SecretAccessKey: uuid.NewString(),
		},
	}}
	for _, operation := range []string{"integrity", "prune", "delete all"} {
		t.Run(operation, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("TMPDIR", dir)
			switch operation {
			case "integrity":
				repos, failures := backup.OpenIntegrityRepositories(t.Context(), panel, serverID, log.WithField("test", true))
				require.Empty(t, failures)
				require.Len(t, repos, 1)
				defer repos[0].Repo.Close()
			case "prune":
				// This also exercises the shared bulk-delete and recovery opener.
				repo, err := (&BackupPruneJob{client: panel}).openRepository(t.Context(), serverID, backup.RusticS3Adapter)
				require.NoError(t, err)
				defer repo.Close()
			case "delete all":
				repos, err := (&BackupDeleteAllJob{client: panel}).openDeleteAllRepositories(t.Context(), serverID)
				require.NoError(t, err)
				defer closeDeleteAllRepositories(repos)
				require.Len(t, repos, 1)
				require.Equal(t, "rustic_s3", repos[0].evidence.Adapter)
			}

			files, err := filepath.Glob(filepath.Join(dir, backup.TempPrefix+"s3-*", "elytra-configured.toml"))
			require.NoError(t, err)
			require.Len(t, files, 1)
			data, err := os.ReadFile(files[0])
			require.NoError(t, err)
			_, field, ok := strings.Cut(string(data), "endpoint = \"")
			require.True(t, ok)
			endpoint, _, _ := strings.Cut(field, "\"")
			require.True(t, strings.HasPrefix(endpoint, "http://127.0.0.1:"))
			path := "/rustic-repos/" + serverID + "/config"
			response, err := http.Get(endpoint + "/" + bucket + path)
			require.NoError(t, err)
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, response.StatusCode)
			require.Equal(t, path, string(body))
		})
	}
}

func TestDeleteAllRequiresValidRowsAndRepositoryCoverage(t *testing.T) {
	data := map[string]any{"server_id": uuid.NewString()}
	empty, err := NewBackupDeleteAllJob(data, nil, nil, 37*time.Second)
	require.NoError(t, err, "the repository can outlive all panel rows")
	require.Equal(t, 37*time.Second, empty.(*BackupDeleteAllJob).executionTimeout)
	for _, rows := range []any{uuid.NewString(), []any{nil}, []any{map[string]any{"uuid": uuid.NewString(), "adapter": "wings"}}} {
		data["backups"] = rows
		_, err := NewBackupDeleteAllJob(data, nil, nil)
		require.Error(t, err)
	}
	data["backups"] = []any{
		map[string]any{"uuid": uuid.NewString(), "adapter": "rustic_s3", "snapshot_id": nil},
		map[string]any{"uuid": uuid.NewString(), "adapter": "rustic_s3", "snapshot_id": "invalid"},
	}
	job, err := NewBackupDeleteAllJob(data, nil, nil)
	require.NoError(t, err, "repository destruction does not require historical snapshot IDs")
	require.NoError(t, job.Validate())
	rows := job.(*BackupDeleteAllJob).backups
	repos := []deleteAllRepository{{evidence: RusticRepositoryEvidence{Adapter: "rustic_local"}}}
	require.Error(t, validateDeleteAllRepositoryCoverage(nil, nil))
	require.NoError(t, validateDeleteAllRepositoryCoverage(nil, repos))
	require.ErrorContains(t, validateDeleteAllRepositoryCoverage(rows, repos), "rustic_s3 backups exist")
	repos = append(repos, deleteAllRepository{evidence: RusticRepositoryEvidence{Adapter: "rustic_s3"}})
	require.NoError(t, validateDeleteAllRepositoryCoverage(rows, repos))
}

func TestBackupJobsAcceptCanonicalSnapshotReferences(t *testing.T) {
	id := "a" + uuid.NewString()[1:] // Ensure uppercasing always changes the UUID.
	row := map[string]any{"server_id": uuid.NewString(), "backup_uuid": id, "adapter_type": "rustic_s3", "snapshot_id": id}
	for _, construct := range []func(map[string]any, *server.Manager, remote.Client) (Job, error){NewBackupDeleteJob, NewBackupRestoreJob} {
		row["snapshot_id"] = id
		job, err := construct(row, nil, nil)
		require.NoError(t, err)
		require.NoError(t, job.Validate())
		row["snapshot_id"] = strings.ToUpper(id)
		job, err = construct(row, nil, nil)
		require.NoError(t, err)
		require.Error(t, job.Validate())
	}

	group := map[string]any{"adapter_type": "rustic_s3"}
	data := map[string]any{"server_id": uuid.NewString(), "groups": []any{group}}
	for _, bad := range []any{nil, map[string]any{"backup_uuid": id, "snapshot_id": "invalid"}} {
		group["backups"] = []any{bad}
		_, err := NewBackupBulkDeleteJob(data, nil, nil)
		require.Error(t, err)
	}
	group["backups"] = []any{map[string]any{"backup_uuid": id, "snapshot_id": id}, map[string]any{"backup_uuid": uuid.NewString(), "snapshot_id": ""}}
	job, err := NewBackupBulkDeleteJob(data, nil, nil)
	require.NoError(t, err)
	require.NoError(t, job.Validate())
}

func TestSnapshotLookupIsMissingRequiresTypedNotFound(t *testing.T) {
	require.True(t, snapshotLookupIsMissing(fmt.Errorf("lookup failed: %w", backup.ErrSnapshotNotFound)))
	require.False(t, snapshotLookupIsMissing(errors.New("authentication failed: exit status 1")))
}
