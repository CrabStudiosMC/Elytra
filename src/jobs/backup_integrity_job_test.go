package jobs

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apex/log"
	"github.com/stretchr/testify/require"

	elytraconfig "github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/backup"
)

type integrityClientStub struct {
	mu           sync.Mutex
	configs      map[string]remote.RusticBackupRequest
	configErrs   map[string]error
	reports      []remote.BackupIntegrityStatusRequest
	reportServer string
	reportErr    error
}

func (c *integrityClientStub) GetServerRusticConfig(_ context.Context, _ string, backupType string) (remote.RusticBackupRequest, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.configErrs[backupType]; err != nil {
		return remote.RusticBackupRequest{}, err
	}
	return c.configs[backupType], nil
}

func (c *integrityClientStub) ReportBackupIntegrityStatus(_ context.Context, serverID string, request remote.BackupIntegrityStatusRequest) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reportServer = serverID
	c.reports = append(c.reports, request)
	return c.reportErr
}

type integrityRepositoryStub struct {
	mu          sync.Mutex
	checkResult *backup.CheckResult
	checkErr    error
	checkOpts   []backup.CheckOptions
	checkFn     func(context.Context, backup.CheckOptions) (*backup.CheckResult, error)
	closeErr    error
	closed      int
}

func (*integrityRepositoryStub) Initialize(context.Context) error     { return nil }
func (*integrityRepositoryStub) Exists(context.Context) (bool, error) { return true, nil }
func (*integrityRepositoryStub) Info(context.Context) (*backup.RepositoryInfo, error) {
	return &backup.RepositoryInfo{}, nil
}
func (*integrityRepositoryStub) CreateSnapshot(context.Context, string, map[string]string, string) (*backup.Snapshot, error) {
	return nil, nil
}
func (*integrityRepositoryStub) GetSnapshot(context.Context, string) (*backup.Snapshot, error) {
	return nil, backup.ErrSnapshotNotFound
}
func (*integrityRepositoryStub) ListSnapshots(context.Context, map[string]string) ([]*backup.Snapshot, error) {
	return nil, nil
}
func (*integrityRepositoryStub) DeleteSnapshot(context.Context, string) error    { return nil }
func (*integrityRepositoryStub) DeleteSnapshots(context.Context, []string) error { return nil }
func (*integrityRepositoryStub) RestoreSnapshot(context.Context, string, string, string) error {
	return nil
}
func (*integrityRepositoryStub) GetRepositorySize(context.Context) (int64, error) { return 0, nil }
func (*integrityRepositoryStub) GetSnapshotSizes(context.Context) (map[string]int64, error) {
	return nil, nil
}
func (*integrityRepositoryStub) Destroy(context.Context) error { return nil }
func (r *integrityRepositoryStub) Check(ctx context.Context, options backup.CheckOptions) (*backup.CheckResult, error) {
	r.mu.Lock()
	r.checkOpts = append(r.checkOpts, options)
	checkFn := r.checkFn
	result := r.checkResult
	err := r.checkErr
	r.mu.Unlock()
	if checkFn != nil {
		return checkFn(ctx, options)
	}
	return result, err
}
func (*integrityRepositoryStub) Prune(context.Context) error { return nil }
func (r *integrityRepositoryStub) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed++
	return r.closeErr
}

type integrityProgressStub struct {
	mu       sync.Mutex
	progress []int
	messages []string
}

func (r *integrityProgressStub) ReportProgress(progress int, message string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.progress = append(r.progress, progress)
	r.messages = append(r.messages, message)
}
func (*integrityProgressStub) ReportStatus(Status, string) {}

func TestBackupIntegrityJobConstructorValidatesModes(t *testing.T) {
	manager := server.NewEmptyManager(nil)
	tests := []struct {
		name       string
		mode       interface{}
		wantMode   string
		wantSubset int
		wantErr    string
	}{
		{name: "default", wantMode: "index"},
		{name: "index", mode: "index", wantMode: "index"},
		{name: "subset", mode: "subset-5", wantMode: "subset-5", wantSubset: 5},
		{name: "full", mode: "full", wantMode: "full", wantSubset: 100},
		{name: "unknown", mode: "subset-10", wantErr: "unknown integrity check mode"},
		{name: "non-string", mode: 5, wantErr: "mode must be a string"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			data := map[string]interface{}{"server_id": "server-1"}
			if test.mode != nil {
				data["mode"] = test.mode
			}
			created, err := NewBackupIntegrityJob(data, manager, &integrityClientStub{})
			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			job := created.(*BackupIntegrityJob)
			require.Equal(t, test.wantMode, job.mode)
			require.Equal(t, test.wantSubset, job.subsetPercent)
			require.Equal(t, defaultBackupIntegrityTimeout, job.executionTimeout)
			require.NoError(t, job.Validate())
		})
	}

	_, err := NewBackupIntegrityJob(map[string]interface{}{"mode": "index"}, manager, &integrityClientStub{})
	require.ErrorContains(t, err, "server_id is required")
}

func TestBackupIntegrityJobHasFiniteExecutionTimeout(t *testing.T) {
	repository := &integrityRepositoryStub{checkFn: func(ctx context.Context, _ backup.CheckOptions) (*backup.CheckResult, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	client := &integrityClientStub{}
	created, err := NewBackupIntegrityJob(
		map[string]interface{}{"server_id": "server-1", "mode": "full"},
		server.NewEmptyManager(nil),
		client,
		25*time.Millisecond,
	)
	require.NoError(t, err)
	job := created.(*BackupIntegrityJob)
	job.openRepos = func(context.Context, backup.RusticConfigProvider, string, *log.Entry) ([]backup.IntegrityRepository, []string) {
		return []backup.IntegrityRepository{{Backend: "s3", Repo: repository}}, nil
	}

	started := time.Now()
	_, err = job.Execute(context.Background(), &integrityProgressStub{})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "backup integrity check timed out after 25ms")
	require.Less(t, time.Since(started), time.Second)
	require.Equal(t, 1, repository.closed, "timeout must release repository resources and the enclosing backup lease")
	require.Empty(t, client.reports, "a timed-out partial check must not be reported as repository health")
}

func TestBackupIntegrityJobChecksEveryRepositoryAndReportsAggregate(t *testing.T) {
	local := &integrityRepositoryStub{checkResult: &backup.CheckResult{OK: true, Mode: "full"}}
	s3 := &integrityRepositoryStub{checkResult: &backup.CheckResult{OK: false, Mode: "full", Error: "missing pack file referenced by index"}}
	client := &integrityClientStub{}
	created, err := NewBackupIntegrityJob(map[string]interface{}{"server_id": "server-1", "mode": "full"}, server.NewEmptyManager(nil), client)
	require.NoError(t, err)
	job := created.(*BackupIntegrityJob)
	job.openRepos = func(context.Context, backup.RusticConfigProvider, string, *log.Entry) ([]backup.IntegrityRepository, []string) {
		return []backup.IntegrityRepository{{Backend: "local", Repo: local}, {Backend: "s3", Repo: s3}}, []string{"unable to inspect configured archive repository"}
	}
	reporter := &integrityProgressStub{}

	value, err := job.Execute(context.Background(), reporter)
	require.NoError(t, err)
	result := value.(map[string]interface{})
	require.Equal(t, "error", result["status"])
	require.Equal(t, "error", result["integrity_status"])
	require.Equal(t, "full", result["mode"])
	require.Equal(t, 2, result["repositories_checked"])
	require.Contains(t, result["error"], "unable to inspect configured archive repository")
	require.Contains(t, result["error"], "s3: missing pack file referenced by index")
	require.Equal(t, result["error"], result["integrity_error"])
	require.Len(t, local.checkOpts, 1)
	require.Equal(t, 100, local.checkOpts[0].ReadDataSubsetPercent)
	require.Len(t, s3.checkOpts, 1, "a failure in one backend must not skip another configured backend")
	require.Equal(t, 1, local.closed)
	require.Equal(t, 1, s3.closed)
	require.Equal(t, "server-1", client.reportServer)
	require.Len(t, client.reports, 1)
	require.Equal(t, "error", client.reports[0].Status)
	require.NotEmpty(t, reporter.progress)
}

func TestBackupIntegrityJobReportsHealthyAndSurfacesCallbackFailure(t *testing.T) {
	repository := &integrityRepositoryStub{checkResult: &backup.CheckResult{OK: true, Mode: "subset-5"}}
	client := &integrityClientStub{reportErr: stderrors.New("panel unavailable")}
	created, err := NewBackupIntegrityJob(map[string]interface{}{"server_id": "server-1", "mode": "subset-5"}, server.NewEmptyManager(nil), client)
	require.NoError(t, err)
	job := created.(*BackupIntegrityJob)
	job.openRepos = func(context.Context, backup.RusticConfigProvider, string, *log.Entry) ([]backup.IntegrityRepository, []string) {
		return []backup.IntegrityRepository{{Backend: "s3", Repo: repository}}, nil
	}

	value, err := job.Execute(context.Background(), &integrityProgressStub{})
	require.ErrorContains(t, err, "failed to report backup integrity status to panel")
	result := value.(map[string]interface{})
	require.Equal(t, "ok", result["status"])
	require.Equal(t, "ok", result["integrity_status"])
	require.Equal(t, 5, repository.checkOpts[0].ReadDataSubsetPercent)
	require.Equal(t, 1, repository.closed)
}

func TestBackupIntegrityJobFailsClosedWhenNoRepositoryCanBeInspected(t *testing.T) {
	client := &integrityClientStub{}
	created, err := NewBackupIntegrityJob(map[string]interface{}{"server_id": "server-1", "mode": "index"}, server.NewEmptyManager(nil), client)
	require.NoError(t, err)
	job := created.(*BackupIntegrityJob)
	job.openRepos = func(context.Context, backup.RusticConfigProvider, string, *log.Entry) ([]backup.IntegrityRepository, []string) {
		return nil, nil
	}

	value, err := job.Execute(context.Background(), &integrityProgressStub{})
	require.NoError(t, err)
	result := value.(map[string]interface{})
	require.Equal(t, "error", result["status"])
	require.Equal(t, "error", result["integrity_status"])
	require.Contains(t, result["error"], "no rustic repositories configured")
	require.Equal(t, "error", client.reports[0].Status)
}

func TestBackupIntegrityJobWaitsForRepositoryLeaseAndHonorsCancellation(t *testing.T) {
	serverManager := server.NewEmptyManager(nil)
	held := serverManager.AcquireBackupLease("server-1")
	defer held.Release()

	client := &integrityClientStub{}
	created, err := NewBackupIntegrityJob(map[string]interface{}{"server_id": "server-1", "mode": "index"}, serverManager, client)
	require.NoError(t, err)
	job := created.(*BackupIntegrityJob)
	openerCalled := false
	job.openRepos = func(context.Context, backup.RusticConfigProvider, string, *log.Entry) ([]backup.IntegrityRepository, []string) {
		openerCalled = true
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()

	_, err = job.Execute(ctx, &integrityProgressStub{})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.False(t, openerCalled, "repository configuration must not be opened before the backup lease is acquired")
	require.Empty(t, client.reports)
}

func TestOpenBackupIntegrityRepositoriesDoesNotHideConfigurationFailures(t *testing.T) {
	client := &integrityClientStub{configErrs: map[string]error{
		"local": stderrors.New("panel unavailable"),
		"s3":    stderrors.New("panel unavailable"),
	}}
	repositories, failures := backup.OpenIntegrityRepositories(context.Background(), client, "server-1", log.WithField("test", true))
	require.Empty(t, repositories)
	require.Len(t, failures, 2)

	empty := &integrityClientStub{configs: map[string]remote.RusticBackupRequest{}}
	repositories, failures = backup.OpenIntegrityRepositories(context.Background(), empty, "server-1", log.WithField("test", true))
	require.Empty(t, repositories)
	require.Empty(t, failures)
}

func TestBackupIntegrityJobRecoveryIsReadOnlyAndRetrySafe(t *testing.T) {
	job := &BackupIntegrityJob{serverID: "server-1", mode: "index", subsetPercent: 0}
	decision, err := job.RecoverOperation(context.Background(), nil)
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)
	require.NoError(t, decision.Validate())

	decision, err = job.RecoverOperation(context.Background(), &OperationCheckpoint{})
	require.NoError(t, err)
	require.Equal(t, RecoveryFailed, decision.Disposition)
	require.NoError(t, decision.Validate())
}

func TestInterruptedBackupIntegrityJobRetriesAfterManagerRestart(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "jobs.json")
	now := time.Now().UTC()
	state := persistedState{
		Version: stateVersion,
		Jobs: []persistedJob{{
			ID: "integrity-job-1", Type: backupIntegrityJobType, ServerID: "server-1",
			Data:   map[string]interface{}{"server_id": "server-1", "mode": "index"},
			Status: StatusRunning, Message: "Job executing", CreatedAt: now, UpdatedAt: now,
		}},
		Idempotency: map[string]idempotencyRecord{}, Outbox: map[string]*outboxRecord{},
	}
	contents, err := json.Marshal(state)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(statePath, contents, 0o600))

	repository := &integrityRepositoryStub{checkResult: &backup.CheckResult{OK: true, Mode: "index"}}
	client := &integrityClientStub{}
	manager := NewManager(1)
	require.NoError(t, manager.SetStatePath(statePath))
	manager.RegisterJobType(backupIntegrityJobType, func(data map[string]interface{}) (Job, error) {
		created, err := NewBackupIntegrityJob(data, server.NewEmptyManager(nil), client)
		if err != nil {
			return nil, err
		}
		created.(*BackupIntegrityJob).openRepos = func(context.Context, backup.RusticConfigProvider, string, *log.Entry) ([]backup.IntegrityRepository, []string) {
			return []backup.IntegrityRepository{{Backend: "local", Repo: repository}}, nil
		}
		return created, nil
	})
	require.NoError(t, manager.LoadState())
	manager.Start()
	t.Cleanup(manager.Stop)

	completed := waitForStatus(t, manager, "integrity-job-1", StatusCompleted)
	require.Equal(t, "ok", completed.Result.(map[string]interface{})["status"])
	require.Len(t, repository.checkOpts, 1, "recovery should requeue exactly one read-only execution")
	require.Len(t, client.reports, 1)
}

func TestSetupJobsRegistersBackupIntegrity(t *testing.T) {
	cfg, err := elytraconfig.NewAtPath(t.TempDir() + "/config.yml")
	require.NoError(t, err)
	cfg.Token.Token = "integrity-test-token"
	cfg.System.Backups.Rustic.IntegrityCheckTimeout = -1
	elytraconfig.Set(cfg)

	manager := NewManager(0)
	SetupJobs(manager, server.NewEmptyManager(nil), nil)
	jobID, err := manager.CreateJobWithRequestID(backupIntegrityJobType, map[string]interface{}{
		"server_id": "server-1", "mode": "index",
	}, "integrity-registration")
	require.NoError(t, err)
	instance, exists := manager.GetJob(jobID)
	require.True(t, exists)
	require.Equal(t, backupIntegrityJobType, instance.Job.GetType())
	manager.mu.Lock()
	registeredJob := manager.jobs[jobID].job.(*managedJob).delegate.(*BackupIntegrityJob)
	manager.mu.Unlock()
	require.Equal(t, defaultBackupIntegrityTimeout, registeredJob.executionTimeout)
}

func TestBackupIntegrityFailureMessagesDoNotIncludeConfigurationErrors(t *testing.T) {
	secret := "secret-access-key-value"
	client := &integrityClientStub{configErrs: map[string]error{
		"local": stderrors.New("request failed with " + secret),
		"s3":    stderrors.New("request failed with " + secret),
	}}
	created, err := NewBackupIntegrityJob(map[string]interface{}{"server_id": "server-1", "mode": "index"}, server.NewEmptyManager(nil), client)
	require.NoError(t, err)
	value, err := created.Execute(context.Background(), &integrityProgressStub{})
	require.NoError(t, err)
	result := value.(map[string]interface{})
	require.NotContains(t, result["error"], secret)
	require.True(t, strings.Contains(result["error"].(string), "unable to inspect configured"))
}
