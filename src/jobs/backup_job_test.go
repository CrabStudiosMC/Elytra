package jobs

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"emperror.dev/errors"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/backup"
	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
	"github.com/stretchr/testify/require"
)

func TestSnapshotLookupIsMissingRequiresTypedNotFound(t *testing.T) {
	require.True(t, snapshotLookupIsMissing(errors.Wrap(backup.ErrSnapshotNotFound, "lookup failed")))
	require.False(t, snapshotLookupIsMissing(fmt.Errorf("failed to get snapshot: exit status 1")))
	require.False(t, snapshotLookupIsMissing(fmt.Errorf("S3 authentication failed: exit status 1")))
}

func TestDeleteAllOpensConfiguredS3RepositoryWithEmptyRepositoryPath(t *testing.T) {
	panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("type") == "local" {
			_, _ = fmt.Fprint(w, `{"backup_type":"local","repository_password":"","repository_path":""}`)
			return
		}
		_, _ = fmt.Fprint(w, `{
			"backup_type":"s3",
			"repository_password":"password",
			"repository_path":"",
			"s3_credentials":{
				"bucket":"historical-bucket",
				"region":"eu-west-2",
				"endpoint":"https://s3.example.test",
				"access_key_id":"key",
				"secret_access_key":"secret",
				"force_path_style":true
			}
		}`)
	}))
	defer panel.Close()

	job := &BackupDeleteAllJob{client: remote.New(panel.URL, remote.WithHttpClient(panel.Client()))}
	repositories, err := job.openDeleteAllRepositories(context.Background(), "server-id")
	require.NoError(t, err)
	defer func() {
		for _, repository := range repositories {
			_ = repository.repo.Close()
		}
	}()
	require.Len(t, repositories, 1)
	require.Equal(t, "s3", repositories[0].backupType)
	require.Equal(t, string(backup.RusticS3Adapter), repositories[0].evidence.Adapter)
}

func TestDeleteAllConstructorRejectsMalformedOrLegacyBackupRows(t *testing.T) {
	base := func(backups interface{}) map[string]interface{} {
		return map[string]interface{}{
			"server_id": "server-1",
			"backups":   backups,
		}
	}

	_, err := NewBackupDeleteAllJob(base("not-an-array"), nil, nil)
	require.ErrorContains(t, err, "backups must be an array")

	_, err = NewBackupDeleteAllJob(base([]interface{}{"not-an-object"}), nil, nil)
	require.ErrorContains(t, err, "backup 0 must be an object")

	_, err = NewBackupDeleteAllJob(base([]interface{}{map[string]interface{}{
		"uuid": "backup-1", "adapter": "wings", "snapshot_id": nil,
	}}), nil, nil)
	require.ErrorContains(t, err, "unsupported adapter")

	job, err := NewBackupDeleteAllJob(base([]interface{}{map[string]interface{}{
		"uuid": "backup-1", "adapter": "rustic_s3", "snapshot_id": "invalid",
	}}), nil, nil)
	require.NoError(t, err, "authoritative prefix deletion must not be blocked by a historical snapshot ID format")
	require.NoError(t, job.Validate())

	job, err = NewBackupDeleteAllJob(base([]interface{}{map[string]interface{}{
		"uuid": "failed-backup", "adapter": "rustic_s3", "snapshot_id": nil,
	}}), nil, nil)
	require.NoError(t, err, "a null snapshot ID represents an already-absent failed backup")
	require.NoError(t, job.Validate())

	job, err = NewBackupDeleteAllJob(map[string]interface{}{"server_id": "server-1"}, nil, nil)
	require.NoError(t, err, "an empty repository can be destroyed after its last Panel row was removed")
	require.NoError(t, job.Validate())

	configured, err := NewBackupDeleteAllJob(map[string]interface{}{"server_id": "server-1"}, nil, nil, 37*time.Second)
	require.NoError(t, err)
	require.Equal(t, 37*time.Second, configured.(*BackupDeleteAllJob).executionTimeout)
}

func TestDeleteAllRequiresEveryReferencedAdapterToBeConfigured(t *testing.T) {
	rows := []map[string]interface{}{{"uuid": "backup-1", "adapter": "rustic_s3", "snapshot_id": nil}}
	repositories := []deleteAllRepository{{evidence: RusticRepositoryEvidence{Adapter: "rustic_local"}}}

	require.ErrorContains(t, validateDeleteAllRepositoryCoverage(rows, repositories), "rustic_s3 backups exist")
	repositories = append(repositories, deleteAllRepository{evidence: RusticRepositoryEvidence{Adapter: "rustic_s3"}})
	require.NoError(t, validateDeleteAllRepositoryCoverage(rows, repositories))
	require.ErrorContains(t, validateDeleteAllRepositoryCoverage(nil, nil), "no Rustic repository is configured")
	require.NoError(t, validateDeleteAllRepositoryCoverage(nil, repositories), "an empty Panel row set still purges configured repositories")
}

func TestBulkDeleteConstructorRejectsMalformedOrInvalidSnapshotEntries(t *testing.T) {
	base := func(backups []interface{}) map[string]interface{} {
		return map[string]interface{}{
			"server_id": "server-1",
			"groups": []interface{}{map[string]interface{}{
				"adapter_type": "rustic_s3",
				"backups":      backups,
			}},
		}
	}

	_, err := NewBackupBulkDeleteJob(base([]interface{}{map[string]interface{}{
		"backup_uuid": "backup-1", "snapshot_id": "not-a-snapshot",
	}}), nil, nil)
	require.ErrorContains(t, err, "snapshot_id is invalid")

	_, err = NewBackupBulkDeleteJob(base([]interface{}{"not-an-object"}), nil, nil)
	require.ErrorContains(t, err, "must be an object")

	job, err := NewBackupBulkDeleteJob(base([]interface{}{map[string]interface{}{
		"backup_uuid": "failed-backup", "snapshot_id": "",
	}}), nil, nil)
	require.NoError(t, err, "an empty snapshot ID represents an already-absent failed backup")
	require.NoError(t, job.Validate())
}

func TestBackupJobsAcceptHistoricalCanonicalUUIDSnapshotIdentifiers(t *testing.T) {
	identifier := "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	base := map[string]interface{}{
		"server_id": "server-1", "backup_uuid": identifier,
		"adapter_type": "rustic_s3", "snapshot_id": identifier,
	}

	deleteJob, err := NewBackupDeleteJob(base, nil, nil)
	require.NoError(t, err)
	require.NoError(t, deleteJob.Validate())

	restoreJob, err := NewBackupRestoreJob(base, nil, nil)
	require.NoError(t, err)
	require.NoError(t, restoreJob.Validate())

	bulkJob, err := NewBackupBulkDeleteJob(map[string]interface{}{
		"server_id": "server-1",
		"groups": []interface{}{map[string]interface{}{
			"adapter_type": "rustic_s3",
			"backups": []interface{}{map[string]interface{}{
				"backup_uuid": identifier, "snapshot_id": identifier,
			}},
		}},
	}, nil, nil)
	require.NoError(t, err)
	require.NoError(t, bulkJob.Validate())

	uppercase := strings.ToUpper(identifier)
	invalid := map[string]interface{}{
		"server_id": "server-1", "backup_uuid": identifier,
		"adapter_type": "rustic_s3", "snapshot_id": uppercase,
	}
	deleteJob, err = NewBackupDeleteJob(invalid, nil, nil)
	require.NoError(t, err)
	require.Error(t, deleteJob.Validate())
	restoreJob, err = NewBackupRestoreJob(invalid, nil, nil)
	require.NoError(t, err)
	require.Error(t, restoreJob.Validate())
}

type jobRepositoryStub struct {
	snapshots  []*backup.Snapshot
	listErr    error
	lastFilter map[string]string
}

func (r *jobRepositoryStub) Initialize(context.Context) error { return nil }
func (r *jobRepositoryStub) Exists(context.Context) (bool, error) {
	return true, nil
}
func (r *jobRepositoryStub) Info(context.Context) (*backup.RepositoryInfo, error) {
	return &backup.RepositoryInfo{}, nil
}
func (r *jobRepositoryStub) CreateSnapshot(context.Context, string, map[string]string, string) (*backup.Snapshot, error) {
	return nil, nil
}
func (r *jobRepositoryStub) GetSnapshot(context.Context, string) (*backup.Snapshot, error) {
	return nil, backup.ErrSnapshotNotFound
}
func (r *jobRepositoryStub) ListSnapshots(_ context.Context, filter map[string]string) ([]*backup.Snapshot, error) {
	r.lastFilter = filter
	return r.snapshots, r.listErr
}
func (r *jobRepositoryStub) DeleteSnapshot(context.Context, string) error { return nil }
func (r *jobRepositoryStub) DeleteSnapshots(context.Context, []string) error {
	return nil
}
func (r *jobRepositoryStub) RestoreSnapshot(context.Context, string, string, string) error {
	return nil
}
func (r *jobRepositoryStub) GetRepositorySize(context.Context) (int64, error) {
	return 0, nil
}
func (r *jobRepositoryStub) GetSnapshotSizes(context.Context) (map[string]int64, error) {
	return nil, nil
}
func (r *jobRepositoryStub) Destroy(context.Context) error { return nil }
func (r *jobRepositoryStub) Check(context.Context, backup.CheckOptions) (*backup.CheckResult, error) {
	return &backup.CheckResult{OK: true}, nil
}
func (r *jobRepositoryStub) Prune(context.Context) error { return nil }
func (r *jobRepositoryStub) Close() error                { return nil }

func TestObserveRusticCreateBindsExactIdentityTags(t *testing.T) {
	repository := &jobRepositoryStub{snapshots: []*backup.Snapshot{
		{
			ID: strings.Repeat("b", 64), BackupUUID: "older-backup", Size: 41,
			Tags: map[string]string{"server_uuid": "server-1", "type": "server_backup"}, Paths: []string{"/srv/server-1"},
		},
		{
			ID: strings.Repeat("a", 64), BackupUUID: "backup-1", Size: 42,
			Tags: map[string]string{"server_uuid": "server-1", "type": "server_backup"}, Paths: []string{"/srv/server-1"},
		},
	}}
	evidence := RusticCreateEvidence{ServerID: "server-1", BackupUUID: "backup-1", Adapter: "rustic_s3", SourcePath: "/srv/server-1"}

	observed, err := observeRusticCreate(context.Background(), repository, evidence)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"server_uuid": "server-1", "backup_uuid": "backup-1", "type": "server_backup"}, repository.lastFilter)
	require.Len(t, observed, 1)
	require.Equal(t, "backup-1", observed[0].BackupUUID, "repository filter false positives must not reach create reconciliation")
	decision, err := ReconcileRusticCreate(evidence, observed)
	require.NoError(t, err)
	require.Equal(t, RecoveryCompleted, decision.Disposition)
	require.Equal(t, strings.Repeat("a", 64), decision.Result["snapshot_id"])
}

func TestObserveRusticCreateDoesNotTurnRepositoryFailureIntoNoMatch(t *testing.T) {
	queryErr := errors.New("authenticated repository query failed")
	repository := &jobRepositoryStub{listErr: queryErr}
	evidence := RusticCreateEvidence{ServerID: "server-1", BackupUUID: "backup-1", Adapter: "rustic_s3", SourcePath: "/srv/server-1"}

	observed, err := observeRusticCreate(context.Background(), repository, evidence)
	require.Nil(t, observed)
	require.ErrorIs(t, err, queryErr)
}

func TestRepositoryRecoveryFingerprintExcludesRotatingSecrets(t *testing.T) {
	first := remote.RusticBackupRequest{
		RepositoryPath: "bucket/prefix/server-1", RepositoryPassword: "password-one",
		S3Credentials: &remote.S3Credentials{Endpoint: "https://s3.example", Bucket: "bucket", Region: "region", AccessKeyID: "key-one", SecretAccessKey: "secret-one", SessionToken: "token-one", ForcePathStyle: true},
	}
	second := first
	second.RepositoryPassword = "password-two"
	credentials := *first.S3Credentials
	credentials.AccessKeyID = "key-two"
	credentials.SecretAccessKey = "secret-two"
	credentials.SessionToken = "token-two"
	credentials.ReadEndpoint = "https://different-reader.example"
	second.S3Credentials = &credentials

	require.Equal(t, repositoryRecoveryFingerprint("server-1", "s3", first), repositoryRecoveryFingerprint("server-1", "s3", second))
	second.RepositoryPath = "bucket/other/server-1"
	require.NotEqual(t, repositoryRecoveryFingerprint("server-1", "s3", first), repositoryRecoveryFingerprint("server-1", "s3", second))
}

func TestBackupCreateRecoveryWithoutCheckpointIsSafeToRequeue(t *testing.T) {
	job := &BackupCreateJob{serverID: "server-1", backupUUID: "backup-1", adapterType: "rustic_s3"}
	decision, err := job.RecoverOperation(context.Background(), nil)
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)
}

func TestBackupRestoreRecoveryWithoutCheckpointIsSafeToRequeue(t *testing.T) {
	job := &BackupRestoreJob{
		serverID: "server-1", backupUUID: "backup-1", snapshotID: strings.Repeat("a", 64), adapterType: "rustic_s3",
	}
	decision, err := job.RecoverOperation(context.Background(), nil)
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)
}

type restoreDurableReporterStub struct {
	checkpoint OperationCheckpoint
	result     map[string]interface{}
}

func (*restoreDurableReporterStub) ReportProgress(int, string)  {}
func (*restoreDurableReporterStub) ReportStatus(Status, string) {}
func (r *restoreDurableReporterStub) PrepareOperation(checkpoint OperationCheckpoint) error {
	if err := checkpoint.Validate(); err != nil {
		return err
	}
	r.checkpoint = checkpoint
	return nil
}
func (r *restoreDurableReporterStub) CommitOperation(result map[string]interface{}) error {
	r.result = result
	return nil
}

func TestBackupRestoreRecorderPersistsNonSecretEvidenceAndStructuredResult(t *testing.T) {
	job := &BackupRestoreJob{
		serverID: "server-1", backupUUID: "backup-1", snapshotID: strings.Repeat("a", 64), adapterType: "rustic_s3", truncateDirectory: true,
	}
	reporter := &restoreDurableReporterStub{}
	recorder := &backupRestoreOperationRecorder{job: job, durable: reporter, result: job.successfulRestoreResult()}
	operation := server.RusticRestoreOperation{
		LivePath: "/srv/server-1", StagePath: "/srv/.server-1.restore-test",
		LiveIdentity: serverfs.DirectoryIdentity{Device: 1, Inode: 10}, StageIdentity: serverfs.DirectoryIdentity{Device: 1, Inode: 20},
		WasSuspended: true, TruncateDirectory: true,
	}
	require.NoError(t, recorder.PrepareRusticRestore(operation))
	require.Equal(t, OperationRusticRestore, reporter.checkpoint.Kind)
	require.Equal(t, operation.LiveIdentity, reporter.checkpoint.Restore.LiveIdentity)
	require.Equal(t, operation.StageIdentity, reporter.checkpoint.Restore.StageIdentity)
	require.Equal(t, "backup-1", reporter.checkpoint.Restore.BackupUUID)
	require.True(t, reporter.checkpoint.Restore.WasSuspended)
	require.NoError(t, recorder.CommitRusticRestore())
	require.Equal(t, map[string]interface{}{"restored": true, "type": "rustic_s3", "successful": true}, reporter.result)
}

func TestBackupJobsRecoverCommittedStructuredResultsBeforeDependencies(t *testing.T) {
	now := time.Now().UTC()
	structured := map[string]interface{}{
		"successful": true,
		"backups":    []map[string]interface{}{{"backup_uuid": "backup-1", "successful": true}},
	}
	commit := func(checkpoint OperationCheckpoint) *OperationCheckpoint {
		committed, err := checkpoint.WithCommittedResult(structured, now.Add(time.Second))
		require.NoError(t, err)
		return &committed
	}

	tests := []struct {
		name    string
		recover func() (RecoveryDecision, error)
	}{
		{
			name: "create",
			recover: func() (RecoveryDecision, error) {
				checkpoint := preparedCheckpoint(OperationRusticCreate, now)
				checkpoint.Create = &RusticCreateEvidence{ServerID: "server-1", BackupUUID: "backup-1", Adapter: "rustic_s3", SourcePath: "/srv/server-1"}
				return (&BackupCreateJob{serverID: "server-1", backupUUID: "backup-1", adapterType: "rustic_s3"}).RecoverOperation(context.Background(), commit(checkpoint))
			},
		},
		{
			name: "delete",
			recover: func() (RecoveryDecision, error) {
				checkpoint := preparedCheckpoint(OperationRusticDelete, now)
				checkpoint.Delete = &RusticDeleteEvidence{ServerID: "server-1", BackupUUID: "backup-1", SnapshotID: strings.Repeat("a", 64), Adapter: "rustic_s3"}
				return (&BackupDeleteJob{serverID: "server-1", backupUUID: "backup-1", snapshotID: strings.Repeat("a", 64), adapterType: "rustic_s3"}).RecoverOperation(context.Background(), commit(checkpoint))
			},
		},
		{
			name: "restore",
			recover: func() (RecoveryDecision, error) {
				checkpoint := preparedCheckpoint(OperationRusticRestore, now)
				checkpoint.Restore = &RusticRestoreEvidence{
					ServerID: "server-1", BackupUUID: "backup-1", SnapshotID: strings.Repeat("a", 64), Adapter: "rustic_s3",
					LivePath: "/srv/server-1", StagePath: "/srv/.server-1.restore-test",
					LiveIdentity: serverfs.DirectoryIdentity{Device: 1, Inode: 10}, StageIdentity: serverfs.DirectoryIdentity{Device: 1, Inode: 20},
				}
				return (&BackupRestoreJob{serverID: "server-1", backupUUID: "backup-1", snapshotID: strings.Repeat("a", 64), adapterType: "rustic_s3"}).RecoverOperation(context.Background(), commit(checkpoint))
			},
		},
		{
			name: "bulk delete",
			recover: func() (RecoveryDecision, error) {
				groups := []bulkDeleteGroup{{adapterType: "rustic_s3", backups: []bulkDeleteBackup{{backupUUID: "backup-1", snapshotID: strings.Repeat("a", 64)}}}}
				checkpoint := preparedCheckpoint(OperationRusticBulkDelete, now)
				checkpoint.BulkDelete = &RusticBulkDeleteEvidence{ServerID: "server-1", Groups: bulkDeleteRecoveryGroups(groups)}
				return (&BackupBulkDeleteJob{serverID: "server-1", groups: groups}).RecoverOperation(context.Background(), commit(checkpoint))
			},
		},
		{
			name: "delete all",
			recover: func() (RecoveryDecision, error) {
				checkpoint := preparedCheckpoint(OperationRusticDeleteAll, now)
				checkpoint.DeleteAll = &RusticDeleteAllEvidence{ServerID: "server-1", BackupCount: 0}
				return (&BackupDeleteAllJob{serverID: "server-1"}).RecoverOperation(context.Background(), commit(checkpoint))
			},
		},
		{
			name: "prune",
			recover: func() (RecoveryDecision, error) {
				checkpoint := preparedCheckpoint(OperationRusticPrune, now)
				checkpoint.Prune = &RusticPruneEvidence{ServerID: "server-1", Adapter: "rustic_local"}
				return (&BackupPruneJob{serverID: "server-1", adapterType: "rustic_local"}).RecoverOperation(context.Background(), commit(checkpoint))
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			decision, err := tc.recover()
			require.NoError(t, err)
			require.Equal(t, RecoveryCompleted, decision.Disposition)
			require.Equal(t, true, decision.Result["successful"])
			require.Len(t, decision.Result["backups"], 1)
		})
	}
}
