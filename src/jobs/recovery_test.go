package jobs

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/backup"
	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

func snapshotHash() string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(uuid.NewString())))
}

func TestOperationCheckpointRequiresOneTypedPayloadAndCopiesResults(t *testing.T) {
	now := time.Now().UTC()
	cp := OperationCheckpoint{
		Version: operationCheckpointVersion, Kind: OperationRusticDelete, Phase: OperationPrepared,
		PreparedAt: now, UpdatedAt: now,
		Delete: &RusticDeleteEvidence{ServerID: uuid.NewString(), BackupUUID: uuid.NewString(), SnapshotID: snapshotHash(), Adapter: "rustic_local"},
	}
	details := map[string]any{"count": 1}
	committed, err := cp.WithCommittedResult(map[string]any{"details": details}, now)
	require.NoError(t, err)
	details["count"] = 2
	require.Equal(t, float64(1), committed.Result["details"].(map[string]any)["count"])

	cp.Create = &RusticCreateEvidence{}
	require.ErrorContains(t, cp.Validate(), "exactly one evidence payload")
}

func TestCommittedJobsRecoverWithoutExternalDependencies(t *testing.T) {
	serverID, backupID, snapshot := uuid.NewString(), uuid.NewString(), snapshotHash()
	adapter := "rustic_s3"
	groups := []bulkDeleteGroup{{adapterType: adapter, backups: []bulkDeleteBackup{{backupUUID: backupID, snapshotID: snapshot}}}}
	// Leave the client and server manager unset. A committed job must replay
	// its persisted result before touching either external dependency.
	check := func(job RecoverableJob, cp OperationCheckpoint) {
		t.Helper()
		now := time.Now().UTC()
		cp.Version, cp.Phase, cp.PreparedAt, cp.UpdatedAt = operationCheckpointVersion, OperationPrepared, now, now
		result := map[string]any{"successful": true, "backups": []any{map[string]any{"backup_uuid": backupID}}}
		committed, err := cp.WithCommittedResult(result, now)
		require.NoError(t, err, cp.Kind)
		decision, err := job.RecoverOperation(t.Context(), &committed)
		require.NoError(t, err, cp.Kind)
		require.Equal(t, RecoveryCompleted, decision.Disposition, cp.Kind)
		require.Equal(t, result, decision.Result, cp.Kind)
	}
	check(&BackupCreateJob{serverID: serverID, backupUUID: backupID, adapterType: adapter},
		OperationCheckpoint{
			Kind:   OperationRusticCreate,
			Create: &RusticCreateEvidence{ServerID: serverID, BackupUUID: backupID, Adapter: adapter, SourcePath: t.TempDir()},
		})
	check(&BackupDeleteJob{serverID: serverID, backupUUID: backupID, snapshotID: snapshot, adapterType: adapter},
		OperationCheckpoint{
			Kind:   OperationRusticDelete,
			Delete: &RusticDeleteEvidence{ServerID: serverID, BackupUUID: backupID, SnapshotID: snapshot, Adapter: adapter},
		})
	check(&BackupBulkDeleteJob{serverID: serverID, groups: groups},
		OperationCheckpoint{
			Kind:       OperationRusticBulkDelete,
			BulkDelete: &RusticBulkDeleteEvidence{ServerID: serverID, Groups: bulkDeleteRecoveryGroups(groups)},
		})
	check(&BackupDeleteAllJob{serverID: serverID},
		OperationCheckpoint{
			Kind:      OperationRusticDeleteAll,
			DeleteAll: &RusticDeleteAllEvidence{ServerID: serverID},
		})
	check(&BackupPruneJob{serverID: serverID, adapterType: adapter},
		OperationCheckpoint{
			Kind:  OperationRusticPrune,
			Prune: &RusticPruneEvidence{ServerID: serverID, Adapter: adapter},
		})
}

func TestRecoveryWithoutMutationCheckpoint(t *testing.T) {
	for _, job := range []RecoverableJob{
		&BackupCreateJob{}, &BackupRestoreJob{}, &BackupPruneJob{serverID: uuid.NewString(), adapterType: "rustic_s3"},
	} {
		decision, err := job.RecoverOperation(t.Context(), nil)
		require.NoError(t, err)
		require.Equal(t, RecoveryRetrySafe, decision.Disposition)
		require.NoError(t, decision.Validate())
	}
	require.Error(t, (RecoveryDecision{Disposition: RecoveryCompleted}).Validate())
	require.Error(t, (RecoveryDecision{Disposition: RecoveryUnresolved}).Validate())
}

type snapshotListing struct {
	backup.Repository
	snapshots []*backup.Snapshot
	err       error
	filter    map[string]string
}

func (r *snapshotListing) ListSnapshots(_ context.Context, filter map[string]string) ([]*backup.Snapshot, error) {
	r.filter = filter
	return r.snapshots, r.err
}

func TestCreateRecoveryRequiresAnUnambiguousSnapshot(t *testing.T) {
	id, backupID, path := uuid.NewString(), uuid.NewString(), t.TempDir()
	evidence := RusticCreateEvidence{ServerID: id, BackupUUID: backupID, SourcePath: path, Adapter: "rustic_s3"}
	exact := backup.Snapshot{
		ID: snapshotHash(), BackupUUID: backupID, Size: 42, Paths: []string{path},
		Tags: map[string]string{"server_uuid": id, "type": "server_backup"},
	}
	otherBackup, otherPath, otherServer := exact, exact, exact
	otherBackup.BackupUUID = uuid.NewString()
	otherPath.Paths = []string{t.TempDir()}
	otherServer.Tags = map[string]string{"server_uuid": uuid.NewString(), "type": "server_backup"}
	repo := &snapshotListing{snapshots: []*backup.Snapshot{&otherBackup, &otherPath, &otherServer, &exact}}
	matches, err := observeRusticCreate(t.Context(), repo, evidence)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"server_uuid": id, "backup_uuid": backupID, "type": "server_backup"}, repo.filter)
	require.Len(t, matches, 1)
	decision, err := ReconcileRusticCreate(evidence, matches)
	require.NoError(t, err)
	require.Equal(t, RecoveryCompleted, decision.Disposition)
	require.Equal(t, exact.ID, decision.Result["snapshot_id"])
	require.Equal(t, exact.Size, decision.Result["size"])
	require.Len(t, decision.Result["checksum"], 40)

	repo.err = errors.New("listing failed")
	_, err = observeRusticCreate(t.Context(), repo, evidence)
	require.ErrorIs(t, err, repo.err)
	duplicate, malformed := matches[0], matches[0]
	duplicate.ID = snapshotHash()
	malformed.ID = backupID // Historical UUIDs are references, never canonical Rustic hashes.
	for _, ambiguous := range [][]RusticSnapshotObservation{{matches[0], duplicate}, {malformed}} {
		decision, err := ReconcileRusticCreate(evidence, ambiguous)
		require.NoError(t, err)
		require.Equal(t, RecoveryUnresolved, decision.Disposition)
	}
	decision, err = ReconcileRusticCreate(evidence, nil)
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)
}

func TestReconcileRusticDeleteOnlyCompletesAfterCleanAbsence(t *testing.T) {
	evidence := RusticDeleteEvidence{ServerID: uuid.NewString(), BackupUUID: uuid.NewString(), SnapshotID: snapshotHash(), Adapter: "rustic_s3"}
	decision, err := ReconcileRusticDelete(evidence, true)
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)

	decision, err = ReconcileRusticDelete(evidence, false)
	require.NoError(t, err)
	require.Equal(t, RecoveryCompleted, decision.Disposition)
	require.Equal(t, true, decision.Result["already_deleted"])
}

func TestBulkDeleteRecoveryRequiresCompleteObservations(t *testing.T) {
	hash, legacy := snapshotHash(), uuid.NewString()
	evidence := RusticBulkDeleteEvidence{ServerID: uuid.NewString(), Groups: []RusticDeleteGroupEvidence{{
		Adapter: "rustic_s3", Backups: []RusticDeleteBackupEvidence{
			{BackupUUID: uuid.NewString(), SnapshotID: hash}, {BackupUUID: legacy, SnapshotID: legacy}, {BackupUUID: uuid.NewString()},
		},
	}}}
	for _, tc := range []struct {
		name     string
		observed map[string]map[string]bool
		want     RecoveryDisposition
	}{
		{"missing repository", nil, RecoveryUnresolved},
		{"missing snapshot", map[string]map[string]bool{"rustic_s3": {hash: false}}, RecoveryUnresolved},
		{"partially deleted", map[string]map[string]bool{"rustic_s3": {hash: false, legacy: true}}, RecoveryRetrySafe},
		{"all absent", map[string]map[string]bool{"rustic_s3": {hash: false, legacy: false}}, RecoveryCompleted},
	} {
		decision, err := ReconcileRusticBulkDelete(evidence, tc.observed)
		require.NoError(t, err, tc.name)
		require.Equal(t, tc.want, decision.Disposition, tc.name)
		if tc.want == RecoveryCompleted {
			require.Equal(t, 3, decision.Result["successful_count"])
			require.Len(t, decision.Result["backups"], 3)
		}
	}
}

func TestDeleteAllRecoveryTracksLocationRatherThanCredentials(t *testing.T) {
	id := uuid.NewString()
	cfg := remote.RusticBackupRequest{
		RepositoryPath: uuid.NewString(), RepositoryPassword: uuid.NewString(),
		S3Credentials: &remote.S3Credentials{
			Bucket: uuid.NewString(), AccessKeyID: uuid.NewString(), SecretAccessKey: uuid.NewString(), SessionToken: uuid.NewString(),
		},
	}
	fingerprint := repositoryRecoveryFingerprint(id, "s3", cfg)
	cfg.RepositoryPassword = uuid.NewString()
	cfg.S3Credentials.AccessKeyID = uuid.NewString()
	cfg.S3Credentials.SecretAccessKey = uuid.NewString()
	cfg.S3Credentials.SessionToken = uuid.NewString()
	cfg.S3Credentials.ReadEndpoint = "https://" + uuid.NewString() + ".invalid"
	require.Equal(t, fingerprint, repositoryRecoveryFingerprint(id, "s3", cfg))

	evidence := RusticDeleteAllEvidence{ServerID: id, Repositories: []RusticRepositoryEvidence{{Adapter: "rustic_s3", ConfigFingerprint: fingerprint}}}
	data, err := json.Marshal(OperationCheckpoint{Kind: OperationRusticDeleteAll, DeleteAll: &evidence})
	require.NoError(t, err)
	for _, field := range []string{"secret_access_key", "repository_password", "session_token"} {
		require.NotContains(t, string(data), field)
	}
	observation := RepositoryRecoveryObservation{Adapter: "rustic_s3", ConfigFingerprint: fingerprint, Exists: true}
	check := func(want RecoveryDisposition) {
		t.Helper()
		decision, err := ReconcileRusticDeleteAll(evidence, map[string]RepositoryRecoveryObservation{"rustic_s3": observation})
		require.NoError(t, err)
		require.Equal(t, want, decision.Disposition)
	}
	check(RecoveryRetrySafe)
	observation.Empty = true
	check(RecoveryCompleted)
	cfg.RepositoryPath = uuid.NewString()
	observation.ConfigFingerprint = repositoryRecoveryFingerprint(id, "s3", cfg)
	check(RecoveryUnresolved)
}

type restoreRecorder struct {
	ProgressReporter
	checkpoint OperationCheckpoint
	result     map[string]any
}

func (r *restoreRecorder) PrepareOperation(cp OperationCheckpoint) error {
	r.checkpoint = cp
	return cp.Validate()
}

func (r *restoreRecorder) CommitOperation(result map[string]any) error {
	r.result = result
	return nil
}

func TestRestoreRecoveryUsesRecordedDirectoryIdentity(t *testing.T) {
	job := &BackupRestoreJob{
		serverID: uuid.NewString(), backupUUID: uuid.NewString(), snapshotID: snapshotHash(),
		adapterType: "rustic_s3", truncateDirectory: true,
	}
	reporter := &restoreRecorder{}
	recorder := backupRestoreOperationRecorder{job: job, durable: reporter, result: job.successfulRestoreResult()}
	root := t.TempDir()
	operation := server.RusticRestoreOperation{
		LivePath: filepath.Join(root, job.serverID), StagePath: filepath.Join(root, "."+job.serverID+".restore-"+uuid.NewString()),
		LiveIdentity: serverfs.DirectoryIdentity{Device: 1, Inode: 10}, StageIdentity: serverfs.DirectoryIdentity{Device: 1, Inode: 20},
		WasSuspended: true, TruncateDirectory: true,
	}
	require.NoError(t, recorder.PrepareRusticRestore(operation))
	require.Equal(t, operation.LiveIdentity, reporter.checkpoint.Restore.LiveIdentity)
	require.Equal(t, operation.StageIdentity, reporter.checkpoint.Restore.StageIdentity)
	require.True(t, reporter.checkpoint.Restore.WasSuspended)
	require.NoError(t, recorder.CommitRusticRestore())
	require.Equal(t, map[string]any{"restored": true, "type": "rustic_s3", "successful": true}, reporter.result)

	committed, err := reporter.checkpoint.WithCommittedResult(reporter.result, time.Now().UTC())
	require.NoError(t, err)
	decision, err := job.RecoverOperation(t.Context(), &committed)
	require.NoError(t, err)
	require.Equal(t, RecoveryCompleted, decision.Disposition)
	require.Equal(t, reporter.result, decision.Result)

	evidence := *reporter.checkpoint.Restore
	live, stage := evidence.LiveIdentity, evidence.StageIdentity
	foreign := serverfs.DirectoryIdentity{Device: 1, Inode: 30}
	check := func(currentLive, currentStage serverfs.DirectoryIdentity, want RecoveryDisposition) {
		t.Helper()
		decision, err := ReconcileRusticRestore(evidence, &currentLive, &currentStage)
		require.NoError(t, err)
		require.Equal(t, want, decision.Disposition)
	}
	check(stage, live, RecoveryVerify)
	check(live, stage, RecoveryRetrySafe)
	check(foreign, stage, RecoveryUnresolved)
}
