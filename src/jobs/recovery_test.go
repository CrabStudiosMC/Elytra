package jobs

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
	"github.com/stretchr/testify/require"
)

func preparedCheckpoint(kind OperationKind, now time.Time) OperationCheckpoint {
	return OperationCheckpoint{Version: operationCheckpointVersion, Kind: kind, Phase: OperationPrepared, PreparedAt: now, UpdatedAt: now}
}

func TestOperationCheckpointRequiresOneTypedEvidencePayload(t *testing.T) {
	now := time.Now().UTC()
	checkpoint := preparedCheckpoint(OperationRusticDelete, now)
	checkpoint.Delete = &RusticDeleteEvidence{
		ServerID: "server-1", BackupUUID: "backup-1", SnapshotID: strings.Repeat("a", 64), Adapter: "rustic_s3",
	}
	require.NoError(t, checkpoint.Validate())

	checkpoint.Create = &RusticCreateEvidence{ServerID: "server-1", BackupUUID: "backup-1", Adapter: "rustic_s3", SourcePath: "/srv/server-1"}
	require.ErrorContains(t, checkpoint.Validate(), "exactly one evidence payload")
}

func TestOperationCheckpointCommitClonesStructuredResult(t *testing.T) {
	now := time.Now().UTC()
	checkpoint := preparedCheckpoint(OperationRusticDelete, now)
	checkpoint.Delete = &RusticDeleteEvidence{
		ServerID: "server-1", BackupUUID: "backup-1", SnapshotID: strings.Repeat("a", 64), Adapter: "rustic_local",
	}
	input := map[string]interface{}{"deleted": true, "details": map[string]interface{}{"count": 1}}
	committed, err := checkpoint.WithCommittedResult(input, now.Add(time.Second))
	require.NoError(t, err)
	input["deleted"] = false
	input["details"].(map[string]interface{})["count"] = 99

	require.Equal(t, OperationCommitted, committed.Phase)
	require.Equal(t, true, committed.Result["deleted"])
	require.Equal(t, float64(1), committed.Result["details"].(map[string]interface{})["count"])

	decision, handled, err := ReconcileCommittedOperation(committed)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, RecoveryCompleted, decision.Disposition)
	require.Equal(t, true, decision.Result["deleted"])
}

func TestOperationCheckpointJSONContainsNoCredentialFields(t *testing.T) {
	now := time.Now().UTC()
	checkpoint := preparedCheckpoint(OperationRusticDeleteAll, now)
	checkpoint.DeleteAll = &RusticDeleteAllEvidence{
		ServerID:     "server-1",
		Repositories: []RusticRepositoryEvidence{{Adapter: "rustic_s3", ConfigFingerprint: strings.Repeat("a", 64)}},
	}
	encoded, err := json.Marshal(checkpoint)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "secret_access_key")
	require.NotContains(t, string(encoded), "repository_password")
	require.NotContains(t, string(encoded), "session_token")
}

func TestRecoveryDecisionValidationKeepsNonterminalOutcomesStructured(t *testing.T) {
	require.NoError(t, (RecoveryDecision{Disposition: RecoveryCompleted, Result: map[string]interface{}{"successful": true}}).Validate())
	require.NoError(t, (RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "safe replay"}).Validate())
	require.Error(t, (RecoveryDecision{Disposition: RecoveryCompleted}).Validate())
	require.Error(t, (RecoveryDecision{Disposition: RecoveryUnresolved}).Validate())
}

func TestReconcileRusticCreateUsesExactStableIdentity(t *testing.T) {
	evidence := RusticCreateEvidence{ServerID: "server-1", BackupUUID: "backup-1", Adapter: "rustic_s3", SourcePath: "/srv/server-1"}
	exact := RusticSnapshotObservation{
		ID: strings.Repeat("a", 64), ServerID: "server-1", BackupUUID: "backup-1", Type: "server_backup",
		Paths: []string{"/srv/server-1"}, Size: 42,
	}
	noise := []RusticSnapshotObservation{
		{ID: strings.Repeat("b", 64), ServerID: "other", BackupUUID: "backup-1", Type: "server_backup", Paths: []string{"/srv/server-1"}},
		{ID: strings.Repeat("c", 64), ServerID: "server-1", BackupUUID: "backup-1", Type: "server_backup", Paths: []string{"/srv/other"}},
	}
	decision, err := ReconcileRusticCreate(evidence, append(noise, exact))
	require.NoError(t, err)
	require.Equal(t, RecoveryCompleted, decision.Disposition)
	require.Equal(t, exact.ID, decision.Result["snapshot_id"])
	require.Equal(t, int64(42), decision.Result["size"])
	require.Len(t, decision.Result["checksum"], 40)
}

func TestReconcileRusticCreateRetriesCleanS3NoMatchButRefusesAmbiguity(t *testing.T) {
	evidence := RusticCreateEvidence{ServerID: "server-1", BackupUUID: "backup-1", Adapter: "rustic_s3", SourcePath: "/srv/server-1"}
	decision, err := ReconcileRusticCreate(evidence, nil)
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)

	one := RusticSnapshotObservation{ID: strings.Repeat("a", 64), ServerID: "server-1", BackupUUID: "backup-1", Type: "server_backup", Paths: []string{"/srv/server-1"}}
	two := one
	two.ID = strings.Repeat("b", 64)
	decision, err = ReconcileRusticCreate(evidence, []RusticSnapshotObservation{one, two})
	require.NoError(t, err)
	require.Equal(t, RecoveryUnresolved, decision.Disposition)

	evidence.Adapter = "rustic_local"
	decision, err = ReconcileRusticCreate(evidence, nil)
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)
}

func TestReconcileRusticDeleteOnlyCompletesAfterCleanAbsence(t *testing.T) {
	evidence := RusticDeleteEvidence{ServerID: "server-1", BackupUUID: "backup-1", SnapshotID: strings.Repeat("a", 64), Adapter: "rustic_s3"}
	decision, err := ReconcileRusticDelete(evidence, true)
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)

	decision, err = ReconcileRusticDelete(evidence, false)
	require.NoError(t, err)
	require.Equal(t, RecoveryCompleted, decision.Disposition)
	require.Equal(t, true, decision.Result["already_deleted"])
}

func TestReconcileRusticBulkDeleteConvergesAfterPartialCommit(t *testing.T) {
	a := strings.Repeat("a", 64)
	b := strings.Repeat("b", 64)
	evidence := RusticBulkDeleteEvidence{ServerID: "server-1", Groups: []RusticDeleteGroupEvidence{{
		Adapter: "rustic_s3",
		Backups: []RusticDeleteBackupEvidence{{BackupUUID: "backup-a", SnapshotID: a}, {BackupUUID: "backup-b", SnapshotID: b}, {BackupUUID: "failed-backup"}},
	}}}

	decision, err := ReconcileRusticBulkDelete(evidence, map[string]map[string]bool{"rustic_s3": {a: false, b: true}})
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)
	require.Contains(t, decision.Reason, "only present targets")

	decision, err = ReconcileRusticBulkDelete(evidence, map[string]map[string]bool{"rustic_s3": {a: true, b: true}})
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)

	decision, err = ReconcileRusticBulkDelete(evidence, map[string]map[string]bool{"rustic_s3": {a: false, b: false}})
	require.NoError(t, err)
	require.Equal(t, RecoveryCompleted, decision.Disposition)
	require.Equal(t, 3, decision.Result["successful_count"])
	require.Len(t, decision.Result["backups"], 3)

	decision, err = ReconcileRusticBulkDelete(evidence, nil)
	require.NoError(t, err)
	require.Equal(t, RecoveryUnresolved, decision.Disposition)

	decision, err = ReconcileRusticBulkDelete(evidence, map[string]map[string]bool{"rustic_s3": {a: false}})
	require.NoError(t, err)
	require.Equal(t, RecoveryUnresolved, decision.Disposition, "an incomplete observation must not imply absence")
}

func TestRecoveryAcceptsHistoricalUUIDReferencesButNotAsRusticSnapshotHashes(t *testing.T) {
	identifier := "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	evidence := RusticBulkDeleteEvidence{ServerID: "server-1", Groups: []RusticDeleteGroupEvidence{{
		Adapter: "rustic_s3",
		Backups: []RusticDeleteBackupEvidence{{BackupUUID: identifier, SnapshotID: identifier}},
	}}}

	decision, err := ReconcileRusticBulkDelete(evidence, map[string]map[string]bool{
		"rustic_s3": {identifier: true},
	})
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)

	create := RusticCreateEvidence{
		ServerID: "server-1", BackupUUID: identifier, Adapter: "rustic_s3", SourcePath: "/srv/server-1",
	}
	decision, err = ReconcileRusticCreate(create, []RusticSnapshotObservation{{
		ID: identifier, ServerID: "server-1", BackupUUID: identifier,
		Type: "server_backup", Paths: []string{"/srv/server-1"},
	}})
	require.NoError(t, err)
	require.Equal(t, RecoveryUnresolved, decision.Disposition, "Rustic create observations must still contain a real snapshot hash")
}

func TestReconcileRusticDeleteAllBindsRepositoryIdentity(t *testing.T) {
	fingerprint := strings.Repeat("a", 64)
	evidence := RusticDeleteAllEvidence{
		ServerID: "server-1", BackupCount: 4,
		Repositories: []RusticRepositoryEvidence{{Adapter: "rustic_s3", ConfigFingerprint: fingerprint}},
	}

	decision, err := ReconcileRusticDeleteAll(evidence, map[string]RepositoryRecoveryObservation{
		"rustic_s3": {Adapter: "rustic_s3", ConfigFingerprint: fingerprint, Exists: true, Empty: false},
	})
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)

	decision, err = ReconcileRusticDeleteAll(evidence, map[string]RepositoryRecoveryObservation{
		"rustic_s3": {Adapter: "rustic_s3", ConfigFingerprint: fingerprint, Exists: true, Empty: true},
	})
	require.NoError(t, err)
	require.Equal(t, RecoveryCompleted, decision.Disposition)

	decision, err = ReconcileRusticDeleteAll(evidence, map[string]RepositoryRecoveryObservation{
		"rustic_s3": {Adapter: "rustic_s3", ConfigFingerprint: strings.Repeat("b", 64), Exists: false, Empty: true},
	})
	require.NoError(t, err)
	require.Equal(t, RecoveryUnresolved, decision.Disposition)
}

func TestReconcileRusticRestoreDelegatesToDirectoryIdentityProof(t *testing.T) {
	evidence := RusticRestoreEvidence{
		ServerID: "server-1", BackupUUID: "backup-1", SnapshotID: strings.Repeat("a", 64), Adapter: "rustic_local",
		LivePath: "/srv/server-1", StagePath: "/srv/.server-1.restore-test",
		LiveIdentity: serverfs.DirectoryIdentity{Device: 1, Inode: 10}, StageIdentity: serverfs.DirectoryIdentity{Device: 1, Inode: 20},
	}

	oldLive := serverfs.DirectoryIdentity{Device: 1, Inode: 10}
	staged := serverfs.DirectoryIdentity{Device: 1, Inode: 20}
	decision, err := ReconcileRusticRestore(evidence, &staged, &oldLive)
	require.NoError(t, err)
	require.Equal(t, RecoveryVerify, decision.Disposition)

	decision, err = ReconcileRusticRestore(evidence, &oldLive, &staged)
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)

	foreign := serverfs.DirectoryIdentity{Device: 1, Inode: 30}
	decision, err = ReconcileRusticRestore(evidence, &foreign, &staged)
	require.NoError(t, err)
	require.Equal(t, RecoveryUnresolved, decision.Disposition)
}

func TestReconcileRusticPruneIsRetrySafe(t *testing.T) {
	decision, err := ReconcileRusticPrune(RusticPruneEvidence{ServerID: "server-1", Adapter: "rustic_s3"})
	require.NoError(t, err)
	require.Equal(t, RecoveryRetrySafe, decision.Disposition)
	require.NoError(t, decision.Validate())
}
