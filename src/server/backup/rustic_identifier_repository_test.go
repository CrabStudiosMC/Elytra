package backup

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

func TestRepositoryOperationsResolveHistoricalBackupUUIDToCanonicalSnapshot(t *testing.T) {
	elytraconfig.Set(&elytraconfig.Configuration{AuthenticationToken: "identifier-resolution-test-token"})
	canonicalID := "12345678" + strings.Repeat("a", 56)
	backupUUID := "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	snapshotsJSON := `[{
        "group_key": null,
        "snapshots": [{
            "id": "` + canonicalID + `",
            "paths": ["/srv/server-1"],
            "tags": ["backup_uuid:` + backupUUID + `", "server_uuid:server-1", "type:server_backup"]
        }]
    }]`

	for _, adapter := range []string{"local", "s3"} {
		t.Run(adapter, func(t *testing.T) {
			callsFile := installRusticIdentifierTestBinary(t, snapshotsJSON)
			repository := newIdentifierTestRepository(t, adapter)
			defer repository.Close()

			resolved, err := repository.GetSnapshot(context.Background(), backupUUID)
			require.NoError(t, err)
			require.Equal(t, canonicalID, resolved.ID)

			backup := &RusticBackup{repository: repository, snapshot: resolved}
			var archive bytes.Buffer
			require.NoError(t, backup.DownloadTarGz(context.Background(), &archive))
			require.Equal(t, "archive", archive.String())

			require.NoError(t, repository.RestoreSnapshot(
				context.Background(), backupUUID, t.TempDir(), "/srv/server-1",
			))
			require.NoError(t, repository.DeleteSnapshot(context.Background(), backupUUID))

			calls, err := os.ReadFile(callsFile)
			require.NoError(t, err)
			require.Contains(t, string(calls), "dump --archive targz "+canonicalID+":/srv/server-1")
			require.Contains(t, string(calls), "restore "+canonicalID+":/srv/server-1")
			require.Contains(t, string(calls), "forget "+canonicalID)
			require.NotContains(t, string(calls), "forget "+backupUUID)
		})
	}
}

func TestRepositoryBulkDeleteFailsBeforeForgetWhenAnyIdentifierDoesNotResolve(t *testing.T) {
	elytraconfig.Set(&elytraconfig.Configuration{AuthenticationToken: "identifier-resolution-test-token"})
	canonicalID := "12345678" + strings.Repeat("a", 56)
	snapshotsJSON := `[{"group_key":null,"snapshots":[{"id":"` + canonicalID + `"}]}]`

	for _, adapter := range []string{"local", "s3"} {
		t.Run(adapter, func(t *testing.T) {
			callsFile := installRusticIdentifierTestBinary(t, snapshotsJSON)
			repository := newIdentifierTestRepository(t, adapter)
			defer repository.Close()

			err := repository.DeleteSnapshots(context.Background(), []string{
				"12345678",
				strings.Repeat("f", 64),
			})
			require.ErrorIs(t, err, ErrSnapshotNotFound)

			calls, readErr := os.ReadFile(callsFile)
			require.NoError(t, readErr)
			require.NotContains(t, string(calls), "forget", "no destructive command may run for a partially resolved batch")
		})
	}
}

func TestRepositoryOperationsRejectAmbiguousHistoricalBackupUUID(t *testing.T) {
	elytraconfig.Set(&elytraconfig.Configuration{AuthenticationToken: "identifier-resolution-test-token"})
	backupUUID := "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	firstID := strings.Repeat("a", 64)
	secondID := strings.Repeat("b", 64)
	snapshotsJSON := `[{"group_key":null,"snapshots":[` +
		`{"id":"` + firstID + `","tags":["backup_uuid:` + backupUUID + `"]},` +
		`{"id":"` + secondID + `","tags":["backup_uuid:` + backupUUID + `"]}` +
		`]}]`

	for _, adapter := range []string{"local", "s3"} {
		t.Run(adapter, func(t *testing.T) {
			callsFile := installRusticIdentifierTestBinary(t, snapshotsJSON)
			repository := newIdentifierTestRepository(t, adapter)
			defer repository.Close()

			_, err := repository.GetSnapshot(context.Background(), backupUUID)
			require.ErrorIs(t, err, ErrSnapshotIdentifierAmbiguous)
			err = repository.DeleteSnapshot(context.Background(), backupUUID)
			require.ErrorIs(t, err, ErrSnapshotIdentifierAmbiguous)

			calls, readErr := os.ReadFile(callsFile)
			require.NoError(t, readErr)
			require.NotContains(t, string(calls), "forget")
		})
	}
}

func installRusticIdentifierTestBinary(t *testing.T, snapshotsJSON string) string {
	t.Helper()
	binDir := t.TempDir()
	callsFile := filepath.Join(t.TempDir(), "calls")
	script := `#!/bin/sh
if [ "$1" = "--use-profile" ]; then
    shift 2
fi
if [ "$1" = "--no-progress" ]; then
    shift
fi
printf '%s\n' "$*" >> "$ELYTRA_IDENTIFIER_TEST_CALLS"
case "$1" in
    snapshots)
        printf '%s' "$ELYTRA_IDENTIFIER_TEST_SNAPSHOTS"
        ;;
    dump)
        printf 'archive'
        ;;
    restore|forget)
        ;;
    *)
        exit 97
        ;;
esac
`
	require.NoError(t, os.WriteFile(filepath.Join(binDir, "rustic"), []byte(script), 0o700))
	require.NoError(t, os.WriteFile(callsFile, nil, 0o600))
	t.Setenv("PATH", binDir)
	t.Setenv("ELYTRA_IDENTIFIER_TEST_CALLS", callsFile)
	t.Setenv("ELYTRA_IDENTIFIER_TEST_SNAPSHOTS", snapshotsJSON)
	return callsFile
}

func newIdentifierTestRepository(t *testing.T, adapter string) Repository {
	t.Helper()
	if adapter == "local" {
		repository, err := NewLocalRepository(Config{
			BackupType: "local",
			LocalPath:  filepath.Join(t.TempDir(), "repository"),
			Password:   "test-password",
		})
		require.NoError(t, err)
		return repository
	}

	repository, err := NewS3Repository(Config{
		ServerUUID: "11111111-1111-4111-8111-111111111111",
		Password:   "test-password",
		BackupType: "s3",
		S3Config: &S3Config{
			Bucket:          "test-bucket",
			Region:          "us-east-1",
			AccessKeyID:     "test-access",
			SecretAccessKey: "test-secret",
		},
	})
	require.NoError(t, err)
	return repository
}
