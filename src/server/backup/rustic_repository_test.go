package backup

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
)

func repositoryTestConfig(t *testing.T) *config.Configuration {
	t.Helper()
	prev := config.GetIfConfigured()
	if prev == nil {
		prev = &config.Configuration{AuthenticationToken: rand.Text()}
	}
	t.Cleanup(func() { config.Set(prev) })
	return &config.Configuration{AuthenticationToken: rand.Text()}
}

func TestS3ConfigFromRemotePreservesConnectionAndTLSSettings(t *testing.T) {
	credentials := &remote.S3Credentials{
		Bucket: "backups", Region: "test-region", Endpoint: "http://minio.internal:9000",
		ReadEndpoint: "https://read.example.test", AccessKeyID: rand.Text(), SecretAccessKey: rand.Text(),
		SessionToken: rand.Text(), ForcePathStyle: true, DisableSSL: true, CACertPath: "/etc/elytra/minio-ca.pem",
	}
	want, err := json.Marshal(credentials)
	require.NoError(t, err)
	got, err := json.Marshal(S3ConfigFromRemote(credentials))
	require.NoError(t, err)
	require.JSONEq(t, string(want), string(got))
	require.Nil(t, S3ConfigFromRemote(nil))
}

func localTestRepository(t *testing.T, id, path string) *LocalRepository {
	t.Helper()
	repo, err := NewLocalRepository(Config{ServerUUID: id, BackupType: "local", LocalPath: path, Password: rand.Text()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, repo.Close()) })
	return repo
}

func TestLocalRepositoryExistsDistinguishesMissingFromInaccessible(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test helper uses a POSIX shell script")
	}
	cfg := repositoryTestConfig(t)
	cfg.System.Backups.Rustic.BinaryPath = filepath.Join(t.TempDir(), "rustic")
	require.NoError(t, os.WriteFile(cfg.System.Backups.Rustic.BinaryPath, []byte("#!/bin/sh\nexit 17\n"), 0o700))
	config.Set(cfg)
	path := filepath.Join(t.TempDir(), "repository")
	repo := localTestRepository(t, uuid.NewString(), path)
	exists, err := repo.Exists(t.Context())
	require.NoError(t, err)
	require.False(t, exists)

	require.NoError(t, os.Mkdir(path, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(path, "config"), []byte("test"), 0o600))
	exists, err = repo.Exists(t.Context())
	require.Error(t, err)
	require.False(t, exists)
}

func TestLocalRepositoryDestroy(t *testing.T) {
	for _, scenario := range []string{"nested contents", "symlinked repository", "symlinked root", "outside root"} {
		t.Run(scenario, func(t *testing.T) {
			id := uuid.NewString()
			root, outside := t.TempDir(), t.TempDir()
			path := filepath.Join(root, id)
			target := filepath.Join(outside, id)
			require.NoError(t, os.Mkdir(target, 0o700))
			proof := filepath.Join(target, "config")
			require.NoError(t, os.WriteFile(proof, []byte("must remain"), 0o600))

			switch scenario {
			case "nested contents":
				require.NoError(t, os.MkdirAll(filepath.Join(path, "nested"), 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(path, "config"), []byte("test"), 0o600))
				require.NoError(t, os.WriteFile(filepath.Join(path, "nested", "pack"), []byte("test"), 0o600))
				require.NoError(t, os.Symlink(target, filepath.Join(path, "pack-link")))
			case "symlinked repository":
				require.NoError(t, os.Symlink(target, path))
			case "symlinked root":
				root = filepath.Join(root, "repository-root")
				require.NoError(t, os.Symlink(outside, root))
				path = filepath.Join(root, id)
			case "outside root":
				path = target
			}
			cfg := repositoryTestConfig(t)
			cfg.System.Backups.Rustic.Local.RepositoryPath = root
			config.Set(cfg)
			repo := localTestRepository(t, id, path)
			err := repo.Destroy(t.Context())
			if scenario == "nested contents" {
				require.NoError(t, err)
				_, err = os.Lstat(path)
				require.ErrorIs(t, err, os.ErrNotExist)
				require.NoError(t, repo.Destroy(t.Context()))
			} else {
				require.Error(t, err)
				_, err = os.Lstat(path)
				require.NoError(t, err)
			}
			data, err := os.ReadFile(proof)
			require.NoError(t, err)
			require.Equal(t, "must remain", string(data))
		})
	}
}

func TestResolveSnapshotIdentifier(t *testing.T) {
	const legacy = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	first := &Snapshot{ID: strings.Repeat("a", 64), Tags: map[string]string{"backup_uuid": legacy}}
	second := &Snapshot{ID: strings.Repeat("b", 64)}
	snapshots := []*Snapshot{first, second}
	for ref, want := range map[string]*Snapshot{first.ID: first, second.ID[:8]: second, legacy: first} {
		got, err := ResolveSnapshotIdentifier(ref, snapshots)
		require.NoError(t, err, ref)
		require.Same(t, want, got, ref)
	}
	_, err := ResolveSnapshotIdentifier(strings.ToUpper(legacy), snapshots)
	require.ErrorIs(t, err, ErrInvalidSnapshotIdentifier)
	_, err = ResolveSnapshotIdentifier(strings.Repeat("f", 64), snapshots)
	require.ErrorIs(t, err, ErrSnapshotNotFound)

	ids, err := resolveExistingSnapshotIDs([]string{legacy, second.ID, first.ID[:8], first.ID, legacy}, snapshots)
	require.NoError(t, err)
	require.Equal(t, []string{first.ID, second.ID}, ids)
	second.BackupUUID = legacy
	_, err = resolveExistingSnapshotIDs([]string{legacy}, snapshots)
	require.ErrorIs(t, err, ErrSnapshotIdentifierAmbiguous)
}

type failingSnapshotLister struct{ err error }

func (l failingSnapshotLister) ListSnapshots(context.Context, map[string]string) ([]*Snapshot, error) {
	return nil, l.err
}

func TestBulkDeleteDoesNotHideListingFailureAsAbsence(t *testing.T) {
	authErr := errors.New("authenticated repository listing failed")
	ids, err := resolveRepositorySnapshotIDs(t.Context(), failingSnapshotLister{authErr}, []string{strings.Repeat("a", 64)})
	require.Nil(t, ids)
	require.ErrorIs(t, err, authErr)
}

func TestRepositoryIdentifiers(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	const prefix = "12345678"
	id := prefix + strings.Repeat("a", 56)
	other := prefix + strings.Repeat("b", 56)
	legacy := uuid.NewString()
	listing := fmt.Sprintf(`{"id":"%s","paths":["/srv/server-1"],"tags":["backup_uuid:%s","server_uuid:server-1","type:server_backup"],
        "summary":{"total_bytes_processed":7,"total_files_processed":1,"total_dirs_processed":1}}`, id, legacy)
	duplicate := fmt.Sprintf(`{"id":"%s","tags":["backup_uuid:%s"]}`, other, legacy)

	for _, adapter := range []string{"local", "s3"} {
		t.Run(adapter, func(t *testing.T) {
			repo, callsFile := identifierTestRepository(t, adapter)
			setup := func(t *testing.T, snapshots string) {
				t.Helper()
				t.Setenv("RUSTIC_TEST_SNAPSHOTS", snapshots)
				require.NoError(t, os.WriteFile(callsFile, nil, 0o600))
			}
			calls := func(t *testing.T) string {
				t.Helper()
				data, err := os.ReadFile(callsFile)
				require.NoError(t, err)
				return string(data)
			}
			t.Run("invalid before repository access", func(t *testing.T) {
				setup(t, listing)
				err := repo.DeleteSnapshots(t.Context(), []string{id, "not-a-snapshot"})
				require.ErrorIs(t, err, ErrInvalidSnapshotIdentifier)
				require.Empty(t, calls(t))
			})
			t.Run("ambiguous prefix and backup UUID", func(t *testing.T) {
				setup(t, listing+","+duplicate)
				_, err := repo.GetSnapshot(t.Context(), legacy)
				require.ErrorIs(t, err, ErrSnapshotIdentifierAmbiguous)
				require.ErrorIs(t, repo.DeleteSnapshot(t.Context(), legacy), ErrSnapshotIdentifierAmbiguous)
				require.ErrorIs(t, repo.DeleteSnapshots(t.Context(), []string{prefix}), ErrSnapshotIdentifierAmbiguous)
				require.NotContains(t, calls(t), "forget")
			})
			t.Run("bulk delete skips missing targets", func(t *testing.T) {
				setup(t, listing)
				missing := strings.Repeat("f", 64)
				require.NoError(t, repo.DeleteSnapshots(t.Context(), []string{prefix, missing}))
				require.Contains(t, calls(t), "forget "+id+"\n")
				require.NotContains(t, calls(t), missing)
			})
			t.Run("legacy UUID resolves for download restore and delete", func(t *testing.T) {
				setup(t, listing)
				resolved, err := repo.GetSnapshot(t.Context(), legacy)
				require.NoError(t, err)
				require.Equal(t, id, resolved.ID)
				backup := &RusticBackup{repository: repo, snapshot: resolved}
				var archive bytes.Buffer
				require.NoError(t, backup.DownloadTarGz(t.Context(), &archive))
				gzipReader, err := gzip.NewReader(&archive)
				require.NoError(t, err)
				reader := tar.NewReader(gzipReader)
				header, err := reader.Next()
				require.NoError(t, err)
				require.Equal(t, "archive.txt", header.Name)
				contents, err := io.ReadAll(reader)
				require.NoError(t, err)
				require.Equal(t, "archive", string(contents))
				require.NoError(t, gzipReader.Close())

				require.NoError(t, repo.RestoreSnapshot(t.Context(), legacy, t.TempDir(), "/srv/server-1"))
				require.NoError(t, repo.DeleteSnapshot(t.Context(), legacy))
				log := calls(t)
				require.Equal(t, 2, strings.Count(log, "restore "+id+":/srv/server-1"))
				require.NotContains(t, log, "dump --archive targz")
				require.Contains(t, log, "forget "+id)
				require.NotContains(t, log, "forget "+legacy)
			})
		})
	}
}

func identifierTestRepository(t *testing.T, adapter string) (Repository, string) {
	t.Helper()
	cfg := repositoryTestConfig(t)
	cfg.System.Backups.Rustic.BinaryPath = filepath.Join(t.TempDir(), "rustic")
	config.Set(cfg)
	calls := filepath.Join(t.TempDir(), "calls")
	t.Setenv("RUSTIC_TEST_CALLS", calls)
	const script = `#!/bin/sh
set -e
if [ "$1" = "--use-profile" ]; then shift 2; fi
if [ "$1" = "--no-progress" ]; then shift; fi
printf '%s\n' "$*" >> "$RUSTIC_TEST_CALLS"
case "$1" in
    snapshots) printf '[{"snapshots":[%s]}]' "$RUSTIC_TEST_SNAPSHOTS" ;;
    restore) mkdir -p "$3"; printf 'archive' > "$3/archive.txt" ;;
    forget) ;;
    *) exit 97 ;;
esac
`
	require.NoError(t, os.WriteFile(cfg.System.Backups.Rustic.BinaryPath, []byte(script), 0o700))
	if adapter == "local" {
		return localTestRepository(t, uuid.NewString(), t.TempDir()), calls
	}
	repo, err := NewS3Repository(Config{
		ServerUUID: uuid.NewString(), Password: rand.Text(), BackupType: "s3",
		S3Config: &S3Config{Bucket: "test-bucket", Region: "us-east-1", AccessKeyID: rand.Text(), SecretAccessKey: rand.Text()},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, repo.Close()) })
	return repo, calls
}
