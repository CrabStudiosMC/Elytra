package backup

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"

	elytraconfig "github.com/pyrohost/elytra/src/config"
	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

type s3Fixture struct {
	cfg          Config
	client       *minio.Client
	root, legacy string
}

func setRepositoryTestPaths(t *testing.T) {
	t.Helper()
	base := t.TempDir()
	cfg := repositoryTestConfig(t)
	cfg.System.TmpDirectory = filepath.Join(base, "tmp")
	cfg.System.Backups.Rustic.Local.RepositoryPath = filepath.Join(base, "repos")
	elytraconfig.Set(cfg)
}

// These tests require a disposable bucket. Use fresh prefixes so concurrent
// runs never delete another test's repository or its object versions.
func newS3Fixture(t *testing.T) s3Fixture {
	t.Helper()
	endpoint := os.Getenv("ELYTRA_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("ELYTRA_TEST_S3_ENDPOINT is not set")
	}
	setRepositoryTestPaths(t)
	env := func(key string) string {
		t.Helper()
		value := os.Getenv("ELYTRA_TEST_S3_" + key)
		require.NotEmpty(t, value, "missing ELYTRA_TEST_S3_%s", key)
		return value
	}
	s3 := &S3Config{
		Bucket: env("BUCKET"), Endpoint: endpoint, Region: "us-east-1",
		AccessKeyID: env("ACCESS_KEY"), SecretAccessKey: env("SECRET_KEY"), ForcePathStyle: true,
	}
	client, err := newRepositoryPurgeClient(s3)
	require.NoError(t, err)
	id := uuid.NewString()
	root, legacy := "integration/"+id, "rustic-repos/"+id
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		for _, prefix := range []string{root, legacy, root + "-sibling"} {
			if err := purgeExactS3Prefix(ctx, client, s3.Bucket, prefix); err != nil {
				t.Errorf("clean %s: %v", prefix, err)
			}
		}
	})
	return s3Fixture{
		cfg:    Config{ServerUUID: id, Password: uuid.NewString(), BackupType: "s3", LocalPath: s3.Bucket + "/" + root, S3Config: s3},
		client: client, root: root, legacy: legacy,
	}
}

func (f s3Fixture) legacyConfig() Config {
	cfg := f.cfg
	cfg.LocalPath = ""
	return cfg
}

func openTestS3(t *testing.T, cfg Config) *S3Repository {
	t.Helper()
	repo, err := NewS3Repository(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, repo.Close()) })
	return repo
}

func snapshotTags(serverID string) map[string]string {
	return map[string]string{"server_uuid": serverID, "backup_uuid": uuid.NewString(), "type": "server_backup"}
}

func createS3TestSnapshot(t *testing.T, ctx context.Context, cfg Config, source string) *Snapshot {
	t.Helper()
	repo := openTestS3(t, cfg)
	require.NoError(t, repo.Initialize(ctx))
	snapshot, err := repo.CreateSnapshot(ctx, source, snapshotTags(cfg.ServerUUID), "")
	require.NoError(t, err)
	require.NoError(t, repo.Close())
	return snapshot
}

func TestS3RepositoryMinIOCompatibility(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	legacy := newS3Fixture(t)
	source := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(source, "proof.txt"), []byte(uuid.NewString()), 0600))
	old := createS3TestSnapshot(t, ctx, legacy.legacyConfig(), source)
	fallback := openTestS3(t, legacy.cfg)
	_, err := fallback.GetSnapshot(ctx, old.ID)
	require.NoError(t, err)
	require.Equal(t, legacy.legacy, fallback.repositoryRoot())
	require.NoError(t, fallback.DeleteSnapshot(ctx, old.ID))
	_, err = fallback.GetSnapshot(ctx, old.ID)
	require.ErrorIs(t, err, ErrSnapshotNotFound)
	require.NoError(t, fallback.Destroy(ctx))
	exists, err := fallback.Exists(ctx)
	require.NoError(t, err)
	require.False(t, exists)

	custom := newS3Fixture(t)
	createS3TestSnapshot(t, ctx, custom.cfg, source)
	repo := openTestS3(t, custom.cfg)
	exists, err = repo.Exists(ctx)
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, custom.root, repo.repositoryRoot())

	// Two histories for one server must never be resolved silently.
	createS3TestSnapshot(t, ctx, custom.legacyConfig(), source)
	_, err = openTestS3(t, custom.cfg).Exists(ctx)
	require.Error(t, err)
}

func TestS3RepositoryMinIOExactBackupUUIDFilter(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cfg := newS3Fixture(t).legacyConfig()
	repo := openTestS3(t, cfg)
	require.NoError(t, repo.Initialize(ctx))
	source := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(source, "unchanged"), []byte(uuid.NewString()), 0600))

	// Identical content, different panel records. Repeated --filter-tags
	// flags are alternatives, so a regression would match both records.
	firstTags, secondTags := snapshotTags(cfg.ServerUUID), snapshotTags(cfg.ServerUUID)
	first, err := repo.CreateSnapshot(ctx, source, firstTags, "")
	require.NoError(t, err)
	second, err := repo.CreateSnapshot(ctx, source, secondTags, "")
	require.NoError(t, err)
	require.NotEqual(t, first.ID, second.ID)
	matches, err := repo.ListSnapshots(ctx, secondTags)
	require.NoError(t, err)
	require.Len(t, matches, 1)
	require.Equal(t, second.ID, matches[0].ID)
	require.Equal(t, secondTags["backup_uuid"], matches[0].BackupUUID)
	all, err := repo.ListSnapshots(ctx, nil)
	require.NoError(t, err)
	require.Len(t, all, 2)
	resolved, err := repo.GetSnapshot(ctx, secondTags["backup_uuid"])
	require.NoError(t, err)
	require.Equal(t, second.ID, resolved.ID)

	require.NoError(t, repo.DeleteSnapshot(ctx, firstTags["backup_uuid"]))
	_, err = repo.GetSnapshot(ctx, firstTags["backup_uuid"])
	require.ErrorIs(t, err, ErrSnapshotNotFound)
	require.NoError(t, repo.DeleteSnapshots(ctx, []string{second.ID[:8]}))
	all, err = repo.ListSnapshots(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, all)
}

func checkRepositoryHealth(t *testing.T, ctx context.Context, repo Repository, id string) {
	t.Helper()
	_, err := repo.Info(ctx)
	require.NoError(t, err)
	size, err := repo.GetRepositorySize(ctx)
	require.NoError(t, err)
	require.Positive(t, size)
	sizes, err := repo.GetSnapshotSizes(ctx)
	require.NoError(t, err)
	require.Positive(t, sizes[id])
	for _, percent := range []int{0, 5, 100} {
		result, err := repo.Check(ctx, CheckOptions{ReadDataSubsetPercent: percent})
		require.NoError(t, err)
		require.NotNil(t, result)
		require.True(t, result.OK, "integrity check %d: %+v", percent, result)
	}
}

func TestS3RepositoryMinIODiskBackedDownload(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cfg := newS3Fixture(t).cfg
	repo := openTestS3(t, cfg)
	require.NoError(t, repo.Initialize(ctx))
	source := t.TempDir()
	proof := []byte(uuid.NewString())
	for _, dir := range []string{"empty", "nested"} {
		require.NoError(t, os.Mkdir(filepath.Join(source, dir), 0700))
	}
	require.NoError(t, os.WriteFile(filepath.Join(source, "proof.txt"), proof, 0600))
	require.NoError(t, os.WriteFile(filepath.Join(source, "excluded.tmp"), proof, 0600))
	require.NoError(t, os.WriteFile(filepath.Join(source, "nested/data.bin"), []byte{0, 1, 254, 255}, 0600))
	require.NoError(t, os.Symlink("proof.txt", filepath.Join(source, "proof-link")))
	require.NoError(t, os.Link(filepath.Join(source, "proof.txt"), filepath.Join(source, "proof-hardlink")))
	// Force multiple object packs without keeping the source file in memory.
	f, err := os.Create(filepath.Join(source, "large.bin"))
	require.NoError(t, err)
	hash := sha256.New()
	_, err = io.CopyN(io.MultiWriter(f, hash), rand.Reader, 40<<20)
	require.NoError(t, f.Close())
	require.NoError(t, err)
	ignore, err := createIgnoreFile("excluded.tmp\n")
	require.NoError(t, err)
	defer os.Remove(ignore)
	tags := snapshotTags(cfg.ServerUUID)
	snapshot, err := repo.CreateSnapshot(ctx, source, tags, ignore)
	require.NoError(t, err)
	resolved, err := repo.GetSnapshot(ctx, tags["backup_uuid"])
	require.NoError(t, err)
	require.Equal(t, snapshot.ID, resolved.ID)
	checkRepositoryHealth(t, ctx, repo, snapshot.ID)
	require.NoError(t, repo.Prune(ctx))

	backup := &RusticBackup{repository: repo, snapshot: resolved}
	var archive bytes.Buffer
	require.NoError(t, backup.DownloadTarGz(ctx, &archive))
	checkSnapshotArchive(t, &archive, proof, hash.Sum(nil))
	entries, err := backup.ListDirectory(ctx, "")
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	selected, err := backup.PrepareDownload(ctx, []string{"proof.txt"})
	require.NoError(t, err)
	archive.Reset()
	err = selected.WriteDownload(ctx, &archive)
	require.NoError(t, selected.Close())
	require.NoError(t, err)
	require.Equal(t, proof, archive.Bytes())

	target := t.TempDir()
	budget, err := serverfs.NewRestoreBudget(target, 64<<20)
	require.NoError(t, err)
	require.NoError(t, backup.RestoreToDirectory(ctx, target, budget))
	checkProofFile(t, target, "proof.txt", proof)
	checkProofFile(t, target, "proof-hardlink", proof)
	require.NoFileExists(t, filepath.Join(target, "excluded.tmp"))
	restored, err := os.Open(filepath.Join(target, "large.bin"))
	require.NoError(t, err)
	defer restored.Close()
	checkDigest(t, restored, hash.Sum(nil))
	native := t.TempDir()
	require.NoError(t, repo.RestoreSnapshot(ctx, snapshot.ID, native, source))
	checkProofFile(t, native, "proof.txt", proof)
	require.NoFileExists(t, filepath.Join(native, "excluded.tmp"))
}

func checkProofFile(t *testing.T, dir, name string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(filepath.Join(dir, name))
	require.NoError(t, err)
	require.Equal(t, want, got, name)
}

func checkDigest(t *testing.T, r io.Reader, want []byte) {
	t.Helper()
	h := sha256.New()
	_, err := io.Copy(h, r)
	require.NoError(t, err)
	require.Equal(t, want, h.Sum(nil))
}

// Legacy snapshots only promise proof.txt. The multi-pack fixture also
// exercises empty directories, symlinks, exclusions and binary contents.
func checkSnapshotArchive(t *testing.T, archive io.Reader, proof, largeDigest []byte) {
	t.Helper()
	gz, err := gzip.NewReader(archive)
	require.NoError(t, err)
	defer gz.Close()
	tr := tar.NewReader(gz)
	found := map[string]bool{}
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		name := filepath.Base(h.Name)
		found[name] = true
		switch name {
		case "proof.txt", "data.bin":
			want := proof
			if name == "data.bin" {
				require.True(t, strings.HasSuffix(h.Name, "nested/data.bin"))
				want = []byte{0, 1, 254, 255}
			}
			content, err := io.ReadAll(tr)
			require.NoError(t, err)
			require.Equal(t, want, content, name)
		case "large.bin":
			checkDigest(t, tr, largeDigest)
		case "proof-link":
			require.Equal(t, byte(tar.TypeSymlink), h.Typeflag)
			require.Equal(t, "proof.txt", h.Linkname)
		case "empty":
			require.Equal(t, byte(tar.TypeDir), h.Typeflag)
		}
	}
	require.True(t, found["proof.txt"])
	if largeDigest != nil {
		require.False(t, found["excluded.tmp"])
		for _, name := range []string{"large.bin", "data.bin", "empty", "proof-link"} {
			require.True(t, found[name], name)
		}
	}
}

func versionedFixture(t *testing.T) s3Fixture {
	t.Helper()
	f := newS3Fixture(t)
	require.NoError(t, f.client.SetBucketVersioning(t.Context(), f.cfg.S3Config.Bucket, minio.BucketVersioningConfiguration{Status: minio.Enabled}))
	return f
}

func (f s3Fixture) put(t *testing.T, key string) string {
	t.Helper()
	data := uuid.NewString()
	_, err := f.client.PutObject(t.Context(), f.cfg.S3Config.Bucket, key, strings.NewReader(data), int64(len(data)), minio.PutObjectOptions{})
	require.NoError(t, err)
	return data
}

func (f s3Fixture) remove(t *testing.T, key string) {
	t.Helper()
	require.NoError(t, f.client.RemoveObject(t.Context(), f.cfg.S3Config.Bucket, key, minio.RemoveObjectOptions{}))
}

func TestS3RepositoryDestroyUsesAuthoritativeNativePurge(t *testing.T) {
	f := versionedFixture(t)
	ctx, bucket := t.Context(), f.cfg.S3Config.Bucket
	for _, root := range []string{f.root, f.legacy} {
		// Corrupt metadata plus hidden versions must still be removable.
		f.put(t, root+"/config")
		f.put(t, root+"/config")
		key := root + "/data/pack"
		f.put(t, key)
		f.remove(t, key)
	}
	sibling := f.root + "-sibling/keep"
	f.put(t, sibling)
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	marker := filepath.Join(bin, "called")
	t.Setenv("RUSTIC_MARKER", marker)
	require.NoError(t, os.WriteFile(filepath.Join(bin, "rustic"), []byte("#!/bin/sh\n: > \"$RUSTIC_MARKER\"\nexit 97\n"), 0700))

	bad := *f.cfg.S3Config
	bad.SecretAccessKey = uuid.NewString()
	cfg := f.cfg
	cfg.S3Config = &bad
	require.Error(t, openTestS3(t, cfg).Destroy(ctx))
	require.NoError(t, openTestS3(t, f.cfg).Destroy(ctx))
	require.NoFileExists(t, marker, "native deletion must not invoke Rustic")
	for _, root := range []string{f.root, f.legacy} {
		require.NoError(t, verifyExactS3PrefixEmpty(ctx, f.client, bucket, root))
	}
	_, err := f.client.StatObject(ctx, bucket, sibling, minio.StatObjectOptions{})
	require.NoError(t, err)
}

func TestPurgeObsoleteS3VersionsWithMinIO(t *testing.T) {
	f := versionedFixture(t)
	ctx, bucket := t.Context(), f.cfg.S3Config.Bucket
	deleted, live, sibling := f.root+"/deleted", f.root+"/live", f.root+"-sibling/deleted"
	for _, key := range []string{deleted, live, sibling} {
		f.put(t, key)
		f.remove(t, key)
	}
	want := f.put(t, live)
	type version struct {
		ID              string
		Latest, Deleted bool
	}
	versions := func(key string) []version {
		t.Helper()
		var result []version
		opts := minio.ListObjectsOptions{Prefix: key, Recursive: true, WithVersions: true}
		for obj := range f.client.ListObjects(ctx, bucket, opts) {
			require.NoError(t, obj.Err)
			if obj.Key == key {
				result = append(result, version{obj.VersionID, obj.IsLatest, obj.IsDeleteMarker})
			}
		}
		return result
	}
	siblingBefore := versions(sibling)
	require.Len(t, siblingBefore, 2)
	require.Len(t, versions(deleted), 2)
	require.Len(t, versions(live), 3)
	require.NoError(t, openTestS3(t, f.cfg).purgePrunedObjectVersions(ctx))
	require.Empty(t, versions(deleted))
	remaining := versions(live)
	require.Len(t, remaining, 1)
	require.True(t, remaining[0].Latest)
	require.False(t, remaining[0].Deleted)
	require.ElementsMatch(t, siblingBefore, versions(sibling))
	obj, err := f.client.GetObject(ctx, bucket, live, minio.GetObjectOptions{})
	require.NoError(t, err)
	got, err := io.ReadAll(obj)
	require.NoError(t, obj.Close())
	require.NoError(t, err)
	require.Equal(t, want, string(got))
}
