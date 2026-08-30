package backup

import (
	"context"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
)

// TestPurgeObsoleteS3VersionsWithMinIO is opt-in because it requires an
// isolated S3-compatible bucket. It proves prune cleanup permanently removes
// keys hidden behind a latest delete marker and obsolete versions of live keys,
// while retaining the exact latest live object and exact-prefix siblings.
func TestPurgeObsoleteS3VersionsWithMinIO(t *testing.T) {
	endpoint := strings.TrimSpace(os.Getenv("ELYTRA_TEST_S3_ENDPOINT"))
	if endpoint == "" {
		t.Skip("ELYTRA_TEST_S3_ENDPOINT is not set")
	}

	s3 := &S3Config{
		Bucket:          requireS3TestEnv(t, "ELYTRA_TEST_S3_BUCKET"),
		Region:          "us-east-1",
		Endpoint:        endpoint,
		AccessKeyID:     requireS3TestEnv(t, "ELYTRA_TEST_S3_ACCESS_KEY"),
		SecretAccessKey: requireS3TestEnv(t, "ELYTRA_TEST_S3_SECRET_KEY"),
		ForcePathStyle:  true,
	}
	client, err := newRepositoryPurgeClient(s3)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := client.SetBucketVersioning(ctx, s3.Bucket, minio.BucketVersioningConfiguration{Status: minio.Enabled}); err != nil {
		t.Fatalf("enable MinIO bucket versioning: %v", err)
	}

	const (
		serverID = "77777777-7777-4777-8777-777777777777"
		root     = "production/prune-version-cleanup/" + serverID
	)
	siblingRoot := root + "-sibling"
	for _, prefix := range []string{root, siblingRoot} {
		if err := purgeExactS3Prefix(ctx, client, s3.Bucket, prefix); err != nil {
			t.Fatalf("clear stale MinIO fixture %q: %v", prefix, err)
		}
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
		defer cleanupCancel()
		for _, prefix := range []string{root, siblingRoot} {
			if err := purgeExactS3Prefix(cleanupCtx, client, s3.Bucket, prefix); err != nil {
				t.Errorf("clean MinIO fixture %q: %v", prefix, err)
			}
		}
	}()

	deletedKey := root + "/data/deleted-pack"
	liveKey := root + "/data/live-pack"
	siblingKey := siblingRoot + "/data/deleted-pack"
	putS3PurgeTestObject(t, ctx, client, s3.Bucket, deletedKey, "deleted version one")
	putS3PurgeTestObject(t, ctx, client, s3.Bucket, deletedKey, "deleted version two")
	if err := client.RemoveObject(ctx, s3.Bucket, deletedKey, minio.RemoveObjectOptions{}); err != nil {
		t.Fatalf("create latest delete marker for pruned key: %v", err)
	}

	putS3PurgeTestObject(t, ctx, client, s3.Bucket, liveKey, "historical live version")
	if err := client.RemoveObject(ctx, s3.Bucket, liveKey, minio.RemoveObjectOptions{}); err != nil {
		t.Fatalf("create historical delete marker for live key: %v", err)
	}
	putS3PurgeTestObject(t, ctx, client, s3.Bucket, liveKey, "current live version")

	putS3PurgeTestObject(t, ctx, client, s3.Bucket, siblingKey, "sibling version")
	if err := client.RemoveObject(ctx, s3.Bucket, siblingKey, minio.RemoveObjectOptions{}); err != nil {
		t.Fatalf("create latest delete marker for sibling key: %v", err)
	}

	deletedBefore := s3PurgeTestVersions(t, ctx, client, s3.Bucket, deletedKey)
	liveBefore := s3PurgeTestVersions(t, ctx, client, s3.Bucket, liveKey)
	siblingBefore := s3PurgeTestVersions(t, ctx, client, s3.Bucket, siblingKey)
	assertS3PurgeTestLatest(t, deletedBefore, true)
	assertS3PurgeTestLatest(t, liveBefore, false)
	assertS3PurgeTestLatest(t, siblingBefore, true)

	repository, err := NewS3Repository(Config{
		ServerUUID: serverID,
		Password:   "unused-native-purge-test-password",
		BackupType: "s3",
		LocalPath:  s3.Bucket + "/" + root,
		S3Config:   s3,
	})
	if err != nil {
		t.Fatalf("create S3 repository wrapper: %v", err)
	}
	defer repository.Close()
	if err := repository.purgePrunedObjectVersions(ctx); err != nil {
		t.Fatalf("purge latest-deleted versions: %v", err)
	}
	if remaining := s3PurgeTestVersions(t, ctx, client, s3.Bucket, deletedKey); len(remaining) != 0 {
		t.Fatalf("pruned key retained versions: %v", remaining)
	}
	liveAfter := s3PurgeTestVersions(t, ctx, client, s3.Bucket, liveKey)
	if len(liveAfter) != 1 {
		t.Fatalf("live key retained obsolete versions: before=%v after=%v", liveBefore, liveAfter)
	}
	assertS3PurgeTestLatest(t, liveAfter, false)
	assertS3PurgeTestVersionsUnchanged(t, siblingBefore, s3PurgeTestVersions(t, ctx, client, s3.Bucket, siblingKey), "sibling key")

	object, err := client.GetObject(ctx, s3.Bucket, liveKey, minio.GetObjectOptions{})
	if err != nil {
		t.Fatalf("open live object after cleanup: %v", err)
	}
	contents, readErr := io.ReadAll(object)
	closeErr := object.Close()
	if readErr != nil || closeErr != nil || string(contents) != "current live version" {
		t.Fatalf("live object changed after cleanup: content=%q read_err=%v close_err=%v", contents, readErr, closeErr)
	}
}

type s3PurgeTestVersion struct {
	versionID    string
	deleteMarker bool
	latest       bool
}

func putS3PurgeTestObject(t *testing.T, ctx context.Context, client *minio.Client, bucket, key, contents string) {
	t.Helper()
	if _, err := client.PutObject(ctx, bucket, key, strings.NewReader(contents), int64(len(contents)), minio.PutObjectOptions{}); err != nil {
		t.Fatalf("put MinIO object %q: %v", key, err)
	}
}

func s3PurgeTestVersions(t *testing.T, ctx context.Context, client *minio.Client, bucket, key string) []s3PurgeTestVersion {
	t.Helper()
	versions := make([]s3PurgeTestVersion, 0)
	for object := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{
		Prefix:       key,
		Recursive:    true,
		WithVersions: true,
	}) {
		if object.Err != nil {
			t.Fatalf("list MinIO versions for %q: %v", key, object.Err)
		}
		if object.Key != key {
			continue
		}
		versions = append(versions, s3PurgeTestVersion{
			versionID:    object.VersionID,
			deleteMarker: object.IsDeleteMarker,
			latest:       object.IsLatest,
		})
	}
	return versions
}

func assertS3PurgeTestLatest(t *testing.T, versions []s3PurgeTestVersion, wantDeleteMarker bool) {
	t.Helper()
	latest := 0
	for _, version := range versions {
		if !version.latest {
			continue
		}
		latest++
		if version.deleteMarker != wantDeleteMarker {
			t.Fatalf("latest version delete_marker=%t, want %t: %v", version.deleteMarker, wantDeleteMarker, versions)
		}
	}
	if latest != 1 {
		t.Fatalf("found %d latest versions, want exactly 1: %v", latest, versions)
	}
}

func assertS3PurgeTestVersionsUnchanged(t *testing.T, before, after []s3PurgeTestVersion, label string) {
	t.Helper()
	if len(before) != len(after) {
		t.Fatalf("%s version count changed: got %d, want %d", label, len(after), len(before))
	}
	want := make(map[string]s3PurgeTestVersion, len(before))
	for _, version := range before {
		want[version.versionID] = version
	}
	for _, version := range after {
		if expected, ok := want[version.versionID]; !ok || expected != version {
			t.Fatalf("%s versions changed: got %v, want %v", label, after, before)
		}
	}
}
