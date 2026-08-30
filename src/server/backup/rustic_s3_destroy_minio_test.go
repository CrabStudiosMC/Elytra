package backup

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
)

// TestS3RepositoryDestroyUsesAuthoritativeNativePurge is opt-in because it
// requires an isolated S3-compatible bucket. It proves explicit destruction
// does not invoke Rustic or depend on repository metadata/password validity,
// purges both configured and legacy roots (including versions/delete markers),
// fails closed on S3 authentication errors, and preserves exact-prefix siblings.
func TestS3RepositoryDestroyUsesAuthoritativeNativePurge(t *testing.T) {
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

	const serverID = "88888888-8888-4888-8888-888888888888"
	configuredRoot := "production/native-destroy/" + serverID
	legacyRoot := "rustic-repos/" + serverID
	siblingRoot := configuredRoot + "-sibling"
	for _, root := range []string{configuredRoot, legacyRoot, siblingRoot} {
		if err := purgeExactS3Prefix(ctx, client, s3.Bucket, root); err != nil {
			t.Fatalf("clear stale MinIO fixture %q: %v", root, err)
		}
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
		defer cleanupCancel()
		for _, root := range []string{configuredRoot, legacyRoot, siblingRoot} {
			if err := purgeExactS3Prefix(cleanupCtx, client, s3.Bucket, root); err != nil {
				t.Errorf("clean MinIO fixture %q: %v", root, err)
			}
		}
	}()

	for _, root := range []string{configuredRoot, legacyRoot} {
		key := root + "/config"
		for _, contents := range []string{"not a Rustic repository", "still corrupt"} {
			if _, err := client.PutObject(ctx, s3.Bucket, key, strings.NewReader(contents), int64(len(contents)), minio.PutObjectOptions{}); err != nil {
				t.Fatalf("put corrupt version under %q: %v", root, err)
			}
		}
		deletedKey := root + "/data/deleted-pack"
		if _, err := client.PutObject(ctx, s3.Bucket, deletedKey, strings.NewReader("old pack"), int64(len("old pack")), minio.PutObjectOptions{}); err != nil {
			t.Fatalf("put versioned pack under %q: %v", root, err)
		}
		if err := client.RemoveObject(ctx, s3.Bucket, deletedKey, minio.RemoveObjectOptions{}); err != nil {
			t.Fatalf("create delete marker under %q: %v", root, err)
		}
	}
	siblingKey := siblingRoot + "/must-remain"
	if _, err := client.PutObject(ctx, s3.Bucket, siblingKey, strings.NewReader("sibling"), int64(len("sibling")), minio.PutObjectOptions{}); err != nil {
		t.Fatalf("put exact-prefix sibling: %v", err)
	}

	// If Destroy accidentally invokes Rustic this marker makes the regression
	// visible even when the test host happens to have a working Rustic binary.
	binDir := t.TempDir()
	rusticCalled := filepath.Join(t.TempDir(), "rustic-called")
	script := "#!/bin/sh\nprintf called > \"$ELYTRA_DESTROY_RUSTIC_CALLED\"\nexit 97\n"
	if err := os.WriteFile(filepath.Join(binDir, "rustic"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir)
	t.Setenv("ELYTRA_DESTROY_RUSTIC_CALLED", rusticCalled)

	repository, err := NewS3Repository(Config{
		ServerUUID: serverID,
		Password:   "deliberately-wrong-repository-password",
		BackupType: "s3",
		LocalPath:  s3.Bucket + "/" + configuredRoot,
		S3Config:   s3,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()

	badCredentials := *s3
	badCredentials.SecretAccessKey = "deliberately-invalid-secret"
	unauthorized, err := NewS3Repository(Config{
		ServerUUID: serverID,
		Password:   "irrelevant",
		BackupType: "s3",
		LocalPath:  s3.Bucket + "/" + configuredRoot,
		S3Config:   &badCredentials,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := unauthorized.Destroy(ctx); err == nil {
		t.Fatal("native destroy reported success with invalid S3 credentials")
	}
	_ = unauthorized.Close()

	if err := repository.Destroy(ctx); err != nil {
		t.Fatalf("native destroy failed for corrupt split repository roots: %v", err)
	}
	if _, err := os.Stat(rusticCalled); !os.IsNotExist(err) {
		t.Fatalf("Destroy invoked Rustic: %v", err)
	}
	for _, root := range []string{configuredRoot, legacyRoot} {
		if err := verifyExactS3PrefixEmpty(ctx, client, s3.Bucket, root); err != nil {
			t.Fatalf("native destroy left data under %q: %v", root, err)
		}
	}

	siblingFound := false
	for object := range client.ListObjects(ctx, s3.Bucket, minio.ListObjectsOptions{Prefix: siblingRoot, Recursive: true, WithVersions: true}) {
		if object.Err != nil {
			t.Fatal(object.Err)
		}
		if object.Key == siblingKey && !object.IsDeleteMarker {
			siblingFound = true
		}
	}
	if !siblingFound {
		t.Fatal("native destroy removed an exact-prefix sibling")
	}
}
