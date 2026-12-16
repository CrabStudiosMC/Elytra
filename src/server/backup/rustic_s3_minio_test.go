package backup

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	stderrors "errors"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"

	elytraconfig "github.com/pyrohost/elytra/src/config"
	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

// TestS3RepositoryMinIOCompatibility is opt-in because it requires a real
// rustic binary and an isolated S3-compatible endpoint. It verifies the
// migration-safe root selection against actual object storage, not a mock.
func TestS3RepositoryMinIOCompatibility(t *testing.T) {
	endpoint := os.Getenv("ELYTRA_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("ELYTRA_TEST_S3_ENDPOINT is not set")
	}
	elytraconfig.Set(&elytraconfig.Configuration{AuthenticationToken: "isolated-s3-test-token"})

	s3 := &S3Config{
		Bucket:          requireS3TestEnv(t, "ELYTRA_TEST_S3_BUCKET"),
		Region:          "us-east-1",
		Endpoint:        endpoint,
		AccessKeyID:     requireS3TestEnv(t, "ELYTRA_TEST_S3_ACCESS_KEY"),
		SecretAccessKey: requireS3TestEnv(t, "ELYTRA_TEST_S3_SECRET_KEY"),
		ForcePathStyle:  true,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	purgeClient, err := newRepositoryPurgeClient(s3)
	if err != nil {
		t.Fatal(err)
	}
	testRoots := []string{
		"rustic-repos/11111111-1111-4111-8111-111111111111",
		"production/custom/11111111-1111-4111-8111-111111111111",
		"rustic-repos/22222222-2222-4222-8222-222222222222",
		"production/custom/22222222-2222-4222-8222-222222222222",
		"rustic-repos/33333333-3333-4333-8333-333333333333",
		"production/custom/33333333-3333-4333-8333-333333333333",
	}
	for _, root := range testRoots {
		if err := purgeExactS3Prefix(ctx, purgeClient, s3.Bucket, root); err != nil {
			t.Fatalf("clean stale MinIO compatibility root %s: %v", root, err)
		}
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
		defer cleanupCancel()
		for _, root := range testRoots {
			if err := purgeExactS3Prefix(cleanupCtx, purgeClient, s3.Bucket, root); err != nil {
				t.Errorf("clean MinIO compatibility root %s: %v", root, err)
			}
		}
	}()

	source := t.TempDir()
	if err := os.WriteFile(filepath.Join(source, "proof.txt"), []byte("elytra-s3-prefix-proof"), 0600); err != nil {
		t.Fatal(err)
	}

	const legacyServer = "11111111-1111-4111-8111-111111111111"
	legacySnapshot := createS3TestSnapshot(t, ctx, Config{
		ServerUUID: legacyServer, Password: "legacy-password", BackupType: "s3", S3Config: s3,
	}, source)

	legacyFallback, err := NewS3Repository(Config{
		ServerUUID: legacyServer, Password: "legacy-password", BackupType: "s3",
		LocalPath: s3.Bucket + "/production/custom/" + legacyServer, S3Config: s3,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer legacyFallback.Close()
	if _, err := legacyFallback.GetSnapshot(ctx, legacySnapshot.ID); err != nil {
		t.Fatalf("custom configuration did not discover legacy repository: %v", err)
	}
	if got := legacyFallback.repositoryRoot(); got != "rustic-repos/"+legacyServer {
		t.Fatalf("legacy repository was not selected: %q", got)
	}
	if err := legacyFallback.DeleteSnapshot(ctx, legacySnapshot.ID); err != nil {
		t.Fatalf("failed to delete snapshot through legacy fallback: %v", err)
	}
	if _, err := legacyFallback.GetSnapshot(ctx, legacySnapshot.ID); !stderrors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("deleted snapshot did not return typed absence: %v", err)
	}

	const customServer = "22222222-2222-4222-8222-222222222222"
	customPath := s3.Bucket + "/production/custom/" + customServer
	createS3TestSnapshot(t, ctx, Config{
		ServerUUID: customServer, Password: "custom-password", BackupType: "s3",
		LocalPath: customPath, S3Config: s3,
	}, source)
	customRepository, err := NewS3Repository(Config{
		ServerUUID: customServer, Password: "custom-password", BackupType: "s3",
		LocalPath: customPath, S3Config: s3,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer customRepository.Close()
	if exists, err := customRepository.Exists(ctx); err != nil || !exists {
		t.Fatalf("custom repository is not readable: exists=%t err=%v", exists, err)
	}
	if got := customRepository.repositoryRoot(); got != "production/custom/"+customServer {
		t.Fatalf("custom repository root was ignored: %q", got)
	}

	// Deliberately create a second, legacy repository for the custom server.
	// Opening through the custom path must now fail instead of silently choosing
	// one history and hiding the other.
	createS3TestSnapshot(t, ctx, Config{
		ServerUUID: customServer, Password: "custom-password", BackupType: "s3", S3Config: s3,
	}, source)
	splitRepository, err := NewS3Repository(Config{
		ServerUUID: customServer, Password: "custom-password", BackupType: "s3",
		LocalPath: customPath, S3Config: s3,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer splitRepository.Close()
	if _, err := splitRepository.Exists(ctx); err == nil {
		t.Fatal("split configured and legacy repository histories were not refused")
	}

	const destroyServer = "33333333-3333-4333-8333-333333333333"
	destroyPath := s3.Bucket + "/production/custom/" + destroyServer
	createS3TestSnapshot(t, ctx, Config{
		ServerUUID: destroyServer, Password: "destroy-password", BackupType: "s3",
		LocalPath: destroyPath, S3Config: s3,
	}, source)
	destroyRepository, err := NewS3Repository(Config{
		ServerUUID: destroyServer, Password: "destroy-password", BackupType: "s3",
		LocalPath: destroyPath, S3Config: s3,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer destroyRepository.Close()
	if err := purgeClient.SetBucketVersioning(ctx, s3.Bucket, minio.BucketVersioningConfiguration{Status: minio.Enabled}); err != nil {
		t.Fatalf("enable bucket versioning: %v", err)
	}
	destroyRoot := "production/custom/" + destroyServer
	orphanKey := destroyRoot + "/orphaned-version"
	for _, contents := range []string{"first version", "second version"} {
		if _, err := purgeClient.PutObject(ctx, s3.Bucket, orphanKey, strings.NewReader(contents), int64(len(contents)), minio.PutObjectOptions{}); err != nil {
			t.Fatalf("create orphaned object version: %v", err)
		}
	}
	if err := purgeClient.RemoveObject(ctx, s3.Bucket, orphanKey, minio.RemoveObjectOptions{}); err != nil {
		t.Fatalf("create delete marker: %v", err)
	}
	siblingRoot := destroyRoot + "-sibling"
	siblingKey := siblingRoot + "/must-remain"
	if _, err := purgeClient.PutObject(ctx, s3.Bucket, siblingKey, strings.NewReader("sibling"), int64(len("sibling")), minio.PutObjectOptions{}); err != nil {
		t.Fatalf("create sibling object: %v", err)
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
		defer cleanupCancel()
		if err := purgeExactS3Prefix(cleanupCtx, purgeClient, s3.Bucket, siblingRoot); err != nil {
			t.Errorf("clean sibling test object: %v", err)
		}
	}()
	if err := destroyRepository.Destroy(ctx); err != nil {
		t.Fatalf("failed to destroy complete S3 repository prefix: %v", err)
	}
	if exists, err := destroyRepository.Exists(ctx); err != nil || exists {
		t.Fatalf("destroyed repository still exists: exists=%t err=%v", exists, err)
	}
	if err := verifyExactS3PrefixEmpty(ctx, purgeClient, s3.Bucket, destroyRoot); err != nil {
		t.Fatalf("destroy left object versions or delete markers: %v", err)
	}
	siblingFound := false
	for object := range purgeClient.ListObjects(ctx, s3.Bucket, minio.ListObjectsOptions{Prefix: siblingRoot, Recursive: true, WithVersions: true}) {
		if object.Err != nil {
			t.Fatal(object.Err)
		}
		if object.Key == siblingKey {
			siblingFound = true
		}
	}
	if !siblingFound {
		t.Fatal("exact repository purge removed the sibling prefix")
	}
}

// TestS3RepositoryMinIOExactBackupUUIDFilter guards the create-preflight
// contract against rustic's surprising filter semantics: repeated
// --filter-tags flags are alternatives, while one comma-separated group is an
// AND expression. Two unchanged backups must remain distinct Panel records,
// and looking up the second UUID must never return the first snapshot.
func TestS3RepositoryMinIOExactBackupUUIDFilter(t *testing.T) {
	endpoint := os.Getenv("ELYTRA_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("ELYTRA_TEST_S3_ENDPOINT is not set")
	}
	elytraconfig.Set(&elytraconfig.Configuration{AuthenticationToken: "isolated-s3-test-token"})

	s3 := &S3Config{
		Bucket:          requireS3TestEnv(t, "ELYTRA_TEST_S3_BUCKET"),
		Region:          "us-east-1",
		Endpoint:        endpoint,
		AccessKeyID:     requireS3TestEnv(t, "ELYTRA_TEST_S3_ACCESS_KEY"),
		SecretAccessKey: requireS3TestEnv(t, "ELYTRA_TEST_S3_SECRET_KEY"),
		ForcePathStyle:  true,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	source := t.TempDir()
	if err := os.WriteFile(filepath.Join(source, "unchanged.txt"), []byte("same content for both snapshots"), 0600); err != nil {
		t.Fatal(err)
	}

	const (
		serverID     = "44444444-4444-4444-8444-444444444444"
		firstUUID    = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
		secondUUID   = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
		repositoryPW = "exact-filter-password"
	)
	repository, err := NewS3Repository(Config{
		ServerUUID: serverID, Password: repositoryPW, BackupType: "s3", S3Config: s3,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
		defer cleanupCancel()
		if err := repository.Destroy(cleanupCtx); err != nil {
			t.Errorf("failed to clean exact-filter test repository: %v", err)
		}
		if err := repository.Close(); err != nil {
			t.Errorf("failed to close exact-filter test repository: %v", err)
		}
	}()

	if err := repository.Initialize(ctx); err != nil {
		t.Fatalf("failed to initialize exact-filter repository: %v", err)
	}
	// Make the static test root repeatable after an interrupted prior run.
	if err := repository.Destroy(ctx); err != nil {
		t.Fatalf("failed to clear exact-filter repository: %v", err)
	}
	if err := repository.Initialize(ctx); err != nil {
		t.Fatalf("failed to reinitialize exact-filter repository after full prefix purge: %v", err)
	}

	baseTags := map[string]string{"server_uuid": serverID, "type": "server_backup"}
	firstTags := map[string]string{"server_uuid": baseTags["server_uuid"], "type": baseTags["type"], "backup_uuid": firstUUID}
	first, err := repository.CreateSnapshot(ctx, source, firstTags, "")
	if err != nil {
		t.Fatalf("failed to create first unchanged snapshot: %v", err)
	}
	secondTags := map[string]string{"server_uuid": baseTags["server_uuid"], "type": baseTags["type"], "backup_uuid": secondUUID}
	second, err := repository.CreateSnapshot(ctx, source, secondTags, "")
	if err != nil {
		t.Fatalf("failed to create second unchanged snapshot: %v", err)
	}
	if first.ID == second.ID {
		t.Fatalf("unchanged backups unexpectedly reused snapshot ID %s", first.ID)
	}

	matches, err := repository.ListSnapshots(ctx, secondTags)
	if err != nil {
		t.Fatalf("failed to query the second backup UUID: %v", err)
	}
	if len(matches) != 1 {
		t.Fatalf("second backup UUID matched %d snapshots, want exactly 1", len(matches))
	}
	if matches[0].ID != second.ID || matches[0].BackupUUID != secondUUID {
		t.Fatalf("second backup UUID resolved to snapshot %s/%s, want %s/%s", matches[0].ID, matches[0].BackupUUID, second.ID, secondUUID)
	}
	all, err := repository.ListSnapshots(ctx, nil)
	if err != nil {
		t.Fatalf("failed to list unchanged snapshots: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("repository contains %d snapshots after two backup requests, want exactly 2", len(all))
	}

	resolvedSecond, err := repository.GetSnapshot(ctx, secondUUID)
	if err != nil {
		t.Fatalf("historical backup UUID did not resolve through real S3: %v", err)
	}
	if resolvedSecond.ID != second.ID {
		t.Fatalf("historical backup UUID resolved to %s, want %s", resolvedSecond.ID, second.ID)
	}
	if err := repository.DeleteSnapshot(ctx, firstUUID); err != nil {
		t.Fatalf("failed to delete first real S3 snapshot by historical backup UUID: %v", err)
	}
	if _, err := repository.GetSnapshot(ctx, firstUUID); !stderrors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("deleted historical UUID lookup error = %v, want ErrSnapshotNotFound", err)
	}
	if first.ID[:8] == second.ID[:8] {
		t.Fatalf("test snapshots unexpectedly share short prefix %s", second.ID[:8])
	}
	if err := repository.DeleteSnapshots(ctx, []string{second.ID[:8]}); err != nil {
		t.Fatalf("failed to bulk-delete real S3 snapshot by unique short prefix: %v", err)
	}
	remaining, err := repository.ListSnapshots(ctx, nil)
	if err != nil {
		t.Fatalf("failed to verify real S3 compatibility deletion: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("real S3 compatibility deletion left %d snapshot(s)", len(remaining))
	}
}

// TestS3RepositoryMinIODiskBackedDownload verifies the complete production data
// path against real object storage and the configured Rustic binary: snapshot packs
// are restored to Elytra's temporary disk and emitted as a valid tar.gz.
// Its dedicated repository root is cleared before and after the test so it does
// not modify any of the compatibility roots used above.
func TestS3RepositoryMinIODiskBackedDownload(t *testing.T) {
	endpoint := os.Getenv("ELYTRA_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("ELYTRA_TEST_S3_ENDPOINT is not set")
	}
	elytraconfig.Set(&elytraconfig.Configuration{
		AuthenticationToken: "isolated-s3-download-test-token",
		System: elytraconfig.SystemConfiguration{
			TmpDirectory: t.TempDir(),
		},
	})

	s3 := &S3Config{
		Bucket:          requireS3TestEnv(t, "ELYTRA_TEST_S3_BUCKET"),
		Region:          "us-east-1",
		Endpoint:        endpoint,
		AccessKeyID:     requireS3TestEnv(t, "ELYTRA_TEST_S3_ACCESS_KEY"),
		SecretAccessKey: requireS3TestEnv(t, "ELYTRA_TEST_S3_SECRET_KEY"),
		ForcePathStyle:  true,
	}
	const (
		serverID     = "55555555-5555-4555-8555-555555555555"
		backupUUID   = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
		repositoryPW = "streamed-download-password"
	)
	repositoryPath := s3.Bucket + "/production/streamed-download/" + serverID
	repository, err := NewS3Repository(Config{
		ServerUUID: serverID, Password: repositoryPW, BackupType: "s3",
		LocalPath: repositoryPath, S3Config: s3,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	if err := repository.Initialize(ctx); err != nil {
		t.Fatalf("failed to initialize streamed-download repository: %v", err)
	}
	// Make the fixed integration root repeatable after an interrupted prior run.
	if err := repository.Destroy(ctx); err != nil {
		t.Fatalf("failed to clear streamed-download repository: %v", err)
	}
	if err := repository.Initialize(ctx); err != nil {
		t.Fatalf("failed to reinitialize streamed-download repository after full prefix purge: %v", err)
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
		defer cleanupCancel()
		if err := repository.Destroy(cleanupCtx); err != nil {
			t.Errorf("failed to clean streamed-download repository: %v", err)
		}
	}()

	source := t.TempDir()
	if err := os.Mkdir(filepath.Join(source, "empty"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(source, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "proof.txt"), []byte("streamed from minio"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "excluded.tmp"), []byte("must not enter object storage"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "nested", "data.bin"), []byte{0x00, 0x01, 0xfe, 0xff}, 0o600); err != nil {
		t.Fatal(err)
	}
	// Incompressible data forces a multi-pack S3 snapshot for the full download.
	largeProof := writeDeterministicS3Proof(t, filepath.Join(source, "large-random.bin"), 40<<20)
	if err := os.Symlink("proof.txt", filepath.Join(source, "proof-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(source, "proof.txt"), filepath.Join(source, "proof-hardlink")); err != nil {
		t.Fatal(err)
	}

	ignoreFile, err := createIgnoreFile("excluded.tmp\n")
	if err != nil {
		t.Fatalf("failed to create S3 compatibility ignore file: %v", err)
	}
	defer os.Remove(ignoreFile)
	snapshot, err := repository.CreateSnapshot(ctx, source, map[string]string{
		"server_uuid": serverID,
		"backup_uuid": backupUUID,
		"type":        "server_backup",
	}, ignoreFile)
	if err != nil {
		t.Fatalf("failed to create streamed-download snapshot: %v", err)
	}
	resolvedByHistoricalUUID, err := repository.GetSnapshot(ctx, backupUUID)
	if err != nil {
		t.Fatalf("failed to resolve streamed snapshot by historical backup UUID: %v", err)
	}
	if resolvedByHistoricalUUID.ID != snapshot.ID {
		t.Fatalf("historical streamed lookup resolved %s, want %s", resolvedByHistoricalUUID.ID, snapshot.ID)
	}
	if _, err := repository.Info(ctx); err != nil {
		t.Fatalf("failed to read S3 repository info: %v", err)
	}
	if size, err := repository.GetRepositorySize(ctx); err != nil || size <= 0 {
		t.Fatalf("failed to read S3 repository size: size=%d err=%v", size, err)
	}
	sizes, err := repository.GetSnapshotSizes(ctx)
	if err != nil || sizes[snapshot.ID] <= 0 {
		t.Fatalf("failed to read S3 snapshot sizes: sizes=%v err=%v", sizes, err)
	}
	for _, options := range []CheckOptions{
		{},
		{ReadDataSubsetPercent: 5},
		{ReadDataSubsetPercent: 100},
	} {
		result, err := repository.Check(ctx, options)
		if err != nil || result == nil || !result.OK {
			t.Fatalf("S3 integrity check %+v failed: result=%+v err=%v", options, result, err)
		}
	}
	if err := repository.Prune(ctx); err != nil {
		t.Fatalf("standalone S3 prune failed: %v", err)
	}
	backup := &RusticBackup{repository: repository, snapshot: resolvedByHistoricalUUID}
	var archive bytes.Buffer
	if err := backup.DownloadTarGz(ctx, &archive); err != nil {
		t.Fatalf("failed to download disk-backed S3 snapshot as tar.gz: %v", err)
	}
	assertTarGzContents(t, archive.Bytes(), largeProof)
	entries, err := backup.ListDirectory(ctx, "")
	if err != nil || len(entries) == 0 {
		t.Fatalf("failed to list S3 snapshot: %v", err)
	}
	selected, err := backup.PrepareDownload(ctx, []string{"proof.txt"})
	if err != nil {
		t.Fatal(err)
	}
	defer selected.Close()
	archive.Reset()
	if err := selected.WriteDownload(ctx, &archive); err != nil || archive.String() != "streamed from minio" {
		t.Fatalf("S3 file download mismatch: %v", err)
	}
	if err := selected.Close(); err != nil {
		t.Fatal(err)
	}

	// Exercise the production restore path against the same real S3/Rustic
	// stream. This proves the safe extractor understands Rustic's exact tar
	// layout rather than only synthetic test archives.
	restoreTarget := t.TempDir()
	budget, err := serverfs.NewRestoreBudget(restoreTarget, 64<<20)
	if err != nil {
		t.Fatalf("failed to create restore budget: %v", err)
	}
	if err := backup.RestoreToDirectory(ctx, restoreTarget, budget); err != nil {
		t.Fatalf("failed to safely restore S3 snapshot: %v", err)
	}
	proof, err := os.ReadFile(filepath.Join(restoreTarget, "proof.txt"))
	if err != nil || string(proof) != "streamed from minio" {
		t.Fatalf("restored proof file mismatch: content=%q err=%v", string(proof), err)
	}
	if _, err := os.Stat(filepath.Join(restoreTarget, "excluded.tmp")); !os.IsNotExist(err) {
		t.Fatalf("safely restored snapshot contains excluded.tmp: %v", err)
	}
	assertFileSHA256(t, filepath.Join(restoreTarget, "large-random.bin"), largeProof)
	// Ensure hardlinked source data remains readable regardless of whether the
	// selected Rustic release flattens it or emits a tar hardlink record. The
	// safe extractor separately covers genuine tar TypeLink records.
	hardlinkContents, err := os.ReadFile(filepath.Join(restoreTarget, "proof-hardlink"))
	if err != nil || string(hardlinkContents) != "streamed from minio" {
		t.Fatalf("restored hardlink content mismatch after Rustic flattening: content=%q err=%v", string(hardlinkContents), err)
	}

	// Also exercise Rustic's native restore command, which remains available to
	// the legacy restore path alongside Elytra's streamed safe extractor.
	nativeRestoreTarget := t.TempDir()
	if err := repository.RestoreSnapshot(ctx, snapshot.ID, nativeRestoreTarget, source); err != nil {
		t.Fatalf("failed to run native S3 restore: %v", err)
	}
	nativeProof, err := os.ReadFile(filepath.Join(nativeRestoreTarget, "proof.txt"))
	if err != nil || string(nativeProof) != "streamed from minio" {
		t.Fatalf("native S3 restore proof mismatch: content=%q err=%v", string(nativeProof), err)
	}
	if _, err := os.Stat(filepath.Join(nativeRestoreTarget, "excluded.tmp")); !os.IsNotExist(err) {
		t.Fatalf("native S3 restore contains excluded.tmp: %v", err)
	}
}

func assertTarGzContents(t *testing.T, archive []byte, largeProof [sha256.Size]byte) {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		t.Fatalf("stream is not valid gzip: %v", err)
	}
	defer gz.Close()
	tarReader := tar.NewReader(gz)

	var (
		proofFound   bool
		nestedFound  bool
		emptyFound   bool
		symlinkFound bool
		largeFound   bool
	)
	for {
		header, err := tarReader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("stream is not a valid tar archive: %v", err)
		}
		name := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(header.Name)), "./")
		switch {
		case strings.HasSuffix(name, "/excluded.tmp") || name == "excluded.tmp":
			t.Fatal("downloaded archive contains excluded.tmp")
		case strings.HasSuffix(name, "/proof.txt") || name == "proof.txt":
			content, err := io.ReadAll(tarReader)
			if err != nil {
				t.Fatal(err)
			}
			if string(content) == "streamed from minio" {
				proofFound = true
			}
		case strings.HasSuffix(name, "/nested/data.bin") || name == "nested/data.bin":
			content, err := io.ReadAll(tarReader)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Equal(content, []byte{0x00, 0x01, 0xfe, 0xff}) {
				nestedFound = true
			}
		case strings.HasSuffix(name, "/large-random.bin") || name == "large-random.bin":
			hash := sha256.New()
			if _, err := io.Copy(hash, tarReader); err != nil {
				t.Fatal(err)
			}
			largeFound = bytes.Equal(hash.Sum(nil), largeProof[:])
		case (strings.HasSuffix(name, "/empty") || name == "empty") && header.Typeflag == tar.TypeDir:
			emptyFound = true
		case (strings.HasSuffix(name, "/proof-link") || name == "proof-link") && header.Typeflag == tar.TypeSymlink:
			if header.Linkname == "proof.txt" {
				symlinkFound = true
			}
		}
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip stream did not close cleanly: %v", err)
	}

	if !proofFound || !nestedFound || !emptyFound || !symlinkFound || !largeFound {
		t.Fatalf("archive contents incomplete: proof=%t nested=%t empty=%t symlink=%t large=%t", proofFound, nestedFound, emptyFound, symlinkFound, largeFound)
	}
}

func writeDeterministicS3Proof(t *testing.T, path string, size int64) [sha256.Size]byte {
	t.Helper()
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.New()
	written, copyErr := io.CopyN(io.MultiWriter(file, hash), rand.New(rand.NewSource(42)), size)
	closeErr := file.Close()
	if copyErr != nil {
		t.Fatal(copyErr)
	}
	if closeErr != nil {
		t.Fatal(closeErr)
	}
	if written != size {
		t.Fatalf("large S3 proof wrote %d bytes, want %d", written, size)
	}
	var sum [sha256.Size]byte
	copy(sum[:], hash.Sum(nil))
	return sum
}

func assertFileSHA256(t *testing.T, path string, want [sha256.Size]byte) {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		t.Fatal(err)
	}
	if got := hash.Sum(nil); !bytes.Equal(got, want[:]) {
		t.Fatalf("SHA-256 mismatch for %s", path)
	}
}

func createS3TestSnapshot(t *testing.T, ctx context.Context, cfg Config, source string) *Snapshot {
	t.Helper()
	repository, err := NewS3Repository(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	if err := repository.Initialize(ctx); err != nil {
		t.Fatalf("failed to initialize test repository: %v", err)
	}
	snapshot, err := repository.CreateSnapshot(ctx, source, map[string]string{"test": "prefix-compatibility"}, "")
	if err != nil {
		t.Fatalf("failed to create test snapshot: %v", err)
	}
	return snapshot
}

func requireS3TestEnv(t *testing.T, name string) string {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s is required when ELYTRA_TEST_S3_ENDPOINT is set", name)
	}
	return value
}
