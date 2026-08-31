package backup

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

// TestLocalRepositoryRusticUpgradeCompatibility is opt-in because it requires
// both the previous production Rustic binary and the current binary in PATH.
// It creates a repository with the old binary, then exercises every Rustic
// command/output contract used by Elytra with the current binary.
func TestLocalRepositoryRusticUpgradeCompatibility(t *testing.T) {
	legacyBinary := os.Getenv("ELYTRA_TEST_RUSTIC_LEGACY_BINARY")
	if legacyBinary == "" {
		t.Skip("ELYTRA_TEST_RUSTIC_LEGACY_BINARY is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	root := t.TempDir()
	downloadTemp := filepath.Join(root, "download-staging")
	elytraconfig.Set(&elytraconfig.Configuration{
		AuthenticationToken: "isolated-rustic-upgrade-test-token",
		System: elytraconfig.SystemConfiguration{
			TmpDirectory: downloadTemp,
		},
	})
	if _, err := getRusticBinary(); err != nil {
		t.Fatalf("current rustic binary is unavailable: %v", err)
	}
	repositoryPath := filepath.Join(root, "repository")
	sourcePath := filepath.Join(root, "source")
	if err := os.MkdirAll(repositoryPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(sourcePath, 0o700); err != nil {
		t.Fatal(err)
	}
	proof := []byte("repository created by the previous Rustic release")
	if err := os.WriteFile(filepath.Join(sourcePath, "proof.txt"), proof, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sourcePath, "excluded.tmp"), []byte("must not enter the new snapshot"), 0o600); err != nil {
		t.Fatal(err)
	}

	const (
		password         = "rustic-upgrade-compatibility-password"
		serverID         = "66666666-6666-4666-8666-666666666666"
		legacyBackupUUID = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
		newBackupUUID    = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
	)
	legacyEnv := append(os.Environ(),
		"RUSTIC_REPOSITORY="+repositoryPath,
		"RUSTIC_PASSWORD="+password,
	)
	runLegacyRustic := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, legacyBinary, args...)
		cmd.Env = legacyEnv
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("legacy rustic %v failed: %v\n%s", args, err, output)
		}
		return string(output)
	}

	runLegacyRustic("init")
	legacyOutput := runLegacyRustic(
		"backup",
		"--tag", "server_uuid:"+serverID,
		"--tag", "backup_uuid:"+legacyBackupUUID,
		"--tag", "type:server_backup",
		sourcePath,
	)
	legacyShortID := extractSnapshotID(legacyOutput)
	if legacyShortID == "" {
		t.Fatalf("legacy backup output did not contain a snapshot ID: %s", legacyOutput)
	}

	repository, err := NewLocalRepository(Config{
		ServerUUID: serverID,
		Password:   password,
		BackupType: "local",
		LocalPath:  repositoryPath,
	})
	if err != nil {
		t.Fatal(err)
	}

	if exists, err := repository.Exists(ctx); err != nil || !exists {
		t.Fatalf("current rustic could not open legacy repository: exists=%t err=%v", exists, err)
	}
	legacySnapshot, err := repository.GetSnapshot(ctx, legacyBackupUUID)
	if err != nil {
		t.Fatalf("current rustic could not resolve legacy snapshot: %v", err)
	}
	if legacySnapshot.ID[:8] != legacyShortID {
		t.Fatalf("resolved legacy snapshot %s, want prefix %s", legacySnapshot.ID, legacyShortID)
	}
	filtered, err := repository.ListSnapshots(ctx, map[string]string{
		"server_uuid": serverID,
		"backup_uuid": legacyBackupUUID,
		"type":        "server_backup",
	})
	if err != nil || len(filtered) != 1 || filtered[0].ID != legacySnapshot.ID {
		t.Fatalf("filtered legacy snapshot lookup mismatch: snapshots=%v err=%v", filtered, err)
	}
	if _, err := repository.Info(ctx); err != nil {
		t.Fatalf("repoinfo failed against legacy repository: %v", err)
	}
	if size, err := repository.GetRepositorySize(ctx); err != nil || size <= 0 {
		t.Fatalf("repository size failed against legacy repository: size=%d err=%v", size, err)
	}
	sizes, err := repository.GetSnapshotSizes(ctx)
	if err != nil || sizes[legacySnapshot.ID] <= 0 {
		t.Fatalf("snapshot sizes failed against legacy repository: sizes=%v err=%v", sizes, err)
	}

	for _, options := range []CheckOptions{
		{},
		{ReadDataSubsetPercent: 5},
		{ReadDataSubsetPercent: 100},
	} {
		result, err := repository.Check(ctx, options)
		if err != nil || result == nil || !result.OK {
			t.Fatalf("integrity check %+v failed: result=%+v err=%v", options, result, err)
		}
	}

	var archive bytes.Buffer
	dumpTarget, err := rusticDumpTarget(legacySnapshot.ID, sourcePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.streamSnapshotTarGz(ctx, dumpTarget, &archive); err != nil {
		t.Fatalf("streamed dump failed against legacy repository: %v", err)
	}
	assertUpgradeArchive(t, archive.Bytes(), proof)

	archive.Reset()
	download := &RusticBackup{repository: repository, snapshot: legacySnapshot}
	if err := download.StreamDownloadTarGz(ctx, &archive); err != nil {
		t.Fatalf("experimental streaming download failed against legacy repository: %v", err)
	}
	assertUpgradeArchive(t, archive.Bytes(), proof)

	archive.Reset()
	// Force the historical compatibility path even if this particular legacy
	// binary happened to persist complete summary totals. Production contains
	// older snapshots where one or more totals are absent.
	legacySnapshot.RestoreMetadataKnown = false
	legacySnapshot.RestoreBytes = 0
	legacySnapshot.RestoreEntries = 0
	if err := download.DownloadTarGz(ctx, &archive); err != nil {
		t.Fatalf("disk-backed download failed against legacy repository: %v", err)
	}
	assertUpgradeArchive(t, archive.Bytes(), proof)
	assertNoOwnedDownloadStages(t, downloadTemp)

	restorePath := filepath.Join(root, "restore")
	if err := os.MkdirAll(restorePath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := repository.RestoreSnapshot(ctx, legacySnapshot.ID, restorePath, sourcePath); err != nil {
		t.Fatalf("restore failed against legacy repository: %v", err)
	}
	restored, err := os.ReadFile(filepath.Join(restorePath, "proof.txt"))
	if err != nil || !bytes.Equal(restored, proof) {
		t.Fatalf("restored legacy data mismatch: content=%q err=%v", restored, err)
	}

	ignoreFile, err := createIgnoreFile("excluded.tmp\n")
	if err != nil {
		t.Fatalf("failed to create compatibility ignore file: %v", err)
	}
	defer os.Remove(ignoreFile)
	newSnapshot, err := repository.CreateSnapshot(ctx, sourcePath, map[string]string{
		"server_uuid": serverID,
		"backup_uuid": newBackupUUID,
		"type":        "server_backup",
	}, ignoreFile)
	if err != nil {
		t.Fatalf("current rustic could not append to legacy repository: %v", err)
	}
	filteredRestorePath := filepath.Join(root, "filtered-restore")
	if err := os.MkdirAll(filteredRestorePath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := repository.RestoreSnapshot(ctx, newSnapshot.ID, filteredRestorePath, sourcePath); err != nil {
		t.Fatalf("failed to restore snapshot created with custom ignore file: %v", err)
	}
	if restored, err := os.ReadFile(filepath.Join(filteredRestorePath, "proof.txt")); err != nil || !bytes.Equal(restored, proof) {
		t.Fatalf("included file missing from custom-ignore snapshot: content=%q err=%v", restored, err)
	}
	if _, err := os.Stat(filepath.Join(filteredRestorePath, "excluded.tmp")); !os.IsNotExist(err) {
		t.Fatalf("custom-ignore snapshot contains excluded.tmp: %v", err)
	}
	if err := repository.DeleteSnapshots(ctx, []string{legacySnapshot.ID, newSnapshot.ID}); err != nil {
		t.Fatalf("batched forget failed against upgraded repository: %v", err)
	}
	if err := repository.Prune(ctx); err != nil {
		t.Fatalf("prune failed against upgraded repository: %v", err)
	}
	remaining, err := repository.ListSnapshots(ctx, nil)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("upgraded repository still contains snapshots: snapshots=%v err=%v", remaining, err)
	}
}

// TestS3RepositoryMinIORusticUpgradeCompatibility is the S3 counterpart to
// the local upgrade contract above. Production repositories are typically
// remote, so a local-only compatibility test cannot catch changes in Rustic's
// OpenDAL backend, profile parsing, dump/restore path, or S3 object layout.
func TestS3RepositoryMinIORusticUpgradeCompatibility(t *testing.T) {
	legacyBinary := os.Getenv("ELYTRA_TEST_RUSTIC_LEGACY_BINARY")
	if legacyBinary == "" {
		t.Skip("ELYTRA_TEST_RUSTIC_LEGACY_BINARY is not set")
	}
	endpoint := os.Getenv("ELYTRA_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("ELYTRA_TEST_S3_ENDPOINT is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	root := t.TempDir()
	downloadTemp := filepath.Join(root, "download-staging")
	elytraconfig.Set(&elytraconfig.Configuration{
		AuthenticationToken: "isolated-rustic-s3-upgrade-test-token",
		System: elytraconfig.SystemConfiguration{
			TmpDirectory: downloadTemp,
		},
	})
	if _, err := getRusticBinary(); err != nil {
		t.Fatalf("current rustic binary is unavailable: %v", err)
	}

	s3 := &S3Config{
		Bucket:          requireS3TestEnv(t, "ELYTRA_TEST_S3_BUCKET"),
		Region:          "us-east-1",
		Endpoint:        endpoint,
		AccessKeyID:     requireS3TestEnv(t, "ELYTRA_TEST_S3_ACCESS_KEY"),
		SecretAccessKey: requireS3TestEnv(t, "ELYTRA_TEST_S3_SECRET_KEY"),
		ForcePathStyle:  true,
	}
	const (
		password         = "rustic-s3-upgrade-compatibility-password"
		serverID         = "77777777-7777-4777-8777-777777777777"
		legacyBackupUUID = "aaaaaaaa-7777-4777-8777-777777777777"
		newBackupUUID    = "bbbbbbbb-7777-4777-8777-777777777777"
	)
	repositoryRoot := "rustic-repos/" + serverID
	purgeClient, err := newRepositoryPurgeClient(s3)
	if err != nil {
		t.Fatal(err)
	}
	if err := purgeExactS3Prefix(ctx, purgeClient, s3.Bucket, repositoryRoot); err != nil {
		t.Fatalf("clean stale S3 upgrade fixture: %v", err)
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
		defer cleanupCancel()
		if err := purgeExactS3Prefix(cleanupCtx, purgeClient, s3.Bucket, repositoryRoot); err != nil {
			t.Errorf("clean S3 upgrade fixture: %v", err)
		}
	}()

	sourcePath := filepath.Join(root, "source")
	if err := os.MkdirAll(sourcePath, 0o700); err != nil {
		t.Fatal(err)
	}
	proof := []byte("S3 repository created by the previous Rustic release")
	if err := os.WriteFile(filepath.Join(sourcePath, "proof.txt"), proof, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sourcePath, "excluded.tmp"), []byte("must be excluded"), 0o600); err != nil {
		t.Fatal(err)
	}

	seedRepository, err := NewS3Repository(Config{
		ServerUUID: serverID,
		Password:   password,
		BackupType: "s3",
		S3Config:   s3,
	})
	if err != nil {
		t.Fatal(err)
	}
	runLegacyRustic := func(args ...string) string {
		t.Helper()
		profileArgs := append([]string{"--use-profile", seedRepository.configuredProfile}, args...)
		cmd := exec.CommandContext(ctx, legacyBinary, profileArgs...)
		cmd.Dir = seedRepository.tempDir
		cmd.Env = os.Environ()
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("legacy Rustic S3 %v failed: %v\n%s", args, err, output)
		}
		return string(output)
	}
	runLegacyRustic("init")
	legacyOutput := runLegacyRustic(
		"backup",
		"--tag", "server_uuid:"+serverID,
		"--tag", "backup_uuid:"+legacyBackupUUID,
		"--tag", "type:server_backup",
		sourcePath,
	)
	legacyShortID := extractSnapshotID(legacyOutput)
	if legacyShortID == "" {
		t.Fatalf("legacy S3 backup output did not contain a snapshot ID: %s", legacyOutput)
	}
	if err := seedRepository.Close(); err != nil {
		t.Fatal(err)
	}

	repository, err := NewS3Repository(Config{
		ServerUUID: serverID,
		Password:   password,
		BackupType: "s3",
		S3Config:   s3,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	if exists, err := repository.Exists(ctx); err != nil || !exists {
		t.Fatalf("current Rustic could not open legacy S3 repository: exists=%t err=%v", exists, err)
	}
	legacySnapshot, err := repository.GetSnapshot(ctx, legacyBackupUUID)
	if err != nil {
		t.Fatalf("current Rustic could not resolve legacy S3 snapshot: %v", err)
	}
	if legacySnapshot.ID[:8] != legacyShortID {
		t.Fatalf("resolved legacy S3 snapshot %s, want prefix %s", legacySnapshot.ID, legacyShortID)
	}
	if _, err := repository.Info(ctx); err != nil {
		t.Fatalf("repoinfo failed against legacy S3 repository: %v", err)
	}
	if size, err := repository.GetRepositorySize(ctx); err != nil || size <= 0 {
		t.Fatalf("repository size failed against legacy S3 repository: size=%d err=%v", size, err)
	}
	for _, options := range []CheckOptions{{}, {ReadDataSubsetPercent: 5}, {ReadDataSubsetPercent: 100}} {
		result, err := repository.Check(ctx, options)
		if err != nil || result == nil || !result.OK {
			t.Fatalf("legacy S3 integrity check %+v failed: result=%+v err=%v", options, result, err)
		}
	}

	var archive bytes.Buffer
	dumpTarget, err := rusticDumpTarget(legacySnapshot.ID, sourcePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.streamSnapshotTarGz(ctx, dumpTarget, &archive); err != nil {
		t.Fatalf("streamed dump failed against legacy S3 repository: %v", err)
	}
	assertUpgradeArchive(t, archive.Bytes(), proof)
	archive.Reset()
	download := &RusticBackup{repository: repository, snapshot: legacySnapshot}
	if err := download.StreamDownloadTarGz(ctx, &archive); err != nil {
		t.Fatalf("experimental streaming download failed against legacy S3 repository: %v", err)
	}
	assertUpgradeArchive(t, archive.Bytes(), proof)

	archive.Reset()
	// Exercise the same read-only metadata fallback against an old S3
	// repository rather than relying on the legacy JSON summary shape.
	legacySnapshot.RestoreMetadataKnown = false
	legacySnapshot.RestoreBytes = 0
	legacySnapshot.RestoreEntries = 0
	if err := download.DownloadTarGz(ctx, &archive); err != nil {
		t.Fatalf("disk-backed download failed against legacy S3 repository: %v", err)
	}
	assertUpgradeArchive(t, archive.Bytes(), proof)
	assertNoOwnedDownloadStages(t, downloadTemp)

	restorePath := filepath.Join(root, "restore")
	if err := os.MkdirAll(restorePath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := repository.RestoreSnapshot(ctx, legacySnapshot.ID, restorePath, sourcePath); err != nil {
		t.Fatalf("restore failed against legacy S3 repository: %v", err)
	}
	restored, err := os.ReadFile(filepath.Join(restorePath, "proof.txt"))
	if err != nil || !bytes.Equal(restored, proof) {
		t.Fatalf("restored legacy S3 data mismatch: content=%q err=%v", restored, err)
	}

	ignoreFile, err := createIgnoreFile("excluded.tmp\n")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(ignoreFile)
	newSnapshot, err := repository.CreateSnapshot(ctx, sourcePath, map[string]string{
		"server_uuid": serverID,
		"backup_uuid": newBackupUUID,
		"type":        "server_backup",
	}, ignoreFile)
	if err != nil {
		t.Fatalf("current Rustic could not append to legacy S3 repository: %v", err)
	}
	if err := repository.DeleteSnapshots(ctx, []string{legacySnapshot.ID, newSnapshot.ID}); err != nil {
		t.Fatalf("batched forget failed against upgraded S3 repository: %v", err)
	}
	if err := repository.Prune(ctx); err != nil {
		t.Fatalf("prune failed against upgraded S3 repository: %v", err)
	}
	remaining, err := repository.ListSnapshots(ctx, nil)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("upgraded S3 repository still contains snapshots: snapshots=%v err=%v", remaining, err)
	}
}

func assertUpgradeArchive(t *testing.T, archive, proof []byte) {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		t.Fatalf("dump output is not gzip: %v", err)
	}
	defer gz.Close()

	reader := tar.NewReader(gz)
	for {
		header, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("dump output is not tar: %v", err)
		}
		if filepath.Base(header.Name) != "proof.txt" {
			continue
		}
		contents, err := io.ReadAll(reader)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(contents, proof) {
			t.Fatalf("dumped proof mismatch: %q", contents)
		}
		return
	}
	t.Fatal("dumped archive does not contain proof.txt")
}
