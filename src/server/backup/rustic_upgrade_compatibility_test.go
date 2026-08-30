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
	if _, err := getRusticBinary(); err != nil {
		t.Fatalf("current rustic binary is unavailable: %v", err)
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
	if err := download.DownloadTarGz(ctx, &archive); err != nil {
		t.Fatalf("disk-backed download failed against legacy repository: %v", err)
	}
	assertUpgradeArchive(t, archive.Bytes(), proof)
	stagedEntries, err := os.ReadDir(downloadTemp)
	if err != nil {
		t.Fatalf("failed to inspect download staging cleanup: %v", err)
	}
	if len(stagedEntries) != 0 {
		t.Fatalf("disk-backed legacy download left %d staging entries", len(stagedEntries))
	}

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

	newSnapshot, err := repository.CreateSnapshot(ctx, sourcePath, map[string]string{
		"server_uuid": serverID,
		"backup_uuid": newBackupUUID,
		"type":        "server_backup",
	}, "")
	if err != nil {
		t.Fatalf("current rustic could not append to legacy repository: %v", err)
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
