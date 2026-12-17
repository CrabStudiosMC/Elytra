package backup

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	elytraconfig "github.com/pyrohost/elytra/src/config"
	"github.com/stretchr/testify/require"
)

// Keep both entry points so CI can run each pinned legacy binary against
// local storage and an isolated S3 bucket independently.
func TestLocalRepositoryRusticUpgradeCompatibility(t *testing.T) {
	checkUpgrade(t, "local")
}

func TestS3RepositoryMinIORusticUpgradeCompatibility(t *testing.T) {
	checkUpgrade(t, "s3")
}

func checkUpgrade(t *testing.T, backend string) {
	t.Helper()
	legacy := os.Getenv("ELYTRA_TEST_RUSTIC_LEGACY_BINARY")
	if legacy == "" {
		t.Skip("ELYTRA_TEST_RUSTIC_LEGACY_BINARY is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	cfg := Config{ServerUUID: uuid.NewString(), Password: uuid.NewString(), BackupType: backend}
	if backend == "s3" {
		cfg = newS3Fixture(t).legacyConfig()
	} else {
		setRepositoryTestPaths(t)
		cfg.LocalPath = t.TempDir()
	}

	source, proof := t.TempDir(), []byte(uuid.NewString())
	require.NoError(t, os.WriteFile(filepath.Join(source, "proof.txt"), proof, 0600))
	require.NoError(t, os.WriteFile(filepath.Join(source, "excluded.tmp"), proof, 0600))
	tags := snapshotTags(cfg.ServerUUID)
	shortID := seedLegacySnapshot(t, ctx, legacy, cfg, source, tags)

	current, err := NewRusticBackup(nil, cfg)
	require.NoError(t, err)
	defer current.Close()
	repo := current.GetRepository()
	exists, err := repo.Exists(ctx)
	require.NoError(t, err)
	require.True(t, exists)
	old, err := repo.GetSnapshot(ctx, tags["backup_uuid"])
	require.NoError(t, err)
	require.NotEmpty(t, shortID)
	require.True(t, strings.HasPrefix(old.ID, shortID))
	matches, err := repo.ListSnapshots(ctx, tags)
	require.NoError(t, err)
	require.Len(t, matches, 1)
	require.Equal(t, old.ID, matches[0].ID)
	checkRepositoryHealth(t, ctx, repo, old.ID)

	target, err := rusticDumpTarget(old.ID, source)
	require.NoError(t, err)
	var archive bytes.Buffer
	require.NoError(t, repo.(rusticArchiveStreamer).streamSnapshotTarGz(ctx, target, &archive))
	checkSnapshotArchive(t, &archive, proof, nil)

	// Older snapshots can omit the summary totals used for staging.
	old.RestoreMetadataKnown, old.RestoreBytes, old.RestoreEntries = false, 0, 0
	current.snapshot = old
	archive.Reset()
	require.NoError(t, current.DownloadTarGz(ctx, &archive))
	checkSnapshotArchive(t, &archive, proof, nil)
	assertNoOwnedDownloadStages(t, elytraconfig.Get().System.TmpDirectory)

	restore := t.TempDir()
	require.NoError(t, repo.RestoreSnapshot(ctx, old.ID, restore, source))
	checkProofFile(t, restore, "proof.txt", proof)
	ignore, err := createIgnoreFile("excluded.tmp\n")
	require.NoError(t, err)
	defer os.Remove(ignore)
	next, err := repo.CreateSnapshot(ctx, source, snapshotTags(cfg.ServerUUID), ignore)
	require.NoError(t, err)
	restore = t.TempDir()
	require.NoError(t, repo.RestoreSnapshot(ctx, next.ID, restore, source))
	checkProofFile(t, restore, "proof.txt", proof)
	require.NoFileExists(t, filepath.Join(restore, "excluded.tmp"))
	require.NoError(t, repo.DeleteSnapshots(ctx, []string{old.ID, next.ID}))
	require.NoError(t, repo.Prune(ctx))
	remaining, err := repo.ListSnapshots(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, remaining)
}

func seedLegacySnapshot(t *testing.T, ctx context.Context, binary string, cfg Config, source string, tags map[string]string) string {
	t.Helper()
	var profile []string
	var dir string
	env := os.Environ()
	if cfg.BackupType == "s3" {
		seed, err := NewS3Repository(cfg)
		require.NoError(t, err)
		defer seed.Close()
		dir, profile = seed.tempDir, []string{"--use-profile", seed.configuredProfile}
	} else {
		env = append(env, "RUSTIC_REPOSITORY="+cfg.LocalPath, "RUSTIC_PASSWORD="+cfg.Password)
	}
	run := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, binary, append(profile, args...)...)
		cmd.Dir, cmd.Env = dir, env
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "legacy Rustic %s: %s", args[0], out)
		return string(out)
	}
	run("init")
	return extractSnapshotID(run("backup", "--tag", "server_uuid:"+cfg.ServerUUID,
		"--tag", "backup_uuid:"+tags["backup_uuid"], "--tag", "type:server_backup", source))
}
