package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

func TestBackupIgnorePatterns(t *testing.T) {
	root := t.TempDir()
	cfg, err := config.NewAtPath(filepath.Join(root, "config.yml"))
	require.NoError(t, err)
	if previous := config.GetIfConfigured(); previous != nil {
		t.Cleanup(func() { config.Set(previous) })
	}
	cfg.AuthenticationToken = "backup-ignore-test"
	config.Set(cfg)

	fsys, err := filesystem.New(root, 0, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = fsys.UnixFS().Close() })
	s := &Server{fs: fsys}
	ctx := context.Background()
	path := filepath.Join(root, ".pteroignore")

	got, err := s.BackupIgnorePatterns(ctx, "")
	require.NoError(t, err)
	require.Empty(t, got)

	for _, rules := range []string{
		"logs/\n*.tmp\n!keep.tmp\n",
		"#" + strings.Repeat("a", filesystem.MaxIgnoreLength-1),
	} {
		require.NoError(t, os.WriteFile(path, []byte(rules), 0o600))
		got, err = s.BackupIgnorePatterns(ctx, "")
		require.NoError(t, err)
		require.Equal(t, rules, got)
	}

	require.NoError(t, os.WriteFile(path, []byte(strings.Repeat("a", filesystem.MaxIgnoreLength+1)), 0o600))
	got, err = s.BackupIgnorePatterns(ctx, "")
	require.Error(t, err)
	require.Empty(t, got)

	got, err = s.BackupIgnorePatterns(ctx, "logs/\n")
	require.NoError(t, err)
	require.Equal(t, "logs/\n", got)

	tooManyPatterns := strings.Repeat("logs/\n", filesystem.MaxIgnorePatterns+1)
	require.NoError(t, os.WriteFile(path, []byte(tooManyPatterns), 0o600))
	for _, explicit := range []string{"", tooManyPatterns} {
		got, err = s.BackupIgnorePatterns(ctx, explicit)
		require.Error(t, err)
		require.Empty(t, got)
	}

	require.NoError(t, os.Remove(path))
	require.NoError(t, os.WriteFile(filepath.Join(root, "rules"), []byte("logs/\n"), 0o600))
	require.NoError(t, os.Symlink("rules", path))
	got, err = s.BackupIgnorePatterns(ctx, "")
	require.Error(t, err)
	require.Empty(t, got)
}

func TestBackupIgnorePatternsHonoursCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var s Server
	got, err := s.BackupIgnorePatterns(ctx, "")
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, got)
}
