package filesystem

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestAtomicStagedRestoreExactReplacement(t *testing.T) {
	parent := t.TempDir()
	live := filepath.Join(parent, "server")
	stage := filepath.Join(parent, "stage")
	require.NoError(t, os.Mkdir(live, 0o755))
	require.NoError(t, os.Mkdir(stage, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(live, "stale.txt"), []byte("stale"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(live, "same.txt"), []byte("old"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(stage, "same.txt"), []byte("snapshot"), 0o644))

	require.NoError(t, AtomicExchangeDirectories(live, stage))
	contents, err := os.ReadFile(filepath.Join(live, "same.txt"))
	require.NoError(t, err)
	require.Equal(t, "snapshot", string(contents))
	_, err = os.Lstat(filepath.Join(live, "stale.txt"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestAtomicStagedRestoreOverlayPreservesOnlyLiveMissingEntries(t *testing.T) {
	parent := t.TempDir()
	live := filepath.Join(parent, "server")
	stage := filepath.Join(parent, "stage")
	require.NoError(t, os.MkdirAll(filepath.Join(live, "shared"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(stage, "shared"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(live, "shared", "live-only.txt"), []byte("keep"), 0o640))
	require.NoError(t, os.WriteFile(filepath.Join(live, "shared", "collision.txt"), []byte("old"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(stage, "shared", "collision.txt"), []byte("snapshot"), 0o644))

	require.NoError(t, MergeMissingTreeNoFollow(live, stage))
	require.NoError(t, AtomicExchangeDirectories(live, stage))
	contents, err := os.ReadFile(filepath.Join(live, "shared", "collision.txt"))
	require.NoError(t, err)
	require.Equal(t, "snapshot", string(contents))
	contents, err = os.ReadFile(filepath.Join(live, "shared", "live-only.txt"))
	require.NoError(t, err)
	require.Equal(t, "keep", string(contents))
}

func TestMergeMissingTreeDoesNotFollowSymlinkTrap(t *testing.T) {
	parent := t.TempDir()
	live := filepath.Join(parent, "server")
	stage := filepath.Join(parent, "stage")
	outside := filepath.Join(parent, "outside")
	for _, path := range []string{live, stage, outside} {
		require.NoError(t, os.Mkdir(path, 0o755))
	}
	require.NoError(t, os.WriteFile(filepath.Join(outside, "secret.txt"), []byte("outside"), 0o600))
	require.NoError(t, os.Symlink(outside, filepath.Join(live, "trap")))

	require.NoError(t, MergeMissingTreeNoFollow(live, stage))
	info, err := os.Lstat(filepath.Join(stage, "trap"))
	require.NoError(t, err)
	require.NotZero(t, info.Mode()&os.ModeSymlink)
	link, err := os.Readlink(filepath.Join(stage, "trap"))
	require.NoError(t, err)
	require.Equal(t, outside, link)
	contents, err := os.ReadFile(filepath.Join(outside, "secret.txt"))
	require.NoError(t, err)
	require.Equal(t, "outside", string(contents))
}

func TestMergeMissingTreeRejectsSpecialFiles(t *testing.T) {
	live := t.TempDir()
	stage := t.TempDir()
	require.NoError(t, unix.Mkfifo(filepath.Join(live, "pipe"), 0o600))
	require.Error(t, MergeMissingTreeNoFollow(live, stage))
	_, err := os.Lstat(filepath.Join(stage, "pipe"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestMergeMissingTreeEnforcesSharedBudgetBeforeCreate(t *testing.T) {
	parent := t.TempDir()
	live := filepath.Join(parent, "server")
	stage := filepath.Join(parent, ".server.restore-stage")
	require.NoError(t, os.Mkdir(live, 0o755))
	require.NoError(t, os.Mkdir(stage, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(live, "live-only.bin"), []byte("xx"), 0o600))

	budget, err := NewRestoreBudget(stage, 1)
	require.NoError(t, err)
	err = MergeMissingTreeNoFollowBudget(live, stage, budget)
	require.ErrorContains(t, err, "maximum allowed logical size")
	require.NoFileExists(t, filepath.Join(stage, "live-only.bin"))
}

func TestAtomicExchangeProbeAndRollback(t *testing.T) {
	parent := t.TempDir()
	require.NoError(t, ProbeAtomicDirectoryExchange(parent))
	live := filepath.Join(parent, "server")
	stage := filepath.Join(parent, "stage")
	require.NoError(t, os.Mkdir(live, 0o755))
	require.NoError(t, os.Mkdir(stage, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(live, "marker"), []byte("live"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(stage, "marker"), []byte("stage"), 0o644))

	require.NoError(t, AtomicExchangeDirectories(live, stage))
	require.NoError(t, AtomicExchangeDirectories(live, stage))
	contents, err := os.ReadFile(filepath.Join(live, "marker"))
	require.NoError(t, err)
	require.Equal(t, "live", string(contents))
}
