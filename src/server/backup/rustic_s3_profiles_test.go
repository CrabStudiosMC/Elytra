package backup

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

func rusticS3ProfileTestConfig(base, nodeID string) *elytraconfig.Configuration {
	return &elytraconfig.Configuration{
		Uuid:                  nodeID,
		AuthenticationTokenId: "rustic-s3-profile-test-token-id",
		AuthenticationToken:   "rustic-s3-profile-test-token",
		System: elytraconfig.SystemConfiguration{
			RootDirectory: filepath.Join(base, "state"),
		},
	}
}

func createMarkedRusticS3ProfileForTest(t *testing.T, base string, cfg *elytraconfig.Configuration, session string) string {
	t.Helper()
	resolvedBase, err := resolveRusticS3ProfileBase(base)
	require.NoError(t, err)
	profilePath, err := os.MkdirTemp(resolvedBase, rusticS3ProfilePrefix)
	require.NoError(t, err)
	require.NoError(t, os.Chmod(profilePath, SecureDirMode))
	marker := rusticS3ProfileMarker{
		Version: rusticS3ProfileMarkerVersion,
		Kind:    "rustic-s3-profile",
		Owner:   rusticS3ProfileOwner(cfg, resolvedBase),
		Session: session,
	}
	require.NoError(t, writeRusticS3ProfileMarker(filepath.Join(profilePath, rusticS3ProfileMarkerName), marker))
	return profilePath
}

func rewriteRusticS3ProfileMarker(t *testing.T, profilePath string, mutate func(*rusticS3ProfileMarker)) {
	t.Helper()
	markerPath := filepath.Join(profilePath, rusticS3ProfileMarkerName)
	marker, err := readRusticS3ProfileMarker(markerPath)
	require.NoError(t, err)
	mutate(&marker)
	contents, err := json.Marshal(marker)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(markerPath, contents, SecureFileMode))
}

func TestCleanupRusticS3ProfilesRemovesOnlyMarkedPriorProcessDirectories(t *testing.T) {
	base := t.TempDir()
	cfg := rusticS3ProfileTestConfig(base, "node-a")

	stale := createMarkedRusticS3ProfileForTest(t, base, cfg, uuid.NewString())
	require.NoError(t, os.WriteFile(filepath.Join(stale, "elytra-configured.toml"), []byte("secret"), SecureFileMode))
	active := createMarkedRusticS3ProfileForTest(t, base, cfg, rusticS3ProfileSessionID)
	require.NoError(t, os.WriteFile(filepath.Join(active, "elytra-configured.toml"), []byte("active"), SecureFileMode))

	unmarked, err := os.MkdirTemp(base, rusticS3ProfilePrefix)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(unmarked, "operator-data"), []byte("keep"), SecureFileMode))

	wrongOwner := createMarkedRusticS3ProfileForTest(t, base, cfg, uuid.NewString())
	rewriteRusticS3ProfileMarker(t, wrongOwner, func(marker *rusticS3ProfileMarker) {
		marker.Owner = "another-node"
	})

	outside := filepath.Join(base, "outside")
	require.NoError(t, os.Mkdir(outside, SecureDirMode))
	symlink := filepath.Join(base, rusticS3ProfilePrefix+"123456")
	require.NoError(t, os.Symlink(outside, symlink))

	result, err := cleanupRusticS3ProfilesAt(base, cfg)
	require.NoError(t, err)
	require.Equal(t, RusticS3ProfileCleanupResult{Removed: 1, Preserved: 1, Skipped: 3}, result)
	require.NoDirExists(t, stale)
	require.DirExists(t, active)
	require.DirExists(t, unmarked)
	require.DirExists(t, wrongOwner)
	symlinkInfo, err := os.Lstat(symlink)
	require.NoError(t, err)
	require.NotZero(t, symlinkInfo.Mode()&os.ModeSymlink)
	require.DirExists(t, outside, "cleanup must never follow a profile-shaped symlink")
}

func TestCleanupRusticS3ProfilesPreservesMalformedAndWeakMarkers(t *testing.T) {
	base := t.TempDir()
	cfg := rusticS3ProfileTestConfig(base, "node-a")

	malformed, err := os.MkdirTemp(base, rusticS3ProfilePrefix)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(malformed, rusticS3ProfileMarkerName), []byte("not-json"), SecureFileMode))

	weakMode := createMarkedRusticS3ProfileForTest(t, base, cfg, uuid.NewString())
	require.NoError(t, os.Chmod(filepath.Join(weakMode, rusticS3ProfileMarkerName), 0o644))

	invalidSession := createMarkedRusticS3ProfileForTest(t, base, cfg, uuid.NewString())
	rewriteRusticS3ProfileMarker(t, invalidSession, func(marker *rusticS3ProfileMarker) {
		marker.Session = "not-a-process-uuid"
	})

	result, err := cleanupRusticS3ProfilesAt(base, cfg)
	require.NoError(t, err)
	require.Equal(t, RusticS3ProfileCleanupResult{Skipped: 3}, result)
	require.DirExists(t, malformed)
	require.DirExists(t, weakMode)
	require.DirExists(t, invalidSession)
}

func TestRusticS3ProfileOwnershipIsBoundToNodeIdentity(t *testing.T) {
	base := t.TempDir()
	cfgA := rusticS3ProfileTestConfig(base, "node-a")
	profile := createMarkedRusticS3ProfileForTest(t, base, cfgA, uuid.NewString())

	cfgB := rusticS3ProfileTestConfig(base, "node-b")
	result, err := cleanupRusticS3ProfilesAt(base, cfgB)
	require.NoError(t, err)
	require.Equal(t, RusticS3ProfileCleanupResult{Skipped: 1}, result)
	require.DirExists(t, profile)
}

func TestCreateRusticS3ProfileDirectoryWritesMarkerBeforeCredentials(t *testing.T) {
	base := t.TempDir()
	cfg := rusticS3ProfileTestConfig(base, "node-create")

	profilePath, err := createRusticS3ProfileDirectoryAt(base, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(profilePath) })

	base, err = resolveRusticS3ProfileBase(base)
	require.NoError(t, err)
	require.NoError(t, validateRusticS3ProfileDirectory(profilePath, rusticS3ProfileOwner(cfg, base), rusticS3ProfileSessionID))
	entries, err := os.ReadDir(profilePath)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, rusticS3ProfileMarkerName, entries[0].Name())
}
