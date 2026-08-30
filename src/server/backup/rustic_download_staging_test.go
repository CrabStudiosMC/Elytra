package backup

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

func setDownloadStagingTestConfig(temp, nodeID, root string) {
	elytraconfig.Set(&elytraconfig.Configuration{
		Uuid:                  nodeID,
		AuthenticationTokenId: "download-staging-test-token-id",
		AuthenticationToken:   "download-staging-test-token",
		System: elytraconfig.SystemConfiguration{
			RootDirectory: root,
			TmpDirectory:  temp,
		},
	})
}

func rewriteStageSession(t *testing.T, stagePath, session string) {
	t.Helper()
	markerPath := filepath.Join(stagePath, downloadStageMarker)
	marker, err := readDownloadMarker(markerPath)
	require.NoError(t, err)
	marker.Session = session
	contents, err := json.Marshal(marker)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(markerPath, contents, SecureFileMode))
}

func TestCleanupDownloadStagingRemovesOnlyMarkedPriorSessions(t *testing.T) {
	temp := t.TempDir()
	setDownloadStagingTestConfig(temp, "node-a", filepath.Join(temp, "state"))
	root, owner, err := prepareDownloadStagingRoot()
	require.NoError(t, err)

	activeStage, activePayload, err := createDownloadStage(root, owner)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(activePayload, "active"), []byte("active"), 0o600))

	staleStage, stalePayload, err := createDownloadStage(root, owner)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(stalePayload, "stale"), []byte("stale"), 0o600))
	rewriteStageSession(t, staleStage, uuid.NewString())

	unmarked := filepath.Join(root, "stage-123456")
	require.NoError(t, os.Mkdir(unmarked, SecureDirMode))
	require.NoError(t, os.WriteFile(filepath.Join(unmarked, "foreign"), []byte("foreign"), 0o600))
	interrupted := filepath.Join(root, "stage-345678")
	require.NoError(t, os.Mkdir(interrupted, SecureDirMode))

	outside := filepath.Join(temp, "outside")
	require.NoError(t, os.Mkdir(outside, SecureDirMode))
	symlink := filepath.Join(root, "stage-789012")
	require.NoError(t, os.Symlink(outside, symlink))
	unrelated := filepath.Join(root, "operator-note")
	require.NoError(t, os.WriteFile(unrelated, []byte("keep"), 0o600))

	result, err := CleanupDownloadStaging()
	require.NoError(t, err)
	require.Equal(t, DownloadStagingCleanupResult{Removed: 2, Preserved: 1, Skipped: 3}, result)
	require.NoDirExists(t, staleStage)
	require.NoDirExists(t, interrupted, "an empty stage interrupted before marker creation should be reclaimed")
	require.DirExists(t, activeStage, "the current process's active stage must be preserved")
	require.DirExists(t, unmarked, "an unmarked directory must never be removed")
	symlinkInfo, err := os.Lstat(symlink)
	require.NoError(t, err)
	require.NotZero(t, symlinkInfo.Mode()&os.ModeSymlink, "a symlink that resembles a stage must never be followed or removed")
	require.DirExists(t, outside)
	require.FileExists(t, unrelated)
}

func TestCleanupDownloadStagingWaitsForActiveDownloadLease(t *testing.T) {
	temp := t.TempDir()
	setDownloadStagingTestConfig(temp, "node-a", filepath.Join(temp, "state"))
	root, owner, err := prepareDownloadStagingRoot()
	require.NoError(t, err)
	stage, _, err := createDownloadStage(root, owner)
	require.NoError(t, err)
	// Make the stage eligible for stale cleanup so this test exercises the
	// lifecycle lease rather than the same-session marker exemption.
	rewriteStageSession(t, stage, uuid.NewString())

	release := acquireDownloadStagingLease()
	type cleanupOutcome struct {
		result DownloadStagingCleanupResult
		err    error
	}
	done := make(chan cleanupOutcome, 1)
	go func() {
		result, err := CleanupDownloadStaging()
		done <- cleanupOutcome{result: result, err: err}
	}()

	select {
	case outcome := <-done:
		t.Fatalf("cleanup completed while a download lease was active: %+v, %v", outcome.result, outcome.err)
	case <-time.After(100 * time.Millisecond):
	}
	require.DirExists(t, stage)
	release()

	select {
	case outcome := <-done:
		require.NoError(t, outcome.err)
		require.Equal(t, 1, outcome.result.Removed)
	case <-time.After(3 * time.Second):
		t.Fatal("cleanup did not continue after the download lease was released")
	}
	require.NoDirExists(t, stage)
}

func TestCleanupDownloadStagingDoesNotCrossNodeIdentity(t *testing.T) {
	temp := t.TempDir()
	setDownloadStagingTestConfig(temp, "node-a", filepath.Join(temp, "node-a-state"))
	rootA, ownerA, err := prepareDownloadStagingRoot()
	require.NoError(t, err)
	stageA, _, err := createDownloadStage(rootA, ownerA)
	require.NoError(t, err)
	rewriteStageSession(t, stageA, uuid.NewString())

	setDownloadStagingTestConfig(temp, "node-b", filepath.Join(temp, "node-b-state"))
	result, err := CleanupDownloadStaging()
	require.NoError(t, err)
	require.Equal(t, DownloadStagingCleanupResult{}, result)
	require.DirExists(t, stageA, "cleanup for another node identity must not inspect or remove this stage")
}

func TestCleanupDownloadStagingFailsClosedOnRootMarkerMismatch(t *testing.T) {
	temp := t.TempDir()
	setDownloadStagingTestConfig(temp, "node-a", filepath.Join(temp, "state"))
	root, owner, err := prepareDownloadStagingRoot()
	require.NoError(t, err)
	stage, _, err := createDownloadStage(root, owner)
	require.NoError(t, err)
	rewriteStageSession(t, stage, uuid.NewString())

	markerPath := filepath.Join(root, downloadOwnerMarker)
	marker, err := readDownloadMarker(markerPath)
	require.NoError(t, err)
	marker.Owner = "another-owner"
	contents, err := json.Marshal(marker)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(markerPath, contents, SecureFileMode))

	result, err := CleanupDownloadStaging()
	require.ErrorContains(t, err, "does not match this node")
	require.Equal(t, DownloadStagingCleanupResult{}, result)
	require.DirExists(t, stage)
}

func TestRemoveDownloadStageRejectsPathsOutsideOwnedRoot(t *testing.T) {
	temp := t.TempDir()
	setDownloadStagingTestConfig(temp, "node-a", filepath.Join(temp, "state"))
	root, _, err := prepareDownloadStagingRoot()
	require.NoError(t, err)
	outside := filepath.Join(temp, "stage-123456")
	require.NoError(t, os.Mkdir(outside, SecureDirMode))

	err = removeDownloadStage(root, outside)
	require.ErrorContains(t, err, "refusing to remove unsafe")
	require.DirExists(t, outside)
}

func TestPrepareDownloadStagingRootRejectsUnmarkedPreexistingRoot(t *testing.T) {
	temp := t.TempDir()
	setDownloadStagingTestConfig(temp, "node-a", filepath.Join(temp, "state"))
	base, err := resolveDownloadTempBase(temp, false)
	require.NoError(t, err)
	owner := downloadStagingOwner(elytraconfig.Get(), base)
	root := filepath.Join(base, downloadStagingRootPrefix+owner)
	require.NoError(t, os.Mkdir(root, SecureDirMode))
	require.NoError(t, os.WriteFile(filepath.Join(root, "foreign"), []byte("do not delete"), 0o600))

	_, _, err = prepareDownloadStagingRoot()
	require.ErrorContains(t, err, "verify backup download staging ownership")
	require.FileExists(t, filepath.Join(root, "foreign"))
}

func TestInterruptedDownloadStagingRootIsSafelyRecovered(t *testing.T) {
	t.Run("startup cleanup removes empty interrupted root", func(t *testing.T) {
		temp := t.TempDir()
		setDownloadStagingTestConfig(temp, "node-a", filepath.Join(temp, "state"))
		base, err := resolveDownloadTempBase(temp, false)
		require.NoError(t, err)
		owner := downloadStagingOwner(elytraconfig.Get(), base)
		root := filepath.Join(base, downloadStagingRootPrefix+owner)
		require.NoError(t, os.Mkdir(root, SecureDirMode))

		result, err := CleanupDownloadStaging()
		require.NoError(t, err)
		require.Equal(t, DownloadStagingCleanupResult{}, result)
		require.NoDirExists(t, root)
	})

	t.Run("download initialization repairs partial root marker", func(t *testing.T) {
		temp := t.TempDir()
		setDownloadStagingTestConfig(temp, "node-b", filepath.Join(temp, "state"))
		base, err := resolveDownloadTempBase(temp, false)
		require.NoError(t, err)
		owner := downloadStagingOwner(elytraconfig.Get(), base)
		root := filepath.Join(base, downloadStagingRootPrefix+owner)
		require.NoError(t, os.Mkdir(root, SecureDirMode))
		require.NoError(t, os.WriteFile(filepath.Join(root, downloadOwnerMarker), []byte("partial"), SecureFileMode))

		preparedRoot, preparedOwner, err := prepareDownloadStagingRoot()
		require.NoError(t, err)
		require.Equal(t, root, preparedRoot)
		require.Equal(t, owner, preparedOwner)
		require.NoError(t, validateDownloadStagingRoot(preparedRoot, preparedOwner))
	})
}
