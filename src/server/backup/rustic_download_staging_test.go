package backup

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

func setDownloadTempDirectory(t *testing.T) string {
	t.Helper()
	temp := t.TempDir()
	configureStagingNode(temp, "")
	return temp
}

func configureStagingNode(temp, root string) {
	elytraconfig.Set(&elytraconfig.Configuration{
		Uuid:                uuid.NewString(),
		AuthenticationToken: uuid.NewString(),
		System: elytraconfig.SystemConfiguration{
			RootDirectory: root,
			TmpDirectory:  temp,
		},
	})
}

func downloadTestRoot(t *testing.T, temp string) (string, string) {
	t.Helper()
	base, err := resolveDownloadTempBase(temp, false)
	require.NoError(t, err)
	owner := downloadStagingOwner(elytraconfig.Get(), base)
	return filepath.Join(base, downloadStagingRootPrefix+owner), owner
}

func staleDownloadStage(t *testing.T, root, owner string) string {
	t.Helper()
	stagePath, payload, err := createDownloadStage(root, owner)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(payload, "stale"), []byte("stale"), SecureFileMode))
	markerPath := filepath.Join(stagePath, downloadStageMarker)
	marker, err := readDownloadMarker(markerPath)
	require.NoError(t, err)
	marker.Session = uuid.NewString()
	contents, err := json.Marshal(marker)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(markerPath, contents, SecureFileMode))
	return stagePath
}

func assertNoOwnedDownloadStages(t *testing.T, downloadTemp string) {
	t.Helper()
	root, _ := downloadTestRoot(t, downloadTemp)
	entries, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return
	}
	require.NoError(t, err)
	require.Len(t, entries, 1, "only the durable staging ownership marker should remain")
	require.Equal(t, downloadOwnerMarker, entries[0].Name())
}

func TestCleanupDownloadStagingRemovesOnlyMarkedPriorSessions(t *testing.T) {
	temp := setDownloadTempDirectory(t)
	root, owner, err := prepareDownloadStagingRoot()
	require.NoError(t, err)

	activeStage, activePayload, err := createDownloadStage(root, owner)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(activePayload, "active"), []byte("active"), 0o600))

	staleStage := staleDownloadStage(t, root, owner)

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
	setDownloadTempDirectory(t)
	root, owner, err := prepareDownloadStagingRoot()
	require.NoError(t, err)
	stage := staleDownloadStage(t, root, owner)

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
	root := filepath.Join(temp, "state")
	configureStagingNode(temp, root)
	rootA, ownerA, err := prepareDownloadStagingRoot()
	require.NoError(t, err)
	stageA := staleDownloadStage(t, rootA, ownerA)

	configureStagingNode(temp, root)
	result, err := CleanupDownloadStaging()
	require.NoError(t, err)
	require.Equal(t, DownloadStagingCleanupResult{}, result)
	require.DirExists(t, stageA, "cleanup for another node identity must not inspect or remove this stage")
}

func TestCleanupDownloadStagingFailsClosedOnRootMarkerMismatch(t *testing.T) {
	setDownloadTempDirectory(t)
	root, owner, err := prepareDownloadStagingRoot()
	require.NoError(t, err)
	stage := staleDownloadStage(t, root, owner)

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
	temp := setDownloadTempDirectory(t)
	root, _, err := prepareDownloadStagingRoot()
	require.NoError(t, err)
	outside := filepath.Join(temp, "stage-123456")
	require.NoError(t, os.Mkdir(outside, SecureDirMode))

	err = removeDownloadStage(root, outside)
	require.ErrorContains(t, err, "refusing to remove unsafe")
	require.DirExists(t, outside)
}

func TestDownloadStagingInterruptedRoot(t *testing.T) {
	t.Run("preserve unmarked data", func(t *testing.T) {
		root, _ := downloadTestRoot(t, setDownloadTempDirectory(t))
		require.NoError(t, os.Mkdir(root, SecureDirMode))
		foreign := filepath.Join(root, "foreign")
		require.NoError(t, os.WriteFile(foreign, []byte("do not delete"), SecureFileMode))
		_, _, err := prepareDownloadStagingRoot()
		require.ErrorContains(t, err, "verify backup download staging ownership")
		require.FileExists(t, foreign)
	})
	t.Run("clean empty root", func(t *testing.T) {
		root, _ := downloadTestRoot(t, setDownloadTempDirectory(t))
		require.NoError(t, os.Mkdir(root, SecureDirMode))
		result, err := CleanupDownloadStaging()
		require.NoError(t, err)
		require.Equal(t, DownloadStagingCleanupResult{}, result)
		require.NoDirExists(t, root)
	})
	t.Run("repair partial marker", func(t *testing.T) {
		root, owner := downloadTestRoot(t, setDownloadTempDirectory(t))
		require.NoError(t, os.Mkdir(root, SecureDirMode))
		require.NoError(t, os.WriteFile(filepath.Join(root, downloadOwnerMarker), []byte("partial"), SecureFileMode))
		gotRoot, gotOwner, err := prepareDownloadStagingRoot()
		require.NoError(t, err)
		require.Equal(t, root, gotRoot)
		require.Equal(t, owner, gotOwner)
		require.NoError(t, validateDownloadStagingRoot(gotRoot, gotOwner))
	})
}

type metadataRestoreRepositoryStub struct {
	*restoreRepositoryStub
	metadataCalled bool
	metadata       func(context.Context, string, string) (int64, int64, error)
}

func (r *metadataRestoreRepositoryStub) snapshotRestoreMetadata(ctx context.Context, snapshotID, sourcePath string) (int64, int64, error) {
	r.metadataCalled = true
	return r.metadata(ctx, snapshotID, sourcePath)
}

func TestDownloadStagingSizePreflight(t *testing.T) {
	for _, tc := range []struct {
		name                              string
		known, canScan, failScan, noSpace bool
		wantError                         string
	}{
		{name: "complete summary", known: true, canScan: true},
		{name: "historical summary", canScan: true},
		{name: "missing metadata", wantError: "restore-size metadata"},
		{name: "unreadable tree", canScan: true, failScan: true, wantError: "run an integrity check and retry"},
		{name: "insufficient space", known: true, noSpace: true, wantError: "insufficient host space"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			temp := setDownloadTempDirectory(t)
			repo := &restoreRepositoryStub{}
			b := newRestoreBackupForTest(repo)
			b.snapshot.RestoreMetadataKnown = tc.known
			if tc.noSpace {
				b.snapshot.RestoreBytes = math.MaxInt64 - 2*downloadEntrySpaceAllowance
				b.snapshot.RestoreEntries = 1
			}
			type contextKey struct{}
			ctx := context.WithValue(t.Context(), contextKey{}, tc.name)
			scanner := &metadataRestoreRepositoryStub{restoreRepositoryStub: repo}
			scanner.metadata = func(c context.Context, id, path string) (int64, int64, error) {
				require.Equal(t, tc.name, c.Value(contextKey{}))
				require.False(t, repo.restoreCalled)
				require.Equal(t, b.snapshot.ID, id)
				require.Equal(t, b.snapshot.Paths[0], path)
				if tc.failScan {
					return 0, 0, errors.New("repository tree is unreadable")
				}
				return 512 * 1024, 10, nil
			}
			if tc.canScan {
				b.repository = scanner
			}
			var output strings.Builder
			err := b.DownloadTarGz(ctx, &output)
			require.Equal(t, tc.canScan && !tc.known, scanner.metadataCalled)
			if tc.wantError == "" {
				require.NoError(t, err)
				require.True(t, repo.restoreCalled)
			} else {
				require.ErrorContains(t, err, tc.wantError)
				require.False(t, repo.restoreCalled)
				require.Zero(t, output.Len())
				if !tc.known {
					entries, readErr := os.ReadDir(temp)
					require.NoError(t, readErr)
					require.Empty(t, entries)
				}
			}
			assertNoOwnedDownloadStages(t, temp)
		})
	}
}
