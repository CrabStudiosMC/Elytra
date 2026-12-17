package filesystem

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestAtomicStagedRestore(t *testing.T) {
	for _, mode := range []string{"replace", "overlay"} {
		t.Run(mode, func(t *testing.T) {
			parent := t.TempDir()
			require.NoError(t, ProbeAtomicDirectoryExchange(parent))
			live, stage := filepath.Join(parent, "server"), filepath.Join(parent, "stage")
			const collision = "shared/collision.txt"
			const keep = "shared/live-only.txt"
			writeText(t, live, keep, "keep")
			writeText(t, live, collision, "old")
			writeText(t, stage, collision, "snapshot")
			if mode == "overlay" {
				require.NoError(t, MergeMissingTreeNoFollow(live, stage))
			}
			require.NoError(t, AtomicExchangeDirectories(live, stage))
			require.Equal(t, "snapshot", readText(t, filepath.Join(live, collision)))
			if mode == "overlay" {
				require.Equal(t, "keep", readText(t, filepath.Join(live, keep)))
			} else {
				require.NoFileExists(t, filepath.Join(live, keep))
			}
			require.NoError(t, AtomicExchangeDirectories(live, stage))
			require.Equal(t, "old", readText(t, filepath.Join(live, collision)))
		})
	}
}

func TestMergeMissingTreeDoesNotFollowSymlinkTrap(t *testing.T) {
	live, stage, outside := t.TempDir(), t.TempDir(), t.TempDir()
	writeText(t, outside, "secret.txt", "outside")
	require.NoError(t, os.Symlink(outside, filepath.Join(live, "trap")))
	require.NoError(t, MergeMissingTreeNoFollow(live, stage))
	link, err := os.Readlink(filepath.Join(stage, "trap"))
	require.NoError(t, err)
	require.Equal(t, outside, link)
	require.Equal(t, "outside", readText(t, filepath.Join(outside, "secret.txt")))
}

func TestRestoreRejectsSpecialFiles(t *testing.T) {
	live, stage := t.TempDir(), t.TempDir()
	require.NoError(t, unix.Mkfifo(filepath.Join(live, "pipe"), 0o600))
	require.Error(t, MergeMissingTreeNoFollow(live, stage))
	_, err := os.Lstat(filepath.Join(stage, "pipe"))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.ErrorContains(t, SyncRestoreTree(live), "unsafe special file")
}

func TestMergeMissingTreeEnforcesSharedBudgetBeforeCreate(t *testing.T) {
	live, stage := t.TempDir(), t.TempDir()
	writeText(t, live, "live-only.bin", "xx")
	err := MergeMissingTreeNoFollowBudget(live, stage, newRestoreExtractionBudget(t, stage, 1))
	require.ErrorContains(t, err, "maximum allowed logical size")
	require.NoFileExists(t, filepath.Join(stage, "live-only.bin"))
}

func mockRestoreSpace(t *testing.T, blocks, inodes, freeInodes uint64) {
	t.Helper()
	original := restoreStatfs
	t.Cleanup(func() { restoreStatfs = original })
	restoreStatfs = func(_ string, stat *unix.Statfs_t) error {
		*stat = unix.Statfs_t{Blocks: blocks, Bavail: blocks, Bsize: 4096, Files: inodes, Ffree: freeInodes}
		return nil
	}
}

func TestRestoreSpaceLedgerRejectsConcurrentOvercommit(t *testing.T) {
	root := t.TempDir()
	st, err := statRestoreFilesystem(root)
	require.NoError(t, err)
	mockRestoreSpace(t, 1000, 10000, 10000)
	const amount = 3 << 20
	first, err := reserveRestoreSpace(root, amount)
	require.NoError(t, err)
	result := make(chan error, 1)
	go func() {
		_, err := reserveRestoreSpace(root, amount)
		result <- err
	}()
	err = <-result
	first.release()
	require.ErrorContains(t, err, "already reserved")
	restoreSpaceLedger.Lock()
	defer restoreSpaceLedger.Unlock()
	pending := restoreSpaceLedger.pending[uint64(st.Dev)]
	require.Zero(t, pending.bytes)
	require.Zero(t, pending.inodes)
}

func TestRestoreSpaceLimits(t *testing.T) {
	root := t.TempDir()
	mockRestoreSpace(t, 1000, 10000, 10000)
	_, err := ReserveRestoreSpace(root, 4<<20, 10)
	require.ErrorContains(t, err, "insufficient host space")
	mockRestoreSpace(t, 1000000, 100, 5)
	_, err = reserveRestoreSpace(root, restoreEntrySpaceAllowance)
	require.ErrorContains(t, err, "insufficient host inodes")
	mockRestoreSpace(t, 1000000, 100, 10)
	_, err = ReserveRestoreSpace(root, 1024, 6)
	require.ErrorContains(t, err, "insufficient host inodes")
}

type tarEntry struct {
	header *tar.Header
	data   []byte
}

func makeTarGz(t *testing.T, entries ...tarEntry) []byte {
	t.Helper()
	var output bytes.Buffer
	gz := gzip.NewWriter(&output)
	tw := tar.NewWriter(gz)
	for _, entry := range entries {
		require.NoError(t, tw.WriteHeader(entry.header))
		if len(entry.data) > 0 {
			_, err := tw.Write(entry.data)
			require.NoError(t, err)
		}
	}
	require.NoError(t, tw.Close())
	require.NoError(t, gz.Close())
	return output.Bytes()
}

func newRestoreExtractionBudget(t *testing.T, root string, quota int64) *RestoreBudget {
	t.Helper()
	budget, err := NewRestoreBudget(root, quota)
	require.NoError(t, err)
	return budget
}

func TestExtractRestoreTarGzPreservesSafeTreeSemantics(t *testing.T) {
	root := t.TempDir()
	modTime := time.Unix(1_700_000_000, 0)
	archive := makeTarGz(t,
		tarEntry{header: &tar.Header{Name: "world/", Typeflag: tar.TypeDir, Mode: 0o750, ModTime: modTime}},
		// Forward hardlinks are legal tar and must resolve without a second copy.
		tarEntry{header: &tar.Header{Name: "world/level-copy.dat", Typeflag: tar.TypeLink, Linkname: "world/level.dat"}},
		tarEntry{header: &tar.Header{Name: "world/level.dat", Typeflag: tar.TypeReg, Mode: 0o640, Size: 5, ModTime: modTime}, data: []byte("level")},
		tarEntry{header: &tar.Header{Name: "current", Typeflag: tar.TypeSymlink, Linkname: "world"}},
	)

	require.NoError(t, ExtractRestoreTarGz(context.Background(), root, bytes.NewReader(archive), newRestoreExtractionBudget(t, root, 1024)))
	require.Equal(t, "level", readText(t, filepath.Join(root, "world", "level.dat")))
	fileInfo, err := os.Stat(filepath.Join(root, "world", "level.dat"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o640), fileInfo.Mode().Perm())
	dirInfo, err := os.Stat(filepath.Join(root, "world"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o750), dirInfo.Mode().Perm())
	require.WithinDuration(t, modTime, dirInfo.ModTime(), time.Second)
	link, err := os.Readlink(filepath.Join(root, "current"))
	require.NoError(t, err)
	require.Equal(t, "world", link)
	copyInfo, err := os.Stat(filepath.Join(root, "world", "level-copy.dat"))
	require.NoError(t, err)
	require.True(t, os.SameFile(fileInfo, copyInfo), "tar hardlinks must share one inode")
}

func TestExtractRestoreTarGzRejectsTraversalBeforeCreate(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "stage")
	require.NoError(t, os.Mkdir(root, 0o700))
	archive := makeTarGz(t, tarEntry{
		header: &tar.Header{Name: "../escaped", Typeflag: tar.TypeReg, Mode: 0o600, Size: 1}, data: []byte("x"),
	})

	require.Error(t, ExtractRestoreTarGz(context.Background(), root, bytes.NewReader(archive), newRestoreExtractionBudget(t, root, 1024)))
	require.NoFileExists(t, filepath.Join(parent, "escaped"))
}

func TestExtractRestoreTarGzNeverTraversesArchiveSymlinkParents(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "stage")
	outside := filepath.Join(parent, "outside")
	require.NoError(t, os.Mkdir(root, 0o700))
	require.NoError(t, os.Mkdir(outside, 0o700))
	archive := makeTarGz(t,
		tarEntry{header: &tar.Header{Name: "link", Typeflag: tar.TypeSymlink, Linkname: outside}},
		tarEntry{header: &tar.Header{Name: "link/escaped", Typeflag: tar.TypeReg, Mode: 0o600, Size: 1}, data: []byte("x")},
	)

	err := ExtractRestoreTarGz(context.Background(), root, bytes.NewReader(archive), newRestoreExtractionBudget(t, root, 1024))
	require.Error(t, err)
	require.NoFileExists(t, filepath.Join(outside, "escaped"))
}

func TestExtractRestoreTarGzEnforcesLogicalQuotaBeforeCreate(t *testing.T) {
	root := t.TempDir()
	archive := makeTarGz(t, tarEntry{
		header: &tar.Header{Name: "too-large", Typeflag: tar.TypeReg, Mode: 0o600, Size: 2}, data: []byte("xx"),
	})

	err := ExtractRestoreTarGz(context.Background(), root, bytes.NewReader(archive), newRestoreExtractionBudget(t, root, 1))
	require.ErrorContains(t, err, "maximum allowed logical size")
	require.NoFileExists(t, filepath.Join(root, "too-large"))
}

func TestClassifyRestoreExchange(t *testing.T) {
	oldLive := DirectoryIdentity{Device: 1, Inode: 10}
	staged := DirectoryIdentity{Device: 1, Inode: 20}
	foreign := DirectoryIdentity{Device: 1, Inode: 30}

	tests := []struct {
		name        string
		actualLive  *DirectoryIdentity
		actualStage *DirectoryIdentity
		expected    RestoreExchangeState
	}{
		{name: "before exchange", actualLive: &oldLive, actualStage: &staged, expected: RestoreExchangeNotCommitted},
		{name: "after exchange", actualLive: &staged, actualStage: &oldLive, expected: RestoreExchangeCommitted},
		{name: "after old root cleanup", actualLive: &staged, actualStage: nil, expected: RestoreExchangeCommitted},
		{name: "missing staged tree before exchange", actualLive: &oldLive, actualStage: nil, expected: RestoreExchangeUnresolved},
		{name: "foreign live tree", actualLive: &foreign, actualStage: &oldLive, expected: RestoreExchangeUnresolved},
		{name: "unexpected stage after exchange", actualLive: &staged, actualStage: &foreign, expected: RestoreExchangeUnresolved},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state, err := ClassifyRestoreExchange(oldLive, staged, tc.actualLive, tc.actualStage)
			require.NoError(t, err)
			require.Equal(t, tc.expected, state)
		})
	}
}

func TestClassifyRestoreExchangeRejectsInvalidJournalEvidence(t *testing.T) {
	_, err := ClassifyRestoreExchange(DirectoryIdentity{}, DirectoryIdentity{Device: 1, Inode: 2}, nil, nil)
	require.Error(t, err)

	_, err = ClassifyRestoreExchange(DirectoryIdentity{Device: 1, Inode: 2}, DirectoryIdentity{Device: 2, Inode: 3}, nil, nil)
	require.Error(t, err)
}

func TestReadDirectoryIdentityTracksAtomicExchange(t *testing.T) {
	parent := t.TempDir()
	live := filepath.Join(parent, "live")
	stage := filepath.Join(parent, "stage")
	require.NoError(t, os.Mkdir(live, 0o755))
	require.NoError(t, os.Mkdir(stage, 0o755))

	oldLive, err := ReadDirectoryIdentity(live)
	if err == ErrAtomicExchangeUnsupported {
		t.Skip("atomic exchange recovery identities are unavailable")
	}
	require.NoError(t, err)
	oldStage, err := ReadDirectoryIdentity(stage)
	require.NoError(t, err)
	require.NoError(t, AtomicExchangeDirectories(live, stage))
	require.NoError(t, FsyncDirectory(parent))

	newLive, err := ReadDirectoryIdentity(live)
	require.NoError(t, err)
	newStage, err := ReadDirectoryIdentity(stage)
	require.NoError(t, err)

	state, err := ClassifyRestoreExchange(oldLive, oldStage, &newLive, &newStage)
	require.NoError(t, err)
	require.Equal(t, RestoreExchangeCommitted, state)
}
