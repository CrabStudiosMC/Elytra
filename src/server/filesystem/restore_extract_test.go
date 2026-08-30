package filesystem

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

type restoreTarEntry struct {
	header *tar.Header
	data   []byte
}

func makeRestoreTarGz(t *testing.T, entries ...restoreTarEntry) []byte {
	t.Helper()
	var output bytes.Buffer
	gz := gzip.NewWriter(&output)
	tw := tar.NewWriter(gz)
	for _, entry := range entries {
		require.NoError(t, tw.WriteHeader(entry.header))
		if len(entry.data) > 0 {
			_, err := io.Copy(tw, bytes.NewReader(entry.data))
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
	archive := makeRestoreTarGz(t,
		restoreTarEntry{header: &tar.Header{Name: "world/", Typeflag: tar.TypeDir, Mode: 0o750, ModTime: modTime}},
		// Forward hardlinks are legal tar and must resolve without a second copy.
		restoreTarEntry{header: &tar.Header{Name: "world/level-copy.dat", Typeflag: tar.TypeLink, Linkname: "world/level.dat"}},
		restoreTarEntry{header: &tar.Header{Name: "world/level.dat", Typeflag: tar.TypeReg, Mode: 0o640, Size: 5, ModTime: modTime}, data: []byte("level")},
		restoreTarEntry{header: &tar.Header{Name: "current", Typeflag: tar.TypeSymlink, Linkname: "world"}},
	)

	require.NoError(t, ExtractRestoreTarGz(context.Background(), root, bytes.NewReader(archive), newRestoreExtractionBudget(t, root, 1024)))
	contents, err := os.ReadFile(filepath.Join(root, "world", "level.dat"))
	require.NoError(t, err)
	require.Equal(t, "level", string(contents))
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
	archive := makeRestoreTarGz(t, restoreTarEntry{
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
	archive := makeRestoreTarGz(t,
		restoreTarEntry{header: &tar.Header{Name: "link", Typeflag: tar.TypeSymlink, Linkname: outside}},
		restoreTarEntry{header: &tar.Header{Name: "link/escaped", Typeflag: tar.TypeReg, Mode: 0o600, Size: 1}, data: []byte("x")},
	)

	err := ExtractRestoreTarGz(context.Background(), root, bytes.NewReader(archive), newRestoreExtractionBudget(t, root, 1024))
	require.Error(t, err)
	require.NoFileExists(t, filepath.Join(outside, "escaped"))
}

func TestExtractRestoreTarGzEnforcesLogicalQuotaBeforeCreate(t *testing.T) {
	root := t.TempDir()
	archive := makeRestoreTarGz(t, restoreTarEntry{
		header: &tar.Header{Name: "too-large", Typeflag: tar.TypeReg, Mode: 0o600, Size: 2}, data: []byte("xx"),
	})

	err := ExtractRestoreTarGz(context.Background(), root, bytes.NewReader(archive), newRestoreExtractionBudget(t, root, 1))
	require.ErrorContains(t, err, "maximum allowed logical size")
	require.NoFileExists(t, filepath.Join(root, "too-large"))
}

func TestRestoreSpaceLedgerRejectsConcurrentOvercommit(t *testing.T) {
	root := t.TempDir()
	st, err := statRestoreFilesystem(root)
	require.NoError(t, err)
	originalStatfs := restoreStatfs
	restoreStatfs = func(_ string, stat *unix.Statfs_t) error {
		*stat = unix.Statfs_t{
			Blocks: 1_000,
			Bavail: 1_000,
			Bsize:  4096,
			Files:  10_000,
			Ffree:  10_000,
		}
		return nil
	}
	t.Cleanup(func() { restoreStatfs = originalStatfs })
	const amount = int64(3 * 1024 * 1024)

	firstReady := make(chan struct{})
	releaseFirst := make(chan struct{})
	firstErr := make(chan error, 1)
	go func() {
		reservation, err := reserveRestoreSpace(root, amount)
		firstErr <- err
		if err != nil {
			close(firstReady)
			return
		}
		close(firstReady)
		<-releaseFirst
		reservation.release()
	}()
	<-firstReady
	require.NoError(t, <-firstErr)

	_, err = reserveRestoreSpace(root, amount)
	require.ErrorContains(t, err, "already reserved")
	close(releaseFirst)
	require.Eventually(t, func() bool {
		restoreSpaceLedger.Lock()
		defer restoreSpaceLedger.Unlock()
		pending := restoreSpaceLedger.pending[uint64(st.Dev)]
		return pending.bytes == 0 && pending.inodes == 0
	}, time.Second, time.Millisecond)
}

func TestRestoreSpaceLedgerRejectsLowInodeAvailability(t *testing.T) {
	root := t.TempDir()
	originalStatfs := restoreStatfs
	restoreStatfs = func(_ string, stat *unix.Statfs_t) error {
		*stat = unix.Statfs_t{
			Blocks: 1_000_000,
			Bavail: 1_000_000,
			Bsize:  4096,
			Files:  100,
			Ffree:  5,
		}
		return nil
	}
	t.Cleanup(func() { restoreStatfs = originalStatfs })

	_, err := reserveRestoreSpace(root, restoreEntrySpaceAllowance)
	require.ErrorContains(t, err, "insufficient host inodes")
}

func TestReserveRestoreSpaceRejectsWholeTreeOvercommit(t *testing.T) {
	root := t.TempDir()
	originalStatfs := restoreStatfs
	restoreStatfs = func(_ string, stat *unix.Statfs_t) error {
		*stat = unix.Statfs_t{
			Blocks: 1_000,
			Bavail: 1_000,
			Bsize:  4096,
			Files:  10_000,
			Ffree:  10_000,
		}
		return nil
	}
	t.Cleanup(func() { restoreStatfs = originalStatfs })

	_, err := ReserveRestoreSpace(root, 4*1024*1024, 10)
	require.ErrorContains(t, err, "insufficient host space")
}

func TestReserveRestoreSpaceRejectsWholeTreeInodeOvercommit(t *testing.T) {
	root := t.TempDir()
	originalStatfs := restoreStatfs
	restoreStatfs = func(_ string, stat *unix.Statfs_t) error {
		*stat = unix.Statfs_t{
			Blocks: 1_000_000,
			Bavail: 1_000_000,
			Bsize:  4096,
			Files:  100,
			Ffree:  10,
		}
		return nil
	}
	t.Cleanup(func() { restoreStatfs = originalStatfs })

	_, err := ReserveRestoreSpace(root, 1024, 6)
	require.ErrorContains(t, err, "insufficient host inodes")
}

func TestSyncRestoreTreeRejectsSpecialFiles(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, syscall.Mkfifo(filepath.Join(root, "pipe"), 0o600))
	require.ErrorContains(t, SyncRestoreTree(root), "unsafe special file")
}
