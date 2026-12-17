//go:build unix

package ufs

import (
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestOpenRejectsNamedPipesWithoutBlocking(t *testing.T) {
	for _, mode := range []struct {
		name    string
		openat2 bool
	}{{"openat2", true}, {"openat", false}} {
		t.Run(mode.name, func(t *testing.T) {
			root := t.TempDir()
			fs, err := NewUnixFS(root, mode.openat2)
			require.NoError(t, err)
			defer fs.Close()
			require.NoError(t, unix.Mkfifo(filepath.Join(root, "pipe"), 0o600))
			for _, flag := range []int{O_RDONLY, O_WRONLY, O_RDWR} {
				done := make(chan error, 1)
				go func() {
					f, err := fs.OpenFile("pipe", flag, 0)
					if f != nil {
						_ = f.Close()
					}
					done <- err
				}()
				select {
				case err := <-done:
					// A write-only open without a reader can fail before the type check.
					if !errors.Is(err, ErrNotRegular) && !errors.Is(err, unix.ENXIO) {
						t.Fatalf("expected named pipe rejection for flag %d, got %v", flag, err)
					}
				case <-time.After(time.Second):
					t.Fatalf("opening a named pipe with flag %d blocked", flag)
				}
			}
			f, err := fs.Create("regular")
			require.NoError(t, err)
			defer f.Close()
			_, err = f.Write([]byte(rand.Text()))
			require.NoError(t, err)
			flags, err := unix.FcntlInt(f.Fd(), unix.F_GETFL, 0)
			require.NoError(t, err)
			require.Zero(t, flags&unix.O_NONBLOCK, "regular files must retain blocking I/O")
		})
	}
}

func TestQuotaRemovalOnlyCreditsLastHardlink(t *testing.T) {
	for _, op := range []string{"remove", "removeall"} {
		t.Run(op, func(t *testing.T) {
			root := t.TempDir()
			fs, err := NewUnixFS(root, false)
			require.NoError(t, err)
			defer fs.Close()
			q := NewQuota(fs, 100)
			content := []byte(rand.Text())
			original := filepath.Join(root, "dir/original")
			require.NoError(t, os.Mkdir(filepath.Dir(original), 0o700))
			require.NoError(t, os.WriteFile(original, content, 0o600))
			require.NoError(t, os.Link(original, filepath.Join(root, "alias")))
			q.SetUsage(int64(len(content)))
			if op == "removeall" {
				require.NoError(t, q.RemoveAll("dir"))
			} else {
				require.NoError(t, q.Remove("dir/original"))
			}
			require.Equal(t, int64(len(content)), q.Usage())
			require.NoError(t, q.Remove("alias"))
			require.Zero(t, q.Usage())
		})
	}
}

type failingUnlinkFS struct{ *UnixFS }

func (fs failingUnlinkFS) unlinkat(dirfd int, name string, flags int) error {
	if name == "keep" {
		return unix.EBUSY
	}
	return fs.UnixFS.unlinkat(dirfd, name, flags)
}

func TestRemoveReportsEntriesThatCouldNotBeRemoved(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "dir"), 0o755))
	for _, path := range []string{"dir/keep", "dir/remove"} {
		require.NoError(t, os.WriteFile(filepath.Join(root, path), nil, 0o600))
	}
	unixFS, err := NewUnixFS(root, false)
	require.NoError(t, err)
	defer unixFS.Close()
	fs := failingUnlinkFS{unixFS}
	require.ErrorIs(t, removeContents(fs, "dir"), unix.EBUSY)
	require.ErrorIs(t, removeAll(fs, "dir"), unix.EBUSY)
	require.FileExists(t, filepath.Join(root, "dir/keep"))
	_, err = os.Stat(filepath.Join(root, "dir/remove"))
	require.ErrorIs(t, err, os.ErrNotExist)
}
