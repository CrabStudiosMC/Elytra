//go:build unix

package ufs

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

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
			if err != nil {
				t.Fatal(err)
			}
			if err := unix.Mkfifo(filepath.Join(root, "pipe"), 0o600); err != nil {
				t.Fatal(err)
			}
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
					// A FIFO opened only for writing without a reader returns
					// ENXIO before its type can be checked.
					if !errors.Is(err, ErrNotRegular) && !errors.Is(err, unix.ENXIO) {
						t.Fatalf("expected named pipe rejection for flag %d, got %v", flag, err)
					}
				case <-time.After(time.Second):
					t.Fatalf("opening a named pipe with flag %d blocked", flag)
				}
			}
			f, err := fs.Create("regular")
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if _, err := f.Write([]byte("data")); err != nil {
				t.Fatal(err)
			}
			flags, err := unix.FcntlInt(f.Fd(), unix.F_GETFL, 0)
			if err != nil {
				t.Fatal(err)
			}
			if flags&unix.O_NONBLOCK != 0 {
				t.Fatal("regular files must retain blocking I/O")
			}
		})
	}
}

func TestQuotaRemovalOnlyCreditsLastHardlink(t *testing.T) {
	for _, recursive := range []bool{false, true} {
		t.Run(map[bool]string{false: "remove", true: "removeall"}[recursive], func(t *testing.T) {
			root := t.TempDir()
			fs, err := NewUnixFS(root, false)
			if err != nil {
				t.Fatal(err)
			}
			q := NewQuota(fs, 100)
			if err := os.Mkdir(filepath.Join(root, "dir"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, "dir", "original"), []byte("data"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Link(filepath.Join(root, "dir", "original"), filepath.Join(root, "alias")); err != nil {
				t.Fatal(err)
			}
			q.SetUsage(4)
			if recursive {
				err = q.RemoveAll("dir")
			} else {
				err = q.Remove("dir/original")
			}
			if err != nil {
				t.Fatal(err)
			}
			if q.Usage() != 4 {
				t.Fatalf("removing one hardlink freed no data, usage = %d", q.Usage())
			}
			if err := q.Remove("alias"); err != nil {
				t.Fatal(err)
			}
			if q.Usage() != 0 {
				t.Fatalf("removing the final link must credit its bytes, usage = %d", q.Usage())
			}
		})
	}
}
