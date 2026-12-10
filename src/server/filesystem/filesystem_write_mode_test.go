package filesystem

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestFilesystemWriteModes(t *testing.T) {
	fs, root := NewFs()
	t.Cleanup(func() { _ = fs.UnixFS().Close(); _ = os.RemoveAll(root.root) })
	write := func(name, contents, mode string) error {
		return fs.WriteWithMode(name, bytes.NewBufferString(contents), int64(len(contents)), 0o644, mode)
	}
	contents := func(name string) string {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(root.root, "server", name))
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	if err := write("nested/config.txt", "original", "create"); err != nil {
		t.Fatal(err)
	}
	for _, alias := range []string{"nested/config.txt", "/nested/config.txt", "nested/../nested/config.txt"} {
		if err := write(alias, "overwrite", "create"); !errors.Is(err, os.ErrExist) {
			t.Fatalf("create existing %q: %v", alias, err)
		}
		if got := contents("nested/config.txt"); got != "original" {
			t.Fatalf("create changed existing file: %q", got)
		}
	}
	if err := write("nested/config.txt", "updated", "update"); err != nil {
		t.Fatal(err)
	}
	if got := contents("nested/config.txt"); got != "updated" {
		t.Fatal(got)
	}
	for _, name := range []string{"missing.txt", "absent/child.txt"} {
		if err := write(name, "new", "update"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("update missing %q: %v", name, err)
		}
		if _, err := os.Stat(filepath.Join(root.root, "server", name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("update created %q", name)
		}
	}
	if _, err := os.Stat(filepath.Join(root.root, "server", "absent")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("update created parent directory")
	}
	if err := write("upsert.txt", "first", "upsert"); err != nil {
		t.Fatal(err)
	}
	if err := write("upsert.txt", "second", "upsert"); err != nil {
		t.Fatal(err)
	}
	if got := contents("upsert.txt"); got != "second" {
		t.Fatal(got)
	}
	if err := write("invalid.txt", "bad", "invalid"); err == nil {
		t.Fatal("invalid mode accepted")
	}
	if _, err := os.Stat(filepath.Join(root.root, "server", "invalid.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("invalid mode wrote a file")
	}
	if err := os.Symlink("nested/config.txt", filepath.Join(root.root, "server", "alias.txt")); err != nil {
		t.Fatal(err)
	}
	if err := write("alias.txt", "overwrite", "create"); err == nil {
		t.Fatal("create followed existing symlink")
	}
	if err := write("alias.txt", "overwrite", "update"); err == nil {
		t.Fatal("update followed symlink")
	}
	if got := contents("nested/config.txt"); got != "updated" {
		t.Fatal("symlink changed target")
	}
}

func TestFilesystemConcurrentCreateHasOneWinner(t *testing.T) {
	fs, root := NewFs()
	t.Cleanup(func() { _ = fs.UnixFS().Close(); _ = os.RemoveAll(root.root) })
	const writers = 16
	start := make(chan struct{})
	results := make(chan error, writers)
	var group sync.WaitGroup
	for i := 0; i < writers; i++ {
		group.Add(1)
		go func(i int) {
			defer group.Done()
			<-start
			content := fmt.Sprintf("writer-%02d", i)
			results <- fs.WriteWithMode("winner.txt", bytes.NewBufferString(content), int64(len(content)), 0o644, "create")
		}(i)
	}
	close(start)
	group.Wait()
	close(results)
	winners := 0
	for err := range results {
		if err == nil {
			winners++
		} else if !errors.Is(err, os.ErrExist) {
			t.Fatal(err)
		}
	}
	if winners != 1 {
		t.Fatalf("got %d successful creates", winners)
	}
	data, err := os.ReadFile(filepath.Join(root.root, "server", "winner.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if len(data) != len("writer-00") {
		t.Fatalf("winner was truncated: %q", data)
	}
}

func TestFilesystemWriteModeErrorsPrecedeQuotaFailure(t *testing.T) {
	for _, limit := range []int64{-1, 1} {
		t.Run(fmt.Sprintf("limit-%d", limit), func(t *testing.T) {
			fs, root := NewFs()
			t.Cleanup(func() { _ = fs.UnixFS().Close(); _ = os.RemoveAll(root.root) })
			if err := fs.Write("existing.txt", bytes.NewBufferString("original"), 8, 0o644); err != nil {
				t.Fatal(err)
			}
			fs.SetDiskLimit(limit)
			for _, alias := range []string{"existing.txt", "/existing.txt", "nested/../existing.txt"} {
				err := fs.WriteWithMode(alias, bytes.NewBufferString("replacement"), 11, 0o644, "create")
				if !errors.Is(err, os.ErrExist) {
					t.Fatalf("create existing %q: expected existence conflict before quota error, got %v", alias, err)
				}
			}
			for _, missing := range []string{"missing.txt", "absent/child.txt"} {
				err := fs.WriteWithMode(missing, bytes.NewBufferString("replacement"), 11, 0o644, "update")
				if !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("update missing %q: expected missing-file error before quota error, got %v", missing, err)
				}
			}
			data, err := os.ReadFile(filepath.Join(root.root, "server", "existing.txt"))
			if err != nil || string(data) != "original" {
				t.Fatalf("rejected create changed existing content: %q, %v", data, err)
			}
			if _, err := os.Stat(filepath.Join(root.root, "server", "absent")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("rejected update created its parent: %v", err)
			}
		})
	}
}
