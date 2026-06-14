// SPDX-License-Identifier: MIT

//go:build unix

package ufs_test

import (
	"os"
	"path/filepath"
	"testing"
)

// TestUnixFS_ChmodDoesNotFollowSymlinkOutsideRoot is a regression test for
// GHSA-rhq6-9rgh-v45c: a chmod targeting a symlink whose target lives outside
// the sandbox must never change the permissions of the host file it points at.
func TestUnixFS_ChmodDoesNotFollowSymlinkOutsideRoot(t *testing.T) {
	t.Parallel()

	fs, err := newTestUnixFS()
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Cleanup()

	// A file on the "host", outside of the sandbox root but inside TmpDir.
	hostTarget := filepath.Join(fs.TmpDir, "host_target")
	if err := os.WriteFile(hostTarget, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}

	// A symlink inside the sandbox pointing at the host file.
	if err := os.Symlink(hostTarget, filepath.Join(fs.Root, "evil_link")); err != nil {
		t.Fatal(err)
	}

	// Attempt to chmod the host file through the symlink. Whether this returns
	// an error or silently no-ops, it must not change the host file's mode.
	_ = fs.Chmod("evil_link", 0o777)

	info, err := os.Lstat(hostTarget)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("chmod followed the symlink and changed the host file mode to %o (want 0600)", perm)
	}
}

// TestUnixFS_ChmodRegularFile ensures the symlink hardening did not break chmod
// of a normal file inside the sandbox.
func TestUnixFS_ChmodRegularFile(t *testing.T) {
	t.Parallel()

	fs, err := newTestUnixFS()
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Cleanup()

	f, err := fs.Create("regular")
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	if err := fs.Chmod("regular", 0o640); err != nil {
		t.Fatalf("chmod of a regular file failed: %v", err)
	}

	info, err := os.Stat(filepath.Join(fs.Root, "regular"))
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o640 {
		t.Errorf("chmod did not apply to the regular file: got %o want 0640", perm)
	}
}
