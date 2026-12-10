package sftp

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	pkgsftp "github.com/pkg/sftp"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/server/filesystem"
)

func TestDenylistSFTPProtectsEntries(t *testing.T) {
	h, root, leases := newHandlerTest(t, 0)
	fsys, err := filesystem.New(root, 0, []string{"/folder/marker.txt"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = fsys.UnixFS().Close() })
	h.acquireFilesystem = func(context.Context) (filesystemAccess, error) {
		leases.Add(1)
		return &testFilesystemAccess{fs: fsys, release: func() { leases.Add(-1) }}, nil
	}
	require.NoError(t, os.Mkdir(filepath.Join(root, "folder"), 0o755))
	marker := filepath.Join(root, "folder", "marker.txt")
	require.NoError(t, os.WriteFile(marker, []byte("fixture"), 0o644))

	_, err = h.Fileread(pkgsftp.NewRequest("Get", "folder/marker.txt"))
	require.ErrorIs(t, err, pkgsftp.ErrSSHFxPermissionDenied)
	_, err = h.Filewrite(pkgsftp.NewRequest("Put", "folder/marker.txt"))
	require.ErrorIs(t, err, pkgsftp.ErrSSHFxPermissionDenied)
	_, err = h.Filelist(pkgsftp.NewRequest("Stat", "folder/marker.txt"))
	require.ErrorIs(t, err, pkgsftp.ErrSSHFxPermissionDenied)

	for _, method := range []string{"Rmdir", "Remove"} {
		err := h.Filecmd(pkgsftp.NewRequest(method, "folder"))
		require.ErrorIs(t, err, pkgsftp.ErrSSHFxPermissionDenied)
		require.FileExists(t, marker)
	}
	rename := pkgsftp.NewRequest("Rename", "folder")
	rename.Target = "other"
	require.ErrorIs(t, h.Filecmd(rename), pkgsftp.ErrSSHFxPermissionDenied)
	require.FileExists(t, marker)
	require.ErrorIs(t, h.Filecmd(pkgsftp.NewRequest("Mkdir", "allowed")), pkgsftp.ErrSSHFxOk)
	require.DirExists(t, filepath.Join(root, "allowed"))
	require.Zero(t, leases.Load())
	require.Zero(t, h.open.Load())
}
