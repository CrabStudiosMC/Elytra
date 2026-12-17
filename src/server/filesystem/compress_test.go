package filesystem

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	iofs "io/fs"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mholt/archives"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
)

func TestFilesystemDecompressionFormats(t *testing.T) {
	for _, ext := range []string{"zip", "rar", "tar", "tar.gz"} {
		t.Run(ext, func(t *testing.T) {
			fs := testFilesystem(t)
			fs.SetDiskLimit(1 << 30)
			name := "test." + ext
			body, err := os.ReadFile(filepath.Join("testdata", name))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(fs.Path(), name), body, 0o644))
			require.NoError(t, fs.SpaceAvailableForDecompression(context.Background(), "/", name))
			require.NoError(t, fs.DecompressFile(context.Background(), "/", name))
			require.FileExists(t, filepath.Join(fs.Path(), "test/outside.txt"))
			require.FileExists(t, filepath.Join(fs.Path(), "test/inside/finside.txt"))
		})
	}
}

func deepArchive(t *testing.T, format string, entries, depth int) []byte {
	t.Helper()
	prefix := strings.Repeat("a/", depth)
	var buf bytes.Buffer
	if format == "zip" {
		zw := zip.NewWriter(&buf)
		for i := range entries {
			w, err := zw.Create(prefix + "f" + strconv.Itoa(i) + ".txt")
			require.NoError(t, err)
			_, err = w.Write([]byte("hello"))
			require.NoError(t, err)
		}
		require.NoError(t, zw.Close())
		return buf.Bytes()
	}
	files := make([]tarEntry, entries)
	for i := range files {
		files[i] = tarEntry{header: &tar.Header{Name: prefix + "f" + strconv.Itoa(i) + ".txt", Typeflag: tar.TypeReg, Mode: 0o644, Size: 5, Format: tar.FormatPAX}, data: []byte("hello")}
	}
	return makeTarGz(t, files...)
}

func TestFilesystemDecompressionPreflight(t *testing.T) {
	for _, format := range []string{"zip", "tar.gz"} {
		t.Run(format, func(t *testing.T) {
			fs := testFilesystem(t)
			check := func(name string) error {
				return fs.SpaceAvailableForDecompression(context.Background(), "/", name+"."+format)
			}
			archive := func(name string, count, depth int) {
				t.Helper()
				require.NoError(t, os.WriteFile(filepath.Join(fs.Path(), name+"."+format), deepArchive(t, format, count, depth), 0o644))
			}
			archive("full", 10, 1)
			usage, err := fs.DiskUsage(false)
			require.NoError(t, err)
			fs.SetDiskLimit(usage + 49)
			require.True(t, IsErrorCode(check("full"), ErrCodeDiskSpace))
			fs.SetDiskLimit(usage + 50)
			require.NoError(t, check("full"))

			fs.SetDiskLimit(1 << 30)
			archive("deep", 400, 2000)
			start := time.Now()
			require.NoError(t, check("deep"))
			require.LessOrEqual(t, time.Since(start), time.Second)
			archive("long", 1, 4000)
			require.Error(t, check("long"))
		})
	}
}

func TestDecompressExtractsEntriesByType(t *testing.T) {
	fs := testFilesystem(t)
	body := makeTarGz(t,
		tarEntry{header: &tar.Header{Name: "emptydir/", Mode: 0o755, Typeflag: tar.TypeDir}},
		tarEntry{header: &tar.Header{Name: "file.txt", Mode: 0o644, Size: 5, Typeflag: tar.TypeReg}, data: []byte("hello")},
		tarEntry{header: &tar.Header{Name: "link", Linkname: "file.txt", Mode: 0o777, Typeflag: tar.TypeSymlink}},
		tarEntry{header: &tar.Header{Name: "hard", Linkname: "file.txt", Mode: 0o644, Typeflag: tar.TypeLink}},
		tarEntry{header: &tar.Header{Name: "device", Mode: 0o644, Typeflag: tar.TypeChar, Devmajor: 1, Devminor: 3}},
		tarEntry{header: &tar.Header{Name: "pipe", Mode: 0o644, Typeflag: tar.TypeFifo}},
	)
	require.NoError(t, os.WriteFile(filepath.Join(fs.Path(), "bundle.tar.gz"), body, 0o644))
	require.NoError(t, fs.DecompressFile(context.Background(), "/", "bundle.tar.gz"))
	require.DirExists(t, filepath.Join(fs.Path(), "emptydir"))
	require.Equal(t, "hello", readText(t, filepath.Join(fs.Path(), "file.txt")))
	target, err := os.Readlink(filepath.Join(fs.Path(), "link"))
	require.NoError(t, err)
	require.Equal(t, "file.txt", target)
	for _, name := range []string{"hard", "device", "pipe"} {
		_, err := os.Lstat(filepath.Join(fs.Path(), name))
		require.ErrorIs(t, err, os.ErrNotExist, name)
	}
}

func TestExtractTransferKeepsDenylistedFiles(t *testing.T) {
	fs := testFilesystem(t, "denied.txt")
	body := makeTarGz(t,
		tarEntry{header: &tar.Header{Name: "allowed.txt", Mode: 0o644, Size: 7, Typeflag: tar.TypeReg}, data: []byte("allowed")},
		tarEntry{header: &tar.Header{Name: "denied.txt", Mode: 0o644, Size: 6, Typeflag: tar.TypeReg}, data: []byte("denied")},
	)
	require.NoError(t, os.WriteFile(filepath.Join(fs.Path(), "bundle.tar.gz"), body, 0o644))
	require.NoError(t, fs.DecompressFile(context.Background(), "/", "bundle.tar.gz"))
	require.NoFileExists(t, filepath.Join(fs.Path(), "denied.txt"))
	require.FileExists(t, filepath.Join(fs.Path(), "allowed.txt"))
	require.NoError(t, fs.ExtractTransfer(context.Background(), bytes.NewReader(body)))
	require.FileExists(t, filepath.Join(fs.Path(), "denied.txt"))
	require.FileExists(t, filepath.Join(fs.Path(), "allowed.txt"))
}

func TestSingleFileDecompressionRetainsArchiveCap(t *testing.T) {
	for _, tc := range []struct {
		name    string
		body    string
		wantErr bool
	}{
		{name: "exact limit", body: "hello"},
		{name: "over limit", body: "hello!", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := testFilesystem(t)
			reader := &quotaLimitedReader{fs: fs, r: strings.NewReader(tc.body), remaining: 5}
			var output bytes.Buffer
			_, err := io.Copy(&output, reader)
			if tc.wantErr {
				require.ErrorContains(t, err, "maximum allowed uncompressed size")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, "hello", output.String())
		})
	}
}

func TestArchiveSizeCapAppliesBeforeOpeningEntry(t *testing.T) {
	for _, size := range []uint64{maxExtractTotalBytes + 1, math.MaxUint64} {
		fs := testFilesystem(t)
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		_, err := zw.CreateRaw(&zip.FileHeader{
			Name: "too-large.bin", Method: zip.Store, UncompressedSize64: size,
		})
		require.NoError(t, err)
		require.NoError(t, zw.Close())
		require.NoError(t, os.WriteFile(filepath.Join(fs.Path(), "large.zip"), buf.Bytes(), 0o644))

		fs.SetDiskLimit(math.MaxInt64)
		require.Error(t, fs.SpaceAvailableForDecompression(context.Background(), "/", "large.zip"))
		fs.SetDiskLimit(0)
		require.Error(t, fs.DecompressFile(context.Background(), "/", "large.zip"))
		_, err = os.Stat(filepath.Join(fs.Path(), "too-large.bin"))
		require.ErrorIs(t, err, os.ErrNotExist)
	}
}

func gzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()

	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, err := zw.Write(data)
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	return buf.Bytes()
}

func TestDecompressRejectsLzip(t *testing.T) {
	fs := testFilesystem(t)
	fs.SetDiskLimit(1 << 20)

	var compressed bytes.Buffer
	writer, err := (archives.Lzip{}).OpenWriter(&compressed)
	require.NoError(t, err)
	_, err = writer.Write([]byte("test fixture"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	const filename = "archive.bin"
	require.NoError(t, os.WriteFile(filepath.Join(fs.Path(), filename), compressed.Bytes(), 0o644))
	ctx := context.Background()

	for _, check := range []func(context.Context, string, string) error{
		fs.SpaceAvailableForDecompression,
		fs.DecompressFile,
	} {
		err := check(ctx, "/", filename)
		require.True(t, IsErrorCode(err, ErrCodeUnknownArchive), "unexpected error: %v", err)
	}
}

// A single compressed file decompressed over an existing, larger file leaves
// exactly the decompressed content behind.
func TestDecompressSingleFileReplacesExistingContent(t *testing.T) {
	fs := testFilesystem(t)

	writeText(t, fs.Path(), "in.txt", strings.Repeat("A", 100))
	require.NoError(t, os.WriteFile(filepath.Join(fs.Path(), "in.txt.gz"), gzipBytes(t, []byte("hello")), 0o644))

	require.NoError(t, fs.DecompressFile(context.Background(), "/", "in.txt.gz"))

	require.Equal(t, "hello", readText(t, filepath.Join(fs.Path(), "in.txt")))
}

// A single file decompressed from a compressed archive is owned by the server
// user, like every other extracted file.
func TestDecompressSingleFileOwnedByServerUser(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("giving files to another user needs root")
	}
	fs := testFilesystem(t)

	const uid, gid = 1234, 1234
	cfg := config.Get()
	cfg.System.User.Uid = uid
	cfg.System.User.Gid = gid
	config.Set(cfg)
	fs.isTest = false

	require.NoError(t, os.WriteFile(filepath.Join(fs.Path(), "in.txt.gz"), gzipBytes(t, []byte("hello")), 0o644))
	require.NoError(t, fs.DecompressFile(context.Background(), "/", "in.txt.gz"))

	info, err := os.Stat(filepath.Join(fs.Path(), "in.txt"))
	require.NoError(t, err)
	st, ok := info.Sys().(*syscall.Stat_t)
	require.True(t, ok)
	require.Equal(t, uint32(uid), st.Uid)
	require.Equal(t, uint32(gid), st.Gid)
}

// A single compressed file that does not fit the disk limit is not left
// partly written.
func TestDecompressSingleFileStopsAtDiskLimit(t *testing.T) {
	fs := testFilesystem(t)

	const limit = 1 << 20
	fs.SetDiskLimit(limit)
	require.NoError(t, os.WriteFile(filepath.Join(fs.Path(), "large.gz"), gzipBytes(t, make([]byte, 8<<20)), 0o644))

	err := fs.DecompressFile(context.Background(), "/", "large.gz")
	require.Error(t, err)
	require.True(t, IsErrorCode(err, ErrCodeDiskSpace), "unexpected error: %v", err)

	_, err = os.Stat(filepath.Join(fs.Path(), "large"))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.LessOrEqual(t, fs.CachedUsage(), int64(limit))
}

// A symlink in a zip archive is extracted as a symlink.
func TestDecompressZipSymlinkEntry(t *testing.T) {
	fs := testFilesystem(t)

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	hdr := &zip.FileHeader{Name: "link"}
	hdr.SetMode(iofs.ModeSymlink | 0o777)
	w, err := zw.CreateHeader(hdr)
	require.NoError(t, err)
	_, err = w.Write([]byte("target.txt"))
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	require.NoError(t, os.WriteFile(filepath.Join(fs.Path(), "bundle.zip"), buf.Bytes(), 0o644))

	require.NoError(t, fs.DecompressFile(context.Background(), "/", "bundle.zip"))

	target, err := os.Readlink(filepath.Join(fs.Path(), "link"))
	require.NoError(t, err)
	require.Equal(t, "target.txt", target)
}
