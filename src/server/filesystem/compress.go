package filesystem

import (
	"archive/tar"
	"context"
	"fmt"
	"io"
	iofs "io/fs"
	"math"
	"path"
	"path/filepath"
	"strings"
	"time"

	"emperror.dev/errors"
	"github.com/klauspost/compress/zip"
	"github.com/mholt/archives"

	"github.com/pyrohost/elytra/src/internal/ufs"
)

// The following caps are an UNCONDITIONAL backstop against archive bombs
// (zip/tar/inode bombs) during extraction. They apply on top of, and
// independently from, the per-server disk quota: the quota check is a no-op on
// servers with unlimited disk (MaxDisk <= 0), so without these caps a malicious
// archive could exhaust the host's disk or inodes even though every individual
// quota check passes.
//
// These limits are intentionally GENEROUS. They are sized to stop pathological,
// effectively-unbounded archives, not to constrain legitimate large archives.
// A real-world archive that exceeds either of these is exceptionally unusual.
const (
	// maxExtractEntries caps the number of entries (files + directories) that
	// may be extracted from a single archive. One million entries is far beyond
	// any realistic game-server backup or mod pack, but small enough to stop an
	// inode-bomb that ships millions of empty files.
	maxExtractEntries = 1_000_000

	// maxExtractTotalBytes caps the aggregate uncompressed size written across
	// all entries of a single archive. 256 GiB comfortably exceeds any
	// legitimate server archive while still bounding a decompression bomb whose
	// uncompressed payload would otherwise be effectively unbounded.
	maxExtractTotalBytes = 256 * 1024 * 1024 * 1024 // 256 GiB
)

// CompressFiles compresses all the files matching the given paths in the
// specified directory. This function also supports passing nested paths to only
// compress certain files and folders when working in a larger directory. This
// effectively creates a local backup, but rather than ignoring specific files
// and folders, it takes an allow-list of files and folders.
//
// All paths are relative to the dir that is passed in as the first argument,
// and the compressed file will be placed at that location named
// `archive-{date}.tar.gz`.
func (fs *Filesystem) CompressFiles(dir string, paths []string) (ufs.FileInfo, error) {
	a := &Archive{Filesystem: fs, BaseDirectory: dir, Files: paths, skipDenylisted: true}
	name := fmt.Sprintf("archive-%s", strings.ReplaceAll(time.Now().Format(time.RFC3339), ":", ""))

	// Never write into an existing file, such as an archive created by another
	// request within the same second.
	var (
		d   string
		f   ufs.File
		err error
	)
	for i := 0; ; i++ {
		d = path.Join(dir, name+".tar.gz")
		if i > 0 {
			d = path.Join(dir, fmt.Sprintf("%s-%d.tar.gz", name, i))
		}
		f, err = fs.unixFS.OpenFile(d, ufs.O_WRONLY|ufs.O_CREATE|ufs.O_EXCL, 0o644)
		if err == nil {
			break
		}
		if !errors.Is(err, ufs.ErrExist) || i >= 100 {
			return nil, err
		}
	}

	// Count every write to the archive against the disk limit as it happens, so
	// that archives being created at the same time cannot each use all the space
	// that is left.
	qf := newQuotaFile(fs, f)
	if err := a.Stream(context.Background(), qf); err != nil {
		_ = fs.removeFile(d, qf)
		_ = qf.Close()
		return nil, err
	}
	st, err := qf.Stat()
	if err != nil {
		_ = qf.Close()
		return nil, err
	}
	if err := qf.Close(); err != nil {
		return nil, err
	}
	return st, nil
}

// maxArchiveEntryNameLength is the longest name an entry in an archive can have,
// which matches the longest path that can be created on Linux.
const maxArchiveEntryNameLength = 4096

// SpaceAvailableForDecompression looks through a given archive and determines
// if decompressing it would put the server over its allocated disk space limit.
//
// The entries are read one at a time rather than opening the archive as a file
// system, which is much faster for large archives.
func (fs *Filesystem) SpaceAvailableForDecompression(ctx context.Context, dir string, file string) error {
	// Don't waste time trying to determine this if we know the server will have the space for
	// it since there is no limit.
	if fs.MaxDisk() <= 0 {
		return nil
	}

	f, err := fs.unixFS.Open(filepath.Join(dir, file))
	if err != nil {
		return err
	}
	defer f.Close()
	if isLzip(f) {
		return newFilesystemError(ErrCodeUnknownArchive, archives.NoMatch)
	}

	format, _, err := archives.Identify(ctx, filepath.Base(file), f)
	if err != nil && !errors.Is(err, archives.NoMatch) {
		return err
	}
	// Reset the file reader.
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}

	var size, entries int64
	add := func(name string, n int64) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if len(name) > maxArchiveEntryNameLength {
			return errors.New("filesystem: archive contains an entry with a name that is too long")
		}
		entries++
		if entries > maxExtractEntries {
			return errors.Errorf("archive exceeds the maximum allowed entry count of %d", maxExtractEntries)
		}
		if n < 0 {
			return errors.Errorf("archive entry declares a negative uncompressed size of %d bytes", n)
		}
		if n > maxExtractTotalBytes-size {
			return errors.Errorf("archive exceeds the maximum allowed uncompressed size of %d bytes", maxExtractTotalBytes)
		}
		size += n
		if !fs.unixFS.CanFit(size) {
			return newFilesystemError(ErrCodeDiskSpace, nil)
		}
		return nil
	}

	switch ff := format.(type) {
	case archives.Zip:
		// The sizes can be read straight from the central directory of a zip.
		reader, err := zip.NewReader(f, info.Size())
		if err != nil {
			return err
		}
		for _, e := range reader.File {
			if e.UncompressedSize64 > math.MaxInt64 {
				return newFilesystemError(ErrCodeDiskSpace, nil)
			}
			if err := add(e.Name, int64(e.UncompressedSize64)); err != nil {
				return err
			}
		}
		return nil
	case archives.Extraction:
		return ff.Extract(ctx, io.NewSectionReader(f, 0, info.Size()), func(ctx context.Context, e archives.FileInfo) error {
			return add(e.NameInArchive, e.Size())
		})
	case archives.Compression:
		// A single compressed file is checked against the disk limit as it is
		// decompressed, since its size is not known until then.
		return add(file, info.Size())
	}
	return newFilesystemError(ErrCodeUnknownArchive, archives.NoMatch)
}

// isLzip identifies LZIP before the archive library opens its decoder.
func isLzip(r io.ReaderAt) bool {
	var magic [4]byte
	n, _ := r.ReadAt(magic[:], 0)
	return n == len(magic) && string(magic[:]) == "LZIP"
}

// DecompressFile will decompress a file in a given directory by using the
// archiver tool to infer the file type and go from there. This will walk over
// all the files within the given archive and ensure that there is not a
// zip-slip attack being attempted by validating that the final path is within
// the server data directory.
func (fs *Filesystem) DecompressFile(ctx context.Context, dir string, file string) error {
	f, err := fs.unixFS.Open(filepath.Join(dir, file))
	if err != nil {
		return err
	}
	defer f.Close()
	if isLzip(f) {
		return newFilesystemError(ErrCodeUnknownArchive, archives.NoMatch)
	}

	// Identify the type of archive we are dealing with.
	format, input, err := archives.Identify(ctx, filepath.Base(file), f)
	if err != nil {
		if errors.Is(err, archives.NoMatch) {
			return newFilesystemError(ErrCodeUnknownArchive, err)
		}
		return err
	}

	return fs.extractStream(ctx, extractStreamOptions{
		FileName:  file,
		Directory: dir,
		Format:    format,
		Reader:    input,
	})
}

// ExtractTransfer extracts a server transfer into its root directory. Protected
// files belong to the transferred server and must be preserved.
func (fs *Filesystem) ExtractTransfer(ctx context.Context, r io.Reader) error {
	format, input, err := archives.Identify(ctx, "archive.tar.gz", r)
	if err != nil {
		if errors.Is(err, archives.NoMatch) {
			return newFilesystemError(ErrCodeUnknownArchive, err)
		}
		return err
	}
	return fs.extractStream(ctx, extractStreamOptions{
		Directory:    "/",
		Format:       format,
		Reader:       input,
		KeepDenylist: true,
	})
}

// ExtractStreamUnsafe .
func (fs *Filesystem) ExtractStreamUnsafe(ctx context.Context, dir string, r io.Reader) error {
	format, input, err := archives.Identify(ctx, "archive.tar.gz", r)
	if err != nil {
		if errors.Is(err, archives.NoMatch) {
			return newFilesystemError(ErrCodeUnknownArchive, err)
		}
		return err
	}
	return fs.extractStream(ctx, extractStreamOptions{
		Directory: dir,
		Format:    format,
		Reader:    input,
	})
}

type extractStreamOptions struct {
	// The directory to extract the archive to.
	Directory string
	// File name of the archive.
	FileName string
	// Format of the archive.
	Format archives.Format
	// Reader for the archive.
	Reader io.Reader
	// KeepDenylist preserves protected files during a server transfer.
	KeepDenylist bool
}

func (fs *Filesystem) extractStream(ctx context.Context, opts extractStreamOptions) error {
	// See if it's a compressed archive, such as TAR or a ZIP
	ex, ok := opts.Format.(archives.Extractor)
	if !ok {
		// If not, check if it's a single-file compression, such as
		// .log.gz, .sql.gz, and so on
		de, ok := opts.Format.(archives.Decompressor)
		if !ok {
			return nil
		}

		// Strip the compression suffix
		p := filepath.Join(opts.Directory, strings.TrimSuffix(opts.FileName, opts.Format.Extension()))

		// Make sure it's not ignored
		if err := fs.IsIgnored(p); err != nil {
			return nil
		}

		reader, err := de.OpenReader(opts.Reader)
		if err != nil {
			return err
		}
		defer reader.Close()

		// Single-file streams have no declared size. Keep the archive-bomb cap
		// while WriteFrom reserves quota before every write and removes a partial
		// file if decompression fails.
		lr := &quotaLimitedReader{fs: fs, r: reader, remaining: maxExtractTotalBytes}
		if _, err := fs.WriteFrom(p, lr); err != nil {
			return wrapError(err, opts.FileName)
		}

		return nil
	}

	// Running totals used to enforce the archive-bomb backstop caps. These are
	// updated UNCONDITIONALLY for every entry, regardless of whether the server
	// has a disk quota, so they protect hosts with unlimited disk where the
	// quota-based HasSpaceFor checks are a no-op.
	var (
		entryCount int64
		totalBytes int64
	)

	// Decompress and extract archive
	return ex.Extract(ctx, opts.Reader, func(ctx context.Context, f archives.FileInfo) error {
		// Count every entry (files and directories) towards the entry cap to
		// guard against inode bombs (millions of tiny/empty entries).
		entryCount++
		if entryCount > maxExtractEntries {
			return wrapError(
				errors.Errorf("archive exceeds the maximum allowed entry count of %d", maxExtractEntries),
				opts.FileName,
			)
		}

		p := filepath.Join(opts.Directory, f.NameInArchive)
		// Normal decompression skips protected files; transfers preserve them.
		if !opts.KeepDenylist {
			if err := fs.IsIgnored(p); err != nil {
				return nil
			}
		}
		if f.IsDir() {
			// Create directories explicitly; an empty one has no file to create
			// it implicitly and would otherwise be dropped during extraction.
			if err := fs.mkdirAll(p, 0o755); err != nil {
				return wrapError(err, opts.FileName)
			}
			return nil
		}

		if f.Mode()&iofs.ModeSymlink != 0 {
			if f.LinkTarget == "" {
				return nil
			}
			if err := fs.mkdirAll(filepath.Dir(p), 0o755); err != nil {
				return wrapError(err, opts.FileName)
			}
			if err := fs.Symlink(f.LinkTarget, p); err != nil && !errors.Is(err, ufs.ErrExist) {
				return wrapError(err, opts.FileName)
			}
			return nil
		}
		// Hard links, devices and other special files are not extracted.
		if !f.Mode().IsRegular() {
			return nil
		}
		if h, ok := f.Header.(*tar.Header); ok && h.Typeflag == tar.TypeLink {
			return nil
		}

		// Accumulate the uncompressed size and abort if the aggregate exceeds
		// the total-size cap. This bounds decompression ("zip") bombs whose
		// uncompressed payload would otherwise be effectively unbounded.
		//
		// f.Size() comes from the attacker-controlled archive header, so it must
		// be validated before it is added to the running total. A negative size
		// would otherwise REDUCE totalBytes (defeating the cap), and a naive
		// `totalBytes += f.Size()` could overflow int64 to a negative value
		// (e.g. two entries each declaring ~MaxInt64), making the `>` check
		// false and silently bypassing the bomb cap on unlimited-disk servers.
		if f.Size() < 0 {
			return wrapError(
				errors.Errorf("archive entry declares a negative uncompressed size of %d bytes", f.Size()),
				opts.FileName,
			)
		}
		// Overflow-safe accumulation. Both totalBytes and maxExtractTotalBytes
		// are non-negative here, and the check below guarantees totalBytes never
		// exceeds the cap, so maxExtractTotalBytes-totalBytes never underflows.
		if f.Size() > maxExtractTotalBytes-totalBytes {
			return wrapError(
				errors.Errorf("archive exceeds the maximum allowed uncompressed size of %d bytes", maxExtractTotalBytes),
				opts.FileName,
			)
		}
		totalBytes += f.Size()

		r, err := f.Open()
		if err != nil {
			return err
		}
		defer r.Close()
		if err := fs.Write(p, r, f.Size(), f.Mode()); err != nil {
			return wrapError(err, opts.FileName)
		}
		// Update the file modification time to the one set in the archive.
		if err := fs.Chtimes(p, f.ModTime(), f.ModTime()); err != nil {
			return wrapError(err, opts.FileName)
		}
		return nil
	})
}

// quotaLimitedReader bounds a single-file decompression stream even when the
// server has unlimited disk. WriteFrom independently reserves the live quota
// before writing each chunk, including while other writes are in progress.
type quotaLimitedReader struct {
	fs        *Filesystem
	r         io.Reader
	remaining int64
}

func (q *quotaLimitedReader) Read(p []byte) (int, error) {
	// Bound this read by the remaining archive-bomb allowance so we never read
	// past the cap.
	if len(p) == 0 {
		return 0, nil
	}
	if q.remaining <= 0 {
		// Probe without returning the extra byte so a stream exactly at the cap
		// can finish normally, while a longer stream never reaches the writer.
		var extra [1]byte
		n, err := q.r.Read(extra[:])
		if n == 0 {
			return 0, err
		}
		return 0, errors.Errorf("decompressed stream exceeds the maximum allowed uncompressed size of %d bytes", maxExtractTotalBytes)
	}
	if int64(len(p)) > q.remaining {
		p = p[:q.remaining]
	}

	n, err := q.r.Read(p)
	if n > 0 {
		// Ensure the bytes we are about to surface still fit within the
		// server's disk quota before they get written. CanFit is a no-op
		// (returns true) when the server has unlimited disk, where the
		// archive-bomb cap above is the active backstop instead.
		if !q.fs.unixFS.CanFit(int64(n)) {
			return 0, newFilesystemError(ErrCodeDiskSpace, nil)
		}
		q.remaining -= int64(n)
	}
	return n, err
}
