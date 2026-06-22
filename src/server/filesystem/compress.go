package filesystem

import (
	"context"
	"fmt"
	"io"
	iofs "io/fs"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"emperror.dev/errors"
	"github.com/klauspost/compress/zip"
	"github.com/mholt/archives"

	"github.com/pyrohost/elytra/src/internal/ufs"
	"github.com/pyrohost/elytra/src/server/filesystem/archiverext"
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
	a := &Archive{Filesystem: fs, BaseDirectory: dir, Files: paths}
	d := path.Join(
		dir,
		fmt.Sprintf("archive-%s.tar.gz", strings.ReplaceAll(time.Now().Format(time.RFC3339), ":", "")),
	)
	f, err := fs.unixFS.OpenFile(d, ufs.O_WRONLY|ufs.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	cw := ufs.NewCountedWriter(f)
	if err := a.Stream(context.Background(), cw); err != nil {
		return nil, err
	}
	if !fs.unixFS.CanFit(cw.BytesWritten()) {
		_ = fs.unixFS.Remove(d)
		return nil, newFilesystemError(ErrCodeDiskSpace, nil)
	}
	fs.unixFS.Add(cw.BytesWritten())
	return f.Stat()
}

// archiverFileSystem opens the archive at p and returns an iofs.FS view over
// it. Because the returned filesystem keeps reading from the underlying file
// handle, the handle is NOT closed here on the success paths; instead it is
// returned as an io.Closer so the caller can close it once it is done walking
// the filesystem. Failure to close the returned closer leaks a file descriptor
// on every call (see Leak-2). On error paths the handle is closed here and a
// nil closer is returned.
func (fs *Filesystem) archiverFileSystem(ctx context.Context, p string) (iofs.FS, io.Closer, error) {
	f, err := fs.unixFS.Open(p)
	if err != nil {
		return nil, nil, err
	}
	// Do not use defer to close `f`, it is used later by the returned
	// filesystem and is handed back to the caller as an io.Closer.

	format, _, err := archives.Identify(ctx, filepath.Base(p), f)
	if err != nil && !errors.Is(err, archives.NoMatch) {
		_ = f.Close()
		return nil, nil, err
	}

	// Reset the file reader.
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, nil, err
	}

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}

	if format != nil {
		switch ff := format.(type) {
		case archives.Zip:
			// zip.Reader is more performant than ArchiveFS, because zip.Reader caches content information
			// and zip.Reader can open several content files concurrently because of io.ReaderAt requirement
			// while ArchiveFS can't.
			// zip.Reader doesn't suffer from issue #330 and #310 according to local test (but they should be fixed anyway)
			zr, err := zip.NewReader(f, info.Size())
			if err != nil {
				_ = f.Close()
				return nil, nil, err
			}
			return zr, f, nil
		case archives.Extraction:
			return &archives.ArchiveFS{Stream: io.NewSectionReader(f, 0, info.Size()), Format: ff, Context: ctx}, f, nil
		case archives.Compression:
			return archiverext.FileFS{File: f, Compression: ff}, f, nil
		}
	}
	_ = f.Close()
	return nil, nil, archives.NoMatch
}

// SpaceAvailableForDecompression looks through a given archive and determines
// if decompressing it would put the server over its allocated disk space limit.
func (fs *Filesystem) SpaceAvailableForDecompression(ctx context.Context, dir string, file string) error {
	// Don't waste time trying to determine this if we know the server will have the space for
	// it since there is no limit.
	if fs.MaxDisk() <= 0 {
		return nil
	}

	fsys, closer, err := fs.archiverFileSystem(ctx, filepath.Join(dir, file))
	if err != nil {
		if errors.Is(err, archives.NoMatch) {
			return newFilesystemError(ErrCodeUnknownArchive, err)
		}
		return err
	}
	// Close the underlying archive file descriptor once the pre-check walk is
	// done. Previously this fd was leaked on every successful decompression
	// pre-check (Leak-2).
	defer closer.Close()

	var size atomic.Int64
	return iofs.WalkDir(fsys, ".", func(path string, d iofs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		select {
		case <-ctx.Done():
			// Stop walking if the context is canceled.
			return ctx.Err()
		default:
			info, err := d.Info()
			if err != nil {
				return err
			}
			if !fs.unixFS.CanFit(size.Add(info.Size())) {
				return newFilesystemError(ErrCodeDiskSpace, nil)
			}
			return nil
		}
	})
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

		// A single-file decompressor (e.g. .log.gz) does not advertise its
		// uncompressed size up front, so the size cannot be handed to fs.Write
		// (whose up-front HasSpaceFor check is against a known newSize and whose
		// io.LimitReader would silently truncate an unknown-length stream).
		//
		// Instead we wrap the decompression stream in a quotaLimitedReader and
		// stream it through fs.streamToFile, which performs the SAME disk
		// accounting primitive as fs.Write (fs.unixFS.Add based on the bytes
		// actually copied) rather than the previous racy, ad-hoc per-chunk
		// HasSpaceFor/addDisk loop writing to a raw *os.File. quotaLimitedReader
		// enforces, on every Read:
		//
		//   - the unconditional archive-bomb cap (maxExtractTotalBytes) so a
		//     decompression bomb is stopped even on unlimited-disk servers where
		//     the quota check is a no-op, and
		//   - the live disk quota (CanFit against current usage + bytes seen so
		//     far) so the stream aborts BEFORE an over-quota byte is written,
		//     consistently with the centralized quota path.
		//
		// Path confinement is preserved: p is opened through the sandboxed
		// filesystem (fs.unixFS), exactly as before.
		lr := &quotaLimitedReader{fs: fs, r: reader, remaining: maxExtractTotalBytes}
		if err := fs.streamToFile(p, lr); err != nil {
			// streamToFile opens the destination with O_TRUNC, so on any error
			// (bomb cap, CanFit, or a mid-stream write failure) a truncated or
			// partial file is left behind. Remove it through the sandboxed
			// filesystem so a failed decompression does not leave a corrupt
			// artifact on disk. The removal error is ignored: the original
			// extraction error is the meaningful one to surface.
			_ = fs.unixFS.Remove(p)
			return err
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
		// If it is ignored, just don't do anything with the entry and skip over it.
		if err := fs.IsIgnored(p); err != nil {
			return nil
		}
		if f.IsDir() {
			// Create directories explicitly; an empty one has no file to create
			// it implicitly and would otherwise be dropped during extraction.
			if err := fs.mkdirAll(p, 0o755); err != nil {
				return wrapError(err, opts.FileName)
			}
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

// quotaLimitedReader wraps the decompression stream for a single-file archive
// (FS2). It enforces two limits on every Read so that no over-limit byte is
// ever handed to the writer:
//
//   - remaining: the unconditional archive-bomb backstop. It is seeded with
//     maxExtractTotalBytes and decremented by every byte read; once exhausted
//     the reader fails. This applies even on unlimited-disk servers.
//   - the live per-server disk quota, checked via fs.unixFS.CanFit against the
//     number of bytes about to be returned. Because the consumer
//     (streamToFile) adds those bytes to the tracked usage immediately after
//     each Read, the next CanFit check sees the updated usage, so the limit is
//     enforced consistently rather than against a stale snapshot.
type quotaLimitedReader struct {
	fs        *Filesystem
	r         io.Reader
	remaining int64
}

func (q *quotaLimitedReader) Read(p []byte) (int, error) {
	// Bound this read by the remaining archive-bomb allowance so we never read
	// past the cap.
	if q.remaining <= 0 {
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

// streamToFile writes an unknown-length reader to p through the sandboxed
// filesystem, keeping disk-usage accounting consistent with the centralized
// fs.Write path. It opens the destination through fs.unixFS (preserving path
// confinement) and, after each chunk is written, reserves the written bytes
// against the tracked usage with fs.unixFS.Add — the same primitive fs.Write
// uses — instead of the previous racy HasSpaceFor/addDisk loop. The quota and
// archive-bomb limits themselves are enforced upstream by quotaLimitedReader.
//
// Because the destination is opened with O_TRUNC, any pre-existing file at p is
// discarded. To mirror fs.Write's accounting (which adds n-currentSize), the
// size of any pre-existing file is subtracted up front so the NET amount added
// across the whole stream equals writtenSize-preExistingSize rather than the
// full written size. Without this seeding, re-decompressing over an existing
// destination would over-count the tracked disk usage by the old file's size.
func (fs *Filesystem) streamToFile(p string, r io.Reader) error {
	// Capture the size of any file already at the destination before it is
	// truncated, so it can be removed from the accounting below.
	var currentSize int64
	if st, err := fs.unixFS.Stat(p); err == nil {
		if !st.IsDir() {
			currentSize = st.Size()
		}
	} else if !errors.Is(err, ufs.ErrNotExist) {
		return err
	}

	f, err := fs.unixFS.OpenFile(p, ufs.O_WRONLY|ufs.O_CREATE|ufs.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()

	// The destination has now been truncated to zero bytes, so drop the
	// pre-existing size from the tracked usage. The per-chunk Add calls below
	// then re-add the bytes actually written, leaving a net delta of
	// writtenSize-currentSize — identical to fs.Write.
	if currentSize > 0 {
		fs.unixFS.Add(-currentSize)
	}

	buf := make([]byte, 32*1024)
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			if _, werr := f.Write(buf[:n]); werr != nil {
				return werr
			}
			// Reserve the bytes just written against the tracked disk usage so
			// the next quota check (and every other concurrent operation) sees
			// an up-to-date total.
			fs.unixFS.Add(int64(n))
		}
		if rerr != nil {
			if rerr == io.EOF {
				return nil
			}
			return rerr
		}
	}
}
