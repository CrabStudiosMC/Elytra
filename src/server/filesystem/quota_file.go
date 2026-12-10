package filesystem

import (
	"bytes"
	"io"
	"math"
	"sync"
	"syscall"

	"github.com/pyrohost/elytra/src/internal/ufs"
)

type quotaFile struct {
	ufs.File

	fs       *Filesystem
	mu       sync.Mutex
	reserved int64
	append   bool
}

func newQuotaFile(fs *Filesystem, file ufs.File) *quotaFile {
	return &quotaFile{File: file, fs: fs}
}

// A deleted inode has already been credited by the quota filesystem. Refuse
// further mutations through retained handles instead of crediting it again.
func (f *quotaFile) statForMutation() (ufs.FileInfo, error) {
	st, err := f.File.Stat()
	if err != nil {
		return nil, err
	}
	if raw, ok := st.Sys().(*syscall.Stat_t); ok && raw.Nlink == 0 {
		return nil, ufs.ErrNotExist
	}
	return st, nil
}

func (f *quotaFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	off, err := f.File.Seek(0, io.SeekCurrent)
	if err != nil {
		return 0, err
	}
	return f.writeAtLocked(p, off, f.append, func() (int, error) { return f.File.Write(p) })
}

func (f *quotaFile) WriteAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if off < 0 || len(p) == 0 {
		return f.File.WriteAt(p, off)
	}
	return f.writeAtLocked(p, off, false, func() (int, error) { return f.File.WriteAt(p, off) })
}

func (f *quotaFile) writeAtLocked(p []byte, off int64, appendMode bool, write func() (int, error)) (int, error) {
	// A second handle, including a hardlink alias, may have changed this inode.
	// Read its size and account for this mutation under the shared quota lock.
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	st, err := f.statForMutation()
	if err != nil {
		return 0, err
	}
	if appendMode {
		off = st.Size()
	}
	end, ok := quotaWriteEnd(off, len(p))
	if !ok {
		return 0, newFilesystemError(ErrCodeDiskSpace, nil)
	}
	growth := max(end-st.Size(), 0)
	if err := f.fs.HasSpaceFor(growth - min(growth, f.reserved)); err != nil {
		return 0, err
	}
	n, err := write()
	if n > 0 {
		end, _ = quotaWriteEnd(off, n)
		growth = max(end-st.Size(), 0)
		credit := min(growth, f.reserved)
		f.reserved -= credit
		f.fs.releaseDiskLocked(credit, growth)
	}
	return n, err
}

// prepareRewrite reserves the complete output before truncation. As chunks are
// written the reservation becomes actual usage, so another handle cannot spend
// the same space or credit the original size twice.
func (f *quotaFile) prepareRewrite(size int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	st, err := f.statForMutation()
	if err != nil {
		return err
	}
	if size < 0 || size > math.MaxInt64-f.fs.reserved {
		return newFilesystemError(ErrCodeDiskSpace, nil)
	}
	if err := f.fs.HasSpaceFor(size - st.Size()); err != nil {
		return err
	}
	if _, err := f.File.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if err := f.File.Truncate(0); err != nil {
		return err
	}
	f.fs.unixFS.Add(size - st.Size())
	f.reserved += size
	f.fs.reserved += size
	if f.fs.walking {
		f.fs.walkMutation = true
		f.fs.walkReserved += size
	}
	return nil
}

func (f *quotaFile) releaseReservation() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fs.releaseDisk(f.reserved, 0)
	f.reserved = 0
}

// Rewrite preserves the original contents if the complete replacement cannot
// fit, including when another file is being written at the same time.
func (f *quotaFile) Rewrite(data []byte) error {
	if err := f.prepareRewrite(int64(len(data))); err != nil {
		return err
	}
	defer f.releaseReservation()
	_, err := io.Copy(quotaFileWriter{file: f}, bytes.NewReader(data))
	return err
}

func (f *quotaFile) Truncate(size int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	st, err := f.statForMutation()
	if err != nil {
		return err
	}
	if err := f.fs.HasSpaceFor(size - st.Size()); err != nil {
		return err
	}
	if err := f.File.Truncate(size); err != nil {
		return err
	}
	f.fs.unixFS.Add(size - st.Size())
	if f.fs.walking {
		f.fs.walkMutation = true
	}
	return nil
}

// CheckSize is a non-mutating check; Rewrite also reserves the space before
// changing the file.
func (f *quotaFile) CheckSize(size int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	st, err := f.statForMutation()
	if err != nil {
		return err
	}
	return f.fs.HasSpaceFor(max(size-st.Size()-f.reserved, 0))
}

func quotaWriteEnd(off int64, size int) (int64, bool) {
	if off < 0 || size < 0 || off > math.MaxInt64-int64(size) {
		return 0, false
	}
	return off + int64(size), true
}

func (f *quotaFile) ReadFrom(r io.Reader) (int64, error) {
	return io.Copy(quotaFileWriter{file: f}, r)
}

func (f *quotaFile) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fs.releaseDisk(f.reserved, 0)
	f.reserved = 0
	return f.File.Close()
}

type quotaFileWriter struct{ file *quotaFile }

func (w quotaFileWriter) Write(p []byte) (int, error) { return w.file.Write(p) }
