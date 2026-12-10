package filesystem

import (
	"context"
	"fmt"
	"io"
	"math"
	"mime"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"emperror.dev/errors"
	"github.com/gabriel-vasile/mimetype"

	// "github.com/apex/log" // Was only used for the listDirectory function for Mimetype which has now been removed for performance.
	ignore "github.com/sabhiram/go-gitignore"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/ufs"
)

type Filesystem struct {
	unixFS *ufs.Quota

	// mu protects quota reservations and adjustments made during a disk walk.
	mu           sync.RWMutex
	reserved     int64
	walking      bool
	walkReserved int64
	walkMutation bool
	lookupMu     sync.Mutex

	lastLookupTime    *usageLookupTime
	lookupInProgress  atomic.Bool
	searchRunning     atomic.Bool
	diskCheckInterval time.Duration
	denylist          *ignore.GitIgnore
	hasDenylist       bool

	isTest bool
}

// New creates a new Filesystem instance for a given server.
func New(root string, size int64, denylist []string) (*Filesystem, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	unixFS, err := ufs.NewUnixFS(root, config.UseOpenat2())
	if err != nil {
		return nil, err
	}
	quota := ufs.NewQuota(unixFS, size)

	return &Filesystem{
		unixFS: quota,

		diskCheckInterval: time.Duration(config.Get().System.DiskCheckInterval),
		lastLookupTime:    &usageLookupTime{},
		denylist:          ignore.CompileIgnoreLines(denylist...),
		hasDenylist:       len(denylist) != 0,
	}, nil
}

// Path returns the root path for the Filesystem instance.
func (fs *Filesystem) Path() string {
	return fs.unixFS.BasePath()
}

// ReadDir reads directory entries.
func (fs *Filesystem) ReadDir(path string) ([]ufs.DirEntry, error) {
	return fs.unixFS.ReadDir(path)
}

// ReadDirStat is like ReadDir except that it returns FileInfo for each entry
// instead of just a DirEntry.
func (fs *Filesystem) ReadDirStat(path string) ([]ufs.FileInfo, error) {
	var stats []ufs.FileInfo
	err := fs.withVisibleDirectoryEntries(path, func(_ int, entries []ufs.DirEntry) error {
		stats = make([]ufs.FileInfo, 0, len(entries))
		for _, entry := range entries {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			stats = append(stats, info)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return stats, nil
}

func (fs *Filesystem) withVisibleDirectoryEntries(path string, consume func(int, []ufs.DirEntry) error) error {
	if fs.hasDenylist {
		if err := fs.checkIgnoredEntry(path, true); err != nil {
			return err
		}
	}
	return fs.unixFS.WithDirectoryEntries(path, fs.hasDenylist, func(dirfd int, entries []ufs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if fs.hasDenylist {
			entries = slices.DeleteFunc(entries, func(entry ufs.DirEntry) bool {
				return fs.checkIgnoredEntry(filepath.Join(path, entry.Name()), entry.IsDir()) != nil
			})
		}
		return consume(dirfd, entries)
	})
}

// File returns a reader for a file instance as well as the stat information.
func (fs *Filesystem) File(p string) (ufs.File, Stat, error) {
	f, err := fs.openVisible(p)
	if err != nil {
		return nil, Stat{}, err
	}
	st, err := statFromFile(f)
	if err == nil && fs.hasDenylist && st.IsDir() {
		err = fs.checkIgnoredEntry(p, true)
	}
	if err != nil {
		_ = f.Close()
		return nil, Stat{}, err
	}
	return f, st, nil
}

func (fs *Filesystem) openVisible(p string) (ufs.File, error) {
	if !fs.hasDenylist {
		return fs.unixFS.Open(p)
	}
	if err := fs.IsIgnored(p); err != nil {
		return nil, err
	}
	dirfd, name, closeFd, err := fs.unixFS.SafePathNoFollow(p)
	defer closeFd()
	if err != nil {
		return nil, err
	}
	return fs.unixFS.OpenFileat(dirfd, name, ufs.O_RDONLY, 0)
}

func (fs *Filesystem) UnixFS() *ufs.UnixFS {
	return fs.unixFS.UnixFS
}

// Touch acts by creating the given file and path on the disk if it is not present
// already. If  it is present, the file is opened using the defaults which will truncate
// the contents. The opened file is then returned to the caller.
func (fs *Filesystem) Touch(p string, flag int) (ufs.File, error) {
	return fs.touch(p, flag, fs.unixFS.Touch)
}

// TouchAllowed opens a writable file for a user subject to the egg denylist.
func (fs *Filesystem) TouchAllowed(p string, flag int) (ufs.File, error) {
	if !fs.hasDenylist {
		return fs.Touch(p, flag)
	}
	if err := fs.IsIgnored(p); err != nil {
		return nil, err
	}
	return fs.touch(p, flag, fs.unixFS.TouchNoFollow)
}

func (fs *Filesystem) touch(p string, flag int, open func(string, int, ufs.FileMode) (ufs.File, error)) (ufs.File, error) {
	file, _, err := openForWrite(open, p, flag&^ufs.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	qf := newQuotaFile(fs, file)
	qf.append = flag&ufs.O_APPEND != 0
	if flag&ufs.O_TRUNC != 0 {
		if err := qf.Truncate(0); err != nil {
			_ = qf.Close()
			return nil, err
		}
	}
	return qf, nil
}

// openForWrite opens p with the given flags, creating it if it does not exist,
// and returns it along with the size it had when it was opened. The size is read
// from the opened file rather than from the path, since the path can be changed,
// for example to a symlink, between being checked and being opened. If flag
// includes O_TRUNC the file is truncated after its size is read.
func (fs *Filesystem) openForWrite(p string, flag int, mode ufs.FileMode) (ufs.File, int64, error) {
	return openForWrite(fs.unixFS.Touch, p, flag, mode)
}

func openForWrite(open func(string, int, ufs.FileMode) (ufs.File, error), p string, flag int, mode ufs.FileMode) (ufs.File, int64, error) {
	file, err := open(p, flag&^ufs.O_TRUNC, mode)
	if err != nil {
		return nil, 0, err
	}
	st, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, 0, err
	}
	var size int64
	if st.Mode().IsRegular() {
		size = st.Size()
	}
	if flag&ufs.O_TRUNC != 0 {
		if err := file.Truncate(0); err != nil {
			_ = file.Close()
			return nil, 0, err
		}
	}
	return file, size, nil
}

// checkNotDirectory returns an error if p is a directory.
func (fs *Filesystem) checkNotDirectory(p string) error {
	if st, err := fs.unixFS.Lstat(p); err == nil && st.IsDir() {
		// TODO: resolved
		return errors.WithStack(&Error{code: ErrCodeIsDirectory, resolved: ""})
	}
	return nil
}

// Writefile writes a file to the system. If the file does not already exist one
// will be created. This will also properly recalculate the disk space used by
// the server when writing new files or modifying existing ones.
//
// DEPRECATED: use `Write` instead.
func (fs *Filesystem) Writefile(p string, r io.Reader) error {
	_, err := fs.WriteFrom(p, r)
	return err
}

func (fs *Filesystem) Write(p string, r io.Reader, newSize int64, mode ufs.FileMode) error {
	return fs.WriteWithMode(p, r, newSize, mode, "upsert")
}

// WriteWithMode atomically enforces whether a write may create or update a file.
func (fs *Filesystem) WriteWithMode(p string, r io.Reader, newSize int64, mode ufs.FileMode, operation string) error {
	if operation != "create" && operation != "update" && operation != "upsert" {
		return fmt.Errorf("unsupported file write operation: %q", operation)
	}
	if newSize < 0 {
		return newFilesystemError(ErrCodeDiskSpace, nil)
	}
	if err := fs.checkNotDirectory(p); err != nil {
		return err
	}
	if operation == "create" {
		// Report an existing target before checking quota. Exclusive creation
		// below remains the authoritative check if the path changes meanwhile.
		if _, err := fs.unixFS.Lstat(p); err == nil {
			return &ufs.PathError{Op: "create", Path: p, Err: ufs.ErrExist}
		} else if !errors.Is(err, ufs.ErrNotExist) {
			return err
		}
	}

	// Existing targets are opened without truncation. New targets reserve their
	// complete size before exclusive creation, so quota refusal never needs to
	// remove a path that may now belong to another request.
	var pendingDirs []string
	var file ufs.File
	var err error
	if operation != "create" {
		file, err = fs.unixFS.OpenFile(p, ufs.O_RDWR, 0)
		if err != nil && (operation == "update" || !errors.Is(err, ufs.ErrNotExist)) {
			return err
		}
	}
	var qf *quotaFile
	if file == nil {
		if err := fs.reserveDisk(newSize); err != nil {
			return err
		}
		pendingDirs = fs.pendingDirs(filepath.Dir(p))
		file, err = fs.unixFS.Touch(p, ufs.O_RDWR|ufs.O_CREATE|ufs.O_EXCL, mode)
		if err != nil {
			fs.releaseDisk(newSize, 0)
			if operation != "upsert" || !errors.Is(err, ufs.ErrExist) {
				return err
			}
			file, err = fs.unixFS.OpenFile(p, ufs.O_RDWR, 0)
			if err != nil {
				return err
			}
		} else {
			qf = newQuotaFile(fs, file)
			qf.reserved = newSize
		}
	}
	if qf == nil {
		qf = newQuotaFile(fs, file)
		if err := qf.prepareRewrite(newSize); err != nil {
			_ = qf.Close()
			return err
		}
	}
	defer qf.Close()

	_, err = io.Copy(qf, io.LimitReader(r, newSize))

	if err := fs.chownFile(p); err != nil {
		return err
	}
	for _, dir := range pendingDirs {
		if err := fs.chownFile(dir); err != nil {
			return err
		}
	}
	return err
}

// WriteFrom writes the contents of r to p, creating the file or truncating it
// if it exists, and returns the number of bytes written. Unlike Write, the size
// of the contents does not need to be known ahead of time: each write is counted
// against the disk limit as it happens. If writing fails the file is removed.
func (fs *Filesystem) WriteFrom(p string, r io.Reader) (int64, error) {
	if err := fs.checkNotDirectory(p); err != nil {
		return 0, err
	}

	if err := fs.mkdirAll(filepath.Dir(p), 0o755); err != nil {
		return 0, err
	}

	file, err := fs.Touch(p, ufs.O_RDWR|ufs.O_TRUNC)
	if err != nil {
		return 0, err
	}
	n, err := io.Copy(file, r)
	if err == nil {
		err = fs.chownFile(p)
	}
	if err != nil {
		_ = fs.removeFile(p, file)
	}
	if cerr := file.Close(); err == nil {
		err = cerr
	}
	return n, err
}

// CreateDirectory creates a new directory (name) at a specified path (p) for
// the server.
func (fs *Filesystem) CreateDirectory(name string, p string) error {
	target := filepath.Join(p, name)
	if !fs.hasDenylist {
		return fs.mkdirAll(target, 0o755)
	}
	if err := fs.checkIgnoredEntry(target, true); err != nil {
		return err
	}
	return fs.mkdirAllowed(target)
}

// mkdirAllowed creates each missing directory relative to an open, non-symlink
// parent and assigns ownership on the new directory descriptor.
func (fs *Filesystem) mkdirAllowed(path string) error {
	relative, err := fs.canonicalRelativePath(path)
	if err != nil || relative == "." {
		return err
	}
	dir, err := fs.unixFS.Open(".")
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()

	var current string
	for name := range strings.SplitSeq(relative, "/") {
		current = filepath.Join(current, name)
		dirfd := int(dir.Fd())
		next, err := fs.unixFS.OpenFileat(dirfd, name, ufs.O_DIRECTORY|ufs.O_RDONLY, 0)
		created := false
		if errors.Is(err, ufs.ErrNotExist) {
			if err := fs.checkIgnoredEntry(current, true); err != nil {
				return err
			}
			mkdirErr := fs.unixFS.Mkdirat(dirfd, name, 0o755)
			if mkdirErr != nil && !errors.Is(mkdirErr, ufs.ErrExist) {
				return mkdirErr
			}
			created = mkdirErr == nil
			next, err = fs.unixFS.OpenFileat(dirfd, name, ufs.O_DIRECTORY|ufs.O_RDONLY, 0)
		}
		if err != nil {
			return err
		}
		_ = dir.Close()
		dir = next
		if created && !fs.isTest {
			user := config.Get().System.User
			if err := unix.Fchown(int(dir.Fd()), user.Uid, user.Gid); err != nil {
				return err
			}
		}
	}
	return nil
}

// pendingDirs walks up from p and returns every path component that does not
// yet exist, ordered from the deepest to the shallowest. It is used to figure
// out exactly which directories a MkdirAll/Touch call will create so that they
// can be chowned to the server user afterwards. Components that already exist
// are left untouched.
//
// This is intentionally best-effort: the subsequent MkdirAll/Touch call remains
// the authoritative gate for path resolution, so if we encounter anything other
// than a "does not exist" error (e.g. a symlink escaping the root) we simply
// return no candidates and let that call surface the real error.
func (fs *Filesystem) pendingDirs(p string) []string {
	var pending []string
	for {
		p = filepath.Clean(p)
		if p == "." || p == "/" || p == "" {
			break
		}
		if _, err := fs.unixFS.Lstat(p); err == nil {
			// This component (and therefore everything above it) already exists.
			break
		} else if !errors.Is(err, ufs.ErrNotExist) {
			return nil
		}
		pending = append(pending, p)
		p = filepath.Dir(p)
	}
	return pending
}

// mkdirAll creates a directory along with any missing parents and ensures that
// every directory it creates is owned by the server user rather than the user
// Elytra runs as (which would otherwise leave them owned by root:root).
//
// @see https://github.com/pterodactyl/wings/pull/328
func (fs *Filesystem) mkdirAll(p string, mode ufs.FileMode) error {
	pending := fs.pendingDirs(p)
	if err := fs.unixFS.MkdirAll(p, mode); err != nil {
		return err
	}
	for _, dir := range pending {
		if err := fs.chownFile(dir); err != nil {
			return err
		}
	}
	return nil
}

func (fs *Filesystem) Rename(oldpath, newpath string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.walking {
		fs.walkMutation = true
	}
	if !fs.hasDenylist {
		return fs.unixFS.Rename(oldpath, newpath)
	}
	if err := fs.checkRenameTree(oldpath, newpath); err != nil {
		return err
	}
	if err := fs.unixFS.RenameNoFollow(oldpath, newpath); err != nil {
		return err
	}

	// The game server can change the tree without holding fs.mu.
	if err := fs.checkRenameTree(newpath, oldpath); err != nil {
		if rollbackErr := fs.unixFS.RenameNoFollow(newpath, oldpath); rollbackErr != nil {
			return fmt.Errorf("check renamed tree: %w (rollback failed: %w)", err, rollbackErr)
		}
		return err
	}
	return nil
}

func (fs *Filesystem) Symlink(oldpath, newpath string) error {
	return fs.unixFS.Symlink(oldpath, newpath)
}

func (fs *Filesystem) chownFile(name string) error {
	if fs.isTest {
		return nil
	}

	uid := config.Get().System.User.Uid
	gid := config.Get().System.User.Gid
	return fs.unixFS.Lchown(name, uid, gid)
}

// Chown recursively iterates over a file or directory and sets the permissions on all of the
// underlying files. Iterate over all of the files and directories. If it is a file just
// go ahead and perform the chown operation. Otherwise dig deeper into the directory until
// we've run out of directories to dig into.
func (fs *Filesystem) Chown(p string) error {
	if fs.isTest {
		return nil
	}

	uid := config.Get().System.User.Uid
	gid := config.Get().System.User.Gid

	dirfd, name, closeFd, err := fs.unixFS.SafePath(p)
	defer closeFd()
	if err != nil {
		return err
	}

	// Start by just chowning the initial path that we received.
	if err := fs.unixFS.Lchownat(dirfd, name, uid, gid); err != nil {
		return errors.Wrap(err, "server/filesystem: chown: failed to chown path")
	}

	// If this is not a directory we can now return from the function, there is nothing
	// left that we need to do.
	if st, err := fs.unixFS.Lstatat(dirfd, name); err != nil || !st.IsDir() {
		return nil
	}

	// This walker is probably some of the most efficient code in Elytra. It has
	// an internally re-used buffer for listing directory entries and doesn't
	// need to check if every individual path it touches is safe as the code
	// doesn't traverse symlinks, is immune to symlink timing attacks, and
	// gives us a dirfd and file name to make a direct syscall with.
	if err := fs.unixFS.WalkDirat(dirfd, name, func(dirfd int, name, _ string, info ufs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := fs.unixFS.Lchownat(dirfd, name, uid, gid); err != nil {
			return err
		}
		return nil
	}); err != nil {
		return fmt.Errorf("server/filesystem: chown: failed to chown during walk function: %w", err)
	}
	return nil
}

func (fs *Filesystem) Chmod(path string, mode ufs.FileMode) error {
	if !fs.hasDenylist {
		return fs.unixFS.Chmod(path, mode)
	}
	dirfd, name, closeFd, err := fs.unixFS.SafePathNoFollow(path)
	defer closeFd()
	if err != nil {
		return err
	}
	info, err := fs.unixFS.Lstatat(dirfd, name)
	if err != nil {
		return err
	}
	if err := fs.checkIgnoredEntry(path, info.IsDir()); err != nil {
		return err
	}
	return fs.unixFS.Chmodat(dirfd, name, mode)
}

// Begin looping up to 50 times to try and create a unique copy file name. This will take
// an input of "file.txt" and generate "file copy.txt". If that name is already taken, it will
// then try to write "file copy 2.txt" and so on, until reaching 50 loops. At that point we
// won't waste anymore time, just use the current timestamp and make that copy.
//
// Could probably make this more efficient by checking if there are any files matching the copy
// pattern, and trying to find the highest number and then incrementing it by one rather than
// looping endlessly.
func (fs *Filesystem) findCopySuffix(dirfd int, name, extension string) (string, error) {
	var i int
	suffix := " copy"

	for i = 0; i < 51; i++ {
		if i > 0 {
			suffix = " copy " + strconv.Itoa(i)
		}

		n := name + suffix + extension
		// If we stat the file and it does not exist that means we're good to create the copy. If it
		// does exist, we'll just continue to the next loop and try again.
		if _, err := fs.unixFS.Lstatat(dirfd, n); err != nil {
			if !errors.Is(err, ufs.ErrNotExist) {
				return "", err
			}
			break
		}

		if i == 50 {
			suffix = "copy." + time.Now().Format(time.RFC3339)
		}
	}

	return name + suffix + extension, nil
}

// Copy copies a given file to the same location and appends a suffix to the
// file to indicate that it has been copied.
func (fs *Filesystem) Copy(p string) error {
	dirfd, name, closeFd, err := fs.unixFS.SafePath(p)
	defer closeFd()
	if err != nil {
		return err
	}
	source, err := fs.unixFS.OpenFileat(dirfd, name, ufs.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer source.Close()
	info, err := source.Stat()
	if err != nil {
		return err
	}
	if info.IsDir() || !info.Mode().IsRegular() {
		// If this is a directory or not a regular file, just throw a not-exist error
		// since anything calling this function should understand what that means.
		return ufs.ErrNotExist
	}
	currentSize := info.Size()

	// Check that copying this file wouldn't put the server over its limit, and reserve
	// the space so that copies happening at the same time cannot each use it.
	if err := fs.reserveDisk(currentSize); err != nil {
		return err
	}
	// Transfer this reservation to the opened file, releasing it on open errors.
	reserved := currentSize
	defer func() { fs.releaseDisk(reserved, 0) }()

	base := info.Name()
	extension := filepath.Ext(base)
	baseName := strings.TrimSuffix(base, extension)

	// Ensure that ".tar" is also counted as apart of the file extension.
	// There might be a better way to handle this for other double file extensions,
	// but this is a good workaround for now.
	if strings.HasSuffix(baseName, ".tar") {
		extension = ".tar" + extension
		baseName = strings.TrimSuffix(baseName, ".tar")
	}

	// Never write into an existing file, such as a copy made by another request
	// at the same time.
	var (
		newName string
		dst     ufs.File
	)
	for i := 0; ; i++ {
		newName, err = fs.findCopySuffix(dirfd, baseName, extension)
		if err == nil {
			dst, err = fs.unixFS.OpenFileat(dirfd, newName, ufs.O_WRONLY|ufs.O_CREATE|ufs.O_EXCL, info.Mode())
		}
		if err == nil {
			break
		}
		if !errors.Is(err, ufs.ErrExist) || i >= 10 {
			return err
		}
	}
	qf := newQuotaFile(fs, dst)
	qf.reserved = reserved
	reserved = 0
	defer qf.Close()

	_, err = io.Copy(qf, io.LimitReader(source, currentSize))

	if !fs.isTest {
		if err := fs.unixFS.Lchownat(dirfd, newName, config.Get().System.User.Uid, config.Get().System.User.Gid); err != nil {
			return err
		}
	}
	// Return the error from io.Copy.
	return err
}

// TruncateRootDirectory removes _all_ files and directories from a server's
// data directory and resets the used disk space to zero. The directory itself
// is kept, since it is mounted into the server's container.
func (fs *Filesystem) TruncateRootDirectory() error {
	if err := fs.unixFS.RemoveContents("."); err != nil {
		return err
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	// Space reserved by writes that are still in progress remains in use.
	fs.unixFS.SetUsage(fs.reserved)
	if fs.isTest {
		fs.unixFS.SetLimit(0)
	}
	return nil
}

// removeFile serialises failed-output cleanup with quota-counted mutations.
func (fs *Filesystem) removeFile(p string, file ufs.File) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	opened, err := file.Stat()
	if err != nil {
		return err
	}
	current, err := fs.unixFS.Lstat(p)
	if err != nil {
		return err
	}
	a, b := opened.Sys().(*syscall.Stat_t), current.Sys().(*unix.Stat_t)
	if a.Dev != b.Dev || a.Ino != b.Ino {
		return nil
	}
	if fs.walking {
		fs.walkMutation = true
	}
	return fs.unixFS.Remove(p)
}

// Delete removes a file or folder from the system. Prevents the user from
// accidentally (or maliciously) removing their root server data directory.
func (fs *Filesystem) Delete(p string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.walking {
		fs.walkMutation = true
	}
	if fs.hasDenylist {
		return fs.unixFS.RemoveAllChecked(p, fs.checkIgnoredEntry)
	}
	return fs.unixFS.RemoveAll(p)
}

//type fileOpener struct {
//	fs   *Filesystem
//	busy uint
//}
//
//// Attempts to open a given file up to "attempts" number of times, using a backoff. If the file
//// cannot be opened because of a "text file busy" error, we will attempt until the number of attempts
//// has been exhaused, at which point we will abort with an error.
//func (fo *fileOpener) open(path string, flags int, perm ufs.FileMode) (ufs.File, error) {
//	for {
//		f, err := fo.fs.unixFS.OpenFile(path, flags, perm)
//
//		// If there is an error because the text file is busy, go ahead and sleep for a few
//		// hundred milliseconds and then try again up to three times before just returning the
//		// error back to the caller.
//		//
//		// Based on code from: https://github.com/golang/go/issues/22220#issuecomment-336458122
//		if err != nil && fo.busy < 3 && strings.Contains(err.Error(), "text file busy") {
//			time.Sleep(100 * time.Millisecond << fo.busy)
//			fo.busy++
//			continue
//		}
//
//		return f, err
//	}
//}

// ListDirectory lists the contents of a given directory and returns stat
// information about each file and folder within it.
func (fs *Filesystem) ListDirectory(p string) ([]Stat, error) {
	stats, _, err := fs.ListDirectoryPaged(context.Background(), p, 0, math.MaxInt)
	return stats, err
}

func (fs *Filesystem) ListDirectoryPaged(ctx context.Context, p string, offset, limit int) ([]Stat, int, error) {
	if offset < 0 {
		offset = 0
	}

	if limit <= 0 {
		return []Stat{}, 0, nil
	}

	var out []Stat
	var total int
	err := fs.withVisibleDirectoryEntries(p, func(dirfd int, entries []ufs.DirEntry) error {
		total = len(entries)
		if offset >= total {
			out = []Stat{}
			return nil
		}

		slices.SortFunc(entries, func(a, b ufs.DirEntry) int {
			if a.IsDir() != b.IsDir() {
				if a.IsDir() {
					return -1
				}
				return 1
			}
			return strings.Compare(a.Name(), b.Name())
		})

		end := offset + min(limit, total-offset)
		out = make([]Stat, 0, end-offset)
		for _, entry := range entries[offset:end] {
			if err := ctx.Err(); err != nil {
				return err
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			mt := "application/octet-stream"
			if entry.IsDir() {
				mt = "inode/directory"
			} else if info.Size() == 0 {
				// Keep empty files with binary extensions out of text editors.
				if extMime := mime.TypeByExtension(filepath.Ext(entry.Name())); extMime != "" {
					mt = extMime
				}
			} else if file, err := fs.unixFS.OpenFileat(dirfd, entry.Name(), ufs.O_RDONLY, 0); err == nil {
				if detected, err := mimetype.DetectReader(file); err == nil {
					mt = detected.String()
				}
				_ = file.Close()
			}
			out = append(out, Stat{FileInfo: info, Mimetype: mt})
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

func (fs *Filesystem) Chtimes(path string, atime, mtime time.Time) error {
	if fs.isTest {
		return nil
	}
	return fs.unixFS.Chtimes(path, atime, mtime)
}
