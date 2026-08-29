package filesystem

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

type restoreEntryKind uint8

const (
	restoreEntryDirectory restoreEntryKind = iota + 1
	restoreEntryRegular
	restoreEntrySymlink
	restoreEntryHardlink
)

type restoreDirectoryMetadata struct {
	mode    uint32
	modTime time.Time
}

type pendingRestoreHardlink struct {
	name   string
	target string
}

type restoreExtractor struct {
	ctx  context.Context
	root *os.File

	budget  *RestoreBudget
	created map[string]restoreEntryKind
	seen    map[string]struct{}
	dirs    map[string]restoreDirectoryMetadata
	pending []pendingRestoreHardlink
}

// ExtractRestoreTarGz extracts a rustic tar.gz dump into an empty staging
// directory. Every path mutation is performed relative to an O_NOFOLLOW root
// descriptor, and every entry is charged before it is created or written.
func ExtractRestoreTarGz(ctx context.Context, root string, stream io.Reader, budget *RestoreBudget) error {
	if ctx == nil {
		return fmt.Errorf("restore context is required")
	}
	if stream == nil {
		return fmt.Errorf("restore archive stream is required")
	}
	if budget == nil {
		return fmt.Errorf("restore budget is required")
	}

	fd, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open restore root: %w", err)
	}
	rootFile := os.NewFile(uintptr(fd), root)
	defer rootFile.Close()

	entries, err := rootFile.ReadDir(-1)
	if err != nil {
		return fmt.Errorf("read restore root: %w", err)
	}
	if len(entries) != 0 {
		return fmt.Errorf("restore target must be empty")
	}
	if _, err := rootFile.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind restore root: %w", err)
	}

	gz, err := gzip.NewReader(&contextRestoreReader{ctx: ctx, reader: stream})
	if err != nil {
		return fmt.Errorf("open restore gzip stream: %w", err)
	}
	defer gz.Close()

	x := &restoreExtractor{
		ctx:     ctx,
		root:    rootFile,
		budget:  budget,
		created: map[string]restoreEntryKind{".": restoreEntryDirectory},
		seen:    make(map[string]struct{}),
		dirs: map[string]restoreDirectoryMetadata{
			".": {mode: 0o755},
		},
	}
	tr := tar.NewReader(gz)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("read restore tar header: %w", err)
		}
		if err := x.extractHeader(tr, h); err != nil {
			return err
		}
	}
	if err := gz.Close(); err != nil {
		return fmt.Errorf("finish restore gzip stream: %w", err)
	}
	if err := x.resolveHardlinks(); err != nil {
		return err
	}
	if err := x.applyDirectoryMetadata(); err != nil {
		return err
	}
	return ctx.Err()
}

func (x *restoreExtractor) extractHeader(reader io.Reader, h *tar.Header) error {
	name, err := cleanRestoreArchivePath(h.Name)
	if err != nil {
		return fmt.Errorf("unsafe restore archive path %q: %w", h.Name, err)
	}
	if _, exists := x.seen[name]; exists {
		return fmt.Errorf("duplicate restore archive path: %s", name)
	}
	x.seen[name] = struct{}{}

	switch h.Typeflag {
	case tar.TypeDir:
		fd, err := x.ensureDirectory(name)
		if err != nil {
			return fmt.Errorf("create restore directory %s: %w", name, err)
		}
		if err := unix.Close(fd); err != nil {
			return err
		}
		x.dirs[name] = restoreDirectoryMetadata{mode: restoreMode(h.Mode), modTime: h.ModTime}
		return nil
	case tar.TypeReg, tar.TypeRegA:
		if name == "." {
			return fmt.Errorf("restore root cannot be a regular file")
		}
		return x.extractRegular(reader, name, h)
	case tar.TypeSymlink:
		if name == "." {
			return fmt.Errorf("restore root cannot be a symlink")
		}
		return x.extractSymlink(name, h)
	case tar.TypeLink:
		if name == "." {
			return fmt.Errorf("restore root cannot be a hardlink")
		}
		target, err := cleanRestoreArchivePath(h.Linkname)
		if err != nil || target == "." {
			return fmt.Errorf("unsafe restore hardlink target %q", h.Linkname)
		}
		if err := x.budget.AdmitEntry(0); err != nil {
			return err
		}
		x.pending = append(x.pending, pendingRestoreHardlink{name: name, target: target})
		return nil
	default:
		return fmt.Errorf("unsafe special entry in restore archive: %s (type %d)", name, h.Typeflag)
	}
}

func (x *restoreExtractor) extractRegular(reader io.Reader, name string, h *tar.Header) error {
	if h.Size < 0 {
		return fmt.Errorf("restore file %s has a negative size", name)
	}
	if err := x.budget.AdmitEntry(h.Size); err != nil {
		return fmt.Errorf("admit restore file %s: %w", name, err)
	}
	release, err := x.budget.ReserveSpace(h.Size)
	if err != nil {
		return fmt.Errorf("reserve restore file %s: %w", name, err)
	}
	defer release()

	parent, base, err := x.openParent(name)
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	fd, err := unix.Openat(parent, base, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return fmt.Errorf("create restore file %s: %w", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	written, copyErr := io.CopyN(f, &contextRestoreReader{ctx: x.ctx, reader: reader}, h.Size)
	if copyErr == nil && written != h.Size {
		copyErr = io.ErrUnexpectedEOF
	}
	if copyErr == nil {
		copyErr = f.Chmod(os.FileMode(restoreMode(h.Mode)))
	}
	if copyErr == nil {
		copyErr = setFileTimes(fd, h.ModTime)
	}
	closeErr := f.Close()
	if copyErr != nil {
		return fmt.Errorf("write restore file %s: %w", name, copyErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close restore file %s: %w", name, closeErr)
	}
	x.created[name] = restoreEntryRegular
	return nil
}

func (x *restoreExtractor) extractSymlink(name string, h *tar.Header) error {
	if strings.IndexByte(h.Linkname, 0) >= 0 {
		return fmt.Errorf("restore symlink %s contains a NUL target", name)
	}
	if err := x.budget.AdmitEntry(0); err != nil {
		return err
	}
	release, err := x.budget.ReserveSpace(0)
	if err != nil {
		return err
	}
	defer release()
	parent, base, err := x.openParent(name)
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	if err := unix.Symlinkat(h.Linkname, parent, base); err != nil {
		return fmt.Errorf("create restore symlink %s: %w", name, err)
	}
	if !h.ModTime.IsZero() {
		times := []unix.Timespec{unix.NsecToTimespec(h.ModTime.UnixNano()), unix.NsecToTimespec(h.ModTime.UnixNano())}
		if err := unix.UtimesNanoAt(parent, base, times, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return fmt.Errorf("set restore symlink time %s: %w", name, err)
		}
	}
	x.created[name] = restoreEntrySymlink
	return nil
}

func (x *restoreExtractor) resolveHardlinks() error {
	pending := x.pending
	for len(pending) > 0 {
		if err := x.ctx.Err(); err != nil {
			return err
		}
		remaining := pending[:0]
		progress := false
		for _, link := range pending {
			kind, exists := x.created[link.target]
			if !exists {
				remaining = append(remaining, link)
				continue
			}
			if kind != restoreEntryRegular && kind != restoreEntryHardlink {
				return fmt.Errorf("restore hardlink target is not a regular file: %s", link.target)
			}
			if err := x.createHardlink(link); err != nil {
				return err
			}
			progress = true
		}
		if !progress {
			return fmt.Errorf("restore archive has missing or cyclic hardlink targets")
		}
		pending = remaining
	}
	return nil
}

func (x *restoreExtractor) createHardlink(link pendingRestoreHardlink) error {
	var source unix.Stat_t
	if err := unix.Fstatat(int(x.root.Fd()), link.target, &source, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("inspect restore hardlink target %s: %w", link.target, err)
	}
	if source.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("restore hardlink target is not a regular file: %s", link.target)
	}
	release, err := x.budget.ReserveSpace(0)
	if err != nil {
		return err
	}
	defer release()
	parent, base, err := x.openParent(link.name)
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	if err := unix.Linkat(int(x.root.Fd()), link.target, parent, base, 0); err != nil {
		return fmt.Errorf("create restore hardlink %s: %w", link.name, err)
	}
	x.created[link.name] = restoreEntryHardlink
	return nil
}

func (x *restoreExtractor) openParent(name string) (int, string, error) {
	parentName := path.Dir(name)
	parent, err := x.ensureDirectory(parentName)
	if err != nil {
		return -1, "", err
	}
	return parent, path.Base(name), nil
}

func (x *restoreExtractor) ensureDirectory(name string) (int, error) {
	fd, err := unix.Dup(int(x.root.Fd()))
	if err != nil {
		return -1, err
	}
	if name == "." {
		return fd, nil
	}

	current := ""
	for _, component := range strings.Split(name, "/") {
		if current == "" {
			current = component
		} else {
			current += "/" + component
		}
		next, openErr := unix.Openat(fd, component, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if openErr == unix.ENOENT {
			if err := x.budget.AdmitEntry(0); err != nil {
				unix.Close(fd)
				return -1, err
			}
			release, err := x.budget.ReserveSpace(0)
			if err != nil {
				unix.Close(fd)
				return -1, err
			}
			mkdirErr := unix.Mkdirat(fd, component, 0o700)
			release()
			if mkdirErr != nil {
				unix.Close(fd)
				return -1, mkdirErr
			}
			x.created[current] = restoreEntryDirectory
			x.dirs[current] = restoreDirectoryMetadata{mode: 0o755}
			next, openErr = unix.Openat(fd, component, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		}
		if openErr != nil {
			unix.Close(fd)
			return -1, openErr
		}
		if err := unix.Close(fd); err != nil {
			unix.Close(next)
			return -1, err
		}
		fd = next
	}
	return fd, nil
}

func (x *restoreExtractor) applyDirectoryMetadata() error {
	names := make([]string, 0, len(x.dirs))
	for name := range x.dirs {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		return strings.Count(names[i], "/") > strings.Count(names[j], "/")
	})
	for _, name := range names {
		fd, err := x.ensureDirectory(name)
		if err != nil {
			return err
		}
		metadata := x.dirs[name]
		if err := unix.Fchmod(fd, metadata.mode); err != nil {
			unix.Close(fd)
			return fmt.Errorf("set restore directory mode %s: %w", name, err)
		}
		if err := setFileTimes(fd, metadata.modTime); err != nil {
			unix.Close(fd)
			return fmt.Errorf("set restore directory time %s: %w", name, err)
		}
		if err := unix.Close(fd); err != nil {
			return err
		}
	}
	return nil
}

func cleanRestoreArchivePath(name string) (string, error) {
	if name == "" || strings.IndexByte(name, 0) >= 0 || strings.Contains(name, "\\") {
		return "", fmt.Errorf("path is empty or contains invalid characters")
	}
	if path.IsAbs(name) {
		return "", fmt.Errorf("absolute paths are forbidden")
	}
	for _, component := range strings.Split(name, "/") {
		if component == ".." {
			return "", fmt.Errorf("parent traversal is forbidden")
		}
	}
	cleaned := path.Clean(name)
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("parent traversal is forbidden")
	}
	return cleaned, nil
}

func restoreMode(mode int64) uint32 {
	return uint32(mode) & 0o7777
}

func setFileTimes(fd int, modTime time.Time) error {
	if modTime.IsZero() {
		return nil
	}
	timeval := unix.NsecToTimeval(modTime.UnixNano())
	return unix.Futimes(fd, []unix.Timeval{timeval, timeval})
}

type contextRestoreReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *contextRestoreReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}
