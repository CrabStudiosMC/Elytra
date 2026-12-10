package sftp

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/models"
	"github.com/pyrohost/elytra/src/internal/ufs"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

const (
	PermissionFileRead        = "file.read"
	PermissionFileReadContent = "file.read-content"
	PermissionFileCreate      = "file.create"
	PermissionFileUpdate      = "file.update"
	PermissionFileDelete      = "file.delete"
	sftpAttributeExtended     = 1 << 31
	// maxOpenFiles bounds the file descriptors held by one SFTP session.
	maxOpenFiles = 64
)

type Handler struct {
	mu                sync.Mutex
	server            *server.Server
	acquireFilesystem func(context.Context) (filesystemAccess, error)
	events            *eventHandler
	logEvent          func(models.Event, FileAction)
	permissions       []string
	logger            *log.Entry
	ro                bool
	open              atomic.Int32
}

type filesystemAccess interface {
	Filesystem() *filesystem.Filesystem
	Release()
}

// leasedFileHandle pins the filesystem generation for the complete lifetime
// of an SFTP handle. pkg/sftp calls Close on returned ReaderAt/WriterAt values,
// which drains the handle before restore can exchange the server root.
type leasedFileHandle struct {
	ufs.File
	access   filesystemAccess
	slot     *openFile
	server   *server.Server
	once     sync.Once
	closeErr error
}

func (h *leasedFileHandle) Close() error {
	h.once.Do(func() {
		h.closeErr = h.File.Close()
		h.access.Release()
		h.slot.close()
	})
	return h.closeErr
}

func (h *leasedFileHandle) WriteAt(p []byte, off int64) (int, error) {
	if h.server != nil && h.server.IsInProtectedState() {
		return 0, sftp.ErrSSHFxPermissionDenied
	}
	n, err := h.File.WriteAt(p, off)
	if filesystem.IsErrorCode(err, filesystem.ErrCodeDiskSpace) {
		return n, ErrSSHQuotaExceeded
	}
	return n, err
}

// openFile reserves a handle before opening a file or waiting for its lease.
func (h *Handler) openFile() *openFile {
	if h.open.Add(1) > maxOpenFiles {
		h.open.Add(-1)
		return nil
	}
	return &openFile{release: func() { h.open.Add(-1) }}
}

type openFile struct {
	once    sync.Once
	release func()
}

func (f *openFile) close() {
	if f != nil {
		f.once.Do(f.release)
	}
}

// NewHandler returns a new connection handler for the SFTP server. This allows a given user
// to access the underlying filesystem.
func NewHandler(sc *ssh.ServerConn, srv *server.Server) (*Handler, error) {
	uuid, ok := sc.Permissions.Extensions["user"]
	if !ok {
		return nil, errors.New("sftp: mismatched Elytra and Panel versions — Panel 1.10 is required for this version of Elytra.")
	}

	events := eventHandler{
		ip:     sc.RemoteAddr().String(),
		user:   uuid,
		server: srv.ID(),
	}

	return &Handler{
		permissions: strings.Split(sc.Permissions.Extensions["permissions"], ","),
		server:      srv,
		acquireFilesystem: func(ctx context.Context) (filesystemAccess, error) {
			return srv.AcquireFilesystemLeaseContext(ctx)
		},
		events:   &events,
		logEvent: events.MustLog,
		ro:       config.Get().System.Sftp.ReadOnly,
		logger:   log.WithFields(log.Fields{"subsystem": "sftp", "user": uuid, "ip": sc.RemoteAddr()}),
	}, nil
}

func (h *Handler) filesystem(ctx context.Context) (filesystemAccess, error) {
	return h.acquireFilesystem(ctx)
}

// Handlers returns the sftp.Handlers for this struct.
func (h *Handler) Handlers() sftp.Handlers {
	return sftp.Handlers{
		FileGet:  h,
		FilePut:  h,
		FileCmd:  h,
		FileList: h,
	}
}

// Fileread creates a reader for a file on the system and returns the reader back.
func (h *Handler) Fileread(request *sftp.Request) (io.ReaderAt, error) {
	// Check first if the user can actually open and view a file. This permission is named
	// really poorly, but it is checking if they can read. There is an addition permission,
	// "save-files" which determines if they can write that file.
	if !h.can(PermissionFileReadContent) {
		return nil, sftp.ErrSSHFxPermissionDenied
	}
	slot := h.openFile()
	if slot == nil {
		return nil, sftp.ErrSSHFxFailure
	}
	opened := false
	defer func() {
		if !opened {
			slot.close()
		}
	}()
	access, acquireErr := h.filesystem(request.Context())
	if acquireErr != nil {
		return nil, sftp.ErrSSHFxFailure
	}
	if access == nil || access.Filesystem() == nil {
		if access != nil {
			access.Release()
		}
		return nil, sftp.ErrSSHFxFailure
	}
	if request.Context().Err() != nil {
		access.Release()
		return nil, sftp.ErrSSHFxFailure
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	f, _, err := access.Filesystem().File(request.Filepath)
	if err != nil {
		access.Release()
		if filesystem.IsErrorCode(err, filesystem.ErrCodeDenylistFile) {
			return nil, sftp.ErrSSHFxPermissionDenied
		}
		if !errors.Is(err, os.ErrNotExist) {
			h.logger.WithField("error", err).Error("error processing readfile request")
			return nil, sftp.ErrSSHFxFailure
		}
		return nil, sftp.ErrSSHFxNoSuchFile
	}
	opened = true
	return &leasedFileHandle{File: f, access: access, slot: slot}, nil
}

// Filewrite handles the write actions for a file on the system.
func (h *Handler) Filewrite(request *sftp.Request) (io.WriterAt, error) {
	if h.ro {
		return nil, sftp.ErrSSHFxOpUnsupported
	}
	slot := h.openFile()
	if slot == nil {
		return nil, sftp.ErrSSHFxFailure
	}
	opened := false
	defer func() {
		if !opened {
			slot.close()
		}
	}()
	l := h.logger.WithField("source", request.Filepath)
	access, acquireErr := h.filesystem(request.Context())
	if acquireErr != nil {
		return nil, sftp.ErrSSHFxFailure
	}
	if access == nil || access.Filesystem() == nil {
		if access != nil {
			access.Release()
		}
		return nil, sftp.ErrSSHFxFailure
	}
	if request.Context().Err() != nil {
		access.Release()
		return nil, sftp.ErrSSHFxFailure
	}
	fsys := access.Filesystem()
	if err := fsys.IsIgnored(request.Filepath); err != nil {
		access.Release()
		return nil, sftp.ErrSSHFxPermissionDenied
	}
	// If the user doesn't have enough space left on the server it should respond with an
	// error since we won't be letting them write this file to the disk.
	if !fsys.HasSpaceAvailable(false) {
		access.Release()
		return nil, ErrSSHQuotaExceeded
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	// The specific permission required to perform this action. If the file exists on the
	// system already it only needs to be an update, otherwise we'll check for a create.
	permission := PermissionFileUpdate
	_, sterr := fsys.Stat(request.Filepath)
	if sterr != nil {
		if !errors.Is(sterr, os.ErrNotExist) {
			access.Release()
			l.WithField("error", sterr).Error("error while getting file reader")
			return nil, sftp.ErrSSHFxFailure
		}
		permission = PermissionFileCreate
	}
	// Confirm the user has permission to perform this action BEFORE calling Touch, otherwise
	// you'll potentially create a file on the system and then fail out because of user
	// permission checking after the fact.
	if !h.can(permission) {
		access.Release()
		return nil, sftp.ErrSSHFxPermissionDenied
	}
	f, err := fsys.TouchAllowed(request.Filepath, os.O_RDWR|os.O_TRUNC)
	if err != nil {
		access.Release()
		if filesystem.IsErrorCode(err, filesystem.ErrCodeDenylistFile) {
			return nil, sftp.ErrSSHFxPermissionDenied
		}
		l.WithField("flags", request.Flags).WithField("error", err).Error("failed to open existing file on system")
		return nil, sftp.ErrSSHFxFailure
	}
	// Chown may or may not have been called in the touch function, so always do
	// it at this point to avoid the file being improperly owned.
	_ = fsys.Chown(request.Filepath)
	event := server.ActivitySftpWrite
	if permission == PermissionFileCreate {
		event = server.ActivitySftpCreate
	}
	h.logEvent(event, FileAction{Entity: request.Filepath})
	opened = true
	return &leasedFileHandle{File: f, access: access, slot: slot, server: h.server}, nil
}

func setstatMode(request *sftp.Request) (os.FileMode, error) {
	// Reject extended attributes before pkg/sftp allocates the untrusted count.
	if request.Flags&sftpAttributeExtended != 0 {
		return 0, sftp.ErrSSHFxBadMessage
	}
	attrs := request.Attributes()
	if attrs == nil {
		return 0, sftp.ErrSSHFxBadMessage
	}
	mode := attrs.FileMode().Perm()
	if mode == 0o000 {
		mode = 0o644
	}
	if attrs.FileMode().IsDir() {
		mode = 0o755
	}
	return mode, nil
}

// Filecmd hander for basic SFTP system calls related to files, but not anything to do with reading
// or writing to those files.
func (h *Handler) Filecmd(request *sftp.Request) error {
	if h.ro {
		return sftp.ErrSSHFxOpUnsupported
	}
	l := h.logger.WithField("source", request.Filepath)
	if request.Target != "" {
		l = l.WithField("target", request.Target)
	}
	access, acquireErr := h.filesystem(request.Context())
	if acquireErr != nil {
		return sftp.ErrSSHFxFailure
	}
	if access == nil || access.Filesystem() == nil {
		if access != nil {
			access.Release()
		}
		return sftp.ErrSSHFxFailure
	}
	defer access.Release()
	if request.Context().Err() != nil {
		return sftp.ErrSSHFxFailure
	}
	fsys := access.Filesystem()

	switch request.Method {
	// Allows a user to make changes to the permissions of a given file or directory
	// on their server using their SFTP client.
	case "Setstat":
		if !h.can(PermissionFileUpdate) {
			return sftp.ErrSSHFxPermissionDenied
		}
		mode, err := setstatMode(request)
		if err != nil {
			return err
		}
		if err := fsys.Chmod(request.Filepath, mode); err != nil {
			if filesystem.IsErrorCode(err, filesystem.ErrCodeDenylistFile) {
				return sftp.ErrSSHFxPermissionDenied
			}
			if errors.Is(err, os.ErrNotExist) {
				return sftp.ErrSSHFxNoSuchFile
			}
			l.WithField("error", err).Error("failed to perform setstat on item")
			return sftp.ErrSSHFxFailure
		}
		break
	// Support renaming a file (aka Move).
	case "Rename":
		if !h.can(PermissionFileUpdate) {
			return sftp.ErrSSHFxPermissionDenied
		}
		if err := fsys.Rename(request.Filepath, request.Target); err != nil {
			if filesystem.IsErrorCode(err, filesystem.ErrCodeDenylistFile) {
				return sftp.ErrSSHFxPermissionDenied
			}
			if errors.Is(err, os.ErrNotExist) {
				return sftp.ErrSSHFxNoSuchFile
			}
			l.WithField("error", err).Error("failed to rename file")
			return sftp.ErrSSHFxFailure
		}
		h.logEvent(server.ActivitySftpRename, FileAction{Entity: request.Filepath, Target: request.Target})
		break
	// Handle deletion of a directory. This will properly delete all of the files and
	// folders within that directory if it is not already empty (unlike a lot of SFTP
	// clients that must delete each file individually).
	case "Rmdir":
		if !h.can(PermissionFileDelete) {
			return sftp.ErrSSHFxPermissionDenied
		}
		p := filepath.Clean(request.Filepath)
		if err := fsys.Delete(p); err != nil {
			if filesystem.IsErrorCode(err, filesystem.ErrCodeDenylistFile) {
				return sftp.ErrSSHFxPermissionDenied
			}
			l.WithField("error", err).Error("failed to remove directory")
			return sftp.ErrSSHFxFailure
		}
		h.logEvent(server.ActivitySftpDelete, FileAction{Entity: request.Filepath})
		return sftp.ErrSSHFxOk
	// Handle requests to create a new Directory.
	case "Mkdir":
		if !h.can(PermissionFileCreate) {
			return sftp.ErrSSHFxPermissionDenied
		}
		name := strings.Split(filepath.Clean(request.Filepath), "/")
		p := strings.Join(name[0:len(name)-1], "/")
		if err := fsys.CreateDirectory(name[len(name)-1], p); err != nil {
			if filesystem.IsErrorCode(err, filesystem.ErrCodeDenylistFile) {
				return sftp.ErrSSHFxPermissionDenied
			}
			l.WithField("error", err).Error("failed to create directory")
			return sftp.ErrSSHFxFailure
		}
		h.logEvent(server.ActivitySftpCreateDirectory, FileAction{Entity: request.Filepath})
		// CreateDirectory assigns ownership while creating each directory.
		// Do not reopen the path to chown it after the checked creation.
		return sftp.ErrSSHFxOk
	// Support creating symlinks between files. The source and target must resolve within
	// the server home directory.
	case "Symlink":
		if !h.can(PermissionFileCreate) {
			return sftp.ErrSSHFxPermissionDenied
		}
		if err := fsys.IsIgnored(request.Filepath, request.Target); err != nil {
			return sftp.ErrSSHFxPermissionDenied
		}
		if err := fsys.Symlink(request.Filepath, request.Target); err != nil {
			l.WithField("target", request.Target).WithField("error", err).Error("failed to create symlink")
			return sftp.ErrSSHFxFailure
		}
		break
	// Called when deleting a file.
	case "Remove":
		if !h.can(PermissionFileDelete) {
			return sftp.ErrSSHFxPermissionDenied
		}
		if err := fsys.Delete(request.Filepath); err != nil {
			if filesystem.IsErrorCode(err, filesystem.ErrCodeDenylistFile) {
				return sftp.ErrSSHFxPermissionDenied
			}
			if errors.Is(err, os.ErrNotExist) {
				return sftp.ErrSSHFxNoSuchFile
			}
			l.WithField("error", err).Error("failed to remove a file")
			return sftp.ErrSSHFxFailure
		}
		h.logEvent(server.ActivitySftpDelete, FileAction{Entity: request.Filepath})
		return sftp.ErrSSHFxOk
	default:
		return sftp.ErrSSHFxOpUnsupported
	}

	target := request.Filepath
	if request.Target != "" {
		target = request.Target
	}
	// Not failing here is intentional. We still made the file, it is just owned incorrectly
	// and will likely cause some issues. There is no logical check for if the file was removed
	// because both of those cases (Rmdir, Remove) have an explicit return rather than break.
	if err := fsys.Chown(target); err != nil {
		l.WithField("error", err).Warn("error chowning file")
	}

	return sftp.ErrSSHFxOk
}

// Filelist is the handler for SFTP filesystem list calls. This will handle calls to list the contents of
// a directory as well as perform file/folder stat calls.
func (h *Handler) Filelist(request *sftp.Request) (sftp.ListerAt, error) {
	if !h.can(PermissionFileRead) {
		return nil, sftp.ErrSSHFxPermissionDenied
	}
	access, acquireErr := h.filesystem(request.Context())
	if acquireErr != nil {
		return nil, sftp.ErrSSHFxFailure
	}
	if access == nil || access.Filesystem() == nil {
		if access != nil {
			access.Release()
		}
		return nil, sftp.ErrSSHFxFailure
	}
	defer access.Release()
	if request.Context().Err() != nil {
		return nil, sftp.ErrSSHFxFailure
	}
	fsys := access.Filesystem()

	switch request.Method {
	case "List":
		entries, err := fsys.ReadDirStat(request.Filepath)
		if err != nil {
			if filesystem.IsErrorCode(err, filesystem.ErrCodeDenylistFile) {
				return nil, sftp.ErrSSHFxPermissionDenied
			}
			h.logger.WithField("source", request.Filepath).WithField("error", err).Error("error while listing directory")
			return nil, sftp.ErrSSHFxFailure
		}
		return ListerAt(entries), nil
	case "Stat":
		file, st, err := fsys.File(request.Filepath)
		if err != nil {
			if filesystem.IsErrorCode(err, filesystem.ErrCodeDenylistFile) {
				return nil, sftp.ErrSSHFxPermissionDenied
			}
			if errors.Is(err, os.ErrNotExist) {
				return nil, sftp.ErrSSHFxNoSuchFile
			}
			h.logger.WithField("source", request.Filepath).WithField("error", err).Error("error performing stat on file")
			return nil, sftp.ErrSSHFxFailure
		}
		_ = file.Close()
		return ListerAt([]os.FileInfo{st.FileInfo}), nil
	default:
		return nil, sftp.ErrSSHFxOpUnsupported
	}
}

// Determines if a user has permission to perform a specific action on the SFTP server. These
// permissions are defined and returned by the Panel API.
func (h *Handler) can(permission string) bool {
	if h.server.IsInProtectedState() {
		return false
	}
	for _, p := range h.permissions {
		// If we match the permission specifically, or the user has been granted the "*"
		// permission because they're an admin, let them through.
		if p == permission || p == "*" {
			return true
		}
	}
	return false
}

func (h *Handler) User() string {
	return h.events.user
}
