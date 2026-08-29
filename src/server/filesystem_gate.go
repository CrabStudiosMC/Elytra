package server

import (
	"context"
	"errors"
	"os"
	"sync"

	"github.com/pyrohost/elytra/src/server/filesystem"
)

var (
	// ErrFilesystemRetired is returned after server deletion has tombstoned the
	// filesystem gate. No queued or new operation may resolve that root again.
	ErrFilesystemRetired = errors.New("server filesystem is retired")
	// ErrFilesystemQuarantined is returned while an interrupted durable restore
	// has not yet proven which root is authoritative. Recovery can still take an
	// exclusive lease, but data-plane users must remain blocked from both roots.
	ErrFilesystemQuarantined = errors.New("server filesystem is quarantined pending recovery")
	errFilesystemMissing     = errors.New("server filesystem is not initialized")
	errSharedLeaseRetire     = errors.New("only an exclusive filesystem lease can retire a filesystem")
	errSharedLeaseState      = errors.New("only an exclusive filesystem lease can change filesystem admission")
	errReleasedLease         = errors.New("filesystem lease is already released")
)

// FilesystemLease pins a server filesystem generation for the lifetime of an
// operation. Restore takes the write side of the same gate before it merges or
// exchanges directories, so an acknowledged operation can never continue on a
// retired root after restore commits.
type FilesystemLease struct {
	server     *Server
	filesystem *filesystem.Filesystem
	generation uint64
	exclusive  bool
	stateMu    sync.Mutex
	released   bool
}

// Filesystem returns the filesystem generation pinned by this lease.
func (l *FilesystemLease) Filesystem() *filesystem.Filesystem {
	if l == nil {
		return nil
	}
	return l.filesystem
}

// Generation identifies the pinned filesystem generation. It is primarily
// useful for diagnostics and tests; callers must still hold the lease while
// using Filesystem.
func (l *FilesystemLease) Generation() uint64 {
	if l == nil {
		return 0
	}
	return l.generation
}

// Release relinquishes the lease. It is safe to call more than once.
func (l *FilesystemLease) Release() {
	if l == nil || l.server == nil {
		return
	}
	l.stateMu.Lock()
	if l.released {
		l.stateMu.Unlock()
		return
	}
	l.released = true
	l.stateMu.Unlock()
	if l.exclusive {
		l.server.filesystemGate.releaseExclusive()
	} else {
		l.server.filesystemGate.releaseShared()
	}
}

// Retire tombstones the filesystem while the caller still owns the exclusive
// gate. Deletion uses this before closing the UnixFS. Once the exclusive lease
// is released, every queued and future acquisition receives
// ErrFilesystemRetired instead of a stale pointer that could recreate data.
func (l *FilesystemLease) Retire() error {
	if l == nil || l.server == nil || !l.exclusive {
		return errSharedLeaseRetire
	}
	l.stateMu.Lock()
	defer l.stateMu.Unlock()
	if l.released {
		return errReleasedLease
	}
	l.server.Lock()
	l.server.filesystemRetired = true
	l.server.Unlock()
	return nil
}

// Quarantine temporarily rejects shared data-plane admission after a durable
// restore reaches an ambiguous checkpoint. Recovery may still acquire the
// exclusive side to classify and reconcile the two roots.
func (l *FilesystemLease) Quarantine() error {
	if l == nil || l.server == nil || !l.exclusive {
		return errSharedLeaseState
	}
	l.stateMu.Lock()
	defer l.stateMu.Unlock()
	if l.released {
		return errReleasedLease
	}
	l.server.Lock()
	defer l.server.Unlock()
	if l.server.filesystemRetired {
		return ErrFilesystemRetired
	}
	l.server.filesystemQuarantined = true
	return nil
}

// Reactivate reopens shared admission after recovery has proven and rebound a
// safe live root. It cannot undo permanent deletion retirement.
func (l *FilesystemLease) Reactivate() error {
	if l == nil || l.server == nil || !l.exclusive {
		return errSharedLeaseState
	}
	l.stateMu.Lock()
	defer l.stateMu.Unlock()
	if l.released {
		return errReleasedLease
	}
	l.server.Lock()
	defer l.server.Unlock()
	if l.server.filesystemRetired {
		return ErrFilesystemRetired
	}
	l.server.filesystemQuarantined = false
	return nil
}

// AcquireFilesystemLease returns a stable filesystem generation and holds a
// shared lease until Release is called. File data-plane operations must keep
// this lease for their entire interaction with the returned filesystem.
func (s *Server) AcquireFilesystemLease() (*FilesystemLease, error) {
	return s.AcquireFilesystemLeaseContext(context.Background())
}

// AcquireFilesystemLeaseContext is the cancellation-aware form used by HTTP
// and SFTP request paths. If cancellation wins while waiting, a cleanup
// goroutine releases the lock as soon as the active restore/deletion drains.
func (s *Server) AcquireFilesystemLeaseContext(ctx context.Context) (*FilesystemLease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.filesystemGate.acquireShared(ctx); err != nil {
		return nil, err
	}
	s.RLock()
	fs := s.fs
	generation := s.filesystemGeneration
	retired := s.filesystemRetired
	quarantined := s.filesystemQuarantined
	s.RUnlock()
	if retired {
		s.filesystemGate.releaseShared()
		return nil, ErrFilesystemRetired
	}
	if quarantined {
		s.filesystemGate.releaseShared()
		return nil, ErrFilesystemQuarantined
	}
	if fs == nil {
		s.filesystemGate.releaseShared()
		return nil, errFilesystemMissing
	}
	return &FilesystemLease{server: s, filesystem: fs, generation: generation}, nil
}

// AcquireExclusiveFilesystemLease drains all shared users and prevents new
// filesystem operations from beginning. It is reserved for restore generation
// replacement and destructive server lifecycle operations such as deletion.
// Normal readers and writers must use AcquireFilesystemLease.
func (s *Server) AcquireExclusiveFilesystemLease() (*FilesystemLease, error) {
	return s.AcquireExclusiveFilesystemLeaseContext(context.Background())
}

// AcquireExclusiveFilesystemLeaseContext is the cancellation-aware exclusive
// form used by restore and destructive lifecycle operations.
func (s *Server) AcquireExclusiveFilesystemLeaseContext(ctx context.Context) (*FilesystemLease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.filesystemGate.acquireExclusive(ctx); err != nil {
		return nil, err
	}
	s.RLock()
	fs := s.fs
	generation := s.filesystemGeneration
	retired := s.filesystemRetired
	s.RUnlock()
	if retired {
		s.filesystemGate.releaseExclusive()
		return nil, ErrFilesystemRetired
	}
	if fs == nil {
		s.filesystemGate.releaseExclusive()
		return nil, errFilesystemMissing
	}
	return &FilesystemLease{
		server:     s,
		filesystem: fs,
		generation: generation,
		exclusive:  true,
	}, nil
}

// replaceFilesystem replaces the current generation. The caller must hold an
// exclusive filesystem lease so no operation can retain the old Filesystem.
func (s *Server) replaceFilesystem(fs *filesystem.Filesystem) {
	s.Lock()
	s.fs = fs
	s.filesystemGeneration++
	s.Unlock()
}

// RetireFilesystemAndRemove permanently closes admission to a server root,
// drains every current user, closes the Unix filesystem, and removes the root.
// It is only for failed creation/transfer teardown where the Server has been
// permanently removed from the manager. Retirement occurs before destruction,
// so a stale request queued before removal can never recreate the directory.
func (s *Server) RetireFilesystemAndRemove(ctx context.Context) error {
	lease, err := s.AcquireExclusiveFilesystemLeaseContext(ctx)
	if err != nil {
		return err
	}
	defer lease.Release()

	if err := lease.Retire(); err != nil {
		return err
	}
	fsys := lease.Filesystem()
	closeErr := fsys.UnixFS().Close()
	removeErr := os.RemoveAll(fsys.Path())
	return errors.Join(closeErr, removeErr)
}

// QuarantineFilesystemForRecovery is the bootstrap admission hook for a
// durable prepared restore checkpoint. It must run before Paper, SFTP, or HTTP
// are started after a daemon restart.
func (s *Server) QuarantineFilesystemForRecovery(ctx context.Context) error {
	lease, err := s.AcquireExclusiveFilesystemLeaseContext(ctx)
	if err != nil {
		return err
	}
	defer lease.Release()
	return lease.Quarantine()
}

// IsFilesystemQuarantined reports whether data-plane admission is closed for
// restore recovery. It is used to prevent bootstrap/start requests from
// reaching Paper while a prepared checkpoint is unresolved.
func (s *Server) IsFilesystemQuarantined() bool {
	s.RLock()
	defer s.RUnlock()
	return s.filesystemQuarantined
}
