package filesystem

import (
	"fmt"
	"math"
	"path/filepath"
	"sync"

	"golang.org/x/sys/unix"
)

const (
	// MaxRestoreEntries is an unconditional inode-bomb backstop. It also applies
	// to servers whose configured disk quota is unlimited.
	MaxRestoreEntries int64 = 1_000_000
	// MaxRestoreBytes is an unconditional logical-size backstop for restores.
	// A larger per-server quota does not disable this operator safety limit.
	MaxRestoreBytes int64 = 256 * 1024 * 1024 * 1024

	restoreEntrySpaceAllowance int64 = 4096
)

// RestoreBudget accounts for every entry and logical byte admitted into one
// staged restore. The same instance must be used for snapshot extraction and
// for the optional live-tree overlay so neither phase can bypass the quota.
type RestoreBudget struct {
	target     string
	maxBytes   int64
	maxEntries int64

	mu          sync.Mutex
	usedBytes   int64
	usedEntries int64
}

// NewRestoreBudget creates a bounded restore budget rooted on the same
// filesystem as target. quota is the server's byte quota; values <= 0 mean the
// server is otherwise unlimited, but the unconditional restore cap still
// applies.
func NewRestoreBudget(target string, quota int64) (*RestoreBudget, error) {
	target = filepath.Clean(target)
	st, err := statRestoreFilesystem(target)
	if err != nil {
		return nil, fmt.Errorf("inspect restore filesystem: %w", err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		return nil, fmt.Errorf("restore budget target is not a real directory: %s", target)
	}

	maxBytes := MaxRestoreBytes
	if quota > 0 && quota < maxBytes {
		maxBytes = quota
	}
	return &RestoreBudget{target: target, maxBytes: maxBytes, maxEntries: MaxRestoreEntries}, nil
}

// BeginEntry admits one new filesystem entry before it is created. size is the
// regular-file payload that will be written; directories, links, and symlinks
// pass zero. The returned release function must be held until creation/writing
// has completed so concurrent restores cannot promise the same free blocks.
func (b *RestoreBudget) BeginEntry(size int64) (func(), error) {
	if err := b.AdmitEntry(size); err != nil {
		return nil, err
	}
	release, err := b.ReserveSpace(size)
	if err != nil {
		b.rollbackEntry(size)
		return nil, err
	}
	return release, nil
}

// AdmitEntry charges the logical quota and inode cap without creating
// anything. Callers which must defer creation (notably forward hardlinks) use
// this together with ReserveSpace immediately before the filesystem mutation.
func (b *RestoreBudget) AdmitEntry(size int64) error {
	if b == nil {
		return fmt.Errorf("restore budget is required")
	}
	if size < 0 {
		return fmt.Errorf("restore entry has a negative size")
	}

	b.mu.Lock()
	if b.usedEntries >= b.maxEntries {
		b.mu.Unlock()
		return fmt.Errorf("restore exceeds the maximum allowed entry count of %d", b.maxEntries)
	}
	if size > b.maxBytes-b.usedBytes {
		b.mu.Unlock()
		return fmt.Errorf("restore exceeds the maximum allowed logical size of %d bytes", b.maxBytes)
	}
	b.usedEntries++
	b.usedBytes += size
	b.mu.Unlock()
	return nil
}

// ReserveSpace reserves the host blocks needed for one already-admitted entry.
// The returned release function must be held across its create/write syscall.
func (b *RestoreBudget) ReserveSpace(size int64) (func(), error) {
	if b == nil {
		return nil, fmt.Errorf("restore budget is required")
	}
	if size < 0 {
		return nil, fmt.Errorf("restore entry has a negative size")
	}
	space := size
	if space > math.MaxInt64-restoreEntrySpaceAllowance {
		return nil, fmt.Errorf("restore entry size overflows host-space accounting")
	}
	space += restoreEntrySpaceAllowance
	reservation, err := reserveRestoreSpace(b.target, space)
	if err != nil {
		return nil, err
	}
	return reservation.release, nil
}

// ReserveRestoreSpace reserves the complete host-space and inode requirement
// for an operation which must materialize a tree before it can validate each
// entry individually. The returned release function must remain held until the
// materialized tree has been removed.
func ReserveRestoreSpace(target string, bytes int64, entries uint64) (func(), error) {
	if entries == 0 {
		entries = 1
	}
	reservation, err := reserveRestoreSpaceWithInodes(target, bytes, entries)
	if err != nil {
		return nil, err
	}
	return reservation.release, nil
}

func (b *RestoreBudget) rollbackEntry(size int64) {
	b.mu.Lock()
	b.usedEntries--
	b.usedBytes -= size
	b.mu.Unlock()
}

// Used returns the logical bytes and entries admitted so far.
func (b *RestoreBudget) Used() (bytes, entries int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.usedBytes, b.usedEntries
}

type restoreSpaceReservation struct {
	device uint64
	bytes  int64
	inodes uint64
	once   sync.Once
}

func (r *restoreSpaceReservation) release() {
	r.once.Do(func() {
		restoreSpaceLedger.Lock()
		pending := restoreSpaceLedger.pending[r.device]
		pending.bytes -= r.bytes
		pending.inodes -= r.inodes
		if pending.bytes == 0 && pending.inodes == 0 {
			delete(restoreSpaceLedger.pending, r.device)
		} else {
			restoreSpaceLedger.pending[r.device] = pending
		}
		restoreSpaceLedger.Unlock()
	})
}

type pendingRestoreSpace struct {
	bytes  int64
	inodes uint64
}

var restoreSpaceLedger = struct {
	sync.Mutex
	pending map[uint64]pendingRestoreSpace
}{pending: make(map[uint64]pendingRestoreSpace)}

var restoreStatfs = unix.Statfs

// reserveRestoreSpace serializes the statfs decision with a process-global
// ledger. Reservations cover the interval between admission and the completed
// write, preventing concurrent restores from both observing and consuming the
// same free blocks.
func reserveRestoreSpace(target string, amount int64) (*restoreSpaceReservation, error) {
	return reserveRestoreSpaceWithInodes(target, amount, 1)
}

func reserveRestoreSpaceWithInodes(target string, amount int64, inodes uint64) (*restoreSpaceReservation, error) {
	if amount <= 0 {
		return nil, fmt.Errorf("restore-space reservation must be positive")
	}
	if inodes == 0 {
		return nil, fmt.Errorf("restore-inode reservation must be positive")
	}

	restoreSpaceLedger.Lock()
	defer restoreSpaceLedger.Unlock()

	st, err := statRestoreFilesystem(target)
	if err != nil {
		return nil, fmt.Errorf("inspect restore filesystem: %w", err)
	}
	var fsst unix.Statfs_t
	if err := restoreStatfs(target, &fsst); err != nil {
		return nil, fmt.Errorf("inspect restore free space: %w", err)
	}

	available := saturatingBlockBytes(uint64(fsst.Bavail), uint64(fsst.Bsize))
	total := saturatingBlockBytes(uint64(fsst.Blocks), uint64(fsst.Bsize))
	safety := total / 20 // retain five percent for daemon/host metadata and logs
	const maxSafety = int64(1024 * 1024 * 1024)
	if safety > maxSafety {
		safety = maxSafety
	}
	if available <= safety {
		return nil, fmt.Errorf("insufficient host space for restore: safety reserve is %d bytes", safety)
	}
	usable := available - safety
	pending := restoreSpaceLedger.pending[uint64(st.Dev)]
	if pending.bytes > usable || amount > usable-pending.bytes {
		return nil, fmt.Errorf("insufficient host space for restore: need %d bytes with %d bytes already reserved", amount, pending.bytes)
	}

	// Some filesystems report Files=0/Ffree=0 when inode availability is not a
	// meaningful concept. Otherwise reserve one inode per admitted entry and
	// retain a five-percent (capped) margin for host and daemon operations.
	if fsst.Files != 0 {
		freeInodes := uint64(fsst.Ffree)
		inodeSafety := uint64(fsst.Files) / 20
		const maxInodeSafety uint64 = 100_000
		if inodeSafety > maxInodeSafety {
			inodeSafety = maxInodeSafety
		}
		if freeInodes <= inodeSafety {
			return nil, fmt.Errorf("insufficient host inodes for restore: safety reserve is %d inodes", inodeSafety)
		}
		usableInodes := freeInodes - inodeSafety
		if pending.inodes > usableInodes || inodes > usableInodes-pending.inodes {
			return nil, fmt.Errorf("insufficient host inodes for restore: need %d inodes with %d already reserved", inodes, pending.inodes)
		}
	}

	pending.bytes += amount
	pending.inodes += inodes
	restoreSpaceLedger.pending[uint64(st.Dev)] = pending
	return &restoreSpaceReservation{device: uint64(st.Dev), bytes: amount, inodes: inodes}, nil
}

func statRestoreFilesystem(path string) (*unix.Stat_t, error) {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return nil, err
	}
	return &st, nil
}

func saturatingBlockBytes(blocks, blockSize uint64) int64 {
	if blockSize != 0 && blocks > uint64(math.MaxInt64)/blockSize {
		return math.MaxInt64
	}
	return int64(blocks * blockSize)
}
