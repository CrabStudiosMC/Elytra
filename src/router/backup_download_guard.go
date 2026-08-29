package router

import (
	"context"
	"sync"
)

// defaultConcurrentBackupDownloads limits the number of backup archives Elytra
// reconstructs at once. Each active download can consume substantial S3,
// compression, network, and repository resources, so an unbounded default is
// unsafe on a production node.
const defaultConcurrentBackupDownloads = 2

// backupDownloadGuard is a context-aware counting semaphore. Waiting requests
// do not start goroutines, and a disconnected client can therefore leave the
// queue immediately through its canceled request context.
type backupDownloadGuard struct {
	slots chan struct{}
}

// backupDownloadPermit represents one occupied download slot. Release is
// intentionally idempotent so cleanup remains safe across error paths.
type backupDownloadPermit struct {
	guard *backupDownloadGuard
	once  sync.Once
}

func newBackupDownloadGuard(limit int) *backupDownloadGuard {
	if limit < 1 {
		limit = defaultConcurrentBackupDownloads
	}
	return &backupDownloadGuard{slots: make(chan struct{}, limit)}
}

func (g *backupDownloadGuard) Acquire(ctx context.Context) (*backupDownloadPermit, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	select {
	case g.slots <- struct{}{}:
		// Prefer cancellation when it raced with admission. Returning a permit
		// for an already-disconnected request would briefly consume capacity
		// without doing useful work.
		if err := ctx.Err(); err != nil {
			<-g.slots
			return nil, err
		}
		return &backupDownloadPermit{guard: g}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// TryAcquire admits a download only when capacity is available immediately.
// A request has already acquired its per-server repository lease before this
// is called, so waiting here would unnecessarily block backup operations for
// that server and create cross-server head-of-line blocking.
func (g *backupDownloadGuard) TryAcquire() (*backupDownloadPermit, bool) {
	select {
	case g.slots <- struct{}{}:
		return &backupDownloadPermit{guard: g}, true
	default:
		return nil, false
	}
}

func (p *backupDownloadPermit) Release() {
	if p == nil || p.guard == nil {
		return
	}
	p.once.Do(func() {
		<-p.guard.slots
	})
}
