package server

import (
	"context"
	"sync"
)

// contextRWGate is a small writer-fair read/write gate with genuinely
// cancellation-aware admission. Unlike wrapping sync.RWMutex.Lock in a
// goroutine, a canceled request leaves no goroutine or latent lock acquisition
// behind while a long restore or deletion remains active.
//
// The zero value is ready for use.
type contextRWGate struct {
	mu             sync.Mutex
	changed        chan struct{}
	readers        int
	writer         bool
	waitingWriters int
}

func (g *contextRWGate) acquireShared(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		g.mu.Lock()
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			return err
		}
		// Once an exclusive waiter is admitted, stop admitting new readers.
		// Existing readers drain and the writer is guaranteed to make progress.
		if !g.writer && g.waitingWriters == 0 {
			g.readers++
			g.mu.Unlock()
			return nil
		}
		changed := g.changedLocked()
		g.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

func (g *contextRWGate) releaseShared() {
	g.mu.Lock()
	if g.readers == 0 {
		g.mu.Unlock()
		panic("server: release of unheld shared context gate")
	}
	g.readers--
	if g.readers == 0 {
		g.signalLocked()
	}
	g.mu.Unlock()
}

func (g *contextRWGate) acquireExclusive(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	g.mu.Lock()
	if err := ctx.Err(); err != nil {
		g.mu.Unlock()
		return err
	}
	g.waitingWriters++
	for {
		if err := ctx.Err(); err != nil {
			g.waitingWriters--
			// If the last writer gives up, readers that were held back for writer
			// fairness can immediately resume.
			g.signalLocked()
			g.mu.Unlock()
			return err
		}
		if !g.writer && g.readers == 0 {
			g.waitingWriters--
			g.writer = true
			g.mu.Unlock()
			return nil
		}
		changed := g.changedLocked()
		g.mu.Unlock()

		select {
		case <-ctx.Done():
			g.mu.Lock()
		case <-changed:
			g.mu.Lock()
		}
	}
}

func (g *contextRWGate) releaseExclusive() {
	g.mu.Lock()
	if !g.writer {
		g.mu.Unlock()
		panic("server: release of unheld exclusive context gate")
	}
	g.writer = false
	g.signalLocked()
	g.mu.Unlock()
}

func (g *contextRWGate) changedLocked() <-chan struct{} {
	if g.changed == nil {
		g.changed = make(chan struct{})
	}
	return g.changed
}

func (g *contextRWGate) signalLocked() {
	if g.changed == nil {
		return
	}
	close(g.changed)
	g.changed = make(chan struct{})
}
