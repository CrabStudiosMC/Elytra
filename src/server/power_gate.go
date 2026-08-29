package server

import (
	"context"
	"errors"
	"sync"
)

var (
	// ErrPowerActionsRetired is returned once deletion has committed and
	// tombstoned a server's power-action gate. Requests admitted before the
	// manager entry was removed are rejected when they resume.
	ErrPowerActionsRetired = errors.New("server power actions are retired")
	errSharedPowerRetire   = errors.New("only an exclusive power-action lease can retire power actions")
	errReleasedPowerLease  = errors.New("power-action lease is already released")
)

// PowerActionLease keeps destructive lifecycle changes from racing a power
// operation. An exclusive lease also owns powerLock, draining direct users such
// as restore in addition to HandlePowerAction calls protected by the shared
// side of powerActionGate.
type PowerActionLease struct {
	server    *Server
	exclusive bool
	stateMu   sync.Mutex
	released  bool
}

// Release relinquishes the lease. It is safe to call more than once.
func (l *PowerActionLease) Release() {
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
		// CleanupForDestroy closes and drains powerLock after retirement. Release
		// is still safe in that case and becomes a no-op for the marker channel.
		l.server.powerLock.Release()
		l.server.powerActionGate.releaseExclusive()
	} else {
		l.server.powerActionGate.releaseShared()
	}
}

// Retire tombstones power operations while an exclusive lease is held. All
// queued and future HandlePowerAction calls will fail rather than touching an
// environment that deletion has destroyed.
func (l *PowerActionLease) Retire() error {
	if l == nil || l.server == nil || !l.exclusive {
		return errSharedPowerRetire
	}
	l.stateMu.Lock()
	defer l.stateMu.Unlock()
	if l.released {
		return errReleasedPowerLease
	}
	l.server.powerActionRetired = true
	return nil
}

// acquirePowerActionLease admits one power action. The lease is intentionally
// held for the whole action, including terminate actions which bypass
// powerLock, so deletion can drain every environment mutation.
func (s *Server) acquirePowerActionLease() (*PowerActionLease, error) {
	if err := s.powerActionGate.acquireShared(context.Background()); err != nil {
		return nil, err
	}
	if s.powerActionRetired {
		s.powerActionGate.releaseShared()
		return nil, ErrPowerActionsRetired
	}
	return &PowerActionLease{server: s}, nil
}

// AcquireExclusivePowerActionLeaseContext drains all HandlePowerAction calls,
// then acquires the underlying power lock to drain direct users such as a
// restore. Deletion holds this lease through its durable commit handoff.
func (s *Server) AcquireExclusivePowerActionLeaseContext(ctx context.Context) (*PowerActionLease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.powerActionGate.acquireExclusive(ctx); err != nil {
		return nil, err
	}
	if s.powerActionRetired {
		s.powerActionGate.releaseExclusive()
		return nil, ErrPowerActionsRetired
	}
	if err := s.powerLock.TryAcquire(ctx); err != nil {
		s.powerActionGate.releaseExclusive()
		return nil, err
	}
	return &PowerActionLease{server: s, exclusive: true}, nil
}
