package server

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/environment"
)

type blockingPowerEnvironment struct {
	environment.ProcessEnvironment
	terminateStarted chan struct{}
	allowTerminate   chan struct{}
	stateCalls       atomic.Int32
	startCalls       atomic.Int32
}

func (e *blockingPowerEnvironment) State() string {
	e.stateCalls.Add(1)
	return environment.ProcessOfflineState
}

func (e *blockingPowerEnvironment) Start(context.Context) error {
	e.startCalls.Add(1)
	return nil
}

func (e *blockingPowerEnvironment) Terminate(context.Context, string) error {
	close(e.terminateStarted)
	<-e.allowTerminate
	return nil
}

func TestDeletionPowerGateDrainsActiveActionAndRejectsQueuedStart(t *testing.T) {
	s, err := New(nil)
	require.NoError(t, err)
	env := &blockingPowerEnvironment{
		terminateStarted: make(chan struct{}),
		allowTerminate:   make(chan struct{}),
	}
	s.Environment = env

	activeDone := make(chan error, 1)
	go func() {
		activeDone <- s.HandlePowerAction(PowerActionTerminate)
	}()
	<-env.terminateStarted

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	exclusiveDone := make(chan struct {
		lease *PowerActionLease
		err   error
	}, 1)
	go func() {
		lease, err := s.AcquireExclusivePowerActionLeaseContext(ctx)
		exclusiveDone <- struct {
			lease *PowerActionLease
			err   error
		}{lease: lease, err: err}
	}()

	select {
	case result := <-exclusiveDone:
		if result.lease != nil {
			result.lease.Release()
		}
		t.Fatalf("deletion acquired its power lease before the active action drained: %v", result.err)
	case <-time.After(100 * time.Millisecond):
	}

	close(env.allowTerminate)
	require.NoError(t, <-activeDone)
	result := <-exclusiveDone
	require.NoError(t, result.err)
	require.NotNil(t, result.lease)

	// This request was admitted by the router before the manager entry is
	// removed, but must not reach Paper while deletion owns the lifecycle gate.
	queuedStart := make(chan error, 1)
	go func() {
		queuedStart <- s.HandlePowerAction(PowerActionStart)
	}()
	select {
	case err := <-queuedStart:
		t.Fatalf("queued start completed before deletion committed: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	require.NoError(t, result.lease.Retire())
	// Committed deletion destroys powerLock. The queued request must resolve the
	// retirement tombstone before it can touch that closed lock or Paper.
	s.CleanupForDestroy()
	result.lease.Release()

	require.ErrorIs(t, <-queuedStart, ErrPowerActionsRetired)
	require.Zero(t, env.stateCalls.Load())
	require.Zero(t, env.startCalls.Load())
}

func TestPowerActionLeaseRetireAfterReleaseFails(t *testing.T) {
	s, err := New(nil)
	require.NoError(t, err)

	lease, err := s.AcquireExclusivePowerActionLeaseContext(context.Background())
	require.NoError(t, err)
	lease.Release()
	require.True(t, errors.Is(lease.Retire(), errReleasedPowerLease))
}
