package server

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/environment"
)

func TestProtectedStatesDisconnectFileSessionsAndRejectTransfers(t *testing.T) {
	for name, tc := range map[string]struct {
		set func(*Server, bool)
		err error
	}{
		"installation": {(*Server).SetInstalling, ErrServerIsInstalling},
		"transfer":     {(*Server).SetTransferring, ErrServerIsTransferring},
		"restore":      {(*Server).SetRestoring, ErrServerIsRestoring},
	} {
		t.Run(name, func(t *testing.T) {
			s := testServer(t, nil)
			session := s.Sftp().Context("user")
			require.False(t, s.IsInProtectedState())
			tc.set(s, true)
			require.True(t, s.IsInProtectedState())
			require.Error(t, session.Err())
			require.ErrorIs(t, s.StartTransferring(), tc.err)
			tc.set(s, false)
			require.False(t, s.IsInProtectedState())
			require.NoError(t, s.Sftp().Context("user").Err())
			require.NoError(t, s.StartTransferring())
		})
	}
}

func TestTransferAdmissionIsExclusive(t *testing.T) {
	s := testServer(t, nil)
	var admitted atomic.Int32
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if err := s.StartTransferring(); err == nil {
				admitted.Add(1)
			} else if !errors.Is(err, ErrServerIsTransferring) {
				t.Errorf("unexpected transfer admission error: %v", err)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, admitted.Load())
	s.SetTransferring(false)
	require.NoError(t, s.StartTransferring())
}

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
	synctest.Test(t, func(t *testing.T) {
		s := testServer(t, nil)
		env := &blockingPowerEnvironment{terminateStarted: make(chan struct{}), allowTerminate: make(chan struct{})}
		s.Environment = env
		require.False(t, s.ExecutingPowerAction())
		activeDone := make(chan error, 1)
		go func() { activeDone <- s.HandlePowerAction(PowerActionTerminate) }()
		<-env.terminateStarted

		type result struct {
			lease *PowerActionLease
			err   error
		}
		exclusive := make(chan result, 1)
		go func() {
			lease, err := s.AcquireExclusivePowerActionLeaseContext(t.Context())
			exclusive <- result{lease, err}
		}()
		synctest.Wait()
		require.Empty(t, exclusive, "deletion must wait for termination")
		close(env.allowTerminate)
		require.NoError(t, <-activeDone)
		acquired := <-exclusive
		require.NoError(t, acquired.err)
		require.True(t, s.ExecutingPowerAction())

		queued := make(chan error, 1)
		go func() { queued <- s.HandlePowerAction(PowerActionStart) }()
		synctest.Wait()
		require.Empty(t, queued, "start must wait for deletion")
		require.NoError(t, acquired.lease.Retire())
		s.CleanupForDestroy()
		acquired.lease.Release()
		require.ErrorIs(t, <-queued, ErrPowerActionsRetired)
		require.Zero(t, env.stateCalls.Load())
		require.Zero(t, env.startCalls.Load())
	})
}

func TestPowerActionLeaseRetireAfterReleaseFails(t *testing.T) {
	s := testServer(t, nil)
	lease, err := s.AcquireExclusivePowerActionLeaseContext(t.Context())
	require.NoError(t, err)
	lease.Release()
	require.ErrorIs(t, lease.Retire(), errReleasedPowerLease)
}
