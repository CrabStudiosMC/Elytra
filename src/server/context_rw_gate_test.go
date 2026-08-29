package server

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestContextRWGateCanceledReadersLeaveNoWaiterGoroutines(t *testing.T) {
	var gate contextRWGate
	require.NoError(t, gate.acquireExclusive(context.Background()))
	defer gate.releaseExclusive()

	baseline := runtime.NumGoroutine()
	for i := 0; i < 64; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		err := gate.acquireShared(ctx)
		cancel()
		require.ErrorIs(t, err, context.DeadlineExceeded)
	}
	runtime.Gosched()

	// A sync.RWMutex wrapper which starts one Lock goroutine per canceled
	// request leaves all 64 blocked here until the exclusive lease is released.
	// The channel-based gate performs no asynchronous acquisition at all.
	require.LessOrEqual(t, runtime.NumGoroutine(), baseline+4)
}

func TestContextRWGateDoesNotStarveQueuedWriter(t *testing.T) {
	var gate contextRWGate
	require.NoError(t, gate.acquireShared(context.Background()))

	writerAcquired := make(chan struct{})
	releaseWriter := make(chan struct{})
	writerErr := make(chan error, 1)
	go func() {
		if err := gate.acquireExclusive(context.Background()); err != nil {
			writerErr <- err
			return
		}
		close(writerAcquired)
		<-releaseWriter
		gate.releaseExclusive()
		writerErr <- nil
	}()
	require.Eventually(t, func() bool {
		gate.mu.Lock()
		defer gate.mu.Unlock()
		return gate.waitingWriters == 1
	}, time.Second, time.Millisecond)

	readerAcquired := make(chan struct{})
	readerErr := make(chan error, 1)
	go func() {
		if err := gate.acquireShared(context.Background()); err != nil {
			readerErr <- err
			return
		}
		close(readerAcquired)
		gate.releaseShared()
		readerErr <- nil
	}()

	gate.releaseShared()
	select {
	case <-writerAcquired:
	case <-readerAcquired:
		t.Fatal("a new reader bypassed an already-queued writer")
	case <-time.After(time.Second):
		t.Fatal("queued writer did not acquire the gate")
	}
	close(releaseWriter)
	select {
	case <-readerAcquired:
	case <-time.After(time.Second):
		t.Fatal("reader did not resume after writer release")
	}
	require.NoError(t, <-writerErr)
	require.NoError(t, <-readerErr)
}
