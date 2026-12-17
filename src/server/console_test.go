package server

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/remote"
)

func TestConsoleThrottle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		throttle := newConsoleThrottle(1, time.Second)
		strikes := 0
		throttle.strike = func() { strikes++ }
		exceedLimit := func() {
			require.True(t, throttle.Allow())
			require.False(t, throttle.Allow())
			require.False(t, throttle.Allow())
		}
		exceedLimit()
		time.Sleep(2 * time.Second)
		exceedLimit()
		throttle.Reset()
		require.True(t, throttle.Allow())
		require.Equal(t, 2, strikes)
	})
}

func BenchmarkConsoleThrottle(b *testing.B) {
	t := newConsoleThrottle(10, time.Millisecond*10)

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		t.Allow()
	}
}

type stateEnvironment struct {
	environment.ProcessEnvironment
	state string
}

func (e *stateEnvironment) State() string         { return e.state }
func (e *stateEnvironment) SetState(state string) { e.state = state }

func TestConsoleOutputDoesNotChangeState(t *testing.T) {
	for _, st := range []string{environment.ProcessStartingState, environment.ProcessRunningState} {
		t.Run(st, func(t *testing.T) {
			s := testServer(t, nil)
			s.Environment = &stateEnvironment{state: st}
			s.procConfig = &remote.ProcessConfiguration{}
			s.procConfig.Stop.Type = remote.ProcessStopCommand
			s.procConfig.Stop.Value = "stop"
			for range 3 {
				s.onConsoleOutput([]byte("stop"))
			}
			require.Equal(t, st, s.Environment.State())
		})
	}
}

// Startup detection still completes before the output callback returns.
func TestConsoleOutputRecognisesLegitimateStartup(t *testing.T) {
	for _, line := range []string{"server ready", "\x1b[32mserver ready\x1b[0m"} {
		t.Run(line, func(t *testing.T) {
			config.Set(testConfig(t))
			s := testServer(t, nil)
			env := &stateEnvironment{state: environment.ProcessStartingState}
			s.Environment = env
			s.procConfig = &remote.ProcessConfiguration{}
			if err := json.Unmarshal([]byte(`{"startup":{"done":["server ready"],"strip_ansi":true}}`), s.procConfig); err != nil {
				t.Fatal(err)
			}
			s.processConsoleOutputEvent([]byte(line))
			if env.State() != environment.ProcessRunningState {
				t.Fatalf("expected running after startup output, got %s", env.State())
			}
		})
	}
}

func TestWebsocketBagTryPushEnforcesConcurrentLimit(t *testing.T) {
	var bag WebsocketBag
	const limit = 3
	const attempts = 64
	var accepted atomic.Int64
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range attempts {
		wg.Go(func() {
			_, cancel := context.WithCancel(context.Background())
			defer cancel()
			<-start
			if bag.TryPush(uuid.New(), &cancel, func() string { return "user" }, limit) {
				accepted.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()

	require.EqualValues(t, limit, accepted.Load())
	require.Equal(t, limit, bag.Len())
	bag.CancelAll()
	require.Zero(t, bag.Len())
}

func TestWebsocketBagRemoveMakesCapacityAvailable(t *testing.T) {
	var bag WebsocketBag
	_, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := uuid.New()
	require.True(t, bag.TryPush(first, &cancel, nil, 1))
	require.False(t, bag.TryPush(uuid.New(), &cancel, nil, 1))
	bag.Remove(first)
	require.True(t, bag.TryPush(uuid.New(), &cancel, nil, 1))
	bag.CancelAll()
}

func TestWebsocketBagCancelUserUsesRefreshedIdentity(t *testing.T) {
	var bag WebsocketBag
	original, current := uuid.NewString(), uuid.NewString()
	identity := original
	first, cancelFirst := context.WithCancel(t.Context())
	second, cancelSecond := context.WithCancel(t.Context())
	legacy, cancelLegacy := context.WithCancel(t.Context())
	require.True(t, bag.TryPush(uuid.New(), &cancelFirst, func() string { return identity }, 3))
	require.True(t, bag.TryPush(uuid.New(), &cancelSecond, func() string { return current }, 3))
	bag.Push(uuid.New(), &cancelLegacy)
	identity = current
	bag.CancelUser(original)
	require.NoError(t, first.Err())
	require.NoError(t, second.Err())
	require.NoError(t, legacy.Err())
	require.Equal(t, 3, bag.Len())
	bag.CancelUser(current)
	require.ErrorIs(t, first.Err(), context.Canceled)
	require.ErrorIs(t, second.Err(), context.Canceled)
	require.NoError(t, legacy.Err())
	require.Equal(t, 1, bag.Len())
	bag.CancelAll()
	require.ErrorIs(t, legacy.Err(), context.Canceled)
	require.Zero(t, bag.Len())
}
