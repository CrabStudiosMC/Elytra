package system

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLocker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := NewLocker()
		require.False(t, l.IsLocked())
		require.NoError(t, l.Acquire())
		require.ErrorIs(t, l.Acquire(), ErrLockerLocked)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		require.ErrorIs(t, l.TryAcquire(ctx), ErrLockerLocked)
		require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
		require.True(t, l.IsLocked())

		l.Release()
		l.Release()
		require.False(t, l.IsLocked())
		require.NoError(t, l.TryAcquire(t.Context()))
		require.True(t, l.IsLocked())
		l.Release()
		l.Destroy()
		require.ErrorIs(t, l.Acquire(), ErrLockerDestroyed)
	})
}

func TestLockerWaiters(t *testing.T) {
	for _, action := range []string{"release", "destroy"} {
		t.Run(action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := NewLocker()
				require.NoError(t, l.Acquire())
				done := make(chan error, 1)
				go func() { done <- l.TryAcquire(t.Context()) }()
				synctest.Wait()
				require.Empty(t, done)

				if action == "release" {
					l.Release()
					require.NoError(t, <-done)
					require.True(t, l.IsLocked())
					return
				}
				l.Destroy()
				require.ErrorIs(t, <-done, ErrLockerDestroyed)
				l.Destroy()
				require.ErrorIs(t, l.Acquire(), ErrLockerDestroyed)
				require.ErrorIs(t, l.TryAcquire(t.Context()), ErrLockerDestroyed)
				require.False(t, l.IsLocked())
				l.Release()
			})
		})
	}
}

func TestRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRate(2, time.Second)
		exhaust := func() {
			t.Helper()
			require.True(t, r.Try())
			require.True(t, r.Try())
			require.False(t, r.Try())
		}
		exhaust()
		time.Sleep(2 * time.Second)
		exhaust()
		r.Reset()
		exhaust()
	})
}

func TestSinkLifecycle(t *testing.T) {
	p := NewSinkPool()
	a, b, c := make(chan []byte, 1), make(chan []byte, 1), make(chan []byte, 1)
	p.Push(nil)
	p.Off(b)
	p.On(a)
	p.On(b)
	p.On(c)
	p.Off(b)
	p.Off(b)
	p.On(nil)
	p.Off(nil)
	require.Equal(t, []chan []byte{a, c}, p.sinks)

	data := []byte(rand.Text())
	p.Push(data)
	for _, ch := range []chan []byte{a, c} {
		require.Len(t, ch, 1)
		require.Equal(t, data, <-ch)
	}

	p.On(nil)
	p.Destroy()
	p.Destroy()
	require.Empty(t, p.sinks)
	for _, ch := range []chan []byte{a, b, c} {
		select {
		case _, ok := <-ch:
			require.False(t, ok)
		default:
			t.Fatal("sink is still open")
		}
	}
}

func TestSinkDropsOldest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewSinkPool()
		defer p.Destroy()
		p.On(make(chan []byte)) // An unread listener must not block the others.
		sinks := []chan []byte{make(chan []byte, 1), make(chan []byte, 2), make(chan []byte, 4)}
		for _, ch := range sinks {
			p.On(ch)
		}

		data := make([][]byte, 8)
		for i := range data {
			data[i] = []byte(rand.Text())
			p.Push(data[i])
		}
		for _, ch := range sinks {
			require.Len(t, ch, cap(ch))
			for _, want := range data[len(data)-cap(ch):] {
				require.Equal(t, want, <-ch)
			}
		}
	})
}

func TestScanReader(t *testing.T) {
	previous := maxBufferSize
	maxBufferSize = 10
	t.Cleanup(func() { maxBufferSize = previous })
	a, b := rand.Text(), rand.Text()
	reader := strings.NewReader(a + "\n" + b[:3] + "\r\r\r" + a + "\r\n" + b[:6] + "\n" + b)
	var lines []string
	err := ScanReader(reader, func(line []byte) { lines = append(lines, string(line)) })
	require.NoError(t, err)
	require.Equal(t, []string{a[:10], b[:3] + "\r\r\r" + a[:4], b[:6], b[:10]}, lines)
}

func TestAtomicBool(t *testing.T) {
	b := NewAtomicBool(false)
	require.False(t, b.Load())
	require.True(t, NewAtomicBool(true).Load())
	b.Store(true)
	require.True(t, b.Load())
	for _, v := range []bool{false, true} {
		require.True(t, b.SwapIf(v))
		require.False(t, b.SwapIf(v))
		require.Equal(t, v, b.Load())
	}
	var encoded struct{ Value AtomicBool }
	require.NoError(t, json.Unmarshal([]byte(`{"Value":true}`), &encoded))
	require.True(t, encoded.Value.Load())
	got, err := json.Marshal(&encoded)
	require.NoError(t, err)
	require.JSONEq(t, `{"Value":true}`, string(got))

	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() { b.Store(i%2 == 0) })
	}
	wg.Wait()
}

func BenchmarkRate_Try(b *testing.B) {
	r := NewRate(10, 100*time.Millisecond)
	b.ReportAllocs()
	for b.Loop() {
		r.Try()
	}
}

func Benchmark_ScanReader(b *testing.B) {
	input := strings.Repeat(strings.Repeat(rand.Text()+" \r", 500)+"\n", 10)
	for b.Loop() {
		_ = ScanReader(strings.NewReader(input), func([]byte) {})
	}
}
