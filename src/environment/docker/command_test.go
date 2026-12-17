package docker

import (
	"crypto/rand"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/docker/docker/api/types"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/events"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/system"
)

func attachedEnvironment(t *testing.T) (*Environment, net.Conn) {
	t.Helper()
	local, input := net.Pipe()
	t.Cleanup(func() {
		_ = local.Close()
		_ = input.Close()
	})
	e := &Environment{
		meta:    &Metadata{},
		st:      system.NewAtomicString(environment.ProcessRunningState),
		emitter: events.NewBus(),
	}
	e.SetStream(&types.HijackedResponse{Conn: local})
	return e, input
}

func TestSendCommandRejectsControlCharacters(t *testing.T) {
	e, input := attachedEnvironment(t)
	received := make(chan string, 1)
	go func() {
		b, _ := io.ReadAll(input)
		received <- string(b)
	}()

	for _, command := range []string{"\x00", "\x10\x11", rand.Text() + "\x10", "\x03", "\x1b[A", "\x7f"} {
		require.Error(t, e.SendCommand(command), "command %q", command)
	}
	valid := rand.Text() + "\t" + rand.Text() + "\r\n" + rand.Text()
	require.NoError(t, e.SendCommand(valid))
	require.NoError(t, e.stream.Conn.Close())
	require.Equal(t, valid+"\n", <-received)

	e.SetStream(nil)
	require.ErrorIs(t, e.SendCommand(valid), ErrNotAttached)
}

func TestSendStopCommandAllowsStateListenerToChangeEnvironment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, input := attachedEnvironment(t)
		stop := rand.Text()
		e.SetStopConfiguration(remote.ProcessStopConfiguration{Type: remote.ProcessStopCommand, Value: stop})
		changes := make(chan []byte, 1)
		e.Events().On(changes)
		defer e.Events().Off(changes)

		done := make(chan error, 1)
		go func() { done <- e.SendCommand(stop) }()
		<-changes
		e.SetStopConfiguration(remote.ProcessStopConfiguration{Type: remote.ProcessStopCommand, Value: rand.Text()})
		e.SetStream(nil)
		got := make([]byte, len(stop)+1)
		_, err := io.ReadFull(input, got)
		require.NoError(t, err)
		require.Equal(t, stop+"\n", string(got))
		require.NoError(t, <-done)
		require.Equal(t, environment.ProcessStoppingState, e.State())
	})
}

type deadlineRecordingConnection struct {
	net.Conn
	deadlines chan time.Time
}

func (c *deadlineRecordingConnection) SetWriteDeadline(deadline time.Time) error {
	c.deadlines <- deadline
	return c.Conn.SetWriteDeadline(deadline)
}

func TestConcurrentCommandsCannotExtendBlockedWriteDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, _ := attachedEnvironment(t)
		conn := &deadlineRecordingConnection{Conn: e.stream.Conn, deadlines: make(chan time.Time, 2)}
		e.stream.Conn = conn
		done := make(chan error, 2)
		start := time.Now()
		go func() { done <- e.SendCommand(rand.Text()) }()
		require.Equal(t, start.Add(commandWriteTimeout), <-conn.deadlines)
		delay := commandWriteTimeout / 2
		time.Sleep(delay)
		go func() { done <- e.SendCommand(rand.Text()) }()
		synctest.Wait()
		require.Empty(t, conn.deadlines, "queued command changed the active writer's deadline")
		for _, want := range []time.Duration{commandWriteTimeout, delay + commandWriteTimeout} {
			var timeout net.Error
			require.ErrorAs(t, <-done, &timeout)
			require.True(t, timeout.Timeout())
			require.Equal(t, want, time.Since(start))
		}
	})
}

func TestCommandTimeoutIncludesWaitingForAnotherWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, _ := attachedEnvironment(t)
		e.commandWriteGate = make(chan struct{}, 1)
		e.commandWriteGate <- struct{}{}
		start := time.Now()
		var timeout net.Error
		require.ErrorAs(t, e.SendCommand(rand.Text()), &timeout)
		require.True(t, timeout.Timeout())
		require.Equal(t, commandWriteTimeout, time.Since(start))
	})
}
