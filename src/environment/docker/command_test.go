package docker

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/docker/docker/api/types"

	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/events"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/system"
)

func attachedEnvironment(t *testing.T) (*Environment, net.Conn) {
	t.Helper()
	local, remote := net.Pipe()
	t.Cleanup(func() {
		_ = local.Close()
		_ = remote.Close()
	})
	e := &Environment{
		meta:    &Metadata{},
		st:      system.NewAtomicString(environment.ProcessRunningState),
		emitter: events.NewBus(),
	}
	e.SetStream(&types.HijackedResponse{Conn: local})
	return e, remote
}

func TestSendCommandRejectsControlCharacters(t *testing.T) {
	e, input := attachedEnvironment(t)
	received := make(chan string, 1)
	go func() {
		b, _ := io.ReadAll(input)
		received <- string(b)
	}()

	for _, command := range []string{"\x00", "\x10\x11", "say \x10", "\x03", "\x1b[A", "\x7f"} {
		if err := e.SendCommand(command); err == nil {
			t.Errorf("expected command %q to be rejected", command)
		}
	}
	if err := e.SendCommand("say\thello world\r\nlist"); err != nil {
		t.Fatal(err)
	}
	_ = e.stream.Conn.Close()
	select {
	case got := <-received:
		if got != "say\thello world\r\nlist\n" {
			t.Fatalf("expected only the valid command to be sent, got %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected the valid command to be sent")
	}
}

func TestSendCommandTimesOutWhenInputIsNotRead(t *testing.T) {
	previous := commandWriteTimeout
	commandWriteTimeout = 50 * time.Millisecond
	t.Cleanup(func() { commandWriteTimeout = previous })

	e, _ := attachedEnvironment(t)
	done := make(chan error, 1)
	go func() { done <- e.SendCommand("say hello") }()
	select {
	case err := <-done:
		var timeout net.Error
		if !errors.As(err, &timeout) || !timeout.Timeout() {
			t.Fatalf("expected a write timeout, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sending a command did not time out")
	}
}

func TestSendCommandRequiresAttachment(t *testing.T) {
	e, _ := attachedEnvironment(t)
	e.SetStream(nil)
	if err := e.SendCommand("say hello"); !errors.Is(err, ErrNotAttached) {
		t.Fatalf("expected ErrNotAttached, got %v", err)
	}
}

func TestSendStopCommandAllowsStateListenerToChangeEnvironment(t *testing.T) {
	e, input := attachedEnvironment(t)
	e.SetStopConfiguration(remote.ProcessStopConfiguration{Type: remote.ProcessStopCommand, Value: "stop"})
	stateChanges := make(chan []byte, 1)
	e.Events().On(stateChanges)
	t.Cleanup(func() { e.Events().Off(stateChanges) })
	received := make(chan string, 1)
	go func() {
		select {
		case <-stateChanges:
			e.SetStopConfiguration(remote.ProcessStopConfiguration{Type: remote.ProcessStopCommand, Value: "quit"})
			e.SetStream(nil)
			b := make([]byte, len("stop\n"))
			n, _ := io.ReadFull(input, b)
			received <- string(b[:n])
		case <-time.After(2 * time.Second):
		}
	}()

	done := make(chan error, 1)
	go func() { done <- e.SendCommand("stop") }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stop command blocked a state listener changing the environment")
	}
	select {
	case got := <-received:
		if got != "stop\n" {
			t.Fatalf("expected the stop command on the original stream, got %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("state listener did not complete")
	}
	if state := e.State(); state != environment.ProcessStoppingState {
		t.Fatalf("expected stopping state, got %q", state)
	}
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
	previous := commandWriteTimeout
	commandWriteTimeout = 200 * time.Millisecond
	t.Cleanup(func() { commandWriteTimeout = previous })
	e, _ := attachedEnvironment(t)
	conn := &deadlineRecordingConnection{Conn: e.stream.Conn, deadlines: make(chan time.Time, 4)}
	e.stream.Conn = conn
	completed := make(chan error, 2)
	go func() { completed <- e.SendCommand("first") }()
	select {
	case <-conn.deadlines:
	case <-time.After(time.Second):
		t.Fatal("first command did not start writing")
	}
	go func() { completed <- e.SendCommand("second") }()
	select {
	case <-conn.deadlines:
		t.Error("queued command changed the active writer's deadline")
	case <-time.After(50 * time.Millisecond):
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-completed:
			var timeout net.Error
			if !errors.As(err, &timeout) || !timeout.Timeout() {
				t.Errorf("expected bounded command timeout, got %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("concurrent command did not finish within its timeout")
		}
	}
}

func TestCommandTimeoutIncludesWaitingForAnotherWriter(t *testing.T) {
	previous := commandWriteTimeout
	commandWriteTimeout = 50 * time.Millisecond
	t.Cleanup(func() { commandWriteTimeout = previous })
	e, _ := attachedEnvironment(t)
	e.commandWriteGate = make(chan struct{}, 1)
	e.commandWriteGate <- struct{}{}
	completed := make(chan error, 1)
	go func() { completed <- e.SendCommand("queued") }()
	select {
	case err := <-completed:
		var timeout net.Error
		if !errors.As(err, &timeout) || !timeout.Timeout() {
			t.Fatalf("expected queued command timeout, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("queued command outlived its timeout")
	}
}
