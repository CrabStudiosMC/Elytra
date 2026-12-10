package server

import (
	"encoding/json"
	"sync"
	"testing"

	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/remote"
)

// stateEnvironment is an environment that records the states it is set to.
type stateEnvironment struct {
	environment.ProcessEnvironment
	mu     sync.Mutex
	state  string
	states []string
}

func (e *stateEnvironment) State() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.state
}

func (e *stateEnvironment) SetState(st string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.state = st
	e.states = append(e.states, st)
}

func TestConsoleOutputDoesNotChangeState(t *testing.T) {
	for _, st := range []string{environment.ProcessStartingState, environment.ProcessRunningState} {
		t.Run(st, func(t *testing.T) {
			s, err := New(nil)
			if err != nil {
				t.Fatal(err)
			}
			env := &stateEnvironment{state: st}
			s.Environment = env
			s.procConfig = &remote.ProcessConfiguration{}
			s.procConfig.Stop.Type = remote.ProcessStopCommand
			s.procConfig.Stop.Value = "stop"

			// Output that matches the stop command.
			for i := 0; i < 3; i++ {
				s.onConsoleOutput([]byte("stop"))
			}

			if env.State() != st {
				t.Fatalf("expected server to remain %s, got %s (transitions: %v)", st, env.State(), env.states)
			}
		})
	}
}

// Startup detection still completes before the output callback returns.
func TestConsoleOutputRecognisesLegitimateStartup(t *testing.T) {
	for _, line := range []string{"server ready", "\x1b[32mserver ready\x1b[0m"} {
		t.Run(line, func(t *testing.T) {
			s := newConfigurationSecurityServer(t)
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
