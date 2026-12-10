package docker

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/docker/docker/client"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/remote"
)

type dockerRoundTripFunc func(*http.Request) (*http.Response, error)

func (f dockerRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestWaitForStopHandlesFailedStopCommand(t *testing.T) {
	previous := config.GetIfConfigured()
	cfg := &config.Configuration{AuthenticationToken: "docker-security-test-token"}
	if err := cfg.ResolveToken(false); err != nil {
		t.Fatal(err)
	}
	config.Set(cfg)
	if previous != nil {
		t.Cleanup(func() { config.Set(previous) })
	}

	for _, terminate := range []bool{false, true} {
		t.Run(fmt.Sprintf("terminate=%t", terminate), func(t *testing.T) {
			e, input := attachedEnvironment(t)
			e.Id = "test-container"
			e.SetStopConfiguration(remote.ProcessStopConfiguration{Type: remote.ProcessStopCommand, Value: "stop"})
			// Closing the container input makes the graceful stop fail immediately,
			// independently of the context deadline.
			_ = input.Close()

			var inspected, killed bool
			cli, err := client.NewClientWithOpts(
				client.WithHost("http://docker.test"),
				client.WithVersion("1.47"),
				client.WithHTTPClient(&http.Client{Transport: dockerRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					status := http.StatusOK
					body := ""
					switch {
					case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/containers/test-container/json"):
						inspected = true
						body = `{"State":{"Running":true}}`
					case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/containers/test-container/kill"):
						if r.URL.Query().Get("signal") != "SIGKILL" {
							return nil, fmt.Errorf("unexpected termination signal: %s", r.URL.RawQuery)
						}
						killed = true
						status = http.StatusNoContent
					default:
						return nil, fmt.Errorf("unexpected Docker request: %s %s", r.Method, r.URL)
					}
					return &http.Response{
						StatusCode: status,
						Header:     http.Header{"Content-Type": []string{"application/json"}},
						Body:       io.NopCloser(strings.NewReader(body)),
						Request:    r,
					}, nil
				})}),
			)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cli.Close() })
			e.client = cli

			err = e.WaitForStop(context.Background(), time.Second, terminate)
			if terminate {
				if err != nil {
					t.Fatalf("expected termination after failed graceful stop, got %v", err)
				}
				if !inspected || !killed || e.State() != environment.ProcessOfflineState {
					t.Fatalf("expected inspected and killed offline container, inspected=%t killed=%t state=%q", inspected, killed, e.State())
				}
			} else {
				if err == nil {
					t.Fatal("expected graceful stop error when termination is disabled")
				}
				if inspected || killed {
					t.Fatal("container was terminated despite termination being disabled")
				}
			}
		})
	}
}
