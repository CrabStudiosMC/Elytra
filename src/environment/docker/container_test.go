package docker

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/docker/docker/client"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
)

func TestReattachLimitTerminatesOnlyRunningContainers(t *testing.T) {
	previous := config.GetIfConfigured()
	cfg := &config.Configuration{AuthenticationToken: "docker-security-test-token"}
	if err := cfg.ResolveToken(false); err != nil {
		t.Fatal(err)
	}
	config.Set(cfg)
	if previous != nil {
		t.Cleanup(func() { config.Set(previous) })
	}

	for _, running := range []bool{false, true} {
		t.Run(fmt.Sprintf("running=%t", running), func(t *testing.T) {
			e, _ := attachedEnvironment(t)
			e.Id = "test-container"
			e.SetStream(nil)
			e.reattachedAt = time.Now()
			e.reattachedCount = 3
			var killed bool
			cli, err := client.NewClientWithOpts(
				client.WithHost("http://docker.test"),
				client.WithVersion("1.47"),
				client.WithHTTPClient(&http.Client{Transport: dockerRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					status := http.StatusOK
					body := ""
					switch {
					case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/containers/test-container/json"):
						body = fmt.Sprintf(`{"State":{"Running":%t}}`, running)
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

			if got := e.reattach(); got != running {
				t.Fatalf("expected reattach result %t, got %t", running, got)
			}
			if killed != running {
				t.Fatalf("expected termination only for a running container, killed=%t", killed)
			}
			if running && e.State() != environment.ProcessOfflineState {
				t.Fatalf("expected terminated container to be offline, got %q", e.State())
			}
		})
	}
}
