package docker

import (
	"crypto/rand"
	"fmt"
	"io"
	randv2 "math/rand/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"emperror.dev/errors"
	cerrdefs "github.com/containerd/errdefs"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/client"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/remote"
)

func TestStatusError(t *testing.T) {
	base := errors.New(rand.Text())
	err := errors.WithStack(statusError(base, http.StatusNotFound))
	require.True(t, cerrdefs.IsNotFound(err))
	require.EqualError(t, err, base.Error())
	require.ErrorIs(t, err, base)
	for _, code := range []int{http.StatusBadRequest, http.StatusConflict, http.StatusInternalServerError} {
		require.False(t, cerrdefs.IsNotFound(statusError(base, code)), "status %d", code)
	}
	require.True(t, cerrdefs.IsConflict(statusError(base, http.StatusConflict)))
	require.NoError(t, statusError(nil, http.StatusNotFound))
}

type containerTransport struct {
	id                         string
	running, inspected, killed bool
}

func (c *containerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	status, body := http.StatusOK, ""
	path := "/containers/" + c.id
	switch {
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, path+"/json"):
		c.inspected = true
		body = fmt.Sprintf(`{"State":{"Running":%t}}`, c.running)
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, path+"/kill") && r.URL.Query().Get("signal") == "SIGKILL":
		c.killed = true
		status = http.StatusNoContent
	default:
		return nil, fmt.Errorf("unexpected Docker request: %s %s", r.Method, r.URL)
	}
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    r,
	}, nil
}

func mockContainer(t *testing.T, e *Environment, running bool) *containerTransport {
	t.Helper()
	if previous := config.GetIfConfigured(); previous != nil {
		t.Cleanup(func() { config.Set(previous) })
	}
	config.Set(&config.Configuration{AuthenticationToken: rand.Text()})
	e.Id = rand.Text()
	transport := &containerTransport{id: e.Id, running: running}
	cli, err := client.NewClientWithOpts(
		client.WithHost("http://docker.test"),
		client.WithVersion("1.47"),
		client.WithHTTPClient(&http.Client{Transport: transport}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })
	e.client = cli
	return transport
}

func TestReattachLimitTerminatesOnlyRunningContainers(t *testing.T) {
	for _, running := range []bool{false, true} {
		t.Run(fmt.Sprintf("running=%t", running), func(t *testing.T) {
			e, _ := attachedEnvironment(t)
			c := mockContainer(t, e, running)
			e.SetStream(nil)
			e.reattachedAt, e.reattachedCount = time.Now(), 3
			require.Equal(t, running, e.reattach())
			require.True(t, c.inspected)
			require.Equal(t, running, c.killed)
			if running {
				require.Equal(t, environment.ProcessOfflineState, e.State())
			}
		})
	}
}

func TestWaitForStopHandlesFailedStopCommand(t *testing.T) {
	for _, terminate := range []bool{false, true} {
		t.Run(fmt.Sprintf("terminate=%t", terminate), func(t *testing.T) {
			e, input := attachedEnvironment(t)
			c := mockContainer(t, e, true)
			e.SetStopConfiguration(remote.ProcessStopConfiguration{Type: remote.ProcessStopCommand, Value: rand.Text()})
			require.NoError(t, input.Close()) // Force the graceful stop to fail.
			err := e.WaitForStop(t.Context(), time.Second, terminate)
			require.Equal(t, terminate, c.inspected)
			require.Equal(t, terminate, c.killed)
			if terminate {
				require.NoError(t, err)
				require.Equal(t, environment.ProcessOfflineState, e.State())
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestDiskIOSamplerDeviceReset(t *testing.T) {
	var sampler diskIOSampler
	at := time.Unix(0, 0)
	base := randv2.Uint64N(1<<30) + 1
	entries := []container.BlkioStatEntry{
		{Minor: 1, Op: "Read", Value: base},
		{Minor: 1, Op: "Write", Value: base},
		{Minor: 2, Op: "read", Value: base},
		{Minor: 2, Op: "write", Value: base},
	}
	require.Nil(t, sampler.sample(at, entries))

	// A reset invalidates the interval even if total reads still increase.
	entries[0].Value = 0
	entries[2].Value += 2 * base
	require.Nil(t, sampler.sample(at.Add(time.Second), entries))

	entries[0].Value += base
	entries[2].Value += base
	entries[3].Value += base
	got := sampler.sample(at.Add(1500*time.Millisecond), entries)
	require.NotNil(t, got)
	require.Equal(t, float64(4*base), got.ReadBytesPerSecond)
	require.Equal(t, float64(2*base), got.WriteBytesPerSecond)
}
