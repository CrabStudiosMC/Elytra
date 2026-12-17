package environment

import (
	"crypto/rand"
	"fmt"
	randv2 "math/rand/v2"
	"strconv"
	"testing"

	"github.com/docker/go-connections/nat"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
)

func TestDockerBindings(t *testing.T) {
	cfg := &config.Configuration{AuthenticationToken: rand.Text()}
	cfg.Docker.Network.ISPN = true
	cfg.Docker.Network.Interface = fmt.Sprintf("192.0.2.%d", randv2.IntN(254)+1)
	config.Set(cfg)

	port := randv2.IntN(64000) + 1024
	tcp, udp := nat.Port(strconv.Itoa(port)+"/tcp"), nat.Port(strconv.Itoa(port)+"/udp")
	alloc := Allocations{Mappings: map[string][]int{"127.0.0.1": {port, port}}}
	bindings := alloc.DockerBindings()
	require.Empty(t, bindings[tcp])
	require.Empty(t, bindings[udp])

	config.Update(func(c *config.Configuration) { c.Docker.Network.ISPN = false })
	other := fmt.Sprintf("198.51.100.%d", randv2.IntN(254)+1)
	alloc.Mappings = map[string][]int{"127.0.0.1": {port}, other: {port}}
	bindings = alloc.DockerBindings()
	for _, key := range []nat.Port{tcp, udp} {
		require.ElementsMatch(t, []nat.PortBinding{
			{HostIP: cfg.Docker.Network.Interface, HostPort: strconv.Itoa(port)},
			{HostIP: other, HostPort: strconv.Itoa(port)},
		}, bindings[key])
	}
}
