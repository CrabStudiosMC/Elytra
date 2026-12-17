package network

import (
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/apex/log"
	"github.com/apex/log/handlers/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsInternal(t *testing.T) {
	internal := []string{
		"0.0.0.0", "0.1.2.3", "10.0.0.1", "100.64.0.1", "100.127.255.254", "127.0.0.1", "127.255.255.254",
		"169.254.169.254", "172.16.0.1", "172.31.255.254", "192.0.0.8", "192.0.2.1", "192.88.99.1",
		"192.168.1.1", "198.18.0.1", "198.19.255.254", "198.51.100.1", "203.0.113.1", "224.0.0.1",
		"239.255.255.250", "240.0.0.1", "255.255.255.255",
		"::", "::1", "::127.0.0.1", "::ffff:127.0.0.1", "::ffff:10.0.0.1", "::ffff:100.64.0.1",
		"64:ff9b::a00:1", "64:ff9b::7f00:1", "64:ff9b:1::1", "100::1", "2001::1", "2001:db8::1",
		"2002:a00:1::1", "3fff::1", "5f00::1", "fc00::1", "fd00::1", "fe80::1", "fec0::1", "ff02::1",
		"fe80::1%eth0", "fec0::1%eth0", "64:ff9b::7f00:1%lo", "2002:a00:1::1%eth0", "100::1%eth0", "fd00::1%eth0",
	}
	external := []string{
		"1.1.1.1", "8.8.8.8", "100.63.255.255", "100.128.0.0", "172.15.255.255", "172.32.0.0",
		"198.17.255.255", "198.20.0.0", "::ffff:1.1.1.1", "64:ff9b::808:808", "2606:4700:4700::1111",
		"2a00:1450:4001::1",
	}

	for _, v := range internal {
		assert.True(t, IsInternal(netip.MustParseAddr(v)), v)
	}
	for _, v := range external {
		assert.False(t, IsInternal(netip.MustParseAddr(v)), v)
	}
	assert.True(t, IsInternal(netip.Addr{}))
}

func TestIsAllowed(t *testing.T) {
	allowlist := []string{" Internal.Example. ", "10.1.2.3", "100.64.0.0/10", ""}
	tests := []struct {
		host    string
		addr    string
		allowed bool
	}{
		{"internal.example", "10.0.0.1", true},
		{"INTERNAL.EXAMPLE.", "10.0.0.1", true},
		{"other.example", "10.1.2.3", true},
		{"other.example", "::ffff:10.1.2.3", true},
		{"other.example", "100.100.2.148", true},
		{"other.example", "10.0.0.1", false},
		{"", "192.168.1.1", false},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.allowed, IsAllowed(allowlist, tt.host, netip.MustParseAddr(tt.addr)), "%s at %s", tt.host, tt.addr)
	}
	assert.False(t, IsAllowed(nil, "internal.example", netip.MustParseAddr("10.0.0.1")))
}

func TestLimitListenerWarnsWhenTheLimitIsReached(t *testing.T) {
	handler := memory.New()
	logger := log.Log.(*log.Logger)
	previous := logger.Handler
	logger.Handler = handler
	t.Cleanup(func() { logger.Handler = previous })

	inner, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	l := LimitListener(inner, 2, "test").(*limitListener)
	defer l.Close()

	connect := func() net.Conn {
		t.Helper()
		client, err := net.DialTimeout("tcp", l.Addr().String(), 5*time.Second)
		require.NoError(t, err)
		t.Cleanup(func() { client.Close() })
		type result struct {
			conn net.Conn
			err  error
		}
		done := make(chan result, 1)
		go func() {
			c, err := l.Accept()
			done <- result{c, err}
		}()
		select {
		case r := <-done:
			require.NoError(t, r.err)
			t.Cleanup(func() { r.conn.Close() })
			return r.conn
		case <-time.After(5 * time.Second):
			t.Fatal("listener did not accept an available connection")
			return nil
		}
	}

	first := connect()
	assert.Empty(t, handler.Entries)
	connect()
	require.Len(t, handler.Entries, 1)
	assert.Contains(t, handler.Entries[0].Message, "test: reached the maximum number of open connections")

	// A double close releases one slot. Reusing it should not repeat the warning.
	_ = first.Close()
	_ = first.Close()
	require.Equal(t, int64(1), l.open.Load())
	connect()
	assert.Len(t, handler.Entries, 1)
}
