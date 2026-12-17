package server

import (
	"sync"
	"sync/atomic"

	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/system"
)

// ResourceUsage includes cached disk usage even when the server is offline.
type ResourceUsage struct {
	mu sync.RWMutex

	// Embed the current environment stats into this server specific resource usage struct.
	environment.Stats

	// The current server status.
	State *system.AtomicString `json:"state"`

	// Proc refreshes this value from the filesystem cache.
	Disk int64 `json:"disk_bytes"`
}

// Proc takes a snapshot of the server's current resource usage.
func (s *Server) Proc() ResourceUsage {
	s.resources.mu.Lock()
	defer s.resources.mu.Unlock()
	// Store the updated disk usage when requesting process usage.
	atomic.StoreInt64(&s.resources.Disk, s.Filesystem().CachedUsage())
	// Construct a lock-free snapshot rather than copying the live mutex. Copies
	// of a used sync.RWMutex have independent state and can race with updates.
	return ResourceUsage{
		Stats: s.resources.Stats,
		State: s.resources.State,
		Disk:  atomic.LoadInt64(&s.resources.Disk),
	}
}

// UpdateStats updates the current stats for the server's resource usage.
func (ru *ResourceUsage) UpdateStats(stats environment.Stats) {
	ru.mu.Lock()
	ru.Stats = stats
	ru.mu.Unlock()
}

// Reset resets the usages values to zero, used when a server is stopped to ensure we don't hold
// onto any values incorrectly.
func (ru *ResourceUsage) Reset() {
	ru.mu.Lock()
	defer ru.mu.Unlock()

	ru.Memory = 0
	ru.CpuAbsolute = 0
	ru.Uptime = 0
	ru.DiskIO = nil
	ru.Network.TxBytes = 0
	ru.Network.RxBytes = 0
}
