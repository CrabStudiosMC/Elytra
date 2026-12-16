package docker

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/docker/docker/api/types/container"
)

func TestDiskIOSamplerDeviceReset(t *testing.T) {
	var sampler diskIOSampler
	at := time.Unix(0, 0)
	base := rand.Uint64N(1<<30) + 1
	entries := []container.BlkioStatEntry{
		{Minor: 1, Op: "Read", Value: base},
		{Minor: 1, Op: "Write", Value: base},
		{Minor: 2, Op: "read", Value: base},
		{Minor: 2, Op: "write", Value: base},
	}
	if sampler.sample(at, entries) != nil {
		t.Fatal("first sample should only establish a baseline")
	}

	// Total reads still increase even though one device reset.
	entries[0].Value = 0
	entries[2].Value += 2 * base
	if sampler.sample(at.Add(time.Second), entries) != nil {
		t.Fatal("reset should invalidate the interval")
	}

	entries[0].Value += base
	entries[2].Value += base
	entries[3].Value += base
	got := sampler.sample(at.Add(1500*time.Millisecond), entries)
	if got == nil || got.ReadBytesPerSecond != float64(4*base) || got.WriteBytesPerSecond != float64(2*base) {
		t.Fatalf("unexpected rates half a second after reset: %+v", got)
	}
}
