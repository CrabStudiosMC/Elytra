package backup

import (
	"testing"
	"time"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

func TestPruneTimeout(t *testing.T) {
	tests := []struct {
		name    string
		seconds int
		want    time.Duration
	}{
		{name: "zero-value configuration uses production default", seconds: 0, want: 6 * time.Hour},
		{name: "negative configuration uses production default", seconds: -1, want: 6 * time.Hour},
		{name: "configured timeout is interpreted as seconds", seconds: 90, want: 90 * time.Second},
		{name: "configured production default remains six hours", seconds: 21600, want: 6 * time.Hour},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			elytraconfig.Set(pruneTimeoutTestConfiguration(test.seconds))
			if got := pruneTimeout(); got != test.want {
				t.Fatalf("pruneTimeout() = %s, want %s", got, test.want)
			}
		})
	}

	// Leave package-global configuration in the same safe fallback state used by
	// tests which construct Configuration without applying struct defaults.
	elytraconfig.Set(pruneTimeoutTestConfiguration(0))
}

func TestPruneCleanupTimeout(t *testing.T) {
	t.Cleanup(func() {
		elytraconfig.Set(pruneTimeoutTestConfiguration(0))
	})

	configuration := pruneTimeoutTestConfiguration(0)
	configuration.System.Backups.Rustic.PruneCleanupTimeout = 17
	elytraconfig.Set(configuration)
	if got := pruneCleanupTimeout(); got != 17*time.Second {
		t.Fatalf("pruneCleanupTimeout() = %s, want 17s", got)
	}

	configuration.System.Backups.Rustic.PruneCleanupTimeout = 0
	elytraconfig.Set(configuration)
	if got := pruneCleanupTimeout(); got != defaultPruneCleanupTimeout {
		t.Fatalf("pruneCleanupTimeout() = %s, want %s", got, defaultPruneCleanupTimeout)
	}
}

func pruneTimeoutTestConfiguration(seconds int) *elytraconfig.Configuration {
	configuration := &elytraconfig.Configuration{AuthenticationToken: "isolated-prune-timeout-test-token"}
	configuration.System.Backups.Rustic.PruneTimeout = seconds
	return configuration
}
