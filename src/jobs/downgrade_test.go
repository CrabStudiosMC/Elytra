package jobs

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestStateLockExcludesDaemonAndDowngradeCheck(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "jobs.json")
	first, err := AcquireStateLock(statePath)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()

	if second, err := AcquireStateLock(statePath); !errors.Is(err, ErrStateLocked) {
		if second != nil {
			_ = second.Close()
		}
		t.Fatalf("second AcquireStateLock() error = %v, want ErrStateLocked", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	third, err := AcquireStateLock(statePath)
	if err != nil {
		t.Fatalf("lock remained held after close: %v", err)
	}
	_ = third.Close()
}

func TestCheckDowngradeReadinessRejectsUnresolvedDurableWork(t *testing.T) {
	now := time.Now().UTC()
	tests := []struct {
		name  string
		state persistedState
		ready bool
	}{
		{
			name: "drained terminal history",
			state: persistedState{Version: stateVersion, Jobs: []persistedJob{{
				ID: "complete", Type: "test", Status: StatusCompleted, CreatedAt: now, UpdatedAt: now,
			}}, Idempotency: map[string]idempotencyRecord{}, Outbox: map[string]*outboxRecord{}},
			ready: true,
		},
		{
			name: "pending job",
			state: persistedState{Version: stateVersion, Jobs: []persistedJob{{
				ID: "pending", Type: "test", Status: StatusPending, CreatedAt: now, UpdatedAt: now,
			}}, Idempotency: map[string]idempotencyRecord{}, Outbox: map[string]*outboxRecord{}},
		},
		{
			name: "terminal job with recovery checkpoint",
			state: persistedState{Version: stateVersion, Jobs: []persistedJob{{
				ID: "checkpoint", Type: "test", Status: StatusFailed, CreatedAt: now, UpdatedAt: now,
				Operation: &OperationCheckpoint{Version: operationCheckpointVersion, Kind: OperationRusticPrune, Phase: OperationPrepared,
					PreparedAt: now, UpdatedAt: now, Prune: &RusticPruneEvidence{ServerID: "server-a", Adapter: "rustic_s3"}},
			}}, Idempotency: map[string]idempotencyRecord{}, Outbox: map[string]*outboxRecord{}},
		},
		{
			name: "undelivered callback",
			state: persistedState{Version: stateVersion, Jobs: []persistedJob{{
				ID: "complete", Type: "test", Status: StatusCompleted, CreatedAt: now, UpdatedAt: now,
			}}, Idempotency: map[string]idempotencyRecord{}, Outbox: map[string]*outboxRecord{
				"complete": {JobID: "complete", Sequence: 1},
			}},
		},
		{
			name: "corrupt idempotency state",
			state: persistedState{Version: stateVersion, Jobs: []persistedJob{{
				ID: "complete", Type: "test", Status: StatusCompleted, RequestID: "missing-binding", CreatedAt: now, UpdatedAt: now,
			}}, Idempotency: map[string]idempotencyRecord{}, Outbox: map[string]*outboxRecord{}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			statePath := filepath.Join(t.TempDir(), "jobs.json")
			contents, err := json.Marshal(test.state)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(statePath, contents, 0o600); err != nil {
				t.Fatal(err)
			}
			err = CheckDowngradeReadiness(statePath)
			if test.ready && err != nil {
				t.Fatalf("ready state rejected: %v", err)
			}
			if !test.ready && !errors.Is(err, ErrDowngradeUnsafe) {
				t.Fatalf("unsafe state error = %v, want ErrDowngradeUnsafe", err)
			}
		})
	}
}
