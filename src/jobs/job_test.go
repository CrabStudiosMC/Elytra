package jobs

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

type jobExecution func(context.Context, ProgressReporter) (any, error)
type jobRecovery func(*OperationCheckpoint) RecoveryDecision

type lifecycleTestJob struct {
	id, serverID string
	execute      jobExecution
}

func (j *lifecycleTestJob) GetID() string                         { return j.id }
func (j *lifecycleTestJob) GetType() string                       { return "test" }
func (j *lifecycleTestJob) GetProgress() int                      { return 0 }
func (j *lifecycleTestJob) GetMessage() string                    { return "test" }
func (j *lifecycleTestJob) GetServerID() string                   { return j.serverID }
func (j *lifecycleTestJob) GetWebSocketEventType() string         { return "test.status" }
func (j *lifecycleTestJob) GetWebSocketEventData() map[string]any { return nil }
func (j *lifecycleTestJob) Validate() error                       { return nil }
func (j *lifecycleTestJob) Execute(ctx context.Context, r ProgressReporter) (any, error) {
	if j.execute == nil {
		return nil, nil
	}
	return j.execute(ctx, r)
}

type recoverableLifecycleTestJob struct {
	*lifecycleTestJob
	recover jobRecovery
}

func (j *recoverableLifecycleTestJob) RecoverOperation(_ context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
	return j.recover(checkpoint), nil
}

func registerLifecycleJob(m *Manager, kind string, execute jobExecution, recoverJob jobRecovery) {
	m.RegisterJobType(kind, func(data map[string]any) (Job, error) {
		serverID, _ := data["server_id"].(string)
		job := &lifecycleTestJob{id: uuid.NewString(), serverID: serverID, execute: execute}
		if recoverJob != nil {
			return &recoverableLifecycleTestJob{job, recoverJob}, nil
		}
		return job, nil
	})
}

func jobManager(t *testing.T, workers int, execute jobExecution) *Manager {
	t.Helper()
	m := NewManager(workers)
	registerLifecycleJob(m, "test", execute, nil)
	t.Cleanup(m.Stop)
	return m
}

func submitJob(t *testing.T, m *Manager, kind, serverID, requestID string) string {
	t.Helper()
	id, err := m.CreateJobWithRequestID(kind, map[string]any{"server_id": serverID}, requestID)
	require.NoError(t, err)
	require.NotEmpty(t, id)
	return id
}

func awaitJobEvent[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for job event")
		var zero T
		return zero
	}
}

func waitForCondition(t *testing.T, condition func() bool) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
		if condition() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("timed out waiting for job condition")
}

func waitForStatus(t *testing.T, m *Manager, id string, status Status) *Instance {
	t.Helper()
	var job *Instance
	waitForCondition(t, func() bool {
		job, _ = m.GetJob(id)
		return job != nil && job.Status == status
	})
	return job
}

// Deliver terminal attempts before the optional acknowledgement gate.
type recordingReporter struct {
	attempts  chan map[string]any
	gate      <-chan struct{}
	failures  int
	sequences []float64
}

func (r *recordingReporter) ReportJobCompletion(ctx context.Context, _ string, data map[string]any) error {
	r.sequences = append(r.sequences, data["sequence"].(float64))
	if !isTerminal(Status(data["status"].(string))) {
		return nil
	}
	select {
	case r.attempts <- data:
	case <-ctx.Done():
		return ctx.Err()
	}
	if r.failures > 0 {
		r.failures--
		return errors.New("panel unavailable")
	}
	if r.gate != nil {
		select {
		case <-r.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func recordCallbacks(m *Manager, gate <-chan struct{}, failures int) *recordingReporter {
	r := &recordingReporter{attempts: make(chan map[string]any, 8), gate: gate, failures: failures}
	m.SetCompletionReporter(r)
	return r
}

func TestCreateJobRequestIDDeduplicationAndMismatch(t *testing.T) {
	m := jobManager(t, 0, nil)
	serverID, requestID := uuid.NewString(), uuid.NewString()
	data := map[string]any{"server_id": serverID, "value": "same"}
	var ids [32]string
	var errs [32]error
	start := make(chan struct{})
	var group sync.WaitGroup
	for i := range ids {
		group.Go(func() { <-start; ids[i], errs[i] = m.CreateJobWithRequestID("test", data, requestID) })
	}
	close(start)
	group.Wait()
	for i, id := range ids {
		require.NoError(t, errs[i])
		require.Equal(t, ids[0], id)
	}
	require.Len(t, m.ListJobs(), 1)

	for _, tc := range []struct{ kind, server, value string }{
		{"test", uuid.NewString(), "same"}, {"other", serverID, "same"}, {"test", serverID, "different"},
	} {
		_, err := m.CreateJobWithRequestID(tc.kind, map[string]any{"server_id": tc.server, "value": tc.value}, requestID)
		require.ErrorIs(t, err, ErrRequestIDConflict)
	}
	_, err := m.CreateJobWithRequestID("test", data, "bad request")
	require.ErrorIs(t, err, ErrInvalidRequestID)
}

func TestQueueFullDoesNotPublishOrRetainIdempotency(t *testing.T) {
	m := NewManagerWithQueue(1, 1)
	t.Cleanup(m.Stop)
	var executions atomic.Int64
	registerLifecycleJob(m, "test", func(context.Context, ProgressReporter) (any, error) {
		executions.Add(1)
		return nil, nil
	}, nil)
	first := submitJob(t, m, "test", uuid.NewString(), "")
	serverID, requestID := uuid.NewString(), uuid.NewString()
	_, err := m.CreateJobWithRequestID("test", map[string]any{"server_id": serverID}, requestID)
	require.ErrorIs(t, err, ErrQueueFull)
	require.Len(t, m.ListJobs(), 1)

	require.NoError(t, m.CancelJob(first))
	require.NotEmpty(t, waitForStatus(t, m, first, StatusCancelled).Error)
	retry := submitJob(t, m, "test", serverID, requestID)
	m.Start()
	waitForStatus(t, m, retry, StatusCompleted)
	m.Stop()
	require.EqualValues(t, 1, executions.Load(), "cancelled or rejected job executed")
}

func TestExternalCompletionRejectsLateUpdates(t *testing.T) {
	m := jobManager(t, 0, nil)
	id := submitJob(t, m, "test", uuid.NewString(), "")
	require.NoError(t, m.UpdateJob(id, StatusCompleted, 100, "external completion", map[string]any{"ok": true}))
	require.Error(t, m.CancelJob(id))
	require.Error(t, m.UpdateJob(id, StatusFailed, 100, "late failure", nil))
	require.Equal(t, map[string]any{"ok": true}, waitForStatus(t, m, id, StatusCompleted).Result)
}

func TestRunningCancellationKeepsWorkerOutcome(t *testing.T) {
	for _, outcome := range []Status{StatusCompleted, StatusFailed} {
		t.Run(string(outcome), func(t *testing.T) {
			started, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			m := jobManager(t, 1, func(ctx context.Context, _ ProgressReporter) (any, error) {
				close(started)
				<-ctx.Done()
				close(cancelled)
				<-release
				if outcome == StatusFailed {
					return map[string]any{"partial": true}, ctx.Err()
				}
				return map[string]any{"committed": true}, nil
			})
			finish := sync.OnceFunc(func() { close(release) })
			defer finish()
			m.Start()
			id := submitJob(t, m, "test", uuid.NewString(), "")
			awaitJobEvent(t, started)
			require.NoError(t, m.CancelJob(id))
			awaitJobEvent(t, cancelled)
			require.NoError(t, m.CancelJob(id), "repeated cancellation")
			finish()
			result := waitForStatus(t, m, id, outcome)
			require.NotNil(t, result.Result)
			if outcome == StatusFailed {
				require.Equal(t, "Job stopped after cancellation was requested", result.Message)
			}
		})
	}
}

func TestConcurrentSnapshotsAndProgressAreRaceSafe(t *testing.T) {
	m := jobManager(t, 4, func(_ context.Context, r ProgressReporter) (any, error) {
		for progress := 1; progress <= 10; progress++ {
			r.ReportProgress(progress, fmt.Sprint(progress))
		}
		return map[string]any{"nested": map[string]any{"safe": true}}, nil
	})
	var ids [40]string
	for i := range ids {
		ids[i] = submitJob(t, m, "test", uuid.NewString(), "")
	}
	var readers sync.WaitGroup
	stop := make(chan struct{})
	defer func() { close(stop); readers.Wait() }()
	for range 8 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					for _, id := range ids {
						job, _ := m.GetJob(id)
						job.Message = "caller mutation"
						if result, ok := job.Result.(map[string]any); ok {
							result["caller"] = true
						}
					}
					_ = m.ListJobs()
				}
			}
		})
	}
	m.Start()
	for _, id := range ids {
		job := waitForStatus(t, m, id, StatusCompleted)
		require.NotEqual(t, "caller mutation", job.Message)
		require.NotContains(t, job.Result, "caller")
	}
}

func TestTerminalCallbackRetryBlocksSameServer(t *testing.T) {
	serverID := uuid.NewString()
	m := jobManager(t, 2, nil)
	gate := make(chan struct{})
	r := recordCallbacks(m, gate, 1)
	m.SetCallbackRetryInterval(10 * time.Millisecond)
	first := submitJob(t, m, "test", serverID, "")
	second := submitJob(t, m, "test", serverID, "")
	m.Start()
	attempt := awaitJobEvent(t, r.attempts)
	require.Equal(t, first, attempt["job_id"])
	require.Equal(t, attempt, awaitJobEvent(t, r.attempts), "retry changed terminal payload")
	// The reporter is blocked on the second delivery for the first job.
	waitForStatus(t, m, second, StatusPending)
	for i := 1; i < len(r.sequences); i++ {
		require.GreaterOrEqual(t, r.sequences[i], r.sequences[i-1])
	}
	close(gate)
	waitForStatus(t, m, second, StatusCompleted)
}

func TestSealWaitsForExecutionAndCallbackAcknowledgement(t *testing.T) {
	serverID := uuid.NewString()
	started, gate := make(chan struct{}, 1), make(chan struct{})
	m := jobManager(t, 1, func(ctx context.Context, _ ProgressReporter) (any, error) {
		started <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	})
	r := recordCallbacks(m, gate, 0)
	m.Start()
	id := submitJob(t, m, "test", serverID, "")
	awaitJobEvent(t, started)
	result := make(chan error, 1)
	go func() { result <- m.SealServerAndWait(t.Context(), serverID) }()
	awaitJobEvent(t, r.attempts)
	select {
	case err := <-result:
		t.Fatalf("seal returned before callback acknowledgement: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	_, err := m.CreateJob("test", map[string]any{"server_id": serverID})
	require.ErrorIs(t, err, ErrServerSealed)
	close(gate)
	require.NoError(t, awaitJobEvent(t, result))
	waitForStatus(t, m, id, StatusFailed)
	m.UnsealServer(serverID)
	submitJob(t, m, "test", serverID, "")
}

func TestFailedExecutionRetainsStructuredResultWithoutClaimingSuccess(t *testing.T) {
	backups := []any{map[string]any{"successful": true}, map[string]any{"successful": false}}
	m := jobManager(t, 1, func(context.Context, ProgressReporter) (any, error) {
		return map[string]any{"successful": true, "backups": backups}, errors.New("partial failure")
	})
	r := recordCallbacks(m, nil, 0)
	m.Start()
	id := submitJob(t, m, "test", uuid.NewString(), "")
	payload := awaitJobEvent(t, r.attempts)
	require.Equal(t, id, payload["job_id"])
	require.Equal(t, string(StatusFailed), payload["status"])
	require.Equal(t, false, payload["successful"])
	require.Equal(t, backups, payload["backups"])
}

func TestReservedCallbackEnvelopeAndRetention(t *testing.T) {
	m := jobManager(t, 1, func(context.Context, ProgressReporter) (any, error) {
		return map[string]any{
			"job_id": "invalid", "request_id": "invalid", "sequence": -1, "status": "failed", "job_type": "invalid",
			"successful": false, "server_id": "invalid", "progress": -1, "message": "invalid", "artifact": "preserved",
		}, nil
	})
	gate := make(chan struct{})
	r := recordCallbacks(m, gate, 0)
	m.Start()
	serverID, requestID := uuid.NewString(), uuid.NewString()
	id := submitJob(t, m, "test", serverID, requestID)
	payload := awaitJobEvent(t, r.attempts)
	require.Subset(t, payload, map[string]any{
		"job_id": id, "request_id": requestID, "status": string(StatusCompleted), "job_type": "test",
		"successful": true, "server_id": serverID, "artifact": "preserved",
	})

	m.mu.Lock()
	m.jobs[id].instance.UpdatedAt = time.Now().Add(-2 * time.Hour)
	m.mu.Unlock()
	m.SetTerminalRetention(time.Hour)
	require.NoError(t, m.Compact())
	require.Equal(t, id, submitJob(t, m, "test", serverID, requestID), "unacknowledged callback lost its request binding")
	close(gate)
	waitForCondition(t, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return len(m.outbox) == 0
	})
	require.NoError(t, m.Compact())
	_, exists := m.GetJob(id)
	require.False(t, exists)
	require.NotEqual(t, id, submitJob(t, m, "test", serverID, requestID))
	for _, key := range []string{"job_id", "job_type", "status", "progress", "message", "sequence", "timestamp", "request_id", "server_id", "error"} {
		require.True(t, webSocketReservedKey(key), key)
	}
}

func preparedDelete(serverID string) *OperationCheckpoint {
	now := time.Now().UTC()
	return &OperationCheckpoint{
		Version: operationCheckpointVersion, Kind: OperationRusticDelete, Phase: OperationPrepared, PreparedAt: now, UpdatedAt: now,
		Delete: &RusticDeleteEvidence{
			ServerID: serverID, BackupUUID: uuid.NewString(), Adapter: "rustic_s3",
			SnapshotID: fmt.Sprintf("%x", sha256.Sum256([]byte(uuid.NewString()))),
		},
	}
}

func interruptedOperation(checkpoint *OperationCheckpoint) jobExecution {
	return func(_ context.Context, r ProgressReporter) (any, error) {
		if err := r.(DurableOperationReporter).PrepareOperation(*checkpoint); err != nil {
			return nil, err
		}
		return nil, errors.New("lost connection after mutation request")
	}
}

func TestDurableCommitWinsOverLateCancellationAndExecuteError(t *testing.T) {
	serverID := uuid.NewString()
	committed := make(chan struct{})
	m := jobManager(t, 1, func(ctx context.Context, r ProgressReporter) (any, error) {
		durable := r.(DurableOperationReporter)
		if err := durable.PrepareOperation(*preparedDelete(serverID)); err != nil {
			return nil, err
		}
		if err := durable.CommitOperation(map[string]any{"deleted": true, "successful": true}); err != nil {
			return nil, err
		}
		close(committed)
		<-ctx.Done()
		return map[string]any{"deleted": false}, ctx.Err()
	})
	m.Start()
	id := submitJob(t, m, "test", serverID, "")
	awaitJobEvent(t, committed)
	require.NoError(t, m.CancelJob(id))
	require.Equal(t, map[string]any{"deleted": true, "successful": true}, waitForStatus(t, m, id, StatusCompleted).Result)
}

func TestPreparedOperationRecovery(t *testing.T) {
	for _, action := range []string{"reconcile", "cancel", "seal"} {
		t.Run(action, func(t *testing.T) {
			serverID := uuid.NewString()
			m := jobManager(t, 1, nil)
			m.SetCallbackRetryInterval(100 * time.Millisecond)
			var resolved atomic.Bool
			resolved.Store(action == "reconcile")
			var executions, recoveries atomic.Int64
			checkpoint := preparedDelete(serverID)
			registerLifecycleJob(m, "recoverable", func(ctx context.Context, r ProgressReporter) (any, error) {
				executions.Add(1)
				return interruptedOperation(checkpoint)(ctx, r)
			}, func(c *OperationCheckpoint) RecoveryDecision {
				recoveries.Add(1)
				if c == nil || c.Phase != OperationPrepared || c.Delete == nil || c.Delete.SnapshotID != checkpoint.Delete.SnapshotID {
					return RecoveryDecision{Disposition: RecoveryFailed, Reason: "prepared evidence was lost"}
				}
				if !resolved.Load() {
					return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "operation is pending"}
				}
				return RecoveryDecision{Disposition: RecoveryCompleted, Result: map[string]any{"deleted": true}}
			})
			m.Start()
			id := submitJob(t, m, "recoverable", serverID, "")
			if action != "reconcile" {
				waitForCondition(t, func() bool {
					m.mu.Lock()
					defer m.mu.Unlock()
					job := m.jobs[id]
					return recoveries.Load() > 0 && job.recoveryRequired && !job.executing
				})
			}
			switch action {
			case "cancel":
				require.NoError(t, m.CancelJob(id))
				require.Equal(t, "Cancellation requested; waiting for operation recovery", waitForStatus(t, m, id, StatusRunning).Message)
				resolved.Store(true)
			case "seal":
				result := make(chan error, 1)
				go func() { result <- m.SealServerAndWait(t.Context(), serverID) }()
				waitForCondition(t, func() bool {
					job, _ := m.GetJob(id)
					return job.Message == "Server deletion is waiting for operation recovery"
				})
				resolved.Store(true)
				require.NoError(t, awaitJobEvent(t, result))
			}
			require.Equal(t, map[string]any{"deleted": true}, waitForStatus(t, m, id, StatusCompleted).Result)
			require.EqualValues(t, 1, executions.Load())
			if action == "reconcile" {
				require.EqualValues(t, 1, recoveries.Load())
			}
		})
	}
}

func TestRetrySafeRecoveryReplayIsBounded(t *testing.T) {
	serverID := uuid.NewString()
	m := jobManager(t, 1, nil)
	m.SetCallbackRetryInterval(time.Millisecond)
	path := filepath.Join(t.TempDir(), "jobs.json")
	require.NoError(t, m.SetStatePath(path))
	var executions, recoveries atomic.Int64
	registerLifecycleJob(m, "recoverable", func(ctx context.Context, r ProgressReporter) (any, error) {
		executions.Add(1)
		now := time.Now().UTC()
		return interruptedOperation(&OperationCheckpoint{
			Version: operationCheckpointVersion, Kind: OperationRusticPrune, Phase: OperationPrepared,
			PreparedAt: now, UpdatedAt: now, Prune: &RusticPruneEvidence{ServerID: serverID, Adapter: "rustic_s3"},
		})(ctx, r)
	}, func(c *OperationCheckpoint) RecoveryDecision {
		recoveries.Add(1)
		if c == nil || c.Prune == nil {
			return RecoveryDecision{Disposition: RecoveryFailed, Reason: "missing prune evidence"}
		}
		return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "prune did not commit"}
	})
	m.Start()
	id := submitJob(t, m, "recoverable", serverID, "")
	snapshot := waitForStatus(t, m, id, StatusFailed)
	require.EqualValues(t, maxRecoveryReplayAttempts+1, executions.Load())
	require.EqualValues(t, maxRecoveryReplayAttempts+1, recoveries.Load())
	require.Contains(t, snapshot.Error, "automatic recovery replay limit reached after 3 attempts")
	require.Contains(t, snapshot.Error, "submit a new job")
	state := readJobState(t, path)
	require.Len(t, state.Jobs, 1)
	require.Equal(t, maxRecoveryReplayAttempts, state.Jobs[0].RecoveryReplayAttempts)
	require.Nil(t, state.Jobs[0].RecoveryRetryNotBefore)
	require.Nil(t, state.Jobs[0].Operation)
}
