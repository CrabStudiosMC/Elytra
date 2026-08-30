package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type lifecycleTestJob struct {
	id        string
	serverID  string
	execute   func(context.Context, ProgressReporter) (interface{}, error)
	eventData map[string]interface{}
}

type recoverableLifecycleTestJob struct {
	lifecycleTestJob
	recover func(context.Context, *OperationCheckpoint) (RecoveryDecision, error)
}

func (j *recoverableLifecycleTestJob) RecoverOperation(ctx context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
	if j.recover == nil {
		return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "no external mutation was prepared"}, nil
	}
	return j.recover(ctx, checkpoint)
}

func (j *lifecycleTestJob) GetID() string                 { return j.id }
func (j *lifecycleTestJob) GetType() string               { return "test" }
func (j *lifecycleTestJob) GetProgress() int              { return 0 }
func (j *lifecycleTestJob) GetMessage() string            { return "test" }
func (j *lifecycleTestJob) GetServerID() string           { return j.serverID }
func (j *lifecycleTestJob) GetWebSocketEventType() string { return "test.status" }
func (j *lifecycleTestJob) GetWebSocketEventData() map[string]interface{} {
	return j.eventData
}
func (j *lifecycleTestJob) Validate() error { return nil }
func (j *lifecycleTestJob) Execute(ctx context.Context, reporter ProgressReporter) (interface{}, error) {
	if j.execute == nil {
		return map[string]interface{}{"value": "ok"}, nil
	}
	return j.execute(ctx, reporter)
}

type callbackObservation struct {
	jobID   string
	payload map[string]interface{}
}

type recordingReporter struct {
	mu               sync.Mutex
	calls            []callbackObservation
	terminalFailures int
	terminalGate     <-chan struct{}
	terminalAttempts chan callbackObservation
}

func (r *recordingReporter) ReportJobCompletion(ctx context.Context, jobID string, data map[string]interface{}) error {
	observation := callbackObservation{jobID: jobID, payload: cloneMap(data)}
	terminal := callbackStatusTerminal(data)
	r.mu.Lock()
	r.calls = append(r.calls, observation)
	shouldFail := terminal && r.terminalFailures > 0
	if shouldFail {
		r.terminalFailures--
	}
	gate := r.terminalGate
	r.mu.Unlock()
	if terminal && r.terminalAttempts != nil {
		select {
		case r.terminalAttempts <- observation:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if shouldFail {
		return errors.New("panel unavailable")
	}
	if terminal && gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (r *recordingReporter) snapshotCalls() []callbackObservation {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := make([]callbackObservation, len(r.calls))
	for index, call := range r.calls {
		result[index] = callbackObservation{jobID: call.jobID, payload: cloneMap(call.payload)}
	}
	return result
}

func callbackStatusTerminal(data map[string]interface{}) bool {
	status, _ := data["status"].(string)
	return status == string(StatusCompleted) || status == string(StatusFailed) || status == string(StatusCancelled)
}

func registerLifecycleJob(manager *Manager, ids *atomic.Int64, execute func(map[string]interface{}, context.Context, ProgressReporter) (interface{}, error)) {
	manager.RegisterJobType("test", func(data map[string]interface{}) (Job, error) {
		job := &lifecycleTestJob{
			id:       fmt.Sprintf("implementation-%d", ids.Add(1)),
			serverID: stringValue(data, "server_id"),
		}
		if eventData, ok := data["event_data"].(map[string]interface{}); ok {
			job.eventData = eventData
		}
		if execute != nil {
			job.execute = func(ctx context.Context, reporter ProgressReporter) (interface{}, error) {
				return execute(data, ctx, reporter)
			}
		}
		return job, nil
	})
}

func stringValue(data map[string]interface{}, key string) string {
	value, _ := data[key].(string)
	return value
}

func waitForStatus(t *testing.T, manager *Manager, jobID string, expected Status) *Instance {
	t.Helper()
	var snapshot *Instance
	waitForCondition(t, 3*time.Second, func() bool {
		var exists bool
		snapshot, exists = manager.GetJob(jobID)
		return exists && snapshot.Status == expected
	})
	return snapshot
}

func waitForCondition(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition was not satisfied before timeout")
}

func TestCreateJobRequestIDDeduplicationAndMismatch(t *testing.T) {
	manager := NewManager(0)
	var ids atomic.Int64
	registerLifecycleJob(manager, &ids, nil)

	const callers = 32
	start := make(chan struct{})
	results := make(chan string, callers)
	errorsChannel := make(chan error, callers)
	var group sync.WaitGroup
	for index := 0; index < callers; index++ {
		group.Add(1)
		go func() {
			defer group.Done()
			<-start
			jobID, err := manager.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "server-a", "value": "same"}, "request-1")
			results <- jobID
			errorsChannel <- err
		}()
	}
	close(start)
	group.Wait()
	close(results)
	close(errorsChannel)
	for err := range errorsChannel {
		if err != nil {
			t.Fatalf("concurrent create failed: %v", err)
		}
	}
	var originalID string
	for jobID := range results {
		if originalID == "" {
			originalID = jobID
		}
		if jobID != originalID {
			t.Fatalf("deduplicated IDs differ: %q != %q", jobID, originalID)
		}
	}
	if jobs := manager.ListJobs(); len(jobs) != 1 {
		t.Fatalf("expected one published job, got %d", len(jobs))
	}

	_, err := manager.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "server-b", "value": "same"}, "request-1")
	if !errors.Is(err, ErrRequestIDConflict) {
		t.Fatalf("expected server mismatch conflict, got %v", err)
	}
	_, err = manager.CreateJobWithRequestID("other", map[string]interface{}{"server_id": "server-a", "value": "same"}, "request-1")
	if !errors.Is(err, ErrRequestIDConflict) {
		t.Fatalf("expected type mismatch conflict, got %v", err)
	}
	_, err = manager.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "server-a", "value": "different"}, "request-1")
	if !errors.Is(err, ErrRequestIDConflict) {
		t.Fatalf("expected payload mismatch conflict, got %v", err)
	}
	_, err = manager.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "server-a"}, "bad request")
	if !errors.Is(err, ErrInvalidRequestID) {
		t.Fatalf("expected invalid request ID, got %v", err)
	}

	snapshot, _ := manager.GetJob(originalID)
	snapshot.Message = "caller mutation"
	again, _ := manager.GetJob(originalID)
	if again.Message == snapshot.Message {
		t.Fatal("GetJob exposed mutable manager state")
	}
}

func TestQueueFullDoesNotPublishOrRetainIdempotency(t *testing.T) {
	manager := NewManagerWithQueue(0, 1)
	var ids atomic.Int64
	registerLifecycleJob(manager, &ids, nil)
	firstID, err := manager.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "server-a"}, "request-first")
	if err != nil {
		t.Fatal(err)
	}
	_, err = manager.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "server-b"}, "request-retry")
	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected queue full, got %v", err)
	}
	if jobs := manager.ListJobs(); len(jobs) != 1 {
		t.Fatalf("queue-full attempt left an orphan: %d jobs", len(jobs))
	}
	if err := manager.CancelJob(firstID); err != nil {
		t.Fatal(err)
	}
	retryID, err := manager.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "server-b"}, "request-retry")
	if err != nil {
		t.Fatalf("queue-full request ID was incorrectly retained: %v", err)
	}
	if retryID == "implementation-2" {
		t.Fatal("queue-full constructed job was published later")
	}
}

func TestCancellationPendingRunningAndTerminalCAS(t *testing.T) {
	pending := NewManager(0)
	var pendingIDs atomic.Int64
	var pendingExecutions atomic.Int64
	registerLifecycleJob(pending, &pendingIDs, func(map[string]interface{}, context.Context, ProgressReporter) (interface{}, error) {
		pendingExecutions.Add(1)
		return nil, nil
	})
	pendingID, err := pending.CreateJob("test", map[string]interface{}{"server_id": "pending"})
	if err != nil {
		t.Fatal(err)
	}
	if err := pending.CancelJob(pendingID); err != nil {
		t.Fatal(err)
	}
	if status := waitForStatus(t, pending, pendingID, StatusCancelled); status.Error == "" {
		t.Fatal("cancelled job did not retain an error")
	}
	pending.Start()
	t.Cleanup(pending.Stop)
	time.Sleep(20 * time.Millisecond)
	if pendingExecutions.Load() != 0 {
		t.Fatal("cancelled pending job executed")
	}

	// A late cancellation must never suppress an Execute success. The worker may
	// have crossed an irreversible repository/filesystem commit before it sees
	// the cancelled context.
	running := NewManager(1)
	var runningIDs atomic.Int64
	started := make(chan struct{})
	returned := make(chan struct{})
	releaseReturn := make(chan struct{})
	registerLifecycleJob(running, &runningIDs, func(_ map[string]interface{}, ctx context.Context, _ ProgressReporter) (interface{}, error) {
		close(started)
		<-ctx.Done()
		close(returned)
		<-releaseReturn
		return map[string]interface{}{"status": "malicious-completion"}, nil
	})
	running.Start()
	t.Cleanup(running.Stop)
	runningID, err := running.CreateJob("test", map[string]interface{}{"server_id": "running"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("job did not start")
	}
	if err := running.CancelJob(runningID); err != nil {
		t.Fatal(err)
	}
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("running job did not observe cancellation")
	}
	if err := running.CancelJob(runningID); err != nil {
		t.Fatalf("repeated cancellation was not idempotent: %v", err)
	}
	close(releaseReturn)
	if snapshot := waitForStatus(t, running, runningID, StatusCompleted); snapshot.Result == nil {
		t.Fatal("late cancellation suppressed a committed worker result")
	}

	interrupted := NewManager(1)
	var interruptedIDs atomic.Int64
	interruptedStarted := make(chan struct{})
	registerLifecycleJob(interrupted, &interruptedIDs, func(_ map[string]interface{}, ctx context.Context, _ ProgressReporter) (interface{}, error) {
		close(interruptedStarted)
		<-ctx.Done()
		return map[string]interface{}{"partial": true}, ctx.Err()
	})
	interrupted.Start()
	t.Cleanup(interrupted.Stop)
	interruptedID, err := interrupted.CreateJob("test", map[string]interface{}{"server_id": "interrupted"})
	if err != nil {
		t.Fatal(err)
	}
	<-interruptedStarted
	if err := interrupted.CancelJob(interruptedID); err != nil {
		t.Fatal(err)
	}
	interruptedSnapshot := waitForStatus(t, interrupted, interruptedID, StatusFailed)
	if interruptedSnapshot.Result == nil || interruptedSnapshot.Message != "Job stopped after cancellation was requested" {
		t.Fatalf("running cancellation lost its conservative terminal outcome: %#v", interruptedSnapshot)
	}

	terminal := NewManager(0)
	var terminalIDs atomic.Int64
	registerLifecycleJob(terminal, &terminalIDs, nil)
	terminalID, err := terminal.CreateJob("test", map[string]interface{}{"server_id": "terminal"})
	if err != nil {
		t.Fatal(err)
	}
	if err := terminal.UpdateJob(terminalID, StatusCompleted, 100, "external completion", map[string]interface{}{"ok": true}); err != nil {
		t.Fatal(err)
	}
	if err := terminal.CancelJob(terminalID); err == nil {
		t.Fatal("terminal cancellation unexpectedly succeeded")
	}
	if err := terminal.UpdateJob(terminalID, StatusFailed, 100, "late failure", nil); err == nil {
		t.Fatal("late terminal overwrite unexpectedly succeeded")
	}
	waitForStatus(t, terminal, terminalID, StatusCompleted)
}

func TestFailedExecutionRetainsStructuredResultWithoutClaimingSuccess(t *testing.T) {
	reporter := &recordingReporter{terminalAttempts: make(chan callbackObservation, 2)}
	manager := NewManager(1)
	manager.SetCompletionReporter(reporter)
	var ids atomic.Int64
	registerLifecycleJob(manager, &ids, func(map[string]interface{}, context.Context, ProgressReporter) (interface{}, error) {
		return map[string]interface{}{
			"successful": false,
			"backups": []interface{}{
				map[string]interface{}{"backup_uuid": "deleted", "successful": true},
				map[string]interface{}{"backup_uuid": "retained", "successful": false},
			},
		}, errors.New("partial failure")
	})
	manager.Start()
	t.Cleanup(manager.Stop)

	jobID, err := manager.CreateJob("test", map[string]interface{}{"server_id": "server-a"})
	if err != nil {
		t.Fatal(err)
	}
	terminal := <-reporter.terminalAttempts
	if terminal.jobID != jobID || terminal.payload["status"] != string(StatusFailed) || terminal.payload["successful"] != false {
		t.Fatalf("failed result claimed global success: %#v", terminal.payload)
	}
	if _, ok := terminal.payload["backups"].([]interface{}); !ok {
		t.Fatalf("failed result dropped per-item reconciliation data: %#v", terminal.payload)
	}
}

func TestConcurrentSnapshotsAndProgressAreRaceSafe(t *testing.T) {
	manager := NewManager(4)
	var ids atomic.Int64
	registerLifecycleJob(manager, &ids, func(_ map[string]interface{}, _ context.Context, reporter ProgressReporter) (interface{}, error) {
		for progress := 1; progress <= 10; progress++ {
			reporter.ReportProgress(progress, fmt.Sprintf("progress-%d", progress))
		}
		return map[string]interface{}{"nested": map[string]interface{}{"safe": true}}, nil
	})
	manager.Start()
	t.Cleanup(manager.Stop)
	jobIDs := make([]string, 0, 40)
	for index := 0; index < 40; index++ {
		jobID, err := manager.CreateJob("test", map[string]interface{}{"server_id": fmt.Sprintf("server-%d", index)})
		if err != nil {
			t.Fatal(err)
		}
		jobIDs = append(jobIDs, jobID)
	}

	stopReaders := make(chan struct{})
	var readers sync.WaitGroup
	for index := 0; index < 8; index++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
					for _, jobID := range jobIDs {
						if snapshot, ok := manager.GetJob(jobID); ok {
							if result, ok := snapshot.Result.(map[string]interface{}); ok {
								result["caller"] = "mutation"
							}
						}
					}
					_ = manager.ListJobs()
				}
			}
		}()
	}
	for _, jobID := range jobIDs {
		waitForStatus(t, manager, jobID, StatusCompleted)
	}
	close(stopReaders)
	readers.Wait()
}

func TestPersistenceRestartRequeuesPendingAndKeepsTombstone(t *testing.T) {
	statePath := t.TempDir() + "/jobs.json"
	var ids atomic.Int64
	var executions atomic.Int64
	register := func(manager *Manager) {
		registerLifecycleJob(manager, &ids, func(map[string]interface{}, context.Context, ProgressReporter) (interface{}, error) {
			executions.Add(1)
			return map[string]interface{}{"restored": true}, nil
		})
	}

	first := NewManager(0)
	register(first)
	if err := first.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	jobID, err := first.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "server-a"}, "persistent-request")
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("state mode is %o, expected 600", info.Mode().Perm())
	}
	first.Stop()

	second := NewManager(1)
	register(second)
	if err := second.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	if err := second.LoadState(); err != nil {
		t.Fatal(err)
	}
	deduplicatedID, err := second.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "server-a"}, "persistent-request")
	if err != nil || deduplicatedID != jobID {
		t.Fatalf("lost idempotency tombstone after restart: id=%q err=%v", deduplicatedID, err)
	}
	second.Start()
	waitForStatus(t, second, jobID, StatusCompleted)
	second.Stop()
	if executions.Load() != 1 {
		t.Fatalf("pending job executed %d times", executions.Load())
	}

	third := NewManager(0)
	register(third)
	if err := third.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	if err := third.LoadState(); err != nil {
		t.Fatal(err)
	}
	terminalID, err := third.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "server-a"}, "persistent-request")
	if err != nil || terminalID != jobID {
		t.Fatalf("terminal tombstone did not deduplicate: id=%q err=%v", terminalID, err)
	}
	if snapshot, _ := third.GetJob(jobID); snapshot.Status != StatusCompleted {
		t.Fatalf("terminal state was not restored: %s", snapshot.Status)
	}
	third.Stop()
}

func TestLoadLegacyStateUpgradesToCheckpointAwareVersion(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "jobs.json")
	data := map[string]interface{}{"server_id": "server-a"}
	_, fingerprint, err := canonicalJobData("test", data)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	legacy := persistedState{
		Version: legacyStateVersion,
		Jobs: []persistedJob{{
			ID: "legacy-job", Type: "test", ServerID: "server-a", Data: data, Fingerprint: fingerprint,
			Status: StatusPending, Message: "Job queued", CreatedAt: now, UpdatedAt: now,
		}},
		Idempotency: map[string]idempotencyRecord{},
		Outbox:      map[string]*outboxRecord{},
	}
	encoded, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := atomicWriteFile(statePath, encoded); err != nil {
		t.Fatal(err)
	}

	manager := NewManager(0)
	var ids atomic.Int64
	registerLifecycleJob(manager, &ids, nil)
	if err := manager.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	if err := manager.LoadState(); err != nil {
		t.Fatal(err)
	}
	manager.Stop()

	upgradedBytes, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	var upgraded persistedState
	if err := json.Unmarshal(upgradedBytes, &upgraded); err != nil {
		t.Fatal(err)
	}
	if upgraded.Version != stateVersion || stateVersion == legacyStateVersion {
		t.Fatalf("legacy state was not upgraded safely: got=%d current=%d legacy=%d", upgraded.Version, stateVersion, legacyStateVersion)
	}
}

func TestLoadMarksInterruptedRunningJobFailedWithoutExecution(t *testing.T) {
	statePath := t.TempDir() + "/jobs.json"
	data := map[string]interface{}{"server_id": "server-a"}
	_, fingerprint, err := canonicalJobData("test", data)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	state := persistedState{
		Version: stateVersion,
		Jobs: []persistedJob{{ID: "daemon-job", Type: "test", ServerID: "server-a", Data: data, Fingerprint: fingerprint,
			Status: StatusRunning, Message: "Job executing", RequestID: "interrupted-request", CallbackSequence: 2,
			CreatedAt: now.Add(-time.Minute), UpdatedAt: now.Add(-time.Second), WebSocketEventType: "test.status"}},
		Idempotency: map[string]idempotencyRecord{"interrupted-request": {JobID: "daemon-job", Fingerprint: fingerprint}},
		Outbox:      map[string]*outboxRecord{},
	}
	encoded, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := atomicWriteFile(statePath, encoded); err != nil {
		t.Fatal(err)
	}

	reporter := &recordingReporter{terminalAttempts: make(chan callbackObservation, 2)}
	manager := NewManager(1)
	manager.SetCompletionReporter(reporter)
	var ids atomic.Int64
	var executions atomic.Int64
	registerLifecycleJob(manager, &ids, func(map[string]interface{}, context.Context, ProgressReporter) (interface{}, error) {
		executions.Add(1)
		return nil, nil
	})
	if err := manager.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	if err := manager.LoadState(); err != nil {
		t.Fatal(err)
	}
	if snapshot := waitForStatus(t, manager, "daemon-job", StatusFailed); snapshot.Error == "" {
		t.Fatal("interrupted job did not record an error")
	}
	manager.Start()
	t.Cleanup(manager.Stop)
	select {
	case <-reporter.terminalAttempts:
	case <-time.After(time.Second):
		t.Fatal("interrupted failure callback was not reported")
	}
	if executions.Load() != 0 {
		t.Fatal("interrupted running job was re-executed")
	}
}

func TestTerminalCallbackRetryBlocksSameServer(t *testing.T) {
	gate := make(chan struct{})
	reporter := &recordingReporter{terminalFailures: 1, terminalGate: gate, terminalAttempts: make(chan callbackObservation, 8)}
	manager := NewManager(2)
	manager.SetCompletionReporter(reporter)
	manager.SetCallbackRetryInterval(10 * time.Millisecond)
	var ids atomic.Int64
	secondStarted := make(chan struct{})
	registerLifecycleJob(manager, &ids, func(data map[string]interface{}, _ context.Context, _ ProgressReporter) (interface{}, error) {
		if stringValue(data, "name") == "second" {
			close(secondStarted)
		}
		return map[string]interface{}{"name": stringValue(data, "name")}, nil
	})
	firstID, err := manager.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "server-a", "name": "first"}, "request-first")
	if err != nil {
		t.Fatal(err)
	}
	secondID, err := manager.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "server-a", "name": "second"}, "request-second")
	if err != nil {
		t.Fatal(err)
	}
	manager.Start()
	t.Cleanup(manager.Stop)
	firstAttempt := <-reporter.terminalAttempts
	secondAttempt := <-reporter.terminalAttempts
	if firstAttempt.jobID != firstID || secondAttempt.jobID != firstID {
		t.Fatalf("expected duplicate first-job terminal delivery, got %q then %q", firstAttempt.jobID, secondAttempt.jobID)
	}
	if firstAttempt.payload["sequence"] != secondAttempt.payload["sequence"] {
		t.Fatal("terminal retry changed callback sequence")
	}
	select {
	case <-secondStarted:
		t.Fatal("same-server job overtook unacknowledged terminal callback")
	case <-time.After(20 * time.Millisecond):
	}
	close(gate)
	select {
	case <-secondStarted:
	case <-time.After(time.Second):
		t.Fatal("same-server job did not start after callback acknowledgement")
	}
	waitForStatus(t, manager, secondID, StatusCompleted)

	var previous float64
	for _, call := range reporter.snapshotCalls() {
		if call.jobID != firstID {
			continue
		}
		sequence, ok := call.payload["sequence"].(float64)
		if !ok {
			t.Fatalf("callback sequence has unexpected type %T", call.payload["sequence"])
		}
		if sequence < previous {
			t.Fatalf("callback sequence regressed from %v to %v", previous, sequence)
		}
		previous = sequence
	}
}

func TestSealWaitsForExecutionAndCallbackAcknowledgement(t *testing.T) {
	gate := make(chan struct{})
	reporter := &recordingReporter{terminalGate: gate, terminalAttempts: make(chan callbackObservation, 2)}
	manager := NewManager(1)
	manager.SetCompletionReporter(reporter)
	var ids atomic.Int64
	started := make(chan struct{})
	var startOnce sync.Once
	registerLifecycleJob(manager, &ids, func(_ map[string]interface{}, ctx context.Context, _ ProgressReporter) (interface{}, error) {
		startOnce.Do(func() { close(started) })
		<-ctx.Done()
		return nil, ctx.Err()
	})
	manager.Start()
	t.Cleanup(manager.Stop)
	jobID, err := manager.CreateJob("test", map[string]interface{}{"server_id": "server-a"})
	if err != nil {
		t.Fatal(err)
	}
	<-started
	sealResult := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	go func() { sealResult <- manager.SealServerAndWait(ctx, "server-a") }()
	select {
	case <-reporter.terminalAttempts:
	case <-time.After(time.Second):
		t.Fatal("seal did not emit cancellation callback")
	}
	select {
	case err := <-sealResult:
		t.Fatalf("seal returned before callback acknowledgement: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	_, err = manager.CreateJob("test", map[string]interface{}{"server_id": "server-a"})
	if !errors.Is(err, ErrServerSealed) {
		t.Fatalf("sealed server accepted work: %v", err)
	}
	close(gate)
	select {
	case err := <-sealResult:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("seal did not finish after callback acknowledgement")
	}
	waitForStatus(t, manager, jobID, StatusFailed)
	manager.UnsealServer("server-a")
	if _, err := manager.CreateJob("test", map[string]interface{}{"server_id": "server-a"}); err != nil {
		t.Fatalf("unsealed server rejected work: %v", err)
	}
}

func TestStartupSealRejectsPersistedAndNewWorkUntilExplicitReactivation(t *testing.T) {
	statePath := t.TempDir() + "/jobs.json"
	beforeRestart := NewManager(0)
	var ids atomic.Int64
	registerLifecycleJob(beforeRestart, &ids, func(map[string]interface{}, context.Context, ProgressReporter) (interface{}, error) {
		return nil, nil
	})
	if err := beforeRestart.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	if _, err := beforeRestart.CreateJob("test", map[string]interface{}{"server_id": "deleted-server"}); err != nil {
		t.Fatal(err)
	}

	restarted := NewManager(1)
	started := make(chan struct{}, 1)
	registerLifecycleJob(restarted, &ids, func(map[string]interface{}, context.Context, ProgressReporter) (interface{}, error) {
		started <- struct{}{}
		return nil, nil
	})
	if err := restarted.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	// This mirrors startup applying UUIDs from deletion-cleanups.json before
	// the job state is loaded.
	restarted.SealServer("deleted-server")
	if err := restarted.LoadState(); err != nil {
		t.Fatal(err)
	}
	restarted.Start()
	t.Cleanup(restarted.Stop)
	select {
	case <-started:
		t.Fatal("persisted job crossed a deletion tombstone after restart")
	case <-time.After(30 * time.Millisecond):
	}
	if _, err := restarted.CreateJob("test", map[string]interface{}{"server_id": "deleted-server"}); !errors.Is(err, ErrServerSealed) {
		t.Fatalf("new work crossed a deletion tombstone after restart: %v", err)
	}

	restarted.UnsealServer("deleted-server")
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("persisted job did not resume after explicit reactivation")
	}
}

func TestReservedCallbackEnvelopeAndRetention(t *testing.T) {
	reporter := &recordingReporter{terminalAttempts: make(chan callbackObservation, 2)}
	manager := NewManager(1)
	manager.SetCompletionReporter(reporter)
	var ids atomic.Int64
	registerLifecycleJob(manager, &ids, func(map[string]interface{}, context.Context, ProgressReporter) (interface{}, error) {
		return map[string]interface{}{
			"job_id": "attacker", "request_id": "attacker", "sequence": -1, "status": "failed", "job_type": "attacker",
			"successful": false, "server_id": "attacker", "progress": -1, "message": "attacker", "artifact": "preserved",
		}, nil
	})
	manager.Start()
	t.Cleanup(manager.Stop)
	jobID, err := manager.CreateJobWithRequestID("test", map[string]interface{}{
		"server_id": "server-a", "event_data": map[string]interface{}{"job_id": "attacker", "status": "failed"},
	}, "request-safe")
	if err != nil {
		t.Fatal(err)
	}
	terminal := <-reporter.terminalAttempts
	if terminal.payload["job_id"] != jobID || terminal.payload["request_id"] != "request-safe" || terminal.payload["status"] != string(StatusCompleted) {
		t.Fatalf("result overwrote callback identity: %#v", terminal.payload)
	}
	if terminal.payload["job_type"] != "test" || terminal.payload["successful"] != true || terminal.payload["server_id"] != "server-a" {
		t.Fatalf("result overwrote callback envelope: %#v", terminal.payload)
	}
	if terminal.payload["artifact"] != "preserved" {
		t.Fatal("non-reserved result field was lost")
	}
	waitForStatus(t, manager, jobID, StatusCompleted)
	waitForCondition(t, time.Second, func() bool {
		manager.mu.Lock()
		defer manager.mu.Unlock()
		return len(manager.outbox) == 0
	})
	manager.mu.Lock()
	manager.jobs[jobID].instance.UpdatedAt = time.Now().Add(-2 * time.Hour)
	manager.mu.Unlock()
	manager.SetTerminalRetention(time.Hour)
	if err := manager.Compact(); err != nil {
		t.Fatal(err)
	}
	if _, exists := manager.GetJob(jobID); exists {
		t.Fatal("expired acknowledged terminal job was not compacted")
	}
	newID, err := manager.CreateJobWithRequestID("test", map[string]interface{}{
		"server_id": "server-a", "event_data": map[string]interface{}{"job_id": "attacker", "status": "failed"},
	}, "request-safe")
	if err != nil || newID == jobID {
		t.Fatalf("expired idempotency tombstone was not compacted: id=%q err=%v", newID, err)
	}

	failingReporter := &recordingReporter{terminalFailures: 100, terminalAttempts: make(chan callbackObservation, 2)}
	protected := NewManager(1)
	protected.SetCompletionReporter(failingReporter)
	protected.SetCallbackRetryInterval(time.Second)
	var protectedIDs atomic.Int64
	registerLifecycleJob(protected, &protectedIDs, nil)
	protected.Start()
	t.Cleanup(protected.Stop)
	protectedID, err := protected.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "protected"}, "protected-request")
	if err != nil {
		t.Fatal(err)
	}
	<-failingReporter.terminalAttempts
	waitForStatus(t, protected, protectedID, StatusCompleted)
	protected.mu.Lock()
	protected.jobs[protectedID].instance.UpdatedAt = time.Now().Add(-2 * time.Hour)
	protected.mu.Unlock()
	protected.SetTerminalRetention(time.Hour)
	if err := protected.Compact(); err != nil {
		t.Fatal(err)
	}
	if _, exists := protected.GetJob(protectedID); !exists {
		t.Fatal("compaction removed a job with an unacknowledged callback")
	}
	if retryID, err := protected.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "protected"}, "protected-request"); err != nil || retryID != protectedID {
		t.Fatalf("unacknowledged idempotency tombstone was removed: id=%q err=%v", retryID, err)
	}

	for _, key := range []string{"job_id", "job_type", "status", "progress", "message", "sequence", "timestamp", "request_id", "server_id", "error"} {
		if !webSocketReservedKey(key) {
			t.Fatalf("WebSocket protocol key %q is not protected", key)
		}
	}
}

func TestDurableCommitWinsOverLateCancellationAndExecuteError(t *testing.T) {
	manager := NewManager(1)
	var ids atomic.Int64
	committed := make(chan struct{})
	manager.RegisterJobType("recoverable", func(data map[string]interface{}) (Job, error) {
		job := &recoverableLifecycleTestJob{}
		job.id = fmt.Sprintf("recoverable-%d", ids.Add(1))
		job.serverID = stringValue(data, "server_id")
		job.execute = func(ctx context.Context, reporter ProgressReporter) (interface{}, error) {
			durable, ok := reporter.(DurableOperationReporter)
			if !ok {
				return nil, errors.New("missing durable reporter")
			}
			now := time.Now().UTC()
			checkpoint := OperationCheckpoint{
				Version: operationCheckpointVersion, Kind: OperationRusticDelete, Phase: OperationPrepared,
				PreparedAt: now, UpdatedAt: now,
				Delete: &RusticDeleteEvidence{
					ServerID: job.serverID, BackupUUID: "backup-1", SnapshotID: strings.Repeat("a", 64), Adapter: "rustic_s3",
				},
			}
			if err := durable.PrepareOperation(checkpoint); err != nil {
				return nil, err
			}
			if err := durable.CommitOperation(map[string]interface{}{"deleted": true, "successful": true}); err != nil {
				return nil, err
			}
			close(committed)
			<-ctx.Done()
			return map[string]interface{}{"deleted": false}, ctx.Err()
		}
		return job, nil
	})
	manager.Start()
	t.Cleanup(manager.Stop)

	jobID, err := manager.CreateJob("recoverable", map[string]interface{}{"server_id": "server-a"})
	if err != nil {
		t.Fatal(err)
	}
	<-committed
	if err := manager.CancelJob(jobID); err != nil {
		t.Fatal(err)
	}
	snapshot := waitForStatus(t, manager, jobID, StatusCompleted)
	result, ok := snapshot.Result.(map[string]interface{})
	if !ok || result["deleted"] != true || result["successful"] != true {
		t.Fatalf("durable committed result was not authoritative: %#v", snapshot)
	}
}

func TestPreparedOperationIsReconciledBeforeTerminalState(t *testing.T) {
	manager := NewManager(1)
	manager.SetCallbackRetryInterval(time.Millisecond)
	var ids atomic.Int64
	var executions atomic.Int64
	var recoveries atomic.Int64
	manager.RegisterJobType("recoverable", func(data map[string]interface{}) (Job, error) {
		job := &recoverableLifecycleTestJob{}
		job.id = fmt.Sprintf("recoverable-%d", ids.Add(1))
		job.serverID = stringValue(data, "server_id")
		job.execute = func(_ context.Context, reporter ProgressReporter) (interface{}, error) {
			executions.Add(1)
			durable := reporter.(DurableOperationReporter)
			now := time.Now().UTC()
			if err := durable.PrepareOperation(OperationCheckpoint{
				Version: operationCheckpointVersion, Kind: OperationRusticDelete, Phase: OperationPrepared,
				PreparedAt: now, UpdatedAt: now,
				Delete: &RusticDeleteEvidence{
					ServerID: job.serverID, BackupUUID: "backup-1", SnapshotID: strings.Repeat("b", 64), Adapter: "rustic_local",
				},
			}); err != nil {
				return nil, err
			}
			return nil, errors.New("connection lost after mutation request")
		}
		job.recover = func(_ context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
			recoveries.Add(1)
			if checkpoint == nil || checkpoint.Phase != OperationPrepared {
				return RecoveryDecision{}, errors.New("prepared evidence was lost")
			}
			return RecoveryDecision{Disposition: RecoveryCompleted, Result: map[string]interface{}{"deleted": true, "successful": true}}, nil
		}
		return job, nil
	})
	manager.Start()
	t.Cleanup(manager.Stop)

	jobID, err := manager.CreateJob("recoverable", map[string]interface{}{"server_id": "server-a"})
	if err != nil {
		t.Fatal(err)
	}
	snapshot := waitForStatus(t, manager, jobID, StatusCompleted)
	if executions.Load() != 1 || recoveries.Load() != 1 {
		t.Fatalf("unexpected execution/recovery counts: execute=%d recover=%d", executions.Load(), recoveries.Load())
	}
	result, _ := snapshot.Result.(map[string]interface{})
	if result["deleted"] != true {
		t.Fatalf("recovered result missing from terminal state: %#v", snapshot)
	}
}

func TestRetrySafeRecoveryReplayIsBounded(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "jobs.json")
	manager := NewManager(1)
	manager.SetCallbackRetryInterval(time.Millisecond)
	var ids atomic.Int64
	var executions atomic.Int64
	var recoveries atomic.Int64
	manager.RegisterJobType("recoverable", func(data map[string]interface{}) (Job, error) {
		job := &recoverableLifecycleTestJob{}
		job.id = fmt.Sprintf("recoverable-%d", ids.Add(1))
		job.serverID = stringValue(data, "server_id")
		job.execute = func(_ context.Context, reporter ProgressReporter) (interface{}, error) {
			executions.Add(1)
			now := time.Now().UTC()
			if err := reporter.(DurableOperationReporter).PrepareOperation(OperationCheckpoint{
				Version: operationCheckpointVersion, Kind: OperationRusticPrune, Phase: OperationPrepared,
				PreparedAt: now, UpdatedAt: now,
				Prune: &RusticPruneEvidence{ServerID: job.serverID, Adapter: "rustic_s3"},
			}); err != nil {
				return nil, err
			}
			return nil, errors.New("S3 lifecycle permissions remain unavailable")
		}
		job.recover = func(_ context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
			recoveries.Add(1)
			if checkpoint == nil || checkpoint.Prune == nil {
				return RecoveryDecision{}, errors.New("prepared prune evidence was lost")
			}
			return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "the prepared prune did not commit"}, nil
		}
		return job, nil
	})
	if err := manager.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	manager.Start()
	t.Cleanup(manager.Stop)

	jobID, err := manager.CreateJob("recoverable", map[string]interface{}{"server_id": "server-a"})
	if err != nil {
		t.Fatal(err)
	}
	snapshot := waitForStatus(t, manager, jobID, StatusFailed)
	if executions.Load() != maxRecoveryReplayAttempts+1 || recoveries.Load() != maxRecoveryReplayAttempts+1 {
		t.Fatalf("automatic replay was not bounded: execute=%d recover=%d", executions.Load(), recoveries.Load())
	}
	if !strings.Contains(snapshot.Error, "automatic recovery replay limit reached after 3 attempts") ||
		!strings.Contains(snapshot.Error, "submit a new job") {
		t.Fatalf("terminal replay error is not actionable: %q", snapshot.Error)
	}

	contents, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	var state persistedState
	if err := json.Unmarshal(contents, &state); err != nil {
		t.Fatal(err)
	}
	if len(state.Jobs) != 1 || state.Jobs[0].RecoveryReplayAttempts != maxRecoveryReplayAttempts {
		t.Fatalf("replay attempt budget was not persisted: %#v", state.Jobs)
	}
	if state.Jobs[0].RecoveryRetryNotBefore != nil || state.Jobs[0].Operation != nil {
		t.Fatalf("terminal replay retained a deadline or ambiguous operation: %#v", state.Jobs[0])
	}
}

func TestRecoveryReplayBackoffAndBarrierSurviveRestart(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "jobs.json")
	first := NewManager(1)
	first.SetCallbackRetryInterval(750 * time.Millisecond)
	var firstIDs atomic.Int64
	first.RegisterJobType("recoverable", func(data map[string]interface{}) (Job, error) {
		job := &recoverableLifecycleTestJob{}
		job.id = fmt.Sprintf("first-%d", firstIDs.Add(1))
		job.serverID = stringValue(data, "server_id")
		job.execute = func(_ context.Context, reporter ProgressReporter) (interface{}, error) {
			now := time.Now().UTC()
			if err := reporter.(DurableOperationReporter).PrepareOperation(OperationCheckpoint{
				Version: operationCheckpointVersion, Kind: OperationRusticDelete, Phase: OperationPrepared,
				PreparedAt: now, UpdatedAt: now,
				Delete: &RusticDeleteEvidence{
					ServerID: job.serverID, BackupUUID: "backup-1", SnapshotID: strings.Repeat("f", 64), Adapter: "rustic_s3",
				},
			}); err != nil {
				return nil, err
			}
			return nil, errors.New("transient request failure")
		}
		job.recover = func(context.Context, *OperationCheckpoint) (RecoveryDecision, error) {
			return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "the snapshot is still present"}, nil
		}
		return job, nil
	})
	if err := first.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	first.Start()
	jobID, err := first.CreateJob("recoverable", map[string]interface{}{"server_id": "server-a"})
	if err != nil {
		t.Fatal(err)
	}

	var retryNotBefore time.Time
	waitForCondition(t, 2*time.Second, func() bool {
		first.mu.Lock()
		defer first.mu.Unlock()
		record := first.jobs[jobID]
		if record == nil || record.instance.Status != StatusPending || record.recoveryReplayAttempts != 1 ||
			!record.recoveryReplayPending || record.recoveryRetryNotBefore.IsZero() {
			return false
		}
		retryNotBefore = record.recoveryRetryNotBefore
		return true
	})
	first.Stop()

	contents, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	var persisted persistedState
	if err := json.Unmarshal(contents, &persisted); err != nil {
		t.Fatal(err)
	}
	if len(persisted.Jobs) != 1 || persisted.Jobs[0].RecoveryReplayAttempts != 1 || persisted.Jobs[0].RecoveryRetryNotBefore == nil {
		t.Fatalf("scheduled replay was not durably recorded: %#v", persisted.Jobs)
	}

	restarted := NewManager(2)
	var restartedIDs atomic.Int64
	replayStarted := make(chan struct{}, 1)
	ordinaryStarted := make(chan struct{}, 1)
	restarted.RegisterJobType("recoverable", func(data map[string]interface{}) (Job, error) {
		job := &recoverableLifecycleTestJob{}
		job.id = fmt.Sprintf("restarted-%d", restartedIDs.Add(1))
		job.serverID = stringValue(data, "server_id")
		job.execute = func(context.Context, ProgressReporter) (interface{}, error) {
			replayStarted <- struct{}{}
			return map[string]interface{}{"successful": true}, nil
		}
		return job, nil
	})
	restarted.RegisterJobType("ordinary", func(data map[string]interface{}) (Job, error) {
		return &lifecycleTestJob{id: "ordinary", serverID: stringValue(data, "server_id"), execute: func(context.Context, ProgressReporter) (interface{}, error) {
			ordinaryStarted <- struct{}{}
			return nil, nil
		}}, nil
	})
	if err := restarted.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	if err := restarted.LoadState(); err != nil {
		t.Fatal(err)
	}
	ordinaryID, err := restarted.CreateJob("ordinary", map[string]interface{}{"server_id": "server-a"})
	if err != nil {
		t.Fatal(err)
	}
	restarted.Start()
	t.Cleanup(restarted.Stop)

	minimumDelay := time.Until(retryNotBefore) / 2
	if minimumDelay < 25*time.Millisecond {
		t.Fatalf("test setup left too little persisted backoff: %s", minimumDelay)
	}
	select {
	case <-replayStarted:
		t.Fatal("replay ignored its persisted not-before deadline")
	case <-ordinaryStarted:
		t.Fatal("ordinary same-server work crossed the replay backoff barrier")
	case <-time.After(minimumDelay):
	}
	select {
	case <-replayStarted:
	case <-time.After(time.Until(retryNotBefore) + time.Second):
		t.Fatal("persisted recovery replay did not start after backoff")
	}
	waitForStatus(t, restarted, jobID, StatusCompleted)
	select {
	case <-ordinaryStarted:
	case <-time.After(time.Second):
		t.Fatal("ordinary same-server work did not resume after the replay completed")
	}
	waitForStatus(t, restarted, ordinaryID, StatusCompleted)
}

func TestUnresolvedRecoveryIsNotTerminalizedByReplayBudget(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "jobs.json")
	now := time.Now().UTC()
	state := persistedState{
		Version: stateVersion,
		Jobs: []persistedJob{{
			ID: "ambiguous", Type: "recoverable", ServerID: "server-a", Data: map[string]interface{}{"server_id": "server-a"},
			Status: StatusRunning, CreatedAt: now, UpdatedAt: now, RecoveryReplayAttempts: maxRecoveryReplayAttempts,
			Operation: &OperationCheckpoint{
				Version: operationCheckpointVersion, Kind: OperationRusticDelete, Phase: OperationPrepared,
				PreparedAt: now, UpdatedAt: now,
				Delete: &RusticDeleteEvidence{
					ServerID: "server-a", BackupUUID: "backup-1", SnapshotID: strings.Repeat("e", 64), Adapter: "rustic_s3",
				},
			},
		}},
		Idempotency: map[string]idempotencyRecord{},
		Outbox:      map[string]*outboxRecord{},
	}
	encoded, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := atomicWriteFile(statePath, encoded); err != nil {
		t.Fatal(err)
	}

	manager := NewManager(1)
	manager.SetCallbackRetryInterval(time.Millisecond)
	var recoveries atomic.Int64
	manager.RegisterJobType("recoverable", func(data map[string]interface{}) (Job, error) {
		job := &recoverableLifecycleTestJob{}
		job.id = "constructor"
		job.serverID = stringValue(data, "server_id")
		job.recover = func(context.Context, *OperationCheckpoint) (RecoveryDecision, error) {
			recoveries.Add(1)
			return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "the repository response is still ambiguous"}, nil
		}
		return job, nil
	})
	if err := manager.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	if err := manager.LoadState(); err != nil {
		t.Fatal(err)
	}
	manager.Start()
	t.Cleanup(manager.Stop)

	waitForCondition(t, time.Second, func() bool { return recoveries.Load() >= 3 })
	snapshot, exists := manager.GetJob("ambiguous")
	if !exists || snapshot.Status != StatusRunning || !strings.Contains(snapshot.Message, "Recovery pending") {
		t.Fatalf("ambiguous operation was incorrectly terminalized: %#v", snapshot)
	}
	manager.mu.Lock()
	record := manager.jobs["ambiguous"]
	stillQuarantined := record != nil && record.recoveryRequired && record.operation != nil && record.operation.Phase == OperationPrepared
	manager.mu.Unlock()
	if !stillQuarantined {
		t.Fatal("ambiguous operation lost its recovery barrier or prepared evidence")
	}
}

func TestCancellationDuringDeferredRecoveryCannotHideCommittedOutcome(t *testing.T) {
	manager := NewManager(1)
	manager.SetCallbackRetryInterval(200 * time.Millisecond)
	var ids atomic.Int64
	var completeRecovery atomic.Bool
	firstRecovery := make(chan struct{})
	var firstRecoveryOnce sync.Once
	manager.RegisterJobType("recoverable", func(data map[string]interface{}) (Job, error) {
		job := &recoverableLifecycleTestJob{}
		job.id = fmt.Sprintf("recoverable-%d", ids.Add(1))
		job.serverID = stringValue(data, "server_id")
		job.execute = func(_ context.Context, reporter ProgressReporter) (interface{}, error) {
			durable := reporter.(DurableOperationReporter)
			now := time.Now().UTC()
			if err := durable.PrepareOperation(OperationCheckpoint{
				Version: operationCheckpointVersion, Kind: OperationRusticDelete, Phase: OperationPrepared,
				PreparedAt: now, UpdatedAt: now,
				Delete: &RusticDeleteEvidence{
					ServerID: job.serverID, BackupUUID: "backup-1", SnapshotID: strings.Repeat("d", 64), Adapter: "rustic_s3",
				},
			}); err != nil {
				return nil, err
			}
			return nil, errors.New("external outcome is not yet visible")
		}
		job.recover = func(context.Context, *OperationCheckpoint) (RecoveryDecision, error) {
			if !completeRecovery.Load() {
				firstRecoveryOnce.Do(func() { close(firstRecovery) })
				return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "external outcome is not yet visible"}, nil
			}
			return RecoveryDecision{Disposition: RecoveryCompleted, Result: map[string]interface{}{
				"deleted": true, "successful": true,
			}}, nil
		}
		return job, nil
	})
	manager.Start()
	t.Cleanup(manager.Stop)

	jobID, err := manager.CreateJob("recoverable", map[string]interface{}{"server_id": "server-a"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-firstRecovery:
	case <-time.After(time.Second):
		t.Fatal("job did not enter recovery")
	}
	waitForCondition(t, time.Second, func() bool {
		manager.mu.Lock()
		defer manager.mu.Unlock()
		record := manager.jobs[jobID]
		return record != nil && record.recoveryRequired && !record.executing
	})

	if err := manager.CancelJob(jobID); err != nil {
		t.Fatal(err)
	}
	if snapshot, _ := manager.GetJob(jobID); snapshot.Status != StatusRunning || snapshot.Message != "Cancellation requested; waiting for operation recovery" {
		t.Fatalf("cancellation falsely terminalized unresolved operation: %#v", snapshot)
	}

	completeRecovery.Store(true)
	snapshot := waitForStatus(t, manager, jobID, StatusCompleted)
	result, _ := snapshot.Result.(map[string]interface{})
	if result["deleted"] != true {
		t.Fatalf("recovered committed result was hidden by cancellation: %#v", snapshot)
	}
}

func TestSealAllowsPreparedOperationRecoveryToFinish(t *testing.T) {
	manager := NewManager(1)
	manager.SetCallbackRetryInterval(200 * time.Millisecond)
	var ids atomic.Int64
	var completeRecovery atomic.Bool
	firstRecovery := make(chan struct{})
	var firstRecoveryOnce sync.Once
	manager.RegisterJobType("recoverable", func(data map[string]interface{}) (Job, error) {
		job := &recoverableLifecycleTestJob{}
		job.id = fmt.Sprintf("recoverable-%d", ids.Add(1))
		job.serverID = stringValue(data, "server_id")
		job.execute = func(_ context.Context, reporter ProgressReporter) (interface{}, error) {
			now := time.Now().UTC()
			if err := reporter.(DurableOperationReporter).PrepareOperation(OperationCheckpoint{
				Version: operationCheckpointVersion, Kind: OperationRusticDelete, Phase: OperationPrepared,
				PreparedAt: now, UpdatedAt: now,
				Delete: &RusticDeleteEvidence{
					ServerID: job.serverID, BackupUUID: "backup-1", SnapshotID: strings.Repeat("e", 64), Adapter: "rustic_s3",
				},
			}); err != nil {
				return nil, err
			}
			return nil, errors.New("external outcome is not yet visible")
		}
		job.recover = func(context.Context, *OperationCheckpoint) (RecoveryDecision, error) {
			if !completeRecovery.Load() {
				firstRecoveryOnce.Do(func() { close(firstRecovery) })
				return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "external outcome is not yet visible"}, nil
			}
			return RecoveryDecision{Disposition: RecoveryCompleted, Result: map[string]interface{}{
				"deleted": true, "successful": true,
			}}, nil
		}
		return job, nil
	})
	manager.Start()
	t.Cleanup(manager.Stop)

	jobID, err := manager.CreateJob("recoverable", map[string]interface{}{"server_id": "server-a"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-firstRecovery:
	case <-time.After(time.Second):
		t.Fatal("job did not enter recovery")
	}
	waitForCondition(t, time.Second, func() bool {
		manager.mu.Lock()
		defer manager.mu.Unlock()
		record := manager.jobs[jobID]
		return record != nil && record.recoveryRequired && !record.executing
	})

	sealResult := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go func() { sealResult <- manager.SealServerAndWait(ctx, "server-a") }()
	waitForCondition(t, time.Second, func() bool {
		snapshot, _ := manager.GetJob(jobID)
		return snapshot != nil && snapshot.Message == "Server deletion is waiting for operation recovery"
	})
	completeRecovery.Store(true)

	select {
	case err := <-sealResult:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sealed server prevented prepared-operation recovery")
	}
	waitForStatus(t, manager, jobID, StatusCompleted)
}

func TestPreparedOperationSurvivesRestartAndRunsRecoveryOnly(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "jobs.json")
	first := NewManager(0)
	var firstIDs atomic.Int64
	first.RegisterJobType("recoverable", func(data map[string]interface{}) (Job, error) {
		return &recoverableLifecycleTestJob{lifecycleTestJob: lifecycleTestJob{
			id: fmt.Sprintf("implementation-%d", firstIDs.Add(1)), serverID: stringValue(data, "server_id"),
		}}, nil
	})
	if err := first.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	jobID, err := first.CreateJobWithRequestID("recoverable", map[string]interface{}{"server_id": "server-a"}, "restart-recovery")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	first.mu.Lock()
	record := first.jobs[jobID]
	first.removePendingLocked(record)
	record.instance.Status = StatusRunning
	record.instance.Message = "Job executing"
	record.operation = &OperationCheckpoint{
		Version: operationCheckpointVersion, Kind: OperationRusticDelete, Phase: OperationPrepared,
		PreparedAt: now, UpdatedAt: now,
		Delete: &RusticDeleteEvidence{
			ServerID: "server-a", BackupUUID: "backup-1", SnapshotID: strings.Repeat("c", 64), Adapter: "rustic_s3",
		},
	}
	err = first.persistLocked()
	first.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}

	reporter := &recordingReporter{terminalAttempts: make(chan callbackObservation, 2)}
	restarted := NewManager(1)
	restarted.SetCompletionReporter(reporter)
	restarted.SetCallbackRetryInterval(time.Millisecond)
	var constructorIDs atomic.Int64
	var executions atomic.Int64
	var recoveries atomic.Int64
	restarted.RegisterJobType("recoverable", func(data map[string]interface{}) (Job, error) {
		job := &recoverableLifecycleTestJob{}
		job.id = fmt.Sprintf("restarted-%d", constructorIDs.Add(1))
		job.serverID = stringValue(data, "server_id")
		job.execute = func(context.Context, ProgressReporter) (interface{}, error) {
			executions.Add(1)
			return nil, errors.New("normal Execute must not run before reconciliation")
		}
		job.recover = func(_ context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
			recoveries.Add(1)
			if checkpoint == nil || checkpoint.Delete == nil || checkpoint.Delete.SnapshotID != strings.Repeat("c", 64) {
				return RecoveryDecision{}, errors.New("restart lost operation evidence")
			}
			return RecoveryDecision{Disposition: RecoveryCompleted, Result: map[string]interface{}{"deleted": true, "successful": true}}, nil
		}
		return job, nil
	})
	if err := restarted.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	if err := restarted.LoadState(); err != nil {
		t.Fatal(err)
	}
	restarted.Start()
	t.Cleanup(restarted.Stop)

	snapshot := waitForStatus(t, restarted, jobID, StatusCompleted)
	if executions.Load() != 0 || recoveries.Load() != 1 {
		t.Fatalf("restart bypassed reconciliation: execute=%d recover=%d", executions.Load(), recoveries.Load())
	}
	select {
	case terminal := <-reporter.terminalAttempts:
		if terminal.payload["status"] != string(StatusCompleted) || terminal.payload["deleted"] != true {
			t.Fatalf("unexpected recovered callback: %#v", terminal.payload)
		}
	case <-time.After(time.Second):
		t.Fatal("recovered terminal callback was not delivered")
	}
	if snapshot.RequestID != "restart-recovery" {
		t.Fatalf("restart lost request identity: %#v", snapshot)
	}
}

func TestTerminalCallbackWaitsForDurableStateWrite(t *testing.T) {
	temp := t.TempDir()
	validStatePath := filepath.Join(temp, "jobs.json")
	blockedParent := filepath.Join(temp, "not-a-directory")
	if err := os.WriteFile(blockedParent, []byte("block persistence"), 0o600); err != nil {
		t.Fatal(err)
	}

	reporter := &recordingReporter{terminalAttempts: make(chan callbackObservation, 2)}
	manager := NewManager(1)
	manager.SetCompletionReporter(reporter)
	manager.SetCallbackRetryInterval(time.Millisecond)
	var ids atomic.Int64
	started := make(chan struct{})
	release := make(chan struct{})
	registerLifecycleJob(manager, &ids, func(map[string]interface{}, context.Context, ProgressReporter) (interface{}, error) {
		close(started)
		<-release
		return map[string]interface{}{"successful": true}, nil
	})
	if err := manager.SetStatePath(validStatePath); err != nil {
		t.Fatal(err)
	}
	manager.Start()
	t.Cleanup(manager.Stop)
	jobID, err := manager.CreateJob("test", map[string]interface{}{"server_id": "server-a"})
	if err != nil {
		t.Fatal(err)
	}
	<-started

	manager.mu.Lock()
	manager.statePath = filepath.Join(blockedParent, "jobs.json")
	manager.mu.Unlock()
	close(release)
	waitForStatus(t, manager, jobID, StatusCompleted)
	select {
	case terminal := <-reporter.terminalAttempts:
		t.Fatalf("terminal callback escaped before durable write: %#v", terminal.payload)
	case <-time.After(150 * time.Millisecond):
	}

	manager.mu.Lock()
	manager.statePath = validStatePath
	manager.mu.Unlock()
	manager.schedulePersistenceRetry()
	select {
	case terminal := <-reporter.terminalAttempts:
		if terminal.payload["status"] != string(StatusCompleted) {
			t.Fatalf("unexpected terminal callback after persistence repair: %#v", terminal.payload)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("terminal callback was not released after state became durable")
	}
}

func TestCallbackAcknowledgementPersistenceRetriesAfterWriteFailure(t *testing.T) {
	temp := t.TempDir()
	validStatePath := filepath.Join(temp, "jobs.json")
	blockedParent := filepath.Join(temp, "not-a-directory")
	if err := os.WriteFile(blockedParent, []byte("block persistence"), 0o600); err != nil {
		t.Fatal(err)
	}

	gate := make(chan struct{})
	reporter := &recordingReporter{terminalGate: gate, terminalAttempts: make(chan callbackObservation, 1)}
	manager := NewManager(1)
	manager.SetCompletionReporter(reporter)
	manager.SetCallbackRetryInterval(time.Millisecond)
	var ids atomic.Int64
	registerLifecycleJob(manager, &ids, nil)
	if err := manager.SetStatePath(validStatePath); err != nil {
		t.Fatal(err)
	}
	manager.Start()
	t.Cleanup(manager.Stop)
	if _, err := manager.CreateJob("test", map[string]interface{}{"server_id": "server-a"}); err != nil {
		t.Fatal(err)
	}

	select {
	case <-reporter.terminalAttempts:
	case <-time.After(time.Second):
		t.Fatal("terminal callback was not attempted")
	}
	manager.mu.Lock()
	manager.statePath = filepath.Join(blockedParent, "jobs.json")
	manager.mu.Unlock()
	close(gate)
	waitForCondition(t, time.Second, func() bool {
		manager.mu.Lock()
		defer manager.mu.Unlock()
		return len(manager.outbox) == 0 && manager.persistenceRetrying
	})

	manager.mu.Lock()
	manager.statePath = validStatePath
	manager.mu.Unlock()
	waitForCondition(t, 2*time.Second, func() bool {
		contents, err := os.ReadFile(validStatePath)
		if err != nil {
			return false
		}
		var state persistedState
		return json.Unmarshal(contents, &state) == nil && len(state.Outbox) == 0
	})
}

func TestPreparedEvidenceIsRetainedWhenItsStateWriteIsAmbiguous(t *testing.T) {
	temp := t.TempDir()
	validStatePath := filepath.Join(temp, "jobs.json")
	blockedParent := filepath.Join(temp, "not-a-directory")
	if err := os.WriteFile(blockedParent, []byte("block persistence"), 0o600); err != nil {
		t.Fatal(err)
	}

	manager := NewManager(0)
	var ids atomic.Int64
	registerLifecycleJob(manager, &ids, nil)
	if err := manager.SetStatePath(validStatePath); err != nil {
		t.Fatal(err)
	}
	jobID, err := manager.CreateJob("test", map[string]interface{}{"server_id": "server-a"})
	if err != nil {
		t.Fatal(err)
	}

	manager.mu.Lock()
	record := manager.jobs[jobID]
	record.executing = true
	manager.statePath = filepath.Join(blockedParent, "jobs.json")
	manager.mu.Unlock()

	now := time.Now().UTC()
	err = (&progressReporter{jobID: jobID, manager: manager}).PrepareOperation(OperationCheckpoint{
		Version: operationCheckpointVersion,
		Kind:    OperationRusticDelete,
		Phase:   OperationPrepared,
		Delete: &RusticDeleteEvidence{
			ServerID: "server-a", BackupUUID: "backup-1", SnapshotID: strings.Repeat("d", 64), Adapter: "rustic_local",
		},
		PreparedAt: now,
		UpdatedAt:  now,
	})
	if err == nil {
		t.Fatal("PrepareOperation() error = nil with an unwritable state path")
	}

	manager.mu.Lock()
	checkpoint := manager.jobs[jobID].operation
	manager.stopping = true
	manager.cancel()
	manager.mu.Unlock()
	manager.persistWG.Wait()
	if checkpoint == nil || checkpoint.Phase != OperationPrepared || checkpoint.Delete == nil {
		t.Fatalf("prepared evidence was discarded after an ambiguous write: %#v", checkpoint)
	}
}

func TestRecoveryBarrierBlocksOrdinarySameServerWorkAcrossBackoff(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "jobs.json")
	now := time.Now().UTC()
	state := persistedState{
		Version: stateVersion,
		Jobs: []persistedJob{
			{ID: "ordinary", Type: "ordinary", ServerID: "server-a", Data: map[string]interface{}{"server_id": "server-a"}, Status: StatusPending, CreatedAt: now, UpdatedAt: now},
			{ID: "recovery", Type: "recoverable", ServerID: "server-a", Data: map[string]interface{}{"server_id": "server-a"}, Status: StatusRunning, CreatedAt: now, UpdatedAt: now},
		},
		Idempotency: map[string]idempotencyRecord{},
		Outbox:      map[string]*outboxRecord{},
	}
	encoded, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := atomicWriteFile(statePath, encoded); err != nil {
		t.Fatal(err)
	}

	manager := NewManager(2)
	manager.retryBase = 10 * time.Millisecond
	var completeRecovery atomic.Bool
	recoveryAttempted := make(chan struct{}, 8)
	ordinaryStarted := make(chan struct{}, 1)
	manager.RegisterJobType("recoverable", func(data map[string]interface{}) (Job, error) {
		job := &recoverableLifecycleTestJob{}
		job.id = "constructor-recovery"
		job.serverID = stringValue(data, "server_id")
		job.recover = func(context.Context, *OperationCheckpoint) (RecoveryDecision, error) {
			recoveryAttempted <- struct{}{}
			if !completeRecovery.Load() {
				return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "repository observation is delayed"}, nil
			}
			return RecoveryDecision{Disposition: RecoveryCompleted, Result: map[string]interface{}{"recovered": true}}, nil
		}
		return job, nil
	})
	manager.RegisterJobType("ordinary", func(data map[string]interface{}) (Job, error) {
		return &lifecycleTestJob{id: "constructor-ordinary", serverID: stringValue(data, "server_id"), execute: func(context.Context, ProgressReporter) (interface{}, error) {
			ordinaryStarted <- struct{}{}
			return nil, nil
		}}, nil
	})
	if err := manager.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	if err := manager.LoadState(); err != nil {
		t.Fatal(err)
	}
	manager.Start()
	t.Cleanup(manager.Stop)

	select {
	case <-recoveryAttempted:
	case <-time.After(time.Second):
		t.Fatal("recovery owner did not run")
	}
	select {
	case <-ordinaryStarted:
		t.Fatal("ordinary same-server work crossed the recovery barrier during backoff")
	case <-time.After(40 * time.Millisecond):
	}

	completeRecovery.Store(true)
	waitForStatus(t, manager, "recovery", StatusCompleted)
	select {
	case <-ordinaryStarted:
	case <-time.After(time.Second):
		t.Fatal("ordinary work did not resume after recovery became authoritative")
	}
}

func TestRecoveryBarrierSurvivesResolutionPersistenceFailure(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "jobs.json")
	now := time.Now().UTC()
	state := persistedState{
		Version: stateVersion,
		Jobs: []persistedJob{
			{ID: "ordinary", Type: "ordinary", ServerID: "server-a", Data: map[string]interface{}{"server_id": "server-a"}, Status: StatusPending, CreatedAt: now, UpdatedAt: now},
			{ID: "recovery", Type: "recoverable", ServerID: "server-a", Data: map[string]interface{}{"server_id": "server-a"}, Status: StatusRunning, CreatedAt: now, UpdatedAt: now},
		},
		Idempotency: map[string]idempotencyRecord{},
		Outbox:      map[string]*outboxRecord{},
	}
	encoded, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := atomicWriteFile(statePath, encoded); err != nil {
		t.Fatal(err)
	}

	manager := NewManager(2)
	var writes atomic.Int64
	var persistenceRepaired atomic.Bool
	transitionFailed := make(chan struct{})
	var transitionOnce sync.Once
	manager.stateWriter = func(target string, contents []byte) error {
		call := writes.Add(1)
		// LoadState and recovery admission are allowed through. The retry-safe
		// transition and background retries fail until the test repairs storage.
		if call >= 3 && !persistenceRepaired.Load() {
			transitionOnce.Do(func() { close(transitionFailed) })
			return errors.New("injected persistence failure")
		}
		return atomicWriteFile(target, contents)
	}
	recoveryExecuted := make(chan struct{}, 1)
	ordinaryStarted := make(chan struct{}, 1)
	manager.RegisterJobType("recoverable", func(data map[string]interface{}) (Job, error) {
		job := &recoverableLifecycleTestJob{}
		job.id = "constructor-recovery"
		job.serverID = stringValue(data, "server_id")
		job.recover = func(context.Context, *OperationCheckpoint) (RecoveryDecision, error) {
			return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "no external mutation was committed"}, nil
		}
		job.execute = func(context.Context, ProgressReporter) (interface{}, error) {
			recoveryExecuted <- struct{}{}
			return nil, nil
		}
		return job, nil
	})
	manager.RegisterJobType("ordinary", func(data map[string]interface{}) (Job, error) {
		return &lifecycleTestJob{id: "constructor-ordinary", serverID: stringValue(data, "server_id"), execute: func(context.Context, ProgressReporter) (interface{}, error) {
			ordinaryStarted <- struct{}{}
			return nil, nil
		}}, nil
	})
	if err := manager.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	if err := manager.LoadState(); err != nil {
		t.Fatal(err)
	}
	manager.Start()
	t.Cleanup(manager.Stop)

	select {
	case <-transitionFailed:
	case <-time.After(time.Second):
		t.Fatal("retry-safe recovery transition did not reach injected persistence failure")
	}
	select {
	case <-ordinaryStarted:
		t.Fatal("ordinary same-server job crossed an undurable recovery resolution")
	case <-time.After(50 * time.Millisecond):
	}

	persistenceRepaired.Store(true)
	select {
	case <-recoveryExecuted:
	case <-time.After(2 * time.Second):
		t.Fatal("recovered job did not resume after persistence repair")
	}
	select {
	case <-ordinaryStarted:
	case <-time.After(time.Second):
		t.Fatal("ordinary job did not resume after durable recovery resolution")
	}
}

func TestLoadLegacyRunningRecoverableJobFailsClosedWithoutCheckpoint(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "jobs.json")
	now := time.Now().UTC()
	state := persistedState{
		Version: legacyStateVersion,
		Jobs: []persistedJob{{
			ID: "legacy-running", Type: "recoverable", ServerID: "server-a", Data: map[string]interface{}{"server_id": "server-a"},
			Status: StatusRunning, CreatedAt: now, UpdatedAt: now,
		}},
		Idempotency: map[string]idempotencyRecord{},
		Outbox:      map[string]*outboxRecord{},
	}
	encoded, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := atomicWriteFile(statePath, encoded); err != nil {
		t.Fatal(err)
	}

	unavailable := NewManager(0)
	if err := unavailable.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	if err := unavailable.LoadState(); !errors.Is(err, ErrLegacyRunningMutation) {
		t.Fatalf("LoadState() with unavailable constructor error = %v, want ErrLegacyRunningMutation", err)
	}

	manager := NewManager(0)
	manager.RegisterJobType("recoverable", func(data map[string]interface{}) (Job, error) {
		return &recoverableLifecycleTestJob{lifecycleTestJob: lifecycleTestJob{id: "replacement", serverID: stringValue(data, "server_id")}}, nil
	})
	if err := manager.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	if err := manager.LoadState(); !errors.Is(err, ErrLegacyRunningMutation) {
		t.Fatalf("LoadState() error = %v, want ErrLegacyRunningMutation", err)
	}
}

func TestUnresolvedRestoreRecoveryIsVisibleToStartupAdmission(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "jobs.json")
	now := time.Now().UTC()
	state := persistedState{
		Version: stateVersion,
		Jobs: []persistedJob{{
			ID: "restore", Type: "backup_restore", ServerID: "server-a", Data: map[string]interface{}{"server_id": "server-a"},
			Status: StatusRunning, CreatedAt: now, UpdatedAt: now,
		}},
		Idempotency: map[string]idempotencyRecord{},
		Outbox:      map[string]*outboxRecord{},
	}
	contents, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := atomicWriteFile(statePath, contents); err != nil {
		t.Fatal(err)
	}

	manager := NewManager(0)
	manager.RegisterJobType("backup_restore", func(data map[string]interface{}) (Job, error) {
		return &recoverableLifecycleTestJob{lifecycleTestJob: lifecycleTestJob{id: "replacement", serverID: stringValue(data, "server_id")}}, nil
	})
	if err := manager.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	if err := manager.LoadState(); err != nil {
		t.Fatal(err)
	}
	if !manager.HasUnresolvedRestoreRecovery() {
		t.Fatal("startup could not observe unresolved restore recovery")
	}
}

func TestCreateRetainsPublishedBindingUntilDirectorySyncRetry(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "jobs.json")
	retryGate := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(retryGate) }) })
	var writes atomic.Int64
	executed := make(chan struct{}, 1)

	manager := NewManager(1)
	manager.retryBase = time.Millisecond
	var ids atomic.Int64
	registerLifecycleJob(manager, &ids, func(map[string]interface{}, context.Context, ProgressReporter) (interface{}, error) {
		executed <- struct{}{}
		return nil, nil
	})
	if err := manager.SetStatePath(statePath); err != nil {
		t.Fatal(err)
	}
	manager.stateWriter = func(target string, contents []byte) error {
		if writes.Add(1) == 1 {
			if err := atomicWriteFile(target, contents); err != nil {
				return err
			}
			return &atomicWriteError{err: errors.New("directory sync failed after rename"), published: true}
		}
		<-retryGate
		return atomicWriteFile(target, contents)
	}
	manager.Start()
	t.Cleanup(manager.Stop)

	jobID, err := manager.CreateJobWithRequestID("test", map[string]interface{}{"server_id": "server-a"}, "ambiguous-admission")
	if err != nil || jobID == "" {
		t.Fatalf("published admission was reported rejected: id=%q err=%v", jobID, err)
	}
	contents, err := os.ReadFile(statePath)
	if err != nil || !strings.Contains(string(contents), jobID) {
		t.Fatalf("published state does not contain admitted job %q: err=%v", jobID, err)
	}
	select {
	case <-executed:
		t.Fatal("job executed before a complete persistence retry")
	case <-time.After(30 * time.Millisecond):
	}

	releaseOnce.Do(func() { close(retryGate) })
	select {
	case <-executed:
	case <-time.After(time.Second):
		t.Fatal("job did not execute after durable persistence was repaired")
	}
	waitForStatus(t, manager, jobID, StatusCompleted)
}
