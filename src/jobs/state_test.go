package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
)

func writeJobState(t *testing.T, state persistedState) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "jobs.json")
	encoded, err := json.Marshal(state)
	require.NoError(t, err)
	require.NoError(t, atomicWriteFile(path, encoded))
	return path
}

func readJobState(t *testing.T, path string) persistedState {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var state persistedState
	require.NoError(t, json.Unmarshal(data, &state))
	return state
}

func savedJob(kind, serverID string, status Status) persistedJob {
	now := time.Now().UTC()
	return persistedJob{
		ID: uuid.NewString(), Type: kind, ServerID: serverID,
		Data:   map[string]any{"server_id": serverID},
		Status: status, CreatedAt: now, UpdatedAt: now,
	}
}

func TestStateLockExcludesDaemonAndDowngradeCheck(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.json")
	first, err := AcquireStateLock(path)
	require.NoError(t, err)
	defer first.Close()
	second, err := AcquireStateLock(path)
	if second != nil {
		defer second.Close()
	}
	require.ErrorIs(t, err, ErrStateLocked)
	require.NoError(t, first.Close())
	third, err := AcquireStateLock(path)
	require.NoError(t, err)
	require.NoError(t, third.Close())
}

func TestCheckDowngradeReadinessRejectsUnresolvedDurableWork(t *testing.T) {
	serverID := uuid.NewString()
	for _, tc := range []struct {
		name                            string
		status                          Status
		operation                       *OperationCheckpoint
		callback, missingBinding, ready bool
	}{
		{name: "drained", status: StatusCompleted, ready: true},
		{name: "pending", status: StatusPending},
		{name: "checkpoint", status: StatusFailed, operation: preparedDelete(serverID)},
		{name: "undelivered callback", status: StatusCompleted, callback: true},
		{name: "missing request binding", status: StatusCompleted, missingBinding: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := savedJob("test", serverID, tc.status)
			job.Operation = tc.operation
			if tc.missingBinding {
				job.RequestID = uuid.NewString()
			}
			state := persistedState{Version: stateVersion, Jobs: []persistedJob{job}}
			if tc.callback {
				state.Outbox = map[string]*outboxRecord{job.ID: {JobID: job.ID, Sequence: 1}}
			}
			err := CheckDowngradeReadiness(writeJobState(t, state))
			if tc.ready {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrDowngradeUnsafe)
			}
		})
	}
}

func TestRestartPreservesJobAndRequestBindingAcrossServerSeal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.json")
	serverID, requestID := uuid.NewString(), uuid.NewString()
	first := jobManager(t, 0, nil)
	require.NoError(t, first.SetStatePath(path))
	id := submitJob(t, first, "test", serverID, requestID)
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), info.Mode().Perm())
	first.Stop()

	var executions atomic.Int64
	restarted := jobManager(t, 1, func(context.Context, ProgressReporter) (any, error) {
		executions.Add(1)
		return nil, nil
	})
	require.NoError(t, restarted.SetStatePath(path))
	// Startup reinstates deletion tombstones before loading pending work.
	restarted.SealServer(serverID)
	require.NoError(t, restarted.LoadState())
	restarted.Start()
	_, err = restarted.CreateJob("test", map[string]any{"server_id": serverID})
	require.ErrorIs(t, err, ErrServerSealed)
	require.Never(t, func() bool { return executions.Load() != 0 }, 30*time.Millisecond, time.Millisecond)
	restarted.UnsealServer(serverID)
	require.Equal(t, id, submitJob(t, restarted, "test", serverID, requestID))
	waitForStatus(t, restarted, id, StatusCompleted)
	restarted.Stop()
	require.EqualValues(t, 1, executions.Load())

	third := jobManager(t, 0, nil)
	require.NoError(t, third.SetStatePath(path))
	require.NoError(t, third.LoadState())
	require.Equal(t, id, submitJob(t, third, "test", serverID, requestID))
	require.Equal(t, "test", waitForStatus(t, third, id, StatusCompleted).Job.GetType())
}

func TestLegacyStateUpgrade(t *testing.T) {
	pending := savedJob("test", uuid.NewString(), StatusPending)
	path := writeJobState(t, persistedState{Version: legacyStateVersion, Jobs: []persistedJob{pending}})
	m := jobManager(t, 0, nil)
	require.NoError(t, m.SetStatePath(path))
	require.NoError(t, m.LoadState())
	require.Equal(t, stateVersion, readJobState(t, path).Version)
	require.NotEqual(t, legacyStateVersion, stateVersion)

	// Even a recoverable constructor cannot prove what a legacy running job did.
	running := savedJob("recoverable", uuid.NewString(), StatusRunning)
	path = writeJobState(t, persistedState{Version: legacyStateVersion, Jobs: []persistedJob{running}})
	old := jobManager(t, 0, nil)
	require.NoError(t, old.SetStatePath(path))
	require.ErrorIs(t, old.LoadState(), ErrLegacyRunningMutation)
	registerLifecycleJob(old, "recoverable", nil, func(*OperationCheckpoint) RecoveryDecision {
		return RecoveryDecision{Disposition: RecoveryRetrySafe}
	})
	require.ErrorIs(t, old.LoadState(), ErrLegacyRunningMutation)
}

func TestInterruptedJobsAfterRestart(t *testing.T) {
	serverID := uuid.NewString()
	interrupted := savedJob("test", serverID, StatusRunning)
	prepared := savedJob("recoverable", uuid.NewString(), StatusRunning)
	prepared.Operation = preparedDelete(prepared.ServerID)
	prepared.RequestID = uuid.NewString()
	_, fingerprint, err := canonicalJobData(prepared.Type, prepared.Data)
	require.NoError(t, err)
	prepared.Fingerprint = fingerprint
	path := writeJobState(t, persistedState{
		Version: stateVersion, Jobs: []persistedJob{interrupted, prepared},
		Idempotency: map[string]idempotencyRecord{prepared.RequestID: {JobID: prepared.ID, Fingerprint: fingerprint}},
	})
	var executions, recoveries atomic.Int64
	execute := func(context.Context, ProgressReporter) (any, error) {
		executions.Add(1)
		return nil, errors.New("interrupted job ran twice")
	}
	m := jobManager(t, 1, execute)
	r := recordCallbacks(m, nil, 0)
	registerLifecycleJob(m, "recoverable", execute, func(c *OperationCheckpoint) RecoveryDecision {
		recoveries.Add(1)
		if c == nil || c.Delete == nil || c.Delete.SnapshotID != prepared.Operation.Delete.SnapshotID {
			return RecoveryDecision{Disposition: RecoveryFailed, Reason: "restart lost operation evidence"}
		}
		return RecoveryDecision{Disposition: RecoveryCompleted, Result: map[string]any{"deleted": true}}
	})
	require.NoError(t, m.SetStatePath(path))
	require.NoError(t, m.LoadState())
	require.NotEmpty(t, waitForStatus(t, m, interrupted.ID, StatusFailed).Error)
	m.Start()
	require.Equal(t, prepared.RequestID, waitForStatus(t, m, prepared.ID, StatusCompleted).RequestID)
	callbacks := make(map[string]map[string]any)
	for range 2 {
		payload := awaitJobEvent(t, r.attempts)
		callbacks[payload["job_id"].(string)] = payload
	}
	require.Equal(t, string(StatusFailed), callbacks[interrupted.ID]["status"])
	require.Equal(t, string(StatusCompleted), callbacks[prepared.ID]["status"])
	require.Equal(t, true, callbacks[prepared.ID]["deleted"])
	require.Zero(t, executions.Load())
	require.EqualValues(t, 1, recoveries.Load())
}

func TestUnresolvedRecoveryIsNotTerminalizedByReplayBudget(t *testing.T) {
	job := savedJob("recoverable", uuid.NewString(), StatusRunning)
	job.Operation = preparedDelete(job.ServerID)
	job.RecoveryReplayAttempts = maxRecoveryReplayAttempts
	path := writeJobState(t, persistedState{Version: stateVersion, Jobs: []persistedJob{job}})
	m := jobManager(t, 1, nil)
	m.SetCallbackRetryInterval(time.Millisecond)
	var attempts atomic.Int64
	registerLifecycleJob(m, "recoverable", nil, func(*OperationCheckpoint) RecoveryDecision {
		attempts.Add(1)
		return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "repository response is ambiguous"}
	})
	require.NoError(t, m.SetStatePath(path))
	require.NoError(t, m.LoadState())
	m.Start()
	waitForCondition(t, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		record := m.jobs[job.ID]
		return attempts.Load() >= 3 && !record.executing && record.instance.Status == StatusRunning &&
			strings.Contains(record.instance.Message, "Recovery pending")
	})
	m.mu.Lock()
	defer m.mu.Unlock()
	record := m.jobs[job.ID]
	require.True(t, record.recoveryRequired)
	require.NotNil(t, record.operation)
	require.Equal(t, OperationPrepared, record.operation.Phase)
}

func TestRecoveryReplayBackoffAndBarrierSurviveRestart(t *testing.T) {
	serverID := uuid.NewString()
	path := filepath.Join(t.TempDir(), "jobs.json")
	first := jobManager(t, 1, nil)
	first.SetCallbackRetryInterval(750 * time.Millisecond)
	registerLifecycleJob(first, "recoverable", interruptedOperation(preparedDelete(serverID)), func(*OperationCheckpoint) RecoveryDecision {
		return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "snapshot still present"}
	})
	require.NoError(t, first.SetStatePath(path))
	first.Start()
	id := submitJob(t, first, "recoverable", serverID, "")
	waitForCondition(t, func() bool {
		first.mu.Lock()
		defer first.mu.Unlock()
		return first.jobs[id].recoveryReplayPending
	})
	first.Stop()
	state := readJobState(t, path)
	require.Len(t, state.Jobs, 1)
	saved := state.Jobs[0]
	require.Equal(t, 1, saved.RecoveryReplayAttempts)
	require.NotNil(t, saved.RecoveryRetryNotBefore)

	order := make(chan string, 2)
	restarted := jobManager(t, 2, func(context.Context, ProgressReporter) (any, error) {
		order <- "ordinary"
		return nil, nil
	})
	registerLifecycleJob(restarted, "recoverable", func(context.Context, ProgressReporter) (any, error) {
		order <- "replay"
		return nil, nil
	}, nil)
	require.NoError(t, restarted.SetStatePath(path))
	require.NoError(t, restarted.LoadState())
	next := submitJob(t, restarted, "test", serverID, "")
	restarted.Start()
	delay := time.Until(*saved.RecoveryRetryNotBefore) / 2
	require.Greater(t, delay, 25*time.Millisecond)
	select {
	case name := <-order:
		t.Fatalf("%s crossed persisted replay barrier", name)
	case <-time.After(delay):
	}
	require.Equal(t, "replay", awaitJobEvent(t, order))
	require.Equal(t, "ordinary", awaitJobEvent(t, order))
	waitForStatus(t, restarted, id, StatusCompleted)
	waitForStatus(t, restarted, next, StatusCompleted)
}

func TestRecoveryBarrierBlocksOrdinaryWorkUntilDurable(t *testing.T) {
	for _, failure := range []string{"delayed observation", "failed persistence"} {
		t.Run(failure, func(t *testing.T) {
			serverID := uuid.NewString()
			ordinary := savedJob("test", serverID, StatusPending)
			recovery := savedJob("recoverable", serverID, StatusRunning)
			path := writeJobState(t, persistedState{Version: stateVersion, Jobs: []persistedJob{ordinary, recovery}})
			started := make(chan string, 2)
			m := jobManager(t, 2, func(context.Context, ProgressReporter) (any, error) {
				started <- "ordinary"
				return nil, nil
			})
			m.SetCallbackRetryInterval(10 * time.Millisecond)
			var repaired atomic.Bool
			var attempts atomic.Int64
			registerLifecycleJob(m, "recoverable", func(context.Context, ProgressReporter) (any, error) {
				started <- "replay"
				return nil, nil
			}, func(*OperationCheckpoint) RecoveryDecision {
				if failure == "failed persistence" {
					return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "no operation committed"}
				}
				attempts.Add(1)
				if !repaired.Load() {
					return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "observation delayed"}
				}
				return RecoveryDecision{Disposition: RecoveryCompleted, Result: map[string]any{"recovered": true}}
			})
			require.NoError(t, m.SetStatePath(path))
			require.NoError(t, m.LoadState())
			if failure == "failed persistence" {
				m.stateWriter = func(target string, contents []byte) error {
					if m.jobs[recovery.ID].recoveryReplayPending && !repaired.Load() {
						attempts.Add(1)
						return errors.New("persistence unavailable")
					}
					return atomicWriteFile(target, contents)
				}
			}
			m.Start()
			waitForCondition(t, func() bool { return attempts.Load() >= 2 })
			select {
			case name := <-started:
				t.Fatalf("%s crossed recovery barrier", name)
			default:
			}
			repaired.Store(true)
			if failure == "failed persistence" {
				require.Equal(t, "replay", awaitJobEvent(t, started))
			}
			require.Equal(t, "ordinary", awaitJobEvent(t, started))
			waitForStatus(t, m, recovery.ID, StatusCompleted)
		})
	}
}

func blockJobStorage(t *testing.T, m *Manager) func() {
	t.Helper()
	file := filepath.Join(t.TempDir(), "blocked")
	require.NoError(t, os.WriteFile(file, nil, 0600))
	m.mu.Lock()
	original := m.statePath
	m.statePath = filepath.Join(file, "jobs.json")
	m.mu.Unlock()
	return func() {
		m.mu.Lock()
		m.statePath = original
		m.mu.Unlock()
	}
}

func TestTerminalCallbackAndAcknowledgementRetryFailedStateWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.json")
	started, release, ack := make(chan struct{}), make(chan struct{}), make(chan struct{})
	m := jobManager(t, 1, func(ctx context.Context, _ ProgressReporter) (any, error) {
		close(started)
		select {
		case <-release:
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	r := recordCallbacks(m, ack, 0)
	require.NoError(t, m.SetStatePath(path))
	m.Start()
	id := submitJob(t, m, "test", uuid.NewString(), "")
	awaitJobEvent(t, started)
	repair := blockJobStorage(t, m)
	close(release)
	waitForStatus(t, m, id, StatusCompleted)
	select {
	case <-r.attempts:
		t.Fatal("terminal callback preceded durable state")
	case <-time.After(150 * time.Millisecond):
	}
	repair()
	m.schedulePersistenceRetry()
	require.Equal(t, string(StatusCompleted), awaitJobEvent(t, r.attempts)["status"])
	require.Contains(t, readJobState(t, path).Outbox, id)

	// The callback is delivered. Fail the write that records its acknowledgement.
	repair = blockJobStorage(t, m)
	close(ack)
	waitForCondition(t, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return len(m.outbox) == 0 && m.persistenceRetrying
	})
	repair()
	waitForCondition(t, func() bool { return len(readJobState(t, path).Outbox) == 0 })
}

func TestPreparedEvidenceIsRetainedWhenItsStateWriteIsAmbiguous(t *testing.T) {
	m := jobManager(t, 0, nil)
	require.NoError(t, m.SetStatePath(filepath.Join(t.TempDir(), "jobs.json")))
	serverID := uuid.NewString()
	id := submitJob(t, m, "test", serverID, "")
	m.jobs[id].executing = true
	blockJobStorage(t, m)
	reporter := &progressReporter{jobID: id, manager: m}
	require.Error(t, reporter.PrepareOperation(*preparedDelete(serverID)))
	m.Stop()
	checkpoint := m.jobs[id].operation
	require.NotNil(t, checkpoint)
	require.Equal(t, OperationPrepared, checkpoint.Phase)
	require.NotNil(t, checkpoint.Delete)
}

func TestCreateRetainsPublishedBindingUntilDirectorySyncRetry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.json")
	serverID, requestID := uuid.NewString(), uuid.NewString()
	executed := make(chan struct{}, 1)
	m := jobManager(t, 1, func(context.Context, ProgressReporter) (any, error) {
		executed <- struct{}{}
		return nil, nil
	})
	require.NoError(t, m.SetStatePath(path))
	var repaired atomic.Bool
	m.stateWriter = func(target string, contents []byte) error {
		if err := atomicWriteFile(target, contents); err != nil {
			return err
		}
		if !repaired.Load() {
			return &atomicWriteError{err: errors.New("directory sync failed after rename"), published: true}
		}
		return nil
	}
	m.Start()
	id := submitJob(t, m, "test", serverID, requestID)
	require.Equal(t, id, readJobState(t, path).Idempotency[requestID].JobID)
	select {
	case <-executed:
		t.Fatal("job executed before directory sync")
	case <-time.After(30 * time.Millisecond):
	}
	repaired.Store(true)
	awaitJobEvent(t, executed)
	waitForStatus(t, m, id, StatusCompleted)
}

func TestUnresolvedRestoreRecoveryIsVisibleToStartupAdmission(t *testing.T) {
	restore := savedJob("backup_restore", uuid.NewString(), StatusRunning)
	path := writeJobState(t, persistedState{Version: stateVersion, Jobs: []persistedJob{restore}})
	m := jobManager(t, 0, nil)
	registerLifecycleJob(m, "backup_restore", nil, func(*OperationCheckpoint) RecoveryDecision {
		return RecoveryDecision{Disposition: RecoveryUnresolved}
	})
	require.NoError(t, m.SetStatePath(path))
	require.NoError(t, m.LoadState())
	require.True(t, m.HasUnresolvedRestoreRecovery())
}

func TestPreparedRestoreIsQuarantinedBeforeStartupAdmission(t *testing.T) {
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = uuid.NewString()
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.Data = filepath.Join(t.TempDir(), "volumes")
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)

	serverID := uuid.NewString()
	settings, err := json.Marshal(map[string]any{"uuid": serverID})
	require.NoError(t, err)
	serverManager := server.NewEmptyManager(nil)
	srv, err := serverManager.InitServer(remote.ServerConfigurationResponse{
		Settings:             settings,
		ProcessConfiguration: &remote.ProcessConfiguration{},
	})
	require.NoError(t, err)
	defer srv.Filesystem().UnixFS().Close()
	serverManager.Add(srv)

	manager := NewManager(0)
	manager.SetServerManager(serverManager)
	manager.jobs["restore-job"] = &jobRecord{
		serverID: serverID,
		operation: &OperationCheckpoint{
			Kind:  OperationRusticRestore,
			Phase: OperationPrepared,
			Restore: &RusticRestoreEvidence{
				ServerID: serverID,
			},
		},
	}

	require.NoError(t, manager.QuarantinePreparedRusticRestores(context.Background()))
	_, err = srv.AcquireFilesystemLease()
	require.ErrorIs(t, err, server.ErrFilesystemQuarantined)
	require.True(t, srv.IsFilesystemQuarantined())
	require.ErrorIs(t, srv.HandlePowerAction(server.PowerActionStart), server.ErrFilesystemQuarantined)

	// The recovery side remains admitted while shared data-plane/start actions
	// are closed, and can reopen the gate after proving the live root.
	recoveryCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	recoveryLease, err := srv.AcquireExclusiveFilesystemLeaseContext(recoveryCtx)
	require.NoError(t, err)
	require.NoError(t, recoveryLease.Reactivate())
	recoveryLease.Release()
	shared, err := srv.AcquireFilesystemLease()
	require.NoError(t, err)
	shared.Release()
}
