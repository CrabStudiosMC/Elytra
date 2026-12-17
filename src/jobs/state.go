package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

const (
	legacyStateVersion = 1
	// Version 2 adds durable external-operation checkpoints. State-aware version
	// 1 daemons reject it, but older memory-only daemons do not read jobs.json at
	// all. Operators must therefore run `elytra jobs-ready-for-downgrade` after
	// stopping Elytra before installing a pre-persistence daemon.
	stateVersion     = 2
	defaultRetention = 7 * 24 * time.Hour
)

type persistedState struct {
	Version     int                          `json:"version"`
	Jobs        []persistedJob               `json:"jobs"`
	Idempotency map[string]idempotencyRecord `json:"idempotency"`
	Outbox      map[string]*outboxRecord     `json:"outbox"`
}

type persistedJob struct {
	ID                     string                 `json:"id"`
	Type                   string                 `json:"type"`
	ServerID               string                 `json:"server_id,omitempty"`
	Data                   map[string]interface{} `json:"data"`
	Fingerprint            string                 `json:"fingerprint,omitempty"`
	Status                 Status                 `json:"status"`
	Progress               int                    `json:"progress"`
	Message                string                 `json:"message"`
	Error                  string                 `json:"error,omitempty"`
	Result                 interface{}            `json:"result,omitempty"`
	RequestID              string                 `json:"request_id,omitempty"`
	CallbackSequence       uint64                 `json:"callback_sequence"`
	CreatedAt              time.Time              `json:"created_at"`
	UpdatedAt              time.Time              `json:"updated_at"`
	WebSocketEventType     string                 `json:"websocket_event_type,omitempty"`
	WebSocketEventData     map[string]interface{} `json:"websocket_event_data,omitempty"`
	Operation              *OperationCheckpoint   `json:"operation,omitempty"`
	RecoveryReplayAttempts int                    `json:"recovery_replay_attempts,omitempty"`
	RecoveryRetryNotBefore *time.Time             `json:"recovery_retry_not_before,omitempty"`
}

// SetTerminalRetention configures how long acknowledged terminal jobs and
// their idempotency tombstones are retained. A non-positive value disables
// automatic compaction.
func (m *Manager) SetTerminalRetention(retention time.Duration) {
	m.mu.Lock()
	m.retention = retention
	m.mu.Unlock()
}

// Compact removes expired, acknowledged terminal jobs and their request-id
// tombstones. Jobs with unacknowledged terminal callbacks are never removed.
func (m *Manager) Compact() error {
	m.mu.Lock()
	m.compactLocked(time.Now().UTC())
	err := m.persistLocked()
	m.mu.Unlock()
	return err
}

// SetStatePath configures the durable state file. Constructors must be
// registered before LoadState is called.
func (m *Manager) SetStatePath(statePath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.started {
		return errors.New("cannot change job state path after manager start")
	}
	m.statePath = statePath
	return nil
}

// SetPersistencePath is an alias for SetStatePath.
func (m *Manager) SetPersistencePath(statePath string) error { return m.SetStatePath(statePath) }

// LoadState reconstructs persisted jobs. Pending jobs are requeued. Interrupted
// jobs with a recovery contract are reconciled instead of being falsely marked
// failed after an external backup/filesystem commit.
func (m *Manager) LoadState() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.started {
		return errors.New("cannot load job state after manager start")
	}
	if m.statePath == "" {
		return nil
	}
	contents, err := os.ReadFile(m.statePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read job state: %w", err)
	}
	var state persistedState
	if err := json.Unmarshal(contents, &state); err != nil {
		return fmt.Errorf("decode job state: %w", err)
	}
	if state.Version != legacyStateVersion && state.Version != stateVersion {
		return fmt.Errorf("unsupported job state version: %d", state.Version)
	}

	loadedJobs := make(map[string]*jobRecord, len(state.Jobs))
	loadedPending := make([]*jobRecord, 0)
	loadedRecoveryServers := make(map[string]int)
	loadedReplayWakes := make(map[string]time.Time)
	now := time.Now().UTC()
	for _, persisted := range state.Jobs {
		if persisted.ID == "" || persisted.Type == "" || !validStatus(persisted.Status) {
			return fmt.Errorf("invalid persisted job %q", persisted.ID)
		}
		if _, exists := loadedJobs[persisted.ID]; exists {
			return fmt.Errorf("duplicate persisted job ID: %s", persisted.ID)
		}
		record, err := m.restoreRecordLocked(persisted, state.Version, now)
		if err != nil {
			return err
		}
		loadedJobs[persisted.ID] = record
		if isTerminal(record.instance.Status) {
			record.cancel()
			record.doneOnce.Do(func() { close(record.done) })
			continue
		}
		loadedPending = append(loadedPending, record)
		if record.serverID != "" && (record.recoveryRequired || record.recoveryReplayPending) {
			loadedRecoveryServers[record.serverID]++
		}
		if record.recoveryReplayPending && now.Before(record.recoveryRetryNotBefore) {
			loadedReplayWakes[persisted.ID] = record.recoveryRetryNotBefore
		}
	}
	if err := state.validateReferences(loadedJobs); err != nil {
		return err
	}
	// The decoded maps belong to this manager. Empty or missing collections
	// in older state files must still accept new entries.
	if state.Idempotency == nil {
		state.Idempotency = make(map[string]idempotencyRecord)
	}
	if state.Outbox == nil {
		state.Outbox = make(map[string]*outboxRecord)
	}
	loadedBlocked := make(map[string]int)
	for _, entry := range state.Outbox {
		if entry.ServerID != "" {
			loadedBlocked[entry.ServerID]++
		}
	}
	m.jobs = loadedJobs
	m.pending = loadedPending
	m.idempotency = state.Idempotency
	m.outbox = state.Outbox
	m.blockedServers = loadedBlocked
	m.recoveryServers = loadedRecoveryServers
	for jobID, retryNotBefore := range loadedReplayWakes {
		m.scheduleRecoveryReplayWake(jobID, retryNotBefore)
	}
	for _, record := range loadedJobs {
		s := record.instance
		if (s.Status == StatusFailed && (s.Message == restartInterrupted || s.Message == restartFailed)) ||
			(s.Status == StatusCompleted && s.Message == restartCommitted) {
			m.queueReportLocked(record, true)
		}
	}
	return m.persistLocked()
}

// These messages also identify terminal restart reports in existing state files.
const (
	restartInterrupted = "Job interrupted by daemon restart"
	restartFailed      = "Job could not be restored"
	restartCommitted   = "Recovered committed job after daemon restart"
)

func (state *persistedState) validateReferences(jobs map[string]*jobRecord) error {
	for requestID, entry := range state.Idempotency {
		if requestID == "" || entry.JobID == "" || entry.Fingerprint == "" {
			return fmt.Errorf("invalid persisted idempotency record %q", requestID)
		}
		job, exists := jobs[entry.JobID]
		if !exists {
			return fmt.Errorf("idempotency record %q references missing job %s", requestID, entry.JobID)
		}
		if job.fingerprint != entry.Fingerprint || job.instance.RequestID != requestID {
			return fmt.Errorf("idempotency record %q does not match job %s", requestID, entry.JobID)
		}
	}
	for jobID, entry := range state.Outbox {
		if entry == nil || entry.JobID != jobID || entry.Sequence == 0 {
			return fmt.Errorf("invalid persisted callback for job %s", jobID)
		}
		if _, exists := jobs[jobID]; !exists {
			return fmt.Errorf("callback references missing job %s", jobID)
		}
	}
	return nil
}

func (m *Manager) restoreRecordLocked(persisted persistedJob, version int, now time.Time) (*jobRecord, error) {
	if persisted.RecoveryReplayAttempts < 0 || persisted.RecoveryReplayAttempts > maxRecoveryReplayAttempts {
		return nil, fmt.Errorf("invalid recovery replay attempt count for job %s: %d", persisted.ID, persisted.RecoveryReplayAttempts)
	}
	retryNotBefore := time.Time{}
	if persisted.RecoveryRetryNotBefore != nil {
		retryNotBefore = persisted.RecoveryRetryNotBefore.UTC()
		if retryNotBefore.IsZero() || persisted.Status != StatusPending || persisted.RecoveryReplayAttempts == 0 {
			return nil, fmt.Errorf("invalid recovery replay deadline for job %s", persisted.ID)
		}
	}
	constructor := m.jobTypes[persisted.Type]
	var delegate Job
	var constructorErr error
	if constructor == nil {
		constructorErr = fmt.Errorf("job type %s is not registered", persisted.Type)
	} else {
		delegate, constructorErr = constructAndValidateJob(constructor, cloneMap(persisted.Data))
	}
	managed := &managedJob{
		id: persisted.ID, jobType: persisted.Type, serverID: persisted.ServerID,
		webSocketEventType: persisted.WebSocketEventType,
		webSocketEventData: cloneMap(persisted.WebSocketEventData),
		delegate:           delegate,
	}
	operation, operationErr := cloneOperationCheckpoint(persisted.Operation)
	if operationErr != nil {
		return nil, fmt.Errorf("invalid operation checkpoint for job %s: %w", persisted.ID, operationErr)
	}
	ctx, cancel := context.WithCancel(m.ctx)
	record := &jobRecord{
		instance: Instance{
			Job: managed, Status: persisted.Status, Progress: persisted.Progress,
			Message: persisted.Message, Error: persisted.Error, Result: cloneValue(persisted.Result),
			RequestID: persisted.RequestID, CallbackSequence: persisted.CallbackSequence,
			CreatedAt: persisted.CreatedAt, UpdatedAt: persisted.UpdatedAt,
		},
		job: managed, data: cloneMap(persisted.Data), serverID: persisted.ServerID,
		webSocketEventType: persisted.WebSocketEventType,
		webSocketEventData: cloneMap(persisted.WebSocketEventData),
		fingerprint:        persisted.Fingerprint,
		ctx:                ctx, cancel: cancel, done: make(chan struct{}),
		operation:              operation,
		recoveryReplayAttempts: persisted.RecoveryReplayAttempts,
		recoveryRetryNotBefore: retryNotBefore,
	}
	if err := record.restoreStatus(version, constructorErr, now); err != nil {
		record.cancel()
		return nil, err
	}
	return record, nil
}

// restoreStatus distinguishes safe replays from interrupted operations that
// must be reconciled before the worker may run them again.
func (r *jobRecord) restoreStatus(version int, constructorErr error, now time.Time) error {
	s := &r.instance
	switch s.Status {
	case StatusPending:
		if constructorErr != nil {
			s.Status = StatusFailed
			s.Message = restartFailed
			s.Error = constructorErr.Error()
			s.UpdatedAt = now
			return nil
		}
		if r.operation != nil {
			return fmt.Errorf("pending job %s unexpectedly contains an operation checkpoint", s.Job.GetID())
		}
		r.recoveryReplayPending = r.recoveryReplayAttempts > 0
	case StatusRunning:
		// Version 1 lacks durable checkpoints. Without evidence the outcome
		// is unknowable, even if the job constructor is temporarily unavailable.
		if version == legacyStateVersion && r.operation == nil {
			return fmt.Errorf("%w: job %s (%s)", ErrLegacyRunningMutation, s.Job.GetID(), s.Job.GetType())
		}
		s.UpdatedAt = now
		s.Error = ""
		if r.operation != nil && r.operation.Phase == OperationCommitted {
			s.Status = StatusCompleted
			s.Progress = 100
			s.Message = restartCommitted
			s.Result = cloneValue(r.operation.Result)
			r.operation = nil
			return nil
		}
		if _, recoverable := recoverableJob(r.job); constructorErr == nil && recoverable {
			r.recoveryRequired = true
			s.Message = "Reconciling job interrupted by daemon restart"
			return nil
		}
		s.Status = StatusFailed
		s.Message = restartInterrupted
		if constructorErr != nil {
			s.Error = constructorErr.Error()
		} else {
			s.Error = "Job was running when the daemon stopped and has no recovery contract"
		}
	}
	return nil
}

func (m *Manager) persistLocked() error {
	if m.statePath == "" {
		m.markOutboxDurableLocked()
		m.markAdmissionsDurableLocked()
		return nil
	}
	m.compactLocked(time.Now().UTC())
	state := persistedState{Version: stateVersion, Jobs: make([]persistedJob, 0, len(m.jobs)),
		Idempotency: make(map[string]idempotencyRecord, len(m.idempotency)), Outbox: make(map[string]*outboxRecord, len(m.outbox))}
	ids := make([]string, 0, len(m.jobs))
	for id := range m.jobs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		record := m.jobs[id]
		var retryNotBefore *time.Time
		if !record.recoveryRetryNotBefore.IsZero() {
			value := record.recoveryRetryNotBefore.UTC()
			retryNotBefore = &value
		}
		s := record.instance
		state.Jobs = append(state.Jobs, persistedJob{
			ID: id, Type: s.Job.GetType(), ServerID: record.serverID,
			Data: cloneMap(record.data), Fingerprint: record.fingerprint,
			Status: s.Status, Progress: s.Progress, Message: s.Message, Error: s.Error,
			Result: cloneValue(s.Result), RequestID: s.RequestID, CallbackSequence: s.CallbackSequence,
			CreatedAt: s.CreatedAt, UpdatedAt: s.UpdatedAt,
			WebSocketEventType:     record.webSocketEventType,
			WebSocketEventData:     cloneMap(record.webSocketEventData),
			Operation:              record.operation,
			RecoveryReplayAttempts: record.recoveryReplayAttempts,
			RecoveryRetryNotBefore: retryNotBefore,
		})
	}
	for requestID, entry := range m.idempotency {
		state.Idempotency[requestID] = entry
	}
	for jobID, entry := range m.outbox {
		copyEntry := *entry
		copyEntry.Payload = cloneMap(entry.Payload)
		state.Outbox[jobID] = &copyEntry
	}
	contents, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("encode job state: %w", err)
	}
	writer := m.stateWriter
	if writer == nil {
		writer = atomicWriteFile
	}
	if err := writer(m.statePath, contents); err != nil {
		return err
	}
	m.markOutboxDurableLocked()
	m.markAdmissionsDurableLocked()
	return nil
}

func (m *Manager) markOutboxDurableLocked() {
	for _, entry := range m.outbox {
		entry.durable = true
	}
}

func (m *Manager) markAdmissionsDurableLocked() {
	changed := false
	for _, record := range m.jobs {
		if record.admissionPending {
			record.admissionPending = false
			changed = true
		}
		if record.recoveryResolutionPending {
			record.recoveryResolutionPending = false
			m.setRecoveryRequiredLocked(record, false)
			changed = true
		}
	}
	if changed {
		m.cond.Broadcast()
	}
}

// schedulePersistenceRetry keeps terminal callbacks quarantined until their
// state and outbox entry have actually reached disk. The retry loop is shared
// across callers and exits cleanly with the manager context.
func (m *Manager) schedulePersistenceRetry() {
	m.mu.Lock()
	if m.persistenceRetrying || m.stopping {
		m.mu.Unlock()
		return
	}
	m.persistenceRetrying = true
	m.persistWG.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.persistWG.Done()
		delay := 100 * time.Millisecond
		for {
			select {
			case <-m.ctx.Done():
				m.mu.Lock()
				m.persistenceRetrying = false
				m.mu.Unlock()
				return
			case <-time.After(delay):
			}

			m.mu.Lock()
			err := m.persistLocked()
			if err == nil {
				m.persistenceRetrying = false
				m.mu.Unlock()
				m.wakeCallbackLoop()
				return
			}
			m.mu.Unlock()
			if delay < 5*time.Second {
				delay *= 2
			}
		}
	}()
}

func cloneOperationCheckpoint(checkpoint *OperationCheckpoint) (*OperationCheckpoint, error) {
	if checkpoint == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(checkpoint)
	if err != nil {
		return nil, err
	}
	var cloned OperationCheckpoint
	if err := json.Unmarshal(encoded, &cloned); err != nil {
		return nil, err
	}
	if err := cloned.Validate(); err != nil {
		return nil, err
	}
	return &cloned, nil
}

func (m *Manager) compactLocked(now time.Time) {
	if m.retention <= 0 {
		return
	}
	cutoff := now.Add(-m.retention)
	removed := make(map[string]struct{})
	for jobID, record := range m.jobs {
		if !isTerminal(record.instance.Status) || record.executing || record.admissionPending ||
			record.recoveryRequired || record.recoveryResolutionPending || !record.instance.UpdatedAt.Before(cutoff) {
			continue
		}
		if _, unacknowledged := m.outbox[jobID]; unacknowledged {
			continue
		}
		record.cancel()
		record.doneOnce.Do(func() { close(record.done) })
		delete(m.jobs, jobID)
		removed[jobID] = struct{}{}
	}
	if len(removed) == 0 {
		return
	}
	for requestID, entry := range m.idempotency {
		if _, ok := removed[entry.JobID]; ok {
			delete(m.idempotency, requestID)
		}
	}
	filtered := m.callbackQueue[:0]
	for _, delivery := range m.callbackQueue {
		if _, ok := removed[delivery.JobID]; !ok {
			filtered = append(filtered, delivery)
		}
	}
	m.callbackQueue = filtered
}

type atomicWriteError struct {
	err       error
	published bool
}

func (e *atomicWriteError) Error() string { return e.err.Error() }
func (e *atomicWriteError) Unwrap() error { return e.err }

func atomicWriteMayHavePublished(err error) bool {
	var writeErr *atomicWriteError
	return errors.As(err, &writeErr) && writeErr.published
}

func atomicWriteFile(target string, contents []byte) error {
	directory := filepath.Dir(target)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return err
	}
	temporary, err := os.CreateTemp(directory, ".elytra-jobs-*.tmp")
	if err != nil {
		return err
	}
	temporaryPath := temporary.Name()
	cleanup := func() { _ = temporary.Close(); _ = os.Remove(temporaryPath) }
	if err := temporary.Chmod(0o600); err != nil {
		cleanup()
		return err
	}
	if _, err := temporary.Write(contents); err != nil {
		cleanup()
		return err
	}
	if err := temporary.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := temporary.Close(); err != nil {
		_ = os.Remove(temporaryPath)
		return err
	}
	if err := os.Rename(temporaryPath, target); err != nil {
		_ = os.Remove(temporaryPath)
		return err
	}
	directoryHandle, err := os.Open(directory)
	if err != nil {
		return &atomicWriteError{err: err, published: true}
	}
	err = directoryHandle.Sync()
	closeErr := directoryHandle.Close()
	if err != nil {
		return &atomicWriteError{err: err, published: true}
	}
	if closeErr != nil {
		return &atomicWriteError{err: closeErr, published: true}
	}
	return nil
}
