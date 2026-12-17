package jobs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Start begins workers and callback delivery. It is idempotent.
func (m *Manager) Start() {
	m.mu.Lock()
	if m.started || m.stopping {
		m.mu.Unlock()
		return
	}
	m.started = true
	for i := 0; i < m.workers; i++ {
		m.workerWG.Add(1)
		go m.worker()
	}
	m.callbackWG.Add(1)
	go m.callbackWorker()
	m.cond.Broadcast()
	m.mu.Unlock()
	m.wakeCallbackLoop()
}

// Stop cancels executions and waits for manager-owned goroutines.
func (m *Manager) Stop() {
	m.mu.Lock()
	if m.stopping {
		m.mu.Unlock()
		m.workerWG.Wait()
		m.callbackWG.Wait()
		m.persistWG.Wait()
		return
	}
	m.stopping = true
	m.cancel()
	for _, record := range m.jobs {
		record.cancel()
	}
	m.cond.Broadcast()
	m.mu.Unlock()
	m.wakeCallbackLoop()
	m.workerWG.Wait()
	m.callbackWG.Wait()
	m.persistWG.Wait()
}

func (m *Manager) worker() {
	defer m.workerWG.Done()
	for {
		record, event, stopped := m.takeRunnable()
		m.wakeCallbackLoop()
		m.publishWebSocket(event)
		if stopped {
			return
		}
		if record != nil {
			m.executeJob(record)
		}
	}
}

func (m *Manager) takeRunnable() (*jobRecord, *webSocketDelivery, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for {
		if m.stopping {
			return nil, nil, true
		}
		removedStale := false
		for index, record := range m.pending {
			recovering := record.recoveryRequired && record.instance.Status == StatusRunning
			replaying := record.recoveryReplayPending && record.instance.Status == StatusPending
			if record.instance.Status != StatusPending && !recovering {
				m.pending = append(m.pending[:index], m.pending[index+1:]...)
				removedStale = true
				break
			}
			if record.admissionPending {
				continue
			}
			if replaying && !record.recoveryRetryNotBefore.IsZero() && time.Now().Before(record.recoveryRetryNotBefore) {
				continue
			}
			if id := record.serverID; id != "" {
				if m.activeServers[id] != "" || m.blockedServers[id] > 0 {
					continue
				}
				// Server deletion waits for prepared operations to reconcile. Sealing
				// blocks ordinary work but must still allow recovery and its replays.
				if !recovering && !replaying && (m.sealedServers[id] || m.recoveryServers[id] > 0) {
					continue
				}
			}
			m.pending = append(m.pending[:index], m.pending[index+1:]...)
			record.executing = true
			if replaying {
				m.setRecoveryReplayPendingLocked(record, false)
				record.recoveryRetryNotBefore = time.Time{}
			}
			if recovering {
				record.instance.Message = "Reconciling interrupted job"
			} else {
				record.instance.Status = StatusRunning
				record.instance.Message = "Job executing"
			}
			record.instance.UpdatedAt = time.Now().UTC()
			if record.serverID != "" {
				m.activeServers[record.serverID] = record.instance.Job.GetID()
			}
			event := m.queueReportLocked(record, false)
			if err := m.persistLocked(); err != nil {
				if recovering {
					// The prior running state is already durable. Recovery only
					// observes the external operation, so it may proceed while a
					// background writer repairs this latest metadata update.
					go m.schedulePersistenceRetry()
					return record, event, false
				}
				record.executing = false
				if record.serverID != "" {
					delete(m.activeServers, record.serverID)
				}
				record.instance.Error = fmt.Sprintf("failed to persist running job: %v", err)
				record.instance.Message = "Job failed before execution"
				event = m.setTerminalLocked(record, StatusFailed, record.instance.Error)
				if terminalPersistErr := m.persistLocked(); terminalPersistErr != nil {
					// The terminal callback remains quarantined by its non-durable
					// outbox entry until the retry writer succeeds.
					event = nil
					go m.schedulePersistenceRetry()
				}
				m.cond.Broadcast()
				return nil, event, false
			}
			return record, event, false
		}
		if removedStale {
			continue
		}
		m.cond.Wait()
	}
}

type progressReporter struct {
	jobID   string
	manager *Manager
}

func (r *progressReporter) ReportProgress(progress int, message string) {
	r.manager.reportProgress(r.jobID, progress, message)
}
func (r *progressReporter) ReportStatus(status Status, message string) {
	r.manager.reportStatus(r.jobID, status, message)
}

func (r *progressReporter) PrepareOperation(checkpoint OperationCheckpoint) error {
	if err := checkpoint.Validate(); err != nil {
		return err
	}
	if checkpoint.Phase != OperationPrepared {
		return errors.New("a durable operation must be prepared before it can be committed")
	}
	cloned, err := cloneOperationCheckpoint(&checkpoint)
	if err != nil {
		return err
	}

	r.manager.mu.Lock()
	record, ok := r.manager.jobs[r.jobID]
	if !ok || !record.executing || isTerminal(record.instance.Status) {
		r.manager.mu.Unlock()
		return errors.New("job is not executing")
	}
	if record.operation != nil {
		// Retry-safe recovery may re-enter Execute with the already-fsynced
		// prepared checkpoint. It may only reuse byte-for-byte equivalent
		// evidence; committed evidence can never move backwards.
		if record.operation.Phase == OperationCommitted {
			r.manager.mu.Unlock()
			return errors.New("durable operation is already committed")
		}
		candidateCopy := *cloned
		candidateCopy.PreparedAt = record.operation.PreparedAt
		candidateCopy.UpdatedAt = record.operation.UpdatedAt
		existing, marshalErr := json.Marshal(record.operation)
		candidate, candidateErr := json.Marshal(&candidateCopy)
		if marshalErr != nil || candidateErr != nil || !bytes.Equal(existing, candidate) {
			r.manager.mu.Unlock()
			return errors.New("durable operation preparation does not match the persisted evidence")
		}
		r.manager.mu.Unlock()
		return nil
	}

	record.operation = cloned
	if err := r.manager.persistLocked(); err != nil {
		r.manager.mu.Unlock()
		// Atomic replacement can fail after the new checkpoint became visible
		// (for example while fsyncing its parent directory). Keep the prepared
		// evidence in memory so Execute cannot publish a terminal result and the
		// recovery path must reconcile the external operation. Clearing it here
		// would turn an ambiguous durable write into a false failure.
		r.manager.schedulePersistenceRetry()
		return fmt.Errorf("persist durable operation preparation: %w", err)
	}
	r.manager.mu.Unlock()
	return nil
}

func (r *progressReporter) CommitOperation(result map[string]interface{}) error {
	if result == nil {
		return errors.New("durable operation result is required")
	}

	r.manager.mu.Lock()
	record, ok := r.manager.jobs[r.jobID]
	if !ok || !record.executing || isTerminal(record.instance.Status) {
		r.manager.mu.Unlock()
		return errors.New("job is not executing")
	}
	if record.operation == nil {
		r.manager.mu.Unlock()
		return errors.New("durable operation was not prepared")
	}
	if record.operation.Phase == OperationCommitted {
		r.manager.mu.Unlock()
		return errors.New("durable operation is already committed")
	}
	committed, err := record.operation.WithCommittedResult(result, time.Now().UTC())
	if err != nil {
		r.manager.mu.Unlock()
		return err
	}
	record.operation = &committed
	if err := r.manager.persistLocked(); err != nil {
		// Keep the committed result in memory. finishExecution can still persist
		// it atomically with the terminal outbox; if the process dies first, the
		// disk retains the prepared record and recovery re-observes the mutation.
		r.manager.mu.Unlock()
		r.manager.schedulePersistenceRetry()
		return fmt.Errorf("persist durable operation commit: %w", err)
	}
	r.manager.mu.Unlock()
	return nil
}

func (m *Manager) reportProgress(jobID string, progress int, message string) {
	m.mu.Lock()
	record, ok := m.jobs[jobID]
	if !ok || isTerminal(record.instance.Status) {
		m.mu.Unlock()
		return
	}
	record.instance.Progress = progress
	record.instance.Message = message
	record.instance.UpdatedAt = time.Now().UTC()
	event := m.queueReportLocked(record, false)
	if err := m.persistLocked(); err != nil {
		fmt.Printf("Failed to persist job progress: %v\n", err)
	}
	m.mu.Unlock()
	m.wakeCallbackLoop()
	m.publishWebSocket(event)
}

func (m *Manager) reportStatus(jobID string, status Status, message string) {
	// Execute returning is the sole terminal commit point. Allowing a progress
	// reporter to publish a terminal status early would suppress the worker's
	// later result in exactly the same way as the old cancellation race.
	if !validStatus(status) || isTerminal(status) {
		return
	}
	m.mu.Lock()
	record, ok := m.jobs[jobID]
	if !ok || isTerminal(record.instance.Status) {
		m.mu.Unlock()
		return
	}
	record.instance.Message = message
	record.instance.Status = status
	record.instance.UpdatedAt = time.Now().UTC()
	event := m.queueReportLocked(record, false)
	if err := m.persistLocked(); err != nil {
		fmt.Printf("Failed to persist job status: %v\n", err)
	}
	m.mu.Unlock()
	m.wakeCallbackLoop()
	m.publishWebSocket(event)
}

func (m *Manager) executeJob(record *jobRecord) {
	jobID := record.instance.Job.GetID()
	reporter := &progressReporter{jobID: jobID, manager: m}

	if record.recoveryRequired {
		recoverable, ok := recoverableJob(record.job)
		if !ok {
			m.finishRecovery(jobID, RecoveryDecision{Disposition: RecoveryFailed, Reason: "job has no recovery contract"}, nil)
			return
		}
		checkpoint, err := cloneOperationCheckpoint(record.operation)
		if err != nil {
			m.finishRecovery(jobID, RecoveryDecision{}, err)
			return
		}
		recoveryCtx, cancel := context.WithTimeout(m.ctx, 2*time.Minute)
		decision, recoveryErr := recoverable.RecoverOperation(recoveryCtx, checkpoint)
		cancel()
		m.finishRecovery(jobID, decision, recoveryErr)
		return
	}

	var result interface{}
	var executeErr error
	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				executeErr = fmt.Errorf("job panicked: %v", recovered)
			}
		}()
		result, executeErr = record.job.Execute(record.ctx, reporter)
	}()
	m.finishExecution(jobID, result, executeErr)
}

func (m *Manager) finishExecution(jobID string, result interface{}, executeErr error) {
	m.mu.Lock()
	record, ok := m.jobs[jobID]
	if !ok {
		m.mu.Unlock()
		return
	}
	if !isTerminal(record.instance.Status) && !m.stopping && record.operation != nil {
		if record.operation.Phase == OperationPrepared {
			m.mu.Unlock()
			m.deferRecovery(jobID, "operation outcome must be reconciled before publishing a terminal state")
			return
		}
		if record.operation.Phase == OperationCommitted {
			committedResult := cloneMap(record.operation.Result)
			// A successful job may add optional, read-only metadata (for example
			// repository_size) after the irreversible mutation was checkpointed.
			// Preserve those fields, but let the durable committed evidence win
			// for every key it contains. If Execute failed or was cancelled after
			// commit, only the persisted result is authoritative.
			if executeErr == nil {
				if returned, ok := result.(map[string]interface{}); ok {
					merged := cloneMap(returned)
					for key, value := range committedResult {
						merged[key] = cloneValue(value)
					}
					result = merged
				} else {
					result = committedResult
				}
			} else {
				result = committedResult
			}
			executeErr = nil
		}
	}
	record.executing = false
	if record.serverID != "" && m.activeServers[record.serverID] == jobID {
		delete(m.activeServers, record.serverID)
	}
	var event *webSocketDelivery
	if !isTerminal(record.instance.Status) && !m.stopping {
		if result != nil {
			record.instance.Result = cloneValue(result)
		}
		if executeErr != nil {
			record.instance.Error = executeErr.Error()
			if record.cancellationRequested {
				record.instance.Message = "Job stopped after cancellation was requested"
			} else {
				record.instance.Message = "Job failed"
			}
			event = m.setTerminalLocked(record, StatusFailed, record.instance.Error)
		} else {
			record.instance.Progress = 100
			record.instance.Message = "Job completed successfully"
			event = m.setTerminalLocked(record, StatusCompleted, "")
		}
		if record.recoveryRequired {
			record.recoveryResolutionPending = true
		}
		record.recoveryAttempts = 0
		record.operation = nil
	}
	record.doneOnce.Do(func() { close(record.done) })
	persistErr := m.persistLocked()
	m.cond.Broadcast()
	m.mu.Unlock()
	m.wakeCallbackLoop()
	if persistErr != nil {
		fmt.Printf("Failed to persist terminal job state: %v\n", persistErr)
		m.schedulePersistenceRetry()
		return
	}
	m.publishWebSocket(event)
}

func (m *Manager) setTerminalLocked(record *jobRecord, status Status, errorMessage string) *webSocketDelivery {
	if isTerminal(record.instance.Status) {
		return nil
	}
	m.setRecoveryReplayPendingLocked(record, false)
	record.recoveryRetryNotBefore = time.Time{}
	record.instance.Status = status
	record.instance.Error = errorMessage
	record.instance.UpdatedAt = time.Now().UTC()
	if status == StatusCompleted {
		record.instance.Progress = 100
	}
	if !record.executing {
		record.doneOnce.Do(func() { close(record.done) })
	}
	return m.queueReportLocked(record, true)
}
