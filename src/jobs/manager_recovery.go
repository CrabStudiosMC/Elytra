package jobs

import (
	"errors"
	"fmt"
	"time"
)

// A retry-safe recovery proves that the interrupted operation did not
// commit, but it does not prove that replaying the entire job will succeed.
// Bound automatic replays so deterministic failures (for example missing S3
// permissions or Object Lock) eventually release the per-server job lane.
const maxRecoveryReplayAttempts = 3

func (m *Manager) finishRecovery(jobID string, decision RecoveryDecision, recoveryErr error) {
	if recoveryErr != nil {
		decision = RecoveryDecision{Disposition: RecoveryUnresolved, Reason: recoveryErr.Error()}
	}
	if err := decision.Validate(); err != nil {
		decision = RecoveryDecision{Disposition: RecoveryUnresolved, Reason: fmt.Sprintf("invalid recovery decision: %v", err)}
	}

	switch decision.Disposition {
	case RecoveryCompleted:
		m.completeRecovery(jobID, decision.Result)
	case RecoveryRetrySafe:
		m.replayRecoveredJob(jobID, decision.Reason)
	case RecoveryFailed:
		m.mu.Lock()
		if record, ok := m.jobs[jobID]; ok {
			record.recoveryResolutionPending = true
			record.operation = nil
		}
		m.mu.Unlock()
		m.finishExecution(jobID, nil, errors.New(decision.Reason))
	case RecoveryVerify, RecoveryUnresolved:
		m.deferRecovery(jobID, decision.Reason)
	}
}

func (m *Manager) completeRecovery(jobID string, result map[string]interface{}) {
	m.mu.Lock()
	record, ok := m.jobs[jobID]
	if !ok {
		m.mu.Unlock()
		return
	}
	var persistErr error
	if record.operation != nil && record.operation.Phase == OperationPrepared {
		committed, err := record.operation.WithCommittedResult(result, time.Now().UTC())
		if err != nil {
			m.mu.Unlock()
			m.deferRecovery(jobID, fmt.Sprintf("could not commit recovered result: %v", err))
			return
		}
		record.operation = &committed
		persistErr = m.persistLocked()
	}
	m.mu.Unlock()
	if persistErr != nil {
		m.schedulePersistenceRetry()
	}
	m.finishExecution(jobID, result, nil)
}

func (m *Manager) replayRecoveredJob(jobID, reason string) {
	m.mu.Lock()
	record, ok := m.jobs[jobID]
	if !ok {
		m.mu.Unlock()
		return
	}
	record.recoveryResolutionPending = true
	record.operation = nil
	if record.cancellationRequested {
		m.mu.Unlock()
		m.finishExecution(jobID, nil, errors.New("job stopped before its external operation committed"))
		return
	}
	if record.recoveryReplayAttempts >= maxRecoveryReplayAttempts {
		record.recoveryRetryNotBefore = time.Time{}
		m.setRecoveryReplayPendingLocked(record, false)
		m.mu.Unlock()
		m.finishExecution(jobID, nil, fmt.Errorf(
			"automatic recovery replay limit reached after %d attempts: %s; correct the underlying failure and submit a new job",
			maxRecoveryReplayAttempts,
			reason,
		))
		return
	}
	record.recoveryReplayAttempts++
	delay := m.retryDelayLocked(record.recoveryReplayAttempts)
	retryNotBefore := time.Now().UTC().Add(delay)
	record.executing = false
	record.admissionPending = true
	record.recoveryAttempts = 0
	record.instance.Status = StatusPending
	record.instance.Message = fmt.Sprintf(
		"Interrupted operation was proven safe to retry; automatic replay %d/%d is waiting for backoff",
		record.recoveryReplayAttempts,
		maxRecoveryReplayAttempts,
	)
	record.instance.Error = ""
	record.instance.UpdatedAt = time.Now().UTC()
	record.recoveryRetryNotBefore = retryNotBefore
	m.setRecoveryReplayPendingLocked(record, true)
	if record.serverID != "" && m.activeServers[record.serverID] == jobID {
		delete(m.activeServers, record.serverID)
	}
	if !m.pendingContainsLocked(record) {
		m.pending = append(m.pending, record)
	}
	err := m.persistLocked()
	m.cond.Broadcast()
	m.mu.Unlock()
	if err != nil {
		m.schedulePersistenceRetry()
	}
	m.scheduleRecoveryReplayWake(jobID, retryNotBefore)
}

func (m *Manager) deferRecovery(jobID, reason string) {
	m.mu.Lock()
	record, ok := m.jobs[jobID]
	if !ok || isTerminal(record.instance.Status) {
		m.mu.Unlock()
		return
	}
	record.executing = false
	m.setRecoveryRequiredLocked(record, true)
	record.recoveryAttempts++
	record.instance.Status = StatusRunning
	record.instance.Message = "Recovery pending: " + reason
	record.instance.Error = ""
	record.instance.UpdatedAt = time.Now().UTC()
	if record.serverID != "" && m.activeServers[record.serverID] == jobID {
		delete(m.activeServers, record.serverID)
	}
	event := m.queueReportLocked(record, false)
	err := m.persistLocked()
	delay := m.retryDelayLocked(record.recoveryAttempts)
	m.cond.Broadcast()
	m.mu.Unlock()
	m.wakeCallbackLoop()
	m.publishWebSocket(event)
	if err != nil {
		m.schedulePersistenceRetry()
	}

	time.AfterFunc(delay, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		current, exists := m.jobs[jobID]
		if !exists || m.stopping || !current.recoveryRequired || current.executing || isTerminal(current.instance.Status) {
			return
		}
		if m.pendingContainsLocked(current) {
			return
		}
		m.pending = append(m.pending, current)
		m.cond.Broadcast()
	})
}

// scheduleRecoveryReplayWake wakes workers only after the persisted replay
// deadline. The job remains in the pending queue (and retains its per-server
// recovery barrier) so queue accounting and destructive-job ordering remain
// stable throughout the delay.
func (m *Manager) scheduleRecoveryReplayWake(jobID string, expected time.Time) {
	delay := time.Until(expected)
	if delay < 0 {
		delay = 0
	}
	var wake func()
	wake = func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		record, exists := m.jobs[jobID]
		if !exists || m.stopping || isTerminal(record.instance.Status) || !record.recoveryReplayPending ||
			record.recoveryRetryNotBefore.IsZero() || !record.recoveryRetryNotBefore.Equal(expected) {
			return
		}
		if remaining := time.Until(record.recoveryRetryNotBefore); remaining > 0 {
			time.AfterFunc(remaining, wake)
			return
		}
		m.cond.Broadcast()
	}
	time.AfterFunc(delay, wake)
}

func (m *Manager) setRecoveryRequiredLocked(record *jobRecord, required bool) {
	if record == nil || record.recoveryRequired == required {
		return
	}
	record.recoveryRequired = required
	m.updateRecoveryBarrierLocked(record.serverID, required)
}

// setRecoveryReplayPendingLocked uses the same per-server barrier as
// unresolved operation recovery. A replay-safe destructive job must retain
// its place ahead of ordinary work during backoff, even though its previous
// prepared operation has been authoritatively cleared.
func (m *Manager) setRecoveryReplayPendingLocked(record *jobRecord, pending bool) {
	if record == nil || record.recoveryReplayPending == pending {
		return
	}
	record.recoveryReplayPending = pending
	m.updateRecoveryBarrierLocked(record.serverID, pending)
}

func (m *Manager) updateRecoveryBarrierLocked(serverID string, active bool) {
	if serverID == "" {
		return
	}
	if m.recoveryServers == nil {
		m.recoveryServers = make(map[string]int)
	}
	if active {
		m.recoveryServers[serverID]++
		return
	}
	if m.recoveryServers[serverID] > 1 {
		m.recoveryServers[serverID]--
	} else {
		delete(m.recoveryServers, serverID)
	}
}

// HasUnresolvedRestoreRecovery reports whether startup loaded a restore whose
// prior external mutation is not yet authoritative. It is used to keep the
// Panel from globally normalizing restoring servers while local admission is
// still quarantined.
func (m *Manager) HasUnresolvedRestoreRecovery() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, record := range m.jobs {
		if (record.recoveryRequired || record.recoveryReplayPending) && record.instance.Job.GetType() == "backup_restore" {
			return true
		}
	}
	return false
}
