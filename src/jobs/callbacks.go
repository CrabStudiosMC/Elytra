package jobs

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
)

// JobCompletionReporter is the narrow portion of remote.Client used by the
// manager. The narrow interface also makes callback retry behavior testable.
type JobCompletionReporter interface {
	ReportJobCompletion(ctx context.Context, jobID string, data map[string]interface{}) error
}

type callbackDelivery struct {
	JobID    string
	Sequence uint64
	Terminal bool
	Payload  map[string]interface{}
}

type outboxRecord struct {
	JobID       string                 `json:"job_id"`
	ServerID    string                 `json:"server_id,omitempty"`
	Sequence    uint64                 `json:"sequence"`
	Payload     map[string]interface{} `json:"payload"`
	Attempts    int                    `json:"attempts"`
	NextAttempt time.Time              `json:"next_attempt"`
	// durable is runtime-only. Terminal delivery is forbidden until the state
	// and outbox entry have both survived an atomic fsync-backed write.
	durable bool `json:"-"`
}

type webSocketDelivery struct {
	manager   *server.Manager
	serverID  string
	eventType string
	data      map[string]interface{}
}

// SetClient sets the remote client used for Panel callbacks.
func (m *Manager) SetClient(client remote.Client) { m.SetCompletionReporter(client) }

// SetCompletionReporter sets the callback reporter using the narrow interface.
func (m *Manager) SetCompletionReporter(reporter JobCompletionReporter) {
	m.mu.Lock()
	m.reporter = reporter
	m.mu.Unlock()
	m.wakeCallbackLoop()
}

// SetServerManager sets the manager used for WebSocket event publishing.
func (m *Manager) SetServerManager(serverManager *server.Manager) {
	m.mu.Lock()
	m.serverManager = serverManager
	m.mu.Unlock()
}

// SetCallbackRetryInterval adjusts the base retry interval.
func (m *Manager) SetCallbackRetryInterval(interval time.Duration) {
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	m.mu.Lock()
	m.retryBase = interval
	m.mu.Unlock()
	m.wakeCallbackLoop()
}

func (m *Manager) queueReportLocked(record *jobRecord, terminal bool) *webSocketDelivery {
	record.instance.CallbackSequence++
	if m.reporter != nil {
		payload := m.callbackPayloadLocked(record)
		jobID := record.instance.Job.GetID()
		delivery := callbackDelivery{
			JobID:    jobID,
			Sequence: record.instance.CallbackSequence,
			Terminal: terminal,
			Payload:  cloneMap(payload),
		}
		m.callbackQueue = append(m.callbackQueue, delivery)
		if terminal {
			if previous, exists := m.outbox[jobID]; exists && previous.ServerID != "" {
				m.blockedServers[previous.ServerID]--
				if m.blockedServers[previous.ServerID] == 0 {
					delete(m.blockedServers, previous.ServerID)
				}
			}
			m.outbox[jobID] = &outboxRecord{JobID: jobID, ServerID: record.serverID,
				Sequence: record.instance.CallbackSequence, Payload: cloneMap(payload), NextAttempt: time.Now().UTC()}
			if record.serverID != "" {
				m.blockedServers[record.serverID]++
			}
		}
	}
	return m.webSocketPayloadLocked(record)
}

func (r *jobRecord) reportFields() map[string]interface{} {
	s := r.instance
	fields := map[string]interface{}{
		"job_id":   s.Job.GetID(),
		"job_type": s.Job.GetType(),
		"status":   string(s.Status),
		"progress": s.Progress,
		"message":  s.Message,
		"sequence": s.CallbackSequence,
	}
	if r.serverID != "" {
		fields["server_id"] = r.serverID
	}
	if s.RequestID != "" {
		fields["request_id"] = s.RequestID
	}
	return fields
}

// Job-specific fields may extend a report but must never replace its envelope.
func (r *jobRecord) addResultFields(fields map[string]interface{}, reserved func(string) bool) {
	if !isTerminal(r.instance.Status) {
		return
	}
	result, _ := cloneValue(r.instance.Result).(map[string]interface{})
	for key, value := range result {
		if !reserved(key) {
			fields[key] = value
		}
	}
}

func (m *Manager) callbackPayloadLocked(record *jobRecord) map[string]interface{} {
	payload := record.reportFields()
	payload["error_message"] = record.instance.Error
	payload["successful"] = record.instance.Status == StatusCompleted
	payload["updated_at"] = record.instance.UpdatedAt.Unix()
	record.addResultFields(payload, callbackReservedKey)
	return payload
}

func (m *Manager) webSocketPayloadLocked(record *jobRecord) *webSocketDelivery {
	if m.serverManager == nil || record.serverID == "" || record.webSocketEventType == "" {
		return nil
	}
	data := record.reportFields()
	data["timestamp"] = record.instance.UpdatedAt.Unix()
	for key, value := range cloneMap(record.webSocketEventData) {
		if !webSocketReservedKey(key) {
			data[key] = value
		}
	}
	if record.instance.Error != "" {
		data["error"] = record.instance.Error
	}
	record.addResultFields(data, webSocketReservedKey)
	return &webSocketDelivery{
		manager:   m.serverManager,
		serverID:  record.serverID,
		eventType: record.webSocketEventType,
		data:      data,
	}
}

func (m *Manager) publishWebSocket(delivery *webSocketDelivery) {
	if delivery == nil {
		return
	}
	serverInstance, exists := delivery.manager.Get(delivery.serverID)
	if exists {
		serverInstance.Events().Publish(delivery.eventType, delivery.data)
	}
}

func (m *Manager) callbackWorker() {
	defer m.callbackWG.Done()
	for {
		delivery, wait := m.nextCallback()
		if delivery != nil {
			m.deliverCallback(*delivery)
			continue
		}
		timer := time.NewTimer(wait)
		select {
		case <-m.ctx.Done():
			timer.Stop()
			return
		case <-m.callbackWake:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (m *Manager) nextCallback() (*callbackDelivery, time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopping {
		return nil, time.Hour
	}
	if m.reporter == nil {
		return nil, time.Second
	}
	for len(m.callbackQueue) > 0 {
		delivery := m.callbackQueue[0]
		m.callbackQueue = m.callbackQueue[1:]
		if delivery.Terminal {
			entry, ok := m.outbox[delivery.JobID]
			if !ok || entry.Sequence != delivery.Sequence || !entry.durable {
				continue
			}
		}
		return &delivery, 0
	}
	now := time.Now().UTC()
	wait := time.Hour
	var selected *outboxRecord
	for _, entry := range m.outbox {
		if !entry.durable {
			continue
		}
		if !entry.NextAttempt.After(now) {
			if selected == nil || entry.NextAttempt.Before(selected.NextAttempt) || (entry.NextAttempt.Equal(selected.NextAttempt) && entry.JobID < selected.JobID) {
				selected = entry
			}
			continue
		}
		if candidate := time.Until(entry.NextAttempt); candidate < wait {
			wait = candidate
		}
	}
	if selected != nil {
		return &callbackDelivery{JobID: selected.JobID, Sequence: selected.Sequence, Terminal: true, Payload: cloneMap(selected.Payload)}, 0
	}
	if wait < time.Millisecond {
		wait = time.Millisecond
	}
	return nil, wait
}

func (m *Manager) deliverCallback(delivery callbackDelivery) {
	m.mu.Lock()
	reporter := m.reporter
	m.mu.Unlock()
	if reporter == nil {
		return
	}
	err := reporter.ReportJobCompletion(m.ctx, delivery.JobID, cloneMap(delivery.Payload))
	if !delivery.Terminal {
		if err != nil && !errors.Is(err, context.Canceled) {
			fmt.Printf("Failed to notify Panel of job status: %v\n", err)
		}
		return
	}
	m.mu.Lock()
	entry, exists := m.outbox[delivery.JobID]
	if !exists || entry.Sequence != delivery.Sequence {
		m.mu.Unlock()
		return
	}
	if err == nil {
		delete(m.outbox, delivery.JobID)
		if entry.ServerID != "" && m.blockedServers[entry.ServerID] > 0 {
			m.blockedServers[entry.ServerID]--
			if m.blockedServers[entry.ServerID] == 0 {
				delete(m.blockedServers, entry.ServerID)
			}
		}
		persistFailed := false
		if persistErr := m.persistLocked(); persistErr != nil {
			fmt.Printf("Failed to persist callback acknowledgement: %v\n", persistErr)
			persistFailed = true
		}
		m.cond.Broadcast()
		m.mu.Unlock()
		if persistFailed {
			m.schedulePersistenceRetry()
		}
		return
	}
	persistFailed := false
	if !errors.Is(err, context.Canceled) || !m.stopping {
		entry.Attempts++
		entry.NextAttempt = time.Now().UTC().Add(m.retryDelayLocked(entry.Attempts))
		if persistErr := m.persistLocked(); persistErr != nil {
			fmt.Printf("Failed to persist callback retry: %v\n", persistErr)
			persistFailed = true
		}
	}
	m.mu.Unlock()
	if persistFailed {
		m.schedulePersistenceRetry()
	}
}

func (m *Manager) retryDelayLocked(attempt int) time.Duration {
	delay := m.retryBase
	for i := 1; i < attempt && delay < 30*time.Second; i++ {
		delay *= 2
	}
	if delay > 30*time.Second {
		return 30 * time.Second
	}
	return delay
}

func (m *Manager) wakeCallbackLoop() {
	select {
	case m.callbackWake <- struct{}{}:
	default:
	}
}

func callbackReservedKey(key string) bool {
	switch key {
	case "job_id", "status", "progress", "message", "job_type", "error_message",
		"successful", "sequence", "updated_at", "request_id", "server_id":
		return true
	default:
		return false
	}
}

func webSocketReservedKey(key string) bool {
	switch key {
	case "job_id", "job_type", "status", "progress", "message", "sequence",
		"timestamp", "request_id", "server_id", "error":
		return true
	default:
		return false
	}
}
