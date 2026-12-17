package jobs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"
)

const maxRequestIDLength = 128

type idempotencyRecord struct {
	JobID       string `json:"job_id"`
	Fingerprint string `json:"fingerprint"`
}

// CreateJob preserves the legacy API and always creates a fresh daemon job.
func (m *Manager) CreateJob(jobType string, data map[string]interface{}) (string, error) {
	return m.CreateJobWithRequestID(jobType, data, "")
}

// CreateJobWithRequestID creates work idempotently when requestID is non-empty.
func (m *Manager) CreateJobWithRequestID(jobType string, data map[string]interface{}, requestID string) (string, error) {
	if err := validateRequestID(requestID); err != nil {
		return "", err
	}
	canonicalData, fingerprint, err := canonicalJobData(jobType, data)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidJob, err)
	}

	serverID, _ := canonicalData["server_id"].(string)
	m.mu.Lock()
	if existingID, err := m.checkAdmissionLocked(requestID, fingerprint, serverID); err != nil || existingID != "" {
		m.mu.Unlock()
		return existingID, err
	}
	constructor, exists := m.jobTypes[jobType]
	m.mu.Unlock()
	if !exists {
		return "", fmt.Errorf("%w: %s", ErrUnknownJobType, jobType)
	}

	job, err := constructAndValidateJob(constructor, cloneMap(canonicalData))
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidJob, err)
	}
	record, err := m.newRecord(job.GetID(), jobType, job, canonicalData, requestID, fingerprint, time.Now().UTC())
	if err != nil {
		return "", err
	}

	// Another request may have claimed the ID or sealed the server while
	// the constructor ran outside the lock. The job can also supply a server ID.
	m.mu.Lock()
	if existingID, err := m.checkAdmissionLocked(requestID, fingerprint, record.serverID); err != nil || existingID != "" {
		m.mu.Unlock()
		record.cancel()
		return existingID, err
	}
	if len(m.pending) >= m.queueLimit {
		m.mu.Unlock()
		record.cancel()
		return "", ErrQueueFull
	}
	if _, exists := m.jobs[record.instance.Job.GetID()]; exists {
		m.mu.Unlock()
		record.cancel()
		return "", fmt.Errorf("duplicate job ID: %s", record.instance.Job.GetID())
	}

	callbackMark := len(m.callbackQueue)
	jobID := record.instance.Job.GetID()
	m.jobs[jobID] = record
	m.pending = append(m.pending, record)
	if requestID != "" {
		m.idempotency[requestID] = idempotencyRecord{JobID: jobID, Fingerprint: fingerprint}
	}
	ws := m.queueReportLocked(record, false)
	if err := m.persistLocked(); err != nil {
		if atomicWriteMayHavePublished(err) {
			// The replacement is already visible and may survive a crash. Retain
			// the binding and report it as admitted, but do not let the worker run
			// until a later complete write proves the state durable.
			record.admissionPending = true
			m.mu.Unlock()
			m.schedulePersistenceRetry()
			m.wakeCallbackLoop()
			m.publishWebSocket(ws)
			return jobID, nil
		}
		delete(m.jobs, jobID)
		m.pending = m.pending[:len(m.pending)-1]
		if requestID != "" {
			delete(m.idempotency, requestID)
		}
		m.callbackQueue = m.callbackQueue[:callbackMark]
		m.mu.Unlock()
		record.cancel()
		return "", fmt.Errorf("persist job creation: %w", err)
	}
	m.cond.Broadcast()
	m.mu.Unlock()
	m.wakeCallbackLoop()
	m.publishWebSocket(ws)
	return jobID, nil
}

// checkAdmissionLocked returns an existing job ID for an idempotent retry.
// An empty ID and nil error allow a new job to proceed.
func (m *Manager) checkAdmissionLocked(requestID, fingerprint, serverID string) (string, error) {
	if existing, ok := m.idempotency[requestID]; requestID != "" && ok {
		if existing.Fingerprint != fingerprint {
			return "", fmt.Errorf("%w: %s", ErrRequestIDConflict, requestID)
		}
		return existing.JobID, nil
	}
	if m.stopping {
		return "", ErrManagerStopped
	}
	if serverID != "" && m.sealedServers[serverID] {
		return "", fmt.Errorf("%w: %s", ErrServerSealed, serverID)
	}
	return "", nil
}

func (m *Manager) newRecord(id, jobType string, job Job, data map[string]interface{}, requestID, fingerprint string, now time.Time) (*jobRecord, error) {
	if id == "" {
		return nil, errors.New("job constructor returned an empty ID")
	}
	serverID, _ := data["server_id"].(string)
	eventType := ""
	var eventData map[string]interface{}
	if websocketJob, ok := job.(WebSocketJob); ok {
		if candidate := websocketJob.GetServerID(); candidate != "" {
			serverID = candidate
		}
		eventType = websocketJob.GetWebSocketEventType()
		eventData = cloneMap(websocketJob.GetWebSocketEventData())
	}
	managed := &managedJob{
		id: id, jobType: jobType, serverID: serverID, delegate: job,
		webSocketEventType: eventType, webSocketEventData: eventData,
	}
	ctx, cancel := context.WithCancel(m.ctx)
	return &jobRecord{
		instance: Instance{
			Job: managed, Status: StatusPending, Message: "Job queued",
			RequestID: requestID, CreatedAt: now, UpdatedAt: now,
		},
		job: managed, data: cloneMap(data), serverID: serverID,
		webSocketEventType: eventType, webSocketEventData: eventData,
		fingerprint: fingerprint,
		ctx:         ctx, cancel: cancel, done: make(chan struct{}),
	}, nil
}

func canonicalJobData(jobType string, data map[string]interface{}) (map[string]interface{}, string, error) {
	type request struct {
		Type string                 `json:"type"`
		Data map[string]interface{} `json:"data"`
	}
	encoded, err := json.Marshal(request{Type: jobType, Data: data})
	if err != nil {
		return nil, "", err
	}
	var canonical request
	if err := json.Unmarshal(encoded, &canonical); err != nil {
		return nil, "", err
	}
	if canonical.Data == nil {
		canonical.Data = map[string]interface{}{}
	}
	normalized, err := json.Marshal(canonical)
	if err != nil {
		return nil, "", err
	}
	hash := sha256.Sum256(normalized)
	return canonical.Data, hex.EncodeToString(hash[:]), nil
}

func constructAndValidateJob(constructor jobConstructor, data map[string]interface{}) (job Job, err error) {
	if constructor == nil {
		return nil, errors.New("job constructor is nil")
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			job = nil
			err = fmt.Errorf("job constructor panicked: %v", recovered)
		}
	}()
	job, err = constructor(data)
	if err != nil {
		return nil, fmt.Errorf("constructor failed: %w", err)
	}
	if job == nil {
		return nil, errors.New("constructor returned a nil job")
	}
	if err := job.Validate(); err != nil {
		return nil, fmt.Errorf("validation failed: %w", err)
	}
	return job, nil
}

func validateRequestID(requestID string) error {
	if requestID == "" {
		return nil
	}
	if len(requestID) > maxRequestIDLength {
		return fmt.Errorf("%w: exceeds %d bytes", ErrInvalidRequestID, maxRequestIDLength)
	}
	if !utf8.ValidString(requestID) {
		return fmt.Errorf("%w: must be valid UTF-8", ErrInvalidRequestID)
	}
	for _, value := range requestID {
		if value <= ' ' || value == 0x7f {
			return fmt.Errorf("%w: must not contain whitespace or control characters", ErrInvalidRequestID)
		}
	}
	return nil
}
