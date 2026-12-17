package jobs

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/pyrohost/elytra/src/server"
)

const defaultQueueCapacity = 100

var (
	// ErrQueueFull is returned without retaining a job or idempotency record.
	ErrQueueFull = errors.New("job queue is full")
	// ErrRequestIDConflict indicates that a request ID was reused for different work.
	ErrRequestIDConflict = errors.New("request_id was already used with a different job")
	// ErrServerSealed indicates that deletion has sealed a server against new work.
	ErrServerSealed = errors.New("server is sealed against new jobs")
	// ErrManagerStopped indicates that the manager is shutting down.
	ErrManagerStopped = errors.New("job manager is stopped")
	// ErrUnknownJobType indicates that the requested constructor is not registered.
	ErrUnknownJobType = errors.New("unknown job type")
	// ErrInvalidJob indicates that a constructor or job validation rejected the payload.
	ErrInvalidJob = errors.New("invalid job payload")
	// ErrInvalidRequestID indicates that the optional idempotency key is malformed.
	ErrInvalidRequestID = errors.New("invalid request_id")
	// ErrLegacyRunningMutation indicates that a checkpoint-less legacy mutating
	// job cannot be proven safe to resume during an upgrade.
	ErrLegacyRunningMutation = errors.New("legacy running mutation has no durable checkpoint evidence")
)

// Manager handles job execution, persistence, callbacks, and lifecycle.
type Manager struct {
	mu   sync.Mutex
	cond *sync.Cond

	jobs        map[string]*jobRecord
	jobTypes    map[string]jobConstructor
	idempotency map[string]idempotencyRecord
	pending     []*jobRecord
	queueLimit  int
	workers     int

	reporter      JobCompletionReporter
	serverManager *server.Manager

	activeServers   map[string]string
	blockedServers  map[string]int
	recoveryServers map[string]int
	sealedServers   map[string]bool

	outbox        map[string]*outboxRecord
	callbackQueue []callbackDelivery
	callbackWake  chan struct{}
	retryBase     time.Duration
	retention     time.Duration

	statePath  string
	started    bool
	stopping   bool
	ctx        context.Context
	cancel     context.CancelFunc
	workerWG   sync.WaitGroup
	callbackWG sync.WaitGroup
	persistWG  sync.WaitGroup

	persistenceRetrying bool
	stateWriter         func(string, []byte) error
}

// NewManager creates a job manager with the legacy queue capacity.
func NewManager(workers int) *Manager {
	return NewManagerWithQueue(workers, defaultQueueCapacity)
}

// NewManagerWithQueue creates a manager with an explicit pending queue limit.
func NewManagerWithQueue(workers, queueLimit int) *Manager {
	if workers < 0 {
		workers = 0
	}
	if queueLimit < 1 {
		queueLimit = 1
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		jobs:            make(map[string]*jobRecord),
		jobTypes:        make(map[string]jobConstructor),
		idempotency:     make(map[string]idempotencyRecord),
		queueLimit:      queueLimit,
		workers:         workers,
		activeServers:   make(map[string]string),
		blockedServers:  make(map[string]int),
		recoveryServers: make(map[string]int),
		sealedServers:   make(map[string]bool),
		outbox:          make(map[string]*outboxRecord),
		callbackWake:    make(chan struct{}, 1),
		retryBase:       time.Second,
		retention:       defaultRetention,
		ctx:             ctx,
		cancel:          cancel,
	}
	m.cond = sync.NewCond(&m.mu)
	return m
}

// RegisterJobType registers a constructor for a specific type.
func (m *Manager) RegisterJobType(jobType string, constructor func(data map[string]interface{}) (Job, error)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobTypes[jobType] = constructor
}

// GetJob returns a safe snapshot rather than the manager-owned instance.
func (m *Manager) GetJob(jobID string) (*Instance, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	record, exists := m.jobs[jobID]
	if !exists {
		return nil, false
	}
	return record.snapshot(), true
}

// ListJobs returns stable snapshots sorted by creation time and daemon ID.
func (m *Manager) ListJobs() []*Instance {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]*Instance, 0, len(m.jobs))
	for _, record := range m.jobs {
		result = append(result, record.snapshot())
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].CreatedAt.Equal(result[j].CreatedAt) {
			return result[i].Job.GetID() < result[j].Job.GetID()
		}
		return result[i].CreatedAt.Before(result[j].CreatedAt)
	})
	return result
}

// UpdateJob updates a job using terminal compare-and-set semantics.
func (m *Manager) UpdateJob(jobID string, status Status, progress int, message string, result interface{}) error {
	if !validStatus(status) {
		return fmt.Errorf("invalid job status: %s", status)
	}
	m.mu.Lock()
	record, exists := m.jobs[jobID]
	if !exists {
		m.mu.Unlock()
		return fmt.Errorf("job not found: %s", jobID)
	}
	if isTerminal(record.instance.Status) {
		m.mu.Unlock()
		return fmt.Errorf("job already finished with status %s", record.instance.Status)
	}
	if !isTerminal(status) && status != record.instance.Status {
		m.mu.Unlock()
		return fmt.Errorf("invalid job status transition: %s to %s", record.instance.Status, status)
	}
	if isTerminal(status) {
		if record.recoveryRequired || (record.operation != nil && record.operation.Phase == OperationPrepared) {
			m.mu.Unlock()
			return errors.New("a job awaiting operation recovery can only be terminalized by its recovery worker")
		}
		if record.executing {
			m.mu.Unlock()
			return errors.New("an executing job can only be terminalized by its worker")
		}
		if status == StatusCancelled {
			record.cancel()
		}
		m.removePendingLocked(record)
	}
	record.instance.Progress = progress
	record.instance.Message = message
	if result != nil {
		record.instance.Result = cloneValue(result)
	}
	var ws *webSocketDelivery
	if isTerminal(status) {
		ws = m.setTerminalLocked(record, status, record.instance.Error)
	} else {
		record.instance.UpdatedAt = time.Now().UTC()
		ws = m.queueReportLocked(record, false)
	}
	err := m.persistLocked()
	m.mu.Unlock()
	return m.publishUpdate(ws, err)
}

// CancelJob cancels pending work before execution or signals a running job's
// context. Once Execute has started or a prepared operation is awaiting
// reconciliation, cancellation is only a request: the worker owns the terminal
// outcome so a late cancellation cannot hide an already-committed backup,
// deletion, or restore.
func (m *Manager) CancelJob(jobID string) error {
	m.mu.Lock()
	record, exists := m.jobs[jobID]
	if !exists {
		m.mu.Unlock()
		return fmt.Errorf("job not found: %s", jobID)
	}
	if isTerminal(record.instance.Status) {
		m.mu.Unlock()
		return fmt.Errorf("job already finished with status %s", record.instance.Status)
	}
	if record.executing || record.recoveryRequired {
		if record.cancellationRequested {
			m.mu.Unlock()
			return nil
		}
		record.cancellationRequested = true
		record.cancel()
		if record.recoveryRequired {
			record.instance.Message = "Cancellation requested; waiting for operation recovery"
		} else {
			record.instance.Message = "Cancellation requested; waiting for execution to stop"
		}
		record.instance.Error = ""
		record.instance.UpdatedAt = time.Now().UTC()
		ws := m.queueReportLocked(record, false)
		err := m.persistLocked()
		m.mu.Unlock()
		return m.publishUpdate(ws, err)
	}

	record.cancel()
	m.removePendingLocked(record)
	record.instance.Message = "Job cancelled before execution"
	record.instance.Error = "Cancelled by user"
	ws := m.setTerminalLocked(record, StatusCancelled, record.instance.Error)
	err := m.persistLocked()
	m.cond.Broadcast()
	m.mu.Unlock()
	return m.publishUpdate(ws, err)
}

// Deliver the update outside the lock, once both job state and any
// terminal callback have been written.
func (m *Manager) publishUpdate(ws *webSocketDelivery, err error) error {
	m.wakeCallbackLoop()
	if err != nil {
		m.schedulePersistenceRetry()
	} else {
		m.publishWebSocket(ws)
	}
	return err
}

// SealServerAndWait rejects new work, cancels existing work, and waits for Execute to return.
func (m *Manager) SealServerAndWait(ctx context.Context, serverID string) error {
	m.mu.Lock()
	m.sealedServers[serverID] = true
	waits := make([]<-chan struct{}, 0)
	websocketEvents := make([]*webSocketDelivery, 0)
	for _, record := range m.jobs {
		if record.serverID != serverID {
			continue
		}
		awaitsAuthoritativeOutcome := record.executing || record.recoveryRequired
		if awaitsAuthoritativeOutcome {
			waits = append(waits, record.done)
		}
		if isTerminal(record.instance.Status) {
			continue
		}
		record.cancel()
		if awaitsAuthoritativeOutcome {
			record.cancellationRequested = true
			if record.recoveryRequired {
				record.instance.Message = "Server deletion is waiting for operation recovery"
			} else {
				record.instance.Message = "Cancellation requested because server is being deleted"
			}
			record.instance.Error = ""
			record.instance.UpdatedAt = time.Now().UTC()
			websocketEvents = append(websocketEvents, m.queueReportLocked(record, false))
			continue
		}
		m.removePendingLocked(record)
		record.instance.Message = "Job cancelled before execution because server is being deleted"
		record.instance.Error = "Server deletion cancelled this job"
		websocketEvents = append(websocketEvents, m.setTerminalLocked(record, StatusCancelled, record.instance.Error))
	}
	persistErr := m.persistLocked()
	m.cond.Broadcast()
	m.mu.Unlock()
	m.wakeCallbackLoop()
	if persistErr != nil {
		m.schedulePersistenceRetry()
	} else {
		for _, event := range websocketEvents {
			m.publishWebSocket(event)
		}
	}
	for _, done := range waits {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// A server must not disappear from the Panel before its cancellation or
	// completion callbacks are acknowledged. Context cancellation wakes the
	// condition variable so this wait remains bounded without polling.
	m.mu.Lock()
	stopWake := context.AfterFunc(ctx, func() {
		m.mu.Lock()
		m.cond.Broadcast()
		m.mu.Unlock()
	})
	for m.blockedServers[serverID] > 0 && ctx.Err() == nil {
		m.cond.Wait()
	}
	waitErr := ctx.Err()
	m.mu.Unlock()
	stopWake()
	if waitErr != nil {
		return waitErr
	}
	return persistErr
}

// SealServer rejects future jobs for a server without changing existing job
// state. Startup uses this to reapply durable deletion tombstones before
// persisted pending jobs or new HTTP requests can be admitted.
func (m *Manager) SealServer(serverID string) {
	m.mu.Lock()
	m.sealedServers[serverID] = true
	m.cond.Broadcast()
	m.mu.Unlock()
}

// UnsealServer allows jobs for a server after a failed or aborted deletion.
func (m *Manager) UnsealServer(serverID string) {
	m.mu.Lock()
	delete(m.sealedServers, serverID)
	m.cond.Broadcast()
	m.mu.Unlock()
}

func (m *Manager) removePendingLocked(target *jobRecord) {
	for index, record := range m.pending {
		if record == target {
			m.pending = append(m.pending[:index], m.pending[index+1:]...)
			return
		}
	}
}

func (m *Manager) pendingContainsLocked(target *jobRecord) bool {
	for _, record := range m.pending {
		if record == target {
			return true
		}
	}
	return false
}
