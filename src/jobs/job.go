package jobs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
)

// Status represents the current status of a job.
type Status string

const (
	StatusPending   Status = "pending"
	StatusRunning   Status = "running"
	StatusCompleted Status = "completed"
	StatusFailed    Status = "failed"
	StatusCancelled Status = "cancelled"
)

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

const (
	defaultQueueCapacity = 100
	legacyStateVersion   = 1
	// Version 2 adds durable external-operation checkpoints. State-aware version
	// 1 daemons reject it, but older memory-only daemons do not read jobs.json at
	// all. Operators must therefore run `elytra jobs-ready-for-downgrade` after
	// stopping Elytra before installing a pre-persistence daemon.
	stateVersion       = 2
	defaultRetention   = 7 * 24 * time.Hour
	maxRequestIDLength = 128
	// A retry-safe recovery proves that the interrupted operation did not
	// commit, but it does not prove that replaying the entire job will succeed.
	// Bound automatic replays so deterministic failures (for example missing S3
	// permissions or Object Lock) eventually release the per-server job lane.
	maxRecoveryReplayAttempts = 3
)

// ProgressReporter allows jobs to report progress updates automatically.
type ProgressReporter interface {
	ReportProgress(progress int, message string)
	ReportStatus(status Status, message string)
}

// Job represents a generic job that can be executed.
type Job interface {
	GetID() string
	GetType() string
	Execute(ctx context.Context, reporter ProgressReporter) (interface{}, error)
	Validate() error
	GetProgress() int
	GetMessage() string
}

// WebSocketJob is an optional interface for jobs that need WebSocket events.
type WebSocketJob interface {
	GetServerID() string
	GetWebSocketEventType() string
	GetWebSocketEventData() map[string]interface{}
}

// JobCompletionReporter is the narrow portion of remote.Client used by the
// manager. The narrow interface also makes callback retry behavior testable.
type JobCompletionReporter interface {
	ReportJobCompletion(ctx context.Context, jobID string, data map[string]interface{}) error
}

// Instance is an immutable snapshot of a job's execution metadata when it is
// returned by GetJob or ListJobs. Manager-owned instances are never exposed.
type Instance struct {
	Job              Job         `json:"job"`
	Status           Status      `json:"status"`
	Progress         int         `json:"progress"`
	Message          string      `json:"message"`
	Error            string      `json:"error"`
	Result           interface{} `json:"result"`
	RequestID        string      `json:"request_id,omitempty"`
	CallbackSequence uint64      `json:"callback_sequence"`
	CreatedAt        time.Time   `json:"created_at"`
	UpdatedAt        time.Time   `json:"updated_at"`
}

type jobConstructor func(data map[string]interface{}) (Job, error)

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

type jobRecord struct {
	instance           Instance
	job                Job
	data               map[string]interface{}
	serverID           string
	webSocketEventType string
	webSocketEventData map[string]interface{}
	fingerprint        string

	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	doneOnce  sync.Once
	executing bool
	// admissionPending prevents a job or retry-safe recovery transition from
	// executing until a complete state write has succeeded. This is set when an
	// atomic replacement may already be visible but its directory sync failed.
	admissionPending bool

	// cancellationRequested records a best-effort request made after Execute
	// started. A running job is deliberately not terminalized here: Execute may
	// already have crossed an irreversible repository/filesystem commit. The
	// worker's actual return value remains the source of truth.
	cancellationRequested bool

	// operation is a write-ahead/commit checkpoint for jobs that mutate state
	// outside this process. recoveryRequired keeps an interrupted or ambiguous
	// operation off the normal Execute path until its RecoverOperation method
	// proves which outcome won.
	operation        *OperationCheckpoint
	recoveryRequired bool
	// recoveryResolutionPending keeps the per-server recovery barrier in place
	// until the status/operation transition proving the recovery outcome has
	// completed a full atomic state write.
	recoveryResolutionPending bool
	recoveryAttempts          int
	// recoveryReplayAttempts survives daemon restarts and bounds whole-job
	// replays after RecoveryRetrySafe. recoveryReplayPending holds the same
	// per-server barrier as unresolved recovery until the delayed replay is
	// selected, preventing ordinary work from being reordered ahead of a
	// destructive replay.
	recoveryReplayAttempts int
	recoveryReplayPending  bool
	recoveryRetryNotBefore time.Time
}

type idempotencyRecord struct {
	JobID       string `json:"job_id"`
	Fingerprint string `json:"fingerprint"`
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

// managedJob keeps the daemon job ID stable across a restart even when a
// constructor allocates a fresh implementation-specific ID while reloading.
type managedJob struct {
	id                 string
	jobType            string
	serverID           string
	webSocketEventType string
	webSocketEventData map[string]interface{}
	delegate           Job
}

func (j *managedJob) GetID() string   { return j.id }
func (j *managedJob) GetType() string { return j.jobType }
func (j *managedJob) Execute(ctx context.Context, reporter ProgressReporter) (interface{}, error) {
	if j.delegate == nil {
		return nil, errors.New("job implementation is unavailable")
	}
	return j.delegate.Execute(ctx, reporter)
}
func (j *managedJob) Validate() error {
	if j.delegate == nil {
		return errors.New("job implementation is unavailable")
	}
	return j.delegate.Validate()
}
func (j *managedJob) GetProgress() int {
	if j.delegate == nil {
		return 0
	}
	return j.delegate.GetProgress()
}
func (j *managedJob) GetMessage() string {
	if j.delegate == nil {
		return ""
	}
	return j.delegate.GetMessage()
}
func (j *managedJob) GetServerID() string           { return j.serverID }
func (j *managedJob) GetWebSocketEventType() string { return j.webSocketEventType }
func (j *managedJob) GetWebSocketEventData() map[string]interface{} {
	return cloneMap(j.webSocketEventData)
}

// snapshotJob is intentionally non-executable. It prevents callers of GetJob
// from retaining a pointer to a mutable job implementation.
type snapshotJob struct {
	id       string
	jobType  string
	progress int
	message  string
}

func (j *snapshotJob) GetID() string      { return j.id }
func (j *snapshotJob) GetType() string    { return j.jobType }
func (j *snapshotJob) GetProgress() int   { return j.progress }
func (j *snapshotJob) GetMessage() string { return j.message }
func (j *snapshotJob) Validate() error    { return nil }
func (j *snapshotJob) Execute(context.Context, ProgressReporter) (interface{}, error) {
	return nil, errors.New("job snapshots cannot be executed")
}

type snapshotWebSocketJob struct {
	*snapshotJob
	serverID           string
	webSocketEventType string
	webSocketEventData map[string]interface{}
}

func (j *snapshotWebSocketJob) GetServerID() string           { return j.serverID }
func (j *snapshotWebSocketJob) GetWebSocketEventType() string { return j.webSocketEventType }
func (j *snapshotWebSocketJob) GetWebSocketEventData() map[string]interface{} {
	return cloneMap(j.webSocketEventData)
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

	m.mu.Lock()
	if requestID != "" {
		if existing, ok := m.idempotency[requestID]; ok {
			m.mu.Unlock()
			if existing.Fingerprint != fingerprint {
				return "", fmt.Errorf("%w: %s", ErrRequestIDConflict, requestID)
			}
			return existing.JobID, nil
		}
	}
	if m.stopping {
		m.mu.Unlock()
		return "", ErrManagerStopped
	}
	serverID, _ := canonicalData["server_id"].(string)
	if serverID != "" && m.sealedServers[serverID] {
		m.mu.Unlock()
		return "", fmt.Errorf("%w: %s", ErrServerSealed, serverID)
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

	m.mu.Lock()
	if requestID != "" {
		if existing, ok := m.idempotency[requestID]; ok {
			m.mu.Unlock()
			record.cancel()
			if existing.Fingerprint != fingerprint {
				return "", fmt.Errorf("%w: %s", ErrRequestIDConflict, requestID)
			}
			return existing.JobID, nil
		}
	}
	if m.stopping {
		m.mu.Unlock()
		record.cancel()
		return "", ErrManagerStopped
	}
	if record.serverID != "" && m.sealedServers[record.serverID] {
		m.mu.Unlock()
		record.cancel()
		return "", fmt.Errorf("%w: %s", ErrServerSealed, record.serverID)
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
	managed := &managedJob{id: id, jobType: jobType, serverID: serverID, webSocketEventType: eventType, webSocketEventData: eventData, delegate: job}
	ctx, cancel := context.WithCancel(m.ctx)
	return &jobRecord{
		instance: Instance{Job: managed, Status: StatusPending, Message: "Job queued", RequestID: requestID, CreatedAt: now, UpdatedAt: now},
		job:      managed, data: cloneMap(data), serverID: serverID, webSocketEventType: eventType,
		webSocketEventData: eventData, fingerprint: fingerprint, ctx: ctx, cancel: cancel, done: make(chan struct{}),
	}, nil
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

func (r *jobRecord) snapshot() *Instance {
	baseJob := &snapshotJob{id: r.instance.Job.GetID(), jobType: r.instance.Job.GetType(), progress: r.instance.Progress, message: r.instance.Message}
	var jobSnapshot Job = baseJob
	if r.webSocketEventType != "" {
		jobSnapshot = &snapshotWebSocketJob{snapshotJob: baseJob, serverID: r.serverID,
			webSocketEventType: r.webSocketEventType, webSocketEventData: cloneMap(r.webSocketEventData)}
	}
	return &Instance{
		Job:    jobSnapshot,
		Status: r.instance.Status, Progress: r.instance.Progress, Message: r.instance.Message, Error: r.instance.Error,
		Result: cloneValue(r.instance.Result), RequestID: r.instance.RequestID, CallbackSequence: r.instance.CallbackSequence,
		CreatedAt: r.instance.CreatedAt, UpdatedAt: r.instance.UpdatedAt,
	}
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
		if !record.executing {
			m.removePendingLocked(record)
		}
		record.instance.Progress = progress
		record.instance.Message = message
		if result != nil {
			record.instance.Result = cloneValue(result)
		}
		ws := m.setTerminalLocked(record, status, record.instance.Error)
		err := m.persistLocked()
		m.mu.Unlock()
		m.wakeCallbackLoop()
		if err != nil {
			m.schedulePersistenceRetry()
		} else {
			m.publishWebSocket(ws)
		}
		return err
	}
	record.instance.Status = status
	record.instance.Progress = progress
	record.instance.Message = message
	if result != nil {
		record.instance.Result = cloneValue(result)
	}
	record.instance.UpdatedAt = time.Now().UTC()
	ws := m.queueReportLocked(record, false)
	err := m.persistLocked()
	m.mu.Unlock()
	m.wakeCallbackLoop()
	if err != nil {
		m.schedulePersistenceRetry()
	} else {
		m.publishWebSocket(ws)
	}
	return err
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
		m.wakeCallbackLoop()
		if err != nil {
			m.schedulePersistenceRetry()
		} else {
			m.publishWebSocket(ws)
		}
		return err
	}

	record.cancel()
	m.removePendingLocked(record)
	record.instance.Message = "Job cancelled before execution"
	record.instance.Error = "Cancelled by user"
	ws := m.setTerminalLocked(record, StatusCancelled, record.instance.Error)
	err := m.persistLocked()
	m.cond.Broadcast()
	m.mu.Unlock()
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
			// Sealing rejects new work, but an already-prepared operation must still
			// reconcile to an authoritative outcome before server deletion can
			// proceed. Blocking recovery here would make SealServerAndWait time out
			// forever or tempt callers to hide an external mutation as cancelled.
			if record.admissionPending {
				continue
			}
			if replaying && !record.recoveryRetryNotBefore.IsZero() && time.Now().Before(record.recoveryRetryNotBefore) {
				continue
			}
			if record.serverID != "" && ((m.sealedServers[record.serverID] && !recovering && !replaying) ||
				(m.recoveryServers[record.serverID] > 0 && !recovering && !replaying) ||
				m.activeServers[record.serverID] != "" || m.blockedServers[record.serverID] > 0) {
				continue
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

func (m *Manager) finishRecovery(jobID string, decision RecoveryDecision, recoveryErr error) {
	if recoveryErr != nil {
		decision = RecoveryDecision{Disposition: RecoveryUnresolved, Reason: recoveryErr.Error()}
	}
	if err := decision.Validate(); err != nil {
		decision = RecoveryDecision{Disposition: RecoveryUnresolved, Reason: fmt.Sprintf("invalid recovery decision: %v", err)}
	}

	switch decision.Disposition {
	case RecoveryCompleted:
		m.mu.Lock()
		record, ok := m.jobs[jobID]
		if !ok {
			m.mu.Unlock()
			return
		}
		if record.operation != nil && record.operation.Phase == OperationPrepared {
			committed, err := record.operation.WithCommittedResult(decision.Result, time.Now().UTC())
			if err != nil {
				m.mu.Unlock()
				m.deferRecovery(jobID, fmt.Sprintf("could not commit recovered result: %v", err))
				return
			}
			record.operation = &committed
			if err := m.persistLocked(); err != nil {
				m.mu.Unlock()
				m.schedulePersistenceRetry()
			} else {
				m.mu.Unlock()
			}
		} else {
			m.mu.Unlock()
		}
		m.finishExecution(jobID, decision.Result, nil)

	case RecoveryRetrySafe:
		m.mu.Lock()
		record, ok := m.jobs[jobID]
		if !ok {
			m.mu.Unlock()
			return
		}
		if record.cancellationRequested {
			record.recoveryResolutionPending = true
			record.operation = nil
			m.mu.Unlock()
			m.finishExecution(jobID, nil, errors.New("job stopped before its external operation committed"))
			return
		}
		if record.recoveryReplayAttempts >= maxRecoveryReplayAttempts {
			record.recoveryResolutionPending = true
			record.operation = nil
			record.recoveryRetryNotBefore = time.Time{}
			m.setRecoveryReplayPendingLocked(record, false)
			m.mu.Unlock()
			m.finishExecution(jobID, nil, fmt.Errorf(
				"automatic recovery replay limit reached after %d attempts: %s; correct the underlying failure and submit a new job",
				maxRecoveryReplayAttempts,
				decision.Reason,
			))
			return
		}
		record.recoveryReplayAttempts++
		delay := m.retryDelayLocked(record.recoveryReplayAttempts)
		retryNotBefore := time.Now().UTC().Add(delay)
		record.executing = false
		record.recoveryResolutionPending = true
		record.admissionPending = true
		record.recoveryAttempts = 0
		record.operation = nil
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
		for _, pending := range m.pending {
			if pending == current {
				return
			}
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

func (m *Manager) setRecoveryRequiredLocked(record *jobRecord, required bool) {
	if record == nil || record.recoveryRequired == required {
		return
	}
	record.recoveryRequired = required
	if record.serverID == "" {
		return
	}
	if m.recoveryServers == nil {
		m.recoveryServers = make(map[string]int)
	}
	if required {
		m.recoveryServers[record.serverID]++
		return
	}
	if m.recoveryServers[record.serverID] > 1 {
		m.recoveryServers[record.serverID]--
	} else {
		delete(m.recoveryServers, record.serverID)
	}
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
	if record.serverID == "" {
		return
	}
	if m.recoveryServers == nil {
		m.recoveryServers = make(map[string]int)
	}
	if pending {
		m.recoveryServers[record.serverID]++
		return
	}
	if m.recoveryServers[record.serverID] > 1 {
		m.recoveryServers[record.serverID]--
	} else {
		delete(m.recoveryServers, record.serverID)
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

func (m *Manager) queueReportLocked(record *jobRecord, terminal bool) *webSocketDelivery {
	record.instance.CallbackSequence++
	payload := m.callbackPayloadLocked(record)
	if m.reporter != nil {
		delivery := callbackDelivery{JobID: record.instance.Job.GetID(), Sequence: record.instance.CallbackSequence, Terminal: terminal, Payload: cloneMap(payload)}
		m.callbackQueue = append(m.callbackQueue, delivery)
		if terminal {
			if previous, exists := m.outbox[record.instance.Job.GetID()]; exists && previous.ServerID != "" {
				m.blockedServers[previous.ServerID]--
				if m.blockedServers[previous.ServerID] == 0 {
					delete(m.blockedServers, previous.ServerID)
				}
			}
			m.outbox[record.instance.Job.GetID()] = &outboxRecord{JobID: record.instance.Job.GetID(), ServerID: record.serverID,
				Sequence: record.instance.CallbackSequence, Payload: cloneMap(payload), NextAttempt: time.Now().UTC()}
			if record.serverID != "" {
				m.blockedServers[record.serverID]++
			}
		}
	}
	return m.webSocketPayloadLocked(record)
}

func (m *Manager) callbackPayloadLocked(record *jobRecord) map[string]interface{} {
	payload := map[string]interface{}{
		"job_id": record.instance.Job.GetID(), "status": string(record.instance.Status), "progress": record.instance.Progress,
		"message": record.instance.Message, "job_type": record.instance.Job.GetType(), "error_message": record.instance.Error,
		"successful": record.instance.Status == StatusCompleted, "sequence": record.instance.CallbackSequence,
		"updated_at": record.instance.UpdatedAt.Unix(),
	}
	if record.serverID != "" {
		payload["server_id"] = record.serverID
	}
	if record.instance.RequestID != "" {
		payload["request_id"] = record.instance.RequestID
	}
	if isTerminal(record.instance.Status) && record.instance.Result != nil {
		if resultMap, ok := cloneValue(record.instance.Result).(map[string]interface{}); ok {
			for key, value := range resultMap {
				if !callbackReservedKey(key) {
					payload[key] = value
				}
			}
		}
	}
	return payload
}

func (m *Manager) webSocketPayloadLocked(record *jobRecord) *webSocketDelivery {
	if m.serverManager == nil || record.serverID == "" || record.webSocketEventType == "" {
		return nil
	}
	data := map[string]interface{}{
		"job_id": record.instance.Job.GetID(), "job_type": record.instance.Job.GetType(), "status": string(record.instance.Status),
		"progress": record.instance.Progress, "message": record.instance.Message, "sequence": record.instance.CallbackSequence,
		"timestamp": record.instance.UpdatedAt.Unix(), "server_id": record.serverID,
	}
	if record.instance.RequestID != "" {
		data["request_id"] = record.instance.RequestID
	}
	for key, value := range cloneMap(record.webSocketEventData) {
		if !webSocketReservedKey(key) {
			data[key] = value
		}
	}
	if record.instance.Error != "" {
		data["error"] = record.instance.Error
	}
	if isTerminal(record.instance.Status) && record.instance.Result != nil {
		if resultMap, ok := cloneValue(record.instance.Result).(map[string]interface{}); ok {
			for key, value := range resultMap {
				if !webSocketReservedKey(key) {
					data[key] = value
				}
			}
		}
	}
	return &webSocketDelivery{manager: m.serverManager, serverID: record.serverID, eventType: record.webSocketEventType, data: data}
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
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return
		case <-m.callbackWake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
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
		if persisted.RecoveryReplayAttempts < 0 || persisted.RecoveryReplayAttempts > maxRecoveryReplayAttempts {
			return fmt.Errorf("invalid recovery replay attempt count for job %s: %d", persisted.ID, persisted.RecoveryReplayAttempts)
		}
		retryNotBefore := time.Time{}
		if persisted.RecoveryRetryNotBefore != nil {
			retryNotBefore = persisted.RecoveryRetryNotBefore.UTC()
			if retryNotBefore.IsZero() || persisted.Status != StatusPending || persisted.RecoveryReplayAttempts == 0 {
				return fmt.Errorf("invalid recovery replay deadline for job %s", persisted.ID)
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
		managed := &managedJob{id: persisted.ID, jobType: persisted.Type, serverID: persisted.ServerID,
			webSocketEventType: persisted.WebSocketEventType, webSocketEventData: cloneMap(persisted.WebSocketEventData), delegate: delegate}
		operation, operationErr := cloneOperationCheckpoint(persisted.Operation)
		if operationErr != nil {
			return fmt.Errorf("invalid operation checkpoint for job %s: %w", persisted.ID, operationErr)
		}
		ctx, cancel := context.WithCancel(m.ctx)
		record := &jobRecord{
			instance: Instance{Job: managed, Status: persisted.Status, Progress: persisted.Progress, Message: persisted.Message,
				Error: persisted.Error, Result: cloneValue(persisted.Result), RequestID: persisted.RequestID,
				CallbackSequence: persisted.CallbackSequence, CreatedAt: persisted.CreatedAt, UpdatedAt: persisted.UpdatedAt},
			job: managed, data: cloneMap(persisted.Data), serverID: persisted.ServerID,
			webSocketEventType: persisted.WebSocketEventType, webSocketEventData: cloneMap(persisted.WebSocketEventData),
			fingerprint: persisted.Fingerprint, ctx: ctx, cancel: cancel, done: make(chan struct{}), operation: operation,
			recoveryReplayAttempts: persisted.RecoveryReplayAttempts, recoveryRetryNotBefore: retryNotBefore,
		}
		loadedJobs[persisted.ID] = record
		if persisted.Status == StatusPending && constructorErr == nil {
			if operation != nil {
				return fmt.Errorf("pending job %s unexpectedly contains an operation checkpoint", persisted.ID)
			}
			if record.recoveryReplayAttempts > 0 {
				record.recoveryReplayPending = true
				if record.serverID != "" {
					loadedRecoveryServers[record.serverID]++
				}
				if !record.recoveryRetryNotBefore.IsZero() && now.Before(record.recoveryRetryNotBefore) {
					loadedReplayWakes[persisted.ID] = record.recoveryRetryNotBefore
				}
			}
			loadedPending = append(loadedPending, record)
			continue
		}
		if persisted.Status == StatusRunning {
			// Version 1 predates durable external-operation checkpoints. Every
			// production job type in this manager mutates backup/filesystem state,
			// so a running entry without evidence has an unknowable outcome even if
			// its constructor is temporarily unavailable during an upgrade.
			if state.Version == legacyStateVersion && operation == nil {
				return fmt.Errorf("%w: job %s (%s)", ErrLegacyRunningMutation, persisted.ID, persisted.Type)
			}
			if operation != nil && operation.Phase == OperationCommitted {
				record.instance.Status = StatusCompleted
				record.instance.Progress = 100
				record.instance.Message = "Recovered committed job after daemon restart"
				record.instance.Error = ""
				record.instance.Result = cloneValue(operation.Result)
				record.instance.UpdatedAt = now
				record.operation = nil
				record.cancel()
				record.doneOnce.Do(func() { close(record.done) })
				continue
			}
			if constructorErr == nil {
				if _, recoverable := recoverableJob(record.job); recoverable {
					record.recoveryRequired = true
					if record.serverID != "" {
						loadedRecoveryServers[record.serverID]++
					}
					record.instance.Message = "Reconciling job interrupted by daemon restart"
					record.instance.Error = ""
					record.instance.UpdatedAt = now
					loadedPending = append(loadedPending, record)
					continue
				}
			}
			record.instance.Status = StatusFailed
			record.instance.Message = "Job interrupted by daemon restart"
			if constructorErr != nil {
				record.instance.Error = constructorErr.Error()
			} else {
				record.instance.Error = "Job was running when the daemon stopped and has no recovery contract"
			}
			record.instance.UpdatedAt = now
		} else if persisted.Status == StatusPending && constructorErr != nil {
			record.instance.Status = StatusFailed
			record.instance.Message = "Job could not be restored"
			record.instance.Error = constructorErr.Error()
			record.instance.UpdatedAt = now
		}
		record.cancel()
		record.doneOnce.Do(func() { close(record.done) })
	}

	loadedIdempotency := make(map[string]idempotencyRecord, len(state.Idempotency))
	for requestID, entry := range state.Idempotency {
		if requestID == "" || entry.JobID == "" || entry.Fingerprint == "" {
			return fmt.Errorf("invalid persisted idempotency record %q", requestID)
		}
		if _, exists := loadedJobs[entry.JobID]; !exists {
			return fmt.Errorf("idempotency record %q references missing job %s", requestID, entry.JobID)
		}
		job := loadedJobs[entry.JobID]
		if job.fingerprint != entry.Fingerprint || job.instance.RequestID != requestID {
			return fmt.Errorf("idempotency record %q does not match job %s", requestID, entry.JobID)
		}
		loadedIdempotency[requestID] = entry
	}
	loadedOutbox := make(map[string]*outboxRecord, len(state.Outbox))
	loadedBlocked := make(map[string]int)
	for jobID, entry := range state.Outbox {
		if entry == nil || entry.JobID != jobID || entry.Sequence == 0 {
			return fmt.Errorf("invalid persisted callback for job %s", jobID)
		}
		if _, exists := loadedJobs[jobID]; !exists {
			return fmt.Errorf("callback references missing job %s", jobID)
		}
		copyEntry := *entry
		copyEntry.Payload = cloneMap(entry.Payload)
		loadedOutbox[jobID] = &copyEntry
		if entry.ServerID != "" {
			loadedBlocked[entry.ServerID]++
		}
	}
	m.jobs = loadedJobs
	m.pending = loadedPending
	m.idempotency = loadedIdempotency
	m.outbox = loadedOutbox
	m.blockedServers = loadedBlocked
	m.recoveryServers = loadedRecoveryServers
	for jobID, retryNotBefore := range loadedReplayWakes {
		m.scheduleRecoveryReplayWake(jobID, retryNotBefore)
	}
	for _, record := range loadedJobs {
		if record.instance.Status == StatusFailed && (record.instance.Message == "Job interrupted by daemon restart" || record.instance.Message == "Job could not be restored") {
			m.queueReportLocked(record, true)
		} else if record.instance.Status == StatusCompleted && record.instance.Message == "Recovered committed job after daemon restart" {
			m.queueReportLocked(record, true)
		}
	}
	return m.persistLocked()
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
		state.Jobs = append(state.Jobs, persistedJob{
			ID: id, Type: record.instance.Job.GetType(), ServerID: record.serverID, Data: cloneMap(record.data), Fingerprint: record.fingerprint,
			Status: record.instance.Status, Progress: record.instance.Progress, Message: record.instance.Message, Error: record.instance.Error,
			Result: cloneValue(record.instance.Result), RequestID: record.instance.RequestID, CallbackSequence: record.instance.CallbackSequence,
			CreatedAt: record.instance.CreatedAt, UpdatedAt: record.instance.UpdatedAt, WebSocketEventType: record.webSocketEventType,
			WebSocketEventData: cloneMap(record.webSocketEventData), Operation: record.operation,
			RecoveryReplayAttempts: record.recoveryReplayAttempts, RecoveryRetryNotBefore: retryNotBefore,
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

func canonicalJobData(jobType string, data map[string]interface{}) (map[string]interface{}, string, error) {
	input := struct {
		Type string                 `json:"type"`
		Data map[string]interface{} `json:"data"`
	}{Type: jobType, Data: data}
	encoded, err := json.Marshal(input)
	if err != nil {
		return nil, "", err
	}
	var canonical struct {
		Type string                 `json:"type"`
		Data map[string]interface{} `json:"data"`
	}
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

func cloneMap(value map[string]interface{}) map[string]interface{} {
	if value == nil {
		return nil
	}
	cloned, _ := cloneValue(value).(map[string]interface{})
	return cloned
}

func cloneValue(value interface{}) interface{} {
	if value == nil {
		return nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprintf("%v", value)
	}
	var cloned interface{}
	if err := json.Unmarshal(encoded, &cloned); err != nil {
		return fmt.Sprintf("%v", value)
	}
	return cloned
}

func validStatus(status Status) bool {
	switch status {
	case StatusPending, StatusRunning, StatusCompleted, StatusFailed, StatusCancelled:
		return true
	default:
		return false
	}
}

func isTerminal(status Status) bool {
	return status == StatusCompleted || status == StatusFailed || status == StatusCancelled
}
