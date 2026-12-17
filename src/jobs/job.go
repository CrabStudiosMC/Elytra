package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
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

func (r *jobRecord) snapshot() *Instance {
	snapshot := r.instance
	snapshot.Result = cloneValue(snapshot.Result)
	baseJob := &snapshotJob{
		id:       snapshot.Job.GetID(),
		jobType:  snapshot.Job.GetType(),
		progress: snapshot.Progress,
		message:  snapshot.Message,
	}
	snapshot.Job = baseJob
	if r.webSocketEventType != "" {
		snapshot.Job = &snapshotWebSocketJob{
			snapshotJob:        baseJob,
			serverID:           r.serverID,
			webSocketEventType: r.webSocketEventType,
			webSocketEventData: cloneMap(r.webSocketEventData),
		}
	}
	return &snapshot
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
