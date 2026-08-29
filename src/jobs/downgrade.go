package jobs

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

var (
	// ErrStateLocked indicates that another Elytra process currently owns the
	// durable job-state lock. The downgrade readiness check deliberately uses
	// the same lock as the daemon so it cannot race new job admission.
	ErrStateLocked = errors.New("durable job state is locked by another Elytra process")
	// ErrDowngradeUnsafe indicates that jobs.json still contains work whose
	// outcome or callback would be lost by a pre-persistence daemon.
	ErrDowngradeUnsafe = errors.New("durable job state is not safe to downgrade")
)

// StateLock is an advisory, process-scoped lock for jobs.json. All current
// Elytra daemons acquire it before loading server or job state, and the
// downgrade verifier acquires it non-blockingly after the daemon is stopped.
type StateLock struct {
	file *os.File
}

// AcquireStateLock exclusively locks the sibling jobs.json.lock file.
func AcquireStateLock(statePath string) (*StateLock, error) {
	if statePath == "" {
		return nil, errors.New("durable job state path is empty")
	}
	if err := os.MkdirAll(filepath.Dir(statePath), 0o700); err != nil {
		return nil, fmt.Errorf("create durable job state directory: %w", err)
	}
	lockPath := statePath + ".lock"
	file, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open durable job state lock: %w", err)
	}
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("secure durable job state lock: %w", err)
	}
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = file.Close()
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, ErrStateLocked
		}
		return nil, fmt.Errorf("lock durable job state: %w", err)
	}
	return &StateLock{file: file}, nil
}

// Close releases the durable state lock.
func (l *StateLock) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	file := l.file
	l.file = nil
	unlockErr := unix.Flock(int(file.Fd()), unix.LOCK_UN)
	closeErr := file.Close()
	if unlockErr != nil {
		return fmt.Errorf("unlock durable job state: %w", unlockErr)
	}
	return closeErr
}

// CheckDowngradeReadiness verifies that a pre-persistence daemon cannot lose
// pending work, an ambiguous external mutation, or an undelivered callback.
// The caller must hold StateLock for the entire check and subsequent package
// downgrade decision.
func CheckDowngradeReadiness(statePath string) error {
	contents, err := os.ReadFile(statePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read durable job state: %w", err)
	}
	var state persistedState
	if err := json.Unmarshal(contents, &state); err != nil {
		return fmt.Errorf("%w: decode jobs.json: %v", ErrDowngradeUnsafe, err)
	}
	if state.Version != legacyStateVersion && state.Version != stateVersion {
		return fmt.Errorf("%w: unsupported jobs.json version %d", ErrDowngradeUnsafe, state.Version)
	}

	jobByID := make(map[string]persistedJob, len(state.Jobs))
	unresolved := make([]string, 0)
	for _, job := range state.Jobs {
		if job.ID == "" || job.Type == "" || !validStatus(job.Status) {
			return fmt.Errorf("%w: jobs.json contains an invalid job record", ErrDowngradeUnsafe)
		}
		if _, duplicate := jobByID[job.ID]; duplicate {
			return fmt.Errorf("%w: jobs.json contains duplicate job %s", ErrDowngradeUnsafe, job.ID)
		}
		jobByID[job.ID] = job
		if !isTerminal(job.Status) || job.Operation != nil {
			unresolved = append(unresolved, job.ID)
		}
	}
	if len(unresolved) > 0 {
		return fmt.Errorf("%w: unresolved jobs: %v", ErrDowngradeUnsafe, unresolved)
	}
	if len(state.Outbox) > 0 {
		return fmt.Errorf("%w: %d callback(s) remain undelivered", ErrDowngradeUnsafe, len(state.Outbox))
	}
	for requestID, entry := range state.Idempotency {
		job, exists := jobByID[entry.JobID]
		if requestID == "" || entry.JobID == "" || entry.Fingerprint == "" || !exists || job.RequestID != requestID || job.Fingerprint != entry.Fingerprint {
			return fmt.Errorf("%w: jobs.json contains an invalid idempotency binding", ErrDowngradeUnsafe)
		}
	}
	for _, job := range jobByID {
		if job.RequestID != "" {
			if _, exists := state.Idempotency[job.RequestID]; !exists {
				return fmt.Errorf("%w: job %s is missing its idempotency binding", ErrDowngradeUnsafe, job.ID)
			}
		}
	}
	return nil
}
