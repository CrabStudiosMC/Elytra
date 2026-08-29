package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/apex/log"

	"github.com/pyrohost/elytra/src/server/backup"
	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

const (
	deletionCleanupStateVersion       = 2
	legacyDeletionCleanupStateVersion = 1
)

// DeletionCleanupRepository is retained only to replay version-1 cleanup
// records written by earlier Elytra builds. New deletion requests destroy
// repositories synchronously while the Panel still owns the server record and
// can issue fresh credentials; version-2 tasks contain only the non-secret
// server-root cleanup state.
type DeletionCleanupRepository struct {
	Type      string           `json:"type"`
	Password  string           `json:"password,omitempty"`
	LocalPath string           `json:"local_path,omitempty"`
	S3Config  *backup.S3Config `json:"s3_config,omitempty"`
	Completed bool             `json:"completed"`
}

// DeletionCleanupTask is the durable half of server deletion. Prepared tasks
// are written before destructive work starts but are not eligible to run until
// Activate has durably committed them. Reconcile resolves a process crash in
// between those two steps using the server list loaded from the Panel.
type DeletionCleanupTask struct {
	ServerID     string                      `json:"server_id"`
	RootPath     string                      `json:"root_path"`
	Repositories []DeletionCleanupRepository `json:"repositories"`
	Ready        bool                        `json:"ready"`
	RootRemoved  bool                        `json:"root_removed"`
	CreatedAt    time.Time                   `json:"created_at"`
	UpdatedAt    time.Time                   `json:"updated_at"`
}

type deletionCleanupState struct {
	Version int                             `json:"version"`
	Tasks   map[string]*DeletionCleanupTask `json:"tasks"`
	Deleted map[string]time.Time            `json:"deleted"`
}

type deletionRepositoryDestroyer func(context.Context, string, DeletionCleanupRepository) error
type deletionRootRemover func(string) error
type deletionCleanupStateWriter func(string, []byte) error

type deletionCleanupWriteError struct {
	err       error
	published bool
}

func (e *deletionCleanupWriteError) Error() string { return e.err.Error() }
func (e *deletionCleanupWriteError) Unwrap() error { return e.err }

func deletionCleanupWriteMayHavePublished(err error) bool {
	var writeErr *deletionCleanupWriteError
	return errors.As(err, &writeErr) && writeErr.published
}

// DeletionCleanupManager persists and replays filesystem cleanup independently
// of the request goroutine which accepted the deletion. Repository replay is
// limited to legacy version-1 tasks whose credentials were already stored by a
// previous build; version-2 tasks never write repository credentials.
type DeletionCleanupManager struct {
	mu          sync.Mutex
	statePath   string
	dataRoot    string
	tasks       map[string]*DeletionCleanupTask
	deleted     map[string]time.Time
	destroyRepo deletionRepositoryDestroyer
	removeRoot  deletionRootRemover
	writeState  deletionCleanupStateWriter
	wake        chan struct{}
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	callbacks   map[string][]func()

	// A rename succeeded but syncing the containing directory did not. The
	// in-memory state must continue to match the newly published file, while
	// workers remain stopped until a later write proves the state durable.
	stateWritePending bool
	// Activation is a two-party commit: a ready cleanup cannot run until the
	// request path has retired all server admission. A published-but-unconfirmed
	// activation is retried by the request path and is never picked up locally.
	activationPending map[string]bool
}

// NewDeletionCleanupManager creates an unloaded durable cleanup manager.
func NewDeletionCleanupManager(statePath, dataRoot string) *DeletionCleanupManager {
	return newDeletionCleanupManager(statePath, dataRoot, destroyDeletionRepository, removeDeletionRoot)
}

func newDeletionCleanupManager(statePath, dataRoot string, destroyRepo deletionRepositoryDestroyer, removeRoot deletionRootRemover) *DeletionCleanupManager {
	return &DeletionCleanupManager{
		statePath:         statePath,
		dataRoot:          filepath.Clean(dataRoot),
		tasks:             make(map[string]*DeletionCleanupTask),
		deleted:           make(map[string]time.Time),
		destroyRepo:       destroyRepo,
		removeRoot:        removeRoot,
		writeState:        atomicWriteDeletionCleanupState,
		wake:              make(chan struct{}, 1),
		callbacks:         make(map[string][]func()),
		activationPending: make(map[string]bool),
	}
}

// Load reads and validates the cleanup queue. Symlinks are rejected because a
// legacy version-1 queue can contain live S3 credentials.
func (m *DeletionCleanupManager) Load() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	info, err := os.Lstat(m.statePath)
	if err != nil {
		if os.IsNotExist(err) {
			m.tasks = make(map[string]*DeletionCleanupTask)
			m.deleted = make(map[string]time.Time)
			m.stateWritePending = false
			m.activationPending = make(map[string]bool)
			return nil
		}
		return fmt.Errorf("stat deletion cleanup state: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("deletion cleanup state must not be a symlink")
	}
	if err := os.Chmod(m.statePath, 0o600); err != nil {
		return fmt.Errorf("secure deletion cleanup state: %w", err)
	}

	f, err := os.Open(m.statePath)
	if err != nil {
		return fmt.Errorf("open deletion cleanup state: %w", err)
	}
	defer f.Close()

	var state deletionCleanupState
	decoder := json.NewDecoder(io.LimitReader(f, 16<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&state); err != nil {
		return fmt.Errorf("decode deletion cleanup state: %w", err)
	}
	if state.Version != deletionCleanupStateVersion && state.Version != legacyDeletionCleanupStateVersion {
		return fmt.Errorf("unsupported deletion cleanup state version %d", state.Version)
	}
	if state.Tasks == nil {
		state.Tasks = make(map[string]*DeletionCleanupTask)
	}
	if state.Deleted == nil {
		state.Deleted = make(map[string]time.Time)
	}
	for id, task := range state.Tasks {
		if task == nil || id != task.ServerID {
			return fmt.Errorf("invalid deletion cleanup task key %q", id)
		}
		if err := m.validateTask(task); err != nil {
			return fmt.Errorf("invalid deletion cleanup task %q: %w", id, err)
		}
	}
	for id := range state.Deleted {
		if !validDeletionServerID(id) {
			return fmt.Errorf("invalid deleted server tombstone %q", id)
		}
		if _, exists := state.Tasks[id]; exists {
			return fmt.Errorf("server %q has both cleanup task and deleted tombstone", id)
		}
	}
	m.tasks = state.Tasks
	m.deleted = state.Deleted
	m.stateWritePending = false
	m.activationPending = make(map[string]bool)
	return nil
}

// Reconcile resolves prepared tasks left by a crash. If the Panel still
// advertises the server, the deletion never committed and the task is removed.
// If it no longer advertises the server, cleanup is made runnable.
func (m *DeletionCleanupManager) Reconcile(activeServerIDs []string) error {
	active := make(map[string]struct{}, len(activeServerIDs))
	for _, id := range activeServerIDs {
		active[id] = struct{}{}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.confirmStateWriteLocked(); err != nil {
		return err
	}
	previousTasks := cloneDeletionCleanupTasks(m.tasks)
	changed := false
	now := time.Now().UTC()
	for id, task := range m.tasks {
		if task.Ready {
			continue
		}
		if _, ok := active[id]; ok {
			delete(m.tasks, id)
		} else {
			task.Ready = true
			task.UpdatedAt = now
		}
		changed = true
	}
	if !changed {
		return nil
	}
	if err := m.persistLocked(); err != nil {
		if !deletionCleanupWriteMayHavePublished(err) {
			m.tasks = previousTasks
		}
		return err
	}
	return nil
}

// Prepare atomically records a cleanup task before server teardown begins.
// Prepared tasks cannot be processed by the worker.
func (m *DeletionCleanupManager) Prepare(task DeletionCleanupTask) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.confirmStateWriteLocked(); err != nil {
		return err
	}
	if len(task.Repositories) != 0 {
		return fmt.Errorf("new deletion cleanup tasks must not persist repository credentials")
	}
	if existing, exists := m.tasks[task.ServerID]; exists {
		// A post-rename durability error leaves the published prepared task in
		// memory. Retrying the same deletion must be able to continue after the
		// state has been synced, including an activation whose handoff is pending.
		if existing.RootPath == filepath.Clean(task.RootPath) && len(existing.Repositories) == 0 && (!existing.Ready || m.activationPending[task.ServerID]) {
			return nil
		}
		return fmt.Errorf("deletion cleanup task already exists for server %s", task.ServerID)
	}
	if _, deleted := m.deleted[task.ServerID]; deleted {
		return fmt.Errorf("server %s remains deletion-tombstoned", task.ServerID)
	}
	task.Ready = false
	task.RootRemoved = false
	now := time.Now().UTC()
	task.CreatedAt = now
	task.UpdatedAt = now
	for i := range task.Repositories {
		task.Repositories[i].Completed = false
	}
	if err := m.validateTask(&task); err != nil {
		return err
	}
	m.tasks[task.ServerID] = cloneDeletionCleanupTask(&task)
	if err := m.persistLocked(); err != nil {
		if !deletionCleanupWriteMayHavePublished(err) {
			delete(m.tasks, task.ServerID)
		}
		return err
	}
	return nil
}

// DiscardPrepared removes an uncommitted task after teardown fails. Ready tasks
// are never discarded through this method.
func (m *DeletionCleanupManager) DiscardPrepared(serverID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.confirmStateWriteLocked(); err != nil {
		return err
	}
	task, ok := m.tasks[serverID]
	if !ok || task.Ready {
		return nil
	}
	delete(m.tasks, serverID)
	if err := m.persistLocked(); err != nil {
		if !deletionCleanupWriteMayHavePublished(err) {
			m.tasks[serverID] = task
		}
		return err
	}
	return nil
}

// Activate durably commits a prepared cleanup and wakes the replay worker. The
// callback is invoked only after the task has also been durably removed.
func (m *DeletionCleanupManager) Activate(serverID string, callback func()) error {
	return m.ActivateWithHandoff(serverID, callback, nil)
}

// ActivateWithHandoff commits the task, then runs a non-failing in-memory
// handoff while still holding the queue mutex. The worker cannot observe the
// ready task until the server has been retired from request admission.
func (m *DeletionCleanupManager) ActivateWithHandoff(serverID string, callback func(), handoff func()) error {
	m.mu.Lock()
	if err := m.confirmStateWriteLocked(); err != nil {
		m.mu.Unlock()
		return err
	}
	task, ok := m.tasks[serverID]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("deletion cleanup task does not exist for server %s", serverID)
	}
	if !task.Ready {
		task.Ready = true
		task.UpdatedAt = time.Now().UTC()
		if err := m.persistLocked(); err != nil {
			if deletionCleanupWriteMayHavePublished(err) {
				m.activationPending[serverID] = true
			} else {
				task.Ready = false
			}
			m.mu.Unlock()
			return err
		}
	}
	delete(m.activationPending, serverID)
	if callback != nil {
		m.callbacks[serverID] = append(m.callbacks[serverID], callback)
	}
	if handoff != nil {
		handoff()
	}
	m.mu.Unlock()
	m.signal()
	return nil
}

// ReadyServerIDs returns committed cleanup tombstones. Callers use these to
// prevent stale Panel state from bootstrapping a server whose deletion was
// already accepted by this daemon.
func (m *DeletionCleanupManager) ReadyServerIDs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stateWritePending {
		return nil
	}
	ids := make([]string, 0, len(m.tasks))
	for id, task := range m.tasks {
		if task.Ready && !m.activationPending[id] {
			ids = append(ids, id)
		}
	}
	return ids
}

// TombstonedServerIDs returns every UUID for which deletion is committed or
// completed. These IDs must remain absent from server and job admission until
// an explicit, authenticated server-add operation calls Reactivate.
func (m *DeletionCleanupManager) TombstonedServerIDs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := make([]string, 0, len(m.tasks)+len(m.deleted))
	for id, task := range m.tasks {
		if task.Ready {
			ids = append(ids, id)
		}
	}
	for id := range m.deleted {
		ids = append(ids, id)
	}
	return ids
}

// Reactivate durably removes a completed deletion tombstone. It deliberately
// refuses to cancel prepared or running cleanup. Callers must invoke this only
// from an authenticated server-create or incoming-transfer flow.
func (m *DeletionCleanupManager) Reactivate(serverID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.confirmStateWriteLocked(); err != nil {
		return false, err
	}
	if _, exists := m.tasks[serverID]; exists {
		return false, fmt.Errorf("server deletion cleanup is still pending for %s", serverID)
	}
	deletedAt, exists := m.deleted[serverID]
	if !exists {
		return false, nil
	}
	delete(m.deleted, serverID)
	if err := m.persistLocked(); err != nil {
		if !deletionCleanupWriteMayHavePublished(err) {
			m.deleted[serverID] = deletedAt
		}
		return false, err
	}
	return true, nil
}

// Start begins replaying committed tasks until the supplied context ends.
func (m *DeletionCleanupManager) Start(ctx context.Context) {
	m.mu.Lock()
	if m.cancel != nil {
		m.mu.Unlock()
		return
	}
	workerCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			m.processPendingOnce(workerCtx)
			select {
			case <-workerCtx.Done():
				return
			case <-ticker.C:
			case <-m.wake:
			}
		}
	}()
	m.signal()
}

// Stop stops the worker and waits for an in-flight repository operation.
func (m *DeletionCleanupManager) Stop() {
	m.mu.Lock()
	cancel := m.cancel
	m.cancel = nil
	m.mu.Unlock()
	if cancel != nil {
		cancel()
		m.wg.Wait()
	}
}

func (m *DeletionCleanupManager) signal() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func (m *DeletionCleanupManager) processPendingOnce(ctx context.Context) {
	ids, err := m.readyServerIDsForProcessing()
	if err != nil {
		if ctx.Err() == nil {
			log.WithField("error", err).Error("durable server deletion cleanup state is not yet synced; replay remains blocked")
		}
		return
	}
	for _, id := range ids {
		if err := m.processTask(ctx, id); err != nil && ctx.Err() == nil {
			log.WithFields(log.Fields{"server_id": id, "error": err}).Error("durable server deletion cleanup failed; it will be retried")
		}
	}
}

func (m *DeletionCleanupManager) readyServerIDsForProcessing() ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.confirmStateWriteLocked(); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(m.tasks))
	for id, task := range m.tasks {
		if task.Ready && !m.activationPending[id] {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func (m *DeletionCleanupManager) processTask(ctx context.Context, serverID string) error {
	m.mu.Lock()
	if err := m.confirmStateWriteLocked(); err != nil {
		m.mu.Unlock()
		return fmt.Errorf("confirm cleanup state durability: %w", err)
	}
	task, ok := m.tasks[serverID]
	if !ok || !task.Ready || m.activationPending[serverID] {
		m.mu.Unlock()
		return nil
	}
	snapshot := cloneDeletionCleanupTask(task)
	m.mu.Unlock()

	for i, repository := range snapshot.Repositories {
		if repository.Completed {
			continue
		}
		if err := m.destroyRepo(ctx, serverID, repository); err != nil {
			return fmt.Errorf("destroy %s repository: %w", repository.Type, err)
		}
		if err := m.markRepositoryComplete(serverID, i); err != nil {
			return fmt.Errorf("checkpoint %s repository cleanup: %w", repository.Type, err)
		}
	}

	if !snapshot.RootRemoved {
		if err := m.removeRoot(snapshot.RootPath); err != nil {
			return fmt.Errorf("remove server root: %w", err)
		}
		if err := m.markRootRemoved(serverID); err != nil {
			return fmt.Errorf("checkpoint server root cleanup: %w", err)
		}
	}

	return m.finishTask(serverID)
}

func (m *DeletionCleanupManager) markRepositoryComplete(serverID string, index int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.tasks[serverID]
	if !ok || index < 0 || index >= len(task.Repositories) {
		return fmt.Errorf("cleanup task changed while processing")
	}
	previous := task.Repositories[index].Completed
	task.Repositories[index].Completed = true
	task.UpdatedAt = time.Now().UTC()
	if err := m.persistLocked(); err != nil {
		if !deletionCleanupWriteMayHavePublished(err) {
			task.Repositories[index].Completed = previous
		}
		return err
	}
	return nil
}

func (m *DeletionCleanupManager) markRootRemoved(serverID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.tasks[serverID]
	if !ok {
		return fmt.Errorf("cleanup task disappeared while processing")
	}
	previous := task.RootRemoved
	task.RootRemoved = true
	task.UpdatedAt = time.Now().UTC()
	if err := m.persistLocked(); err != nil {
		if !deletionCleanupWriteMayHavePublished(err) {
			task.RootRemoved = previous
		}
		return err
	}
	return nil
}

func (m *DeletionCleanupManager) finishTask(serverID string) error {
	m.mu.Lock()
	task, ok := m.tasks[serverID]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	delete(m.tasks, serverID)
	deletedAt := time.Now().UTC()
	m.deleted[serverID] = deletedAt
	if err := m.persistLocked(); err != nil {
		if !deletionCleanupWriteMayHavePublished(err) {
			m.tasks[serverID] = task
			delete(m.deleted, serverID)
			m.mu.Unlock()
			return err
		}
		// The cleanup itself is complete and the tombstone is already visible.
		// Keep memory aligned with that publication; a later worker pass will
		// re-sync the state before processing any other task.
	}
	callbacks := append([]func(){}, m.callbacks[serverID]...)
	delete(m.callbacks, serverID)
	m.mu.Unlock()

	for _, callback := range callbacks {
		callback()
	}
	log.WithField("server_id", serverID).Info("durable server deletion cleanup completed")
	return nil
}

func (m *DeletionCleanupManager) validateTask(task *DeletionCleanupTask) error {
	if !validDeletionServerID(task.ServerID) {
		return fmt.Errorf("invalid server ID")
	}
	expectedRoot := filepath.Join(m.dataRoot, task.ServerID)
	if !filepath.IsAbs(task.RootPath) || filepath.Clean(task.RootPath) != expectedRoot {
		return fmt.Errorf("server root must equal %s", expectedRoot)
	}
	for _, repository := range task.Repositories {
		switch repository.Type {
		case "local":
			if repository.LocalPath == "" || !filepath.IsAbs(repository.LocalPath) || filepath.Base(filepath.Clean(repository.LocalPath)) != task.ServerID {
				return fmt.Errorf("local repository path must be absolute")
			}
		case "s3":
			if repository.S3Config == nil || repository.S3Config.Bucket == "" {
				return fmt.Errorf("S3 repository credentials are incomplete")
			}
		default:
			return fmt.Errorf("unknown repository type %q", repository.Type)
		}
	}
	return nil
}

func (m *DeletionCleanupManager) persistLocked() error {
	contents, err := json.Marshal(deletionCleanupState{Version: deletionCleanupStateVersion, Tasks: m.tasks, Deleted: m.deleted})
	if err != nil {
		return err
	}
	err = m.writeState(m.statePath, contents)
	if err == nil {
		m.stateWritePending = false
	} else if deletionCleanupWriteMayHavePublished(err) {
		m.stateWritePending = true
	}
	return err
}

func (m *DeletionCleanupManager) confirmStateWriteLocked() error {
	if !m.stateWritePending {
		return nil
	}
	return m.persistLocked()
}

func validDeletionServerID(serverID string) bool {
	return serverID != "" && filepath.Base(serverID) == serverID && serverID != "." && serverID != ".."
}

func atomicWriteDeletionCleanupState(target string, contents []byte) error {
	directory := filepath.Dir(target)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return err
	}
	temporary, err := os.CreateTemp(directory, ".elytra-deletion-cleanups-*.tmp")
	if err != nil {
		return err
	}
	temporaryPath := temporary.Name()
	cleanup := func() {
		_ = temporary.Close()
		_ = os.Remove(temporaryPath)
	}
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
		return &deletionCleanupWriteError{err: err, published: true}
	}
	syncErr := directoryHandle.Sync()
	closeErr := directoryHandle.Close()
	if syncErr != nil {
		return &deletionCleanupWriteError{err: syncErr, published: true}
	}
	if closeErr != nil {
		return &deletionCleanupWriteError{err: closeErr, published: true}
	}
	return nil
}

func cloneDeletionCleanupTask(task *DeletionCleanupTask) *DeletionCleanupTask {
	clone := *task
	clone.Repositories = append([]DeletionCleanupRepository(nil), task.Repositories...)
	for i := range clone.Repositories {
		if task.Repositories[i].S3Config != nil {
			s3 := *task.Repositories[i].S3Config
			clone.Repositories[i].S3Config = &s3
		}
	}
	return &clone
}

func cloneDeletionCleanupTasks(tasks map[string]*DeletionCleanupTask) map[string]*DeletionCleanupTask {
	cloned := make(map[string]*DeletionCleanupTask, len(tasks))
	for id, task := range tasks {
		cloned[id] = cloneDeletionCleanupTask(task)
	}
	return cloned
}

func destroyDeletionRepository(ctx context.Context, serverID string, captured DeletionCleanupRepository) error {
	cfg := backup.Config{
		ServerUUID: serverID,
		Password:   captured.Password,
		BackupType: captured.Type,
		LocalPath:  captured.LocalPath,
		S3Config:   captured.S3Config,
	}
	var repository backup.Repository
	var err error
	switch captured.Type {
	case "local":
		repository, err = backup.NewLocalRepository(cfg)
	case "s3":
		repository, err = backup.NewS3Repository(cfg)
	default:
		return fmt.Errorf("unknown repository type %q", captured.Type)
	}
	if err != nil {
		return err
	}
	defer repository.Close()
	return repository.Destroy(ctx)
}

func removeDeletionRoot(rootPath string) error {
	// RemoveAll unlinks a final-component symlink without touching its target.
	// Reporting that as a completed server deletion leaves the actual server
	// tree behind. Never follow an arbitrary link for recursive deletion; keep
	// the durable task pending and require the layout to be repaired instead.
	info, err := os.Lstat(rootPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect server root: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing to recursively remove a symlinked server root")
	}
	if !info.IsDir() {
		return fmt.Errorf("server root is not a directory")
	}
	if err := os.RemoveAll(rootPath); err != nil {
		return err
	}
	if err := serverfs.FsyncDirectory(filepath.Dir(filepath.Clean(rootPath))); err != nil {
		return fmt.Errorf("persist server root removal: %w", err)
	}
	if _, err := os.Lstat(rootPath); err == nil {
		return fmt.Errorf("server root still exists after removal")
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("verify server root removal: %w", err)
	}
	return nil
}
