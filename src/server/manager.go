package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/gammazero/workerpool"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/environment/docker"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

type Manager struct {
	mu                 sync.RWMutex
	client             remote.Client
	servers            []*Server
	serverReservations map[string]struct{}
	deletionCleanups   *DeletionCleanupManager
	backupOperationsMu sync.Mutex
	backupOperations   map[string]*backupOperationLock
}

// backupOperationLock is deliberately reference counted. A reference is taken
// before waiting for the gate, so a server being removed cannot discard the
// lock and allow a second, concurrent lock for the same repository to appear.
type backupOperationLock struct {
	gate             chan struct{}
	retiredCh        chan struct{}
	references       int
	retired          bool
	removeWhenUnused bool
}

var ErrBackupRepositoryRetired = errors.New("backup repository access is retired for this server")

func newBackupOperationLock() *backupOperationLock {
	l := &backupOperationLock{gate: make(chan struct{}, 1), retiredCh: make(chan struct{})}
	l.gate <- struct{}{}
	return l
}

// BackupLease represents exclusive access to a server's backup repositories.
// It captures the exact lock entry acquired by the caller, rather than looking
// it up again during release.
type BackupLease struct {
	manager  *Manager
	serverID string
	lock     *backupOperationLock
	once     sync.Once
}

// Release relinquishes this lease. It is safe to call more than once.
func (l *BackupLease) Release() {
	if l == nil || l.manager == nil || l.lock == nil {
		return
	}
	l.once.Do(func() {
		l.lock.gate <- struct{}{}
		l.manager.releaseBackupLockReference(l.serverID, l.lock)
	})
}

// NewManager returns a new server manager instance. This will boot up all the
// servers that are currently present on the filesystem and set them into the
// manager.
func NewManager(ctx context.Context, client remote.Client) (*Manager, error) {
	m := NewEmptyManager(client)
	if err := m.init(ctx); err != nil {
		return nil, err
	}
	return m, nil
}

// NewEmptyManager returns a new empty manager collection without actually
// loading any of the servers from the disk. This allows the caller to set their
// own servers into the collection as needed.
func NewEmptyManager(client remote.Client) *Manager {
	return &Manager{
		client:             client,
		serverReservations: make(map[string]struct{}),
		backupOperations:   make(map[string]*backupOperationLock),
	}
}

// Client returns the HTTP client interface that allows interaction with the
// Panel API.
func (m *Manager) Client() remote.Client {
	return m.client
}

// SetDeletionCleanupManager attaches the durable deletion cleanup queue used by
// the server deletion route.
func (m *Manager) SetDeletionCleanupManager(cleanups *DeletionCleanupManager) {
	m.mu.Lock()
	m.deletionCleanups = cleanups
	m.mu.Unlock()
}

// DeletionCleanupManager returns the durable deletion cleanup queue.
func (m *Manager) DeletionCleanupManager() *DeletionCleanupManager {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.deletionCleanups
}

// Len returns the count of servers stored in the manager instance.
func (m *Manager) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.servers)
}

// Keys returns all of the server UUIDs stored in the manager set.
func (m *Manager) Keys() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	keys := make([]string, len(m.servers))
	for i, s := range m.servers {
		keys[i] = s.ID()
	}
	return keys
}

// Put replaces all the current values in the collection with the value that
// is passed through.
func (m *Manager) Put(s []*Server) {
	m.mu.Lock()
	m.servers = s
	m.mu.Unlock()
}

// All returns all the items in the collection.
func (m *Manager) All() []*Server {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.servers
}

// Add adds an item to the collection store unless its identifier is registered.
func (m *Manager) Add(s *Server) {
	m.AddIfMissing(s)
}

// AddIfMissing atomically registers a server without replacing an existing one.
func (m *Manager) AddIfMissing(s *Server) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, existing := range m.servers {
		if existing.ID() == s.ID() {
			return false
		}
	}
	m.servers = append(m.servers, s)
	return true
}

// ReserveServerID excludes concurrent creation and transfer requests before
// either can open the server's directory. The caller keeps the reservation
// until registration or failed-receive cleanup has finished.
func (m *Manager) ReserveServerID(id string) (release func(), acquired bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, existing := range m.servers {
		if existing.ID() == id {
			return nil, false
		}
	}
	if _, reserved := m.serverReservations[id]; reserved {
		return nil, false
	}
	m.serverReservations[id] = struct{}{}
	var once sync.Once
	return func() {
		once.Do(func() {
			m.mu.Lock()
			delete(m.serverReservations, id)
			m.mu.Unlock()
		})
	}, true
}

// Get returns a single server instance and a boolean value indicating if it was
// found in the global collection or not.
func (m *Manager) Get(uuid string) (*Server, bool) {
	match := m.Find(func(server *Server) bool {
		return server.ID() == uuid
	})
	return match, match != nil
}

// Filter returns only those items matching the filter criteria.
func (m *Manager) Filter(filter func(match *Server) bool) []*Server {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r := make([]*Server, 0)
	for _, v := range m.servers {
		if filter(v) {
			r = append(r, v)
		}
	}
	return r
}

// Find returns a single element from the collection matching the filter. If
// nothing is found a nil result is returned.
func (m *Manager) Find(filter func(match *Server) bool) *Server {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, v := range m.servers {
		if filter(v) {
			return v
		}
	}
	return nil
}

// Remove removes all items from the collection that match the filter function.
func (m *Manager) Remove(filter func(match *Server) bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Collect IDs of servers being removed for lock cleanup
	removedIDs := make([]string, 0)
	r := make([]*Server, 0)
	for _, v := range m.servers {
		if filter(v) {
			removedIDs = append(removedIDs, v.ID())
		} else {
			r = append(r, v)
		}
	}
	m.servers = r

	for _, id := range removedIDs {
		m.scheduleBackupLockRemoval(id)
	}
}

// PersistStates writes the current environment states to the disk for each
// server. This is generally called at a specific interval defined in the root
// runner command to avoid hammering disk I/O when tons of server switch states
// at once. It is fine if this file falls slightly out of sync, it is just here
// to make recovering from an unexpected system reboot a little easier.
func (m *Manager) PersistStates() error {
	states := map[string]string{}
	for _, s := range m.All() {
		states[s.ID()] = s.Environment.State()
	}
	data, err := json.Marshal(states)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := os.WriteFile(config.Get().System.GetStatesPath(), data, 0o600); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

// ReadStates returns the state of the servers.
func (m *Manager) ReadStates() (map[string]string, error) {
	f, err := os.OpenFile(config.Get().System.GetStatesPath(), os.O_RDONLY|os.O_CREATE, 0o600)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer f.Close()
	var states map[string]string
	if err := json.NewDecoder(f).Decode(&states); err != nil && err != io.EOF {
		return nil, errors.WithStack(err)
	}
	out := make(map[string]string, 0)
	// Only return states for servers that we're currently tracking in the system.
	for id, state := range states {
		if _, ok := m.Get(id); ok {
			out[id] = state
		}
	}
	return out, nil
}

// InitServer initializes a server using a data byte array. This will be
// marshaled into the given struct using a YAML marshaler. This will also
// configure the given environment for a server.
func (m *Manager) InitServer(data remote.ServerConfigurationResponse) (*Server, error) {
	return m.initServer("", data)
}

// InitServerForID rejects a configuration for a different server before any
// filesystem or environment is created.
func (m *Manager) InitServerForID(id string, data remote.ServerConfigurationResponse) (*Server, error) {
	if id == "" {
		return nil, errors.New("requested server identifier is empty")
	}
	return m.initServer(id, data)
}

func (m *Manager) initServer(id string, data remote.ServerConfigurationResponse) (*Server, error) {
	s, err := New(m.client)
	if err != nil {
		return nil, err
	}

	// Setup the base server configuration data which will be used for all of the
	// remaining functionality in this call.
	if err := s.SyncWithConfiguration(data); err != nil {
		return nil, errors.WithStackIf(err)
	}
	if id != "" && s.ID() != id {
		s.CleanupForDestroy()
		return nil, errors.New("server configuration identifier does not match the requested server")
	}

	s.fs, err = filesystem.New(filepath.Join(config.Get().System.Data, s.ID()), s.DiskSpace(), s.Config().Egg.FileDenylist)
	if err != nil {
		return nil, errors.WithStackIf(err)
	}
	s.filesystemGeneration = 1

	// Right now we only support a Docker based environment, so I'm going to hard code
	// this logic in. When we're ready to support other environment we'll need to make
	// some modifications here, obviously.
	settings := environment.Settings{
		Mounts:      s.Mounts(),
		Allocations: s.cfg.Allocations,
		Limits:      s.cfg.Build,
		Labels:      s.cfg.Labels,
	}

	envCfg := environment.NewConfiguration(settings, s.GetEnvironmentVariables())
	meta := docker.Metadata{
		Image: s.Config().Container.Image,
	}

	if env, err := docker.New(s.ID(), &meta, envCfg); err != nil {
		return nil, err
	} else {
		s.Environment = env
		s.StartEventListeners()
	}

	// If the server's data directory exists, force disk usage calculation.
	if _, err := os.Stat(s.Filesystem().Path()); err == nil {
		s.Filesystem().HasSpaceAvailable(true)
	}

	return s, nil
}

// initializeFromRemoteSource iterates over a given directory and loads all
// the servers listed before returning them to the calling function.
func (m *Manager) init(ctx context.Context) error {
	log.Info("fetching list of servers from API")
	servers, err := m.client.GetServers(ctx, config.Get().RemoteQuery.BootServersPerPage)
	if err != nil {
		if !remote.IsRequestError(err) {
			return errors.WithStackIf(err)
		}
		return errors.WrapIf(err, "manager: failed to retrieve server configurations")
	}

	start := time.Now()
	log.WithField("total_configs", len(servers)).Info("processing servers returned by the API")

	pool := workerpool.New(runtime.NumCPU())
	log.Debugf("using %d workerpools to instantiate server instances", runtime.NumCPU())
	for _, data := range servers {
		data := data
		pool.Submit(func() {
			// Parse the json.RawMessage into an expected struct value. We do this here so that a single broken
			// server does not cause the entire boot process to hang, and allows us to show more useful error
			// messaging in the output.
			d := remote.ServerConfigurationResponse{
				Settings: data.Settings,
			}
			log.WithField("server", data.Uuid).Info("creating new server object from API response")
			if err := json.Unmarshal(data.ProcessConfiguration, &d.ProcessConfiguration); err != nil {
				log.WithField("server", data.Uuid).WithField("error", err).Error("failed to parse server configuration from API response, skipping...")
				return
			}
			s, err := m.InitServerForID(data.Uuid, d)
			if err != nil {
				log.WithField("server", data.Uuid).WithField("error", err).Error("failed to load server, skipping...")
				return
			}
			if !m.AddIfMissing(s) {
				s.CleanupForDestroy()
				_ = s.Filesystem().UnixFS().Close()
			}
		})
	}

	// Wait until we've processed all the configuration files in the directory
	// before continuing.
	pool.StopWait()

	diff := time.Now().Sub(start)
	log.WithField("duration", fmt.Sprintf("%s", diff)).Info("finished processing server configurations")

	return nil
}

// AcquireBackupLease acquires exclusive access to a server's backup
// repositories. The returned token must be released by the caller.
func (m *Manager) AcquireBackupLease(serverID string) *BackupLease {
	lease, err := m.AcquireBackupLeaseContext(context.Background(), serverID)
	if err != nil {
		panic(err)
	}
	return lease
}

// AcquireBackupLeaseContext is AcquireBackupLease with cancellation while
// waiting. A canceled waiter releases its reference without entering the
// repository critical section.
func (m *Manager) AcquireBackupLeaseContext(ctx context.Context, serverID string) (*BackupLease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	m.backupOperationsMu.Lock()
	entry, exists := m.backupOperations[serverID]
	if !exists {
		entry = newBackupOperationLock()
		m.backupOperations[serverID] = entry
	} else if entry.retired {
		m.backupOperationsMu.Unlock()
		return nil, ErrBackupRepositoryRetired
	}
	entry.references++
	m.backupOperationsMu.Unlock()

	select {
	case <-ctx.Done():
		m.releaseBackupLockReference(serverID, entry)
		return nil, ctx.Err()
	case <-entry.retiredCh:
		m.releaseBackupLockReference(serverID, entry)
		return nil, ErrBackupRepositoryRetired
	case <-entry.gate:
		m.backupOperationsMu.Lock()
		retired := entry.retired
		m.backupOperationsMu.Unlock()
		if retired {
			entry.gate <- struct{}{}
			m.releaseBackupLockReference(serverID, entry)
			return nil, ErrBackupRepositoryRetired
		}
		return &BackupLease{manager: m, serverID: serverID, lock: entry}, nil
	}
}

func (m *Manager) releaseBackupLockReference(serverID string, entry *backupOperationLock) {
	m.backupOperationsMu.Lock()
	defer m.backupOperationsMu.Unlock()

	if entry.references > 0 {
		entry.references--
	}
	if entry.references == 0 && entry.removeWhenUnused && m.backupOperations[serverID] == entry {
		delete(m.backupOperations, serverID)
	}
}

func (m *Manager) scheduleBackupLockRemoval(serverID string) {
	m.backupOperationsMu.Lock()
	defer m.backupOperationsMu.Unlock()

	entry, exists := m.backupOperations[serverID]
	if !exists {
		return
	}
	// Explicit repository retirement is a tombstone. Cleanup completion does
	// not remove it; only an authenticated, deliberate server re-add may do so.
	if entry.retired {
		return
	}
	if entry.references == 0 {
		delete(m.backupOperations, serverID)
		return
	}
	entry.removeWhenUnused = true
}

// RetireBackupRepository rejects new and already-waiting repository leases.
// The caller that is orchestrating deletion keeps its existing lease until all
// cleanup is complete.
func (m *Manager) RetireBackupRepository(serverID string) {
	m.backupOperationsMu.Lock()
	defer m.backupOperationsMu.Unlock()

	entry, exists := m.backupOperations[serverID]
	if !exists {
		entry = newBackupOperationLock()
		m.backupOperations[serverID] = entry
	}
	if !entry.retired {
		entry.retired = true
		close(entry.retiredCh)
	}
}

// ReactivateBackupRepository removes a retired lock for a deliberate server
// re-add. Outstanding stale waiters keep the tombstone alive until they unwind,
// so they cannot cross from the deleted repository into the new one.
func (m *Manager) ReactivateBackupRepository(serverID string) {
	m.backupOperationsMu.Lock()
	defer m.backupOperationsMu.Unlock()

	entry, exists := m.backupOperations[serverID]
	if !exists || !entry.retired {
		return
	}
	entry.removeWhenUnused = true
	if entry.references == 0 {
		delete(m.backupOperations, serverID)
	}
}

// AcquireBackupLock is retained for compatibility. New code should keep the
// BackupLease returned by AcquireBackupLease instead.
func (m *Manager) AcquireBackupLock(serverID string) {
	_ = m.AcquireBackupLease(serverID)
}

// ReleaseBackupLock is retained for compatibility with legacy callers. Lock
// entries cannot be retired while a legacy holder or waiter references them.
func (m *Manager) ReleaseBackupLock(serverID string) {
	m.backupOperationsMu.Lock()
	entry, exists := m.backupOperations[serverID]
	m.backupOperationsMu.Unlock()

	if exists {
		entry.gate <- struct{}{}
		m.releaseBackupLockReference(serverID, entry)
	}
}
