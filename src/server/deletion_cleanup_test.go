package server

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pyrohost/elytra/src/server/backup"
)

func TestDeletionCleanupLoadsAndReplaysLegacyCredentialState(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "volumes")
	serverID := "11111111-1111-1111-1111-111111111111"
	rootPath := filepath.Join(dataRoot, serverID)
	statePath := filepath.Join(base, "state", "deletion-cleanups.json")
	if err := os.MkdirAll(rootPath, 0o700); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	calls := make(map[string]int)
	failS3 := true
	destroy := func(_ context.Context, gotServerID string, repository DeletionCleanupRepository) error {
		mu.Lock()
		defer mu.Unlock()
		if gotServerID != serverID {
			t.Fatalf("unexpected server ID %q", gotServerID)
		}
		calls[repository.Type]++
		if repository.Type == "s3" {
			if repository.Password != "repository-password" || repository.S3Config == nil || repository.S3Config.SessionToken != "temporary-token" || !repository.S3Config.ForcePathStyle {
				t.Fatalf("S3 credentials did not survive persistence: %#v", repository)
			}
			if failS3 {
				failS3 = false
				return errors.New("temporary S3 outage")
			}
		}
		return nil
	}
	rootRemovals := 0
	removeRoot := func(path string) error {
		if path != rootPath {
			t.Fatalf("unexpected root path %q", path)
		}
		rootRemovals++
		return nil
	}

	// Simulate the version-1 on-disk format from a daemon upgraded while a
	// deletion was pending. New Prepare calls are forbidden from writing this
	// shape, but an existing production queue must remain recoverable.
	now := time.Now().UTC()
	task := &DeletionCleanupTask{
		ServerID: serverID,
		RootPath: rootPath,
		Repositories: []DeletionCleanupRepository{
			{Type: "local", Password: "repository-password", LocalPath: filepath.Join(base, "backups", serverID)},
			{
				Type:      "s3",
				Password:  "repository-password",
				LocalPath: "production-bucket/custom-prefix/" + serverID,
				S3Config: &backup.S3Config{
					Bucket:          "production-bucket",
					Region:          "eu-west-2",
					Endpoint:        "https://s3.example.test",
					AccessKeyID:     "access-key",
					SecretAccessKey: "secret-key",
					SessionToken:    "temporary-token",
					ForcePathStyle:  true,
				},
			},
		},
		Ready:     true,
		CreatedAt: now,
		UpdatedAt: now,
	}
	contents, err := json.Marshal(deletionCleanupState{
		Version: legacyDeletionCleanupStateVersion,
		Tasks:   map[string]*DeletionCleanupTask{serverID: task},
		Deleted: map[string]time.Time{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := atomicWriteDeletionCleanupState(statePath, contents); err != nil {
		t.Fatalf("write legacy state: %v", err)
	}
	info, err := os.Stat(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("state mode = %o, want 600", got)
	}
	contents, err = os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(contents), "temporary-token") {
		t.Fatal("captured credentials were not persisted")
	}

	manager := newDeletionCleanupManager(statePath, dataRoot, destroy, removeRoot)
	if err := manager.Load(); err != nil {
		t.Fatalf("load legacy state: %v", err)
	}

	manager.processPendingOnce(context.Background())
	if calls["local"] != 1 || calls["s3"] != 1 || rootRemovals != 0 {
		t.Fatalf("first attempt calls = %#v, root removals = %d", calls, rootRemovals)
	}

	// Constructing a new manager simulates a daemon restart. The completed
	// local repository checkpoint must prevent it from being deleted twice.
	replayed := newDeletionCleanupManager(statePath, dataRoot, destroy, removeRoot)
	if err := replayed.Load(); err != nil {
		t.Fatalf("load after restart: %v", err)
	}
	replayed.processPendingOnce(context.Background())
	if calls["local"] != 1 || calls["s3"] != 2 || rootRemovals != 1 {
		t.Fatalf("replay calls = %#v, root removals = %d", calls, rootRemovals)
	}
	if len(replayed.ReadyServerIDs()) != 0 {
		t.Fatal("completed cleanup task was not durably removed")
	}
	if got := replayed.TombstonedServerIDs(); len(got) != 1 || got[0] != serverID {
		t.Fatalf("completed deletion tombstone = %#v, want %s", got, serverID)
	}

	loadedAgain := newDeletionCleanupManager(statePath, dataRoot, destroy, removeRoot)
	if err := loadedAgain.Load(); err != nil {
		t.Fatalf("load completed state: %v", err)
	}
	loadedAgain.processPendingOnce(context.Background())
	if calls["local"] != 1 || calls["s3"] != 2 || rootRemovals != 1 {
		t.Fatalf("completed task was replayed again: calls = %#v, root removals = %d", calls, rootRemovals)
	}
	if got := loadedAgain.TombstonedServerIDs(); len(got) != 1 || got[0] != serverID {
		t.Fatalf("deletion tombstone did not survive restart: %#v", got)
	}
	reactivated, err := loadedAgain.Reactivate(serverID)
	if err != nil {
		t.Fatalf("explicit reactivation: %v", err)
	}
	if !reactivated {
		t.Fatal("explicit reactivation did not report the tombstone")
	}
	afterReactivation := newDeletionCleanupManager(statePath, dataRoot, destroy, removeRoot)
	if err := afterReactivation.Load(); err != nil {
		t.Fatalf("load after reactivation: %v", err)
	}
	if got := afterReactivation.TombstonedServerIDs(); len(got) != 0 {
		t.Fatalf("reactivated tombstone survived restart: %#v", got)
	}
}

func TestDeletionCleanupReconcilesPreparedTasksSafely(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "volumes")
	statePath := filepath.Join(base, "deletion-cleanups.json")
	activeID := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	removedID := "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	manager := newDeletionCleanupManager(statePath, dataRoot, func(context.Context, string, DeletionCleanupRepository) error {
		return nil
	}, func(string) error { return nil })

	for _, id := range []string{activeID, removedID} {
		if err := manager.Prepare(DeletionCleanupTask{ServerID: id, RootPath: filepath.Join(dataRoot, id)}); err != nil {
			t.Fatalf("prepare %s: %v", id, err)
		}
	}
	if err := manager.Reconcile([]string{activeID}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	ready := manager.ReadyServerIDs()
	if len(ready) != 1 || ready[0] != removedID {
		t.Fatalf("ready IDs = %#v, want only removed server", ready)
	}

	reloaded := newDeletionCleanupManager(statePath, dataRoot, nil, nil)
	if err := reloaded.Load(); err != nil {
		t.Fatalf("reload reconciled state: %v", err)
	}
	if _, exists := reloaded.tasks[activeID]; exists {
		t.Fatal("uncommitted task for an active server survived reconciliation")
	}
	if task := reloaded.tasks[removedID]; task == nil || !task.Ready {
		t.Fatal("task for a server absent from the Panel was not committed for replay")
	}
}

func TestDeletionCleanupPrepareRefusesRepositoryCredentials(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "volumes")
	serverID := "12121212-1212-1212-1212-121212121212"
	statePath := filepath.Join(base, "deletion-cleanups.json")
	manager := NewDeletionCleanupManager(statePath, dataRoot)

	err := manager.Prepare(DeletionCleanupTask{
		ServerID: serverID,
		RootPath: filepath.Join(dataRoot, serverID),
		Repositories: []DeletionCleanupRepository{{
			Type:      "s3",
			Password:  "must-never-be-persisted",
			LocalPath: "bucket/prefix/" + serverID,
			S3Config: &backup.S3Config{
				Bucket:          "bucket",
				AccessKeyID:     "access-key",
				SecretAccessKey: "secret-key",
				SessionToken:    "temporary-token",
			},
		}},
	})
	if err == nil {
		t.Fatal("Prepare() accepted a task containing repository credentials")
	}
	if _, statErr := os.Lstat(statePath); !os.IsNotExist(statErr) {
		t.Fatalf("credential-bearing task unexpectedly wrote state: %v", statErr)
	}
}

func TestDeletionCleanupVersionTwoStateContainsNoRepositorySecrets(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "volumes")
	serverID := "13131313-1313-1313-1313-131313131313"
	statePath := filepath.Join(base, "deletion-cleanups.json")
	manager := NewDeletionCleanupManager(statePath, dataRoot)
	if err := manager.Prepare(DeletionCleanupTask{
		ServerID: serverID,
		RootPath: filepath.Join(dataRoot, serverID),
	}); err != nil {
		t.Fatal(err)
	}

	contents, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	var state deletionCleanupState
	if err := json.Unmarshal(contents, &state); err != nil {
		t.Fatal(err)
	}
	if state.Version != deletionCleanupStateVersion {
		t.Fatalf("state version = %d, want %d", state.Version, deletionCleanupStateVersion)
	}
	serialized := string(contents)
	for _, forbidden := range []string{"repository_password", "password", "access_key_id", "secret_access_key", "session_token"} {
		if strings.Contains(serialized, forbidden) {
			t.Fatalf("version-two cleanup state contains forbidden secret field %q: %s", forbidden, serialized)
		}
	}
}

func TestDeletionCleanupRejectsRootOutsideServerData(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "volumes")
	manager := NewDeletionCleanupManager(filepath.Join(base, "state.json"), dataRoot)
	err := manager.Prepare(DeletionCleanupTask{
		ServerID: "cccccccc-cccc-cccc-cccc-cccccccccccc",
		RootPath: filepath.Join(base, "not-the-server-root"),
	})
	if err == nil {
		t.Fatal("expected an unsafe root path to be rejected")
	}
	if _, statErr := os.Stat(filepath.Join(base, "state.json")); !os.IsNotExist(statErr) {
		t.Fatalf("unsafe task unexpectedly wrote state: %v", statErr)
	}
}

func TestDeletionCleanupInvokesCallbackOnlyAfterDurableCompletion(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "volumes")
	serverID := "dddddddd-dddd-dddd-dddd-dddddddddddd"
	manager := newDeletionCleanupManager(
		filepath.Join(base, "state.json"),
		dataRoot,
		func(context.Context, string, DeletionCleanupRepository) error { return nil },
		func(string) error { return nil },
	)
	if err := manager.Prepare(DeletionCleanupTask{ServerID: serverID, RootPath: filepath.Join(dataRoot, serverID)}); err != nil {
		t.Fatal(err)
	}
	called := false
	if err := manager.Activate(serverID, func() { called = true }); err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("callback ran before cleanup")
	}
	manager.processPendingOnce(context.Background())
	if !called {
		t.Fatal("callback did not run after cleanup was durably completed")
	}
}

func TestDeletionCleanupWorkerWakesForActivatedTask(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "volumes")
	serverID := "eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee"
	manager := newDeletionCleanupManager(
		filepath.Join(base, "state.json"),
		dataRoot,
		func(context.Context, string, DeletionCleanupRepository) error { return nil },
		func(string) error { return nil },
	)
	if err := manager.Prepare(DeletionCleanupTask{ServerID: serverID, RootPath: filepath.Join(dataRoot, serverID)}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager.Start(ctx)
	defer manager.Stop()
	completed := make(chan struct{})
	if err := manager.Activate(serverID, func() { close(completed) }); err != nil {
		t.Fatal(err)
	}
	select {
	case <-completed:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup worker did not wake for activated task")
	}
}

func TestDeletionCleanupWorkerCannotCrossInMemoryHandoff(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "volumes")
	serverID := "ffffffff-ffff-ffff-ffff-ffffffffffff"
	rootRemovalStarted := make(chan struct{}, 1)
	manager := newDeletionCleanupManager(
		filepath.Join(base, "state.json"),
		dataRoot,
		func(context.Context, string, DeletionCleanupRepository) error { return nil },
		func(string) error {
			rootRemovalStarted <- struct{}{}
			return nil
		},
	)
	if err := manager.Prepare(DeletionCleanupTask{
		ServerID: serverID,
		RootPath: filepath.Join(dataRoot, serverID),
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager.Start(ctx)
	defer manager.Stop()
	handoffEntered := make(chan struct{})
	releaseHandoff := make(chan struct{})
	activationDone := make(chan error, 1)
	go func() {
		activationDone <- manager.ActivateWithHandoff(serverID, nil, func() {
			close(handoffEntered)
			<-releaseHandoff
		})
	}()
	<-handoffEntered
	select {
	case <-rootRemovalStarted:
		t.Fatal("cleanup worker crossed the request-admission handoff")
	case <-time.After(30 * time.Millisecond):
	}
	close(releaseHandoff)
	if err := <-activationDone; err != nil {
		t.Fatal(err)
	}
	select {
	case <-rootRemovalStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup worker did not run after handoff completed")
	}
}

func TestDeletionCleanupPublishedPrepareFailureRemainsIdempotentlyRetryable(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "volumes")
	statePath := filepath.Join(base, "state.json")
	serverID := "abababab-abab-abab-abab-abababababab"
	manager := newDeletionCleanupManager(statePath, dataRoot, nil, nil)
	realWriter := manager.writeState
	failPublishedOnce := true
	manager.writeState = func(path string, contents []byte) error {
		if err := realWriter(path, contents); err != nil {
			return err
		}
		if failPublishedOnce {
			failPublishedOnce = false
			return &deletionCleanupWriteError{err: errors.New("injected directory sync failure"), published: true}
		}
		return nil
	}

	task := DeletionCleanupTask{ServerID: serverID, RootPath: filepath.Join(dataRoot, serverID)}
	if err := manager.Prepare(task); err == nil {
		t.Fatal("Prepare() unexpectedly hid the uncertain durability result")
	}
	if prepared := manager.tasks[serverID]; prepared == nil || prepared.Ready {
		t.Fatalf("published prepared task was rolled back in memory: %#v", prepared)
	}
	if err := manager.Prepare(task); err != nil {
		t.Fatalf("identical Prepare() retry did not confirm the published state: %v", err)
	}

	reloaded := newDeletionCleanupManager(statePath, dataRoot, nil, nil)
	if err := reloaded.Load(); err != nil {
		t.Fatal(err)
	}
	if prepared := reloaded.tasks[serverID]; prepared == nil || prepared.Ready {
		t.Fatalf("confirmed prepared task did not survive reload: %#v", prepared)
	}
}

func TestDeletionCleanupPublishedActivationFailureBlocksWorkerUntilHandoffRetry(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "volumes")
	serverID := "acacacac-acac-acac-acac-acacacacacac"
	rootRemovals := 0
	manager := newDeletionCleanupManager(
		filepath.Join(base, "state.json"),
		dataRoot,
		func(context.Context, string, DeletionCleanupRepository) error { return nil },
		func(string) error { rootRemovals++; return nil },
	)
	if err := manager.Prepare(DeletionCleanupTask{ServerID: serverID, RootPath: filepath.Join(dataRoot, serverID)}); err != nil {
		t.Fatal(err)
	}
	realWriter := manager.writeState
	failPublishedOnce := true
	manager.writeState = func(path string, contents []byte) error {
		if err := realWriter(path, contents); err != nil {
			return err
		}
		if failPublishedOnce {
			failPublishedOnce = false
			return &deletionCleanupWriteError{err: errors.New("injected directory sync failure"), published: true}
		}
		return nil
	}

	handoffs := 0
	if err := manager.ActivateWithHandoff(serverID, nil, func() { handoffs++ }); err == nil {
		t.Fatal("ActivateWithHandoff() unexpectedly hid the uncertain durability result")
	}
	if handoffs != 0 {
		t.Fatal("request admission was handed off before activation became durable")
	}
	manager.processPendingOnce(context.Background())
	if rootRemovals != 0 {
		t.Fatal("cleanup worker processed a published activation before request handoff")
	}
	if ids := manager.ReadyServerIDs(); len(ids) != 0 {
		t.Fatalf("activation-pending task was exposed to cleanup workers: %#v", ids)
	}

	if err := manager.ActivateWithHandoff(serverID, nil, func() { handoffs++ }); err != nil {
		t.Fatalf("activation retry failed: %v", err)
	}
	if handoffs != 1 {
		t.Fatalf("handoff count = %d, want 1", handoffs)
	}
	manager.processPendingOnce(context.Background())
	if rootRemovals != 1 {
		t.Fatalf("root removal count = %d, want 1 after handoff", rootRemovals)
	}
}

func TestDeletionCleanupPrePublicationActivationFailureRollsBackReadyState(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "volumes")
	serverID := "adadadad-adad-adad-adad-adadadadadad"
	manager := newDeletionCleanupManager(filepath.Join(base, "state.json"), dataRoot, nil, nil)
	if err := manager.Prepare(DeletionCleanupTask{ServerID: serverID, RootPath: filepath.Join(dataRoot, serverID)}); err != nil {
		t.Fatal(err)
	}
	manager.writeState = func(string, []byte) error { return errors.New("injected rename failure") }
	if err := manager.Activate(serverID, nil); err == nil {
		t.Fatal("Activate() unexpectedly succeeded")
	}
	if manager.tasks[serverID].Ready {
		t.Fatal("pre-publication failure left the task runnable in memory")
	}
	if ids := manager.ReadyServerIDs(); len(ids) != 0 {
		t.Fatalf("failed activation was exposed to the worker: %#v", ids)
	}
}

func TestDeletionCleanupPublishedReactivationRequiresDurabilityConfirmation(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "volumes")
	statePath := filepath.Join(base, "state.json")
	serverID := "aeaeaeae-aeae-aeae-aeae-aeaeaeaeaeae"
	manager := newDeletionCleanupManager(statePath, dataRoot, func(context.Context, string, DeletionCleanupRepository) error { return nil }, func(string) error { return nil })
	if err := manager.Prepare(DeletionCleanupTask{ServerID: serverID, RootPath: filepath.Join(dataRoot, serverID)}); err != nil {
		t.Fatal(err)
	}
	if err := manager.Activate(serverID, nil); err != nil {
		t.Fatal(err)
	}
	manager.processPendingOnce(context.Background())

	realWriter := manager.writeState
	failPublishedOnce := true
	manager.writeState = func(path string, contents []byte) error {
		if err := realWriter(path, contents); err != nil {
			return err
		}
		if failPublishedOnce {
			failPublishedOnce = false
			return &deletionCleanupWriteError{err: errors.New("injected directory sync failure"), published: true}
		}
		return nil
	}
	if _, err := manager.Reactivate(serverID); err == nil {
		t.Fatal("Reactivate() unexpectedly hid the uncertain durability result")
	}
	if reactivated, err := manager.Reactivate(serverID); err != nil || reactivated {
		t.Fatalf("Reactivate() confirmation retry = (%v, %v), want (false, nil)", reactivated, err)
	}

	reloaded := newDeletionCleanupManager(statePath, dataRoot, nil, nil)
	if err := reloaded.Load(); err != nil {
		t.Fatal(err)
	}
	if ids := reloaded.TombstonedServerIDs(); len(ids) != 0 {
		t.Fatalf("reactivated tombstone survived confirmed reload: %#v", ids)
	}
}

func TestDeletionCleanupPublishedFinishKeepsTombstoneAndReleasesCallback(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "volumes")
	statePath := filepath.Join(base, "state.json")
	serverID := "afafafaf-afaf-afaf-afaf-afafafafafaf"
	manager := newDeletionCleanupManager(statePath, dataRoot, nil, nil)
	if err := manager.Prepare(DeletionCleanupTask{ServerID: serverID, RootPath: filepath.Join(dataRoot, serverID)}); err != nil {
		t.Fatal(err)
	}
	callbackCalled := false
	if err := manager.Activate(serverID, func() { callbackCalled = true }); err != nil {
		t.Fatal(err)
	}
	realWriter := manager.writeState
	failPublishedOnce := true
	manager.writeState = func(path string, contents []byte) error {
		if err := realWriter(path, contents); err != nil {
			return err
		}
		if failPublishedOnce {
			failPublishedOnce = false
			return &deletionCleanupWriteError{err: errors.New("injected directory sync failure"), published: true}
		}
		return nil
	}

	if err := manager.finishTask(serverID); err != nil {
		t.Fatalf("finishTask() treated a published tombstone as absent: %v", err)
	}
	if !callbackCalled {
		t.Fatal("completion callback remained locked after the tombstone was published")
	}
	if _, exists := manager.tasks[serverID]; exists {
		t.Fatal("published completed task was restored in memory")
	}
	if _, exists := manager.deleted[serverID]; !exists {
		t.Fatal("published tombstone was removed from memory")
	}
	manager.processPendingOnce(context.Background())

	reloaded := newDeletionCleanupManager(statePath, dataRoot, nil, nil)
	if err := reloaded.Load(); err != nil {
		t.Fatal(err)
	}
	if ids := reloaded.TombstonedServerIDs(); len(ids) != 1 || ids[0] != serverID {
		t.Fatalf("confirmed completion tombstone = %#v, want %s", ids, serverID)
	}
}

func TestRemoveDeletionRootRemovesAndDurablySyncsTheServerDirectory(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "server-id")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "server.properties"), []byte("test"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := removeDeletionRoot(root); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("server root still exists after durable removal: %v", err)
	}
}

func TestRemoveDeletionRootRejectsFinalSymlinkWithoutDeletingTarget(t *testing.T) {
	parent := t.TempDir()
	target := filepath.Join(parent, "real-server")
	root := filepath.Join(parent, "server-id")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	proof := filepath.Join(target, "server.properties")
	if err := os.WriteFile(proof, []byte("must remain"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, root); err != nil {
		t.Fatal(err)
	}

	if err := removeDeletionRoot(root); err == nil {
		t.Fatal("removeDeletionRoot() unexpectedly accepted a symlinked root")
	}
	if _, err := os.Lstat(root); err != nil {
		t.Fatalf("server root symlink was modified after refusal: %v", err)
	}
	if contents, err := os.ReadFile(proof); err != nil || string(contents) != "must remain" {
		t.Fatalf("symlink target was modified: contents=%q err=%v", contents, err)
	}
}
