package cron

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apex/log"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/database"
	"github.com/pyrohost/elytra/src/internal/models"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/system"
)

var (
	serverID = uuid.NewString()
	userID   = uuid.NewString()
	validIP  = fmt.Sprintf("203.0.113.%d", 1+rand.IntN(254))
	refused  = uuid.NewString()
)

// The daemon database can only be initialised once per process.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "elytra-cron-test-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)
	config.Set(&config.Configuration{
		AuthenticationToken: uuid.NewString(),
		System:              config.SystemConfiguration{RootDirectory: dir},
	})
	if err := database.Initialize(); err != nil {
		panic(err)
	}
	db, err := database.Instance().DB()
	if err != nil {
		panic(err)
	}
	defer db.Close()
	m.Run()
}

func resetActivity(t *testing.T) {
	t.Helper()
	require.NoError(t, database.Instance().Where("1 = 1").Delete(&models.Activity{}).Error)
}

func insertActivity(t *testing.T, n int, event models.Event, ip, value string) int {
	t.Helper()
	meta := models.ActivityMeta{"command": value}
	if event == server.ActivitySftpWrite {
		meta = models.ActivityMeta{"files": []string{value}}
	}
	row := models.Activity{Server: serverID, Event: event, Metadata: meta, IP: ip, Timestamp: time.Now()}
	batch := make([]models.Activity, n)
	for i := range batch {
		batch[i] = *row.SetUser(userID)
	}
	require.NoError(t, database.Instance().CreateInBatches(&batch, 500).Error)
	return batch[n-1].ID
}

func storedActivity(t *testing.T) int64 {
	t.Helper()
	var count int64
	require.NoError(t, database.Instance().Model(&models.Activity{}).Count(&count).Error)
	return count
}

func runDelivery(ctx context.Context, event models.Event, limit int, panel http.Handler) error {
	srv := httptest.NewServer(panel)
	defer srv.Close()
	manager := server.NewEmptyManager(remote.New(srv.URL))
	if event == server.ActivitySftpWrite {
		return (&sftpCron{mu: system.NewAtomicBool(false), manager: manager, max: limit}).Run(ctx)
	}
	return (&activityCron{mu: system.NewAtomicBool(false), manager: manager, max: limit}).Run(ctx)
}

func reject(w http.ResponseWriter, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `{"errors":[{"code":"Rejected","status":"%d","detail":"rejected"}]}`, status)
}

type fakePanel struct {
	mu        sync.Mutex
	attempted []string
	delivered int
	sizes     []int
}

func (p *fakePanel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(r.Body)
	var body struct{ Data []models.Activity }
	if err != nil || json.Unmarshal(raw, &body) != nil {
		reject(w, http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sizes = append(p.sizes, len(raw))
	for _, row := range body.Data {
		p.attempted = append(p.attempted, row.IP)
		if row.Metadata["command"] == refused {
			reject(w, http.StatusUnprocessableEntity)
			return
		}
	}
	p.delivered += len(body.Data)
	w.WriteHeader(http.StatusNoContent)
}

func TestActivityDropsInvalidAddress(t *testing.T) {
	for _, event := range []models.Event{server.ActivityConsoleCommand, server.ActivitySftpWrite} {
		t.Run(string(event), func(t *testing.T) {
			resetActivity(t)
			panel := &fakePanel{}
			insertActivity(t, 1, event, "[fe80::1%eth0]:2022", uuid.NewString())
			insertActivity(t, 1, event, validIP, uuid.NewString())
			require.NoError(t, runDelivery(t.Context(), event, 100, panel))
			assert.Equal(t, []string{validIP}, panel.attempted)
			assert.Equal(t, 1, panel.delivered)
			assert.Zero(t, storedActivity(t))
		})
	}
}

func TestRefusedActivityDoesNotHoldBackOtherActivity(t *testing.T) {
	resetActivity(t)
	panel := &fakePanel{}
	insertActivity(t, 4, server.ActivityConsoleCommand, validIP, uuid.NewString())
	insertActivity(t, 1, server.ActivityConsoleCommand, validIP, refused)
	insertActivity(t, 5, server.ActivityConsoleCommand, validIP, uuid.NewString())
	require.NoError(t, runDelivery(t.Context(), server.ActivityConsoleCommand, 100, panel))
	assert.Equal(t, 9, panel.delivered)
	assert.Zero(t, storedActivity(t))
}

func TestActivityBatches(t *testing.T) {
	for _, tc := range []struct{ count, limit, delivered int }{
		{350, 100, 350},
		{maxBatchesPerRun + 1, 1, maxBatchesPerRun},
	} {
		resetActivity(t)
		panel := &fakePanel{}
		insertActivity(t, tc.count, server.ActivityConsoleCommand, validIP, uuid.NewString())
		require.NoError(t, runDelivery(t.Context(), server.ActivityConsoleCommand, tc.limit, panel))
		assert.Equal(t, tc.delivered, panel.delivered)
		assert.Equal(t, int64(tc.count-tc.delivered), storedActivity(t))
	}
}

func TestSftpEventsAreSentInBoundedRequests(t *testing.T) {
	resetActivity(t)
	panel := &fakePanel{}
	insertActivity(t, 3000, server.ActivitySftpWrite, validIP, "/"+strings.Repeat(uuid.NewString(), 112))
	require.NoError(t, runDelivery(t.Context(), server.ActivitySftpWrite, 100, panel))
	assert.Zero(t, storedActivity(t))
	require.Greater(t, len(panel.sizes), 1)
	for _, size := range panel.sizes {
		assert.LessOrEqual(t, size, maxRequestBytes+(64<<10))
	}
}

func TestStoredActivityIsLimited(t *testing.T) {
	resetActivity(t)
	newest := insertActivity(t, 50, server.ActivityConsoleCommand, validIP, uuid.NewString())
	require.NoError(t, pruneActivity(t.Context(), 20))
	assert.Equal(t, int64(20), storedActivity(t))
	var oldest models.Activity
	require.NoError(t, database.Instance().First(&oldest).Error)
	assert.Equal(t, newest-19, oldest.ID)
}

func TestActivityDeliveryRetainsRetryableFailures(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		for _, event := range []models.Event{server.ActivityConsoleCommand, server.ActivitySftpWrite} {
			t.Run(fmt.Sprintf("%d/%s", status, event), func(t *testing.T) {
				resetActivity(t)
				insertActivity(t, 2, event, validIP, uuid.NewString())
				panel := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reject(w, status) })
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				require.Error(t, runDelivery(ctx, event, 100, panel))
				assert.Equal(t, int64(2), storedActivity(t))
			})
		}
	}
}

func TestActivityDeliveryKeepsOnlyUnsentRowsAfterPartialFailure(t *testing.T) {
	resetActivity(t)
	var requests atomic.Int32
	panel := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Reject the whole batch, accept the first half and fail the second.
		switch requests.Add(1) {
		case 1:
			reject(w, http.StatusUnprocessableEntity)
		case 2:
			w.WriteHeader(http.StatusNoContent)
		default:
			reject(w, http.StatusUnauthorized)
		}
	})
	pending := uuid.NewString()
	insertActivity(t, 1, server.ActivityConsoleCommand, validIP, uuid.NewString())
	insertActivity(t, 1, server.ActivityConsoleCommand, validIP, pending)
	require.Error(t, runDelivery(t.Context(), server.ActivityConsoleCommand, 100, panel))
	require.Equal(t, int64(1), storedActivity(t))
	var retained models.Activity
	require.NoError(t, database.Instance().First(&retained).Error)
	assert.Equal(t, pending, retained.Metadata["command"])
}

func TestSftpEventMapPreservesGroupsAndBoundsFiles(t *testing.T) {
	em := &eventMap{m: map[mapKey]*eventGroup{}, max: 2}
	timestamp := time.Now().UTC().Truncate(time.Minute)
	rename := map[string]string{"from": uuid.NewString(), "to": uuid.NewString()}
	for i := 0; i <= maxFilesPerEvent; i++ {
		a := models.Activity{
			ID: i + 1, Server: serverID, IP: validIP, Event: server.ActivitySftpRename,
			Timestamp: timestamp,
			Metadata:  models.ActivityMeta{"files": []map[string]string{rename}},
		}
		// The oldest event can arrive after the first one in its group.
		if i == 0 {
			a.Timestamp = timestamp.Add(time.Second)
		}
		require.True(t, em.Push(a))
	}
	items := em.Items()
	require.Len(t, items, 2)
	var ids []int
	for _, item := range items {
		files := item.activity.Metadata["files"].([]interface{})
		assert.LessOrEqual(t, len(files), maxFilesPerEvent)
		assert.Equal(t, rename, files[0])
		assert.Equal(t, timestamp, item.activity.Timestamp)
		ids = append(ids, item.ids...)
	}
	assert.Len(t, ids, maxFilesPerEvent+1)
	assert.False(t, em.Push(models.Activity{Server: uuid.NewString(), Timestamp: timestamp}))
}

func TestSaveActivityAppliesDatabaseBackpressure(t *testing.T) {
	resetActivity(t)
	s, err := server.New(nil)
	require.NoError(t, err)
	defer s.CtxCancel()
	db, err := database.Instance().DB()
	require.NoError(t, err)
	// Hold the only connection until the database reports a waiting write.
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer conn.Close()
	waits := db.Stats().WaitCount
	command := uuid.NewString()
	returned := make(chan struct{})
	go func() {
		s.SaveActivity(s.NewRequestActivity(userID, validIP), server.ActivityConsoleCommand, models.ActivityMeta{"command": command})
		close(returned)
	}()
	require.Eventually(t, func() bool { return db.Stats().WaitCount > waits }, time.Second, time.Millisecond)
	select {
	case <-returned:
		t.Fatal("activity returned before its database write completed")
	default:
	}
	require.NoError(t, conn.Close())
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("activity did not finish after the database became available")
	}
	require.Equal(t, int64(1), storedActivity(t))
	var activity models.Activity
	require.NoError(t, database.Instance().First(&activity).Error)
	assert.Equal(t, command, activity.Metadata["command"])
	assert.Equal(t, validIP, activity.IP)
}

func TestCheckMode(t *testing.T) {
	for subset, mode := range map[int]string{0: "index", 5: "subset-5", 100: "full", 7: "subset"} {
		assert.Equal(t, mode, checkMode(subset), "subset %d", subset)
	}
}

// A local configuration failure must remain visible even when a later S3
// check cannot start. The scheduled run still owns the temporary S3 profile.
func TestScheduledIntegrityFailure(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("PATH", dir) // No Rustic binary is available during this run.
	s, err := server.New(nil)
	require.NoError(t, err)
	defer s.CtxCancel()
	s.Config().Uuid = serverID
	var report remote.BackupIntegrityStatusRequest
	panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("type") {
		case "local":
			reject(w, http.StatusUnauthorized)
		case "s3":
			_ = json.NewEncoder(w).Encode(remote.RusticBackupRequest{
				BackupType: "s3", RepositoryPassword: uuid.NewString(),
				S3Credentials: &remote.S3Credentials{Bucket: uuid.NewString(), AccessKeyID: uuid.NewString(), SecretAccessKey: uuid.NewString()},
			})
		default:
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&report))
			entries, err := os.ReadDir(dir)
			assert.NoError(t, err)
			assert.Len(t, entries, 1)
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	client := remote.New(panel.URL, remote.WithHttpClient(panel.Client()))
	cron := integrityCheckCron{manager: server.NewEmptyManager(client), readDataSubsetPercent: 5}
	cron.checkServer(t.Context(), log.WithField("test", true), client, s)
	panel.Close()

	assert.Equal(t, "error", report.Status)
	assert.Equal(t, "subset-5", report.Mode)
	assert.Contains(t, report.Error, "configured local")
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Empty(t, entries)
}
