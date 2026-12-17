package transfer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
)

func TestManagerTracksOneTransferPerServer(t *testing.T) {
	m := NewManager()
	s, err := server.New(nil)
	require.NoError(t, err)
	t.Cleanup(s.CtxCancel)
	s.Config().Uuid = uuid.NewString()
	first, second := New(t.Context(), s), New(t.Context(), s)
	require.True(t, m.Add(first))
	require.False(t, m.Add(second))
	m.Remove(second)
	require.Same(t, first, m.Get(s.ID()))
	m.Remove(first)
	require.Nil(t, m.Get(s.ID()))
}

type transferRoundTripper func(*http.Request) (*http.Response, error)

func (f transferRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func newSourceTestTransfer(t *testing.T) *Transfer {
	t.Helper()
	root := t.TempDir()
	cfg, err := config.NewAtPath(filepath.Join(root, "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = uuid.NewString()
	cfg.System.Data = filepath.Join(root, "volumes")
	cfg.System.MachineID.Enable = false
	config.Set(cfg)
	id := uuid.NewString()
	settings, err := json.Marshal(map[string]string{"uuid": id})
	require.NoError(t, err)
	s, err := server.NewEmptyManager(nil).InitServerForID(id, remote.ServerConfigurationResponse{
		Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(s.Filesystem().Path(), "data.txt"), []byte("server data"), 0o644))
	t.Cleanup(func() {
		s.CleanupForDestroy()
		_ = s.Filesystem().UnixFS().Close()
	})
	return New(context.Background(), s)
}

func TestPushArchiveStopsProducerWhenDestinationFailsBeforeReading(t *testing.T) {
	tr := newSourceTestTransfer(t)
	previous := http.DefaultTransport
	http.DefaultTransport = transferRoundTripper(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("destination rejected connection")
	})
	t.Cleanup(func() { http.DefaultTransport = previous })
	done := make(chan error, 1)
	go func() {
		_, err := tr.PushArchiveToTarget("http://destination.invalid/api/transfers", "Bearer token")
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorContains(t, err, "destination rejected connection")
	case <-time.After(5 * time.Second):
		tr.Cancel()
		t.Fatal("producer blocked after the destination stopped reading")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lease, err := tr.Server.AcquireExclusiveFilesystemLeaseContext(ctx)
	require.NoError(t, err, "the failed producer must release its filesystem generation")
	lease.Release()
}

func TestPushArchiveStreamsChecksumToPrivateNode(t *testing.T) {
	tr := newSourceTestTransfer(t)
	token := "Bearer " + uuid.NewString()
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != token {
			t.Error("missing transfer authorisation")
		}
		reader, err := r.MultipartReader()
		if err != nil {
			t.Error(err)
			return
		}
		archive, err := reader.NextPart()
		if err != nil {
			t.Error(err)
			return
		}
		if archive.FormName() != "archive" {
			t.Error("missing archive")
		}
		digest := sha256.New()
		if _, err := io.Copy(digest, archive); err != nil {
			t.Error(err)
			return
		}
		checksum, err := reader.NextPart()
		if err != nil {
			t.Error(err)
			return
		}
		data, err := io.ReadAll(checksum)
		if err != nil || checksum.FormName() != "checksum" || string(data) != hex.EncodeToString(digest.Sum(nil)) {
			t.Errorf("invalid archive checksum: %v", err)
		}
		if _, err = reader.NextPart(); err != io.EOF {
			t.Error("unexpected multipart contents after checksum")
		}
		_, _ = io.WriteString(w, "received")
	}))
	defer destination.Close()
	body, err := tr.PushArchiveToTarget(destination.URL, token)
	require.NoError(t, err)
	require.Equal(t, "received", string(body))
}
