package transfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
)

type transferRoundTripper func(*http.Request) (*http.Response, error)

func (f transferRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func newSourceTestTransfer(t *testing.T) *Transfer {
	t.Helper()
	root := t.TempDir()
	cfg, err := config.NewAtPath(filepath.Join(root, "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "source-test"
	cfg.System.Data = filepath.Join(root, "volumes")
	cfg.System.MachineID.Enable = false
	config.Set(cfg)
	id := "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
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
	validated := make(chan error, 1)
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		err := func() error {
			if r.Header.Get("Authorization") != "Bearer token" {
				return errors.New("missing transfer authorisation")
			}
			_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil {
				return err
			}
			reader := multipart.NewReader(r.Body, params["boundary"])
			archive, err := reader.NextPart()
			if err != nil {
				return err
			}
			if archive.FormName() != "archive" {
				return errors.New("missing archive")
			}
			h := sha256.New()
			if _, err := io.Copy(h, archive); err != nil {
				return err
			}
			checksum, err := reader.NextPart()
			if err != nil {
				return err
			}
			data, err := io.ReadAll(checksum)
			if err != nil {
				return err
			}
			if checksum.FormName() != "checksum" || !bytes.Equal(data, []byte(hex.EncodeToString(h.Sum(nil)))) {
				return errors.New("invalid archive checksum")
			}
			_, err = reader.NextPart()
			if err != io.EOF {
				return errors.New("unexpected multipart contents after checksum")
			}
			return nil
		}()
		validated <- err
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte("received"))
	}))
	defer destination.Close()
	body, err := tr.PushArchiveToTarget(destination.URL, "Bearer token")
	require.NoError(t, err)
	require.NoError(t, <-validated)
	require.Equal(t, "received", string(body))
}
