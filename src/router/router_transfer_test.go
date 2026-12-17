package router

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gbrlsnchs/jwt/v3"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/transfer"
)

// transferTestUUID is a lowercase version 4 UUID, as the installer requires.
var transferTestUUID = uuid.NewString()

// transferTestPanel answers the Panel calls made by the transfer handlers. Only
// the calls these tests reach are implemented; any other call panics on the nil
// embedded interface.
type transferTestPanel struct {
	remote.Client

	mu        sync.Mutex
	config    remote.ServerConfigurationResponse
	statusErr error
	configErr error
	statuses  []bool
}

func (p *transferTestPanel) GetServerConfiguration(context.Context, string) (remote.ServerConfigurationResponse, error) {
	return p.config, p.configErr
}

func (p *transferTestPanel) SetTransferStatus(_ context.Context, _ string, successful bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.statuses = append(p.statuses, successful)
	return p.statusErr
}

// transferTestEnvironment stands in for the Docker environment so that no
// container is needed.
type transferTestEnvironment struct {
	environment.ProcessEnvironment
}

func (transferTestEnvironment) Create() error { return nil }

func (transferTestEnvironment) State() string { return environment.ProcessOfflineState }

func (transferTestEnvironment) Destroy() error { return nil }

type transferHarness struct {
	t      *testing.T
	router http.Handler
	mgr    *server.Manager
	panel  *transferTestPanel
}

// newTransferHarness builds the full router with a temporary data directory.
func newTransferHarness(t *testing.T, panel *transferTestPanel) *transferHarness {
	t.Helper()

	cfg := newRouterConfig(t)
	cfg.System.MachineID.Enable = false
	config.Set(cfg)

	settings, err := json.Marshal(map[string]string{"uuid": transferTestUUID})
	require.NoError(t, err)
	panel.config = remote.ServerConfigurationResponse{
		Settings:             settings,
		ProcessConfiguration: &remote.ProcessConfiguration{},
	}

	mgr := server.NewEmptyManager(panel)
	mgr.SetDeletionCleanupManager(server.NewDeletionCleanupManager(filepath.Join(cfg.System.RootDirectory, "deletions.json"), cfg.System.Data))
	return &transferHarness{t: t, router: Configure(mgr, panel, nil), mgr: mgr, panel: panel}
}

// seedServer registers the test server on the manager, as an earlier receive
// would have, and replaces its Docker environment.
func (h *transferHarness) seedServer() *server.Server {
	h.t.Helper()

	s, err := h.mgr.InitServerForID(transferTestUUID, h.panel.config)
	require.NoError(h.t, err)
	s.Environment = transferTestEnvironment{}
	require.True(h.t, h.mgr.AddIfMissing(s))
	return s
}

// startInFlightReceive marks the server as receiving a transfer, the way the
// first POST /api/transfers request does.
func (h *transferHarness) startInFlightReceive(s *server.Server) *transfer.Transfer {
	h.t.Helper()

	s.SetTransferring(true)
	tr := transfer.New(context.Background(), s)
	require.True(h.t, transfer.Incoming().Add(tr))
	h.t.Cleanup(func() { transfer.Incoming().Remove(tr) })
	return tr
}

func (h *transferHarness) postTransfer(body *bytes.Buffer, contentType, bearer string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/api/transfers", body)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Authorization", "Bearer "+bearer)
	return sendRequest(h.router, req)
}

func (h *transferHarness) sendArchive(duplicate bool) *httptest.ResponseRecorder {
	t := h.t
	t.Helper()
	var archive bytes.Buffer
	gz := gzip.NewWriter(&archive)
	tw := tar.NewWriter(gz)
	contents := uuid.NewString()
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "received.txt", Mode: 0600, Size: int64(len(contents)), Typeflag: tar.TypeReg}))
	_, err := io.WriteString(tw, contents)
	require.NoError(t, err)
	require.NoError(t, tw.Close())
	require.NoError(t, gz.Close())
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	add := func() {
		part, err := mw.CreateFormFile("archive", "archive.tar.gz")
		require.NoError(t, err)
		_, err = part.Write(archive.Bytes())
		require.NoError(t, err)
	}
	add()
	sum := sha256.Sum256(archive.Bytes())
	if !duplicate {
		sum[0] ^= 1
	}
	require.NoError(t, mw.WriteField("checksum", hex.EncodeToString(sum[:])))
	if duplicate {
		add()
	}
	require.NoError(t, mw.Close())
	return h.postTransfer(&body, mw.FormDataContentType(), signTransferTestToken(t, transferTestUUID))
}

// signTransferTestToken issues a transfer JWT with the same claims the Panel
// sets: subject is the server UUID, scope is "transfer", and it expires after
// 15 minutes.
func signTransferTestToken(t *testing.T, subject string) string {
	t.Helper()

	token, err := jwt.Sign(tokens.TransferPayload{
		Payload: jwt.Payload{
			Subject:        subject,
			JWTID:          uuid.NewString(),
			ExpirationTime: jwt.NumericDate(time.Now().Add(15 * time.Minute)),
		},
		Scoped: tokens.Scoped{Scope: string(tokens.ServerTransfer)},
	}, config.GetJwtAlgorithm())
	require.NoError(t, err)
	return string(token)
}

func TestRejectedTransferRemovesExtractedFiles(t *testing.T) {
	for name, duplicate := range map[string]bool{"checksum mismatch": false, "archive after checksum": true} {
		t.Run(name, func(t *testing.T) {
			h := newTransferHarness(t, &transferTestPanel{})
			response := h.sendArchive(duplicate)
			require.Equal(t, http.StatusInternalServerError, response.Code)
			require.NoDirExists(t, filepath.Join(config.Get().System.Data, transferTestUUID))
			_, registered := h.mgr.Get(transferTestUUID)
			require.False(t, registered)
			require.Equal(t, []bool{false}, h.panel.statuses)
		})
	}
}

func TestTransferRefusesExistingServer(t *testing.T) {
	for name, active := range map[string]bool{"registered": false, "receiving": true} {
		t.Run(name, func(t *testing.T) {
			h := newTransferHarness(t, &transferTestPanel{})
			s := h.seedServer()
			if active {
				h.startInFlightReceive(s)
			}
			keep := filepath.Join(s.Filesystem().Path(), "keep.txt")
			require.NoError(t, os.WriteFile(keep, []byte("keep"), 0600))
			res := h.postTransfer(&bytes.Buffer{}, "multipart/form-data", signTransferTestToken(t, transferTestUUID))
			require.Equal(t, http.StatusConflict, res.Code)
			current, ok := h.mgr.Get(transferTestUUID)
			require.True(t, ok)
			require.Same(t, s, current)
			require.Equal(t, active, s.IsTransferring())
			require.Empty(t, h.panel.statuses)
			content, err := os.ReadFile(keep)
			require.NoError(t, err)
			require.Equal(t, "keep", string(content))
		})
	}
}

// A successful transfer is finished even if the Panel cannot be told about it,
// so that the server is not left unable to start.
func TestCompletedTransferIsFinishedWhenPanelFails(t *testing.T) {
	panel := &transferTestPanel{statusErr: errors.New("panel unavailable")}
	h := newTransferHarness(t, panel)
	s := h.seedServer()
	tr := h.startInFlightReceive(s)

	completeIncomingTransfer(h.mgr, tr, true)

	require.False(t, s.IsTransferring())
	require.Nil(t, transfer.Incoming().Get(transferTestUUID))
	require.Equal(t, []bool{true}, panel.statuses)
}

// An outbound transfer does not start while the server is being restored.
func TestPostServerTransferRejectsRestoringServer(t *testing.T) {
	h := newTransferHarness(t, &transferTestPanel{})
	s := h.seedServer()
	s.SetRestoring(true)

	payload := []byte(`{"url":"http://127.0.0.1:1/api/transfers","token":"Bearer test","server":{"uuid":"` +
		transferTestUUID + `","start_on_completion":false}}`)
	w := panelRequest(h.router, http.MethodPost, "/api/servers/"+transferTestUUID+"/transfer", bytes.NewReader(payload))
	require.Equal(t, http.StatusConflict, w.Code)
	require.False(t, s.IsTransferring())
}

func TestDeleteTransferForUnknownServer(t *testing.T) {
	h := newTransferHarness(t, &transferTestPanel{})
	res := panelRequest(h.router, http.MethodDelete, "/api/transfers/"+transferTestUUID, nil)
	require.Equal(t, http.StatusConflict, res.Code)
}

func TestTransferInstallerFailureDoesNotDereferenceMissingServer(t *testing.T) {
	h := newTransferHarness(t, &transferTestPanel{configErr: errors.New("panel unavailable")})
	response := h.postTransfer(&bytes.Buffer{}, "multipart/form-data; boundary=test", signTransferTestToken(t, transferTestUUID))
	require.Equal(t, http.StatusInternalServerError, response.Code)
	require.Equal(t, []bool{false}, h.panel.statuses)
	release, acquired := h.mgr.ReserveServerID(transferTestUUID)
	require.True(t, acquired, "failed initialisation must release registration")
	release()
}

func TestFailedTransferDoesNotDeleteReplacementServer(t *testing.T) {
	h := newTransferHarness(t, &transferTestPanel{})
	old := h.seedServer()
	tr := h.startInFlightReceive(old)
	h.mgr.Remove(func(s *server.Server) bool { return s == old })
	replacement := h.seedServer()
	keep := filepath.Join(replacement.Filesystem().Path(), "keep.txt")
	require.NoError(t, os.WriteFile(keep, []byte("keep"), 0o644))
	completeIncomingTransfer(h.mgr, tr, false)
	current, exists := h.mgr.Get(transferTestUUID)
	require.True(t, exists)
	require.Same(t, replacement, current)
	content, err := os.ReadFile(keep)
	require.NoError(t, err)
	require.Equal(t, "keep", string(content))
}

func TestCancelIncomingTransferInterruptsStalledNetworkBody(t *testing.T) {
	h := newTransferHarness(t, &transferTestPanel{})
	networkServer := httptest.NewServer(h.router)
	defer networkServer.Close()
	connection, err := net.Dial("tcp", strings.TrimPrefix(networkServer.URL, "http://"))
	require.NoError(t, err)
	defer connection.Close()
	token := signTransferTestToken(t, transferTestUUID)
	_, err = fmt.Fprintf(connection, "POST /api/transfers HTTP/1.1\r\nHost: transfer\r\nAuthorization: Bearer %s\r\nContent-Type: multipart/form-data; boundary=stalled\r\nContent-Length: 1000000\r\n\r\n--stalled\r\nContent-Disposition: form-data; name=\"archive\"; filename=\"archive.tar.gz\"\r\nContent-Type: application/octet-stream\r\n\r\n", token)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return transfer.Incoming().Get(transferTestUUID) != nil }, 5*time.Second, time.Millisecond)
	request, err := http.NewRequest(http.MethodDelete, networkServer.URL+"/api/transfers/"+transferTestUUID, nil)
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+config.Get().Token.Token)
	response, err := networkServer.Client().Do(request)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusAccepted, response.StatusCode)
	require.Eventually(t, func() bool { return transfer.Incoming().Get(transferTestUUID) == nil }, 5*time.Second, time.Millisecond,
		"cancellation must interrupt the socket read without waiting for the sender")
	_, exists := h.mgr.Get(transferTestUUID)
	require.False(t, exists)
	_, err = os.Stat(filepath.Join(config.Get().System.Data, transferTestUUID))
	require.True(t, os.IsNotExist(err))
	var release func()
	require.Eventually(t, func() bool {
		var reserved bool
		release, reserved = h.mgr.ReserveServerID(transferTestUUID)
		return reserved
	}, time.Second, time.Millisecond, "cancelled receives must release the registration reservation")
	release()
}
