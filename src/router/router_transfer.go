package router

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"strings"
	"time"

	"github.com/apex/log"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/filesystem"
	"github.com/pyrohost/elytra/src/server/installer"
	"github.com/pyrohost/elytra/src/server/transfer"
)

func postTransfers(c *gin.Context) {
	token := authoriseIncomingTransfer(c)
	if token == nil {
		return
	}

	manager := middleware.ExtractManager(c)
	u, err := uuid.Parse(token.Subject)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	serverID := u.String()
	if transfer.Incoming().Get(serverID) != nil {
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "A transfer is already in progress for this server."})
		return
	}
	releaseRegistration, reserved := manager.ReserveServerID(serverID)
	if !reserved {
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "A server with this identifier already exists on this instance."})
		return
	}
	defer releaseRegistration()

	ctx, cancel := context.WithCancel(c.Request.Context())
	defer cancel()
	trnsfr := registerIncomingTransfer(ctx, c, manager, serverID)
	if trnsfr == nil {
		return
	}
	ctx = trnsfr.Context()
	stopClosingBody := closeBodyOnCancellation(ctx, c)
	defer stopClosingBody()

	successful := false
	defer func() { completeIncomingTransfer(manager, trnsfr, successful) }()

	filesystemLease, err := trnsfr.Server.AcquireFilesystemLeaseContext(ctx)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	defer filesystemLease.Release()

	if err := readTransferArchive(c.Request, trnsfr, filesystemLease.Filesystem()); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	if err := trnsfr.Server.CreateEnvironment(); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	if err := ctx.Err(); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	successful = true
	trnsfr.Log().Debug("done!")
}

func authoriseIncomingTransfer(c *gin.Context) *tokens.TransferPayload {
	auth := strings.SplitN(c.GetHeader("Authorization"), " ", 2)
	if len(auth) != 2 || auth[0] != "Bearer" {
		c.Header("WWW-Authenticate", "Bearer")
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
			"error": "The required authorization heads were not present in the request.",
		})
		return nil
	}

	token := tokens.TransferPayload{}
	if err := tokens.ParseToken([]byte(auth[1]), &token); err != nil {
		middleware.CaptureAndAbort(c, err)
		return nil
	}

	if !token.HasScope(tokens.ServerTransfer) || token.Denylisted() || !token.IsUniqueRequest() {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
			"error": "The requested resource was not found on this server.",
		})
		return nil
	}
	middleware.ClearDeadlines(c)
	return &token
}

func registerIncomingTransfer(ctx context.Context, c *gin.Context, manager *server.Manager, serverID string) *transfer.Transfer {
	i, err := installer.New(ctx, manager, installer.ServerDetails{
		UUID:              serverID,
		StartOnCompletion: false,
	})
	if err != nil {
		if notifyErr := manager.Client().SetTransferStatus(context.Background(), serverID, false); notifyErr != nil {
			log.WithField("server", serverID).WithField("status", false).WithError(notifyErr).Error("failed to set transfer status")
		}
		middleware.CaptureAndAbort(c, err)
		return nil
	}

	s := i.Server()
	discard := func() {
		s.CleanupForDestroy()
		_ = s.Filesystem().UnixFS().Close()
	}
	s.SetTransferring(true)
	if err := reactivateDeletedServerForAdd(c, manager, s.ID()); err != nil {
		discard()
		middleware.CaptureAndAbort(c, err)
		return nil
	}
	if !manager.AddIfMissing(s) {
		discard()
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "A server with this identifier already exists on this instance."})
		return nil
	}
	trnsfr := transfer.New(ctx, s)
	if !transfer.Incoming().Add(trnsfr) {
		manager.Remove(func(match *server.Server) bool { return match == s })
		discard()
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "A transfer is already in progress for this server."})
		return nil
	}
	return trnsfr
}

func closeBodyOnCancellation(ctx context.Context, c *gin.Context) func() {
	requestBody := c.Request.Body
	responseController := http.NewResponseController(c.Writer)
	bodyClosed := make(chan struct{})
	stopClosingBody := context.AfterFunc(ctx, func() {
		defer close(bodyClosed)
		// HTTP/1 body.Close waits for an active Read. Expire the socket read
		// first so cancellation also interrupts a sender that has stalled.
		_ = responseController.SetReadDeadline(time.Now())
		_ = requestBody.Close()
	})
	return func() {
		if !stopClosingBody() {
			<-bodyClosed
		}
	}
}

func readTransferArchive(request *http.Request, trnsfr *transfer.Transfer, fsys *filesystem.Filesystem) error {
	mediaType, params, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil {
		trnsfr.Log().Debug("failed to parse content type header")
		return err
	}
	if !strings.HasPrefix(mediaType, "multipart/") {
		trnsfr.Log().Debug("invalid content type")
		return fmt.Errorf("invalid content type \"%s\", expected \"multipart/form-data\"", mediaType)
	}

	ctx := trnsfr.Context()
	h := sha256.New()
	mr := multipart.NewReader(request.Body, params["boundary"])
	var hasArchive, checksumVerified bool
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		part, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}

		switch part.FormName() {
		case "archive":
			if hasArchive {
				return errors.New("only one archive may be sent per transfer")
			}
			trnsfr.Log().Debug("received archive")
			if err := trnsfr.Server.EnsureDataDirectoryExists(); err != nil {
				return err
			}
			if err := fsys.ExtractTransfer(ctx, io.TeeReader(part, h)); err != nil {
				return err
			}
			hasArchive = true
		case "checksum":
			trnsfr.Log().Debug("received checksum")
			if !hasArchive || checksumVerified {
				return errors.New("archive must be sent before the checksum")
			}
			if err := verifyTransferChecksum(part, h.Sum(nil), trnsfr.Log()); err != nil {
				return err
			}
			// Continue through EOF to reject additional archives or checksums.
			checksumVerified = true
		}
	}
	if !checksumVerified {
		return errors.New("missing archive or checksum")
	}
	return ctx.Err()
}

func verifyTransferChecksum(part io.Reader, actual []byte, logger *log.Entry) error {
	v, err := io.ReadAll(io.LimitReader(part, 128))
	if err != nil {
		return err
	}
	expected, err := hex.DecodeString(string(v))
	if err != nil {
		return err
	}
	logger.WithFields(log.Fields{
		"expected": hex.EncodeToString(expected),
		"actual":   hex.EncodeToString(actual),
	}).Debug("checksums")
	if !bytes.Equal(expected, actual) {
		return errors.New("checksums don't match")
	}
	logger.Debug("checksums match")
	return nil
}

// completeIncomingTransfer cleans up failed receives independently of the
// Panel callback. Keep registration until cleanup ends so retries cannot reuse
// the same directory while it is being retired.
func completeIncomingTransfer(manager *server.Manager, trnsfr *transfer.Transfer, successful bool) {
	defer transfer.Incoming().Remove(trnsfr)
	s := trnsfr.Server
	if !successful {
		s.Events().Publish(server.TransferStatusEvent, "failure")
		if current, exists := manager.Get(s.ID()); exists && current == s {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			s.CleanupForDestroy()
			if err := s.Environment.Destroy(); err != nil {
				trnsfr.Log().WithError(err).Warn("failed to remove server environment")
			}
			if err := s.RetireFilesystemAndRemove(cleanupCtx); err != nil {
				trnsfr.Log().WithError(err).Warn("failed to retire and delete local server files")
			}
			manager.Remove(func(match *server.Server) bool { return match == s })
		}
	}
	if err := manager.Client().SetTransferStatus(context.Background(), s.ID(), successful); err != nil {
		trnsfr.Log().WithField("status", successful).WithError(err).Error("failed to set transfer status on panel")
	}
	if successful {
		s.SetTransferring(false)
		s.Events().Publish(server.TransferStatusEvent, "success")
	}
}

// deleteTransfer cancels an incoming transfer for a server.
func deleteTransfer(c *gin.Context) {
	trnsfr := transfer.Incoming().Get(c.Param("server"))
	if trnsfr == nil {
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{
			"error": "Server is not currently being transferred.",
		})
		return
	}

	trnsfr.Cancel()

	c.Status(http.StatusAccepted)
}
