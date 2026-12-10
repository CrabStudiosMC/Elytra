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
	"github.com/pyrohost/elytra/src/server/installer"
	"github.com/pyrohost/elytra/src/server/transfer"
)

// postTransfers .
func postTransfers(c *gin.Context) {
	auth := strings.SplitN(c.GetHeader("Authorization"), " ", 2)
	if len(auth) != 2 || auth[0] != "Bearer" {
		c.Header("WWW-Authenticate", "Bearer")
		c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{
			"error": "The required authorization heads were not present in the request.",
		})
		return
	}

	token := tokens.TransferPayload{}
	if err := tokens.ParseToken([]byte(auth[1]), &token); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	if !token.HasScope(tokens.ServerTransfer) || token.Denylisted() || !token.IsUniqueRequest() {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
			"error": "The requested resource was not found on this server.",
		})
		return
	}
	middleware.ClearDeadlines(c)

	manager := middleware.ExtractManager(c)
	u, err := uuid.Parse(token.Subject)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	if transfer.Incoming().Get(u.String()) != nil {
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "A transfer is already in progress for this server."})
		return
	}
	releaseRegistration, reserved := manager.ReserveServerID(u.String())
	if !reserved {
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "A server with this identifier already exists on this instance."})
		return
	}
	defer releaseRegistration()

	ctx, cancel := context.WithCancel(c.Request.Context())
	defer cancel()
	i, err := installer.New(ctx, manager, installer.ServerDetails{
		UUID:              u.String(),
		StartOnCompletion: false,
	})
	if err != nil {
		if notifyErr := manager.Client().SetTransferStatus(context.Background(), u.String(), false); notifyErr != nil {
			log.WithField("server", u.String()).WithField("status", false).WithError(notifyErr).Error("failed to set transfer status")
		}
		middleware.CaptureAndAbort(c, err)
		return
	}

	i.Server().SetTransferring(true)
	if err := reactivateDeletedServerForAdd(c, manager, i.Server().ID()); err != nil {
		i.Server().CleanupForDestroy()
		_ = i.Server().Filesystem().UnixFS().Close()
		middleware.CaptureAndAbort(c, err)
		return
	}
	if !manager.AddIfMissing(i.Server()) {
		i.Server().CleanupForDestroy()
		_ = i.Server().Filesystem().UnixFS().Close()
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "A server with this identifier already exists on this instance."})
		return
	}
	trnsfr := transfer.New(ctx, i.Server())
	if !transfer.Incoming().Add(trnsfr) {
		manager.Remove(func(match *server.Server) bool { return match == i.Server() })
		i.Server().CleanupForDestroy()
		_ = i.Server().Filesystem().UnixFS().Close()
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "A transfer is already in progress for this server."})
		return
	}
	ctx = trnsfr.Context()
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
	defer func() {
		if !stopClosingBody() {
			<-bodyClosed
		}
	}()

	successful := false
	defer func() { completeIncomingTransfer(manager, trnsfr, successful) }()

	filesystemLease, err := trnsfr.Server.AcquireFilesystemLeaseContext(ctx)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	defer filesystemLease.Release()
	fsys := filesystemLease.Filesystem()

	mediaType, params, err := mime.ParseMediaType(c.GetHeader("Content-Type"))
	if err != nil {
		trnsfr.Log().Debug("failed to parse content type header")
		middleware.CaptureAndAbort(c, err)
		return
	}

	if !strings.HasPrefix(mediaType, "multipart/") {
		trnsfr.Log().Debug("invalid content type")
		middleware.CaptureAndAbort(c, fmt.Errorf("invalid content type \"%s\", expected \"multipart/form-data\"", mediaType))
		return
	}

	// Used to calculate the hash of the file as it is being uploaded.
	h := sha256.New()

	// Used to read the file and checksum from the request body.
	mr := multipart.NewReader(c.Request.Body, params["boundary"])

	// Loop through the parts of the request body and process them.
	var (
		hasArchive       bool
		hasChecksum      bool
		checksumVerified bool
	)
out:
	for {
		select {
		case <-ctx.Done():
			middleware.CaptureAndAbort(c, ctx.Err())
			return
		default:
			p, err := mr.NextPart()
			if err == io.EOF {
				break out
			}
			if err != nil {
				middleware.CaptureAndAbort(c, err)
				return
			}

			name := p.FormName()
			switch name {
			case "archive":
				if hasArchive || hasChecksum {
					middleware.CaptureAndAbort(c, errors.New("only one archive may be sent per transfer"))
					return
				}
				trnsfr.Log().Debug("received archive")

				if err := trnsfr.Server.EnsureDataDirectoryExists(); err != nil {
					middleware.CaptureAndAbort(c, err)
					return
				}

				tee := io.TeeReader(p, h)
				if err := fsys.ExtractTransfer(ctx, tee); err != nil {
					middleware.CaptureAndAbort(c, err)
					return
				}

				hasArchive = true
			case "checksum":
				trnsfr.Log().Debug("received checksum")

				if !hasArchive || hasChecksum {
					middleware.CaptureAndAbort(c, errors.New("archive must be sent before the checksum"))
					return
				}

				hasChecksum = true

				v, err := io.ReadAll(io.LimitReader(p, 128))
				if err != nil {
					middleware.CaptureAndAbort(c, err)
					return
				}

				expected := make([]byte, hex.DecodedLen(len(v)))
				n, err := hex.Decode(expected, v)
				if err != nil {
					middleware.CaptureAndAbort(c, err)
					return
				}
				actual := h.Sum(nil)

				trnsfr.Log().WithFields(log.Fields{
					"expected": hex.EncodeToString(expected),
					"actual":   hex.EncodeToString(actual),
				}).Debug("checksums")

				if !bytes.Equal(expected[:n], actual) {
					middleware.CaptureAndAbort(c, errors.New("checksums don't match"))
					return
				}

				trnsfr.Log().Debug("checksums match")
				checksumVerified = true
			default:
				continue
			}
		}
	}

	if !hasArchive || !hasChecksum {
		middleware.CaptureAndAbort(c, errors.New("missing archive or checksum"))
		return
	}

	if !checksumVerified {
		middleware.CaptureAndAbort(c, errors.New("checksums don't match"))
		return
	}
	if err := ctx.Err(); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	// Transfer is almost complete, we just want to ensure the environment is
	// configured correctly.  We might want to not fail the transfer at this
	// stage, but we will just to be safe.

	// Ensure the server environment gets configured.
	if err := trnsfr.Server.CreateEnvironment(); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	if err := ctx.Err(); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	// Changing this causes us to notify the panel about a successful transfer,
	// rather than failing the transfer like we do by default.
	successful = true

	// The rest of the logic for ensuring the server is unlocked and everything
	// is handled in the deferred function above.
	trnsfr.Log().Debug("done!")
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
