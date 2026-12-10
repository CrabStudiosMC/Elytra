package router

import (
	"bufio"
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/apex/log"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server/backup"
)

type backupDownloadMethod uint8

const (
	backupDownloadStaged backupDownloadMethod = iota
	backupDownloadExperimentalStream
)

func (m backupDownloadMethod) requiredScope() tokens.JwtScope {
	if m == backupDownloadExperimentalStream {
		return tokens.BackupDownloadStream
	}
	return tokens.BackupDownload
}

// Handle a stable, disk-backed download request for a server backup.
func getDownloadBackup(c *gin.Context, policy *backupDownloadPolicy) {
	serveDownloadBackup(c, policy, backupDownloadStaged)
}

// Handle the separately authorized experimental direct-stream request. The
// download method is fixed by the registered route and can never be selected
// through an unsigned query parameter.
func getDownloadBackupStream(c *gin.Context, policy *backupDownloadPolicy) {
	serveDownloadBackup(c, policy, backupDownloadExperimentalStream)
}

func serveDownloadBackup(c *gin.Context, policy *backupDownloadPolicy, method backupDownloadMethod) {
	client := middleware.ExtractApiClient(c)
	manager := middleware.ExtractManager(c)
	if policy == nil {
		policy = newBackupDownloadPolicy(config.Backups{})
	}

	// Get the payload from the token.
	token := tokens.BackupPayload{}
	if err := tokens.ParseToken([]byte(c.Query("token")), &token); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	// Validate immutable token claims before consuming the one-time identifier.
	// A token accidentally sent to the other download route can therefore still
	// be retried at its correctly scoped URL.
	if _, ok := manager.Get(token.ServerUuid); !ok || !token.HasScope(method.requiredScope()) ||
		tokens.SignedUserTokenDenylisted(token.ServerUuid, token.UserUuid, token.IssuedAt) {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
			"error": "The requested resource was not found on this server.",
		})
		return
	}
	if method == backupDownloadExperimentalStream && c.GetHeader("Range") != "" {
		c.Header("Accept-Ranges", "none")
		c.AbortWithStatusJSON(http.StatusRequestedRangeNotSatisfiable, gin.H{
			"error": "Range requests are not supported for experimental backup streams. Request a full download instead.",
		})
		return
	}
	if !token.IsUniqueRequest() {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
			"error": "The requested resource was not found on this server.",
		})
		return
	}

	middleware.ClearDeadlines(c)

	// Validate that the BackupUuid field is actually a UUID and not some random characters or a
	// file path.
	if _, err := uuid.Parse(token.BackupUuid); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	// Take the per-server repository lease before consuming scarce node-wide
	// download capacity. A second request for the same server can then never sit
	// on a global slot while it waits for the first stream to finish.
	admissionCtx, cancelAdmission := context.WithTimeout(c.Request.Context(), policy.admissionTimeout)
	lease, err := manager.AcquireBackupLeaseContext(admissionCtx, token.ServerUuid)
	cancelAdmission()
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && c.Request.Context().Err() == nil {
			abortBackupRepositoryBusy(c, policy.admissionTimeout)
			return
		}
		middleware.CaptureAndAbort(c, err)
		return
	}
	defer lease.Release()
	if method == backupDownloadExperimentalStream {
		streamPermit, admitted := policy.streamGuard.TryAcquire()
		if !admitted {
			abortBackupDownloadAdmission(c, policy.admissionTimeout)
			return
		}
		defer streamPermit.Release()
	}

	downloadPermit, admitted := policy.guard.TryAcquire()
	if !admitted {
		abortBackupDownloadAdmission(c, policy.admissionTimeout)
		return
	}
	defer downloadPermit.Release()

	downloadCtx, cancelDownload := context.WithTimeout(c.Request.Context(), policy.downloadTimeout)
	defer cancelDownload()

	// Check backup disk type from JWT token to determine how to handle download
	switch token.BackupDisk {
	case "rustic_local", "rustic_s3":
		// Rustic backup - get configuration and locate backup
		rusticConfig, err := client.GetServerRusticConfig(downloadCtx, token.ServerUuid, token.RepositoryType)
		if err != nil {
			c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
				"error": "Failed to get rustic configuration for backup.",
			})
			return
		}

		var rusticBackup *backup.RusticBackup
		switch token.RepositoryType {
		case "local":
			if token.SnapshotId != "" {
				// Use snapshot ID for direct access
				rusticBackup, err = backup.LocateRusticBySnapshotIDContext(downloadCtx, client, token.ServerUuid, token.SnapshotId, "local", nil, rusticConfig.RepositoryPassword, rusticConfig.RepositoryPath)
			} else {
				// Fallback to failed backup handling for compatibility
				// todo: completely refactor this dumahh logic - ellie
				rusticBackup, err = backup.LocateRusticBySnapshotIDContext(downloadCtx, client, token.ServerUuid, "", "local", nil, rusticConfig.RepositoryPassword, rusticConfig.RepositoryPath)
			}
		case "s3":
			if rusticConfig.S3Credentials == nil {
				c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
					"error": "S3 credentials required for S3 rustic backup.",
				})
				return
			}
			if token.SnapshotId != "" {
				// Use snapshot ID for direct access
				rusticBackup, err = backup.LocateRusticBySnapshotIDContext(downloadCtx, client, token.ServerUuid, token.SnapshotId, "s3", rusticConfig.S3Credentials, rusticConfig.RepositoryPassword, rusticConfig.RepositoryPath)
			} else {
				// Fallback to failed backup handling for compatibility
				rusticBackup, err = backup.LocateRusticBySnapshotIDContext(downloadCtx, client, token.ServerUuid, "", "s3", rusticConfig.S3Credentials, rusticConfig.RepositoryPassword, rusticConfig.RepositoryPath)
			}
		default:
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": "Invalid repository type for rustic backup.",
			})
			return
		}

		if err != nil {
			c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
				"error": "The requested backup was not found on this server.",
			})
			return
		}

		// Ensure the backup's repository (and its temp dir holding S3 creds) is
		// cleaned up on every return path instead of waiting for the GC finalizer.
		defer rusticBackup.Close()

		// Check if rustic backup can be downloaded
		if !rusticBackup.CanDownload() {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": "The requested backup cannot be downloaded.",
			})
			return
		}
		if err := rusticBackup.ValidateSnapshotForRestore(token.ServerUuid, token.BackupUuid, token.SnapshotId); err != nil {
			c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
				"error": "The requested backup was not found on this server.",
			})
			return
		}

		if method == backupDownloadExperimentalStream {
			deliverExperimentalBackupDownload(c, downloadCtx, policy, rusticBackup, experimentalBackupDownloadMetadata{
				serverID:       token.ServerUuid,
				backupID:       token.BackupUuid,
				snapshotID:     token.SnapshotId,
				repositoryType: token.RepositoryType,
			})
			return
		}

		// Reconstruct the complete snapshot while the repository is protected,
		// then close the repository and release that lease before the browser can
		// spend hours consuming the archive. The prepared download owns only its
		// private staging tree and host-space reservation from this point onward.
		preparedDownload, err := prepareRusticBackupDownload(downloadCtx, rusticBackup, lease.Release)
		if err != nil {
			middleware.CaptureAndAbort(c, err)
			return
		}
		defer preparedDownload.Close()

		// Set response headers for rustic backup download
		filename := token.BackupUuid + ".tar.gz"
		c.Header("Content-Disposition", "attachment; filename="+strconv.Quote(filename))
		c.Header("Content-Type", "application/gzip")
		c.Header("Cache-Control", "private, no-store, max-age=0")
		c.Header("Pragma", "no-cache")
		c.Header("X-Accel-Buffering", "no")
		c.Header("X-Content-Type-Options", "nosniff")

		// Stream the rustic backup directly to the response. The rolling deadline
		// limits stalled sockets without buffering the archive or imposing a short
		// blanket timeout on healthy, continuously progressing large downloads.
		streamWriter := newBackupDownloadResponseWriter(c.Writer, c.Writer, policy.writeIdleTimeout)
		defer streamWriter.clearDeadline()
		if err := preparedDownload.WriteTarGz(downloadCtx, streamWriter); err != nil {
			// Once archive bytes have been written it is too late to replace the
			// response with JSON. Doing so would append an error object to the gzip
			// stream and make a transport failure look like a successful download.
			// Close the response and log the failure instead; gzip/tar validation on
			// the client will then reliably reject the truncated archive.
			if c.Writer.Written() {
				logger := middleware.ExtractLogger(c).WithError(err).WithFields(log.Fields{
					"server_id":   token.ServerUuid,
					"backup_id":   token.BackupUuid,
					"snapshot_id": token.SnapshotId,
				})
				if errors.Is(err, context.Canceled) || errors.Is(downloadCtx.Err(), context.Canceled) {
					logger.Debug("backup download stream canceled by client")
				} else {
					logger.Error("backup download stream failed after response started")
				}
				// Gin's Abort only stops its handler chain. The net/http sentinel is
				// required to terminate chunked HTTP/1 or reset HTTP/2 so a truncated
				// archive cannot be mistaken for a cleanly completed download.
				panic(http.ErrAbortHandler)
			}
			clearBackupDownloadHeaders(c)
			middleware.CaptureAndAbort(c, err)
			return
		}
		return

	default:
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
			"error": "The requested backup was not found on this server.",
		})
		return
	}
}

type experimentalBackupDownloadMetadata struct {
	serverID       string
	backupID       string
	snapshotID     string
	repositoryType string
}

// deliverExperimentalBackupDownload owns only response delivery and failure
// semantics. Repository lookup, snapshot ownership validation, leases, and
// admission guards have already succeeded before this helper is called.
func deliverExperimentalBackupDownload(
	c *gin.Context,
	downloadCtx context.Context,
	policy *backupDownloadPolicy,
	source experimentalBackupStreamer,
	metadata experimentalBackupDownloadMetadata,
) {
	filename := metadata.backupID + ".tar.gz"
	c.Header("Content-Disposition", "attachment; filename="+strconv.Quote(filename))
	c.Header("Content-Type", "application/gzip")
	c.Header("Cache-Control", "private, no-store, max-age=0")
	c.Header("Pragma", "no-cache")
	c.Header("X-Accel-Buffering", "no")
	c.Header("X-Content-Type-Options", "nosniff")
	c.Header("Accept-Ranges", "none")

	streamWriter := newBackupDownloadResponseWriter(c.Writer, c.Writer, policy.writeIdleTimeout)
	defer streamWriter.clearDeadline()
	startedAt := time.Now()
	observingWriter := newBackupDownloadObservingWriter(streamWriter, startedAt)
	err := streamExperimentalBackupDownload(downloadCtx, source, observingWriter)
	fields := log.Fields{
		"server_id":           metadata.serverID,
		"backup_id":           metadata.backupID,
		"snapshot_id":         metadata.snapshotID,
		"download_method":     "experimental_stream",
		"repository_type":     metadata.repositoryType,
		"elapsed":             time.Since(startedAt).String(),
		"bytes_written":       max(c.Writer.Size(), 0),
		"time_to_first_write": observingWriter.timeToFirstWrite().String(),
	}
	if err != nil {
		logger := middleware.ExtractLogger(c).WithError(err).WithFields(fields)
		if c.Writer.Written() {
			if errors.Is(downloadCtx.Err(), context.Canceled) {
				logger.Debug("experimental backup download stream canceled by client")
			} else {
				logger.Error("experimental backup download stream failed after response started")
			}
			panic(http.ErrAbortHandler)
		}
		logger.Error("experimental backup download stream failed before response started")
		clearBackupDownloadHeaders(c)
		middleware.CaptureAndAbort(c, err)
		return
	}
	middleware.ExtractLogger(c).WithFields(fields).Info("experimental backup download stream completed")
}

type rusticDownloadPreparer interface {
	PrepareDownload(context.Context) (*backup.PreparedRusticDownload, error)
	Close() error
}

// prepareRusticBackupDownload makes the repository-to-staging transition
// explicit and testable. A successful preparation no longer needs repository
// state, so close and release happen before this function returns to the HTTP
// archive writer. Release is deliberately idempotent at the BackupLease layer;
// the handler's defer remains the safety net for every failure path.
func prepareRusticBackupDownload(ctx context.Context, source rusticDownloadPreparer, releaseRepositoryLease func()) (*backup.PreparedRusticDownload, error) {
	prepared, err := source.PrepareDownload(ctx)
	if err != nil {
		return nil, err
	}
	closeErr := source.Close()
	if releaseRepositoryLease != nil {
		releaseRepositoryLease()
	}
	if closeErr != nil {
		_ = prepared.Close()
		return nil, closeErr
	}
	return prepared, nil
}

func abortBackupDownloadAdmission(c *gin.Context, retryAfter time.Duration) {
	abortBackupDownloadUnavailable(c, retryAfter, "Backup download capacity is currently busy. Please request a new download link and try again.")
}

func abortBackupRepositoryBusy(c *gin.Context, retryAfter time.Duration) {
	abortBackupDownloadUnavailable(c, retryAfter, "This backup repository is busy with another operation. Please wait for it to finish, then request a new download link.")
}

func abortBackupDownloadUnavailable(c *gin.Context, retryAfter time.Duration, message string) {
	seconds := int(retryAfter / time.Second)
	if seconds < 1 {
		seconds = 1
	}
	c.Header("Retry-After", strconv.Itoa(seconds))
	c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
		"error": message,
	})
}

func clearBackupDownloadHeaders(c *gin.Context) {
	for _, header := range []string{"Content-Disposition", "Content-Type", "Content-Length", "X-Accel-Buffering"} {
		c.Writer.Header().Del(header)
	}
}

// Handles downloading a specific file for a server.
func getDownloadFile(c *gin.Context) {
	manager := middleware.ExtractManager(c)
	token := tokens.FilePayload{}
	if err := tokens.ParseToken([]byte(c.Query("token")), &token); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	s, ok := manager.Get(token.ServerUuid)
	if !ok || !token.HasScope(tokens.FileDownload) ||
		tokens.SignedUserTokenDenylisted(token.ServerUuid, token.UserUuid, token.IssuedAt) || !token.IsUniqueRequest() {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
			"error": "The requested resource was not found on this server.",
		})
		return
	}
	middleware.ClearDeadlines(c)

	// Signed file downloads bypass the server files route group, so pin the
	// generation manually until the response stream has consumed the file.
	filesystemLease, err := s.AcquireFilesystemLeaseContext(c.Request.Context())
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	defer filesystemLease.Release()
	fsys := filesystemLease.Filesystem()
	if err := fsys.IsIgnored(token.FilePath); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	f, st, err := fsys.File(token.FilePath)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	defer f.Close()
	if st.IsDir() {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
			"error": "The requested resource was not found on this server.",
		})
		return
	}

	c.Header("Content-Length", strconv.Itoa(int(st.Size())))
	c.Header("Content-Disposition", "attachment; filename="+strconv.Quote(st.Name()))
	c.Header("Content-Type", "application/octet-stream")

	_, _ = bufio.NewReader(f).WriteTo(c.Writer)
}
