package router

import (
	"bufio"
	"context"
	"errors"
	"io/fs"
	"mime"
	"net/http"
	"path"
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

func getDownloadBackup(c *gin.Context, policy *backupDownloadPolicy) {
	serveDownloadBackup(c, policy, tokens.BackupDownload)
}

func getBackupFiles(c *gin.Context, policy *backupDownloadPolicy) {
	serveDownloadBackup(c, policy, tokens.BackupFiles)
}

func serveDownloadBackup(c *gin.Context, policy *backupDownloadPolicy, scope tokens.JwtScope) {
	client := middleware.ExtractApiClient(c)
	manager := middleware.ExtractManager(c)
	if policy == nil {
		policy = newBackupDownloadPolicy(config.Backups{})
	}

	// Get the payload from the token.
	token := tokens.BackupPayload{}
	signed := c.Query("token")
	if c.Request.Method == http.MethodPost {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 2<<20)
		signed = c.PostForm("token")
	}
	if err := tokens.ParseToken([]byte(signed), &token); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	// Validate immutable token claims before consuming the one-time identifier.
	// A token accidentally sent to the other download route can therefore still
	// be retried at its correctly scoped URL.
	if _, ok := manager.Get(token.ServerUuid); !ok || !token.HasScope(scope) ||
		tokens.SignedUserTokenDenylisted(token.ServerUuid, token.UserUuid, token.IssuedAt) {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
			"error": "The requested resource was not found on this server.",
		})
		return
	}
	if scope == tokens.BackupFiles && c.GetHeader("Range") != "" {
		c.Header("Accept-Ranges", "none")
		c.AbortWithStatusJSON(http.StatusRequestedRangeNotSatisfiable, gin.H{
			"error": "Range requests are not supported for selected backup files.",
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

		var selection []string
		if scope == tokens.BackupFiles {
			selection = token.SnapshotPaths
			if token.Browse {
				if len(selection) != 1 {
					c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "Select one folder to browse."})
					return
				}
				entries, err := rusticBackup.ListDirectory(downloadCtx, selection[0])
				if err != nil {
					c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "Could not read this backup folder."})
					return
				}
				// A slow browser must not hold the repository lease while it reads a listing.
				if err := rusticBackup.Close(); err != nil {
					middleware.CaptureAndAbort(c, err)
					return
				}
				lease.Release()
				rc := http.NewResponseController(c.Writer)
				_ = rc.SetWriteDeadline(time.Now().Add(policy.writeIdleTimeout))
				defer rc.SetWriteDeadline(time.Time{})
				c.Header("Cache-Control", "private, no-store")
				c.JSON(http.StatusOK, entries)
				return
			}
			if len(selection) == 0 || len(selection) > 100 || selection[0] == "" {
				c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "Select a file or folder."})
				return
			}
		}

		// Reconstruct only the requested content while the repository is protected,
		// then close the repository and release that lease before the browser can
		// spend hours consuming the archive. The prepared download owns only its
		// private staging tree and host-space reservation from this point onward.
		preparedDownload, err := prepareRusticBackupDownload(downloadCtx, rusticBackup, selection, lease.Release)
		if len(selection) > 0 && (errors.Is(err, fs.ErrInvalid) || errors.Is(err, fs.ErrNotExist)) {
			c.AbortWithStatusJSON(http.StatusNotFound, gin.H{"error": "File or folder not found in this backup."})
			return
		}
		if err != nil {
			middleware.CaptureAndAbort(c, err)
			return
		}
		defer preparedDownload.Close()

		// Set response headers for rustic backup download
		filename := token.BackupUuid + ".tar.gz"
		contentType := "application/gzip"
		if len(selection) > 1 {
			filename = token.BackupUuid + "-selection.tar.gz"
		} else if len(selection) == 1 {
			filename = path.Base(selection[0]) + ".tar.gz"
			if preparedDownload.IsFile() {
				filename = path.Base(selection[0])
				contentType = "application/octet-stream"
			}
		}
		c.Header("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": filename}))
		c.Header("Content-Type", contentType)
		c.Header("Cache-Control", "private, no-store, max-age=0")
		c.Header("Pragma", "no-cache")
		c.Header("X-Accel-Buffering", "no")
		c.Header("X-Content-Type-Options", "nosniff")

		// Stream the rustic backup directly to the response. The rolling deadline
		// limits stalled sockets without buffering the archive or imposing a short
		// blanket timeout on healthy, continuously progressing large downloads.
		streamWriter := newBackupDownloadResponseWriter(c.Writer, c.Writer, policy.writeIdleTimeout)
		defer streamWriter.clearDeadline()
		if err := preparedDownload.WriteDownload(downloadCtx, streamWriter); err != nil {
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

type rusticDownloadPreparer interface {
	PrepareDownload(context.Context, []string) (*backup.PreparedRusticDownload, error)
	Close() error
}

// prepareRusticBackupDownload makes the repository-to-staging transition
// explicit and testable. A successful preparation no longer needs repository
// state, so close and release happen before this function returns to the HTTP
// archive writer. Release is deliberately idempotent at the BackupLease layer;
// the handler's defer remains the safety net for every failure path.
func prepareRusticBackupDownload(ctx context.Context, source rusticDownloadPreparer, selection []string, releaseRepositoryLease func()) (*backup.PreparedRusticDownload, error) {
	prepared, err := source.PrepareDownload(ctx, selection)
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
