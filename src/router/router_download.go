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
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server"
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

	token := authoriseBackupDownload(c, manager, scope)
	if token == nil {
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

	source := locateBackupDownload(downloadCtx, c, client, token)
	if source == nil {
		return
	}
	defer source.Close()
	if !source.CanDownload() {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "The requested backup cannot be downloaded."})
		return
	}
	if err := source.ValidateSnapshotForRestore(token.ServerUuid, token.BackupUuid, token.SnapshotId); err != nil {
		abortBackupNotFound(c)
		return
	}

	var selection []string
	if scope == tokens.BackupFiles {
		selection = token.SnapshotPaths
		if token.Browse {
			browseBackupFolder(downloadCtx, c, source, selection, lease, policy.writeIdleTimeout)
			return
		}
		if len(selection) == 0 || len(selection) > 100 || selection[0] == "" {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "Select a file or folder."})
			return
		}
	}

	// Stage the selection and release the repository before writing to a slow client.
	prepared, err := prepareRusticBackupDownload(downloadCtx, source, selection, lease.Release)
	if len(selection) > 0 && (errors.Is(err, fs.ErrInvalid) || errors.Is(err, fs.ErrNotExist)) {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{"error": "File or folder not found in this backup."})
		return
	}
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	defer prepared.Close()

	setBackupDownloadHeaders(c, token.BackupUuid, selection, prepared.IsFile())
	writeBackupDownload(downloadCtx, c, prepared, token, policy.writeIdleTimeout)
}

func authoriseBackupDownload(c *gin.Context, manager *server.Manager, scope tokens.JwtScope) *tokens.BackupPayload {
	token := tokens.BackupPayload{}
	signed := c.Query("token")
	if c.Request.Method == http.MethodPost {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 2<<20)
		signed = c.PostForm("token")
	}
	if err := tokens.ParseToken([]byte(signed), &token); err != nil {
		middleware.CaptureAndAbort(c, err)
		return nil
	}

	// Validate immutable token claims before consuming the one-time identifier.
	// A token accidentally sent to the other download route can therefore still
	// be retried at its correctly scoped URL.
	if _, ok := manager.Get(token.ServerUuid); !ok || !token.HasScope(scope) ||
		tokens.SignedUserTokenDenylisted(token.ServerUuid, token.UserUuid, token.IssuedAt) {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
			"error": "The requested resource was not found on this server.",
		})
		return nil
	}
	if scope == tokens.BackupFiles && c.GetHeader("Range") != "" {
		c.Header("Accept-Ranges", "none")
		c.AbortWithStatusJSON(http.StatusRequestedRangeNotSatisfiable, gin.H{
			"error": "Range requests are not supported for selected backup files.",
		})
		return nil
	}
	if !token.IsUniqueRequest() {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
			"error": "The requested resource was not found on this server.",
		})
		return nil
	}

	middleware.ClearDeadlines(c)

	if _, err := uuid.Parse(token.BackupUuid); err != nil {
		middleware.CaptureAndAbort(c, err)
		return nil
	}
	return &token
}

func locateBackupDownload(ctx context.Context, c *gin.Context, client remote.Client, token *tokens.BackupPayload) *backup.RusticBackup {
	if token.BackupDisk != "rustic_local" && token.BackupDisk != "rustic_s3" {
		abortBackupNotFound(c)
		return nil
	}
	cfg, err := client.GetServerRusticConfig(ctx, token.ServerUuid, token.RepositoryType)
	if err != nil {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{"error": "Failed to get rustic configuration for backup."})
		return nil
	}

	switch token.RepositoryType {
	case "local":
		cfg.S3Credentials = nil
	case "s3":
		if cfg.S3Credentials == nil {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "S3 credentials required for S3 rustic backup."})
			return nil
		}
	default:
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "Invalid repository type for rustic backup."})
		return nil
	}

	source, err := backup.LocateRusticBySnapshotIDContext(ctx, client, token.ServerUuid, token.SnapshotId,
		token.RepositoryType, cfg.S3Credentials, cfg.RepositoryPassword, cfg.RepositoryPath)
	if err != nil {
		abortBackupNotFound(c)
		return nil
	}
	return source
}

func abortBackupNotFound(c *gin.Context) {
	c.AbortWithStatusJSON(http.StatusNotFound, gin.H{"error": "The requested backup was not found on this server."})
}

func browseBackupFolder(ctx context.Context, c *gin.Context, source *backup.RusticBackup, selection []string, lease *server.BackupLease, idleTimeout time.Duration) {
	if len(selection) != 1 {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "Select one folder to browse."})
		return
	}
	entries, err := source.ListDirectory(ctx, selection[0])
	if err != nil {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "Could not read this backup folder."})
		return
	}
	// A slow browser must not hold the repository lease while it reads a listing.
	if err := source.Close(); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	lease.Release()
	rc := http.NewResponseController(c.Writer)
	_ = rc.SetWriteDeadline(time.Now().Add(idleTimeout))
	defer rc.SetWriteDeadline(time.Time{})
	c.Header("Cache-Control", "private, no-store")
	c.JSON(http.StatusOK, entries)
}

func setBackupDownloadHeaders(c *gin.Context, backupID string, selection []string, isFile bool) {
	filename := backupID + ".tar.gz"
	contentType := "application/gzip"
	if len(selection) > 1 {
		filename = backupID + "-selection.tar.gz"
	} else if len(selection) == 1 {
		filename = path.Base(selection[0]) + ".tar.gz"
		if isFile {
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
}

func writeBackupDownload(ctx context.Context, c *gin.Context, prepared *backup.PreparedRusticDownload, token *tokens.BackupPayload, idleTimeout time.Duration) {
	// The rolling deadline limits stalled sockets while allowing large downloads.
	writer := newBackupDownloadResponseWriter(c.Writer, c.Writer, idleTimeout)
	defer writer.clearDeadline()
	err := prepared.WriteDownload(ctx, writer)
	if err == nil {
		return
	}
	if !c.Writer.Written() {
		clearBackupDownloadHeaders(c)
		middleware.CaptureAndAbort(c, err)
		return
	}

	logger := middleware.ExtractLogger(c).WithError(err).WithFields(log.Fields{
		"server_id":   token.ServerUuid,
		"backup_id":   token.BackupUuid,
		"snapshot_id": token.SnapshotId,
	})
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		logger.Debug("backup download stream canceled by client")
	} else {
		logger.Error("backup download stream failed after response started")
	}
	// Gin's Abort only stops its handler chain. Terminate the response so a
	// truncated download cannot look complete or have JSON appended to it.
	panic(http.ErrAbortHandler)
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
