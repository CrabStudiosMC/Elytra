package router

import (
	"context"
	"net/http"
	"time"

	"github.com/apex/log"
	"github.com/gin-gonic/gin"

	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/server/backup"
)

// postServerBackup initiates a backup operation asynchronously and returns a job ID
func postServerBackup(c *gin.Context) {
	s := middleware.ExtractServer(c)
	manager := middleware.ExtractJobManager(c)

	var data struct {
		Adapter   backup.AdapterType `json:"adapter"`
		Uuid      string             `json:"uuid"`
		Ignore    string             `json:"ignore"`
		Name      string             `json:"name"`
		RequestID string             `json:"request_id"`
	}
	if err := c.BindJSON(&data); err != nil {
		return
	}

	// Validate adapter type
	switch data.Adapter {
	case backup.RusticLocalAdapter, backup.RusticS3Adapter:
		// Valid adapter types
	default:
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "Invalid backup adapter type: " + string(data.Adapter),
		})
		return
	}
	if !legacyMutationRequestIDAllowed(c, data.RequestID) {
		return
	}

	// Create job data for our new system
	jobData := map[string]interface{}{
		"server_id":    s.ID(),
		"backup_uuid":  data.Uuid,
		"adapter_type": string(data.Adapter),
		"ignore":       data.Ignore,
		"name":         data.Name,
	}

	// Submit job to manager
	jobID, err := manager.CreateJobWithRequestID("backup_create", jobData, data.RequestID)
	if err != nil {
		c.JSON(jobCreationErrorStatus(err), gin.H{
			"error": "Failed to submit backup job: " + err.Error(),
		})
		return
	}

	response := gin.H{
		"job_id":  jobID,
		"status":  "accepted",
		"message": "Backup job has been queued for processing",
	}
	if data.RequestID != "" {
		response["request_id"] = data.RequestID
	}
	c.JSON(http.StatusAccepted, response)
}

// postServerRestoreBackup initiates a backup restoration operation asynchronously and returns a job ID
func postServerRestoreBackup(c *gin.Context) {
	s := middleware.ExtractServer(c)
	manager := middleware.ExtractJobManager(c)
	backupUuid := c.Param("backup")

	var data struct {
		Adapter           backup.AdapterType `binding:"required,oneof=rustic_local rustic_s3" json:"adapter"`
		SnapshotId        string             `json:"snapshot_id"`
		TruncateDirectory bool               `json:"truncate_directory"`
		DownloadUrl       string             `json:"download_url"`
		RequestID         string             `json:"request_id"`
	}
	if err := c.BindJSON(&data); err != nil {
		return
	}
	if !legacyMutationRequestIDAllowed(c, data.RequestID) {
		return
	}

	// Create job data for our new system
	jobData := map[string]interface{}{
		"server_id":          s.ID(),
		"backup_uuid":        backupUuid,
		"snapshot_id":        data.SnapshotId,
		"adapter_type":       string(data.Adapter),
		"truncate_directory": data.TruncateDirectory,
		"download_url":       data.DownloadUrl,
	}

	// Submit job to manager
	jobID, err := manager.CreateJobWithRequestID("backup_restore", jobData, data.RequestID)
	if err != nil {
		c.JSON(jobCreationErrorStatus(err), gin.H{
			"error": "Failed to submit restore job: " + err.Error(),
		})
		return
	}

	response := gin.H{
		"job_id":  jobID,
		"status":  "accepted",
		"message": "Backup restoration job has been queued for processing",
	}
	if data.RequestID != "" {
		response["request_id"] = data.RequestID
	}
	c.JSON(http.StatusAccepted, response)
}

// deleteServerBackup initiates a backup deletion operation asynchronously and returns a job ID
func deleteServerBackup(c *gin.Context) {
	s := middleware.ExtractServer(c)
	manager := middleware.ExtractJobManager(c)
	backupUuid := c.Param("backup")

	var data struct {
		AdapterType string `json:"adapter_type" binding:"required"`
		SnapshotId  string `json:"snapshot_id,omitempty"`
		RequestID   string `json:"request_id"`
	}
	if err := c.BindJSON(&data); err != nil {
		return
	}

	// Validate adapter type
	switch backup.AdapterType(data.AdapterType) {
	case backup.RusticLocalAdapter, backup.RusticS3Adapter:
		// Valid adapter types
	default:
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "Invalid backup adapter type: " + data.AdapterType,
		})
		return
	}
	if !legacyMutationRequestIDAllowed(c, data.RequestID) {
		return
	}

	// Create job data for our new system
	jobData := map[string]interface{}{
		"server_id":    s.ID(),
		"backup_uuid":  backupUuid,
		"adapter_type": data.AdapterType,
	}

	// Add snapshot_id for rustic backups if provided
	if data.SnapshotId != "" {
		jobData["snapshot_id"] = data.SnapshotId
	}

	// DEBUG: Log what data we received
	log.WithFields(log.Fields{
		"backup_uuid":  backupUuid,
		"adapter_type": data.AdapterType,
		"snapshot_id":  data.SnapshotId,
		"job_data":     jobData,
	}).Info("DEBUG: Router received deletion request")

	// Submit job to manager
	jobID, err := manager.CreateJobWithRequestID("backup_delete", jobData, data.RequestID)
	if err != nil {
		c.JSON(jobCreationErrorStatus(err), gin.H{
			"error": "Failed to submit delete job: " + err.Error(),
		})
		return
	}

	response := gin.H{
		"job_id":  jobID,
		"status":  "accepted",
		"message": "Backup deletion job has been queued for processing",
	}
	if data.RequestID != "" {
		response["request_id"] = data.RequestID
	}
	c.JSON(http.StatusAccepted, response)
}

// postServerBackupIntegrityCheck runs a rustic integrity check against the
// server's backup repositories synchronously and reports the result. Mode is
// taken from query/body and defaults to "index" (the fast path).
func postServerBackupIntegrityCheck(c *gin.Context) {
	s := middleware.ExtractServer(c)
	mgr := middleware.ExtractManager(c)
	client := mgr.Client()
	l := log.WithField("server", s.ID()).WithField("op", "backup_integrity_check")

	var body struct {
		Mode string `json:"mode"`
	}
	_ = c.ShouldBindJSON(&body)

	subset := 0
	mode := body.Mode
	switch mode {
	case "", "index":
		mode = "index"
	case "subset-5":
		subset = 5
	case "full":
		subset = 100
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "unknown mode: " + mode})
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 30*time.Minute)
	defer cancel()
	lease, err := mgr.AcquireBackupLeaseContext(ctx, s.ID())
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	defer lease.Release()

	repos := openRusticRepositoriesForCheck(ctx, client, s.ID(), l)
	if len(repos) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "server has no rustic repositories configured"})
		return
	}
	defer func() {
		for _, r := range repos {
			_ = r.Close()
		}
	}()

	var worst *backup.CheckResult
	for _, r := range repos {
		result, err := r.Check(ctx, backup.CheckOptions{ReadDataSubsetPercent: subset})
		if err != nil {
			l.WithError(err).Error("failed to start integrity check")
			result = &backup.CheckResult{OK: false, Mode: mode, Error: "failed to start rustic check"}
		}
		if worst == nil || (worst.OK && !result.OK) {
			worst = result
		}
	}

	status := "ok"
	if !worst.OK {
		status = "error"
	}
	reportCtx, reportCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer reportCancel()
	_ = client.ReportBackupIntegrityStatus(reportCtx, s.ID(), remote.BackupIntegrityStatusRequest{
		Status:    status,
		Mode:      worst.Mode,
		CheckedAt: worst.CheckedAt.UTC().Format(time.RFC3339),
		Error:     worst.Error,
	})

	c.JSON(http.StatusOK, gin.H{
		"status":     status,
		"mode":       worst.Mode,
		"checked_at": worst.CheckedAt.UTC().Format(time.RFC3339),
		"error":      worst.Error,
	})
}

// openRusticRepositoriesForCheck mirrors the cron helper but lives in router
// to avoid a router→cron dependency. Returns whichever rustic backends the
// panel reports as configured for this server.
func openRusticRepositoriesForCheck(ctx context.Context, client remote.Client, serverUUID string, l *log.Entry) []backup.Repository {
	out := make([]backup.Repository, 0, 2)
	if cfg, err := client.GetServerRusticConfig(ctx, serverUUID, "local"); err == nil && cfg.RepositoryPath != "" {
		if repo, err := backup.NewLocalRepository(backup.Config{
			ServerUUID: serverUUID,
			Password:   cfg.RepositoryPassword,
			BackupType: "local",
			LocalPath:  cfg.RepositoryPath,
		}); err == nil {
			out = append(out, repo)
		} else {
			l.WithError(err).Debug("could not build local rustic repository for on-demand check")
		}
	}
	if cfg, err := client.GetServerRusticConfig(ctx, serverUUID, "s3"); err == nil && cfg.S3Credentials != nil && cfg.S3Credentials.Bucket != "" {
		if repo, err := backup.NewS3Repository(backup.Config{
			ServerUUID: serverUUID,
			Password:   cfg.RepositoryPassword,
			BackupType: "s3",
			LocalPath:  cfg.RepositoryPath,
			S3Config: &backup.S3Config{
				Bucket:          cfg.S3Credentials.Bucket,
				Region:          cfg.S3Credentials.Region,
				Endpoint:        cfg.S3Credentials.Endpoint,
				AccessKeyID:     cfg.S3Credentials.AccessKeyID,
				SecretAccessKey: cfg.S3Credentials.SecretAccessKey,
				SessionToken:    cfg.S3Credentials.SessionToken,
				ForcePathStyle:  cfg.S3Credentials.ForcePathStyle,
				DisableSSL:      cfg.S3Credentials.DisableSSL,
				CACertPath:      cfg.S3Credentials.CACertPath,
			},
		}); err == nil {
			out = append(out, repo)
		} else {
			l.WithError(err).Debug("could not build s3 rustic repository for on-demand check")
		}
	}
	return out
}
