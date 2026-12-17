package router

import (
	"errors"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/server/backup"
)

func validBackupAdapter(c *gin.Context, adapter backup.AdapterType) bool {
	switch adapter {
	case backup.RusticLocalAdapter, backup.RusticS3Adapter:
		return true
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid backup adapter type: " + string(adapter)})
		return false
	}
}

func respondBackupQueued(c *gin.Context, jobID, requestID, message string) {
	response := gin.H{
		"job_id":  jobID,
		"status":  "accepted",
		"message": message,
	}
	if requestID != "" {
		response["request_id"] = requestID
	}
	c.JSON(http.StatusAccepted, response)
}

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

	if !validBackupAdapter(c, data.Adapter) || !legacyMutationRequestIDAllowed(c, data.RequestID) {
		return
	}

	jobData := map[string]interface{}{
		"server_id":    s.ID(),
		"backup_uuid":  data.Uuid,
		"adapter_type": string(data.Adapter),
		"ignore":       data.Ignore,
		"name":         data.Name,
	}

	jobID, err := manager.CreateJobWithRequestID("backup_create", jobData, data.RequestID)
	if err != nil {
		c.JSON(jobCreationErrorStatus(err), gin.H{
			"error": "Failed to submit backup job: " + err.Error(),
		})
		return
	}

	respondBackupQueued(c, jobID, data.RequestID, "Backup job has been queued for processing")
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

	jobData := map[string]interface{}{
		"server_id":          s.ID(),
		"backup_uuid":        backupUuid,
		"snapshot_id":        data.SnapshotId,
		"adapter_type":       string(data.Adapter),
		"truncate_directory": data.TruncateDirectory,
		"download_url":       data.DownloadUrl,
	}

	jobID, err := manager.CreateJobWithRequestID("backup_restore", jobData, data.RequestID)
	if err != nil {
		c.JSON(jobCreationErrorStatus(err), gin.H{
			"error": "Failed to submit restore job: " + err.Error(),
		})
		return
	}

	respondBackupQueued(c, jobID, data.RequestID, "Backup restoration job has been queued for processing")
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

	if !validBackupAdapter(c, backup.AdapterType(data.AdapterType)) || !legacyMutationRequestIDAllowed(c, data.RequestID) {
		return
	}

	jobData := map[string]interface{}{
		"server_id":    s.ID(),
		"backup_uuid":  backupUuid,
		"adapter_type": data.AdapterType,
	}

	// Add snapshot_id for rustic backups if provided
	if data.SnapshotId != "" {
		jobData["snapshot_id"] = data.SnapshotId
	}

	jobID, err := manager.CreateJobWithRequestID("backup_delete", jobData, data.RequestID)
	if err != nil {
		c.JSON(jobCreationErrorStatus(err), gin.H{
			"error": "Failed to submit delete job: " + err.Error(),
		})
		return
	}

	respondBackupQueued(c, jobID, data.RequestID, "Backup deletion job has been queued for processing")
}

// postServerBackupIntegrityCheck queues a durable rustic integrity check. The
// potentially hours-long check must not be tied to the lifetime of this HTTP
// request or an upstream reverse-proxy timeout.
func postServerBackupIntegrityCheck(c *gin.Context) {
	s := middleware.ExtractServer(c)
	manager := middleware.ExtractJobManager(c)

	var body struct {
		Mode      string `json:"mode"`
		RequestID string `json:"request_id"`
	}
	if err := c.ShouldBindJSON(&body); err != nil && !errors.Is(err, io.EOF) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid backup integrity request"})
		return
	}

	mode := body.Mode
	switch mode {
	case "", "index":
		mode = "index"
	case "subset-5", "full":
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "unknown mode: " + mode})
		return
	}

	jobID, err := manager.CreateJobWithRequestID("backup_integrity", map[string]interface{}{
		"server_id": s.ID(),
		"mode":      mode,
	}, body.RequestID)
	if err != nil {
		c.JSON(jobCreationErrorStatus(err), gin.H{"error": "Failed to submit backup integrity job: " + err.Error()})
		return
	}

	respondBackupQueued(c, jobID, body.RequestID, "Backup integrity check has been queued for processing")
}
