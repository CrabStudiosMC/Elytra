package router

import (
	"errors"
	"io"
	"net/http"

	"github.com/apex/log"
	"github.com/gin-gonic/gin"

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
	case "subset-5":
	case "full":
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

	response := gin.H{
		"job_id":  jobID,
		"status":  "accepted",
		"message": "Backup integrity check has been queued for processing",
	}
	if body.RequestID != "" {
		response["request_id"] = body.RequestID
	}
	c.JSON(http.StatusAccepted, response)
}
