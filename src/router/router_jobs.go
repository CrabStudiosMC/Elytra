package router

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/jobs"
	"github.com/pyrohost/elytra/src/router/middleware"
)

// jobBelongsToServer reports whether the given job instance belongs to the
// server identified in the request path. Jobs that do not expose a server ID
// are treated as not belonging to any server-scoped route.
func jobBelongsToServer(c *gin.Context, instance *jobs.Instance) bool {
	scoped, ok := instance.Job.(jobs.WebSocketJob)
	if !ok {
		return false
	}
	return scoped.GetServerID() == c.Param("server")
}

func getJobStatus(c *gin.Context) {
	manager := middleware.ExtractJobManager(c)
	jobID := c.Param("job_id")

	instance, exists := manager.GetJob(jobID)
	if !exists || !jobBelongsToServer(c, instance) {
		c.JSON(http.StatusNotFound, gin.H{
			"error": "Job not found",
		})
		return
	}

	response := gin.H{
		"job_id":     instance.Job.GetID(),
		"type":       instance.Job.GetType(),
		"status":     instance.Status,
		"progress":   instance.Progress,
		"message":    instance.Message,
		"error":      instance.Error,
		"result":     instance.Result,
		"created_at": instance.CreatedAt,
		"updated_at": instance.UpdatedAt,
		"sequence":   instance.CallbackSequence,
	}
	if instance.RequestID != "" {
		response["request_id"] = instance.RequestID
	}
	c.JSON(http.StatusOK, response)
}

type createJobRequest struct {
	JobType   string                 `json:"job_type" binding:"required"`
	JobData   map[string]interface{} `json:"job_data" binding:"required"`
	RequestID string                 `json:"request_id"`
}

func postCreateJob(c *gin.Context) {
	postCreateJobWithPolicy(c, false)
}

// postCreateJobV2 is the durable Panel submission contract. Unlike the legacy
// route, request_id is mandatory so an ambiguous HTTP retry cannot create a
// second mutation. Replays return the original binding with the same 202 body.
func postCreateJobV2(c *gin.Context) {
	postCreateJobWithPolicy(c, true)
}

func postCreateJobWithPolicy(c *gin.Context, requireRequestID bool) {
	manager := middleware.ExtractJobManager(c)

	var request createJobRequest

	if err := c.BindJSON(&request); err != nil {
		return
	}
	if requireRequestID && request.RequestID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "request_id is required"})
		return
	}
	if !requireRequestID && !legacyMutationRequestIDAllowed(c, request.RequestID) {
		return
	}

	// Force the job's server to come from the URL rather than trusting the
	// request body, so a job can only ever be created for the server in the path.
	if request.JobData == nil {
		request.JobData = map[string]interface{}{}
	}
	request.JobData["server_id"] = c.Param("server")

	jobID, err := manager.CreateJobWithRequestID(request.JobType, request.JobData, request.RequestID)
	if err != nil {
		c.JSON(jobCreationErrorStatus(err), gin.H{"error": err.Error()})
		return
	}

	response := gin.H{
		"job_id": jobID,
		"status": "pending",
	}
	if instance, exists := manager.GetJob(jobID); exists {
		response["status"] = instance.Status
	}
	if request.RequestID != "" {
		response["request_id"] = request.RequestID
	}
	c.JSON(http.StatusAccepted, response)
}

// legacyMutationRequestIDAllowed fails closed for legacy mutation routes. The
// opt-in exists solely to bridge a controlled rolling upgrade from a Panel that
// cannot supply request IDs; v2 never consults it and always requires an ID.
func legacyMutationRequestIDAllowed(c *gin.Context, requestID string) bool {
	if requestID != "" || config.Get().Api.AllowLegacyRequestIDlessMutations {
		return true
	}
	c.JSON(http.StatusBadRequest, gin.H{
		"error": "request_id is required for mutating legacy job submissions",
	})
	return false
}

func jobCreationErrorStatus(err error) int {
	switch {
	case errors.Is(err, jobs.ErrRequestIDConflict), errors.Is(err, jobs.ErrServerSealed):
		return http.StatusConflict
	case errors.Is(err, jobs.ErrInvalidRequestID), errors.Is(err, jobs.ErrUnknownJobType):
		return http.StatusBadRequest
	case errors.Is(err, jobs.ErrInvalidJob):
		return http.StatusUnprocessableEntity
	case errors.Is(err, jobs.ErrQueueFull), errors.Is(err, jobs.ErrManagerStopped):
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

func putUpdateJob(c *gin.Context) {
	manager := middleware.ExtractJobManager(c)
	jobID := c.Param("job_id")

	var request struct {
		Status   string      `json:"status"`
		Progress int         `json:"progress"`
		Message  string      `json:"message"`
		Result   interface{} `json:"result"`
	}

	if err := c.BindJSON(&request); err != nil {
		return
	}

	instance, exists := manager.GetJob(jobID)
	if !exists || !jobBelongsToServer(c, instance) {
		c.JSON(http.StatusNotFound, gin.H{
			"error": "Job not found",
		})
		return
	}

	if err := manager.UpdateJob(jobID, jobs.Status(request.Status), request.Progress, request.Message, request.Result); err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"success": true})
}

func deleteJob(c *gin.Context) {
	manager := middleware.ExtractJobManager(c)
	jobID := c.Param("job_id")

	instance, exists := manager.GetJob(jobID)
	if !exists || !jobBelongsToServer(c, instance) {
		c.JSON(http.StatusNotFound, gin.H{
			"error": "Job not found",
		})
		return
	}

	if err := manager.CancelJob(jobID); err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"success": true})
}
