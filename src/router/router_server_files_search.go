package router

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

func getServerSearchFiles(c *gin.Context) {
	caseSensitive := c.DefaultQuery("case_sensitive", "0")
	if caseSensitive != "0" && caseSensitive != "1" {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "case_sensitive must be 0 or 1."})
		return
	}
	result, err := middleware.ExtractFilesystem(c).Search(c.Request.Context(), filesystem.SearchOptions{
		Directory:     c.DefaultQuery("directory", "/"),
		Query:         c.Query("query"),
		Mode:          c.DefaultQuery("mode", "name"),
		CaseSensitive: caseSensitive == "1",
	})
	if errors.Is(err, filesystem.ErrSearchBusy) {
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "A file search is already running for this server. Try again when it finishes."})
		return
	}
	if errors.Is(err, filesystem.ErrInvalidSearch) {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "Use a readable directory and a single-line query of 1–256 characters with mode name or content."})
		return
	}
	if err != nil {
		if c.Request.Context().Err() != nil {
			c.Abort()
			return
		}
		middleware.CaptureAndAbort(c, err)
		return
	}
	c.JSON(http.StatusOK, result)
}
