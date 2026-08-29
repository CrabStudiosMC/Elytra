package router

import (
	"errors"
	"fmt"
	"net/http"
	"runtime/debug"

	"github.com/apex/log"
	"github.com/gin-gonic/gin"
)

// transportAwareRecovery preserves normal Gin-style 500 recovery while
// allowing http.ErrAbortHandler to reach net/http. Net/http treats that sentinel
// specially: it closes HTTP/1 responses without a terminating chunk and resets
// HTTP/2 streams, so a partial archive cannot look like a cleanly completed 200.
func transportAwareRecovery() gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			recovered := recover()
			if recovered == nil {
				return
			}

			if err, ok := recovered.(error); ok && errors.Is(err, http.ErrAbortHandler) {
				panic(http.ErrAbortHandler)
			}

			entry := log.WithFields(log.Fields{
				"method": c.Request.Method,
				"path":   c.Request.URL.Path,
				"panic":  fmt.Sprint(recovered),
				"stack":  string(debug.Stack()),
			})
			if requestID, ok := c.Get("request_id"); ok {
				entry = entry.WithField("request_id", requestID)
			}
			entry.Error("panic recovered while handling HTTP request")

			if c.Writer.Written() {
				panic(http.ErrAbortHandler)
			}
			c.AbortWithStatus(http.StatusInternalServerError)
		}()

		c.Next()
	}
}
