package router

import (
	"crypto/tls"
	"net/http"
	"regexp"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/gin-gonic/gin"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/jobs"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/middleware"
	wserver "github.com/pyrohost/elytra/src/server"
)

// tokenRegex matches a token query-string parameter so its value can be masked
// out of request logs.
var tokenRegex = regexp.MustCompile(`([?|&]token=)([^&]+)($|&)`)

const (
	// maxMultipartMemory bounds how much of a multipart/form-data request gin
	// buffers in memory before spilling the remaining parts to temporary files
	// on disk. This is purely a RAM-protection knob: it does NOT cap the total
	// size of an upload (parts larger than this simply stream to disk), so
	// large file uploads continue to work unchanged.
	maxMultipartMemory = 8 << 20 // 8 MiB

	// maxControlBodySize caps the request body size accepted by control-plane
	// (JSON) endpoints such as power, commands, system updates, job and backup
	// management, and the various small-JSON file operations (rename, copy,
	// delete, chmod, hash, etc.). These payloads are tiny lists of paths and
	// flags, so a modest cap mitigates memory-exhaustion DoS without affecting
	// legitimate use. It is deliberately NOT applied to any data-plane route
	// that streams file contents (file write, upload,
	// downloads, transfer ingest).
	maxControlBodySize = 1 << 20 // 1 MiB
)

// limitControlBodySize returns a middleware that wraps the request body in an
// http.MaxBytesReader, rejecting control-plane requests whose body exceeds
// maxControlBodySize. Reads past the limit fail, which the downstream JSON
// binding surfaces as a normal request error. This MUST only be attached to
// JSON/control endpoints, never to routes that legitimately stream large file
// data.
func limitControlBodySize() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxControlBodySize)
		c.Next()
	}
}

// Timeouts for the HTTP server.
var (
	// ReadHeaderTimeout is the time a client has to send the request headers.
	ReadHeaderTimeout = 10 * time.Second
	// IdleTimeout is the time an idle keep-alive connection is kept open.
	IdleTimeout = 2 * time.Minute
	// unauthenticatedTimeout is the time a client has to send the rest of its
	// request, and to read the response, if it has not authenticated.
	unauthenticatedTimeout = 30 * time.Second
)

// NewServer returns an HTTP server for the handler with the timeouts used by
// Elytra.
func NewServer(addr string, handler http.Handler, tlsConfig *tls.Config) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           limitUnauthenticated(handler, unauthenticatedTimeout),
		TLSConfig:         tlsConfig,
		ReadHeaderTimeout: ReadHeaderTimeout,
		IdleTimeout:       IdleTimeout,
		// Pass "OPTIONS *" requests to the handler like any other request.
		DisableGeneralOptionsHandler: true,
	}
}

// limitUnauthenticated sets a deadline for reading the request and writing the
// response before any other code handles the request. middleware.ClearDeadlines
// removes the deadline once a request is authenticated.
func limitUnauthenticated(next http.Handler, timeout time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		deadline := time.Now().Add(timeout)
		_ = rc.SetReadDeadline(deadline)
		_ = rc.SetWriteDeadline(deadline)
		next.ServeHTTP(w, r)
	})
}

// Configure configures the routing infrastructure for this daemon instance.
func Configure(m *wserver.Manager, client remote.Client, jobManager *jobs.Manager) *gin.Engine {
	gin.SetMode("release")
	if config.Get().Api.AllowLegacyRequestIDlessMutations {
		log.Warn("legacy request-ID-less job mutations are enabled by node-local configuration; use only during a controlled Panel rolling upgrade")
	}

	router := gin.New()
	// Bound multipart in-memory buffering so large uploads spill to disk
	// instead of being held entirely in RAM. This does not limit total upload
	// size; see maxMultipartMemory.
	router.MaxMultipartMemory = maxMultipartMemory
	router.Use(transportAwareRecovery())
	if err := router.SetTrustedProxies(config.Get().Api.TrustedProxies); err != nil {
		panic(errors.WithStack(err))
	}
	router.Use(middleware.AttachRequestID(), middleware.CaptureErrors(), middleware.SetAccessControlHeaders())
	router.Use(middleware.AttachServerManager(m), middleware.AttachApiClient(client), middleware.AttachJobManager(jobManager))

	// @todo log this into a different file so you can setup IP blocking for abusive requests and such.
	// This should still dump requests in debug mode since it does help with understanding the request
	// lifecycle and quickly seeing what was called leading to the logs. However, it isn't feasible to mix
	// this output in production and still get meaningful logs from it since they'll likely just be a huge
	// spamfest.
	router.Use(gin.LoggerWithFormatter(func(params gin.LogFormatterParams) string {
		log.WithFields(log.Fields{
			"client_ip":  params.ClientIP,
			"status":     params.StatusCode,
			"latency":    params.Latency,
			"request_id": params.Keys["request_id"],
		}).Debugf("%s %s", params.MethodColor()+params.Method+params.ResetColor(), tokenRegex.ReplaceAllString(params.Path, "$1***$3"))

		return ""
	}))

	// These routes use signed URLs to validate access to the resource being requested.
	downloadPolicy := newBackupDownloadPolicy(config.Get().System.Backups)
	router.GET("/download/backup", func(c *gin.Context) {
		getDownloadBackup(c, downloadPolicy)
	})
	router.GET("/download/backup/stream", func(c *gin.Context) {
		getDownloadBackupStream(c, downloadPolicy)
	})
	router.GET("/download/file", getDownloadFile)
	router.POST("/upload/file", postServerUploadFiles)

	// This route is special it sits above all the other requests because we are
	// using a JWT to authorize access to it, therefore it needs to be publicly
	// accessible.
	router.GET("/api/servers/:server/ws", middleware.ServerExists(), getServerWebsocket(maxWebsocketConnections, websocketAuthenticationTimeout))

	// This request is called by another daemon when a server is going to be transferred out.
	// This request does not need the AuthorizationMiddleware as the panel should never call it
	// and requests are authenticated through a JWT the panel issues to the other daemon.
	router.POST("/api/transfers", postTransfers)

	// All the routes beyond this mount will use an authorization middleware
	// and will not be accessible without the correct Authorization header provided.
	protected := router.Use(middleware.RequireAuthorization())
	protected.POST("/api/update", limitControlBodySize(), postUpdateConfiguration)
	protected.GET("/api/system", getSystemInformation)
	protected.GET("/api/servers", getAllServers)
	protected.POST("/api/servers", limitControlBodySize(), postCreateServer)
	protected.DELETE("/api/transfers/:server", deleteTransfer)
	protected.POST("/api/deauthorize-user", limitControlBodySize(), postDeauthorizeUser)

	// Version 2 is intentionally mounted at a path an older daemon cannot
	// accidentally match. It is the durable, request-id-required submission
	// contract used by new Panel releases. Legacy mutation routes below also
	// require request IDs by default; the node-local compatibility flag is a
	// temporary escape hatch for a controlled old-Panel/new-daemon rollout.
	v2Server := router.Group("/api/v2/servers/:server")
	v2Server.Use(middleware.RequireAuthorization(), middleware.ServerExists())
	v2Server.POST("/jobs", limitControlBodySize(), postCreateJobV2)

	// These are server specific routes, and require that the request be authorized, and
	// that the server exist on the Daemon.
	server := router.Group("/api/servers/:server")
	server.Use(middleware.RequireAuthorization(), middleware.ServerExists())
	{
		server.GET("", getServer)
		server.DELETE("", deleteServer)

		server.GET("/logs", getServerLogs)
		server.POST("/power", limitControlBodySize(), postServerPower)
		server.POST("/commands", limitControlBodySize(), postServerCommands)
		server.POST("/install", limitControlBodySize(), postServerInstall)
		server.POST("/reinstall", limitControlBodySize(), postServerReinstall)
		server.POST("/sync", limitControlBodySize(), postServerSync)
		server.POST("/ws/deny", limitControlBodySize(), postServerDenyWSTokens)

		// This archive request causes the archive to start being created
		// this should only be triggered by the panel.
		server.POST("/transfer", limitControlBodySize(), postServerTransfer)
		server.DELETE("/transfer", deleteServerTransfer)

		files := server.Group("/files")
		fileOperations := files.Group("")
		fileOperations.Use(middleware.FilesystemLease())
		{
			fileOperations.GET("/contents", getServerFileContents)
			fileOperations.GET("/list-directory", getServerListDirectory)
			fileOperations.GET("/search", getServerSearchFiles)
			fileOperations.PUT("/rename", limitControlBodySize(), putServerRenameFiles)
			fileOperations.POST("/copy", limitControlBodySize(), postServerCopyFile)
			// NOTE: /write streams arbitrary file contents and is intentionally
			// NOT body-size limited here (bounded instead by disk quota).
			fileOperations.POST("/write", postServerWriteFile)
			fileOperations.POST("/write/:mode", postServerWriteFile)
			fileOperations.POST("/create-directory", limitControlBodySize(), postServerCreateDirectory)
			fileOperations.POST("/delete", limitControlBodySize(), postServerDeleteFiles)
			fileOperations.POST("/compress", limitControlBodySize(), postServerCompressFiles)
			// Decompression accepts a JSON description; the archive stays on disk.
			fileOperations.POST("/decompress", limitControlBodySize(), postServerDecompressFiles)
			fileOperations.POST("/chmod", limitControlBodySize(), postServerChmodFile)
			fileOperations.POST("/hash", limitControlBodySize(), postServerHashFiles)

			// Pull requests contain bounded JSON, while the transfer runs asynchronously.
			// These routes deliberately sit outside
			// the request lease: the Downloader owns a lease for the asynchronous
			// streamed write, avoiding a nested RWMutex acquisition in foreground
			// mode while restore is waiting for the request to drain.
			files.GET("/pull", middleware.RemoteDownloadEnabled(), getServerPullingFiles)
			files.POST("/pull", middleware.RemoteDownloadEnabled(), limitControlBodySize(), postServerPullRemoteFile)
			files.DELETE("/pull/:download", middleware.RemoteDownloadEnabled(), deleteServerPullRemoteFile)
		}

		backup := server.Group("/backup")
		{
			backup.POST("", limitControlBodySize(), postServerBackup)
			backup.POST("/:backup/restore", limitControlBodySize(), postServerRestoreBackup)
			backup.DELETE("/:backup", limitControlBodySize(), deleteServerBackup)
			backup.POST("/integrity-check", limitControlBodySize(), postServerBackupIntegrityCheck)
		}

		// Job management endpoints
		jobs := server.Group("/jobs")
		{
			jobs.POST("", limitControlBodySize(), postCreateJob)
			jobs.GET("/:job_id", getJobStatus)
			jobs.PUT("/:job_id", limitControlBodySize(), putUpdateJob)
			jobs.DELETE("/:job_id", deleteJob)
		}
	}

	return router
}
