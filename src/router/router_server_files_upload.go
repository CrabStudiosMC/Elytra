package router

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"emperror.dev/errors"
	"github.com/gin-gonic/gin"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/models"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server"
)

// Limit total request bytes as well as each file. Only one file is staged per
// request, and admission caps temporary disk use at four configured file limits.
const maxUploadAggregateSize int64 = 1 << 40 // 1 TiB

var uploadSlots = make(chan struct{}, 4)

var (
	errUploadTooLarge          = errors.New("router: uploaded file is larger than the upload limit")
	errUploadFilesystemChanged = errors.New("router: server filesystem changed during upload")
)

func postServerUploadFiles(c *gin.Context) {
	manager := middleware.ExtractManager(c)

	token := tokens.UploadPayload{}
	if err := tokens.ParseToken([]byte(c.Query("token")), &token); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	s, ok := manager.Get(token.ServerUuid)
	if !ok || !token.HasScope(tokens.FileUpload) ||
		tokens.SignedUserTokenDenylisted(token.ServerUuid, token.UserUuid, token.IssuedAt) || !token.IsUniqueRequest() {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
			"error": "The requested resource was not found on this server.",
		})
		return
	}

	middleware.ClearDeadlines(c)

	select {
	case uploadSlots <- struct{}{}:
		defer func() { <-uploadSlots }()
	case <-c.Request.Context().Done():
		middleware.CaptureAndAbort(c, c.Request.Context().Err())
		return
	}

	// MultipartReader never spools unchecked parts to the HTTP temporary directory.
	// The request limit also bounds non-file parts and multipart framing.
	controller := http.NewResponseController(c.Writer)
	body := &uploadRequestBody{ReadCloser: c.Request.Body, ctx: c.Request.Context(), controller: controller}
	c.Request.Body = http.MaxBytesReader(c.Writer, body, maxUploadAggregateSize)
	cancellationDone := make(chan struct{})
	stopCancellation := context.AfterFunc(c.Request.Context(), func() {
		defer close(cancellationDone)
		if err := controller.SetReadDeadline(time.Now()); err != nil {
			_ = body.Close()
		}
	})
	defer func() {
		if !stopCancellation() {
			<-cancellationDone
		}
	}()
	reader, err := c.Request.MultipartReader()
	if err != nil {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
			"error": "Failed to get multipart form data from request.",
		})
		return
	}

	directory := c.Query("directory")
	maxFileSize := config.Get().Api.UploadLimit
	// Saturate before converting MiB to bytes so a large configured limit
	// cannot overflow and disable the streaming bound.
	maxFileSizeBytes := min(max(maxFileSize, 0), maxUploadAggregateSize/(1024*1024)) * 1024 * 1024
	found := false
	var generation *uint64
	for parts := 0; ; parts++ {
		part, err := reader.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || parts >= 1000 {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": "Failed to get multipart form data from request.",
			})
			return
		}
		if part.FormName() != "files" || part.FileName() == "" {
			// Do not let NextPart silently drain an arbitrarily large ignored part.
			n, err := io.Copy(io.Discard, io.LimitReader(uploadContextReader{c.Request.Context(), part}, (1<<20)+1))
			if err != nil || n > 1<<20 {
				c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "Invalid multipart form field."})
				return
			}
			continue
		}
		found = true
		name := part.FileName()
		writtenGeneration, err := handleFileUpload(c.Request.Context(), filepath.Join(directory, name), s, part, maxFileSizeBytes, generation)
		if err != nil {
			if errors.Is(err, errUploadFilesystemChanged) {
				c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "The server filesystem changed during the upload. Please retry the upload."})
				return
			}
			if errors.Is(err, errUploadTooLarge) {
				c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
					"error": "File " + name + " is larger than the maximum file upload size of " + strconv.FormatInt(maxFileSize, 10) + " MB.",
				})
				return
			}
			middleware.CaptureAndAbort(c, err)
			return
		}
		generation = &writtenGeneration
		s.SaveActivity(s.NewRequestActivity(token.UserUuid, c.ClientIP()), server.ActivityFileUploaded, models.ActivityMeta{
			"file":      name,
			"directory": filepath.Clean(directory),
		})
	}
	if !found {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
			"error": "No files were found on the request body.",
		})
		return
	}
	// A restore may finish while the client sends the final multipart boundary.
	// Do not acknowledge an upload whose files are now on a retired generation.
	lease, err := s.AcquireFilesystemLeaseContext(c.Request.Context())
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	defer lease.Release()
	if lease.Generation() != *generation {
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "The server filesystem changed during the upload. Please retry the upload."})
	}
}

// Reset the idle deadline for every body read, so a progressing upload can run
// for longer than the unauthenticated timeout without occupying a slot forever.
type uploadRequestBody struct {
	io.ReadCloser
	ctx        context.Context
	controller *http.ResponseController
}

func (r *uploadRequestBody) Read(p []byte) (int, error) {
	_ = r.controller.SetReadDeadline(time.Now().Add(30 * time.Second))
	defer func() {
		// A restore or disk write may take longer than the network idle limit.
		// Keep the deadline armed only while actually waiting for client data.
		if r.ctx.Err() == nil {
			_ = r.controller.SetReadDeadline(time.Time{})
		}
	}()
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.ReadCloser.Read(p)
}

type uploadContextReader struct {
	ctx context.Context
	io.Reader
}

func (r uploadContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

// Stage only a bounded file before joining the filesystem gate. A slow client
// must never pin the live filesystem and prevent restore or deletion.
func handleFileUpload(ctx context.Context, p string, s *server.Server, r io.Reader, limit int64, generation *uint64) (uint64, error) {
	file, err := os.CreateTemp("", "elytra-upload-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(file.Name())
	defer file.Close()

	n, err := io.Copy(file, io.LimitReader(uploadContextReader{ctx, r}, limit+1))
	if err != nil {
		return 0, err
	}
	if n > limit {
		return 0, errUploadTooLarge
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}

	lease, err := s.AcquireFilesystemLeaseContext(ctx)
	if err != nil {
		return 0, err
	}
	defer lease.Release()
	if generation != nil && lease.Generation() != *generation {
		return 0, errUploadFilesystemChanged
	}
	fsys := lease.Filesystem()
	if err := fsys.IsIgnored(p); err != nil {
		return 0, err
	}
	return lease.Generation(), fsys.Write(p, uploadContextReader{ctx, file}, n, 0o644)
}
