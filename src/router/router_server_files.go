package router

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/gin-gonic/gin"
	"golang.org/x/sync/errgroup"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/models"
	"github.com/pyrohost/elytra/src/router/downloader"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

// getServerFileContents returns the contents of a file on the server.
func getServerFileContents(c *gin.Context) {
	s := middleware.ExtractServer(c)
	p := strings.TrimLeft(c.Query("file"), "/")
	f, st, err := s.Filesystem().File(p)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	defer f.Close()
	// Don't allow a named pipe to be opened.
	//
	// @see https://github.com/pterodactyl/panel/issues/4059
	if st.Mode()&os.ModeNamedPipe != 0 {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
			"error": "Cannot open files of this type.",
		})
		return
	}

	c.Header("X-Mime-Type", st.Mimetype)
	c.Header("Content-Length", strconv.Itoa(int(st.Size())))
	// If a download parameter is included in the URL go ahead and attach the necessary headers
	// so that the file can be downloaded.
	if c.Query("download") != "" {
		c.Header("Content-Disposition", "attachment; filename="+strconv.Quote(st.Name()))
		c.Header("Content-Type", "application/octet-stream")
	}
	defer c.Writer.Flush()
	// If you don't do a limited reader here you will trigger a panic on write when
	// a different server process writes content to the file after you've already
	// determined the file size. This could lead to some weird content output but
	// it would technically be accurate based on the content at the time of the request.
	//
	// "http: wrote more than the declared Content-Length"
	//
	// @see https://github.com/pterodactyl/panel/issues/3131
	r := io.LimitReader(f, st.Size())
	if _, err = bufio.NewReader(r).WriteTo(c.Writer); err != nil {
		// Pretty sure this will unleash chaos on the response, but its a risk we can
		// take since a panic will at least be recovered and this should be incredibly
		// rare?
		middleware.CaptureAndAbort(c, err)
		return
	}
}

// Returns the contents of a directory for a server.
func getServerListDirectory(c *gin.Context) {
	s := ExtractServer(c)
	dir := c.Query("directory")

	offset, _ := strconv.Atoi(c.DefaultQuery("offset", "0"))
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "0"))

	if limit > 0 {
		stats, total, err := s.Filesystem().ListDirectoryPaged(c.Request.Context(), dir, offset, limit)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				c.Abort()
				return
			}
			middleware.CaptureAndAbort(c, err)
			return
		}

		c.Header("X-Total-Count", strconv.Itoa(total))
		c.JSON(http.StatusOK, stats)
		return
	}

	stats, err := s.Filesystem().ListDirectory(dir)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	c.Header("X-Total-Count", strconv.Itoa(len(stats)))
	c.JSON(http.StatusOK, stats)
}

type renameFile struct {
	To   string `json:"to"`
	From string `json:"from"`
}

// Renames (or moves) files for a server.
func putServerRenameFiles(c *gin.Context) {
	s := ExtractServer(c)

	var data struct {
		Root  string       `json:"root"`
		Files []renameFile `json:"files"`
	}
	// BindJSON sends 400 if the request fails, all we need to do is return
	if err := c.BindJSON(&data); err != nil {
		return
	}

	if len(data.Files) == 0 {
		c.AbortWithStatusJSON(http.StatusUnprocessableEntity, gin.H{
			"error": "No files to move or rename were provided.",
		})
		return
	}

	g, ctx := errgroup.WithContext(c.Request.Context())
	// Loop over the array of files passed in and perform the move or rename action against each.
	for _, p := range data.Files {
		pf := path.Join(data.Root, p.From)
		pt := path.Join(data.Root, p.To)

		g.Go(func() error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
				fs := s.Filesystem()
				// Ignore renames on a file that is on the denylist (both as the rename from or
				// the rename to value).
				if err := fs.IsIgnored(pf, pt); err != nil {
					return err
				}
				if err := fs.Rename(pf, pt); err != nil {
					// Return nil if the error is an is not exists.
					if errors.Is(err, os.ErrNotExist) {
						s.Log().WithField("error", err).
							WithField("from_path", pf).
							WithField("to_path", pt).
							Warn("failed to rename: source or target does not exist")
						return nil
					}
					return err
				}
				return nil
			}
		})
	}

	if err := g.Wait(); err != nil {
		if errors.Is(err, os.ErrExist) {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": "Cannot move or rename file, destination already exists.",
			})
			return
		}

		middleware.CaptureAndAbort(c, err)
		return
	}

	c.Status(http.StatusNoContent)
}

// Copies a server file.
func postServerCopyFile(c *gin.Context) {
	s := ExtractServer(c)

	var data struct {
		Location string `json:"location"`
	}
	// BindJSON sends 400 if the request fails, all we need to do is return
	if err := c.BindJSON(&data); err != nil {
		return
	}

	if err := s.Filesystem().IsIgnored(data.Location); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	if err := s.Filesystem().Copy(data.Location); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	c.Status(http.StatusNoContent)
}

// Deletes files from a server.
func postServerDeleteFiles(c *gin.Context) {
	s := ExtractServer(c)

	var data struct {
		Root  string   `json:"root"`
		Files []string `json:"files"`
	}

	if err := c.BindJSON(&data); err != nil {
		return
	}

	if len(data.Files) == 0 {
		c.AbortWithStatusJSON(http.StatusUnprocessableEntity, gin.H{
			"error": "No files were specified for deletion.",
		})
		return
	}

	g, ctx := errgroup.WithContext(context.Background())

	// Loop over the array of files passed in and delete them. If any of the file deletions
	// fail just abort the process entirely.
	for _, p := range data.Files {
		pi := path.Join(data.Root, p)

		g.Go(func() error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
				return s.Filesystem().Delete(pi)
			}
		})
	}

	if err := g.Wait(); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	c.Status(http.StatusNoContent)
}

// Writes the contents of the request to a file on a server.
func postServerWriteFile(c *gin.Context) {
	s := ExtractServer(c)
	mode := c.Param("mode")
	if mode == "" {
		mode = "upsert"
	}
	if mode != "create" && mode != "update" && mode != "upsert" {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "Unsupported file write operation."})
		return
	}

	f := c.Query("file")
	f = "/" + strings.TrimLeft(f, "/")

	if err := s.Filesystem().IsIgnored(f); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	// A content length of -1 means the actual length is unknown.
	if c.Request.ContentLength == -1 {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
			"error": "Missing Content-Length",
		})
		return
	}

	if err := s.Filesystem().WriteWithMode(f, c.Request.Body, c.Request.ContentLength, 0o644, mode); err != nil {
		if errors.Is(err, os.ErrExist) {
			c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "A file with this name already exists. Choose another name or open it for editing."})
			return
		}
		if errors.Is(err, os.ErrNotExist) {
			c.AbortWithStatusJSON(http.StatusNotFound, gin.H{"error": "This file no longer exists. Create a new file to save these contents."})
			return
		}
		if filesystem.IsErrorCode(err, filesystem.ErrCodeIsDirectory) {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": "Cannot write file, name conflicts with an existing directory by the same name.",
			})
			return
		}

		middleware.CaptureAndAbort(c, err)
		return
	}

	c.Status(http.StatusNoContent)
}

// Returns all of the currently in-progress file downloads and their current download
// progress. The progress is also pushed out via a websocket event allowing you to just
// call this once to get current downloads, and then listen to targeted websocket events
// with the current progress for everything.
func getServerPullingFiles(c *gin.Context) {
	s := ExtractServer(c)
	c.JSON(http.StatusOK, gin.H{
		"downloads": downloader.ByServer(s.ID()),
	})
}

// Writes the contents of the remote URL to a file on a server.
func postServerPullRemoteFile(c *gin.Context) {
	s := ExtractServer(c)
	var data struct {
		// Deprecated
		Directory  string `binding:"required_without=RootPath,omitempty" json:"directory"`
		RootPath   string `binding:"required_without=Directory,omitempty" json:"root"`
		URL        string `binding:"required" json:"url"`
		FileName   string `json:"file_name"`
		UseHeader  bool   `json:"use_header"`
		Foreground bool   `json:"foreground"`
	}
	if err := c.BindJSON(&data); err != nil {
		return
	}

	// Handle the deprecated Directory field in the struct until it is removed.
	if data.Directory != "" && data.RootPath == "" {
		data.RootPath = data.Directory
	}

	u, err := url.Parse(data.URL)
	if err != nil {
		if e, ok := err.(*url.Error); ok {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": "An error occurred while parsing that URL: " + e.Err.Error(),
			})
			return
		}
		middleware.CaptureAndAbort(c, err)
		return
	}

	preflightFilesystemLease, err := s.AcquireFilesystemLeaseContext(c.Request.Context())
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	spaceErr := preflightFilesystemLease.Filesystem().HasSpaceErr(true)
	preflightFilesystemLease.Release()
	if spaceErr != nil {
		middleware.CaptureAndAbort(c, spaceErr)
		return
	}
	// Do not allow more than three simultaneous remote file downloads at one time.
	if len(downloader.ByServer(s.ID())) >= 3 {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
			"error": "This server has reached its limit of 3 simultaneous remote file downloads at once. Please wait for one to complete before trying again.",
		})
		return
	}

	dl := downloader.New(s, downloader.DownloadRequest{
		Directory: data.RootPath,
		URL:       u,
		FileName:  data.FileName,
		UseHeader: data.UseHeader,
	})

	download := func() error {
		s.Log().WithField("download_id", dl.Identifier).WithField("url", u.String()).Info("starting pull of remote file to disk")
		if err := dl.Execute(); err != nil {
			s.Log().WithField("download_id", dl.Identifier).WithField("error", err).Error("failed to pull remote file")
			return err
		} else {
			s.Log().WithField("download_id", dl.Identifier).Info("completed pull of remote file")
		}
		return nil
	}
	if !data.Foreground {
		go func() {
			_ = download()
		}()
		c.JSON(http.StatusAccepted, gin.H{
			"identifier": dl.Identifier,
		})
		return
	}

	if err := download(); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	resultFilesystemLease, err := s.AcquireFilesystemLeaseContext(c.Request.Context())
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	st, err := resultFilesystemLease.Filesystem().Stat(dl.Path())
	resultFilesystemLease.Release()
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	c.JSON(http.StatusOK, &st)
}

// Stops a remote file download if it exists and belongs to this server.
func deleteServerPullRemoteFile(c *gin.Context) {
	s := ExtractServer(c)
	if dl := downloader.ByID(c.Param("download")); dl != nil && dl.BelongsTo(s) {
		dl.Cancel()
	}
	c.Status(http.StatusNoContent)
}

// Create a directory on a server.
func postServerCreateDirectory(c *gin.Context) {
	s := ExtractServer(c)

	var data struct {
		Name string `json:"name"`
		Path string `json:"path"`
	}
	// BindJSON sends 400 if the request fails, all we need to do is return
	if err := c.BindJSON(&data); err != nil {
		return
	}

	if err := s.Filesystem().CreateDirectory(data.Name, data.Path); err != nil {
		if err.Error() == "not a directory" {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": "Part of the path being created is not a directory (ENOTDIR).",
			})
			return
		}

		middleware.CaptureAndAbort(c, err)
		return
	}

	c.Status(http.StatusNoContent)
}

func postServerCompressFiles(c *gin.Context) {
	s := ExtractServer(c)

	var data struct {
		RootPath string   `json:"root"`
		Files    []string `json:"files"`
	}

	if err := c.BindJSON(&data); err != nil {
		return
	}

	if len(data.Files) == 0 {
		c.AbortWithStatusJSON(http.StatusUnprocessableEntity, gin.H{
			"error": "No files were passed through to be compressed.",
		})
		return
	}

	if !s.Filesystem().HasSpaceAvailable(true) {
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{
			"error": "This server does not have enough available disk space to generate a compressed archive.",
		})
		return
	}

	f, err := s.Filesystem().CompressFiles(data.RootPath, data.Files)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	c.JSON(http.StatusOK, &filesystem.Stat{
		FileInfo: f,
		Mimetype: "application/tar+gzip",
	})
}

// postServerDecompressFiles receives the HTTP request and starts the process
// of unpacking an archive that exists on the server into the provided RootPath
// for the server.
func postServerDecompressFiles(c *gin.Context) {
	var data struct {
		RootPath string `json:"root"`
		File     string `json:"file"`
	}
	if err := c.BindJSON(&data); err != nil {
		return
	}

	s := middleware.ExtractServer(c)
	lg := middleware.ExtractLogger(c).WithFields(log.Fields{"root_path": data.RootPath, "file": data.File})
	lg.Debug("checking if space is available for file decompression")
	err := s.Filesystem().SpaceAvailableForDecompression(context.Background(), data.RootPath, data.File)
	if err != nil {
		if filesystem.IsErrorCode(err, filesystem.ErrCodeUnknownArchive) {
			lg.WithField("error", err).Warn("failed to decompress file: unknown archive format")
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{"error": "The archive provided is in a format Elytra does not understand."})
			return
		}
		middleware.CaptureAndAbort(c, err)
		return
	}

	lg.Info("starting file decompression")
	if err := s.Filesystem().DecompressFile(context.Background(), data.RootPath, data.File); err != nil {
		// If the file is busy for some reason just return a nicer error to the user since there is not
		// much we specifically can do. They'll need to stop the running server process in order to overwrite
		// a file like this.
		if strings.Contains(err.Error(), "text file busy") {
			lg.WithField("error", errors.WithStackIf(err)).Warn("failed to decompress file: text file busy")
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": "One or more files this archive is attempting to overwrite are currently in use by another process. Please try again.",
			})
			return
		}
		middleware.CaptureAndAbort(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

type chmodFile struct {
	File string `json:"file"`
	Mode string `json:"mode"`
}

var errInvalidFileMode = errors.New("invalid file mode")

func postServerChmodFile(c *gin.Context) {
	s := ExtractServer(c)

	var data struct {
		Root  string      `json:"root"`
		Files []chmodFile `json:"files"`
	}

	if err := c.BindJSON(&data); err != nil {
		log.Debug(err.Error())
		return
	}

	if len(data.Files) == 0 {
		c.AbortWithStatusJSON(http.StatusUnprocessableEntity, gin.H{
			"error": "No files to chmod were provided.",
		})
		return
	}

	g, ctx := errgroup.WithContext(context.Background())

	// Loop over the array of files passed in and perform the move or rename action against each.
	for _, p := range data.Files {
		g.Go(func() error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
				mode, err := strconv.ParseUint(p.Mode, 8, 32)
				if err != nil {
					return errInvalidFileMode
				}

				if err := s.Filesystem().Chmod(path.Join(data.Root, p.File), os.FileMode(mode)); err != nil {
					// Return nil if the error is an is not exists.
					// NOTE: os.IsNotExist() does not work if the error is wrapped.
					if errors.Is(err, os.ErrNotExist) {
						return nil
					}

					return err
				}

				return nil
			}
		})
	}

	if err := g.Wait(); err != nil {
		if errors.Is(err, errInvalidFileMode) {
			c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
				"error": "Invalid file mode.",
			})
			return
		}

		middleware.CaptureAndAbort(c, err)
		return
	}

	c.Status(http.StatusNoContent)
}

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
	if !ok || !token.IsUniqueRequest() || !token.HasScope(tokens.FileUpload) {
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

// postServerHashFiles computes content hashes for a set of server files so the
// panel can identify plugin/mod jars (e.g. for Modrinth lookups). Each path is
// resolved safely within the server root. A single bad file (missing, not a
// regular file, or read error) is reported in "failed" and does not abort the
// rest of the request.
func postServerHashFiles(c *gin.Context) {
	s := ExtractServer(c)

	var data struct {
		Files     []string `json:"files"`
		Algorithm string   `json:"algorithm"`
	}
	// BindJSON sends 400 if the request fails, all we need to do is return.
	if err := c.BindJSON(&data); err != nil {
		return
	}

	// Only sha1 is supported in v1. Default to it when unspecified.
	algorithm := strings.ToLower(strings.TrimSpace(data.Algorithm))
	if algorithm == "" {
		algorithm = "sha1"
	}
	if algorithm != "sha1" {
		c.AbortWithStatusJSON(http.StatusUnprocessableEntity, gin.H{
			"error": "Unsupported hash algorithm; only \"sha1\" is supported.",
		})
		return
	}

	// Guard against abuse from excessively large requests.
	if len(data.Files) > 1000 {
		c.AbortWithStatusJSON(http.StatusUnprocessableEntity, gin.H{
			"error": "Too many files requested; a maximum of 1000 files may be hashed per request.",
		})
		return
	}

	hashes := make(map[string]string)
	failed := make([]string, 0)

	for _, original := range data.Files {
		digest, err := func() (string, error) {
			// File resolves the path safely within the server root and stats it.
			f, st, err := s.Filesystem().File(original)
			if err != nil {
				return "", err
			}
			defer f.Close()

			if !st.Mode().IsRegular() {
				return "", errors.New("not a regular file")
			}

			h := sha1.New()
			if _, err := io.Copy(h, f); err != nil {
				return "", err
			}
			return hex.EncodeToString(h.Sum(nil)), nil
		}()
		if err != nil {
			failed = append(failed, original)
			continue
		}
		hashes[original] = digest
	}

	c.JSON(http.StatusOK, gin.H{
		"hashes": hashes,
		"failed": failed,
	})
}
