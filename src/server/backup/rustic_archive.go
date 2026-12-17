package backup

import (
	"archive/tar"
	"context"
	stderrors "errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"emperror.dev/errors"
	"github.com/klauspost/pgzip"

	"github.com/pyrohost/elytra/src/config"
)

const archiveCopyBufferSize = 128 * 1024

// backupCompressionOutputGate isolates pgzip from downstream writer failures
// during backup downloads. pgzip must still be closed to drain its workers.
// Switching this gate to discard prevents Close from
// publishing buffered bytes or a clean gzip footer after a known failure.
type backupCompressionOutputGate struct {
	mu        sync.Mutex
	ctx       context.Context
	cancel    context.CancelFunc
	target    io.Writer
	discard   bool
	outputErr error
}

func (g *backupCompressionOutputGate) Write(p []byte) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.discard {
		return len(p), nil
	}
	if g.ctx != nil {
		if err := g.ctx.Err(); err != nil {
			g.failLocked(err)
			return len(p), nil
		}
	}
	written, err := g.target.Write(p)
	if written < 0 || written > len(p) {
		written = 0
		err = io.ErrShortWrite
	}
	if written != len(p) && err == nil {
		err = io.ErrShortWrite
	}
	if err != nil {
		g.failLocked(err)
	}
	// pgzip v1.2.6 can leave its result-listener goroutine blocked when its
	// destination returns an error. Record the real transport failure, cancel
	// Rustic, and report successful consumption to pgzip so Close can drain all
	// workers into this gate's discard mode and close its results channel.
	return len(p), nil
}

func (g *backupCompressionOutputGate) Discard() {
	g.mu.Lock()
	g.discard = true
	g.mu.Unlock()
}

func (g *backupCompressionOutputGate) Error() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.outputErr
}

func (g *backupCompressionOutputGate) failLocked(err error) {
	if g.outputErr == nil {
		g.outputErr = err
	}
	g.discard = true
	if g.cancel != nil {
		g.cancel()
	}
}

func backupDownloadCompressionLevel(configured string) int {
	switch configured {
	case "none":
		return pgzip.NoCompression
	case "best_compression":
		return pgzip.BestCompression
	default:
		return pgzip.BestSpeed
	}
}

func backupDownloadCompressionConcurrency(maxProcs int) int {
	if maxProcs < 1 {
		return 1
	}
	// Keep browser downloads from monopolising large production nodes while
	// still allowing gzip to use enough cores to avoid becoming the bottleneck.
	return min(maxProcs, 8)
}

// createTarGzArchive writes sourceDir as a gzip-compressed tar archive without
// materialising a second archive file. sourceDir itself is omitted so archive
// entries are rooted at the restored server filesystem.
func createTarGzArchive(ctx context.Context, sourceDir string, writer io.Writer) error {
	if ctx == nil {
		return errors.New("archive context is required")
	}
	if writer == nil {
		return errors.New("archive writer is required")
	}
	root, err := filepath.Abs(sourceDir)
	if err != nil {
		return errors.Wrap(err, "failed to resolve backup restore directory")
	}
	rootInfo, err := os.Lstat(root)
	if err != nil {
		return errors.Wrap(err, "failed to inspect backup restore directory")
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return errors.New("backup restore source must be a real directory")
	}

	archiveCtx, cancelArchive := context.WithCancel(ctx)
	defer cancelArchive()
	outputGate := &backupCompressionOutputGate{ctx: archiveCtx, cancel: cancelArchive, target: writer}
	gzipWriter, err := pgzip.NewWriterLevel(outputGate, backupDownloadCompressionLevel(config.Get().System.Backups.CompressionLevel))
	if err != nil {
		return errors.Wrap(err, "failed to initialize backup archive compression")
	}
	if err := gzipWriter.SetConcurrency(1<<20, backupDownloadCompressionConcurrency(runtime.GOMAXPROCS(0))); err != nil {
		outputGate.Discard()
		closeErr := gzipWriter.Close()
		return stderrors.Join(
			errors.Wrap(err, "failed to configure backup archive compression"),
			errors.Wrap(closeErr, "failed to close backup archive compression"),
			outputGate.Error(),
		)
	}
	tarWriter := tar.NewWriter(gzipWriter)
	walkErr := writeTarEntries(archiveCtx, root, tarWriter)
	gateErr := outputGate.Error()
	if gateErr != nil && ctx.Err() == nil && errors.Is(walkErr, context.Canceled) {
		// The child archive context was canceled by the compression output gate,
		// not by the request. Preserve the original writer/deadline error as the
		// failure classification returned to the HTTP layer.
		walkErr = nil
	}
	if walkErr != nil {
		outputGate.Discard()
	}
	tarCloseErr := tarWriter.Close()
	if tarCloseErr != nil {
		outputGate.Discard()
	}
	gzipCloseErr := gzipWriter.Close()
	return stderrors.Join(
		walkErr,
		errors.Wrap(tarCloseErr, "failed to finalize backup tar archive"),
		errors.Wrap(gzipCloseErr, "failed to finalize compressed backup archive"),
		outputGate.Error(),
		ctx.Err(),
	)
}

func writeTarEntries(ctx context.Context, root string, tarWriter *tar.Writer) error {
	copyBuffer := make([]byte, archiveCopyBufferSize)
	return filepath.Walk(root, func(path string, info fs.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		relativePath, err := filepath.Rel(root, path)
		if err != nil {
			return errors.Wrap(err, "failed to resolve backup archive path")
		}
		if relativePath == "." {
			return nil
		}
		if relativePath == ".." || filepath.IsAbs(relativePath) || strings.HasPrefix(relativePath, ".."+string(filepath.Separator)) {
			return errors.New("backup archive path escapes restore directory")
		}

		var linkTarget string
		if info.Mode()&os.ModeSymlink != 0 {
			linkTarget, err = os.Readlink(path)
			if err != nil {
				return errors.Wrap(err, "failed to read backup archive symlink")
			}
		} else if !info.IsDir() && !info.Mode().IsRegular() {
			return errors.Errorf("unsupported file type in backup archive: %s", filepath.ToSlash(relativePath))
		}

		header, err := tar.FileInfoHeader(info, linkTarget)
		if err != nil {
			return errors.Wrap(err, "failed to create backup archive header")
		}
		header.Name = filepath.ToSlash(relativePath)
		if info.IsDir() {
			header.Name += "/"
		}
		if err := tarWriter.WriteHeader(header); err != nil {
			return errors.Wrap(err, "failed to write backup archive header")
		}
		if !info.Mode().IsRegular() {
			return nil
		}

		file, err := os.Open(path)
		if err != nil {
			return errors.Wrap(err, "failed to open restored backup file")
		}
		copyErr := copyArchiveFile(ctx, tarWriter, file, copyBuffer)
		closeErr := file.Close()
		if copyErr != nil {
			return errors.Wrap(copyErr, "failed to write restored backup file")
		}
		if closeErr != nil {
			return errors.Wrap(closeErr, "failed to close restored backup file")
		}
		return nil
	})
}

func copyArchiveFile(ctx context.Context, writer io.Writer, reader io.Reader, buffer []byte) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		read, readErr := reader.Read(buffer)
		if read > 0 {
			written, writeErr := writer.Write(buffer[:read])
			if writeErr != nil {
				return writeErr
			}
			if written != read {
				return io.ErrShortWrite
			}
		}
		if readErr == io.EOF {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}
