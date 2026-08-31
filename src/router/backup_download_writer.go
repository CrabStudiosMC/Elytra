package router

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// backupDownloadResponseWriter applies a rolling write deadline to the actual
// network response. It does not impose a minimum total transfer rate: every
// successful write refreshes the deadline, so large continuously progressing
// downloads may run for hours while a client that stops reading is released.
type backupDownloadResponseWriter struct {
	target           io.Writer
	setWriteDeadline func(time.Time) error
	idleTimeout      time.Duration
}

// backupDownloadObservingWriter records the first successful response write
// without buffering or changing backpressure. It is used only for safe timing
// telemetry; archive data and signed URL details are never logged.
type backupDownloadObservingWriter struct {
	target io.Writer
	start  time.Time
	mu     sync.Mutex
	first  time.Time
}

func newBackupDownloadObservingWriter(target io.Writer, start time.Time) *backupDownloadObservingWriter {
	return &backupDownloadObservingWriter{target: target, start: start}
}

func (w *backupDownloadObservingWriter) Write(p []byte) (int, error) {
	written, err := w.target.Write(p)
	if written > 0 {
		w.mu.Lock()
		if w.first.IsZero() {
			w.first = time.Now()
		}
		w.mu.Unlock()
	}
	return written, err
}

func (w *backupDownloadObservingWriter) timeToFirstWrite() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.first.IsZero() {
		return 0
	}
	return w.first.Sub(w.start)
}

func newBackupDownloadResponseWriter(target io.Writer, response http.ResponseWriter, idleTimeout time.Duration) *backupDownloadResponseWriter {
	controller := http.NewResponseController(response)
	return &backupDownloadResponseWriter{
		target:           target,
		setWriteDeadline: controller.SetWriteDeadline,
		idleTimeout:      idleTimeout,
	}
}

func (w *backupDownloadResponseWriter) Write(p []byte) (int, error) {
	if w.idleTimeout > 0 {
		if err := w.setWriteDeadline(time.Now().Add(w.idleTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return 0, fmt.Errorf("failed to set backup download write deadline: %w", err)
		}
	}
	return w.target.Write(p)
}

func (w *backupDownloadResponseWriter) clearDeadline() {
	if w == nil || w.setWriteDeadline == nil {
		return
	}
	_ = w.setWriteDeadline(time.Time{})
}
