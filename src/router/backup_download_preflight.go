package router

import (
	"context"
	"errors"
	"io"
)

const experimentalBackupDownloadPreflightBytes = 64 << 10

var (
	errExperimentalBackupStreamClosed = errors.New("experimental backup stream preflight is closed")
	errExperimentalBackupStreamFormat = errors.New("experimental backup stream did not produce a valid gzip signature")
)

type experimentalBackupStreamer interface {
	StreamDownloadTarGz(context.Context, io.Writer) error
}

func streamExperimentalBackupDownload(ctx context.Context, source experimentalBackupStreamer, target io.Writer) error {
	if source == nil {
		return errors.New("experimental backup stream source is required")
	}
	preflight := newBackupDownloadPreflightWriter(target, experimentalBackupDownloadPreflightBytes)
	if err := source.StreamDownloadTarGz(ctx, preflight); err != nil {
		preflight.Discard()
		return err
	}
	if err := ctx.Err(); err != nil {
		preflight.Discard()
		return err
	}
	return preflight.Commit()
}

// backupDownloadPreflightWriter holds a small prefix of an experimental
// direct stream before committing the HTTP response. If Rustic fails while
// producing that prefix, the caller can discard it and return a normal JSON
// error. Once the prefix grows beyond the limit it is flushed and subsequent
// writes pass through immediately, preserving true streaming for large files.
type backupDownloadPreflightWriter struct {
	target    io.Writer
	limit     int
	buffer    []byte
	committed bool
	closed    bool
}

func newBackupDownloadPreflightWriter(target io.Writer, limit int) *backupDownloadPreflightWriter {
	if limit < 1 {
		limit = experimentalBackupDownloadPreflightBytes
	}
	return &backupDownloadPreflightWriter{
		target: target,
		limit:  limit,
		buffer: make([]byte, 0, min(limit, 4096)),
	}
}

func (w *backupDownloadPreflightWriter) Write(p []byte) (int, error) {
	if w == nil || w.target == nil {
		return 0, errors.New("experimental backup stream target is required")
	}
	if w.closed {
		return 0, errExperimentalBackupStreamClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	if w.committed {
		return w.target.Write(p)
	}
	if !validGzipPrefix(w.buffer, p) {
		return 0, errExperimentalBackupStreamFormat
	}
	if len(w.buffer) <= w.limit-len(p) {
		w.buffer = append(w.buffer, p...)
		return len(p), nil
	}

	// This write crosses the preflight boundary. Commit only after validating
	// the gzip signature, then pass the current write through without ever
	// retaining more than limit bytes in memory.
	w.committed = true
	if err := writeBackupDownloadBytes(w.target, w.buffer); err != nil {
		w.buffer = nil
		return 0, err
	}
	w.buffer = nil
	return w.target.Write(p)
}

// Commit delivers a successful short stream which never crossed the preflight
// boundary. Empty, one-byte, or non-gzip output is rejected before the HTTP
// response is committed.
func (w *backupDownloadPreflightWriter) Commit() error {
	if w == nil || w.target == nil {
		return errors.New("experimental backup stream target is required")
	}
	if w.closed {
		return errExperimentalBackupStreamClosed
	}
	if w.committed {
		w.closed = true
		return nil
	}
	if len(w.buffer) < 2 || !validGzipPrefix(w.buffer, nil) {
		w.buffer = nil
		w.closed = true
		return errExperimentalBackupStreamFormat
	}
	w.committed = true
	w.closed = true
	err := writeBackupDownloadBytes(w.target, w.buffer)
	w.buffer = nil
	return err
}

// Discard forgets an uncommitted prefix after Rustic fails. It cannot retract
// bytes once the threshold has been crossed; the HTTP handler detects that
// state through Gin's response writer and resets the transport.
func (w *backupDownloadPreflightWriter) Discard() {
	if w == nil {
		return
	}
	w.buffer = nil
	w.closed = true
}

func validGzipPrefix(buffer, incoming []byte) bool {
	var prefix [2]byte
	available := 0
	for _, source := range [][]byte{buffer, incoming} {
		for _, value := range source {
			if available == len(prefix) {
				break
			}
			prefix[available] = value
			available++
		}
		if available == len(prefix) {
			break
		}
	}
	return available < len(prefix) || (prefix[0] == 0x1f && prefix[1] == 0x8b)
}

func writeBackupDownloadBytes(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		written, err := writer.Write(data)
		if err != nil {
			return err
		}
		if written <= 0 || written > len(data) {
			return io.ErrShortWrite
		}
		data = data[written:]
	}
	return nil
}
