package router

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"testing"
	"time"
)

type experimentalBackupStreamerStub struct {
	stream func(context.Context, io.Writer) error
}

type failingPreflightWriter struct{ err error }

func (w failingPreflightWriter) Write([]byte) (int, error) { return 0, w.err }

type partialPreflightWriter struct {
	buffer bytes.Buffer
	max    int
}

func (w *partialPreflightWriter) Write(p []byte) (int, error) {
	if len(p) > w.max {
		p = p[:w.max]
	}
	return w.buffer.Write(p)
}

func (s *experimentalBackupStreamerStub) StreamDownloadTarGz(ctx context.Context, writer io.Writer) error {
	return s.stream(ctx, writer)
}

func TestExperimentalBackupPreflightDiscardsEarlyFailure(t *testing.T) {
	sourceErr := errors.New("rustic exited before preflight completed")
	source := &experimentalBackupStreamerStub{stream: func(_ context.Context, writer io.Writer) error {
		_, err := writer.Write([]byte{0x1f, 0x8b, 0x08, 0x00, 0x01})
		if err != nil {
			return err
		}
		return sourceErr
	}}
	var target bytes.Buffer

	err := streamExperimentalBackupDownload(context.Background(), source, &target)
	if !errors.Is(err, sourceErr) {
		t.Fatalf("error = %v, want %v", err, sourceErr)
	}
	if target.Len() != 0 {
		t.Fatalf("early failure committed %d bytes", target.Len())
	}
}

func TestExperimentalBackupPreflightCommitsShortSuccess(t *testing.T) {
	var archive bytes.Buffer
	gzipWriter := gzip.NewWriter(&archive)
	if _, err := gzipWriter.Write([]byte("valid short gzip stream")); err != nil {
		t.Fatal(err)
	}
	if err := gzipWriter.Close(); err != nil {
		t.Fatal(err)
	}
	payload := archive.Bytes()
	source := &experimentalBackupStreamerStub{stream: func(_ context.Context, writer io.Writer) error {
		_, err := writer.Write(payload)
		return err
	}}
	var target bytes.Buffer

	if err := streamExperimentalBackupDownload(context.Background(), source, &target); err != nil {
		t.Fatalf("short stream failed: %v", err)
	}
	if !bytes.Equal(target.Bytes(), payload) {
		t.Fatalf("short stream = %x, want %x", target.Bytes(), payload)
	}
}

func TestExperimentalBackupPreflightStreamsAfterThresholdBeforeCompletion(t *testing.T) {
	var target bytes.Buffer
	preflight := newBackupDownloadPreflightWriter(&target, 4)
	if _, err := preflight.Write([]byte{0x1f, 0x8b, 0x08, 0x00}); err != nil {
		t.Fatal(err)
	}
	if target.Len() != 0 {
		t.Fatal("preflight committed at, rather than beyond, its threshold")
	}
	if _, err := preflight.Write([]byte{0xaa}); err != nil {
		t.Fatal(err)
	}
	if got := target.Len(); got != 5 {
		t.Fatalf("crossing write produced %d bytes, want 5", got)
	}
	if err := preflight.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestExperimentalBackupPreflightBoundsSingleLargeWrite(t *testing.T) {
	payload := bytes.Repeat([]byte{0xaa}, experimentalBackupDownloadPreflightBytes+1)
	payload[0], payload[1] = 0x1f, 0x8b
	var target bytes.Buffer
	preflight := newBackupDownloadPreflightWriter(&target, experimentalBackupDownloadPreflightBytes)

	written, err := preflight.Write(payload)
	if err != nil {
		t.Fatal(err)
	}
	if written != len(payload) {
		t.Fatalf("written = %d, want %d", written, len(payload))
	}
	if len(preflight.buffer) != 0 {
		t.Fatalf("large write retained %d preflight bytes after commit", len(preflight.buffer))
	}
	if !bytes.Equal(target.Bytes(), payload) {
		t.Fatal("large crossing write changed stream bytes")
	}
}

func TestExperimentalBackupPreflightHandlesDownstreamPartialWrites(t *testing.T) {
	payload := []byte{0x1f, 0x8b, 0x08, 0x00, 0xaa, 0xbb, 0xcc}
	target := &partialPreflightWriter{max: 2}
	preflight := newBackupDownloadPreflightWriter(target, 64)
	if _, err := preflight.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := preflight.Commit(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(target.buffer.Bytes(), payload) {
		t.Fatalf("partial writer received %x, want %x", target.buffer.Bytes(), payload)
	}
}

func TestExperimentalBackupPreflightRejectsInvalidOrEmptyOutput(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
	}{
		{name: "empty"},
		{name: "one byte", payload: []byte{0x1f}},
		{name: "invalid magic", payload: []byte("not-gzip")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var target bytes.Buffer
			preflight := newBackupDownloadPreflightWriter(&target, 4)
			if len(tc.payload) > 0 {
				_, _ = preflight.Write(tc.payload)
			}
			if err := preflight.Commit(); !errors.Is(err, errExperimentalBackupStreamFormat) && !errors.Is(err, errExperimentalBackupStreamClosed) {
				t.Fatalf("error = %v, want invalid gzip format", err)
			}
			if target.Len() != 0 {
				t.Fatalf("invalid stream committed %d bytes", target.Len())
			}
		})
	}
}

func TestExperimentalBackupPreflightRejectsSplitInvalidMagicImmediately(t *testing.T) {
	var target bytes.Buffer
	preflight := newBackupDownloadPreflightWriter(&target, 64)
	if _, err := preflight.Write([]byte{0x1f}); err != nil {
		t.Fatal(err)
	}
	if _, err := preflight.Write([]byte{0x00}); !errors.Is(err, errExperimentalBackupStreamFormat) {
		t.Fatalf("error = %v, want invalid gzip format", err)
	}
	if target.Len() != 0 {
		t.Fatal("invalid split prefix reached target")
	}
}

func TestExperimentalBackupPreflightPropagatesWriterFailureAfterCommit(t *testing.T) {
	writeErr := errors.New("client disconnected")
	preflight := newBackupDownloadPreflightWriter(failingPreflightWriter{err: writeErr}, 2)
	_, err := preflight.Write([]byte{0x1f, 0x8b, 0x08})
	if !errors.Is(err, writeErr) {
		t.Fatalf("error = %v, want %v", err, writeErr)
	}
}

func TestExperimentalBackupPreflightHonorsCanceledSourceContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	source := &experimentalBackupStreamerStub{stream: func(ctx context.Context, _ io.Writer) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
			return errors.New("cancellation was not forwarded")
		}
	}}
	var target bytes.Buffer
	err := streamExperimentalBackupDownload(ctx, source, &target)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context canceled", err)
	}
	if target.Len() != 0 {
		t.Fatal("canceled stream committed output")
	}
}

func TestExperimentalBackupPreflightDoesNotCommitWhenSourceCancelsThenReturnsNil(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	source := &experimentalBackupStreamerStub{stream: func(_ context.Context, writer io.Writer) error {
		if _, err := writer.Write([]byte{0x1f, 0x8b, 0x08, 0x00}); err != nil {
			return err
		}
		cancel()
		return nil
	}}
	var target bytes.Buffer
	err := streamExperimentalBackupDownload(ctx, source, &target)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context canceled", err)
	}
	if target.Len() != 0 {
		t.Fatal("source cancellation committed its buffered gzip prefix")
	}
}
