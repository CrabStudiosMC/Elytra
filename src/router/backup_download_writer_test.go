package router

import (
	"bytes"
	"errors"
	"net/http"
	"testing"
	"time"
)

type deadlineRecorder struct {
	header    http.Header
	body      bytes.Buffer
	deadlines []time.Time
	err       error
}

func (r *deadlineRecorder) Header() http.Header {
	if r.header == nil {
		r.header = make(http.Header)
	}
	return r.header
}

func (r *deadlineRecorder) Write(p []byte) (int, error) { return r.body.Write(p) }
func (r *deadlineRecorder) WriteHeader(int)             {}

func (r *deadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	r.deadlines = append(r.deadlines, deadline)
	return r.err
}

func TestBackupDownloadResponseWriterRefreshesAndClearsIdleDeadline(t *testing.T) {
	recorder := &deadlineRecorder{}
	writer := newBackupDownloadResponseWriter(recorder, recorder, 2*time.Minute)
	before := time.Now().Add(2 * time.Minute)
	if _, err := writer.Write([]byte("first")); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("second")); err != nil {
		t.Fatal(err)
	}
	writer.clearDeadline()

	if got := recorder.body.String(); got != "firstsecond" {
		t.Fatalf("body = %q", got)
	}
	if len(recorder.deadlines) != 3 {
		t.Fatalf("deadline calls = %d, want 3", len(recorder.deadlines))
	}
	if recorder.deadlines[0].Before(before) || recorder.deadlines[1].Before(recorder.deadlines[0]) {
		t.Fatal("write deadline was not refreshed into the future")
	}
	if !recorder.deadlines[2].IsZero() {
		t.Fatal("download completion did not clear the connection write deadline")
	}
}

func TestBackupDownloadResponseWriterPropagatesDeadlineFailure(t *testing.T) {
	expected := errors.New("deadline failure")
	recorder := &deadlineRecorder{err: expected}
	writer := newBackupDownloadResponseWriter(recorder, recorder, time.Minute)
	if _, err := writer.Write([]byte("data")); !errors.Is(err, expected) {
		t.Fatalf("write error = %v, want %v", err, expected)
	}
	if recorder.body.Len() != 0 {
		t.Fatal("body was written without an active deadline")
	}
}
