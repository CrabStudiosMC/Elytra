package middleware

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRedactedRequestURLDoesNotLogSignedToken(t *testing.T) {
	request := httptest.NewRequest("GET", "/download/backup?token=secret.jwt.value&other=visible", nil)

	got := redactedRequestURL(request)
	if strings.Contains(got, "secret.jwt.value") {
		t.Fatalf("redacted URL still contains signed token: %q", got)
	}
	if !strings.Contains(got, "token=%2A%2A%2A") {
		t.Fatalf("redacted URL does not contain the replacement marker: %q", got)
	}
	if !strings.Contains(got, "other=visible") {
		t.Fatalf("redacted URL unexpectedly removed non-sensitive query data: %q", got)
	}
}

func TestRedactedRequestURLHandlesMissingRequest(t *testing.T) {
	if got := redactedRequestURL(nil); got != "" {
		t.Fatalf("redacted nil request URL = %q, want empty", got)
	}
}
