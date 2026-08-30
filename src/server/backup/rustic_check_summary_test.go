package backup

import (
	"errors"
	"strings"
	"testing"
)

func TestSummarizeCheckFailureReturnsSafeActionableCategories(t *testing.T) {
	tests := []struct {
		name   string
		output string
		want   string
	}{
		{name: "decryption", output: "Fatal: MAC check failed", want: "decryption failed (wrong password or rustic version drift)"},
		{name: "authorization", output: "S3 request failed: AccessDenied status code: 403", want: "repository authentication or authorization failed"},
		{name: "transport", output: "request dispatch failure: connection refused", want: "repository transport failed or timed out"},
		{name: "missing pack", output: "pack abcdef01 not found", want: "missing pack file referenced by index"},
		{name: "missing tree", output: "tree abcdef01 not found", want: "missing tree referenced by snapshot or index"},
		{name: "index", output: "Fatal: LoadIndex returned errors: invalid data", want: "repository index is corrupt or unreadable"},
		{name: "data pack", output: "pack abcdef01 verification failed", want: "repository data pack failed integrity verification"},
		{name: "absent", output: "No repository config file found", want: "repository does not exist or is unreachable"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := summarizeCheckFailure(test.output, errors.New("exit status 1")); got != test.want {
				t.Fatalf("summary = %q, want %q", got, test.want)
			}
		})
	}
}

func TestSummarizeCheckFailureDoesNotEchoUnknownCommandOutput(t *testing.T) {
	const secret = "deliberately-sensitive-provider-detail"
	got := summarizeCheckFailure(secret, errors.New("exit status 1"))
	if got != "rustic check exit error: exit status 1" {
		t.Fatalf("unknown summary = %q", got)
	}
}

func TestSummarizeRusticFailureDoesNotEchoUnknownRestoreOutput(t *testing.T) {
	const secret = "https://access:secret@example.invalid/private"
	got := summarizeRusticFailure("restore", secret, errors.New("exit status 7"))
	if got != "rustic restore exit error: exit status 7" {
		t.Fatalf("unknown restore summary = %q", got)
	}
	if strings.Contains(got, secret) {
		t.Fatal("restore summary exposed command output")
	}
}
