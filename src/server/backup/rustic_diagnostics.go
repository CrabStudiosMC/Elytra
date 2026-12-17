package backup

import (
	"fmt"
	"os/exec"
	"strings"
	"sync"

	"emperror.dev/errors"
)

const (
	rusticDumpStderrLimit       = 16 * 1024
	rusticDiagnosticOutputLimit = 64 * 1024
)

// boundedDiagnosticCapture keeps the beginning and end of command output,
// where Rustic normally emits its operation context and terminal failure,
// while discarding the unbounded middle. Both stdout and stderr may write from
// separate os/exec copy goroutines, so access is synchronized.
type boundedDiagnosticCapture struct {
	mu        sync.Mutex
	prefix    []byte
	tail      []byte
	total     int64
	truncated bool
}

func (b *boundedDiagnosticCapture) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	written := len(p)
	b.total += int64(written)
	half := rusticDiagnosticOutputLimit / 2
	if remaining := half - len(b.prefix); remaining > 0 {
		take := min(len(p), remaining)
		b.prefix = append(b.prefix, p[:take]...)
		p = p[take:]
	}
	if len(p) > 0 {
		if len(p) >= half {
			b.tail = append(b.tail[:0], p[len(p)-half:]...)
		} else {
			overflow := len(b.tail) + len(p) - half
			if overflow > 0 {
				copy(b.tail, b.tail[overflow:])
				b.tail = b.tail[:len(b.tail)-overflow]
			}
			b.tail = append(b.tail, p...)
		}
	}
	b.truncated = b.total > int64(rusticDiagnosticOutputLimit)
	return written, nil
}

func (b *boundedDiagnosticCapture) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	contents := make([]byte, 0, len(b.prefix)+len(b.tail))
	contents = append(contents, b.prefix...)
	contents = append(contents, b.tail...)
	return string(contents)
}

func (b *boundedDiagnosticCapture) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.prefix) + len(b.tail)
}

// runRusticWithBoundedDiagnostics consumes both output streams without ever
// buffering more than rusticDiagnosticOutputLimit bytes. Callers must use the
// returned text only for signature-based sanitization and must never expose or
// log it verbatim because Rustic may include endpoints or credentials.
func runRusticWithBoundedDiagnostics(cmd *exec.Cmd) (string, error) {
	if cmd == nil {
		return "", errors.New("rustic command is required")
	}
	var capture boundedDiagnosticCapture
	cmd.Stdout = &capture
	cmd.Stderr = &capture
	err := cmd.Run()
	return capture.String(), err
}

// summarizeCheckFailure produces a short, non-secret-bearing description of why
// rustic check failed. Falls back to the exit error if no signature matches.
func summarizeCheckFailure(output string, runErr error) string {
	return summarizeRusticFailure("check", output, runErr)
}

func summarizeRusticFailure(operation, output string, runErr error) string {
	lower := strings.ToLower(output)
	switch {
	case strings.Contains(lower, "mac check failed"), strings.Contains(lower, "data decryption failed"), strings.Contains(lower, "no suitable key found"):
		return "decryption failed (wrong password or rustic version drift)"
	case strings.Contains(lower, "accessdenied"), strings.Contains(lower, "access denied"),
		strings.Contains(lower, "invalidaccesskeyid"), strings.Contains(lower, "signaturedoesnotmatch"),
		strings.Contains(lower, "status code: 401"), strings.Contains(lower, "status code: 403"):
		return "repository authentication or authorization failed"
	case strings.Contains(lower, "timed out"), strings.Contains(lower, "timeout"),
		strings.Contains(lower, "connection refused"), strings.Contains(lower, "connection reset"),
		strings.Contains(lower, "network is unreachable"), strings.Contains(lower, "dns error"),
		strings.Contains(lower, "failed to lookup"), strings.Contains(lower, "dispatch failure"):
		return "repository transport failed or timed out"
	case strings.Contains(lower, "pack") && strings.Contains(lower, "not found"):
		return "missing pack file referenced by index"
	case strings.Contains(lower, "tree") && strings.Contains(lower, "not found"):
		return "missing tree referenced by snapshot or index"
	case strings.Contains(lower, "error loading index"), strings.Contains(lower, "loadindex returned errors"),
		strings.Contains(lower, "index") && strings.Contains(lower, "invalid data"):
		return "repository index is corrupt or unreadable"
	case strings.Contains(lower, "pack") && (strings.Contains(lower, "invalid data") || strings.Contains(lower, "verification failed") || strings.Contains(lower, "decrypt")):
		return "repository data pack failed integrity verification"
	case strings.Contains(lower, "incompatible with current rustic version"):
		return "repository format incompatible with current rustic binary"
	case strings.Contains(lower, "no repository") || strings.Contains(lower, "repository does not exist"):
		return "repository does not exist or is unreachable"
	default:
		return fmt.Sprintf("rustic %s exit error: %s", operation, runErr.Error())
	}
}

// boundedStderr captures enough rustic stderr for classification while making
// it impossible for a noisy or malicious subprocess to consume unbounded RAM.
// Its contents are never returned verbatim because rustic diagnostics may
// include repository endpoints or credentials.
type boundedStderr struct {
	data      []byte
	truncated bool
}

func (b *boundedStderr) Write(p []byte) (int, error) {
	written := len(p)
	remaining := rusticDumpStderrLimit - len(b.data)
	if remaining > 0 {
		b.data = append(b.data, p[:min(len(p), remaining)]...)
	}
	if written > remaining {
		b.truncated = true
	}
	return written, nil
}
