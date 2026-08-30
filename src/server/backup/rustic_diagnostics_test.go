package backup

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"testing"

	"github.com/apex/log"
	"github.com/stretchr/testify/require"
)

func TestBoundedDiagnosticCaptureRetainsPrefixAndTail(t *testing.T) {
	var capture boundedDiagnosticCapture
	prefix := "operation=check\n"
	secretMiddle := strings.Repeat("secret-endpoint-credential\n", rusticDiagnosticOutputLimit*2)
	tail := "AccessDenied: terminal diagnostic\n"

	_, err := capture.Write([]byte(prefix + secretMiddle + tail))
	require.NoError(t, err)
	require.LessOrEqual(t, capture.Len(), rusticDiagnosticOutputLimit)
	require.True(t, capture.truncated)
	contents := capture.String()
	require.True(t, strings.HasPrefix(contents, prefix))
	require.True(t, strings.HasSuffix(contents, tail))
}

func TestRunRusticWithBoundedDiagnosticsDiscardsUnboundedMiddle(t *testing.T) {
	command := fmt.Sprintf("printf 'check-start\\n'; head -c %d /dev/zero | tr '\\000' 'x'; printf '\\nAccessDenied secret-token-value\\n' >&2; exit 1", rusticDiagnosticOutputLimit*4)
	cmd := exec.CommandContext(context.Background(), "/bin/sh", "-c", command)

	output, err := runRusticWithBoundedDiagnostics(cmd)
	require.Error(t, err)
	require.LessOrEqual(t, len(output), rusticDiagnosticOutputLimit)
	require.Contains(t, output, "AccessDenied")

	summary := summarizeRusticFailure("check", output, err)
	require.Equal(t, "repository authentication or authorization failed", summary)
	require.NotContains(t, summary, "secret-token-value")
}

func TestRunCheckCommandReturnsOnlySanitizedBoundedFailure(t *testing.T) {
	command := fmt.Sprintf("head -c %d /dev/zero | tr '\\000' 'z'; printf '\\nMAC check failed password=do-not-return\\n' >&2; exit 1", rusticDiagnosticOutputLimit*3)
	cmd := exec.CommandContext(context.Background(), "/bin/sh", "-c", command)

	result := runCheckCommand(cmd, "full", log.WithField("test", t.Name()))
	require.False(t, result.OK)
	require.Equal(t, "decryption failed (wrong password or rustic version drift)", result.Error)
	require.NotContains(t, result.Error, "do-not-return")
}
