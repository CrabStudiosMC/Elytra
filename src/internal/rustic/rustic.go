package rustic

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"

	"emperror.dev/errors"
	"github.com/apex/log"
)

func GetBinaryPath() (string, error) {
	return ResolveBinaryPath("rustic")
}

// ResolveBinaryPath resolves and validates the exact operator-configured
// Rustic executable. A non-empty configured value is authoritative: callers
// must never silently fall back to another binary in PATH when it is missing
// or non-executable, since that can introduce unreviewed version drift.
func ResolveBinaryPath(configured string) (string, error) {
	if configured == "" {
		configured = "rustic"
	}

	path, err := exec.LookPath(configured)
	if err != nil {
		return "", errors.Wrap(err, fmt.Sprintf("configured rustic binary %q is unavailable", configured))
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return "", errors.Wrap(err, "failed to resolve configured rustic binary path")
	}

	info, err := os.Stat(path)
	if err != nil {
		return "", errors.Wrap(err, "failed to inspect configured rustic binary")
	}
	if !info.Mode().IsRegular() {
		return "", errors.Errorf("configured rustic binary %q is not a regular file", path)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm()&0o111 == 0 {
		return "", errors.Errorf("configured rustic binary %q is not executable", path)
	}

	log.WithField("path", path).Debug("resolved rustic binary")
	return path, nil
}

func IsAvailable() bool {
	_, err := ResolveBinaryPath("rustic")
	return err == nil
}
