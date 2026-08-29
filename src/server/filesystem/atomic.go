package filesystem

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

var ErrAtomicExchangeUnsupported = errors.New("atomic directory exchange is unsupported")

// AtomicExchangeDirectories atomically swaps two sibling directories.
func AtomicExchangeDirectories(first, second string) error {
	first = filepath.Clean(first)
	second = filepath.Clean(second)
	if !filepath.IsAbs(first) || !filepath.IsAbs(second) || filepath.Dir(first) != filepath.Dir(second) {
		return fmt.Errorf("atomic exchange requires absolute sibling paths")
	}
	for _, path := range []string{first, second} {
		st, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("atomic exchange target is not a real directory: %s", path)
		}
	}
	return atomicExchangeDirectories(first, second)
}

// ProbeAtomicDirectoryExchange verifies rename-exchange support on the exact
// filesystem that contains parent without touching the live server root.
func ProbeAtomicDirectoryExchange(parent string) error {
	first, err := os.MkdirTemp(parent, ".elytra-exchange-probe-a-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(first)
	second, err := os.MkdirTemp(parent, ".elytra-exchange-probe-b-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(second)
	if err := AtomicExchangeDirectories(first, second); err != nil {
		return err
	}
	return AtomicExchangeDirectories(first, second)
}
