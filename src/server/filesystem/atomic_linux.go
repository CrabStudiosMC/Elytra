//go:build linux

package filesystem

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

func atomicExchangeDirectories(first, second string) error {
	err := unix.Renameat2(unix.AT_FDCWD, first, unix.AT_FDCWD, second, unix.RENAME_EXCHANGE)
	if err == nil {
		return nil
	}
	if errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.EXDEV) || errors.Is(err, unix.EPERM) {
		return fmt.Errorf("%w: %v", ErrAtomicExchangeUnsupported, err)
	}
	return err
}
