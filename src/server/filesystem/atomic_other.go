//go:build !linux

package filesystem

func atomicExchangeDirectories(_, _ string) error {
	return ErrAtomicExchangeUnsupported
}
