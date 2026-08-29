//go:build !linux

package filesystem

// SyncRestoreTree is unavailable where atomic directory exchange is also
// unavailable.
func SyncRestoreTree(_ string) error {
	return ErrAtomicExchangeUnsupported
}
