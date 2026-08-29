//go:build !linux

package filesystem

// ReadDirectoryIdentity is unavailable where atomic directory exchange is
// unavailable. Restore already rejects those platforms before staging work.
func ReadDirectoryIdentity(_ string) (DirectoryIdentity, error) {
	return DirectoryIdentity{}, ErrAtomicExchangeUnsupported
}

func FsyncDirectory(_ string) error {
	return ErrAtomicExchangeUnsupported
}
