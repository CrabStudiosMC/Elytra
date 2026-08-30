//go:build !linux

package backup

import "io/fs"

// Elytra's durable download staging currently runs in Linux production
// environments. Other platforms still get real-directory, marker, and
// symlink checks, but do not expose a portable numeric file owner to compare.
func downloadPathOwnedByProcess(_ fs.FileInfo) bool {
	return true
}
