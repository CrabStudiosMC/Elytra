package filesystem

import (
	"path/filepath"
	"strings"

	"emperror.dev/errors"
	"github.com/pyrohost/elytra/src/internal/ufs"
)

// Checks if the given file or path is in the server's file denylist. If so, an Error
// is returned, otherwise nil is returned.
//
// The matcher is always fed a clean, root-relative path so that callers passing
// inconsistently-normalized inputs (e.g. "./foo", "a/../foo", or a leading "/")
// cannot evade the denylist by referencing a protected file through a
// non-canonical path.
func (fs *Filesystem) IsIgnored(paths ...string) error {
	for _, p := range paths {
		// Normalize the path to the same clean, root-relative form used
		// throughout this package before matching against the denylist. If the
		// path cannot be normalized to a location inside the server root we
		// conservatively treat it as ignored/blocked rather than allowing it.
		sp, err := fs.canonicalRelativePath(p)
		if err != nil {
			return errors.WithStack(&Error{code: ErrCodeDenylistFile, path: p, resolved: p})
		}
		// Keep directory suffixes: gitignore directory patterns require them.
		if strings.HasSuffix(p, "/") && sp != "." {
			sp += "/"
		}
		if fs.denylist.MatchesPath(sp) {
			return errors.WithStack(&Error{code: ErrCodeDenylistFile, path: p, resolved: sp})
		}
	}
	return nil
}

func (fs *Filesystem) checkIgnoredEntry(p string, isDir bool) error {
	if isDir {
		p += "/"
	}
	return fs.IsIgnored(p)
}

// checkRenameTree checks every entry at both its current and future path.
func (fs *Filesystem) checkRenameTree(from, to string) error {
	source, err := fs.canonicalRelativePath(from)
	if err != nil {
		return err
	}
	destination, err := fs.canonicalRelativePath(to)
	if err != nil {
		return err
	}
	if source == "." || destination == "." {
		return ufs.ErrBadPathResolution
	}

	dirfd, name, closeFd, err := fs.unixFS.SafePathNoFollow(source)
	defer closeFd()
	if err != nil {
		return err
	}

	return fs.unixFS.WalkDirat(dirfd, name, func(_ int, _ string, relative string, entry ufs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := fs.checkIgnoredEntry(filepath.Join(source, relative), entry.IsDir()); err != nil {
			return err
		}
		return fs.checkIgnoredEntry(filepath.Join(destination, relative), entry.IsDir())
	})
}

// canonicalRelativePath cleans the provided path and returns it relative to the
// server's root data directory, mirroring the normalization performed by the
// underlying unixFS (see unsafePath). The returned path never contains any
// "../" traversal arguments and never begins with a leading slash, which is the
// form the denylist matcher expects. The server root itself is represented as
// ".".
//
// An error is returned if the cleaned path resolves outside of the server root.
func (fs *Filesystem) canonicalRelativePath(p string) (string, error) {
	// unsafeFilePath cleans the path and strips/re-joins the server root,
	// resolving any "../" traversal and leaving us with an absolute path rooted
	// at the server data directory.
	resolved := fs.unsafeFilePath(p)
	if !fs.unsafeIsInDataDirectory(resolved) {
		return "", errors.WithStack(&Error{code: ErrCodeDenylistFile, path: p, resolved: resolved})
	}
	// Trim the server root and any leading slash to produce a root-relative
	// path. An empty result means the path pointed at the root itself.
	rel := strings.TrimPrefix(strings.TrimPrefix(resolved, fs.Path()), "/")
	if rel == "" {
		return ".", nil
	}
	return rel, nil
}

// Generate a path to the file by cleaning it up and appending the root server path to it. This
// DOES NOT guarantee that the file resolves within the server data directory. You'll want to use
// the fs.unsafeIsInDataDirectory(p) function to confirm.
func (fs *Filesystem) unsafeFilePath(p string) string {
	// Calling filepath.Clean on the joined directory will resolve it to the absolute path,
	// removing any ../ type of resolution arguments, and leaving us with a direct path link.
	//
	// This will also trim the existing root path off the beginning of the path passed to
	// the function since that can get a bit messy.
	return filepath.Clean(filepath.Join(fs.Path(), strings.TrimPrefix(p, fs.Path())))
}

// Check that that path string starts with the server data directory path. This function DOES NOT
// validate that the rest of the path does not end up resolving out of this directory, or that the
// targeted file or folder is not a symlink doing the same thing.
func (fs *Filesystem) unsafeIsInDataDirectory(p string) bool {
	return strings.HasPrefix(strings.TrimSuffix(p, "/")+"/", strings.TrimSuffix(fs.Path(), "/")+"/")
}
