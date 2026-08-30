package backup

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"

	"github.com/pyrohost/elytra/src/config"
	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

const (
	rusticS3ProfilePrefix         = TempPrefix + "s3-"
	rusticS3ProfileMarkerName     = ".elytra-s3-profile.json"
	rusticS3ProfileMarkerVersion  = 1
	rusticS3ProfileMarkerMaxBytes = 1024
)

var rusticS3ProfileSessionID = uuid.NewString()

type rusticS3ProfileMarker struct {
	Version int    `json:"version"`
	Kind    string `json:"kind"`
	Owner   string `json:"owner"`
	Session string `json:"session"`
}

// RusticS3ProfileCleanupResult reports startup cleanup without logging paths
// which may reveal host layout. Skipped entries were not proven to belong to
// this Elytra node and are deliberately preserved.
type RusticS3ProfileCleanupResult struct {
	Removed   int
	Preserved int
	Skipped   int
}

// CleanupRusticS3Profiles removes credential-bearing Rustic profile
// directories left by a crashed or SIGKILLed prior Elytra process. It must be
// called only after acquiring the durable daemon state lock and before backup
// requests are accepted.
//
// A directory is removed only when its real-directory ownership, strict mode,
// node-bound marker, and prior-process UUID all validate. Symlinks, unmarked
// directories, malformed markers, and entries belonging to another node are
// preserved.
func CleanupRusticS3Profiles() (RusticS3ProfileCleanupResult, error) {
	base, err := resolveRusticS3ProfileBase(os.TempDir())
	if stderrors.Is(err, fs.ErrNotExist) {
		return RusticS3ProfileCleanupResult{}, nil
	}
	if err != nil {
		return RusticS3ProfileCleanupResult{}, err
	}
	return cleanupRusticS3ProfilesAt(base, config.GetIfConfigured())
}

func cleanupRusticS3ProfilesAt(base string, cfg *config.Configuration) (RusticS3ProfileCleanupResult, error) {
	var result RusticS3ProfileCleanupResult
	resolvedBase, err := resolveRusticS3ProfileBase(base)
	if stderrors.Is(err, fs.ErrNotExist) {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	owner := rusticS3ProfileOwner(cfg, resolvedBase)

	entries, err := os.ReadDir(resolvedBase)
	if err != nil {
		return result, fmt.Errorf("read Rustic S3 profile temporary directory: %w", err)
	}
	var cleanupErrors []error
	for _, entry := range entries {
		if !validRusticS3ProfileName(entry.Name()) {
			continue
		}
		profilePath := filepath.Join(resolvedBase, entry.Name())
		info, err := os.Lstat(profilePath)
		if err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("inspect stale Rustic S3 profile directory: %w", err))
			continue
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != SecureDirMode || !downloadPathOwnedByProcess(info) {
			result.Skipped++
			continue
		}

		marker, err := readRusticS3ProfileMarker(filepath.Join(profilePath, rusticS3ProfileMarkerName))
		if err != nil || marker.Version != rusticS3ProfileMarkerVersion || marker.Kind != "rustic-s3-profile" || marker.Owner != owner {
			result.Skipped++
			continue
		}
		if marker.Session == rusticS3ProfileSessionID {
			result.Preserved++
			continue
		}
		if _, err := uuid.Parse(marker.Session); err != nil {
			result.Skipped++
			continue
		}

		if err := os.RemoveAll(profilePath); err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("remove stale Rustic S3 profile directory: %w", err))
			continue
		}
		result.Removed++
	}

	if result.Removed > 0 {
		if err := syncRusticS3ProfileDirectory(resolvedBase); err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("persist stale Rustic S3 profile cleanup: %w", err))
		}
	}
	return result, stderrors.Join(cleanupErrors...)
}

// createRusticS3ProfileDirectory writes durable, non-secret ownership
// evidence before any TOML profile containing credentials is created. A crash
// before the marker leaves an empty unmarked directory which startup cleanup
// safely preserves; a crash after the marker can be reclaimed on restart.
func createRusticS3ProfileDirectory() (string, error) {
	base, err := resolveRusticS3ProfileBase(os.TempDir())
	if err != nil {
		return "", err
	}
	return createRusticS3ProfileDirectoryAt(base, config.GetIfConfigured())
}

func createRusticS3ProfileDirectoryAt(base string, cfg *config.Configuration) (string, error) {
	resolvedBase, err := resolveRusticS3ProfileBase(base)
	if err != nil {
		return "", err
	}
	owner := rusticS3ProfileOwner(cfg, resolvedBase)
	tempDir, err := os.MkdirTemp(resolvedBase, rusticS3ProfilePrefix)
	if err != nil {
		return "", fmt.Errorf("create Rustic S3 profile directory: %w", err)
	}
	removeOnError := true
	defer func() {
		if removeOnError {
			_ = os.RemoveAll(tempDir)
			_ = syncRusticS3ProfileDirectory(resolvedBase)
		}
	}()

	if err := os.Chmod(tempDir, SecureDirMode); err != nil {
		return "", fmt.Errorf("secure Rustic S3 profile directory: %w", err)
	}
	marker := rusticS3ProfileMarker{
		Version: rusticS3ProfileMarkerVersion,
		Kind:    "rustic-s3-profile",
		Owner:   owner,
		Session: rusticS3ProfileSessionID,
	}
	if err := writeRusticS3ProfileMarker(filepath.Join(tempDir, rusticS3ProfileMarkerName), marker); err != nil {
		return "", fmt.Errorf("record Rustic S3 profile ownership: %w", err)
	}
	if err := syncRusticS3ProfileDirectory(tempDir); err != nil {
		return "", fmt.Errorf("persist Rustic S3 profile ownership: %w", err)
	}
	if err := syncRusticS3ProfileDirectory(resolvedBase); err != nil {
		return "", fmt.Errorf("persist Rustic S3 profile directory: %w", err)
	}
	if err := validateRusticS3ProfileDirectory(tempDir, owner, rusticS3ProfileSessionID); err != nil {
		return "", err
	}

	removeOnError = false
	return tempDir, nil
}

func validateRusticS3ProfileDirectory(profilePath, owner, session string) error {
	info, err := os.Lstat(profilePath)
	if err != nil {
		return fmt.Errorf("inspect Rustic S3 profile directory: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != SecureDirMode || !downloadPathOwnedByProcess(info) {
		return fmt.Errorf("Rustic S3 profile path is not a private directory owned by this process")
	}
	marker, err := readRusticS3ProfileMarker(filepath.Join(profilePath, rusticS3ProfileMarkerName))
	if err != nil {
		return fmt.Errorf("verify Rustic S3 profile ownership: %w", err)
	}
	if marker.Version != rusticS3ProfileMarkerVersion || marker.Kind != "rustic-s3-profile" || marker.Owner != owner || marker.Session != session {
		return fmt.Errorf("Rustic S3 profile ownership marker does not match this node process")
	}
	return nil
}

func rusticS3ProfileOwner(cfg *config.Configuration, resolvedBase string) string {
	root := "<unset>"
	nodeID := "<unset>"
	if cfg != nil {
		nodeID = cfg.Uuid
		if cfg.System.RootDirectory != "" {
			root = filepath.Clean(cfg.System.RootDirectory)
			if absolute, err := filepath.Abs(root); err == nil {
				root = absolute
			}
		}
	}
	sum := sha256.Sum256([]byte("elytra-rustic-s3-profile\x00" + nodeID + "\x00" + root + "\x00" + resolvedBase))
	return hex.EncodeToString(sum[:16])
}

func resolveRusticS3ProfileBase(base string) (string, error) {
	if base == "" {
		base = os.TempDir()
	}
	resolved, err := filepath.Abs(filepath.Clean(base))
	if err != nil {
		return "", fmt.Errorf("resolve Rustic S3 profile temporary directory: %w", err)
	}
	resolved, err = filepath.EvalSymlinks(resolved)
	if err != nil {
		return "", fmt.Errorf("resolve Rustic S3 profile temporary directory symlinks: %w", err)
	}
	info, err := os.Lstat(resolved)
	if err != nil {
		return "", fmt.Errorf("inspect Rustic S3 profile temporary directory: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("Rustic S3 profile temporary path is not a real directory")
	}
	return resolved, nil
}

func validRusticS3ProfileName(name string) bool {
	suffix := strings.TrimPrefix(name, rusticS3ProfilePrefix)
	if suffix == "" || suffix == name {
		return false
	}
	for _, character := range suffix {
		if character < '0' || character > '9' {
			return false
		}
	}
	return true
}

func writeRusticS3ProfileMarker(path string, marker rusticS3ProfileMarker) error {
	contents, err := json.Marshal(marker)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, SecureFileMode)
	if err != nil {
		return err
	}
	if _, err := file.Write(contents); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func readRusticS3ProfileMarker(path string) (rusticS3ProfileMarker, error) {
	var marker rusticS3ProfileMarker
	info, err := os.Lstat(path)
	if err != nil {
		return marker, err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != SecureFileMode || !downloadPathOwnedByProcess(info) || info.Size() <= 0 || info.Size() > rusticS3ProfileMarkerMaxBytes {
		return marker, fmt.Errorf("invalid Rustic S3 profile ownership marker")
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		return marker, err
	}
	if err := json.Unmarshal(contents, &marker); err != nil {
		return marker, err
	}
	return marker, nil
}

func syncRusticS3ProfileDirectory(path string) error {
	err := serverfs.FsyncDirectory(path)
	if stderrors.Is(err, serverfs.ErrAtomicExchangeUnsupported) {
		return nil
	}
	return err
}
