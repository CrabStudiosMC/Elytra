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
	"sync"

	"github.com/google/uuid"

	"github.com/pyrohost/elytra/src/config"
	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

const (
	downloadStagingRootPrefix = ".elytra-rustic-downloads-"
	downloadStagePrefix       = "stage-"
	downloadStagePayload      = "payload"
	downloadOwnerMarker       = ".elytra-owner.json"
	downloadStageMarker       = ".elytra-stage.json"
	downloadMarkerVersion     = 1
	downloadMarkerMaxBytes    = 1024
)

// A new session identifier is generated for every Elytra process. Cleanup
// preserves stages from the current process even if it is accidentally called
// after downloads have been admitted. Stages from a crashed process have a
// different session identifier after restart and are eligible for cleanup.
var (
	downloadStagingSessionID = uuid.NewString()
	downloadStagingLifecycle sync.RWMutex
	downloadStagingRootLock  sync.Mutex
)

type downloadMarker struct {
	Version int    `json:"version"`
	Kind    string `json:"kind"`
	Owner   string `json:"owner"`
	Session string `json:"session,omitempty"`
}

// DownloadStagingCleanupResult describes a startup cleanup without exposing
// staging paths. Skipped entries were not proven to be Elytra-owned and are
// deliberately left untouched.
type DownloadStagingCleanupResult struct {
	Removed   int
	Preserved int
	Skipped   int
}

// CleanupDownloadStaging removes disk-backed download stages left by a prior
// Elytra process. Callers should invoke this after acquiring the daemon's
// exclusive durable-state lock and before accepting HTTP requests. In addition
// to that process-level exclusion, per-process session markers ensure stages
// belonging to the current process are never removed.
//
// Only directories beneath this node's identity-scoped staging root with a
// valid Elytra ownership marker are removed. Symlinks, unmarked directories,
// marker mismatches, and unrelated files are skipped.
func CleanupDownloadStaging() (DownloadStagingCleanupResult, error) {
	// In-process downloads hold a read lease for their full staging lifetime.
	// This also makes the cleanup helper safe if it is called outside the
	// intended pre-admission startup window.
	downloadStagingLifecycle.Lock()
	defer downloadStagingLifecycle.Unlock()
	downloadStagingRootLock.Lock()
	defer downloadStagingRootLock.Unlock()

	var result DownloadStagingCleanupResult
	cfg := config.Get()
	base, err := resolveDownloadTempBase(cfg.System.TmpDirectory, false)
	if stderrors.Is(err, fs.ErrNotExist) {
		return result, nil
	}
	if err != nil {
		return result, err
	}

	owner := downloadStagingOwner(cfg, base)
	root := filepath.Join(base, downloadStagingRootPrefix+owner)
	if _, err := os.Lstat(root); stderrors.Is(err, fs.ErrNotExist) {
		return result, nil
	} else if err != nil {
		return result, fmt.Errorf("inspect backup download staging root: %w", err)
	}
	if err := validateDownloadStagingRoot(root, owner); err != nil {
		if !downloadStagingRootIsInterruptedInitialization(root) {
			return result, err
		}
		if err := os.RemoveAll(root); err != nil {
			return result, fmt.Errorf("remove interrupted backup download staging root: %w", err)
		}
		if err := syncDownloadDirectory(base); err != nil {
			return result, fmt.Errorf("persist interrupted backup download staging root cleanup: %w", err)
		}
		return result, nil
	}

	entries, err := os.ReadDir(root)
	if err != nil {
		return result, fmt.Errorf("read backup download staging root: %w", err)
	}
	var cleanupErrors []error
	for _, entry := range entries {
		if entry.Name() == downloadOwnerMarker {
			continue
		}
		if !validDownloadStageName(entry.Name()) {
			result.Skipped++
			continue
		}

		stagePath := filepath.Join(root, entry.Name())
		info, err := os.Lstat(stagePath)
		if err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("inspect download stage %q: %w", entry.Name(), err))
			continue
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || !downloadPathOwnedByProcess(info) {
			result.Skipped++
			continue
		}

		marker, err := readDownloadMarker(filepath.Join(stagePath, downloadStageMarker))
		if err != nil {
			// MkdirTemp necessarily precedes writing the marker. If the process
			// dies in that tiny window, the private stage is empty (or contains
			// only a partial marker) and is safe to reclaim. Anything else is
			// treated as foreign and left untouched.
			if !downloadStageIsInterruptedInitialization(stagePath) {
				result.Skipped++
				continue
			}
			if err := os.RemoveAll(stagePath); err != nil {
				cleanupErrors = append(cleanupErrors, fmt.Errorf("remove interrupted download stage %q: %w", entry.Name(), err))
				continue
			}
			result.Removed++
			continue
		}
		if marker.Version != downloadMarkerVersion || marker.Kind != "stage" || marker.Owner != owner || marker.Session == "" {
			result.Skipped++
			continue
		}
		if marker.Session == downloadStagingSessionID {
			result.Preserved++
			continue
		}
		if _, err := uuid.Parse(marker.Session); err != nil {
			result.Skipped++
			continue
		}
		if err := os.RemoveAll(stagePath); err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("remove stale download stage %q: %w", entry.Name(), err))
			continue
		}
		result.Removed++
	}

	if result.Removed > 0 {
		if err := syncDownloadDirectory(root); err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("persist stale download cleanup: %w", err))
		}
	}
	return result, stderrors.Join(cleanupErrors...)
}

// prepareDownloadStagingRoot returns a real, private, node-scoped directory on
// the configured temporary filesystem. It creates and durably records the
// ownership marker before any snapshot data can be restored beneath it.
func prepareDownloadStagingRoot() (string, string, error) {
	downloadStagingRootLock.Lock()
	defer downloadStagingRootLock.Unlock()

	return prepareDownloadStagingRootUnlocked()
}

func prepareDownloadStagingRootUnlocked() (string, string, error) {
	cfg := config.Get()
	base, err := resolveDownloadTempBase(cfg.System.TmpDirectory, true)
	if err != nil {
		return "", "", err
	}
	owner := downloadStagingOwner(cfg, base)
	root := filepath.Join(base, downloadStagingRootPrefix+owner)

	created := false
	if err := os.Mkdir(root, SecureDirMode); err != nil {
		if !stderrors.Is(err, fs.ErrExist) {
			return "", "", fmt.Errorf("create backup download staging root: %w", err)
		}
	} else {
		created = true
	}
	if !created {
		if err := validateDownloadStagingRoot(root, owner); err == nil {
			return root, owner, nil
		} else if !downloadStagingRootIsInterruptedInitialization(root) {
			return "", "", err
		}
		if err := os.RemoveAll(root); err != nil {
			return "", "", fmt.Errorf("remove interrupted backup download staging root: %w", err)
		}
		if err := syncDownloadDirectory(base); err != nil {
			return "", "", fmt.Errorf("persist interrupted backup download staging root cleanup: %w", err)
		}
		if err := os.Mkdir(root, SecureDirMode); err != nil {
			return "", "", fmt.Errorf("recreate backup download staging root: %w", err)
		}
		created = true
	}

	if created {
		marker := downloadMarker{Version: downloadMarkerVersion, Kind: "root", Owner: owner}
		if err := writeDownloadMarker(filepath.Join(root, downloadOwnerMarker), marker); err != nil {
			_ = os.RemoveAll(root)
			return "", "", fmt.Errorf("record backup download staging ownership: %w", err)
		}
		if err := syncDownloadDirectory(root); err != nil {
			_ = os.RemoveAll(root)
			return "", "", fmt.Errorf("persist backup download staging ownership: %w", err)
		}
		if err := syncDownloadDirectory(base); err != nil {
			_ = os.RemoveAll(root)
			return "", "", fmt.Errorf("persist backup download staging root: %w", err)
		}
	}
	if err := validateDownloadStagingRoot(root, owner); err != nil {
		return "", "", err
	}
	return root, owner, nil
}

// createDownloadStage creates a marked parent and an unmarked payload child.
// Rustic restores into the payload child, so ownership metadata is never
// included in the archive sent to the client.
func createDownloadStage(root, owner string) (stagePath, payloadPath string, err error) {
	stagePath, err = os.MkdirTemp(root, downloadStagePrefix)
	if err != nil {
		return "", "", fmt.Errorf("create backup download stage: %w", err)
	}
	removeOnError := true
	defer func() {
		if removeOnError {
			_ = os.RemoveAll(stagePath)
			_ = syncDownloadDirectory(root)
		}
	}()

	marker := downloadMarker{
		Version: downloadMarkerVersion,
		Kind:    "stage",
		Owner:   owner,
		Session: downloadStagingSessionID,
	}
	if err := writeDownloadMarker(filepath.Join(stagePath, downloadStageMarker), marker); err != nil {
		return "", "", fmt.Errorf("record backup download stage ownership: %w", err)
	}
	payloadPath = filepath.Join(stagePath, downloadStagePayload)
	if err := os.Mkdir(payloadPath, SecureDirMode); err != nil {
		return "", "", fmt.Errorf("create backup download payload directory: %w", err)
	}
	if err := syncDownloadDirectory(stagePath); err != nil {
		return "", "", fmt.Errorf("persist backup download stage: %w", err)
	}
	if err := syncDownloadDirectory(root); err != nil {
		return "", "", fmt.Errorf("persist backup download stage parent: %w", err)
	}
	removeOnError = false
	return stagePath, payloadPath, nil
}

func removeDownloadStage(root, stagePath string) error {
	root = filepath.Clean(root)
	stagePath = filepath.Clean(stagePath)
	if filepath.Dir(stagePath) != root || !validDownloadStageName(filepath.Base(stagePath)) {
		return errorsNewUnsafeDownloadStage(stagePath)
	}
	if err := os.RemoveAll(stagePath); err != nil {
		return err
	}
	return syncDownloadDirectory(root)
}

func acquireDownloadStagingLease() func() {
	downloadStagingLifecycle.RLock()
	return downloadStagingLifecycle.RUnlock
}

func resolveDownloadTempBase(configured string, create bool) (string, error) {
	if configured == "" {
		configured = os.TempDir()
	}
	base, err := filepath.Abs(filepath.Clean(configured))
	if err != nil {
		return "", fmt.Errorf("resolve backup download temporary directory: %w", err)
	}
	if create {
		if err := os.MkdirAll(base, SecureDirMode); err != nil {
			return "", fmt.Errorf("create backup download temporary directory: %w", err)
		}
	}
	base, err = filepath.EvalSymlinks(base)
	if err != nil {
		return "", fmt.Errorf("resolve backup download temporary directory symlinks: %w", err)
	}
	info, err := os.Lstat(base)
	if err != nil {
		return "", fmt.Errorf("inspect backup download temporary directory: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("backup download temporary path is not a real directory: %s", base)
	}
	return base, nil
}

func downloadStagingOwner(cfg *config.Configuration, resolvedBase string) string {
	root := filepath.Clean(cfg.System.RootDirectory)
	if cfg.System.RootDirectory == "" {
		root = "<unset>"
	} else if absolute, err := filepath.Abs(root); err == nil {
		root = absolute
	}
	// Token rotation must not orphan staging data. The node UUID and durable
	// state root identify the daemon installation; the resolved temp root keeps
	// independently mounted installations separate.
	sum := sha256.Sum256([]byte("elytra-download-stage\x00" + cfg.Uuid + "\x00" + root + "\x00" + resolvedBase))
	return hex.EncodeToString(sum[:16])
}

func downloadStageIsInterruptedInitialization(stagePath string) bool {
	entries, err := os.ReadDir(stagePath)
	if err != nil || len(entries) > 1 {
		return false
	}
	if len(entries) == 0 {
		return true
	}
	entry := entries[0]
	if entry.Name() != downloadStageMarker {
		return false
	}
	info, err := os.Lstat(filepath.Join(stagePath, entry.Name()))
	return err == nil && info.Mode().IsRegular() && info.Mode()&os.ModeSymlink == 0
}

func downloadStagingRootIsInterruptedInitialization(root string) bool {
	info, err := os.Lstat(root)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || !downloadPathOwnedByProcess(info) {
		return false
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) > 1 {
		return false
	}
	if len(entries) == 0 {
		return true
	}
	entry := entries[0]
	if entry.Name() != downloadOwnerMarker {
		return false
	}
	markerInfo, err := os.Lstat(filepath.Join(root, entry.Name()))
	return err == nil && markerInfo.Mode().IsRegular() && markerInfo.Mode()&os.ModeSymlink == 0 && downloadPathOwnedByProcess(markerInfo)
}

func validateDownloadStagingRoot(root, owner string) error {
	info, err := os.Lstat(root)
	if err != nil {
		return fmt.Errorf("inspect backup download staging root: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || !downloadPathOwnedByProcess(info) {
		return fmt.Errorf("backup download staging root is not a real directory owned by this process: %s", root)
	}
	marker, err := readDownloadMarker(filepath.Join(root, downloadOwnerMarker))
	if err != nil {
		return fmt.Errorf("verify backup download staging ownership: %w", err)
	}
	if marker.Version != downloadMarkerVersion || marker.Kind != "root" || marker.Owner != owner || marker.Session != "" {
		return fmt.Errorf("backup download staging ownership marker does not match this node")
	}
	if info.Mode().Perm() != SecureDirMode {
		if err := os.Chmod(root, SecureDirMode); err != nil {
			return fmt.Errorf("secure backup download staging root: %w", err)
		}
	}
	return nil
}

func writeDownloadMarker(path string, marker downloadMarker) error {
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

func readDownloadMarker(path string) (downloadMarker, error) {
	var marker downloadMarker
	info, err := os.Lstat(path)
	if err != nil {
		return marker, err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() <= 0 || info.Size() > downloadMarkerMaxBytes {
		return marker, fmt.Errorf("invalid ownership marker")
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

func validDownloadStageName(name string) bool {
	suffix := strings.TrimPrefix(name, downloadStagePrefix)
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

func syncDownloadDirectory(path string) error {
	err := serverfs.FsyncDirectory(path)
	if stderrors.Is(err, serverfs.ErrAtomicExchangeUnsupported) {
		return nil
	}
	return err
}

func errorsNewUnsafeDownloadStage(path string) error {
	return fmt.Errorf("refusing to remove unsafe backup download stage path: %s", path)
}
