package backup

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	stderrors "errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

type s3PrunePreflight struct {
	versioning *minio.BucketVersioningConfiguration
}

// purgeRepositoryObjects permanently removes current objects, historical
// versions, delete markers, and incomplete multipart uploads from every
// server-scoped root Elytra supports. Rustic intentionally leaves repository
// metadata behind, so this native S3 pass is required before a durable server
// deletion can truthfully report complete erasure.
func (r *S3Repository) purgeRepositoryObjects(ctx context.Context) error {
	client, err := newRepositoryPurgeClient(r.s3Config)
	if err != nil {
		return err
	}

	roots := []string{r.configuredRoot}
	if r.legacyRoot != r.configuredRoot {
		roots = append(roots, r.legacyRoot)
	}
	for _, root := range roots {
		if err := purgeExactS3Prefix(ctx, client, r.s3Config.Bucket, root); err != nil {
			return fmt.Errorf("purge S3 repository prefix %q: %w", root, err)
		}
	}
	return nil
}

// purgePrunedObjectVersions makes Rustic prune truthful on a versioned bucket.
// A normal S3 DELETE only installs a delete marker, and overwrites leave an old
// noncurrent version, so both can retain billable data Rustic can no longer
// address. After Rustic has completed its own safe prune pass, preserve the one
// current live version of each visible key and permanently remove everything
// else. Keys whose latest version is a delete marker are removed completely.
func (r *S3Repository) purgePrunedObjectVersions(ctx context.Context) error {
	versioning, err := r.inspectBucketVersioning(ctx)
	if err != nil {
		return err
	}
	return r.purgePrunedObjectVersionsWithState(ctx, versioning)
}

// inspectBucketVersioning is intentionally called before Rustic prune begins.
// GetBucketVersioning became a required maintenance permission when Elytra
// started making S3 reclamation truthful; discovering a legacy IAM policy only
// after Rustic has mutated the repository creates an avoidable recovery cycle.
func (r *S3Repository) inspectBucketVersioning(ctx context.Context) (*minio.BucketVersioningConfiguration, error) {
	client, err := newRepositoryPurgeClient(r.s3Config)
	if err != nil {
		return nil, err
	}

	versioning, err := client.GetBucketVersioning(ctx, r.s3Config.Bucket)
	if err != nil {
		return nil, fmt.Errorf("inspect S3 bucket versioning (requires GetBucketVersioning permission): %w", err)
	}
	return &versioning, nil
}

// inspectS3PruneCapabilities proves every post-prune read permission before
// Rustic is allowed to mutate repository metadata. DeleteObjectVersion and
// AbortMultipartUpload are intentionally absent: S3 has no read-only probe for
// either write permission, so failures of those actions remain an explicit,
// retry-safe post-prune maintenance failure.
func (r *S3Repository) inspectS3PruneCapabilities(ctx context.Context) (*s3PrunePreflight, error) {
	client, err := newRepositoryPurgeClient(r.s3Config)
	if err != nil {
		return nil, err
	}

	versioning, err := client.GetBucketVersioning(ctx, r.s3Config.Bucket)
	if err != nil {
		return nil, safeS3PruneProbeError(ctx, "inspect bucket versioning", "s3:GetBucketVersioning", err)
	}
	if versioning.Enabled() || versioning.Suspended() {
		if err := probeS3ObjectVersionListing(ctx, client, r.s3Config.Bucket, r.repositoryRoot()); err != nil {
			return nil, err
		}
	}
	if err := probeS3MultipartUploadListing(ctx, client, r.s3Config.Bucket, r.repositoryRoot()); err != nil {
		return nil, err
	}

	return &s3PrunePreflight{versioning: &versioning}, nil
}

// probeS3ObjectVersionListing requests at most one version. If a result exists,
// canceling and draining the iterator prevents the MinIO client from paging
// through a large production repository merely to prove authorization.
func probeS3ObjectVersionListing(ctx context.Context, client *minio.Client, bucket, root string) error {
	probeCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	listed := false
	var listErr error
	for object := range client.ListObjects(probeCtx, bucket, minio.ListObjectsOptions{
		Prefix:       root,
		Recursive:    true,
		WithVersions: true,
		MaxKeys:      1,
	}) {
		if object.Err != nil {
			// Cancellation after the first successful result is ours, not a
			// provider failure. Drain the channel as required by minio-go.
			if listed && stderrors.Is(object.Err, context.Canceled) {
				continue
			}
			if listErr == nil {
				listErr = object.Err
			}
			continue
		}
		if !listed {
			listed = true
			cancel()
		}
	}
	if listErr != nil {
		return safeS3PruneProbeError(ctx, "list object versions", "s3:ListBucketVersions", listErr)
	}
	return nil
}

// probeS3MultipartUploadListing uses MinIO's low-level one-page API so the
// preflight proves ListMultipartUploads without enumerating every upload.
func probeS3MultipartUploadListing(ctx context.Context, client *minio.Client, bucket, root string) error {
	core := minio.Core{Client: client}
	if _, err := core.ListMultipartUploads(ctx, bucket, root, "", "", "", 1); err != nil {
		return safeS3PruneProbeError(ctx, "list incomplete multipart uploads", "s3:ListBucketMultipartUploads", err)
	}
	return nil
}

// safeS3PruneProbeError deliberately omits provider error text. S3-compatible
// services control that text and may reflect authorization headers, endpoints,
// or credential material. The operation and exact IAM action are sufficient
// for an operator to repair the policy without exposing secrets to the Panel.
func safeS3PruneProbeError(ctx context.Context, operation, permission string, _ error) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%s preflight did not complete before its deadline (requires %s permission)", operation, permission)
	}
	return fmt.Errorf("%s preflight failed (requires %s permission)", operation, permission)
}

func (r *S3Repository) purgePrunedObjectVersionsWithState(ctx context.Context, versioning *minio.BucketVersioningConfiguration) error {
	client, err := newRepositoryPurgeClient(r.s3Config)
	if err != nil {
		return err
	}

	removedVersions := 0
	if versioning != nil && (versioning.Enabled() || versioning.Suspended()) {
		removedVersions, err = purgeObsoleteS3Versions(ctx, client, r.s3Config.Bucket, r.repositoryRoot())
		if err != nil {
			return err
		}
	}
	// Multipart uploads are not object versions. Abort stale uploads regardless
	// of bucket versioning so an unversioned bucket cannot retain hidden spend.
	if err := abortExactPrefixIncompleteUploads(ctx, client, r.s3Config.Bucket, r.repositoryRoot()); err != nil {
		return err
	}
	r.logger.WithField("permanently_removed_object_versions", removedVersions).Info("cleaned versioned S3 objects after prune")
	return nil
}

func newRepositoryPurgeClient(cfg *S3Config) (*minio.Client, error) {
	if cfg == nil || strings.TrimSpace(cfg.Bucket) == "" {
		return nil, fmt.Errorf("S3 purge configuration is incomplete")
	}
	endpoint, secure, err := normalizeS3PurgeEndpoint(cfg.Endpoint, cfg.DisableSSL)
	if err != nil {
		return nil, err
	}

	options := &minio.Options{
		Creds:      credentials.NewStaticV4(cfg.AccessKeyID, cfg.SecretAccessKey, cfg.SessionToken),
		Secure:     secure,
		Region:     cfg.Region,
		MaxRetries: 3,
	}
	if cfg.ForcePathStyle {
		options.BucketLookup = minio.BucketLookupPath
	}
	if cfg.CACertPath != "" {
		transport, err := s3PurgeTransport(cfg.CACertPath)
		if err != nil {
			return nil, err
		}
		options.Transport = transport
	}
	return minio.New(endpoint, options)
}

func normalizeS3PurgeEndpoint(raw string, disableSSL bool) (endpoint string, secure bool, err error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "s3.amazonaws.com", !disableSSL, nil
	}
	if !strings.Contains(raw, "://") {
		if strings.ContainsAny(raw, "/?#") {
			return "", false, fmt.Errorf("S3 endpoint must not contain a path or query")
		}
		return strings.TrimSuffix(raw, "/"), !disableSSL, nil
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		return "", false, fmt.Errorf("parse S3 endpoint: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", false, fmt.Errorf("S3 endpoint scheme must be http or https")
	}
	if parsed.Host == "" || (parsed.Path != "" && parsed.Path != "/") || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.User != nil {
		return "", false, fmt.Errorf("S3 endpoint must contain only a scheme and host")
	}
	return parsed.Host, parsed.Scheme == "https" && !disableSSL, nil
}

func s3PurgeTransport(caCertPath string) (*http.Transport, error) {
	contents, err := os.ReadFile(caCertPath)
	if err != nil {
		return nil, fmt.Errorf("read S3 CA certificate: %w", err)
	}
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	if !roots.AppendCertsFromPEM(contents) {
		return nil, fmt.Errorf("S3 CA certificate does not contain a valid PEM certificate")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	return transport, nil
}

func exactS3RepositoryKey(root, key string) bool {
	root = strings.TrimSuffix(root, "/")
	return key == root || strings.HasPrefix(key, root+"/")
}

func purgeExactS3Prefix(ctx context.Context, client *minio.Client, bucket, root string) error {
	objects := make(chan minio.ObjectInfo)
	listDone := make(chan error, 1)
	go func() {
		defer close(objects)
		var listErr error
		for object := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{
			Prefix:       root,
			Recursive:    true,
			WithVersions: true,
		}) {
			if object.Err != nil {
				if listErr == nil {
					listErr = object.Err
				}
				continue
			}
			if !exactS3RepositoryKey(root, object.Key) {
				continue
			}
			select {
			case objects <- minio.ObjectInfo{Key: object.Key, VersionID: object.VersionID}:
			case <-ctx.Done():
				if listErr == nil {
					listErr = ctx.Err()
				}
			}
		}
		listDone <- listErr
	}()

	var deleteErr error
	for failure := range client.RemoveObjects(ctx, bucket, objects, minio.RemoveObjectsOptions{}) {
		if deleteErr == nil {
			deleteErr = fmt.Errorf("delete object %q version %q: %w", failure.ObjectName, failure.VersionID, failure.Err)
		}
	}
	if listErr := <-listDone; listErr != nil {
		return fmt.Errorf("list object versions: %w", listErr)
	}
	if deleteErr != nil {
		return deleteErr
	}

	if err := abortExactPrefixIncompleteUploads(ctx, client, bucket, root); err != nil {
		return err
	}

	return verifyExactS3PrefixEmpty(ctx, client, bucket, root)
}

// purgeObsoleteS3Versions permanently removes every noncurrent version and
// delete marker while preserving exactly one latest live version for each key.
// This is safe only while the repository-wide lease excludes writers.
func purgeObsoleteS3Versions(ctx context.Context, client *minio.Client, bucket, root string) (int, error) {
	versionsByKey := make(map[string][]minio.ObjectInfo)
	for object := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{
		Prefix:       root,
		Recursive:    true,
		WithVersions: true,
	}) {
		if object.Err != nil {
			return 0, fmt.Errorf("list pruned object versions: %w", object.Err)
		}
		if !exactS3RepositoryKey(root, object.Key) {
			continue
		}
		versionsByKey[object.Key] = append(versionsByKey[object.Key], object)
	}

	toDelete := make([]minio.ObjectInfo, 0)
	expectedLive := make(map[string]string)
	fullyDeleted := make(map[string]bool)
	for key, versions := range versionsByKey {
		latestCount := 0
		latestDeleted := false
		for _, version := range versions {
			if !version.IsLatest {
				continue
			}
			latestCount++
			latestDeleted = version.IsDeleteMarker
			if !version.IsDeleteMarker {
				expectedLive[key] = version.VersionID
			}
		}
		if latestCount != 1 {
			return 0, fmt.Errorf("S3 version listing for %q contained %d latest versions, expected exactly one", key, latestCount)
		}
		if latestDeleted {
			fullyDeleted[key] = true
		}
		for _, version := range versions {
			if latestDeleted || !version.IsLatest {
				if version.VersionID == "" {
					return 0, fmt.Errorf("refusing to remove obsolete S3 object %q without a version ID", key)
				}
				toDelete = append(toDelete, minio.ObjectInfo{Key: key, VersionID: version.VersionID})
			}
		}
	}

	if len(toDelete) == 0 {
		return 0, nil
	}

	objects := make(chan minio.ObjectInfo)
	go func() {
		defer close(objects)
		for _, version := range toDelete {
			select {
			case objects <- version:
			case <-ctx.Done():
				return
			}
		}
	}()

	var deleteErr error
	for failure := range client.RemoveObjects(ctx, bucket, objects, minio.RemoveObjectsOptions{}) {
		if deleteErr == nil {
			deleteErr = fmt.Errorf("delete pruned object %q version %q: %w", failure.ObjectName, failure.VersionID, failure.Err)
		}
	}
	if deleteErr != nil {
		return 0, deleteErr
	}

	remainingByKey := make(map[string][]minio.ObjectInfo)
	for object := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{
		Prefix:       root,
		Recursive:    true,
		WithVersions: true,
	}) {
		if object.Err != nil {
			return 0, fmt.Errorf("verify pruned object versions: %w", object.Err)
		}
		if exactS3RepositoryKey(root, object.Key) {
			remainingByKey[object.Key] = append(remainingByKey[object.Key], object)
		}
	}
	for key := range fullyDeleted {
		if remaining := remainingByKey[key]; len(remaining) != 0 {
			return 0, fmt.Errorf("pruned S3 object %q retains %d version(s) after permanent deletion", key, len(remaining))
		}
	}
	for key, expectedVersionID := range expectedLive {
		remaining := remainingByKey[key]
		if len(remaining) != 1 || !remaining[0].IsLatest || remaining[0].IsDeleteMarker || remaining[0].VersionID != expectedVersionID {
			return 0, fmt.Errorf("live S3 object %q was not compacted to its exact latest version", key)
		}
	}

	return len(toDelete), nil
}

// Multipart uploads are not returned by ListObjectVersions and can retain
// charged storage indefinitely. The repository lease guarantees no supported
// backup process is uploading under this prefix while maintenance runs.
func abortExactPrefixIncompleteUploads(ctx context.Context, client *minio.Client, bucket, root string) error {
	seenUploads := make(map[string]struct{})
	for upload := range client.ListIncompleteUploads(ctx, bucket, root, true) {
		if upload.Err != nil {
			return fmt.Errorf("list incomplete uploads: %w", upload.Err)
		}
		if !exactS3RepositoryKey(root, upload.Key) {
			continue
		}
		if _, seen := seenUploads[upload.Key]; seen {
			continue
		}
		seenUploads[upload.Key] = struct{}{}
		if err := client.RemoveIncompleteUpload(ctx, bucket, upload.Key); err != nil {
			return fmt.Errorf("remove incomplete upload %q: %w", upload.Key, err)
		}
	}
	return nil
}

func verifyExactS3PrefixEmpty(ctx context.Context, client *minio.Client, bucket, root string) error {
	var remaining string
	for object := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{
		Prefix:       root,
		Recursive:    true,
		WithVersions: true,
	}) {
		if object.Err != nil {
			return fmt.Errorf("verify object versions: %w", object.Err)
		}
		if remaining == "" && exactS3RepositoryKey(root, object.Key) {
			remaining = object.Key
		}
	}
	if remaining != "" {
		return fmt.Errorf("S3 repository object %q remains after purge", remaining)
	}
	for upload := range client.ListIncompleteUploads(ctx, bucket, root, true) {
		if upload.Err != nil {
			return fmt.Errorf("verify incomplete uploads: %w", upload.Err)
		}
		if exactS3RepositoryKey(root, upload.Key) {
			return fmt.Errorf("S3 repository multipart upload %q remains after purge", upload.Key)
		}
	}
	return nil
}
