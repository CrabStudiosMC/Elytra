package backup

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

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

	// Multipart uploads are not returned by ListObjectVersions and can retain
	// charged storage indefinitely. Abort each exact-prefix upload as part of
	// the same deletion proof.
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

	return verifyExactS3PrefixEmpty(ctx, client, bucket, root)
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
