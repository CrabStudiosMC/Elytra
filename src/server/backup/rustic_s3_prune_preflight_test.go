package backup

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

const (
	pruneProbeAccessKey = "access-key-must-not-leak"
	pruneProbeSecret    = "secret-key-must-not-leak"
	pruneProbeSession   = "session-token-must-not-leak"
)

func TestS3PrunePermissionProbesFailBeforeRusticMutation(t *testing.T) {
	tests := []struct {
		name              string
		versioningEnabled bool
		deniedProbe       string
		wantPermission    string
		wantVersionsProbe bool
	}{
		{name: "bucket versioning", versioningEnabled: true, deniedProbe: "versioning", wantPermission: "s3:GetBucketVersioning"},
		{name: "object versions", versioningEnabled: true, deniedProbe: "versions", wantPermission: "s3:ListBucketVersions", wantVersionsProbe: true},
		{name: "multipart uploads on versioned bucket", versioningEnabled: true, deniedProbe: "uploads", wantPermission: "s3:ListBucketMultipartUploads", wantVersionsProbe: true},
		{name: "multipart uploads on unversioned bucket", deniedProbe: "uploads", wantPermission: "s3:ListBucketMultipartUploads"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var probesMu sync.Mutex
			probes := make(map[string]int)
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				probe := s3PruneProbeName(request)
				probesMu.Lock()
				probes[probe]++
				probesMu.Unlock()

				if probe == test.deniedProbe {
					writeS3PruneAccessDenied(writer, probe)
					return
				}
				switch probe {
				case "versioning":
					writeS3PruneVersioning(writer, test.versioningEnabled)
				case "versions":
					writeS3PruneEmptyVersions(writer)
				case "uploads":
					writeS3PruneEmptyUploads(writer)
				default:
					writer.WriteHeader(http.StatusInternalServerError)
					_, _ = writer.Write([]byte(`<Error><Code>UnexpectedRequest</Code></Error>`))
				}
			}))
			defer server.Close()

			repository, marker := newS3PruneProbeRepository(t, server.URL)
			defer repository.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := repository.Prune(ctx)
			if err == nil || !strings.Contains(err.Error(), "permission preflight failed before repository mutation") {
				t.Fatalf("Prune() error = %v, want fail-closed permission preflight error", err)
			}
			if !strings.Contains(err.Error(), test.wantPermission) {
				t.Fatalf("Prune() error = %v, want actionable permission %q", err, test.wantPermission)
			}
			assertNoS3PruneSecrets(t, err.Error())
			if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
				t.Fatalf("Rustic was invoked despite failed S3 permission preflight: %v", statErr)
			}

			probesMu.Lock()
			defer probesMu.Unlock()
			if probes["versioning"] != 1 {
				t.Fatalf("versioning probe count = %d, want 1", probes["versioning"])
			}
			if got := probes["versions"] > 0; got != test.wantVersionsProbe {
				t.Fatalf("object-version probe observed = %t, want %t", got, test.wantVersionsProbe)
			}
			if test.deniedProbe == "uploads" && probes["uploads"] != 1 {
				t.Fatalf("multipart-upload probe count = %d, want 1", probes["uploads"])
			}
		})
	}
}

func TestS3PrunePostMutationWritePermissionFailureIsSafeAndRetryable(t *testing.T) {
	var probesMu sync.Mutex
	versionListCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch s3PruneProbeName(request) {
		case "versioning":
			writeS3PruneVersioning(writer, true)
		case "versions":
			probesMu.Lock()
			versionListCalls++
			call := versionListCalls
			probesMu.Unlock()
			if call == 1 {
				writeS3PruneEmptyVersions(writer)
				return
			}
			writeS3PruneObsoleteVersions(writer)
		case "uploads":
			writeS3PruneEmptyUploads(writer)
		case "delete":
			writeS3PruneAccessDenied(writer, "delete-object-version")
		default:
			writer.WriteHeader(http.StatusInternalServerError)
			_, _ = writer.Write([]byte(`<Error><Code>UnexpectedRequest</Code></Error>`))
		}
	}))
	defer server.Close()

	repository, marker := newS3PruneProbeRepository(t, server.URL)
	defer repository.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := repository.Prune(ctx)
	if err == nil {
		t.Fatal("Prune() error = nil, want post-prune S3 reclamation failure")
	}
	if !strings.Contains(err.Error(), "Rustic prune completed") ||
		!strings.Contains(err.Error(), "s3:DeleteObjectVersion") ||
		!strings.Contains(err.Error(), "s3:AbortMultipartUpload") ||
		!strings.Contains(err.Error(), "retry prune") {
		t.Fatalf("Prune() error = %v, want actionable retry-safe cleanup failure", err)
	}
	assertNoS3PruneSecrets(t, err.Error())
	if _, statErr := os.Stat(marker); statErr != nil {
		t.Fatalf("Rustic marker stat error = %v, want prune to run before unprovable write permission failed", statErr)
	}
}

func newS3PruneProbeRepository(t *testing.T, endpoint string) (*S3Repository, string) {
	t.Helper()
	elytraconfig.Set(&elytraconfig.Configuration{AuthenticationToken: "s3-prune-preflight-test-token"})
	marker := filepath.Join(t.TempDir(), "rustic-was-invoked")
	binDir := t.TempDir()
	script := "#!/bin/sh\nprintf invoked > \"$ELYTRA_PRUNE_RUSTIC_MARKER\"\nexit 0\n"
	if err := os.WriteFile(filepath.Join(binDir, "rustic"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir)
	t.Setenv("ELYTRA_PRUNE_RUSTIC_MARKER", marker)

	const serverID = "99999999-9999-4999-8999-999999999999"
	repository, err := NewS3Repository(Config{
		ServerUUID: serverID,
		Password:   "test-password",
		BackupType: "s3",
		LocalPath:  "test-bucket/rustic-repos/" + serverID,
		S3Config: &S3Config{
			Bucket:          "test-bucket",
			Region:          "us-east-1",
			Endpoint:        endpoint,
			AccessKeyID:     pruneProbeAccessKey,
			SecretAccessKey: pruneProbeSecret,
			SessionToken:    pruneProbeSession,
			ForcePathStyle:  true,
			DisableSSL:      true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return repository, marker
}

func s3PruneProbeName(request *http.Request) string {
	query := request.URL.Query()
	switch {
	case query.Has("versioning"):
		return "versioning"
	case query.Has("versions"):
		return "versions"
	case query.Has("uploads"):
		return "uploads"
	case query.Has("delete"):
		return "delete"
	default:
		return "unknown"
	}
}

func writeS3PruneAccessDenied(writer http.ResponseWriter, operation string) {
	writer.Header().Set("Content-Type", "application/xml")
	writer.WriteHeader(http.StatusForbidden)
	_, _ = fmt.Fprintf(writer, `<Error><Code>AccessDenied</Code><Message>%s %s %s %s</Message></Error>`,
		operation, pruneProbeAccessKey, pruneProbeSecret, pruneProbeSession)
}

func writeS3PruneVersioning(writer http.ResponseWriter, enabled bool) {
	writer.Header().Set("Content-Type", "application/xml")
	status := ""
	if enabled {
		status = "<Status>Enabled</Status>"
	}
	_, _ = fmt.Fprintf(writer, `<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">%s</VersioningConfiguration>`, status)
}

func writeS3PruneEmptyVersions(writer http.ResponseWriter) {
	writer.Header().Set("Content-Type", "application/xml")
	_, _ = writer.Write([]byte(`<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test-bucket</Name><Prefix>rustic-repos/</Prefix><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated></ListVersionsResult>`))
}

func writeS3PruneObsoleteVersions(writer http.ResponseWriter) {
	writer.Header().Set("Content-Type", "application/xml")
	_, _ = writer.Write([]byte(`<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test-bucket</Name><Prefix>rustic-repos/</Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated><Version><Key>rustic-repos/99999999-9999-4999-8999-999999999999/config</Key><VersionId>current-version</VersionId><IsLatest>true</IsLatest><LastModified>2026-08-30T00:00:00.000Z</LastModified><ETag>"current"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Version><Version><Key>rustic-repos/99999999-9999-4999-8999-999999999999/config</Key><VersionId>obsolete-version</VersionId><IsLatest>false</IsLatest><LastModified>2026-08-29T00:00:00.000Z</LastModified><ETag>"old"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Version></ListVersionsResult>`))
}

func writeS3PruneEmptyUploads(writer http.ResponseWriter) {
	writer.Header().Set("Content-Type", "application/xml")
	_, _ = writer.Write([]byte(`<ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>test-bucket</Bucket><MaxUploads>1</MaxUploads><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>`))
}

func assertNoS3PruneSecrets(t *testing.T, value string) {
	t.Helper()
	for _, secret := range []string{pruneProbeAccessKey, pruneProbeSecret, pruneProbeSession} {
		if strings.Contains(value, secret) {
			t.Fatalf("error leaked S3 credential material %q: %s", secret, value)
		}
	}
}
