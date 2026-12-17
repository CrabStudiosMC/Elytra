package backup

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

func TestS3PrunePermissionProbesFailBeforeRusticMutation(t *testing.T) {
	for _, tc := range []struct {
		name, permission string
		versioned        bool
		probes           []string
	}{
		{"bucket versioning", "s3:GetBucketVersioning", true, []string{"versioning"}},
		{"object versions", "s3:ListBucketVersions", true, []string{"versioning", "versions"}},
		{"versioned uploads", "s3:ListBucketMultipartUploads", true, []string{"versioning", "versions", "uploads"}},
		{"unversioned uploads", "s3:ListBucketMultipartUploads", false, []string{"versioning", "uploads"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err, marker := runDeniedS3Prune(t, tc.versioned, tc.probes)
			require.ErrorContains(t, err, "permission preflight failed before repository mutation")
			require.ErrorContains(t, err, tc.permission)
			require.NoFileExists(t, marker, "Rustic ran despite a failed permission preflight")
		})
	}
}

func TestS3PrunePostMutationWritePermissionFailureIsSafeAndRetryable(t *testing.T) {
	err, marker := runDeniedS3Prune(t, true, []string{"versioning", "versions", "uploads", "versions", "delete"})
	require.FileExists(t, marker)
	for _, detail := range []string{"Rustic prune completed", "s3:DeleteObjectVersion", "s3:AbortMultipartUpload", "retry prune"} {
		require.ErrorContains(t, err, detail)
	}
}

// Deny the final operation. Return the credentials in the provider error to
// check that even a hostile response cannot expose them in a panel callback.
func runDeniedS3Prune(t *testing.T, versioned bool, probes []string) (error, string) {
	t.Helper()
	serverID := uuid.NewString()
	credentials := &S3Config{
		Bucket: "test-bucket", Region: "us-east-1", ForcePathStyle: true, DisableSSL: true,
		AccessKeyID: rand.Text(), SecretAccessKey: rand.Text(), SessionToken: rand.Text(),
	}
	denied := probes[len(probes)-1]
	var mu sync.Mutex
	var observed []string
	var versionListings int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		query := r.URL.Query()
		probe := "unknown"
		for _, name := range []string{"versioning", "versions", "uploads", "delete"} {
			if query.Has(name) {
				probe = name
				break
			}
		}
		observed = append(observed, probe)
		w.Header().Set("Content-Type", "application/xml")
		switch probe {
		case denied:
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprintf(w, `<Error><Code>AccessDenied</Code><Message>%s %s %s</Message></Error>`,
				credentials.AccessKeyID, credentials.SecretAccessKey, credentials.SessionToken)
		case "versioning":
			status := ""
			if versioned {
				status = "<Status>Enabled</Status>"
			}
			fmt.Fprintf(w, "<VersioningConfiguration>%s</VersioningConfiguration>", status)
		case "versions":
			// Probe an empty list, then return a current and an obsolete version during cleanup.
			fmt.Fprint(w, "<ListVersionsResult>")
			versionListings++
			if versionListings > 1 {
				for _, latest := range []bool{true, false} {
					fmt.Fprintf(w, `<Version><Key>rustic-repos/%s/config</Key><VersionId>%s</VersionId><IsLatest>%t</IsLatest></Version>`, serverID, rand.Text(), latest)
				}
			}
			fmt.Fprint(w, "</ListVersionsResult>")
		case "uploads":
			fmt.Fprint(w, "<ListMultipartUploadsResult/>")
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer server.Close()
	credentials.Endpoint = server.URL

	elytraconfig.Set(&elytraconfig.Configuration{AuthenticationToken: rand.Text()})
	dir := t.TempDir()
	marker := filepath.Join(dir, "invoked")
	script := "#!/bin/sh\nprintf invoked > \"$ELYTRA_PRUNE_RUSTIC_MARKER\"\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "rustic"), []byte(script), 0o700))
	t.Setenv("PATH", dir)
	t.Setenv("ELYTRA_PRUNE_RUSTIC_MARKER", marker)
	repository, err := NewS3Repository(Config{
		ServerUUID: serverID, Password: rand.Text(), BackupType: "s3", S3Config: credentials,
		LocalPath: credentials.Bucket + "/rustic-repos/" + serverID,
	})
	require.NoError(t, err)
	defer repository.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err = repository.Prune(ctx)
	require.Error(t, err)
	for _, secret := range []string{credentials.AccessKeyID, credentials.SecretAccessKey, credentials.SessionToken} {
		require.NotContains(t, err.Error(), secret)
	}
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, probes, observed)
	return err, marker
}
