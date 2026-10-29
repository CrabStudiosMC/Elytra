package router

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/pyrohost/elytra/src/remote"
)

func TestCaptureServerBackupRepositoryConfigsDoesNotTreat404AsUnusedAdapter(t *testing.T) {
	panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Query().Get("type"); got == "local" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"backup_type":"local","repository_password":"","repository_path":""}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprint(w, `{"errors":[{"code":"NotFound","status":"404","detail":"server no longer exists"}]}`)
	}))
	defer panel.Close()

	client := remote.New(panel.URL, remote.WithHttpClient(panel.Client()))
	_, err := captureServerBackupRepositoryConfigs(context.Background(), client, "server-id")
	if err == nil {
		t.Fatal("expected a 404 while capturing S3 configuration to abort deletion")
	}
}

func TestCaptureServerBackupRepositoryConfigsCapturesCompleteS3Credentials(t *testing.T) {
	panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if got := r.URL.Query().Get("type"); got == "local" {
			_, _ = fmt.Fprint(w, `{"backup_type":"local","repository_password":"","repository_path":""}`)
			return
		}
		_, _ = fmt.Fprint(w, `{
			"backup_type":"s3",
			"repository_password":"password",
			"repository_path":"bucket/custom-prefix/server-id",
			"s3_credentials":{
				"bucket":"bucket",
				"region":"eu-west-2",
				"endpoint":"https://s3.example.test",
				"read_endpoint":"https://reader.example.test",
				"access_key_id":"key",
				"secret_access_key":"secret",
				"session_token":"session",
				"force_path_style":true,
				"disable_ssl":true,
				"ca_cert_path":"/etc/elytra/s3-ca.pem"
			}
		}`)
	}))
	defer panel.Close()

	client := remote.New(panel.URL, remote.WithHttpClient(panel.Client()))
	repositories, err := captureServerBackupRepositoryConfigs(context.Background(), client, "server-id")
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	if len(repositories) != 1 {
		t.Fatalf("captured %d repositories, want 1", len(repositories))
	}
	captured := repositories[0]
	if captured.Type != "s3" || captured.Password != "password" || captured.LocalPath != "bucket/custom-prefix/server-id" {
		t.Fatalf("unexpected captured repository: %#v", captured)
	}
	if captured.S3Config == nil || captured.S3Config.ReadEndpoint != "https://reader.example.test" || captured.S3Config.SessionToken != "session" || !captured.S3Config.ForcePathStyle || !captured.S3Config.DisableSSL || captured.S3Config.CACertPath != "/etc/elytra/s3-ca.pem" {
		t.Fatalf("incomplete captured S3 credentials: %#v", captured.S3Config)
	}
}

func TestCaptureServerBackupRepositoryConfigsKeepsS3WithEmptyRepositoryPath(t *testing.T) {
	panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("type") == "local" {
			_, _ = fmt.Fprint(w, `{"backup_type":"local","repository_password":"","repository_path":""}`)
			return
		}
		_, _ = fmt.Fprint(w, `{
			"backup_type":"s3",
			"repository_password":"password",
			"repository_path":"",
			"s3_credentials":{
				"bucket":"historical-bucket",
				"region":"eu-west-2",
				"endpoint":"https://s3.example.test",
				"access_key_id":"key",
				"secret_access_key":"secret"
			}
		}`)
	}))
	defer panel.Close()

	client := remote.New(panel.URL, remote.WithHttpClient(panel.Client()))
	repositories, err := captureServerBackupRepositoryConfigs(context.Background(), client, "server-id")
	if err != nil {
		t.Fatal(err)
	}
	if len(repositories) != 1 || repositories[0].Type != "s3" || repositories[0].LocalPath != "" {
		t.Fatalf("empty-path S3 repository was omitted: %#v", repositories)
	}
	if repositories[0].S3Config == nil || repositories[0].S3Config.Bucket != "historical-bucket" {
		t.Fatalf("empty-path S3 credentials were not captured: %#v", repositories[0].S3Config)
	}
}
