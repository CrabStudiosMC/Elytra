package backup

import (
	"testing"

	"github.com/pyrohost/elytra/src/remote"
)

func TestS3ConfigFromRemotePreservesConnectionAndTLSSettings(t *testing.T) {
	credentials := &remote.S3Credentials{
		Bucket:          "backups",
		Region:          "test-region",
		Endpoint:        "http://minio.internal:9000",
		ReadEndpoint:    "https://read.example.test",
		AccessKeyID:     "access",
		SecretAccessKey: "secret",
		SessionToken:    "session",
		ForcePathStyle:  true,
		DisableSSL:      true,
		CACertPath:      "/etc/elytra/minio-ca.pem",
	}

	actual := S3ConfigFromRemote(credentials)
	if actual == nil {
		t.Fatal("expected converted S3 configuration")
	}
	if actual.Bucket != credentials.Bucket ||
		actual.Region != credentials.Region ||
		actual.Endpoint != credentials.Endpoint ||
		actual.ReadEndpoint != credentials.ReadEndpoint ||
		actual.AccessKeyID != credentials.AccessKeyID ||
		actual.SecretAccessKey != credentials.SecretAccessKey ||
		actual.SessionToken != credentials.SessionToken ||
		actual.ForcePathStyle != credentials.ForcePathStyle ||
		actual.DisableSSL != credentials.DisableSSL ||
		actual.CACertPath != credentials.CACertPath {
		t.Fatalf("converted S3 configuration dropped fields: %#v", actual)
	}

	if actual := S3ConfigFromRemote(nil); actual != nil {
		t.Fatalf("nil credentials converted to %#v", actual)
	}
}
