package backup

import "testing"

func TestExactS3RepositoryKeyDoesNotMatchSiblingPrefix(t *testing.T) {
	root := "production/rustic/server-1"
	for _, key := range []string{
		root,
		root + "/config",
		root + "/data/aa/blob",
	} {
		if !exactS3RepositoryKey(root, key) {
			t.Fatalf("expected exact repository key match for %q", key)
		}
	}
	for _, key := range []string{
		root + "-sibling/config",
		"production/rustic/server-10/config",
		"production/rustic/server/config",
	} {
		if exactS3RepositoryKey(root, key) {
			t.Fatalf("sibling key %q matched repository root %q", key, root)
		}
	}
}

func TestNormalizeS3PurgeEndpoint(t *testing.T) {
	tests := []struct {
		name       string
		raw        string
		disableSSL bool
		endpoint   string
		secure     bool
		wantErr    bool
	}{
		{name: "AWS default", endpoint: "s3.amazonaws.com", secure: true},
		{name: "MinIO HTTP", raw: "http://minio:9000", endpoint: "minio:9000", secure: false},
		{name: "custom HTTPS", raw: "https://objects.example.test/", endpoint: "objects.example.test", secure: true},
		{name: "disable SSL", raw: "objects.example.test", disableSSL: true, endpoint: "objects.example.test", secure: false},
		{name: "reject path", raw: "https://objects.example.test/base", wantErr: true},
		{name: "reject credentials", raw: "https://user@example.test", wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			endpoint, secure, err := normalizeS3PurgeEndpoint(test.raw, test.disableSSL)
			if test.wantErr {
				if err == nil {
					t.Fatalf("normalize endpoint unexpectedly succeeded: %q", endpoint)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if endpoint != test.endpoint || secure != test.secure {
				t.Fatalf("got endpoint=%q secure=%t, want endpoint=%q secure=%t", endpoint, secure, test.endpoint, test.secure)
			}
		})
	}
}
