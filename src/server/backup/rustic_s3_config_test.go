package backup

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestS3RepositoryRootHonorsPanelPrefixAndServerScope(t *testing.T) {
	const serverID = "5109824c-7d9e-456d-83c7-7c7b5c0b0822"

	root, err := s3RepositoryRoot("backups", "backups/production/custom/"+serverID, serverID)
	if err != nil {
		t.Fatalf("valid custom root rejected: %v", err)
	}
	if root != "production/custom/"+serverID {
		t.Fatalf("unexpected custom root: %q", root)
	}

	legacy, err := s3RepositoryRoot("backups", "", serverID)
	if err != nil || legacy != "rustic-repos/"+serverID {
		t.Fatalf("empty path did not retain the legacy root: root=%q err=%v", legacy, err)
	}

	for _, repositoryPath := range []string{
		"other-bucket/production/" + serverID,
		"backups/production/a-different-server",
		"backups/../" + serverID,
		"s3://backups/production/" + serverID,
		"backups\\production\\" + serverID,
	} {
		if _, err := s3RepositoryRoot("backups", repositoryPath, serverID); err == nil {
			t.Fatalf("unsafe repository path accepted: %q", repositoryPath)
		}
	}
}

func TestSelectS3RepositoryRootIsMigrationSafe(t *testing.T) {
	const configured = "custom/server"
	const legacy = "rustic-repos/server"

	tests := []struct {
		name             string
		configuredExists bool
		legacyExists     bool
		want             string
		wantErr          bool
	}{
		{name: "fresh repositories use configured root", want: configured},
		{name: "configured repository remains configured", configuredExists: true, want: configured},
		{name: "legacy repository remains legacy", legacyExists: true, want: legacy},
		{name: "split history is refused", configuredExists: true, legacyExists: true, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := selectS3RepositoryRoot(configured, legacy, tt.configuredExists, tt.legacyExists)
			if (err != nil) != tt.wantErr {
				t.Fatalf("unexpected selection error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("selected %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRusticS3EndpointHonorsDisableSSL(t *testing.T) {
	tests := []struct {
		name       string
		raw        string
		disableSSL bool
		want       string
	}{
		{name: "empty endpoint uses provider default", want: ""},
		{name: "host defaults to TLS", raw: "minio.internal:9000", want: "https://minio.internal:9000"},
		{name: "disable SSL selects HTTP", raw: "minio.internal:9000", disableSSL: true, want: "http://minio.internal:9000"},
		{name: "explicit HTTP remains HTTP", raw: "http://minio.internal:9000", want: "http://minio.internal:9000"},
		{name: "disable SSL overrides explicit HTTPS", raw: "https://minio.internal:9000", disableSSL: true, want: "http://minio.internal:9000"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := rusticS3Endpoint(tt.raw, tt.disableSSL)
			if err != nil {
				t.Fatalf("endpoint rejected: %v", err)
			}
			if got != tt.want {
				t.Fatalf("endpoint = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestS3ProfilesContainConfiguredAndLegacyRootsAndStringOptions(t *testing.T) {
	const serverID = "5109824c-7d9e-456d-83c7-7c7b5c0b0822"
	repository, err := NewS3Repository(Config{
		ServerUUID: serverID,
		Password:   "repository-password",
		BackupType: "s3",
		LocalPath:  "backups/production/custom/" + serverID,
		S3Config: &S3Config{
			Bucket:          "backups",
			Region:          "us-east-1",
			Endpoint:        "http://minio:9000",
			AccessKeyID:     "access-key",
			SecretAccessKey: "secret-key",
			SessionToken:    "temporary-token",
			ForcePathStyle:  true,
		},
	})
	if err != nil {
		t.Fatalf("failed to create repository profiles: %v", err)
	}
	defer repository.Close()

	configured := readS3TestProfile(t, filepath.Join(repository.tempDir, repository.configuredProfile+".toml"))
	legacy := readS3TestProfile(t, filepath.Join(repository.tempDir, repository.legacyProfile+".toml"))
	for needle, body := range map[string]string{
		`root = "production/custom/` + serverID + `"`: configured,
		`root = "rustic-repos/` + serverID + `"`:      legacy,
		`session_token = "temporary-token"`:           configured,
		`endpoint = "http://minio:9000"`:              configured,
		`enable_virtual_host_style = "false"`:         configured,
	} {
		if !strings.Contains(body, needle) {
			t.Fatalf("profile does not contain %q:\n%s", needle, body)
		}
	}
	if strings.Contains(configured, `enable_virtual_host_style = false`) {
		t.Fatal("OpenDAL repository option was emitted as a TOML boolean; rustic requires option values to be strings")
	}
}

func readS3TestProfile(t *testing.T, name string) string {
	t.Helper()
	info, err := os.Stat(name)
	if err != nil {
		t.Fatalf("failed to stat profile: %v", err)
	}
	if info.Mode().Perm() != SecureFileMode {
		t.Fatalf("profile mode is %o, want %o", info.Mode().Perm(), SecureFileMode)
	}
	contents, err := os.ReadFile(name)
	if err != nil {
		t.Fatalf("failed to read profile: %v", err)
	}
	return string(contents)
}

func TestS3ReadEndpointProfilesPreserveRepositoryIdentityAndOrigin(t *testing.T) {
	const serverID = "5109824c-7d9e-456d-83c7-7c7b5c0b0822"
	s3 := &S3Config{
		Bucket: "backups", Region: "us-east-1",
		Endpoint: "http://minio:9000", ReadEndpoint: "https://reader.example.test",
		AccessKeyID: "access-key", SecretAccessKey: "secret-key",
	}
	repository, err := NewS3Repository(Config{
		ServerUUID: serverID, Password: "repository-password", BackupType: "s3",
		LocalPath: "backups/production/custom/" + serverID, S3Config: s3,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	if repository.readProxy == nil {
		t.Fatal("read endpoint did not start a local proxy")
	}
	for profile, root := range map[string]string{
		repository.configuredProfile: "production/custom/" + serverID,
		repository.legacyProfile:     "rustic-repos/" + serverID,
	} {
		contents := readS3TestProfile(t, filepath.Join(repository.tempDir, profile+".toml"))
		for _, expected := range []string{
			`endpoint = "` + repository.readProxy.endpoint + `"`,
			`root = "` + root + `"`, `bucket = "backups"`,
			`enable_virtual_host_style = "false"`,
		} {
			if !strings.Contains(contents, expected) {
				t.Fatalf("missing %q from proxy profile", expected)
			}
		}
	}
	client, err := newRepositoryPurgeClient(s3)
	if err != nil {
		t.Fatal(err)
	}
	if client.EndpointURL().String() != "http://minio:9000" || s3.ForcePathStyle {
		t.Fatal("read routing changed the native S3 origin configuration")
	}
}
