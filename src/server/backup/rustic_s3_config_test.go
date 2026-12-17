package backup

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

func TestS3RepositoryScope(t *testing.T) {
	id := uuid.NewString()
	custom, legacy := "custom/"+id, "rustic-repos/"+id
	root, err := s3RepositoryRoot("backups", "backups/"+custom, id)
	require.NoError(t, err)
	require.Equal(t, custom, root)
	root, err = s3RepositoryRoot("backups", "", id)
	require.NoError(t, err)
	require.Equal(t, legacy, root)
	for _, invalid := range []string{"other/" + custom, "backups/" + uuid.NewString(), "backups/../" + id, "s3://backups/" + custom, "backups\\" + id} {
		_, err := s3RepositoryRoot("backups", invalid, id)
		require.Error(t, err, invalid)
	}
	for _, key := range []string{custom, custom + "/config", custom + "/data/aa/blob"} {
		require.True(t, exactS3RepositoryKey(custom, key), key)
	}
	for _, key := range []string{custom + "-sibling/config", custom + "0/config", custom[:len(custom)-1] + "/config"} {
		require.False(t, exactS3RepositoryKey(custom, key), key)
	}
}

func TestSelectS3RepositoryRootIsMigrationSafe(t *testing.T) {
	const custom, legacy = "custom/server", "rustic-repos/server"
	for _, tc := range []struct {
		current, previous bool
		want              string
	}{
		{false, false, custom}, {true, false, custom}, {false, true, legacy},
	} {
		got, err := selectS3RepositoryRoot(custom, legacy, tc.current, tc.previous)
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
	}
	_, err := selectS3RepositoryRoot(custom, legacy, true, true)
	require.Error(t, err, "refuse split histories")
}

func TestRusticS3RepositoryAbsenceClassification(t *testing.T) {
	for _, msg := range []string{"No repository config file found", "fatal: repository does not exist"} {
		require.True(t, rusticS3RepositoryIsAbsent(msg), msg)
	}
	for _, msg := range []string{"dial tcp: host not found", "authentication provider not found", "404 Not Found", "AccessDenied", "exit status 1"} {
		require.False(t, rusticS3RepositoryIsAbsent(msg), msg)
	}
}

func TestS3Endpoints(t *testing.T) {
	for _, tc := range []struct {
		raw        string
		disableSSL bool
		host       string
		secure     bool
		url        string
	}{
		{"", false, "s3.amazonaws.com", true, ""},
		{"store:9000", false, "store:9000", true, "https://store:9000"},
		{"store:9000", true, "store:9000", false, "http://store:9000"},
		{"http://store:9000", false, "store:9000", false, "http://store:9000"},
		{"https://store/", false, "store", true, "https://store"},
		{"https://store", true, "store", false, "http://store"},
	} {
		host, secure, err := normalizeS3PurgeEndpoint(tc.raw, tc.disableSSL)
		require.NoError(t, err)
		require.Equal(t, tc.host, host, tc.raw)
		require.Equal(t, tc.secure, secure, tc.raw)
		url, err := rusticS3Endpoint(tc.raw, tc.disableSSL)
		require.NoError(t, err)
		require.Equal(t, tc.url, url, tc.raw)
	}
	for _, invalid := range []string{"https://store/base", "https://user@store"} {
		_, _, err := normalizeS3PurgeEndpoint(invalid, false)
		require.Error(t, err)
	}
}

func TestS3Profiles(t *testing.T) {
	for _, readEndpoint := range []string{"", "https://reader.example.test"} {
		id := uuid.NewString()
		s3 := &S3Config{
			Bucket: "backups", Region: "us-east-1", Endpoint: "http://minio:9000",
			ReadEndpoint: readEndpoint, ForcePathStyle: readEndpoint == "",
			AccessKeyID: uuid.NewString(), SecretAccessKey: uuid.NewString(), SessionToken: uuid.NewString(),
		}
		repo := openTestS3(t, Config{ServerUUID: id, Password: uuid.NewString(), BackupType: "s3", LocalPath: s3.Bucket + "/custom/" + id, S3Config: s3})
		endpoint := s3.Endpoint
		if readEndpoint != "" {
			require.NotNil(t, repo.readProxy)
			endpoint = repo.readProxy.endpoint
			client, err := newRepositoryPurgeClient(s3)
			require.NoError(t, err)
			require.Equal(t, "http://minio:9000", client.EndpointURL().String())
			require.False(t, s3.ForcePathStyle)
		}
		for profile, root := range map[string]string{repo.configuredProfile: "custom/" + id, repo.legacyProfile: "rustic-repos/" + id} {
			path := filepath.Join(repo.tempDir, profile+".toml")
			info, err := os.Stat(path)
			require.NoError(t, err)
			require.Equal(t, os.FileMode(SecureFileMode), info.Mode().Perm())
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			for key, want := range map[string]string{"root": root, "endpoint": endpoint, "enable_virtual_host_style": "false", "bucket": s3.Bucket, "session_token": s3.SessionToken} {
				require.True(t, strings.Contains(string(data), key+" = \""+want+"\""), "missing or invalid %s in profile %s", key, profile)
			}
		}
	}
}

func TestCleanupRusticS3Profiles(t *testing.T) {
	base, err := resolveRusticS3ProfileBase(t.TempDir())
	require.NoError(t, err)
	cfg := &elytraconfig.Configuration{Uuid: uuid.NewString()}
	cfg.System.RootDirectory = filepath.Join(base, "state")
	// Use the real profile creator, then simulate interrupted prior sessions.
	profile := func(node *elytraconfig.Configuration, session string) string {
		t.Helper()
		dir, err := createRusticS3ProfileDirectoryAt(base, node)
		require.NoError(t, err)
		if session != rusticS3ProfileSessionID {
			path := filepath.Join(dir, rusticS3ProfileMarkerName)
			marker, err := readRusticS3ProfileMarker(path)
			require.NoError(t, err)
			marker.Session = session
			data, err := json.Marshal(marker)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, data, SecureFileMode))
		}
		return dir
	}
	active := profile(cfg, rusticS3ProfileSessionID)
	require.NoError(t, validateRusticS3ProfileDirectory(active, rusticS3ProfileOwner(cfg, base), rusticS3ProfileSessionID))
	entries, err := os.ReadDir(active)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, rusticS3ProfileMarkerName, entries[0].Name())

	stale := profile(cfg, uuid.NewString())
	for _, dir := range []string{active, stale} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "profile.toml"), []byte(uuid.NewString()), SecureFileMode))
	}
	other := &elytraconfig.Configuration{Uuid: uuid.NewString()}
	other.System.RootDirectory = cfg.System.RootDirectory
	foreign := profile(other, uuid.NewString())
	invalid := profile(cfg, "invalid-session")
	weak := profile(cfg, uuid.NewString())
	require.NoError(t, os.Chmod(filepath.Join(weak, rusticS3ProfileMarkerName), 0644))
	malformed := profile(cfg, uuid.NewString())
	require.NoError(t, os.WriteFile(filepath.Join(malformed, rusticS3ProfileMarkerName), []byte("{"), SecureFileMode))
	unmarked, err := os.MkdirTemp(base, rusticS3ProfilePrefix)
	require.NoError(t, err)
	outside := cfg.System.RootDirectory
	require.NoError(t, os.Mkdir(outside, SecureDirMode))
	link := filepath.Join(base, rusticS3ProfilePrefix+"123456")
	require.NoError(t, os.Symlink(outside, link))

	result, err := cleanupRusticS3ProfilesAt(base, cfg)
	require.NoError(t, err)
	require.Equal(t, RusticS3ProfileCleanupResult{Removed: 1, Preserved: 1, Skipped: 6}, result)
	require.NoDirExists(t, stale)
	for _, dir := range []string{active, foreign, invalid, weak, malformed, unmarked, outside} {
		require.DirExists(t, dir)
	}
	target, err := os.Readlink(link)
	require.NoError(t, err)
	require.Equal(t, outside, target)
}
