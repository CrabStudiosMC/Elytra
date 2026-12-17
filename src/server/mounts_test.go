package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apex/log"
	"github.com/apex/log/handlers/memory"
	"github.com/docker/docker/api/types/container"
	dockerclient "github.com/docker/docker/client"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/events"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

// setupMountTest creates a directory to hold mount sources and points the
// configuration at it. The permissions of the directories above it are outside
// the control of the test, so they are not checked.
func setupMountTest(t *testing.T, allowed ...string) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, os.Chmod(root, 0o755))
	previous := mountPathCheckRoot
	mountPathCheckRoot = root
	t.Cleanup(func() { mountPathCheckRoot = previous })
	cfg := testConfig(t)
	for _, a := range allowed {
		cfg.AllowedMounts = append(cfg.AllowedMounts, filepath.Join(root, a))
	}
	config.Set(cfg)
	return root
}

func mkdirs(t *testing.T, root string, dirs ...string) {
	t.Helper()
	for _, d := range dirs {
		require.NoError(t, os.MkdirAll(filepath.Join(root, d), 0o755))
	}
}

func symlink(t *testing.T, target, link string) {
	t.Helper()
	require.NoError(t, os.Symlink(target, link))
}

// mountSource returns the source of the custom mount for the given path, or an
// empty string if it was not mounted.
func mountSource(t *testing.T, source string) string {
	t.Helper()
	s := testServer(t, nil)
	s.cfg.Mounts = []Mount{{Source: source, Target: "/data"}}
	mounts := s.customMounts()
	if len(mounts) == 0 {
		return ""
	}
	return mounts[0].Source
}

func TestCustomMountsRequirePathContainment(t *testing.T) {
	root := setupMountTest(t, "mnt/")
	mkdirs(t, root, "mnt/data", "mnt2/data", "mntfoo", "outside")
	// A symlink inside of the allowed mount that points outside of it.
	symlink(t, filepath.Join(root, "outside"), filepath.Join(root, "mnt", "link"))

	for _, tt := range []struct {
		source  string
		allowed bool
	}{
		{"mnt", true}, {"mnt/data", true}, {"mnt/data/../data", true},
		{"mnt2/data", false}, {"mntfoo", false}, {"mnt/../outside", false},
		{"mnt/link", false}, {"mnt/link/missing", false},
	} {
		t.Run(tt.source, func(t *testing.T) {
			got := mountSource(t, root+"/"+tt.source)
			require.Equal(t, tt.allowed, got != "")
		})
	}
}

// A source that does not exist is still passed along so that Docker refuses to
// start the server, rather than it starting without the mount.
func TestCustomMountsKeepMissingSources(t *testing.T) {
	root := setupMountTest(t, "mnt")
	mkdirs(t, root, "mnt")

	want := filepath.Join(root, "mnt", "missing", "data")
	require.Equal(t, want, mountSource(t, want))
}

// Sources beneath a directory that is writable by other users, or owned by the
// server user, are not mounted.
func TestCustomMountsRequireProtectedParentDirectories(t *testing.T) {
	for _, mode := range []os.FileMode{0o777, 0o775, 0o757} {
		t.Run(mode.String(), func(t *testing.T) {
			root := setupMountTest(t, "mnt")
			mkdirs(t, root, "mnt/shared/maps")
			require.NoError(t, os.Chmod(filepath.Join(root, "mnt", "shared"), mode))

			require.Empty(t, mountSource(t, filepath.Join(root, "mnt", "shared", "maps")))
			// The writable directory itself can still be mounted.
			require.NotEmpty(t, mountSource(t, filepath.Join(root, "mnt", "shared")))
		})
	}

	t.Run("owned by the server user", func(t *testing.T) {
		if os.Geteuid() != 0 {
			t.Skip("changing the owner of a directory requires root")
		}
		root := setupMountTest(t, "mnt")
		mkdirs(t, root, "mnt/shared/maps")
		require.NoError(t, os.Chown(filepath.Join(root, "mnt", "shared"), 12345, 12345))
		config.Update(func(c *config.Configuration) {
			c.System.User.Uid = 12345
			c.System.User.Gid = 12345
		})

		require.Empty(t, mountSource(t, filepath.Join(root, "mnt", "shared", "maps")))
	})
}

func TestCustomMountsResolveAllowedMounts(t *testing.T) {
	t.Run("symlinked allowed mount", func(t *testing.T) {
		root := setupMountTest(t, "data")
		mkdirs(t, root, "disk1/maps")
		symlink(t, filepath.Join(root, "disk1"), filepath.Join(root, "data"))

		want := filepath.Join(root, "disk1", "maps")
		require.Equal(t, want, mountSource(t, filepath.Join(root, "data", "maps")))
	})

	t.Run("allowed mount resolving to the root directory", func(t *testing.T) {
		root := setupMountTest(t, "shared")
		symlink(t, "/", filepath.Join(root, "shared"))

		require.Empty(t, mountSource(t, "/usr"))
	})

	t.Run("allowed mount beneath a writable directory", func(t *testing.T) {
		root := setupMountTest(t, "volumes/server/shared")
		mkdirs(t, root, "volumes/server", "other")
		symlink(t, filepath.Join(root, "other"), filepath.Join(root, "volumes", "server", "shared"))
		require.NoError(t, os.Chmod(filepath.Join(root, "volumes", "server"), 0o777))

		require.Empty(t, mountSource(t, filepath.Join(root, "other")))
	})
}

// Resolving the allowed mounts touches the filesystem, which can block on a
// network share that is down, so servers without mounts should not do it.
func TestCustomMountsWithoutMountsDoNotResolveAllowedMounts(t *testing.T) {
	setupMountTest(t)
	config.Update(func(c *config.Configuration) {
		c.AllowedMounts = []string{"not/absolute"}
	})
	handler := memory.New()
	logger := log.Log.(*log.Logger)
	previous := logger.Handler
	logger.Handler = handler
	t.Cleanup(func() { logger.Handler = previous })

	s := testServer(t, nil)
	if mounts := s.customMounts(); len(mounts) != 0 {
		t.Fatalf("expected no custom mounts, got %v", mounts)
	}
	for _, e := range handler.Entries {
		if strings.Contains(e.Message, "allowed mount") {
			t.Fatalf("expected allowed mounts to not be resolved, got log entry %q", e.Message)
		}
	}
}

// A skipped mount is otherwise only visible in the Elytra logs, while anything
// written to its target silently ends up inside the container.
func TestSkippedCustomMountIsReportedInConsole(t *testing.T) {
	root := setupMountTest(t, "mnt")
	mkdirs(t, root, "mnt", "outside")

	s := testServer(t, nil)
	ch := make(chan []byte, 8)
	s.Events().On(ch)
	s.cfg.Mounts = []Mount{{Source: filepath.Join(root, "outside"), Target: "/data"}}
	if mounts := s.customMounts(); len(mounts) != 0 {
		t.Fatalf("expected the mount to be skipped, got %v", mounts)
	}

	select {
	case b := <-ch:
		var e events.Event
		require.NoError(t, events.DecodeTo(b, &e))
		msg, _ := e.Data.(string)
		if e.Topic != ConsoleOutputEvent || !strings.Contains(msg, "/data") {
			t.Fatalf("expected a console message about the /data mount, got %s %q", e.Topic, msg)
		}
		if strings.Contains(msg, root) {
			t.Fatalf("expected the console message to not include host paths, got %q", msg)
		}
	case <-time.After(time.Second * 5):
		t.Fatal("expected a console message about the skipped mount")
	}
}

func TestCustomMountsRejectWritableIntermediateSymlinkParents(t *testing.T) {
	root := setupMountTest(t, "trusted/allowed")
	mkdirs(t, root, "trusted", "untrusted", "secret")
	symlink(t, filepath.Join(root, "secret"), filepath.Join(root, "untrusted", "selector"))
	symlink(t, filepath.Join(root, "untrusted", "selector"), filepath.Join(root, "trusted", "allowed"))

	// A trusted chain still resolves and can be used as an allowed mount.
	want := filepath.Join(root, "secret")
	require.Equal(t, want, mountSource(t, filepath.Join(root, "trusted", "allowed")))
	require.NoError(t, os.Chmod(filepath.Join(root, "untrusted"), 0o777))
	require.Empty(t, mountSource(t, filepath.Join(root, "trusted", "allowed")))
	require.Empty(t, mountSource(t, want))
}

func TestResolveMountPathChecksRelativeSymlinksBeforeParentTraversal(t *testing.T) {
	root := setupMountTest(t)
	mkdirs(t, root, "trusted", "untrusted/child", "safe")
	symlink(t, "../untrusted/child/../../safe", filepath.Join(root, "trusted", "link"))
	want := filepath.Join(root, "safe")
	if got, err := resolveMountPath(filepath.Join(root, "trusted", "link"), config.Get().System.User.Uid); err != nil || got != want {
		t.Fatalf("expected trusted relative link to resolve to %s, got %q: %v", want, got, err)
	}
	require.NoError(t, os.Chmod(filepath.Join(root, "untrusted"), 0o777))
	if _, err := resolveMountPath(filepath.Join(root, "trusted", "link"), config.Get().System.User.Uid); err == nil {
		t.Fatal("expected intermediate writable directory before parent traversal to be rejected")
	}
}

func TestResolveMountPathAllowsWritableSourceWithTrailingSeparatorOrDot(t *testing.T) {
	for _, suffix := range []string{"/", "/."} {
		t.Run(suffix, func(t *testing.T) {
			root := setupMountTest(t)
			mkdirs(t, root, "trusted", "volume")
			require.NoError(t, os.Chmod(filepath.Join(root, "volume"), 0o777))
			symlink(t, "../volume"+suffix, filepath.Join(root, "trusted", "link"))
			want := filepath.Join(root, "volume")
			if got, err := resolveMountPath(filepath.Join(root, "trusted", "link"), config.Get().System.User.Uid); err != nil || got != want {
				t.Fatalf("expected writable source itself to resolve to %s, got %q: %v", want, got, err)
			}
		})
	}
}

func TestEnsureMachineIDExistsRecreatesEphemeralBindSource(t *testing.T) {
	cfg := testConfig(t)
	cfg.System.MachineID.Enable = true
	cfg.System.MachineID.Directory = filepath.Join(t.TempDir(), "run", "machine-id")
	config.Set(cfg)
	s := testServer(t, nil)
	s.cfg.Uuid = uuid.NewString()
	path := filepath.Join(cfg.System.MachineID.Directory, s.ID())
	for range 2 {
		require.NoError(t, s.ensureMachineIDExists())
		contents, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, strings.ReplaceAll(s.ID(), "-", "")+"\n", string(contents))
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o644), info.Mode().Perm())
		require.NoError(t, os.Remove(path))
	}
}

// installerCreateRequest is the body of a container create call. The Config
// fields are sent at the top level and the HostConfig under its own key.
type installerCreateRequest struct {
	container.Config
	HostConfig *container.HostConfig `json:"HostConfig"`
}

// fakeInstallerDocker answers the Docker API calls made by the installer code
// path. It records the create body, fails the start call so Execute returns
// without a real container, and serves a fixed log body.
type fakeInstallerDocker struct {
	mu     sync.Mutex
	create *installerCreateRequest
	logs   string
}

func (f *fakeInstallerDocker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	switch {
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/containers/create"):
		var req installerCreateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.create = &req
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"Id":"installer-test-id","Warnings":[]}`))
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/start"):
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"message":"stopped by test after container create"}`))
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/logs"):
		_, _ = io.WriteString(w, f.logs)
	case r.Method == http.MethodDelete:
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// newInstallerTestProcess builds an installation process whose Docker client
// talks to a fake API server, with a data directory, temp directory and log
// directory that are all private to the test.
func newInstallerTestProcess(t *testing.T, fake *fakeInstallerDocker) *InstallationProcess {
	t.Helper()

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	c, err := dockerclient.NewClientWithOpts(dockerclient.WithHost(strings.Replace(srv.URL, "http://", "tcp://", 1)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	cfg := testConfig(t)
	cfg.System.TmpDirectory = t.TempDir()
	cfg.System.LogDirectory = t.TempDir()
	config.Set(cfg)

	s := testServer(t, nil)
	s.cfg.Uuid = uuid.NewString()
	s.fs, err = filesystem.New(filepath.Join(t.TempDir(), s.ID()), 0, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.fs.UnixFS().Close() })
	return &InstallationProcess{
		Server: s,
		Script: &remote.InstallationScript{
			ContainerImage: "ghcr.io/pterodactyl/installers:debian",
			Entrypoint:     "bash",
			Script:         "echo installing",
		},
		client: c,
	}
}

func TestInstallContainerIsRestricted(t *testing.T) {
	fake := &fakeInstallerDocker{}
	p := newInstallerTestProcess(t, fake)

	_, err := p.Execute()
	require.Error(t, err, "the fake daemon fails the start call on purpose")

	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.NotNil(t, fake.create, "installer never sent a container create request")
	require.NotNil(t, fake.create.HostConfig)

	hc := fake.create.HostConfig

	// The Docker client sends capabilities by their full names.
	for _, capability := range []string{"CAP_NET_RAW", "CAP_MKNOD", "CAP_SETPCAP", "CAP_SYS_CHROOT"} {
		assert.Contains(t, hc.CapDrop, capability)
	}
	assert.Contains(t, hc.SecurityOpt, "no-new-privileges")

	require.NotNil(t, hc.Resources.PidsLimit)
	assert.GreaterOrEqual(t, *hc.Resources.PidsLimit, installerPidLimit)

	for _, m := range hc.Mounts {
		if m.Target == "/mnt/install" {
			assert.True(t, m.ReadOnly, "the installation script should be mounted read-only")
			return
		}
	}
	t.Fatal("installer script mount is missing")
}

// The install log records each environment variable exactly as it was passed to
// the container.
func TestInstallLogKeepsEnvironmentValuesVerbatim(t *testing.T) {
	fake := &fakeInstallerDocker{logs: "installer output\n"}
	p := newInstallerTestProcess(t, fake)
	p.Server.cfg.EnvVars = environment.Variables{"DB_PASSWORD": "p&ss'word<1>"}

	require.NoError(t, os.MkdirAll(filepath.Join(config.Get().System.LogDirectory, "install"), 0o700))
	require.NoError(t, p.AfterExecute("installer-test-id"))

	body, err := os.ReadFile(p.GetLogPath())
	require.NoError(t, err)
	assert.Contains(t, string(body), "DB_PASSWORD=p&ss'word<1>")
}
