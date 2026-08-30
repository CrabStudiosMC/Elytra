package backup

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

func TestLocalRepositoryExistsDistinguishesMissingFromInaccessible(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test helper uses a POSIX shell script")
	}
	elytraconfig.Set(&elytraconfig.Configuration{AuthenticationToken: "local-exists-test-token"})

	repositoryPath := filepath.Join(t.TempDir(), "repository")
	repository, err := NewLocalRepository(Config{
		BackupType: "local",
		LocalPath:  repositoryPath,
		Password:   "test-password",
	})
	if err != nil {
		t.Fatalf("NewLocalRepository() error = %v", err)
	}

	exists, err := repository.Exists(context.Background())
	if err != nil {
		t.Fatalf("Exists() missing repository error = %v", err)
	}
	if exists {
		t.Fatal("Exists() = true for a missing repository")
	}

	if err := os.MkdirAll(repositoryPath, 0o700); err != nil {
		t.Fatalf("MkdirAll(repository) error = %v", err)
	}
	if err := os.WriteFile(filepath.Join(repositoryPath, "config"), []byte("test"), 0o600); err != nil {
		t.Fatalf("WriteFile(config) error = %v", err)
	}

	binPath := t.TempDir()
	if err := os.WriteFile(filepath.Join(binPath, "rustic"), []byte("#!/bin/sh\nexit 17\n"), 0o700); err != nil {
		t.Fatalf("WriteFile(rustic) error = %v", err)
	}
	t.Setenv("PATH", binPath)

	exists, err = repository.Exists(context.Background())
	if err == nil {
		t.Fatal("Exists() error = nil for an inaccessible repository")
	}
	if exists {
		t.Fatal("Exists() = true for an inaccessible repository")
	}
}

func TestLocalRepositoryDestroyDurablyRemovesRepositoryDirectory(t *testing.T) {
	const serverID = "11111111-1111-4111-8111-111111111111"
	root := t.TempDir()
	setLocalDestroyTestConfig(root)
	repositoryPath := filepath.Join(root, serverID)
	if err := os.Mkdir(repositoryPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(repositoryPath, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repositoryPath, "config"), []byte("test"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repositoryPath, "nested", "pack"), []byte("test"), 0o600); err != nil {
		t.Fatal(err)
	}

	repository, err := NewLocalRepository(Config{ServerUUID: serverID, BackupType: "local", LocalPath: repositoryPath, Password: "test-password"})
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.Destroy(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(repositoryPath); !os.IsNotExist(err) {
		t.Fatalf("repository still exists after durable removal: %v", err)
	}
	if err := repository.Destroy(context.Background()); err != nil {
		t.Fatalf("idempotent destroy of an absent repository failed: %v", err)
	}
}

func TestLocalRepositoryDestroyRejectsFinalSymlinkWithoutDeletingTarget(t *testing.T) {
	const serverID = "22222222-2222-4222-8222-222222222222"
	root := t.TempDir()
	setLocalDestroyTestConfig(root)
	target := filepath.Join(t.TempDir(), "real-repository")
	link := filepath.Join(root, serverID)
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	proof := filepath.Join(target, "config")
	if err := os.WriteFile(proof, []byte("must remain"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	repository, err := NewLocalRepository(Config{ServerUUID: serverID, BackupType: "local", LocalPath: link, Password: "test-password"})
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.Destroy(context.Background()); err == nil {
		t.Fatal("Destroy() unexpectedly accepted a symlinked repository")
	}
	if _, err := os.Lstat(link); err != nil {
		t.Fatalf("repository symlink was modified after refusal: %v", err)
	}
	if contents, err := os.ReadFile(proof); err != nil || string(contents) != "must remain" {
		t.Fatalf("symlink target was modified: contents=%q err=%v", contents, err)
	}
}

func TestLocalRepositoryDestroyRejectsSymlinkedConfiguredRoot(t *testing.T) {
	const serverID = "33333333-3333-4333-8333-333333333333"
	parent := t.TempDir()
	outsideRoot := t.TempDir()
	configuredRoot := filepath.Join(parent, "repository-root")
	if err := os.Symlink(outsideRoot, configuredRoot); err != nil {
		t.Fatal(err)
	}
	setLocalDestroyTestConfig(configuredRoot)

	target := filepath.Join(outsideRoot, serverID)
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	proof := filepath.Join(target, "outside-proof")
	if err := os.WriteFile(proof, []byte("must remain"), 0o600); err != nil {
		t.Fatal(err)
	}
	repository, err := NewLocalRepository(Config{
		ServerUUID: serverID, BackupType: "local", LocalPath: filepath.Join(configuredRoot, serverID), Password: "test-password",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.Destroy(context.Background()); err == nil {
		t.Fatal("Destroy() unexpectedly followed a symlinked configured root")
	}
	if contents, err := os.ReadFile(proof); err != nil || string(contents) != "must remain" {
		t.Fatalf("symlinked root target was modified: contents=%q err=%v", contents, err)
	}
}

func TestLocalRepositoryDestroyRejectsPanelPathOutsideConfiguredRoot(t *testing.T) {
	const serverID = "44444444-4444-4444-8444-444444444444"
	setLocalDestroyTestConfig(t.TempDir())
	outside := filepath.Join(t.TempDir(), serverID)
	if err := os.Mkdir(outside, 0o700); err != nil {
		t.Fatal(err)
	}
	proof := filepath.Join(outside, "outside-proof")
	if err := os.WriteFile(proof, []byte("must remain"), 0o600); err != nil {
		t.Fatal(err)
	}
	repository, err := NewLocalRepository(Config{ServerUUID: serverID, BackupType: "local", LocalPath: outside, Password: "test-password"})
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.Destroy(context.Background()); err == nil {
		t.Fatal("Destroy() unexpectedly accepted an out-of-root Panel path")
	}
	if contents, err := os.ReadFile(proof); err != nil || string(contents) != "must remain" {
		t.Fatalf("out-of-root repository was modified: contents=%q err=%v", contents, err)
	}
}

func TestLocalRepositoryDestroyUnlinksNestedSymlinkWithoutFollowingIt(t *testing.T) {
	const serverID = "55555555-5555-4555-8555-555555555555"
	root := t.TempDir()
	setLocalDestroyTestConfig(root)
	repositoryPath := filepath.Join(root, serverID)
	if err := os.Mkdir(repositoryPath, 0o700); err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	proof := filepath.Join(outside, "outside-proof")
	if err := os.WriteFile(proof, []byte("must remain"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(repositoryPath, "pack-link")); err != nil {
		t.Fatal(err)
	}

	repository, err := NewLocalRepository(Config{ServerUUID: serverID, BackupType: "local", LocalPath: repositoryPath, Password: "test-password"})
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.Destroy(context.Background()); err != nil {
		t.Fatal(err)
	}
	if contents, err := os.ReadFile(proof); err != nil || string(contents) != "must remain" {
		t.Fatalf("nested symlink target was modified: contents=%q err=%v", contents, err)
	}
}

func setLocalDestroyTestConfig(root string) {
	cfg := &elytraconfig.Configuration{AuthenticationToken: "local-destroy-test-token"}
	cfg.System.Backups.Rustic.Local.RepositoryPath = root
	elytraconfig.Set(cfg)
}
