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
	elytraconfig.Set(&elytraconfig.Configuration{AuthenticationToken: "local-destroy-test-token"})
	parent := t.TempDir()
	repositoryPath := filepath.Join(parent, "repository")
	if err := os.Mkdir(repositoryPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repositoryPath, "config"), []byte("test"), 0o600); err != nil {
		t.Fatal(err)
	}

	repository, err := NewLocalRepository(Config{BackupType: "local", LocalPath: repositoryPath, Password: "test-password"})
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.Destroy(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(repositoryPath); !os.IsNotExist(err) {
		t.Fatalf("repository still exists after durable removal: %v", err)
	}
}

func TestLocalRepositoryDestroyRejectsFinalSymlinkWithoutDeletingTarget(t *testing.T) {
	elytraconfig.Set(&elytraconfig.Configuration{AuthenticationToken: "local-destroy-symlink-test-token"})
	parent := t.TempDir()
	target := filepath.Join(parent, "real-repository")
	link := filepath.Join(parent, "repository")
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

	repository, err := NewLocalRepository(Config{BackupType: "local", LocalPath: link, Password: "test-password"})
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
