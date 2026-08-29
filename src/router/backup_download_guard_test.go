package router

import (
	"context"
	"testing"
	"time"
)

func TestBackupDownloadGuardUsesSafeDefaultForInvalidLimit(t *testing.T) {
	guard := newBackupDownloadGuard(0)
	if got := cap(guard.slots); got != defaultConcurrentBackupDownloads {
		t.Fatalf("guard capacity = %d, want %d", got, defaultConcurrentBackupDownloads)
	}
}

func TestBackupDownloadGuardBoundsConcurrentDownloads(t *testing.T) {
	guard := newBackupDownloadGuard(2)
	first, err := guard.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire first permit: %v", err)
	}
	defer first.Release()
	second, err := guard.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire second permit: %v", err)
	}
	defer second.Release()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if permit, err := guard.Acquire(ctx); err != context.DeadlineExceeded {
		if permit != nil {
			permit.Release()
		}
		t.Fatalf("acquire beyond capacity error = %v, want %v", err, context.DeadlineExceeded)
	}

	first.Release()
	permit, err := guard.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	permit.Release()
}

func TestBackupDownloadGuardCancellationDoesNotLeakCapacity(t *testing.T) {
	guard := newBackupDownloadGuard(1)
	held, err := guard.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire held permit: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	permit, err := guard.Acquire(ctx)
	if err != context.Canceled {
		if permit != nil {
			permit.Release()
		}
		t.Fatalf("acquire with canceled context error = %v, want %v", err, context.Canceled)
	}

	held.Release()
	permit, err = guard.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire after canceled waiter: %v", err)
	}
	permit.Release()
}

func TestBackupDownloadPermitReleaseIsIdempotent(t *testing.T) {
	guard := newBackupDownloadGuard(1)
	permit, err := guard.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire permit: %v", err)
	}
	permit.Release()
	permit.Release()

	replacement, err := guard.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire after duplicate release: %v", err)
	}
	replacement.Release()
}

func TestBackupDownloadGuardTryAcquireNeverWaits(t *testing.T) {
	guard := newBackupDownloadGuard(1)
	permit, ok := guard.TryAcquire()
	if !ok {
		t.Fatal("first try-acquire was unexpectedly rejected")
	}

	started := time.Now()
	rejected, ok := guard.TryAcquire()
	if ok || rejected != nil {
		t.Fatal("try-acquire exceeded configured capacity")
	}
	if elapsed := time.Since(started); elapsed > 100*time.Millisecond {
		t.Fatalf("try-acquire blocked for %s", elapsed)
	}

	permit.Release()
	replacement, ok := guard.TryAcquire()
	if !ok {
		t.Fatal("try-acquire did not recover capacity after release")
	}
	replacement.Release()
}
