package server

import (
	"context"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/server/backup"
)

type suspensionUpdateRestoreEnvironment struct {
	environment.ProcessEnvironment
	entered chan struct{}
	resume  chan struct{}
}

func (*suspensionUpdateRestoreEnvironment) State() string { return environment.ProcessRunningState }
func (e *suspensionUpdateRestoreEnvironment) WaitForStop(ctx context.Context, _ time.Duration, _ bool) error {
	close(e.entered)
	select {
	case <-e.resume:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type suspensionTestBackup struct{ backup.BackupInterface }

func (suspensionTestBackup) Identifier() string { return "backup-1" }
func (suspensionTestBackup) Restore(context.Context, io.Reader, backup.RestoreCallback) error {
	return nil
}

func TestRestorePreservesConcurrentAdministrativeSuspension(t *testing.T) {
	for _, rustic := range []bool{false, true} {
		for _, suspended := range []bool{false, true} {
			name := "legacy/unsuspend"
			if rustic {
				name = "rustic/unsuspend"
			}
			if suspended {
				name += "/suspend"
			}
			t.Run(name, func(t *testing.T) {
				s := newRestoreRecoveryTestServer(t, filepath.Join(t.TempDir(), "server"), 0, !suspended, &restoreRecoveryClient{})
				t.Cleanup(s.CtxCancel)
				env := &suspensionUpdateRestoreEnvironment{entered: make(chan struct{}), resume: make(chan struct{})}
				s.Environment = env
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				done := make(chan error, 1)
				go func() {
					if rustic {
						done <- s.RestoreRusticBackup(ctx, staticDirectoryRestore{}, nil, true, nil)
					} else {
						done <- s.RestoreBackup(suspensionTestBackup{}, nil)
					}
				}()
				select {
				case <-env.entered:
				case err := <-done:
					t.Fatalf("restore finished before its stop barrier: %v", err)
				case <-ctx.Done():
					t.Fatal("restore did not reach the stop barrier")
				}
				s.cfg.mu.RLock()
				adminSuspended := s.cfg.Suspended
				s.cfg.mu.RUnlock()
				require.Equal(t, !suspended, adminSuspended, "temporary restore protection must leave the administrative value untouched")
				s.Config().SetSuspended(suspended)
				require.True(t, s.IsSuspended(), "restoration must remain protected during an administrative unsuspension")
				close(env.resume)
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatal("restore did not finish")
				}
				require.False(t, s.IsRestoring())
				require.Equal(t, suspended, s.IsSuspended())
			})
		}
	}
}
