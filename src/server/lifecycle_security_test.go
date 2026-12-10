package server

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProtectedStatesDisconnectFileSessions(t *testing.T) {
	for name, set := range map[string]func(*Server, bool){
		"installation": (*Server).SetInstalling,
		"transfer":     (*Server).SetTransferring,
		"restore":      (*Server).SetRestoring,
	} {
		t.Run(name, func(t *testing.T) {
			s, err := New(nil)
			require.NoError(t, err)
			session := s.Sftp().Context("user")
			require.False(t, s.IsInProtectedState())
			set(s, true)
			require.True(t, s.IsInProtectedState())
			require.Error(t, session.Err())
			set(s, false)
			require.False(t, s.IsInProtectedState())
			require.NoError(t, s.Sftp().Context("user").Err())
		})
	}
}

func TestTransferAdmissionIsExclusive(t *testing.T) {
	s, err := New(nil)
	require.NoError(t, err)
	var admitted atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.StartTransferring(); err == nil {
				admitted.Add(1)
			} else if !errors.Is(err, ErrServerIsTransferring) {
				t.Errorf("unexpected transfer admission error: %v", err)
			}
		}()
	}
	wg.Wait()
	require.EqualValues(t, 1, admitted.Load())
	s.SetTransferring(false)
	require.NoError(t, s.StartTransferring())
}

func TestTransferAdmissionRejectsProtectedOperations(t *testing.T) {
	s, err := New(nil)
	require.NoError(t, err)
	s.SetInstalling(true)
	require.ErrorIs(t, s.StartTransferring(), ErrServerIsInstalling)
	s.SetInstalling(false)
	s.SetRestoring(true)
	require.ErrorIs(t, s.StartTransferring(), ErrServerIsRestoring)
	s.SetRestoring(false)
	require.NoError(t, s.StartTransferring())
}

func TestRestoreDoesNotClearAdministrativeSuspension(t *testing.T) {
	s, err := New(nil)
	require.NoError(t, err)
	s.SetRestoring(true)
	require.True(t, s.IsSuspended())
	s.Config().SetSuspended(true)
	s.SetRestoring(false)
	require.True(t, s.IsSuspended())
	s.Config().SetSuspended(false)
	require.False(t, s.IsSuspended())
}
