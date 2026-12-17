package progress_test

import (
	"crypto/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/internal/progress"
)

func TestProgress(t *testing.T) {
	p := progress.NewProgress(1000)
	require.Equal(t, uint64(1000), p.Total())
	require.Zero(t, p.Written())

	data := make([]byte, 1001)
	rand.Read(data)
	_, err := p.Write(data[:100])
	require.NoError(t, err)
	require.Equal(t, uint64(100), p.Written())
	require.Equal(t, "[==                       ] 100 B / 1000 B", p.Progress(25))

	// An underestimated size must cap the bar without losing the byte count.
	_, err = p.Write(data[100:])
	require.NoError(t, err)
	require.Equal(t, uint64(1001), p.Written())
	require.Equal(t, "[=========================] 1001 B / 1000 B", p.Progress(25))
}
