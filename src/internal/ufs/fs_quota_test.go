package ufs

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQuotaCanFit(t *testing.T) {
	q := NewQuota(nil, 1<<30)
	q.SetUsage(1)
	require.False(t, q.CanFit(math.MaxInt64))
	q.SetUsage(1 << 20)
	require.False(t, q.CanFit(math.MaxInt64-100))

	q.SetLimit(10)
	q.SetUsage(20)
	require.True(t, q.CanFit(-5), "a shrinking write must work even over quota")
}

func TestQuotaAddSaturates(t *testing.T) {
	q := NewQuota(nil, 0)
	q.SetUsage(math.MaxInt64 - 1)
	require.Equal(t, int64(math.MaxInt64), q.Add(10))

	q.SetUsage(5)
	require.Zero(t, q.Add(-10))
}
