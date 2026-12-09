package shardedlru_test

import (
	"fmt"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/shardedlru"
	"github.com/stretchr/testify/require"
)

func config(maxSize int64) *lru.Config[string] {
	return &lru.Config[string]{
		MaxSize:    maxSize,
		SizeFn:     func(v string) int64 { return int64(len(v)) },
		ThreadSafe: true,
	}
}

func TestNewRejectsNonPositiveShards(t *testing.T) {
	for _, n := range []int{0, -1} {
		_, err := shardedlru.New(n, config(100))
		require.Error(t, err, "numShards=%d", n)
	}
}

func TestRouting(t *testing.T) {
	l, err := shardedlru.New(8, config(1_000_000))
	require.NoError(t, err)

	const n = 100
	for i := range n {
		require.True(t, l.Add(fmt.Sprintf("k%d", i), "v"))
	}
	require.Equal(t, n, l.Len())
	for i := range n {
		k := fmt.Sprintf("k%d", i)
		require.True(t, l.Contains(k))
		v, ok := l.Get(k)
		require.True(t, ok)
		require.Equal(t, "v", v)
	}
	for i := range n {
		k := fmt.Sprintf("k%d", i)
		require.True(t, l.Remove(k))
		require.False(t, l.Contains(k))
		_, ok := l.Get(k)
		require.False(t, ok)
	}
	require.Equal(t, 0, l.Len())
}

func TestSizeNeverExceedsBudget(t *testing.T) {
	const maxSize = 400
	l, err := shardedlru.New(4, config(maxSize))
	require.NoError(t, err)

	for i := range 10_000 {
		l.Add(fmt.Sprintf("k%d", i), "0123456789")
		require.LessOrEqual(t, l.Size(), int64(maxSize))
	}
	require.Greater(t, l.Size(), int64(0))
}

func TestNewFailsWhenShardSizeIsZero(t *testing.T) {
	_, err := shardedlru.New(8, config(4))
	require.Error(t, err)
}
