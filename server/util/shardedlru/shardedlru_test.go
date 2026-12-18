package shardedlru_test

import (
	"fmt"
	"runtime"
	"sync/atomic"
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
	require.Equal(t, int64(0), l.Size())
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

// Mostly reads with some writes, roughly the lookaside's mix. Run with
// -test.cpu to see how contention scales with parallelism.
func BenchmarkGetAdd(b *testing.B) {
	const numKeys = 2_000_000
	keys := make([]string, numKeys)
	for i := range keys {
		// Shaped like lookaside keys: partition/blobs/<sha256>/<size>.
		keys[i] = fmt.Sprintf("default/blobs/%064x/%d", i, i)
	}
	run := func(b *testing.B, l getAdder) {
		for _, k := range keys {
			l.Add(k, k)
		}
		// Collect the previous variant's LRU so its GC doesn't land in this
		// variant's timing.
		runtime.GC()
		var seed atomic.Int64
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			i := int(seed.Add(7919))
			for pb.Next() {
				i = (i + 104729) % numKeys
				if i%10 == 0 {
					l.Add(keys[i], keys[i])
				} else {
					l.Get(keys[i])
				}
			}
		})
	}
	// A plain lru.LRU: the baseline the sharded variants must not regress.
	b.Run("bare", func(b *testing.B) {
		l, err := lru.New(config(1_000_000_000))
		require.NoError(b, err)
		run(b, l)
	})
	for _, shards := range []int{1, 4, 16, 64} {
		b.Run(fmt.Sprintf("shards=%d", shards), func(b *testing.B) {
			l, err := shardedlru.New(shards, config(1_000_000_000))
			require.NoError(b, err)
			run(b, l)
		})
	}
}

type getAdder interface {
	Get(key string) (string, bool)
	Add(key, value string) bool
}
