// Package shardedlru provides an LRU split into independently locked shards.
package shardedlru

import (
	"hash/maphash"

	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
)

// LRU routes each key to one of several lru.LRU instances, each with its own
// lock. Eviction order is tracked per shard.
type LRU[V any] struct {
	seed   maphash.Seed
	shards []lru.LRU[V]
}

// New creates numShards LRUs from cfg, each with MaxSize cfg.MaxSize/numShards.
func New[V any](numShards int, cfg *lru.Config[V]) (*LRU[V], error) {
	if numShards <= 0 {
		return nil, status.InvalidArgumentErrorf("numShards must be positive, got %d", numShards)
	}
	shardCfg := *cfg
	shardCfg.MaxSize = cfg.MaxSize / int64(numShards)
	s := &LRU[V]{seed: maphash.MakeSeed(), shards: make([]lru.LRU[V], numShards)}
	for i := range s.shards {
		l, err := lru.New(&shardCfg)
		if err != nil {
			return nil, err
		}
		s.shards[i] = l
	}
	return s, nil
}

func (s *LRU[V]) shard(key string) lru.LRU[V] {
	return s.shards[maphash.String(s.seed, key)%uint64(len(s.shards))]
}

func (s *LRU[V]) Add(key string, value V) bool { return s.shard(key).Add(key, value) }

func (s *LRU[V]) Get(key string) (V, bool) { return s.shard(key).Get(key) }

func (s *LRU[V]) Contains(key string) bool { return s.shard(key).Contains(key) }

func (s *LRU[V]) Remove(key string) bool { return s.shard(key).Remove(key) }

// Size returns the total size across all shards.
func (s *LRU[V]) Size() int64 {
	var n int64
	for _, l := range s.shards {
		n += l.Size()
	}
	return n
}

// Len returns the total number of items across all shards.
func (s *LRU[V]) Len() int {
	var n int
	for _, l := range s.shards {
		n += l.Len()
	}
	return n
}
