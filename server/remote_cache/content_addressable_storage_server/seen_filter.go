package content_addressable_storage_server

import (
	"sync"
	"time"

	"github.com/cespare/xxhash/v2"
)

const (
	seenFilterBits     = 1 << 25 // 4 MiB per filter
	seenFilterHashes   = 4
	seenFilterRotation = 30 * time.Minute
)

// seenFilter remembers keys added in the last one to two rotation periods,
// using two Bloom filters. False positives only admit a tree cache write
// early.
type seenFilter struct {
	mu        sync.Mutex
	cur, prev []uint64
	rotatedAt time.Time
}

// checkAndAdd reports whether key was added before, then adds it.
func (f *seenFilter) checkAndAdd(now time.Time, key string) bool {
	h := xxhash.Sum64String(key)
	h1, h2 := h&0xffffffff, h>>32|1

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cur == nil {
		f.cur = make([]uint64, seenFilterBits/64)
		f.prev = make([]uint64, seenFilterBits/64)
		f.rotatedAt = now
	}
	if elapsed := now.Sub(f.rotatedAt); elapsed >= seenFilterRotation {
		f.cur, f.prev = f.prev, f.cur
		clear(f.cur)
		if elapsed >= 2*seenFilterRotation {
			clear(f.prev)
		}
		f.rotatedAt = now
	}

	inCur, inPrev := true, true
	for i := range uint64(seenFilterHashes) {
		bit := (h1 + i*h2) % seenFilterBits
		word, mask := bit/64, uint64(1)<<(bit%64)
		inCur = inCur && f.cur[word]&mask != 0
		inPrev = inPrev && f.prev[word]&mask != 0
		f.cur[word] |= mask
	}
	return inCur || inPrev
}
