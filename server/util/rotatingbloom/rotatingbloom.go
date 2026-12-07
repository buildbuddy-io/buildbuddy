// Package rotatingbloom remembers recently added keys in a bounded amount of
// memory, forgetting them after one to two rotation periods.
package rotatingbloom

import (
	"sync"
	"time"

	"github.com/bits-and-blooms/bloom/v3"
	"github.com/jonboulle/clockwork"
)

type Options struct {
	// Bits and Hashes size each of the two Bloom filters.
	Bits   uint
	Hashes uint

	// Rotation is how long a key is remembered: at least one and at most two
	// rotation periods.
	Rotation time.Duration

	// Capacity is the number of new keys after which the filter rotates
	// early, which bounds the false positive rate under heavy load at the
	// cost of a shorter window.
	Capacity int

	// OnRotate, if set, is called on each rotation, with whether the filter
	// rotated early because it was full. It is not called with a lock held.
	OnRotate func(full bool)
}

// Filter is a pair of Bloom filters, the current one and the one before it.
// It is safe for concurrent use. Memory is allocated on first use.
type Filter struct {
	opts  Options
	clock clockwork.Clock

	mu        sync.Mutex
	cur, prev *bloom.BloomFilter // prev may be nil
	rotatedAt time.Time
	added     int // keys new to cur
	rotating  bool
	buf       []byte
}

func New(clock clockwork.Clock, opts Options) *Filter {
	return &Filter{opts: opts, clock: clock}
}

// TestAndAdd reports whether prefix+key was added recently, then adds it.
// False positives are possible, false negatives are not.
func (f *Filter) TestAndAdd(prefix, key string) bool {
	now := f.clock.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cur == nil {
		f.cur = bloom.New(f.opts.Bits, f.opts.Hashes)
		f.rotatedAt = now
	}
	elapsed := now.Sub(f.rotatedAt)
	if (elapsed >= f.opts.Rotation || f.added >= f.opts.Capacity) && !f.rotating {
		// Allocate the new filter outside the lock: zeroing a large filter
		// would stall every caller. Other callers keep using the old filters
		// meanwhile.
		f.rotating = true
		f.mu.Unlock()
		fresh := bloom.New(f.opts.Bits, f.opts.Hashes)
		if f.opts.OnRotate != nil {
			f.opts.OnRotate(elapsed < f.opts.Rotation)
		}
		f.mu.Lock()
		f.rotating = false
		f.cur, f.prev = fresh, f.cur
		if elapsed >= 2*f.opts.Rotation {
			f.prev = nil
		}
		f.rotatedAt = now
		f.added = 0
	}
	f.buf = append(append(f.buf[:0], prefix...), key...)
	// Evaluate both so the key is always added to cur.
	inCur := f.cur.TestAndAdd(f.buf)
	if !inCur {
		f.added++
	}
	return (f.prev != nil && f.prev.Test(f.buf)) || inCur
}
