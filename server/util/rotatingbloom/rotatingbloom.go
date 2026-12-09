// Package rotatingbloom remembers recently added keys in a bounded amount of
// memory, forgetting them after one to three rotation periods.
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

	// Rotation sets how long a key is remembered: at least one rotation period
	// and less than three, since rotation only happens on a call.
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
	cur, prev *bloom.BloomFilter // prev is nil until the first rotation, and after one following two idle periods
	rotatedAt time.Time
	addCount  int // keys new to cur
	// Set while one caller allocates the next filter with mu released, so
	// that other callers don't rotate too.
	rotating bool
}

func New(clock clockwork.Clock, opts Options) *Filter {
	return &Filter{opts: opts, clock: clock}
}

// TestAndAdd reports whether key was added recently, then adds it.
// False positives are possible. False negatives are not, except for keys
// added while the filter rotates after going two periods without rotating.
func (f *Filter) TestAndAdd(key []byte) bool {
	now := f.clock.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cur == nil {
		f.cur = bloom.New(f.opts.Bits, f.opts.Hashes)
		f.rotatedAt = now
	}
	elapsed := now.Sub(f.rotatedAt)

	// Rotating the filter involves a potentially large allocation, so we do it outside the lock.
	// Other callers will see stale results for the duration of the rotation.
	if (elapsed >= f.opts.Rotation || f.addCount >= f.opts.Capacity) && !f.rotating {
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
		f.addCount = 0
	}
	// Evaluate both so the key is always added to cur.
	inCur := f.cur.TestAndAdd(key)
	if !inCur {
		f.addCount++
	}
	return (f.prev != nil && f.prev.Test(key)) || inCur
}
