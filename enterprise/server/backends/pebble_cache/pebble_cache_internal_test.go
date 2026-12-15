package pebble_cache

import (
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/mockgcs"
	"github.com/buildbuddy-io/buildbuddy/server/util/approxlru"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/lockmap"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	pebble "github.com/buildbuddy-io/buildbuddy/enterprise/server/util/pebblev2"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	sgpb "github.com/buildbuddy-io/buildbuddy/proto/storage"
	cpebble "github.com/cockroachdb/pebble/v2"
)

// TestGetSizeOnLocalDiskFromView asserts that the Eviction-view size
// computation the sampler uses matches getSizeOnLocalDisk on the full
// message — including the substitution of len(serialized value) for
// md.SizeVT() — for every storage type and both includeMetadata modes.
func TestGetSizeOnLocalDiskFromView(t *testing.T) {
	key := []byte("PTFOO/GR00123/abcdef1234567890")
	for name, md := range map[string]*sgpb.FileMetadata{
		"disk": {
			StorageMetadata: &sgpb.StorageMetadata{
				FileMetadata: &sgpb.StorageMetadata_FileMetadata{Filename: "/data/blobs/foo"},
			},
			StoredSizeBytes: 123_456,
			LastAccessUsec:  1_700_000_000_000_000,
		},
		"inline": {
			StorageMetadata: &sgpb.StorageMetadata{
				InlineMetadata: &sgpb.StorageMetadata_InlineMetadata{
					Data:          make([]byte, 1024),
					CreatedAtNsec: 1_700_000_000_000_000_000,
				},
			},
			StoredSizeBytes: 1024,
			LastAccessUsec:  1_700_000_000_000_000,
		},
		"gcs": {
			StorageMetadata: &sgpb.StorageMetadata{
				GcsMetadata: &sgpb.StorageMetadata_GCSMetadata{
					BlobName:           "blobs/foo",
					LastCustomTimeUsec: 1_700_000_000_000_000,
				},
			},
			StoredSizeBytes: 123_456,
			LastAccessUsec:  1_700_000_000_000_000,
		},
		"no-storage-metadata": {
			StoredSizeBytes: 7,
			LastAccessUsec:  1_700_000_000_000_000,
		},
		"empty": {},
	} {
		t.Run(name, func(t *testing.T) {
			buf, err := md.MarshalVT()
			require.NoError(t, err)
			var v sgpb.FileMetadataEvictionView
			require.NoError(t, v.UnmarshalWire(buf))
			for _, includeMetadata := range []bool{true, false} {
				want := getSizeOnLocalDisk(key, md, includeMetadata)
				got := getSizeOnLocalDiskFromView(len(key), len(buf), &v, includeMetadata)
				require.Equal(t, want, got, "includeMetadata=%v", includeMetadata)
			}
		})
	}
}

type benchVersionGetter struct{}

func (benchVersionGetter) minDatabaseVersion() filestore.PebbleKeyVersion {
	return filestore.Version5
}

const (
	// benchMinEvictionAge sits between the two atime populations newBenchEvictor
	// writes (one day old vs. fresh), so eligibleEvery alone determines which
	// rows the sampler may emit.
	benchMinEvictionAge = time.Hour

	numKeys          = 16384
	benchPartitionID = "benchpart"
)

func fileMetadata(i int, eligible bool) *sgpb.FileMetadata {
	atime := time.Now()
	if eligible {
		atime = atime.Add(-24 * time.Hour)
	}
	md := &sgpb.FileMetadata{
		FileRecord: &sgpb.FileRecord{
			Isolation: &sgpb.Isolation{
				CacheType:   rspb.CacheType_CAS,
				PartitionId: benchPartitionID,
				GroupId:     "GR0123456789012345678901234567890123456789",
			},
			Digest: &repb.Digest{
				// Real digests are uniformly distributed; the sampler's
				// random seeks depend on that (a skewed keyspace makes
				// SeekGE miss every key and the sampler spin).
				Hash:      fmt.Sprintf("%x", sha256.Sum256(fmt.Appendf(nil, "%d", i))),
				SizeBytes: 123_456,
			},
			DigestFunction: repb.DigestFunction_SHA256,
		},
		StoredSizeBytes: 123_456,
		LastAccessUsec:  atime.UnixMicro(),
		LastModifyUsec:  atime.Add(-24 * time.Hour).UnixMicro(),
	}
	switch i % 3 {
	case 0:
		md.StorageMetadata = &sgpb.StorageMetadata{
			FileMetadata: &sgpb.StorageMetadata_FileMetadata{Filename: "/data/blobs/foo"},
		}
	case 1:
		md.StorageMetadata = &sgpb.StorageMetadata{
			InlineMetadata: &sgpb.StorageMetadata_InlineMetadata{Data: make([]byte, 1024), CreatedAtNsec: 1},
		}
	case 2:
		md.StorageMetadata = &sgpb.StorageMetadata{
			GcsMetadata: &sgpb.StorageMetadata_GCSMetadata{BlobName: "blobs/foo", LastCustomTimeUsec: 1},
		}
	}
	return md
}

// newBenchEvictor builds a real partitionEvictor over an in-memory pebble DB
// populated with numKeys metadata rows (mixed disk/inline/gcs storage). Every
// eligibleEvery-th row has an atime one day old — eligible for eviction; the
// rest are fresh — filtered by benchMinEvictionAge (eligibleEvery=1: all
// eligible, eligibleEvery=0: none).
func newBenchEvictor(b *testing.B, eligibleEvery int) (*partitionEvictor, pebble.IPebbleDB) {
	b.Helper()
	db := newMemDB(b)
	fileStorer := filestore.New()
	for i := range numKeys {
		md := fileMetadata(i, eligibleEvery > 0 && i%eligibleEvery == 0)
		writeFileMetadata(b, db, fileStorer, md)
	}
	return newTestEvictor(b, fileStorer, db), db
}

func newMemDB(tb testing.TB) pebble.IPebbleDB {
	tb.Helper()
	db, err := pebble.Open("", "test", &cpebble.Options{FS: vfs.NewMem()})
	require.NoError(tb, err)
	tb.Cleanup(func() { db.Close() })
	return db
}

// writeFileMetadata stores md in db under its pebble key and returns the key
// and its raw bytes.
func writeFileMetadata(tb testing.TB, db pebble.IPebbleDB, fileStorer filestore.Store, md *sgpb.FileMetadata) (filestore.PebbleKey, []byte) {
	tb.Helper()
	key, err := fileStorer.PebbleKey(md.GetFileRecord())
	require.NoError(tb, err)
	keyBytes, err := key.Bytes(filestore.Version5)
	require.NoError(tb, err)
	buf, err := md.MarshalVT()
	require.NoError(tb, err)
	require.NoError(tb, db.Set(keyBytes, buf, cpebble.NoSync))
	return key, keyBytes
}

// newTestEvictor builds a real partitionEvictor over db for the bench
// partition. It does not start the sampler or delete workers.
func newTestEvictor(tb testing.TB, fileStorer filestore.Store, db pebble.IPebbleDB) *partitionEvictor {
	tb.Helper()
	part := disk.Partition{
		ID:                benchPartitionID,
		MaxSizeBytes:      100,
		MinEvictionAge:    new(benchMinEvictionAge),
		EvictionThreshold: new(JanitorCutoffThreshold),
	}
	evictor, err := newPartitionEvictor(
		context.Background(),
		part,
		fileStorer,
		"", /*=blobDir*/
		pebble.NewDBLeaser(db),
		lockmap.New[string](),
		&PresenceCache{},
		benchVersionGetter{},
		clockwork.NewRealClock(),
		"bench",
		true,          /*=includeMetadataSize*/
		1000,          /*=sampleBufferSize*/
		10000,         /*=samplesPerBatch*/
		5*time.Minute, /*=samplerIterRefreshPeriod*/
		20,            /*=deleteBufferSize*/
		1,             /*=numDeleteWorkers*/
	)
	require.NoError(tb, err)
	return evictor
}

// TestEvictorDeleteFileGCSBlob asserts that evicting a record backed by a GCS
// blob leaves the blob in place, whether or not the record is marked as
// shared, since other records may refer to it.
func TestEvictorDeleteFileGCSBlob(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprintf("shared=%v", shared), func(t *testing.T) {
			ctx := context.Background()
			clock := clockwork.NewFakeClock()
			gcs := mockgcs.New(clock)
			fileStorer := filestore.New(filestore.WithGCSBlobstore(gcs, "app"), filestore.WithClock(clock))
			db := newMemDB(t)

			md := fileMetadata(0, true /*=eligible*/)
			bw, err := fileStorer.BlobWriter(ctx, md.GetFileRecord())
			require.NoError(t, err)
			_, err = bw.Write([]byte("blob contents"))
			require.NoError(t, err)
			require.NoError(t, bw.Commit())
			require.NoError(t, bw.Close())
			md.StorageMetadata = bw.Metadata()
			md.StorageMetadata.GcsMetadata.Shared = shared
			blobName := md.GetStorageMetadata().GetGcsMetadata().GetBlobName()
			key, keyBytes := writeFileMetadata(t, db, fileStorer, md)

			evictor := newTestEvictor(t, fileStorer, db)
			err = evictor.deleteFile(keyBytes, key, md.GetFileRecord().GetIsolation().GetGroupId(), md.GetLastModifyUsec(), md.GetStoredSizeBytes(), md.GetStorageMetadata())
			require.NoError(t, err)

			// The record is always deleted.
			_, closer, err := db.Get(keyBytes)
			require.ErrorIs(t, err, cpebble.ErrNotFound)
			if closer != nil {
				closer.Close()
			}

			// The blob is never deleted; GCS lifecycle management cleans
			// it up.
			rc, err := gcs.Reader(ctx, blobName, 0, 0)
			require.NoError(t, err)
			require.NoError(t, rc.Close())
		})
	}
}

// BenchmarkSampleGenerator runs the real sampler goroutine end to end —
// iterator refresh, random seeks, timers, and channel sends included.
//
// "eligible" (all entries old) and "sparse-eligible" (1 in 100 old, the
// regime of a partition whose churn outpaces min_eviction_age) count
// delivered samples: b.N samples received, so sparse ns/op includes the cost
// of scanning past the ~99 filtered keys between samples. "too-recent" (no
// entries old) never delivers a sample, so it counts scanned keys instead,
// observed via the age_too_small counter.
func BenchmarkSampleGenerator(b *testing.B) {
	*log.LogLevel = "error"
	*log.IncludeShortFileName = true
	log.Configure()

	for _, tc := range []struct {
		name          string
		eligibleEvery int
	}{
		{"eligible", 1},
		{"sparse-eligible", 100},
	} {
		b.Run(tc.name, func(b *testing.B) {
			e, _ := newBenchEvictor(b, tc.eligibleEvery)
			quit := make(chan struct{})
			go e.startSampleGenerator(quit)
			// Receive one sample before timing so generator goroutine
			// startup isn't charged to the measured window.
			if _, ok := <-e.samples; !ok {
				b.Fatal("samples channel closed early")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, ok := <-e.samples; !ok {
					b.Fatal("samples channel closed early")
				}
			}
			b.StopTimer()
			close(quit)
			// samples is closed when startSampleGenerator exits, so wait for
			// that before returning and closing the DB.
			for range e.samples {
			}
		})
	}
	b.Run("too-recent", func(b *testing.B) {
		e, _ := newBenchEvictor(b, 0 /*=eligibleEvery*/)
		scanned := metrics.PebbleCacheEvictionSamples.WithLabelValues(benchPartitionID, "bench", "age_too_small")
		base := testutil.ToFloat64(scanned)
		quit := make(chan struct{})
		go e.startSampleGenerator(quit)
		b.ResetTimer()
		// b.N counts keys scanned; poll the counter since no samples are
		// ever delivered in this regime.
		for testutil.ToFloat64(scanned)-base < float64(b.N) {
			time.Sleep(time.Millisecond)
		}
		b.StopTimer()
		close(quit)
		for range e.samples {
		}
	})
}

// nowAfter returns the current time, once it is after t.
func nowAfter(t time.Time) time.Time {
	for {
		if now := time.Now(); now.After(t) {
			return now
		}
	}
}

// keyInOtherSlot returns a key whose slot in w differs from key's.
func keyInOtherSlot(w *lastWriteTracker, key string) string {
	for i := 0; ; i++ {
		k := fmt.Sprintf("other-%d", i)
		if w.slot(k) != w.slot(key) {
			return k
		}
	}
}

func TestLastWrites(t *testing.T) {
	w := newLastWriteTracker(1000)
	t0 := nowAfter(w.base)
	require.Equal(t, keyUntracked, w.check("a", t0), "before begin")
	w.begin()
	require.Equal(t, keyUntracked, w.check("a", t0), "before the horizon")
	require.Equal(t, keyUntracked, w.check("a", time.Time{}))

	t1 := nowAfter(time.Now())
	require.Equal(t, keyUnchanged, w.check("a", t1))
	w.add("a")
	require.Equal(t, keyMayHaveChanged, w.check("a", t1))
	require.Equal(t, keyUnchanged, w.check(keyInOtherSlot(w, "a"), t1))
	// A write that finished before the sample's time is in the sample.
	require.Equal(t, keyUnchanged, w.check("a", nowAfter(time.Now())))
}

func TestLastWritesStoreMax(t *testing.T) {
	var s atomic.Int64
	storeMax(&s, 5)
	require.EqualValues(t, 5, s.Load())
	storeMax(&s, 3)
	require.EqualValues(t, 5, s.Load(), "an earlier time does not hide a later one")
	storeMax(&s, 8)
	require.EqualValues(t, 8, s.Load())
}

// TestLastWritesSharedSlots checks that keys never written look changed
// about as often as the slots they share were written.
func TestLastWritesSharedSlots(t *testing.T) {
	const slots, writes, n = 1000, 100, 100_000
	w := newLastWriteTracker(slots)
	w.begin()
	t0 := nowAfter(time.Now())
	for i := range writes {
		w.add(fmt.Sprintf("written%d", i))
	}
	changed := 0
	for i := range n {
		if w.check(fmt.Sprintf("never%d", i), t0) != keyUnchanged {
			changed++
		}
	}
	want := 1 - math.Exp(-float64(writes)/slots) // about 9.5%
	require.InDelta(t, want, float64(changed)/n, 0.03)
}

func TestWriteRecordingLocker(t *testing.T) {
	var writes atomic.Pointer[lastWriteTracker]
	l := &writeRecordingLocker{Locker: lockmap.New[string](), lastWriteTracker: &writes}

	// Without a table, the locker only locks.
	unlock := l.Lock("before")
	unlock()

	w := newLastWriteTracker(1 << 20)
	writes.Store(w)
	w.begin()
	t0 := nowAfter(time.Now())

	unlock = l.RLock("read")
	unlock()
	require.Equal(t, keyUnchanged, w.check("read", t0), "a read lock records nothing")

	unlock = l.Lock("write")
	require.Equal(t, keyUnchanged, w.check("write", t0), "recorded on unlock")
	unlock()
	require.Equal(t, keyMayHaveChanged, w.check("write", t0))

	// A write that holds the lock while recording stops is still released.
	unlock = l.Lock("write")
	writes.Store(nil)
	unlock()
	unlock = l.Lock("write")
	unlock()
}

func TestRefreshBlockCacheMinColdTarget(t *testing.T) {
	const size = 8 << 20
	const shards = 2
	c := pebble.NewCacheWithShards(size, shards)
	defer c.Unref()
	p := &PebbleCache{blockCache: c}
	refresh := func(fraction float64) {
		flags.Set(t, "cache.pebble.block_cache_min_cold_target_fraction", fraction)
		p.refreshExperiments(t.Context(), nil)
	}
	// A full reservation reduces the target to one byte per shard. After
	// release it grows only as far as the configured minimum.
	resetTarget := func() int64 {
		release := c.Reserve(size)
		release()
		return c.ClockProStats().ColdTarget
	}
	p.refreshExperiments(t.Context(), nil)
	require.Equal(t, int64(shards), resetTarget())

	refresh(0.125)
	require.Equal(t, int64(size/8), c.ClockProStats().ColdTarget)
	release := c.Reserve(size / 2)
	require.Equal(t, int64(size/16), resetTarget())
	release()
	require.Equal(t, int64(size/8), c.ClockProStats().ColdTarget)

	for _, invalid := range []float64{-1, 1, math.NaN()} {
		refresh(invalid)
		require.Equal(t, int64(size/8), resetTarget(), "invalid fraction %g must preserve the previous floor", invalid)
	}
	refresh(0)
	require.Equal(t, int64(shards), resetTarget())
}

// TestRefreshEvictionLastWrites checks that the table follows
// cache.pebble.eviction_last_write_slots.
func TestRefreshEvictionLastWrites(t *testing.T) {
	ctx := t.Context()
	p := &PebbleCache{name: "refresh_test"}

	p.refreshEvictionLastWrites(ctx)
	require.Nil(t, p.lastWriteTracker.Load(), "off by default")

	flags.Set(t, "cache.pebble.eviction_last_write_slots", int64(1000))
	p.refreshEvictionLastWrites(ctx)
	w := p.lastWriteTracker.Load()
	require.NotNil(t, w)
	require.Len(t, w.slots, 1000)
	require.Equal(t, keyUnchanged, w.check("a", nowAfter(time.Now())), "started")
	p.refreshEvictionLastWrites(ctx)
	require.Same(t, w, p.lastWriteTracker.Load(), "kept while the setting is unchanged")

	flags.Set(t, "cache.pebble.eviction_last_write_slots", int64(2000))
	p.refreshEvictionLastWrites(ctx)
	w2 := p.lastWriteTracker.Load()
	require.NotSame(t, w, w2, "a new size starts a new table")
	require.Len(t, w2.slots, 2000)

	flags.Set(t, "cache.pebble.eviction_last_write_slots", int64(0))
	p.refreshEvictionLastWrites(ctx)
	require.Nil(t, p.lastWriteTracker.Load())

	flags.Set(t, "cache.pebble.eviction_last_write_slots", int64(-1))
	p.refreshEvictionLastWrites(ctx)
	require.Nil(t, p.lastWriteTracker.Load(), "negative is off")
}

// TestSamplesKeepMetadataWhileRecording checks that samples carry the
// metadata the sampler read only while last write times are recorded.
func TestSamplesKeepMetadataWhileRecording(t *testing.T) {
	db := newMemDB(t)
	fileStorer := filestore.New()
	e := newTestEvictor(t, fileStorer, db)
	var writes atomic.Pointer[lastWriteTracker]
	e.lastWritesTracker = &writes
	_, keyBytes := writeFileMetadata(t, db, fileStorer, fileMetadata(1, true /*=eligible*/))

	sampleFrom := func(validAsOf time.Time) *approxlru.Sample[*evictionKey] {
		iter, err := db.NewIter(nil)
		require.NoError(t, err)
		defer iter.Close()
		require.True(t, iter.SeekGE(keyBytes))
		var view sgpb.FileMetadataEvictionView
		require.NoError(t, view.UnmarshalWire(iter.Value()))
		timer := e.clock.NewTimer(time.Hour)
		defer timer.Stop()
		e.maybeAddToSampleChan(iter, validAsOf, &view, make(chan struct{}), timer)
		return <-e.samples
	}

	sample := sampleFrom(time.Now())
	require.Equal(t, keyBytes, sample.Key.bytes)
	require.Nil(t, sample.Key.value)
	require.True(t, sample.Key.validAsOf.IsZero())

	w := newLastWriteTracker(1000)
	writes.Store(w)
	w.begin()
	validAsOf := time.Now()
	sample = sampleFrom(validAsOf)
	value, closer, err := db.Get(keyBytes)
	require.NoError(t, err)
	defer closer.Close()
	require.Equal(t, value, sample.Key.value)
	require.Equal(t, validAsOf, sample.Key.validAsOf)
}

// TestDoEvictSkipsLookupOfUnchangedKeys checks that doEvict uses the sampled
// metadata of keys that no write touched since they were sampled, and looks
// up the others.
func TestDoEvictSkipsLookupOfUnchangedKeys(t *testing.T) {
	db := newMemDB(t)
	fileStorer := filestore.New()
	e := newTestEvictor(t, fileStorer, db)
	var writes atomic.Pointer[lastWriteTracker]
	e.lastWritesTracker = &writes
	e.locker = &writeRecordingLocker{Locker: e.locker, lastWriteTracker: &writes}
	beforeTable := time.Now()
	// Enough slots that the few keys here don't share one.
	w := newLastWriteTracker(1 << 20)
	writes.Store(w)
	w.begin()

	lookups := func(status string) float64 {
		return testutil.ToFloat64(metrics.PebbleCacheEvictionLookups.WithLabelValues(benchPartitionID, "bench", status))
	}
	allLookups := func() []float64 {
		return []float64{lookups("skipped"), lookups("changed"), lookups("untracked")}
	}
	evictions := func() float64 {
		return testutil.ToFloat64(metrics.DiskCacheNumEvictions.WithLabelValues(benchPartitionID, "bench"))
	}
	exists := func(keyBytes []byte) bool {
		_, closer, err := db.Get(keyBytes)
		if err == cpebble.ErrNotFound {
			return false
		}
		require.NoError(t, err)
		closer.Close()
		return true
	}
	// sampleOf reads the key's metadata as the sampler would.
	sampleOf := func(keyBytes []byte) *approxlru.Sample[*evictionKey] {
		validAsOf := nowAfter(time.Now())
		value, closer, err := db.Get(keyBytes)
		require.NoError(t, err)
		defer closer.Close()
		md := &sgpb.FileMetadata{}
		require.NoError(t, md.UnmarshalVT(value))
		return &approxlru.Sample[*evictionKey]{
			Key:       &evictionKey{bytes: keyBytes, value: append([]byte(nil), value...), validAsOf: validAsOf},
			SizeBytes: md.GetStoredSizeBytes(),
			Timestamp: time.UnixMicro(md.GetLastAccessUsec()),
		}
	}

	// An unchanged key is evicted without a lookup.
	_, keyBytes := writeFileMetadata(t, db, fileStorer, fileMetadata(1, true /*=eligible*/)) // inline storage
	sample := sampleOf(keyBytes)
	skipped, evicted := lookups("skipped"), evictions()
	e.doEvict(sample)
	require.Equal(t, skipped+1, lookups("skipped"))
	require.Equal(t, evicted+1, evictions())
	require.False(t, exists(keyBytes))

	// A duplicate sample of it is looked up, since the eviction wrote it,
	// and not found.
	changed, evicted := lookups("changed"), evictions()
	e.doEvict(sample)
	require.Equal(t, changed+1, lookups("changed"))
	require.Equal(t, evicted, evictions())

	// A key whose atime was updated after it was sampled is looked up and
	// kept.
	md := fileMetadata(4, true /*=eligible*/) // inline storage
	key, keyBytes := writeFileMetadata(t, db, fileStorer, md)
	sample = sampleOf(keyBytes)
	unlock := e.locker.Lock(key.LockID())
	md.LastAccessUsec += 1_000_000
	writeFileMetadata(t, db, fileStorer, md)
	unlock()
	changed, evicted = lookups("changed"), evictions()
	e.doEvict(sample)
	require.Equal(t, changed+1, lookups("changed"))
	require.Equal(t, evicted, evictions())
	require.True(t, exists(keyBytes))

	// A sample from before the table started is looked up.
	_, keyBytes = writeFileMetadata(t, db, fileStorer, fileMetadata(7, true /*=eligible*/)) // inline storage
	sample = sampleOf(keyBytes)
	sample.Key.validAsOf = beforeTable
	untracked, evicted := lookups("untracked"), evictions()
	e.doEvict(sample)
	require.Equal(t, untracked+1, lookups("untracked"))
	require.Equal(t, evicted+1, evictions())
	require.False(t, exists(keyBytes))

	// So is one taken while nothing was recorded.
	_, keyBytes = writeFileMetadata(t, db, fileStorer, fileMetadata(10, true /*=eligible*/)) // inline storage
	sample = sampleOf(keyBytes)
	sample.Key.value = nil
	before, evicted := allLookups(), evictions()
	e.doEvict(sample)
	require.Equal(t, before, allLookups())
	require.Equal(t, evicted+1, evictions())
	require.False(t, exists(keyBytes))

	// Once recording stops, every sample is looked up.
	_, keyBytes = writeFileMetadata(t, db, fileStorer, fileMetadata(13, true /*=eligible*/)) // inline storage
	sample = sampleOf(keyBytes)
	writes.Store(nil)
	before, evicted = allLookups(), evictions()
	e.doEvict(sample)
	require.Equal(t, before, allLookups())
	require.Equal(t, evicted+1, evictions())
	require.False(t, exists(keyBytes))
}
