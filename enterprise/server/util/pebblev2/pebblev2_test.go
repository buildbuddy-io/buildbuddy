package pebblev2_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/pebblev2"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testmetrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	pebblev1 "github.com/cockroachdb/pebble"
)

func TestCloseLeasedDB(t *testing.T) {
	rootDir := testfs.MakeTempDir(t)
	db, err := pebblev2.Open(rootDir, "test", &pebblev2.Options{})
	require.NoError(t, err)
	defer db.Close()

	leaser := pebblev2.NewDBLeaser(db)
	require.NotNil(t, leaser)

	var leaserCloseTime time.Time
	var dbReturnTime time.Time

	leasedDB, err := leaser.DB()
	require.NoError(t, err)
	require.NotNil(t, leasedDB)

	eg := errgroup.Group{}
	eg.Go(func() error {
		leaser.Close()
		leaserCloseTime = time.Now()
		return nil
	})
	time.Sleep(10 * time.Millisecond)
	eg.Go(func() error {
		leasedDB.Close()
		dbReturnTime = time.Now()
		return nil
	})

	require.NoError(t, eg.Wait())

	// DB is now closed; check that leasing fails.
	_, err = leaser.DB()
	require.True(t, status.IsUnavailableError(err), "expected Unavailable, got %v", err)

	// Check that the db lease was returned before the leaser closed
	// (even though we did these in opposite order). This is to check
	// that the serialization is working properly.
	require.Less(t, dbReturnTime, leaserCloseTime)
}

func TestConcurrentCloseLeasedDB(t *testing.T) {
	rootDir := testfs.MakeTempDir(t)
	db, err := pebblev2.Open(rootDir, "test", &pebblev2.Options{})
	require.NoError(t, err)
	defer db.Close()

	leaser := pebblev2.NewDBLeaser(db)
	handle1, err := leaser.DB()
	require.NoError(t, err)
	handle2, err := leaser.DB()
	require.NoError(t, err)

	// Close the same handle from many goroutines; only one lease should be
	// returned.
	eg := errgroup.Group{}
	for range 100 {
		eg.Go(handle1.Close)
	}
	require.NoError(t, eg.Wait())

	// handle2 is still leased, so leaser.Close must keep waiting.
	leaserClosed := make(chan struct{})
	go func() {
		leaser.Close()
		close(leaserClosed)
	}()
	select {
	case <-leaserClosed:
		require.FailNow(t, "leaser closed while a lease was still held")
	case <-time.After(100 * time.Millisecond):
	}

	require.NoError(t, handle2.Close())
	select {
	case <-leaserClosed:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "leaser did not close after all leases were returned")
	}
}

func TestOpenV1DB(t *testing.T) {
	rootDir := testfs.MakeTempDir(t)

	// Create a DB with pebble v1 at its newest format.
	v1DB, err := pebblev1.Open(rootDir, &pebblev1.Options{FormatMajorVersion: pebblev1.FormatNewest})
	require.NoError(t, err)
	require.NoError(t, v1DB.Set([]byte("key"), []byte("value"), pebblev1.Sync))
	require.NoError(t, v1DB.Close())

	// Open it with v2 without ratcheting; the format must stay at v1's
	// newest so a v1 binary can still open it.
	v2DB, err := pebblev2.Open(rootDir, "test", &pebblev2.Options{})
	require.NoError(t, err)
	require.Equal(t, pebblev2.FormatMajorVersion(pebblev1.FormatNewest), v2DB.FormatMajorVersion())
	requireValue(t, v2DB, "key", "value")
	require.NoError(t, v2DB.Set([]byte("key2"), []byte("value2"), pebblev2.Sync))
	require.NoError(t, v2DB.Close())

	// Roll back to v1 and read data written by both versions.
	v1DB, err = pebblev1.Open(rootDir, &pebblev1.Options{})
	require.NoError(t, err)
	defer v1DB.Close()
	for key, want := range map[string]string{"key": "value", "key2": "value2"} {
		val, closer, err := v1DB.Get([]byte(key))
		require.NoError(t, err)
		require.Equal(t, want, string(val))
		require.NoError(t, closer.Close())
	}
}

func TestOpenV1DBBelowMinSupportedFormat(t *testing.T) {
	rootDir := testfs.MakeTempDir(t)

	// An unset format in v1 defaults to FormatMostCompatible, which is below
	// the oldest format v2 can open.
	v1DB, err := pebblev1.Open(rootDir, &pebblev1.Options{})
	require.NoError(t, err)
	require.Equal(t, pebblev1.FormatMostCompatible, v1DB.FormatMajorVersion())
	require.NoError(t, v1DB.Close())

	_, err = pebblev2.Open(rootDir, "test", &pebblev2.Options{})
	require.ErrorContains(t, err, "no longer supported")
}

func requireValue(t *testing.T, db pebblev2.IPebbleDB, key, want string) {
	t.Helper()
	val, closer, err := db.Get([]byte(key))
	require.NoError(t, err)
	defer closer.Close()
	require.Equal(t, want, string(val))
}

func TestNewCacheWithShards(t *testing.T) {
	c := pebblev2.NewCacheWithShards(8<<20, 7)
	defer c.Unref()
	require.Equal(t, 7, c.ClockProStats().Shards)

	require.Panics(t, func() { pebblev2.NewCacheWithShards(8<<20, 0) })
	require.Panics(t, func() { pebblev2.NewCacheWithShards(8<<20, -1) })
}

func TestMinColdTargetFractionParity(t *testing.T) {
	const size = 8 << 20
	const shards = 2
	v1 := pebblev1.NewCacheWithShards(size, shards)
	defer v1.Unref()
	v2 := pebblev2.NewCacheWithShards(size, shards)
	defer v2.Unref()

	// A full reservation pushes each shard's adaptive target down to one
	// byte. Releasing it makes the configured floor observable in both DBs.
	for _, fraction := range []float64{0.0025, 0.01, 0} {
		require.NoError(t, v1.SetMinColdTargetFraction(fraction))
		require.NoError(t, v2.SetMinColdTargetFraction(fraction))
		release1 := v1.Reserve(size)
		release2 := v2.Reserve(size)
		release1()
		release2()
		want := shards * max(int64(1), int64((size/shards)*fraction))
		require.Equal(t, want, v1.ClockProStats().ColdTarget)
		require.Equal(t, want, v2.ClockProStats().ColdTarget)
	}
}

func TestClockProMetrics(t *testing.T) {
	// Read back several times more data than the block cache holds, so the
	// cache fills and its cold hand evicts. Memtables reserve their size from
	// the block cache, so keep them small next to it.
	const cacheSize = 8 << 20
	c := pebblev2.NewCacheWithShards(cacheSize, 2)
	defer c.Unref()
	require.NoError(t, c.SetMinColdTargetFraction(0.125))
	db, err := pebblev2.Open(testfs.MakeTempDir(t), "test", &pebblev2.Options{Cache: c, MemTableSize: 1 << 20})
	require.NoError(t, err)
	defer db.Close()
	val := make([]byte, 1024)
	const n = 32 << 10
	key := func(i int) []byte { return []byte(fmt.Sprintf("key-%06d", i)) }
	for i := range n {
		require.NoError(t, db.Set(key(i), val, pebblev2.NoSync))
	}
	require.NoError(t, db.Flush())
	for range 2 {
		for i := range n {
			_, closer, err := db.Get(key(i))
			require.NoError(t, err)
			require.NoError(t, closer.Close())
		}
	}

	s := c.ClockProStats()
	require.Equal(t, 2, s.Shards)
	require.Positive(t, s.ColdEvictions)
	require.GreaterOrEqual(t, s.StepsCold, s.ColdEvictions)
	require.Positive(t, s.CountTest, "evicted blocks are remembered as test pages")
	require.LessOrEqual(t, s.SizeHot+s.SizeCold, int64(cacheSize))
	// Even after the test hand expires old blocks, the target should
	// cover 1/8 of the available cache. Allow half for reservations.
	require.GreaterOrEqual(t, s.ColdTarget, int64(cacheSize/16))
	require.LessOrEqual(t, s.ColdTarget, int64(cacheSize))

	// The new counters agree with pebble's own accounting: resident size is
	// hot plus cold, and the block map holds resident and test pages.
	// Metrics and ClockProStats are separate snapshots, and background work
	// such as compactions can touch the cache between them, so compare them
	// only when the stats are the same before and after reading Metrics.
	require.Eventually(t, func() bool {
		before := c.ClockProStats()
		m := c.Metrics()
		after := c.ClockProStats()
		return before == after &&
			m.Size == after.SizeHot+after.SizeCold &&
			m.Count == after.CountHot+after.CountCold+after.CountTest
	}, 10*time.Second, 10*time.Millisecond)

	// The counters are global, so use a fresh label each run: a repeated run
	// in the same process (-test.count) must not see earlier values.
	cacheName := fmt.Sprintf("clockpro_v2_test_%d", time.Now().UnixNano())
	nameLabel := prometheus.Labels{metrics.CacheNameLabel: cacheName}
	handLabel := func(hand string) prometheus.Labels {
		return prometheus.Labels{metrics.CacheNameLabel: cacheName, metrics.BlockCacheClockHandLabel: hand}
	}
	pageLabel := func(pageType string) prometheus.Labels {
		return prometheus.Labels{metrics.CacheNameLabel: cacheName, metrics.BlockCachePageTypeLabel: pageType}
	}
	pebblev2.UpdateBlockCacheMetrics(cacheName, s, pebblev2.ClockProStats{})
	require.Equal(t, float64(s.StepsCold), testmetrics.CounterValueForLabels(t, metrics.PebbleCachePebbleBlockCacheClockStepsCount, handLabel("cold")))
	require.Equal(t, float64(s.StepsHot), testmetrics.CounterValueForLabels(t, metrics.PebbleCachePebbleBlockCacheClockStepsCount, handLabel("hot")))
	require.Equal(t, float64(s.StepsTest), testmetrics.CounterValueForLabels(t, metrics.PebbleCachePebbleBlockCacheClockStepsCount, handLabel("test")))
	require.Equal(t, float64(s.ColdEvictions), testmetrics.CounterValueForLabels(t, metrics.PebbleCachePebbleBlockCacheClockColdEvictionsCount, nameLabel))
	require.Equal(t, float64(s.SizeHot), testmetrics.GaugeValueForLabels(t, metrics.PebbleCachePebbleBlockCacheClockSizeBytes, pageLabel("hot")))
	require.Equal(t, float64(s.SizeCold), testmetrics.GaugeValueForLabels(t, metrics.PebbleCachePebbleBlockCacheClockSizeBytes, pageLabel("cold")))
	require.Equal(t, float64(s.SizeTest), testmetrics.GaugeValueForLabels(t, metrics.PebbleCachePebbleBlockCacheClockSizeBytes, pageLabel("test")))
	require.Equal(t, float64(s.CountTest), testmetrics.GaugeValueForLabels(t, metrics.PebbleCachePebbleBlockCacheClockEntries, pageLabel("test")))
	require.Equal(t, float64(s.ColdTarget), testmetrics.GaugeValueForLabels(t, metrics.PebbleCachePebbleBlockCacheClockColdTargetBytes, nameLabel))

	// Counters export the change since the previous snapshot.
	later := s
	later.StepsCold += 5
	later.ColdEvictions += 3
	pebblev2.UpdateBlockCacheMetrics(cacheName, later, s)
	require.Equal(t, float64(s.StepsCold+5), testmetrics.CounterValueForLabels(t, metrics.PebbleCachePebbleBlockCacheClockStepsCount, handLabel("cold")))
	require.Equal(t, float64(s.ColdEvictions+3), testmetrics.CounterValueForLabels(t, metrics.PebbleCachePebbleBlockCacheClockColdEvictionsCount, nameLabel))
}

func TestSSTIngest(t *testing.T) {
	ctx := context.Background()
	rootDir := testfs.MakeTempDir(t)
	dbDir := filepath.Join(rootDir, "db")
	db, err := pebblev2.Open(dbDir, "test", &pebblev2.Options{})
	require.NoError(t, err)

	// Pre-populate a key that will be overwritten by Ingest and one that stays.
	require.NoError(t, db.Set([]byte("k1"), []byte("old-1"), pebblev2.Sync))
	require.NoError(t, db.Set([]byte("keep"), []byte("stay"), pebblev2.Sync))

	sstPath := filepath.Join(rootDir, "batch.sst")
	w, err := db.NewSSTWriter(sstPath)
	require.NoError(t, err)
	defer w.Close()

	require.Equal(t, sstPath, w.Path())
	require.Equal(t, 0, w.Count())

	require.NoError(t, w.Set([]byte("k1"), []byte("new-1")))
	require.NoError(t, w.Set([]byte("k2"), []byte("val-2")))
	require.NoError(t, w.Set([]byte("k3"), []byte("")))
	require.Equal(t, 3, w.Count())
	require.NoError(t, w.Commit())

	// Close after Commit must be a no-op and keep the finalized SST intact.
	require.NoError(t, w.Close())
	_, err = os.Stat(sstPath)
	require.NoError(t, err)

	require.NoError(t, db.Ingest(ctx, []string{sstPath}))

	// Pebble consumes and removes the ingested SST file on success.
	_, err = os.Stat(sstPath)
	require.ErrorIs(t, err, os.ErrNotExist)

	requireValue(t, db, "k1", "new-1")
	requireValue(t, db, "k2", "val-2")
	requireValue(t, db, "k3", "")
	requireValue(t, db, "keep", "stay")

	// Verify durability across DB reopen.
	require.NoError(t, db.Close())
	db, err = pebblev2.Open(dbDir, "test", &pebblev2.Options{})
	require.NoError(t, err)
	defer db.Close()

	requireValue(t, db, "k1", "new-1")
	requireValue(t, db, "k2", "val-2")
	requireValue(t, db, "k3", "")
	requireValue(t, db, "keep", "stay")
}

func TestSSTIngestMultipleDisjointFiles(t *testing.T) {
	ctx := context.Background()
	rootDir := testfs.MakeTempDir(t)
	db, err := pebblev2.Open(filepath.Join(rootDir, "db"), "test", &pebblev2.Options{})
	require.NoError(t, err)
	defer db.Close()

	atimePath := filepath.Join(rootDir, "atime.sst")
	aw, err := db.NewSSTWriter(atimePath)
	require.NoError(t, err)
	defer aw.Close()
	require.NoError(t, aw.Set([]byte("\x01atidx/default/0001/c2n1-a"), nil))
	require.NoError(t, aw.Set([]byte("\x01atidx/default/0002/c2n1-b"), nil))
	require.NoError(t, aw.Commit())

	dataPath := filepath.Join(rootDir, "data.sst")
	dw, err := db.NewSSTWriter(dataPath)
	require.NoError(t, err)
	defer dw.Close()
	require.NoError(t, dw.Set([]byte("c2n1-a"), []byte("va")))
	require.NoError(t, dw.Set([]byte("c2n1-b"), []byte("vb")))
	require.NoError(t, dw.Commit())

	require.NoError(t, db.Ingest(ctx, []string{atimePath, dataPath}))

	requireValue(t, db, "\x01atidx/default/0001/c2n1-a", "")
	requireValue(t, db, "\x01atidx/default/0002/c2n1-b", "")
	requireValue(t, db, "c2n1-a", "va")
	requireValue(t, db, "c2n1-b", "vb")
}

func TestSSTWriterCloseAndErrors(t *testing.T) {
	ctx := context.Background()
	rootDir := testfs.MakeTempDir(t)
	db, err := pebblev2.Open(filepath.Join(rootDir, "db"), "test", &pebblev2.Options{})
	require.NoError(t, err)
	defer db.Close()

	// Close before Commit removes the partial SST file.
	abortPath := filepath.Join(rootDir, "abort.sst")
	w, err := db.NewSSTWriter(abortPath)
	require.NoError(t, err)
	require.NoError(t, w.Set([]byte("a"), []byte("1")))
	require.NoError(t, w.Close())
	_, err = os.Stat(abortPath)
	require.ErrorIs(t, err, os.ErrNotExist)

	// Out-of-order keys fail Set and Close cleans up.
	unorderedPath := filepath.Join(rootDir, "unordered.sst")
	uw, err := db.NewSSTWriter(unorderedPath)
	require.NoError(t, err)
	require.NoError(t, uw.Set([]byte("b"), []byte("2")))
	require.Error(t, uw.Set([]byte("a"), []byte("1")))
	_ = uw.Close()
	_, err = os.Stat(unorderedPath)
	require.ErrorIs(t, err, os.ErrNotExist)

	// Overlapping SST files are rejected by Ingest.
	p1 := filepath.Join(rootDir, "overlap1.sst")
	w1, err := db.NewSSTWriter(p1)
	require.NoError(t, err)
	require.NoError(t, w1.Set([]byte("a"), []byte("1")))
	require.NoError(t, w1.Set([]byte("c"), []byte("3")))
	require.NoError(t, w1.Commit())

	p2 := filepath.Join(rootDir, "overlap2.sst")
	w2, err := db.NewSSTWriter(p2)
	require.NoError(t, err)
	require.NoError(t, w2.Set([]byte("b"), []byte("2")))
	require.NoError(t, w2.Commit())

	require.Error(t, db.Ingest(ctx, []string{p1, p2}))
	// On error, Ingest leaves input files for the caller to clean up or retry.
	_, err = os.Stat(p1)
	require.NoError(t, err)
	_, err = os.Stat(p2)
	require.NoError(t, err)
}

func TestIngestEmptySSTRemovesFile(t *testing.T) {
	ctx := context.Background()
	rootDir := testfs.MakeTempDir(t)
	db, err := pebblev2.Open(filepath.Join(rootDir, "db"), "test", &pebblev2.Options{})
	require.NoError(t, err)
	defer db.Close()

	// Standalone empty SST is removed on Ingest success.
	emptyOnly := filepath.Join(rootDir, "empty-only.sst")
	w, err := db.NewSSTWriter(emptyOnly)
	require.NoError(t, err)
	require.NoError(t, w.Commit())
	require.NoError(t, db.Ingest(ctx, []string{emptyOnly}))
	_, err = os.Stat(emptyOnly)
	require.ErrorIs(t, err, os.ErrNotExist)

	// Empty SST mixed with a non-empty SST is also removed on Ingest success.
	emptyMixed := filepath.Join(rootDir, "empty-mixed.sst")
	ew, err := db.NewSSTWriter(emptyMixed)
	require.NoError(t, err)
	require.NoError(t, ew.Commit())

	nonEmpty := filepath.Join(rootDir, "non-empty.sst")
	nw, err := db.NewSSTWriter(nonEmpty)
	require.NoError(t, err)
	require.NoError(t, nw.Set([]byte("k1"), []byte("v1")))
	require.NoError(t, nw.Commit())

	require.NoError(t, db.Ingest(ctx, []string{emptyMixed, nonEmpty}))
	_, err = os.Stat(emptyMixed)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(nonEmpty)
	require.ErrorIs(t, err, os.ErrNotExist)
	requireValue(t, db, "k1", "v1")
}

type failingRemoveFS struct {
	pebblev2.FS
	failPath string
}

func (f *failingRemoveFS) Remove(name string) error {
	if name == f.failPath {
		return errors.New("injected remove error")
	}
	return f.FS.Remove(name)
}

func TestIngestReturnsNilWhenLeftoverRemoveFails(t *testing.T) {
	ctx := context.Background()
	rootDir := testfs.MakeTempDir(t)
	emptyPath := filepath.Join(rootDir, "empty.sst")
	nonEmptyPath := filepath.Join(rootDir, "non-empty.sst")

	fs := &failingRemoveFS{FS: pebblev2.DefaultFS, failPath: emptyPath}
	db, err := pebblev2.Open(filepath.Join(rootDir, "db"), "test", &pebblev2.Options{FS: fs})
	require.NoError(t, err)
	defer db.Close()

	ew, err := db.NewSSTWriter(emptyPath)
	require.NoError(t, err)
	require.NoError(t, ew.Commit())

	nw, err := db.NewSSTWriter(nonEmptyPath)
	require.NoError(t, err)
	require.NoError(t, nw.Set([]byte("k1"), []byte("v1")))
	require.NoError(t, nw.Commit())

	// Even when removing the elided empty SST fails, Ingest must return nil
	// because Pebble already committed the non-empty SST to the manifest.
	require.NoError(t, db.Ingest(ctx, []string{emptyPath, nonEmptyPath}))
	requireValue(t, db, "k1", "v1")
}
