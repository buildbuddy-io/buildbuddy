package pebble_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/pebble"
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
	db, err := pebble.Open(rootDir, "test", &pebble.Options{})
	require.NoError(t, err)

	leaser := pebble.NewDBLeaser(db)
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
	db, err := pebble.Open(rootDir, "test", &pebble.Options{})
	require.NoError(t, err)
	defer db.Close()

	leaser := pebble.NewDBLeaser(db)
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

func TestRatchetDB(t *testing.T) {
	rootDir := testfs.MakeTempDir(t)

	// Open a new DB and write a value
	db, err := pebblev1.Open(rootDir, &pebblev1.Options{})
	require.NoError(t, err)
	require.Equal(t, pebblev1.FormatMostCompatible, db.FormatMajorVersion(), "expected db1 to be at most compatible format")
	err = db.Set([]byte("key"), []byte("value"), &pebblev1.WriteOptions{Sync: true})
	require.NoError(t, err)
	err = db.Close()
	require.NoError(t, err)

	// Re-open DB with ratcheting
	ratchetDB, err := pebble.Open(rootDir, "testing", &pebblev1.Options{FormatMajorVersion: pebblev1.FormatNewest})
	require.NoError(t, err)
	require.Equal(t, pebblev1.FormatNewest, ratchetDB.FormatMajorVersion(), "expected ratchetted db2 to be at newest format")
	val, closer, err := ratchetDB.Get([]byte("key"))
	require.NoError(t, err)
	require.Equal(t, "value", string(val), "expected value to be preserved after ratchet")
	err = closer.Close()
	require.NoError(t, err)
	err = ratchetDB.Set([]byte("key2"), []byte("value2"), &pebblev1.WriteOptions{Sync: true})
	require.NoError(t, err)
	err = ratchetDB.Close()
	require.NoError(t, err)

	// Validate a rollback is possible after ratcheting
	revertedDB, err := pebblev1.Open(rootDir, &pebblev1.Options{})
	require.NoError(t, err)
	require.Equal(t, pebblev1.FormatNewest, revertedDB.FormatMajorVersion(), "expected reverted db3 to be at newest format")

	val, closer, err = revertedDB.Get([]byte("key"))
	require.NoError(t, err)
	require.Equal(t, "value", string(val), "expected original value to be accessible after revert")
	err = closer.Close()
	require.NoError(t, err)

	val, closer, err = revertedDB.Get([]byte("key2"))
	require.NoError(t, err)
	require.Equal(t, "value2", string(val), "expected ratcheted value to be accessible after revert")
	err = closer.Close()
	require.NoError(t, err)

	err = revertedDB.Set([]byte("key3"), []byte("value3"), &pebblev1.WriteOptions{Sync: true})
	require.NoError(t, err)

	err = revertedDB.Close()
	require.NoError(t, err)
}

func TestClockProMetrics(t *testing.T) {
	// Read back several times more data than the block cache holds, so the
	// cache fills and its cold hand evicts. Memtables reserve their size from
	// the block cache, so keep them small next to it.
	const cacheSize = 8 << 20
	c := pebble.NewCacheWithShards(cacheSize, 2)
	defer c.Unref()
	require.NoError(t, c.SetMinColdTargetFraction(0.125))
	db, err := pebble.Open(testfs.MakeTempDir(t), "test", &pebble.Options{Cache: c, MemTableSize: 1 << 20})
	require.NoError(t, err)
	defer db.Close()
	val := make([]byte, 1024)
	const n = 32 << 10
	key := func(i int) []byte { return []byte(fmt.Sprintf("key-%06d", i)) }
	for i := range n {
		require.NoError(t, db.Set(key(i), val, pebble.NoSync))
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

	const cacheName = "clockpro_test"
	nameLabel := prometheus.Labels{metrics.CacheNameLabel: cacheName}
	handLabel := func(hand string) prometheus.Labels {
		return prometheus.Labels{metrics.CacheNameLabel: cacheName, metrics.BlockCacheClockHandLabel: hand}
	}
	pageLabel := func(pageType string) prometheus.Labels {
		return prometheus.Labels{metrics.CacheNameLabel: cacheName, metrics.BlockCachePageTypeLabel: pageType}
	}
	pebble.UpdateBlockCacheMetrics(cacheName, s, pebble.ClockProStats{})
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
	pebble.UpdateBlockCacheMetrics(cacheName, later, s)
	require.Equal(t, float64(s.StepsCold+5), testmetrics.CounterValueForLabels(t, metrics.PebbleCachePebbleBlockCacheClockStepsCount, handLabel("cold")))
	require.Equal(t, float64(s.ColdEvictions+3), testmetrics.CounterValueForLabels(t, metrics.PebbleCachePebbleBlockCacheClockColdEvictionsCount, nameLabel))
}
