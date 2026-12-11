package pebble_cache_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/backends/kms"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/backends/pebble_cache"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/crypter_service"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/keys"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/proxy_util"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/mockgcs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testdigest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testmetrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/compression"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/ioutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/docker/go-units"
	"github.com/jonboulle/clockwork"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/memprovider"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"

	enpb "github.com/buildbuddy-io/buildbuddy/proto/encryption"
	refpb "github.com/buildbuddy-io/buildbuddy/proto/reference"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	sgpb "github.com/buildbuddy-io/buildbuddy/proto/storage"
	pebblev1 "github.com/cockroachdb/pebble"
)

var (
	emptyUserMap   = testauth.TestUsers()
	randomSeedOnce sync.Once
	randomGen      *digest.Generator
)

func getAnonContext(t testing.TB, env environment.Env) context.Context {
	ctx, err := prefix.AttachUserPrefixToContext(context.Background(), env.GetAuthenticator())
	require.NoError(t, err)
	return ctx
}

func TestSetOptionDefaults(t *testing.T) {
	// Test sets all fields for empty Options
	opts := &pebble_cache.Options{}
	pebble_cache.SetOptionDefaults(opts)
	require.Equal(t, pebble_cache.DefaultMaxSizeBytes, opts.MaxSizeBytes)
	require.Equal(t, pebble_cache.DefaultBlockCacheSizeBytes, opts.BlockCacheSizeBytes)
	require.Equal(t, pebble_cache.DefaultMaxInlineFileSizeBytes, opts.MaxInlineFileSizeBytes)
	require.Equal(t, pebble_cache.DefaultMinEvictionAge/2, *opts.AtimeUpdateThreshold)
	require.Equal(t, &pebble_cache.DefaultAtimeBufferSize, opts.AtimeBufferSize)
	require.Equal(t, &pebble_cache.DefaultMinEvictionAge, opts.MinEvictionAge)

	// Test does not overwrite fields that are explicitly set
	atimeUpdateThreshold := time.Duration(10)
	atimeBufferSize := 20
	minEvictionAge := time.Duration(30)
	opts = &pebble_cache.Options{
		MaxSizeBytes:           1,
		BlockCacheSizeBytes:    2,
		MaxInlineFileSizeBytes: 3,
		AtimeUpdateThreshold:   &atimeUpdateThreshold,
		AtimeBufferSize:        &atimeBufferSize,
		MinEvictionAge:         &minEvictionAge,
	}
	pebble_cache.SetOptionDefaults(opts)
	require.Equal(t, int64(1), opts.MaxSizeBytes)
	require.Equal(t, int64(2), opts.BlockCacheSizeBytes)
	require.Equal(t, int64(3), opts.MaxInlineFileSizeBytes)
	require.Equal(t, &atimeUpdateThreshold, opts.AtimeUpdateThreshold)
	require.Equal(t, &atimeBufferSize, opts.AtimeBufferSize)
	require.Equal(t, &minEvictionAge, opts.MinEvictionAge)

	// Test mix of set and unset fields
	opts = &pebble_cache.Options{
		MaxSizeBytes:         1,
		AtimeUpdateThreshold: &atimeUpdateThreshold,
	}
	pebble_cache.SetOptionDefaults(opts)
	require.Equal(t, int64(1), opts.MaxSizeBytes)
	require.Equal(t, &atimeUpdateThreshold, opts.AtimeUpdateThreshold)
	require.Equal(t, pebble_cache.DefaultBlockCacheSizeBytes, opts.BlockCacheSizeBytes)
	require.Equal(t, pebble_cache.DefaultMaxInlineFileSizeBytes, opts.MaxInlineFileSizeBytes)
	require.Equal(t, &pebble_cache.DefaultAtimeBufferSize, opts.AtimeBufferSize)
	require.Equal(t, &pebble_cache.DefaultMinEvictionAge, opts.MinEvictionAge)

	// Test does not overwrite fields that are explicitly and validly set to 0
	atimeUpdateThreshold = time.Duration(0)
	atimeBufferSize = 0
	minEvictionAge = time.Duration(0)
	opts = &pebble_cache.Options{
		AtimeUpdateThreshold: &atimeUpdateThreshold,
		AtimeBufferSize:      &atimeBufferSize,
		MinEvictionAge:       &minEvictionAge,
	}
	pebble_cache.SetOptionDefaults(opts)
	require.Equal(t, &atimeUpdateThreshold, opts.AtimeUpdateThreshold)
	require.Equal(t, &atimeBufferSize, opts.AtimeBufferSize)
	require.Equal(t, &minEvictionAge, opts.MinEvictionAge)
}

func TestSetOptionDefaults_AtimeUpdateThreshold(t *testing.T) {
	for _, tc := range []struct {
		name           string
		threshold      *time.Duration
		minEvictionAge *time.Duration
		partitions     []disk.Partition
		want           time.Duration
	}{
		{
			name:           "derived from the cache-wide min eviction age",
			minEvictionAge: new(6 * time.Hour),
			want:           3 * time.Hour,
		},
		{
			name:           "derived from the smallest partition override",
			minEvictionAge: new(6 * time.Hour),
			partitions: []disk.Partition{
				{ID: pebble_cache.DefaultPartitionID, MaxSizeBytes: 1},
				{ID: "a", MaxSizeBytes: 1, MinEvictionAge: new(time.Hour)},
				{ID: "b", MaxSizeBytes: 1, MinEvictionAge: new(4 * time.Hour)},
			},
			want: 30 * time.Minute,
		},
		{
			name:           "cache-wide min eviction age is ignored when every partition overrides it",
			minEvictionAge: new(time.Hour),
			partitions: []disk.Partition{
				{ID: pebble_cache.DefaultPartitionID, MaxSizeBytes: 1, MinEvictionAge: new(2 * time.Hour)},
				{ID: "a", MaxSizeBytes: 1, MinEvictionAge: new(4 * time.Hour)},
			},
			want: time.Hour,
		},
		{
			name:           "negative threshold is derived like unset",
			threshold:      new(time.Duration(-1)),
			minEvictionAge: new(6 * time.Hour),
			want:           3 * time.Hour,
		},
		{
			name:           "zero min eviction age falls back to the fixed default",
			minEvictionAge: new(time.Duration(0)),
			want:           pebble_cache.DefaultAtimeUpdateThreshold,
		},
		{
			name:           "zero-age partition does not mask a positive partition age",
			minEvictionAge: new(6 * time.Hour),
			partitions: []disk.Partition{
				{ID: pebble_cache.DefaultPartitionID, MaxSizeBytes: 1, MinEvictionAge: new(time.Duration(0))},
				{ID: "a", MaxSizeBytes: 1, MinEvictionAge: new(5 * time.Minute)},
			},
			want: 150 * time.Second,
		},
		{
			name:           "explicit zero threshold is kept",
			threshold:      new(time.Duration(0)),
			minEvictionAge: new(6 * time.Hour),
			want:           0,
		},
		{
			name:           "explicit threshold above half the min eviction age is kept",
			threshold:      new(3 * time.Hour),
			minEvictionAge: new(4 * time.Hour),
			want:           3 * time.Hour,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := &pebble_cache.Options{
				AtimeUpdateThreshold: tc.threshold,
				MinEvictionAge:       tc.minEvictionAge,
				Partitions:           tc.partitions,
			}
			pebble_cache.SetOptionDefaults(opts)
			got := *opts.AtimeUpdateThreshold
			require.Equal(t, tc.want, got)
		})
	}
}

func TestIsolation(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	maxSizeBytes := int64(1_000_000_000) // 1GB

	type params struct {
		desc                   string
		testDataSizeBytes      int64
		maxInlineFileSizeBytes int64
	}

	testParams := []params{
		{
			desc:                   "file is written inline",
			testDataSizeBytes:      100,
			maxInlineFileSizeBytes: 1,
		},
		{
			desc:                   "file is written on disk",
			testDataSizeBytes:      1000,
			maxInlineFileSizeBytes: 100,
		},
	}
	type test struct {
		desc           string
		cacheType1     rspb.CacheType
		cacheType2     rspb.CacheType
		instanceName1  string
		instanceName2  string
		shouldBeShared bool
	}
	tests := []test{
		{ // caches with the same isolation are shared.
			cacheType1:     rspb.CacheType_CAS,
			instanceName1:  "remoteInstanceName",
			cacheType2:     rspb.CacheType_CAS,
			instanceName2:  "remoteInstanceName",
			shouldBeShared: true,
		},
		{ // action caches with the same isolation are shared.
			cacheType1:     rspb.CacheType_AC,
			instanceName1:  "remoteInstanceName",
			cacheType2:     rspb.CacheType_AC,
			instanceName2:  "remoteInstanceName",
			shouldBeShared: true,
		},
		{ // CAS caches with different remote instance names are shared.
			cacheType1:     rspb.CacheType_CAS,
			instanceName1:  "remoteInstanceName",
			cacheType2:     rspb.CacheType_CAS,
			instanceName2:  "otherInstanceName",
			shouldBeShared: true,
		},
		{ // Action caches with different remote instance names are not shared.
			cacheType1:     rspb.CacheType_AC,
			instanceName1:  "remoteInstanceName",
			cacheType2:     rspb.CacheType_AC,
			instanceName2:  "otherInstanceName",
			shouldBeShared: false,
		},
		{ // CAS and Action caches are not shared.
			cacheType1:     rspb.CacheType_CAS,
			instanceName1:  "remoteInstanceName",
			cacheType2:     rspb.CacheType_AC,
			instanceName2:  "remoteInstanceName",
			shouldBeShared: false,
		},
	}

	for _, tp := range testParams {
		options := &pebble_cache.Options{
			RootDirectory:          testfs.MakeTempDir(t),
			MaxSizeBytes:           maxSizeBytes,
			MaxInlineFileSizeBytes: tp.maxInlineFileSizeBytes,
		}
		pc, err := pebble_cache.NewPebbleCache(te, options)
		require.NoError(t, err)
		err = pc.Start()
		require.NoError(t, err)
		defer pc.Stop()
		for _, test := range tests {
			t.Run(fmt.Sprintf("%s(%s)", test.desc, tp.desc), func(t *testing.T) {
				r1, buf := testdigest.NewRandomResourceAndBuf(t, 100, test.cacheType1, test.instanceName1)
				// Set() the bytes in cache1.
				err = pc.Set(ctx, r1, buf)
				require.NoError(t, err)

				r2 := r1.CloneVT()
				r2.InstanceName = test.instanceName2
				r2.CacheType = test.cacheType2

				contains, err := pc.Contains(ctx, r2)
				require.NoError(t, err)
				require.Equal(t, test.shouldBeShared, contains)

				// Get() the bytes from cache2.
				rbuf, err := pc.Get(ctx, r2)
				if test.shouldBeShared {
					// if the caches should be shared but there was an error
					// getting the digest: fail.
					require.NoError(t, err, "Error getting %q from cache: %s", r2.GetDigest().GetHash(), err)

					// Compute a digest for the bytes returned.
					d2, err := digest.Compute(bytes.NewReader(rbuf), repb.DigestFunction_SHA256)
					require.NoError(t, err, "Error computing digest: %s", err)

					require.Equal(t, r1.GetDigest().GetHash(), d2.GetHash())

				} else {
					// if the caches should *not* be shared but there was
					// no error getting the digest: fail.
					require.ErrorContains(t, err, "not found", "Got %q from cache, but should have been isolated.", r2.GetDigest().GetHash())
				}
			})
		}
	}
}

func TestGetSet(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	maxSizeBytes := int64(1_000_000_000) // 1GB

	testSizes := []int64{
		1, 10, 100, 256, 512, 1000, 1024, 2 * 1024, 10000, 1000000,
	}
	options := &pebble_cache.Options{
		RootDirectory:          testfs.MakeTempDir(t),
		MaxSizeBytes:           maxSizeBytes,
		MaxInlineFileSizeBytes: 100,
	}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	require.NoError(t, err)
	err = pc.Start()
	require.NoError(t, err)
	defer pc.Stop()
	for _, testSize := range testSizes {
		desc := fmt.Sprintf("test size: %d", testSize)
		t.Run(desc, func(t *testing.T) {
			r, buf := testdigest.RandomCASResourceBuf(t, testSize)
			// Set() the bytes in the cache.
			err := pc.Set(ctx, r, buf)
			require.NoError(t, err, "Error setting %q in cache: %s", r.GetDigest().GetHash(), err)

			// Get() the bytes from the cache.
			rbuf, err := pc.Get(ctx, r)
			require.NoError(t, err, "Error getting %q from cache: %s", r.GetDigest().GetHash(), err)

			// Compute a digest for the bytes returned.
			d2, err := digest.Compute(bytes.NewReader(rbuf), r.GetDigestFunction())
			require.NoError(t, err)
			require.Equal(t, r.GetDigest().GetHash(), d2.GetHash())
		})
	}
}

func TestBlockCacheShards(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	options := &pebble_cache.Options{
		RootDirectory:       testfs.MakeTempDir(t),
		MaxSizeBytes:        1_000_000_000,
		BlockCacheSizeBytes: 64 << 20,
		BlockCacheShards:    7,
	}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	require.NoError(t, err)
	require.NoError(t, pc.Start())
	defer pc.Stop()

	r, buf := testdigest.RandomCASResourceBuf(t, 1000)
	require.NoError(t, pc.Set(ctx, r, buf))
	rbuf, err := pc.Get(ctx, r)
	require.NoError(t, err)
	require.Equal(t, buf, rbuf)
}

func TestPresenceCache(t *testing.T) {
	// The default configuration enables the presence cache without overrides.
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	clock := clockwork.NewFakeClock()

	const cacheName = "presence_test"
	options := &pebble_cache.Options{
		Name:                   cacheName,
		Clock:                  clock,
		RootDirectory:          testfs.MakeTempDir(t),
		MaxSizeBytes:           int64(1_000_000_000),
		MaxInlineFileSizeBytes: 100,
	}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	require.NoError(t, err)
	require.NoError(t, pc.Start())
	defer pc.Stop()

	// Use an extern-sized blob so it has a real backing file + metadata.
	r, buf := testdigest.RandomCASResourceBuf(t, 1000)
	require.NoError(t, pc.Set(ctx, r, buf))

	hitCtr := metrics.LRULookupCount.WithLabelValues("pebble_cache_"+cacheName+"_presence_cache", "contains", metrics.HitStatusLabel)

	// Only FindMissing populates the presence cache, so the first call after
	// the write does the real lookup (a miss) and records the digest present.
	hitsBefore := testutil.ToFloat64(hitCtr)
	missing, err := pc.FindMissing(ctx, []*rspb.ResourceName{r})
	require.NoError(t, err)
	require.Empty(t, missing, "digest should be present")
	require.Equal(t, hitsBefore, testutil.ToFloat64(hitCtr), "first FindMissing should not be a presence-cache hit")

	// The second FindMissing is served from the presence cache.
	missing, err = pc.FindMissing(ctx, []*rspb.ResourceName{r})
	require.NoError(t, err)
	require.Empty(t, missing, "digest should be present")
	require.Greater(t, testutil.ToFloat64(hitCtr), hitsBefore, "repeat FindMissing should hit the presence cache")

	// After the default one-minute TTL, FindMissing must consult Pebble again
	// so repeated presence checks do not indefinitely skip access-time updates.
	clock.Advance(time.Minute)
	hitsBefore = testutil.ToFloat64(hitCtr)
	missing, err = pc.FindMissing(ctx, []*rspb.ResourceName{r})
	require.NoError(t, err)
	require.Empty(t, missing)
	require.Equal(t, hitsBefore, testutil.ToFloat64(hitCtr), "expired entries must not be presence-cache hits")

	// Deleting the blob must invalidate the presence cache; otherwise FindMissing
	// would wrongly report it present (data loss).
	require.NoError(t, pc.Delete(ctx, r))
	missing, err = pc.FindMissing(ctx, []*rspb.ResourceName{r})
	require.NoError(t, err)
	require.Equal(t, []*repb.Digest{r.GetDigest()}, missing, "deleted digest must be reported missing")
}

func randomPebbleKey(t *testing.T) filestore.PebbleKey {
	rn, _ := testdigest.RandomCASResourceBuf(t, 1000)
	fr := &sgpb.FileRecord{
		Isolation:      &sgpb.Isolation{CacheType: rspb.CacheType_CAS, PartitionId: "default"},
		Digest:         rn.GetDigest(),
		DigestFunction: repb.DigestFunction_SHA256,
	}
	key, err := filestore.New().PebbleKey(fr)
	require.NoError(t, err)
	return key
}

func TestPresenceCache_SetConfig(t *testing.T) {
	flags.Set(t, "cache.pebble.presence_cache.max_entries", int64(0))
	c, err := pebble_cache.NewPresenceCache("test", filestore.Version5, clockwork.NewFakeClock())
	require.NoError(t, err)
	require.False(t, c.IsEnabled())
	k1 := randomPebbleKey(t)

	// Adds are gated off while disabled.
	c.Add(k1)
	require.False(t, c.Contains(k1))

	// Enabling makes the cache active; a key can be added and found.
	c.SetConfig(pebble_cache.PresenceCacheConfig{MaxEntries: 10, TTL: "1m"})
	require.True(t, c.IsEnabled())
	c.Add(k1)
	require.True(t, c.Contains(k1))

	// Disabling gates the cache off and purges it.
	c.SetConfig(pebble_cache.PresenceCacheConfig{MaxEntries: 0, TTL: "1m"})
	require.False(t, c.IsEnabled())
	require.False(t, c.Contains(k1))

	// A re-enabled cache must start clean: entries from before the disable (or
	// a straggler add racing it) must not survive, because deletes don't
	// invalidate a disabled cache.
	c.SetConfig(pebble_cache.PresenceCacheConfig{MaxEntries: 10, TTL: "1m"})
	require.True(t, c.IsEnabled())
	require.False(t, c.Contains(k1), "re-enable must start with an empty cache")
}

func TestPresenceCache_Resize(t *testing.T) {
	flags.Set(t, "cache.pebble.presence_cache.max_entries", int64(1_000_000))
	c, err := pebble_cache.NewPresenceCache("test", filestore.Version5, clockwork.NewFakeClock())
	require.NoError(t, err)
	c.SetConfig(pebble_cache.PresenceCacheConfig{MaxEntries: 2, TTL: "1m"})

	ka, kb, kc := randomPebbleKey(t), randomPebbleKey(t), randomPebbleKey(t)
	c.Add(ka)
	c.Add(kb)
	c.Add(kc) // exceeds the max of 2 -> least-recently-used "a" is evicted.
	require.False(t, c.Contains(ka))
	require.True(t, c.Contains(kb))
	require.True(t, c.Contains(kc))

	// Shrinking the max evicts down to fit.
	c.SetConfig(pebble_cache.PresenceCacheConfig{MaxEntries: 1, TTL: "1m"})
	require.True(t, c.IsEnabled())
	remaining := 0
	for _, k := range []filestore.PebbleKey{ka, kb, kc} {
		if c.Contains(k) {
			remaining++
		}
	}
	require.Equal(t, 1, remaining)
}

func TestPresenceCache_TTLChange(t *testing.T) {
	flags.Set(t, "cache.pebble.presence_cache.max_entries", int64(10))
	flags.Set(t, "cache.pebble.presence_cache.ttl", time.Minute)
	c, err := pebble_cache.NewPresenceCache("test", filestore.Version5, clockwork.NewFakeClock())
	require.NoError(t, err)
	k1 := randomPebbleKey(t)

	// A TTL change purges: the new TTL only applies to new inserts, so existing
	// entries are flushed rather than left with mixed expiries.
	c.Add(k1)
	c.SetConfig(pebble_cache.PresenceCacheConfig{MaxEntries: 10, TTL: "2m"})
	require.False(t, c.Contains(k1))

	// An unchanged TTL does not purge.
	c.Add(k1)
	c.SetConfig(pebble_cache.PresenceCacheConfig{MaxEntries: 10, TTL: "2m"})
	require.True(t, c.Contains(k1))
}

func TestPresenceCache_ExperimentConfig(t *testing.T) {
	// The static flag leaves the presence cache disabled (max_entries=0); the
	// experiment object turns it on at runtime with a positive max_entries and
	// its own TTL (a duration string in the JSON).
	flags.Set(t, "cache.pebble.presence_cache.max_entries", int64(0))
	testProvider := memprovider.NewInMemoryProvider(map[string]memprovider.InMemoryFlag{
		pebble_cache.PresenceCacheConfigExperiment: {
			State:          memprovider.Enabled,
			DefaultVariant: "on",
			Variants: map[string]any{"on": map[string]any{
				"max_entries": 1000,
				"ttl":         "2m",
			}},
		},
	})
	require.NoError(t, openfeature.SetProviderAndWait(testProvider))
	fp, err := experiments.NewFlagProvider("test")
	require.NoError(t, err)

	te := testenv.GetTestEnv(t)
	te.SetExperimentFlagProvider(fp)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	const cacheName = "presence_experiment_test"
	pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{
		Name:                   cacheName,
		RootDirectory:          testfs.MakeTempDir(t),
		MaxSizeBytes:           int64(1_000_000_000),
		MaxInlineFileSizeBytes: 100,
	})
	require.NoError(t, err)
	// Start applies the initial experiment config synchronously, so the cache is
	// active before any request is served.
	require.NoError(t, pc.Start())
	defer pc.Stop()

	r, buf := testdigest.RandomCASResourceBuf(t, 1000)
	require.NoError(t, pc.Set(ctx, r, buf))

	// Only FindMissing populates the presence cache: the first call populates,
	// the second must be served from it -- proving the experiment enabled the
	// cache at runtime.
	hitCtr := metrics.LRULookupCount.WithLabelValues("pebble_cache_"+cacheName+"_presence_cache", "contains", metrics.HitStatusLabel)
	before := testutil.ToFloat64(hitCtr)
	for range 2 {
		missing, err := pc.FindMissing(ctx, []*rspb.ResourceName{r})
		require.NoError(t, err)
		require.Empty(t, missing)
	}
	require.Greater(t, testutil.ToFloat64(hitCtr), before,
		"experiment-enabled presence cache should serve the repeat FindMissing hit")
}

func TestDupeWrites(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	maxSizeBytes := int64(1_000_000_000) // 1GB

	var tests = []struct {
		name      string
		size      int64
		cacheType rspb.CacheType
	}{
		{"cas_inline", 1, rspb.CacheType_CAS},
		{"cas_extern", 1000, rspb.CacheType_CAS},
		{"ac_inline", 1, rspb.CacheType_AC},
		{"ac_extern", 1000, rspb.CacheType_AC},
	}

	options := &pebble_cache.Options{
		RootDirectory:          testfs.MakeTempDir(t),
		MaxSizeBytes:           maxSizeBytes,
		MaxInlineFileSizeBytes: 100,
	}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	require.NoError(t, err)
	err = pc.Start()
	require.NoError(t, err)
	for _, test := range tests {
		desc := test.name
		t.Run(desc, func(t *testing.T) {
			r, buf := testdigest.NewRandomResourceAndBuf(t, test.size, test.cacheType, "" /*instanceName*/)

			w1, err := pc.Writer(ctx, r)
			require.NoError(t, err)
			_, err = w1.Write(buf)
			require.NoError(t, err)

			w2, err := pc.Writer(ctx, r)
			require.NoError(t, err)
			_, err = w2.Write(buf)
			require.NoError(t, err)

			err = w1.Commit()
			require.NoError(t, err)
			err = w1.Close()
			require.NoError(t, err)

			err = w2.Commit()
			require.NoError(t, err)
			err = w2.Close()
			require.NoError(t, err)

			// Verify we can read the data back after dupe writes are done.
			rbuf, err := pc.Get(ctx, r)
			require.NoError(t, err)

			// Compute a digest for the bytes returned.
			d2, err := digest.Compute(bytes.NewReader(rbuf), repb.DigestFunction_SHA256)
			require.NoError(t, err)
			require.Equal(t, r.GetDigest().GetHash(), d2.GetHash())
		})
	}
}

func TestIsolateByGroupIds(t *testing.T) {
	te := testenv.GetTestEnv(t)
	testAPIKey := "AK2222"
	testGroup := "GR7890"
	testUsers := testauth.TestUsers(testAPIKey, testGroup)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, testUsers))

	maxSizeBytes := int64(1_000_000_000) // 1GB
	rootDir := testfs.MakeTempDir(t)
	partitionID := "FOO"
	instanceName := "cloud"
	opts := &pebble_cache.Options{
		RootDirectory:          rootDir,
		MaxSizeBytes:           maxSizeBytes,
		MaxInlineFileSizeBytes: 1, // Ensure file is written to disk
		Partitions: []disk.Partition{
			{
				ID:           "default",
				MaxSizeBytes: maxSizeBytes,
			},
			{
				ID:           partitionID,
				MaxSizeBytes: maxSizeBytes,
			},
		},
		PartitionMappings: []disk.PartitionMapping{
			{
				GroupID:     testGroup,
				Prefix:      "",
				PartitionID: partitionID,
			},
		},
	}
	pc, err := pebble_cache.NewPebbleCache(te, opts)
	require.NoError(t, err)
	pc.Start()
	defer pc.Stop()

	// Matching authenticated user should use non-default partition.
	{
		ctx := te.GetAuthenticator().AuthContextFromAPIKey(context.Background(), testAPIKey)
		// CAS records should not have group ID or remote instance name in their file path
		r, buf := testdigest.NewRandomResourceAndBuf(t, 1000, rspb.CacheType_CAS, instanceName)
		err = pc.Set(ctx, r, buf)
		require.NoError(t, err)
		rbuf, err := pc.Get(ctx, r)
		require.NoError(t, err)
		require.True(t, bytes.Equal(buf, rbuf))
		hash := r.GetDigest().GetHash()
		expectedFilename := fmt.Sprintf("%s/blobs/PT%s/cas/%v/%v", rootDir, partitionID, hash[:4], hash)
		_, err = os.Stat(expectedFilename)
		require.NoError(t, err)

		// AC records should have group ID and remote instance hash in their file path
		r, buf = testdigest.NewRandomResourceAndBuf(t, 1000, rspb.CacheType_AC, instanceName)
		err = pc.Set(ctx, r, buf)
		require.NoError(t, err)
		rbuf, err = pc.Get(ctx, r)
		require.NoError(t, err)
		require.True(t, bytes.Equal(buf, rbuf))
		instanceNameHash := strconv.Itoa(int(crc32.ChecksumIEEE([]byte(instanceName))))
		hash = r.GetDigest().GetHash()
		expectedFilename = fmt.Sprintf("%s/blobs/PT%s/%s/ac/%s/%v/%v", rootDir, partitionID, testGroup, instanceNameHash, hash[:4], hash)
		_, err = os.Stat(expectedFilename)
		require.NoError(t, err)
	}

	// Anon user should use the default partition.
	{
		ctx := getAnonContext(t, te)
		r, buf := testdigest.NewRandomResourceAndBuf(t, 1000, rspb.CacheType_CAS, instanceName)
		err = pc.Set(ctx, r, buf)
		require.NoError(t, err)
		rbuf, err := pc.Get(ctx, r)
		require.NoError(t, err)
		require.True(t, bytes.Equal(buf, rbuf))
		hash := r.GetDigest().GetHash()
		expectedFilename := fmt.Sprintf("%s/blobs/PT%s/cas/%v/%v", rootDir, pebble_cache.DefaultPartitionID, hash[:4], hash)
		_, err = os.Stat(expectedFilename)
		require.NoError(t, err)
	}
}

func TestIsolateAnonUsers(t *testing.T) {
	te := testenv.GetTestEnv(t)
	testAPIKey := "AK2222"
	testGroup := "GR7890"
	testUsers := testauth.TestUsers(testAPIKey, testGroup)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, testUsers))

	maxSizeBytes := int64(1_000_000_000) // 1GB
	rootDir := testfs.MakeTempDir(t)
	partitionID := "FOO"
	instanceName := "cloud"
	opts := &pebble_cache.Options{
		RootDirectory:          rootDir,
		MaxSizeBytes:           maxSizeBytes,
		MaxInlineFileSizeBytes: 1, // Ensure file is written to disk
		Partitions: []disk.Partition{
			{
				ID:           "default",
				MaxSizeBytes: maxSizeBytes,
			},
			{
				ID:           partitionID,
				MaxSizeBytes: maxSizeBytes,
			},
		},
		PartitionMappings: []disk.PartitionMapping{
			{
				GroupID:     interfaces.AuthAnonymousUser,
				Prefix:      "",
				PartitionID: partitionID,
			},
		},
	}
	pc, err := pebble_cache.NewPebbleCache(te, opts)
	require.NoError(t, err)
	pc.Start()
	defer pc.Stop()

	// Anon user should use matching anon partition.
	{
		ctx := getAnonContext(t, te)
		r, buf := testdigest.NewRandomResourceAndBuf(t, 1000, rspb.CacheType_CAS, instanceName)
		err = pc.Set(ctx, r, buf)
		require.NoError(t, err)
		rbuf, err := pc.Get(ctx, r)
		require.NoError(t, err)
		require.True(t, bytes.Equal(buf, rbuf))
		hash := r.GetDigest().GetHash()
		expectedFilename := fmt.Sprintf("%s/blobs/PT%s/cas/%v/%v", rootDir, partitionID, hash[:4], hash)
		_, err = os.Stat(expectedFilename)
		require.NoError(t, err)
	}

	// Authenticated user should use default partition.
	{
		ctx := te.GetAuthenticator().AuthContextFromAPIKey(context.Background(), testAPIKey)
		// CAS records should not have group ID or remote instance name in their file path
		r, buf := testdigest.NewRandomResourceAndBuf(t, 1000, rspb.CacheType_CAS, instanceName)
		err = pc.Set(ctx, r, buf)
		require.NoError(t, err)
		rbuf, err := pc.Get(ctx, r)
		require.NoError(t, err)
		require.True(t, bytes.Equal(buf, rbuf))
		hash := r.GetDigest().GetHash()
		expectedFilename := fmt.Sprintf("%s/blobs/PT%s/cas/%v/%v", rootDir, pebble_cache.DefaultPartitionID, hash[:4], hash)
		_, err = os.Stat(expectedFilename)
		require.NoError(t, err)
	}
}

func TestMetadata(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	maxSizeBytes := int64(1_000_000_000) // 1GB

	// Turn off automatic compression
	minBytesAutoZstdCompression := int64(math.MaxInt64)

	testCases := []struct {
		name       string
		cacheType  rspb.CacheType
		compressor repb.Compressor_Value
	}{
		{
			name:       "CAS uncompressed",
			cacheType:  rspb.CacheType_CAS,
			compressor: repb.Compressor_IDENTITY,
		},
		{
			name:       "CAS compressed",
			cacheType:  rspb.CacheType_CAS,
			compressor: repb.Compressor_ZSTD,
		},
		{
			name:       "AC uncompressed",
			cacheType:  rspb.CacheType_AC,
			compressor: repb.Compressor_IDENTITY,
		},
		{
			name:       "AC compressed",
			cacheType:  rspb.CacheType_AC,
			compressor: repb.Compressor_ZSTD,
		},
	}

	testSizes := []int64{
		1, 10, 100, 1000, 10000, 1000000,
	}
	options := &pebble_cache.Options{
		RootDirectory:               testfs.MakeTempDir(t),
		MaxSizeBytes:                maxSizeBytes,
		MaxInlineFileSizeBytes:      100,
		MinBytesAutoZstdCompression: &minBytesAutoZstdCompression,
	}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	require.NoError(t, err)
	err = pc.Start()
	require.NoError(t, err)
	defer pc.Stop()
	for _, tc := range testCases {
		for _, testSize := range testSizes {
			desc := fmt.Sprintf("testSize: %d %s", testSize, tc.name)
			t.Run(desc, func(t *testing.T) {
				r, buf := testdigest.RandomCASResourceBuf(t, testSize)
				r.CacheType = tc.cacheType
				r.Compressor = tc.compressor

				dataToWrite := buf
				if tc.compressor == repb.Compressor_ZSTD {
					dataToWrite = compression.CompressZstd(nil, buf)
				}

				// Set data in the cache.
				err := pc.Set(ctx, r, dataToWrite)
				require.NoError(t, err, tc.name)

				// Metadata should return correct size, regardless of queried size.
				rWrongSize := r.CloneVT()
				rWrongSize.Digest.SizeBytes = 1

				md, err := pc.Metadata(ctx, rWrongSize)
				require.NoError(t, err, tc.name)
				require.Equal(t, int64(len(dataToWrite)), md.StoredSizeBytes, tc.name)
				require.Equal(t, testSize, md.DigestSizeBytes, tc.name)
				lastAccessTime1 := md.LastAccessTimeUsec
				lastModifyTime1 := md.LastModifyTimeUsec
				require.NotZero(t, lastAccessTime1)
				require.NotZero(t, lastModifyTime1)

				// Last access time should not update since last call to Metadata()
				md, err = pc.Metadata(ctx, rWrongSize)
				require.NoError(t, err, tc.name)
				require.Equal(t, int64(len(dataToWrite)), md.StoredSizeBytes, tc.name)

				require.Equal(t, testSize, md.DigestSizeBytes, tc.name)
				lastAccessTime2 := md.LastAccessTimeUsec
				lastModifyTime2 := md.LastModifyTimeUsec
				require.Equal(t, lastAccessTime1, lastAccessTime2)
				require.Equal(t, lastModifyTime1, lastModifyTime2)

				// After updating data, last access and modify time should update
				err = pc.Set(ctx, r, dataToWrite)
				require.NoError(t, err)
				md, err = pc.Metadata(ctx, rWrongSize)
				require.NoError(t, err, tc.name)
				require.Equal(t, int64(len(dataToWrite)), md.StoredSizeBytes, tc.name)

				require.Equal(t, testSize, md.DigestSizeBytes, tc.name)
				lastAccessTime3 := md.LastAccessTimeUsec
				lastModifyTime3 := md.LastModifyTimeUsec
				require.Greater(t, lastAccessTime3, lastAccessTime1)
				require.Greater(t, lastModifyTime3, lastModifyTime2)
			})
		}
	}
}

func randomDigests(t *testing.T, sizes ...int64) map[*rspb.ResourceName][]byte {
	m := make(map[*rspb.ResourceName][]byte)
	for _, size := range sizes {
		rn, buf := testdigest.RandomCASResourceBuf(t, size)
		m[rn] = buf
	}
	return m
}

func TestMultiGetSet(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	maxSizeBytes := int64(1_000_000_000) // 1GB
	pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{RootDirectory: testfs.MakeTempDir(t), MaxSizeBytes: maxSizeBytes})
	if err != nil {
		t.Fatal(err)
	}
	pc.Start()
	defer pc.Stop()

	options := &pebble_cache.Options{
		RootDirectory:          testfs.MakeTempDir(t),
		MaxSizeBytes:           maxSizeBytes,
		MaxInlineFileSizeBytes: 100,
	}
	pc2, err := pebble_cache.NewPebbleCache(te, options)
	require.NoError(t, err)
	err = pc2.Start()
	require.NoError(t, err)
	defer pc2.Stop()

	digests := randomDigests(t, 10, 20, 11, 30, 1024, 40)
	err = pc2.SetMulti(ctx, digests)
	require.NoError(t, err)
	resourceNames := make([]*rspb.ResourceName, 0, len(digests))
	for d := range digests {
		resourceNames = append(resourceNames, d)
	}
	m, err := pc2.GetMulti(ctx, resourceNames)
	require.NoError(t, err)
	for rn := range digests {
		d := rn.GetDigest()
		rbuf, ok := m[d]
		require.True(t, ok, "Multi-get failed to return expected digest: %q", d.GetHash())
		d2, err := digest.Compute(bytes.NewReader(rbuf), repb.DigestFunction_SHA256)
		require.NoError(t, err)
		require.Equal(t, d.GetHash(), d2.GetHash(), "d=%v; d2=%v", d, d2)
	}
}

func TestReadWrite(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	maxSizeBytes := int64(1_000_000_000) // 1GB

	testSizes := []int64{
		1, 10, 100, 256, 512, 1000, 1024, 2 * 1024, 10000, 1000000,
	}
	options := &pebble_cache.Options{
		RootDirectory:          testfs.MakeTempDir(t),
		MaxSizeBytes:           maxSizeBytes,
		MaxInlineFileSizeBytes: 100,
	}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	require.NoError(t, err)
	err = pc.Start()
	require.NoError(t, err)
	defer pc.Stop()

	for _, testSize := range testSizes {
		desc := fmt.Sprintf("test size: %d", testSize)
		t.Run(desc, func(t *testing.T) {
			rn, buf := testdigest.RandomCASResourceBuf(t, testSize)
			// Use Writer() to set the bytes in the cache.
			wc, err := pc.Writer(ctx, rn)
			require.NoError(t, err, "Error getting %q writer", rn.GetDigest().GetHash())
			_, err = wc.Write(buf)
			require.NoError(t, err)
			err = wc.Commit()
			require.NoError(t, err)
			err = wc.Close()
			require.NoError(t, err)

			// Use Reader() to get the bytes from the cache.
			reader, err := pc.Reader(ctx, rn, 0, 0)
			require.NoError(t, err, "Error getting %q reader", rn.GetDigest().GetHash())
			d2 := testdigest.ReadDigestAndClose(t, reader)
			require.Equal(t, rn.GetDigest().GetHash(), d2.GetHash())

			contains, err := pc.Contains(ctx, rn)
			require.NoError(t, err)
			require.True(t, contains)

			require.NoError(t, pc.Delete(ctx, rn))

			_, err = pc.Reader(ctx, rn, 0, 0)
			require.True(t, status.IsNotFoundError(err), "error should be NotFound but is %v", err)

			contains, err = pc.Contains(ctx, rn)
			require.NoError(t, err)
			require.False(t, contains)
		})
	}
}

func TestSizeLimit(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	maxSizeBytes := int64(100_000_000)

	testCases := []struct {
		desc                   string
		maxInlineFileSizeBytes int64
	}{
		{
			desc:                   "inline",
			maxInlineFileSizeBytes: 100,
		},
		{
			desc:                   "disk",
			maxInlineFileSizeBytes: 2000,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			rootDir := testfs.MakeTempDir(t)
			options := &pebble_cache.Options{
				RootDirectory:          rootDir,
				MaxSizeBytes:           maxSizeBytes,
				MaxInlineFileSizeBytes: tc.maxInlineFileSizeBytes,
			}
			pc, err := pebble_cache.NewPebbleCache(te, options)
			require.NoError(t, err)
			err = pc.Start()
			require.NoError(t, err)
			defer pc.Stop()

			resourceKeys := make([]*rspb.ResourceName, 0)
			for range 150 {
				r, buf := testdigest.RandomCASResourceBuf(t, 1000)
				resourceKeys = append(resourceKeys, r)
				if err := pc.Set(ctx, r, buf); err != nil {
					t.Fatalf("Error setting %q in cache: %s", r.GetDigest().GetHash(), err.Error())
				}
			}

			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			pc.TestingWaitForGC(ctx)

			// Expect the sum of all contained digests be less than or equal to max
			// size bytes.
			containedDigestsSize := int64(0)
			for _, r := range resourceKeys {
				if ok, err := pc.Contains(ctx, r); err == nil && ok {
					containedDigestsSize += r.Digest.GetSizeBytes()
				}
			}
			require.LessOrEqual(t, containedDigestsSize, maxSizeBytes)

			// Expect the on disk directory size be less than or equal to max size
			// bytes.
			dirSize, err := disk.DirSize(rootDir)
			require.NoError(t, err)
			require.LessOrEqual(t, dirSize, maxSizeBytes)
		})
	}
}

func writeResource(t *testing.T, ctx context.Context, pc *pebble_cache.PebbleCache, r *rspb.ResourceName, data []byte) {
	// Write data to cache
	wc, err := pc.Writer(ctx, r)
	require.NoError(t, err)
	n, err := wc.Write(data)
	require.NoError(t, err)
	require.Equal(t, len(data), n)
	err = wc.Commit()
	require.NoError(t, err)
	err = wc.Close()
	require.NoError(t, err)
}

func readResource(t *testing.T, ctx context.Context, pc *pebble_cache.PebbleCache, r *rspb.ResourceName, offset, limit int64) []byte {
	reader, err := pc.Reader(ctx, r, offset, limit)
	require.NoError(t, err)
	defer reader.Close()
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	return data
}

func TestCompression(t *testing.T) {
	maxInlineFileSizeBytes := int64(1024)
	maxSizeBytes := int64(1_000_000_000) // 1GB

	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	testParams := []struct {
		desc     string
		blobSize int64
	}{
		{
			desc:     "disk_multiple_compression_chunk",
			blobSize: pebble_cache.CompressorBufSizeBytes + 1,
		},
		{
			desc:     "inline",
			blobSize: maxInlineFileSizeBytes - 100,
		},
	}

	testCases := []struct {
		name              string
		isWriteCompressed bool
		isReadCompressed  bool
	}{
		{
			name:              "write_compressed_read_compressed",
			isWriteCompressed: true,
			isReadCompressed:  true,
		},
		{
			name:              "write_compressed_read_decompressed",
			isWriteCompressed: true,
			isReadCompressed:  false,
		},
		{
			name:              "write_uncompressed_read_compressed",
			isWriteCompressed: false,
			isReadCompressed:  true,
		},
		{
			name:              "write_uncompressed_read_decompressed",
			isWriteCompressed: false,
			isReadCompressed:  false,
		},
	}

	for _, tp := range testParams {
		decompressedRN, blob := testdigest.RandomCompressibleCASResourceBuf(t, tp.blobSize, "" /*instanceName*/)
		compressedBuf := compression.CompressZstd(nil, blob)
		compressedRN := proto.Clone(decompressedRN).(*rspb.ResourceName)
		compressedRN.Compressor = repb.Compressor_ZSTD

		for _, tc := range testCases {
			desc := fmt.Sprintf("%s_%s", tp.desc, tc.name)
			t.Run(desc, func(t *testing.T) {
				opts := &pebble_cache.Options{
					RootDirectory:          testfs.MakeTempDir(t),
					MaxSizeBytes:           maxSizeBytes,
					MaxInlineFileSizeBytes: maxInlineFileSizeBytes,
				}
				pc, err := pebble_cache.NewPebbleCache(te, opts)
				require.NoError(t, err)
				err = pc.Start()
				require.NoError(t, err)
				defer pc.Stop()
				var dataToWrite []byte
				var rnToRead, rnToWrite *rspb.ResourceName
				if tc.isWriteCompressed {
					dataToWrite = compressedBuf
					rnToWrite = compressedRN
				} else {
					dataToWrite = blob
					rnToWrite = decompressedRN
				}
				if tc.isReadCompressed {
					rnToRead = compressedRN
				} else {
					rnToRead = decompressedRN
				}

				writeResource(t, ctx, pc, rnToWrite, dataToWrite)

				// Read data
				data := readResource(t, ctx, pc, rnToRead, 0, 0)
				if tc.isReadCompressed {
					data, err = compression.DecompressZstd(nil, data)
					require.NoError(t, err)
				}
				require.Equal(t, blob, data)
			})
		}
	}
}

func TestCompression_BufferPoolReuse(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	maxSizeBytes := int64(1000)

	testCases := []struct {
		desc                   string
		maxInlineFileSizeBytes int
		blobSize               int64
	}{
		{
			desc:                   "inline",
			maxInlineFileSizeBytes: 1024,
			blobSize:               100,
		},
		{
			desc:                   "non_inline",
			maxInlineFileSizeBytes: 1,
			blobSize:               100,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			opts := &pebble_cache.Options{
				RootDirectory:          testfs.MakeTempDir(t),
				MaxSizeBytes:           maxSizeBytes,
				MaxInlineFileSizeBytes: int64(tc.maxInlineFileSizeBytes),
			}
			pc, err := pebble_cache.NewPebbleCache(te, opts)
			require.NoError(t, err)
			err = pc.Start()
			require.NoError(t, err)
			defer pc.Stop()

			// Do multiple reads to reuse buffers in bufferpool
			for i := range 5 {
				decompressedRN, blob := testdigest.RandomCompressibleCASResourceBuf(t, tc.blobSize, "" /*instanceName*/)

				require.NoError(t, err, "i=%d", i)

				// Write non-compressed data to cache
				writeResource(t, ctx, pc, decompressedRN, blob)

				compressedRN := proto.Clone(decompressedRN).(*rspb.ResourceName)
				compressedRN.Compressor = repb.Compressor_ZSTD

				data := readResource(t, ctx, pc, compressedRN, 0, 0)
				decompressed, err := compression.DecompressZstd(nil, data)
				require.NoError(t, err, "i=%d", i)
				require.Equal(t, blob, decompressed, "i=%d", i)
			}
		})
	}
}

func TestCompression_ParallelRequests(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	maxSizeBytes := int64(1000)

	testCases := []struct {
		desc                   string
		maxInlineFileSizeBytes int
		blobSize               int64
	}{
		{
			desc:                   "inline",
			maxInlineFileSizeBytes: 1024,
			blobSize:               100,
		},
		{
			desc:                   "non_inline",
			maxInlineFileSizeBytes: 1,
			blobSize:               100,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			ctx := getAnonContext(t, te)
			opts := &pebble_cache.Options{
				RootDirectory:          testfs.MakeTempDir(t),
				MaxSizeBytes:           maxSizeBytes,
				MaxInlineFileSizeBytes: int64(tc.maxInlineFileSizeBytes),
			}
			pc, err := pebble_cache.NewPebbleCache(te, opts)
			require.NoError(t, err)
			err = pc.Start()
			require.NoError(t, err)
			defer pc.Stop()

			eg := errgroup.Group{}
			for range 10 {
				eg.Go(func() error {
					decompressedRN, blob := testdigest.RandomCompressibleCASResourceBuf(t, tc.blobSize, "" /*instanceName*/)

					// Write non-compressed data to cache
					writeResource(t, ctx, pc, decompressedRN, blob)

					// Read data in compressed form
					compressedRN := proto.Clone(decompressedRN).(*rspb.ResourceName)
					compressedRN.Compressor = repb.Compressor_ZSTD

					data := readResource(t, ctx, pc, compressedRN, 0, 0)
					decompressed, err := compression.DecompressZstd(nil, data)
					require.NoError(t, err)
					require.Equal(t, blob, decompressed)
					return nil
				})
			}
			eg.Wait()
		})
	}
}

func TestCompression_NoEarlyEviction(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	numDigests := 10
	totalSizeCompresedData := 0
	digestBlobs := make(map[*repb.Digest][]byte, numDigests)
	for range numDigests {
		rn, blob := testdigest.RandomCompressibleCASResourceBuf(t, 2000, "" /*instanceName*/)
		compressed := compression.CompressZstd(nil, blob)
		require.Less(t, len(compressed), len(blob))
		totalSizeCompresedData += len(compressed)

		digestBlobs[rn.GetDigest()] = blob
	}

	minEvictionAge := time.Duration(0)
	// Base max size off compressed data. Cache should fit all compressed data, but evict decompressed data
	maxSizeBytes := int64(
		math.Ceil( // account for integer rounding
			float64(totalSizeCompresedData) *
				(1 / pebble_cache.JanitorCutoffThreshold))) // account for .9 evictor cutoff

	opts := &pebble_cache.Options{
		RootDirectory:  testfs.MakeTempDir(t),
		MaxSizeBytes:   maxSizeBytes,
		MinEvictionAge: &minEvictionAge,
	}
	pc, err := pebble_cache.NewPebbleCache(te, opts)
	require.NoError(t, err)
	err = pc.Start()
	require.NoError(t, err)
	defer pc.Stop()

	// Write decompressed bytes to the cache. Because blob compression is enabled, pebble should compress before writing
	for d, blob := range digestBlobs {
		rn := digest.NewResourceName(d, "", rspb.CacheType_CAS, repb.DigestFunction_SHA256).ToProto()
		err = pc.Set(ctx, rn, blob)
		require.NoError(t, err)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	pc.TestingWaitForGC(ctx)

	// All reads should succeed. Nothing should've been evicted
	for d, blob := range digestBlobs {
		rn := digest.NewResourceName(d, "", rspb.CacheType_CAS, repb.DigestFunction_SHA256).ToProto()
		data, err := pc.Get(ctx, rn)
		require.NoError(t, err)
		require.True(t, bytes.Equal(blob, data))
	}
}

func TestCompressionOffset(t *testing.T) {
	maxInlineFileSizeBytes := 1024
	maxSizeBytes := int64(1_000_000_000) // 1GB

	testCases := []struct {
		desc       string
		blobSize   int64
		readOffset int64
		readLimit  int64
	}{
		{
			desc:       "disk_multiple_compression_chunk",
			blobSize:   pebble_cache.CompressorBufSizeBytes + 1,
			readOffset: 2 * 1024,
			readLimit:  10,
		},
		{
			desc:       "inline",
			blobSize:   int64(maxInlineFileSizeBytes - 100),
			readOffset: 512,
			readLimit:  10,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			// Make blob big enough to require multiple chunks to compress
			decompressedRN, blob := testdigest.RandomCompressibleCASResourceBuf(t, tc.blobSize, "" /*instanceName*/)
			compressedBuf := compression.CompressZstd(nil, blob)

			compressedRN := proto.Clone(decompressedRN).(*rspb.ResourceName)
			compressedRN.Compressor = repb.Compressor_ZSTD

			te := testenv.GetTestEnv(t)
			te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
			ctx := getAnonContext(t, te)

			opts := &pebble_cache.Options{
				RootDirectory:          testfs.MakeTempDir(t),
				MaxSizeBytes:           maxSizeBytes,
				MaxInlineFileSizeBytes: int64(maxInlineFileSizeBytes),
			}
			pc, err := pebble_cache.NewPebbleCache(te, opts)
			require.NoError(t, err)
			err = pc.Start()
			require.NoError(t, err)
			defer pc.Stop()

			// Write data to cache
			writeResource(t, ctx, pc, compressedRN, compressedBuf)

			// Read data
			data := readResource(t, ctx, pc, decompressedRN, tc.readOffset, tc.readLimit)
			require.NoError(t, err)
			require.Equal(t, blob[tc.readOffset:tc.readOffset+tc.readLimit], data)
		})
	}
}

func TestFindMissing(t *testing.T) {
	maxSizeBytes := int64(1_000_000_000) // 1GB
	testSizes := []int64{50, 100, 1000, 1500, 10000}
	for _, testSize := range testSizes {
		desc := fmt.Sprintf("test_size_%d", testSize)
		t.Run(desc, func(t *testing.T) {
			te := testenv.GetTestEnv(t)
			te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
			ctx := getAnonContext(t, te)

			options := &pebble_cache.Options{
				RootDirectory:          testfs.MakeTempDir(t),
				MaxSizeBytes:           maxSizeBytes,
				MaxInlineFileSizeBytes: 100,
			}
			pc, err := pebble_cache.NewPebbleCache(te, options)
			require.NoError(t, err)
			err = pc.Start()
			require.NoError(t, err)
			defer pc.Stop()

			r, buf := testdigest.RandomCASResourceBuf(t, testSize)
			notSetR1, _ := testdigest.RandomCASResourceBuf(t, testSize)
			notSetR2, _ := testdigest.RandomCASResourceBuf(t, testSize)

			err = pc.Set(ctx, r, buf)
			require.NoError(t, err)

			rns := []*rspb.ResourceName{r, notSetR1, notSetR2}
			missing, err := pc.FindMissing(ctx, rns)
			require.NoError(t, err)
			require.ElementsMatch(t, []*repb.Digest{notSetR1.GetDigest(), notSetR2.GetDigest()}, missing)

			rns = []*rspb.ResourceName{r}
			missing, err = pc.FindMissing(ctx, rns)
			require.NoError(t, err)
			require.Empty(t, missing)
		})
	}
}

func TestNoEarlyEviction(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	testCases := []struct {
		desc                   string
		maxInlineFileSizeBytes int64
		digestSize             int64
	}{
		{
			desc:                   "inline_file",
			maxInlineFileSizeBytes: 200,
			digestSize:             100,
		},
		{
			desc:                   "disk",
			maxInlineFileSizeBytes: 1,
			digestSize:             100,
		},
	}

	numDigests := 10
	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			maxSizeBytes := int64(
				math.Ceil( // account for integer rounding
					float64(numDigests) *
						float64(tc.digestSize) *
						(1 / pebble_cache.JanitorCutoffThreshold))) // account for .9 evictor cutoff

			rootDir := testfs.MakeTempDir(t)
			atimeUpdateThreshold := time.Duration(0) // update atime on every access
			atimeBufferSize := 0                     // blocking channel of atime updates
			minEvictionAge := time.Duration(0)       // no min eviction age
			pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{
				RootDirectory:          rootDir,
				MaxSizeBytes:           maxSizeBytes,
				AtimeUpdateThreshold:   &atimeUpdateThreshold,
				AtimeBufferSize:        &atimeBufferSize,
				MinEvictionAge:         &minEvictionAge,
				MaxInlineFileSizeBytes: tc.maxInlineFileSizeBytes,
			})
			require.NoError(t, err)
			err = pc.Start()
			require.NoError(t, err)
			defer pc.Stop()

			// Should be able to add 10 things without anything getting evicted
			resourceKeys := make([]*rspb.ResourceName, numDigests)
			for i := range numDigests {
				r, buf := testdigest.RandomCASResourceBuf(t, tc.digestSize)
				resourceKeys[i] = r

				err := pc.Set(ctx, r, buf)
				require.NoError(t, err)
			}
			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			pc.TestingWaitForGC(ctx)

			// Verify that nothing was evicted
			for _, r := range resourceKeys {
				_, err = pc.Get(ctx, r)
				require.NoError(t, err)
			}
		})
	}
}

func TestPartitionMinEvictionAge(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	clock := clockwork.NewFakeClock()
	maxSizeBytes := int64(100_000)
	partitionMinEvictionAge := 1 * time.Hour
	opts := &pebble_cache.Options{
		RootDirectory: testfs.MakeTempDir(t),
		MaxSizeBytes:  maxSizeBytes,
		Partitions: []disk.Partition{{
			ID:             pebble_cache.DefaultPartitionID,
			MaxSizeBytes:   maxSizeBytes,
			MinEvictionAge: &partitionMinEvictionAge,
		}},
		// The partition-level setting should take precedence over this.
		MinEvictionAge: new(time.Duration(0)),
		// Don't compress anything so that sizes are predictable.
		MinBytesAutoZstdCompression: new(int64(math.MaxInt64)),
		// Never update atime so that Contains() doesn't prevent eviction.
		AtimeUpdateThreshold: new(time.Duration(math.MaxInt64)),
		Clock:                clock,
		SamplesPerBatch:      new(50),
		SampleBufferSize:     new(10), // Don't allow filling the sample channel with many copies of the same key.
	}
	pc, err := pebble_cache.NewPebbleCache(te, opts)
	require.NoError(t, err)
	require.NoError(t, pc.Start())
	defer pc.Stop()

	// Write 3x the partition capacity.
	var resourceKeys []*rspb.ResourceName
	for i := 0; i < int(maxSizeBytes)/1000*3; i++ {
		rn, buf := testdigest.RandomCASResourceBuf(t, 1000)
		require.NoError(t, pc.Set(ctx, rn, buf))
		resourceKeys = append(resourceKeys, rn)
	}

	// Wake the sample generator, which goes to sleep while the cache is
	// empty. Advance repeatedly in case it wasn't sleeping yet on the first
	// advance.
	for range 5 {
		clock.Advance(pebble_cache.SamplerSleepDuration)
		time.Sleep(100 * time.Millisecond)
	}

	// Nothing has been idle for the partition's min eviction age, so nothing
	// should be evicted even though the partition is over capacity. Give the
	// janitor a chance to run and verify everything is still present.
	time.Sleep(3 * time.Second)
	for _, r := range resourceKeys {
		exists, err := pc.Contains(ctx, r)
		require.NoError(t, err)
		require.True(t, exists)
	}

	// Once entries pass the partition's min eviction age, eviction should
	// bring the partition back under the janitor cutoff.
	clock.Advance(partitionMinEvictionAge)
	gcCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	require.NoError(t, pc.TestingWaitForGC(gcCtx))

	evicted := 0
	for _, r := range resourceKeys {
		exists, err := pc.Contains(ctx, r)
		require.NoError(t, err)
		if !exists {
			evicted++
		}
	}
	require.Greater(t, evicted, 0)
	require.Less(t, evicted, len(resourceKeys))
}

func TestPartitionJanitorCutoffThreshold(t *testing.T) {
	// Check Pebble directly so the presence-cache TTL doesn't delay observing eviction.
	flags.Set(t, "cache.pebble.presence_cache.max_entries", int64(0))
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))

	maxSizeBytes := int64(100_000)
	newCache := func(t *testing.T, cutoff float64) *pebble_cache.PebbleCache {
		opts := &pebble_cache.Options{
			RootDirectory: testfs.MakeTempDir(t),
			MaxSizeBytes:  maxSizeBytes,
			Partitions: []disk.Partition{{
				ID:                pebble_cache.DefaultPartitionID,
				MaxSizeBytes:      maxSizeBytes,
				EvictionThreshold: &cutoff,
			}},
			MinEvictionAge: new(time.Duration(0)),
			// Don't compress anything so that sizes are predictable.
			MinBytesAutoZstdCompression: new(int64(math.MaxInt64)),
			// Never update atime so that Contains() doesn't prevent eviction.
			AtimeUpdateThreshold: new(time.Duration(math.MaxInt64)),
			SamplesPerBatch:      new(50),
			SampleBufferSize:     new(10), // Don't allow filling the sample channel with many copies of the same key.
		}
		pc, err := pebble_cache.NewPebbleCache(te, opts)
		require.NoError(t, err)
		require.NoError(t, pc.Start())
		t.Cleanup(func() { pc.Stop() })
		return pc
	}
	write := func(t *testing.T, ctx context.Context, pc *pebble_cache.PebbleCache, n int) []*rspb.ResourceName {
		resourceKeys := make([]*rspb.ResourceName, 0, n)
		for range n {
			rn, buf := testdigest.RandomCASResourceBuf(t, 1000)
			require.NoError(t, pc.Set(ctx, rn, buf))
			resourceKeys = append(resourceKeys, rn)
		}
		return resourceKeys
	}

	t.Run("lower_threshold_starts_eviction_sooner", func(t *testing.T) {
		ctx := getAnonContext(t, te)
		pc := newCache(t, 0.5)
		// Fill to 70% of the partition size: under the default .9 cutoff, but
		// over the configured .5 cutoff.
		resourceKeys := write(t, ctx, pc, 70)

		countEvicted := func() int {
			evicted := 0
			for _, r := range resourceKeys {
				if exists, err := pc.Contains(ctx, r); err == nil && !exists {
					evicted++
				}
			}
			return evicted
		}

		// Set() returns before the write is reflected in the partition's size
		// accounting, so TestingWaitForGC may observe a stale size and return
		// before eviction has started. Instead, wait for eviction directly.
		require.Eventually(t, func() bool { return countEvicted() > 0 },
			30*time.Second, 100*time.Millisecond)

		// Let eviction finish and verify it didn't evict everything.
		gcCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		require.NoError(t, pc.TestingWaitForGC(gcCtx))
		require.Less(t, countEvicted(), len(resourceKeys))
	})

	t.Run("higher_threshold_starts_eviction_later", func(t *testing.T) {
		ctx := getAnonContext(t, te)
		pc := newCache(t, 1.0)
		// Fill to 95% of the partition size: over the default .9 cutoff, but
		// under the configured 1.0 cutoff.
		resourceKeys := write(t, ctx, pc, 95)

		// Give the janitor a chance to run, then verify nothing was evicted.
		time.Sleep(3 * time.Second)
		for _, r := range resourceKeys {
			exists, err := pc.Contains(ctx, r)
			require.NoError(t, err)
			require.True(t, exists)
		}
	})
}

func TestLRU(t *testing.T) {
	testCases := []struct {
		desc                   string
		maxInlineFileSizeBytes int64
		digestSize             int64
		evictionLastWriteSlots int64
	}{
		{
			desc:                   "inline",
			maxInlineFileSizeBytes: 1024,
			digestSize:             100,
		},
		{
			desc:                   "disk",
			maxInlineFileSizeBytes: 1,
			digestSize:             100,
		},
		{
			desc:                   "inline_eviction_last_writes",
			maxInlineFileSizeBytes: 1024,
			digestSize:             100,
			evictionLastWriteSlots: 1 << 20,
		},
		{
			desc:                   "disk_eviction_last_writes",
			maxInlineFileSizeBytes: 1,
			digestSize:             100,
			evictionLastWriteSlots: 1 << 20,
		},
		{
			// Every write lands in the only slot, so samples are looked up.
			desc:                   "inline_eviction_last_writes_one_slot",
			maxInlineFileSizeBytes: 1024,
			digestSize:             100,
			evictionLastWriteSlots: 1,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			flags.Set(t, "cache.pebble.eviction_last_write_slots", tc.evictionLastWriteSlots)
			te := testenv.GetTestEnv(t)
			te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
			ctx := getAnonContext(t, te)
			clock := clockwork.NewFakeClock()
			numDigests := 25
			maxSizeBytes := int64(math.Ceil( // account for integer rounding
				float64(numDigests) * float64(tc.digestSize) * (1 / pebble_cache.JanitorCutoffThreshold))) // account for .9 evictor cutoff
			opts := &pebble_cache.Options{
				RootDirectory:               testfs.MakeTempDir(t),
				MaxSizeBytes:                maxSizeBytes,
				AtimeUpdateThreshold:        new(time.Duration(0)), // update atime on every access
				AtimeBufferSize:             new(0),                // blocking channel of atime updates
				MinEvictionAge:              new(time.Duration(0)), // no min eviction age
				MinBytesAutoZstdCompression: &maxSizeBytes,
				MaxInlineFileSizeBytes:      tc.maxInlineFileSizeBytes,
				ActiveKeyVersion:            new(int64(5)),
				Clock:                       clock,
				SamplesPerBatch:             new(50),
				SampleBufferSize:            new(10), // Don't allow filling the sample channel with many copies of the same key.
			}
			skippedLookups := testutil.ToFloat64(metrics.PebbleCacheEvictionLookups.WithLabelValues(pebble_cache.DefaultPartitionID, pebble_cache.DefaultName, "skipped"))
			pc, err := pebble_cache.NewPebbleCache(te, opts)
			require.NoError(t, err)
			err = pc.Start()
			require.NoError(t, err)

			quartile := numDigests / 4
			resourceKeys := make([]*rspb.ResourceName, 0)
			lastUsed := make(map[*rspb.ResourceName]time.Time, numDigests)
			for i := range numDigests {
				cacheType := rspb.CacheType_CAS
				if i%2 == 0 {
					cacheType = rspb.CacheType_AC
				}
				r, buf := testdigest.NewRandomResourceAndBuf(t, tc.digestSize, cacheType, "")
				err := pc.Set(ctx, r, buf)
				require.NoError(t, err)
				lastUsed[r] = clock.Now()
				resourceKeys = append(resourceKeys, r)
			}

			clock.Advance(5 * time.Minute)

			// Use the digests in the following way:
			// 1) first 3 quartiles
			// 2) first 2 quartiles
			// 3) first quartile
			// This sets us up so we add an additional quartile of data
			// and then expect data from the 3rd quartile (least recently used)
			// to be the most evicted.
			for i := 3; i > 0; i-- {
				log.Printf("Using data from 0:%d", quartile*i)
				for j := 0; j < quartile*i; j++ {
					r := resourceKeys[j]
					_, err = pc.Get(ctx, r)
					require.NoError(t, err)
					lastUsed[r] = clock.Now()
				}
				clock.Advance(5 * time.Minute)
			}

			// Write more data.
			for i := range quartile {
				cacheType := rspb.CacheType_CAS
				if i%2 == 0 {
					cacheType = rspb.CacheType_AC
				}
				r, buf := testdigest.NewRandomResourceAndBuf(t, tc.digestSize, cacheType, "")
				err := pc.Set(ctx, r, buf)
				require.NoError(t, err)
				lastUsed[r] = clock.Now()
				resourceKeys = append(resourceKeys, r)
			}

			pc.Stop()
			pc, err = pebble_cache.NewPebbleCache(te, opts)
			require.NoError(t, err)
			err = pc.Start()
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			err = pc.TestingWaitForGC(ctx)
			require.NoError(t, err)

			perfectLRUEvictees := make(map[*rspb.ResourceName]struct{})
			sort.Slice(resourceKeys, func(i, j int) bool {
				return lastUsed[resourceKeys[i]].Before(lastUsed[resourceKeys[j]])
			})
			for _, r := range resourceKeys[:quartile] {
				perfectLRUEvictees[r] = struct{}{}
			}

			// We expect no more than x keys to have been evicted
			// We expect *most* of the keys evicted to be older
			evictedCount := 0
			perfectEvictionCount := 0
			evictedAgeTotal := time.Duration(0)

			keptCount := 0
			keptAgeTotal := time.Duration(0)

			now := clock.Now()
			for r, usedAt := range lastUsed {
				ok, err := pc.Contains(ctx, r)
				evicted := err != nil || !ok
				age := now.Sub(usedAt)
				if evicted {
					evictedCount++
					evictedAgeTotal += age
					if _, ok := perfectLRUEvictees[r]; ok {
						perfectEvictionCount++
					}
				} else {
					keptCount++
					keptAgeTotal += age
				}
			}

			require.Greater(t, evictedCount, 0)
			if tc.evictionLastWriteSlots > 1 {
				skipped := testutil.ToFloat64(metrics.PebbleCacheEvictionLookups.WithLabelValues(pebble_cache.DefaultPartitionID, pebble_cache.DefaultName, "skipped")) - skippedLookups
				require.Positive(t, skipped, "evictions that used the sampled metadata")
			}

			avgEvictedAgeSeconds := evictedAgeTotal.Seconds() / float64(evictedCount)
			avgKeptAgeSeconds := keptAgeTotal.Seconds() / float64(keptCount)

			log.Printf("evictedCount: %d [%d perfect], keptCount: %d, quartile: %d", evictedCount, perfectEvictionCount, keptCount, quartile)
			log.Printf("evictedAgeTotal: %s, keptAgeTotal: %s", evictedAgeTotal, keptAgeTotal)
			log.Printf("avg evictedAge: %f, avg keptAge: %f", avgEvictedAgeSeconds, avgKeptAgeSeconds)

			// Check that mostly (80%) of evictions were perfect:
			// Note: perfectEvictionCount <= len(perfectLRUEvictees) is always true.
			// Therefore, perfectEvictionCount >= 0.8 * evictedCount is only true when
			// 0.8 * evictedCount < len(perfectLRUEvictees). When 0.8 * evictedCount >=
			// len(perfectLRUEvictees), we have
			// perfectEvictionCount == len(perfectLRUEvictees).
			require.GreaterOrEqual(t, float64(perfectEvictionCount), math.Min(math.Floor(.80*float64(evictedCount)), float64(len(perfectLRUEvictees))))
			// Check that total number of evictions was < quartile*2, so not too much
			// good stuff was evicted.
			require.LessOrEqual(t, evictedCount, quartile*2)
			// Check that the avg age of evicted items is older than avg age of kept items.
			require.Greater(t, avgEvictedAgeSeconds, avgKeptAgeSeconds)
		})
	}
}

func TestStartupScan(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	maxSizeBytes := int64(1_000_000_000) // 1GB

	testCases := []struct {
		desc                   string
		maxInlineFileSizeBytes int64
		digestSize             int64
	}{
		{
			desc:                   "inline",
			maxInlineFileSizeBytes: 1000,
			digestSize:             100,
		},
		{
			desc:                   "disk",
			maxInlineFileSizeBytes: 1000,
			digestSize:             2000,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			rootDir := testfs.MakeTempDir(t)
			options := &pebble_cache.Options{
				RootDirectory:          rootDir,
				MaxSizeBytes:           maxSizeBytes,
				MaxInlineFileSizeBytes: tc.maxInlineFileSizeBytes,
			}
			pc, err := pebble_cache.NewPebbleCache(te, options)
			require.NoError(t, err)
			err = pc.Start()
			require.NoError(t, err)
			resources := make([]*rspb.ResourceName, 0)
			for i := range 1000 {
				remoteInstanceName := fmt.Sprintf("remote-instance-%d", i)
				r, buf := testdigest.NewRandomResourceAndBuf(t, tc.digestSize, rspb.CacheType_AC, remoteInstanceName)
				err = pc.Set(ctx, r, buf)
				require.NoError(t, err)
				resources = append(resources, r)
			}
			log.Printf("Wrote %d digests", len(resources))

			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			pc.TestingWaitForGC(ctx)
			pc.Stop()

			pc2, err := pebble_cache.NewPebbleCache(te, options)
			require.NoError(t, err)

			err = pc2.Start()
			require.NoError(t, err)
			defer pc2.Stop()
			for _, r := range resources {
				rbuf, err := pc2.Get(ctx, r)
				require.NoError(t, err)

				// Compute a digest for the bytes returned.
				d2, err := digest.Compute(bytes.NewReader(rbuf), repb.DigestFunction_SHA256)
				require.NoError(t, err)
				require.Equal(t, r.GetDigest().GetHash(), d2.GetHash())
			}
		})
	}
}

type digestAndType struct {
	cacheType rspb.CacheType
	digest    *repb.Digest
}

func TestDeleteOrphans(t *testing.T) {
	flags.Set(t, "cache.pebble.scan_for_orphaned_files", true)
	flags.Set(t, "cache.pebble.scan_for_missing_files", true)
	flags.Set(t, "cache.pebble.orphan_delete_dry_run", false)
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	rootDir := testfs.MakeTempDir(t)
	maxSizeBytes := int64(1_000_000_000) // 1GB
	options := &pebble_cache.Options{RootDirectory: rootDir, MaxSizeBytes: maxSizeBytes}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	if err != nil {
		t.Fatal(err)
	}
	pc.Start()
	for !pc.DoneScanning() {
		time.Sleep(10 * time.Millisecond)
	}
	digests := make(map[string]*digestAndType, 0)
	for range 1000 {
		r, buf := testdigest.NewRandomResourceAndBuf(t, 10000, rspb.CacheType_CAS, "remoteInstanceName")
		err = pc.Set(ctx, r, buf)
		require.NoError(t, err)
		digests[r.GetDigest().GetHash()] = &digestAndType{rspb.CacheType_CAS, r.GetDigest()}
	}
	for range 1000 {
		r, buf := testdigest.NewRandomResourceAndBuf(t, 10000, rspb.CacheType_AC, "remoteInstanceName")
		err = pc.Set(ctx, r, buf)
		require.NoError(t, err)
		digests[r.GetDigest().GetHash()] = &digestAndType{rspb.CacheType_AC, r.GetDigest()}
	}

	log.Printf("Wrote %d digests", len(digests))
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	pc.TestingWaitForGC(ctx)
	pc.Stop()

	// Now open the pebble database directly and delete some entries.
	// When we next start up the pebble cache, we'll expect it to
	// delete the files for the records we manually deleted from the db.
	db, err := pebble.Open(rootDir, &pebble.Options{})
	require.NoError(t, err)
	deletedDigests := make(map[string]*digestAndType, 0)

	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: keys.MinByte,
		UpperBound: keys.MaxByte,
	})
	require.NoError(t, err)
	iter.SeekLT(keys.MinByte)

	for iter.Next() {
		if randIntN(t, 2) == 0 {
			continue
		}
		if bytes.HasPrefix(iter.Key(), pebble_cache.SystemKeyPrefix) {
			continue
		}
		err := db.Delete(iter.Key(), &pebble.WriteOptions{Sync: false})
		require.NoError(t, err)

		fileMetadata := &sgpb.FileMetadata{}
		if err := proto.Unmarshal(iter.Value(), fileMetadata); err != nil {
			require.NoError(t, err)
		}
		require.NoError(t, err)
		fr := fileMetadata.GetFileRecord()
		ct := rspb.CacheType_CAS
		if fr.GetIsolation().GetCacheType() == rspb.CacheType_AC {
			ct = rspb.CacheType_AC
		}
		deletedDigests[fr.GetDigest().GetHash()] = &digestAndType{ct, fr.GetDigest()}
		delete(digests, fileMetadata.GetFileRecord().GetDigest().GetHash())
	}

	err = iter.Close()
	require.NoError(t, err)
	err = db.Close()
	require.NoError(t, err)

	pc2, err := pebble_cache.NewPebbleCache(te, options)
	require.NoError(t, err)
	pc2.Start()
	for !pc2.DoneScanning() {
		time.Sleep(10 * time.Millisecond)
	}

	// Check that all of the deleted digests are not in the cache.
	for _, dt := range deletedDigests {
		rn := digest.NewResourceName(dt.digest, "remoteInstanceName", dt.cacheType, repb.DigestFunction_SHA256).ToProto()
		_, err := pc2.Get(ctx, rn)
		require.True(t, status.IsNotFoundError(err), "digest %q should not be in the cache", dt.digest.GetHash())
	}

	// Check that the underlying files have been deleted.
	err = filepath.Walk(rootDir, func(path string, info fs.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			if _, ok := deletedDigests[info.Name()]; ok {
				t.Fatalf("%q file should have been deleted but was found on disk", filepath.Join(path, info.Name()))
			}
		}
		return nil
	})
	require.NoError(t, err)

	// Check that all of the non-deleted items are still fetchable.
	for _, dt := range digests {
		rn := digest.NewResourceName(dt.digest, "remoteInstanceName", dt.cacheType, repb.DigestFunction_SHA256).ToProto()
		_, err = pc2.Get(ctx, rn)
		require.NoError(t, err)
	}

	pc2.Stop()
}

func TestDeleteEmptyDirs(t *testing.T) {
	flags.Set(t, "cache.pebble.dir_deletion_delay", time.Nanosecond)
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	rootDir := testfs.MakeTempDir(t)
	maxSizeBytes := int64(1_000_000_000) // 1GB
	options := &pebble_cache.Options{
		RootDirectory:          rootDir,
		MaxSizeBytes:           maxSizeBytes,
		MaxInlineFileSizeBytes: 0,
	}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	if err != nil {
		t.Fatal(err)
	}
	pc.Start()
	resources := make([]*rspb.ResourceName, 0)
	for range 1000 {
		r, buf := testdigest.NewRandomResourceAndBuf(t, 10000, rspb.CacheType_CAS, "remoteInstanceName")
		err = pc.Set(ctx, r, buf)
		require.NoError(t, err)
		resources = append(resources, r)
	}
	for _, r := range resources {
		err = pc.Delete(ctx, r)
		require.NoError(t, err)
	}

	log.Printf("Wrote and deleted %d resources", len(resources))
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	pc.TestingWaitForGC(ctx)
	pc.Stop()

	err = filepath.Walk(rootDir, func(path string, info fs.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() && regexp.MustCompile(`^([a-f0-9]{4})$`).MatchString(info.Name()) {
			t.Fatalf("Subdir %q should have been deleted", path)
		}
		return nil
	})
	require.NoError(t, err)
}

func TestUnspecifiedActiveKeyVersion_NewDatabase(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	rootDir := testfs.MakeTempDir(t)
	maxSizeBytes := int64(1_000_000) // 1MB
	options := &pebble_cache.Options{RootDirectory: rootDir, MaxSizeBytes: maxSizeBytes}

	// Confirm that a newly-created pebble database with an unspecified key
	// version is written at the highest available key version.
	activeKeyVersion := int64(filestore.UnspecifiedKeyVersion)
	options.ActiveKeyVersion = &activeKeyVersion
	pc := openPebbleCache(ctx, t, te, options, []string{"remote-instance-name-1"})
	versionMetadata, err := pc.DatabaseVersionMetadata()
	require.NoError(t, err)
	require.Equal(t, int64(filestore.MaxKeyVersion)-1, versionMetadata.MinVersion)
	require.Equal(t, int64(filestore.MaxKeyVersion)-1, versionMetadata.MaxVersion)

	require.NoError(t, pc.Stop())
}

func TestUnspecifiedActiveKeyVersion_ExistingDatabase(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	rootDir := testfs.MakeTempDir(t)
	maxSizeBytes := int64(1_000_000) // 1MB
	options := &pebble_cache.Options{RootDirectory: rootDir, MaxSizeBytes: maxSizeBytes}

	// Create a database with version 2 keys
	{
		activeKeyVersion := int64(filestore.Version2)
		options.ActiveKeyVersion = &activeKeyVersion
		pc := openPebbleCache(ctx, t, te, options, []string{"remote-instance-name-1"})
		versionMetadata, err := pc.DatabaseVersionMetadata()
		require.NoError(t, err)
		require.Equal(t, int64(filestore.Version2), versionMetadata.MinVersion)
		require.Equal(t, int64(filestore.Version2), versionMetadata.MaxVersion)

		require.NoError(t, pc.Stop())
	}

	// Re-open the database with an unspecified version and confirm it sets the
	// active version to version 2.
	{
		activeKeyVersion := int64(filestore.UnspecifiedKeyVersion)
		options.ActiveKeyVersion = &activeKeyVersion
		pc := openPebbleCache(ctx, t, te, options, []string{"remote-instance-name-2"})
		versionMetadata, err := pc.DatabaseVersionMetadata()
		require.NoError(t, err)
		require.Equal(t, int64(filestore.Version2), versionMetadata.MinVersion)
		require.Equal(t, int64(filestore.Version2), versionMetadata.MaxVersion)

		require.NoError(t, pc.Stop())
	}
}

func TestSpecifiedActiveKeyVersion_NewDatabase(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	rootDir := testfs.MakeTempDir(t)
	maxSizeBytes := int64(1_000_000) // 1MB
	options := &pebble_cache.Options{RootDirectory: rootDir, MaxSizeBytes: maxSizeBytes}

	// Confirm that a newly-created pebble database with an specified key
	// version is written at that key version.
	activeKeyVersion := int64(filestore.Version2)
	options.ActiveKeyVersion = &activeKeyVersion
	pc := openPebbleCache(ctx, t, te, options, []string{"remote-instance-name-1"})
	versionMetadata, err := pc.DatabaseVersionMetadata()
	require.NoError(t, err)
	require.Equal(t, int64(filestore.Version2), versionMetadata.MinVersion)
	require.Equal(t, int64(filestore.Version2), versionMetadata.MaxVersion)

	require.NoError(t, pc.Stop())
}

func TestSpecifiedActiveKeyVersion_ExistingDatabase(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	rootDir := testfs.MakeTempDir(t)
	maxSizeBytes := int64(1_000_000) // 1MB
	options := &pebble_cache.Options{RootDirectory: rootDir, MaxSizeBytes: maxSizeBytes}

	// Create a database with version 2 keys
	{
		activeKeyVersion := int64(filestore.Version2)
		options.ActiveKeyVersion = &activeKeyVersion
		pc := openPebbleCache(ctx, t, te, options, []string{"remote-instance-name-1"})
		versionMetadata, err := pc.DatabaseVersionMetadata()
		require.NoError(t, err)
		require.Equal(t, int64(filestore.Version2), versionMetadata.MinVersion)
		require.Equal(t, int64(filestore.Version2), versionMetadata.MaxVersion)

		require.NoError(t, pc.Stop())
	}

	// Re-open the database with version 3 as the active key version and
	// confirm the version metadata's max version is bumped to 3.
	{
		activeKeyVersion := int64(filestore.Version3)
		options.ActiveKeyVersion = &activeKeyVersion
		pc := openPebbleCache(ctx, t, te, options, []string{})
		versionMetadata, err := pc.DatabaseVersionMetadata()
		require.NoError(t, err)
		// The migrator may run, so the minimum version may be 2 or 3.
		require.GreaterOrEqual(t, int64(filestore.Version3), versionMetadata.MinVersion)
		require.LessOrEqual(t, int64(filestore.Version2), versionMetadata.MinVersion)
		require.Equal(t, int64(filestore.Version3), versionMetadata.MaxVersion)

		require.NoError(t, pc.Stop())
	}

	// Re-open the database with version 1 as the active key version and
	// confirm the version metadata is [1, 3].
	{
		activeKeyVersion := int64(filestore.Version1)
		options.ActiveKeyVersion = &activeKeyVersion
		pc := openPebbleCache(ctx, t, te, options, []string{})
		versionMetadata, err := pc.DatabaseVersionMetadata()
		require.NoError(t, err)
		require.Equal(t, int64(filestore.Version1), versionMetadata.MinVersion)
		require.Equal(t, int64(filestore.Version3), versionMetadata.MaxVersion)

		require.NoError(t, pc.Stop())
	}
}

func openPebbleCache(ctx context.Context, t *testing.T, te *testenv.TestEnv, opts *pebble_cache.Options, data []string) *pebble_cache.PebbleCache {
	pc, err := pebble_cache.NewPebbleCache(te, opts)
	require.NoError(t, err)
	pc.Start()
	for _, d := range data {
		r, buf := testdigest.NewRandomResourceAndBuf(t, 1000, rspb.CacheType_CAS, d)
		require.NoError(t, pc.Set(ctx, r, buf))
	}
	return pc
}

func TestMigrateVersions(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)
	rootDir := testfs.MakeTempDir(t)
	maxSizeBytes := int64(1_000_000_000) // 1GB
	options := &pebble_cache.Options{RootDirectory: rootDir, MaxSizeBytes: maxSizeBytes}
	digests := make([]*repb.Digest, 0)
	{
		// Set the active key version to 0 and write some data at this
		// version.
		activeKeyVersion := int64(0)
		options.ActiveKeyVersion = &activeKeyVersion
		pc, err := pebble_cache.NewPebbleCache(te, options)
		if err != nil {
			t.Fatal(err)
		}
		pc.Start()
		for i := range 1000 {
			remoteInstanceName := fmt.Sprintf("remote-instance-%d", i)
			r, buf := testdigest.NewRandomResourceAndBuf(t, 1000, rspb.CacheType_CAS, remoteInstanceName)
			err = pc.Set(ctx, r, buf)
			require.NoError(t, err)
			digests = append(digests, r.GetDigest())
		}
		log.Printf("Wrote %d digests", len(digests))
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		pc.TestingWaitForGC(ctx)
		pc.Stop()
	}

	for i := 1; i < int(filestore.MaxKeyVersion); i++ {
		t.Run(fmt.Sprintf("key_migration_to_v%d", i), func(t *testing.T) {
			// Now set the active key version to i (to trigger a migration)
			// and set the migration QPS low enough to ensure that
			// migrations are happening during our reads.
			flags.Set(t, "cache.pebble.migration_qps_limit", 1000)
			activeKeyVersion := int64(i)
			options.ActiveKeyVersion = &activeKeyVersion
			pc2, err := pebble_cache.NewPebbleCache(te, options)
			require.NoError(t, err)

			pc2.Start()
			defer pc2.Stop()
			startTime := time.Now()
			j := 0
			for {
				if time.Since(startTime) > 2*time.Second {
					break
				}

				i := j % len(digests)
				d := digests[i]
				j += 1

				remoteInstanceName := fmt.Sprintf("remote-instance-%d", i)
				resourceName := digest.NewResourceName(d, remoteInstanceName, rspb.CacheType_CAS, repb.DigestFunction_SHA256).ToProto()

				exists, err := pc2.Contains(ctx, resourceName)
				require.NoError(t, err)
				require.True(t, exists)

				rbuf, err := pc2.Get(ctx, resourceName)
				require.NoError(t, err)

				// Compute a digest for the bytes returned.
				d2, err := digest.Compute(bytes.NewReader(rbuf), repb.DigestFunction_SHA256)
				require.NoError(t, err)
				if d.GetHash() != d2.GetHash() {
					require.Failf(t, "Returned digest %q did not match set value: %q", d2.GetHash(), d.GetHash())
				}
			}
		})
	}
}

func generateKMSKey(t *testing.T, kmsDir string, id string) string {
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	err = os.WriteFile(filepath.Join(kmsDir, id), key, 0644)
	require.NoError(t, err)
	return "local-insecure-kms://" + id
}

func randIntN(t testing.TB, n int) int {
	i, err := rand.Int(rand.Reader, big.NewInt(int64(n)))
	require.NoError(t, err)
	return int(i.Int64())
}

func createKey(t *testing.T, env environment.Env, keyID, groupID, groupKeyURI string) (*tables.EncryptionKey, *tables.EncryptionKeyVersion) {
	kmsClient := env.GetKMS()

	masterKeyPart := make([]byte, 32)
	_, err := rand.Read(masterKeyPart)
	require.NoError(t, err)
	groupKeyPart := make([]byte, 32)
	_, err = rand.Read(groupKeyPart)
	require.NoError(t, err)

	masterAEAD, err := kmsClient.FetchMasterKey()
	require.NoError(t, err)
	encMasterKeyPart, err := masterAEAD.Encrypt(masterKeyPart, []byte(groupID))
	require.NoError(t, err)

	groupAEAD, err := kmsClient.FetchKey(groupKeyURI)
	require.NoError(t, err)
	encGroupKeyPart, err := groupAEAD.Encrypt(groupKeyPart, []byte(groupID))
	require.NoError(t, err)

	key := &tables.EncryptionKey{
		EncryptionKeyID: keyID,
		GroupID:         groupID,
	}
	keyVersion := &tables.EncryptionKeyVersion{
		EncryptionKeyID:    keyID,
		Version:            1,
		MasterEncryptedKey: encMasterKeyPart,
		GroupKeyURI:        groupKeyURI,
		GroupEncryptedKey:  encGroupKeyPart,
	}
	return key, keyVersion
}

func getCrypterEnv(t *testing.T) (*testenv.TestEnv, string) {
	kmsDir := testfs.MakeTempDir(t)
	masterKeyURI := generateKMSKey(t, kmsDir, "masterKey")

	flags.Set(t, "keystore.local_insecure_kms_directory", kmsDir)
	flags.Set(t, "keystore.master_key_uri", masterKeyURI)
	env := testenv.GetTestEnv(t)
	err := kms.Register(env)
	require.NoError(t, err)
	err = crypter_service.Register(env)
	require.NoError(t, err)
	return env, kmsDir
}

type testCrypter struct {
	enpb.UnimplementedEncryptionServiceServer
	activeKeyFunc func(ctx context.Context) (*sgpb.EncryptionMetadata, error)
}

func (c *testCrypter) SetEncryptionConfig(ctx context.Context, req *enpb.SetEncryptionConfigRequest) (*enpb.SetEncryptionConfigResponse, error) {
	return &enpb.SetEncryptionConfigResponse{}, nil
}
func (c *testCrypter) GetEncryptionConfig(ctx context.Context, req *enpb.GetEncryptionConfigRequest) (*enpb.GetEncryptionConfigResponse, error) {
	return &enpb.GetEncryptionConfigResponse{Enabled: true}, nil
}

func (c *testCrypter) ActiveKey(ctx context.Context) (*sgpb.EncryptionMetadata, error) {
	return c.activeKeyFunc(ctx)
}

func (c *testCrypter) NewEncryptor(ctx context.Context, d *repb.Digest, w interfaces.CommittedWriteCloser, em *sgpb.EncryptionMetadata) (interfaces.Encryptor, error) {
	return &metadataOnlyEncryptor{
		CommittedWriteCloser: w,
		md:                   em,
	}, nil
}

func (c *testCrypter) NewDecryptor(ctx context.Context, d *repb.Digest, r io.ReadCloser, em *sgpb.EncryptionMetadata) (interfaces.Decryptor, error) {
	return r, nil
}

type metadataOnlyEncryptor struct {
	interfaces.CommittedWriteCloser

	md *sgpb.EncryptionMetadata
}

func (e *metadataOnlyEncryptor) Metadata() *sgpb.EncryptionMetadata {
	return e.md
}

func TestEncryptionUsesSameKeyForFileRecordAndEncryptor(t *testing.T) {
	te := testenv.GetTestEnv(t)

	userID := "US123"
	groupID := "GR123"
	user := testauth.User(userID, groupID)
	user.CacheEncryptionEnabled = true
	auther := testauth.NewTestAuthenticator(t, map[string]interfaces.UserInfo{userID: user})
	te.SetAuthenticator(auther)
	ctx, err := auther.WithAuthenticatedUser(t.Context(), userID)
	require.NoError(t, err)

	var nKeysGenerated atomic.Int64
	crypter := &testCrypter{
		activeKeyFunc: func(ctx context.Context) (*sgpb.EncryptionMetadata, error) {
			// Return a new key every time ActiveKey is called.
			return &sgpb.EncryptionMetadata{
				EncryptionKeyId: fmt.Sprintf("EK%d", nKeysGenerated.Add(1)),
			}, nil
		},
	}
	te.SetCrypter(crypter)

	pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{
		RootDirectory: testfs.MakeTempDir(t),
		Partitions: []disk.Partition{{
			ID: pebble_cache.DefaultPartitionID, MaxSizeBytes: 1_000_000_000,
		}},
	})
	require.NoError(t, err)
	require.NoError(t, pc.Start())
	defer pc.Stop()

	rn, buf := testdigest.RandomCASResourceBuf(t, 100)
	require.NoError(t, pc.Set(ctx, rn, buf))

	// Make sure the Set operation used only one encryption key.
	require.Equal(t, int64(1), nKeysGenerated.Load())
}

func TestEncryption(t *testing.T) {
	maxSizeBytes := int64(1_000_000_000) // 1GB
	testCases := []struct {
		desc                   string
		maxInlineFileSizeBytes int64
		digestSize             int64
	}{
		{
			desc:                   "inline",
			maxInlineFileSizeBytes: 200,
			digestSize:             100,
		},
		{
			desc:                   "disk",
			maxInlineFileSizeBytes: 100,
			digestSize:             1000,
		},
	}

	withKey := []bool{false, true}

	for _, tc := range testCases {
		for _, isKeyAvailable := range withKey {
			desc := fmt.Sprintf("%s_is_key_available_%t", tc.desc, isKeyAvailable)
			t.Run(desc, func(t *testing.T) {
				te, kmsDir := getCrypterEnv(t)
				rootDir := testfs.MakeTempDir(t)

				userID := "US123"
				groupID := "GR123"
				groupKeyID := "EK123"
				user := testauth.User(userID, groupID)
				user.CacheEncryptionEnabled = true
				users := map[string]interfaces.UserInfo{userID: user}
				auther := testauth.NewTestAuthenticator(t, users)
				te.SetAuthenticator(auther)

				ctx, err := auther.WithAuthenticatedUser(context.Background(), userID)
				require.NoError(t, err)

				if isKeyAvailable {
					group1KeyURI := generateKMSKey(t, kmsDir, "group1Key")
					key, keyVersion := createKey(t, te, groupKeyID, groupID, group1KeyURI)
					err = te.GetDBHandle().NewQuery(ctx, "create_key").Create(key)
					require.NoError(t, err)
					err = te.GetDBHandle().NewQuery(ctx, "create_key_version").Create(keyVersion)
					require.NoError(t, err)
				}

				opts := &pebble_cache.Options{
					RootDirectory: rootDir,
					Partitions: []disk.Partition{{
						ID: pebble_cache.DefaultPartitionID, MaxSizeBytes: maxSizeBytes,
					}},
				}
				pc, err := pebble_cache.NewPebbleCache(te, opts)
				require.NoError(t, err)
				err = pc.Start()
				require.NoError(t, err)

				rn, buf := testdigest.RandomCASResourceBuf(t, tc.digestSize)
				err = pc.Set(ctx, rn, buf)
				if !isKeyAvailable {
					require.ErrorContains(t, err, "no key available")
				} else {
					readBuf, err := pc.Get(ctx, rn)
					require.NoError(t, err)
					require.Equal(t, buf, readBuf)
				}

				err = pc.Stop()
				require.NoError(t, err)
			})
		}
	}
}

func TestReadEncryptedWrongDigestSize(t *testing.T) {
	maxSizeBytes := int64(1_000_000_000) // 1GB
	te, kmsDir := getCrypterEnv(t)
	rootDir := testfs.MakeTempDir(t)

	userID := "US123"
	groupID := "GR123"
	groupKeyID := "EK123"
	user := testauth.User(userID, groupID)
	user.CacheEncryptionEnabled = true
	users := map[string]interfaces.UserInfo{userID: user}
	auther := testauth.NewTestAuthenticator(t, users)
	te.SetAuthenticator(auther)

	ctx, err := auther.WithAuthenticatedUser(context.Background(), userID)
	require.NoError(t, err)

	group1KeyURI := generateKMSKey(t, kmsDir, "group1Key")
	key, keyVersion := createKey(t, te, groupKeyID, groupID, group1KeyURI)
	err = te.GetDBHandle().NewQuery(ctx, "create_key").Create(key)
	require.NoError(t, err)
	err = te.GetDBHandle().NewQuery(ctx, "create_key_version").Create(keyVersion)
	require.NoError(t, err)

	opts := &pebble_cache.Options{
		RootDirectory: rootDir,
		Partitions: []disk.Partition{{
			ID: pebble_cache.DefaultPartitionID, MaxSizeBytes: maxSizeBytes,
		}},
	}
	pc, err := pebble_cache.NewPebbleCache(te, opts)
	require.NoError(t, err)
	err = pc.Start()
	require.NoError(t, err)

	rn, buf := testdigest.RandomCASResourceBuf(t, 100)
	err = pc.Set(ctx, rn, buf)
	require.NoError(t, err)

	// Pass a different digest size to Get. It should not affect Get.
	rn.Digest.SizeBytes = 1
	readBuf, err := pc.Get(ctx, rn)
	require.NoError(t, err)
	require.Equal(t, buf, readBuf)

	err = pc.Stop()
	require.NoError(t, err)
}

// The same digest encrypted/unencrypted should be able to co-exist in the
// cache.
func TestEncryptedUnencryptedSameDigest(t *testing.T) {
	activeKeyVersion := int64(3)

	testCases := []struct {
		desc                   string
		maxInlineFileSizeBytes int64
		digestSize             int64
	}{
		{
			desc:                   "inline",
			maxInlineFileSizeBytes: 200,
			digestSize:             100,
		},
		{
			desc:                   "disk",
			maxInlineFileSizeBytes: 100,
			digestSize:             1000,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			te, kmsDir := getCrypterEnv(t)

			userID := "US123"
			groupID := "GR123"
			user := testauth.User(userID, groupID)
			user.CacheEncryptionEnabled = true
			users := map[string]interfaces.UserInfo{userID: user}
			auther := testauth.NewTestAuthenticator(t, users)
			te.SetAuthenticator(auther)

			rootDir := testfs.MakeTempDir(t)
			maxSizeBytes := int64(1_000_000_000) // 1GB
			ctx := context.Background()

			groupKeyID := "EK456"
			group1KeyURI := generateKMSKey(t, kmsDir, "group1Key")
			key, keyVersion := createKey(t, te, groupKeyID, groupID, group1KeyURI)
			err := te.GetDBHandle().NewQuery(ctx, "create_key").Create(key)
			require.NoError(t, err)
			err = te.GetDBHandle().NewQuery(ctx, "create_key_version").Create(keyVersion)
			require.NoError(t, err)

			opts := &pebble_cache.Options{
				RootDirectory: rootDir,
				Partitions: []disk.Partition{{
					ID: pebble_cache.DefaultPartitionID, MaxSizeBytes: maxSizeBytes,
				}},
				MaxInlineFileSizeBytes: tc.maxInlineFileSizeBytes,
				ActiveKeyVersion:       &activeKeyVersion,
			}
			pc, err := pebble_cache.NewPebbleCache(te, opts)
			require.NoError(t, err)
			err = pc.Start()
			require.NoError(t, err)

			userCtx, err := auther.WithAuthenticatedUser(context.Background(), userID)
			require.NoError(t, err)
			anonCtx := getAnonContext(t, te)

			rn, buf := testdigest.RandomCASResourceBuf(t, tc.digestSize)
			err = pc.Set(anonCtx, rn, buf)
			require.NoError(t, err)
			err = pc.Set(userCtx, rn, buf)
			require.NoError(t, err)

			readBuf, err := pc.Get(userCtx, rn)
			require.NoError(t, err)
			if !bytes.Equal(buf, readBuf) {
				require.FailNow(t, "original text and decrypted text didn't match")
			}

			readBuf, err = pc.Get(anonCtx, rn)
			require.NoError(t, err)
			if !bytes.Equal(buf, readBuf) {
				require.FailNow(t, "original text and read text didn't match")
			}
			err = pc.Stop()
			require.NoError(t, err)

		})
	}
}

func TestEncryptionAndCompression(t *testing.T) {
	maxInlineFileSizeBytes := int64(1024)

	te, kmsDir := getCrypterEnv(t)

	userID := "US123"
	groupID := "GR123"
	groupKeyID := "EK123"
	user := testauth.User(userID, groupID)
	user.CacheEncryptionEnabled = true
	users := map[string]interfaces.UserInfo{userID: user}
	auther := testauth.NewTestAuthenticator(t, users)
	te.SetAuthenticator(auther)

	ctx, err := auther.WithAuthenticatedUser(context.Background(), userID)
	require.NoError(t, err)

	group1KeyURI := generateKMSKey(t, kmsDir, "group1Key")
	key, keyVersion := createKey(t, te, groupKeyID, groupID, group1KeyURI)
	err = te.GetDBHandle().NewQuery(ctx, "create_key").Create(key)
	require.NoError(t, err)
	err = te.GetDBHandle().NewQuery(ctx, "create_key_version").Create(keyVersion)
	require.NoError(t, err)

	testParams := []struct {
		desc     string
		blobSize int64
	}{
		{
			desc:     "disk_multiple_compression_chunk",
			blobSize: pebble_cache.CompressorBufSizeBytes + 1,
		},
		{
			desc:     "inline",
			blobSize: maxInlineFileSizeBytes - 100,
		},
	}

	testCases := []struct {
		name              string
		isWriteCompressed bool
		isReadCompressed  bool
		testOffset        bool
	}{
		{
			name:              "write_compressed_read_compressed",
			isWriteCompressed: true,
			isReadCompressed:  true,
		},
		{
			name:              "write_compressed_read_decompressed",
			isWriteCompressed: true,
			isReadCompressed:  false,
		},
		{
			name:              "write_compressed_read_decompressed_offset",
			isWriteCompressed: true,
			isReadCompressed:  false,
		},
		{
			name:              "write_uncompressed_read_compressed",
			isWriteCompressed: false,
			isReadCompressed:  true,
		},
		{
			name:              "write_uncompressed_read_decompressed",
			isWriteCompressed: false,
			isReadCompressed:  false,
		},
		{
			name:              "write_uncompressed_read_decompressed_offset",
			isWriteCompressed: false,
			isReadCompressed:  false,
		},
	}

	for _, tp := range testParams {
		rootDir := testfs.MakeTempDir(t)
		maxSizeBytes := int64(1_000_000_000) // 1GB
		opts := &pebble_cache.Options{
			RootDirectory: rootDir,
			Partitions: []disk.Partition{{
				ID: pebble_cache.DefaultPartitionID, MaxSizeBytes: maxSizeBytes,
			}},
		}
		pc, err := pebble_cache.NewPebbleCache(te, opts)
		require.NoError(t, err)
		err = pc.Start()
		require.NoError(t, err)

		// Make blob big enough to require multiple chunks to compress
		decompressedRN, blob := testdigest.RandomCompressibleCASResourceBuf(t, tp.blobSize, "" /*instanceName*/)
		compressedBuf := compression.CompressZstd(nil, blob)

		compressedRN := proto.Clone(decompressedRN).(*rspb.ResourceName)
		compressedRN.Compressor = repb.Compressor_ZSTD

		for _, tc := range testCases {
			desc := fmt.Sprintf("%s_%s", tc.name, tp.desc)
			t.Run(desc, func(t *testing.T) {
				var dataToWrite []byte
				var rnToWrite, rnToRead *rspb.ResourceName
				if tc.isWriteCompressed {
					dataToWrite = compressedBuf
					rnToWrite = compressedRN
				} else {
					dataToWrite = blob
					rnToWrite = decompressedRN
				}
				if tc.isReadCompressed {
					rnToRead = compressedRN
				} else {
					rnToRead = decompressedRN
				}
				writeResource(t, ctx, pc, rnToWrite, dataToWrite)

				// Read data
				readOffset := int64(0)
				readLimit := int64(0)
				if tc.testOffset {
					readOffset = int64(tp.blobSize) - 30
					readLimit = 20
				}
				data := readResource(t, ctx, pc, rnToRead, readOffset, readLimit)
				if tc.isReadCompressed {
					data, err = compression.DecompressZstd(nil, data)
					require.NoError(t, err)
				}
				expectedReadData := blob
				if tc.testOffset {
					expectedReadData = blob[readOffset : readOffset+readLimit]
				}
				require.Equal(t, expectedReadData, data)
			})
		}

		err = pc.Stop()
		require.NoError(t, err)
	}
}

func benchmarkGetMulti(b *testing.B, pc *pebble_cache.PebbleCache, ctx context.Context, digestSizeBytes int64) {
	digestKeys := make([]*rspb.ResourceName, 0, 100)
	for range 100 {
		r, buf := testdigest.NewRandomResourceAndBuf(b, digestSizeBytes, rspb.CacheType_CAS, "" /*instanceName*/)
		digestKeys = append(digestKeys, r)
		if err := pc.Set(ctx, r, buf); err != nil {
			b.Fatalf("Error setting %q in cache: %s", r.GetDigest().GetHash(), err.Error())
		}
	}

	randomDigests := func(n int) []*rspb.ResourceName {
		r := make([]*rspb.ResourceName, 0, n)
		offset := randIntN(b, len(digestKeys))
		for i := range n {
			r = append(r, digestKeys[(i+offset)%len(digestKeys)])
		}
		return r
	}

	b.ReportAllocs()
	b.StopTimer()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		keys := randomDigests(len(digestKeys))

		b.StartTimer()
		m, err := pc.GetMulti(ctx, keys)
		if err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if len(m) != len(keys) {
			b.Fatalf("Response was incomplete, asked for %d, got %d", len(keys), len(m))
		}
	}
}

func BenchmarkGetMulti(b *testing.B) {
	*log.LogLevel = "error"
	*log.IncludeShortFileName = true
	log.Configure()

	te := testenv.GetTestEnv(b)
	te.SetAuthenticator(testauth.NewTestAuthenticator(b, emptyUserMap))
	ctx := getAnonContext(b, te)

	maxSizeBytes := int64(100_000_000)
	rootDir := testfs.MakeTempDir(b)
	pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{RootDirectory: rootDir, MaxSizeBytes: maxSizeBytes})
	if err != nil {
		b.Fatal(err)
	}
	pc.Start()
	defer pc.Stop()

	sizes := []int64{1024, 1024 * 1024, 10 * 1024 * 1024}
	for _, size := range sizes {
		name := fmt.Sprintf("size=%s", units.BytesSize(float64(size)))
		b.Run(name, func(b *testing.B) {
			benchmarkGetMulti(b, pc, ctx, size)
		})
	}
}

func benchmarkFindMissing(b *testing.B, pc *pebble_cache.PebbleCache, ctx context.Context, digestSizeBytes int64, present bool) {
	digestKeys := make([]*rspb.ResourceName, 0, 100)
	for range 100 {
		r, buf := testdigest.RandomCASResourceBuf(b, digestSizeBytes)
		digestKeys = append(digestKeys, r)
		if present {
			if err := pc.Set(ctx, r, buf); err != nil {
				b.Fatalf("Error setting %q in cache: %s", r.GetDigest().GetHash(), err.Error())
			}
		}
	}

	randomDigests := func(n int) []*rspb.ResourceName {
		r := make([]*rspb.ResourceName, 0, n)
		offset := randIntN(b, len(digestKeys))
		for i := range n {
			r = append(r, digestKeys[(i+offset)%len(digestKeys)])
		}
		return r
	}

	b.ReportAllocs()
	b.StopTimer()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		keys := randomDigests(len(digestKeys))

		b.StartTimer()
		missing, err := pc.FindMissing(ctx, keys)
		if err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if present {
			if len(missing) != 0 {
				b.Fatalf("Missing: %+v, but all digests should be present", missing)
			}
		} else {
			if len(missing) != len(keys) {
				b.Fatalf("Missing: %v, but all %v digests should be missing", len(missing), len(keys))
			}
		}
	}
}

func BenchmarkFindMissing(b *testing.B) {
	*log.LogLevel = "error"
	*log.IncludeShortFileName = true
	log.Configure()
	te := testenv.GetTestEnv(b)
	te.SetAuthenticator(testauth.NewTestAuthenticator(b, emptyUserMap))
	ctx := getAnonContext(b, te)

	// Make sure there's no eviction to avoid muddying up the benchmark.
	maxSizeBytes := int64(1_000_000_000_000)

	for _, storage := range []struct {
		name                   string
		digestSizeBytes        int64
		maxInlineFileSizeBytes int64
	}{
		{"512B-inline", 512, 1024},
		{"32KiB-inline", 32 * 1024, 64 * 1024},
		{"1KiB-external", 1024, 1024},
	} {
		for _, present := range []bool{true, false} {
			rootDir := testfs.MakeTempDir(b)
			pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{
				RootDirectory:          rootDir,
				MaxSizeBytes:           maxSizeBytes,
				MaxInlineFileSizeBytes: storage.maxInlineFileSizeBytes,
			})
			if err != nil {
				b.Fatal(err)
			}
			pc.Start()
			name := fmt.Sprintf("storage=%s/present=%v", storage.name, present)
			b.Run(name, func(b *testing.B) {
				benchmarkFindMissing(b, pc, ctx, storage.digestSizeBytes, present)
			})
			if err := pc.Stop(); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func benchmarkContains1(b *testing.B, pc *pebble_cache.PebbleCache, ctx context.Context, digestSizeBytes int64) {
	digestKeys := make([]*rspb.ResourceName, 0, 100)
	for range 100 {
		r, buf := testdigest.RandomCASResourceBuf(b, digestSizeBytes)
		digestKeys = append(digestKeys, r)
		if err := pc.Set(ctx, r, buf); err != nil {
			b.Fatalf("Error setting %q in cache: %s", r.GetDigest().GetHash(), err.Error())
		}
	}

	b.ReportAllocs()
	b.StopTimer()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		d := digestKeys[randIntN(b, len(digestKeys))]
		b.StartTimer()
		found, err := pc.Contains(ctx, d)
		b.StopTimer()
		if err != nil {
			b.Fatal(err)
		}
		if !found {
			b.Fatalf("All digests should be present")
		}
	}
}

func BenchmarkContains1(b *testing.B) {
	*log.LogLevel = "error"
	*log.IncludeShortFileName = true
	log.Configure()
	te := testenv.GetTestEnv(b)
	te.SetAuthenticator(testauth.NewTestAuthenticator(b, emptyUserMap))
	ctx := getAnonContext(b, te)

	maxSizeBytes := int64(100_000_000)
	rootDir := testfs.MakeTempDir(b)
	pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{RootDirectory: rootDir, MaxSizeBytes: maxSizeBytes})
	if err != nil {
		b.Fatal(err)
	}
	pc.Start()
	defer pc.Stop()

	sizes := []int64{1024, 1024 * 1024, 10 * 1024 * 1024}
	for _, size := range sizes {
		name := fmt.Sprintf("size=%s", units.BytesSize(float64(size)))
		b.Run(name, func(b *testing.B) {
			benchmarkContains1(b, pc, ctx, size)
		})
	}
}

func benchmarkSet(b *testing.B, pc *pebble_cache.PebbleCache, ctx context.Context, digestSizeBytes int64) {
	b.ReportAllocs()
	b.StopTimer()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		r, buf := testdigest.RandomCASResourceBuf(b, digestSizeBytes)
		b.StartTimer()
		err := pc.Set(ctx, r, buf)
		b.StopTimer()
		if err != nil {
			b.Fatalf("Error setting %q in cache: %s", r.GetDigest().GetHash(), err.Error())
		}
	}
}

func BenchmarkSet(b *testing.B) {
	*log.LogLevel = "error"
	*log.IncludeShortFileName = true
	log.Configure()

	te := testenv.GetTestEnv(b)
	te.SetAuthenticator(testauth.NewTestAuthenticator(b, emptyUserMap))
	ctx := getAnonContext(b, te)

	maxSizeBytes := int64(100_000_000)
	rootDir := testfs.MakeTempDir(b)
	pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{RootDirectory: rootDir, MaxSizeBytes: maxSizeBytes})
	if err != nil {
		b.Fatal(err)
	}
	pc.Start()
	defer pc.Stop()

	sizes := []int64{1024, 1024 * 1024, 10 * 1024 * 1024}
	for _, size := range sizes {
		name := fmt.Sprintf("size=%s", units.BytesSize(float64(size)))
		b.Run(name, func(b *testing.B) {
			benchmarkSet(b, pc, ctx, size)
		})
	}
}

func TestSampling(t *testing.T) {
	activeKeyVersion := int64(4)

	te, kmsDir := getCrypterEnv(t)

	userID := "US123"
	groupID := "GR123"
	groupKeyID := "EK123"
	user := testauth.User(userID, groupID)
	user.CacheEncryptionEnabled = true
	users := map[string]interfaces.UserInfo{userID: user}
	auther := testauth.NewTestAuthenticator(t, users)
	te.SetAuthenticator(auther)

	ctx, err := auther.WithAuthenticatedUser(context.Background(), userID)
	require.NoError(t, err)

	group1KeyURI := generateKMSKey(t, kmsDir, "group1Key")
	key, keyVersion := createKey(t, te, groupKeyID, groupID, group1KeyURI)
	err = te.GetDBHandle().NewQuery(ctx, "create_key").Create(key)
	require.NoError(t, err)
	err = te.GetDBHandle().NewQuery(ctx, "create_key_version").Create(keyVersion)
	require.NoError(t, err)

	minEvictionAge := 1 * time.Hour
	evictionTimeout := 15 * time.Second
	evictionPollInterval := 100 * time.Millisecond
	// Each unsuccessful poll advances the fake clock to wake the sampler. Keep
	// newer entries ineligible throughout the entire polling window.
	maxClockAdvance := time.Duration(evictionTimeout/evictionPollInterval) * pebble_cache.SamplerSleepDuration
	newerAtimeGap := maxClockAdvance + time.Minute
	require.Less(t, newerAtimeGap, minEvictionAge)

	clock := clockwork.NewFakeClock()
	opts := &pebble_cache.Options{
		RootDirectory: testfs.MakeTempDir(t),
		Partitions: []disk.Partition{{
			ID: pebble_cache.DefaultPartitionID,
			// Force all entries to be evicted as soon as they pass the minimum
			// eviction age.
			MaxSizeBytes: 2,
		}},
		MinEvictionAge:   &minEvictionAge,
		Clock:            clock,
		ActiveKeyVersion: &activeKeyVersion,
		SamplesPerBatch:  new(50),
		// Never update atime so we can check if something has been evicted
		// without preventing its eviction.
		AtimeUpdateThreshold: new(time.Duration(math.MaxInt64)),
	}
	pc, err := pebble_cache.NewPebbleCache(te, opts)
	require.NoError(t, err)
	err = pc.Start()
	require.NoError(t, err)

	rn, buf := testdigest.RandomCASResourceBuf(t, 100)
	anonCtx := getAnonContext(t, te)
	err = pc.Set(anonCtx, rn, buf)
	require.NoError(t, err)

	// Advance time (to force newer atime) and write the same digest
	// encrypted. The encrypted key should have the same digest prefix as the
	// unencrypted key and come before the unencrypted key in lexicographical
	// order.
	clock.Advance(newerAtimeGap)
	err = pc.Set(ctx, rn, buf)
	require.NoError(t, err)

	// Write some random digests as well.
	var randomResources []*rspb.ResourceName
	for range 10 {
		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		anonCtx := getAnonContext(t, te)
		err = pc.Set(anonCtx, rn, buf)
		require.NoError(t, err)
		randomResources = append(randomResources, rn)
	}

	// Now advance the clock to the min eviction age to allow eviction to
	// kick in. The unencrypted test digest should be evicted. Keep the newer
	// entries younger by the full atime gap, since waitForEviction advances the
	// fake clock while waking the sampler.
	clock.Advance(minEvictionAge - newerAtimeGap)

	waitForEviction := func() {
		for i := 0; i < int(evictionTimeout/evictionPollInterval); i++ {
			if exists, err := pc.Contains(anonCtx, rn); err == nil && !exists {
				log.Infof("i = %d: unencrypted test digest is evicted", i)
				return
			}
			time.Sleep(evictionPollInterval)
			// generateSamplesForEviction might be sleeping, so advance
			// enough to wake it up. Alternatively, we could call
			// pc.Start() after the cache already has some data so that
			// generateSamplesForEviction never sleeps.
			clock.Advance(pebble_cache.SamplerSleepDuration)
		}
		t.Fatalf("unencrypted test digest (%v) is not evicted after %v", rn, evictionTimeout)
	}
	waitForEviction()

	// The unencrypted key should no longer exist.
	unencryptedExists, err := pc.Contains(anonCtx, rn)
	require.NoError(t, err)
	require.False(t, unencryptedExists)

	// The encrypted key should still exist.
	encryptedExists, err := pc.Contains(ctx, rn)
	require.NoError(t, err)
	require.True(t, encryptedExists)

	// The other random digests should also exist.
	for _, rr := range randomResources {
		exists, err := pc.Contains(anonCtx, rr)
		require.NoError(t, err)
		require.True(t, exists)
	}

	err = pc.Stop()
	require.NoError(t, err)
}

func TestRatchetDB(t *testing.T) {
	rootDir := testfs.MakeTempDir(t)

	// Init DB with default Pebble v1 format (FormatMostCompatible).
	dbV1, err := pebblev1.Open(rootDir, &pebblev1.Options{})
	require.NoError(t, err)
	require.Equal(t, pebblev1.FormatMostCompatible, dbV1.FormatMajorVersion(), "expected new dbV1 to be at most compatible format")
	err = dbV1.Set([]byte("key"), []byte("value"), &pebblev1.WriteOptions{Sync: true})
	require.NoError(t, err)
	err = dbV1.Close()
	require.NoError(t, err)

	// Create pebble_cache to upgrade the DB via the v1->013 bridge and v2
	// auto-ratchet.
	te := testenv.GetTestEnv(t)
	maxSizeBytes := int64(1_000_000_000) // 1GB
	pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{RootDirectory: rootDir, MaxSizeBytes: maxSizeBytes, EnableAutoRatchet: true})
	require.NoError(t, err)
	err = pc.Start()
	require.NoError(t, err)
	err = pc.Stop()
	require.NoError(t, err)
	desc, err := pebble.Peek(rootDir, vfs.Default)
	require.NoError(t, err)
	require.Equal(t, pebble.FormatVirtualSSTables, desc.FormatMajorVersion, "db should be ratcheted to the default auto-ratchet format")

	// Verify the unflushed WAL entry survived and a Pebble v1 binary can still
	// open the DB at FormatVirtualSSTables (016) for safe rollback.
	reopenedV1, err := pebblev1.Open(rootDir, &pebblev1.Options{})
	require.NoError(t, err)
	defer reopenedV1.Close()
	val, closer, err := reopenedV1.Get([]byte("key"))
	require.NoError(t, err)
	require.Equal(t, "value", string(val))
	require.NoError(t, closer.Close())
}

func TestV1RatchetBridge(t *testing.T) {
	const (
		testKey   = "bridge-test-key"
		testValue = "bridge-test-value"
	)

	initV1DB := func(t *testing.T, dir string, format pebblev1.FormatMajorVersion) {
		t.Helper()
		db, err := pebblev1.Open(dir, &pebblev1.Options{FormatMajorVersion: format})
		require.NoError(t, err)
		require.Equal(t, format, db.FormatMajorVersion())
		require.NoError(t, db.Set([]byte(testKey), []byte(testValue), pebblev1.Sync))
		require.NoError(t, db.Flush())
		require.NoError(t, db.Close())
	}

	initV2DB := func(t *testing.T, dir string, format pebble.FormatMajorVersion) {
		t.Helper()
		db, err := pebble.Open(dir, &pebble.Options{FormatMajorVersion: format})
		require.NoError(t, err)
		require.Equal(t, format, db.FormatMajorVersion())
		require.NoError(t, db.Set([]byte(testKey), []byte(testValue), pebble.Sync))
		require.NoError(t, db.Flush())
		require.NoError(t, db.Close())
	}

	for _, tc := range []struct {
		name              string
		setup             func(t *testing.T, dir string)
		enableAutoRatchet bool
		wantFormat        pebble.FormatMajorVersion
		expectData        bool
	}{
		{
			name:              "empty_dir_auto_ratchet_off",
			enableAutoRatchet: false,
			wantFormat:        pebble.FormatMinSupported,
		},
		{
			name:              "empty_dir_auto_ratchet_on",
			enableAutoRatchet: true,
			wantFormat:        pebble.FormatVirtualSSTables,
		},
		{
			name: "v1_format_001_auto_ratchet_off",
			setup: func(t *testing.T, dir string) {
				initV1DB(t, dir, pebblev1.FormatMostCompatible)
			},
			enableAutoRatchet: false,
			wantFormat:        pebble.FormatFlushableIngest,
			expectData:        true,
		},
		{
			name: "v1_format_001_auto_ratchet_on",
			setup: func(t *testing.T, dir string) {
				initV1DB(t, dir, pebblev1.FormatMostCompatible)
			},
			enableAutoRatchet: true,
			wantFormat:        pebble.FormatVirtualSSTables,
			expectData:        true,
		},
		{
			name: "v1_format_001_crashed_002_auto_ratchet_off",
			setup: func(t *testing.T, dir string) {
				initV1DB(t, dir, pebblev1.FormatMostCompatible)
				// Simulate a crash mid-001->002 upgrade: marker.manifest.*
				// exists alongside CURRENT, but marker.format-version.* has not
				// been finalized yet. pebblev2.Peek reports Exists=true with
				// FormatMajorVersion=0 in this state.
				markerPath := filepath.Join(dir, "marker.manifest.000001.MANIFEST-000001")
				require.NoError(t, os.WriteFile(markerPath, nil, 0644))
			},
			enableAutoRatchet: false,
			wantFormat:        pebble.FormatFlushableIngest,
			expectData:        true,
		},
		{
			name: "v1_format_003_auto_ratchet_off",
			setup: func(t *testing.T, dir string) {
				initV1DB(t, dir, pebblev1.FormatVersioned)
			},
			enableAutoRatchet: false,
			wantFormat:        pebble.FormatFlushableIngest,
			expectData:        true,
		},
		{
			name: "v1_format_003_auto_ratchet_on",
			setup: func(t *testing.T, dir string) {
				initV1DB(t, dir, pebblev1.FormatVersioned)
			},
			enableAutoRatchet: true,
			wantFormat:        pebble.FormatVirtualSSTables,
			expectData:        true,
		},
		{
			name: "v1_format_013_auto_ratchet_off",
			setup: func(t *testing.T, dir string) {
				initV1DB(t, dir, pebblev1.FormatFlushableIngest)
			},
			enableAutoRatchet: false,
			wantFormat:        pebble.FormatFlushableIngest,
			expectData:        true,
		},
		{
			name: "v1_format_013_auto_ratchet_on",
			setup: func(t *testing.T, dir string) {
				initV1DB(t, dir, pebblev1.FormatFlushableIngest)
			},
			enableAutoRatchet: true,
			wantFormat:        pebble.FormatVirtualSSTables,
			expectData:        true,
		},
		{
			name: "v2_only_format_auto_ratchet_off",
			setup: func(t *testing.T, dir string) {
				initV2DB(t, dir, pebble.FormatNewest)
			},
			enableAutoRatchet: false,
			wantFormat:        pebble.FormatNewest,
			expectData:        true,
		},
		{
			name: "v2_only_format_auto_ratchet_on",
			setup: func(t *testing.T, dir string) {
				initV2DB(t, dir, pebble.FormatNewest)
			},
			enableAutoRatchet: true,
			wantFormat:        pebble.FormatNewest,
			expectData:        true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rootDir := testfs.MakeTempDir(t)
			if tc.setup != nil {
				tc.setup(t, rootDir)
			}

			te := testenv.GetTestEnv(t)
			pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{
				RootDirectory:     rootDir,
				MaxSizeBytes:      1_000_000_000,
				EnableAutoRatchet: tc.enableAutoRatchet,
			})
			require.NoError(t, err)
			require.NoError(t, pc.Start())
			require.NoError(t, pc.Stop())

			desc, err := pebble.Peek(rootDir, vfs.Default)
			require.NoError(t, err)
			require.True(t, desc.Exists)
			require.Equal(t, tc.wantFormat, desc.FormatMajorVersion)

			if tc.expectData {
				db, err := pebble.Open(rootDir, &pebble.Options{})
				require.NoError(t, err)
				defer db.Close()
				val, closer, err := db.Get([]byte(testKey))
				require.NoError(t, err)
				require.Equal(t, testValue, string(val))
				require.NoError(t, closer.Close())
			}
		})
	}
}

func TestAutoRatchetFormatMajorVersionValidation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		version    uint64
		expectErr  bool
		wantFormat pebble.FormatMajorVersion
	}{
		{name: "zero_invalid", version: 0, expectErr: true},
		{name: "legacy_v1_min_clamped", version: uint64(pebblev1.FormatMostCompatible), wantFormat: pebble.FormatMinSupported},
		{name: "legacy_v1_below_min_supported_clamped", version: uint64(pebble.FormatMinSupported) - 1, wantFormat: pebble.FormatMinSupported},
		{name: "min_supported", version: uint64(pebble.FormatMinSupported), wantFormat: pebble.FormatMinSupported},
		{name: "newest", version: uint64(pebble.FormatNewest), wantFormat: pebble.FormatNewest},
		{name: "above_newest", version: uint64(pebble.FormatNewest) + 1, expectErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "cache.pebble.auto_ratchet_format_major_version", tc.version)
			rootDir := testfs.MakeTempDir(t)
			te := testenv.GetTestEnv(t)
			pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{
				RootDirectory:     rootDir,
				MaxSizeBytes:      1_000_000_000,
				EnableAutoRatchet: true,
			})
			if tc.expectErr {
				require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %v", err)
				return
			}
			require.NoError(t, err)
			require.NoError(t, pc.Start())
			require.NoError(t, pc.Stop())

			desc, err := pebble.Peek(rootDir, vfs.Default)
			require.NoError(t, err)
			require.True(t, desc.Exists)
			require.Equal(t, tc.wantFormat, desc.FormatMajorVersion)
		})
	}
}

func TestGCSBlobStorage(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	clock := clockwork.NewFakeClock()
	ctx := getAnonContext(t, te)

	var minGCSFileSize int64 = 1
	var gcsTTLDays int64 = 1

	mockGCS := mockgcs.New(clock)
	mockGCS.SetBucketCustomTimeTTL(ctx, gcsTTLDays)
	fileStorer := filestore.New(filestore.WithGCSBlobstore(mockGCS, "app-name"))
	options := &pebble_cache.Options{
		RootDirectory:          testfs.MakeTempDir(t),
		MaxSizeBytes:           int64(1_000_000), // 1MB
		Clock:                  clock,
		FileStorer:             fileStorer,
		MaxInlineFileSizeBytes: 1,
		MinGCSFileSizeBytes:    &minGCSFileSize,
		GCSTTLDays:             &gcsTTLDays,
	}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	if err != nil {
		t.Fatal(err)
	}

	require.NoError(t, pc.Start())
	defer pc.Stop()

	sampleData := make(map[*rspb.ResourceName][]byte)
	for range 10 {
		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		sampleData[rn] = buf

		rn, buf = testdigest.RandomACResourceBuf(t, 100)
		sampleData[rn] = buf
	}

	// Write some data.
	var written []*rspb.ResourceName
	for rn, buf := range sampleData {
		require.NoError(t, pc.Set(ctx, rn, buf))
		written = append(written, rn)
	}

	// Advance the clock half of the TTL
	clock.Advance(12 * time.Hour)

	// Ensure everything is found
	for _, rn := range written {
		exists, err := pc.Contains(ctx, rn)
		require.NoError(t, err)
		assert.True(t, exists)
	}

	// Even 1 hour before ttl
	clock.Advance(11 * time.Hour)
	for _, rn := range written {
		exists, err := pc.Contains(ctx, rn)
		require.NoError(t, err)
		assert.True(t, exists, rn)
	}

	// But not after the TTL has passed.
	clock.Advance(2 * time.Hour)
	for _, rn := range written {
		exists, err := pc.Contains(ctx, rn)
		require.NoError(t, err)
		assert.False(t, exists, rn)
	}
}

// requireReferenceFieldsMatchMetadata checks that ref's fields describe the
// same blob as its legacy metadata field.
func requireReferenceFieldsMatchMetadata(t *testing.T, ref *refpb.Reference, bucket string) {
	md := ref.GetMetadata()
	fr := md.GetFileRecord()
	require.True(t, proto.Equal(fr.GetDigest(), ref.GetResource().GetDigest()))
	require.Equal(t, fr.GetIsolation().GetRemoteInstanceName(), ref.GetResource().GetInstanceName())
	require.Equal(t, fr.GetCompressor(), ref.GetResource().GetCompressor())
	require.Equal(t, fr.GetIsolation().GetCacheType(), ref.GetResource().GetCacheType())
	require.Equal(t, fr.GetDigestFunction(), ref.GetResource().GetDigestFunction())
	require.Equal(t, md.GetStoredSizeBytes(), ref.GetStoredSizeBytes())
	if em := md.GetEncryptionMetadata(); em != nil {
		require.Equal(t, em.GetEncryptionKeyId(), ref.GetEncryption().GetKeyId())
		require.Equal(t, em.GetVersion(), ref.GetEncryption().GetVersion())
	} else {
		require.Nil(t, ref.GetEncryption())
	}
	gcs := md.GetStorageMetadata().GetGcsMetadata()
	require.NotNil(t, ref.GetGcs())
	require.Equal(t, bucket, ref.GetGcs().GetBucket())
	require.Equal(t, gcs.GetBlobName(), ref.GetGcs().GetBlobName())
	require.Equal(t, gcs.GetLastCustomTimeUsec(), ref.GetGcs().GetLastCustomTimeUsec())
	require.Equal(t, gcs.GetShared(), ref.GetGcs().GetShared())
}

func TestReadReference(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	clock := clockwork.NewFakeClock()
	ctx := getAnonContext(t, te)

	var minGCSFileSize int64 = 100
	var gcsTTLDays int64 = 1

	mockGCS := mockgcs.New(clock)
	require.NoError(t, mockGCS.SetBucketCustomTimeTTL(ctx, gcsTTLDays))
	fileStorer := filestore.New(filestore.WithGCSBlobstore(mockGCS, "app-name"), filestore.WithClock(clock))
	options := &pebble_cache.Options{
		RootDirectory:          testfs.MakeTempDir(t),
		MaxSizeBytes:           int64(1_000_000), // 1MB
		Clock:                  clock,
		FileStorer:             fileStorer,
		GCSBlobstore:           mockGCS,
		MaxInlineFileSizeBytes: 10,
		MinGCSFileSizeBytes:    &minGCSFileSize,
		GCSTTLDays:             &gcsTTLDays,
		GCSBucket:              "test-bucket",
	}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	require.NoError(t, err)
	require.NoError(t, pc.Start())
	defer pc.Stop()

	// Blobs at or above minGCSFileSize live in GCS and are referenceable.
	gcsRN, gcsBuf := testdigest.RandomCASResourceBuf(t, 100)
	require.NoError(t, pc.Set(ctx, gcsRN, gcsBuf))

	ref, err := pc.ReadReference(ctx, gcsRN)
	require.NoError(t, err)
	require.NotEmpty(t, ref.GetMetadata().GetStorageMetadata().GetGcsMetadata().GetBlobName())
	require.Equal(t, gcsRN.GetDigest().GetHash(), ref.GetMetadata().GetFileRecord().GetDigest().GetHash())
	requireReferenceFieldsMatchMetadata(t, ref, "test-bucket")

	// The reference should carry everything needed to read unencrypted bytes
	// back out of GCS without going through this cache.
	r, err := mockGCS.Reader(ctx, ref.GetMetadata().GetStorageMetadata().GetGcsMetadata().GetBlobName(), 0, 0)
	require.NoError(t, err)
	defer r.Close()
	blobBuf, err := io.ReadAll(r)
	require.NoError(t, err)
	require.EqualValues(t, len(blobBuf), ref.GetMetadata().GetStoredSizeBytes())
	if ref.GetMetadata().GetFileRecord().GetCompressor() == repb.Compressor_ZSTD {
		blobBuf, err = compression.DecompressZstd(nil, blobBuf)
		require.NoError(t, err)
	}
	require.Equal(t, gcsBuf, blobBuf)

	// Inlined blobs and blobs on local disk are not in shared storage, so
	// they have no reference.
	inlineRN, inlineBuf := testdigest.RandomCASResourceBuf(t, 1)
	require.NoError(t, pc.Set(ctx, inlineRN, inlineBuf))
	_, err = pc.ReadReference(ctx, inlineRN)
	require.True(t, status.IsNotFoundError(err), "expected NotFound, got %v", err)

	diskRN, diskBuf := testdigest.RandomCASResourceBuf(t, 50)
	require.NoError(t, pc.Set(ctx, diskRN, diskBuf))
	_, err = pc.ReadReference(ctx, diskRN)
	require.True(t, status.IsNotFoundError(err), "expected NotFound, got %v", err)

	// Missing resources have no reference either.
	missingRN, _ := testdigest.RandomCASResourceBuf(t, 100)
	_, err = pc.ReadReference(ctx, missingRN)
	require.True(t, status.IsNotFoundError(err), "expected NotFound, got %v", err)

	// Once the backing object is past its GCS lifecycle TTL, stop handing out
	// references to it.
	clock.Advance(25 * time.Hour)
	_, err = pc.ReadReference(ctx, gcsRN)
	require.True(t, status.IsNotFoundError(err), "expected NotFound, got %v", err)
}

func TestCreateReference(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	clock := clockwork.NewFakeClock()
	ctx := getAnonContext(t, te)

	var minGCSFileSize int64 = 100
	var gcsTTLDays int64 = 1

	mockGCS := mockgcs.New(clock)
	require.NoError(t, mockGCS.SetBucketCustomTimeTTL(ctx, gcsTTLDays))
	fileStorer := filestore.New(filestore.WithGCSBlobstore(mockGCS, "app-name"), filestore.WithClock(clock))
	options := &pebble_cache.Options{
		RootDirectory:          testfs.MakeTempDir(t),
		MaxSizeBytes:           int64(1_000_000), // 1MB
		Clock:                  clock,
		FileStorer:             fileStorer,
		GCSBlobstore:           mockGCS,
		MaxInlineFileSizeBytes: 10,
		MinGCSFileSizeBytes:    &minGCSFileSize,
		GCSTTLDays:             &gcsTTLDays,
		GCSBucket:              "test-bucket",
	}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	require.NoError(t, err)
	require.NoError(t, pc.Start())
	defer pc.Stop()

	// Blobs at or above minGCSFileSize are staged in GCS and referenceable.
	gcsRN, gcsBuf := testdigest.RandomCASResourceBuf(t, 100)
	require.True(t, pc.IsReferenceable(ctx, gcsRN))
	w, err := pc.CreateReference(ctx, gcsRN)
	require.NoError(t, err)
	defer w.Close()
	_, err = w.Write(gcsBuf)
	require.NoError(t, err)
	ref, err := w.Commit()
	require.NoError(t, err)
	require.NotEmpty(t, ref.GetMetadata().GetStorageMetadata().GetGcsMetadata().GetBlobName())
	require.Equal(t, gcsRN.GetDigest().GetHash(), ref.GetMetadata().GetFileRecord().GetDigest().GetHash())
	requireReferenceFieldsMatchMetadata(t, ref, "test-bucket")

	// The blob is only staged, not written to the cache.
	_, err = pc.Get(ctx, gcsRN)
	require.True(t, status.IsNotFoundError(err), "expected NotFound, got %v", err)
	_, err = pc.ReadReference(ctx, gcsRN)
	require.True(t, status.IsNotFoundError(err), "expected NotFound, got %v", err)

	// The reference dereferences back to the written bytes.
	rc, err := pc.Dereference(ctx, ref, gcsRN, 0, 0)
	require.NoError(t, err)
	defer rc.Close()
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.Equal(t, gcsBuf, got)

	// A cache that stores the reference takes ownership of the staged blob,
	// and the blob becomes readable from it.
	require.NoError(t, pc.WriteReference(ctx, ref, gcsRN, false /*=mustClone*/))
	got, err = pc.Get(ctx, gcsRN)
	require.NoError(t, err)
	require.Equal(t, gcsBuf, got)

	// Blobs below minGCSFileSize cannot be referenced, and nothing is
	// written anywhere for them.
	diskRN, _ := testdigest.RandomCASResourceBuf(t, 50)
	require.False(t, pc.IsReferenceable(ctx, diskRN))
	_, err = pc.CreateReference(ctx, diskRN)
	require.True(t, status.IsNotFoundError(err), "expected NotFound, got %v", err)
	_, err = pc.Get(ctx, diskRN)
	require.True(t, status.IsNotFoundError(err), "expected NotFound, got %v", err)

	// A cache without shared storage can't reference anything.
	localPC, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{
		RootDirectory: testfs.MakeTempDir(t),
		MaxSizeBytes:  int64(1_000_000), // 1MB
	})
	require.NoError(t, err)
	require.NoError(t, localPC.Start())
	defer localPC.Stop()
	require.False(t, localPC.IsReferenceable(ctx, gcsRN))
	_, err = localPC.CreateReference(ctx, gcsRN)
	require.True(t, status.IsFailedPreconditionError(err), "expected FailedPrecondition, got %v", err)
}

func TestGCSBlobStorageOverwriteObjects(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	clock := clockwork.NewFakeClock()
	ctx := getAnonContext(t, te)

	var minGCSFileSize int64 = 1
	var gcsTTLDays int64 = 1

	mockGCS := mockgcs.New(clock)
	mockGCS.SetBucketCustomTimeTTL(ctx, gcsTTLDays)
	fileStorer := filestore.New(filestore.WithGCSBlobstore(mockGCS, "app-name"), filestore.WithClock(clock))
	options := &pebble_cache.Options{
		RootDirectory:          testfs.MakeTempDir(t),
		MaxSizeBytes:           int64(1_000_000), // 1MB
		Clock:                  clock,
		FileStorer:             fileStorer,
		MaxInlineFileSizeBytes: 1,
		MinGCSFileSizeBytes:    &minGCSFileSize,
		GCSTTLDays:             &gcsTTLDays,
	}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	if err != nil {
		t.Fatal(err)
	}

	require.NoError(t, pc.Start())
	defer pc.Stop()

	sampleData := make(map[*rspb.ResourceName][]byte)
	for range 10 {
		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		sampleData[rn] = buf

		rn, buf = testdigest.RandomACResourceBuf(t, 100)
		sampleData[rn] = buf
	}

	// Write some sample data
	var written []*rspb.ResourceName
	for rn, buf := range sampleData {
		require.NoError(t, pc.Set(ctx, rn, buf))
		written = append(written, rn)
	}

	// Advance the clock half of the TTL
	clock.Advance(12 * time.Hour)

	// Rewrite all the objects, under the same name.
	// This should have the effect of resetting the TTL.
	for rn, buf := range sampleData {
		require.NoError(t, pc.Set(ctx, rn, buf))
	}

	// Bump the clock past the initial TTL and ensure
	// that everything is still readable (since it was
	// rewritten).
	clock.Advance(14 * time.Hour)
	for _, rn := range written {
		_, err := pc.Get(ctx, rn)
		assert.NoError(t, err, rn)
	}
}

func pebbleGCSOps(t *testing.T, op string) float64 {
	return testmetrics.CounterValueForLabels(t, metrics.PebbleCacheGCSOperationCount, prometheus.Labels{
		metrics.OpLabel:                  op,
		metrics.PartitionID:              pebble_cache.DefaultPartitionID,
		metrics.CacheNameLabel:           pebble_cache.DefaultName,
		metrics.StatusHumanReadableLabel: codes.OK.String(),
	})
}

func TestGCSAtimeUpdateThreshold(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	// sendAtimeUpdate gates on wall-clock time (time.Since), so start the fake
	// clock well in the past. Otherwise, once an atime update moves the stored
	// atime to a fake-future timestamp, subsequent accesses would be skipped.
	clock := clockwork.NewFakeClockAt(time.Now().Add(-30 * 24 * time.Hour))
	ctx := getAnonContext(t, te)

	var minGCSFileSize int64 = 1
	var gcsTTLDays int64 = 1
	atimeThreshold := 10 * time.Hour

	mockGCS := mockgcs.New(clock)
	require.NoError(t, mockGCS.SetBucketCustomTimeTTL(ctx, gcsTTLDays))
	fileStorer := filestore.New(filestore.WithGCSBlobstore(mockGCS, "app-name"), filestore.WithClock(clock))
	options := &pebble_cache.Options{
		RootDirectory:           testfs.MakeTempDir(t),
		MaxSizeBytes:            int64(1_000_000), // 1MB
		Clock:                   clock,
		FileStorer:              fileStorer,
		MaxInlineFileSizeBytes:  1,
		MinGCSFileSizeBytes:     &minGCSFileSize,
		GCSTTLDays:              &gcsTTLDays,
		GCSAtimeUpdateThreshold: &atimeThreshold,
		AtimeUpdateThreshold:    new(time.Duration(0)), // update atime on every access
		AtimeBufferSize:         new(0),                // blocking channel of atime updates
	}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	require.NoError(t, err)
	require.NoError(t, pc.Start())
	defer pc.Stop()

	writesBefore := pebbleGCSOps(t, "write")
	atimeUpdatesBefore := pebbleGCSOps(t, "update_atime")
	rn, buf := testdigest.RandomCASResourceBuf(t, 100)
	require.NoError(t, pc.Set(ctx, rn, buf))
	require.Equal(t, writesBefore+1, pebbleGCSOps(t, "write"))

	// Writing the object sets its custom time; it does not call UpdateCustomTime.
	require.Equal(t, 0, mockGCS.UpdateCustomTimeCallCount())
	require.Equal(t, atimeUpdatesBefore, pebbleGCSOps(t, "update_atime"))

	// waitForAtime blocks until the object's pebble atime reaches the current
	// (fake) clock time, i.e. until the queued atime update has been processed.
	waitForAtime := func() {
		want := clock.Now().UnixMicro()
		require.Eventually(t, func() bool {
			md, err := pc.Metadata(ctx, rn)
			return err == nil && md.LastAccessTimeUsec == want
		}, time.Minute, 10*time.Millisecond)
	}

	// Access the object before the threshold elapses. The pebble atime is
	// updated, but the GCS custom time is left alone.
	clock.Advance(1 * time.Hour)
	_, err = pc.Get(ctx, rn)
	require.NoError(t, err)
	waitForAtime()
	require.Equal(t, 0, mockGCS.UpdateCustomTimeCallCount())
	require.Equal(t, atimeUpdatesBefore, pebbleGCSOps(t, "update_atime"))

	// Access the object once its custom time is older than the threshold.
	// Now the GCS custom time is refreshed.
	clock.Advance(10 * time.Hour)
	_, err = pc.Get(ctx, rn)
	require.NoError(t, err)
	waitForAtime()
	require.Equal(t, 1, mockGCS.UpdateCustomTimeCallCount())
	require.Equal(t, atimeUpdatesBefore+1, pebbleGCSOps(t, "update_atime"))
	// Reads don't upload anything.
	require.Equal(t, writesBefore+1, pebbleGCSOps(t, "write"))
}

func dirSizeFiles(path string) (int64, error) {
	var size int64
	err := filepath.WalkDir(path, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		size += info.Size()
		return nil
	})
	return size, err
}

func TestCacheStaysBelowConfiguredSize(t *testing.T) {
	// minBytesAutoZstdCompression setting so that we don't compress anything.
	minBytesAutoZstdCompression := int64(math.MaxInt64)

	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	clock := clockwork.NewRealClock()
	mockGCS := mockgcs.New(clock)
	mockGCS.SetBucketCustomTimeTTL(ctx, 1)
	fileStorer := filestore.New(filestore.WithGCSBlobstore(mockGCS, "test-app"))

	testCases := []struct {
		desc string
		opts *pebble_cache.Options
	}{
		{
			desc: "defaults",
			opts: &pebble_cache.Options{
				RootDirectory:               testfs.MakeTempDir(t),
				MaxSizeBytes:                int64(100_000),
				MinEvictionAge:              new(time.Duration(0)),
				AtimeUpdateThreshold:        new(time.Duration(0)),
				AtimeBufferSize:             new(0),
				MinBytesAutoZstdCompression: &minBytesAutoZstdCompression,
			},
		},
		{
			desc: "no_inlining",
			opts: &pebble_cache.Options{
				RootDirectory:               testfs.MakeTempDir(t),
				MaxSizeBytes:                int64(100_000),
				MinEvictionAge:              new(time.Duration(0)),
				AtimeUpdateThreshold:        new(time.Duration(0)),
				AtimeBufferSize:             new(0),
				MinBytesAutoZstdCompression: &minBytesAutoZstdCompression,
				MaxInlineFileSizeBytes:      -1, // don't inline anything.
			},
		},
		{
			desc: "include_metadata",
			opts: &pebble_cache.Options{
				RootDirectory:               testfs.MakeTempDir(t),
				MaxSizeBytes:                int64(100_000),
				MinEvictionAge:              new(time.Duration(0)),
				AtimeUpdateThreshold:        new(time.Duration(0)),
				AtimeBufferSize:             new(0),
				MinBytesAutoZstdCompression: &minBytesAutoZstdCompression,
				IncludeMetadataSize:         true,
			},
		},
		{
			desc: "gcs_and_metadata_enabled",
			opts: &pebble_cache.Options{
				RootDirectory:               testfs.MakeTempDir(t),
				MaxSizeBytes:                int64(100_000),
				MinEvictionAge:              new(time.Duration(0)),
				AtimeUpdateThreshold:        new(time.Duration(0)),
				AtimeBufferSize:             new(0),
				MinBytesAutoZstdCompression: &minBytesAutoZstdCompression,
				IncludeMetadataSize:         true,

				Clock:                  clock,
				FileStorer:             fileStorer,
				MaxInlineFileSizeBytes: -1, // force everything into mock gcs
				MinGCSFileSizeBytes:    new(int64(1)),
				GCSTTLDays:             new(int64(1)),
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			flags.Set(t, "cache.pebble.samples_per_eviction", 1)
			flags.Set(t, "cache.pebble.deletes_per_eviction", 1)

			// Don't allow filling the sample channel with many copies of the same key.
			tc.opts.SamplesPerBatch = new(50)
			tc.opts.SampleBufferSize = new(10)
			pc, err := pebble_cache.NewPebbleCache(te, tc.opts)
			if err != nil {
				t.Fatal(err)
			}

			require.NoError(t, pc.Start())

			// Write 3 times the max configured amount of data, all
			// in 1000 byte blobs.
			for i := 0; i < int(tc.opts.MaxSizeBytes)/1000*3; i++ {
				rn, buf := testdigest.RandomCASResourceBuf(t, 1000)
				require.NoError(t, pc.Set(ctx, rn, buf))
			}

			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			require.NoError(t, pc.TestingWaitForGC(ctx))
			pc.Stop()

			blobSize, err := dirSizeFiles(filepath.Join(tc.opts.RootDirectory, "blobs"))
			require.NoError(t, err)

			db, err := pebble.Open(tc.opts.RootDirectory, &pebble.Options{})
			require.NoError(t, err)

			pebbleSize, err := db.EstimateDiskUsage([]byte{0}, []byte{math.MaxUint8})
			require.NoError(t, err)
			require.NoError(t, db.Close())

			log.Printf("%s: pebbleSize: %d, blobsSize: %d", tc.desc, pebbleSize, blobSize)
			totalSize := int64(pebbleSize) + blobSize

			if tc.opts.IncludeMetadataSize {
				// If metadata tracking was enabled, ensure the
				// final size is strictly less than the
				// configured value.
				require.LessOrEqual(t, totalSize, tc.opts.MaxSizeBytes)
			} else {
				// If metadata tracking was NOT enabled, ensure
				// the final size is less than 1.2*maxsize
				require.LessOrEqual(t, totalSize, int64(1.2*float64(tc.opts.MaxSizeBytes)))
			}
		})
	}
}

func TestGCSBlobStorageReadAfterTTL(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	clock := clockwork.NewFakeClock()
	ctx := getAnonContext(t, te)

	var minGCSFileSize int64 = 1
	var gcsTTLDays int64 = 1

	mockGCS := mockgcs.New(clock)
	mockGCS.SetBucketCustomTimeTTL(ctx, gcsTTLDays)
	fileStorer := filestore.New(filestore.WithGCSBlobstore(mockGCS, "app-name"))
	options := &pebble_cache.Options{
		RootDirectory:          testfs.MakeTempDir(t),
		MaxSizeBytes:           int64(1_000_000), // 1MB
		Clock:                  clock,
		FileStorer:             fileStorer,
		MaxInlineFileSizeBytes: 1,
		MinGCSFileSizeBytes:    &minGCSFileSize,
		GCSTTLDays:             &gcsTTLDays,
	}
	pc, err := pebble_cache.NewPebbleCache(te, options)
	if err != nil {
		t.Fatal(err)
	}

	require.NoError(t, pc.Start())
	defer pc.Stop()

	sampleData := make(map[*rspb.ResourceName][]byte)
	for range 10 {
		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		sampleData[rn] = buf

		rn, buf = testdigest.RandomACResourceBuf(t, 100)
		sampleData[rn] = buf
	}

	// Write some data.
	var written []*rspb.ResourceName
	for rn, buf := range sampleData {
		require.NoError(t, pc.Set(ctx, rn, buf))
		written = append(written, rn)
	}

	// Advance the clock past the TTL
	clock.Advance(25 * time.Hour)

	// Ensure nothing is found via Get/Read.
	for _, rn := range written {
		_, err := pc.Get(ctx, rn)
		require.True(t, status.IsNotFoundError(err), err)
	}
}

type fakeAtimeUpdater struct {
	calls *atomic.Int32
}

func (u fakeAtimeUpdater) Enqueue(ctx context.Context, instanceName string, digests []*repb.Digest, digestFunction repb.DigestFunction_Value) bool {
	u.calls.Add(1)
	return true
}

func (u fakeAtimeUpdater) EnqueueByResourceName(ctx context.Context, rn *digest.CASResourceName) bool {
	u.calls.Add(1)
	return true
}

func TestAtimeUpdater(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	threshold := time.Microsecond
	workers := 1
	opts := &pebble_cache.Options{
		RootDirectory:         testfs.MakeTempDir(t),
		MaxSizeBytes:          1_000_000_000,
		AtimeUpdateThreshold:  &threshold,
		NumAtimeUpdateWorkers: &workers,
	}
	pc, err := pebble_cache.NewPebbleCache(te, opts)
	require.NoError(t, err)
	require.NoError(t, pc.Start())
	defer pc.Stop()

	// Create the resource name that we'll update
	r, buf := testdigest.RandomCASResourceBuf(t, 100)
	require.NoError(t, pc.Set(ctx, r, buf))

	// Register updater now to prevent calling when the file was created above
	updater := fakeAtimeUpdater{calls: &atomic.Int32{}}
	pc.RegisterAtimeUpdater(updater)

	// Call Get() to trigger an atime update
	_, err = pc.Get(ctx, r)
	require.NoError(t, err)

	// Verify the atime updater was called
	calledFunc := func() bool {
		return updater.calls.Load() > 0
	}
	require.Eventually(t, calledFunc, time.Minute, 100*time.Millisecond)
}

func TestAtimeUpdaterSkipRemote(t *testing.T) {
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	ctx := getAnonContext(t, te)

	threshold := time.Microsecond
	workers := 1
	opts := &pebble_cache.Options{
		RootDirectory:         testfs.MakeTempDir(t),
		MaxSizeBytes:          1_000_000_000,
		AtimeUpdateThreshold:  &threshold,
		NumAtimeUpdateWorkers: &workers,
	}
	pc, err := pebble_cache.NewPebbleCache(te, opts)
	require.NoError(t, err)
	require.NoError(t, pc.Start())
	defer pc.Stop()

	r, buf := testdigest.RandomCASResourceBuf(t, 100)
	require.NoError(t, pc.Set(ctx, r, buf))

	updater := fakeAtimeUpdater{calls: &atomic.Int32{}}
	pc.RegisterAtimeUpdater(updater)

	// A read on a context marked skip-remote-atime-update must not call the
	// external atime updater, even though it still refreshes the local atime.
	_, err = pc.Get(proxy_util.SetSkipRemoteAtimeUpdate(ctx), r)
	require.NoError(t, err)
	require.Never(t, func() bool {
		return updater.calls.Load() > 0
	}, 2*time.Second, 100*time.Millisecond)

	// A normal read still calls the external atime updater, confirming it's wired
	// up and only the skip-remote read above was suppressed.
	_, err = pc.Get(ctx, r)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return updater.calls.Load() > 0
	}, time.Minute, 100*time.Millisecond)
}

type faultyGCS struct {
	filestore.PebbleGCSStorage
	mu      sync.Mutex
	readErr error
}

func (g *faultyGCS) SetReadError(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.readErr = err
}

func (g *faultyGCS) Reader(ctx context.Context, blobName string, offset, limit int64) (io.ReadCloser, error) {
	g.mu.Lock()
	err := g.readErr
	g.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return g.PebbleGCSStorage.Reader(ctx, blobName, offset, limit)
}

type commitFailingGCS struct {
	filestore.PebbleGCSStorage
	err error
}

func (g *commitFailingGCS) ConditionalWriter(ctx context.Context, blobName string, overwriteExisting bool, customTime time.Time, estimatedSize int64) (interfaces.CommittedWriteCloser, error) {
	w := ioutil.NewCustomCommitWriteCloser(io.Discard)
	w.SetCommitFn(func(int64) error {
		return g.err
	})
	return w, nil
}

func newGCSBackedContractCache(t *testing.T, clock clockwork.Clock, gcs filestore.PebbleGCSStorage) (*testenv.TestEnv, interfaces.Cache) {
	t.Helper()
	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
	var minGCSFileSize int64 = 1
	var gcsTTLDays int64 = 30
	pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{
		RootDirectory:          testfs.MakeTempDir(t),
		MaxSizeBytes:           1_000_000,
		Clock:                  clock,
		FileStorer:             filestore.New(filestore.WithGCSBlobstore(gcs, "app-name")),
		MaxInlineFileSizeBytes: 1,
		MinGCSFileSizeBytes:    &minGCSFileSize,
		GCSTTLDays:             &gcsTTLDays,
	})
	require.NoError(t, err)
	require.NoError(t, pc.Start())
	t.Cleanup(func() { pc.Stop() })
	return te, pc
}

// expectMetadataPresent asserts that the metadata-only read methods (Contains,
// Metadata, FindMissing) report rn as present. PebbleCache answers these from
// its local index without consulting backing storage.
func expectMetadataPresent(t *testing.T, ctx context.Context, c interfaces.Cache, rn *rspb.ResourceName) {
	t.Helper()
	contains, err := c.Contains(ctx, rn)
	require.NoError(t, err, "Contains")
	require.True(t, contains, "Contains")

	_, err = c.Metadata(ctx, rn)
	require.NoError(t, err, "Metadata")

	missing, err := c.FindMissing(ctx, []*rspb.ResourceName{rn})
	require.NoError(t, err, "FindMissing")
	require.Empty(t, missing, "FindMissing")
}

// expectMetadataMissing asserts that the metadata-only read methods report rn
// as missing.
func expectMetadataMissing(t *testing.T, ctx context.Context, c interfaces.Cache, rn *rspb.ResourceName) {
	t.Helper()
	contains, err := c.Contains(ctx, rn)
	require.NoError(t, err, "Contains")
	require.False(t, contains, "Contains")

	_, err = c.Metadata(ctx, rn)
	require.True(t, status.IsNotFoundError(err), "Metadata: %v", err)

	missing, err := c.FindMissing(ctx, []*rspb.ResourceName{rn})
	require.NoError(t, err, "FindMissing")
	require.Len(t, missing, 1, "FindMissing")
	require.Equal(t, rn.GetDigest().GetHash(), missing[0].GetHash(), "FindMissing")
}

// expectContentPresent asserts that the content-returning read methods (Get,
// GetWithMetadata, GetMulti, Reader) all return data.
func expectContentPresent(t *testing.T, ctx context.Context, c interfaces.Cache, rn *rspb.ResourceName, data []byte) {
	t.Helper()
	got, err := c.Get(ctx, rn)
	require.NoError(t, err, "Get")
	require.Equal(t, data, got, "Get")

	got, _, err = c.GetWithMetadata(ctx, rn)
	require.NoError(t, err, "GetWithMetadata")
	require.Equal(t, data, got, "GetWithMetadata")

	multi, err := c.GetMulti(ctx, []*rspb.ResourceName{rn})
	require.NoError(t, err, "GetMulti")
	require.Equal(t, data, multi[rn.GetDigest()], "GetMulti")

	rc, err := c.Reader(ctx, rn, 0, 0)
	require.NoError(t, err, "Reader")
	got, err = io.ReadAll(rc)
	require.NoError(t, err, "Reader.ReadAll")
	require.NoError(t, rc.Close(), "Reader.Close")
	require.Equal(t, data, got, "Reader")
}

// expectContentNotFound asserts that the content-returning read methods all
// report rn as missing.
func expectContentNotFound(t *testing.T, ctx context.Context, c interfaces.Cache, rn *rspb.ResourceName) {
	t.Helper()
	_, err := c.Get(ctx, rn)
	require.True(t, status.IsNotFoundError(err), "Get: %v", err)

	_, _, err = c.GetWithMetadata(ctx, rn)
	require.True(t, status.IsNotFoundError(err), "GetWithMetadata: %v", err)

	multi, err := c.GetMulti(ctx, []*rspb.ResourceName{rn})
	require.NoError(t, err, "GetMulti")
	require.Nil(t, multi[rn.GetDigest()], "GetMulti")

	rc, err := c.Reader(ctx, rn, 0, 0)
	require.True(t, status.IsNotFoundError(err), "Reader: %v", err)
	require.Nil(t, rc, "Reader")
}

// expectContentError asserts that the content-returning read methods all fail
// with an error containing wantErr that is distinct from a NotFound error (i.e.
// a transient failure must not be reported as a cache miss).
func expectContentError(t *testing.T, ctx context.Context, c interfaces.Cache, rn *rspb.ResourceName, wantErr string) {
	t.Helper()
	_, err := c.Get(ctx, rn)
	require.ErrorContains(t, err, wantErr, "Get")
	require.False(t, status.IsNotFoundError(err), "Get: %v", err)

	_, _, err = c.GetWithMetadata(ctx, rn)
	require.ErrorContains(t, err, wantErr, "GetWithMetadata")
	require.False(t, status.IsNotFoundError(err), "GetWithMetadata: %v", err)

	_, err = c.GetMulti(ctx, []*rspb.ResourceName{rn})
	require.ErrorContains(t, err, wantErr, "GetMulti")
	require.False(t, status.IsNotFoundError(err), "GetMulti: %v", err)

	rc, err := c.Reader(ctx, rn, 0, 0)
	require.ErrorContains(t, err, wantErr, "Reader")
	require.False(t, status.IsNotFoundError(err), "Reader: %v", err)
	require.Nil(t, rc, "Reader")
}

func TestPebbleGCSBlobPresent(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, ctx context.Context, c interfaces.Cache, rn *rspb.ResourceName, data []byte)
	}{
		{
			name: "set",
			setup: func(t *testing.T, ctx context.Context, c interfaces.Cache, rn *rspb.ResourceName, data []byte) {
				require.NoError(t, c.Set(ctx, rn, data))
			},
		},
		{
			name: "set_multi",
			setup: func(t *testing.T, ctx context.Context, c interfaces.Cache, rn *rspb.ResourceName, data []byte) {
				require.NoError(t, c.SetMulti(ctx, map[*rspb.ResourceName][]byte{rn: data}))
			},
		},
		{
			name: "writer",
			setup: func(t *testing.T, ctx context.Context, c interfaces.Cache, rn *rspb.ResourceName, data []byte) {
				w, err := c.Writer(ctx, rn)
				require.NoError(t, err)
				defer w.Close()
				_, err = w.Write(data)
				require.NoError(t, err)
				require.NoError(t, w.Commit())
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := clockwork.NewFakeClock()
			te, c := newGCSBackedContractCache(t, clock, mockgcs.New(clock))
			ctx := getAnonContext(t, te)
			rn, data := testdigest.RandomCASResourceBuf(t, 100)

			tc.setup(t, ctx, c, rn, data)

			expectMetadataPresent(t, ctx, c, rn)
			expectContentPresent(t, ctx, c, rn, data)
		})
	}
}

func TestPebbleGCSBlobMissingAfterDelete(t *testing.T) {
	clock := clockwork.NewFakeClock()
	te, c := newGCSBackedContractCache(t, clock, mockgcs.New(clock))
	ctx := getAnonContext(t, te)
	rn, data := testdigest.RandomCASResourceBuf(t, 100)

	require.NoError(t, c.Set(ctx, rn, data))
	require.NoError(t, c.Delete(ctx, rn))

	expectMetadataMissing(t, ctx, c, rn)
	expectContentNotFound(t, ctx, c, rn)
}

func TestPebbleGCSBackingObjectDeleted(t *testing.T) {
	clock := clockwork.NewFakeClock()
	gcs := mockgcs.New(clock)
	te, c := newGCSBackedContractCache(t, clock, gcs)
	ctx := getAnonContext(t, te)
	rn, data := testdigest.RandomCASResourceBuf(t, 100)

	require.NoError(t, c.Set(ctx, rn, data))
	require.NoError(t, gcs.DeleteAllBlobs(ctx))

	// Metadata reads are answered from the local index, which still has the
	// entry even though the backing blob is gone.
	expectMetadataPresent(t, ctx, c, rn)
	// The first content miss repairs the local index, so metadata reads miss after it.
	expectContentNotFound(t, ctx, c, rn)
	expectMetadataMissing(t, ctx, c, rn)
}

func TestPebbleGCSBackingReadUnavailable(t *testing.T) {
	clock := clockwork.NewFakeClock()
	gcs := &faultyGCS{PebbleGCSStorage: mockgcs.New(clock)}
	te, c := newGCSBackedContractCache(t, clock, gcs)
	ctx := getAnonContext(t, te)
	rn, data := testdigest.RandomCASResourceBuf(t, 100)

	require.NoError(t, c.Set(ctx, rn, data))
	gcs.SetReadError(status.UnavailableError("gcs read unavailable"))

	expectMetadataPresent(t, ctx, c, rn)
	expectContentError(t, ctx, c, rn, "gcs read unavailable")
}

func TestPebbleGCSWriteFaults(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, ctx context.Context, c interfaces.Cache, rn *rspb.ResourceName, data []byte)
	}{
		{
			name: "set",
			setup: func(t *testing.T, ctx context.Context, c interfaces.Cache, rn *rspb.ResourceName, data []byte) {
				err := c.Set(ctx, rn, data)
				require.Error(t, err)
			},
		},
		{
			name: "set_multi",
			setup: func(t *testing.T, ctx context.Context, c interfaces.Cache, rn *rspb.ResourceName, data []byte) {
				err := c.SetMulti(ctx, map[*rspb.ResourceName][]byte{rn: data})
				require.Error(t, err)
			},
		},
		{
			name: "writer",
			setup: func(t *testing.T, ctx context.Context, c interfaces.Cache, rn *rspb.ResourceName, data []byte) {
				w, err := c.Writer(ctx, rn)
				require.NoError(t, err)
				defer w.Close()
				_, err = w.Write(data)
				require.NoError(t, err)
				require.Error(t, w.Commit())
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := clockwork.NewFakeClock()
			gcs := &commitFailingGCS{
				PebbleGCSStorage: mockgcs.New(clock),
				err:              status.ResourceExhaustedError("too many concurrent writes"),
			}
			te, c := newGCSBackedContractCache(t, clock, gcs)
			ctx := getAnonContext(t, te)
			rn, data := testdigest.RandomCASResourceBuf(t, 100)

			tc.setup(t, ctx, c, rn, data)

			expectMetadataMissing(t, ctx, c, rn)
			expectContentNotFound(t, ctx, c, rn)
		})
	}
}

func TestDereference(t *testing.T) {
	var minGCSFileSize int64 = 1
	var gcsTTLDays int64 = 1
	// Disables auto-zstd so blobs are stored (and dereferenced) as IDENTITY.
	var minAutoZstd int64 = 1 << 30
	// Forces auto-zstd so blobs are stored as ZSTD.
	var alwaysAutoZstd int64 = 1

	newGCSBackedCache := func(t *testing.T, te *testenv.TestEnv, minBytesAutoZstdCompression int64) (*pebble_cache.PebbleCache, filestore.PebbleGCSStorage) {
		clock := clockwork.NewFakeClock()
		mockGCS := mockgcs.New(clock)
		require.NoError(t, mockGCS.SetBucketCustomTimeTTL(context.Background(), gcsTTLDays))
		fileStorer := filestore.New(filestore.WithGCSBlobstore(mockGCS, "app-name"))
		pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{
			RootDirectory:               testfs.MakeTempDir(t),
			MaxSizeBytes:                int64(1_000_000),
			Clock:                       clock,
			FileStorer:                  fileStorer,
			GCSBlobstore:                mockGCS,
			MaxInlineFileSizeBytes:      1,
			MinGCSFileSizeBytes:         &minGCSFileSize,
			GCSTTLDays:                  &gcsTTLDays,
			MinBytesAutoZstdCompression: &minBytesAutoZstdCompression,
		})
		require.NoError(t, err)
		require.NoError(t, pc.Start())
		t.Cleanup(func() { pc.Stop() })
		return pc, mockGCS
	}

	t.Run("no shared storage backing", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{
			RootDirectory: testfs.MakeTempDir(t),
			MaxSizeBytes:  int64(1_000_000),
		})
		require.NoError(t, err)
		rn, _ := testdigest.RandomCASResourceBuf(t, 100)
		_, err = pc.Dereference(context.Background(), &refpb.Reference{}, rn, 0, 0)
		require.Error(t, err)
		require.True(t, status.IsFailedPreconditionError(err), "expected FailedPreconditionError, got %s", err)
	})

	t.Run("dereference", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		pc, _ := newGCSBackedCache(t, te, minAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, pc.Set(ctx, rn, buf))
		ref, err := pc.ReadReference(ctx, rn)
		require.NoError(t, err)
		require.Equal(t, repb.Compressor_IDENTITY, ref.GetMetadata().GetFileRecord().GetCompressor())

		rc, err := pc.Dereference(ctx, ref, rn, 0, 0)
		require.NoError(t, err)
		got, err := io.ReadAll(rc)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
		require.Equal(t, buf, got)

		// Ranged reads apply offset/limit to the stored stream.
		rc, err = pc.Dereference(ctx, ref, rn, 5, 10)
		require.NoError(t, err)
		got, err = io.ReadAll(rc)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
		require.Equal(t, buf[5:15], got)
	})

	t.Run("zstd stored, identity requested", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		pc, _ := newGCSBackedCache(t, te, alwaysAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, pc.Set(ctx, rn, buf))
		ref, err := pc.ReadReference(ctx, rn)
		require.NoError(t, err)
		require.Equal(t, repb.Compressor_ZSTD, ref.GetMetadata().GetFileRecord().GetCompressor())

		rc, err := pc.Dereference(ctx, ref, rn, 0, 0)
		require.NoError(t, err)
		got, err := io.ReadAll(rc)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
		require.Equal(t, buf, got)

		// Ranged reads apply offset/limit to the decompressed stream.
		rc, err = pc.Dereference(ctx, ref, rn, 5, 10)
		require.NoError(t, err)
		got, err = io.ReadAll(rc)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
		require.Equal(t, buf[5:15], got)
	})

	t.Run("identity stored, zstd requested", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		pc, _ := newGCSBackedCache(t, te, minAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, pc.Set(ctx, rn, buf))
		ref, err := pc.ReadReference(ctx, rn)
		require.NoError(t, err)
		require.Equal(t, repb.Compressor_IDENTITY, ref.GetMetadata().GetFileRecord().GetCompressor())

		rnZstd := rn.CloneVT()
		rnZstd.Compressor = repb.Compressor_ZSTD
		rc, err := pc.Dereference(ctx, ref, rnZstd, 0, 0)
		require.NoError(t, err)
		got, err := io.ReadAll(rc)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
		decompressed, err := compression.DecompressZstd(nil, got)
		require.NoError(t, err)
		require.Equal(t, buf, decompressed)
	})

	t.Run("ranged zstd passthrough is rejected", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		pc, _ := newGCSBackedCache(t, te, alwaysAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, pc.Set(ctx, rn, buf))
		ref, err := pc.ReadReference(ctx, rn)
		require.NoError(t, err)

		rnZstd := rn.CloneVT()
		rnZstd.Compressor = repb.Compressor_ZSTD
		_, err = pc.Dereference(ctx, ref, rnZstd, 5, 10)
		require.Error(t, err)
		require.True(t, status.IsFailedPreconditionError(err), "expected FailedPreconditionError, got %s", err)
	})

	t.Run("malformed reference", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		pc, _ := newGCSBackedCache(t, te, minAutoZstd)

		rn, _ := testdigest.RandomCASResourceBuf(t, 100)
		_, err := pc.Dereference(ctx, &refpb.Reference{}, rn, 0, 0)
		require.Error(t, err)
		require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgumentError, got %s", err)
	})

	t.Run("missing blob", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		pc, mockGCS := newGCSBackedCache(t, te, minAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, pc.Set(ctx, rn, buf))
		ref, err := pc.ReadReference(ctx, rn)
		require.NoError(t, err)

		// Delete the backing blob out from under the reference.
		blobName := ref.GetMetadata().GetStorageMetadata().GetGcsMetadata().GetBlobName()
		require.NotEmpty(t, blobName)
		require.NoError(t, mockGCS.DeleteBlob(ctx, blobName))

		_, err = pc.Dereference(ctx, ref, rn, 0, 0)
		require.Error(t, err)
		require.True(t, status.IsNotFoundError(err), "expected NotFoundError, got %s", err)
	})

	t.Run("encrypted", func(t *testing.T) {
		te, kmsDir := getCrypterEnv(t)
		userID := "US123"
		groupID := "GR123"
		groupKeyID := "EK123"
		user := testauth.User(userID, groupID)
		user.CacheEncryptionEnabled = true
		users := map[string]interfaces.UserInfo{userID: user}
		auther := testauth.NewTestAuthenticator(t, users)
		te.SetAuthenticator(auther)
		ctx, err := auther.WithAuthenticatedUser(context.Background(), userID)
		require.NoError(t, err)
		group1KeyURI := generateKMSKey(t, kmsDir, "group1Key")
		key, keyVersion := createKey(t, te, groupKeyID, groupID, group1KeyURI)
		require.NoError(t, te.GetDBHandle().NewQuery(ctx, "create_key").Create(key))
		require.NoError(t, te.GetDBHandle().NewQuery(ctx, "create_key_version").Create(keyVersion))

		pc, _ := newGCSBackedCache(t, te, minAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, pc.Set(ctx, rn, buf))
		ref, err := pc.ReadReference(ctx, rn)
		require.NoError(t, err)
		// The reference must carry the encryption metadata needed to
		// decrypt, and dereferencing must return the decrypted bytes.
		require.NotNil(t, ref.GetMetadata().GetEncryptionMetadata())
		require.NotEmpty(t, ref.GetEncryption().GetKeyId())
		requireReferenceFieldsMatchMetadata(t, ref, "")

		rc, err := pc.Dereference(ctx, ref, rn, 0, 0)
		require.NoError(t, err)
		got, err := io.ReadAll(rc)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
		require.Equal(t, buf, got)

		// Ranged reads apply offset/limit to the decrypted stream.
		rc, err = pc.Dereference(ctx, ref, rn, 5, 10)
		require.NoError(t, err)
		got, err = io.ReadAll(rc)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
		require.Equal(t, buf[5:15], got)
	})
}

func TestWriteReference(t *testing.T) {
	var minGCSFileSize int64 = 1
	var gcsTTLDays int64 = 1
	// Disables auto-zstd so blobs are stored as IDENTITY.
	var minAutoZstd int64 = 1 << 30
	// Forces auto-zstd so blobs are stored as ZSTD.
	var alwaysAutoZstd int64 = 1

	// setup builds two caches sharing one mock GCS bucket, standing in for two
	// distributed cache peers backed by the same shared storage.
	setup := func(t *testing.T, te *testenv.TestEnv, minBytesAutoZstdCompression int64) (*pebble_cache.PebbleCache, *pebble_cache.PebbleCache, *clockwork.FakeClock) {
		clock := clockwork.NewFakeClock()
		mockGCS := mockgcs.New(clock)
		require.NoError(t, mockGCS.SetBucketCustomTimeTTL(context.Background(), gcsTTLDays))
		newCache := func(appName string) *pebble_cache.PebbleCache {
			fileStorer := filestore.New(filestore.WithGCSBlobstore(mockGCS, appName), filestore.WithClock(clock))
			pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{
				RootDirectory:               testfs.MakeTempDir(t),
				MaxSizeBytes:                int64(1_000_000),
				Clock:                       clock,
				FileStorer:                  fileStorer,
				GCSBlobstore:                mockGCS,
				MaxInlineFileSizeBytes:      1,
				MinGCSFileSizeBytes:         &minGCSFileSize,
				GCSTTLDays:                  &gcsTTLDays,
				MinBytesAutoZstdCompression: &minBytesAutoZstdCompression,
			})
			require.NoError(t, err)
			require.NoError(t, pc.Start())
			t.Cleanup(func() { pc.Stop() })
			return pc
		}
		return newCache("app-src"), newCache("app-dst"), clock
	}

	blobName := func(ref *refpb.Reference) string {
		return ref.GetMetadata().GetStorageMetadata().GetGcsMetadata().GetBlobName()
	}

	t.Run("take ownership", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		src, dst, _ := setup(t, te, minAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, src.Set(ctx, rn, buf))
		ref, err := src.ReadReference(ctx, rn)
		require.NoError(t, err)

		clonesBefore := pebbleGCSOps(t, "clone")
		require.NoError(t, dst.WriteReference(ctx, ref, rn, false /*=mustClone*/))
		got, err := dst.Get(ctx, rn)
		require.NoError(t, err)
		require.Equal(t, buf, got)

		// The accepting cache points directly at the referenced blob.
		dstRef, err := dst.ReadReference(ctx, rn)
		require.NoError(t, err)
		require.Equal(t, blobName(ref), blobName(dstRef))
		require.Equal(t, clonesBefore, pebbleGCSOps(t, "clone"))
	})

	t.Run("take ownership inherits the blob TTL", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		src, dst, clock := setup(t, te, minAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, src.Set(ctx, rn, buf))
		ref, err := src.ReadReference(ctx, rn)
		require.NoError(t, err)

		// Accept the reference when the blob has burned most of its 24h TTL.
		clock.Advance(20 * time.Hour)
		require.NoError(t, dst.WriteReference(ctx, ref, rn, false /*=mustClone*/))

		// Taking ownership does not touch the blob, so the record keeps the
		// custom time it was written with.
		dstRef, err := dst.ReadReference(ctx, rn)
		require.NoError(t, err)
		require.Equal(t, ref.GetMetadata().GetStorageMetadata().GetGcsMetadata().GetLastCustomTimeUsec(), dstRef.GetMetadata().GetStorageMetadata().GetGcsMetadata().GetLastCustomTimeUsec())

		// Past the blob's original deletion horizon, the entry is treated as
		// expired.
		clock.Advance(20 * time.Hour)
		_, err = dst.Get(ctx, rn)
		require.Error(t, err)
		require.True(t, status.IsNotFoundError(err), "expected NotFoundError, got %s", err)
	})

	t.Run("unshared blob survives delete", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		src, dst, _ := setup(t, te, minAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, src.Set(ctx, rn, buf))
		ref, err := src.ReadReference(ctx, rn)
		require.NoError(t, err)
		require.NoError(t, dst.WriteReference(ctx, ref, rn, false /*=mustClone*/))

		// Even though the accepting cache's record is not marked as shared,
		// deleting it leaves the blob in place for the source cache.
		require.NoError(t, dst.Delete(ctx, rn))
		_, err = dst.Get(ctx, rn)
		require.True(t, status.IsNotFoundError(err), "expected NotFoundError, got %s", err)
		got, err := src.Get(ctx, rn)
		require.NoError(t, err)
		require.Equal(t, buf, got)
	})

	t.Run("shared blob survives delete", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		src, dst, _ := setup(t, te, minAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, src.Set(ctx, rn, buf))
		ref, err := src.ReadReference(ctx, rn)
		require.NoError(t, err)
		ref.GetMetadata().GetStorageMetadata().GetGcsMetadata().Shared = true
		require.NoError(t, dst.WriteReference(ctx, ref, rn, false /*=mustClone*/))

		// The shared bit is stored with the accepting cache's record.
		dstRef, err := dst.ReadReference(ctx, rn)
		require.NoError(t, err)
		require.True(t, dstRef.GetMetadata().GetStorageMetadata().GetGcsMetadata().GetShared())

		// Deleting a record for a shared blob leaves the blob in place for
		// the other records that refer to it.
		require.NoError(t, dst.Delete(ctx, rn))
		_, err = dst.Get(ctx, rn)
		require.True(t, status.IsNotFoundError(err), "expected NotFoundError, got %s", err)
		got, err := src.Get(ctx, rn)
		require.NoError(t, err)
		require.Equal(t, buf, got)
	})

	t.Run("clone", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		src, dst, _ := setup(t, te, minAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, src.Set(ctx, rn, buf))
		ref, err := src.ReadReference(ctx, rn)
		require.NoError(t, err)

		clonesBefore := pebbleGCSOps(t, "clone")
		require.NoError(t, dst.WriteReference(ctx, ref, rn, true /*=mustClone*/))
		require.Equal(t, clonesBefore+1, pebbleGCSOps(t, "clone"))
		got, err := dst.Get(ctx, rn)
		require.NoError(t, err)
		require.Equal(t, buf, got)

		// The accepting cache stored its own copy of the blob; the source
		// cache's blob is untouched.
		dstRef, err := dst.ReadReference(ctx, rn)
		require.NoError(t, err)
		require.NotEqual(t, blobName(ref), blobName(dstRef))
		require.True(t, strings.HasPrefix(blobName(dstRef), "app-dst/"), "unexpected blob name %q", blobName(dstRef))
		got, err = src.Get(ctx, rn)
		require.NoError(t, err)
		require.Equal(t, buf, got)
	})

	t.Run("zstd stored blob", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		src, dst, _ := setup(t, te, alwaysAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, src.Set(ctx, rn, buf))
		ref, err := src.ReadReference(ctx, rn)
		require.NoError(t, err)
		require.Equal(t, repb.Compressor_ZSTD, ref.GetMetadata().GetFileRecord().GetCompressor())

		// The stored compressor travels with the reference, so reads through
		// the accepting cache decompress transparently.
		require.NoError(t, dst.WriteReference(ctx, ref, rn, true /*=mustClone*/))
		got, err := dst.Get(ctx, rn)
		require.NoError(t, err)
		require.Equal(t, buf, got)
	})

	t.Run("digest mismatch", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		src, dst, _ := setup(t, te, minAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, src.Set(ctx, rn, buf))
		ref, err := src.ReadReference(ctx, rn)
		require.NoError(t, err)

		otherRN, _ := testdigest.RandomCASResourceBuf(t, 100)
		err = dst.WriteReference(ctx, ref, otherRN, false /*=mustClone*/)
		require.Error(t, err)
		require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgumentError, got %s", err)
	})

	t.Run("malformed reference", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		_, dst, _ := setup(t, te, minAutoZstd)

		rn, _ := testdigest.RandomCASResourceBuf(t, 100)
		err := dst.WriteReference(ctx, &refpb.Reference{}, rn, false /*=mustClone*/)
		require.Error(t, err)
		require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgumentError, got %s", err)
	})

	t.Run("expired reference", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		ctx := getAnonContext(t, te)
		src, dst, clock := setup(t, te, minAutoZstd)

		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, src.Set(ctx, rn, buf))
		ref, err := src.ReadReference(ctx, rn)
		require.NoError(t, err)

		// Once the referenced blob is past its GCS lifecycle TTL, it may be
		// deleted at any moment, so accepting the reference is not safe.
		clock.Advance(25 * time.Hour)
		err = dst.WriteReference(ctx, ref, rn, false /*=mustClone*/)
		require.Error(t, err)
		require.True(t, status.IsNotFoundError(err), "expected NotFoundError, got %s", err)
	})

	t.Run("encryption state mismatch", func(t *testing.T) {
		te, kmsDir := getCrypterEnv(t)
		userID := "US123"
		groupID := "GR123"
		groupKeyID := "EK123"
		user := testauth.User(userID, groupID)
		user.CacheEncryptionEnabled = true
		users := map[string]interfaces.UserInfo{userID: user}
		auther := testauth.NewTestAuthenticator(t, users)
		te.SetAuthenticator(auther)
		encCtx, err := auther.WithAuthenticatedUser(context.Background(), userID)
		require.NoError(t, err)
		group1KeyURI := generateKMSKey(t, kmsDir, "group1Key")
		key, keyVersion := createKey(t, te, groupKeyID, groupID, group1KeyURI)
		require.NoError(t, te.GetDBHandle().NewQuery(encCtx, "create_key").Create(key))
		require.NoError(t, te.GetDBHandle().NewQuery(encCtx, "create_key_version").Create(keyVersion))

		src, dst, _ := setup(t, te, minAutoZstd)

		// Mint a reference from an unencrypted write.
		anonCtx := getAnonContext(t, te)
		rn, buf := testdigest.RandomCASResourceBuf(t, 100)
		require.NoError(t, src.Set(anonCtx, rn, buf))
		ref, err := src.ReadReference(anonCtx, rn)
		require.NoError(t, err)
		require.Nil(t, ref.GetMetadata().GetEncryptionMetadata())

		// Accepting it under a context with active encryption would store a
		// record whose encryption metadata cannot match the pebble key; it
		// must be rejected before anything is stored.
		err = dst.WriteReference(encCtx, ref, rn, false /*=mustClone*/)
		require.Error(t, err)
		require.True(t, status.IsFailedPreconditionError(err), "expected FailedPreconditionError, got %s", err)
		exists, err := dst.Contains(encCtx, rn)
		require.NoError(t, err)
		require.False(t, exists)
	})

	t.Run("no shared storage backing", func(t *testing.T) {
		te := testenv.GetTestEnv(t)
		te.SetAuthenticator(testauth.NewTestAuthenticator(t, emptyUserMap))
		pc, err := pebble_cache.NewPebbleCache(te, &pebble_cache.Options{
			RootDirectory: testfs.MakeTempDir(t),
			MaxSizeBytes:  int64(1_000_000),
		})
		require.NoError(t, err)
		rn, _ := testdigest.RandomCASResourceBuf(t, 100)
		err = pc.WriteReference(context.Background(), &refpb.Reference{}, rn, false /*=mustClone*/)
		require.Error(t, err)
		require.True(t, status.IsFailedPreconditionError(err), "expected FailedPreconditionError, got %s", err)
	})
}
