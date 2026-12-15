package pebble_cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"io/fs"
	"maps"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/keys"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/gcsutil"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/proxy_util"
	"github.com/buildbuddy-io/buildbuddy/server/backends/blobstore/gcs"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/approxlru"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/bytebufferpool"
	"github.com/buildbuddy-io/buildbuddy/server/util/compression"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/findmissing"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/ioutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/lockmap"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/statusz"
	"github.com/buildbuddy-io/buildbuddy/server/util/tracing"
	"github.com/docker/go-units"
	"github.com/elastic/gosigar"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"
	"golang.org/x/text/language"
	"golang.org/x/text/message"
	"golang.org/x/time/rate"

	pebble "github.com/buildbuddy-io/buildbuddy/enterprise/server/util/pebblev2"
	refpb "github.com/buildbuddy-io/buildbuddy/proto/reference"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	sgpb "github.com/buildbuddy-io/buildbuddy/proto/storage"
	cache_config "github.com/buildbuddy-io/buildbuddy/server/cache/config"
	pebblev1 "github.com/cockroachdb/pebble"
	v1bloom "github.com/cockroachdb/pebble/bloom"
	v1vfs "github.com/cockroachdb/pebble/vfs"
)

var (
	nameFlag                   = flag.String("cache.pebble.name", DefaultName, "The name used in reporting cache metrics and status.")
	rootDirectoryFlag          = flag.String("cache.pebble.root_directory", "", "The root directory to store the database in.")
	blockCacheSizeBytesFlag    = flag.Int64("cache.pebble.block_cache_size_bytes", DefaultBlockCacheSizeBytes, "How much ram to give the block cache")
	blockCacheShardsFlag       = flag.Int("cache.pebble.block_cache_shards", 0, "Number of block cache shards, each with its own lock. 0 uses pebble's default of 4 * GOMAXPROCS at startup.")
	maxInlineFileSizeBytesFlag = flag.Int64("cache.pebble.max_inline_file_size_bytes", DefaultMaxInlineFileSizeBytes, "Files smaller than this may be inlined directly into pebble")
	minGCSFileSizeBytesFlag    = flag.Int64("cache.pebble.min_gcs_file_size_bytes", math.MaxInt64, "Files larger than this may be stored in gcs (0 is disabled).")
	partitionsFlag             = flag.Slice("cache.pebble.partitions", []disk.Partition{}, "")
	partitionMappingsFlag      = flag.Slice("cache.pebble.partition_mappings", []disk.PartitionMapping{}, "")

	backgroundRepairFrequency     = flag.Duration("cache.pebble.background_repair_frequency", 1*24*time.Hour, "How frequently to run period background repair tasks.")
	backgroundRepairQPSLimit      = flag.Int("cache.pebble.background_repair_qps_limit", 100, "QPS limit for background repair modifications.")
	scanForMissingFiles           = flag.Bool("cache.pebble.scan_for_missing_files", false, "If set, scan all keys and check if external files are missing on disk. Deletes keys with missing files.")
	scanForOrphanedFiles          = flag.Bool("cache.pebble.scan_for_orphaned_files", false, "If true, scan for orphaned files")
	orphanDeleteDryRun            = flag.Bool("cache.pebble.orphan_delete_dry_run", true, "If set, log orphaned files instead of deleting them")
	dirDeletionDelay              = flag.Duration("cache.pebble.dir_deletion_delay", time.Hour, "How old directories must be before being eligible for deletion when empty")
	atimeUpdateThresholdFlag      = flag.Duration("cache.pebble.atime_update_threshold", -1, "Don't update atime if it was updated more recently than this. 0 updates atime on every access. If negative, use half of the smallest min_eviction_age across partitions, which keeps entries read at least once per min_eviction_age from being evicted, or 10m if that age is 0.")
	atimeBufferSizeFlag           = flag.Int("cache.pebble.atime_buffer_size", DefaultAtimeBufferSize, "Buffer up to this many atime updates in a channel before dropping atime updates")
	numAtimeUpdateWorkers         = flag.Int("cache.pebble.num_atime_update_workers", DefaultNumAtimeUpdateWorkers, "How many threads to use to update atimes")
	sampleBufferSize              = flag.Int("cache.pebble.sample_buffer_size", DefaultSampleBufferSize, "Buffer up to this many samples for eviction sampling")
	deleteBufferSize              = flag.Int("cache.pebble.delete_buffer_size", DefaultDeleteBufferSize, "Buffer up to this many samples for eviction eviction")
	numDeleteWorkers              = flag.Int("cache.pebble.num_delete_workers", DefaultNumDeleteWorkers, "Number of deletes in parallel")
	samplesPerBatch               = flag.Int("cache.pebble.samples_per_batch", DefaultSamplesPerBatch, "How many keys we read forward every time we get a random key.")
	samplerIterRefreshPeriod      = flag.Duration("cache.pebble.sampler_iter_refresh_peroid", DefaultSamplerIterRefreshPeriod, "How often we refresh iterator in sampler")
	minEvictionAgeFlag            = flag.Duration("cache.pebble.min_eviction_age", DefaultMinEvictionAge, "Don't evict anything unless it's been idle for at least this long. May be overridden per-partition via the partition's min_eviction_age.")
	forceCompaction               = flag.Bool("cache.pebble.force_compaction", false, "If set, compact the DB when it's created")
	forceCalculateMetadata        = flag.Bool("cache.pebble.force_calculate_metadata", false, "If set, partition size and counts will be calculated even if cached information is available.")
	samplesPerEviction            = flag.Int("cache.pebble.samples_per_eviction", 20, "How many records to sample on each eviction")
	deletesPerEviction            = flag.Int("cache.pebble.deletes_per_eviction", 10, "Maximum number keys to delete in one eviction attempt before resampling.")
	samplePoolSize                = flag.Int("cache.pebble.sample_pool_size", 500, "How many deletion candidates to maintain between evictions")
	evictionRateLimit             = flag.Int("cache.pebble.eviction_rate_limit", 2500, "Maximum number of entries to evict per second (per partition).")
	includeMetadataSize           = flag.Bool("cache.pebble.include_metadata_size", false, "If true, include metadata size")
	enableTableBloomFilter        = flag.Bool("cache.pebble.enable_table_bloom_filter", true, "If true, write bloom filter data with pebble SSTables.")
	enableAutoRatchet             = flag.Bool("cache.pebble.enable_auto_ratchet", true, "If true, automatically upgrade on-disk format to the version set by cache.pebble.auto_ratchet_format_major_version. Legacy Pebble v1 databases below format 13 (FormatFlushableIngest) are still upgraded to 13 on startup even when false because Pebble v2 cannot open older formats.")
	autoRatchetFormatMajorVersion = flag.Uint64("cache.pebble.auto_ratchet_format_major_version", uint64(pebble.FormatVirtualSSTables), "The pebble format major version to upgrade to when auto ratchet is enabled. The default, 16 (FormatVirtualSSTables), is the newest format pebble v1 can open. Upgrades cannot be undone, and versions above 16 prevent rolling back to a pebble v1 binary.")
	groupSizeSampleRate           = flag.Float64("cache.pebble.group_size_sample_rate", .01, "Compute estimated size per-group in partitions by sampling at this rate.")
	groupSizeSampleDecayRate      = flag.Float64("cache.pebble.group_size_sample_decay_rate", .95, "Constant factor used to decay away partition size estimates.")
	maxOpenFiles                  = flag.Int("cache.pebble.max_open_files", 32768, "Maximum number of open SST files in Pebble. Must be lower than the open fd limit for the process. The buildbuddy_remote_cache_pebble_cache_pebble_level_num_files metric can be used to observe the number of SST files in pebble at different levels.")

	activeKeyVersion  = flag.Int64("cache.pebble.active_key_version", int64(filestore.UnspecifiedKeyVersion), "The key version new data will be written with. If negative, will write to the highest existing version in the database, or the highest known version if a new database is created.")
	migrationQPSLimit = flag.Int("cache.pebble.migration_qps_limit", 50, "QPS limit for data version migration")

	// Compression related flags
	minBytesAutoZstdCompression = flag.Int64("cache.pebble.min_bytes_auto_zstd_compression", DefaultMinBytesAutoZstdCompression, "Blobs larger than this will be zstd compressed before written to disk.")

	// GCS Large File Support
	gcsBucket               = flag.String("cache.pebble.gcs.bucket", "", "The name of the GCS bucket to store build artifact files in.")
	gcsTTLDays              = flag.Int64("cache.pebble.gcs.ttl_days", 0, "An object TTL, specified in days, to apply to the GCS bucket (0 means disabled).")
	gcsCredentials          = flag.String("cache.pebble.gcs.credentials", "", "Credentials in JSON format that will be used to authenticate to GCS.", flag.Secret)
	gcsProjectID            = flag.String("cache.pebble.gcs.project_id", "", "The Google Cloud project ID of the project owning the above credentials and GCS bucket.")
	gcsAppName              = flag.String("cache.pebble.gcs.app_name", "", "The app name, under which blobstore data will be stored.")
	gcsAtimeUpdateThreshold = flag.Duration("cache.pebble.gcs.atime_update_threshold", 0, "Don't update a GCS object's custom time (its atime) if it was updated more recently than this (0 updates on every atime update).")

	// Presence cache. If the experiment framework is enabled, the experiment values take precedence.
	presenceCacheMaxEntries = flag.Int64("cache.pebble.presence_cache.max_entries", 1_000_000, "Maximum number of digests remembered by the presence cache to satisfy FindMissing requests. Set to 0 to disable. Each entry is about 190 bytes, so 1 million entries take about 190MB of memory.")
	presenceCacheTTL        = flag.Duration("cache.pebble.presence_cache.ttl", 1*time.Minute, "TTL for the presence cache. Should be configured well below cache.pebble.atime_update_threshold")

	evictionLastWriteSlots          = expflag.Int64("cache.pebble.eviction_last_write_slots", 0, "If positive, the cache keeps the time of the last write to the keys in each of this many hash slots (8 bytes each), and eviction deletes a sampled key without looking it up again when no key in its slot was written since it was sampled. 0 always looks keys up.")
	blockCacheMinColdTargetFraction = expflag.Float64("cache.pebble.block_cache_min_cold_target_fraction", 0, "Minimum fraction of each block cache shard's unreserved capacity that CLOCK-Pro targets for cold blocks. Must be in [0, 1). Zero keeps Pebble's default policy.")
)

var (
	// Default values for Options
	// (It is valid for these options to be 0, so we use ptrs to indicate whether they're set.
	// Their defaults must be vars so we can take their addresses)
	DefaultAtimeUpdateThreshold        = 10 * time.Minute
	DefaultAtimeBufferSize             = 100000
	DefaultNumAtimeUpdateWorkers       = 16
	DefaultSampleBufferSize            = 8000
	DefaultSamplesPerBatch             = 10000
	DefaultSamplerIterRefreshPeriod    = 5 * time.Minute
	DefaultDeleteBufferSize            = 20
	DefaultNumDeleteWorkers            = 16
	DefaultMinEvictionAge              = 6 * time.Hour
	DefaultMinBytesAutoZstdCompression = int64(100)

	DefaultName         = "pebble_cache"
	DefaultMaxSizeBytes = cache_config.MaxSizeBytes()

	// Prefix used to store non-record data.
	SystemKeyPrefix = []byte{'\x01'}

	acDir  = []byte("/ac/")
	casDir = []byte("/cas/")
)

const (
	// cutoffThreshold is the point above which a janitor thread will run
	// and delete the oldest items from the cache.
	JanitorCutoffThreshold = .9

	megabyte = 1e6

	DefaultPartitionID           = "default"
	partitionMetadataFlushPeriod = 5 * time.Second
	metricsRefreshPeriod         = 30 * time.Second

	// CompressorBufSizeBytes is the buffer size we use for each chunk when compressing data
	// It should be relatively large to get a good compression ratio bc each chunk is compressed independently
	CompressorBufSizeBytes = 4e6 // 4 MB

	// Default values for Options
	DefaultBlockCacheSizeBytes    = int64(1000 * megabyte)
	DefaultMaxInlineFileSizeBytes = int64(1024)

	// When a partition's size is lower than the SamplerSleepThreshold, the sampler thread
	// will sleep for SamplerSleepDuration
	SamplerSleepThreshold = float64(0.2)
	SamplerSleepDuration  = 1 * time.Second

	SamplerIterRefreshPeriod = 5 * time.Minute

	maxReadBufferSize = 10_000_000

	// PresenceCacheConfigExperiment is the experiment name for configuring
	// the presence cache. The value is expected to be a JSON object with two
	// fields:
	//  - max_entries configures the maximum number of entries in the cache
	//  - ttl (string in Go duration format) configures the TTL
	PresenceCacheConfigExperiment = "pebble-presence-cache-config"
)

type sizeUpdateOp int

const (
	addSizeOp = iota
	deleteSizeOp
)

// Options is a struct containing the pebble cache configuration options.
// Once a cache is created, the options may not be changed.
type Options struct {
	Name              string
	RootDirectory     string
	Partitions        []disk.Partition
	PartitionMappings []disk.PartitionMapping

	MinBytesAutoZstdCompression *int64

	MaxSizeBytes           int64
	BlockCacheSizeBytes    int64
	BlockCacheShards       int // 0 = pebble's default
	MaxInlineFileSizeBytes int64

	AtimeUpdateThreshold     *time.Duration
	AtimeBufferSize          *int
	NumAtimeUpdateWorkers    *int
	MinEvictionAge           *time.Duration
	SampleBufferSize         *int
	SamplesPerBatch          *int
	SamplerIterRefreshPeriod *time.Duration
	DeleteBufferSize         *int
	NumDeleteWorkers         *int

	IncludeMetadataSize bool

	ActiveKeyVersion *int64

	Clock clockwork.Clock

	ClearCacheOnStartup bool
	EnableAutoRatchet   bool

	GCSBucket           string
	GCSCredentials      string
	GCSProjectID        string
	GCSAppName          string
	GCSTTLDays          *int64
	MinGCSFileSizeBytes *int64
	// GCSAtimeUpdateThreshold suppresses a GCS object's custom time (atime)
	// refresh if it was updated more recently than this. 0 updates on every
	// atime update.
	GCSAtimeUpdateThreshold *time.Duration
	FileStorer              filestore.Store
	GCSBlobstore            filestore.PebbleGCSStorage
}

type sizeUpdate struct {
	partID         string
	groupID        string
	lastModifyUsec int64
	cacheType      rspb.CacheType
	delta          int64
}

type accessTimeUpdate struct {
	key         filestore.PebbleKey
	authHeaders map[string][]string
	// If true, the read that triggered this update opted out of remote atime
	// propagation, so the external atime updater is not called.
	skipRemoteUpdate bool
}

// Compile-time assertion that PebbleCache implements interfaces.ReferenceCache.
var _ interfaces.ReferenceCache = (*PebbleCache)(nil)

// PebbleCache implements the cache interface by storing metadata in a pebble
// database and storing cache entry contents on disk.
type PebbleCache struct {
	name              string
	rootDirectory     string
	blobDirectory     string
	partitions        []disk.Partition
	partitionMappings []disk.PartitionMapping

	blockCacheSizeBytes    int64
	maxInlineFileSizeBytes int64

	includeMetadataSize bool

	atimeUpdateThreshold  time.Duration
	atimeBufferSize       int
	numAtimeUpdateWorkers int

	// External (to pebble cache) atime updating hook
	atimeUpdater interfaces.DigestOperator

	versionMu        *sync.RWMutex // PROTECTS(minDBVersion,maxDBVersion)
	activeKeyVersion int64
	minDBVersion     filestore.PebbleKeyVersion
	maxDBVersion     filestore.PebbleKeyVersion
	migrators        []keyMigrator

	env    environment.Env
	db     pebble.IPebbleDB
	leaser pebble.Leaser
	locker lockmap.Locker[string]
	clock  clockwork.Clock

	lastWriteTracker atomic.Pointer[lastWriteTracker]

	edits    chan *sizeUpdate
	accesses chan *accessTimeUpdate

	quitChan      chan struct{}
	eg            *errgroup.Group
	egSizeUpdates *errgroup.Group

	statusMu *sync.Mutex // PROTECTS(evictors)
	evictors []*partitionEvictor

	brokenFilesDone   chan struct{}
	orphanedFilesDone chan struct{}

	fileStorer filestore.Store
	bufferPool *bytebufferpool.VariableSizePool

	// Presence cache struct is always created, even if disabled so it can
	// be adjusted via experiment. The cache methods are no-op when the cache
	// is disabled.
	presence *PresenceCache

	minBytesAutoZstdCompression int64

	oldMetrics       pebble.Metrics
	metricsCollector *pebble.MetricsCollector

	blockCache            *pebble.Cache
	oldClockProMetrics    pebble.ClockProStats
	minColdTargetFraction float64 // Only accessed by refreshExperiments.

	minGCSFileSizeBytes     int64
	gcsTTLDays              int64
	gcsAtimeUpdateThreshold time.Duration
	gcsBucket               string
	gcsBlobstore            filestore.PebbleGCSStorage

	metrics struct {
		compressedBlobSizeWrite   prometheus.Counter
		decompressedBlobSizeWrite prometheus.Counter
		findMissingDigestCount    prometheus.Counter
		atimeDeltaWhenRead        prometheus.Observer
		addedFileSizeBytes        prometheus.Observer
	}
}

func (c *PebbleCache) RegisterAtimeUpdater(updater interfaces.DigestOperator) error {
	c.atimeUpdater = updater
	return nil
}

type keyMigrator interface {
	FromVersion() filestore.PebbleKeyVersion
	ToVersion() filestore.PebbleKeyVersion
}

type v0ToV1Migrator struct{}

func (m *v0ToV1Migrator) FromVersion() filestore.PebbleKeyVersion {
	return filestore.UndefinedKeyVersion
}
func (m *v0ToV1Migrator) ToVersion() filestore.PebbleKeyVersion { return filestore.Version1 }

type v1ToV2Migrator struct{}

func (m *v1ToV2Migrator) FromVersion() filestore.PebbleKeyVersion {
	return filestore.Version1
}
func (m *v1ToV2Migrator) ToVersion() filestore.PebbleKeyVersion { return filestore.Version2 }

type v2ToV3Migrator struct{}

func (m *v2ToV3Migrator) FromVersion() filestore.PebbleKeyVersion {
	return filestore.Version2
}
func (m *v2ToV3Migrator) ToVersion() filestore.PebbleKeyVersion { return filestore.Version3 }

type v3ToV4Migrator struct{}

func (m *v3ToV4Migrator) FromVersion() filestore.PebbleKeyVersion {
	return filestore.Version3
}
func (m *v3ToV4Migrator) ToVersion() filestore.PebbleKeyVersion { return filestore.Version4 }

type v4ToV5Migrator struct{}

func (m *v4ToV5Migrator) FromVersion() filestore.PebbleKeyVersion {
	return filestore.Version4
}
func (m *v4ToV5Migrator) ToVersion() filestore.PebbleKeyVersion { return filestore.Version5 }

// Register creates a new PebbleCache from the configured flags and sets it in
// the provided env.
func Register(env *real_environment.RealEnv) error {
	if *rootDirectoryFlag == "" {
		return nil
	}
	if err := disk.EnsureDirectoryExists(*rootDirectoryFlag); err != nil {
		return err
	}
	opts := &Options{
		Name:                        *nameFlag,
		RootDirectory:               *rootDirectoryFlag,
		Partitions:                  *partitionsFlag,
		PartitionMappings:           *partitionMappingsFlag,
		BlockCacheSizeBytes:         *blockCacheSizeBytesFlag,
		BlockCacheShards:            *blockCacheShardsFlag,
		MaxSizeBytes:                cache_config.MaxSizeBytes(),
		MaxInlineFileSizeBytes:      *maxInlineFileSizeBytesFlag,
		MinBytesAutoZstdCompression: minBytesAutoZstdCompression,
		AtimeUpdateThreshold:        atimeUpdateThresholdFlag,
		AtimeBufferSize:             atimeBufferSizeFlag,
		NumAtimeUpdateWorkers:       numAtimeUpdateWorkers,
		SampleBufferSize:            sampleBufferSize,
		DeleteBufferSize:            deleteBufferSize,
		NumDeleteWorkers:            numDeleteWorkers,
		SamplesPerBatch:             samplesPerBatch,
		SamplerIterRefreshPeriod:    samplerIterRefreshPeriod,
		MinEvictionAge:              minEvictionAgeFlag,
		IncludeMetadataSize:         *includeMetadataSize,
		ActiveKeyVersion:            activeKeyVersion,
		GCSBucket:                   *gcsBucket,
		GCSCredentials:              *gcsCredentials,
		GCSProjectID:                *gcsProjectID,
		GCSAppName:                  *gcsAppName,
		GCSTTLDays:                  gcsTTLDays,
		MinGCSFileSizeBytes:         minGCSFileSizeBytesFlag,
		GCSAtimeUpdateThreshold:     gcsAtimeUpdateThreshold,
		EnableAutoRatchet:           *enableAutoRatchet,
	}
	c, err := NewPebbleCache(env, opts)
	if err != nil {
		return status.InternalErrorf("Error configuring pebble cache: %s", err)
	}
	if *forceCompaction {
		log.Infof("Pebble Cache [%s]: starting manual compaction...", c.name)
		start := time.Now()
		err := c.db.Compact(keys.MinByte, keys.MaxByte, true /*=parallelize*/)
		log.Infof("Pebble Cache [%s]: manual compaction finished in %s", c.name, time.Since(start))
		if err != nil {
			log.Errorf("[%s] Error during compaction: %s", c.name, err)
		}
	}
	c.Start()
	env.GetHealthChecker().RegisterShutdownFunction(func(ctx context.Context) error {
		return c.Stop()
	})

	if env.GetCache() != nil {
		log.Warningf("Overriding configured cache with pebble cache [%s].", c.name)
	}
	env.SetCache(c)
	return nil
}

// validateOpts validates that each partition mapping references a partition
// and that MaxSizeBytes is non-zero.
func validateOpts(opts *Options) error {
	if opts.RootDirectory == "" {
		return status.FailedPreconditionError("Pebble cache root directory must be set")
	}
	if opts.MaxSizeBytes == 0 {
		return status.FailedPreconditionError("Pebble cache size must be greater than 0")
	}
	ratchetFormat := pebble.FormatMajorVersion(*autoRatchetFormatMajorVersion)
	minValidFormat := pebble.FormatMajorVersion(pebblev1.FormatMostCompatible)
	if opts.EnableAutoRatchet && (ratchetFormat < minValidFormat || ratchetFormat > pebble.FormatNewest) {
		return status.InvalidArgumentErrorf("misconfigured: auto_ratchet_format_major_version %d is outside the supported range [%s, %s]", *autoRatchetFormatMajorVersion, minValidFormat, pebble.FormatNewest)
	}

	for _, p := range opts.Partitions {
		if *p.EvictionThreshold <= 0 || *p.EvictionThreshold > 1 {
			return status.FailedPreconditionErrorf("Partition %q eviction_threshold must be in (0, 1]", p.ID)
		}
		if *p.MinEvictionAge < 0 {
			return status.FailedPreconditionErrorf("Partition %q min_eviction_age must not be negative", p.ID)
		}
	}

	threshold := *opts.AtimeUpdateThreshold
	if minAge := minEvictionAgeAcrossPartitions(opts); minAge > 0 && threshold > minAge/2 {
		log.Warningf("Pebble cache %q atime_update_threshold (%s) exceeds half of the smallest min_eviction_age (%s), so entries read at intervals between %s and %s can be evicted while in use", opts.Name, threshold, minAge, max(minAge-threshold, 0), min(threshold, minAge))
	}

	for _, pm := range opts.PartitionMappings {
		found := false
		for _, p := range opts.Partitions {
			if p.ID == pm.PartitionID {
				found = true
				break
			}
		}
		if !found {
			return status.NotFoundErrorf("Mapping to unknown partition %q", pm.PartitionID)
		}
	}

	return nil
}

// SetOptionDefaults sets default values on Options if they are not set
func SetOptionDefaults(opts *Options) {
	if opts.Name == "" {
		opts.Name = DefaultName
	}
	if opts.MaxSizeBytes == 0 {
		opts.MaxSizeBytes = DefaultMaxSizeBytes
	}
	if opts.BlockCacheSizeBytes == 0 {
		opts.BlockCacheSizeBytes = DefaultBlockCacheSizeBytes
	}
	if opts.MaxInlineFileSizeBytes == 0 {
		opts.MaxInlineFileSizeBytes = DefaultMaxInlineFileSizeBytes
	}
	if opts.AtimeBufferSize == nil {
		opts.AtimeBufferSize = &DefaultAtimeBufferSize
	}
	if opts.NumAtimeUpdateWorkers == nil {
		opts.NumAtimeUpdateWorkers = &DefaultNumAtimeUpdateWorkers
	}
	if opts.MinEvictionAge == nil {
		opts.MinEvictionAge = &DefaultMinEvictionAge
	}
	if opts.ActiveKeyVersion == nil {
		defaultVersion := int64(filestore.UnspecifiedKeyVersion)
		opts.ActiveKeyVersion = &defaultVersion
	}
	if opts.SampleBufferSize == nil {
		opts.SampleBufferSize = &DefaultSampleBufferSize
	}
	if opts.SamplesPerBatch == nil {
		opts.SamplesPerBatch = &DefaultSamplesPerBatch
	}
	if opts.SamplerIterRefreshPeriod == nil {
		opts.SamplerIterRefreshPeriod = &DefaultSamplerIterRefreshPeriod
	}
	if opts.NumDeleteWorkers == nil {
		opts.NumDeleteWorkers = &DefaultNumDeleteWorkers
	}
	if opts.DeleteBufferSize == nil {
		opts.DeleteBufferSize = &DefaultDeleteBufferSize
	}
	if opts.MinGCSFileSizeBytes == nil || *opts.MinGCSFileSizeBytes == 0 {
		var maxInt int64 = math.MaxInt64
		opts.MinGCSFileSizeBytes = &maxInt
	}
	if opts.GCSTTLDays == nil || *opts.GCSTTLDays == 0 {
		var ttlInDays int64 = 0
		opts.GCSTTLDays = &ttlInDays
	}
	if opts.GCSAtimeUpdateThreshold == nil {
		var threshold time.Duration = 0
		opts.GCSAtimeUpdateThreshold = &threshold
	}
	if opts.MinBytesAutoZstdCompression == nil {
		opts.MinBytesAutoZstdCompression = &DefaultMinBytesAutoZstdCompression
	}
	// Create the default partition after scalar defaults are set, so that it
	// picks up the defaulted MaxSizeBytes, but before per-partition defaults
	// are filled in.
	ensureDefaultPartitionExists(opts)
	setPartitionDefaults(opts)
	if opts.AtimeUpdateThreshold == nil || *opts.AtimeUpdateThreshold < 0 {
		minAge := minEvictionAgeAcrossPartitions(opts)
		threshold := DefaultAtimeUpdateThreshold
		if minAge > 0 {
			threshold = minAge / 2
		}
		log.Infof("Pebble cache %q derived atime_update_threshold %s from smallest min_eviction_age %s", opts.Name, threshold, minAge)
		opts.AtimeUpdateThreshold = &threshold
	}
}

func minEvictionAgeAcrossPartitions(opts *Options) time.Duration {
	minAge := time.Duration(0)
	for _, part := range opts.Partitions {
		age := *part.MinEvictionAge
		if age > 0 && (minAge == 0 || age < minAge) {
			minAge = age
		}
	}
	return minAge
}

func setPartitionDefaults(opts *Options) {
	for i := range opts.Partitions {
		part := &opts.Partitions[i]
		if part.MinEvictionAge == nil {
			part.MinEvictionAge = opts.MinEvictionAge
		}
		if part.EvictionThreshold == nil {
			part.EvictionThreshold = new(JanitorCutoffThreshold)
		}
	}
}

func ensureDefaultPartitionExists(opts *Options) {
	foundDefaultPartition := false
	for _, part := range opts.Partitions {
		if part.ID == DefaultPartitionID {
			foundDefaultPartition = true
		}
	}
	if foundDefaultPartition {
		return
	}
	opts.Partitions = append(opts.Partitions, disk.Partition{
		ID:           DefaultPartitionID,
		MaxSizeBytes: opts.MaxSizeBytes,
	})
}

func warnIfCacheTooLarge(opts *Options) {
	usage, err := disk.GetDirUsage(opts.RootDirectory)
	if err != nil {
		log.Warningf("Error getting usage of pebble root directory %s: %v", opts.RootDirectory, err)
		return
	}
	if opts.MaxSizeBytes > int64(usage.TotalBytes) {
		alert.UnexpectedEvent(fmt.Sprintf("Pebble cache maximum size (%d) exceeds disk partition size (%d)", opts.MaxSizeBytes, usage.TotalBytes))
	}
	var partitionTotal int64
	for _, part := range opts.Partitions {
		if part.MaxSizeBytes <= 0 {
			alert.UnexpectedEvent(fmt.Sprintf("Pebble cache partition %q size (%d) is negative", part.ID, part.MaxSizeBytes))
		}
	}
	if partitionTotal > int64(usage.TotalBytes) {
		alert.UnexpectedEvent(fmt.Sprintf("Pebble cache combined partition size (%d) exceeds maximum size (%d)", partitionTotal, opts.MaxSizeBytes))
	}
}

// defaultPebbleOptions returns default pebble config options.
func defaultPebbleOptions(mc *pebble.MetricsCollector, pcOpts *Options) *pebble.Options {
	// These values Borrowed from CockroachDB.
	opts := &pebble.Options{
		// The amount of L0 read-amplification necessary to trigger an L0 compaction.
		L0CompactionThreshold:      2,
		CompactionConcurrencyRange: func() (int, int) { return 1, 18 },
		MemTableSize:               64 << 20, // 64 MB
		MaxOpenFiles:               *maxOpenFiles,
		EventListener: &pebble.EventListener{
			BackgroundError: mc.BackgroundError,
			WriteStallBegin: mc.WriteStallBegin,
			WriteStallEnd:   mc.WriteStallEnd,
			DiskSlow:        mc.DiskSlow,
			FormatUpgrade: func(fmv pebble.FormatMajorVersion) {
				log.Infof("Pebble Cache: format upgrade to %s", fmv)
			},
		},
	}
	if *enableTableBloomFilter {
		opts.Levels[0].FilterPolicy = pebble.BloomFilterPolicy(10)
	}
	if pcOpts.EnableAutoRatchet {
		ratchetFormat := pebble.FormatMajorVersion(*autoRatchetFormatMajorVersion)
		if ratchetFormat < pebble.FormatMinSupported {
			log.Warningf("Pebble Cache [%s]: auto_ratchet_format_major_version %s is below Pebble v2 minimum supported format %s; clamping to %s", pcOpts.Name, ratchetFormat, pebble.FormatMinSupported, pebble.FormatMinSupported)
			ratchetFormat = pebble.FormatMinSupported
		}
		opts.FormatMajorVersion = ratchetFormat
	}

	// The threshold of L0 read-amplification at which compaction concurrency
	// is enabled (if CompactionDebtConcurrency was not already exceeded).
	// Every multiple of this value enables another concurrent compaction up to
	// the upper bound of CompactionConcurrencyRange.
	opts.Experimental.L0CompactionConcurrency = 2
	// CompactionDebtConcurrency controls the threshold of compaction debt
	// at which additional compaction concurrency slots are added. For every
	// multiple of this value in compaction debt bytes, an additional
	// concurrent compaction is added. This works "on top" of
	// L0CompactionConcurrency, so the higher of the count of compaction
	// concurrency slots as determined by the two options is chosen.
	opts.Experimental.CompactionDebtConcurrency = 512_000_000 // 512 MB

	return opts
}

// ratchetV1DBIfNeeded checks whether dbDir contains a Pebble v1 database at a
// format major version below pebble.FormatMinSupported (013). Pebble v2 cannot
// open such databases directly, so this opens the database with Pebble v1 to
// ratchet it to FormatFlushableIngest (013) before closing it.
//
// This runs regardless of EnableAutoRatchet because Pebble v2 refuses to open
// any database below 013. Stopping at 013 avoids the expensive pre-Pebblev1
// SSTable rewrite (014) during the bridge step.
func ratchetV1DBIfNeeded(dbDir string, name string) error {
	desc, err := pebble.Peek(dbDir, pebble.DefaultFS)
	if err == nil && desc.FormatMajorVersion >= pebble.FormatMinSupported {
		// Already at >= FormatMinSupported (including v2-only formats > 016).
		return nil
	}

	// pebblev2.Peek errors on formats 002..012 and returns FormatDefault (0)
	// when no format-version marker exists (empty dir, format 001 with CURRENT,
	// or a crashed 001->002 upgrade that wrote marker.manifest.* before
	// marker.format-version.*). Fall back to Pebble v1 Peek to distinguish an
	// old v1 DB from a brand-new directory.
	v1Desc, v1Err := pebblev1.Peek(dbDir, v1vfs.Default)
	if v1Err != nil {
		if err != nil {
			return err
		}
		return v1Err
	}
	// If no DB exists yet, let Pebble v2 initialize a fresh directory directly.
	if !v1Desc.Exists {
		return nil
	}
	// Defensive guard: if pebblev2.Peek did not take the fast path above but
	// pebblev1.Peek sees a format already supported by v2 (>= 013), skip the
	// v1 bridge.
	if v1Desc.FormatMajorVersion >= pebblev1.FormatFlushableIngest {
		log.Warningf("Pebble Cache [%s]: skipping v1 ratchet because v1 peek found format %s (v2 peek err: %v)", name, v1Desc.FormatMajorVersion, err)
		return nil
	}

	log.Infof("Pebble Cache [%s]: upgrading legacy v1 format from %s to %s before opening with Pebble v2", name, v1Desc.FormatMajorVersion, pebblev1.FormatFlushableIngest)
	v1Opts := &pebblev1.Options{
		FormatMajorVersion:       pebblev1.FormatFlushableIngest,
		ErrorIfNotExists:         true,
		MemTableSize:             64 << 20, // 64 MB
		MaxOpenFiles:             *maxOpenFiles,
		MaxConcurrentCompactions: func() int { return 18 },
		EventListener: &pebblev1.EventListener{
			BackgroundError: func(err error) {
				log.Errorf("Pebble Cache [%s]: v1 ratchet background error: %v", name, err)
			},
			FormatUpgrade: func(fmv pebblev1.FormatMajorVersion) {
				log.Infof("Pebble Cache [%s]: v1 format upgrade to %s", name, fmv)
			},
		},
	}
	if *enableTableBloomFilter {
		v1Opts.Levels = []pebblev1.LevelOptions{
			{FilterPolicy: v1bloom.FilterPolicy(10)},
		}
	}
	// pebblev1.Open synchronously ratchets the DB to v1Opts.FormatMajorVersion
	// (013) before returning.
	start := time.Now()
	v1DB, err := pebblev1.Open(dbDir, v1Opts)
	if err != nil {
		return status.InternalErrorf("ratcheting legacy pebble v1 database from %s to %s: %w", v1Desc.FormatMajorVersion, pebblev1.FormatFlushableIngest, err)
	}
	openDuration := time.Since(start)
	if err := v1DB.Flush(); err != nil {
		_ = v1DB.Close()
		return status.InternalErrorf("flushing legacy pebble v1 database after ratchet: %w", err)
	}
	if err := v1DB.Close(); err != nil {
		return status.InternalErrorf("closing legacy pebble v1 database after ratchet: %w", err)
	}
	log.Infof("Pebble Cache [%s]: upgraded legacy v1 format from %s to %s in %s (open/ratchet: %s)", name, v1Desc.FormatMajorVersion, pebblev1.FormatFlushableIngest, time.Since(start), openDuration)
	return nil
}

// NewPebbleCache creates a new cache from the provided env and opts.
func NewPebbleCache(env environment.Env, opts *Options) (*PebbleCache, error) {
	SetOptionDefaults(opts)
	if err := validateOpts(opts); err != nil {
		return nil, err
	}
	if opts.ClearCacheOnStartup {
		log.Infof("Removing directory %q before starting cache %s", opts.RootDirectory, opts.Name)
		if err := os.RemoveAll(opts.RootDirectory); err != nil {
			return nil, err
		}
	}
	if err := disk.EnsureDirectoryExists(opts.RootDirectory); err != nil {
		return nil, err
	}
	warnIfCacheTooLarge(opts)

	mc := &pebble.MetricsCollector{}
	pebbleOptions := defaultPebbleOptions(mc, opts)
	if err := ratchetV1DBIfNeeded(opts.RootDirectory, opts.Name); err != nil {
		return nil, err
	}
	if opts.BlockCacheSizeBytes > 0 {
		var c *pebble.Cache
		if opts.BlockCacheShards > 0 {
			c = pebble.NewCacheWithShards(opts.BlockCacheSizeBytes, opts.BlockCacheShards)
		} else {
			c = pebble.NewCache(opts.BlockCacheSizeBytes)
		}
		defer c.Unref()
		pebbleOptions.Cache = c
	}

	desc, err := pebble.Peek(opts.RootDirectory, pebble.DefaultFS)
	if err != nil {
		return nil, err
	}
	newlyCreated := !desc.Exists
	if !newlyCreated && !pebbleOptions.ReadOnly && pebbleOptions.FormatMajorVersion > desc.FormatMajorVersion {
		log.Infof("Pebble Cache: upgrading format from %s to %s", desc.FormatMajorVersion, pebbleOptions.FormatMajorVersion)
	}

	db, err := pebble.Open(opts.RootDirectory, opts.Name, pebbleOptions)
	if err != nil {
		return nil, err
	}
	log.Infof("Pebble Cache [%s]: format major version is %s", opts.Name, db.FormatMajorVersion())
	clock := opts.Clock
	if clock == nil {
		clock = clockwork.NewRealClock()
	}

	gcsBlobstore := opts.GCSBlobstore
	fileStorer := opts.FileStorer
	if fileStorer == nil {
		filestoreOpts := make([]filestore.Option, 0)
		if opts.GCSBucket != "" {
			// Create a new GCS Client with compression disabled. This cache
			// will already compress blobs before storing them, so we don't
			// want the gcs lib to attempt to compress them too.
			ctx := env.GetServerContext()
			var err error
			gcsBlobstore, err = gcs.NewGCSBlobStore(ctx, opts.GCSBucket, "", opts.GCSCredentials, opts.GCSProjectID, false /*=enableCompression*/)
			if err != nil {
				return nil, err
			}
			// Because eviction is critical to how the cache works, if
			// we're unable to ensure the bucket TTL is set correctly we
			// return an error.
			if err := gcsBlobstore.SetBucketCustomTimeTTL(ctx, *opts.GCSTTLDays); err != nil {
				return nil, err
			}
			filestoreOpts = append(filestoreOpts, filestore.WithGCSBlobstore(gcsBlobstore, opts.GCSAppName))
			log.Infof("Pebble Cache: storing files larger than %d bytes in GCS (bucket: %q)", *opts.MinGCSFileSizeBytes, opts.GCSBucket)
			log.Infof("Pebble Cache: GCS TTL is set to %d days", *opts.GCSTTLDays)
		}

		// For temporary files stored on disk, write them to a dedicated
		// directory under the root partition so they can easily be cleaned
		// up on server startup (and do that too).
		tmpFileDir := filepath.Join(opts.RootDirectory, "tmp")
		filestoreOpts = append(filestoreOpts, filestore.WithTmpDir(tmpFileDir))
		if err := os.RemoveAll(tmpFileDir); err != nil {
			log.Warningf("Error cleaning up tmp file storage %s: %v", tmpFileDir, err)
		}
		if err := disk.EnsureDirectoryExists(tmpFileDir); err != nil {
			log.Warningf("Error creating tmp file storage %s: %v", tmpFileDir, err)
			return nil, err
		}

		fileStorer = filestore.New(filestoreOpts...)
	}

	pc := &PebbleCache{
		name:                        opts.Name,
		rootDirectory:               opts.RootDirectory,
		blobDirectory:               filepath.Join(opts.RootDirectory, "blobs"),
		partitions:                  opts.Partitions,
		partitionMappings:           opts.PartitionMappings,
		blockCacheSizeBytes:         opts.BlockCacheSizeBytes,
		maxInlineFileSizeBytes:      opts.MaxInlineFileSizeBytes,
		atimeUpdateThreshold:        *opts.AtimeUpdateThreshold,
		atimeBufferSize:             *opts.AtimeBufferSize,
		numAtimeUpdateWorkers:       *opts.NumAtimeUpdateWorkers,
		versionMu:                   &sync.RWMutex{},
		activeKeyVersion:            *opts.ActiveKeyVersion,
		env:                         env,
		db:                          db,
		leaser:                      pebble.NewDBLeaser(db),
		locker:                      lockmap.New[string](),
		clock:                       clock,
		brokenFilesDone:             make(chan struct{}),
		orphanedFilesDone:           make(chan struct{}),
		eg:                          &errgroup.Group{},
		egSizeUpdates:               &errgroup.Group{},
		statusMu:                    &sync.Mutex{},
		edits:                       make(chan *sizeUpdate, 1000),
		accesses:                    make(chan *accessTimeUpdate, *opts.AtimeBufferSize),
		evictors:                    make([]*partitionEvictor, len(opts.Partitions)),
		bufferPool:                  bytebufferpool.VariableSize(CompressorBufSizeBytes),
		minBytesAutoZstdCompression: *opts.MinBytesAutoZstdCompression,
		metricsCollector:            mc,
		blockCache:                  pebbleOptions.Cache,
		includeMetadataSize:         opts.IncludeMetadataSize,
		minGCSFileSizeBytes:         *opts.MinGCSFileSizeBytes,
		gcsTTLDays:                  *opts.GCSTTLDays,
		gcsAtimeUpdateThreshold:     *opts.GCSAtimeUpdateThreshold,
		gcsBucket:                   opts.GCSBucket,
		gcsBlobstore:                gcsBlobstore,
		fileStorer:                  fileStorer,
	}
	pc.locker = &writeRecordingLocker{Locker: pc.locker, lastWriteTracker: &pc.lastWriteTracker}
	zstdLabels := prometheus.Labels{metrics.CacheNameLabel: pc.name, metrics.CompressionType: "zstd"}
	pc.metrics.compressedBlobSizeWrite = metrics.CompressedBlobSizeWrite.With(zstdLabels)
	pc.metrics.decompressedBlobSizeWrite = metrics.DecompressedBlobSizeWrite.With(zstdLabels)
	cacheLabels := prometheus.Labels{metrics.CacheNameLabel: pc.name}
	pc.metrics.findMissingDigestCount = metrics.PebbleCacheFindMissingDigestCount.With(cacheLabels)
	pc.metrics.atimeDeltaWhenRead = metrics.PebbleCacheAtimeDeltaWhenRead.With(cacheLabels)
	pc.metrics.addedFileSizeBytes = metrics.DiskCacheAddedFileSizeBytes.With(cacheLabels)

	versionMetadata, err := pc.DatabaseVersionMetadata()
	if err != nil {
		return nil, err
	}
	if newlyCreated {
		activeVersion := *opts.ActiveKeyVersion
		if activeVersion < 0 {
			activeVersion = int64(filestore.MaxKeyVersion) - 1
		}
		versionMetadata.MinVersion = activeVersion
		versionMetadata.MaxVersion = activeVersion
		versionMetadata.LastModifyUsec = clock.Now().UnixMicro()
	}

	if *opts.ActiveKeyVersion < 0 {
		pc.activeKeyVersion = int64(versionMetadata.MaxVersion)
	}

	pc.minDBVersion, pc.maxDBVersion = filestore.PebbleKeyVersion(versionMetadata.GetMinVersion()), filestore.PebbleKeyVersion(versionMetadata.GetMaxVersion())
	if pc.activeDatabaseVersion() < pc.minDBVersion {
		pc.minDBVersion = pc.activeDatabaseVersion()
	}
	if pc.activeDatabaseVersion() > pc.maxDBVersion {
		pc.maxDBVersion = pc.activeDatabaseVersion()
	}

	// Update the database version, in case the active version has changed.
	// This will update the DB min/max version, and ensure old/new data is
	// correctly seen and written.
	if err := pc.updateDatabaseVersions(pc.minDBVersion, pc.maxDBVersion); err != nil {
		return nil, err
	}
	log.Infof("[%s] Min DB version: %d, Max DB version: %d, Active version: %d", pc.name, pc.minDBVersion, pc.maxDBVersion, pc.activeDatabaseVersion())

	// N.B. The presence cache derives its keys at the active version, so it
	// must be constructed after the active version is finalized above.
	presence, err := NewPresenceCache(pc.name, pc.activeDatabaseVersion(), clock)
	if err != nil {
		return nil, err
	}
	pc.presence = presence

	// Only enable migrators if the data stored in the database lags the
	// currently active version.
	if pc.minDBVersion < pc.activeDatabaseVersion() {
		// N.B. Migrators must be added *in order*.
		if pc.activeDatabaseVersion() >= filestore.Version1 {
			// Migrate keys from 0->1.
			pc.migrators = append(pc.migrators, &v0ToV1Migrator{})
		}
		if pc.activeDatabaseVersion() >= filestore.Version2 {
			// Migrate keys from 1->2.
			pc.migrators = append(pc.migrators, &v1ToV2Migrator{})
		}
		if pc.activeDatabaseVersion() >= filestore.Version3 {
			// Migrate keys from 2->3.
			pc.migrators = append(pc.migrators, &v2ToV3Migrator{})
		}
		if pc.activeDatabaseVersion() >= filestore.Version4 {
			// Migrate keys from 3->4.
			pc.migrators = append(pc.migrators, &v3ToV4Migrator{})
		}
		if pc.activeDatabaseVersion() >= filestore.Version5 {
			// Migrate keys from 4->5.
			pc.migrators = append(pc.migrators, &v4ToV5Migrator{})
		}
	}

	// Check that there is a migrator enabled to update us to (or past) the
	// activeKeyVersion (flag configured). Warn if not.
	if len(pc.migrators) > 0 {
		lastMigratorVersion := pc.migrators[len(pc.migrators)-1].ToVersion()
		if pc.activeDatabaseVersion() > lastMigratorVersion {
			return nil, status.FailedPreconditionErrorf("Cache versions will never converge! Active key version %d > last migrator version: %d", pc.activeDatabaseVersion(), lastMigratorVersion)
		}
	}

	peMu := sync.Mutex{}
	eg := errgroup.Group{}
	for i, part := range opts.Partitions {
		eg.Go(func() error {
			if err := disk.EnsureDirectoryExists(pc.blobDirectory); err != nil {
				return err
			}
			pe, err := newPartitionEvictor(
				env.GetServerContext(),
				part,
				pc.fileStorer,
				pc.blobDirectory,
				pc.leaser,
				pc.locker,
				pc.presence,
				pc,
				clock,
				opts.Name,
				opts.IncludeMetadataSize,
				*opts.SampleBufferSize,
				*opts.SamplesPerBatch,
				*opts.SamplerIterRefreshPeriod,
				*opts.DeleteBufferSize,
				*opts.NumDeleteWorkers)
			if err != nil {
				return err
			}
			pe.lastWritesTracker = &pc.lastWriteTracker
			peMu.Lock()
			pc.evictors[i] = pe
			peMu.Unlock()
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, err
	}

	statusz.AddSection(opts.Name, "On disk LRU cache", pc)
	return pc, nil
}

func hasPartition(ps []disk.Partition, id string) bool {
	for _, p := range ps {
		if p.ID == id {
			return true
		}
	}
	return false
}

func keyPrefix(prefix, key []byte) []byte {
	v := make([]byte, 0, len(prefix)+len(key))
	v = append(v, prefix...)
	v = append(v, key...)
	return v
}

func keyRange(key []byte) ([]byte, []byte) {
	return keyPrefix(key, keys.MinByte), keyPrefix(key, keys.MaxByte)
}

func olderThanThreshold(age time.Duration, threshold time.Duration) bool {
	return age >= threshold
}

var _dbVersionKey = append(SystemKeyPrefix[:], []byte("database-version")...)

// databaseVersionKey returns the key bytes of a key where a serialized,
// database-wide version metadata proto is stored.
func (p *PebbleCache) databaseVersionKey() []byte {
	return _dbVersionKey
}

// databaseVersionKey returns the database-wide version metadata which
// contains the database version.
func (p *PebbleCache) DatabaseVersionMetadata() (*sgpb.VersionMetadata, error) {
	db, err := p.leaser.DB()
	if err != nil {
		return nil, err
	}
	defer db.Close()

	versionMetadata := &sgpb.VersionMetadata{}
	err = pebble.GetProto(db, p.databaseVersionKey(), versionMetadata)
	if err != nil {
		if status.IsNotFoundError(err) {
			// If the key is not present in the DB; return an empty proto.
			return &sgpb.VersionMetadata{}, nil
		}
		return nil, err
	}

	return versionMetadata, nil
}

// minDatabaseVersion returns the currently stored filestore.PebbleKeyVersion.
// It is safe to call this function in a loop -- the underlying metadata will
// only be fetched on cache startup and when updated.
func (p *PebbleCache) minDatabaseVersion() filestore.PebbleKeyVersion {
	p.versionMu.RLock()
	defer p.versionMu.RUnlock()
	return p.minDBVersion
}

func (p *PebbleCache) minAndMaxDatabaseVersions() (min, max filestore.PebbleKeyVersion) {
	p.versionMu.RLock()
	defer p.versionMu.RUnlock()
	return p.minDBVersion, p.maxDBVersion
}

func (p *PebbleCache) activeDatabaseVersion() filestore.PebbleKeyVersion {
	return filestore.PebbleKeyVersion(p.activeKeyVersion)
}

// PresenceCache is a simple LRU to satisfy FindMissingBlobs requests.
// A hit on this cache avoids an expensive Pebble lookup.
type PresenceCache struct {
	// Config settings.
	enabled atomic.Bool
	ttl     time.Duration

	lru lru.LRU[struct{}]
	// cacheName used in log messages
	cacheName string
	// version is the pebble key version to use since the presence cache
	// uses the same keys as the pebble DB.
	version filestore.PebbleKeyVersion
}

type PresenceCacheConfig struct {
	MaxEntries int64  `json:"max_entries"`
	TTL        string `json:"ttl"`
}

func NewPresenceCache(cacheName string, version filestore.PebbleKeyVersion, clock clockwork.Clock) (*PresenceCache, error) {
	// Always create a presence cache struct so that we can adjust it via
	// an experiment rather than creating it on demand.
	maxSize := max(*presenceCacheMaxEntries, 1)
	l, err := lru.New(&lru.Config[struct{}]{
		Name:       "pebble_cache_" + cacheName + "_presence_cache",
		MaxSize:    maxSize,
		TTL:        *presenceCacheTTL,
		Clock:      clock,
		ThreadSafe: true,
		SizeFn:     func(struct{}) int64 { return 1 },
	})
	if err != nil {
		return nil, err
	}
	c := &PresenceCache{
		lru:       l,
		cacheName: cacheName,
		version:   version,
		ttl:       *presenceCacheTTL,
	}
	c.enabled.Store(*presenceCacheMaxEntries > 0)
	return c, nil
}

func (c *PresenceCache) IsEnabled() bool {
	return c.enabled.Load()
}

func (c *PresenceCache) SetConfig(cfg PresenceCacheConfig) {
	ttl, err := time.ParseDuration(cfg.TTL)
	if err != nil {
		alert.UnexpectedEvent("presence_cache_config_invalid_ttl", "[%s] FindMissing presence cache: ignoring config with invalid ttl %q: %s", c.cacheName, cfg.TTL, err)
		return
	}
	if ttl == 0 {
		alert.UnexpectedEvent("presence_cache_config_zero_ttl", "[%s] FindMissing presence cache: ignoring config with zero ttl", c.cacheName)
		return
	}
	if cfg.MaxEntries > 0 {
		if !c.enabled.Load() {
			c.lru.Purge()
			log.Infof("[%s] FindMissing presence cache enabled (max_entries=%d, ttl=%s)", c.cacheName, cfg.MaxEntries, ttl)
		}
		if err := c.lru.SetMaxSize(cfg.MaxEntries); err != nil {
			alert.UnexpectedEvent("presence_cache_config_invalid_max_size", "[%s] FindMissing presence cache: ignoring invalid max_entries=%d: %s", c.cacheName, cfg.MaxEntries, err)
		}
		if ttl != c.ttl {
			if err := c.lru.SetTTL(ttl); err != nil {
				log.Warningf("[%s] FindMissing presence cache: ignoring invalid ttl=%s: %s", c.cacheName, ttl, err)
			} else {
				// SetTTL does not affect existing entries so flush the cache
				// entirely on TTL changes.
				c.lru.Purge()
				log.Infof("[%s] FindMissing presence cache TTL changed: %s -> %s", c.cacheName, c.ttl, ttl)
				c.ttl = ttl
			}
		}
		c.enabled.Store(true)
	} else if c.enabled.Swap(false) {
		c.lru.Purge()
		log.Infof("[%s] FindMissing presence cache disabled", c.cacheName)
	}
}

func (c *PresenceCache) key(pk filestore.PebbleKey) (string, bool) {
	if !c.IsEnabled() {
		return "", false
	}
	kb, err := pk.Bytes(c.version)
	if err != nil {
		return "", false
	}
	return string(kb), true
}

// Contains reports whether pk is known-present, recording a hit/miss metric.
func (c *PresenceCache) Contains(pk filestore.PebbleKey) bool {
	key, ok := c.key(pk)
	if !ok {
		return false
	}
	if c.lru.Contains(key) {
		return true
	}
	return false
}

// Add records pk as present. No-op while the cache is disabled.
func (c *PresenceCache) Add(pk filestore.PebbleKey) {
	if key, ok := c.key(pk); ok {
		c.lru.Add(key, struct{}{})
	}
}

// Remove invalidates pk. No-op while the cache is disabled.
func (c *PresenceCache) Remove(pk filestore.PebbleKey) {
	if key, ok := c.key(pk); ok {
		c.lru.Remove(key)
	}
}

func (c *PresenceCache) NumEntries() int {
	return c.lru.Len()
}

func (p *PebbleCache) refreshPresenceCacheConfig(ctx context.Context, efp interfaces.ExperimentFlagProvider) {
	if efp == nil {
		return
	}
	cfg := PresenceCacheConfig{
		MaxEntries: *presenceCacheMaxEntries,
		TTL:        presenceCacheTTL.String(),
	}
	if obj := efp.Object(ctx, PresenceCacheConfigExperiment, nil); len(obj) > 0 {
		if err := experiments.ObjectToStruct(obj, &cfg); err != nil {
			alert.UnexpectedEvent("presence_cache_invalid_config", "[%s] Ignoring invalid presence-cache experiment config %v: %s", p.name, obj, err)
			return
		}
	}
	p.presence.SetConfig(cfg)
}

func (p *PebbleCache) watchPresenceCacheSize(quitChan chan struct{}) {
	ticker := p.clock.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-quitChan:
			return
		case <-ticker.Chan():
			metrics.PebbleCachePresenceCacheEntryCount.WithLabelValues(p.name).Set(float64(p.presence.NumEntries()))
		}
	}
}

// refreshExperiments applies the current experiment state.
func (p *PebbleCache) refreshExperiments(ctx context.Context, efp interfaces.ExperimentFlagProvider) {
	p.refreshPresenceCacheConfig(ctx, efp)
	p.refreshEvictionLastWrites(ctx)
	p.refreshBlockCacheMinColdTarget(ctx)
}

func (p *PebbleCache) refreshBlockCacheMinColdTarget(ctx context.Context) {
	fraction := blockCacheMinColdTargetFraction.Get(ctx)
	// Changing the floor takes each shard's write lock.
	if p.blockCache == nil || fraction == p.minColdTargetFraction {
		return
	}
	if err := p.blockCache.SetMinColdTargetFraction(fraction); err != nil {
		log.Warningf("Pebble Cache [%s]: ignoring invalid %s: %s", p.name, blockCacheMinColdTargetFraction.Name(), err)
		return
	}
	p.minColdTargetFraction = fraction
	log.Infof("Pebble Cache [%s]: set minimum block cache cold target fraction to %g", p.name, fraction)
}

// refreshEvictionLastWrites starts, restarts or stops the table of last
// write times to match cache.pebble.eviction_last_write_slots. Only one
// goroutine at a time may call it.
func (p *PebbleCache) refreshEvictionLastWrites(ctx context.Context) {
	slots := int(max(0, evictionLastWriteSlots.Get(ctx)))
	old := p.lastWriteTracker.Load()
	if old != nil && len(old.slots) == slots {
		return
	}
	if slots == 0 {
		if old != nil {
			p.lastWriteTracker.Store(nil)
			log.Infof("Pebble Cache [%s]: stopped recording last write times for eviction", p.name)
		}
		return
	}
	w := newLastWriteTracker(slots)
	p.lastWriteTracker.Store(w)
	w.begin()
	log.Infof("Pebble Cache [%s]: recording last write times in %d slots for eviction", p.name, slots)
}

// watchExperiments periodically rechecks the experiment state and applies
// changes.
func (p *PebbleCache) watchExperiments(quitChan chan struct{}) {
	efp := p.env.GetExperimentFlagProvider()
	if efp == nil {
		return
	}
	ch := make(chan struct{}, 1)
	stop := efp.Subscribe(ch)
	defer stop()
	ticker := p.clock.NewTicker(30 * time.Second)
	defer ticker.Stop()
	ctx := p.env.GetServerContext()
	for {
		select {
		case <-quitChan:
			return
		case <-ticker.Chan():
			p.refreshExperiments(ctx, efp)
		case <-ch:
			p.refreshExperiments(ctx, efp)
		}
	}
}

// updateDatabaseVersion updates the min and max versions of the database.
// Both the stored metadata and instance variables are updated.
func (p *PebbleCache) updateDatabaseVersions(minVersion, maxVersion filestore.PebbleKeyVersion) error {
	p.versionMu.Lock()
	defer p.versionMu.Unlock()

	oldVersionMetadata, err := p.DatabaseVersionMetadata()
	if err != nil {
		return err
	}

	if oldVersionMetadata.MinVersion == int64(minVersion) && oldVersionMetadata.MaxVersion == int64(maxVersion) {
		log.Debugf("Version metadata already current; not updating!")
		return nil
	}

	newVersionMetadata := oldVersionMetadata.CloneVT()
	newVersionMetadata.MinVersion = int64(minVersion)
	newVersionMetadata.MaxVersion = int64(maxVersion)
	newVersionMetadata.LastModifyUsec = p.clock.Now().UnixMicro()

	buf, err := proto.Marshal(newVersionMetadata)
	if err != nil {
		return err
	}

	db, err := p.leaser.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	if err := db.Set(p.databaseVersionKey(), buf, pebble.Sync); err != nil {
		return err
	}

	p.minDBVersion = minVersion
	p.maxDBVersion = maxVersion

	log.Printf("Pebble Cache [%s]: db version changed from %+v to %+v", p.name, oldVersionMetadata, newVersionMetadata)
	return nil
}

func (p *PebbleCache) updateAtime(update *accessTimeUpdate) error {
	db, err := p.leaser.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	// Write Lock: because we read/modify/write below.
	unlockFn := p.locker.Lock(update.key.LockID())
	defer unlockFn()

	md := sgpb.FileMetadataFromVTPool()
	defer md.ReturnToVTPool()
	version, err := p.lookupFileMetadataAndVersion(p.env.GetServerContext(), db, update.key, md)
	if err != nil {
		return err
	}
	keyBytes, err := update.key.Bytes(version)
	if err != nil {
		return err
	}

	atime := time.UnixMicro(md.GetLastAccessUsec())
	newAtime := p.clock.Now()

	if !olderThanThreshold(newAtime.Sub(atime), p.atimeUpdateThreshold) {
		return nil
	}

	if atime.After(newAtime) {
		// Atime updates are queued -- if an object was overwritten
		// before the atime update is processed, and has a later
		// atime, don't attempt to update it.
		return nil
	}

	lbls := prometheus.Labels{
		metrics.PartitionID:    md.GetFileRecord().GetIsolation().GetPartitionId(),
		metrics.CacheNameLabel: p.name,
	}

	// If this is a GCS object, refresh the custom time and record the new
	// custom time. Each refresh is a billed GCS Class A operation and the custom
	// time is only a defensive TTL backstop, so it does not need to track the
	// pebble atime closely: skip the refresh unless the recorded custom time is
	// older than gcsAtimeUpdateThreshold. The pebble atime below is still
	// updated on every access past the atime threshold.
	if gcsMetadata := md.GetStorageMetadata().GetGcsMetadata(); gcsMetadata != nil {
		if gcsutil.ObjectIsPastTTL(p.clock, gcsMetadata, p.gcsTTLDays) {
			return nil
		}
		lastCustomTime := time.UnixMicro(gcsMetadata.GetLastCustomTimeUsec())
		if newAtime.Sub(lastCustomTime) >= p.gcsAtimeUpdateThreshold {
			err := p.fileStorer.UpdateBlobAtime(p.env.GetServerContext(), gcsMetadata, newAtime)
			p.recordGCSOperation("update_atime", md.GetFileRecord(), err)
			if err != nil {
				log.Errorf("Error updating GCS custom time (%q): %s", update.key, err)
				return err
			}
			md.StorageMetadata.GcsMetadata.LastCustomTimeUsec = newAtime.UnixMicro()
		}
	}

	md.LastAccessUsec = newAtime.UnixMicro()
	protoBytes, err := proto.Marshal(md)
	if err != nil {
		return err
	}
	metrics.PebbleCacheAtimeUpdateCount.With(lbls).Inc()

	if update.key.CacheType() == rspb.CacheType_CAS {
		casAge := newAtime.Sub(time.UnixMicro(md.GetLastModifyUsec()))
		metrics.PebbleCacheCASAgeWhenAtimeUpdated.With(lbls).Observe(float64(casAge.Milliseconds()))
	}
	if err := db.Set(keyBytes, protoBytes, pebble.NoSync); err != nil {
		return err
	}

	// Call the external atime updater, if registered, unless the caller
	// opted out of remote atime propagation updates.
	if p.atimeUpdater != nil && !update.skipRemoteUpdate {
		d := md.GetFileRecord().GetDigest()
		instanceName := md.GetFileRecord().GetIsolation().GetRemoteInstanceName()
		digestFunction := md.GetFileRecord().GetDigestFunction()
		ctx := authutil.AddAuthHeadersToContext(context.Background(), update.authHeaders, p.env.GetAuthenticator())
		p.atimeUpdater.Enqueue(ctx, instanceName, []*repb.Digest{d}, digestFunction)
	}
	return nil
}

func (p *PebbleCache) migrateData(quitChan chan struct{}) error {
	if len(p.migrators) == 0 {
		log.Debugf("No migrations necessary")
		return nil
	}

	limiter := rate.NewLimiter(rate.Limit(*migrationQPSLimit), 1)
	db, err := p.leaser.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: keys.MinByte,
		UpperBound: keys.MaxByte,
	})
	if err != nil {
		return err
	}
	defer iter.Close()

	minVersion, maxVersion := p.minAndMaxDatabaseVersions()
	migrationStart := time.Now()
	keysSeen := 0
	keysMigrated := 0
	lastStatusUpdate := time.Now()

	for iter.First(); iter.Valid(); iter.Next() {
		if bytes.HasPrefix(iter.Key(), SystemKeyPrefix) {
			continue
		}
		keysSeen += 1

		select {
		case <-quitChan:
			return nil
		default:
		}

		if time.Since(lastStatusUpdate) > 10*time.Second {
			log.Infof("Pebble Cache [%s]: data migration progress: saw %d keys, migrated %d to version: %d in %s. Current key: %q", p.name, keysSeen, keysMigrated, maxVersion, time.Since(migrationStart), string(iter.Key()))
			lastStatusUpdate = time.Now()
		}
		var key filestore.PebbleKey
		version, err := key.FromBytes(iter.Key())
		if err != nil {
			return err
		}
		oldVersion := version
		valBytes := iter.Value()

		for _, migrator := range p.migrators {
			// If this key was already migrated, skip this migrator.
			if version >= migrator.ToVersion() {
				continue
			}

			// If this key does not match this migrator's
			// "FromVersion", then the migrators that should have
			// run before this one did not, and something is wrong.
			// Bail out.
			if version != migrator.FromVersion() {
				return status.FailedPreconditionErrorf("Migrator %+v cannot migrate key from version %d", migrator, version)
			}

			version = migrator.ToVersion()
		}
		if version == oldVersion {
			continue
		}
		keysMigrated += 1

		if version > maxVersion {
			maxVersion = version
		}
		if version < minVersion {
			minVersion = version
		}

		moveKey := func() error {
			keyBytes, err := key.Bytes(version)
			if err != nil {
				return err
			}
			// Don't do anything if the key is already gone, it could have been
			// already deleted by eviction.
			_, closer, err := db.Get(iter.Key())
			if err == pebble.ErrNotFound {
				return nil
			}
			if err != nil {
				return status.UnknownErrorf("could not read key to be migrated: %s", err)
			}
			_ = closer.Close()

			_ = limiter.Wait(p.env.GetServerContext())

			if err := db.Set(keyBytes, valBytes, pebble.NoSync); err != nil {
				return status.UnknownErrorf("could not write migrated key: %s", err)
			}
			if err := db.Delete(iter.Key(), pebble.NoSync); err != nil {
				return status.UnknownErrorf("could not write migrated key: %s", err)
			}
			return nil
		}

		unlockFn := p.locker.Lock(key.LockID())
		err = moveKey()
		unlockFn()

		if err != nil {
			return err
		}

	}

	if p.activeDatabaseVersion() < minVersion {
		minVersion = p.activeDatabaseVersion()
	}
	if p.activeDatabaseVersion() > maxVersion {
		maxVersion = p.activeDatabaseVersion()
	}

	log.Infof("Pebble Cache [%s]: data migration complete: migrated %d keys to version: %d", p.name, keysMigrated, maxVersion)
	return p.updateDatabaseVersions(minVersion, maxVersion)
}

func (p *PebbleCache) processAccessTimeUpdates(quitChan chan struct{}) error {
	for {
		select {
		case accessTimeUpdate := <-p.accesses:
			if err := p.updateAtime(accessTimeUpdate); err != nil {
				log.Warningf("[%s] Error updating atime: %s", p.name, err)
			}
		case <-quitChan:
			// Drain any updates in the queue before exiting.
			for {
				select {
				case u := <-p.accesses:
					if err := p.updateAtime(u); err != nil {
						log.Warningf("[%s] Error updating atime: %s", p.name, err)
					}
				default:
					return nil
				}
			}
		}
	}
}

func (p *PebbleCache) processSizeUpdates() {
	evictors := make(map[string]*partitionEvictor, 0)
	p.statusMu.Lock()
	for _, pe := range p.evictors {
		evictors[pe.part.ID] = pe
	}
	p.statusMu.Unlock()

	for edit := range p.edits {
		e := evictors[edit.partID]
		e.updateSize(edit.cacheType, edit.lastModifyUsec, edit.groupID, edit.delta)
	}
}

func (p *PebbleCache) deleteOrphanedFiles(quitChan chan struct{}) error {
	db, err := p.leaser.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	const sep = "/"
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: keys.MinByte,
		UpperBound: keys.MaxByte,
	})
	if err != nil {
		return err
	}
	defer iter.Close()

	orphanCount := 0
	walkFn := func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}

		// Check if we're shutting down; exit if so.
		select {
		case <-quitChan:
			return status.CanceledErrorf("cache shutting down")
		default:
		}

		relPath, err := filepath.Rel(p.blobDirectory, path)
		if err != nil {
			return err
		}
		parts := strings.Split(relPath, sep)
		if len(parts) < 3 {
			log.Warningf("[%s] Skipping orphaned file: %q", p.name, path)
			return nil
		}
		prefixIndex := len(parts) - 2
		// Remove the second to last element which is the 4-char hash prefix.
		parts = append(parts[:prefixIndex], parts[prefixIndex+1:]...)

		var key filestore.PebbleKey
		if _, err := key.FromBytes([]byte(strings.Join(parts, sep))); err != nil {
			return err
		}

		unlockFn := p.locker.RLock(key.LockID())
		md := sgpb.FileMetadataFromVTPool()
		err = p.lookupFileMetadata(p.env.GetServerContext(), db, key, md)
		md.ReturnToVTPool()
		unlockFn()

		if status.IsNotFoundError(err) {
			if *orphanDeleteDryRun {
				fi, err := d.Info()
				if err != nil {
					return err
				}
				log.Infof("[%s] Would delete orphaned file: %s (last modified: %s) which is not in cache", p.name, path, fi.ModTime())
			} else {
				if err := os.Remove(path); err == nil {
					log.Infof("[%s] Removed orphaned file: %q", p.name, path)
				}
			}
			orphanCount += 1
		}

		if orphanCount%1000 == 0 && orphanCount != 0 {
			log.Infof("[%s] Removed %d orphans", p.name, orphanCount)
		}
		return nil
	}
	if err := filepath.WalkDir(p.blobDirectory, walkFn); err != nil {
		alert.UnexpectedEvent("pebble_cache_error_deleting_orphans", "err [%s]: %s", p.name, err)
	}
	log.Infof("Pebble Cache [%s]: deleteOrphanedFiles removed %d files", p.name, orphanCount)
	close(p.orphanedFilesDone)
	return nil
}

func (p *PebbleCache) backgroundRepair(quitChan chan struct{}) error {
	fixMissingFiles := *scanForMissingFiles

	for {
		// Nothing to do?
		if !fixMissingFiles {
			return nil
		}

		opts := &repairOpts{
			deleteEntriesWithMissingFiles: fixMissingFiles,
		}
		err := p.backgroundRepairIteration(quitChan, opts)
		if err != nil {
			log.Warningf("Pebble Cache [%s]: backgroundRepairIteration failed: %s", p.name, err)
		} else {
			if fixMissingFiles {
				close(p.brokenFilesDone)
				fixMissingFiles = false
			}
		}

		select {
		case <-quitChan:
			return nil
		case <-time.After(*backgroundRepairFrequency):
			// continue with for loop
		}
	}
}

type repairOpts struct {
	deleteEntriesWithMissingFiles bool
}

func (p *PebbleCache) backgroundRepairPartition(db pebble.IPebbleDB, evictor *partitionEvictor, quitChan chan struct{}, opts *repairOpts) {
	partitionID := evictor.part.ID
	log.Infof("Pebble Cache [%s]: backgroundRepair starting for partition %q", p.name, partitionID)

	keyPrefix := []byte(fmt.Sprintf("%s/%s", evictor.partitionKeyPrefix(), filestore.GroupIDPrefix))
	if opts.deleteEntriesWithMissingFiles {
		keyPrefix = []byte(evictor.partitionKeyPrefix() + "/")
	}
	lowerBound, upperBound := keys.Range(keyPrefix)

	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: lowerBound,
		UpperBound: upperBound,
	})
	if err != nil {
		log.Errorf("Error creating pebble iter: %s", err)
		return
	}
	// We update the iter variable later on, so we need to wrap the Close call
	// in a func to operate on the correct iterator instance.
	defer func() {
		iter.Close()
	}()

	pr := message.NewPrinter(language.English)
	fileMetadata := sgpb.FileMetadataFromVTPool()
	defer fileMetadata.ReturnToVTPool()

	modLim := rate.NewLimiter(rate.Limit(*backgroundRepairQPSLimit), 1)
	lastUpdate := time.Now()
	totalCount := 0
	missingFiles := 0
	oldACEntries := 0
	oldACEntriesBytes := int64(0)
	uncompressedCount := 0
	uncompressedBytes := int64(0)
	for iter.First(); iter.Valid(); iter.Next() {
		// Check if we're shutting down; exit if so.
		select {
		case <-quitChan:
			return
		default:
		}

		// Create a new iterator once in a while to avoid holding on to sstables
		// for too long.
		if totalCount != 0 && totalCount%1_000_000 == 0 {
			k := make([]byte, len(iter.Key()))
			copy(k, iter.Key())
			newIter, err := db.NewIter(&pebble.IterOptions{
				LowerBound: k,
				UpperBound: upperBound,
			})
			if err != nil {
				break
			}
			iter.Close()
			if !newIter.First() {
				break
			}
			iter = newIter
		}

		if bytes.HasPrefix(iter.Key(), SystemKeyPrefix) {
			continue
		}

		if time.Since(lastUpdate) > 1*time.Minute {
			log.Infof("Pebble Cache [%s]: backgroundRepair for %q in progress, scanned %s keys, fixed %d missing files, deleted %s old AC entries consuming %s", p.name, partitionID, pr.Sprint(totalCount), missingFiles, pr.Sprint(oldACEntries), units.BytesSize(float64(oldACEntriesBytes)))
			lastUpdate = time.Now()
		}

		totalCount++

		// Attempt a read -- if the file is unreadable; update the metadata.
		keyBytes := iter.Key()
		var key filestore.PebbleKey
		_, err := key.FromBytes(keyBytes)
		if err != nil {
			log.Errorf("[%s] Error parsing key: %s", p.name, err)
			continue
		}

		if err := proto.Unmarshal(iter.Value(), fileMetadata); err != nil {
			log.Errorf("[%s] Error unmarshaling metadata when scanning for broken files: %s", p.name, err)
			continue
		}

		removedEntry := false
		if opts.deleteEntriesWithMissingFiles {
			_, err := p.fileStorer.NewReader(p.env.GetServerContext(), p.blobDirectory, fileMetadata.GetStorageMetadata(), 0, 0)
			if err != nil {
				_ = modLim.Wait(p.env.GetServerContext())

				unlockFn := p.locker.Lock(key.LockID())
				removed := p.handleMetadataMismatch(p.env.GetServerContext(), err, key, fileMetadata)
				unlockFn()

				if removed {
					missingFiles += 1
					removedEntry = true
				}
			}
		}

		if !removedEntry && fileMetadata.GetFileRecord().GetCompressor() == repb.Compressor_IDENTITY {
			uncompressedCount++
			uncompressedBytes += fileMetadata.GetStoredSizeBytes()
		}

		fileMetadata.ResetVT()
	}
	log.Infof("Pebble Cache [%s]: backgroundRepair for %q scanned %s records (%s uncompressed entries remaining using %s bytes [%s])", p.name, partitionID, pr.Sprint(totalCount), pr.Sprint(uncompressedCount), pr.Sprint(uncompressedBytes), units.BytesSize(float64(uncompressedBytes)))
	if opts.deleteEntriesWithMissingFiles {
		log.Infof("Pebble Cache [%s]: backgroundRepair for %q deleted %d keys with missing files", p.name, partitionID, missingFiles)
	}
}

func (p *PebbleCache) backgroundRepairIteration(quitChan chan struct{}, opts *repairOpts) error {
	log.Infof("Pebble Cache [%s]: backgroundRepairIteration starting", p.name)

	db, err := p.leaser.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	evictors := make([]*partitionEvictor, len(p.evictors))
	p.statusMu.Lock()
	copy(evictors, p.evictors)
	p.statusMu.Unlock()

	for _, e := range evictors {
		p.backgroundRepairPartition(db, e, quitChan, opts)
	}

	log.Infof("Pebble Cache [%s]: backgroundRepairIteration finished", p.name)

	return nil
}

func computeEstimatedSizeByGroup(sizeByGroup map[string]int64, totalSizeBytes int64) map[string]int64 {
	out := make(map[string]int64, len(sizeByGroup))
	totalSampledSize := int64(0)
	for _, s := range sizeByGroup {
		totalSampledSize += s
	}
	totalSampledSize = max(1, totalSampledSize)
	sampleScalingFactor := float64(totalSizeBytes) / float64(totalSampledSize)
	for k, v := range sizeByGroup {
		out[k] = int64(float64(v) * sampleScalingFactor)
	}
	return out
}

func (p *PebbleCache) Statusz(ctx context.Context) string {
	db, err := p.leaser.DB()
	if err != nil {
		return ""
	}
	defer db.Close()

	p.statusMu.Lock()
	evictors := p.evictors
	p.statusMu.Unlock()

	var buf strings.Builder
	buf.WriteString("<pre>")
	buf.WriteString(db.Metrics().String())
	writeStalls, stallDuration := p.metricsCollector.WriteStallStats()
	diskSlows, diskStalls := p.metricsCollector.DiskStallStats()
	buf.WriteString(fmt.Sprintf("Write stalls: %d, total stall duration: %s\n", writeStalls, stallDuration))
	buf.WriteString(fmt.Sprintf("Disk slow count: %d, disk stall count: %d\n", diskSlows, diskStalls))

	diskEstimateBytes, err := db.EstimateDiskUsage(keys.MinByte, keys.MaxByte)
	if err == nil {
		buf.WriteString(fmt.Sprintf("Estimated pebble DB disk usage: %d bytes\n", diskEstimateBytes))
	}
	var totalSizeBytes, totalCASCount, totalACCount, totalSampledSize int64
	sampledSizeByGroup := make(map[string]int64)
	for _, e := range evictors {
		sizeBytes, sbg, casCount, acCount := e.Counts()
		for g, s := range sbg {
			sampledSizeByGroup[g] += s
			totalSampledSize += s
		}
		totalSizeBytes += sizeBytes
		totalCASCount += casCount
		totalACCount += acCount
	}
	estimatedSizeByGroup := computeEstimatedSizeByGroup(sampledSizeByGroup, totalSizeBytes)
	minVersion, maxVersion := p.minAndMaxDatabaseVersions()
	buf.WriteString(fmt.Sprintf("Min DB version: %d, Max DB version: %d, Active version: %d\n", minVersion, maxVersion, p.activeDatabaseVersion()))
	buf.WriteString(fmt.Sprintf("[All Partitions] Total Size: %d bytes\n", totalSizeBytes))
	buf.WriteString(fmt.Sprintf("[All Partitions] CAS total: %d items\n", totalCASCount))
	buf.WriteString(fmt.Sprintf("[All Partitions] AC total: %d items\n", totalACCount))
	if len(estimatedSizeByGroup) > 0 {
		sortedKeys := slices.Sorted(maps.Keys(estimatedSizeByGroup))
		buf.WriteString("\n[All partitions] Approximate size by group:\n")
		for _, g := range sortedKeys {
			if s, ok := estimatedSizeByGroup[g]; ok {
				buf.WriteString(fmt.Sprintf("  %s: %d bytes\n", g, s))
			}
		}
		buf.WriteString(fmt.Sprintf("  Total size of sampled files: %d bytes\n", totalSampledSize))
	}

	buf.WriteString("</pre>")
	for _, e := range evictors {
		buf.WriteString(e.Statusz(ctx))
	}
	return buf.String()
}

func (p *PebbleCache) userGroupID(ctx context.Context) string {
	user, err := p.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return interfaces.AuthAnonymousUser
	}
	return user.GetGroupID()
}

func (p *PebbleCache) lookupPartitionID(remoteInstanceName, groupID string) string {
	for _, pm := range p.partitionMappings {
		// If the partition mapping doesn't have a group ID set, any group can
		// write to it as long as the prefix matches.
		if (pm.GroupID == "" || pm.GroupID == groupID) && strings.HasPrefix(remoteInstanceName, pm.Prefix) {
			return pm.PartitionID
		}
	}
	return DefaultPartitionID
}

// activeEncryption selects the key metadata for file records and encryptors so
// that a write uses the same key for both. It returns nil if encryption is disabled.
func (p *PebbleCache) activeEncryption(ctx context.Context) (*sgpb.EncryptionMetadata, error) {
	if !authutil.EncryptionEnabled(ctx, p.env.GetAuthenticator()) {
		return nil, nil
	}
	if p.env.GetCrypter() == nil {
		return nil, status.FailedPreconditionError("encryption requested, but crypter not available")
	}
	ak, err := p.env.GetCrypter().ActiveKey(ctx)
	if err != nil {
		return nil, status.UnavailableErrorf("encryption key not available: %s", err)
	}
	return ak, nil
}

func (p *PebbleCache) makeFileRecord(groupID string, encryptionMetadata *sgpb.EncryptionMetadata, rn *rspb.ResourceName) (*sgpb.FileRecord, error) {
	digestFunction := rn.GetDigestFunction()
	if digestFunction == repb.DigestFunction_UNKNOWN {
		digestFunction = repb.DigestFunction_SHA256
	}
	if err := digest.Validate(rn.GetDigest(), digestFunction); err != nil {
		return nil, err
	}

	var encryption *sgpb.Encryption
	if encryptionMetadata != nil {
		encryption = &sgpb.Encryption{KeyId: encryptionMetadata.GetEncryptionKeyId()}
	}
	return &sgpb.FileRecord{
		Isolation: &sgpb.Isolation{
			CacheType:          rn.GetCacheType(),
			RemoteInstanceName: rn.GetInstanceName(),
			PartitionId:        p.lookupPartitionID(rn.GetInstanceName(), groupID),
			GroupId:            groupID,
		},
		Digest:         rn.GetDigest(),
		DigestFunction: digestFunction,
		Compressor:     rn.GetCompressor(),
		Encryption:     encryption,
	}, nil
}

func (p *PebbleCache) lookupFileMetadataAndVersion(ctx context.Context, db pebble.IPebbleDB, key filestore.PebbleKey, fileMetadata *sgpb.FileMetadata) (filestore.PebbleKeyVersion, error) {
	var lastErr error
	for minVersion, version := p.minAndMaxDatabaseVersions(); version >= minVersion; version-- {
		if ctx.Err() != nil {
			return -1, ctx.Err()
		}
		keyBytes, err := key.Bytes(version)
		if err != nil {
			return -1, err
		}
		lastErr = pebble.GetProto(db, keyBytes, fileMetadata)
		if lastErr == nil {
			return version, nil
		}
		fileMetadata.ResetVT()
	}
	return -1, lastErr
}

func (p *PebbleCache) lookupFileMetadata(ctx context.Context, db pebble.IPebbleDB, key filestore.PebbleKey, fileMetadata *sgpb.FileMetadata) error {
	_, err := p.lookupFileMetadataAndVersion(ctx, db, key, fileMetadata)
	return err
}

func (p *PebbleCache) handleMetadataMismatch(ctx context.Context, causeErr error, key filestore.PebbleKey, fileMetadata *sgpb.FileMetadata) bool {
	if !status.IsNotFoundError(causeErr) && !os.IsNotExist(causeErr) {
		return false
	}
	if fileMetadata.GetStorageMetadata().GetFileMetadata() != nil || fileMetadata.GetStorageMetadata().GetGcsMetadata() != nil {
		err := p.deleteMetadataOnly(ctx, key)
		if err != nil && status.IsNotFoundError(err) {
			return false
		}
		log.Warningf("[%s] Metadata record %q was found but file (%+v) not found in storage: %s", p.name, key.String(), fileMetadata, causeErr)
		if err != nil {
			log.Warningf("[%s] Error deleting metadata: %s", p.name, err)
			return false
		}
		return true
	}
	return false
}

func (p *PebbleCache) Contains(ctx context.Context, r *rspb.ResourceName) (bool, error) {
	missing, err := p.FindMissing(findmissing.ContextWithPurpose(ctx, repb.FindMissingBlobsRequest_CONTAINS), []*rspb.ResourceName{r})
	if err != nil {
		return false, err
	}
	return len(missing) == 0, nil
}

func (p *PebbleCache) Metadata(ctx context.Context, r *rspb.ResourceName) (*interfaces.CacheMetadata, error) {
	db, err := p.leaser.DB()
	if err != nil {
		return nil, err
	}
	defer db.Close()

	encryption, err := p.activeEncryption(ctx)
	if err != nil {
		return nil, err
	}
	fileRecord, err := p.makeFileRecord(p.userGroupID(ctx), encryption, r)
	if err != nil {
		return nil, err
	}
	key, err := p.fileStorer.PebbleKey(fileRecord)
	if err != nil {
		return nil, err
	}

	unlockFn := p.locker.RLock(key.LockID())
	defer unlockFn()

	md := sgpb.FileMetadataFromVTPool()
	defer md.ReturnToVTPool()
	err = p.lookupFileMetadata(ctx, db, key, md)
	if err != nil {
		return nil, err
	}

	return &interfaces.CacheMetadata{
		StoredSizeBytes:    md.GetStoredSizeBytes(),
		DigestSizeBytes:    md.GetFileRecord().GetDigest().GetSizeBytes(),
		LastModifyTimeUsec: md.GetLastModifyUsec(),
		LastAccessTimeUsec: md.GetLastAccessUsec(),
	}, nil
}

func (p *PebbleCache) FindMissing(ctx context.Context, resources []*rspb.ResourceName) ([]*repb.Digest, error) {
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	if spn.IsRecording() {
		spn.SetAttributes(attribute.Int("num_resources", len(resources)))
	}
	db, err := p.leaser.DB()
	if err != nil {
		return nil, err
	}
	defer db.Close()

	p.metrics.findMissingDigestCount.Add(float64(len(resources)))

	groupID := p.userGroupID(ctx)
	encryption, err := p.activeEncryption(ctx)
	if err != nil {
		return nil, err
	}
	var missing []*repb.Digest
	for _, r := range resources {
		err = p.findMissing(ctx, db, groupID, encryption, r)
		if err != nil {
			missing = append(missing, r.GetDigest())
		}
	}

	if len(resources) > 0 {
		purposeLabel := findmissing.PurposeFromContext(ctx).String()
		if present := len(resources) - len(missing); present > 0 {
			metrics.PebbleCacheFindMissingBlobStatusCount.
				WithLabelValues(p.name, purposeLabel, metrics.PresentStatusLabel).
				Add(float64(present))
		}
		if len(missing) > 0 {
			metrics.PebbleCacheFindMissingBlobStatusCount.
				WithLabelValues(p.name, purposeLabel, metrics.AbsentStatusLabel).
				Add(float64(len(missing)))
		}
	}
	return missing, nil
}

func (p *PebbleCache) findMissing(ctx context.Context, db pebble.IPebbleDB, groupID string, encryption *sgpb.EncryptionMetadata, r *rspb.ResourceName) error {
	fileRecord, err := p.makeFileRecord(groupID, encryption, r)
	if err != nil {
		return err
	}
	key, err := p.fileStorer.PebbleKey(fileRecord)
	if err != nil {
		return err
	}

	// Avoid expensive pebble op if key is in the presence cache.
	// We don't update the atime on hit because we expect the cache TTL to be
	// configured below the atime update threshold.
	if p.presence.Contains(key) {
		return nil
	}

	unlockFn := p.locker.RLock(key.LockID())
	defer unlockFn()

	buf, closer, err := p.lookupFileMetadataBytes(db, key)
	if err != nil {
		return err
	}
	defer closer.Close()

	var md sgpb.FileMetadataFindMissingView
	if err := md.UnmarshalWire(buf); err != nil {
		return status.InternalErrorf("error parsing value for %q: %s", key, err)
	}

	// If this object is somehow stored as a zero-length file, pretend it
	// does not exist.
	if md.StoredSizeBytes == 0 {
		log.Infof("Ignoring zero-length file. Key: %q, md: %+v", key, md)
		return status.NotFoundError("object not found (zero-length)")
	}
	// If this is a GCS object, ensure the custom time is relatively recent
	// so that we avoid saying something exists when it's been deleted by
	// a GCS lifecycle rule.
	if md.StorageMetadata.HasGcsMetadata {
		if gcsutil.CustomTimeIsPastTTL(p.clock, md.StorageMetadata.GcsMetadata.LastCustomTimeUsec, p.gcsTTLDays) {
			return status.NotFoundError("backing object may have expired")
		}
	}

	p.presence.Add(key)

	p.sendAtimeUpdate(ctx, key, md.LastAccessUsec)
	return nil
}

// lookupFileMetadataBytes is lookupFileMetadataAndVersion, except that it
// returns the serialized FileMetadata value as stored instead of
// unmarshalling it. The returned buffer is only valid until the returned
// closer is closed; on success the caller must close it.
func (p *PebbleCache) lookupFileMetadataBytes(db pebble.IPebbleDB, key filestore.PebbleKey) ([]byte, io.Closer, error) {
	var lastErr error
	for minVersion, version := p.minAndMaxDatabaseVersions(); version >= minVersion; version-- {
		keyBytes, err := key.Bytes(version)
		if err != nil {
			return nil, nil, err
		}
		buf, closer, err := db.Get(keyBytes)
		if err != nil {
			if err == pebble.ErrNotFound {
				err = status.NotFoundErrorf("key %q not found", keyBytes)
			}
			lastErr = err
			continue
		}
		if len(buf) == 0 {
			closer.Close()
			lastErr = status.NotFoundErrorf("key %q not found (empty value)", keyBytes)
			continue
		}
		return buf, closer, nil
	}
	// Should never happen.
	if lastErr == nil {
		return nil, nil, status.NotFoundErrorf("key %q not found (no version available)", key.String())
	}
	return nil, nil, lastErr
}

// readBufSize returns the buffer size to allocate to hold the full contents
// of r, whose stored metadata is md.
func (p *PebbleCache) readBufSize(r *rspb.ResourceName, md *sgpb.FileMetadata, reader io.Reader) int64 {
	// If the requested compression matches the stored compression, the data is
	// returned as stored, so the stored size from the file metadata is the
	// right buffer size. Otherwise the data is compressed or decompressed while
	// reading, so fall back to estimating.
	var bufSize int64
	if r.GetCompressor() == md.GetFileRecord().GetCompressor() {
		bufSize = min(md.GetStoredSizeBytes(), maxReadBufferSize)
	} else {
		bufSize = int64(digest.SafeBufferSize(r, maxReadBufferSize))
	}
	// WriteTo allows copying without a second read to get EOF. Without that
	// bytes.Buffer.ReadFrom will allocate an extra bytes.MinRead unless we
	// oversize it. *os.File advertises WriterTo (for sendfile support), but
	// writing to a bytes.Buffer it falls back to bytes.Buffer.ReadFrom, which
	// also needs the extra room.
	_, isFile := reader.(*os.File)
	_, isWriterTo := reader.(io.WriterTo)
	if isFile || !isWriterTo {
		bufSize += bytes.MinRead
	}
	return bufSize
}

func (p *PebbleCache) Get(ctx context.Context, r *rspb.ResourceName) ([]byte, error) {
	b, _, err := p.GetWithMetadata(ctx, r)
	return b, err
}

func (p *PebbleCache) GetWithMetadata(ctx context.Context, r *rspb.ResourceName) ([]byte, *interfaces.CacheMetadata, error) {
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	if spn.IsRecording() {
		spn.SetAttributes(
			attribute.String("digest_hash", r.GetDigest().GetHash()),
			attribute.Int64("digest_size", r.GetDigest().GetSizeBytes()))
	}
	db, err := p.leaser.DB()
	if err != nil {
		return nil, nil, err
	}
	defer db.Close()

	encryption, err := p.activeEncryption(ctx)
	if err != nil {
		return nil, nil, err
	}
	rc, md, err := p.reader(ctx, db, p.userGroupID(ctx), encryption, r, 0, 0)
	if err != nil {
		return nil, nil, err
	}
	defer rc.Close()
	buf := bytes.NewBuffer(make([]byte, 0, p.readBufSize(r, md, rc)))
	_, err = io.Copy(buf, rc)
	if err != nil {
		return nil, nil, err
	}
	return buf.Bytes(), &interfaces.CacheMetadata{
		StoredSizeBytes:    md.GetStoredSizeBytes(),
		DigestSizeBytes:    md.GetFileRecord().GetDigest().GetSizeBytes(),
		LastModifyTimeUsec: md.GetLastModifyUsec(),
		LastAccessTimeUsec: md.GetLastAccessUsec(),
	}, err
}

func (p *PebbleCache) GetMulti(ctx context.Context, resources []*rspb.ResourceName) (map[*repb.Digest][]byte, error) {
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	if spn.IsRecording() {
		spn.SetAttributes(attribute.Int("num_resources", len(resources)))
	}
	db, err := p.leaser.DB()
	if err != nil {
		return nil, err
	}
	defer db.Close()

	groupID := p.userGroupID(ctx)
	encryption, err := p.activeEncryption(ctx)
	if err != nil {
		return nil, err
	}

	var next atomic.Int64
	var mu sync.Mutex
	foundMap := make(map[*repb.Digest][]byte, len(resources))
	handleBatch := func() error {
		for {
			i := int(next.Add(1)) - 1
			if i >= len(resources) {
				return nil
			}
			r := resources[i]
			rc, md, err := p.reader(ctx, db, groupID, encryption, r, 0, 0)
			if err != nil {
				if status.IsNotFoundError(err) || os.IsNotExist(err) {
					continue
				}
				return err
			}
			buf := bytes.NewBuffer(make([]byte, 0, p.readBufSize(r, md, rc)))
			_, copyErr := io.Copy(buf, rc)
			closeErr := rc.Close()
			if err := ctx.Err(); err != nil {
				return err
			}
			if copyErr != nil {
				log.CtxWarningf(ctx, "[%s] GetMulti encountered error when copying %s: %s", p.name, r.GetDigest().GetHash(), copyErr)
				continue
			}
			if closeErr != nil {
				log.CtxWarningf(ctx, "[%s] GetMulti cannot close reader when copying %s: %s", p.name, r.GetDigest().GetHash(), closeErr)
				continue
			}
			mu.Lock()
			foundMap[r.GetDigest()] = buf.Bytes()
			mu.Unlock()
		}
	}

	// Inline resources don't need 1 goroutine per resource. sqrt(inline count)
	// goroutines seems to be fastest.
	inlineResources := 0
	for _, rn := range resources {
		if rn.GetDigest().GetSizeBytes() < p.maxInlineFileSizeBytes {
			inlineResources++
		}
	}
	// Add 1 goroutine per non-inline resource, since they can be slow.
	maxGoroutines := min(10, int(math.Sqrt(float64(inlineResources)))+(len(resources)-inlineResources))
	if maxGoroutines <= 1 {
		// Don't start goroutines if we don't have to.
		if err := handleBatch(); err != nil {
			return nil, err
		}
		return foundMap, nil
	}

	// Make sure to set the ctx used inside handleBatch (don't shadow it).
	var eg *errgroup.Group
	eg, ctx = errgroup.WithContext(ctx)
	for range maxGoroutines {
		eg.Go(handleBatch)
	}
	if err := eg.Wait(); err != nil {
		return nil, err
	}
	return foundMap, nil
}

func (p *PebbleCache) ReadReference(ctx context.Context, r *rspb.ResourceName) (*refpb.Reference, error) {
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()

	if p.gcsBlobstore == nil {
		return nil, status.FailedPreconditionError("pebble cache is not backed by shared storage; cannot dereference")
	}

	db, err := p.leaser.DB()
	if err != nil {
		return nil, err
	}
	defer db.Close()

	encryption, err := p.activeEncryption(ctx)
	if err != nil {
		return nil, err
	}
	fileRecord, err := p.makeFileRecord(p.userGroupID(ctx), encryption, r)
	if err != nil {
		return nil, err
	}
	key, err := p.fileStorer.PebbleKey(fileRecord)
	if err != nil {
		return nil, err
	}

	unlockFn := p.locker.RLock(key.LockID())
	// The metadata is handed to the caller, so don't use mem pooling here.
	md := &sgpb.FileMetadata{}
	err = p.lookupFileMetadata(ctx, db, key, md)
	unlockFn()
	if err != nil {
		return nil, err
	}

	// If this object is somehow stored as a zero-length file, pretend it
	// does not exist.
	if md.StoredSizeBytes == 0 {
		log.Infof("Ignoring zero-length file. Key: %q, md: %+v", key, md)
		return nil, status.NotFoundError("object not found (zero-length)")
	}
	gcsMetadata := md.GetStorageMetadata().GetGcsMetadata()
	if gcsMetadata == nil {
		return nil, status.NotFoundErrorf("resource %q is not stored in shared storage", key.String())
	}
	// If the custom time is stale the object may already have been deleted by
	// a GCS lifecycle rule; don't hand out a reference to it. This matches
	// the behavior of the Reader() and Contains()/FindMissing() paths.
	if gcsutil.ObjectIsPastTTL(p.clock, gcsMetadata, p.gcsTTLDays) {
		return nil, status.NotFoundError("backing object may have expired")
	}

	// Handing out a reference is a read: bump the atime (which also refreshes
	// the GCS custom time) so the object is not evicted out from under the
	// peer that resolves this reference.
	p.sendAtimeUpdate(ctx, key, md.GetLastAccessUsec())

	return p.newReference(md), nil
}

func (p *PebbleCache) newReference(md *sgpb.FileMetadata) *refpb.Reference {
	fr := md.GetFileRecord()
	ref := &refpb.Reference{
		Metadata: md,
		Resource: &rspb.ResourceName{
			Digest:         fr.GetDigest().CloneVT(),
			InstanceName:   fr.GetIsolation().GetRemoteInstanceName(),
			Compressor:     fr.GetCompressor(),
			CacheType:      fr.GetIsolation().GetCacheType(),
			DigestFunction: fr.GetDigestFunction(),
		},
		StoredSizeBytes: md.GetStoredSizeBytes(),
	}
	if em := md.GetEncryptionMetadata(); em != nil {
		ref.Encryption = &refpb.EncryptionInfo{
			KeyId:   em.GetEncryptionKeyId(),
			Version: em.GetVersion(),
		}
	}
	if gcs := md.GetStorageMetadata().GetGcsMetadata(); gcs != nil {
		ref.Gcs = &refpb.GCSLocation{
			Bucket:             p.gcsBucket,
			BlobName:           gcs.GetBlobName(),
			LastCustomTimeUsec: gcs.GetLastCustomTimeUsec(),
			Shared:             gcs.GetShared(),
		}
	}
	return ref
}

type referenceWriter struct {
	referencer func(md *sgpb.FileMetadata) *refpb.Reference
	wc         interfaces.CommittedWriteCloser
	md         *sgpb.FileMetadata
}

func (w *referenceWriter) Write(p []byte) (int, error) {
	return w.wc.Write(p)
}

func (w *referenceWriter) Close() error {
	return w.wc.Close()
}

func (w *referenceWriter) Commit() (*refpb.Reference, error) {
	if err := w.wc.Commit(); err != nil {
		return nil, err
	}
	return w.referencer(w.md), nil
}

func (p *PebbleCache) IsReferenceable(ctx context.Context, r *rspb.ResourceName) bool {
	return p.gcsBlobstore != nil && p.storesInGCS(r.GetDigest().GetSizeBytes())
}

func (p *PebbleCache) CreateReference(ctx context.Context, r *rspb.ResourceName) (interfaces.ReferenceWriter, error) {
	if p.gcsBlobstore == nil {
		return nil, status.FailedPreconditionError("pebble cache is not backed by shared storage; cannot create references")
	}
	if !p.storesInGCS(r.GetDigest().GetSizeBytes()) {
		return nil, status.NotFoundErrorf("resource %s is too small for shared storage", r.GetDigest().GetHash())
	}

	r, shouldCompress := p.autoZstdResource(r)
	encryption, err := p.activeEncryption(ctx)
	if err != nil {
		return nil, err
	}
	fileRecord, err := p.makeFileRecord(p.userGroupID(ctx), encryption, r)
	if err != nil {
		return nil, err
	}
	bw, err := p.blobWriter(ctx, fileRecord)
	if err != nil {
		return nil, err
	}

	// Commit only captures the blob's metadata instead of registering it in
	// this cache.
	rw := &referenceWriter{referencer: p.newReference}
	wc, err := p.wrapWriter(ctx, fileRecord, bw, shouldCompress, encryption, nil, func(md *sgpb.FileMetadata) error {
		rw.md = md
		return nil
	})
	if err != nil {
		return nil, err
	}
	rw.wc = wc
	return rw, nil
}

func validateReference(ref *refpb.Reference) error {
	sm := ref.GetMetadata().GetStorageMetadata()
	if sm.GetGcsMetadata().GetBlobName() == "" {
		return status.InvalidArgumentError("malformed reference (empty blob name)")
	}
	if sm.GetFileMetadata() != nil || sm.GetInlineMetadata() != nil {
		return status.InvalidArgumentError("malformed reference (non-GCS storage metadata)")
	}
	return nil
}

func (p *PebbleCache) Dereference(ctx context.Context, ref *refpb.Reference, r *rspb.ResourceName, offset, limit int64) (io.ReadCloser, error) {
	if p.gcsBlobstore == nil {
		return nil, status.FailedPreconditionError("pebble cache is not backed by shared storage; cannot dereference")
	}
	if err := validateReference(ref); err != nil {
		return nil, err
	}
	md := ref.GetMetadata()
	if err := p.checkFileMetadata(md); err != nil {
		return nil, err
	}
	rc, err := p.readerForMetadata(ctx, r, md, offset, limit)
	if err != nil && (status.IsNotFoundError(err) || os.IsNotExist(err)) {
		// This is the metadata mismatch that reader() heals by deleting the
		// metadata record, but the record backing this reference lives on the
		// peer that minted it, so it cannot be fixed from here.
		log.Warningf("[%s] Blob %q referenced by a peer was not found in shared storage; the referencing peer may have a dangling metadata record (md: %+v): %s", p.name, ref.GetMetadata().GetStorageMetadata().GetGcsMetadata().GetBlobName(), md, err)
	}
	return rc, err
}

func (p *PebbleCache) WriteReference(ctx context.Context, ref *refpb.Reference, r *rspb.ResourceName, mustClone bool) error {
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()

	if p.gcsBlobstore == nil {
		return status.FailedPreconditionError("pebble cache is not backed by shared storage; cannot write references")
	}
	if err := validateReference(ref); err != nil {
		return err
	}
	refMD := ref.GetMetadata()
	if err := p.checkFileMetadata(refMD); err != nil {
		return err
	}
	refDigest := refMD.GetFileRecord().GetDigest()
	if refDigest.GetHash() != r.GetDigest().GetHash() || refDigest.GetSizeBytes() != r.GetDigest().GetSizeBytes() {
		return status.InvalidArgumentErrorf("reference digest %s does not match written resource digest %s", digest.String(refDigest), digest.String(r.GetDigest()))
	}

	db, err := p.leaser.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	encryption, err := p.activeEncryption(ctx)
	if err != nil {
		return err
	}
	// Ensure the encryption key the blob was written with matches this cache's
	// current encryption key, to protect against edge cases around enabling or
	// disabling encryption , or rotating encryption keys.
	if refMD.GetEncryptionMetadata().GetEncryptionKeyId() != encryption.GetEncryptionKeyId() {
		return status.FailedPreconditionErrorf("reference encryption key %q does not match the active encryption key %q", refMD.GetEncryptionMetadata().GetEncryptionKeyId(), encryption.GetEncryptionKeyId())
	}
	fileRecord, err := p.makeFileRecord(p.userGroupID(ctx), encryption, r)
	if err != nil {
		return err
	}
	// The referenced blob keeps the encoding chosen by the cache that minted
	// the reference, which may differ from the compressor on the wire
	// resource.
	fileRecord.Compressor = refMD.GetFileRecord().GetCompressor()
	key, err := p.fileStorer.PebbleKey(fileRecord)
	if err != nil {
		return err
	}

	var storageMD *sgpb.StorageMetadata
	if mustClone {
		storageMD, err = p.fileStorer.CloneBlob(ctx, refMD.GetStorageMetadata().GetGcsMetadata(), fileRecord)
		p.recordGCSOperation("clone", fileRecord, err)
		if err != nil {
			return err
		}
	} else {
		storageMD = refMD.GetStorageMetadata().CloneVT()
	}

	now := p.clock.Now().UnixMicro()
	md := &sgpb.FileMetadata{
		FileRecord:         fileRecord,
		StorageMetadata:    storageMD,
		EncryptionMetadata: refMD.GetEncryptionMetadata().CloneVT(),
		StoredSizeBytes:    refMD.GetStoredSizeBytes(),
		LastAccessUsec:     now,
		LastModifyUsec:     now,
	}
	return p.writeMetadata(ctx, db, key, md)
}

func (p *PebbleCache) Set(ctx context.Context, r *rspb.ResourceName, data []byte) error {
	wc, err := p.Writer(ctx, r)
	if err != nil {
		return err
	}
	defer wc.Close()
	if _, err := wc.Write(data); err != nil {
		return err
	}
	return wc.Commit()
}

func (p *PebbleCache) SetMulti(ctx context.Context, kvs map[*rspb.ResourceName][]byte) error {
	for r, data := range kvs {
		if err := p.Set(ctx, r, data); err != nil {
			return err
		}
	}
	return nil
}

func (p *PebbleCache) sendSizeUpdate(partID string, cacheType rspb.CacheType, op sizeUpdateOp, md *sgpb.FileMetadata, key []byte) {
	delta := getSizeOnLocalDisk(key, md, p.includeMetadataSize)

	if op == deleteSizeOp {
		delta = -1 * delta
	}
	up := &sizeUpdate{
		partID:         partID,
		lastModifyUsec: md.GetLastModifyUsec(),
		groupID:        md.GetFileRecord().GetIsolation().GetGroupId(),
		cacheType:      cacheType,
		delta:          delta,
	}
	p.edits <- up
}

func (p *PebbleCache) sendAtimeUpdate(ctx context.Context, key filestore.PebbleKey, lastAccessUsec int64) {
	age := time.Since(time.UnixMicro(lastAccessUsec))

	p.metrics.atimeDeltaWhenRead.Observe(float64(age.Milliseconds()))

	if !olderThanThreshold(age, p.atimeUpdateThreshold) {
		return
	}

	skipRemoteUpdate := proxy_util.SkipRemoteAtimeUpdate(ctx)
	authHeaders := map[string][]string{}
	if p.atimeUpdater != nil && !skipRemoteUpdate {
		// Only copy auth headers if they will be used by an atime updater.
		authHeaders = authutil.GetAuthHeaders(ctx)
	}
	up := &accessTimeUpdate{
		key:              key,
		authHeaders:      authHeaders,
		skipRemoteUpdate: skipRemoteUpdate,
	}

	// If the atimeBufferSize is 0, non-blocking writes do not make sense,
	// so in that case just do a regular channel send. Otherwise; use a non-
	// blocking channel send.
	if p.atimeBufferSize == 0 {
		p.accesses <- up
	} else {
		select {
		case p.accesses <- up:
			return
		default:
			log.Warningf("[%s] Dropping atime update for %q", p.name, key.String())
		}
	}
}

// The key should be locked before calling this function.
func (p *PebbleCache) deleteMetadataOnly(ctx context.Context, key filestore.PebbleKey) error {
	db, err := p.leaser.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	// First, lookup the FileMetadata. If it's not found, we don't have the file.
	fileMetadata := sgpb.FileMetadataFromVTPool()
	defer fileMetadata.ReturnToVTPool()
	version, err := p.lookupFileMetadataAndVersion(ctx, db, key, fileMetadata)
	if err != nil {
		return err
	}

	fileMetadataKey, err := key.Bytes(version)
	if err != nil {
		return err
	}

	p.presence.Remove(key)
	if err := db.Delete(fileMetadataKey, pebble.NoSync); err != nil {
		return err
	}
	p.sendSizeUpdate(fileMetadata.GetFileRecord().GetIsolation().GetPartitionId(), key.CacheType(), deleteSizeOp, fileMetadata, fileMetadataKey)
	return nil
}

func (p *PebbleCache) deleteFileAndMetadata(ctx context.Context, key filestore.PebbleKey, version filestore.PebbleKeyVersion, md *sgpb.FileMetadata) error {
	db, err := p.leaser.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	keyBytes, err := key.Bytes(version)
	if err != nil {
		return err
	}
	p.presence.Remove(key)
	// N.B. This deletes the file metadata. Because inlined files are stored
	// with their metadata, this means we don't need to delete the metadata
	// again below in the switch statement.
	if err := db.Delete(keyBytes, pebble.NoSync); err != nil {
		return err
	}

	storageMetadata := md.GetStorageMetadata()
	partitionID := md.GetFileRecord().GetIsolation().GetPartitionId()
	switch {
	case storageMetadata.GetFileMetadata() != nil:
		fp := p.fileStorer.FilePath(p.blobDirectory, storageMetadata.GetFileMetadata())
		if err := disk.DeleteFile(ctx, fp); err != nil {
			return err
		}
		parentDir := filepath.Dir(fp)
		if err := deleteDirIfEmptyAndOld(parentDir); err != nil {
			log.Debugf("Error deleting dir: %s: %s", parentDir, err)
		}
	case storageMetadata.GetInlineMetadata() != nil:
		// Already deleted; see comment above.
		break
	case storageMetadata.GetGcsMetadata() != nil:
		// Let the GCS backstop deletion rule remove data from GCS.
		break
	default:
		return status.FailedPreconditionErrorf("Unknown storage metadata type: %+v", storageMetadata)
	}

	p.sendSizeUpdate(partitionID, key.CacheType(), deleteSizeOp, md, keyBytes)
	return nil
}

func getSizeOnLocalDisk(key []byte, md *sgpb.FileMetadata, includeMetadata bool) int64 {
	mdSize := int64(md.SizeVT()) + int64(len(key))
	payloadSize := int64(0)

	storageMetadata := md.GetStorageMetadata()
	switch {
	case storageMetadata.GetFileMetadata() != nil:
		payloadSize = md.GetStoredSizeBytes()
	case storageMetadata.GetInlineMetadata() != nil:
		payloadSize = md.GetStoredSizeBytes()
		mdSize -= payloadSize
	case storageMetadata.GetGcsMetadata() != nil:
		payloadSize = 0
	}
	if includeMetadata {
		return payloadSize + mdSize
	}
	return payloadSize
}

func getSizeOnLocalDiskFromView(keyLen, valLen int, v *sgpb.FileMetadataEvictionView, includeMetadata bool) int64 {
	hasFile := v.HasStorageMetadata && v.StorageMetadata.HasFileMetadata
	hasInline := v.HasStorageMetadata && v.StorageMetadata.HasInlineMetadata
	payloadSize := v.StoredSizeBytes
	if !hasFile && !hasInline {
		payloadSize = 0 // Not on disk, so doesn't count.
	}
	if !includeMetadata {
		return payloadSize
	}
	if hasInline {
		payloadSize = 0 // Inline payloads are part of the serialized metadata and are already counted in valLen.
	}
	return int64(valLen) + int64(keyLen) + payloadSize
}

func (p *PebbleCache) Delete(ctx context.Context, r *rspb.ResourceName) error {
	encryption, err := p.activeEncryption(ctx)
	if err != nil {
		return err
	}
	fileRecord, err := p.makeFileRecord(p.userGroupID(ctx), encryption, r)
	if err != nil {
		return err
	}
	key, err := p.fileStorer.PebbleKey(fileRecord)
	if err != nil {
		return err
	}

	db, err := p.leaser.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	unlockFn := p.locker.Lock(key.LockID())
	defer unlockFn()

	md := sgpb.FileMetadataFromVTPool()
	defer md.ReturnToVTPool()
	version, err := p.lookupFileMetadataAndVersion(ctx, db, key, md)
	if err != nil {
		return err
	}

	if err := p.deleteFileAndMetadata(ctx, key, version, md); err != nil {
		log.Errorf("[%s] Error deleting old record %q: %s", p.name, key.String(), err)
		if errors.Is(err, fs.ErrNotExist) {
			return status.NotFoundErrorf("Resource %s not found in cache", r)
		}
		return err
	}
	return nil
}

func (p *PebbleCache) Reader(ctx context.Context, r *rspb.ResourceName, uncompressedOffset, limit int64) (io.ReadCloser, error) {
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	if spn.IsRecording() {
		spn.SetAttributes(
			attribute.String("digest_hash", r.GetDigest().GetHash()),
			attribute.Int64("digest_size", r.GetDigest().GetSizeBytes()))
	}
	db, err := p.leaser.DB()
	if err != nil {
		return nil, err
	}
	defer db.Close()

	encryption, err := p.activeEncryption(ctx)
	if err != nil {
		return nil, err
	}
	rc, _, err := p.reader(ctx, db, p.userGroupID(ctx), encryption, r, uncompressedOffset, limit)
	if err != nil {
		return nil, err
	}

	// Grab another lease and pass the Close function to the reader
	// so it will be closed when the reader is.
	db, err = p.leaser.DB()
	if err != nil {
		rc.Close()
		return nil, err
	}
	return pebble.ReadCloserWithFunc(rc, db.Close), nil
}

func (p *PebbleCache) Writer(ctx context.Context, r *rspb.ResourceName) (interfaces.CommittedWriteCloser, error) {
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()
	if spn.IsRecording() {
		spn.SetAttributes(
			attribute.String("digest_hash", r.GetDigest().GetHash()),
			attribute.Int64("digest_size", r.GetDigest().GetSizeBytes()))
	}
	r, shouldCompress := p.autoZstdResource(r)

	encryption, err := p.activeEncryption(ctx)
	if err != nil {
		return nil, err
	}
	fileRecord, err := p.makeFileRecord(p.userGroupID(ctx), encryption, r)
	if err != nil {
		return nil, err
	}
	key, err := p.fileStorer.PebbleKey(fileRecord)
	if err != nil {
		return nil, err
	}

	return p.newWrappedWriter(ctx, fileRecord, key, shouldCompress, encryption)
}

func (p *PebbleCache) autoZstdResource(r *rspb.ResourceName) (*rspb.ResourceName, bool) {
	if r.GetCompressor() != repb.Compressor_IDENTITY || r.GetDigest().GetSizeBytes() < p.minBytesAutoZstdCompression {
		return r, false
	}
	return &rspb.ResourceName{
		Digest:         r.GetDigest(),
		DigestFunction: r.GetDigestFunction(),
		InstanceName:   r.GetInstanceName(),
		Compressor:     repb.Compressor_ZSTD,
		CacheType:      r.GetCacheType(),
	}, true
}

func (p *PebbleCache) storesInGCS(sizeBytes int64) bool {
	return sizeBytes >= p.maxInlineFileSizeBytes && sizeBytes >= p.minGCSFileSizeBytes
}

func (p *PebbleCache) recordGCSOperation(op string, fileRecord *sgpb.FileRecord, err error) {
	metrics.PebbleCacheGCSOperationCount.With(prometheus.Labels{
		metrics.OpLabel:                  op,
		metrics.PartitionID:              fileRecord.GetIsolation().GetPartitionId(),
		metrics.CacheNameLabel:           p.name,
		metrics.StatusHumanReadableLabel: status.MetricsLabel(err),
	}).Inc()
}

// gcsBlobWriter counts the upload of the blob it writes when it commits.
type gcsBlobWriter struct {
	interfaces.CommittedMetadataWriteCloser
	p          *PebbleCache
	fileRecord *sgpb.FileRecord
}

func (w *gcsBlobWriter) Commit() error {
	err := w.CommittedMetadataWriteCloser.Commit()
	w.p.recordGCSOperation("write", w.fileRecord, err)
	return err
}

func (p *PebbleCache) blobWriter(ctx context.Context, fileRecord *sgpb.FileRecord) (interfaces.CommittedMetadataWriteCloser, error) {
	bw, err := p.fileStorer.BlobWriter(ctx, fileRecord)
	if err != nil {
		return nil, err
	}
	return &gcsBlobWriter{CommittedMetadataWriteCloser: bw, p: p, fileRecord: fileRecord}, nil
}

// newWrappedWriter returns an interfaces.CommittedWriteCloser that writes
// data to the storage tier appropriate for fileRecord and, on Commit, writes
// the metadata for fileRecord.
func (p *PebbleCache) newWrappedWriter(ctx context.Context, fileRecord *sgpb.FileRecord, key filestore.PebbleKey, shouldCompress bool, encryptionMetadata *sgpb.EncryptionMetadata) (interfaces.CommittedWriteCloser, error) {
	var wcm interfaces.MetadataWriteCloser
	if fileRecord.GetDigest().GetSizeBytes() < p.maxInlineFileSizeBytes {
		wcm = p.fileStorer.InlineWriter(ctx, fileRecord.GetDigest().GetSizeBytes())
	} else if p.storesInGCS(fileRecord.GetDigest().GetSizeBytes()) {
		bw, err := p.blobWriter(ctx, fileRecord)
		if err != nil {
			return nil, err
		}
		wcm = bw
	} else {
		fw, err := p.fileStorer.FileWriter(ctx, p.blobDirectory, fileRecord)
		if err != nil {
			return nil, err
		}
		wcm = fw
	}
	// Grab another lease and pass the Close function to the writer
	// so it will be closed when the writer is.
	db, err := p.leaser.DB()
	if err != nil {
		return nil, err
	}
	return p.wrapWriter(ctx, fileRecord, wcm, shouldCompress, encryptionMetadata, db.Close, func(md *sgpb.FileMetadata) error {
		return p.writeMetadata(ctx, db, key, md)
	})
}

// wrapWriter wraps wcm in the storage-independent layers of the write path:
// a commit hook that assembles the written blob's metadata and hands it to
// commitFn, encryption (if enabled), and compression (if shouldCompress).
// closeFn, if non-nil, is called when the returned writer is closed.
func (p *PebbleCache) wrapWriter(ctx context.Context, fileRecord *sgpb.FileRecord, wcm interfaces.MetadataWriteCloser, shouldCompress bool, encryptionMetadata *sgpb.EncryptionMetadata, closeFn func() error, commitFn func(md *sgpb.FileMetadata) error) (interfaces.CommittedWriteCloser, error) {
	cwc := ioutil.NewCustomCommitWriteCloser(wcm)
	if closeFn != nil {
		cwc.SetCloseFn(closeFn)
	}
	cwc.SetCommitFn(func(bytesWritten int64) error {
		now := p.clock.Now().UnixMicro()
		md := &sgpb.FileMetadata{
			FileRecord:         fileRecord,
			StorageMetadata:    wcm.Metadata(),
			EncryptionMetadata: encryptionMetadata,
			StoredSizeBytes:    bytesWritten,
			LastAccessUsec:     now,
			LastModifyUsec:     now,
		}
		if bytesWritten == 0 {
			log.Infof("Rejecting zero-length write. md: %+v", md)
			return status.UnavailableError("zero-length writes are not allowed")
		}

		return commitFn(md)
	})

	wc := interfaces.CommittedWriteCloser(cwc)
	if encryptionMetadata != nil {
		ewc, err := p.env.GetCrypter().NewEncryptor(ctx, fileRecord.GetDigest(), wc, encryptionMetadata)
		if err != nil {
			_ = wc.Close()
			return nil, status.UnavailableErrorf("encryptor not available: %s", err)
		}
		encryptionMetadata = ewc.Metadata()
		wc = ewc
	}

	if shouldCompress {
		compressWC, err := compression.NewZstdCompressingWriteCommiter(wc, p.bufferPool, fileRecord.GetDigest().GetSizeBytes(), p.name)
		if err != nil {
			wc.Close()
			return nil, err
		}
		return compressWC, nil
	}
	return wc, nil
}

func (p *PebbleCache) writeMetadata(ctx context.Context, db pebble.IPebbleDB, key filestore.PebbleKey, md *sgpb.FileMetadata) error {
	ctx, spn := tracing.StartSpan(ctx)
	defer spn.End()

	protoBytes, err := proto.Marshal(md)
	if err != nil {
		return err
	}

	if md.GetFileRecord().GetCompressor() == repb.Compressor_ZSTD {
		p.metrics.compressedBlobSizeWrite.Add(float64(md.GetStoredSizeBytes()))
		p.metrics.decompressedBlobSizeWrite.Add(float64(md.GetFileRecord().GetDigest().GetSizeBytes()))
	}

	unlockFn := p.locker.Lock(key.LockID())
	defer unlockFn()

	oldMD := sgpb.FileMetadataFromVTPool()
	defer oldMD.ReturnToVTPool()
	if version, err := p.lookupFileMetadataAndVersion(ctx, db, key, oldMD); err == nil {
		oldKeyBytes, err := key.Bytes(version)
		if err != nil {
			return err
		}
		if err := db.Delete(oldKeyBytes, pebble.NoSync); err != nil {
			return err
		}
		p.sendSizeUpdate(oldMD.GetFileRecord().GetIsolation().GetPartitionId(), key.CacheType(), deleteSizeOp, oldMD, oldKeyBytes)
	}

	keyBytes, err := key.Bytes(p.activeDatabaseVersion())
	if err != nil {
		return err
	}

	if err = db.Set(keyBytes, protoBytes, pebble.NoSync); err == nil {
		if key.EncryptionKeyID() != md.GetEncryptionMetadata().GetEncryptionKeyId() {
			err := status.FailedPreconditionErrorf("key vs metadata encryption mismatch for %q: %q vs %q", string(keyBytes), key.EncryptionKeyID(), md.GetEncryptionMetadata().GetEncryptionKeyId())
			alert.UnexpectedEvent("key_metadata_encryption_mismatch", err.Error())
			return err
		}

		partitionID := md.GetFileRecord().GetIsolation().GetPartitionId()
		p.sendSizeUpdate(partitionID, key.CacheType(), addSizeOp, md, keyBytes)
		p.metrics.addedFileSizeBytes.Observe(float64(md.GetStoredSizeBytes()))
	}

	return err
}

func (p *PebbleCache) DoneScanning() bool {
	var brokenFilesDone, orphanedFilesDone bool

	select {
	case <-p.brokenFilesDone:
		brokenFilesDone = true
	default:
		break
	}

	select {
	case <-p.orphanedFilesDone:
		orphanedFilesDone = true
	default:
		break
	}

	return brokenFilesDone && orphanedFilesDone
}

// TestingWaitForGC should be used by tests only.
// This function waits until any active file deletion has finished.
func (p *PebbleCache) TestingWaitForGC(ctx context.Context) error {
	for {
		p.statusMu.Lock()
		evictors := p.evictors
		p.statusMu.Unlock()

		done := 0
		for _, e := range evictors {
			e.mu.Lock()
			e.lru.UpdateSizeBytes(e.sizeBytes)
			maxAllowedSize := evictionThresholdBytes(e.part)
			totalSizeBytes := e.sizeBytes
			e.mu.Unlock()

			if totalSizeBytes <= maxAllowedSize {
				done += 1
			}
		}
		if done == len(evictors) {
			break
		}
		select {
		case <-ctx.Done():
			return status.CanceledError("context canceled waiting for GC")
		case <-time.After(100 * time.Millisecond): // Take a break so we don't busy loop
		}
	}
	return nil
}

// lastWriteTracker keeps in-memory state of when keys are written.
// It can answer the question "has key X been written since timestamp Y?"
// without consulting the pebble database.
// Due to key hash collisions, false positive are possible: the tracker
// can indicate that a key has been updated when it hasn't been. It is expected
// to be used in places where that is acceptable.
type lastWriteTracker struct {
	seed maphash.Seed
	base time.Time
	// slots hold the time of the last write, in nanoseconds since base.
	slots []atomic.Int64
	// horizon is when, in nanoseconds since base, the tracker has captured
	// every write.
	horizon atomic.Int64
}

func newLastWriteTracker(slots int) *lastWriteTracker {
	w := &lastWriteTracker{
		seed:  maphash.MakeSeed(),
		base:  time.Now(),
		slots: make([]atomic.Int64, slots),
	}
	w.horizon.Store(math.MaxInt64)
	return w
}

// begin sets the table's horizon to now. It must be called after the tracker
// is guaranteed to be informed of every write.
func (w *lastWriteTracker) begin() {
	w.horizon.Store(int64(time.Since(w.base)))
}

func (w *lastWriteTracker) slot(key string) *atomic.Int64 {
	return &w.slots[maphash.String(w.seed, key)%uint64(len(w.slots))]
}

// add records that key was written.
func (w *lastWriteTracker) add(key string) {
	storeMax(w.slot(key), int64(time.Since(w.base)))
}

// storeMax sets s to v unless it holds a later time, so that a writer that
// read the clock earlier cannot hide a later write to the same slot.
func storeMax(s *atomic.Int64, v int64) {
	for old := s.Load(); old < v && !s.CompareAndSwap(old, v); old = s.Load() {
	}
}

type lastWriteCheckResult int

const (
	// keyUnchanged means no write to the key finished after the time asked
	// about.
	keyUnchanged lastWriteCheckResult = iota
	// keyMayHaveChanged means the key, or another in its slot, was written
	// after that time.
	keyMayHaveChanged
	// keyUntracked means the time is not after the table's horizon.
	keyUntracked
)

// check reports whether key may have been written after t.
func (w *lastWriteTracker) check(key string, t time.Time) lastWriteCheckResult {
	at := int64(t.Sub(w.base))
	if at <= w.horizon.Load() {
		return keyUntracked
	}
	if w.slot(key).Load() < at {
		return keyUnchanged
	}
	return keyMayHaveChanged
}

// writeRecordingLocker informs lastWriteTracker about a write on every
// exclusive Lock, before the lock is released.
type writeRecordingLocker struct {
	lockmap.Locker[string]
	lastWriteTracker *atomic.Pointer[lastWriteTracker]
}

func (l *writeRecordingLocker) Lock(key string) func() {
	unlock := l.Locker.Lock(key)
	return func() {
		if w := l.lastWriteTracker.Load(); w != nil {
			w.add(key)
		}
		unlock()
	}
}

type evictionKey struct {
	bytes []byte
	// value is the metadata the sampler read, kept only while last write
	// times are recorded, so that doEvict can use it instead of looking the
	// key up (see lastWriteTracker).
	value []byte
	// validAsOf is a time when value was the key's current metadata.
	validAsOf time.Time
}

func (k *evictionKey) ID() string {
	return string(k.bytes)
}

func (k *evictionKey) String() string {
	return string(k.bytes)
}

type partitionEvictor struct {
	ctx           context.Context
	mu            *sync.Mutex
	part          disk.Partition
	fileStorer    filestore.Store
	cacheName     string
	blobDir       string
	dbGetter      pebble.Leaser
	locker        lockmap.Locker[string]
	presence      *PresenceCache
	versionGetter versionGetter
	samples       chan *approxlru.Sample[*evictionKey]
	deletes       chan *approxlru.Sample[*evictionKey]
	rng           *rand.Rand
	clock         clockwork.Clock

	lru         *approxlru.LRU[*evictionKey]
	sizeBytes   int64
	sizeByGroup map[string]int64
	casCount    int64
	acCount     int64

	atimeBufferSize  int
	activeKeyVersion int64

	samplesPerBatch          int
	samplerIterRefreshPeriod time.Duration

	numDeleteWorkers int

	includeMetadataSize bool

	lastWritesTracker *atomic.Pointer[lastWriteTracker]

	metrics struct {
		numEvictions        prometheus.Counter
		bytesEvicted        prometheus.Counter
		evictionAgeMsec     prometheus.Observer
		lastEvictionAgeUsec prometheus.Gauge

		// Eviction lookups skipped because the sampled key is unchanged, and
		// those done because it may have changed or was sampled before the
		// table's horizon.
		lookupsSkipped   prometheus.Counter
		lookupsChanged   prometheus.Counter
		lookupsUntracked prometheus.Counter
	}
}

type versionGetter interface {
	minDatabaseVersion() filestore.PebbleKeyVersion
}

func newPartitionEvictor(
	ctx context.Context,
	part disk.Partition,
	fileStorer filestore.Store,
	blobDir string,
	dbg pebble.Leaser,
	locker lockmap.Locker[string],
	presence *PresenceCache,
	vg versionGetter,
	clock clockwork.Clock,
	cacheName string,
	includeMetadataSize bool,
	sampleBufferSize int,
	samplesPerBatch int,
	samplerIterRefreshPeriod time.Duration,
	deleteBufferSize int,
	numDeleteWorkers int) (*partitionEvictor, error) {

	pe := &partitionEvictor{
		ctx:                      ctx,
		mu:                       &sync.Mutex{},
		part:                     part,
		fileStorer:               fileStorer,
		blobDir:                  blobDir,
		dbGetter:                 dbg,
		locker:                   locker,
		versionGetter:            vg,
		rng:                      rand.New(rand.NewSource(time.Now().UnixNano())),
		clock:                    clock,
		cacheName:                cacheName,
		samples:                  make(chan *approxlru.Sample[*evictionKey], sampleBufferSize),
		samplesPerBatch:          samplesPerBatch,
		samplerIterRefreshPeriod: samplerIterRefreshPeriod,
		deletes:                  make(chan *approxlru.Sample[*evictionKey], deleteBufferSize),
		numDeleteWorkers:         numDeleteWorkers,
		includeMetadataSize:      includeMetadataSize,
		sizeByGroup:              make(map[string]int64),
		presence:                 presence,
	}
	metricLbls := prometheus.Labels{
		metrics.PartitionID:    part.ID,
		metrics.CacheNameLabel: cacheName,
	}
	l, err := approxlru.New(&approxlru.Opts[*evictionKey]{
		SamplePoolSize:              *samplePoolSize,
		SamplesPerEviction:          *samplesPerEviction,
		DeletesPerEviction:          *deletesPerEviction,
		EvictionResampleLatencyUsec: metrics.PebbleCacheEvictionResampleLatencyUsec.With(metricLbls),
		EvictionEvictLatencyUsec:    metrics.PebbleCacheEvictionEvictLatencyUsec.With(metricLbls),
		RateLimit:                   float64(*evictionRateLimit),
		MaxSizeBytes:                evictionThresholdBytes(part),
		Clock:                       clock,
		OnEvict:                     pe.evict,
		OnSample:                    pe.sample,
	})
	if err != nil {
		return nil, err
	}
	pe.lru = l
	pe.metrics.numEvictions = metrics.DiskCacheNumEvictions.With(metricLbls)
	pe.metrics.bytesEvicted = metrics.DiskCacheBytesEvicted.With(metricLbls)
	pe.metrics.evictionAgeMsec = metrics.DiskCacheEvictionAgeMsec.With(metricLbls)
	pe.metrics.lastEvictionAgeUsec = metrics.DiskCacheLastEvictionAgeUsec.With(metricLbls)
	lookups := func(status string) prometheus.Counter {
		return metrics.PebbleCacheEvictionLookups.WithLabelValues(part.ID, cacheName, status)
	}
	pe.metrics.lookupsSkipped = lookups("skipped")
	pe.metrics.lookupsChanged = lookups("changed")
	pe.metrics.lookupsUntracked = lookups("untracked")

	start := time.Now()
	log.Infof("Pebble Cache [%s]: Initializing cache partition %q...", pe.cacheName, part.ID)
	sizeBytes, casCount, acCount, err := pe.computeSize()
	if err != nil {
		return nil, err
	}
	pe.sizeBytes = sizeBytes
	pe.casCount = casCount
	pe.acCount = acCount
	pe.lru.UpdateSizeBytes(sizeBytes)

	log.Infof("Pebble Cache [%s]: Initialized cache partition %q AC: %d, CAS: %d, Size: %d [bytes] in %s", pe.cacheName, part.ID, pe.acCount, pe.casCount, pe.sizeBytes, time.Since(start))
	return pe, nil
}

func (e *partitionEvictor) startSampleGenerator(quitChan chan struct{}) {
	e.generateSamplesForEviction(quitChan)
	close(e.samples)
}

func (e *partitionEvictor) processEviction(quitChan chan struct{}) {
	eg := &errgroup.Group{}
	for i := 0; i < e.numDeleteWorkers; i++ {
		eg.Go(func() error {
			for {
				select {
				case <-quitChan:
					return nil
				case sampleToDelete := <-e.deletes:
					e.doEvict(sampleToDelete)
				}
			}
		})
	}
	eg.Wait()
}

// evictionThresholdBytes returns the maximum number of bytes that can be stored before
// eviction should start.
func evictionThresholdBytes(p disk.Partition) int64 {
	threshold := float64(JanitorCutoffThreshold)
	if p.EvictionThreshold != nil {
		threshold = *p.EvictionThreshold
	}
	return int64(threshold * float64(p.MaxSizeBytes))
}

func (e *partitionEvictor) generateSamplesForEviction(quitChan chan struct{}) error {
	db, err := e.dbGetter.DB()
	if err != nil {
		log.Warningf("[%s] cannot generate samples for eviction: failed to get db: %s", e.cacheName, err)
		return err
	}
	defer db.Close()

	randomKeyBuf := make([]byte, 64)
	start, end := keyRange([]byte(e.partitionKeyPrefix() + "/"))
	leftInBatch := 0
	var iterCreatedAt time.Time
	var iter pebble.Iterator
	// We update the iter variable later on, so we need to wrap the Close call
	// in a func to operate on the correct iterator instance.
	defer func() {
		if iter != nil {
			iter.Close()
		}
	}()

	fileMetadata := sgpb.FileMetadataFromVTPool()
	defer fileMetadata.ReturnToVTPool()
	var fileMetadataView sgpb.FileMetadataEvictionView
	timer := e.clock.NewTimer(0)
	defer timer.Stop()

	// Files are kept in random order (because they are keyed by digest), so
	// instead of doing a new seek for every random sample we will seek once
	// and just read forward, yielding digests until we've found enough.
	for {
		select {
		case <-quitChan:
			return nil
		default:
		}

		// When we started to populate a cache, we cannot find any eligible
		// entries to evict. We will sleep for some time to prevent from
		// constantly generating samples in vain.
		e.mu.Lock()
		shouldSleep := e.sizeBytes <= int64(SamplerSleepThreshold*float64(evictionThresholdBytes(e.part)))
		e.mu.Unlock()
		if shouldSleep {
			select {
			case <-quitChan:
				return nil
			case <-e.clock.After(SamplerSleepDuration):
			}
		}

		// Refresh the iterator once a while
		if leftInBatch <= 0 || time.Since(iterCreatedAt) > e.samplerIterRefreshPeriod {
			leftInBatch = e.samplesPerBatch
			iterCreatedAt = time.Now()
			// This iterator won't be positioned (Valid() will return false),
			// so we will position it below.
			newIter, err := db.NewIter(&pebble.IterOptions{
				LowerBound: start,
				UpperBound: end,
			})
			if err != nil {
				return err
			}
			if iter != nil {
				iter.Close()
			}
			iter = newIter
			// Decay away sampled partition sizes over time.  This value is kinda arbitrary,
			// but was chosen based on the default sampler refresh period of 5 minutes to
			// ensure that samples mostly decay within a couple hours (normally it's faster
			// than this, assuming eviction is firing on all cylinders).
			e.mu.Lock()
			for k, v := range e.sizeByGroup {
				e.sizeByGroup[k] = int64(float64(v) * (*groupSizeSampleDecayRate))
			}
			e.mu.Unlock()
		}
		leftInBatch--
		if !iter.Valid() {
			// This happens when we create a new iterator or exhaust the
			// existing one.
			randomKey, err := e.randomKey(randomKeyBuf)
			if err != nil {
				log.Warningf("[%s] cannot generate samples for eviction: failed to get random key: %s", e.cacheName, err)
				return err
			}
			if valid := iter.SeekGE(randomKey); !valid {
				leftInBatch = 0 // Force creating a new iterator
				continue
			}
		}

		if err := fileMetadataView.UnmarshalWire(iter.Value()); err != nil {
			metrics.PebbleCacheEvictionSamples.WithLabelValues(e.part.ID, e.cacheName, "invalid_proto").Inc()
			log.Warningf("[%s] cannot generate sample for eviction, skipping: failed to read proto: %s", e.cacheName, err)
			continue
		}

		if rand.Float64() <= *groupSizeSampleRate {
			// We need the group ID, so unmarshal the full metadata.
			fileMetadata.ResetVT() // UnmarshalVT doesn't reset, unlike proto.Unmarshal.
			if err := fileMetadata.UnmarshalVT(iter.Value()); err == nil {
				keyBytes := make([]byte, len(iter.Key()))
				copy(keyBytes, iter.Key())
				sizeBytes := getSizeOnLocalDisk(keyBytes, fileMetadata, e.includeMetadataSize)
				e.mu.Lock()
				e.sizeByGroup[fileMetadata.GetFileRecord().GetIsolation().GetGroupId()] += sizeBytes
				e.mu.Unlock()
			}
		}

		// The iterator reads the DB as of its creation.
		e.maybeAddToSampleChan(iter, iterCreatedAt, &fileMetadataView, quitChan, timer)
		iter.Next()
	}
}

// maybeAddToSampleChan enqueues the iterator's current entry, whose metadata
// is view and was current at validAsOf, as an eviction sample if it's old
// enough.
func (e *partitionEvictor) maybeAddToSampleChan(iter pebble.Iterator, validAsOf time.Time, view *sgpb.FileMetadataEvictionView, quitChan chan struct{}, timer clockwork.Timer) {
	atime := time.UnixMicro(view.LastAccessUsec)
	age := e.clock.Since(atime)
	if age < *e.part.MinEvictionAge {
		metrics.PebbleCacheEvictionSamples.WithLabelValues(e.part.ID, e.cacheName, "age_too_small").Inc()
		return
	}
	keyBytes := make([]byte, len(iter.Key()))
	copy(keyBytes, iter.Key())

	sizeBytes := getSizeOnLocalDiskFromView(len(iter.Key()), len(iter.Value()), view, e.includeMetadataSize)
	sample := &approxlru.Sample[*evictionKey]{
		Key: &evictionKey{
			bytes: keyBytes,
		},
		SizeBytes: sizeBytes,
		Timestamp: atime,
	}
	if e.lastWritesTracker != nil && e.lastWritesTracker.Load() != nil {
		sample.Key.value = slices.Clone(iter.Value())
		sample.Key.validAsOf = validAsOf
	}
	timer.Reset(SamplerSleepDuration)
	select {
	case e.samples <- sample:
		metrics.PebbleCacheEvictionSamples.WithLabelValues(e.part.ID, e.cacheName, "enqueued").Inc()
	case <-quitChan:
	case <-timer.Chan(): // e.samples is full.
		metrics.PebbleCacheEvictionSamples.WithLabelValues(e.part.ID, e.cacheName, "queue_full").Inc()
	}
}

func (e *partitionEvictor) updateMetrics() {
	e.mu.Lock()
	defer e.mu.Unlock()
	lbls := prometheus.Labels{metrics.PartitionID: e.part.ID, metrics.CacheNameLabel: e.cacheName}
	metrics.DiskCachePartitionSizeBytes.With(lbls).Set(float64(e.sizeBytes))
	metrics.DiskCachePartitionCapacityBytes.With(lbls).Set(float64(e.part.MaxSizeBytes))
	metrics.PebbleCacheEvictionSamplesChanSize.With(lbls).Set(float64(len(e.samples)))

	metrics.DiskCachePartitionNumItems.With(prometheus.Labels{
		metrics.PartitionID:    e.part.ID,
		metrics.CacheNameLabel: e.cacheName,
		metrics.CacheTypeLabel: "ac"}).Set(float64(e.acCount))
	metrics.DiskCachePartitionNumItems.With(prometheus.Labels{
		metrics.PartitionID:    e.part.ID,
		metrics.CacheNameLabel: e.cacheName,
		metrics.CacheTypeLabel: "cas"}).Set(float64(e.casCount))

	estimatedSizeByGroup := computeEstimatedSizeByGroup(e.sizeByGroup, e.sizeBytes)
	for g, sizeBytes := range estimatedSizeByGroup {
		metrics.DiskCacheSampledPartitionGroupSizeBytes.With(prometheus.Labels{
			metrics.PartitionID:    e.part.ID,
			metrics.CacheNameLabel: e.cacheName,
			metrics.GroupID:        g}).Set(float64(sizeBytes))
	}
}

func (e *partitionEvictor) updateSize(cacheType rspb.CacheType, lastModifyUsec int64, groupID string, deltaSize int64) {
	e.mu.Lock()
	defer e.mu.Unlock()

	deltaCount := int64(1)
	if deltaSize < 0 {
		deltaCount = -1
	}

	switch cacheType {
	case rspb.CacheType_CAS:
		e.casCount += deltaCount
	case rspb.CacheType_AC:
		e.acCount += deltaCount
	case rspb.CacheType_UNKNOWN_CACHE_TYPE:
		log.Infof("[%s] Cannot update cache size: resource of unknown type", e.cacheName)
	}
	e.sizeBytes += deltaSize
	e.lru.UpdateSizeBytes(e.sizeBytes)
}

func (e *partitionEvictor) computeSizeInRange(start, end []byte) (int64, int64, int64, error) {
	db, err := e.dbGetter.DB()
	if err != nil {
		return 0, 0, 0, err
	}
	defer db.Close()
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	})
	if err != nil {
		return 0, 0, 0, err
	}
	defer iter.Close()
	iter.SeekLT(start)

	casCount := int64(0)
	acCount := int64(0)
	totalSizeBytes := int64(0)
	fileMetadata := sgpb.FileMetadataFromVTPool()
	defer fileMetadata.ReturnToVTPool()

	for iter.Next() {
		if err := proto.Unmarshal(iter.Value(), fileMetadata); err != nil {
			return 0, 0, 0, err
		}

		sizeBytes := getSizeOnLocalDisk(iter.Key(), fileMetadata, true)
		totalSizeBytes += sizeBytes

		// identify and count CAS vs AC files.
		if bytes.Contains(iter.Key(), casDir) {
			casCount += 1
		} else if bytes.Contains(iter.Key(), acDir) {
			acCount += 1
		} else {
			log.Warningf("[%s] Unidentified file (not CAS or AC): %q", e.cacheName, iter.Key())
		}
		fileMetadata.ResetVT()
	}

	return totalSizeBytes, casCount, acCount, nil
}

func partitionMetadataKey(partID string) []byte {
	var key []byte
	key = append(key, SystemKeyPrefix...)
	key = append(key, []byte(partID)...)
	key = append(key, []byte("/metadata")...)
	return key
}

func (e *partitionEvictor) lookupPartitionMetadata() (*sgpb.PartitionMetadata, error) {
	db, err := e.dbGetter.DB()
	if err != nil {
		return nil, err
	}
	defer db.Close()

	partitionMD := &sgpb.PartitionMetadata{}
	err = pebble.GetProto(db, partitionMetadataKey(e.part.ID), partitionMD)
	if err != nil {
		return nil, err
	}

	return partitionMD, nil
}

func (e *partitionEvictor) writePartitionMetadata(db pebble.IPebbleDB, md *sgpb.PartitionMetadata) error {
	bs, err := proto.Marshal(md)
	if err != nil {
		return err
	}
	unlockFn := e.locker.Lock(string(partitionMetadataKey(e.part.ID)))
	defer unlockFn()
	return db.Set(partitionMetadataKey(e.part.ID), bs, pebble.Sync)
}

func (e *partitionEvictor) flushPartitionMetadata(db pebble.IPebbleDB) error {
	sizeBytes, _, casCount, acCount := e.Counts()
	return e.writePartitionMetadata(db, &sgpb.PartitionMetadata{
		SizeBytes: sizeBytes,
		CasCount:  casCount,
		AcCount:   acCount,
	})
}

func (e *partitionEvictor) computeSize() (int64, int64, int64, error) {
	if !*forceCalculateMetadata {
		partitionMD, err := e.lookupPartitionMetadata()
		if err == nil {
			log.Infof("[%s] Loaded partition %q metadata from cache: %+v", e.cacheName, e.part.ID, partitionMD)
			return partitionMD.GetSizeBytes(), partitionMD.GetCasCount(), partitionMD.GetAcCount(), nil
		} else if !status.IsNotFoundError(err) {
			return 0, 0, 0, err
		}
	}

	start := append([]byte(e.partitionKeyPrefix()+"/"), keys.MinByte...)
	end := append([]byte(e.partitionKeyPrefix()+"/"), keys.MaxByte...)
	totalSizeBytes, totalCasCount, totalAcCount, err := e.computeSizeInRange(start, end)
	if err != nil {
		return 0, 0, 0, err
	}

	partitionMD := &sgpb.PartitionMetadata{
		PartitionId: e.part.ID,
		SizeBytes:   totalSizeBytes,
		CasCount:    totalCasCount,
		AcCount:     totalAcCount,
		TotalCount:  totalCasCount + totalAcCount,
	}

	db, err := e.dbGetter.DB()
	if err != nil {
		return 0, 0, 0, err
	}
	defer db.Close()
	if err := e.writePartitionMetadata(db, partitionMD); err != nil {
		return 0, 0, 0, err
	}

	return totalSizeBytes, totalCasCount, totalAcCount, nil
}

func (e *partitionEvictor) Counts() (int64, map[string]int64, int64, int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sizeBytes, maps.Clone(e.sizeByGroup), e.casCount, e.acCount
}

func (e *partitionEvictor) Statusz(ctx context.Context) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	buf := "<pre>"
	buf += fmt.Sprintf("Partition %q (%q)\n", e.part.ID, e.blobDir)

	maxAllowedSize := evictionThresholdBytes(e.part)
	percentFull := float64(e.sizeBytes) / float64(maxAllowedSize) * 100.0
	totalCount := e.casCount + e.acCount
	buf += fmt.Sprintf("Items: CAS: %d AC: %d (%d total)\n", e.casCount, e.acCount, totalCount)
	buf += fmt.Sprintf("Usage: %s / %s (%2.2f%% full)\n", units.BytesSize(float64(e.sizeBytes)), units.BytesSize(float64(maxAllowedSize)), percentFull)
	buf += fmt.Sprintf("GC Last run: %s\n", e.lru.LastRun().Format("Jan 02, 2006 15:04:05 MST"))
	lastEvictedStr := "nil"
	if le := e.lru.LastEvicted(); le != nil {
		age := time.Since(le.Timestamp)
		lastEvictedStr = fmt.Sprintf("%q age: %s", string(le.Key.bytes), age)
	}
	buf += fmt.Sprintf("Last evicted item: %s\n", lastEvictedStr)
	buf += "</pre>"
	return buf
}

var digestChars = []byte("abcdef1234567890")

func (e *partitionEvictor) randomKey(buf []byte) ([]byte, error) {
	// If the database is migrating keys, then sampling at
	// minDatabaseVersion will evict the oldest data first. If
	// the database is up to date, then minDatabaseVersion will be the same
	// as maxDatabaseVersion, and this will sample all data.
	version := e.versionGetter.minDatabaseVersion()
	digestLength := len(buf)
	for i := range digestLength {
		buf[i] = digestChars[e.rng.Intn(len(digestChars))]
	}

	key, err := e.fileStorer.PebbleKey(&sgpb.FileRecord{
		Isolation: &sgpb.Isolation{
			CacheType:   rspb.CacheType_CAS,
			PartitionId: e.part.ID,
			// Empty GroupID
		},
		Digest: &repb.Digest{
			Hash: string(buf),
		},
		DigestFunction: repb.DigestFunction_SHA256,
	})
	if err != nil {
		return nil, err
	}
	keyBytes, err := key.Bytes(version)
	if err != nil {
		return nil, err
	}
	return keyBytes, nil
}

func (e *partitionEvictor) evict(ctx context.Context, sample *approxlru.Sample[*evictionKey]) error {
	e.deletes <- sample
	return nil
}

func (e *partitionEvictor) doEvict(sample *approxlru.Sample[*evictionKey]) {
	db, err := e.dbGetter.DB()
	if err != nil {
		log.Warningf("[%s] unable to get db: %s", e.cacheName, err)
		return
	}
	defer db.Close()

	var key filestore.PebbleKey
	_, err = key.FromBytes(sample.Key.bytes)
	if err != nil {
		log.Warningf("[%s] unable to read key %s: %s", e.cacheName, sample.Key, err)
		return
	}
	unlockFn := e.locker.Lock(key.LockID())
	defer unlockFn()

	md := sgpb.FileMetadataFromVTPool()
	defer md.ReturnToVTPool()
	// Check if the sampled key/value can be used as-is without consulting the
	// pebble DB. If we know the key hasn't been written to since we sampled it
	// we can use the already-read value and avoid the pebble DB read.
	// Reading the same data twice in a short period of time marks the data
	// "hot" in the block cache even though that data is not likely to be read
	// again. By leaving it cold it can be a victim for eviction.
	if e.isSampledKeyUnchanged(key, sample) {
		err = md.UnmarshalVT(sample.Key.value)
	} else {
		err = pebble.GetProto(db, sample.Key.bytes, md)
	}
	if err != nil {
		if !status.IsNotFoundError(err) && !os.IsNotExist(err) {
			log.Infof("[%s] failed to read file metadata for key %s: %s", e.cacheName, sample.Key, err)
		}
		return
	}
	atime := time.UnixMicro(md.GetLastAccessUsec())
	age := time.Since(atime)
	if !sample.Timestamp.Equal(atime) {
		// atime have been updated. Do not evict.
		return
	}

	if err := e.deleteFile(sample.Key.bytes, key, md.GetFileRecord().GetIsolation().GetGroupId(), md.GetLastModifyUsec(), sample.SizeBytes, md.GetStorageMetadata()); err != nil {
		log.Errorf("[%s] Error evicting file for key %q: %s (ignoring)", e.cacheName, sample.Key, err)
		return
	}
	e.metrics.numEvictions.Inc()
	e.metrics.bytesEvicted.Add(float64(sample.SizeBytes))
	e.metrics.evictionAgeMsec.Observe(float64(age.Milliseconds()))
	e.metrics.lastEvictionAgeUsec.Set(float64(age.Microseconds()))
}

// isSampledKeyUnchanged reports whether the sample holds the key's metadata and
// no write has touched the key since that metadata was current, so that doEvict
// can use it.
func (e *partitionEvictor) isSampledKeyUnchanged(key filestore.PebbleKey, sample *approxlru.Sample[*evictionKey]) bool {
	if sample.Key.value == nil || e.lastWritesTracker == nil {
		return false
	}
	w := e.lastWritesTracker.Load()
	if w == nil {
		return false
	}
	switch w.check(key.LockID(), sample.Key.validAsOf) {
	case keyUnchanged:
		e.metrics.lookupsSkipped.Inc()
		return true
	case keyMayHaveChanged:
		e.metrics.lookupsChanged.Inc()
	default:
		e.metrics.lookupsUntracked.Inc()
	}
	return false
}

func (e *partitionEvictor) sample(ctx context.Context, k int) ([]*approxlru.Sample[*evictionKey], error) {
	samples := make([]*approxlru.Sample[*evictionKey], 0, k)
	for range k {
		s, ok := <-e.samples
		if ok {
			samples = append(samples, s)
		}
	}

	return samples, nil
}

func deleteDirIfEmptyAndOld(dir string) error {
	di, err := os.Stat(dir)
	if err != nil {
		return err
	}
	if time.Since(di.ModTime()) < *dirDeletionDelay {
		// dir is too young
		return nil
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(files) != 0 {
		// dir is not empty
		return nil
	}

	err = os.Remove(dir)
	log.Infof("Deleted dir: %q; err: %v", dir, err)
	return err
}

func (e *partitionEvictor) deleteFile(rawKey []byte, key filestore.PebbleKey, groupID string, lastModifyUsec int64, storedSizeBytes int64, storageMetadata *sgpb.StorageMetadata) error {
	db, err := e.dbGetter.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	e.presence.Remove(key)
	if err := db.Delete(rawKey, pebble.NoSync); err != nil {
		return err
	}

	switch {
	case storageMetadata.GetFileMetadata() != nil:
		fp := e.fileStorer.FilePath(e.blobDir, storageMetadata.GetFileMetadata())
		if err := disk.DeleteFile(context.TODO(), fp); err != nil {
			return err
		}
		parentDir := filepath.Dir(fp)
		if err := deleteDirIfEmptyAndOld(parentDir); err != nil {
			log.Debugf("Error deleting dir: %s: %s", parentDir, err)
		}
	case storageMetadata.GetInlineMetadata() != nil:
		break
	case storageMetadata.GetGcsMetadata() != nil:
		// Let the GCS backstop deletion rule remove data from GCS.
		break
	default:
		return status.FailedPreconditionErrorf("Unknown storage metadata type: %+v", storageMetadata)
	}

	if storedSizeBytes > 0 {
		e.updateSize(key.CacheType(), lastModifyUsec, groupID, -1*storedSizeBytes)
	}
	return nil
}

func (e *partitionEvictor) partitionKeyPrefix() string {
	return filestore.PartitionDirectoryPrefix + e.part.ID
}

func (e *partitionEvictor) run(quitChan chan struct{}) error {
	e.lru.Start()
	<-quitChan
	e.lru.Stop()
	return nil
}

func (p *PebbleCache) flushPartitionMetadata() {
	for _, e := range p.evictors {
		if err := e.flushPartitionMetadata(p.db); err != nil {
			log.Warningf("[%s] could not flush partition metadata: %s", e.cacheName, err)
		}
	}
}

func (p *PebbleCache) periodicFlushPartitionMetadata(quitChan chan struct{}) {
	for {
		select {
		case <-quitChan:
			return
		case <-time.After(partitionMetadataFlushPeriod):
			p.flushPartitionMetadata()
		}
	}
}

func (p *PebbleCache) updatePebbleMetrics() error {
	db, err := p.leaser.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	m := db.Metrics()
	om := p.oldMetrics

	p.metricsCollector.UpdateMetrics(m, om, p.name)
	p.oldMetrics = *m

	s := p.blockCache.ClockProStats()
	pebble.UpdateBlockCacheMetrics(p.name, s, p.oldClockProMetrics)
	p.oldClockProMetrics = s

	return nil
}

func (p *PebbleCache) refreshMetrics(quitChan chan struct{}) {
	evictors := make([]*partitionEvictor, len(p.evictors))
	p.statusMu.Lock()
	copy(evictors, p.evictors)
	p.statusMu.Unlock()
	for {
		select {
		case <-quitChan:
			return
		case <-time.After(metricsRefreshPeriod):
			fsu := gosigar.FileSystemUsage{}
			if err := fsu.Get(p.rootDirectory); err != nil {
				log.Warningf("[%s] could not retrieve filesystem stats: %s", p.name, err)
			} else {
				metrics.DiskCacheFilesystemTotalBytes.With(prometheus.Labels{metrics.CacheNameLabel: p.name}).Set(float64(fsu.Total))
				metrics.DiskCacheFilesystemAvailBytes.With(prometheus.Labels{metrics.CacheNameLabel: p.name}).Set(float64(fsu.Avail))
			}

			for _, e := range evictors {
				e.updateMetrics()
			}

			if err := p.updatePebbleMetrics(); err != nil {
				log.Warningf("[%s] could not update pebble metrics: %s", p.name, err)
			}
		}
	}
}

func (p *PebbleCache) SupportsCompressor(compressor repb.Compressor_Value) bool {
	switch compressor {
	case repb.Compressor_IDENTITY, repb.Compressor_ZSTD:
		return true
	default:
		return false
	}
}

func (p *PebbleCache) Partition(ctx context.Context, remoteInstanceName string) (string, error) {
	return p.lookupPartitionID(remoteInstanceName, p.userGroupID(ctx)), nil
}

func (p *PebbleCache) reader(ctx context.Context, db pebble.IPebbleDB, groupID string, encryption *sgpb.EncryptionMetadata, r *rspb.ResourceName, uncompressedOffset int64, uncompressedLimit int64) (io.ReadCloser, *sgpb.FileMetadata, error) {
	fileRecord, err := p.makeFileRecord(groupID, encryption, r)
	if err != nil {
		return nil, nil, err
	}
	key, err := p.fileStorer.PebbleKey(fileRecord)
	if err != nil {
		return nil, nil, err
	}

	unlockFn := p.locker.RLock(key.LockID())
	// Fields in fileMetadata might be used after the function returns, so we are
	// not use mem pooling here.
	fileMetadata := &sgpb.FileMetadata{}
	err = p.lookupFileMetadata(ctx, db, key, fileMetadata)
	unlockFn()
	if err != nil {
		return nil, nil, err
	}

	if err := p.checkFileMetadata(fileMetadata); err != nil {
		return nil, nil, err
	}
	reader, err := p.readerForMetadata(ctx, r, fileMetadata, uncompressedOffset, uncompressedLimit)
	if err != nil {
		if status.IsNotFoundError(err) || os.IsNotExist(err) {
			unlockFn := p.locker.Lock(key.LockID())
			p.handleMetadataMismatch(ctx, err, key, fileMetadata)
			unlockFn()
		}
		return nil, nil, err
	}
	p.sendAtimeUpdate(ctx, key, fileMetadata.GetLastAccessUsec())
	return reader, fileMetadata, nil
}

// checkFileMetadata returns a NotFound error if the blob described by md
// cannot be served by this cache, without consulting storage. Callers must
// call it before readerForMetadata: it guarantees the crypter exists for
// encrypted metadata, and it keeps these misses out of readerForMetadata's
// error space so a NotFound from that function means the storage object
// itself is missing (which reader() relies on for metadata self-healing).
func (p *PebbleCache) checkFileMetadata(md *sgpb.FileMetadata) error {
	// If this object is somehow stored as a zero-length file, pretend it
	// does not exist.
	if md.GetStoredSizeBytes() == 0 {
		log.Infof("Ignoring zero-length file. md: %+v", md)
		return status.NotFoundError("object not found (zero-length)")
	}
	// If this is a GCS object, ensure the custom time is relatively recent
	// so that we avoid saying something exists when it's been deleted by
	// a GCS lifecycle rule.
	if gcsMetadata := md.GetStorageMetadata().GetGcsMetadata(); gcsMetadata != nil {
		if gcsutil.ObjectIsPastTTL(p.clock, gcsMetadata, p.gcsTTLDays) {
			return status.NotFoundError("backing object may have expired")
		}
	}
	if md.GetEncryptionMetadata() != nil && p.env.GetCrypter() == nil {
		return status.NotFoundError("decryption key not available")
	}
	return nil
}

// readerForMetadata returns a reader serving the blob described by md,
// decrypted and transcoded as needed so the returned bytes use r's requested
// compressor; uncompressedOffset/uncompressedLimit are interpreted in
// uncompressed bytes.
func (p *PebbleCache) readerForMetadata(ctx context.Context, r *rspb.ResourceName, fileMetadata *sgpb.FileMetadata, uncompressedOffset, uncompressedLimit int64) (io.ReadCloser, error) {
	requestedCompression := r.GetCompressor()
	cachedCompression := fileMetadata.GetFileRecord().GetCompressor()
	if requestedCompression == cachedCompression &&
		requestedCompression != repb.Compressor_IDENTITY &&
		(uncompressedOffset != 0 || uncompressedLimit != 0) {
		return nil, status.FailedPreconditionError("passthrough compression does not support offset/limit")
	}

	shouldDecrypt := fileMetadata.GetEncryptionMetadata() != nil

	// If the data is stored uncompressed/unencrypted, we can use the offset/limit directly
	// otherwise we need to decompress/decrypt first.
	offset := int64(0)
	limit := int64(0)
	rawStorage := cachedCompression == repb.Compressor_IDENTITY && !shouldDecrypt
	if rawStorage {
		offset = uncompressedOffset
		limit = uncompressedLimit
	}

	shouldDecompress := cachedCompression == repb.Compressor_ZSTD && requestedCompression == repb.Compressor_IDENTITY

	reader, err := p.fileStorer.NewReader(ctx, p.blobDirectory, fileMetadata.GetStorageMetadata(), offset, limit)
	if err != nil {
		return nil, err
	}

	if !rawStorage {
		if shouldDecrypt {
			d, err := p.env.GetCrypter().NewDecryptor(ctx, fileMetadata.GetFileRecord().GetDigest(), reader, fileMetadata.GetEncryptionMetadata())
			if err != nil {
				_ = reader.Close()
				return nil, status.UnavailableErrorf("decryptor not available: %s", err)
			}
			reader = d
		}
		if shouldDecompress {
			dr, err := compression.NewZstdDecompressingReader(reader)
			if err != nil {
				_ = reader.Close()
				return nil, err
			}
			reader = dr
		}
		if uncompressedOffset != 0 {
			if _, err := io.CopyN(io.Discard, reader, uncompressedOffset); err != nil {
				_ = reader.Close()
				return nil, err
			}
		}
		if uncompressedLimit != 0 {
			reader = ioutil.LimitReadCloser(reader, uncompressedLimit)
		}
	}

	if requestedCompression == repb.Compressor_ZSTD && cachedCompression == repb.Compressor_IDENTITY {
		bufSize := digest.SafeBufferSize(r, CompressorBufSizeBytes)

		zr, err := compression.NewZstdCompressingReader(reader, p.bufferPool, int64(bufSize))
		if err != nil {
			_ = reader.Close()
			return nil, err
		}
		return zr, nil
	}

	return reader, nil
}

func (p *PebbleCache) Start() error {
	p.quitChan = make(chan struct{})
	// Load initial experiment state before we start the cache, so that the
	// eviction samplers start with the table of last write times.
	p.refreshExperiments(p.env.GetServerContext(), p.env.GetExperimentFlagProvider())
	for _, evictor := range p.evictors {
		p.eg.Go(func() error {
			return evictor.run(p.quitChan)
		})
		p.eg.Go(func() error {
			evictor.startSampleGenerator(p.quitChan)
			return nil
		})
		p.eg.Go(func() error {
			evictor.processEviction(p.quitChan)
			return nil
		})
	}
	p.eg.Go(func() error {
		p.periodicFlushPartitionMetadata(p.quitChan)
		return nil
	})
	p.egSizeUpdates.Go(func() error {
		p.processSizeUpdates()
		return nil
	})
	for range p.numAtimeUpdateWorkers {
		p.eg.Go(func() error {
			return p.processAccessTimeUpdates(p.quitChan)
		})
	}
	p.eg.Go(func() error {
		return p.backgroundRepair(p.quitChan)
	})
	p.eg.Go(func() error {
		err := p.migrateData(p.quitChan)
		if err != nil {
			alert.UnexpectedEvent("pebble_cache_error_migrating_keys", "err: %s", err)
		}
		return err
	})
	if *scanForOrphanedFiles {
		p.eg.Go(func() error {
			return p.deleteOrphanedFiles(p.quitChan)
		})
	}
	p.eg.Go(func() error {
		p.refreshMetrics(p.quitChan)
		return nil
	})
	p.eg.Go(func() error {
		p.watchExperiments(p.quitChan)
		return nil
	})
	p.eg.Go(func() error {
		p.watchPresenceCacheSize(p.quitChan)
		return nil
	})
	return nil
}

func (p *PebbleCache) Stop() error {
	log.Infof("Pebble Cache [%s]: beginning shutdown", p.name)
	close(p.quitChan)
	if err := p.eg.Wait(); err != nil {
		return err
	}
	log.Infof("Pebble Cache [%s]: waitgroups finished", p.name)

	// Flushed db after all waitgroups finished to reduce the change of lost
	// evictions during app restarts
	p.flushPartitionMetadata()
	if err := p.db.Flush(); err != nil {
		return err
	}
	log.Infof("Pebble Cache [%s]: db flushed", p.name)

	// Wait for all active requests to be finished.
	p.leaser.Close()

	log.Infof("Pebble Cache [%s]: finished serving requests", p.name)

	// Wait for all enqueued size updates to be processed.
	close(p.edits)
	if err := p.egSizeUpdates.Wait(); err != nil {
		return err
	}

	log.Infof("Pebble Cache [%s]: finished processing size updates", p.name)

	// Write out the final partition metadata.
	p.flushPartitionMetadata()

	if err := p.db.Flush(); err != nil {
		return err
	}
	log.Infof("Pebble Cache [%s]: db flushed again", p.name)

	if err := p.db.Close(); err != nil {
		return err
	}

	if err := p.locker.Close(); err != nil {
		return err
	}

	return nil
}
