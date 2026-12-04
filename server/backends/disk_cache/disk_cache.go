package disk_cache

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/ioutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/statusz"
	"github.com/docker/go-units"
	"github.com/elastic/gosigar"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
	"golang.org/x/text/language"
	"golang.org/x/text/message"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	cache_config "github.com/buildbuddy-io/buildbuddy/server/cache/config"
)

const (
	// cutoffThreshold is the point above which a janitor thread will run
	// and delete the oldest items from the cache.
	janitorCutoffThreshold = .90

	// janitorCheckPeriod is how often the janitor thread will wake up to
	// check the cache size.
	janitorCheckPeriod = 100 * time.Millisecond

	// refreshMetricsPeriod is how often we update polled metrics.
	refreshMetricsPeriod = 5 * time.Second

	// staleFilePeriod is the timeframe after which an empty or temp file will be considered stale and eligible
	// for automatic deletion
	staleFilePeriod = 15 * time.Minute

	// cacheName is used for reporting metrics and statusz
	cacheName = "disk_cache"

	DefaultPartitionID       = "default"
	PartitionDirectoryPrefix = "PT"
	HashPrefixDirPrefixLen   = 4
	V2Dir                    = "v2"
)

var (
	rootDirectoryFlag     = flag.String("cache.disk.root_directory", "", "The root directory to store all blobs in, if using disk based storage.")
	partitionsFlag        = flag.Slice("cache.disk.partitions", []disk.Partition{}, "")
	partitionMappingsFlag = flag.Slice("cache.disk.partition_mappings", []disk.PartitionMapping{}, "")
	useV2LayoutFlag       = flag.Bool("cache.disk.use_v2_layout", false, "If enabled, files will be stored using the v2 layout. See disk_cache.MigrateToV2Layout for a description.")

	migrateDiskCacheToV2AndExit = flag.Bool("migrate_disk_cache_to_v2_and_exit", false, "If true, attempt to migrate disk cache to v2 layout.")
)

type Options struct {
	RootDirectory     string
	Partitions        []disk.Partition
	PartitionMappings []disk.PartitionMapping
	UseV2Layout       bool
	ForceV1Layout     bool
}

// MigrateToV2Layout restructures the files under the root directory to conform to the "v2" layout.
// Difference between v1 and v2:
//   - Digests are now placed under a subdirectory based on the first 4 characters of the hash to avoid directories
//     with large number of files.
//   - Files in the default partition are now placed under a "PTdefault" partition subdirectory to be consistent with
//     other partitions.
//
// TODO(vadim): make this automatic so we can migrate onprem customers
func MigrateToV2Layout(rootDir string) error {
	log.Info("Starting digest migration.")
	numMigrated := 0
	start := time.Now()
	var dirsToDelete []string
	walkFn := func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relPath, err := filepath.Rel(rootDir, path)
		if err != nil {
			return status.InternalErrorf("Could not compute %q relative to %q", path, rootDir)
		}
		if d.IsDir() {
			// Don't need to do anything for files already under the v2 directory.
			if relPath == V2Dir {
				return filepath.SkipDir
			}
			if path != rootDir {
				dirsToDelete = append(dirsToDelete, path)
			}
			return nil
		}

		info, err := d.Info()
		if err != nil {
			return err
		}

		if len(info.Name()) < HashPrefixDirPrefixLen {
			return status.InternalErrorf("File %q is an invalid digest", path)
		}

		newRoot := filepath.Join(rootDir, V2Dir)
		if !strings.HasPrefix(relPath, PartitionDirectoryPrefix) {
			newRoot = filepath.Join(newRoot, PartitionDirectoryPrefix+DefaultPartitionID)
		}

		newDir := filepath.Join(newRoot, filepath.Dir(relPath), info.Name()[0:HashPrefixDirPrefixLen])
		newPath := filepath.Join(newDir, info.Name())

		if err := os.MkdirAll(newDir, 0755); err != nil {
			return status.InternalErrorf("Could not create destination dir %q: %s", newDir, err)
		}

		if err := os.Rename(path, newPath); err != nil {
			return status.InternalErrorf("Could not rename %q -> %q: %s", path, newPath, err)
		}

		numMigrated++
		if numMigrated%1_000_000 == 0 {
			log.Infof("Migrated %d files in %s.", numMigrated, time.Since(start))
			log.Infof("Most recent migration: %q -> %q", path, newPath)
		}

		return nil
	}
	if err := filepath.WalkDir(rootDir, walkFn); err != nil {
		return err
	}
	for _, d := range slices.Backward(dirsToDelete) {
		if err := os.Remove(d); err != nil {
			log.Warningf("Could not delete directory %q: %s", d, err)
		}
	}
	log.Infof("Migrated %d digests in %s.", numMigrated, time.Since(start))
	return nil
}

// DiskCache stores data on disk as files.
// It is broken up into partitions which are independent and maintain their own LRUs.
type DiskCache struct {
	env               environment.Env
	useV2Layout       bool
	partitions        map[string]*partition
	partitionMappings []disk.PartitionMapping
	defaultPartition  *partition

	// quit is closed by Stop to stop the background goroutines, which
	// goroutines tracks. stopMu guards closing quit and starting goroutines,
	// so that none start after Stop.
	stopMu     sync.Mutex
	quit       chan struct{}
	goroutines sync.WaitGroup
}

// Register registers the disk cache for use in a real environment.
// For testing, use NewDiskCache directly.
func Register(env *real_environment.RealEnv) error {
	if *rootDirectoryFlag == "" {
		return nil
	}
	if env.GetCache() != nil {
		log.Warningf("Overriding configured cache with disk_cache.")
	}
	dc := &Options{
		RootDirectory:     *rootDirectoryFlag,
		Partitions:        *partitionsFlag,
		PartitionMappings: *partitionMappingsFlag,
		UseV2Layout:       *useV2LayoutFlag,
	}
	c, err := NewDiskCache(env, dc, cache_config.MaxSizeBytes())
	if err != nil {
		return status.InternalErrorf("Error configuring cache: %s", err)
	}
	env.SetCache(c)
	// We only export prometheus stats in Register() because otherwise tests
	// would have to worry about tearing down the cache to avoid errors while
	// refreshing stats for a root dir that has already been removed.
	c.startRefreshMetrics(dc.RootDirectory)
	return nil
}

func NewDiskCache(env environment.Env, opts *Options, defaultMaxSizeBytes int64) (*DiskCache, error) {
	if opts.RootDirectory == "" {
		return nil, status.FailedPreconditionError("Disk cache root directory must be set")
	}

	if *migrateDiskCacheToV2AndExit {
		if err := MigrateToV2Layout(opts.RootDirectory); err != nil {
			log.Errorf("Migration failed: %s", err)
			os.Exit(1)
		}
		os.Exit(0)
	}

	useV2Layout := opts.UseV2Layout
	// Logic to auto-promote new users to v2 layout.
	if !useV2Layout && !opts.ForceV1Layout {
		// Assume v2 layout if the v2 dir already exists.
		v2Dir := filepath.Join(opts.RootDirectory, V2Dir)
		_, err := os.Stat(v2Dir)
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		if err == nil {
			log.Infof("Auto-enabling v2 layout due to existence of v2 directory.")
			useV2Layout = true
		}

		// Start with v2 layout if root directory is empty.
		if !useV2Layout {
			files, err := os.ReadDir(opts.RootDirectory)
			if err != nil && !os.IsNotExist(err) {
				return nil, err
			}
			if len(files) == 0 {
				log.Infof("Auto-enabling v2 layout for new cache.")
				useV2Layout = true
			}
		}
	}

	c := &DiskCache{
		env:               env,
		partitionMappings: opts.PartitionMappings,
		useV2Layout:       useV2Layout,
		quit:              make(chan struct{}),
	}
	if err := c.initPartitions(opts, defaultMaxSizeBytes); err != nil {
		// Stop the goroutines of any partitions that were started.
		c.Stop()
		return nil, err
	}

	env.GetHealthChecker().RegisterShutdownFunction(func(ctx context.Context) error {
		return c.Stop()
	})

	statusz.AddSection(cacheName, "On disk LRU cache", c)
	return c, nil
}

// initPartitions creates the cache's partitions, which start background
// goroutines.
func (c *DiskCache) initPartitions(opts *Options, defaultMaxSizeBytes int64) error {
	partitions := make(map[string]*partition)
	var defaultPartition *partition
	for _, pc := range opts.Partitions {
		rootDir := opts.RootDirectory
		if c.useV2Layout {
			rootDir = filepath.Join(rootDir, V2Dir)
		}

		if pc.ID != DefaultPartitionID || c.useV2Layout {
			if pc.ID == "" {
				return status.InvalidArgumentError("Non-default partition %q must have a valid ID")
			}
			rootDir = filepath.Join(rootDir, PartitionDirectoryPrefix+pc.ID)
		}

		p, err := c.newPartition(pc.ID, rootDir, pc.MaxSizeBytes, c.useV2Layout)
		if err != nil {
			return err
		}
		partitions[pc.ID] = p
		if pc.ID == DefaultPartitionID {
			defaultPartition = p
		}
	}
	if defaultPartition == nil {
		rootDir := opts.RootDirectory
		if c.useV2Layout {
			rootDir = filepath.Join(rootDir, V2Dir, PartitionDirectoryPrefix+DefaultPartitionID)
		}
		p, err := c.newPartition(DefaultPartitionID, rootDir, defaultMaxSizeBytes, c.useV2Layout)
		if err != nil {
			return err
		}
		defaultPartition = p
		partitions[DefaultPartitionID] = p
	}

	c.partitions = partitions
	c.defaultPartition = defaultPartition
	return nil
}

// Stop stops the cache's background goroutines and waits for them to exit.
func (c *DiskCache) Stop() error {
	c.stopMu.Lock()
	if !c.isStopped() {
		close(c.quit)
	}
	c.stopMu.Unlock()
	c.goroutines.Wait()
	return nil
}

func (c *DiskCache) isStopped() bool {
	select {
	case <-c.quit:
		return true
	default:
		return false
	}
}

// every runs f every period until the cache is stopped. It does nothing if
// the cache is already stopped.
func (c *DiskCache) every(period time.Duration, f func()) {
	c.stopMu.Lock()
	defer c.stopMu.Unlock()
	if c.isStopped() {
		return
	}
	c.goroutines.Go(func() {
		for {
			select {
			case <-c.quit:
				return
			case <-time.After(period):
			}
			f()
		}
	})
}

func (c *DiskCache) startRefreshMetrics(rootDirectory string) {
	c.every(refreshMetricsPeriod, func() {
		fsu := gosigar.FileSystemUsage{}
		if err := fsu.Get(rootDirectory); err != nil {
			log.Warningf("could not retrieve filesystem stats: %s", err)
		} else {
			metrics.DiskCacheFilesystemTotalBytes.With(prometheus.Labels{metrics.CacheNameLabel: cacheName}).Set(float64(fsu.Total))
			metrics.DiskCacheFilesystemAvailBytes.With(prometheus.Labels{metrics.CacheNameLabel: cacheName}).Set(float64(fsu.Avail))
		}
	})
}

func (c *DiskCache) IsV2Layout() bool {
	return c.useV2Layout
}

func (c *DiskCache) getPartition(ctx context.Context, remoteInstanceName string) (*partition, error) {
	user, err := c.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return c.defaultPartition, nil
	}
	for _, m := range c.partitionMappings {
		if m.GroupID == user.GetGroupID() && strings.HasPrefix(remoteInstanceName, m.Prefix) {
			p, ok := c.partitions[m.PartitionID]
			if !ok {
				return nil, status.NotFoundErrorf("Mapping to unknown partition %q", m.PartitionID)
			}
			return p, nil
		}
	}
	return c.defaultPartition, nil
}

func (c *DiskCache) Statusz(ctx context.Context) string {
	var buf strings.Builder
	for _, p := range c.partitions {
		buf.WriteString(p.Statusz(ctx))
	}
	return buf.String()
}

func (c *DiskCache) Contains(ctx context.Context, r *rspb.ResourceName) (bool, error) {
	p, err := c.getPartition(ctx, r.GetInstanceName())
	if err != nil {
		return false, err
	}

	record, err := p.lruGet(ctx, r)
	contains := record != nil
	return contains, err
}

func (c *DiskCache) Metadata(ctx context.Context, r *rspb.ResourceName) (*interfaces.CacheMetadata, error) {
	p, err := c.getPartition(ctx, r.GetInstanceName())
	if err != nil {
		return nil, err
	}

	d := r.GetDigest()
	lruRecord, err := p.lruGet(ctx, r)
	if err != nil {
		return nil, err
	}
	if lruRecord == nil {
		return nil, status.NotFoundErrorf("Digest '%s/%d' not found in cache", d.GetHash(), d.GetSizeBytes())
	}

	fileInfo, err := os.Stat(lruRecord.FullPath())
	if err != nil {
		return nil, err
	}

	lastUseNanos := getLastUseNanos(fileInfo)
	lastModifyNanos := getLastModifyTimeNanos(fileInfo)

	// TODO - Add digest size support for AC
	digestSizeBytes := int64(-1)
	if r.GetCacheType() == rspb.CacheType_CAS {
		digestSizeBytes = fileInfo.Size()
	}

	return &interfaces.CacheMetadata{
		StoredSizeBytes:    fileInfo.Size(),
		DigestSizeBytes:    digestSizeBytes,
		LastAccessTimeUsec: lastUseNanos / 1000,
		LastModifyTimeUsec: lastModifyNanos / 1000,
	}, nil
}

func (c *DiskCache) FindMissing(ctx context.Context, resources []*rspb.ResourceName) ([]*repb.Digest, error) {
	if len(resources) == 0 {
		return nil, nil
	}
	remoteInstanceName := resources[0].GetInstanceName()

	p, err := c.getPartition(ctx, remoteInstanceName)
	if err != nil {
		return nil, err
	}

	return p.findMissing(ctx, resources)
}

func (c *DiskCache) Get(ctx context.Context, r *rspb.ResourceName) (interfaces.CacheValue, error) {
	p, err := c.getPartition(ctx, r.GetInstanceName())
	if err != nil {
		return interfaces.CacheValue{}, err
	}
	data, err := p.get(ctx, r)
	if err != nil {
		return interfaces.CacheValue{}, err
	}
	return interfaces.CacheValue{Data: data}, nil
}

func (c *DiskCache) GetWithMetadata(ctx context.Context, r *rspb.ResourceName) (interfaces.CacheValue, *interfaces.CacheMetadata, error) {
	data, err := c.Get(ctx, r)
	if err != nil {
		return interfaces.CacheValue{}, nil, err
	}
	md, err := c.Metadata(ctx, r)
	if err != nil {
		return interfaces.CacheValue{}, nil, err
	}
	return data, md, nil
}

func (c *DiskCache) GetMulti(ctx context.Context, resources []*rspb.ResourceName) (map[*repb.Digest]interfaces.CacheValue, error) {
	if len(resources) == 0 {
		return nil, nil
	}
	remoteInstanceName := resources[0].GetInstanceName()
	p, err := c.getPartition(ctx, remoteInstanceName)
	if err != nil {
		return nil, err
	}
	return p.getMulti(ctx, resources)
}

func (c *DiskCache) Set(ctx context.Context, r *rspb.ResourceName, val interfaces.CacheValue) error {
	p, err := c.getPartition(ctx, r.GetInstanceName())
	if err != nil {
		return err
	}
	return p.set(ctx, r, val.Data)
}

func (c *DiskCache) SetMulti(ctx context.Context, kvs map[*rspb.ResourceName]interfaces.CacheValue) error {
	if len(kvs) == 0 {
		return nil
	}
	var instanceName string
	for rn := range kvs {
		instanceName = rn.GetInstanceName()
		break
	}

	p, err := c.getPartition(ctx, instanceName)
	if err != nil {
		return err
	}
	return p.setMulti(ctx, kvs)
}

func (c *DiskCache) Delete(ctx context.Context, r *rspb.ResourceName) error {
	p, err := c.getPartition(ctx, r.GetInstanceName())
	if err != nil {
		return err
	}
	return p.delete(ctx, r)
}

func (c *DiskCache) Reader(ctx context.Context, r *rspb.ResourceName, uncompressedOffset, limit int64) (io.ReadCloser, error) {
	p, err := c.getPartition(ctx, r.GetInstanceName())
	if err != nil {
		return nil, err
	}
	return p.reader(ctx, r, uncompressedOffset, limit)
}

func (c *DiskCache) Writer(ctx context.Context, r *rspb.ResourceName) (interfaces.CommittedWriteCloser, error) {
	p, err := c.getPartition(ctx, r.GetInstanceName())
	if err != nil {
		return nil, err
	}
	return p.writer(ctx, r)
}

func (c *DiskCache) WaitUntilMapped() {
	for _, p := range c.partitions {
		p.WaitUntilMapped()
	}
}

func (c *DiskCache) WithinTargetSize() bool {
	for _, p := range c.partitions {
		if !p.withinTargetSize() {
			return false
		}
	}
	return true
}

// We keep a record (in memory) of file atime (Last Access Time) and size, and
// when our cache reaches maxSize we remove the oldest files. Rather than
// serialize this ledger, we regenerate it from scratch on startup by looking
// at the filesystem.
type partition struct {
	id               string
	useV2Layout      bool
	mu               sync.RWMutex
	rootDir          string
	maxSizeBytes     int64
	targetSizeBytes  int64
	lru              lru.LRU[*fileRecord]
	fileChannel      chan *fileRecord
	diskIsMapped     bool
	doneAsyncLoading chan struct{}
	lastGCTime       time.Time
	stringLock       sync.RWMutex
	internedStrings  map[string]string
}

func (c *DiskCache) newPartition(id string, rootDir string, maxSizeBytes int64, useV2Layout bool) (*partition, error) {
	targetSizeBytes := int64(float64(maxSizeBytes) * janitorCutoffThreshold)
	p := &partition{
		id:               id,
		useV2Layout:      useV2Layout,
		maxSizeBytes:     maxSizeBytes,
		targetSizeBytes:  targetSizeBytes,
		rootDir:          filepath.Clean(rootDir),
		fileChannel:      make(chan *fileRecord),
		internedStrings:  make(map[string]string, 0),
		doneAsyncLoading: make(chan struct{}),
	}
	config := &lru.Config[*fileRecord]{
		MaxSize: maxSizeBytes,
		OnEvict: p.evictFn,
		SizeFn:  sizeFn,
		// Update LRU entries in place to prevent overwrites from deleting the
		// file (via evictFn).
		UpdateInPlace: true,
	}
	l, err := lru.New[*fileRecord](config)
	if err != nil {
		return nil, err
	}
	p.lru = l
	if err := p.initializeCache(); err != nil {
		return nil, err
	}
	c.every(janitorCheckPeriod, func() {
		for !c.isStopped() && p.reduceCacheSize() {
		}
	})
	c.every(refreshMetricsPeriod, p.refreshMetrics)
	return p, nil
}

// fileRecord is the data struct we store in the LRU cache
type fileRecord struct {
	key *fileKey
	// Size of the data on disk. Multiple of filesystem block size.
	// NOT the actual size of the digest.
	sizeOnDiskBytes int64
}

// timestampedFileRecord is a wrapper for fileRecord that contains additional metadata that does not need to be
// written in the value field to the LRU cache
type timestampedFileRecord struct {
	*fileRecord
	lastUseNanos int64
}

func (fr *fileRecord) FullPath() string {
	return fr.key.FullPath()
}

func sizeFn(value *fileRecord) int64 {
	return value.sizeOnDiskBytes
}

func getLastUseNanos(info os.FileInfo) int64 {
	stat := info.Sys().(*syscall.Stat_t)
	// Super Gross! https://github.com/golang/go/issues/31735
	value := reflect.ValueOf(stat)
	var ts syscall.Timespec
	if timeField := value.Elem().FieldByName("Atimespec"); timeField.IsValid() {
		ts = timeField.Interface().(syscall.Timespec)
	} else if timeField := value.Elem().FieldByName("Atim"); timeField.IsValid() {
		ts = timeField.Interface().(syscall.Timespec)
	} else {
		ts = syscall.Timespec{}
	}
	return time.Unix(ts.Sec, ts.Nsec).UnixNano()
}

func getLastModifyTimeNanos(info os.FileInfo) int64 {
	stat := info.Sys().(*syscall.Stat_t)
	// Super Gross! https://github.com/golang/go/issues/31735
	value := reflect.ValueOf(stat)
	var ts syscall.Timespec
	if timeField := value.Elem().FieldByName("Mtimespec"); timeField.IsValid() {
		ts = timeField.Interface().(syscall.Timespec)
	} else if timeField := value.Elem().FieldByName("Mtim"); timeField.IsValid() {
		ts = timeField.Interface().(syscall.Timespec)
	} else {
		ts = syscall.Timespec{}
	}
	return time.Unix(ts.Sec, ts.Nsec).UnixNano()
}

func makeRecordFromPath(key *fileKey, fullPath string) (*fileRecord, error) {
	info, err := os.Stat(fullPath)
	if err != nil {
		return nil, err
	}
	return makeRecordFromInfo(key, info), nil
}

func makeRecordFromInfo(key *fileKey, info fs.FileInfo) *fileRecord {
	stat := info.Sys().(*syscall.Stat_t)
	// Stat always returns number of 512 byte blocks, regardless of the FS
	// settings.
	sizeOnDisk := stat.Blocks * 512
	return &fileRecord{
		key:             key,
		sizeOnDiskBytes: sizeOnDisk,
	}
}

func (p *partition) evictFn(key string, v *fileRecord, reason lru.EvictionReason) {
	i, err := os.Stat(v.FullPath())
	if err == nil {
		lastUse := time.Unix(0, getLastUseNanos(i))
		age := time.Since(lastUse)
		// Only update metrics if the value was evicted because of capacity
		// constraints (and not because of a manual deletion).
		if reason == lru.SizeEviction {
			lbls := prometheus.Labels{metrics.PartitionID: p.id, metrics.CacheNameLabel: cacheName}
			metrics.DiskCacheLastEvictionAgeUsec.With(lbls).Set(float64(age.Microseconds()))
			metrics.DiskCacheNumEvictions.With(lbls).Inc()
			metrics.DiskCacheEvictionAgeMsec.With(lbls).Observe(float64(age.Milliseconds()))
		}
	}
	if err := disk.DeleteFile(context.TODO(), v.FullPath()); err != nil {
		log.Warningf("Could not delete evicted file: %s", err)
	}
}

func (p *partition) internString(s string) string {
	p.stringLock.RLock()
	v, ok := p.internedStrings[s]
	p.stringLock.RUnlock()
	if ok {
		return v
	}
	p.stringLock.Lock()
	p.internedStrings[s] = s
	p.stringLock.Unlock()
	return s
}

func (p *partition) makeTimestampedRecordFromPathAndFileInfo(fullPath string, info os.FileInfo) (*timestampedFileRecord, error) {
	fk := &fileKey{}
	if err := fk.FromPartitionAndPath(p, fullPath); err != nil {
		return nil, err
	}
	return &timestampedFileRecord{
		fileRecord:   makeRecordFromInfo(fk, info),
		lastUseNanos: getLastUseNanos(info),
	}, nil
}

func (p *partition) WaitUntilMapped() {
	<-p.doneAsyncLoading
}

func (p *partition) Statusz(ctx context.Context) string {
	p.mu.Lock()
	defer p.mu.Unlock()

	pr := message.NewPrinter(language.English)

	buf := "<br>"
	buf += fmt.Sprintf("<div>Partition %q</div>", p.id)
	buf += fmt.Sprintf("<div>Root directory: %s</div>", p.rootDir)
	percentFull := float64(p.lru.Size()) / float64(p.maxSizeBytes) * 100.0
	buf += fmt.Sprintf("<div>Items: %s</div>", pr.Sprint(p.lru.Len()))
	buf += fmt.Sprintf("<div>Capacity: %s / %s (%2.2f%% full)</div>", units.BytesSize(float64(p.lru.Size())), units.BytesSize(float64(p.maxSizeBytes)), percentFull)
	buf += fmt.Sprintf("<div>Mapped into LRU: %t</div>", p.diskIsMapped)
	buf += fmt.Sprintf("<div>GC Last run: %s</div>", p.lastGCTime.Format("Jan 02, 2006 15:04:05 MST"))
	return buf
}

func (p *partition) withinTargetSize() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lru.Size() < p.targetSizeBytes
}

func (p *partition) reduceCacheSize() bool {
	if p.withinTargetSize() {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	fr, ok := p.lru.RemoveOldest()
	if !ok {
		return false // should never happen
	}
	log.Debugf("Delete thread removed item from cache with key %v.", fr.key)
	p.lastGCTime = time.Now()
	return true
}

func (p *partition) refreshMetrics() {
	p.mu.Lock()
	defer p.mu.Unlock()
	lbls := prometheus.Labels{metrics.PartitionID: p.id, metrics.CacheNameLabel: cacheName}
	metrics.DiskCachePartitionSizeBytes.With(lbls).Set(float64(p.lru.Size()))
	metrics.DiskCachePartitionCapacityBytes.With(lbls).Set(float64(p.maxSizeBytes))
	metrics.DiskCachePartitionNumItems.With(prometheus.Labels{
		metrics.PartitionID:    p.id,
		metrics.CacheNameLabel: cacheName,
		metrics.CacheTypeLabel: "all"}).Set(float64(p.lru.Len()))
}

func (p *partition) initializeCache() error {
	if err := disk.EnsureDirectoryExists(p.rootDir); err != nil {
		return err
	}

	go func() {
		start := time.Now()
		timestampedRecords := make([]*timestampedFileRecord, 0)
		inFlightRecords := make([]*fileRecord, 0)
		finishedFileChannel := make(chan struct{})
		go func() {
			for record := range p.fileChannel {
				inFlightRecords = append(inFlightRecords, record)
			}
			close(finishedFileChannel)
		}()
		walkFn := func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				// Originally there was just one "partition" with its contents under the root directory.
				// Additional partition directories live under the root as well and they need to be ignored
				// when initializing the default partition.
				if !p.useV2Layout && p.id == DefaultPartitionID && strings.HasPrefix(d.Name(), PartitionDirectoryPrefix) {
					return filepath.SkipDir
				}
				return nil
			}

			info, err := d.Info()
			if err != nil {
				// File disappeared since the directory entries were read.
				// We handle streamed writes by writing to a temp file & then renaming it so it's possible that
				// we can come across some temp files that disappear.
				if os.IsNotExist(err) {
					return nil
				}
				return err
			}
			if info.Size() == 0 {
				if isStaleFile(info) {
					log.Debugf("Deleting 0 length file: %q", path)
					err = os.Remove(path)
					if err != nil {
						log.Warningf("Could not delete 0 length file %q: %s", path, err)
					}
				}
				return nil
			}
			timestampedRecord, err := p.makeTimestampedRecordFromPathAndFileInfo(path, info)
			if err != nil {
				if disk.IsWriteTempFile(path) {
					if isStaleFile(info) {
						err = os.Remove(path)
						if err != nil {
							log.Warningf("Could not delete stale temp file %q (size %d): %s", path, info.Size(), err)
						}
					}
					return nil
				}
				log.Infof("Skipping unrecognized file %q (size %d): %s", path, info.Size(), err)
				return nil
			}
			timestampedRecords = append(timestampedRecords, timestampedRecord)
			if len(timestampedRecords)%1e6 == 0 {
				log.Printf("Disk Cache: progress: scanned %d files in %s...", len(timestampedRecords), time.Since(start))
			}
			return nil
		}
		if err := filepath.WalkDir(p.rootDir, walkFn); err != nil {
			alert.UnexpectedEvent("disk_cache_error_walking_directory", "err: %s", err)
		}

		// Sort entries by descending ATime.
		sort.Slice(timestampedRecords, func(i, j int) bool { return timestampedRecords[i].lastUseNanos > timestampedRecords[j].lastUseNanos })

		p.mu.Lock()
		// Populate our LRU with everything we scanned from disk, until the LRU reaches capacity.
		for _, timestampedRecord := range timestampedRecords {
			record := timestampedRecord.fileRecord
			if added := p.lru.PushBack(record.FullPath(), record); !added {
				break
			}
		}

		// Add in-flight records to the LRU. These were new files
		// touched during the loading phase, so we assume they are new
		// enough to just add to the top of the LRU without sorting.
		close(p.fileChannel)
		<-finishedFileChannel
		for _, record := range inFlightRecords {
			p.lruAdd(record)
		}
		inFlightRecords = nil
		log.Infof("DiskCache partition %q: loaded %d files in %s", p.id, len(timestampedRecords), time.Since(start))
		log.Infof("Finished initializing disk cache partition %q at %q. Current size: %d (max: %d) bytes", p.id, p.rootDir, p.lru.Size(), p.maxSizeBytes)

		p.diskIsMapped = true
		close(p.doneAsyncLoading)
		p.mu.Unlock()
	}()
	return nil
}

func isStaleFile(info fs.FileInfo) bool {
	return time.Since(info.ModTime()) > staleFilePeriod
}

func decodeDigest(d string) ([]byte, error) {
	src := []byte(d)
	dst := make([]byte, hex.DecodedLen(len(src)))
	_, err := hex.Decode(dst, src)
	if err != nil {
		return nil, err
	}
	return dst, nil
}

func parseFilePath(rootDir, fullPath string, useV2Layout bool) (cacheType rspb.CacheType, userPrefix, remoteInstanceName string, digestBytes []byte, err error) {
	p := strings.TrimPrefix(fullPath, rootDir+"/")
	parts := strings.Split(p, "/")

	parseError := func() error {
		return status.FailedPreconditionErrorf("file %q did not match expected format.", fullPath)
	}

	// pull group off the front
	if len(parts) > 0 {
		userPrefix = parts[0]
		parts = parts[1:]
	} else {
		err = parseError()
		return
	}

	// pull digest off the end
	if len(parts) > 0 {
		db, decodeErr := decodeDigest(parts[len(parts)-1])
		if decodeErr != nil {
			err = parseError()
			return
		}
		digestBytes = db
		parts = parts[:len(parts)-1]
	} else {
		err = parseError()
		return
	}

	// If this is a v2-formatted path, remove the hash prefix dir
	if useV2Layout {
		if len(parts) > 0 {
			prefixPart := parts[len(parts)-1]
			if len(prefixPart) != HashPrefixDirPrefixLen {
				err = parseError()
				return
			}
			parts = parts[:len(parts)-1]
		} else {
			err = parseError()
			return
		}
	}

	// If this is an /ac/ directory, this was an actionCache item
	// otherwise it was a CAS item.
	if len(parts) > 0 && parts[len(parts)-1] == "ac" {
		cacheType = rspb.CacheType_AC
		parts = parts[:len(parts)-1]
	} else {
		cacheType = rspb.CacheType_CAS
	}

	if len(parts) > 0 {
		remoteInstanceName = strings.Join(parts, "/")
	}
	return
}

type fileKey struct {
	part               *partition
	cacheType          rspb.CacheType
	userPrefix         string
	remoteInstanceName string
	digestBytes        []byte
}

func (fk *fileKey) FromPartitionAndPath(part *partition, fullPath string) error {
	fk.part = part

	cacheType, userPrefix, remoteInstanceName, digestBytes, err := parseFilePath(fk.part.rootDir, fullPath, fk.part.useV2Layout)
	if err != nil {
		return err
	}

	fk.userPrefix = fk.part.internString(userPrefix)
	fk.digestBytes = digestBytes
	fk.cacheType = cacheType
	fk.remoteInstanceName = fk.part.internString(remoteInstanceName)

	return nil
}

func (fk *fileKey) FullPath() string {
	hashPrefixDir := ""
	digestHash := hex.EncodeToString(fk.digestBytes)
	if fk.part.useV2Layout {
		hashPrefixDir = digestHash[0:HashPrefixDirPrefixLen] + "/"
	}
	return filepath.Join(fk.part.rootDir, fk.userPrefix, fk.remoteInstanceName, digest.CacheTypeToPrefix(fk.cacheType), hashPrefixDir+digestHash)
}

func (p *partition) key(ctx context.Context, pbRN *rspb.ResourceName) (*fileKey, error) {
	rn := digest.ResourceNameFromProto(pbRN)
	if err := rn.Validate(); err != nil {
		return nil, err
	}
	hash := rn.GetDigest().GetHash()

	userPrefix, err := prefix.UserPrefixFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if len(hash) < HashPrefixDirPrefixLen {
		alert.UnexpectedEvent("disk_cache_digest_too_short", "digest hash %q is too short", hash)
		return nil, status.FailedPreconditionErrorf("digest hash %q is way too short!", hash)
	}

	digestBytes, err := decodeDigest(hash)
	if err != nil {
		return nil, err
	}
	return &fileKey{
		part:               p,
		cacheType:          rn.GetCacheType(),
		userPrefix:         p.internString(userPrefix),
		remoteInstanceName: p.internString(rn.GetInstanceName()),
		digestBytes:        digestBytes,
	}, nil
}

func (p *partition) lruAdd(record *fileRecord) {
	p.lru.Add(record.FullPath(), record)
}

// Adds a single file, using the provided path, to the LRU.
// NB: Callers are responsible for locking the LRU before calling this function.
func (p *partition) addFileToLRUIfExists(key *fileKey) *fileRecord {
	if p.diskIsMapped {
		return nil
	}
	info, err := os.Stat(key.FullPath())
	if err == nil {
		if info.Size() == 0 {
			log.Debugf("Skipping 0 length file: %q", key.FullPath())
			return nil
		}
		record := makeRecordFromInfo(key, info)
		p.fileChannel <- record
		p.lruAdd(record)
		return record
	}
	return nil
}

func (p *partition) lruGet(ctx context.Context, rn *rspb.ResourceName) (*fileRecord, error) {
	k, err := p.key(ctx, rn)
	if err != nil {
		return nil, err
	}
	// Bazel does frequent "contains" checks, so we want to make this fast.
	// We could check the disk and see if the file exists, because it's
	// possible the file has been deleted out from under us, but in the
	// interest of performance we just check our local records.

	// Why do we "use" the entry? (AKA mark it as not ready for eviction)
	// From the protocol description:
	// Implementations SHOULD ensure that any blobs referenced from the
	// [ContentAddressableStorage][build.bazel.remote.execution.v2.ContentAddressableStorage]
	// are available at the time of returning the
	// [ActionResult][build.bazel.remote.execution.v2.ActionResult] and will be
	// for some period of time afterwards. The TTLs of the referenced blobs SHOULD be increased
	// if necessary and applicable.
	p.mu.Lock()
	defer p.mu.Unlock()
	v, ok := p.lru.Get(k.FullPath())
	if ok {
		return v, nil
	}
	if !p.diskIsMapped {
		// OK if we're here it means the disk contents are still being loaded
		// into the LRU. But we still need to return an answer! So we'll go
		// check the FS, and if the file is there we'll add it to the LRU.
		lruRecord := p.addFileToLRUIfExists(k)
		return lruRecord, nil
	}
	return nil, nil
}

func (p *partition) findMissing(ctx context.Context, resources []*rspb.ResourceName) ([]*repb.Digest, error) {
	lock := sync.RWMutex{} // protects(missing)
	var missing []*repb.Digest
	eg, ctx := errgroup.WithContext(ctx)

	for _, r := range resources {
		fetchFn := func(r *rspb.ResourceName) {
			eg.Go(func() error {
				record, err := p.lruGet(ctx, r)
				// NotFoundError is never returned from lruGet above, so
				// we don't check for it.
				if err != nil {
					return err
				}
				if record == nil {
					lock.Lock()
					missing = append(missing, r.GetDigest())
					lock.Unlock()
				}
				return nil
			})
		}
		fetchFn(r)
	}

	if err := eg.Wait(); err != nil {
		return nil, err
	}

	return missing, nil
}

func (p *partition) get(ctx context.Context, r *rspb.ResourceName) ([]byte, error) {
	k, err := p.key(ctx, r)
	if err != nil {
		return nil, err
	}
	buf, err := disk.ReadFile(ctx, k.FullPath())
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		p.lru.Remove(k.FullPath()) // remove it just in case
		return nil, status.NotFoundErrorf("DiskCache missing file: %s", err)
	}

	if p.lru.Contains(k.FullPath()) {
		p.lru.Get(k.FullPath()) // mark the file as used.
	} else if !p.diskIsMapped {
		p.addFileToLRUIfExists(k)
	}
	return buf, nil
}

func (p *partition) getMulti(ctx context.Context, resources []*rspb.ResourceName) (map[*repb.Digest]interfaces.CacheValue, error) {
	lock := sync.RWMutex{} // protects(foundMap)
	foundMap := make(map[*repb.Digest]interfaces.CacheValue, len(resources))
	eg, ctx := errgroup.WithContext(ctx)

	for _, r := range resources {
		fetchFn := func(r *rspb.ResourceName) {
			eg.Go(func() error {
				d := r.GetDigest()
				data, err := p.get(ctx, r)
				if status.IsNotFoundError(err) {
					return nil
				}
				if err != nil {
					return err
				}
				lock.Lock()
				foundMap[d] = interfaces.CacheValue{Data: data}
				lock.Unlock()
				return nil
			})
		}
		fetchFn(r)
	}

	if err := eg.Wait(); err != nil {
		return nil, err
	}

	return foundMap, nil
}

func (p *partition) set(ctx context.Context, r *rspb.ResourceName, data []byte) error {
	k, err := p.key(ctx, r)
	if err != nil {
		return err
	}
	n, err := disk.WriteFile(ctx, k.FullPath(), data)
	if err != nil {
		// If we had an error writing the file, just return that.
		return err
	}
	record, err := makeRecordFromPath(k, k.FullPath())
	if err != nil {
		return err
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.lruAdd(record)
	metrics.DiskCacheAddedFileSizeBytes.With(prometheus.Labels{metrics.CacheNameLabel: cacheName}).Observe(float64(n))
	return err
}

func (p *partition) setMulti(ctx context.Context, kvs map[*rspb.ResourceName]interfaces.CacheValue) error {
	for rn, val := range kvs {
		if err := p.set(ctx, rn, val.Data); err != nil {
			return err
		}
	}
	return nil
}

func (p *partition) delete(ctx context.Context, r *rspb.ResourceName) error {
	k, err := p.key(ctx, r)
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	removed := p.lru.Remove(k.FullPath())
	if !removed {
		d := r.GetDigest()
		return status.NotFoundErrorf("digest %s/%d not found in disk cache", d.GetHash(), d.GetSizeBytes())
	}
	return nil
}

func (p *partition) reader(ctx context.Context, rn *rspb.ResourceName, offset, limit int64) (io.ReadCloser, error) {
	k, err := p.key(ctx, rn)
	if err != nil {
		return nil, err
	}
	// Can't specify length because this might be ActionCache
	r, err := disk.FileReader(ctx, k.FullPath(), offset, limit)
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		p.lru.Remove(k.FullPath()) // remove it just in case
		return nil, status.NotFoundErrorf("DiskCache missing file: %s", err)
	} else {
		p.lru.Get(k.FullPath()) // mark the file as used.
	}
	return r, nil
}

type dbCloseFn func(totalBytesWritten int64) error
type checkOversizeFn func(n int) error
type dbWriteOnClose struct {
	io.WriteCloser
	closeFn      dbCloseFn
	bytesWritten int64
}

func (d *dbWriteOnClose) Write(data []byte) (int, error) {
	n, err := d.WriteCloser.Write(data)
	d.bytesWritten += int64(n)
	return n, err
}

func (d *dbWriteOnClose) Close() error {
	if err := d.WriteCloser.Close(); err != nil {
		return err
	}
	return d.closeFn(d.bytesWritten)
}

func (p *partition) writer(ctx context.Context, r *rspb.ResourceName) (interfaces.CommittedWriteCloser, error) {
	k, err := p.key(ctx, r)
	if err != nil {
		return nil, err
	}

	p.mu.Lock()
	alreadyExists := p.diskIsMapped && p.lru.Contains(k.FullPath())
	p.mu.Unlock()

	if alreadyExists {
		metrics.DiskCacheDuplicateWrites.With(prometheus.Labels{metrics.CacheNameLabel: cacheName}).Inc()
		metrics.DiskCacheDuplicateWritesBytes.With(prometheus.Labels{metrics.CacheNameLabel: cacheName}).Add(float64(r.GetDigest().GetSizeBytes()))
	}

	fw, err := disk.FileWriter(ctx, k.FullPath())
	if err != nil {
		return nil, err
	}
	cwc := ioutil.NewCustomCommitWriteCloser(fw)
	cwc.SetCommitFn(func(totalBytesWritten int64) error {
		record, err := makeRecordFromPath(k, k.FullPath())
		if err != nil {
			return err
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		p.lruAdd(record)
		metrics.DiskCacheAddedFileSizeBytes.With(prometheus.Labels{metrics.CacheNameLabel: cacheName}).Observe(float64(totalBytesWritten))
		return nil
	})
	return cwc, nil
}

func (c *DiskCache) Partition(ctx context.Context, remoteInstanceName string) (string, error) {
	partition, err := c.getPartition(ctx, remoteInstanceName)
	if err != nil {
		return "", err
	}
	return partition.id, nil
}

func (c *DiskCache) SupportsCompressor(compressor repb.Compressor_Value) bool {
	return compressor == repb.Compressor_IDENTITY
}

func (c *DiskCache) RegisterAtimeUpdater(updater interfaces.DigestOperator) error {
	return status.UnimplementedError("disk_cache.RegisterAtimeUpdater() unsupported")
}
