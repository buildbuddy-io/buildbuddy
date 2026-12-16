package usagetracker

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/constants"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/keys"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/rbuilder"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/sender"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/jonboulle/clockwork"

	"github.com/docker/go-units"
	"github.com/hashicorp/serf/serf"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"golang.org/x/time/rate"

	pebble "github.com/buildbuddy-io/buildbuddy/enterprise/server/util/pebblev2"
	rfpb "github.com/buildbuddy-io/buildbuddy/proto/raft"
	rfspb "github.com/buildbuddy-io/buildbuddy/proto/raft_service"
	sgpb "github.com/buildbuddy-io/buildbuddy/proto/storage"
)

var (
	partitionUsageDeltaGossipThreshold = flag.Int("cache.raft.partition_usage_delta_bytes_threshold", 100e6, "Gossip partition usage information if it has changed by more than this amount since the last gossip.")
	localSizeUpdatePeriod              = flag.Duration("cache.raft.local_size_update_period", 10*time.Second, "How often we update local size updates.")
	evictionRateLimit                  = flag.Int("cache.raft.eviction_rate_limit", 300, "Maximum number of entries to evict per second (per partition).")
	minEvictionAge                     = flag.Duration("cache.raft.min_eviction_age", 6*time.Hour, "Don't evict anything unless it's been idle for at least this long")
	evictionSleepDuration              = flag.Duration("cache.raft.eviction_sleep_duration", 1*time.Second, "How long eviction sleeps when a partition is under its size limit or has no record that is old enough to evict. Set to 0 to disable sleeping (intended for tests).")
	evictionBatchSize                  = flag.Int("cache.raft.eviction_batch_size", 100, "Buffer this many writes before delete")
	numDeleteWorkers                   = flag.Int("cache.raft.num_delete_worker", 4, "Number of deletes in parallel")
	numGCSDeleteWorkers                = flag.Int("cache.raft.num_gcs_delete_worker", 32, "Number of parallel GCS blob deletion workers (per partition).")
	gcsDeleteBufferSize                = flag.Int("cache.raft.gcs_delete_buffer_size", 10000, "Buffer up to this many GCS deletion requests")
	gcsDeleteDrainTimeout              = flag.Duration("cache.raft.gcs_delete_drain_timeout", 10*time.Second, "Max time to spend draining buffered GCS deletes on shutdown.")
	atimeIndexBuildRateLimit           = flag.Int("cache.raft.atime_index_build_rate_limit", 20_000, "Maximum number of records to scan per second (per partition) while building the partition's atime index. Must be positive: eviction needs the index.")
	atimeIndexVerifyRateLimit          = flag.Int("cache.raft.atime_index_verify_rate_limit", 1000, "Maximum number of records to scan per second (per partition) when verifying the partition's atime index after it is built. The index is not verified if this is not positive.")
)

const (
	// evictionCutoffThreshold is the point above which the cache will be
	// considered to be full and eviction will kick in.
	EvictionCutoffThreshold = .90

	// How often stores will check whether to gossip usage data if it is
	// sufficiently different from the last broadcast.
	storePartitionUsageCheckInterval = 15 * time.Second

	// How often stores can go without broadcasting usage information.
	// Usage data will be gossiped after this time if no updated were triggered
	// based on data changes.
	storePartitionUsageMaxAge = 5 * time.Minute

	metricsRefreshPeriod = 30 * time.Second

	// atimeIndexVersion is stored in a partition's marker once its atime index
	// is built. Bump it to make every node build the index again.
	atimeIndexVersion = byte(1)

	// A pass over a partition's records uses a new snapshot this often. An
	// open snapshot keeps old data from being compacted away.
	atimeIndexMaxSnapshotAge = 30 * time.Second

	// A pass over a partition's records starts at most this often, so passes
	// that end right away (a small partition, an error) don't spin.
	atimeIndexMinPassPeriod = time.Minute

	// How long an initial (unbuilt) atime index pass waits for startup replicas
	// to finish opening before proceeding anyway so a stuck replica or dropped
	// ready event can never block indexing or eviction indefinitely.
	atimeIndexReplicasReadyWait = 30 * time.Second

	// An eviction scan of a partition's atime index ends after this long, so
	// the next one uses a new iterator. An open iterator keeps old data from
	// being compacted away.
	atimeIndexMaxScanDuration = 5 * time.Minute
)

type Tracker struct {
	gossipManager interfaces.GossipService
	node          *rfpb.NodeDescriptor
	partitions    []disk.Partition
	dbGetter      pebble.Leaser
	sender        *sender.Sender
	clock         clockwork.Clock

	mu            sync.Mutex
	byPartition   map[string]*partitionUsage
	lastBroadcast map[string]*sgpb.PartitionMetadata

	eg                                 *errgroup.Group
	egCancel                           context.CancelFunc
	partitionUsageDeltaGossipThreshold int
}

// LocalReplica identifies an open local replica hosted on this store and its
// current logical key span [Start, End).
type LocalReplica struct {
	RangeID   uint64
	ReplicaID uint64
	Start     []byte
	End       []byte
}

// LocalReplicaStatus describes whether this store currently hosts an open
// replica whose descriptor owns a logical key.
type LocalReplicaStatus int

const (
	// LocalReplicaPresent indicates the replica is open and its descriptor
	// contains the logical key.
	LocalReplicaPresent LocalReplicaStatus = iota
	// LocalReplicaNotOpen indicates the replica is not open on this store or
	// has no committed range descriptor yet (for example, transiently during a
	// split before commit, or for an unopened orphan).
	LocalReplicaNotOpen
	// LocalReplicaKeyOutOfRange indicates the replica is open with a range
	// descriptor, but the logical key lies outside [start, end).
	LocalReplicaKeyOutOfRange
)

type nodePartitionUsage struct {
	sizeBytes  int64
	lastUpdate time.Time
}

type evictionCandidate struct {
	keyBytes        []byte
	storageMetadata *sgpb.StorageMetadata
	sizeBytes       int64
	atime           time.Time
}

type metricSet struct {
	cachePartitionSizeBytes     prometheus.Gauge
	cachePartitionCapacityBytes prometheus.Gauge

	gcsDeleteDropped         prometheus.Counter
	cacheEvictionAgeMsec     prometheus.Observer
	cacheLastEvictionAgeUsec prometheus.Gauge
	cacheNumEvictions        prometheus.Counter
	cacheBytesEvicted        prometheus.Counter

	evictionGCSChanSize prometheus.Gauge

	atimeIndexBuilt                  prometheus.Gauge
	atimeIndexRepairs                prometheus.Counter
	atimeIndexSizeBytes              prometheus.Gauge
	atimeIndexSeekUsec               prometheus.Observer
	atimeIndexOrphansDeleted         prometheus.Counter
	atimeIndexEntriesReplicaNotOpen  prometheus.Counter
	atimeIndexEntriesKeyOutsideRange prometheus.Counter
	atimeIndexEntriesInvalidKey      prometheus.Counter
}

type partitionUsage struct {
	part disk.Partition

	dbGetter pebble.Leaser
	sender   *sender.Sender
	clock    clockwork.Clock

	// localReplicas returns the open local replicas belonging to a partition.
	localReplicas func(partitionID string) []LocalReplica
	// hasLocalReplica reports whether this node hosts open replica (rangeID,
	// replicaID) and whether its current descriptor contains logicalKey.
	hasLocalReplica func(rangeID, replicaID uint64, logicalKey []byte) LocalReplicaStatus
	// replicasReady, if non-nil, is closed once all replicas present at startup
	// have finished opening so an atime index build pass won't miss them.
	replicasReady <-chan struct{}
	// Limits the logging of records that have no local range.
	noRangeLog rate.Sometimes

	mu sync.RWMutex
	// Global view of usage, keyed by Node Host ID.
	nodes map[string]*nodePartitionUsage

	gcsDeletes chan *sgpb.StorageMetadata_GCSMetadata

	eg       *errgroup.Group
	egCancel context.CancelFunc

	// gcsDeleteEg runs the GCS-delete worker pool under its own lifecycle so
	// the producers (above) can be stopped first while the workers stay alive
	// to drain buffered deletes on shutdown. See drainGCSDeletes.
	gcsDeleteEg     *errgroup.Group
	gcsDeleteCancel context.CancelFunc

	sizeBytes int64

	evictionRateLimit     int
	evictionSleepDuration time.Duration
	minEvictionAge        time.Duration
	localSizeUpdatePeriod time.Duration
	evictionBatchSize     int
	numDeleteWorkers      int
	numGCSDeleteWorkers   int
	fileStorer            filestore.Store

	atimeIndexBuildRateLimit    int
	atimeIndexVerifyRateLimit   int
	atimeIndexMaxSnapshotAge    time.Duration
	atimeIndexReplicasReadyWait time.Duration

	metrics metricSet
}

func (pu *partitionUsage) LocalSizeBytes() int64 {
	db, err := pu.dbGetter.DB()
	if err != nil {
		log.Warningf("unable to get local size bytes for partition %q: %s", pu.part.ID, err)
		return 0
	}
	defer db.Close()
	// Each replica's data lives under its own c<rangeID>n<replicaID>- prefix
	// rather than a single contiguous partition prefix, so Pebble also holds
	// other partitions, local/meta state, and potentially unopened or orphaned
	// replicas. Sum only the open local replicas belonging to this partition,
	// scoped to each replica's current [Start, End) bounds so uncompacted
	// DeleteRange tombstones from a recent split don't double-count the moved
	// half.
	var sizeBytes uint64
	for _, lr := range pu.localReplicas(pu.part.ID) {
		start, end := keys.ReplicaDataBounds(lr.RangeID, lr.ReplicaID, lr.Start, lr.End)
		n, err := db.EstimateDiskUsage(start, end)
		if err != nil {
			log.Warningf("unable to get local size bytes for partition %q replica c%dn%d: %s", pu.part.ID, lr.RangeID, lr.ReplicaID, err)
			return 0
		}
		sizeBytes += n
	}
	// The partition's atime index takes up disk space too.
	idxStart, idxEnd := keys.AtimeIndexPartitionRange(pu.part.ID)
	idxSizeBytes, err := db.EstimateDiskUsage(idxStart, idxEnd)
	if err != nil {
		log.Warningf("unable to get atime index size bytes for partition %q: %s", pu.part.ID, err)
		return 0
	}
	pu.metrics.atimeIndexSizeBytes.Set(float64(idxSizeBytes))
	return int64(sizeBytes + idxSizeBytes)
}

func (pu *partitionUsage) updateLocalSizeBytes(ctx context.Context) {
	ticker := pu.clock.NewTicker(pu.localSizeUpdatePeriod)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.Chan():
			sizeBytes := pu.LocalSizeBytes()
			pu.mu.Lock()
			pu.sizeBytes = sizeBytes
			pu.mu.Unlock()
			pu.metrics.cachePartitionSizeBytes.Set(float64(sizeBytes))
			pu.metrics.cachePartitionCapacityBytes.Set(float64(pu.part.MaxSizeBytes))
		}
	}
}

func (pu *partitionUsage) globalSizeBytes() int64 {
	pu.mu.RLock()
	defer pu.mu.RUnlock()
	sizeBytes := int64(0)
	for _, nu := range pu.nodes {
		sizeBytes += nu.sizeBytes
	}
	return sizeBytes
}

func (pu *partitionUsage) RemoteUpdate(nhid string, update *sgpb.PartitionMetadata) {
	pu.mu.Lock()
	defer pu.mu.Unlock()
	n, ok := pu.nodes[nhid]
	if !ok {
		n = &nodePartitionUsage{}
		pu.nodes[nhid] = n
	}
	n.lastUpdate = time.Now()
	n.sizeBytes = update.GetSizeBytes()
}

// evictionKeyMeta is a key to evict with its eviction candidate.
type evictionKeyMeta = sender.KeyMeta[*evictionCandidate]

// deleteBatchResult tracks the outcome of evictions on one range.
type deleteBatchResult struct {
	evicted   []*evictionCandidate
	missing   []*evictionCandidate
	numFailed int
	lastErr   error
}

// deleteBatch evicts keys in one range.
//
// Per-key failures are returned in the result so successful deletes can still
// update metrics and enqueue GCS cleanup.
func (pu *partitionUsage) deleteBatch(ctx context.Context, c rfspb.ApiClient, h *rfpb.Header, keys []*evictionKeyMeta) (*deleteBatchResult, error) {
	batch := rbuilder.NewBatchBuilder().SetHeader(h)
	candidates := make([]*evictionCandidate, 0, len(keys))
	for _, k := range keys {
		candidate := k.Meta
		candidates = append(candidates, candidate)
		batch.Add(&rfpb.DeleteRequest{
			Key:        k.Key,
			MatchAtime: candidate.atime.UnixMicro(),
		})
	}
	batchCmd, err := batch.ToProto()
	if err != nil {
		return nil, fmt.Errorf("could not construct delete req proto: %s", err)
	}
	rsp, err := c.SyncPropose(ctx, &rfpb.SyncProposeRequest{
		Header: h,
		Batch:  batchCmd,
	})
	if err != nil {
		return nil, err
	}
	parsed := rbuilder.NewBatchResponseFromProto(rsp.GetBatch())
	res := &deleteBatchResult{}
	for i, candidate := range candidates {
		rsp, err := parsed.DeleteResponse(i)
		if err != nil {
			res.numFailed++
			res.lastErr = err
			continue
		}
		if rsp.GetMissing() {
			res.missing = append(res.missing, candidate)
		} else {
			res.evicted = append(res.evicted, candidate)
		}
	}
	return res, nil
}

func (pu *partitionUsage) sendDeleteRequests(ctx context.Context, keys []*evictionKeyMeta) {
	if len(keys) == 0 {
		return
	}
	start := pu.clock.Now()
	// Measure at return time, not when defer is registered.
	defer func() {
		metrics.RaftBatchDeleteDurationUsec.Observe(float64(pu.clock.Since(start).Microseconds()))
	}()

	// Eviction delete is replay-safe: a duplicate retry after the entry is gone
	// still returns success, so this path does not need sender-owned sessions.
	// If the delete was retried, even though the first attempt succeeded,
	// the second attempt will return missing=true, so metrics won't be
	// updated.
	rsps, err := pu.sender.RunMultiKey(ctx, keys, pu.deleteBatch)
	failed := err != nil
	if err != nil {
		log.Warning(err.Error())
	}
	for _, res := range rsps {
		if res.numFailed > 0 {
			failed = true
			log.Warningf("failed to evict %d keys in partition %s, last error: %s", res.numFailed, pu.part.ID, res.lastErr)
		}

		pu.updateEvictionMetrics(res.evicted)

		// Delete the blob even if the record was already gone: whoever deleted
		// the record may not have deleted its blob.
		for _, c := range slices.Concat(res.evicted, res.missing) {
			if gcsMD := c.storageMetadata.GetGcsMetadata(); gcsMD != nil {
				select {
				case pu.gcsDeletes <- gcsMD:
				default:
					pu.metrics.gcsDeleteDropped.Inc()
					log.Warningf("GCS deletion queue full, dropping delete request for blob %s", gcsMD.GetBlobName())
				}
			}
		}
	}
	if failed {
		metrics.RaftEvictionErrorCount.Inc()
	}
}

func (pu *partitionUsage) processGCSDeletions(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case gcsMD, ok := <-pu.gcsDeletes:
			if !ok {
				// Channel closed and drained on shutdown.
				return
			}
			err := pu.fileStorer.DeleteStoredBlob(ctx, gcsMD)
			metrics.RaftGCSEvictionCount.With(prometheus.Labels{
				metrics.PartitionID:              pu.part.ID,
				metrics.StatusHumanReadableLabel: status.MetricsLabel(err),
			}).Inc()
			if err != nil {
				log.Warningf("failed to delete blob %q: %s", gcsMD.GetBlobName(), err)
			}
		}
	}
}

// drainGCSDeletes waits for the GCS-delete workers to flush the buffered
// deletes, bounded by shutdownCtx (the shared drain budget). gcsDeletes is
// closed once the eviction loop stops, so the workers drain
// what's buffered and exit; here we wait for that, then cancel — releasing
// their context on success, or force-stopping them (abandoning whatever is
// left) when the budget runs out first.
func (pu *partitionUsage) drainGCSDeletes(shutdownCtx context.Context) {
	eg := pu.gcsDeleteEg
	if eg == nil {
		return
	}
	pu.gcsDeleteEg = nil // idempotent: a second Stop() is a no-op
	start := pu.clock.Now()
	if waitErrgroup(shutdownCtx, eg) {
		log.Infof("partition %q: drained GCS deletes in %s", pu.part.ID, pu.clock.Since(start))
	} else {
		log.Warningf("partition %q: GCS delete drain hit shutdown deadline after %s, %d deletes abandoned", pu.part.ID, pu.clock.Since(start), len(pu.gcsDeletes))
	}
	pu.gcsDeleteCancel()
}

func (pu *partitionUsage) evictionCutoffBytes() int64 {
	return int64(EvictionCutoffThreshold * float64(pu.part.MaxSizeBytes))
}

func (pu *partitionUsage) evictionLoop(ctx context.Context) {
	rateLimit := rate.Limit(pu.evictionRateLimit)
	if rateLimit <= 0 {
		rateLimit = rate.Inf
	}
	// The limiter is waited on once per batch.
	limiter := rate.NewLimiter(rateLimit, max(pu.evictionBatchSize, 1))
	for ctx.Err() == nil {
		if pu.globalSizeBytes() > pu.evictionCutoffBytes() {
			if err := pu.evictColdest(ctx, limiter); err != nil && ctx.Err() == nil {
				log.Warningf("partition %q: eviction failed: %s", pu.part.ID, err)
			}
		}
		select {
		case <-ctx.Done():
		case <-pu.clock.After(pu.evictionSleepDuration):
		}
	}
}

// evictColdest evicts records in atime order until the partition is under its
// size limit or no record is old enough. It returns once its deletes are done,
// so that the next call does not see the records it deleted.
func (pu *partitionUsage) evictColdest(ctx context.Context, limiter *rate.Limiter) error {
	// The deletes are waited on after the DB is released, so that a slow
	// delete cannot keep the DB from closing.
	var wg sync.WaitGroup
	defer wg.Wait()

	db, err := pu.dbGetter.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	workers := semaphore.NewWeighted(int64(max(pu.numDeleteWorkers, 1)))
	var batch []*evictionKeyMeta
	// send blocks while every delete worker is busy. It returns false if the
	// context is canceled.
	send := func() bool {
		if err := limiter.WaitN(ctx, len(batch)); err != nil {
			return false
		}
		if err := workers.Acquire(ctx, 1); err != nil {
			return false
		}
		b := batch
		batch = nil
		wg.Go(func() {
			defer workers.Release(1)
			pu.sendDeleteRequests(ctx, b)
		})
		return true
	}
	err = pu.scanAtimeIndex(ctx, db, func(c *evictionCandidate) bool {
		if pu.globalSizeBytes() <= pu.evictionCutoffBytes() {
			// The rest of the batch is not needed.
			batch = nil
			return false
		}
		batch = append(batch, sender.NewKeyMeta(c.keyBytes, c))
		return len(batch) < pu.evictionBatchSize || send()
	})
	if len(batch) > 0 {
		send()
	}
	return err
}

// scanAtimeIndex calls fn with the partition's records that are old enough to
// evict, coldest first, until fn returns false. It deletes the atime index
// entries that have no record.
func (pu *partitionUsage) scanAtimeIndex(ctx context.Context, db pebble.IPebbleDB, fn func(*evictionCandidate) bool) error {
	lower, upper := keys.AtimeIndexPartitionRange(pu.part.ID)
	iter, err := db.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return err
	}
	defer iter.Close()

	start := pu.clock.Now()
	valid := iter.First()
	// The seek steps over deleted entries that are not compacted away yet.
	pu.metrics.atimeIndexSeekUsec.Observe(float64(pu.clock.Since(start).Microseconds()))
	for ; valid && ctx.Err() == nil && pu.clock.Since(start) < atimeIndexMaxScanDuration; valid = iter.Next() {
		indexKey := iter.Key()
		_, atimeUsec, objectKey, err := keys.ParseAtimeIndexKey(indexKey)
		if err != nil {
			log.Warningf("partition %q: skipping atime index entry: %s", pu.part.ID, err)
			continue
		}
		if pu.clock.Since(time.UnixMicro(atimeUsec)) < pu.minEvictionAge {
			// Every later entry is newer.
			break
		}
		md, err := pu.recordForIndexEntry(db, indexKey, objectKey)
		if err != nil {
			log.Warningf("partition %q: skipping atime index entry %q: %s", pu.part.ID, indexKey, err)
			continue
		}
		if md == nil {
			if err := pu.deleteOrphanEntry(db, indexKey, objectKey); err != nil {
				return err
			}
			continue
		}
		// Checked after the record: an orphan entry can outlive its range.
		rangeID, replicaID, logicalKey, ok := keys.ParseReplicaDataKey(objectKey)
		if !ok {
			pu.metrics.atimeIndexEntriesInvalidKey.Inc()
			pu.noRangeLog.Do(func() {
				log.Warningf("partition %q: not evicting record %q: invalid replica data key", pu.part.ID, objectKey)
			})
			continue
		}
		switch pu.hasLocalReplica(rangeID, replicaID, logicalKey) {
		case LocalReplicaPresent:
		case LocalReplicaNotOpen:
			// A delete would not reach this node's copy of the record (e.g.
			// pre-commit split target or unopened orphan replica).
			pu.metrics.atimeIndexEntriesReplicaNotOpen.Inc()
			pu.noRangeLog.Do(func() {
				log.Warningf("partition %q: not evicting record %q: replica not open", pu.part.ID, objectKey)
			})
			continue
		case LocalReplicaKeyOutOfRange:
			pu.metrics.atimeIndexEntriesKeyOutsideRange.Inc()
			pu.noRangeLog.Do(func() {
				log.Warningf("partition %q: not evicting record %q: key outside range descriptor", pu.part.ID, objectKey)
			})
			continue
		}
		candidate := &evictionCandidate{
			keyBytes:        bytes.Clone(logicalKey),
			storageMetadata: md.GetStorageMetadata(),
			// The index entry counts toward the partition's size too.
			sizeBytes: int64(proto.Size(md) + len(objectKey) + len(indexKey)),
			atime:     time.UnixMicro(md.GetLastAccessUsec()),
		}
		if !fn(candidate) {
			break
		}
	}
	return iter.Error()
}

// recordForIndexEntry returns the record at objectKey if indexKey is its atime
// index entry, and nil otherwise.
func (pu *partitionUsage) recordForIndexEntry(db pebble.IPebbleDB, indexKey, objectKey []byte) (*sgpb.FileMetadata, error) {
	md := &sgpb.FileMetadata{}
	if err := pebble.GetProto(db, objectKey, md); status.IsNotFoundError(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	if !bytes.Equal(indexKey, keys.AtimeIndexKey(pu.part.ID, md.GetLastAccessUsec(), objectKey)) {
		return nil, nil
	}
	return md, nil
}

// deleteOrphanEntry deletes an atime index entry that has no record.
func (pu *partitionUsage) deleteOrphanEntry(db pebble.IPebbleDB, indexKey, objectKey []byte) error {
	// The iterator can be behind: the entry may be gone, with its record.
	_, closer, err := db.Get(indexKey)
	if err == pebble.ErrNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	closer.Close()
	if err := db.Delete(indexKey, pebble.NoSync); err != nil {
		return err
	}
	// A snapshot recovery may have written the record and this index entry
	// since the record was looked up. If so, put the index entry back.
	md, err := pu.recordForIndexEntry(db, indexKey, objectKey)
	if err != nil {
		return err
	}
	if md != nil {
		return db.Set(indexKey, nil, pebble.NoSync)
	}
	pu.metrics.atimeIndexOrphansDeleted.Inc()
	return nil
}

func (pu *partitionUsage) updateEvictionMetrics(candidates []*evictionCandidate) error {
	sizeBytes := float64(0)
	for _, c := range candidates {
		age := time.Since(c.atime)
		sizeBytes += float64(c.sizeBytes)
		pu.metrics.cacheEvictionAgeMsec.Observe(float64(age.Milliseconds()))
		pu.metrics.cacheLastEvictionAgeUsec.Set(float64(age.Microseconds()))
	}
	pu.metrics.cacheNumEvictions.Add(float64(len(candidates)))
	pu.metrics.cacheBytesEvicted.Add(sizeBytes)

	pu.mu.Lock()
	defer pu.mu.Unlock()
	localSizeBytes := float64(pu.sizeBytes)
	// Wait for a local size estimate before scaling remote estimates.
	if localSizeBytes <= 0 {
		return nil
	}

	// Assume eviction on all stores is happening at a similar rate as on the
	// current store and update the usage information speculatively since we
	// don't know when we'll receive the next usage update from remote stores.
	// When we do receive updates from other stores they will overwrite our
	// speculative numbers.
	for _, npu := range pu.nodes {
		npu.sizeBytes -= int64(sizeBytes * float64(npu.sizeBytes) / localSizeBytes)
		if npu.sizeBytes < 0 {
			npu.sizeBytes = 0
		}
	}

	return nil
}

// maintainAtimeIndex keeps the partition's atime index complete. Until the
// first pass completes, the partition is building. After that the apply path
// keeps the index complete, so a missing entry is a bug and is counted as a
// repair.
func (pu *partitionUsage) maintainAtimeIndex(ctx context.Context) {
	for ctx.Err() == nil {
		start := pu.clock.Now()
		if err := pu.atimeIndexPass(ctx); err != nil && ctx.Err() == nil {
			log.Warningf("partition %q: atime index pass failed: %s", pu.part.ID, err)
		}
		select {
		case <-ctx.Done():
			return
		case <-pu.clock.After(atimeIndexMinPassPeriod - pu.clock.Since(start)):
		}
	}
}

func (pu *partitionUsage) isAtimeIndexBuilt(markerKey []byte) (bool, error) {
	db, err := pu.dbGetter.DB()
	if err != nil {
		return false, err
	}
	defer db.Close()
	val, closer, err := db.Get(markerKey)
	if err == nil {
		built := bytes.Equal(val, []byte{atimeIndexVersion})
		closer.Close()
		return built, nil
	}
	if err == pebble.ErrNotFound {
		return false, nil
	}
	return false, err
}

func (pu *partitionUsage) waitForStartupReplicas(ctx context.Context) (timedOut bool, err error) {
	timer := pu.clock.NewTimer(pu.atimeIndexReplicasReadyWait)
	defer timer.Stop()
	select {
	case <-pu.replicasReady:
		return false, nil
	case <-timer.Chan():
		log.Warningf("partition %q: timed out waiting for startup replicas after %s; proceeding with atime index build", pu.part.ID, pu.atimeIndexReplicasReadyWait)
		return true, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

func (pu *partitionUsage) atimeIndexPass(ctx context.Context) error {
	markerKey := keys.AtimeIndexBuiltKey(pu.part.ID)
	built, err := pu.isAtimeIndexBuilt(markerKey)
	if err != nil {
		return err
	}
	replicasReadyTimedOut := false
	if !built {
		// Wait briefly for startup replicas to open before releasing the DB
		// lease so an initial build pass covers all local replicas, without
		// ever blocking forever if a replica stays stuck.
		replicasReadyTimedOut, err = pu.waitForStartupReplicas(ctx)
		if err != nil {
			return err
		}
	}

	db, err := pu.dbGetter.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	rateLimit := pu.atimeIndexBuildRateLimit
	if built {
		rateLimit = pu.atimeIndexVerifyRateLimit
		pu.metrics.atimeIndexBuilt.Set(1)
	} else {
		pu.metrics.atimeIndexBuilt.Set(0)
	}
	if rateLimit <= 0 {
		return nil
	}
	// Setting a burst higher than 1 reduces limiter overhead.
	limiter := rate.NewLimiter(rate.Limit(rateLimit), max(rateLimit/10, 1))
	start := pu.clock.Now()
	scanned, added := 0, 0
	// Snapshot the open local replicas at the start of the pass. Startup
	// replicas are already open (after waitForStartupReplicas); replicas added
	// mid-pass maintain their own atime index via writes, snapshot recovery,
	// and split ingest (and will be verified on the next pass); replicas
	// removed mid-pass simply scan empty or have stale entries dropped by
	// deleteOrphanEntry.
	for _, lr := range pu.localReplicas(pu.part.ID) {
		lower, upper := keys.ReplicaDataPrefixBounds(lr.RangeID, lr.ReplicaID)
		for lower != nil {
			var chunkScanned, chunkAdded int
			lower, chunkScanned, chunkAdded, err = pu.atimeIndexChunk(ctx, db, limiter, lower, upper, built)
			scanned += chunkScanned
			added += chunkAdded
			if err != nil {
				return err
			}
		}
	}
	if !built && !replicasReadyTimedOut {
		if err := db.Set(markerKey, []byte{atimeIndexVersion}, pebble.Sync); err != nil {
			return err
		}
		pu.metrics.atimeIndexBuilt.Set(1)
	}
	log.Infof("partition %q: atime index pass (built=%t): scanned %d records, added %d entries in %s", pu.part.ID, built, scanned, added, pu.clock.Since(start))
	return nil
}

func (pu *partitionUsage) atimeIndexChunk(ctx context.Context, db pebble.IPebbleDB, limiter *rate.Limiter, lower, upper []byte, built bool) (next []byte, scanned, added int, err error) {
	// Read records and entries from one snapshot: the apply path writes them together, so an entry missing here is really missing.
	snap := db.NewSnapshot()
	defer snap.Close()
	iter, err := snap.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return nil, 0, 0, err
	}
	defer iter.Close()

	start := pu.clock.Now()
	for iter.First(); iter.Valid(); iter.Next() {
		// Scan at least one record per chunk, so the pass makes progress.
		if scanned > 0 && pu.clock.Since(start) >= pu.atimeIndexMaxSnapshotAge {
			return bytes.Clone(iter.Key()), scanned, added, nil
		}
		if err := limiter.Wait(ctx); err != nil {
			return nil, scanned, added, err
		}
		scanned++
		var md sgpb.FileMetadataRaftFindView
		if err := md.UnmarshalWire(iter.Value()); err != nil {
			log.Warningf("partition %q: skipping non-FileMetadata key %q: %s", pu.part.ID, iter.Key(), err)
			continue
		}
		entryKey := keys.AtimeIndexKey(pu.part.ID, md.LastAccessUsec, iter.Key())
		_, closer, err := snap.Get(entryKey)
		if err == nil {
			// Found the correct atime index entry, so the index is complete for this record.
			closer.Close()
			continue
		}
		if err != pebble.ErrNotFound {
			return nil, scanned, added, err
		}
		if err := db.Set(entryKey, nil, pebble.NoSync); err != nil {
			return nil, scanned, added, err
		}
		added++
		if built {
			pu.metrics.atimeIndexRepairs.Inc()
			log.Warningf("partition %q: record %q (atime %d) had no atime index entry", pu.part.ID, iter.Key(), md.LastAccessUsec)
		}
	}
	return nil, scanned, added, iter.Error()
}

// deleteStaleAtimeIndexes deletes the atime index of every partition that is
// not in the configured partitions.
func deleteStaleAtimeIndexes(dbGetter pebble.Leaser, partitions []disk.Partition) error {
	db, err := dbGetter.DB()
	if err != nil {
		return err
	}
	defer db.Close()
	iter, err := db.NewIter(nil)
	if err != nil {
		return err
	}
	defer iter.Close()
	// One batch, so a marker never outlives its entries.
	wb := db.NewBatch()
	defer wb.Close()
	isStale := func(partID string) bool {
		return !slices.ContainsFunc(partitions, func(p disk.Partition) bool { return p.ID == partID })
	}

	markerPrefix := keys.AtimeIndexBuiltKey("")
	for valid := iter.SeekGE(markerPrefix); valid && bytes.HasPrefix(iter.Key(), markerPrefix); valid = iter.Next() {
		partID := string(iter.Key()[len(markerPrefix):])
		if !isStale(partID) {
			continue
		}
		log.Infof("Deleting the atime index marker of partition %q, which is not configured", partID)
		if err := wb.Delete(iter.Key(), nil /*ignored write options*/); err != nil {
			return err
		}
	}
	for valid := iter.SeekGE(keys.AtimeIndexPrefix); valid && bytes.HasPrefix(iter.Key(), keys.AtimeIndexPrefix); {
		partID, _, _, err := keys.ParseAtimeIndexKey(iter.Key())
		if err != nil {
			return err
		}
		if isStale(partID) {
			log.Infof("Deleting the atime index entries of partition %q, which is not configured", partID)
			start, end := keys.AtimeIndexPartitionRange(partID)
			if err := wb.DeleteRange(start, end, nil /*ignored write options*/); err != nil {
				return err
			}
		}
		// Skip to the next partition.
		valid = iter.SeekGE(keys.MakeKey(keys.AtimeIndexPrefix, []byte(partID), []byte{'/' + 1}))
	}
	if err := iter.Error(); err != nil {
		return err
	}
	if wb.Empty() {
		return nil
	}
	return wb.Commit(pebble.NoSync)
}

func New(
	sender *sender.Sender,
	dbGetter pebble.Leaser,
	gossipManager interfaces.GossipService,
	node *rfpb.NodeDescriptor,
	partitions []disk.Partition,
	clock clockwork.Clock,
	fileStorer filestore.Store,
	localReplicas func(partitionID string) []LocalReplica,
	hasLocalReplica func(rangeID, replicaID uint64, logicalKey []byte) LocalReplicaStatus,
	replicasReady <-chan struct{},
) (*Tracker, error) {
	if *atimeIndexBuildRateLimit <= 0 {
		return nil, status.FailedPreconditionErrorf("cache.raft.atime_index_build_rate_limit must be positive, got %d", *atimeIndexBuildRateLimit)
	}
	ut := &Tracker{
		gossipManager: gossipManager,
		node:          node,
		partitions:    partitions,
		dbGetter:      dbGetter,
		byPartition:   make(map[string]*partitionUsage),
		clock:         clock,
		lastBroadcast: make(map[string]*sgpb.PartitionMetadata),

		partitionUsageDeltaGossipThreshold: *partitionUsageDeltaGossipThreshold,
	}

	for _, p := range partitions {
		if p.SoftDeleted {
			continue
		}
		lbls := prometheus.Labels{metrics.PartitionID: p.ID, metrics.CacheNameLabel: constants.CacheName}
		partitionLabel := prometheus.Labels{metrics.PartitionID: p.ID}
		metricSet := metricSet{
			cachePartitionSizeBytes:     metrics.DiskCachePartitionSizeBytes.With(lbls),
			cachePartitionCapacityBytes: metrics.DiskCachePartitionCapacityBytes.With(lbls),
			gcsDeleteDropped:            metrics.RaftGCSDeleteDropped.With(partitionLabel),
			cacheEvictionAgeMsec:        metrics.DiskCacheEvictionAgeMsec.With(lbls),
			cacheLastEvictionAgeUsec:    metrics.DiskCacheLastEvictionAgeUsec.With(lbls),
			cacheNumEvictions:           metrics.DiskCacheNumEvictions.With(lbls),
			cacheBytesEvicted:           metrics.DiskCacheBytesEvicted.With(lbls),
			evictionGCSChanSize:         metrics.RaftEvictionGCSChanSize.With(partitionLabel),

			atimeIndexBuilt:                  metrics.RaftAtimeIndexBuilt.With(partitionLabel),
			atimeIndexRepairs:                metrics.RaftAtimeIndexMissingEntriesRepaired.With(partitionLabel),
			atimeIndexSizeBytes:              metrics.RaftAtimeIndexSizeBytes.With(partitionLabel),
			atimeIndexSeekUsec:               metrics.RaftAtimeIndexSeekDurationUsec.With(partitionLabel),
			atimeIndexOrphansDeleted:         metrics.RaftAtimeIndexOrphansDeleted.With(partitionLabel),
			atimeIndexEntriesReplicaNotOpen:  metrics.RaftAtimeIndexEntriesWithoutRange.With(prometheus.Labels{metrics.PartitionID: p.ID, metrics.RaftAtimeIndexSkipReasonLabel: "replica_not_open"}),
			atimeIndexEntriesKeyOutsideRange: metrics.RaftAtimeIndexEntriesWithoutRange.With(prometheus.Labels{metrics.PartitionID: p.ID, metrics.RaftAtimeIndexSkipReasonLabel: "key_outside_range"}),
			atimeIndexEntriesInvalidKey:      metrics.RaftAtimeIndexEntriesWithoutRange.With(prometheus.Labels{metrics.PartitionID: p.ID, metrics.RaftAtimeIndexSkipReasonLabel: "invalid_key"}),
		}
		u := &partitionUsage{
			part:                  p,
			sender:                sender,
			clock:                 clock,
			nodes:                 make(map[string]*nodePartitionUsage),
			dbGetter:              dbGetter,
			localReplicas:         localReplicas,
			hasLocalReplica:       hasLocalReplica,
			replicasReady:         replicasReady,
			noRangeLog:            rate.Sometimes{Interval: time.Minute},
			gcsDeletes:            make(chan *sgpb.StorageMetadata_GCSMetadata, *gcsDeleteBufferSize),
			evictionRateLimit:     *evictionRateLimit,
			evictionSleepDuration: *evictionSleepDuration,
			minEvictionAge:        *minEvictionAge,
			localSizeUpdatePeriod: *localSizeUpdatePeriod,
			evictionBatchSize:     *evictionBatchSize,
			numDeleteWorkers:      *numDeleteWorkers,
			numGCSDeleteWorkers:   *numGCSDeleteWorkers,
			fileStorer:            fileStorer,

			atimeIndexBuildRateLimit:    *atimeIndexBuildRateLimit,
			atimeIndexVerifyRateLimit:   *atimeIndexVerifyRateLimit,
			atimeIndexMaxSnapshotAge:    atimeIndexMaxSnapshotAge,
			atimeIndexReplicasReadyWait: atimeIndexReplicasReadyWait,

			metrics: metricSet,
		}
		ut.byPartition[p.ID] = u
	}

	gossipManager.AddListener(ut)
	return ut, nil
}

func (ut *Tracker) Start() {
	if err := deleteStaleAtimeIndexes(ut.dbGetter, ut.partitions); err != nil {
		// Harmless: the next start retries.
		log.Warningf("Failed to delete the atime indexes of removed partitions: %s", err)
	}
	for _, pu := range ut.byPartition {
		ctx, cancelFunc := context.WithCancel(context.Background())
		pu.egCancel = cancelFunc
		eg, gctx := errgroup.WithContext(ctx)
		pu.eg = eg
		pu.eg.Go(func() error {
			pu.evictionLoop(gctx)
			// Nothing else sends GCS deletes, so let the workers drain them.
			close(pu.gcsDeletes)
			return nil
		})
		// Run the GCS-delete workers under a separate errgroup/context so that
		// on shutdown we can stop the producers first and keep the workers
		// alive to drain the buffer (see drainGCSDeletes).
		gcsCtx, gcsCancel := context.WithCancel(context.Background())
		pu.gcsDeleteCancel = gcsCancel
		gcsEg, gcsGctx := errgroup.WithContext(gcsCtx)
		pu.gcsDeleteEg = gcsEg
		numGCSWorkers := max(pu.numGCSDeleteWorkers, 1)
		for range numGCSWorkers {
			pu.gcsDeleteEg.Go(func() error {
				pu.processGCSDeletions(gcsGctx)
				return nil
			})
		}
		pu.eg.Go(func() error {
			pu.updateLocalSizeBytes(gctx)
			return nil
		})
		pu.eg.Go(func() error {
			pu.maintainAtimeIndex(gctx)
			return nil
		})
	}

	ctx, cancelFunc := context.WithCancel(context.Background())
	ut.egCancel = cancelFunc

	eg, gctx := errgroup.WithContext(ctx)
	ut.eg = eg

	eg.Go(func() error {
		ut.broadcastLoop(gctx)
		return nil
	})
	eg.Go(func() error {
		ut.refreshMetrics(gctx)
		return nil
	})
}

// Stop shuts the tracker down. It honors ctx (the server's bounded shutdown
// grace) so it always returns within that budget: it drains buffered GCS
// deletes when there is time, and degrades to a clean abandon when there isn't.
func (ut *Tracker) Stop(ctx context.Context) {
	// A single drain budget for all partitions, measured from Stop and capped
	// by the shutdown grace.
	drainCtx, cancel := context.WithTimeout(ctx, *gcsDeleteDrainTimeout)
	defer cancel()

	if ut.egCancel != nil {
		ut.egCancel()
		waitErrgroup(ctx, ut.eg)
	}
	// Shut partitions down concurrently. Per partition, one goroutine stops the
	// producers (which closes gcsDeletes) while another drains the GCS workers;
	// both are bounded by drainCtx so Stop always returns within budget.
	var wg sync.WaitGroup
	for _, p := range ut.byPartition {
		wg.Go(func() {
			if p.egCancel != nil {
				p.egCancel()
				waitErrgroup(drainCtx, p.eg)
			}
		})
		wg.Go(func() {
			p.drainGCSDeletes(drainCtx)
		})
	}
	wg.Wait()
}

// waitErrgroup blocks until eg's goroutines finish or ctx is done. It returns
// true only if the errgroup finished first. The detached waiter goroutine
// leaks only if ctx wins and the group never finishes, which is fine during
// shutdown.
func waitErrgroup(ctx context.Context, eg *errgroup.Group) bool {
	done := make(chan struct{})
	go func() {
		eg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

func (ut *Tracker) Statusz(ctx context.Context) string {
	ut.mu.Lock()
	defer ut.mu.Unlock()
	var buf strings.Builder
	buf.WriteString("Partitions:\n")
	for _, p := range ut.partitions {
		buf.WriteString(fmt.Sprintf("\t%s\n", p.ID))
		u, ok := ut.byPartition[p.ID]
		if !ok {
			buf.WriteString("\t\tno data\n")
			continue
		}

		globalSizeBytes := u.globalSizeBytes()
		percentFull := (float64(globalSizeBytes) / float64(p.MaxSizeBytes)) * 100

		buf.WriteString(fmt.Sprintf("\t\tCapacity: %s / %s (%2.2f%% full)\n", units.BytesSize(float64(globalSizeBytes)), units.BytesSize(float64(p.MaxSizeBytes)), percentFull))

		u.mu.RLock()
		// Show nodes in a consistent order so that they don't jump around when
		// refreshing the statusz page.
		var nhids []string
		for nhid := range u.nodes {
			nhids = append(nhids, nhid)
		}
		sort.Strings(nhids)
		buf.WriteString("\t\tGlobal Usage:\n")
		for _, nhid := range nhids {
			nu, ok := u.nodes[nhid]
			if !ok {
				continue
			}
			buf.WriteString(fmt.Sprintf("\t\t\t%s: %s (last updated: %s)\n", nhid, units.BytesSize(float64(nu.sizeBytes)), nu.lastUpdate))
		}
		u.mu.RUnlock()
	}
	return buf.String()
}

func (ut *Tracker) OnEvent(updateType serf.EventType, event serf.Event) {
	if updateType != serf.EventUser {
		return
	}
	userEvent, ok := event.(serf.UserEvent)
	if !ok {
		return
	}
	if userEvent.Name != constants.NodePartitionUsageEvent {
		return
	}

	nu := &rfpb.NodePartitionUsage{}
	if err := proto.Unmarshal(userEvent.Payload, nu); err != nil {
		return
	}

	ut.RemoteUpdate(nu)
}

// RemoteUpdate processes a usage update broadcast by Raft stores.
// Note that this also includes data broadcast by the local store.
func (ut *Tracker) RemoteUpdate(usage *rfpb.NodePartitionUsage) {
	ut.mu.Lock()
	defer ut.mu.Unlock()

	nhid := usage.GetNode().GetNhid()
	for _, pu := range usage.GetPartitionUsage() {
		lpu, ok := ut.byPartition[pu.GetPartitionId()]
		if !ok {
			log.Warningf("unknown partition %q", pu.GetPartitionId())
			continue
		}
		lpu.RemoteUpdate(nhid, pu)
	}
}

func (ut *Tracker) refreshMetrics(ctx context.Context) {
	partitionUsages := make([]*partitionUsage, 0, len(ut.byPartition))
	ut.mu.Lock()
	for _, pu := range ut.byPartition {
		partitionUsages = append(partitionUsages, pu)
	}
	ut.mu.Unlock()

	ticker := ut.clock.NewTicker(metricsRefreshPeriod)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.Chan():
			for _, pu := range partitionUsages {
				pu.metrics.evictionGCSChanSize.Set(float64(len(pu.gcsDeletes)))
			}
		}
	}
}

func (ut *Tracker) computeUsage() *rfpb.NodePartitionUsage {
	ut.mu.Lock()
	defer ut.mu.Unlock()
	nu := &rfpb.NodePartitionUsage{
		Node: ut.node,
	}

	for _, p := range ut.partitions {
		up := &sgpb.PartitionMetadata{
			PartitionId: p.ID,
		}
		if u, ok := ut.byPartition[p.ID]; ok {
			u.mu.RLock()
			up.SizeBytes = u.sizeBytes
			u.mu.RUnlock()
		}
		nu.PartitionUsage = append(nu.PartitionUsage, up)
	}
	return nu
}

func (ut *Tracker) broadcastLoop(ctx context.Context) {
	idleTimer := ut.clock.NewTimer(storePartitionUsageMaxAge)
	ticker := ut.clock.NewTicker(storePartitionUsageCheckInterval)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.Chan():
			broadcasted, err := ut.broadcast(false /*=force*/)
			if err != nil {
				log.Warningf("could not gossip node partition usage info: %s", err)
			}
			if broadcasted {
				idleTimer.Reset(storePartitionUsageMaxAge)
			}
		case <-idleTimer.Chan():
			if _, err := ut.broadcast(true /*=force*/); err != nil {
				log.Warningf("could not gossip node partition usage info: %s", err)
			}
			idleTimer.Reset(storePartitionUsageMaxAge)
		}
	}
}

func (ut *Tracker) broadcast(force bool) (bool, error) {
	usage := ut.computeUsage()

	// If not forced, check whether there's enough changes to force a broadcast.
	if !force {
		significantChange := false
		ut.mu.Lock()
		for _, u := range usage.GetPartitionUsage() {
			lb, ok := ut.lastBroadcast[u.GetPartitionId()]
			if !ok || math.Abs(float64(u.GetSizeBytes()-lb.GetSizeBytes())) > float64(ut.partitionUsageDeltaGossipThreshold) {
				significantChange = true
				break
			}
		}
		ut.mu.Unlock()
		if !significantChange {
			return false, nil
		}
	}

	buf, err := proto.Marshal(usage)
	if err != nil {
		return false, err
	}

	if err := ut.gossipManager.SendUserEvent(constants.NodePartitionUsageEvent, buf, false /*coalesce*/); err != nil {
		return false, err
	}
	log.Debugf("usagetracker sent node partition usage event (force=%t) %+v", force, usage)

	ut.mu.Lock()
	defer ut.mu.Unlock()
	for _, u := range usage.GetPartitionUsage() {
		ut.lastBroadcast[u.GetPartitionId()] = u
	}

	return true, nil
}

type watermark struct {
	timestamp time.Time
	sizeBytes int64
}

func (ut *Tracker) TestingWaitForGC(ctx context.Context) error {
	lastSize := make(map[string]watermark)
	for {
		ut.mu.Lock()
		partitionUsage := ut.byPartition
		ut.mu.Unlock()

		done := 0
		for _, pu := range partitionUsage {
			db, err := pu.dbGetter.DB()
			if err != nil {
				log.Warningf("failed to get db: %s", db)
				break
			}
			db.Flush()
			for _, lr := range pu.localReplicas(pu.part.ID) {
				start, end := keys.ReplicaDataPrefixBounds(lr.RangeID, lr.ReplicaID)
				db.Compact(start, end, false /*parallelize*/)
			}
			// LocalSizeBytes counts the atime index, so compact it too.
			idxStart, idxEnd := keys.AtimeIndexPartitionRange(pu.part.ID)
			db.Compact(idxStart, idxEnd, false /*parallelize*/)
			db.Close()
			totalSizeBytes := pu.LocalSizeBytes()
			// A test's fake clock can keep gossip from reporting the size.
			pu.RemoteUpdate(ut.node.GetNhid(), &sgpb.PartitionMetadata{SizeBytes: totalSizeBytes})
			maxAllowedSize := pu.evictionCutoffBytes()
			if lastSize[pu.part.ID].sizeBytes != totalSizeBytes {
				lastSize[pu.part.ID] = watermark{
					timestamp: time.Now(),
					sizeBytes: totalSizeBytes,
				}
			} else {
				if size := lastSize[pu.part.ID].sizeBytes; size > 0 && time.Since(lastSize[pu.part.ID].timestamp) > 3*time.Second {
					log.Warningf("LRU not making progress: size is %s, maxAllowedSize is %s", units.HumanSize(float64(size)), units.HumanSize(float64(maxAllowedSize)))
				}
			}
			if totalSizeBytes <= maxAllowedSize {
				done += 1
			}
		}
		if done == len(partitionUsage) {
			break
		}
		select {
		case <-ctx.Done():
			return status.CanceledError("context canceled waiting for GC")
		default:
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil
}
