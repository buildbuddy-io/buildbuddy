package copy_on_write

import (
	"context"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/snaputil"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/resources"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/boundedstack"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/lockmap"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/tracing"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sys/unix"
	"golang.org/x/time/rate"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
)

const (
	// Suffix used for dirtied chunks.
	dirtySuffix = ".dirty"

	// The capacity of the buffer of chunks that are waiting to be eagerly
	// fetched. We don't want this to be too big, because otherwise we'd waste
	// resources fetching chunks that are unlikely to be used.
	eagerFetchBufferCapacity = 100

	// If we access a chunk, we will queue this number of contiguous chunks
	// to be eagerly fetched in the background, anticipating that they will
	// also be accessed.
	defaultNumChunksToEagerFetch = 32

	// Number of goroutines to run concurrently to handle LRU evictions.
	lruEvictionConcurrency = 2
)

var (
	maxEagerFetchesPerSec = flag.Int("executor.snaploader_max_eager_fetches_per_sec", 1000, "Max number of chunks snaploader can eagerly fetch in the background per second.")
	eagerFetchConcurrency = flag.Int("executor.snaploader_eager_fetch_concurrency", 32, "Max number of goroutines allowed to run concurrently when eagerly fetching chunks.")

	debugValidateMmapFileSize = flag.Bool("debug_validate_mmap_file_size", false, "Validate memory-mapped file size when mapping.", flag.Internal)
)

// Total number of mmapped bytes by file name. The map value is an int64 pointer
// which should be atomically updated. This backs the mapped bytes gauge vector
// metric.
var mmappedBytes sync.Map

func ResetMmmapedBytesMetricForTest() {
	mmappedBytes = sync.Map{}
	metrics.COWSnapshotMemoryMappedBytes.Reset()
}

func updateMmappedBytesMetric(delta int64, fileNameLabel string) {
	gaugeValPtr, _ := mmappedBytes.LoadOrStore(fileNameLabel, new(int64))
	metrics.COWSnapshotMemoryMappedBytes.
		With(prometheus.Labels{metrics.FileName: fileNameLabel}).
		Set(float64(atomic.AddInt64(gaugeValPtr.(*int64), delta)))
}

type usageSummary struct {
	totalCount    int
	totalDuration time.Duration
}

// WriteEvent describes a write to one chunk.
type WriteEvent struct {
	// Offset is the byte offset within the entire COWStore where the write began.
	Offset int64
	// Length is the number of bytes written.
	Length int64
	// ChunkIndex is the index of the chunk within the COWStore.
	ChunkIndex int64
}

// OnWrite is called after each successful chunk-level write. Events never span
// a chunk boundary.
type OnWrite func(WriteEvent)

// COWStore To enable copy-on-write support for a file, it can be split into
// chunks of equal size. Just before a chunk is first written to, the chunk is first
// copied, and the write is then applied to the copy.
//
// A COWStore can be created either by splitting a file into chunks, or loading
// chunks from a directory containing artifacts exported by a COWStore instance.
//
// A COWStore supports concurrent reads/writes
type COWStore struct {
	ctx                context.Context
	env                environment.Env
	remoteInstanceName string
	name               string

	// Whether the store supports remote fetching/caching of artifacts
	// in addition to local caching
	remoteEnabled bool

	// storeLock locks the entire store.
	// It can be used to prevent concurrent map access of chunks and dirty.
	// storeLock has worse performance, so use chunkLock when possible.
	storeLock sync.RWMutex
	// chunkLock can be used to lock a single chunk, to synchronize simultaneous
	// access on that chunk (i.e. two goroutines trying to initialize and copy a chunk
	// at the same time).
	chunkLock lockmap.Locker[int64]

	// chunks is a mapping of chunk offset to the backing data store
	chunks map[int64]*Mmap
	// Indexes of chunks which have been copied from the original chunks due to
	// writes.
	dirty map[int64]bool
	// partiallyMapped contains indexes of chunks that must be handled
	// specially due to memory balloon expansion (if enabled).
	//
	// A chunk is partially mapped if certain pages within the chunk have been
	// removed through balloon expansion. If a chunk is not partially mapped,
	// the entire chunk (of multiple pages) can safely be page faulted in in a
	// single operation. If a chunk is partially mapped, removed pages must be handled
	// differently, so each page must be page faulted in individually.
	partiallyMapped map[int64]bool
	// Dir where all chunk data is stored.
	dataDir string

	// Size of each chunk, except for possibly the last chunk.
	chunkSizeBytes int64
	// Total size in bytes. Note that this cannot be computed by simply
	// multiplying the number of chunks by chunkSizeBytes, because the last
	// chunk is allowed to be shorter than the rest of the chunks.
	totalSizeBytes int64
	// Number of bytes transferred during each IO operation. This is determined
	// by the filesystem on which the chunks are stored.
	ioBlockSize int64

	// Concurrency-safe pool of buffers that can be used for copying chunks
	copyBufPool sync.Pool

	// Chunk offsets to be eagerly fetched. This is using a bounded stack data
	// structure so that if the buffer is full, a new item can still be appended,
	// evicting the least recently added chunk.
	// Read without locks by page fault handlers, so it must be atomic.
	eagerFetchStack  atomic.Pointer[boundedstack.BoundedStack[int64]]
	eagerFetchEg     *errgroup.Group
	eagerFetchChunks int
	quitOnce         sync.Once
	quitChan         chan struct{}

	// usageLock protects chunkOperationToUsageSummary
	usageLock                    sync.Mutex
	chunkOperationToUsageSummary map[string]usageSummary

	// LRU used to limit the number of chunks that can be mmapped at once.
	mmapLRU *MmapLRU

	// OnWrite is called after each successful chunk-level write. Events never span
	// a chunk boundary.
	onWrite OnWrite
}

type COWOptions struct {
	ChunkSizeBytes     int64
	TotalSizeBytes     int64
	DataDir            string
	RemoteInstanceName string
	RemoteEnabled      bool

	// EagerFetchChunks controls how many chunks following an accessed chunk are
	// fetched speculatively. If unset, the default eager-fetch window is used.
	EagerFetchChunks int

	// By default, mmapped chunks are managed by the executor-wide shared LRU.
	//
	// If MaxMmappedChunks is set, this store will create its own LRU sized to hold
	// a max of that many chunks. This is useful for sequential access patterns where we
	// don't want recently touched chunks to stay mmapped longer than necessary.
	// This is useful when we're writing a snapshot file, for example, but should
	// never be set for a COWStore that is being used by a guest and will have
	// non-sequential access patterns.
	//
	// When this is set, we disable eager fetching. If chunks are expected to be accessed sequentially,
	// pre-fetching farther ahead could cause unnecessary churn in the LRU.
	MaxMmappedChunks int64
}

// NewCOWStore creates a COWStore from the given chunks. The chunks should be
// open initially, and will be closed when calling Close on the returned
// COWStore.
func NewCOWStore(ctx context.Context, env environment.Env, name string, chunks []*Mmap, opts COWOptions) (*COWStore, error) {
	stat, err := os.Stat(opts.DataDir)
	if err != nil {
		return nil, err
	}
	chunkMap := make(map[int64]*Mmap, len(chunks))
	for _, c := range chunks {
		chunkMap[c.Offset] = c
	}

	eagerFetchChunks := opts.EagerFetchChunks
	if eagerFetchChunks <= 0 {
		eagerFetchChunks = defaultNumChunksToEagerFetch
	}

	var lru *MmapLRU
	var eagerFetchStack *boundedstack.BoundedStack[int64]
	if opts.MaxMmappedChunks > 0 {
		// If reads/writes are expected to be sequential, we should only need a max of 2 chunks mmapped when accessing at chunk boundaries.
		// Set the limit to 4 chunks to add a bit of buffer.
		lru, err = NewMmapLRU(opts.ChunkSizeBytes * opts.MaxMmappedChunks)
		if err != nil {
			return nil, err
		}
	} else {
		lru, err = GetSharedMmapLRU(opts.DataDir)
		if err != nil {
			return nil, err
		}
		eagerFetchStack, err = boundedstack.New[int64](eagerFetchBufferCapacity)
		if err != nil {
			return nil, err
		}
	}

	s := &COWStore{
		name:               name,
		ctx:                ctx,
		env:                env,
		remoteInstanceName: opts.RemoteInstanceName,
		remoteEnabled:      opts.RemoteEnabled,
		chunkLock:          lockmap.New[int64](),
		chunks:             chunkMap,
		dirty:              make(map[int64]bool, 0),
		partiallyMapped:    make(map[int64]bool, 0),
		dataDir:            opts.DataDir,
		copyBufPool: sync.Pool{
			New: func() any {
				b := make([]byte, opts.ChunkSizeBytes)
				return &b
			},
		},
		chunkSizeBytes:               opts.ChunkSizeBytes,
		totalSizeBytes:               opts.TotalSizeBytes,
		ioBlockSize:                  int64(stat.Sys().(*syscall.Stat_t).Blksize),
		eagerFetchEg:                 &errgroup.Group{},
		eagerFetchChunks:             eagerFetchChunks,
		quitChan:                     make(chan struct{}),
		chunkOperationToUsageSummary: make(map[string]usageSummary, 0),
		mmapLRU:                      lru,
	}
	s.eagerFetchStack.Store(eagerFetchStack)

	// Stores that manage their own LRU (opts.MaxMmappedChunks > 0) are expected to be accessed
	// sequentially. If chunks are accessed once in order,
	// pre-fetching farther ahead could cause unnecessary churn in the LRU, so we disable eager fetching.
	if opts.MaxMmappedChunks == 0 {
		s.eagerFetchEg.Go(func() error {
			s.eagerFetchChunksInBackground()
			return nil
		})
	}

	return s, nil
}

// GetRelativeOffsetFromChunkStart returns the relative offset from the
// beginning of the chunk
//
// Ex. Let's say there are 100B chunks. For input offset 205, chunkStartOffset
// would be 200, and this would return 5
func (c *COWStore) GetRelativeOffsetFromChunkStart(offset uintptr) uintptr {
	chunkStartOffset := c.ChunkStartOffset(int64(offset))
	chunkRelativeAddress := offset - uintptr(chunkStartOffset)
	return chunkRelativeAddress
}

// AcquireUFFDChunk maps the chunk containing offset for a UFFD copy. The chunk
// stays locked until release; it then stays mapped only if an LRU tracks it.
func (c *COWStore) AcquireUFFDChunk(offset uintptr) (addr uintptr, size int64, release func(), err error) {
	defer c.updateUsageSummary("AcquireUFFDChunk", time.Now())
	start := c.ChunkStartOffset(int64(offset))
	c.eagerFetchNextChunks(start)
	unlock := c.chunkLock.RLock(start)
	c.storeLock.RLock()
	m := c.chunks[start]
	c.storeLock.RUnlock()
	size = c.calculateChunkSize(start)
	if m == nil {
		return memoryAddress(getZeroBuf(c.chunkSizeBytes)), size, unlock, nil
	}
	// Use a shared read-only mapping when eligible; otherwise fall back to a
	// private mapping whose LRU residency is managed under m.mu below.
	if data, unpin, ok, err := m.pinShared(); err != nil {
		unlock()
		return 0, 0, nil, err
	} else if ok {
		return memoryAddress(data), size, func() {
			unpin()
			unlock()
		}, nil
	}
	// Private mapping: hold m.mu so the chunk isn't unmapped mid-copy, and
	// manage its LRU residency here.
	m.mu.Lock()
	if err := m.initMap(); err != nil {
		m.mu.Unlock()
		unlock()
		return 0, 0, nil, err
	}
	if m.lru != nil {
		// Refresh recency, and re-add a chunk the LRU evicted while it was locked.
		m.lru.Add(m)
	}
	return memoryAddress(m.data), size, func() {
		if m.lru == nil || !m.lru.contains(m) {
			if unmapped, err := m.unmap(); err != nil {
				log.Warningf("Failed to unmap UFFD source chunk: %s", err)
			} else if unmapped && m.lru != nil {
				m.lru.Remove(m)
			}
		}
		m.mu.Unlock()
		unlock()
	}, nil
}

var getUFFDLRU = sync.OnceValues(newUFFDLRU)

func newUFFDLRU() (*MmapLRU, error) {
	lru, err := NewMmapLRU(resources.GetAllocatedUFFDMmapRAMBytes())
	if err != nil {
		return nil, err
	}
	lru.isShared = true
	return lru, nil
}

func ResetUFFDLRUForTest() {
	if ml, err := getUFFDLRU(); err == nil {
		ml.Close()
	}
	getUFFDLRU = sync.OnceValues(newUFFDLRU)
}

// SortedChunks returns all chunks sorted by offset.
func (c *COWStore) SortedChunks() []*Mmap {
	c.storeLock.RLock()
	chunks := slices.Collect(maps.Values(c.chunks))
	c.storeLock.RUnlock()

	sort.Slice(chunks, func(i, j int) bool {
		return chunks[i].Offset < chunks[j].Offset
	})
	return chunks
}

// HoleRanges returns the coalesced [start, end) byte ranges of chunks that
// have no data and read as zeroes.
func (c *COWStore) HoleRanges() [][2]int64 {
	c.storeLock.RLock()
	defer c.storeLock.RUnlock()
	var holes [][2]int64
	for off := int64(0); off < c.totalSizeBytes; off += c.chunkSizeBytes {
		if c.chunks[off] != nil {
			continue
		}
		end := min(off+c.chunkSizeBytes, c.totalSizeBytes)
		if n := len(holes); n > 0 && holes[n-1][1] == off {
			holes[n-1][1] = end
		} else {
			holes = append(holes, [2]int64{off, end})
		}
	}
	return holes
}

// ChunkStartOffset returns the chunk start offset for an offset within the
// store.
func (c *COWStore) ChunkStartOffset(off int64) int64 {
	return (off / c.chunkSizeBytes) * c.chunkSizeBytes
}

func (c *COWStore) ReadAt(p []byte, off int64) (int, error) {
	if err := checkBounds("read", c.totalSizeBytes, p, off); err != nil {
		return 0, err
	}

	chunkOffset := c.ChunkStartOffset(off)
	n := 0

	c.eagerFetchNextChunks(chunkOffset)

	for len(p) > 0 {
		chunkRelativeOffset := off % c.chunkSizeBytes
		chunkCalculatedSize := c.calculateChunkSize(chunkOffset)
		readSize := min(int(chunkCalculatedSize-chunkRelativeOffset), len(p))

		if err := c.readChunk(p, chunkRelativeOffset, chunkOffset, readSize); err != nil {
			return n, err
		}

		n += readSize
		p = p[readSize:]
		off += int64(readSize)
		chunkOffset += c.chunkSizeBytes
	}
	metrics.COWBytesRead.With(prometheus.Labels{
		metrics.FileName: c.name,
	}).Add(float64(n))
	return n, nil
}

func (c *COWStore) readChunk(p []byte, readRelativeOffset int64, chunkStartOffset int64, readSize int) error {
	chunkUnlockFn := c.chunkLock.RLock(chunkStartOffset)
	defer chunkUnlockFn()

	c.storeLock.RLock()
	chunk := c.chunks[chunkStartOffset]
	c.storeLock.RUnlock()
	if chunk == nil {
		// No chunk at this index yet; write all 0s.
		clear(p[:readSize])
		return nil
	}

	startTime := time.Now()
	defer func() {
		c.updateUsageSummary("ReadChunk", startTime)
	}()

	// chunkActualSize will be different than chunkCalculatedSize only
	// if this chunk was the last chunk when we called Resize(). This is
	// because Resize() does not actually resize the chunk itself - it
	// is a lazy operation that "virtually" right-pads the COWStore with
	// 0s. So in this case, we need to limit the amount of data
	// requested from the chunk (readSize) to the amount of data that's
	// actually remaining in the chunk (remainingDataSize), then fill
	// the remainder with zeroes.
	//
	// For example, let's say we have the following chunks, before
	// resizing:
	//     [1111]  [1]
	//     c1      c2
	// Now let's say we Resize, increasing the COW's total size by 4
	// bytes. (Bytes between "[]"" are physically present in the chunk,
	// while other bytes are "virtual")
	//     [1111]  [1]000  0
	//     c1      c2      c3
	// Now, the chunkActualSize of c2 will still be 1, while the
	// chunkCalculatedSize will be 4. So when reading from c2, we need
	// to make sure that we zero-pad when reading offset >= 1.

	chunkActualSize, err := chunk.SizeBytes()
	if err != nil {
		return err
	}
	// Chunk might have less data available than the calculated size
	// if this was the last chunk when we resized. If so then fill
	// the range from [dataSize, readSize) with 0s.
	dataSize := int64(readSize)
	if remainder := chunkActualSize - readRelativeOffset; readSize > int(remainder) {
		dataSize = max(0, remainder)
	}
	if dataSize > 0 {
		_, err = readFullAt(chunk, p[:dataSize], readRelativeOffset)
		if err != nil {
			return err
		}
	}
	clear(p[dataSize:readSize])
	return nil
}

func (c *COWStore) WriteAt(p []byte, off int64) (int, error) {
	if err := checkBounds("write", c.totalSizeBytes, p, off); err != nil {
		return 0, err
	}

	// The byte offset of the start of the chunk containing the write.
	chunkStartOffset := c.ChunkStartOffset(off)
	n := 0

	c.eagerFetchNextChunks(chunkStartOffset)

	for len(p) > 0 {
		// On each iteration, write to one chunk, first copying the readonly
		// chunk if needed.
		if err := c.copyChunkIfNotDirty(chunkStartOffset); err != nil {
			return 0, status.WrapError(err, "failed to copy chunk")
		}

		// The byte offset of the write (relative to the entire COWStore).
		writeOffset := off + int64(n)
		// The byte offset of the write (relative to the start of the current chunk).
		chunkRelativeOffset := (off + int64(n)) % c.chunkSizeBytes
		// Index of the chunk in the COWStore.
		chunkIndex := writeOffset / c.chunkSizeBytes
		writeSize := min(int(c.chunkSizeBytes-chunkRelativeOffset), len(p))

		nw, err := c.writeToChunk(p, chunkRelativeOffset, chunkStartOffset, writeSize)
		n += nw
		if err != nil {
			return n, err
		}
		if nw > 0 {
			c.notifyWrite(WriteEvent{
				Offset:     writeOffset,
				Length:     int64(nw),
				ChunkIndex: chunkIndex,
			})
		}
		p = p[writeSize:]
		chunkStartOffset += c.chunkSizeBytes
	}
	metrics.COWBytesWritten.With(prometheus.Labels{
		metrics.FileName: c.name,
	}).Add(float64(n))
	return n, nil
}

func (c *COWStore) writeToChunk(p []byte, writeRelativeOffset int64, chunkStartOffset int64, writeSize int) (int, error) {
	startTime := time.Now()
	defer func() {
		c.updateUsageSummary("WriteToChunk", startTime)
	}()

	chunkUnlockFn := c.chunkLock.Lock(chunkStartOffset)
	defer chunkUnlockFn()

	c.storeLock.RLock()
	chunk := c.chunks[chunkStartOffset]
	c.storeLock.RUnlock()

	n, err := chunk.WriteAt(p[:writeSize], writeRelativeOffset)
	if err != nil {
		return n, err
	}
	if n != writeSize {
		return n, io.ErrShortWrite
	}
	return n, nil
}

func (c *COWStore) Sync() error {
	startTime := time.Now()
	defer func() {
		c.updateUsageSummary("Sync", startTime)
	}()

	var lastErr error
	// TODO: maybe parallelize
	for offset, chunk := range c.chunks {
		if !c.Dirty(offset) {
			continue
		}
		if err := chunk.Sync(); err != nil {
			lastErr = err
		}
	}
	return lastErr
}

func (s *COWStore) Close() error {
	// Close background goroutine eagerly fetching chunks
	s.StopEagerFetch()

	var lastErr error
	// TODO: maybe parallelize
	for _, c := range s.chunks {
		if err := c.Close(); err != nil {
			lastErr = err
		}
	}

	_ = s.chunkLock.Close()

	if s.mmapLRU != nil && !s.mmapLRU.isShared {
		s.mmapLRU.Close()
	}

	return lastErr
}

func (s *COWStore) SizeBytes() (int64, error) {
	return s.totalSizeBytes, nil
}

// Dirty returns whether the chunk at the given offset is dirty.
func (s *COWStore) Dirty(chunkOffset int64) bool {
	s.storeLock.RLock()
	defer s.storeLock.RUnlock()
	return s.dirty[chunkOffset]
}

// PartiallyMapped returns whether the chunk at the given offset is partially mapped.
func (s *COWStore) PartiallyMapped(chunkOffset int64) bool {
	s.storeLock.RLock()
	defer s.storeLock.RUnlock()
	return s.partiallyMapped[chunkOffset]
}

// MarkPartiallyMapped marks the chunk at the given offset as partially mapped.
func (s *COWStore) MarkPartiallyMapped(chunkOffset int64) {
	if s.PartiallyMapped(chunkOffset) {
		return
	}

	s.storeLock.Lock()
	defer s.storeLock.Unlock()
	s.partiallyMapped[chunkOffset] = true
}

// UnmapChunk unmaps the chunk containing the input offset
func (s *COWStore) UnmapChunk(offset int64) error {
	chunkStartOffset := s.ChunkStartOffset(offset)
	s.storeLock.RLock()
	c := s.chunks[chunkStartOffset]
	s.storeLock.RUnlock()
	if c == nil {
		// This offset contains a hole - do nothing.
		return nil
	}
	return c.Unmap()
}

// ChunkName returns the file name containing the data for the given chunk offset.
func ChunkName(chunkOffset int64, dirty bool) string {
	suffix := ""
	if dirty {
		suffix = dirtySuffix
	}
	return fmt.Sprintf("%d%s", chunkOffset, suffix)
}

func (s *COWStore) DataDir() string {
	return s.dataDir
}

func (s *COWStore) ChunkSizeBytes() int64 {
	return s.chunkSizeBytes
}

// SetWriteCallback sets a callback that is invoked after successful
// writes. It must not be called concurrently with WriteAt.
func (s *COWStore) SetWriteCallback(onWrite OnWrite) {
	s.onWrite = onWrite
}

func (s *COWStore) notifyWrite(event WriteEvent) {
	if s.onWrite != nil {
		s.onWrite(event)
	}
}

// StopEagerFetch stops background eager fetching for this store.
func (s *COWStore) StopEagerFetch() {
	s.quitOnce.Do(func() {
		close(s.quitChan)
		s.eagerFetchEg.Wait()
	})
	s.eagerFetchStack.Store(nil)
}

// DisableLRUEviction disables LRU-driven unmapping for this store.
// This is useful for paths where the caller manages chunk
// lifetime explicitly (e.g. sequential snapshot export).
// It does not unmap currently mapped chunks because the chunks are likely to
// be touched again soon. The caller should manage chunk unmapping.
func (s *COWStore) DisableLRUEviction() {
	// Disable background eager fetching. Callers of this method
	// manage chunk access explicitly, and eager fetch can fetch chunks outside of
	// the expected pattern, causing untracked cache/network I/O.
	s.StopEagerFetch()

	s.storeLock.Lock()
	defer s.storeLock.Unlock()
	for _, chunk := range s.chunks {
		chunk.disableLRUEviction()
	}
}

// LimitMmappedChunks limits how many chunks can be mmapped at once.
// This is useful when exporting a snapshot sequentially, when we don't want
// recently touched chunks to stay mmapped longer than necessary. Existing
// chunks are unmapped so future accesses enter the new LRU.
func (s *COWStore) LimitMmappedChunks(maxMmappedChunks int64) error {
	if maxMmappedChunks <= 0 {
		return status.InvalidArgumentErrorf("max mmapped chunks must be positive")
	}
	lru, err := NewMmapLRU(s.chunkSizeBytes * maxMmappedChunks)
	if err != nil {
		return err
	}

	// Stop eager fetching chunks. With a limited LRU, it could cause unnecessary LRU churn.
	// Note that eager fetching chunks acquires the storeLock, so we must stop this
	// before acquiring the lock below.
	s.StopEagerFetch()

	s.storeLock.Lock()
	defer s.storeLock.Unlock()

	for _, chunk := range s.chunks {
		if err := chunk.setLRU(lru); err != nil {
			log.CtxWarningf(s.ctx, "failed to unmap chunk at offset %d: %s", chunk.Offset, err)
		}
	}
	s.mmapLRU = lru
	return nil
}

// Resize resizes the COWStore to the given size, effectively right-padding the
// current store with 0-bytes.
func (s *COWStore) Resize(newSize int64) (oldSize int64, err error) {
	oldSize = s.totalSizeBytes
	if newSize < oldSize {
		return 0, status.InvalidArgumentErrorf("cannot decrease COWStore size (requested %d, currently %d)", newSize, s.totalSizeBytes)
	}
	s.totalSizeBytes = newSize
	return oldSize, nil
}

func (s *COWStore) calculateChunkSize(startOffset int64) int64 {
	size := s.chunkSizeBytes
	if remainder := s.totalSizeBytes - startOffset; size > remainder {
		return remainder
	}
	return size
}

func (s *COWStore) copyChunkIfNotDirty(chunkStartOffset int64) (err error) {
	chunkUnlockFn := s.chunkLock.Lock(chunkStartOffset)
	defer chunkUnlockFn()

	s.storeLock.RLock()
	dirty := s.dirty[chunkStartOffset]
	s.storeLock.RUnlock()
	if dirty {
		// Chunk is already dirty - no need to copy
		return nil
	}

	startTime := time.Now()
	defer func() {
		s.updateUsageSummary("CopyChunkIfNotDirty", startTime)
	}()

	dstChunkSize := s.calculateChunkSize(chunkStartOffset)
	src, dst, err := s.initDirtyChunk(chunkStartOffset, dstChunkSize)
	if err != nil {
		return status.WrapError(err, "initialize dirty chunk")
	}

	if src == nil {
		// We had no data at this offset; nothing to copy.
		return nil
	}
	// Once we've created a copy, we no longer need the source chunk.
	defer func() {
		src.Close()
	}()

	// note: the src chunk might be smaller than the dst chunk if we resized
	// and now we're copying the last chunk, since resizing is done lazily.
	srcChunkSize, err := src.SizeBytes()
	if err != nil {
		return err
	}
	if srcChunkSize > dstChunkSize {
		return status.InternalErrorf("chunk source size %d is greater than dest size %d; this is a bug", srcChunkSize, dstChunkSize)
	}

	b := s.copyBufPool.Get().(*[]byte)
	defer s.copyBufPool.Put(b)
	copyBuf := (*b)[:srcChunkSize]

	if err := src.copyTo(dst, copyBuf, s.ioBlockSize); err != nil {
		return status.WrapError(err, "copy chunk")
	}
	return nil
}

// Writes a new dirty chunk containing all 0s for the given chunk index.
// NOTE: This function should be executed atomically. Callers should manage locking
func (s *COWStore) initDirtyChunk(offset int64, size int64) (ogChunk *Mmap, newChunk *Mmap, err error) {
	path := filepath.Join(s.dataDir, fmt.Sprintf("%d%s", offset, dirtySuffix))
	fd, err := syscall.Open(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0644)
	if err != nil {
		return nil, nil, err
	}
	defer syscall.Close(fd)
	if err := syscall.Ftruncate(fd, size); err != nil {
		return nil, nil, err
	}

	s.storeLock.RLock()
	ogChunk = s.chunks[offset]
	mmapLRU := s.mmapLRU
	s.storeLock.RUnlock()
	chunkSource := snaputil.ChunkSourceHole
	if ogChunk != nil {
		ogChunk.mu.Lock()
		err = ogChunk.fetchIfLazyLocked()
		chunkSource = ogChunk.source
		ogChunk.mu.Unlock()
		if err != nil {
			return nil, nil, err
		}
	}
	newChunk, err = NewMmapFd(s.ctx, s.env, s.DataDir(), true /*=dirty*/, fd, int(size), syscall.PROT_WRITE, offset, chunkSource, s.remoteInstanceName, s.remoteEnabled, mmapLRU)
	if err != nil {
		return nil, nil, err
	}

	s.storeLock.Lock()
	s.chunks[offset] = newChunk
	s.dirty[offset] = true
	s.storeLock.Unlock()

	return ogChunk, newChunk, nil
}

func (s *COWStore) eagerFetchNextChunks(offset int64) {
	stack := s.eagerFetchStack.Load()
	if stack == nil {
		return
	}
	currentOffset := offset + s.chunkSizeBytes
	for i := 0; i < s.eagerFetchChunks; i++ {
		stack.Push(currentOffset)
		currentOffset += s.chunkSizeBytes
	}
}

func (s *COWStore) eagerFetchChunksInBackground() {
	rateLimiter := rate.NewLimiter(rate.Limit(*maxEagerFetchesPerSec), 1)
	eg := &errgroup.Group{}
	eg.SetLimit(*eagerFetchConcurrency)
	defer eg.Wait()

	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	go func() {
		<-s.quitChan
		cancel()
	}()

	stack := s.eagerFetchStack.Load()
	for {
		offset, err := stack.Recv(ctx)
		if err != nil {
			break // context canceled
		}
		if err := rateLimiter.Wait(ctx); err != nil {
			// Ignore if the ctx is done, since that's probably the root issue.
			if ctx.Err() != nil {
				return
			}
			log.CtxErrorf(s.ctx, "COWStore eager fetch rate limiter failed, stopping eager fetches: %s", err)
			return
		}
		eg.Go(func() error {
			if err := s.fetchChunk(offset); err != nil {
				log.CtxWarningf(s.ctx, "COWStore eager fetch chunk failed with: %s", err)
			}
			return nil
		})
	}
}

// FetchAll fetches every chunk without mapping it, so the store no longer
// depends on the cache.
func (s *COWStore) FetchAll() error {
	for _, c := range s.SortedChunks() {
		if err := s.fetchChunk(c.Offset); err != nil {
			return err
		}
	}
	return nil
}

func (s *COWStore) fetchChunk(offset int64) error {
	chunkUnlockFn := s.chunkLock.Lock(offset)
	defer chunkUnlockFn()

	s.storeLock.RLock()
	c := s.chunks[offset]
	s.storeLock.RUnlock()

	// Skip holes
	if c == nil {
		return nil
	}

	// Fetch, but don't mmap (since it incurs extra memory usage).
	return c.Fetch()
}

func (c *COWStore) updateUsageSummary(operation string, startTime time.Time) {
	timeSpent := time.Since(startTime)
	c.usageLock.Lock()
	defer c.usageLock.Unlock()
	summary := usageSummary{}
	if s, ok := c.chunkOperationToUsageSummary[operation]; ok {
		summary = s
	}
	summary.totalCount++
	summary.totalDuration += timeSpent
	c.chunkOperationToUsageSummary[operation] = summary
}

// EmitUsageMetrics will export cumulative metrics for the given stage, and then
// reset them.
func (c *COWStore) EmitUsageMetrics(stage string) {
	c.usageLock.Lock()
	defer c.usageLock.Unlock()

	var logStr strings.Builder
	logStr.WriteString(fmt.Sprintf("For stage %s, file %s usage data:", stage, c.name))
	for op, summary := range c.chunkOperationToUsageSummary {
		if summary.totalCount > 0 {
			metrics.COWSnapshotChunkOperationTotalDurationUsec.With(prometheus.Labels{
				metrics.FileName:  c.name,
				metrics.EventName: op,
				metrics.Stage:     stage,
			}).Observe(float64(summary.totalDuration.Microseconds()))
			logStr.WriteString(fmt.Sprintf("\n%s: {total duration (millisec): %v, count: %v}", op, summary.totalDuration.Milliseconds(), summary.totalCount))
		}
	}
	c.chunkOperationToUsageSummary = make(map[string]usageSummary, 0)

	log.CtxDebug(c.ctx, logStr.String())
}

// ConvertFileToCOW reads a file sequentially, splitting it into fixed size,
// read-only chunks. Any newly created chunks will be written to dataDir. The
// backing files are named according to their starting byte offset (in base 10).
// For example, the chunk at offset 4096 is named "4096".
//
// When chunks are written to, a new copy of the file is created, named as the
// chunk index with ".dirty" appended.
//
// Empty regions ("holes") in the file are respected. For example, if a chunk
// contains no data, then the written chunk file will contain no data blocks,
// and its on-disk representation will only contain metadata.
//
// If an error is returned from this function, the caller should decide what to
// do with any files written to dataDir. Typically the caller should provide an
// empty dataDir and remove the dir and contents if there is an error.
func ConvertFileToCOW(ctx context.Context, env environment.Env, filePath string, chunkSizeBytes int64, dataDir string, remoteInstanceName string, remoteEnabled bool, concurrency int) (store *COWStore, err error) {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()
	var chunks []*Mmap
	defer func() {
		// If there's an error, clean up any Store instances we created.
		if err == nil {
			return
		}
		for _, c := range chunks {
			c.Close()
		}
	}()

	totalSizeBytes, err := getFileSize(filePath)
	if err != nil {
		return nil, err
	}

	sharedLRU, err := GetSharedMmapLRU(dataDir)
	if err != nil {
		return nil, err
	}

	createChunk := func(f *os.File, chunkStartOffset int64) (*Mmap, error) {
		fd := int(f.Fd())
		// Check if there's any data in the chunk, to avoid writing a file if
		// there isn't
		dataOffset, err := syscall.Seek(fd, chunkStartOffset, unix.SEEK_DATA)
		if err == syscall.ENXIO {
			// No more data
			return nil, nil
		} else if err != nil {
			return nil, status.InternalErrorf("initial data seek failed: %s", err)
		}

		chunkFileSize := min(chunkSizeBytes, totalSizeBytes-chunkStartOffset)
		if dataOffset >= chunkStartOffset+chunkFileSize {
			// Chunk contains no data; avoid writing a file.
			return nil, nil
		}
		chunkFile, err := os.Create(filepath.Join(dataDir, fmt.Sprint(chunkStartOffset)))
		if err != nil {
			return nil, err
		}
		defer chunkFile.Close()
		if err := chunkFile.Truncate(chunkFileSize); err != nil {
			return nil, err
		}
		endOffset := min(chunkStartOffset+chunkSizeBytes, totalSizeBytes)

		limitedInput := &io.LimitedReader{R: f}
		for dataOffset < endOffset {
			// We have the start of a data range. Find the end as well so we
			// know how many bytes to copy. Then seek back to start of the input
			// and to the destination in the chunk file.
			holeOffset, err := syscall.Seek(fd, dataOffset, unix.SEEK_HOLE)
			if err != nil {
				return nil, err
			}
			chunkFileDataOffset := dataOffset - chunkStartOffset
			if _, err = chunkFile.Seek(chunkFileDataOffset, 0); err != nil {
				return nil, err
			}
			if _, err := syscall.Seek(fd, dataOffset, unix.SEEK_SET); err != nil {
				return nil, err
			}
			// Cap the write to just be in this chunk.
			writeLen := min(holeOffset-dataOffset, chunkFileSize-chunkFileDataOffset)

			// Copy the current data block to the output chunk file. This is
			// faster than reading into a buffer and writing that, because it
			// uses the copy_file_range syscall, so it doesn't have to copy
			// memory between kernel and user space.
			limitedInput.N = writeLen
			if _, err := io.Copy(chunkFile, limitedInput); err != nil {
				return nil, err
			}
			// Seek to the next data block, starting from the end of the data
			// block we just copied.
			dataOffset += writeLen
			if dataOffset >= endOffset {
				// We're past the end of this chunk
				break
			}

			// Seek to the first non-empty offset >= `dataOffset`
			dataOffset, err = syscall.Seek(fd, dataOffset, unix.SEEK_DATA)
			if err != nil {
				if err == syscall.ENXIO {
					break
				}
				return nil, err
			}
		}
		return NewMmapLocalFile(ctx, env, dataDir, false /*=dirty*/, int(chunkFileSize), chunkStartOffset, remoteInstanceName, remoteEnabled, sharedLRU)
	}

	eg, egCtx := errgroup.WithContext(ctx)
	var chunksMu sync.Mutex
	chunkStarts := make(chan int64, concurrency)
	for range concurrency {
		eg.Go(func() error {
			f, err := os.Open(filePath)
			if err != nil {
				return err
			}
			defer f.Close()
			for chunkStartOffset := range chunkStarts {
				if err := egCtx.Err(); err != nil {
					// One goroutine failed - exit the for loop
					return err
				}
				c, err := createChunk(f, chunkStartOffset)
				if err != nil {
					return status.WrapError(err, "failed to create chunk")
				}
				if c != nil {
					chunksMu.Lock()
					chunks = append(chunks, c)
					chunksMu.Unlock()
				}
			}
			return nil
		})
	}
chunkLoop:
	for chunkStartOffset := int64(0); chunkStartOffset < totalSizeBytes; chunkStartOffset += chunkSizeBytes {
		select {
		case <-egCtx.Done():
			// One goroutine failed - exit the for loop
			break chunkLoop
		case chunkStarts <- chunkStartOffset:
		}
	}
	close(chunkStarts)

	if err := eg.Wait(); err != nil {
		return nil, err
	}

	name := filepath.Base(filePath)
	return NewCOWStore(ctx, env, name, chunks, COWOptions{
		ChunkSizeBytes:     chunkSizeBytes,
		TotalSizeBytes:     totalSizeBytes,
		DataDir:            dataDir,
		RemoteInstanceName: remoteInstanceName,
		RemoteEnabled:      remoteEnabled,
	})
}

func getFileSize(filePath string) (totalSizeBytes int64, err error) {
	f, err := os.Open(filePath)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return stat.Size(), nil
}

// GetSharedMmapLRU returns the shared LRU instance to be used for the mmap,
// if applicable.
func GetSharedMmapLRU(dataDir string) (*MmapLRU, error) {
	if filepath.Base(dataDir) != snaputil.MemoryFileName {
		return getSharedLRU()
	}
	// Memory chunks get a separate budget so they don't evict disk chunks.
	// Without one, UFFD unmaps each chunk after every fault.
	if resources.GetAllocatedUFFDMmapRAMBytes() > 0 {
		return getUFFDLRU()
	}
	return nil, nil
}

// Mmap uses a memory-mapped file to represent a section of a larger composite
// COW store at a specific offset.
//
// It allows processes to read/write to the file as if it
// was memory, as opposed to having to interact with it via I/O file operations.
//
// Mmap is concurrency safe
type Mmap struct {
	ctx context.Context
	env environment.Env

	// Optional MmapLRU used to control the memory usage of this Mmap.
	lru *MmapLRU

	remoteInstanceName string

	// Whether the store supports remote fetching/caching of artifacts
	// in addition to local caching
	remoteEnabled bool

	Offset  int64
	dataDir string
	// Whether this is a dirty chunk. Only used to compute the file path.
	dirty bool
	// Size of the underlying data when mapped.
	sizeBytes int64

	// mu protects the subsequent fields.
	// We do not use a RMutex, because Read methods may still need to initialize
	// the map, which writes data
	mu         sync.Mutex
	data       []byte
	source     snaputil.ChunkSource
	fetched    bool
	closed     bool
	lazyDigest *repb.Digest
	pinnedPath string
	unpin      func()
}

// NewLazyMmap returns an mmap that is set up only when the file is read or
// written to.
func NewLazyMmap(ctx context.Context, env environment.Env, dataDir string, offset int64, digest *repb.Digest, remoteInstanceName string, remoteEnabled bool, lru *MmapLRU) (*Mmap, error) {
	if dataDir == "" {
		return nil, status.FailedPreconditionError("missing dataDir")
	}
	if digest == nil {
		return nil, status.FailedPreconditionError("missing digest")
	}
	return &Mmap{
		ctx:                ctx,
		env:                env,
		lru:                lru,
		remoteInstanceName: remoteInstanceName,
		remoteEnabled:      remoteEnabled,
		Offset:             offset,
		sizeBytes:          digest.GetSizeBytes(),
		data:               nil,
		fetched:            false,
		source:             snaputil.ChunkSourceUnmapped,
		dataDir:            dataDir,
		lazyDigest:         digest,
	}, nil
}

// NewMmapFd returns an eagerly mmapped instance from the given fd.
func NewMmapFd(ctx context.Context, env environment.Env, dataDir string, dirty bool, fd, size, prot int, offset int64, source snaputil.ChunkSource, remoteInstanceName string, remoteEnabled bool, lru *MmapLRU) (*Mmap, error) {
	if source == snaputil.ChunkSourceUnmapped {
		return nil, status.InvalidArgumentError("ChunkSourceUnmapped is not a valid source when initializing a chunk from a fd")
	}
	data, err := mmapDataFromFd(fd, size, prot, filepath.Base(dataDir))
	if err != nil {
		return nil, err
	}
	m := &Mmap{
		ctx:                ctx,
		env:                env,
		lru:                lru,
		remoteInstanceName: remoteInstanceName,
		remoteEnabled:      remoteEnabled,
		dirty:              dirty,
		Offset:             offset,
		sizeBytes:          int64(size),
		data:               data,
		fetched:            true,
		source:             source,
		dataDir:            dataDir,
	}
	// Since this constructor eagerly maps, need to track this in the LRU.
	if lru != nil {
		lru.Add(m)
	}
	return m, nil
}

// NewMmapLocalFile returns an unmapped instance from the given directory and
// offset.
func NewMmapLocalFile(ctx context.Context, env environment.Env, dataDir string, dirty bool, size int, offset int64, remoteInstanceName string, remoteEnabled bool, lru *MmapLRU) (*Mmap, error) {
	return &Mmap{
		ctx:                ctx,
		env:                env,
		lru:                lru,
		remoteInstanceName: remoteInstanceName,
		remoteEnabled:      remoteEnabled,
		dirty:              dirty,
		Offset:             offset,
		sizeBytes:          int64(size),
		data:               nil,
		fetched:            true,
		source:             snaputil.ChunkSourceLocalFile,
		dataDir:            dataDir,
	}, nil
}

// mmapDataFromPath memory maps a file and returns the data
func mmapDataFromPath(path string, sizeBytes int64, readOnly bool, fileNameLabel string) ([]byte, error) {
	openFlags, prot := os.O_RDWR, syscall.PROT_WRITE
	if readOnly {
		openFlags, prot = os.O_RDONLY, syscall.PROT_READ
	}
	f, err := os.OpenFile(path, openFlags, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if *debugValidateMmapFileSize {
		stat, err := f.Stat()
		if err != nil {
			alert.UnexpectedEvent("mmap_stat_error", "mmap %q: stat: %s", path, err)
			return nil, status.WrapErrorf(err, "mmap %q: stat", path)
		}
		if stat.Size() != sizeBytes {
			alert.UnexpectedEvent("mmap_size_mismatch", "mmap %q: file size %d != provided size %d", path, stat.Size(), sizeBytes)
			return nil, status.InternalErrorf("mmap %q: file size %d != provided size %d", path, stat.Size(), sizeBytes)
		}
	}
	return mmapDataFromFd(int(f.Fd()), int(sizeBytes), prot, fileNameLabel)
}

// mmapDataFromFd memory maps a file descriptor and returns the data
func mmapDataFromFd(fd, size, prot int, fileNameLabel string) ([]byte, error) {
	data, err := syscall.Mmap(fd, 0, size, prot, syscall.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("mmap: %s", err)
	}
	updateMmappedBytesMetric(+int64(size), fileNameLabel)
	return data, nil
}

func munmapData(data []byte, fileNameLabel string) error {
	if err := syscall.Munmap(data); err != nil {
		return err
	}
	updateMmappedBytesMetric(-int64(len(data)), fileNameLabel)
	return nil
}

// canShareROLocked reports whether m can be served from a shared read-only
// mapping in its LRU: it must be clean, have a known content digest, not
// already hold a private mapping, and fit within a shared LRU.
func (m *Mmap) canShareROLocked() bool {
	return !m.dirty && m.lazyDigest != nil && m.lazyDigest.GetHash() != "" &&
		m.data == nil && m.lru != nil && m.lru.isShared &&
		m.sizeBytes > 0 && m.sizeBytes <= m.lru.maxSize
}

// pinShared pins a shared read-only mapping for an immutable chunk, returning
// ok=false if this chunk must use a private per-store mapping.
func (m *Mmap) pinShared() (data []byte, unpin func(), ok bool, err error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, nil, false, status.InternalError("store is closed")
	}
	if !m.canShareROLocked() {
		m.mu.Unlock()
		return nil, nil, false, nil
	}
	if !m.fetched {
		// Pinning in filecache (or fetching to dataDir on a miss) keeps the
		// chunk available for this store's lifetime and checks namespace access
		// before sharing by content hash.
		if err := m.fetch(); err != nil {
			m.mu.Unlock()
			return nil, nil, false, err
		}
	}
	path := m.path()
	hash := m.lazyDigest.GetHash()
	lru := m.lru
	m.mu.Unlock()

	data, unpin, err = lru.pinShared(path, filepath.Base(m.dataDir), m.sizeBytes, hash)
	if err != nil {
		return nil, nil, false, status.WrapErrorf(err, "create shared mmap for path %s", path)
	}
	return data, unpin, true, nil
}

// NOTE: This function should be executed atomically. Callers should manage locking
func (m *Mmap) initMap() (err error) {
	if m.closed {
		return status.InternalError("store is closed")
	}
	if m.data != nil {
		return nil
	}
	if m.lazyDigest != nil {
		if err := m.fetch(); err != nil {
			return err
		}
	}
	path := m.path()
	data, err := mmapDataFromPath(path, m.sizeBytes, m.pinnedPath != "" /*=readOnly*/, filepath.Base(m.dataDir))
	if err != nil {
		return status.WrapErrorf(err, "create mmap for path %s", path)
	}
	m.data = data

	if m.lru != nil {
		m.lru.Add(m)
	}
	return nil
}

// fetchIfLazyLocked ensures a lazy chunk has been fetched to disk without
// mapping it. Caller must hold m.mu.
func (m *Mmap) fetchIfLazyLocked() error {
	if m.closed {
		return status.InternalError("store is closed")
	}
	if m.lazyDigest != nil {
		return m.fetch()
	}
	return nil
}

// copyTo copies the chunk into dst through buf, which must be the size of the
// chunk. It skips blocks of blockSize that are all zero, so that they stay
// holes in dst. It uses pread and pwrite rather than the mmaps, which would
// page fault on every page of both chunks.
func (m *Mmap) copyTo(dst *Mmap, buf []byte, blockSize int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fetchIfLazyLocked(); err != nil {
		return err
	}
	src, err := os.Open(m.path())
	if err != nil {
		return err
	}
	defer src.Close()
	if _, err := readFullAt(src, buf, 0); err != nil {
		return err
	}

	dst.mu.Lock()
	defer dst.mu.Unlock()
	if err := dst.initMap(); err != nil {
		return err
	}
	dst.lazyDigest = nil
	f, err := os.OpenFile(dst.path(), os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	size := int64(len(buf))
	for off := int64(0); off < size; {
		end := off
		for end < size {
			next := min(end+blockSize, size)
			if IsEmptyOrAllZero(buf[end:next]) {
				break
			}
			end = next
		}
		if end == off {
			off = min(off+blockSize, size)
			continue
		}
		if _, err := f.WriteAt(buf[off:end], off); err != nil {
			return err
		}
		off = end
	}
	return nil
}

func (m *Mmap) path() string {
	if m.pinnedPath != "" {
		return m.pinnedPath
	}
	return filepath.Join(m.dataDir, ChunkName(m.Offset, m.dirty))
}

// Path returns the on-disk path backing this chunk (either a pinned filecache
// path or a file inside dataDir).
func (m *Mmap) Path() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.path()
}

// Fetch fetches the chunk from cache if applicable.
func (m *Mmap) Fetch() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fetch()
}

func (m *Mmap) fetch() error {
	if m.closed {
		return status.InternalError("store is closed")
	}
	if m.fetched {
		return nil
	}
	if m.lazyDigest == nil {
		return status.InternalError("attempted to fetch chunk with nil digest")
	}
	path, unpin, src, err := snaputil.PinArtifact(m.ctx, m.env.GetFileCache(), m.env.GetByteStreamClient(), m.remoteEnabled, m.lazyDigest, m.remoteInstanceName, m.path())
	if err != nil {
		return status.WrapErrorf(err, "fetch snapshot chunk for offset %d digest %s", m.Offset, m.lazyDigest.Hash)
	}
	if unpin != nil {
		m.pinnedPath = path
		m.unpin = unpin
	}
	m.source = src
	m.fetched = true
	return nil
}

func (m *Mmap) ReadAt(p []byte, off int64) (n int, err error) {
	if data, unpin, ok, err := m.pinShared(); err != nil {
		return 0, err
	} else if ok {
		defer unpin()
		if err := checkBounds("read", int64(len(data)), p, off); err != nil {
			return 0, err
		}
		copy(p, data[int(off):int(off)+len(p)])
		return len(p), nil
	}
	// Unable to use a shared mapping; fall back to a private per-store mapping.
	m.mu.Lock()
	defer m.mu.Unlock()

	// Prevent concurrent calls to initMap while still allowing multiple
	// concurrent readers.
	if err := m.initMap(); err != nil {
		return 0, err
	}

	if err := checkBounds("read", int64(len(m.data)), p, off); err != nil {
		return 0, err
	}
	copy(p, m.data[int(off):int(off)+len(p)])
	return len(p), nil
}

func (m *Mmap) WriteAt(p []byte, off int64) (n int, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.initMap(); err != nil {
		return 0, err
	}
	if m.pinnedPath != "" {
		return 0, status.FailedPreconditionError("cannot write to pinned read-only mmap")
	}
	if err := checkBounds("write", int64(len(m.data)), p, off); err != nil {
		return 0, err
	}
	m.lazyDigest = nil
	copy(m.data[int(off):int(off)+len(p)], p)
	return len(p), nil
}

func (m *Mmap) Sync() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.data == nil {
		return nil
	}
	return unix.Msync(m.data, unix.MS_SYNC)
}

// Unmap unmaps the chunk without marking it closed.
// It returns nil if the chunk is already unmapped.
func (m *Mmap) Unmap() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	unmapped, err := m.unmap()
	if err != nil {
		return err
	}
	// If we unmapped, also remove from the LRU. Note that we're intentionally
	// holding the mmap lock while doing this, since the LRU needs to be updated
	// in lock-step with mmap/munmap operations.
	if unmapped && m.lru != nil {
		m.lru.Remove(m)
	}
	return nil
}

func (m *Mmap) setLRU(lru *MmapLRU) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.lru != nil {
		m.lru.Remove(m)
	}
	m.lru = lru
	_, err := m.unmap()
	return err
}

func (m *Mmap) disableLRUEviction() {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.lru != nil {
		m.lru.Remove(m)
	}
	m.lru = nil
}

// Note: caller is expected to hold the lock.
func (m *Mmap) unmap() (unmapped bool, err error) {
	if m.data == nil {
		return false, nil
	}
	if err := munmapData(m.data, filepath.Base(m.dataDir)); err != nil {
		return false, err
	}
	m.data = nil
	return true, nil
}

func (m *Mmap) Close() error {
	m.mu.Lock()
	alreadyClosed := m.closed
	m.closed = true
	unpin := m.unpin
	m.unpin = nil
	m.mu.Unlock()
	if alreadyClosed {
		return status.FailedPreconditionError("mmap is already closed")
	}
	err := m.Unmap()
	if unpin != nil {
		unpin()
	}
	return err
}

func (m *Mmap) SizeBytes() (int64, error) {
	return m.sizeBytes, nil
}

// StartAddress returns the address of the first mapped byte. If this is a lazy
// mmap, calling this func will force an mmap if not already mapped.
func (m *Mmap) StartAddress() (uintptr, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.initMap(); err != nil {
		return 0, err
	}
	return memoryAddress(m.data), nil
}

func (m *Mmap) Source() snaputil.ChunkSource {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.source
}

func (m *Mmap) safeReadLazyDigest() *repb.Digest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lazyDigest
}

func (m *Mmap) SetDigest(d *repb.Digest) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lazyDigest = d
}

func (m *Mmap) Digest() (*repb.Digest, error) {
	if d := m.safeReadLazyDigest(); d != nil {
		return d, nil
	}

	// Otherwise compute the digest.
	chunkReader, err := interfaces.StoreReader(m)
	if err != nil {
		return nil, err
	}
	d, err := digest.Compute(chunkReader, repb.DigestFunction_BLAKE3)
	if err != nil {
		return nil, err
	}
	m.SetDigest(d)
	return d, nil
}

// lruEntry holds either a private per-store Mmap or a shared read-only mapping
// tracked under the same MmapLRU memory budget.
type lruEntry struct {
	mmap   *Mmap
	shared *sharedMmap
}

// sharedMmap holds a read-only mmap of an immutable chunk shared across
// COWStores within the same MmapLRU, keyed by content hash.
//
// Each sharedMmap is published already mapped (data != nil) and transitions at
// most once to unmapped (data == nil) on eviction or Close.
type sharedMmap struct {
	hash      string
	fileName  string
	sizeBytes int64
	// lastSeq records ml.insertSeq as of this entry's last LRU promotion so
	// steady-state hits skip ml.mu until a new entry is inserted into the LRU.
	lastSeq atomic.Uint64

	// Readers hold RLock while accessing data (e.g. during UFFDIO_COPY or
	// ReadAt); eviction and Close hold Lock to unmap and clear data to nil.
	// Lock order: s.mu before ml.mu.
	mu   sync.RWMutex
	data []byte
}

func (s *sharedMmap) unmapLocked() error {
	if s.data == nil {
		return nil
	}
	if err := munmapData(s.data, s.fileName); err != nil {
		return err
	}
	s.data = nil
	return nil
}

// MmapLRU limits the number of Mmap instances that can be mapped in memory at
// once.
type MmapLRU struct {
	// Evictions that happened during Add() which need to be processed.
	evictions chan lruEntry
	// Goroutines processing evictions.
	evictorGroup errgroup.Group

	maxSize int64
	// Lock-free lookup on hits (hash -> *sharedMmap); all mutations hold mu.
	// Invariant: every entry in shared is live (data != nil) until removed.
	shared sync.Map
	// Monotonic counter incremented when a new entry is inserted into lru.
	insertSeq atomic.Uint64

	mu     sync.Mutex
	lru    lru.LRU[lruEntry]
	closed bool

	// Whether this is the shared LRU instance for all mmapped chunks on an executor.
	isShared bool
}

func NewMmapLRU(maxSize int64) (*MmapLRU, error) {
	if maxSize <= 0 {
		return nil, status.InvalidArgumentErrorf("max size must be positive")
	}
	ml := &MmapLRU{
		evictions: make(chan lruEntry, 1024),
		maxSize:   maxSize,
	}
	l, err := lru.New(&lru.Config[lruEntry]{
		SizeFn: func(e lruEntry) int64 {
			if e.shared != nil {
				return e.shared.sizeBytes
			}
			return e.mmap.sizeBytes
		},
		OnEvict: func(key string, e lruEntry, reason lru.EvictionReason) {
			// Manual evictions are triggered by calling Unmap(), so there's
			// no need to unmap again.
			if reason == lru.ManualEviction {
				return
			}
			// Unmap in the background to prevent a deadlock here in the case
			// where the mmap we're evicting is already locked by another
			// goroutine, and will make a call to lru.Add or lru.Remove before
			// releasing its lock (the deadlock happens because we're already
			// holding the LRU lock here).
			//
			// If the evictors are not keeping up, start our own goroutine to
			// ensure the eviction still happens.
			select {
			case ml.evictions <- e:
			default:
				alert.UnexpectedEvent("mmap_lru_eviction_channel_full", "MmapLRU eviction channel is full. This can lead to degraded performance.")
				go ml.processEviction(e)
			}
		},
		MaxSize: maxSize,
		// Update in place, otherwise Add() will first call OnEvict which will
		// unnecessarily munmap.
		UpdateInPlace: true,
	})
	if err != nil {
		return nil, err
	}
	ml.lru = l
	for range lruEvictionConcurrency {
		ml.evictorGroup.Go(ml.processEvictions)
	}
	return ml, nil
}

// NewSharedMmapLRU creates a new shared LRU instance for mmapped chunks.
// This is shared for all mapped chunks on an executor.
func NewSharedMmapLRU() (*MmapLRU, error) {
	// Sanity check that the LRU size is not too small.
	// Just using 64MB here for now as a reasonable threshold.
	maxSize := resources.GetAllocatedMmapRAMBytes()
	const threshold = 64 * 1024 * 1024
	if maxSize < threshold {
		return nil, status.InvalidArgumentErrorf("configured mmapped bytes limit is too small (%d bytes)", maxSize)
	}
	lru, err := NewMmapLRU(maxSize)
	if err != nil {
		return nil, err
	}
	lru.isShared = true
	return lru, nil
}

// getSharedLRU returns the shared LRU instance to be used for mmapped disk
// chunks.
var getSharedLRU = sync.OnceValues(NewSharedMmapLRU)

func ResetSharedLRUForTest() {
	ml, err := getSharedLRU()
	if err == nil {
		ml.Close()
	}
	getSharedLRU = sync.OnceValues(NewSharedMmapLRU)
}

func (ml *MmapLRU) key(m *Mmap) string {
	// Use pointer identity so distinct private Mmap instances never collide.
	return fmt.Sprintf("%p", m)
}

func sharedLRUKey(hash string) string {
	return "shared:" + hash
}

func (ml *MmapLRU) Add(m *Mmap) {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	if ml.closed {
		return
	}
	key := ml.key(m)
	if !ml.lru.Contains(key) {
		ml.insertSeq.Add(1)
	}
	ml.lru.Add(key, lruEntry{mmap: m})
}

// Remove proactively removes the given mmap from the LRU.
// The caller is expected to call this after manually unmapping the chunk.
func (ml *MmapLRU) Remove(m *Mmap) {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	ml.lru.Remove(ml.key(m))
}

func (ml *MmapLRU) contains(m *Mmap) bool {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	return ml.lru.Contains(ml.key(m))
}

// touchShared promotes s to the MRU head after any new entry has been inserted
// into the LRU. When no new inserts have happened since s was last promoted,
// steady-state reads skip ml.mu entirely.
func (ml *MmapLRU) touchShared(s *sharedMmap) {
	seq := ml.insertSeq.Load()
	if s.lastSeq.Load() == seq {
		return
	}
	ml.mu.Lock()
	if !ml.closed {
		// Contains promotes s to MRU if it is still in the LRU; if it was
		// already evicted, leave it for its pending eviction.
		ml.lru.Contains(sharedLRUKey(s.hash))
		s.lastSeq.Store(ml.insertSeq.Load())
	}
	ml.mu.Unlock()
}

func (ml *MmapLRU) pinShared(path, fileName string, sizeBytes int64, hash string) ([]byte, func(), error) {
	for {
		if v, ok := ml.shared.Load(hash); ok {
			s := v.(*sharedMmap)
			s.mu.RLock()
			if s.data != nil {
				ml.touchShared(s)
				return s.data, s.mu.RUnlock, nil
			}
			s.mu.RUnlock()
		}

		data, err := mmapDataFromPath(path, sizeBytes, true /*=readOnly*/, fileName)
		if err != nil {
			return nil, nil, err
		}
		s := &sharedMmap{
			hash:      hash,
			fileName:  fileName,
			sizeBytes: sizeBytes,
			data:      data,
		}
		// Pin before publishing so an immediate eviction cannot unmap s before
		// this caller finishes reading.
		s.mu.RLock()

		ml.mu.Lock()
		if ml.closed {
			ml.mu.Unlock()
			s.mu.RUnlock()
			_ = munmapData(data, fileName)
			return nil, nil, status.InternalError("mmap LRU is closed")
		}
		if _, ok := ml.shared.Load(hash); ok {
			ml.mu.Unlock()
			s.mu.RUnlock()
			_ = munmapData(data, fileName)
			continue
		}
		ml.shared.Store(hash, s)
		ml.lru.Add(sharedLRUKey(hash), lruEntry{shared: s})
		s.lastSeq.Store(ml.insertSeq.Add(1))
		ml.mu.Unlock()
		return s.data, s.mu.RUnlock, nil
	}
}

func (ml *MmapLRU) Close() error {
	ml.mu.Lock()
	if ml.closed {
		ml.mu.Unlock()
		return nil
	}
	ml.closed = true
	close(ml.evictions)
	ml.mu.Unlock()

	err := ml.evictorGroup.Wait()

	ml.mu.Lock()
	var toUnmap []*sharedMmap
	ml.shared.Range(func(k, v any) bool {
		toUnmap = append(toUnmap, v.(*sharedMmap))
		ml.shared.Delete(k)
		return true
	})
	ml.mu.Unlock()

	for _, s := range toUnmap {
		s.mu.Lock()
		if uerr := s.unmapLocked(); uerr != nil && err == nil {
			err = uerr
		}
		s.mu.Unlock()
	}
	return err
}

func (ml *MmapLRU) processEvictions() error {
	for e := range ml.evictions {
		ml.processEviction(e)
	}
	return nil
}

func (ml *MmapLRU) processEviction(e lruEntry) {
	if e.shared != nil {
		s := e.shared
		s.mu.Lock()
		defer s.mu.Unlock()
		ml.mu.Lock()
		ml.shared.CompareAndDelete(s.hash, s)
		ml.mu.Unlock()
		if err := s.unmapLocked(); err != nil {
			log.Errorf("Failed to unmap shared chunk: %s", err)
		}
		return
	}

	m := e.mmap
	// Note, order matters here - we always acquire the Mmap lock first, then
	// the LRU lock, in order to avoid deadlocks.
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.lru != ml {
		return
	}

	ml.mu.Lock()
	lruContains := ml.lru.Contains(ml.key(m))
	ml.mu.Unlock()

	if lruContains {
		// m was re-mapped by another goroutine before we could process this
		// eviction - don't unmap.
		return
	}

	if _, err := m.unmap(); err != nil {
		log.Errorf("Failed to unmap chunk: %s", err)
	}
}

func IsEmptyOrAllZero(data []byte) bool {
	n := len(data)
	nRound8 := n & ^0b111
	i := 0
	for ; i < nRound8; i += 8 {
		b := *(*uint64)(unsafe.Pointer(&data[i]))
		if b != 0 {
			return false
		}
	}
	for ; i < n; i++ {
		if data[i] != 0 {
			return false
		}
	}
	return true
}

func readFullAt(r io.ReaderAt, p []byte, off int64) (n int, err error) {
	return io.ReadFull(io.NewSectionReader(r, off, int64(len(p))), p)
}

var (
	zeroBufsMu sync.Mutex
	// Entries are never removed so uintptr addresses returned by AcquireUFFDChunk
	// remain pinned for the lifetime of the process.
	zeroBufs sync.Map // int64 -> []byte
)

// getZeroBuf returns a shared read-only slice of size zero bytes for serving
// UFFD hole copies without allocating a per-store buffer.
func getZeroBuf(size int64) []byte {
	if v, ok := zeroBufs.Load(size); ok {
		return v.([]byte)
	}
	zeroBufsMu.Lock()
	defer zeroBufsMu.Unlock()
	if v, ok := zeroBufs.Load(size); ok {
		return v.([]byte)
	}
	b := make([]byte, size)
	zeroBufs.Store(size, b)
	return b
}

// memoryAddress returns the memory address of the first byte of a slice
func memoryAddress(s []byte) uintptr {
	return uintptr(unsafe.Pointer(&s[0]))
}

// checkBounds checks whether a read or write operation is safe.
func checkBounds(opName string, storeSize int64, p []byte, off int64) error {
	if off < 0 || off+int64(len(p)) > storeSize {
		return status.InvalidArgumentErrorf("invalid %s at offset 0x%x, length 0x%x", opName, off, len(p))
	}
	return nil
}
