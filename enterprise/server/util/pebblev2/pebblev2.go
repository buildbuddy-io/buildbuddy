package pebblev2

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"runtime"
	"runtime/pprof"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/batchrepr"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/v2/sstable"
)

const (
	// Maximum amount of time to wait for a pebble Sync. A warning will be
	// logged if a sync takes longer than this.
	maxSyncDuration = 10 * time.Second
)

var (
	warnAboutLeaks = flag.Bool("cache.pebble_v2.warn_about_leaks", true, "If set, warn about leaked DB handles")
)

var pebbleIterProfile = pprof.NewProfile("pebble_v2_open_iter")

var NoSync = pebble.NoSync
var Sync = pebble.Sync
var ErrNotFound = pebble.ErrNotFound

var NewCache = pebble.NewCache
var NewCacheWithShards = pebble.NewCacheWithShards
var WithFlushedWAL = pebble.WithFlushedWAL
var Peek = pebble.Peek
var DefaultFS = vfs.Default

const (
	FormatMinSupported    = pebble.FormatMinSupported
	FormatVirtualSSTables = pebble.FormatVirtualSSTables
	FormatNewest          = pebble.FormatNewest
)

type FormatMajorVersion = pebble.FormatMajorVersion
type Cache = pebble.Cache
type ClockProStats = pebble.ClockProStats
type Options = pebble.Options
type WriteOptions = pebble.WriteOptions
type IterOptions = pebble.IterOptions
type LevelOptions = pebble.LevelOptions
type BloomFilterPolicy = bloom.FilterPolicy
type Snapshot = pebble.Snapshot
type Metrics = pebble.Metrics
type EventListener = pebble.EventListener
type WriteStallBeginInfo = pebble.WriteStallBeginInfo
type DiskSlowInfo = pebble.DiskSlowInfo
type DBDesc = pebble.DBDesc

type FS = vfs.FS

type Iterator interface {
	io.Closer

	// First moves the iterator the the first key/value pair. Returns true if the
	// iterator is pointing at a valid entry and false otherwise.
	First() bool

	// Valid returns true if the iterator is positioned at a valid key/value pair
	// and false otherwise.
	Valid() bool

	// Next moves the iterator to the next key/value pair. Returns true if the
	// iterator is pointing at a valid entry and false otherwise.
	Next() bool

	// SeekGE moves the iterator to the first key/value pair whose key is greater
	// than or equal to the given key. Returns true if the iterator is pointing at
	// a valid entry and false otherwise.
	SeekGE(key []byte) bool

	// SeekLT moves the iterator to the last key/value pair whose key is less than
	// the given key. Returns true if the iterator is pointing at a valid entry and
	// false otherwise.
	SeekLT(key []byte) bool

	// Key returns the key of the current key/value pair, or nil if done. The
	// caller should not modify the contents of the returned slice, and its
	// contents may change on the next call to Next.
	Key() []byte

	// Value returns the value of the current key/value pair, or nil if done. The
	// caller should not modify the contents of the returned slice, and its
	// contents may change on the next call to Next.
	Value() []byte

	// Error returns any accumulated error. Check it after a scan: an error
	// ends iteration the same way exhaustion does.
	Error() error
}

type Reader interface {
	// Get gets the value for the given key. It returns ErrNotFound if the DB
	// does not contain the key.
	//
	// The caller should not modify the contents of the returned slice, but it is
	// safe to modify the contents of the argument after Get returns. The
	// returned slice will remain valid until the returned Closer is closed. On
	// success, the caller MUST call closer.Close() or a memory leak will occur.
	Get(key []byte) (value []byte, closer io.Closer, err error)

	// NewIter returns an iterator that is unpositioned (Iterator.Valid() will
	// return false). The iterator can be positioned via a call to SeekGE,
	// SeekLT, First or Last.
	NewIter(o *pebble.IterOptions) (Iterator, error)
}

type Writer interface {
	// Apply the operations contained in the batch to the DB.
	//
	// It is safe to modify the contents of the arguments after Apply returns.
	Apply(batch Batch, o *pebble.WriteOptions) error

	// Set sets the value for the given key. It overwrites any previous value
	// for that key; a DB is not a multi-map.
	//
	// It is safe to modify the contents of the arguments after Set returns.
	Set(key, value []byte, o *pebble.WriteOptions) error

	// Delete deletes the value for the given key. Deletes are blind all will
	// succeed even if the given key does not exist.
	//
	// It is safe to modify the contents of the arguments after Delete returns.
	Delete(key []byte, o *pebble.WriteOptions) error

	// DeleteRange deletes all of the point keys (and values) in the range
	// [start,end) (inclusive on start, exclusive on end). DeleteRange does NOT
	// delete overlapping range keys (eg, keys set via RangeKeySet).
	//
	// It is safe to modify the contents of the arguments after DeleteRange
	// returns.
	DeleteRange(start, end []byte, o *pebble.WriteOptions) error

	// LogData adds the specified to the batch. The data will be written to the
	// WAL, but not added to memtables or sstables. Log data is never indexed,
	// which makes it useful for testing WAL performance.
	//
	// It is safe to modify the contents of the argument after LogData returns.
	LogData(data []byte, opts *pebble.WriteOptions) error
}

type Batch interface {
	io.Closer
	Reader
	Writer

	// Commit applies the batch to its parent writer.
	Commit(o *pebble.WriteOptions) error

	// Count returns the count of memtable-modifying operations in this batch. All
	// operations with the except of LogData increment this count.
	Count() uint32

	// Empty returns true if the batch is empty, and false otherwise.
	Empty() bool

	// Returns the current size of the batch.
	Len() int

	Reader() batchrepr.Reader

	Reset()
}

// IPebbleDB is an interface the covers the methods on a pebble.DB used by our
// code. An interface is required so that the DB leaser can return a pebble.DB
// embedded in a struct that implements this interface.
type IPebbleDB interface {
	Reader
	Writer
	io.Closer

	EstimateDiskUsage(start, end []byte) (uint64, error)
	Flush() error
	Metrics() *pebble.Metrics
	NewBatch() Batch
	NewIndexedBatch() Batch
	NewSnapshot() *pebble.Snapshot

	// Compact the specified range of keys in the database.
	Compact(start, end []byte, parallelize bool) error

	// Checkpoint constructs a snapshot of the DB instance in the specified
	// directory. The WAL, MANIFEST, OPTIONS, and sstables will be copied into the
	// snapshot. Hard links will be used when possible. Beware of the significant
	// space overhead for a checkpoint if hard links are disabled. Also beware that
	// even if hard links are used, the space overhead for the checkpoint will
	// increase over time as the DB performs compactions.
	Checkpoint(destDir string, opts ...pebble.CheckpointOption) error

	// Returns the major version of the underlying pebble DB.
	FormatMajorVersion() pebble.FormatMajorVersion

	// Ingest atomically adds all given external SST files to the DB in a
	// single manifest edit. Pebble hard-links (or copies) each file into the
	// DB directory before committing the manifest edit and unlinks the
	// original paths only after it succeeds; on error, internal links are
	// cleaned up and the original input files remain on disk for the caller to
	// remove or retry. On success, Pebble unlinks ingested files and any
	// remaining empty SSTs are removed best-effort (removal errors are logged
	// rather than returned because the manifest edit has already committed).
	// External SSTs must store values inline (no external blob
	// references), which works whether or not value separation is enabled on
	// the DB.
	Ingest(ctx context.Context, paths []string) error

	// NewSSTWriter creates a writer for a new external SST file at path on the
	// DB's filesystem, configured to match the DB's options and format version.
	NewSSTWriter(path string) (*SSTWriter, error)
}

// SSTWriter writes sorted key-value entries to an external SST file that can
// be atomically added to a DB via IPebbleDB.Ingest.
type SSTWriter struct {
	w      *sstable.Writer
	fs     vfs.FS
	path   string
	count  int
	closed bool
}

// Set writes a key-value entry to the SST. Keys must be added in strictly
// ascending order according to the DB's comparer.
func (sw *SSTWriter) Set(key, value []byte) error {
	if err := sw.w.Set(key, value); err != nil {
		return err
	}
	sw.count++
	return nil
}

// Count returns the number of entries written to the SST so far.
func (sw *SSTWriter) Count() int {
	return sw.count
}

// Path returns the filesystem path of the SST file.
func (sw *SSTWriter) Path() string {
	return sw.path
}

// Commit finalizes, syncs, and closes the SST file so it can be passed to
// Ingest. If finalizing fails, the partial file is removed.
func (sw *SSTWriter) Commit() error {
	if sw.closed {
		return nil
	}
	sw.closed = true
	if err := sw.w.Close(); err != nil {
		_ = sw.fs.Remove(sw.path)
		return err
	}
	return nil
}

// Close aborts an uncommitted writer, closing it and removing the partial SST
// file. It is a no-op if Commit has already been called, so callers can safely
// defer Close before calling Commit.
func (sw *SSTWriter) Close() error {
	if sw.closed {
		return nil
	}
	sw.closed = true
	err := sw.w.Close()
	_ = sw.fs.Remove(sw.path)
	return err
}

type instrumentedIter struct {
	db *instrumentedDB

	iter *pebble.Iterator
}

func (i *instrumentedIter) Close() error {
	pebbleIterProfile.Remove(i)
	return i.iter.Close()
}

func (i *instrumentedIter) First() bool {
	t := i.db.iterFirstMetrics.Track()
	defer t.Done()
	return i.iter.First()
}

func (i *instrumentedIter) Valid() bool {
	return i.iter.Valid()
}

func (i *instrumentedIter) Next() bool {
	t := i.db.iterNextMetrics.Track()
	defer t.Done()
	return i.iter.Next()
}

func (i *instrumentedIter) SeekGE(key []byte) bool {
	t := i.db.iterSeekGEMetrics.Track()
	defer t.Done()
	return i.iter.SeekGE(key)
}

func (i *instrumentedIter) SeekLT(key []byte) bool {
	t := i.db.iterSeekLTMetrics.Track()
	defer t.Done()
	return i.iter.SeekLT(key)
}

func (i *instrumentedIter) Error() error {
	return i.iter.Error()
}

func (i *instrumentedIter) Key() []byte {
	return i.iter.Key()
}

func (i *instrumentedIter) Value() []byte {
	return i.iter.Value()
}

type instrumentedBatch struct {
	pebble.Writer

	batch *pebble.Batch
	db    *instrumentedDB
}

func (ib *instrumentedBatch) Close() error {
	return ib.batch.Close()
}

func (ib *instrumentedBatch) Get(key []byte) (value []byte, closer io.Closer, err error) {
	t := ib.db.batchGetMetrics.Track()
	defer t.Done()
	return ib.batch.Get(key)
}

func (ib *instrumentedBatch) Commit(o *pebble.WriteOptions) error {
	t := ib.db.batchCommitMetrics.Track()
	defer t.Done()
	return ib.batch.Commit(o)
}

func (ib *instrumentedBatch) Count() uint32 {
	return ib.batch.Count()
}

func (ib *instrumentedBatch) Empty() bool {
	return ib.batch.Empty()
}

func (ib *instrumentedBatch) Len() int {
	return ib.batch.Len()
}

func (ib *instrumentedBatch) NewIter(o *pebble.IterOptions) (Iterator, error) {
	iter, err := ib.batch.NewIter(o)
	if err != nil {
		return nil, err
	}
	return &instrumentedIter{ib.db, iter}, nil
}

func (ib *instrumentedBatch) Apply(batch Batch, opts *pebble.WriteOptions) error {
	return ib.batch.Apply(batch.(*instrumentedBatch).batch, opts)
}

func (ib *instrumentedBatch) Reader() batchrepr.Reader {
	return ib.batch.Reader()
}
func (ib *instrumentedBatch) Reset() {
	ib.batch.Reset()
}

type opMetrics struct {
	count prometheus.Counter
	hist  prometheus.Observer
}

type opTracker struct {
	hist  prometheus.Observer
	start time.Time
}

func (ot *opTracker) Done() {
	ot.hist.Observe(float64(time.Since(ot.start).Microseconds()))
}

func (om *opMetrics) Track() opTracker {
	om.count.Inc()
	return opTracker{hist: om.hist, start: time.Now()}
}

type instrumentedDB struct {
	db   *pebble.DB
	opts *pebble.Options

	iterFirstMetrics  *opMetrics
	iterNextMetrics   *opMetrics
	iterSeekGEMetrics *opMetrics
	iterSeekLTMetrics *opMetrics

	dbApplyMetrics       *opMetrics
	dbGetMetrics         *opMetrics
	dbSetMetrics         *opMetrics
	dbDeleteMetrics      *opMetrics
	dbDeleteRangeMetrics *opMetrics
	dbLogDataMetrics     *opMetrics
	dbFlushMetrics       *opMetrics
	dbCheckpointMetrics  *opMetrics
	dbIngestMetrics      *opMetrics

	batchGetMetrics    *opMetrics
	batchCommitMetrics *opMetrics
}

func (idb *instrumentedDB) Get(key []byte) (value []byte, closer io.Closer, err error) {
	t := idb.dbGetMetrics.Track()
	defer t.Done()
	return idb.db.Get(key)
}

func (idb *instrumentedDB) Set(key, value []byte, o *pebble.WriteOptions) error {
	t := idb.dbSetMetrics.Track()
	defer t.Done()
	return idb.db.Set(key, value, o)
}

func (idb *instrumentedDB) Delete(key []byte, o *pebble.WriteOptions) error {
	t := idb.dbDeleteMetrics.Track()
	defer t.Done()
	return idb.db.Delete(key, o)
}

func (idb *instrumentedDB) DeleteRange(start, end []byte, o *pebble.WriteOptions) error {
	t := idb.dbDeleteRangeMetrics.Track()
	defer t.Done()
	return idb.db.DeleteRange(start, end, o)
}

func (idb *instrumentedDB) LogData(data []byte, opts *pebble.WriteOptions) error {
	t := idb.dbLogDataMetrics.Track()
	defer t.Done()
	return idb.db.LogData(data, opts)
}

func (idb *instrumentedDB) Close() error {
	return idb.db.Close()
}

func (idb *instrumentedDB) EstimateDiskUsage(start, end []byte) (uint64, error) {
	return idb.db.EstimateDiskUsage(start, end)
}

func (idb *instrumentedDB) Flush() error {
	t := idb.dbFlushMetrics.Track()
	defer t.Done()
	return idb.db.Flush()
}

func (idb *instrumentedDB) Metrics() *pebble.Metrics {
	return idb.db.Metrics()
}

func (idb *instrumentedDB) NewSnapshot() *pebble.Snapshot {
	return idb.db.NewSnapshot()
}

func (idb *instrumentedDB) Compact(start, end []byte, parallelize bool) error {
	return idb.db.Compact(context.Background(), start, end, parallelize)
}

func (idb *instrumentedDB) Checkpoint(destDir string, opts ...pebble.CheckpointOption) error {
	t := idb.dbCheckpointMetrics.Track()
	defer t.Done()
	return idb.db.Checkpoint(destDir, opts...)
}

func (idb *instrumentedDB) Apply(batch Batch, opts *pebble.WriteOptions) error {
	t := idb.dbApplyMetrics.Track()
	defer t.Done()
	return idb.db.Apply(batch.(*instrumentedBatch).batch, opts)
}

func (idb *instrumentedDB) NewIter(o *pebble.IterOptions) (Iterator, error) {
	iter, err := idb.db.NewIter(o)
	if err != nil {
		return nil, err
	}
	res := &instrumentedIter{idb, iter}
	pebbleIterProfile.Add(res, 1)
	return res, nil
}

func (idb *instrumentedDB) NewBatch() Batch {
	batch := idb.db.NewBatch()
	return &instrumentedBatch{batch, batch, idb}
}

func (idb *instrumentedDB) NewIndexedBatch() Batch {
	batch := idb.db.NewIndexedBatch()
	return &instrumentedBatch{batch, batch, idb}
}

// FormatMajorVersion returns the major version of the underlying pebble DB.
func (idb *instrumentedDB) FormatMajorVersion() pebble.FormatMajorVersion {
	return idb.db.FormatMajorVersion()
}

func (idb *instrumentedDB) Ingest(ctx context.Context, paths []string) error {
	t := idb.dbIngestMetrics.Track()
	defer t.Done()
	if err := idb.db.Ingest(ctx, paths); err != nil {
		return err
	}
	// Pebble elides empty SSTs without removing them; clean up any remaining
	// input files best-effort. Do not return a removal error here because
	// Pebble has already committed the ingest to the manifest.
	for _, p := range paths {
		if err := idb.opts.FS.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
			log.Warningf("pebblev2: failed to remove leftover ingested SST %q: %s", p, err)
		}
	}
	return nil
}

func (idb *instrumentedDB) NewSSTWriter(path string) (*SSTWriter, error) {
	f, err := idb.opts.FS.Create(path, vfs.WriteCategoryUnspecified)
	if err != nil {
		return nil, err
	}
	// Use level-0 writer options, which inherit the DB's compression, bloom
	// filter, block size, and table format. If per-level compression is ever
	// configured differently for the bottom level, target len(opts.Levels)-1
	// for disjoint SSTs that ingest directly into L6.
	writerOpts := idb.opts.MakeWriterOptions(0, idb.db.FormatMajorVersion().MaxTableFormat())
	return &SSTWriter{
		w:    sstable.NewWriter(objstorageprovider.NewFileWritable(f), writerOpts),
		fs:   idb.opts.FS,
		path: path,
	}, nil
}

func Open(dbDir string, id string, options *pebble.Options) (IPebbleDB, error) {
	db, err := pebble.Open(dbDir, options)
	if err != nil {
		return nil, err
	}

	opts := options.Clone()
	opts.EnsureDefaults()

	opMetrics := func(op string) *opMetrics {
		metricsLabels := prometheus.Labels{
			metrics.PebbleOperation: op,
			metrics.PebbleID:        id,
		}
		return &opMetrics{
			count: metrics.PebbleCachePebbleOpCount.With(metricsLabels),
			hist:  metrics.PebbleCachePebbleOpLatencyUsec.With(metricsLabels),
		}
	}
	idb := &instrumentedDB{
		db:                   db,
		opts:                 opts,
		iterFirstMetrics:     opMetrics("iter_first"),
		iterNextMetrics:      opMetrics("iter_next"),
		iterSeekGEMetrics:    opMetrics("iter_seek_ge"),
		iterSeekLTMetrics:    opMetrics("iter_seek_lt"),
		dbApplyMetrics:       opMetrics("apply"),
		dbGetMetrics:         opMetrics("get"),
		dbSetMetrics:         opMetrics("set"),
		dbDeleteMetrics:      opMetrics("delete"),
		dbDeleteRangeMetrics: opMetrics("delete_range"),
		dbLogDataMetrics:     opMetrics("log_data"),
		dbFlushMetrics:       opMetrics("flush"),
		dbCheckpointMetrics:  opMetrics("checkpoint"),
		dbIngestMetrics:      opMetrics("ingest"),
		batchGetMetrics:      opMetrics("batch_get"),
		batchCommitMetrics:   opMetrics("batch_commit"),
	}
	return idb, err
}

// Leaser is an interface implemented by the leaser that allows clients to get
// a leased pebble DB or close the leaser.
type Leaser interface {
	DB() (IPebbleDB, error)
	Close()
}

type leaser struct {
	db       IPebbleDB
	waiters  sync.WaitGroup
	dbCalls  atomic.Int64
	closedMu sync.RWMutex // PROTECTS(closed)
	closed   bool
}

// NewDBLeaser returns a new DB leaser that wraps db and serializes access to
// it.
//
// Clients can call the leaser's DB() method to get a handle to the wrapped
// pebble DB. Clients are then required call *Close* on this handle when done
// to prevent leaks. The DB cannot be closed until all handles are returned.
//
// Once the DB leaser has been closed with Close(), no new handles can be
// acquired, instead an Unavailable error is returned.
func NewDBLeaser(db IPebbleDB) Leaser {
	return &leaser{db: db}
}

func (l *leaser) Close() {
	l.closedMu.Lock()
	if l.closed {
		l.closedMu.Unlock()
		return
	}
	l.closed = true
	l.closedMu.Unlock()

	// wait for all db users to finish up.
	l.waiters.Wait()
}

func (l *leaser) DB() (IPebbleDB, error) {
	l.closedMu.RLock()
	defer l.closedMu.RUnlock()
	if l.closed {
		// The DB is closed during shutdown. Return Unavailable so that
		// clients retry, likely against another server.
		return nil, status.UnavailableError("db is closed")
	}

	handle := &refCountedDB{
		IPebbleDB:  l.db,
		refCounter: newRefCounter(&l.waiters),
	}

	// mod by a prime number to avoid always warning about the same call site.
	if *warnAboutLeaks && l.dbCalls.Add(1)%11 == 1 {
		location := "unknown"
		if _, file, no, ok := runtime.Caller(1); ok {
			location = fmt.Sprintf("%s:%d", file, no)
		}
		handle.finalizerSet = true
		runtime.SetFinalizer(handle, func(h *refCountedDB) {
			if !h.refCounter.closed.Load() {
				alert.UnexpectedEvent("pebble_db_handle_leak", "DB() handle leak at %s!", location)
			}
		})
	}
	return handle, nil
}

type refCounter struct {
	wg     *sync.WaitGroup
	closed atomic.Bool
}

func newRefCounter(wg *sync.WaitGroup) *refCounter {
	wg.Add(1)
	return &refCounter{
		wg: wg,
	}
}

func (r *refCounter) Close() error {
	// CompareAndSwap ensures only one of several concurrent Close calls
	// decrements the WaitGroup.
	if r.closed.CompareAndSwap(false, true) {
		r.wg.Add(-1)
	}
	return nil
}

type refCountedDB struct {
	IPebbleDB
	*refCounter
	finalizerSet bool
}

func (r *refCountedDB) Close() error {
	if r.finalizerSet {
		runtime.SetFinalizer(r, nil)
	}
	// Just close the refcounter, not the DB.
	return r.refCounter.Close()
}

type fnReadCloser struct {
	io.ReadCloser
	closeFn func() error
}

type fnReadCloseWriterTo struct {
	fnReadCloser
	io.WriterTo
}

// ReadCloserWithFunc wraps the input reader so that rc.Close also calls
// closeFn. If the input is an io.WriterTo, the output will be as well.
func ReadCloserWithFunc(rc io.ReadCloser, closeFn func() error) io.ReadCloser {
	r := fnReadCloser{rc, closeFn}
	if wt, ok := rc.(io.WriterTo); ok {
		return &fnReadCloseWriterTo{r, wt}
	}
	return &r
}

func (f fnReadCloser) Close() error {
	err := f.ReadCloser.Close()
	closeFnErr := f.closeFn()

	if err == nil && closeFnErr != nil {
		return closeFnErr
	}
	return err
}

func GetCopy(b Reader, key []byte) ([]byte, error) {
	buf, closer, err := b.Get(key)
	if err != nil {
		if err == pebble.ErrNotFound {
			return nil, status.NotFoundErrorf("key %q not found", key)
		}
		return nil, err
	}
	defer closer.Close()
	if len(buf) == 0 {
		return nil, status.NotFoundErrorf("key %q not found (empty value)", key)
	}

	// We need to copy the value before closer is closed.
	val := make([]byte, len(buf))
	copy(val, buf)
	return val, nil
}

func GetProto(b Reader, key []byte, pb proto.Message) error {
	buf, closer, err := b.Get(key)
	if err != nil {
		if err == pebble.ErrNotFound {
			return status.NotFoundErrorf("key %q not found", key)
		}
		return err
	}
	defer closer.Close()
	if len(buf) == 0 {
		return status.NotFoundErrorf("key %q not found (empty value)", key)
	}
	if err := proto.Unmarshal(buf, pb); err != nil {
		return status.InternalErrorf("error parsing value for %q: %s", key, err)
	}
	return nil
}

func LookupProto(iter Iterator, key []byte, pb proto.Message) error {
	if !iter.SeekGE(key) || !bytes.Equal(iter.Key(), key) {
		return status.NotFoundErrorf("key %q not found", key)
	}
	if err := proto.Unmarshal(iter.Value(), pb); err != nil {
		return status.InternalErrorf("error parsing value for %q: %s", key, err)
	}
	return nil
}

type MetricsCollector struct {
	// Atomicly accessed metrics updated by pebble callbacks.
	writeStallCount      atomic.Int64
	writeStallDuration   atomic.Int64
	writeStallStartNanos atomic.Int64
	diskSlowCount        atomic.Int64
	diskStallCount       atomic.Int64
}

func (mc *MetricsCollector) BackgroundError(err error) {
	log.Errorf("Pebble Cache background error: %v", err)
}

func (mc *MetricsCollector) WriteStallStats() (int64, time.Duration) {
	count := mc.writeStallCount.Load()
	return count, time.Duration(mc.writeStallDuration.Load())
}

func (mc *MetricsCollector) DiskStallStats() (int64, int64) {
	slowCount := mc.diskSlowCount.Load()
	stallCount := mc.diskStallCount.Load()
	return slowCount, stallCount
}

func (mc *MetricsCollector) WriteStallBegin(info pebble.WriteStallBeginInfo) {
	startNanos := time.Now().UnixNano()
	mc.writeStallStartNanos.Store(startNanos)
	mc.writeStallCount.Add(1)
}

func (mc *MetricsCollector) WriteStallEnd() {
	startNanos := mc.writeStallStartNanos.Swap(0)
	if startNanos == 0 {
		return
	}
	stallDuration := time.Now().UnixNano() - startNanos
	if stallDuration < 0 {
		return
	}
	mc.writeStallDuration.Add(stallDuration)
}

func (mc *MetricsCollector) DiskSlow(info pebble.DiskSlowInfo) {
	if info.Duration.Seconds() >= maxSyncDuration.Seconds() {
		mc.diskStallCount.Add(1)
		log.Errorf("Pebble Cache: disk stall: unable to write %q in %.2f seconds.", info.Path, info.Duration.Seconds())
		return
	}
	mc.diskSlowCount.Add(1)
}

func (mc *MetricsCollector) UpdateMetrics(m *Metrics, om Metrics, cacheName string) error {
	// Compaction related metrics.
	incCompactionMetric := func(compactionType string, oldValue, newValue int64) {
		lbls := prometheus.Labels{
			metrics.CompactionType: compactionType,
			metrics.CacheNameLabel: cacheName,
		}
		metrics.PebbleCachePebbleCompactCount.With(lbls).Add(float64(newValue - oldValue))
	}
	incCompactionMetric("default", om.Compact.DefaultCount, m.Compact.DefaultCount)
	incCompactionMetric("delete_only", om.Compact.DeleteOnlyCount, m.Compact.DeleteOnlyCount)
	incCompactionMetric("elision_only", om.Compact.ElisionOnlyCount, m.Compact.ElisionOnlyCount)
	incCompactionMetric("move", om.Compact.MoveCount, m.Compact.MoveCount)
	incCompactionMetric("read", om.Compact.ReadCount, m.Compact.ReadCount)
	incCompactionMetric("rewrite", om.Compact.RewriteCount, m.Compact.RewriteCount)

	nameLabel := prometheus.Labels{
		metrics.CacheNameLabel: cacheName,
	}
	metrics.PebbleCachePebbleCompactEstimatedDebtBytes.With(nameLabel).Set(float64(m.Compact.EstimatedDebt))
	metrics.PebbleCachePebbleCompactInProgressBytes.With(nameLabel).Set(float64(m.Compact.InProgressBytes))
	metrics.PebbleCachePebbleCompactInProgress.With(nameLabel).Set(float64(m.Compact.NumInProgress))
	metrics.PebbleCachePebbleCompactMarkedFiles.With(nameLabel).Set(float64(m.Compact.MarkedFiles))

	// Level metrics.
	for i, l := range m.Levels {
		ol := om.Levels[i]
		lbls := prometheus.Labels{
			metrics.PebbleLevel:    strconv.Itoa(i),
			metrics.CacheNameLabel: cacheName,
		}
		metrics.PebbleCachePebbleLevelSublevels.With(lbls).Set(float64(l.Sublevels))
		metrics.PebbleCachePebbleLevelNumFiles.With(lbls).Set(float64(l.TablesCount))
		metrics.PebbleCachePebbleLevelSizeBytes.With(lbls).Set(float64(l.TablesSize))
		metrics.PebbleCachePebbleLevelScore.With(lbls).Set(l.Score)
		metrics.PebbleCachePebbleLevelBytesInCount.With(lbls).Add(float64(l.TableBytesIn - ol.TableBytesIn))
		metrics.PebbleCachePebbleLevelBytesIngestedCount.With(lbls).Add(float64(l.TableBytesIngested - ol.TableBytesIngested))
		metrics.PebbleCachePebbleLevelBytesMovedCount.With(lbls).Add(float64(l.TableBytesMoved - ol.TableBytesMoved))
		metrics.PebbleCachePebbleLevelBytesReadCount.With(lbls).Add(float64(l.TableBytesRead - ol.TableBytesRead))
		metrics.PebbleCachePebbleLevelBytesCompactedCount.With(lbls).Add(float64(l.TableBytesCompacted - ol.TableBytesCompacted))
		metrics.PebbleCachePebbleLevelBytesFlushedCount.With(lbls).Add(float64(l.TableBytesFlushed - ol.TableBytesFlushed))
		metrics.PebbleCachePebbleLevelTablesCompactedCount.With(lbls).Add(float64(l.TablesCompacted - ol.TablesCompacted))
		metrics.PebbleCachePebbleLevelTablesFlushedCount.With(lbls).Add(float64(l.TablesFlushed - ol.TablesFlushed))
		metrics.PebbleCachePebbleLevelTablesIngestedCount.With(lbls).Add(float64(l.TablesIngested - ol.TablesIngested))
		metrics.PebbleCachePebbleLevelTablesMovedCount.With(lbls).Add(float64(l.TablesMoved - ol.TablesMoved))
	}

	// WAL metrics.
	metrics.PebbleCachePebbleWALBytesWritten.With(nameLabel).Add(float64(m.WAL.BytesWritten - om.WAL.BytesWritten))
	metrics.PebbleCachePebbleWALBytesIn.With(nameLabel).Add(float64(m.WAL.BytesIn - om.WAL.BytesIn))

	// Block cache metrics.
	metrics.PebbleCachePebbleBlockCacheSizeBytes.With(nameLabel).Set(float64(m.BlockCache.Size))
	hitLabel := prometheus.Labels{
		metrics.CacheNameLabel:     cacheName,
		metrics.CacheHitMissStatus: "hit",
	}
	missLabel := prometheus.Labels{
		metrics.CacheNameLabel:     cacheName,
		metrics.CacheHitMissStatus: "miss",
	}
	metrics.PebbleCachePebbleBlockCacheRequestsCount.With(hitLabel).Add(float64(m.BlockCache.Hits - om.BlockCache.Hits))
	metrics.PebbleCachePebbleBlockCacheRequestsCount.With(missLabel).Add(float64(m.BlockCache.Misses - om.BlockCache.Misses))
	metrics.PebbleCachePebbleTableCacheRequestsCount.With(hitLabel).Add(float64(m.FileCache.Hits - om.FileCache.Hits))
	metrics.PebbleCachePebbleTableCacheRequestsCount.With(missLabel).Add(float64(m.FileCache.Misses - om.FileCache.Misses))

	// Write Stall metrics
	count, dur := mc.WriteStallStats()
	metrics.PebbleCacheWriteStallCount.With(nameLabel).Set(float64(count))
	metrics.PebbleCacheWriteStallDurationUsec.With(nameLabel).Observe(float64(dur.Microseconds()))

	// Zombie table metrics
	metrics.PebbleCacheZombieTableCount.With(nameLabel).Set(float64(m.Table.ZombieCount))
	metrics.PebbleCacheZombieTableSizeBytes.With(nameLabel).Set(float64(m.Table.ZombieSize))

	return nil
}

// UpdateBlockCacheMetrics exports the block cache's CLOCK-Pro state. s and old
// are the current and previous snapshots.
func UpdateBlockCacheMetrics(cacheName string, s, old ClockProStats) {
	nameLabel := prometheus.Labels{metrics.CacheNameLabel: cacheName}
	for hand, steps := range map[string]int64{
		"cold": s.StepsCold - old.StepsCold,
		"hot":  s.StepsHot - old.StepsHot,
		"test": s.StepsTest - old.StepsTest,
	} {
		metrics.PebbleCachePebbleBlockCacheClockStepsCount.With(prometheus.Labels{
			metrics.CacheNameLabel:           cacheName,
			metrics.BlockCacheClockHandLabel: hand,
		}).Add(float64(steps))
	}
	metrics.PebbleCachePebbleBlockCacheClockColdEvictionsCount.With(nameLabel).Add(float64(s.ColdEvictions - old.ColdEvictions))
	for pageType, v := range map[string][2]int64{
		"hot":  {s.SizeHot, s.CountHot},
		"cold": {s.SizeCold, s.CountCold},
		"test": {s.SizeTest, s.CountTest},
	} {
		lbls := prometheus.Labels{
			metrics.CacheNameLabel:          cacheName,
			metrics.BlockCachePageTypeLabel: pageType,
		}
		metrics.PebbleCachePebbleBlockCacheClockSizeBytes.With(lbls).Set(float64(v[0]))
		metrics.PebbleCachePebbleBlockCacheClockEntries.With(lbls).Set(float64(v[1]))
	}
	metrics.PebbleCachePebbleBlockCacheClockColdTargetBytes.With(nameLabel).Set(float64(s.ColdTarget))
}
