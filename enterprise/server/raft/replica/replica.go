package replica

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/constants"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/events"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/keys"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/lib/set"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/qps"
	"github.com/buildbuddy-io/buildbuddy/server/util/rangemap"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"

	"github.com/docker/go-units"
	"github.com/jonboulle/clockwork"
	"github.com/lni/dragonboat/v4"
	"github.com/prometheus/client_golang/prometheus"

	pebble "github.com/buildbuddy-io/buildbuddy/enterprise/server/util/pebblev2"
	rfpb "github.com/buildbuddy-io/buildbuddy/proto/raft"
	sgpb "github.com/buildbuddy-io/buildbuddy/proto/storage"
	dbsm "github.com/lni/dragonboat/v4/statemachine"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	gstatus "google.golang.org/grpc/status"
)

const (
	gb = 1 << 30
)

var (
	// Flush snapshot batches before they approach Pebble's size limit. Pebble
	// panics when the batch is greater than ~4GB (or 2GB on 32-bit systems)
	// Tests lower this to exercise multi-batch restores.
	snapshotBatchSizeBytes = 1 * gb

	// Test hooks follow. All are nil outside tests. Tests set and restore them
	// while replicas are running, so they're atomic.

	// saveSnapshotHook runs before SaveSnapshot writes anything. See
	// TestingSetSaveSnapshotHook.
	saveSnapshotHook atomic.Pointer[SaveSnapshotHook]
	// recoverSnapshotHook runs at each RecoverSnapshotStage of
	// RecoverFromSnapshot. See TestingSetRecoverSnapshotHook.
	recoverSnapshotHook atomic.Pointer[RecoverSnapshotHook]
	// postCommitHookAllow decides whether singleUpdate runs each post-commit
	// hook. See TestingSetPostCommitHookFilter.
	postCommitHookAllow atomic.Pointer[PostCommitHookFilter]

	// Estimated disk usage will be re-computed when more than this many
	// state machine updates have happened since the last check.
	// Assuming 1024 size chunks, checking every 1000 writes will mean
	// re-evaluating our size when it's increased by ~1MB.
	entriesBetweenUsageChecks = flag.Int("cache.raft.entries_between_usage_checks", 1_000, "Re-check usage after this many updates")

	// splitSSTSeq generates unique temp SST filenames across concurrent splits.
	// Starting from 0 on restart is safe because store.New wipes and recreates
	// split_sst_tmp before opening any replicas.
	splitSSTSeq atomic.Uint64
)

// Replicas need a reference back to the Store that holds them in order to
// add and remove themselves, read files from peers, etc. In order to make this
// more easily testable in a standalone fashion, IStore mocks out just the
// necessary methods that a Replica requires a Store to have.
type IStore interface {
	UpdateRange(rd *rfpb.RangeDescriptor, r *Replica)
	RemoveRange(rd *rfpb.RangeDescriptor, r *Replica)
	SnapshotCluster(ctx context.Context, rangeID uint64) error
	StartShard(ctx context.Context, req *rfpb.StartShardRequest) (*rfpb.StartShardResponse, error)
	// StartShardWithIngest starts a replica after optionally ingesting sstPaths
	// and writing atimeKeys (full Pebble atime-index keys from
	// keys.AtimeIndexKey referencing the destination replica's storage keys).
	StartShardWithIngest(ctx context.Context, req *rfpb.StartShardRequest, sstPaths []string, atimeKeys [][]byte) (*rfpb.StartShardResponse, error)
	SSTTempDir() string
	NHID() string
	Zone() string
}

// Replica implements the interface IOnDiskStateMachine. More details of
// IOnDiskStateMachine can be found at https://pkg.go.dev/github.com/lni/dragonboat/v4/statemachine#IOnDiskStateMachine.
type Replica struct {
	leaser pebble.Leaser

	rangeID     uint64
	replicaID   uint64
	replicaName string
	// Immutable prefixes capped at len so append(prefix, key...) never mutates
	// their backing arrays.
	dataPrefix  []byte
	localPrefix []byte
	// The ID of the node where this replica resided.
	NHID string

	store               IStore
	lastAppliedIndex    uint64
	lastUsageCheckIndex uint64

	log log.Logger
	// shrinkMu serializes BatchLookup (RLock) against shrinking commits (Lock)
	// so a read cannot validate against the pre-shrink rangeDescriptor and then
	// miss keys deleted by wb.DeleteRange before setRange updates the
	// descriptor. Lock order: shrinkMu -> rangeMu -> store.rangeMu.
	shrinkMu        sync.RWMutex
	rangeMu         sync.RWMutex
	rangeDescriptor *rfpb.RangeDescriptor
	mappedRange     *rangemap.Range
	leaseMu         sync.RWMutex
	rangeLease      *rfpb.RangeLeaseRecord

	broadcast chan<- events.Event

	readQPS        *qps.Counter
	raftProposeQPS *qps.Counter

	// readCount / proposeCount are the per-range read / propose counters
	// (metrics.RaftReads / metrics.RaftProposals), resolved once per range
	// descriptor in setRange so the hot request paths avoid building label
	// maps on every op. atomic so the Lookup / Update goroutines can load
	// them lock-free while setRange swaps them in. nil until the first
	// setRange.
	readCount    atomic.Pointer[prometheus.Counter]
	proposeCount atomic.Pointer[prometheus.Counter]

	// txid that locked the mapped range.
	// We want to lock the mapped range when we are in the process of splitting.
	mappedRangeLockingTXID []byte
	lockedKeys             map[string][]byte       // key => txid
	prepared               map[string]pebble.Batch // string(txid) => prepared batch.

	entriesBetweenUsageChecks uint64

	bgCtx      context.Context
	bgCancelFn context.CancelFunc
}

const uint64EncodingSizeBytes = 8

func uint64ToBytes(i uint64) []byte {
	buf := make([]byte, uint64EncodingSizeBytes)
	binary.LittleEndian.PutUint64(buf, i)
	return buf
}

func bytesToUint64(buf []byte) uint64 {
	return binary.LittleEndian.Uint64(buf)
}

func isLocalKey(key []byte) bool {
	return bytes.HasPrefix(key, constants.LocalPrefix) ||
		bytes.HasPrefix(key, constants.SystemPrefix) ||
		bytes.HasPrefix(key, constants.MetaRangePrefix)
}

func sizeOf(key []byte, val []byte) (int64, error) {
	if isLocalKey(key) {
		return int64(len(val)), nil
	}

	md := &sgpb.FileMetadata{}
	if err := proto.Unmarshal(val, md); err != nil {
		return 0, err
	}
	size := int64(len(val))
	if md.GetStorageMetadata().GetFileMetadata() != nil {
		size += md.GetStoredSizeBytes()
	}
	return size, nil
}

func (sm *Replica) batchContainsKey(wb pebble.Batch, key []byte) ([]byte, bool) {
	k := sm.replicaLocalKey(key)
	batchReader := wb.Reader()
	for len(batchReader) > 0 {
		_, ukey, value, _, _ := batchReader.Next()
		if bytes.Equal(ukey, k) {
			return value, true
		}
	}
	return nil, false
}

func (sm *Replica) replicaDataKey(logicalKey []byte) []byte {
	return append(sm.dataPrefix, logicalKey...)
}

// storageKey returns the replica-prefixed Pebble key for logical key:
// "\x01c<rangeID>n<replicaID>-<key>" for local/system/meta keys, or
// "c<rangeID>n<replicaID>-<key>" for data keys.
func (sm *Replica) storageKey(key []byte) []byte {
	if isLocalKey(key) {
		return sm.replicaLocalKey(key)
	}
	return sm.replicaDataKey(key)
}

func (sm *Replica) replicaLocalKey(key []byte) []byte {
	if !isLocalKey(key) {
		log.Debugf("Key %q does not need a prefix!", key)
		return key
	}
	if bytes.HasPrefix(key, sm.localPrefix) {
		log.Debugf("Key %q already has replica prefix!", key)
		return key
	}
	return append(sm.localPrefix, key...)
}

func (sm *Replica) Usage() (*rfpb.ReplicaUsage, error) {
	sm.rangeMu.RLock()
	rd := sm.rangeDescriptor
	sm.rangeMu.RUnlock()

	ru := &rfpb.ReplicaUsage{
		Replica: &rfpb.ReplicaDescriptor{
			RangeId:   sm.rangeID,
			ReplicaId: sm.replicaID,
			Nhid:      proto.String(sm.NHID),
		},
		RangeId: rd.GetRangeId(),
	}
	db, err := sm.leaser.DB()
	if err != nil {
		return nil, err
	}
	defer db.Close()
	// Scope EstimateDiskUsage to [rd.Start, rd.End) rather than the full
	// replica prefix: Pebble estimates SST overlap and ignores uncompacted
	// DeleteRange tombstones, so using the full prefix would keep reporting
	// pre-split disk usage after a shrink until compaction runs.
	lower, upper := keys.ReplicaDataBounds(sm.rangeID, sm.replicaID, rd.GetStart(), rd.GetEnd())
	sizeBytes, err := db.EstimateDiskUsage(lower, upper)
	if err != nil {
		return nil, err
	}
	ru.EstimatedDiskBytesUsed = int64(sizeBytes)
	ru.ReadQps, ru.RaftProposeQps = sm.QPS()

	return ru, nil
}

// QPS returns the replica's rates of read requests and of applied raft
// entries.
func (sm *Replica) QPS() (read, raftPropose int64) {
	return int64(sm.readQPS.Get()), int64(sm.raftProposeQPS.Get())
}

func rdString(rd *rfpb.RangeDescriptor) string {
	if rd == nil {
		return "<nil>"
	}
	return fmt.Sprintf("Range(%d) [%q, %q) gen %d", rd.GetRangeId(), rd.GetStart(), rd.GetEnd(), rd.GetGeneration())
}

func (sm *Replica) notifyListenersOfUsage(rd *rfpb.RangeDescriptor, usage *rfpb.ReplicaUsage) {
	if sm.broadcast == nil {
		return
	}
	usage.RangeId = rd.GetRangeId()
	up := events.RangeUsageEvent{
		Type:            events.EventRangeUsageUpdated,
		RangeDescriptor: rd,
		ReplicaUsage:    usage,
	}

	select {
	case sm.broadcast <- up:
		break
	default:
		metrics.RaftStoreEventBroadcastDropped.With(prometheus.Labels{
			metrics.RaftEventBroadcaster: "replica",
			metrics.RaftEventType:        up.EventType().String(),
		}).Inc()
		sm.log.Warningf("replica dropped usage update: %+v", up)
	}
}

func (sm *Replica) setRangeLease(val []byte) error {
	lease := &rfpb.RangeLeaseRecord{}
	if err := proto.Unmarshal(val, lease); err != nil {
		return err
	}
	sm.leaseMu.Lock()
	sm.rangeLease = lease
	sm.leaseMu.Unlock()
	return nil
}

func (sm *Replica) GetRangeLease() *rfpb.RangeLeaseRecord {
	sm.leaseMu.RLock()
	defer sm.leaseMu.RUnlock()
	return sm.rangeLease
}

func (sm *Replica) setRange(val []byte) error {
	rangeDescriptor := &rfpb.RangeDescriptor{}
	if err := proto.Unmarshal(val, rangeDescriptor); err != nil {
		return err
	}

	sm.rangeMu.Lock()
	sm.log.Infof("Range descriptor is changing from %s to %s", rdString(sm.rangeDescriptor), rdString(rangeDescriptor))
	sm.rangeDescriptor = rangeDescriptor
	sm.mappedRange = &rangemap.Range{
		Start: rangeDescriptor.GetStart(),
		End:   rangeDescriptor.GetEnd(),
	}
	// Resolve the counter handles once here so the hot request paths
	// (handleRead / singleUpdate) avoid building label maps on every op.
	labels := keys.RangeMetricLabels(rangeDescriptor, sm.NHID, sm.store.Zone())
	readCount := metrics.RaftReads.With(labels)
	proposeCount := metrics.RaftProposals.With(labels)
	sm.readCount.Store(&readCount)
	sm.proposeCount.Store(&proposeCount)
	sm.store.UpdateRange(sm.rangeDescriptor, sm)
	sm.rangeMu.Unlock()

	if usage, err := sm.Usage(); err == nil {
		// Set RaftBytes directly here rather than going through the event
		// channel (which can drop under load). The apply path will refresh
		// it as data is written; this guarantees presence at replica open
		// and on every range-descriptor mutation.
		metrics.RaftBytes.With(keys.RangeMetricLabels(rangeDescriptor, sm.NHID, sm.store.Zone())).Set(float64(usage.GetEstimatedDiskBytesUsed()))
		sm.notifyListenersOfUsage(rangeDescriptor, usage)
	} else {
		sm.log.Errorf("Error computing usage upon opening replica: %s", err)
	}
	return nil
}

func (sm *Replica) rangeCheckedSet(wb pebble.Batch, key, val []byte) error {
	if isLocalKey(key) {
		// Still here? this is a local key, so treat it appropriately.
		key = sm.replicaLocalKey(key)
		return fatal(wb.Set(key, val, nil /*ignored write options*/))
	}

	if err := sm.checkKeyInRange(key); err != nil {
		return err
	}
	return fatal(wb.Set(sm.replicaDataKey(key), val, nil /*ignored write options*/))
}

// checkKeyInRange returns an OutOfRange error if the replica's range doesn't
// contain key, which must not be a local key.
func (sm *Replica) checkKeyInRange(key []byte) error {
	sm.rangeMu.RLock()
	defer sm.rangeMu.RUnlock()
	if sm.mappedRange != nil && sm.mappedRange.Contains(key) {
		return nil
	}
	return status.OutOfRangeErrorf("%s: [%s] range %s does not contain key %q", constants.RangeNotCurrentMsg, sm.replicaName, sm.mappedRange, string(key))
}

func (sm *Replica) lookup(db ReplicaReader, key []byte) ([]byte, error) {
	buf, closer, err := db.Get(sm.storageKey(key))
	if err != nil {
		if err == pebble.ErrNotFound {
			return nil, status.NotFoundErrorf("[%s] Key not found: %w", sm.replicaName, err)
		}
		return nil, err
	}
	defer closer.Close()
	if len(buf) == 0 {
		return nil, status.NotFoundErrorf("[%s] Key not found (empty)", sm.replicaName)
	}

	// We need to copy the value from pebble before
	// closer is closed.
	val := make([]byte, len(buf))
	copy(val, buf)
	return val, nil
}

func (sm *Replica) LastAppliedIndex() (uint64, error) {
	readDB, err := sm.leaser.DB()
	if err != nil {
		return 0, err
	}
	defer readDB.Close()
	return sm.getLastAppliedIndex(readDB)
}

func (sm *Replica) getLastAppliedIndex(db ReplicaReader) (uint64, error) {
	val, err := sm.lookup(db, constants.LastAppliedIndexKey)
	if err != nil {
		if status.IsNotFoundError(err) {
			return 0, nil
		}
		return 0, err
	}
	if len(val) != uint64EncodingSizeBytes {
		return 0, status.InternalErrorf("[%s] last applied index has length %d, expected %d", sm.replicaName, len(val), uint64EncodingSizeBytes)
	}
	return bytesToUint64(val), nil
}

type ReplicaReader interface {
	pebble.Reader
	io.Closer
}

type ReplicaWriter interface {
	pebble.Writer
	io.Closer

	// Would prefer to just use pebble.Writer here but the interface offers
	// no functionality for actually creating a new batch, so we amend it.
	NewBatch() pebble.Batch
	NewIndexedBatch() pebble.Batch
	NewSnapshot() *pebble.Snapshot
}

// checkLocks checks if any keys in this batch are already locked and returns an
// error if so: the txn must abort.
func (sm *Replica) checkLocks(wb pebble.Batch, txid []byte) error {
	batchReader := wb.Reader()
	for len(batchReader) > 0 {
		_, ukey, _, _, _ := batchReader.Next()
		keyString := string(ukey)
		lockingTxid, ok := sm.lockedKeys[keyString]
		if ok && !bytes.Equal(txid, lockingTxid) {
			return status.UnavailableErrorf("[%s] %s %q, locked by %q", sm.replicaName, constants.ConflictKeyMsg, keyString, string(lockingTxid))
		}
		if logicalKey, ok := bytes.CutPrefix(ukey, sm.dataPrefix); ok {
			sm.rangeMu.RLock()
			containsKey := sm.mappedRange != nil && sm.mappedRange.Contains(logicalKey)
			sm.rangeMu.RUnlock()
			if containsKey && len(sm.mappedRangeLockingTXID) > 0 && !bytes.Equal(txid, sm.mappedRangeLockingTXID) {
				return status.UnavailableErrorf("[%s] %s %q, locked by %q", sm.replicaName, constants.ConflictKeyMsg, string(logicalKey), string(sm.mappedRangeLockingTXID))
			}
		}
	}
	return nil
}

// acquireLocks locks all of the keys in batch `wb`.
func (sm *Replica) acquireLocks(wb pebble.Batch, txid []byte) {
	batchReader := wb.Reader()
	for len(batchReader) > 0 {
		_, ukey, _, _, _ := batchReader.Next()
		keyString := string(ukey)
		sm.lockedKeys[keyString] = append(make([]byte, 0, len(txid)), txid...)
	}
}

// releaseLocks unlocks all the keys in the batch `wb` locked with `txid`. If a
// row in `wb` is locked by another transaction, an error is logged and the row
// lock is left unchanged.
func (sm *Replica) releaseLocks(wb pebble.Batch, txid []byte) {
	// Unlock all the keys in this batch.
	batchReader := wb.Reader()
	for len(batchReader) > 0 {
		_, ukey, _, _, _ := batchReader.Next()
		keyString := string(ukey)
		lockingTxid, ok := sm.lockedKeys[keyString]
		if !ok || !bytes.Equal(txid, lockingTxid) {
			sm.log.Errorf("Key %q was not locked by %q; should have been", keyString, string(txid))
		} else {
			delete(sm.lockedKeys, keyString)
		}
	}
	if bytes.Equal(sm.mappedRangeLockingTXID, txid) {
		sm.mappedRangeLockingTXID = nil
	}
}

// buildTransaction evaluates a prepare without publishing its locks or batch.
// The caller owns the returned batch until it calls
// installPreparedTransaction.
func (sm *Replica) buildTransaction(txid []byte, batchReq *rfpb.BatchCmdRequest) (pebble.Batch, *rfpb.BatchCmdResponse, error) {
	db, err := sm.leaser.DB()
	if err != nil {
		return nil, nil, fatal(err)
	}
	defer db.Close()
	txn := db.NewIndexedBatch()

	// Close the batch unless ownership is transferred to the caller.
	loaded := false
	defer func() {
		if !loaded {
			txn.Close()
		}
	}()

	// Run all the propose commands against the txn batch.
	batchRsp := &rfpb.BatchCmdResponse{}
	for _, union := range batchReq.GetUnion() {
		rsp, err := sm.handlePropose(txn, union)
		if err != nil {
			return nil, nil, err
		}
		if rsp.GetStatus().GetCode() != 0 {
			// Request errors, such as CAS mismatches, reject prepare.
			return nil, &rfpb.BatchCmdResponse{Status: rsp.GetStatus()}, nil
		}
		batchRsp.Union = append(batchRsp.Union, rsp)
	}

	// Check if there are any locked keys conflicting.
	if err := sm.checkLocks(txn, txid); err != nil {
		return nil, &rfpb.BatchCmdResponse{Status: statusProto(err)}, nil
	}

	loaded = true
	return txn, batchRsp, nil
}

func (sm *Replica) installPreparedTransaction(txid []byte, txn pebble.Batch, lockMappedRange bool) {
	sm.acquireLocks(txn, txid)

	if lockMappedRange {
		// Copy: txid may alias a pebble iterator's key buffer, which is reused
		// after the iterator moves.
		sm.mappedRangeLockingTXID = bytes.Clone(txid)
	}

	sm.prepared[string(txid)] = txn
}

func (sm *Replica) loadTxnIntoMemory(txid []byte, batchReq *rfpb.BatchCmdRequest) error {
	txn, rsp, err := sm.buildTransaction(txid, batchReq)
	if err != nil {
		return err
	}
	if err := gstatus.FromProto(rsp.GetStatus()).Err(); err != nil {
		return err
	}
	sm.installPreparedTransaction(txid, txn, batchReq.GetLockMappedRange())
	return nil
}

// prepareTransaction stages the recovery record in wb. Locks and prepared state
// are installed after wb commits, together with the session and applied index.
func (sm *Replica) prepareTransaction(wb pebble.Batch, txid []byte, batchReq *rfpb.BatchCmdRequest) (pebble.Batch, *rfpb.BatchCmdResponse, error) {
	markerKey := keys.MakeKey(constants.LocalTxnRollbackMarkerPrefix, txid)
	if _, err := sm.lookup(wb, markerKey); err == nil {
		err := status.FailedPreconditionErrorf("%s: [%s] txid=%q", constants.TxnRolledBackMessage, sm.replicaName, txid)
		return nil, &rfpb.BatchCmdResponse{Status: statusProto(err)}, nil
	} else if !status.IsNotFoundError(err) {
		return nil, nil, err
	}

	buf, err := proto.Marshal(batchReq)
	if err != nil {
		return nil, &rfpb.BatchCmdResponse{Status: statusProto(err)}, nil
	}

	txn, batchRsp, err := sm.buildTransaction(txid, batchReq)
	if err != nil || txn == nil {
		return nil, batchRsp, err
	}

	// Save the txn batch on-disk in case of a restart.
	txKey := keys.MakeKey(constants.LocalTransactionPrefix, txid)
	if err := wb.Set(sm.replicaLocalKey(txKey), buf, nil); err != nil {
		txn.Close()
		return nil, nil, err
	}

	return txn, batchRsp, nil
}

// commitTransaction stages the prepared writes and recovery-record deletion in
// wb. The caller must commit wb with the session and applied index before
// calling finalizeTransaction to release the locks and prepared state.
func (sm *Replica) commitTransaction(wb pebble.Batch, txid []byte) (*rfpb.BatchCmdResponse, error) {
	txn, ok := sm.prepared[string(txid)]
	if !ok {
		err := status.NotFoundErrorf("%s: [%s] txid=%q", constants.TxnNotFoundMessage, sm.replicaName, txid)
		return &rfpb.BatchCmdResponse{Status: statusProto(err)}, nil
	}
	if err := wb.Apply(txn, nil); err != nil {
		return nil, err
	}
	txKey := keys.MakeKey(constants.LocalTransactionPrefix, txid)
	if err := wb.Delete(sm.replicaLocalKey(txKey), nil); err != nil {
		return nil, err
	}
	return &rfpb.BatchCmdResponse{}, nil
}

// rollbackTransaction stages deletion of the prepared record and a rollback
// marker that fences future prepareTransaction calls for txid. Prepared state
// and locks remain unchanged until wb commits. finalizedAtUsec must be a
// real (positive) proposer-stamped time: GC only deletes markers whose
// timestamp is positive and at or before its cutoff, so a non-positive value is
// never collected (safe — fencing is preserved, never prematurely dropped).
func (sm *Replica) rollbackTransaction(wb pebble.Batch, txid []byte, finalizedAtUsec int64) error {
	markerKey := keys.MakeKey(constants.LocalTxnRollbackMarkerPrefix, txid)
	if _, ok := sm.prepared[string(txid)]; ok {
		txKey := keys.MakeKey(constants.LocalTransactionPrefix, txid)
		if err := wb.Delete(sm.replicaLocalKey(txKey), nil /*ignore write options*/); err != nil {
			return err
		}
	}
	return wb.Set(sm.replicaLocalKey(markerKey), uint64ToBytes(uint64(finalizedAtUsec)), nil /*ignored write options*/)
}

func (sm *Replica) finalizeTransaction(txid []byte) {
	if txn, ok := sm.prepared[string(txid)]; ok {
		sm.releaseLocks(txn, txid)
		delete(sm.prepared, string(txid))
		txn.Close()
	}
}

func rollbackMarkerFinalizedAtUsec(val []byte) (int64, error) {
	if len(val) != uint64EncodingSizeBytes {
		return 0, status.InvalidArgumentErrorf("rollback marker timestamp has length %d, expected %d", len(val), uint64EncodingSizeBytes)
	}
	return int64(bytesToUint64(val)), nil
}

// HasTxnRollbackMarkersBeforeForTest scans this replica's local rollback markers
// and returns true if any has a positive timestamp at or before cutoffUsec.
// Non-positive timestamps are skipped (see rollbackTransaction). Exported only
// for tests, which can't reach the node-local marker keyspace directly.
func (sm *Replica) HasTxnRollbackMarkersBeforeForTest(cutoffUsec int64) (bool, error) {
	db, err := sm.leaser.DB()
	if err != nil {
		return false, err
	}
	defer db.Close()

	start, end := keys.Range(sm.replicaLocalKey(constants.LocalTxnRollbackMarkerPrefix))
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	})
	if err != nil {
		return false, err
	}
	defer iter.Close()

	for iter.First(); iter.Valid(); iter.Next() {
		finalizedAtUsec, err := rollbackMarkerFinalizedAtUsec(iter.Value())
		if err != nil {
			sm.log.Errorf("unable to parse rollback marker %q: %s", iter.Key(), err)
			continue
		}
		// Skip non-positive timestamps so a marker never expires before its real
		// finalize time; see rollbackTransaction.
		if finalizedAtUsec > 0 && finalizedAtUsec <= cutoffUsec {
			return true, nil
		}
	}
	return false, nil
}

func (sm *Replica) deleteTxnRollbackMarkersBefore(wb pebble.Batch, req *rfpb.DeleteTxnRollbackMarkersBeforeRequest) (*rfpb.DeleteTxnRollbackMarkersBeforeResponse, error) {
	start, end := keys.Range(sm.replicaLocalKey(constants.LocalTxnRollbackMarkerPrefix))
	iter, err := wb.NewIter(&pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	})
	if err != nil {
		return nil, fatal(err)
	}
	defer iter.Close()

	cutoffUsec := req.GetCutoffUsec()
	for iter.First(); iter.Valid(); iter.Next() {
		finalizedAtUsec, err := rollbackMarkerFinalizedAtUsec(iter.Value())
		if err != nil {
			sm.log.Errorf("unable to parse rollback marker %q: %s", iter.Key(), err)
			continue
		}
		// Skip non-positive timestamps so a marker never expires before its real
		// finalize time; see rollbackTransaction.
		if finalizedAtUsec > 0 && finalizedAtUsec <= cutoffUsec {
			if err := wb.Delete(iter.Key(), nil /* ignore write options */); err != nil {
				return nil, fatal(err)
			}
		}
	}
	return &rfpb.DeleteTxnRollbackMarkersBeforeResponse{}, nil
}

func (sm *Replica) loadInflightTransactions(db ReplicaReader) ([]*rfpb.PostCommitHook, error) {
	start, end := keys.Range(sm.localPrefix)
	iterOpts := &pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	}
	iter, err := db.NewIter(iterOpts)
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var startShardHooks []*rfpb.PostCommitHook
	for iter.First(); iter.Valid(); iter.Next() {
		if !bytes.HasPrefix(iter.Key(), sm.localPrefix) {
			// Skip keys that are not ours.
			continue
		}
		key := iter.Key()[len(sm.localPrefix):]
		if !bytes.HasPrefix(key, constants.LocalTransactionPrefix) {
			// Skip non-inflight-transactions
			continue
		}
		txid := key[len(constants.LocalTransactionPrefix):]

		batchReq := &rfpb.BatchCmdRequest{}
		if err := proto.Unmarshal(iter.Value(), batchReq); err != nil {
			return nil, err
		}
		sm.log.Warningf("txid: %q, batchReq: %+v", txid, batchReq)
		if err := sm.loadTxnIntoMemory(txid, batchReq); err != nil {
			return nil, err
		}
		for _, hook := range batchReq.GetPostCommitHooks() {
			if hook.GetStartShard() != nil {
				startShardHooks = append(startShardHooks, hook)
			}
		}
	}
	return startShardHooks, nil
}

func (sm *Replica) loadRangeDescriptor(db ReplicaReader) error {
	buf, err := sm.lookup(db, constants.LocalRangeKey)
	if status.IsNotFoundError(err) {
		sm.log.Debugf("Replica opened but range not yet set: %s", err)
		return nil
	}
	if err != nil {
		return err
	}
	return sm.setRange(buf)
}

func (sm *Replica) loadRangeLease(db ReplicaReader) error {
	buf, err := sm.lookup(db, constants.LocalRangeLeaseKey)
	if status.IsNotFoundError(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return sm.setRangeLease(buf)
}

// clearInMemoryReplicaState clears in-memory replica state.
func (sm *Replica) clearInMemoryReplicaState() {
	sm.rangeMu.Lock()
	sm.rangeDescriptor = nil
	sm.mappedRange = nil
	sm.rangeMu.Unlock()
	sm.leaseMu.Lock()
	sm.rangeLease = nil
	sm.leaseMu.Unlock()

	for _, txn := range sm.prepared {
		txn.Close()
	}
	sm.prepared = make(map[string]pebble.Batch)
	sm.lockedKeys = make(map[string][]byte)
	sm.mappedRangeLockingTXID = nil
	sm.lastAppliedIndex = 0
}

// clearRangeData clears all data keys belonging to this replica, along with
// their atime-index entries.
func (sm *Replica) clearRangeData(db pebble.IPebbleDB) error {
	lower, upper := keys.ReplicaDataPrefixBounds(sm.rangeID, sm.replicaID)
	return DeleteRangeDataAndAtimeIndexEntries(db, lower, upper, pebble.Sync)
}

// clearReplica clears in-memory replica state, and local range data on the disk.
func (sm *Replica) clearReplica(db ReplicaWriter) error {
	wb := db.NewBatch()
	defer wb.Close()

	start, end := keys.Range(sm.localPrefix)
	if err := wb.DeleteRange(start, end, nil /*ignored write options*/); err != nil {
		return err
	}
	if err := wb.Commit(pebble.Sync); err != nil {
		return err
	}

	sm.clearInMemoryReplicaState()
	return nil
}

// loadReplicaState loads any in-memory replica state from the DB.
func (sm *Replica) loadReplicaState(db ReplicaReader) error {
	if err := sm.loadRangeDescriptor(db); err != nil {
		return err
	}
	if err := sm.loadRangeLease(db); err != nil {
		return err
	}
	startShardHooks, err := sm.loadInflightTransactions(db)
	if err != nil {
		return err
	}
	lastStoredIndex, err := sm.getLastAppliedIndex(db)
	if err != nil {
		return err
	}
	if sm.lastAppliedIndex > lastStoredIndex {
		return status.FailedPreconditionErrorf("[%s] last applied not moving forward: %d > %d", sm.replicaName, sm.lastAppliedIndex, lastStoredIndex)
	}
	sm.lastAppliedIndex = lastStoredIndex
	sm.log.Infof("[%s] loaded replica state, lastAppliedIndex=%d", sm.replicaName, sm.lastAppliedIndex)

	// Re-run StartShard hooks for prepared split transactions in case this
	// node crashed before running the one-shot post-commit hook or recovered
	// the prepared state from a snapshot. If the split already rolled back
	// before this replica applied the rollback, StartShard either returns
	// ErrReplicaRemoved (if the shard was already removed with a tombstone)
	// or starts a transient zombie shard that the janitor cleans up once
	// this replica catches up.
	for _, hook := range startShardHooks {
		sm.handlePostCommit(hook)
	}
	return nil
}

// Open opens the existing on disk state machine to be used or it creates a
// new state machine with empty state if it does not exist. Open returns the
// most recent index value of the Raft log that has been persisted, or it
// returns 0 when the state machine is a new one.
//
// The provided read only chan struct{} channel is used to notify the Open
// method that the node has been stopped and the Open method can choose to
// abort by returning an ErrOpenStopped error.
//
// Open is called shortly after the Raft node is started. The Update method
// and the Lookup method will not be called before the completion of the Open
// method.
func (sm *Replica) Open(stopc <-chan struct{}) (uint64, error) {
	db, err := sm.leaser.DB()
	if err != nil {
		return 0, err
	}
	defer db.Close()

	if err := sm.loadReplicaState(db); err != nil {
		return 0, err
	}
	return sm.lastAppliedIndex, nil
}

// checkNotFileRecordKey refuses generic KV writes to file-record keys. File
// records must be written through SetRequest (and mutated via UpdateAtime /
// Delete): those paths validate the key and value, and the atime index relies
// on them being the only writers of record keyspace.
func (sm *Replica) checkNotFileRecordKey(key []byte) error {
	if keys.PartitionIDFromRangeStart(key) != "" {
		return status.InvalidArgumentErrorf("[%s] cannot direct write file-record key %q; use SetRequest instead", sm.replicaName, key)
	}
	return nil
}

// checkLocalStateValue rejects a range descriptor or lease that would fail to
// load after the write commits.
func (sm *Replica) checkLocalStateValue(key, val []byte) error {
	var msg proto.Message
	switch localKey := sm.replicaLocalKey(key); {
	case bytes.Equal(localKey, sm.replicaLocalKey(constants.LocalRangeKey)):
		msg = &rfpb.RangeDescriptor{}
	case bytes.Equal(localKey, sm.replicaLocalKey(constants.LocalRangeLeaseKey)):
		msg = &rfpb.RangeLeaseRecord{}
	default:
		return nil
	}
	if err := proto.Unmarshal(val, msg); err != nil {
		return status.InvalidArgumentErrorf("[%s] invalid value for key %q: %s", sm.replicaName, key, err)
	}
	return nil
}

func (sm *Replica) directWrite(wb pebble.Batch, req *rfpb.DirectWriteRequest) (*rfpb.DirectWriteResponse, error) {
	kv := req.GetKv()
	if err := sm.checkNotFileRecordKey(kv.GetKey()); err != nil {
		return nil, err
	}
	if err := sm.checkLocalStateValue(kv.GetKey(), kv.GetValue()); err != nil {
		return nil, err
	}
	err := sm.rangeCheckedSet(wb, kv.Key, kv.Value)
	return &rfpb.DirectWriteResponse{}, err
}

func (sm *Replica) directDelete(wb pebble.Batch, req *rfpb.DirectDeleteRequest) (*rfpb.DirectDeleteResponse, error) {
	if !isLocalKey(req.GetKey()) {
		return nil, status.InvalidArgumentErrorf("[%s] cannot direct delete non-local key; use Delete instead", sm.replicaName)
	}
	key := sm.replicaLocalKey(req.GetKey())
	if err := wb.Delete(key, nil /* ignore write options*/); err != nil {
		return nil, fatal(err)
	}
	return &rfpb.DirectDeleteResponse{}, nil
}

func (sm *Replica) directRead(db ReplicaReader, req *rfpb.DirectReadRequest) (*rfpb.DirectReadResponse, error) {
	buf, err := sm.lookup(db, req.GetKey())
	if err != nil {
		return nil, err
	}
	rsp := &rfpb.DirectReadResponse{
		Kv: &rfpb.KV{
			Key:   req.GetKey(),
			Value: buf,
		},
	}
	return rsp, nil
}

func (sm *Replica) increment(wb pebble.Batch, req *rfpb.IncrementRequest) (*rfpb.IncrementResponse, error) {
	if len(req.GetKey()) == 0 {
		return nil, status.InvalidArgumentError("Increment requires a valid key.")
	}
	key := sm.replicaLocalKey(req.GetKey())
	buf, err := pebble.GetCopy(wb, key)
	if err != nil {
		if !status.IsNotFoundError(err) {
			return nil, fatal(err)
		}
	}
	var val uint64
	if status.IsNotFoundError(err) {
		val = 0
	} else if len(buf) != uint64EncodingSizeBytes {
		// DirectWrite and CAS can store any value at this key.
		return nil, status.InvalidArgumentErrorf("[%s] value for key %q has length %d, expected %d", sm.replicaName, req.GetKey(), len(buf), uint64EncodingSizeBytes)
	} else {
		val = bytesToUint64(buf)
	}
	val += req.GetDelta()
	newBuf := uint64ToBytes(val)
	if err := sm.checkLocalStateValue(req.GetKey(), newBuf); err != nil {
		return nil, err
	}
	if err := wb.Set(key, newBuf, nil /*ignored write options*/); err != nil {
		return nil, fatal(err)
	}
	return &rfpb.IncrementResponse{
		Key:   req.GetKey(),
		Value: val,
	}, nil
}

func (sm *Replica) cas(wb pebble.Batch, req *rfpb.CASRequest) (*rfpb.CASResponse, error) {
	kv := req.GetKv()
	if err := sm.checkNotFileRecordKey(kv.GetKey()); err != nil {
		return nil, err
	}
	var buf []byte
	var err error
	buf, err = sm.lookup(wb, kv.GetKey())
	if err != nil && !status.IsNotFoundError(err) {
		return nil, fatal(err)
	}

	// Match: set value and return new value + no error.
	if bytes.Equal(buf, req.GetExpectedValue()) {
		if err := sm.checkLocalStateValue(kv.GetKey(), kv.GetValue()); err != nil {
			return nil, err
		}
		err := sm.rangeCheckedSet(wb, kv.Key, kv.Value)
		if err == nil {
			return &rfpb.CASResponse{Kv: kv}, nil
		}
		return nil, err
	}

	// No match: return old value and error.
	return &rfpb.CASResponse{
		Kv: &rfpb.KV{
			Key:   kv.GetKey(),
			Value: buf,
		},
	}, status.FailedPreconditionError(constants.CASErrorMessage)
}

func absInt(i int64) int64 {
	if i < 0 {
		return -1 * i
	}
	return i
}

// findSplitPoint returns the key to split the range at: the record's key
// closest to the middle of the range, among those that leave each side with
// more than 20% of the range's size.
func (sm *Replica) findSplitPoint() (*rfpb.FindSplitPointResponse, error) {
	sm.rangeMu.Lock()
	rd := sm.rangeDescriptor
	sm.rangeMu.Unlock()

	// The meta range, and anything else before the data ranges, is not split.
	if bytes.Compare(rd.GetStart(), []byte{constants.UnsplittableMaxByte}) < 0 {
		return nil, status.FailedPreconditionErrorf("[%s] cannot split a range that starts at %q", sm.replicaName, rd.GetStart())
	}

	db, err := sm.leaser.DB()
	if err != nil {
		return nil, err
	}
	defer db.Close()

	lower, upper := keys.ReplicaDataPrefixBounds(sm.rangeID, sm.replicaID)
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	totalSize := int64(0)
	for iter.First(); iter.Valid(); iter.Next() {
		logicalKey := bytes.TrimPrefix(iter.Key(), sm.dataPrefix)
		size, err := sizeOf(logicalKey, iter.Value())
		if err != nil {
			return nil, err
		}
		totalSize += size
	}

	// The candidate closest to the middle of the range.
	var splitKey []byte
	// How far from the middle of the range is the candidate, in bytes.
	var splitDistance int64
	// The size of the left range, if the range is split at the current key.
	leftSize := int64(0)
	for iter.First(); iter.Valid(); iter.Next() {
		key := bytes.TrimPrefix(iter.Key(), sm.dataPrefix)
		if leftSize > totalSize/5 && leftSize < totalSize-totalSize/5 {
			distance := absInt(totalSize/2 - leftSize)
			if splitKey == nil || distance < splitDistance {
				splitKey, splitDistance = append(splitKey[:0], key...), distance
			}
		}
		if leftSize >= totalSize/2 {
			// Every later key is farther from the middle.
			break
		}

		size, err := sizeOf(key, iter.Value())
		if err != nil {
			return nil, err
		}
		leftSize += size
	}

	if splitKey == nil {
		return nil, status.NotFoundErrorf("[%s] Could not find split point. (Total size: %d)", sm.replicaName, totalSize)
	}
	return &rfpb.FindSplitPointResponse{SplitKey: splitKey}, nil
}

func (sm *Replica) fetchRanges(db ReplicaReader, req *rfpb.FetchRangesRequest) (*rfpb.FetchRangesResponse, error) {
	// At least one filter must be provided
	if len(req.GetRangeIds()) == 0 && req.GetNhid() == "" {
		return nil, status.InvalidArgumentError("either range_ids or nhid must be specified")
	}

	scanReq := &rfpb.ScanRequest{
		Start:    constants.MetaRangePrefix,
		End:      constants.SystemPrefix,
		ScanType: rfpb.ScanRequest_SEEKGT_SCAN_TYPE,
	}

	scanRsp, err := sm.scan(db, scanReq)
	if err != nil {
		return nil, err
	}

	rangeIDSet := set.From(req.GetRangeIds()...)

	nhid := req.GetNhid()
	rsp := &rfpb.FetchRangesResponse{}
	for _, kv := range scanRsp.GetKvs() {
		rd := &rfpb.RangeDescriptor{}
		if err := proto.Unmarshal(kv.GetValue(), rd); err != nil {
			return nil, status.InternalErrorf("scan returned unparsable kv: %w", err)
		}
		if rangeIDSet.Contains(rd.GetRangeId()) {
			rsp.Ranges = append(rsp.Ranges, rd)
			continue
		}
		if nhid != "" {
			if slices.ContainsFunc(rd.GetReplicas(), func(e *rfpb.ReplicaDescriptor) bool {
				return e.GetNhid() == nhid
			}) {
				rsp.Ranges = append(rsp.Ranges, rd)
				continue
			}
		}
	}
	return rsp, nil
}

func (sm *Replica) scan(db ReplicaReader, req *rfpb.ScanRequest) (*rfpb.ScanResponse, error) {
	if len(req.GetStart()) == 0 {
		return nil, status.InvalidArgumentError("Scan requires a valid key.")
	}

	var start, prefix []byte
	iterOpts := &pebble.IterOptions{}
	if isLocalKey(req.GetStart()) {
		prefix = sm.localPrefix
		start = sm.replicaLocalKey(req.GetStart())
		iterOpts.LowerBound = prefix
		if req.GetEnd() != nil {
			iterOpts.UpperBound = sm.replicaLocalKey(req.GetEnd())
		} else {
			iterOpts.UpperBound = sm.replicaLocalKey(keys.Key(req.GetStart()).Next())
		}
	} else {
		prefix = sm.dataPrefix
		start = sm.replicaDataKey(req.GetStart())
		iterOpts.LowerBound = prefix
		if req.GetEnd() != nil {
			iterOpts.UpperBound = sm.replicaDataKey(req.GetEnd())
		} else {
			iterOpts.UpperBound = sm.replicaDataKey(keys.Key(req.GetStart()).Next())
		}
	}

	iter, err := db.NewIter(iterOpts)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var t bool

	switch req.GetScanType() {
	case rfpb.ScanRequest_SEEKLT_SCAN_TYPE:
		t = iter.SeekLT(start)
	case rfpb.ScanRequest_SEEKGE_SCAN_TYPE:
		t = iter.SeekGE(start)
	case rfpb.ScanRequest_SEEKGT_SCAN_TYPE:
		t = iter.SeekGE(start)
		// If the iter's current key is *equal* to start, go to the next
		// key greater than this one.
		if t && bytes.Equal(iter.Key(), start) {
			t = iter.Next()
		}
	default:
		t = iter.SeekGE(start)
	}

	rsp := &rfpb.ScanResponse{}
	for ; t; t = iter.Next() {
		key := bytes.TrimPrefix(iter.Key(), prefix)

		k := make([]byte, len(key))
		copy(k, key)
		v := make([]byte, len(iter.Value()))
		copy(v, iter.Value())
		rsp.Kvs = append(rsp.Kvs, &rfpb.KV{
			Key:   k,
			Value: v,
		})
		if req.GetLimit() != 0 && len(rsp.GetKvs()) == int(req.GetLimit()) {
			break
		}
	}
	return rsp, nil
}

func (sm *Replica) get(db ReplicaReader, req *rfpb.GetRequest) (*rfpb.GetResponse, error) {
	// Check that key is a valid raft key.
	if _, err := filestore.ParseRaftKey(req.GetKey()); err != nil {
		return nil, err
	}

	iter, err := db.NewIter(nil /*default iterOptions*/)
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	fileMetadata, err := lookupFileMetadata(iter, sm.replicaDataKey(req.GetKey()))
	if err != nil {
		return nil, err
	}
	if fileMetadata.GetFileRecord() == nil {
		log.Warningf("stored FileMetadata has no FileRecord for key %q: %+v", req.GetKey(), fileMetadata)
	}
	return &rfpb.GetResponse{
		FileMetadata: fileMetadata,
	}, nil
}

// addAtimeIndex writes an atime-index entry for storageKey, which must be the
// replica-prefixed Pebble data key ("c<rangeID>n<replicaID>-<logicalKey>").
func addAtimeIndex(wb pebble.Batch, partID string, storageKey []byte, atimeUsec int64) error {
	if partID == "" {
		return nil
	}
	return fatal(wb.Set(keys.AtimeIndexKey(partID, atimeUsec, storageKey), nil, nil /*ignored write options*/))
}

// deleteAtimeIndex deletes the atime-index entry for storageKey, which must be
// the replica-prefixed Pebble data key ("c<rangeID>n<replicaID>-<logicalKey>").
func deleteAtimeIndex(wb pebble.Batch, partID string, storageKey []byte, atimeUsec int64) error {
	if partID == "" {
		return nil
	}
	return fatal(wb.Delete(keys.AtimeIndexKey(partID, atimeUsec, storageKey), nil /*ignored write options*/))
}

// recordAtimeUsec returns the atime of a serialized FileMetadata.
func recordAtimeUsec(buf []byte) (int64, error) {
	var md sgpb.FileMetadataRaftFindView
	if err := md.UnmarshalWire(buf); err != nil {
		return 0, err
	}
	return md.LastAccessUsec, nil
}

// atimeIndexCleanupCommitSizeBytes bounds the batches of
// DeleteRangeDataAndAtimeIndexEntries and deleteAtimeIndexEntriesFromSnapshot.
// Var so tests can force several chunks.
var atimeIndexCleanupCommitSizeBytes = 4 * 1024 * 1024

// stageAtimeIndexDeleteForRecord stages a delete for the atime-index entry of
// the record at storageKey ("c<rangeID>n<replicaID>-<logicalKey>"). Keys
// outside a partition or with non-FileMetadata values are skipped.
func stageAtimeIndexDeleteForRecord(wb pebble.Batch, storageKey, value []byte) error {
	// Keys outside a partition (e.g. the meta range) have no index entry.
	_, _, logicalKey, ok := keys.ParseReplicaDataKey(storageKey)
	if !ok {
		return nil
	}
	partID := keys.PartitionIDFromRangeStart(logicalKey)
	if partID == "" {
		return nil
	}
	atimeUsec, err := recordAtimeUsec(value)
	if err != nil {
		log.Warningf("skipping atime index cleanup for non-FileMetadata key %q: %s", storageKey, err)
		return nil
	}
	return wb.Delete(keys.AtimeIndexKey(partID, atimeUsec, storageKey), nil /*ignored write options*/)
}

// DeleteRangeDataAndAtimeIndexEntries deletes the records in [start, end) and
// their atime-index entries. Nothing may write to the span while it runs.
func DeleteRangeDataAndAtimeIndexEntries(db pebble.IPebbleDB, start, end []byte, opts *pebble.WriteOptions) error {
	iter, err := db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return err
	}
	defer iter.Close()
	wb := db.NewBatch()
	defer wb.Close()

	chunkStart := start
	commitChunk := func(chunkEnd []byte) error {
		if err := wb.DeleteRange(chunkStart, chunkEnd, nil /*ignored write options*/); err != nil {
			return err
		}
		if err := wb.Commit(opts); err != nil {
			return err
		}
		wb.Reset()
		chunkStart = chunkEnd
		return nil
	}

	for iter.First(); iter.Valid(); iter.Next() {
		if err := stageAtimeIndexDeleteForRecord(wb, iter.Key(), iter.Value()); err != nil {
			return err
		}
		if wb.Len() >= atimeIndexCleanupCommitSizeBytes {
			if err := commitChunk(keys.Key(iter.Key()).Next()); err != nil {
				return err
			}
		}
	}
	// Don't delete the rest of the span if the scan was cut short.
	if err := iter.Error(); err != nil {
		return err
	}
	return commitChunk(end)
}

func (sm *Replica) set(wb pebble.Batch, req *rfpb.SetRequest) (*rfpb.SetResponse, error) {
	// Check that key is a valid raft key.
	if _, err := filestore.ParseRaftKey(req.GetKey()); err != nil {
		return nil, err
	}
	// Check that value is non-nil.
	if req.GetFileMetadata() == nil {
		return nil, status.InvalidArgumentErrorf("Invalid (nil) FileMetadata for key %q", req.GetKey())
	}
	if req.GetFileMetadata().GetFileRecord() == nil {
		log.Warningf("incoming FileMetadata has no FileRecord for key %q: %+v", req.GetKey(), req.GetFileMetadata())
	}
	// Read the atime of the record being overwritten, if any, to move its
	// index entry. wb is an indexed batch, so this sees earlier writes in the
	// same batch.
	hasPrev := false
	var prevAtimeUsec int64
	storageKey := sm.replicaDataKey(req.GetKey())
	prevBuf, closer, err := wb.Get(storageKey)
	if err == nil {
		// found a previous record, decode its atime for index cleanup.
		prevAtimeUsec, err = recordAtimeUsec(prevBuf)
		closer.Close()
		if err != nil {
			// Assume the index didn't exist. It if it, we will clean it up
			// later.
			log.Warningf("[%s] failed to decode stored FileMetadata for key %q: %v", sm.replicaName, req.GetKey(), err)
		} else {
			hasPrev = true
		}
	} else if err != pebble.ErrNotFound {
		return nil, fatal(err)
	}

	buf, err := proto.Marshal(req.GetFileMetadata())
	if err != nil {
		return nil, err
	}
	if err := sm.rangeCheckedSet(wb, req.GetKey(), buf); err != nil {
		return nil, err
	}
	newAtimeUsec := req.GetFileMetadata().GetLastAccessUsec()
	partID := keys.PartitionIDFromRangeStart(req.GetKey())
	if hasPrev && prevAtimeUsec != newAtimeUsec {
		if err := deleteAtimeIndex(wb, partID, storageKey, prevAtimeUsec); err != nil {
			return nil, err
		}
	}
	if err := addAtimeIndex(wb, partID, storageKey, newAtimeUsec); err != nil {
		return nil, err
	}
	return &rfpb.SetResponse{}, nil
}

func (sm *Replica) delete(wb pebble.Batch, req *rfpb.DeleteRequest) (*rfpb.DeleteResponse, error) {
	// Check that key is a valid raft key.
	if _, err := filestore.ParseRaftKey(req.GetKey()); err != nil {
		return nil, err
	}
	if err := sm.checkKeyInRange(req.GetKey()); err != nil {
		return nil, err
	}
	iter, err := wb.NewIter(nil /*default iter options*/)
	if err != nil {
		return nil, fatal(err)
	}
	defer iter.Close()

	storageKey := sm.replicaDataKey(req.GetKey())
	fileMetadata, err := lookupFileMetadata(iter, storageKey)
	if err != nil {
		if status.IsNotFoundError(err) {
			return &rfpb.DeleteResponse{Missing: true}, nil
		}
		return nil, err
	}
	if req.GetMatchAtime() != 0 && req.GetMatchAtime() != fileMetadata.GetLastAccessUsec() {
		return nil, status.FailedPreconditionErrorf("Atime mismatch, expect atime %d, got %d", req.GetMatchAtime(), fileMetadata.GetLastAccessUsec())
	}
	if err := wb.Delete(storageKey, nil /*ignored write options*/); err != nil {
		return nil, fatal(err)
	}
	if err := deleteAtimeIndex(wb, keys.PartitionIDFromRangeStart(req.GetKey()), storageKey, fileMetadata.GetLastAccessUsec()); err != nil {
		return nil, err
	}
	return &rfpb.DeleteResponse{}, nil
}

func (sm *Replica) find(db ReplicaReader, req *rfpb.FindRequest) (*rfpb.FindResponse, error) {
	// Check that key is a valid raft key.
	if _, err := filestore.ParseRaftKey(req.GetKey()); err != nil {
		return nil, err
	}

	// Report missing and unparseable records as absent.
	buf, closer, err := db.Get(sm.replicaDataKey(req.GetKey()))
	if err == pebble.ErrNotFound {
		return &rfpb.FindResponse{}, nil
	}
	if err != nil {
		return nil, err
	}
	defer closer.Close()

	// Decode only the fields find needs instead of the full FileMetadata,
	// which may hold inline file data.
	var md sgpb.FileMetadataRaftFindView
	if len(buf) == 0 || md.UnmarshalWire(buf) != nil {
		return &rfpb.FindResponse{}, nil
	}

	rsp := &rfpb.FindResponse{
		// A zero-length stored file is an anomaly the read path treats as
		// missing, so report it absent here too.
		Present:        md.StoredSizeBytes != 0,
		LastAccessUsec: md.LastAccessUsec,
	}
	if md.StorageMetadata.HasGcsMetadata {
		gcs := md.StorageMetadata.GcsMetadata
		rsp.GcsMetadata = &sgpb.StorageMetadata_GCSMetadata{
			BlobName:           gcs.BlobName,
			LastCustomTimeUsec: gcs.LastCustomTimeUsec,
		}
	}
	return rsp, nil
}

func (sm *Replica) updateAtime(wb pebble.Batch, req *rfpb.UpdateAtimeRequest) (*rfpb.UpdateAtimeResponse, error) {
	// Check that key is a valid raft key.
	if _, err := filestore.ParseRaftKey(req.GetKey()); err != nil {
		return nil, err
	}
	if err := sm.checkKeyInRange(req.GetKey()); err != nil {
		return nil, err
	}

	buf, err := sm.lookup(wb, req.GetKey())
	if status.IsNotFoundError(err) {
		return nil, err
	}
	if err != nil {
		return nil, fatal(err)
	}
	fileMetadata := &sgpb.FileMetadata{}
	if err := proto.Unmarshal(buf, fileMetadata); err != nil {
		return nil, status.InternalErrorf("[%s] failed to decode stored FileMetadata for key %q: %w", sm.replicaName, req.GetKey(), err)
	}
	updated := false
	prevAtimeUsec := fileMetadata.GetLastAccessUsec()

	// Atime should always move forward. If the new one is behind, or is the same
	// value a retry already applied, don't attempt to add it.
	if fileMetadata.GetLastAccessUsec() < req.GetAccessTimeUsec() {
		fileMetadata.LastAccessUsec = req.GetAccessTimeUsec()
		updated = true
	}

	// Set only after the sender refreshed the object's custom time. Like the
	// atime, it only moves forward.
	if newCustomTime := req.GetLastCustomTimeUsec(); newCustomTime > 0 {
		gcsMetadata := fileMetadata.GetStorageMetadata().GetGcsMetadata()
		if gcsMetadata != nil && gcsMetadata.GetLastCustomTimeUsec() < newCustomTime {
			gcsMetadata.LastCustomTimeUsec = newCustomTime
			updated = true
		}
	}

	if !updated {
		return &rfpb.UpdateAtimeResponse{}, nil
	}

	buf, err = proto.Marshal(fileMetadata)
	if err != nil {
		return nil, err
	}
	if err := sm.rangeCheckedSet(wb, req.GetKey(), buf); err != nil {
		return nil, err
	}
	// Move the index entry, unless only the custom time changed.
	if newAtimeUsec := fileMetadata.GetLastAccessUsec(); newAtimeUsec != prevAtimeUsec {
		partID := keys.PartitionIDFromRangeStart(req.GetKey())
		storageKey := sm.replicaDataKey(req.GetKey())
		if err := deleteAtimeIndex(wb, partID, storageKey, prevAtimeUsec); err != nil {
			return nil, err
		}
		if err := addAtimeIndex(wb, partID, storageKey, newAtimeUsec); err != nil {
			return nil, err
		}
	}
	return &rfpb.UpdateAtimeResponse{}, nil
}

func (sm *Replica) deleteSessions(wb pebble.Batch, req *rfpb.DeleteSessionsRequest) (*rfpb.DeleteSessionsResponse, error) {
	start, end := keys.Range(sm.replicaLocalKey(constants.SessionPrefix))
	iterOpts := &pebble.IterOptions{
		UpperBound: end,
	}
	iter, err := wb.NewIter(iterOpts)
	if err != nil {
		return nil, fatal(err)
	}
	defer iter.Close()

	t := iter.SeekGE(start)
	for ; t; t = iter.Next() {
		session := &rfpb.Session{}
		if err := proto.Unmarshal(iter.Value(), session); err != nil {
			sm.log.Errorf("deleteSessions unable to parse value of key(%q): %s", string(iter.Key()), err)
			continue
		}
		if session.GetCreatedAtUsec() <= req.GetCreatedAtUsec() {
			if err := wb.Delete(iter.Key(), nil /* ignore write options */); err != nil {
				return nil, fatal(err)
			}
		}
	}
	return &rfpb.DeleteSessionsResponse{}, nil
}

func statusProto(err error) *statuspb.Status {
	s, _ := gstatus.FromError(err)
	return s.Proto()
}

func recordSplitCopyError(err error) {
	metrics.RaftSplitCopyErrors.With(prometheus.Labels{
		metrics.StatusHumanReadableLabel: status.MetricsLabel(err),
	}).Inc()
}

// buildSplitData scans this replica's [copyStart, copyEnd) data from snap,
// writes a re-prefixed data SST file for (dstRangeID, dstReplicaID) into
// tmpDir, and returns the atime index keys to write in a normal batch (avoiding
// a memtable flush from ingesting an SST that overlaps the partition's atime
// index). Returns an empty path if the span is empty.
func (sm *Replica) buildSplitData(db pebble.IPebbleDB, snap *pebble.Snapshot, tmpDir string, dstRangeID, dstReplicaID uint64, copyStart, copyEnd []byte) (string, [][]byte, error) {
	srcLower, srcUpper := keys.ReplicaDataBounds(sm.rangeID, sm.replicaID, copyStart, copyEnd)
	iter, err := snap.NewIter(&pebble.IterOptions{
		LowerBound: srcLower,
		UpperBound: srcUpper,
	})
	if err != nil {
		return "", nil, err
	}
	defer iter.Close()

	seq := splitSSTSeq.Add(1)
	dataPath := filepath.Join(tmpDir, fmt.Sprintf("split-c%dn%d-to-c%dn%d-%d-data.sst", sm.rangeID, sm.replicaID, dstRangeID, dstReplicaID, seq))
	dataWriter, err := db.NewSSTWriter(dataPath)
	if err != nil {
		return "", nil, err
	}
	defer dataWriter.Close()

	var atimeKeys [][]byte
	for iter.First(); iter.Valid(); iter.Next() {
		logicalKey := bytes.TrimPrefix(iter.Key(), sm.dataPrefix)
		dstKey := keys.ReplicaDataKey(dstRangeID, dstReplicaID, logicalKey)
		if err := dataWriter.Set(dstKey, iter.Value()); err != nil {
			return "", nil, err
		}
		if partID := keys.PartitionIDFromRangeStart(logicalKey); partID != "" {
			atimeUsec, err := recordAtimeUsec(iter.Value())
			if err != nil {
				sm.log.Warningf("split copy KV %q is not a FileMetadata, skipping its atime index entry: %s", logicalKey, err)
			} else {
				atimeKeys = append(atimeKeys, keys.AtimeIndexKey(partID, atimeUsec, dstKey))
			}
		}
	}
	if err := iter.Error(); err != nil {
		return "", nil, err
	}
	if dataWriter.Count() == 0 {
		// Nothing to ingest; defer dataWriter.Close() removes the empty file.
		return "", nil, nil
	}
	if err := dataWriter.Commit(); err != nil {
		return "", nil, err
	}
	return dataPath, atimeKeys, nil
}

func (sm *Replica) handlePostCommit(hook *rfpb.PostCommitHook) {
	if snap := hook.GetSnapshotCluster(); snap != nil {
		go func() {
			if err := sm.store.SnapshotCluster(sm.bgCtx, sm.rangeID); err != nil {
				sm.log.Errorf("Error processing snapshotCluster post-commit hook: %s", err)
			}
		}()
		return
	}
	if startShard := hook.GetStartShard(); startShard != nil {
		sm.handleStartShardHook(startShard)
	}
}

func (sm *Replica) handleStartShardHook(startShard *rfpb.StartShardHook) {
	localNHID := sm.store.NHID()
	targetReplicaID := uint64(0)
	initialMember := startShard.GetInitialMember()
	for replicaID, nhid := range initialMember {
		if nhid == localNHID {
			targetReplicaID = replicaID
		}
	}
	if targetReplicaID == 0 {
		sm.log.Infof("Skipping start shard post-commit hook for range %d: local nhid %q not in initial members %v", startShard.GetRangeId(), localNHID, initialMember)
		return
	}

	req := &rfpb.StartShardRequest{
		RangeId:       startShard.GetRangeId(),
		ReplicaId:     targetReplicaID,
		InitialMember: initialMember,
	}
	copyStart, copyEnd := startShard.GetCopyStart(), startShard.GetCopyEnd()
	needsCopy := len(copyStart) > 0 || len(copyEnd) > 0

	var hookDB pebble.IPebbleDB
	var copySnap *pebble.Snapshot
	if needsCopy {
		// Take the snapshot synchronously before any subsequent entry in this
		// Update batch can commit the split and delete [copyStart, copyEnd).
		// Hold a DB lease so Shutdown waits for the snapshot.
		var err error
		hookDB, err = sm.leaser.DB()
		if err != nil {
			recordSplitCopyError(err)
			sm.log.Errorf("Failed to lease DB for split copy snapshot: %s", err)
			return
		}
		copySnap = hookDB.NewSnapshot()
	}

	go sm.runStartShardHook(req, copyStart, copyEnd, hookDB, copySnap)
}

func (sm *Replica) runStartShardHook(req *rfpb.StartShardRequest, copyStart, copyEnd []byte, hookDB pebble.IPebbleDB, copySnap *pebble.Snapshot) {
	released := false
	releaseCopy := func() {
		if released {
			return
		}
		released = true
		if copySnap != nil {
			copySnap.Close()
		}
		if hookDB != nil {
			hookDB.Close()
		}
	}
	defer releaseCopy()

	if sm.bgCtx.Err() != nil {
		return
	}

	var sstPaths []string
	var atimeKeys [][]byte
	if len(copyStart) > 0 || len(copyEnd) > 0 {
		tmpDir := sm.store.SSTTempDir()
		if tmpDir == "" {
			err := status.InternalError("SST temp dir is not configured")
			recordSplitCopyError(err)
			sm.log.Errorf("Error copying split data for c%dn%d: %s", req.GetRangeId(), req.GetReplicaId(), err)
			return
		}
		dataPath, keys, err := sm.buildSplitData(hookDB, copySnap, tmpDir, req.GetRangeId(), req.GetReplicaId(), copyStart, copyEnd)
		releaseCopy()
		if err != nil {
			recordSplitCopyError(err)
			sm.log.Errorf("Error building split SST for c%dn%d: %s", req.GetRangeId(), req.GetReplicaId(), err)
			return
		}
		if dataPath != "" {
			sstPaths = []string{dataPath}
			atimeKeys = keys
		}
	}

	if _, err := sm.store.StartShardWithIngest(sm.bgCtx, req, sstPaths, atimeKeys); err != nil {
		if status.IsAlreadyExistsError(err) || sm.bgCtx.Err() != nil {
			return
		}
		if errors.Is(err, dragonboat.ErrReplicaRemoved) {
			sm.log.Infof("Skipping start shard post-commit hook for c%dn%d: replica was already removed", req.GetRangeId(), req.GetReplicaId())
			return
		}
		if len(sstPaths) > 0 && !errors.Is(err, context.Canceled) {
			recordSplitCopyError(err)
		}
		sm.log.Errorf("Error processing start shard post-commit hook: %s", err)
	}
}

// handlePropose returns request errors in the response. It returns any other
// error so the caller can stop applying the entry.
func (sm *Replica) handlePropose(wb pebble.Batch, req *rfpb.RequestUnion) (*rfpb.ResponseUnion, error) {
	rsp := &rfpb.ResponseUnion{}

	var err error
	switch value := req.Value.(type) {
	case *rfpb.RequestUnion_DirectWrite:
		r, e := sm.directWrite(wb, value.DirectWrite)
		rsp.Value = &rfpb.ResponseUnion_DirectWrite{
			DirectWrite: r,
		}
		err = e
	case *rfpb.RequestUnion_DirectDelete:
		r, e := sm.directDelete(wb, value.DirectDelete)
		rsp.Value = &rfpb.ResponseUnion_DirectDelete{
			DirectDelete: r,
		}
		err = e
	case *rfpb.RequestUnion_Increment:
		r, e := sm.increment(wb, value.Increment)
		rsp.Value = &rfpb.ResponseUnion_Increment{
			Increment: r,
		}
		err = e
	case *rfpb.RequestUnion_Cas:
		r, e := sm.cas(wb, value.Cas)
		rsp.Value = &rfpb.ResponseUnion_Cas{
			Cas: r,
		}
		err = e
	case *rfpb.RequestUnion_Set:
		r, e := sm.set(wb, value.Set)
		rsp.Value = &rfpb.ResponseUnion_Set{
			Set: r,
		}
		err = e
	case *rfpb.RequestUnion_Delete:
		r, e := sm.delete(wb, value.Delete)
		rsp.Value = &rfpb.ResponseUnion_Delete{
			Delete: r,
		}
		err = e
	case *rfpb.RequestUnion_UpdateAtime:
		r, e := sm.updateAtime(wb, value.UpdateAtime)
		rsp.Value = &rfpb.ResponseUnion_UpdateAtime{
			UpdateAtime: r,
		}
		err = e
	case *rfpb.RequestUnion_DeleteSessions:
		r, e := sm.deleteSessions(wb, value.DeleteSessions)
		rsp.Value = &rfpb.ResponseUnion_DeleteSessions{
			DeleteSessions: r,
		}
		err = e
	case *rfpb.RequestUnion_DeleteTxnRollbackMarkersBefore:
		r, e := sm.deleteTxnRollbackMarkersBefore(wb, value.DeleteTxnRollbackMarkersBefore)
		rsp.Value = &rfpb.ResponseUnion_DeleteTxnRollbackMarkersBefore{
			DeleteTxnRollbackMarkersBefore: r,
		}
		err = e
	default:
		err = status.UnimplementedErrorf("SyncPropose handling for %+v not implemented.", req)
	}
	if isFatal(err) {
		return nil, err
	}
	rsp.Status = statusProto(err)

	if req.GetCas() == nil && rsp.GetStatus().GetCode() != 0 {
		// Log Update() errors (except Compare-And-Set) errors.
		sm.log.Errorf("error processing update %+v: %s", req, rsp.GetStatus())
	}

	return rsp, nil
}

func (sm *Replica) handleRead(db ReplicaReader, req *rfpb.RequestUnion) *rfpb.ResponseUnion {
	sm.readQPS.Inc()
	// readCount is swapped by setRange on the Update goroutine; load it
	// lock-free here on the concurrent Lookup goroutine.
	if c := sm.readCount.Load(); c != nil { // nil until the first setRange.
		(*c).Inc()
	}
	rsp := &rfpb.ResponseUnion{}

	switch value := req.Value.(type) {
	case *rfpb.RequestUnion_DirectRead:
		r, err := sm.directRead(db, value.DirectRead)
		rsp.Value = &rfpb.ResponseUnion_DirectRead{
			DirectRead: r,
		}
		rsp.Status = statusProto(err)
	case *rfpb.RequestUnion_Scan:
		r, err := sm.scan(db, value.Scan)
		rsp.Value = &rfpb.ResponseUnion_Scan{
			Scan: r,
		}
		rsp.Status = statusProto(err)
	case *rfpb.RequestUnion_Get:
		r, err := sm.get(db, value.Get)
		rsp.Value = &rfpb.ResponseUnion_Get{
			Get: r,
		}
		rsp.Status = statusProto(err)
	case *rfpb.RequestUnion_Find:
		r, err := sm.find(db, value.Find)
		rsp.Value = &rfpb.ResponseUnion_Find{
			Find: r,
		}
		rsp.Status = statusProto(err)
	case *rfpb.RequestUnion_FindSplitPoint:
		r, err := sm.findSplitPoint()
		rsp.Value = &rfpb.ResponseUnion_FindSplitPoint{
			FindSplitPoint: r,
		}
		rsp.Status = statusProto(err)
	case *rfpb.RequestUnion_FetchRanges:
		r, err := sm.fetchRanges(db, value.FetchRanges)
		rsp.Value = &rfpb.ResponseUnion_FetchRanges{
			FetchRanges: r,
		}
		rsp.Status = statusProto(err)
	default:
		rsp.Status = statusProto(status.UnimplementedErrorf("Read handling for %+v not implemented.", req))
	}
	return rsp
}

func lookupFileMetadata(iter pebble.Iterator, fileMetadataKey []byte) (*sgpb.FileMetadata, error) {
	fileMetadata := &sgpb.FileMetadata{}
	if err := pebble.LookupProto(iter, fileMetadataKey, fileMetadata); err != nil {
		return nil, err
	}
	return fileMetadata, nil
}

func validateHeaderAgainstRange(rd *rfpb.RangeDescriptor, header *rfpb.Header) error {
	if rd == nil {
		return status.FailedPreconditionError("range descriptor is not set")
	}
	if rd.GetGeneration() != header.GetGeneration() {
		return status.OutOfRangeErrorf("%s: range_id %d generation: %d on replica requested: %d", constants.RangeNotCurrentMsg, rd.GetRangeId(), rd.GetGeneration(), header.GetGeneration())
	}
	return nil
}

func (sm *Replica) updateInMemoryState(wb pebble.Batch) error {
	// Update the local in-memory range descriptor iff this batch modified
	// it.
	if buf, ok := sm.batchContainsKey(wb, constants.LocalRangeKey); ok {
		if err := sm.setRange(buf); err != nil {
			return status.InternalErrorf("[%s] failed to set range descriptor: %w", sm.replicaName, err)
		}
	}
	// Update the rangelease iff this batch sets it.
	if buf, ok := sm.batchContainsKey(wb, constants.LocalRangeLeaseKey); ok {
		if err := sm.setRangeLease(buf); err != nil {
			return status.InternalErrorf("[%s] failed to set range lease: %w", sm.replicaName, err)
		}
	}
	return nil
}

// fatalError marks an error that may be local to this replica, such as a
// storage failure. Update returns it so Dragonboat stops. Any other apply
// error is deterministic and is recorded in the entry result.
type fatalError struct {
	err error
}

func (e *fatalError) Error() string {
	return e.err.Error()
}

func (e *fatalError) Unwrap() error {
	return e.err
}

func fatal(err error) error {
	if err == nil {
		return nil
	}
	return &fatalError{err: err}
}

func isFatal(err error) bool {
	var fe *fatalError
	return errors.As(err, &fe)
}

func errorEntry(err error) dbsm.Result {
	status := statusProto(err)
	rspBuf, _ := proto.Marshal(status)
	return dbsm.Result{
		Value: constants.EntryErrorValue,
		Data:  rspBuf,
	}
}

// sessionPebbleKey returns the pebble key for a session's dedup record.
// When the session has range ID set, the key namespaces the record by
// session ID and range ID. During a split a retry can land on the right
// range with range ID still set to the left range — that's fine, since
// the dedup record for the session ID under the left range ID is a
// different record than the right range's own entries under the right
// range ID, so no collision. When unset, the key stays
// `session-<session ID>`, matching pre-upgrade entries.
func sessionPebbleKey(s *rfpb.Session) []byte {
	if s.GetRangeId() == 0 {
		return keys.MakeKey(constants.SessionPrefix, s.GetId())
	}
	return keys.MakeKey(constants.SessionPrefix, s.GetId(),
		[]byte("/"+strconv.Itoa(int(s.GetRangeId()))))
}

func (sm *Replica) getLastRespFromSession(db ReplicaReader, reqSession *rfpb.Session) ([]byte, error) {
	if reqSession == nil {
		return nil, nil
	}
	sessionKey := sessionPebbleKey(reqSession)
	buf, err := sm.lookup(db, sessionKey)
	if err != nil {
		if status.IsNotFoundError(err) {
			// This is a new request
			return nil, nil
		}
		return nil, fatal(err)
	}
	storedSession := &rfpb.Session{}
	if err := proto.Unmarshal(buf, storedSession); err != nil {
		return nil, status.InternalErrorf("[%s] failed to decode stored session (id=%q): %w", sm.replicaName, reqSession.GetId(), err)
	}
	if storedSession.GetIndex() == reqSession.GetIndex() {
		return storedSession.GetRspData(), nil
	}
	if storedSession.GetIndex() > reqSession.GetIndex() {
		return nil, status.FailedPreconditionErrorf("%s getLastRespFromSession session (id=%q) index mismatch: storedSession (Index=%d, EntryIndex=%d) and reqSession(Index=%d, EntryIndex=%d) and last applied index=%d", sm.replicaName, storedSession.GetId(), storedSession.GetIndex(), storedSession.GetEntryIndex(), reqSession.GetIndex(), reqSession.GetEntryIndex(), sm.lastAppliedIndex)
	}
	// This is a new request.
	return nil, nil
}

func getEntryResult(cmd []byte, rspBuf []byte) dbsm.Result {
	return dbsm.Result{
		Value: uint64(len(cmd)),
		Data:  rspBuf,
	}
}

type shrunkSpan struct {
	lower []byte
	upper []byte
}

// stageShrunkRangeDataDelete checks whether wb shrinks this replica's range
// descriptor (which happens on split commit, when the left range narrows its
// End to the split key).
//
// If so, it stages O(1) wb.DeleteRange tombstones for the dropped span(s) so
// data deletion commits atomically with LocalRangeKey and LastAppliedIndexKey.
// Deleting the corresponding atime index entries requires reading each record's
// LastAccessUsec from its value, which wb.DeleteRange hides as soon as wb
// commits. To avoid scanning the range on the apply thread, we lease a separate
// DB handle (so shutdown waits for the snapshot) and take a Pebble snapshot
// before commit. The caller owns the returned (cleanupDB, snap): if wb.Commit
// succeeds, it hands them to deleteAtimeIndexEntriesFromSnapshot; otherwise it
// must close snap then cleanupDB.
//
// If leasing the DB fails, or the async cleanup goroutine errors, is cancelled
// on Close, or is interrupted by a crash, data deletion is unaffected because
// wb.DeleteRange already committed atomically. Any leftover atime index entries
// point to deleted records under this replica's prefix (never touching the
// right range's prefix), so usagetracker's eviction scan sees no backing record
// and deletes them via deleteOrphanEntry.
func (sm *Replica) stageShrunkRangeDataDelete(wb pebble.Batch) ([]shrunkSpan, pebble.IPebbleDB, *pebble.Snapshot, error) {
	buf, ok := sm.batchContainsKey(wb, constants.LocalRangeKey)
	if !ok {
		return nil, nil, nil, nil
	}
	newRD := &rfpb.RangeDescriptor{}
	if err := proto.Unmarshal(buf, newRD); err != nil {
		return nil, nil, nil, status.InternalErrorf("[%s] failed to unmarshal new range descriptor: %w", sm.replicaName, err)
	}
	sm.rangeMu.RLock()
	oldRD := sm.rangeDescriptor
	sm.rangeMu.RUnlock()
	if oldRD == nil || oldRD.GetStart() == nil || oldRD.GetEnd() == nil || newRD.GetStart() == nil || newRD.GetEnd() == nil {
		return nil, nil, nil, nil
	}
	var spans []shrunkSpan
	if bytes.Compare(newRD.GetEnd(), oldRD.GetEnd()) < 0 {
		lower, upper := keys.ReplicaDataBounds(sm.rangeID, sm.replicaID, newRD.GetEnd(), oldRD.GetEnd())
		spans = append(spans, shrunkSpan{lower: lower, upper: upper})
	}
	if bytes.Compare(newRD.GetStart(), oldRD.GetStart()) > 0 {
		lower, upper := keys.ReplicaDataBounds(sm.rangeID, sm.replicaID, oldRD.GetStart(), newRD.GetStart())
		spans = append(spans, shrunkSpan{lower: lower, upper: upper})
	}
	if len(spans) == 0 {
		return nil, nil, nil, nil
	}

	var cleanupDB pebble.IPebbleDB
	var snap *pebble.Snapshot
	if leasedDB, err := sm.leaser.DB(); err != nil {
		// Data deletion still proceeds atomically via wb.DeleteRange; any
		// leftover atime index entries have no record and are cleaned up by
		// usagetracker's deleteOrphanEntry.
		sm.log.Warningf("[%s] failed to lease DB for async shrunk-range atime cleanup: %s", sm.replicaName, err)
	} else {
		cleanupDB = leasedDB
		snap = cleanupDB.NewSnapshot()
	}
	for _, sp := range spans {
		if err := wb.DeleteRange(sp.lower, sp.upper, nil /*ignored write options*/); err != nil {
			if snap != nil {
				snap.Close()
			}
			if cleanupDB != nil {
				cleanupDB.Close()
			}
			return nil, nil, nil, status.InternalErrorf("[%s] failed to stage delete for shrunk span: %w", sm.replicaName, err)
		}
	}
	return spans, cleanupDB, snap, nil
}

// deleteAtimeIndexEntriesFromSnapshot deletes atime index entries for records
// in spans captured by snap before wb.DeleteRange committed. Because those
// data keys are already deleted atomically with the shrunk range descriptor,
// any entries skipped on shutdown or error have no backing record and will be
// removed by usagetracker.deleteOrphanEntry.
func (sm *Replica) deleteAtimeIndexEntriesFromSnapshot(db pebble.IPebbleDB, snap *pebble.Snapshot, spans []shrunkSpan) {
	defer db.Close()
	defer snap.Close()

	wb := db.NewBatch()
	defer wb.Close()

	flush := func() error {
		if wb.Empty() {
			return nil
		}
		if err := wb.Commit(pebble.NoSync); err != nil {
			return err
		}
		wb.Reset()
		return nil
	}

	for _, sp := range spans {
		iter, err := snap.NewIter(&pebble.IterOptions{LowerBound: sp.lower, UpperBound: sp.upper})
		if err != nil {
			sm.log.Warningf("[%s] failed to open iterator for async shrunk-range atime cleanup: %s", sm.replicaName, err)
			return
		}
		for iter.First(); iter.Valid(); iter.Next() {
			if sm.bgCtx.Err() != nil {
				iter.Close()
				return
			}
			if err := stageAtimeIndexDeleteForRecord(wb, iter.Key(), iter.Value()); err != nil {
				iter.Close()
				sm.log.Warningf("[%s] failed to stage atime index delete during shrunk-range cleanup: %s", sm.replicaName, err)
				return
			}
			if wb.Len() >= atimeIndexCleanupCommitSizeBytes {
				if err := flush(); err != nil {
					iter.Close()
					sm.log.Warningf("[%s] failed to commit atime index deletes during shrunk-range cleanup: %s", sm.replicaName, err)
					return
				}
			}
		}
		iterErr := iter.Error()
		iter.Close()
		if iterErr != nil {
			sm.log.Warningf("[%s] iterator error during async shrunk-range atime cleanup: %s", sm.replicaName, iterErr)
			return
		}
	}
	if err := flush(); err != nil {
		sm.log.Warningf("[%s] failed to commit final atime index deletes during shrunk-range cleanup: %s", sm.replicaName, err)
	}
}

func (sm *Replica) commitIndexBatch(db pebble.IPebbleDB, wb pebble.Batch, entryIndex uint64) error {
	// Stage O(1) data deletion for any span dropped by a range shrink (e.g.
	// split commit) in wb so it commits atomically with LocalRangeKey and
	// LastAppliedIndexKey. Atime index cleanup runs asynchronously after commit
	// to keep the Raft apply path O(1).
	shrunkSpans, cleanupDB, cleanupSnap, err := sm.stageShrunkRangeDataDelete(wb)
	if err != nil {
		return err
	}
	cleanupStarted := false
	defer func() {
		if !cleanupStarted {
			if cleanupSnap != nil {
				cleanupSnap.Close()
			}
			if cleanupDB != nil {
				cleanupDB.Close()
			}
		}
	}()

	appliedIndex := uint64ToBytes(entryIndex)
	if err := wb.Set(sm.replicaLocalKey(constants.LastAppliedIndexKey), appliedIndex, nil); err != nil {
		return status.InternalErrorf("[%s] failed to set last applied index: %w", sm.replicaName, err)
	}
	if len(shrunkSpans) > 0 {
		sm.shrinkMu.Lock()
		defer sm.shrinkMu.Unlock()
	}
	if err := wb.Commit(pebble.NoSync); err != nil {
		return status.InternalErrorf("[%s] failed to commit batch: %w", sm.replicaName, err)
	}
	if cleanupSnap != nil && cleanupDB != nil && len(shrunkSpans) > 0 {
		cleanupStarted = true
		go sm.deleteAtimeIndexEntriesFromSnapshot(cleanupDB, cleanupSnap, shrunkSpans)
	}
	// If the batch commit was successful, update the replica's in-
	// memory state.
	if err := sm.updateInMemoryState(wb); err != nil {
		return err
	}

	if sm.lastAppliedIndex >= entryIndex {
		sm.log.Errorf("[%s] lastAppliedIndex not moving forward: current %d, new: %d", sm.replicaName, sm.lastAppliedIndex, entryIndex)
	}
	sm.lastAppliedIndex = entryIndex
	return nil
}

func (sm *Replica) updateSession(wb pebble.Batch, reqSession *rfpb.Session, rspBuf []byte) error {
	reqSession.RspData = rspBuf
	sessionBuf, err := proto.Marshal(reqSession)
	if err != nil {
		return status.InternalErrorf("[%s] failed to marshal session: %w", sm.replicaName, err)
	}
	sessionKey := sessionPebbleKey(reqSession)
	if err := wb.Set(sm.replicaLocalKey(sessionKey), sessionBuf, nil); err != nil {
		return fatal(status.InternalErrorf("[%s] failed to set session: %w", sm.replicaName, err))
	}
	return nil
}

// rejectEntry commits only the index and returns rejectErr in the result.
// Dragonboat advances its applied index even for rejected entries.
func (sm *Replica) rejectEntry(db pebble.IPebbleDB, entry dbsm.Entry, rejectErr error) (dbsm.Entry, error) {
	wb := db.NewBatch()
	defer wb.Close()
	if err := sm.commitIndexBatch(db, wb, entry.Index); err != nil {
		return entry, err
	}
	entry.Result = errorEntry(rejectErr)
	return entry, nil
}

func (sm *Replica) singleUpdate(db pebble.IPebbleDB, entry dbsm.Entry) (dbsm.Entry, error) {
	// Deterministic errors are recorded in the entry result, and the entry is
	// applied. Errors that may be local to this replica, such as storage
	// failures, are returned so Dragonboat stops instead of letting replicas
	// diverge.
	batchReq := &rfpb.BatchCmdRequest{}
	if err := proto.Unmarshal(entry.Cmd, batchReq); err != nil {
		err = status.InternalErrorf("[%s] failed to unmarshal entry.Cmd: %w", sm.replicaName, err)
		return sm.rejectEntry(db, entry, err)
	}

	// All of the data in a BatchCmdRequest is handled in a single pebble
	// write batch. That means that if any part of a batch update fails,
	// none of the batch will be applied.
	wb := db.NewIndexedBatch()
	defer wb.Close()

	reqSession := batchReq.GetSession()
	if reqSession != nil {
		reqSession.EntryIndex = proto.Uint64(entry.Index)
	}
	lastRspData, err := sm.getLastRespFromSession(db, reqSession)
	if isFatal(err) {
		return entry, err
	}
	if err != nil {
		return sm.rejectEntry(db, entry, err)
	}
	// We have executed this command in the past, return the stored response and
	// skip execution.
	if lastRspData != nil {
		entry.Result = getEntryResult(entry.Cmd, lastRspData)
		if err := sm.commitIndexBatch(db, wb, entry.Index); err != nil {
			return entry, err
		}
		return entry, nil
	}

	sm.rangeMu.RLock()
	rd := sm.rangeDescriptor
	sm.rangeMu.RUnlock()

	// Increment QPS counters.
	if c := sm.proposeCount.Load(); c != nil { // nil until the first setRange.
		(*c).Inc()
	}
	sm.raftProposeQPS.Inc()

	batchRsp := &rfpb.BatchCmdResponse{}
	if header := batchReq.GetHeader(); header != nil {
		if err := validateHeaderAgainstRange(rd, header); err != nil {
			return sm.rejectEntry(db, entry, err)
		}
	}
	var preparedTxn pebble.Batch
	defer func() {
		if preparedTxn != nil {
			preparedTxn.Close()
		}
	}()
	txid := batchReq.GetTransactionId()
	if len(txid) > 0 {
		// Check that request is not malformed.
		if len(batchReq.GetUnion()) > 0 && batchReq.GetFinalizeOperation() != rfpb.FinalizeOperation_UNKNOWN_OPERATION {
			err := status.InvalidArgumentError("Batch must be empty when finalizing transaction")
			return sm.rejectEntry(db, entry, err)
		}

		switch batchReq.GetFinalizeOperation() {
		case rfpb.FinalizeOperation_COMMIT:
			var err error
			batchRsp, err = sm.commitTransaction(wb, txid)
			if err != nil {
				return entry, err
			}
		case rfpb.FinalizeOperation_ROLLBACK:
			if err := sm.rollbackTransaction(wb, txid, batchReq.GetTxnFinalizedAtUsec()); err != nil {
				return entry, err
			}
		default:
			var err error
			preparedTxn, batchRsp, err = sm.prepareTransaction(wb, txid, batchReq)
			if err != nil {
				return entry, err
			}
		}
	} else {
		for _, union := range batchReq.GetUnion() {
			rsp, err := sm.handlePropose(wb, union)
			if err != nil {
				return entry, err
			}
			batchRsp.Union = append(batchRsp.Union, rsp)
		}
		if err := sm.checkLocks(wb, nil); err != nil {
			batchRsp.Status = statusProto(err)
			wb.Reset() // don't commit if conflict.
		}
	}

	rspBuf, err := proto.Marshal(batchRsp)
	if err != nil {
		err = status.InternalErrorf("[%s] failed to marshal batchRsp: %w", sm.replicaName, err)
		return sm.rejectEntry(db, entry, err)
	}
	entry.Result = getEntryResult(entry.Cmd, rspBuf)
	if reqSession != nil {
		if err := sm.updateSession(wb, reqSession, rspBuf); isFatal(err) {
			return entry, err
		} else if err != nil {
			return sm.rejectEntry(db, entry, err)
		}
	}

	if err := sm.commitIndexBatch(db, wb, entry.Index); err != nil {
		return entry, err
	}
	if len(txid) > 0 && batchRsp.GetStatus().GetCode() == 0 {
		switch batchReq.GetFinalizeOperation() {
		case rfpb.FinalizeOperation_COMMIT, rfpb.FinalizeOperation_ROLLBACK:
			sm.finalizeTransaction(txid)
		default:
			sm.installPreparedTransaction(txid, preparedTxn, batchReq.GetLockMappedRange())
			preparedTxn = nil // Ownership transferred to sm.prepared.
		}
	}
	// Run post commit hooks only if the batch succeeded, so a rejected split
	// prepare doesn't start the new shard.
	if batchRsp.GetStatus().GetCode() == 0 {
		for _, hook := range batchReq.GetPostCommitHooks() {
			if allow := postCommitHookAllow.Load(); allow != nil && !(*allow)(sm.NHID, sm.rangeID, hook) {
				sm.log.Infof("Skipping post-commit hook %+v for test", hook)
				continue
			}
			sm.handlePostCommit(hook)
		}
	}

	return entry, nil
}

// Update updates the IOnDiskStateMachine instance. The input Entry slice
// is a list of continuous proposed and committed commands from clients, they
// are provided together as a batch so the IOnDiskStateMachine implementation
// can choose to batch them and apply together to hide latency. Update returns
// the input entry slice with the Result field of all its members set.
//
// The read only Index field of each input Entry instance is the Raft log
// index of each entry, it is IOnDiskStateMachine's responsibility to
// atomically persist the Index value together with the corresponding state
// update.
//
// The Update method can choose to synchronize all of its in-core state with
// that on disk. This can minimize the number of committed Raft entries that
// need to be re-applied after reboot. Update can also choose to postpone such
// synchronization until the Sync method is invoked, this approach produces
// higher throughput during fault free running at the cost that some of the
// most recent Raft entries not synchronized onto disks will have to be
// re-applied after reboot.
//
// When the Update method does not synchronize its in-core state with that on
// disk, the implementation must ensure that after a reboot there is no
// applied entry in the State Machine more recent than any entry that was
// lost during reboot. For example, consider a state machine with 3 applied
// entries, let's assume their index values to be 1, 2 and 3. Once they have
// been applied into the state machine without synchronizing the in-core state
// with that on disk, it is okay to lose the data associated with the applied
// entry 3, but it is strictly forbidden to have the data associated with the
// applied entry 3 available in the state machine while the one with index
// value 2 got lost during reboot.
//
// The Update method must be deterministic, meaning given the same initial
// state of IOnDiskStateMachine and the same input sequence, it should reach
// to the same updated state and outputs the same results. The input entry
// slice should be the only input to this method. Reading from the system
// clock, random number generator or other similar external data sources will
// likely violate the deterministic requirement of the Update method.
//
// Concurrent calls to the Lookup method and the SaveSnapshot method are not
// blocked when the state machine is being updated by the Update method.
//
// The IOnDiskStateMachine implementation should not keep a reference to the
// input entry slice after return.
//
// Update returns an error when there is unrecoverable error when updating the
// on disk state machine.
func (sm *Replica) Update(entries []dbsm.Entry) ([]dbsm.Entry, error) {
	startTime := time.Now()
	db, err := sm.leaser.DB()
	if err != nil {
		return nil, status.InternalErrorf("[%s] failed to get pebble DB from the leaser: %w", sm.replicaName, err)
	}
	defer db.Close()

	for i, entry := range entries {
		e, err := sm.singleUpdate(db, entry)
		if err != nil {
			return nil, status.InternalErrorf("[%s] failed to singleUpdate entry (index=%d): %w", sm.replicaName, entry.Index, err)
		}
		entries[i] = e
	}

	if sm.lastAppliedIndex-sm.lastUsageCheckIndex > sm.entriesBetweenUsageChecks {
		usage, err := sm.Usage()
		if err != nil {
			sm.log.Warningf("Error computing usage: %s", err)
		} else {
			sm.rangeMu.RLock()
			rd := sm.rangeDescriptor
			sm.rangeMu.RUnlock()
			sm.notifyListenersOfUsage(rd, usage)
		}
		sm.lastUsageCheckIndex = sm.lastAppliedIndex
	}
	metrics.RaftReplicaUpdateDurationUs.With(prometheus.Labels{
		metrics.RaftRangeIDLabel: strconv.Itoa(int(sm.rangeID)),
	}).Observe(float64(time.Since(startTime).Microseconds()))
	return entries, nil
}

// Lookup queries the state of the IOnDiskStateMachine instance and returns
// the query result as an interface{}. The input interface{} specifies what to
// query, it is up to the IOnDiskStateMachine implementation to interpret such
// input. The returned interface{} contains the query result.
//
// When an error is returned by the Lookup method, the error will be passed
// to the caller to be handled. A typical scenario for returning an error is
// that the state machine has already been closed or aborted from a
// RecoverFromSnapshot procedure before Lookup is called.
//
// Concurrent calls to the Update and RecoverFromSnapshot method are not
// blocked when calls to the Lookup method are being processed.
//
// The IOnDiskStateMachine implementation should not keep any reference of
// the input interface{} after return.
//
// The Lookup method is a read only method, it should never change the state
// of IOnDiskStateMachine.
func (sm *Replica) Lookup(key any) (any, error) {
	reqBuf, ok := key.([]byte)
	if !ok {
		return nil, status.FailedPreconditionError("Cannot convert key to []byte")
	}

	batchReq := &rfpb.BatchCmdRequest{}
	if err := proto.Unmarshal(reqBuf, batchReq); err != nil {
		return nil, err
	}

	batchRsp, err := sm.BatchLookup(batchReq)
	if err != nil {
		return nil, err
	}

	rspBuf, err := proto.Marshal(batchRsp)
	if err != nil {
		return nil, err
	}
	return rspBuf, nil
}

func (sm *Replica) BatchLookup(batchReq *rfpb.BatchCmdRequest) (*rfpb.BatchCmdResponse, error) {
	db, err := sm.leaser.DB()
	if err != nil {
		return nil, err
	}
	defer db.Close()

	sm.shrinkMu.RLock()
	defer sm.shrinkMu.RUnlock()

	batchRsp := &rfpb.BatchCmdResponse{}

	if header := batchReq.GetHeader(); header != nil {
		sm.rangeMu.RLock()
		rd := sm.rangeDescriptor
		sm.rangeMu.RUnlock()

		if err := validateHeaderAgainstRange(rd, header); err != nil {
			return nil, err
		}
	}

	for _, req := range batchReq.GetUnion() {
		//sm.log.Debugf("Lookup: request union: %+v", req)
		rsp := sm.handleRead(db, req)
		// sm.log.Debugf("Lookup: response union: %+v", rsp)
		batchRsp.Union = append(batchRsp.Union, rsp)
	}

	return batchRsp, nil
}

// Sync synchronizes all in-core state of the state machine to persisted
// storage so the state machine can continue from its latest state after
// reboot.
//
// Sync is always invoked with mutual exclusion protection from the Update,
// PrepareSnapshot, RecoverFromSnapshot and Close methods.
//
// Sync returns an error when there is unrecoverable error for synchronizing
// the in-core state.
func (sm *Replica) Sync() error {
	db, err := sm.leaser.DB()
	if err != nil {
		return err
	}
	defer db.Close()
	return db.LogData(nil, pebble.Sync)
}

// PrepareSnapshot prepares the snapshot to be concurrently captured and
// streamed. PrepareSnapshot is invoked before SaveSnapshot is called and it
// is always invoked with mutual exclusion protection from the Update, Sync,
// RecoverFromSnapshot and Close methods.
//
// PrepareSnapshot in general saves a state identifier of the current state,
// such state identifier can be a version number, a sequence number, a change
// ID or some other small in memory data structure used for describing the
// point in time state of the state machine. The state identifier is returned
// as an interface{} before being passed to the SaveSnapshot() method.
//
// PrepareSnapshot returns an error when there is unrecoverable error for
// preparing the snapshot.
func (sm *Replica) PrepareSnapshot() (any, error) {
	db, err := sm.leaser.DB()
	if err != nil {
		return nil, err
	}
	defer db.Close()

	snap := db.NewSnapshot()
	return snap, nil
}

func encodeDataToWriter(w io.Writer, r io.Reader, msgLength int64) error {
	varintBuf := make([]byte, binary.MaxVarintLen64)
	varintSize := binary.PutVarint(varintBuf, msgLength)

	// Write a header-chunk to know how big the data coming is
	if _, err := w.Write(varintBuf[:varintSize]); err != nil {
		return err
	}
	if msgLength == 0 {
		return nil
	}

	n, err := io.Copy(w, r)
	if err != nil {
		return err
	}
	if int64(n) != msgLength {
		return status.FailedPreconditionError("wrote wrong number of bytes?")
	}
	return nil
}

func encodeKeyValue(w io.Writer, key, value []byte) error {
	kv := &rfpb.KV{
		Key:   key,
		Value: value,
	}
	protoBytes, err := proto.Marshal(kv)
	if err != nil {
		return err
	}
	protoLength := int64(len(protoBytes))
	return encodeDataToWriter(w, bytes.NewReader(protoBytes), protoLength)
}

func readDataFromReader(r *bufio.Reader) (io.Reader, int64, error) {
	count, err := binary.ReadVarint(r)
	if err != nil {
		return nil, 0, err
	}
	return io.LimitReader(r, count), count, nil
}

// rangeDescriptorFromSnapshot reads the range descriptor stored in snap. It
// returns nil if the descriptor is not set.
func (sm *Replica) rangeDescriptorFromSnapshot(snap *pebble.Snapshot) (*rfpb.RangeDescriptor, error) {
	buf, closer, err := snap.Get(sm.replicaLocalKey(constants.LocalRangeKey))
	if err == pebble.ErrNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	if len(buf) == 0 {
		return nil, nil
	}
	rd := &rfpb.RangeDescriptor{}
	if err := proto.Unmarshal(buf, rd); err != nil {
		return nil, status.InternalErrorf("[%s] failed to unmarshal range descriptor from snapshot: %s", sm.replicaName, err)
	}
	return rd, nil
}

// saveRangeData writes the data in the range descriptor stored in snap. It
// doesn't use the in-memory descriptor, which can change after snap is taken
// because SaveSnapshot runs concurrently with Update.
func (sm *Replica) saveRangeData(w io.Writer, snap *pebble.Snapshot) error {
	rd, err := sm.rangeDescriptorFromSnapshot(snap)
	if err != nil {
		return err
	}
	if rd == nil {
		sm.log.Warningf("No range descriptor set; not snapshotting range data")
		return nil
	}
	lower, upper := keys.ReplicaDataPrefixBounds(sm.rangeID, sm.replicaID)
	iter, err := snap.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.First(); iter.Valid(); iter.Next() {
		logicalKey := bytes.TrimPrefix(iter.Key(), sm.dataPrefix)
		if err := encodeKeyValue(w, logicalKey, iter.Value()); err != nil {
			return err
		}
	}
	return nil
}

func (sm *Replica) saveRangeLocalData(w io.Writer, snap *pebble.Snapshot) error {
	start, end := keys.Range(sm.localPrefix)
	iter, err := snap.NewIter(&pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	})
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.First(); iter.Valid(); iter.Next() {
		if !bytes.HasPrefix(iter.Key(), sm.localPrefix) {
			// Skip keys that are not ours.
			continue
		}
		// Trim the replica-specific suffix from keys that have it.
		// When this snapshot is loaded by another replica, it will
		// append its own replica suffix to local keys that need it.
		key := iter.Key()[len(sm.localPrefix):]
		if err := encodeKeyValue(w, key, iter.Value()); err != nil {
			return err
		}
	}
	return nil
}

func flushBatch(wb pebble.Batch) error {
	if wb.Empty() {
		return nil
	}
	if err := wb.Commit(pebble.Sync); err != nil {
		return err
	}
	wb.Reset()
	return nil
}

// applySnapshotFromReader restores a snapshot in bounded batches. It writes
// the applied index last so a crash triggers snapshot reapplication.
func (sm *Replica) applySnapshotFromReader(r io.Reader, db pebble.IPebbleDB, quit <-chan struct{}) error {
	wb := db.NewBatch()
	defer wb.Close()

	readBuf := bufio.NewReader(r)

	var lastAppliedIndexValue []byte
	inLocalRangeSection := true
	for {
		r, count, err := readDataFromReader(readBuf)
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
		protoBytes := make([]byte, count)
		n, err := io.ReadFull(r, protoBytes)
		if err != nil {
			return err
		}
		if int64(n) != count {
			return status.FailedPreconditionErrorf("[%s] Count %d != bytes read %d", sm.replicaName, count, n)
		}
		kv := &rfpb.KV{}
		if err := proto.Unmarshal(protoBytes, kv); err != nil {
			return err
		}
		if inLocalRangeSection {
			if isLocalKey(kv.Key) {
				// When we save the snapshot, we removed the replica local prefix.
				// Therefore, we can use the Equal directly here and also we need
				// add the replicaPrefix before we write it to the db.
				if bytes.Equal(kv.Key, constants.LocalRangeKey) {
					rangeDescriptor := &rfpb.RangeDescriptor{}
					if err := proto.Unmarshal(kv.Value, rangeDescriptor); err != nil {
						return err
					}
					if err := sm.clearRangeData(db); err != nil {
						return err
					}
					if err := sm.runRecoverSnapshotHook(RecoverSnapshotRangeDataCleared, quit); err != nil {
						return err
					}
				}
				if bytes.Equal(kv.Key, constants.LastAppliedIndexKey) {
					lastAppliedIndexValue = kv.Value
					continue
				}
				kv.Key = sm.replicaLocalKey(kv.Key)
			} else {
				inLocalRangeSection = false
			}
		} else {
			if isLocalKey(kv.Key) {
				return status.InvalidArgumentErrorf("failed to apply snapshot: the snapshot contains non-continuous local range section")
			}
		}
		if !inLocalRangeSection {
			logicalKey := kv.Key
			storageKey := sm.replicaDataKey(logicalKey)
			if err := wb.Set(storageKey, kv.Value, nil); err != nil {
				return err
			}
			// The atime index is not part of the snapshot, so create and write it.
			if partID := keys.PartitionIDFromRangeStart(logicalKey); partID != "" {
				atimeUsec, err := recordAtimeUsec(kv.Value)
				if err != nil {
					sm.log.Warningf("snapshot KV %q is not a FileMetadata, skipping its atime index entry: %s", logicalKey, err)
				} else if err := addAtimeIndex(wb, partID, storageKey, atimeUsec); err != nil {
					return err
				}
			}
		} else {
			if err := wb.Set(kv.Key, kv.Value, nil); err != nil {
				return err
			}
		}
		if wb.Len() > snapshotBatchSizeBytes {
			sm.log.Debugf("applySnapshotFromReader: flushed batch of size %s", units.BytesSize(float64(wb.Len())))
			if err = flushBatch(wb); err != nil {
				return err
			}
			if err := sm.runRecoverSnapshotHook(RecoverSnapshotBatchFlushed, quit); err != nil {
				return err
			}
		}
	}
	if len(lastAppliedIndexValue) > 0 {
		if err := wb.Set(sm.replicaLocalKey(constants.LastAppliedIndexKey), lastAppliedIndexValue, nil); err != nil {
			return err
		}
	} else {
		// Alert instead of returning an error, which makes dragonboat
		// panic.
		alert.UnexpectedEvent("raft-snapshot-missing-last-applied-index", "[%s] applied a snapshot with no last applied index", sm.replicaName)
	}
	sm.log.Debugf("applySnapshotFromReader: flushed batch of size %s", units.BytesSize(float64(wb.Len())))
	return flushBatch(wb)
}

// SaveSnapshot saves the point in time state of the IOnDiskStateMachine
// instance identified by the input state identifier, which is usually not
// the latest state of the IOnDiskStateMachine instance, to the provided
// io.Writer.
//
// It is application's responsibility to save the complete state to the
// provided io.Writer in a deterministic manner. That is for the same state
// machine state, when SaveSnapshot is invoked multiple times with the same
// input state identifier, the content written to the provided io.Writer
// should always be the same.
//
// When there is any connectivity error between the local node and the remote
// node, an ErrSnapshotStreaming will be returned by io.Writer's Write method.
// The SaveSnapshot method should return ErrSnapshotStreaming to abort its
// operation.
//
// It is SaveSnapshot's responsibility to free the resources owned by the
// input state identifier when it is done.
//
// The provided read-only chan struct{} is provided to notify the SaveSnapshot
// method that the associated Raft node is being closed so the
// IOnDiskStateMachine can choose to abort the SaveSnapshot procedure and
// return ErrSnapshotStopped immediately.
//
// SaveSnapshot is allowed to abort the snapshotting operation at any time by
// returning ErrSnapshotAborted.
//
// The SaveSnapshot method is allowed to be invoked when there is concurrent
// call to the Update method. SaveSnapshot is a read-only method, it should
// never change the state of the IOnDiskStateMachine.
//
// SaveSnapshot returns the encountered error when generating the snapshot.
// Other than the above mentioned ErrSnapshotStopped and ErrSnapshotAborted
// errors, the IOnDiskStateMachine implementation should only return a non-nil
// error when the system need to be immediately halted for critical errors,
// e.g. disk error preventing you from saving the snapshot.
//
// Note: we assume that local range will be saved before data in the [start, end).
func (sm *Replica) SaveSnapshot(preparedSnap any, w io.Writer, quit <-chan struct{}) error {
	snap, ok := preparedSnap.(*pebble.Snapshot)
	if !ok {
		return status.FailedPreconditionError("unable to coerce snapshot to *pebble.Snapshot")
	}
	defer snap.Close()

	if hook := saveSnapshotHook.Load(); hook != nil {
		(*hook)(sm.NHID, sm.rangeID, sm.replicaID, quit)
		// The hook can return because the node stopped while it blocked. Don't
		// send a snapshot then. Without a hook, SaveSnapshot ignores quit, as
		// before the hooks were added.
		if stopped(quit) {
			return dbsm.ErrSnapshotStopped
		}
	}

	tstart := time.Now()
	defer func() {
		sm.log.Infof("Took %s to save snapshot to writer", time.Since(tstart))
	}()

	if err := sm.saveRangeLocalData(w, snap); err != nil {
		return err
	}
	if err := sm.saveRangeData(w, snap); err != nil {
		return err
	}
	return nil
}

// RecoverFromSnapshot recovers the state of the IOnDiskStateMachine instance
// from a snapshot captured by the SaveSnapshot() method on a remote node. The
// saved snapshot is provided as an io.Reader backed by a file stored on disk.
//
// Dragonboat ensures that the Update, Sync, PrepareSnapshot, SaveSnapshot and
// Close methods will not be invoked when RecoverFromSnapshot() is in
// progress.
//
// The provided read-only chan struct{} is provided to notify the
// RecoverFromSnapshot method that the associated Raft node has been closed.
// On receiving such notification, RecoverFromSnapshot() can choose to
// abort recovering from the snapshot and return an ErrSnapshotStopped error
// immediately. Other than ErrSnapshotStopped, IOnDiskStateMachine should
// only return a non-nil error when the system need to be immediately halted
// for non-recoverable error.
//
// RecoverFromSnapshot is not required to synchronize its recovered in-core
// state with that on disk.
func (sm *Replica) RecoverFromSnapshot(r io.Reader, quit <-chan struct{}) error {
	sm.log.Debugf("RecoverFromSnapshot for %s", sm.replicaName)
	db, err := sm.leaser.DB()
	if err != nil {
		return err
	}

	if err := sm.clearReplica(db); err != nil {
		db.Close()
		return err
	}
	if err := sm.runRecoverSnapshotHook(RecoverSnapshotLocalDataCleared, quit); err != nil {
		db.Close()
		return err
	}
	err = sm.applySnapshotFromReader(r, db, quit)
	db.Close() // close the DB before handling errors or checking keys.
	if err != nil {
		return err
	}
	readDB, err := sm.leaser.DB()
	if err != nil {
		return err
	}
	defer readDB.Close()
	return sm.loadReplicaState(readDB)
}

func (sm *Replica) ReplicaID() uint64 {
	return sm.replicaID
}

func (sm *Replica) RangeID() uint64 {
	return sm.rangeID
}

func (sm *Replica) TestingDB() (pebble.IPebbleDB, error) {
	return sm.leaser.DB()
}

// TestingSetSnapshotBatchSizeBytes overrides the snapshot batch size.
func TestingSetSnapshotBatchSizeBytes(n int) int {
	prev := snapshotBatchSizeBytes
	snapshotBatchSizeBytes = n
	return prev
}

// stopped reports whether quit, the channel Dragonboat closes when the node
// stops, is closed.
func stopped(quit <-chan struct{}) bool {
	select {
	case <-quit:
		return true
	default:
		return false
	}
}

// SaveSnapshotHook is called by SaveSnapshot. quit is closed when the node
// stops.
type SaveSnapshotHook func(nhid string, rangeID, replicaID uint64, quit <-chan struct{})

// TestingSetSaveSnapshotHook sets a function that SaveSnapshot calls after the
// snapshot is prepared and before anything is written. Blocking in the
// function delays the snapshot's delivery. The function should return when
// quit is closed; SaveSnapshot then stops. It returns a function that restores
// the previous hook.
func TestingSetSaveSnapshotHook(fn SaveSnapshotHook) func() {
	prev := saveSnapshotHook.Swap(&fn)
	return func() { saveSnapshotHook.Store(prev) }
}

// RecoverSnapshotStage is a point in RecoverFromSnapshot where tests can pause.
type RecoverSnapshotStage int

const (
	// RecoverSnapshotLocalDataCleared is after the replica's local data is
	// cleared. The range's data is still there.
	RecoverSnapshotLocalDataCleared RecoverSnapshotStage = iota
	// RecoverSnapshotRangeDataCleared is after the data in the snapshot's
	// range is cleared, and before any of the snapshot's data is written.
	RecoverSnapshotRangeDataCleared
	// RecoverSnapshotBatchFlushed is after each batch of the snapshot is
	// synced to disk, except the last one. The first batches hold the
	// replica's local data, so they can come before
	// RecoverSnapshotRangeDataCleared.
	RecoverSnapshotBatchFlushed
)

// RecoverSnapshotHook is called at each stage of RecoverFromSnapshot. quit is
// closed when the node stops.
type RecoverSnapshotHook func(stage RecoverSnapshotStage, nhid string, rangeID, replicaID uint64, quit <-chan struct{})

// runRecoverSnapshotHook runs the test hook, if any. It returns an error if the
// recovery was stopped while the hook ran.
func (sm *Replica) runRecoverSnapshotHook(stage RecoverSnapshotStage, quit <-chan struct{}) error {
	hook := recoverSnapshotHook.Load()
	if hook == nil {
		return nil
	}
	(*hook)(stage, sm.NHID, sm.rangeID, sm.replicaID, quit)
	// The hook can return because the node stopped while it blocked. Without a
	// hook, recovery ignores quit, as before the hooks were added.
	if stopped(quit) {
		return dbsm.ErrSnapshotStopped
	}
	return nil
}

// TestingSetRecoverSnapshotHook sets a function that RecoverFromSnapshot calls
// at each stage. Blocking in the function pauses the recovery there. The
// function should return when quit is closed; RecoverFromSnapshot then stops.
// It returns a function that restores the previous hook.
func TestingSetRecoverSnapshotHook(fn RecoverSnapshotHook) func() {
	prev := recoverSnapshotHook.Swap(&fn)
	return func() { recoverSnapshotHook.Store(prev) }
}

// PostCommitHookFilter reports whether the replica of rangeID on nhid runs
// hook.
type PostCommitHookFilter func(nhid string, rangeID uint64, hook *rfpb.PostCommitHook) bool

// TestingSetPostCommitHookFilter sets a function that decides whether a
// replica runs a post-commit hook. Skipping a hook models a node that crashed
// after applying the entry but before running its hooks. It returns a function
// that restores the previous filter.
func TestingSetPostCommitHookFilter(allow PostCommitHookFilter) func() {
	prev := postCommitHookAllow.Swap(&allow)
	return func() { postCommitHookAllow.Store(prev) }
}

// TestingSetAtimeIndexCleanupCommitSizeBytes overrides the batch size of
// DeleteRangeDataAndAtimeIndexEntries.
func TestingSetAtimeIndexCleanupCommitSizeBytes(n int) int {
	prev := atimeIndexCleanupCommitSizeBytes
	atimeIndexCleanupCommitSizeBytes = n
	return prev
}

// Close closes the IOnDiskStateMachine instance. Close is invoked when the
// state machine is in a ready-to-exit state in which there will be no further
// call to the Update, Sync, PrepareSnapshot, SaveSnapshot and the
// RecoverFromSnapshot method. It is possible to have concurrent Lookup calls,
// Lookup can also be called after the return of Close.
//
// Close allows the application to finalize resources to a state easier to
// be re-opened and restarted in the future. It is important to understand
// that Close is not guaranteed to be always invoked, e.g. node can crash at
// any time without calling the Close method. IOnDiskStateMachine should be
// designed in a way that the safety and integrity of its on disk data
// doesn't rely on whether Close is eventually called or not.
//
// Other than setting up some internal flags to indicate that the
// IOnDiskStateMachine instance has been closed, the Close method is not
// allowed to update the state of IOnDiskStateMachine visible to the outside.
func (sm *Replica) Close() error {
	sm.bgCancelFn()

	sm.rangeMu.Lock()
	rangeDescriptor := sm.rangeDescriptor
	sm.rangeMu.Unlock()

	if sm.store != nil && rangeDescriptor != nil {
		sm.store.RemoveRange(rangeDescriptor, sm)
	}
	if rangeDescriptor != nil {
		labels := keys.RangeMetricLabels(rangeDescriptor, sm.NHID, sm.store.Zone())
		metrics.RaftBytes.Delete(labels)
		metrics.RaftReads.Delete(labels)
		metrics.RaftProposals.Delete(labels)
	}

	sm.readQPS.Stop()
	sm.raftProposeQPS.Stop()

	return nil
}

// New creates a new Replica, an on-disk state machine.
func New(leaser pebble.Leaser, rangeID, replicaID uint64, store IStore, broadcast chan<- events.Event) *Replica {
	bgCtx, bgCancelFn := context.WithCancel(context.Background())
	dataPrefix := slices.Clip(keys.ReplicaDataPrefix(rangeID, replicaID))
	localPrefix := slices.Clip(LocalKeyPrefix(rangeID, replicaID))
	replicaName := string(dataPrefix[:len(dataPrefix)-1])
	repl := &Replica{
		rangeID:                   rangeID,
		replicaID:                 replicaID,
		replicaName:               replicaName,
		dataPrefix:                dataPrefix,
		localPrefix:               localPrefix,
		NHID:                      store.NHID(),
		store:                     store,
		leaser:                    leaser,
		log:                       log.NamedSubLogger(replicaName),
		lastUsageCheckIndex:       0,
		readQPS:                   qps.NewCounter(5*time.Second, clockwork.NewRealClock()),
		raftProposeQPS:            qps.NewCounter(5*time.Second, clockwork.NewRealClock()),
		broadcast:                 broadcast,
		lockedKeys:                make(map[string][]byte),
		prepared:                  make(map[string]pebble.Batch),
		entriesBetweenUsageChecks: uint64(*entriesBetweenUsageChecks),
		bgCtx:                     bgCtx,
		bgCancelFn:                bgCancelFn,
	}
	return repl
}

func LocalKeyPrefix(rangeID, replicaID uint64) []byte {
	return keys.MakeKey(constants.LocalPrefix, keys.ReplicaDataPrefix(rangeID, replicaID))
}
