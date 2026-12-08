package sender_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/constants"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/header"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/keys"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/rbuilder"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/sender"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/testutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_server"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	rfpb "github.com/buildbuddy-io/buildbuddy/proto/raft"
	rfspb "github.com/buildbuddy-io/buildbuddy/proto/raft_service"
	gstatus "google.golang.org/grpc/status"
)

func requireProtoEqual(t *testing.T, expected, actual proto.Message) {
	require.True(t, proto.Equal(expected, actual), "expected proto: %+v, actual: %+v", expected, actual)
}

func TestLookupRangeDescriptor(t *testing.T) {
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)

	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	// Start shard to set up meta range
	stores := []*testutil.TestingStore{s1}
	sf.StartShard(t, ctx, s1)
	testutil.WaitForRangeLease(t, ctx, stores, 1)
	testutil.WaitForRangeLease(t, ctx, stores, 2)

	// Get sender instance
	sender := s1.Sender()

	rd := s1.GetRange(2)

	gotRD, err := sender.LookupRangeDescriptor(ctx, []byte("PTdefault/"), true)
	require.NoError(t, err)
	requireProtoEqual(t, rd, gotRD)

	gotRD, err = sender.LookupRangeDescriptor(ctx, []byte("PTdefault/aaaa"), true)
	require.NoError(t, err)
	requireProtoEqual(t, rd, gotRD)

	gotRD, err = sender.LookupRangeDescriptor(ctx, []byte("PTdefault/ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff/cas/v5"), true)
	require.NoError(t, err)
	requireProtoEqual(t, rd, gotRD)
}

func TestLookupRangeDescriptorsForPartition(t *testing.T) {
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)

	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	// Start shard to set up meta range
	stores := []*testutil.TestingStore{s1}
	sf.InitializeShardsForMetaRange(t, ctx, stores...)
	partitions := []disk.Partition{
		{
			ID:        "default",
			NumRanges: 3,
		},
		{
			ID:        "foo",
			NumRanges: 2,
		},
	}

	for _, p := range partitions {
		sf.InitializeShardsForPartition(t, ctx, p, s1)
	}

	for i := 1; i <= 6; i++ {
		testutil.WaitForRangeLease(t, ctx, stores, uint64(i))
	}

	sender := s1.Sender()

	res, err := sender.LookupRangeDescriptorsForPartition(ctx, "default")
	require.NoError(t, err)
	require.Equal(t, 3, len(res))
	requireProtoEqual(t, s1.GetRange(2), res[0])
	requireProtoEqual(t, s1.GetRange(3), res[1])
	requireProtoEqual(t, s1.GetRange(4), res[2])

	res, err = sender.LookupRangeDescriptorsForPartition(ctx, "foo")
	require.NoError(t, err)
	require.Equal(t, 2, len(res))
	requireProtoEqual(t, s1.GetRange(5), res[0])
	requireProtoEqual(t, s1.GetRange(6), res[1])

	res, err = sender.LookupRangeDescriptorsForPartition(ctx, "bar")
	require.NoError(t, err)
	require.Equal(t, 0, len(res))
}

func TestFetchPartitionDescriptors(t *testing.T) {
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)

	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	// Start shard to set up meta range
	stores := []*testutil.TestingStore{s1}
	sf.InitializeShardsForMetaRange(t, ctx, stores...)

	// Set up two partitions
	partitions := []disk.Partition{
		{
			ID:        "default",
			NumRanges: 2,
		},
		{
			ID:        "foo",
			NumRanges: 1,
		},
	}

	for _, p := range partitions {
		sf.InitializeShardsForPartition(t, ctx, p, s1)
	}

	// Wait for range leases (meta range + 2 + 1 = 4 ranges total)
	for i := 1; i <= 4; i++ {
		testutil.WaitForRangeLease(t, ctx, stores, uint64(i))
	}

	sender := s1.Sender()
	partitionDescriptors, err := sender.FetchPartitionDescriptors(ctx)
	require.NoError(t, err)

	require.Len(t, partitionDescriptors, 2)

	pd1 := partitionDescriptors[0]
	require.Equal(t, "default", pd1.GetId())
	require.Equal(t, int64(2), pd1.GetInitialNumRanges())
	require.Equal(t, uint64(2), pd1.GetFirstRangeId())

	pd2 := partitionDescriptors[1]
	require.Equal(t, "foo", pd2.GetId())
	require.Equal(t, int64(1), pd2.GetInitialNumRanges())
	require.Equal(t, uint64(4), pd2.GetFirstRangeId())
}

func TestSyncProposeIsIdempotentOnReplicaRetry(t *testing.T) {
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)

	key := keys.MakeKey(constants.SystemPrefix, []byte("dup-apply"))
	var faultInjected atomic.Bool
	interceptor := func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		rsp, err := handler(ctx, req)
		syncReq, ok := req.(*rfpb.SyncProposeRequest)
		shouldFault := ok &&
			len(syncReq.GetBatch().GetUnion()) == 1 &&
			syncReq.GetBatch().GetUnion()[0].GetIncrement() != nil &&
			string(syncReq.GetBatch().GetUnion()[0].GetIncrement().GetKey()) == string(key)
		if err == nil &&
			strings.HasSuffix(info.FullMethod, "/SyncPropose") &&
			shouldFault &&
			faultInjected.CompareAndSwap(false, true) {
			return nil, gstatus.Error(codes.Unavailable, "injected fault after apply")
		}
		return rsp, err
	}

	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{
		GrpcServerConfig: grpc_server.GRPCServerConfig{
			ExtraChainedUnaryInterceptors: []grpc.UnaryServerInterceptor{interceptor},
		},
	})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1}
	sf.StartShard(t, ctx, s1)
	testutil.WaitForRangeLease(t, ctx, stores, 1)
	testutil.WaitForRangeLease(t, ctx, stores, 2)

	value, err := s1.Sender().Increment(ctx, key, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(1), value)

	buf, err := s1.Sender().DirectRead(ctx, key)
	require.NoError(t, err)
	require.Equal(t, uint64(1), binary.LittleEndian.Uint64(buf))
}

func TestSyncProposeWithRangeDescriptorIsIdempotentOnReplicaRetry(t *testing.T) {
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)

	key := keys.MakeKey(constants.SystemPrefix, []byte("dup-apply-rd"))
	var faultInjected atomic.Bool
	interceptor := func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		rsp, err := handler(ctx, req)
		syncReq, ok := req.(*rfpb.SyncProposeRequest)
		shouldFault := ok &&
			len(syncReq.GetBatch().GetUnion()) == 1 &&
			syncReq.GetBatch().GetUnion()[0].GetIncrement() != nil &&
			string(syncReq.GetBatch().GetUnion()[0].GetIncrement().GetKey()) == string(key)
		if err == nil &&
			strings.HasSuffix(info.FullMethod, "/SyncPropose") &&
			shouldFault &&
			faultInjected.CompareAndSwap(false, true) {
			return nil, gstatus.Error(codes.Unavailable, "injected fault after apply")
		}
		return rsp, err
	}

	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStoreWithGRPCServerConfig(t, grpc_server.GRPCServerConfig{
		ExtraChainedUnaryInterceptors: []grpc.UnaryServerInterceptor{interceptor},
	})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1}
	sf.StartShard(t, ctx, s1)
	testutil.WaitForRangeLease(t, ctx, stores, 1)
	testutil.WaitForRangeLease(t, ctx, stores, 2)

	batch, err := rbuilder.NewBatchBuilder().Add(&rfpb.IncrementRequest{
		Key:   key,
		Delta: 1,
	}).ToProto()
	require.NoError(t, err)
	// Route to range 1 (meta range, ["\x02", "\x04")) since the key is
	// a system-prefix key. CAS/Increment are only permitted on
	// non-splittable keys, so the natural test target is the meta
	// range that owns them.
	rd := s1.GetRange(1)

	rsp, err := s1.Sender().SyncProposeWithRangeDescriptor(ctx, rd, batch, header.MakeLinearizableWithRangeValidation)
	require.NoError(t, err)
	require.NoError(t, rbuilder.NewBatchResponseFromProto(rsp.GetBatch()).AnyError())

	buf, err := s1.Sender().DirectRead(ctx, key)
	require.NoError(t, err)
	require.Equal(t, uint64(1), binary.LittleEndian.Uint64(buf))
}

func TestSyncProposeCASIsIdempotentOnReplicaRetry(t *testing.T) {
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)

	key := keys.MakeKey(constants.SystemPrefix, []byte("dup-apply-cas"))
	oldValue := []byte("initial")
	newValue := []byte("updated")

	var faultInjected atomic.Bool
	interceptor := func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		rsp, err := handler(ctx, req)
		syncReq, ok := req.(*rfpb.SyncProposeRequest)
		shouldFault := ok &&
			len(syncReq.GetBatch().GetUnion()) == 1 &&
			syncReq.GetBatch().GetUnion()[0].GetCas() != nil &&
			string(syncReq.GetBatch().GetUnion()[0].GetCas().GetKv().GetKey()) == string(key)
		if err == nil &&
			strings.HasSuffix(info.FullMethod, "/SyncPropose") &&
			shouldFault &&
			faultInjected.CompareAndSwap(false, true) {
			return nil, gstatus.Error(codes.Unavailable, "injected fault after apply")
		}
		return rsp, err
	}

	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStoreWithGRPCServerConfig(t, grpc_server.GRPCServerConfig{
		ExtraChainedUnaryInterceptors: []grpc.UnaryServerInterceptor{interceptor},
	})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1}
	sf.StartShard(t, ctx, s1)
	testutil.WaitForRangeLease(t, ctx, stores, 1)
	testutil.WaitForRangeLease(t, ctx, stores, 2)

	// Seed the key with oldValue. The interceptor only faults CAS requests
	// to this key, so the seeding write passes through normally.
	writeBatch, err := rbuilder.NewBatchBuilder().Add(&rfpb.DirectWriteRequest{
		Kv: &rfpb.KV{Key: key, Value: oldValue},
	}).ToProto()
	require.NoError(t, err)
	_, err = s1.Sender().SyncPropose(ctx, key, writeBatch)
	require.NoError(t, err)

	// CAS oldValue -> newValue. The first attempt applies on the replica
	// (so state is already newValue), then the interceptor returns
	// Unavailable so the sender retries. Without idempotency the retry
	// would see current=newValue, expected=oldValue and report a
	// CAS mismatch error.
	casBatch, err := rbuilder.NewBatchBuilder().Add(&rfpb.CASRequest{
		Kv:            &rfpb.KV{Key: key, Value: newValue},
		ExpectedValue: oldValue,
	}).ToProto()
	require.NoError(t, err)

	rsp, err := s1.Sender().SyncPropose(ctx, key, casBatch)
	require.NoError(t, err)
	casRsp, err := rbuilder.NewBatchResponseFromProto(rsp).CASResponse(0)
	require.NoError(t, err)
	require.Equal(t, newValue, casRsp.GetKv().GetValue())

	buf, err := s1.Sender().DirectRead(ctx, key)
	require.NoError(t, err)
	require.Equal(t, newValue, buf)
}

// Verify completed results are returned when another range fails.
func TestRunMultiKeyReturnsPartialResultsOnError(t *testing.T) {
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)

	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	// Prevent a blocked callback from hanging the test.
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Minute)
	defer cancel()

	stores := []*testutil.TestingStore{s1}
	sf.InitializeShardsForMetaRange(t, ctx, stores...)
	sf.InitializeShardsForPartition(t, ctx, disk.Partition{ID: "default", NumRanges: 2}, s1)
	for i := 1; i <= 3; i++ {
		testutil.WaitForRangeLease(t, ctx, stores, uint64(i))
	}

	// A range's start key belongs to that range.
	goodKey := s1.GetRange(2).GetStart()
	badKey := s1.GetRange(3).GetStart()

	// Fail only after the successful callback runs.
	succeeded := make(chan struct{})
	// The callback may be retried.
	var closeOnce sync.Once
	rsps, err := s1.Sender().RunMultiKey(ctx, []*sender.KeyMeta[struct{}]{
		{Key: goodKey},
		{Key: badKey},
	}, func(ctx context.Context, c rfspb.ApiClient, h *rfpb.Header, keys []*sender.KeyMeta[struct{}]) (string, error) {
		if bytes.Equal(keys[0].Key, badKey) {
			select {
			case <-succeeded:
			case <-ctx.Done():
				return "", ctx.Err()
			}
			return "", status.InternalError("range failed")
		}
		closeOnce.Do(func() { close(succeeded) })
		return "ok", nil
	})
	require.Error(t, err)
	require.True(t, status.IsInternalError(err), "expected Internal error, got: %s", err)
	require.Equal(t, []string{"ok"}, rsps)
}

// If a range changes after the store accepts a batch, the replica rejects the
// batch because of its header, and RunMultiKey retries.
func TestRunMultiKeyRetriesOnStaleBatchHeader(t *testing.T) {
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)

	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Minute)
	defer cancel()
	stores := []*testutil.TestingStore{s1}
	sf.StartShard(t, ctx, s1)
	testutil.WaitForRangeLease(t, ctx, stores, 1)
	testutil.WaitForRangeLease(t, ctx, stores, 2)

	key := keys.MakeKey(constants.SystemPrefix, []byte("stale-header"))
	rejected := false
	rsps, err := s1.Sender().RunMultiKey(ctx, []*sender.KeyMeta[struct{}]{{Key: key}}, func(ctx context.Context, c rfspb.ApiClient, h *rfpb.Header, _ []*sender.KeyMeta[struct{}]) (uint64, error) {
		// Use an old generation on the batch only. The store accepts the
		// request, and the replica rejects the batch, as if the range changed
		// in between.
		batchHeader := h.CloneVT()
		if !rejected {
			batchHeader.Generation--
		}
		batch, err := rbuilder.NewBatchBuilder().SetHeader(batchHeader).Add(&rfpb.IncrementRequest{Key: key, Delta: 1}).ToProto()
		if err != nil {
			return 0, err
		}
		rsp, err := c.SyncPropose(ctx, &rfpb.SyncProposeRequest{Header: h, Batch: batch})
		if err != nil {
			if strings.Contains(err.Error(), constants.RangeNotCurrentMsg) {
				rejected = true
			}
			return 0, err
		}
		incRsp, err := rbuilder.NewBatchResponseFromProto(rsp.GetBatch()).IncrementResponse(0)
		return incRsp.GetValue(), err
	})
	require.NoError(t, err)
	require.True(t, rejected)
	// The rejected attempt didn't increment the value.
	require.Equal(t, []uint64{1}, rsps)
}
