package store_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/bringup"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/client"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/constants"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/header"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/keys"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/rbuilder"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/replica"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/testutil"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/txn"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testdigest"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/hashicorp/serf/serf"
	"github.com/jonboulle/clockwork"
	"github.com/lni/dragonboat/v4"
	"github.com/stretchr/testify/require"

	_ "github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/logger"
	pebble "github.com/buildbuddy-io/buildbuddy/enterprise/server/util/pebblev2"
	rfpb "github.com/buildbuddy-io/buildbuddy/proto/raft"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	sgpb "github.com/buildbuddy-io/buildbuddy/proto/storage"
)

func getMembership(t *testing.T, ts *testutil.TestingStore, ctx context.Context, rangeID uint64) []*rfpb.ReplicaDescriptor {
	membership, err := ts.GetMembership(ctx, rangeID)
	if err != nil {
		log.Errorf("shard not found on %s", ts.NHID())
		if errors.Is(err, dragonboat.ErrShardNotFound) {
			return []*rfpb.ReplicaDescriptor{}
		}
	}
	require.NoError(t, err, "failed to get membership for range %d on store %q", rangeID, ts.NHID())

	replicas := make([]*rfpb.ReplicaDescriptor, 0, len(membership.Nodes))
	for replicaID := range membership.Nodes {
		replicas = append(replicas, &rfpb.ReplicaDescriptor{
			RangeId:   rangeID,
			ReplicaId: replicaID,
		})
	}
	return replicas
}

type addToRaftFunc func(t *testing.T, ts *testutil.TestingStore, ctx context.Context, rangeID uint64, replicaID uint64, nhid string)

func addNonVoting(t *testing.T, ts *testutil.TestingStore, ctx context.Context, rangeID uint64, replicaID uint64, nhid string) {
	membership, err := ts.GetMembership(ctx, rangeID)
	require.NoError(t, err)
	ccid := membership.ConfigChangeID
	maxSingleOpTimeout := 3 * time.Second
	err = client.RunNodehostFn(ctx, maxSingleOpTimeout, func(ctx context.Context) error {
		return ts.NodeHost().SyncRequestAddNonVoting(ctx, rangeID, replicaID, nhid, ccid)
	})
	require.NoError(t, err)
}

func addNode(t *testing.T, ts *testutil.TestingStore, ctx context.Context, rangeID uint64, replicaID uint64, nhid string) {
	membership, err := ts.GetMembership(ctx, rangeID)
	require.NoError(t, err)
	ccid := membership.ConfigChangeID
	maxSingleOpTimeout := 3 * time.Second
	err = client.RunNodehostFn(ctx, maxSingleOpTimeout, func(ctx context.Context) error {
		return ts.NodeHost().SyncRequestAddReplica(ctx, rangeID, replicaID, nhid, ccid)
	})
	require.NoError(t, err)
}

// metaRangeQueryOnlyGossip wraps a gossip service so the store can only learn
// the meta range from a gossip query: it drops meta range user events, counts
// meta range queries, and shortens their timeout.
type metaRangeQueryOnlyGossip struct {
	interfaces.GossipService
	queryTimeout time.Duration
	queries      atomic.Int32
}

func (g *metaRangeQueryOnlyGossip) AddListener(l interfaces.GossipListener) {
	g.GossipService.AddListener(&dropMetaRangeEvents{l})
}

func (g *metaRangeQueryOnlyGossip) Query(name string, payload []byte, params *serf.QueryParam) (*serf.QueryResponse, error) {
	if name == constants.MetaRangeTag {
		g.queries.Add(1)
		params = &serf.QueryParam{Timeout: g.queryTimeout}
	}
	return g.GossipService.Query(name, payload, params)
}

type dropMetaRangeEvents struct {
	interfaces.GossipListener
}

func (l *dropMetaRangeEvents) OnEvent(eventType serf.EventType, event serf.Event) {
	if userEvent, ok := event.(serf.UserEvent); ok && userEvent.Name == constants.MetaRangeTag {
		return
	}
	l.GossipListener.OnEvent(eventType, event)
}

func TestQueryForMetarange_RetriesAfterQueryTimeout(t *testing.T) {
	sf := testutil.NewStoreFactory(t)
	g := &metaRangeQueryOnlyGossip{queryTimeout: 500 * time.Millisecond}
	s1 := sf.NewStore(t, testutil.StoreOptions{
		WrapGossip: func(gs interfaces.GossipService) interfaces.GossipService {
			g.GossipService = gs
			return g
		},
	})

	// s1 is the only gossip member and has no meta range, so its first query
	// times out with no responders. A second query means it retried.
	require.Eventually(t, func() bool {
		return g.queries.Load() >= 2
	}, 10*time.Second, 50*time.Millisecond)
	require.Nil(t, s1.Sender().GetMetaRangeDescriptor())

	// Start the meta range on s2 only. s1 drops the meta range user event,
	// so it can only learn the meta range from a retried query.
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()
	sf.InitializeShardsForMetaRange(t, ctx, s2)

	require.Eventually(t, func() bool {
		return s1.Sender().GetMetaRangeDescriptor() != nil
	}, 30*time.Second, 100*time.Millisecond)
}

func TestConfiguredClusters(t *testing.T) {
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()
	sf.StartShard(t, ctx, s1)
	s1.Stop()
	sf.RecreateStore(t, s1)
	require.Equal(t, 2, s1.ConfiguredClusters())
}

func TestAutoRatchetPebbleFormat(t *testing.T) {
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	key := []byte("auto-ratchet-test-key")

	// Each DB handle is a lease; release it before Stop, which waits for
	// all leases.
	db := s1.DB()
	require.Less(t, db.FormatMajorVersion(), pebble.FormatVirtualSSTables)
	require.NoError(t, db.Set(key, []byte("value"), pebble.Sync))
	require.NoError(t, db.Close())
	s1.Stop()

	// Restart with auto ratchet enabled; the format should be upgraded.
	flags.Set(t, "cache.raft.enable_auto_ratchet", true)
	sf.RecreateStore(t, s1)
	db = s1.DB()
	require.Equal(t, pebble.FormatVirtualSSTables, db.FormatMajorVersion())
	requireValue(t, db, key, "value")
	require.NoError(t, db.Close())
	s1.Stop()

	// Restart with auto ratchet disabled; the format must not downgrade.
	flags.Set(t, "cache.raft.enable_auto_ratchet", false)
	sf.RecreateStore(t, s1)
	db = s1.DB()
	require.Equal(t, pebble.FormatVirtualSSTables, db.FormatMajorVersion())
	requireValue(t, db, key, "value")
	require.NoError(t, db.Close())
}

func requireValue(t *testing.T, db pebble.IPebbleDB, key []byte, want string) {
	t.Helper()
	val, closer, err := db.Get(key)
	require.NoError(t, err)
	defer closer.Close()
	require.Equal(t, want, string(val))
}

func TestLeasedRange_LeaseInvalid(t *testing.T) {
	flags.Set(t, "cache.raft.min_meta_range_replicas", 3)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()
	sf.StartShard(t, ctx, s1)
	stores := []*testutil.TestingStore{s1, s2, s3}
	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)

	rd := s.GetRange(2)
	newRD := rd.CloneVT()
	newRD.Generation++

	err := s.UpdateRangeDescriptor(ctx, rd, newRD)
	require.NoError(t, err)
	var storeNotLeaseHolder *testutil.TestingStore
	for storeNotLeaseHolder == nil {
		storeWithLease := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)

		for _, s := range stores {
			if s.NHID() == storeWithLease.NHID() {
				continue
			}
			if s.GetRange(2) == nil {
				continue
			}
			storeNotLeaseHolder = s
			break
		}
	}

	h := &rfpb.Header{
		RangeId:         2,
		Generation:      1,
		ConsistencyMode: rfpb.Header_LINEARIZABLE,
	}
	_, err = storeNotLeaseHolder.LeasedRange(ctx, h)
	require.True(t, status.IsOutOfRangeError(err), "err is %s", err)
	require.ErrorContains(t, err, constants.RangeLeaseInvalidMsg)
}

func TestLeasedRange_LeaseNotCurrent(t *testing.T) {
	flags.Set(t, "cache.raft.min_meta_range_replicas", 3)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()
	sf.StartShard(t, ctx, s1)
	stores := []*testutil.TestingStore{s1, s2, s3}
	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)

	rd := s.GetRange(2)
	newRD := rd.CloneVT()
	newRD.Generation++

	err := s.UpdateRangeDescriptor(ctx, rd, newRD)
	require.NoError(t, err)
	s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	h := &rfpb.Header{
		RangeId:         2,
		Generation:      1,
		ConsistencyMode: rfpb.Header_LINEARIZABLE,
	}
	_, err = s.LeasedRange(ctx, h)
	require.True(t, status.IsOutOfRangeError(err), "err is %s", err)
	require.ErrorContains(t, err, constants.RangeNotCurrentMsg)
}

func TestAddGetRemoveRange(t *testing.T) {
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	r1 := s1.NewReplica(1, 1)

	rd := &rfpb.RangeDescriptor{
		Start:   []byte("a"),
		End:     []byte("z"),
		RangeId: 1,
		Replicas: []*rfpb.ReplicaDescriptor{
			{RangeId: 1, ReplicaId: 1},
			{RangeId: 1, ReplicaId: 2},
			{RangeId: 1, ReplicaId: 3},
		},
	}
	s1.UpdateRange(rd, r1)

	gotRd := s1.GetRange(1)
	require.Equal(t, rd, gotRd)

	s1.RemoveRange(rd, r1)
	gotRd = s1.GetRange(1)
	require.Nil(t, gotRd)
}

func TestUpdateRangeDescriptor(t *testing.T) {
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)

	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()
	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.StartShard(t, ctx, stores...)

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 1)
	mrd := s.GetRange(1)
	newRD := mrd.CloneVT()
	newRD.Generation++

	err := s.UpdateRangeDescriptor(ctx, mrd, newRD)
	require.NoError(t, err)
	s = testutil.GetStoreWithRangeLease(t, ctx, stores, 1)
	mrd = s.GetRange(1)

	require.Equal(t, newRD.GetGeneration(), mrd.GetGeneration())
}

func TestCleanupZombieReplicaNotInRangeDescriptor(t *testing.T) {
	// Prevent driver kicks in to add the replica back to the store.
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	flags.Set(t, "gossip.retransmit_mult", 10)
	clock := clockwork.NewFakeClock()

	// set up r1 and r2 on s1, s2, s3; start r2 on s4 as voter; but r2 is not
	// in range descriptor.
	sf := testutil.NewStoreFactoryWithClock(t, clock)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	s4 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.StartShard(t, ctx, stores...)

	const numRecords = 10
	writeNRecords(ctx, t, s1, numRecords)

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	rd := s.GetRange(2)
	start, end := rd.GetStart(), rd.GetEnd()

	addNode(t, s, ctx, 2, 4, s4.NHID())

	_, err := s4.StartShard(ctx, &rfpb.StartShardRequest{
		RangeId:   2,
		ReplicaId: 4,
		Join:      true,
	})
	require.NoError(t, err)

	now := time.Now()
	for {
		list := s4.ListOpenReplicasForTest()
		if len(list) == 1 {
			repl := list[0]
			// nh1 only has shard 2
			require.Equal(t, uint64(2), repl.GetRangeId())
			break
		} else {
			log.Infof("list open replicas for test: %d", len(list))
		}
		if time.Since(now) > 30*time.Second {
			require.FailNowf(t, "timeout waiting for c2n4 to open on s4: ", "nhid:%s", s3.NHID())
		}
		time.Sleep(50 * time.Millisecond)
	}

	now = time.Now()
	for len(scanKeys(t, s4, start, end)) < numRecords {
		require.Less(t, time.Since(now), 30*time.Second, "timeout waiting for c2n4 to get the range data")
		time.Sleep(50 * time.Millisecond)
	}

	log.Info("====test setup complete====")

	// The janitor removes the replica and its range data, and leaves nothing
	// in the range descriptor.
	now = time.Now()
	for {
		clock.Advance(11 * time.Second)
		numReplicas := len(s4.ListAllReplicasInHistoryForTest())
		numKeys := len(scanKeys(t, s4, start, end))
		numRemoved := len(s1.GetRange(2).GetRemoved())
		if numReplicas == 0 && numKeys == 0 && numRemoved == 0 {
			break
		}
		if time.Since(now) > 30*time.Second {
			require.FailNowf(t, "timeout waiting for zombie janitor clean up", "s4 has %d replicas and %d keys of range 2; the range descriptor has %d removed replicas", numReplicas, numKeys, numRemoved)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestCleanupZombieInitialMembersNotSetUp(t *testing.T) {
	// Prevent driver kicks in to add the replica back to the store.
	flags.Set(t, "cache.raft.min_replicas_per_range", 1)
	flags.Set(t, "cache.raft.min_meta_range_replicas", 3)

	clock := clockwork.NewFakeClock()

	sf := testutil.NewStoreFactoryWithClock(t, clock)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.InitializeShardsForMetaRange(t, ctx, stores...)
	testutil.WaitForRangeLease(t, ctx, stores, 1)
	poolB := testutil.MakeNodeGRPCAddressesMap(s1, s2, s3)

	bootstrapInfo := bringup.MakeBootstrapInfo(2, 1, poolB)

	replicaID := uint64(0)
	for _, repl := range bootstrapInfo.Replicas {
		if repl.GetNhid() == s1.NHID() {
			replicaID = repl.GetReplicaId()
		}
	}
	_, err := s1.StartShard(ctx, &rfpb.StartShardRequest{
		RangeId:       2,
		ReplicaId:     replicaID,
		InitialMember: bootstrapInfo.InitialMembersForTesting(),
	})
	require.NoError(t, err)

	for {
		clock.Advance(11 * time.Second)
		list := s1.ListAllReplicasInHistoryForTest()
		if len(list) == 1 {
			break
		}
	}
}

func TestCleanupZombieRangeDescriptorNotInMetaRange(t *testing.T) {
	// Prevent driver kicks in to add the replica back to the store.
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	// store_test is sensitive to cpu pressure stall on remote executor. Increase
	// the single op timeout to make it less sensitive.
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)

	clock := clockwork.NewFakeClock()

	sf := testutil.NewStoreFactoryWithClock(t, clock)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.StartShard(t, ctx, stores...)

	var rd2 *rfpb.RangeDescriptor
	start := time.Now()
	for {
		rd2 = s1.GetRange(2)
		if len(rd2.GetEnd()) > 0 {
			break
		}
		if time.Since(start) > 30*time.Second {
			require.Fail(t, "failed to get non-empty range descriptor for range 2")
		}
		time.Sleep(50 * time.Millisecond)
	}

	deleteRDBatch, err := rbuilder.NewBatchBuilder().Add(&rfpb.DirectDeleteRequest{
		Key: keys.RangeMetaKey(rd2.GetEnd()),
	}).ToProto()
	require.NoError(t, err)

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 1)

	writeRsp, err := s.Sender().SyncPropose(ctx, constants.MetaRangePrefix, deleteRDBatch)
	require.NoError(t, err)
	err = rbuilder.NewBatchResponseFromProto(writeRsp).AnyError()
	require.NoError(t, err)

	for {
		clock.Advance(11 * time.Second)
		list1 := s1.ListAllReplicasInHistoryForTest()
		if len(list1) != 1 {
			time.Sleep(10 * time.Millisecond)
			log.Infof("s1(%s) has more than 1 replica", s1.NHID())
			continue
		}
		list2 := s2.ListAllReplicasInHistoryForTest()
		if len(list2) != 1 {
			time.Sleep(10 * time.Millisecond)
			log.Infof("s2(%s) has more than 1 replica", s2.NHID())
			continue
		}
		list3 := s3.ListAllReplicasInHistoryForTest()
		if len(list3) != 1 {
			time.Sleep(10 * time.Millisecond)
			log.Infof("s3(%s) has more than 1 replica", s3.NHID())
			continue
		}
		require.Equal(t, uint64(1), list1[0].GetRangeId())
		require.Equal(t, uint64(1), list2[0].GetRangeId())
		require.Equal(t, uint64(1), list3[0].GetRangeId())
		break
	}
}

func TestStartMissingShard(t *testing.T) {
	// Test that the zombie janitor starts a missing shard when a replica
	// exists in the range descriptor but the shard is not running on the node.
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	flags.Set(t, "gossip.retransmit_mult", 10)
	clock := clockwork.NewFakeClock()

	sf := testutil.NewStoreFactoryWithClock(t, clock)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	allStores := []*testutil.TestingStore{s1, s2, s3}
	sf.StartShard(t, ctx, allStores...)

	testutil.WaitForRangeLease(t, ctx, allStores, 1)
	testutil.WaitForRangeLease(t, ctx, allStores, 2)

	// Create range descriptor for range 3 with replicas on all 3 stores, and write
	// to the meta range.
	rd3 := &rfpb.RangeDescriptor{
		Start:   []byte("a"),
		End:     []byte("z"),
		RangeId: 3,
		Replicas: []*rfpb.ReplicaDescriptor{
			{RangeId: 3, ReplicaId: 1, Nhid: proto.String(s1.NHID())},
			{RangeId: 3, ReplicaId: 2, Nhid: proto.String(s2.NHID())},
			{RangeId: 3, ReplicaId: 3, Nhid: proto.String(s3.NHID())},
		},
		Generation: 1,
	}

	s := testutil.GetStoreWithRangeLease(t, ctx, allStores, 1)
	rdBuf, err := proto.Marshal(rd3)
	require.NoError(t, err)

	writeRDBatch, err := rbuilder.NewBatchBuilder().Add(&rfpb.DirectWriteRequest{
		Kv: &rfpb.KV{
			Key:   keys.RangeMetaKey(rd3.GetEnd()),
			Value: rdBuf,
		},
	}).ToProto()
	require.NoError(t, err)

	writeRsp, err := s.Sender().SyncPropose(ctx, constants.MetaRangePrefix, writeRDBatch)
	require.NoError(t, err)
	err = rbuilder.NewBatchResponseFromProto(writeRsp).AnyError()
	require.NoError(t, err)

	testutil.WaitForRangeLease(t, ctx, allStores, 1)

	// Start range 3 shard on s1 and s2 only (not s3)
	initialMembers := map[uint64]string{
		1: s1.NHID(),
		2: s2.NHID(),
		3: s3.NHID(),
	}

	_, err = s1.StartShard(ctx, &rfpb.StartShardRequest{
		RangeId:       3,
		ReplicaId:     1,
		InitialMember: initialMembers,
	})
	require.NoError(t, err)

	_, err = s2.StartShard(ctx, &rfpb.StartShardRequest{
		RangeId:       3,
		ReplicaId:     2,
		InitialMember: initialMembers,
	})
	require.NoError(t, err)

	// Verify s3 has ranges 1 and 2, but not range 3 yet
	initialReplicas := s3.ListOpenReplicasForTest()
	require.Len(t, initialReplicas, 2)

	log.Info("====test setup complete, waiting for missing shard to start====")

	// Advance clock to trigger zombie janitor scan
	now := time.Now()
	for {
		clock.Advance(31 * time.Second)
		list := s3.ListOpenReplicasForTest()
		if len(list) == 3 {
			// Verify range 3 is now running
			rangeIDs := make([]uint64, len(list))
			for i, r := range list {
				rangeIDs[i] = r.GetRangeId()
			}

			require.Contains(t, rangeIDs, uint64(3))
			log.Info("====missing shard started====")
			break
		}
		if time.Since(now) > 30*time.Second {
			require.FailNowf(t, "timeout waiting for missing shard to start on s3", "s3 has %d replicas, expected 3", len(list))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestAutomaticSplitting(t *testing.T) {
	flags.Set(t, "cache.raft.entries_between_usage_checks", 1)
	flags.Set(t, "cache.raft.target_range_size_bytes", 8000)
	flags.Set(t, "cache.raft.min_replicas_per_range", 1)
	flags.Set(t, "cache.raft.min_meta_range_replicas", 1)
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)

	clock := clockwork.NewFakeClock()
	sf := testutil.NewStoreFactoryWithClock(t, clock)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1}
	sf.StartShard(t, ctx, stores...)

	testutil.WaitForRangeLease(t, ctx, stores, 1)
	testutil.WaitForRangeLease(t, ctx, stores, 2)

	initialRD := s1.GetRange(2).CloneVT()

	writeNRecordsAndFlush(ctx, t, s1, 20, 1) // each write is 1000 bytes

	// Advance the clock to trigger scan the queue.
	clock.Advance(61 * time.Second)
	for {
		ranges, err := s1.Sender().LookupRangeDescriptorsByIDs(ctx, []uint64{2, 3})
		require.NoError(t, err)
		if len(ranges) == 2 && s1.HaveLease(ctx, 3) {
			rd2 := s1.GetRange(2)
			rd3 := s1.GetRange(3)
			if !bytes.Equal(rd2.GetEnd(), initialRD.GetEnd()) && bytes.Equal(rd3.GetEnd(), initialRD.GetEnd()) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
		clock.Advance(1 * time.Minute)
	}
}

func retry(t *testing.T, fn func() error) {
	for {
		err := fn()
		if err != nil && status.IsOutOfRangeError(err) && strings.HasPrefix(status.Message(err), constants.RangeLeaseInvalidMsg) {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		require.NoError(t, err)
		return
	}
}

func TestAddReplica(t *testing.T) {
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	// store_test is sensitive to cpu pressure stall on remote executor. Increase
	// the single op timeout to make it less sensitive.
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	sf.StartShard(t, ctx, s1, s2)

	storesBefore := []*testutil.TestingStore{s1, s2}
	storesAfter := []*testutil.TestingStore{s1, s2, s3}

	retry(t, func() error {
		s := testutil.GetStoreWithRangeLease(t, ctx, storesBefore, 2)
		rd := s.GetRange(2)
		_, err := s.AddReplica(ctx, &rfpb.AddReplicaRequest{
			Range: rd,
			Node: &rfpb.NodeDescriptor{
				Nhid:        s3.NHID(),
				RaftAddress: s3.RaftAddress,
				GrpcAddress: s3.GRPCAddress,
			},
		})
		return err
	})

	s := testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 2)
	replicas := getMembership(t, s, ctx, 2)
	require.Equal(t, 3, len(replicas))

	s = testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 2)
	rd := s.GetRange(2)
	require.Equal(t, 3, len(rd.GetReplicas()))
	require.Empty(t, rd.GetStaging())
	{
		maxReplicaID := uint64(0)
		for _, repl := range rd.GetReplicas() {
			if repl.GetReplicaId() > maxReplicaID {
				maxReplicaID = repl.GetReplicaId()
			}
		}
		require.Equal(t, uint64(3), maxReplicaID)
	}
}

func TestAddReplica_MetaRange(t *testing.T) {
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	// store_test is sensitive to cpu pressure stall on remote executor. Increase
	// the single op timeout to make it less sensitive.
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	sf.StartShard(t, ctx, s1, s2)

	storesBefore := []*testutil.TestingStore{s1, s2}
	storesAfter := []*testutil.TestingStore{s1, s2, s3}

	retry(t, func() error {
		s := testutil.GetStoreWithRangeLease(t, ctx, storesBefore, 1)
		mrd := s.GetRange(1)
		_, err := s.AddReplica(ctx, &rfpb.AddReplicaRequest{
			Range: mrd,
			Node: &rfpb.NodeDescriptor{
				Nhid:        s3.NHID(),
				RaftAddress: s3.RaftAddress,
				GrpcAddress: s3.GRPCAddress,
			},
		})
		return err
	})

	s := testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 1)
	replicas := getMembership(t, s, ctx, 1)
	require.Equal(t, 3, len(replicas))

	s = testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 1)
	rd := s.GetRange(1)
	require.Equal(t, 3, len(rd.GetReplicas()))
	require.Empty(t, rd.GetStaging())
	{
		maxReplicaID := uint64(0)
		for _, repl := range rd.GetReplicas() {
			if repl.GetReplicaId() > maxReplicaID {
				maxReplicaID = repl.GetReplicaId()
			}
		}
		require.Equal(t, uint64(3), maxReplicaID)
	}
}

// This test tests the case where the replica is added to staging in range
// descriptor, but haven't been added to raft at all.
func TestAddReplica_ExistingStaging(t *testing.T) {
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	// store_test is sensitive to cpu pressure stall on remote executor. Increase
	// the single op timeout to make it less sensitive.
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	sf.StartShard(t, ctx, s1, s2)

	storesBefore := []*testutil.TestingStore{s1, s2}
	storesAfter := []*testutil.TestingStore{s1, s2, s3}
	s := testutil.GetStoreWithRangeLease(t, ctx, storesBefore, 2)
	rd := s.GetRange(2)

	newRD := rd.CloneVT()
	newRD.Staging = append(newRD.Staging, &rfpb.ReplicaDescriptor{
		RangeId:   2,
		ReplicaId: 3,
		Nhid:      proto.String(s3.NHID()),
	})
	newRD.Generation++
	err := s.UpdateRangeDescriptor(ctx, rd, newRD)
	require.NoError(t, err)

	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, storesBefore, 2)
		rd = s.GetRange(2)
		_, err := s.AddReplica(ctx, &rfpb.AddReplicaRequest{
			Range: rd,
			Node: &rfpb.NodeDescriptor{
				Nhid:        s3.NHID(),
				RaftAddress: s3.RaftAddress,
				GrpcAddress: s3.GRPCAddress,
			},
		})
		return err
	})

	s = testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 2)
	replicas := getMembership(t, s, ctx, 2)
	require.Equal(t, 3, len(replicas))

	s = testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 2)
	rd = s.GetRange(2)
	require.Equal(t, 3, len(rd.GetReplicas()))
	require.Empty(t, rd.GetStaging())
	{
		maxReplicaID := uint64(0)
		for _, repl := range rd.GetReplicas() {
			if repl.GetReplicaId() > maxReplicaID {
				maxReplicaID = repl.GetReplicaId()
			}
		}
		require.Equal(t, uint64(3), maxReplicaID)
	}
}

// This test adds a staging replica that is already been added to raft as a
// non-voter, but the shard is not started.
func TestAddReplica_NonVoterNotStarted(t *testing.T) {
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	// store_test is sensitive to cpu pressure stall on remote executor. Increase
	// the single op timeout to make it less sensitive.
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	sf.StartShard(t, ctx, s1, s2)

	storesBefore := []*testutil.TestingStore{s1, s2}
	storesAfter := []*testutil.TestingStore{s1, s2, s3}
	s := testutil.GetStoreWithRangeLease(t, ctx, storesBefore, 2)

	// add a non-voter c2n3
	addNonVoting(t, s1, ctx, 2, 3, s3.NHID())

	rd := s.GetRange(2)

	newRD := rd.CloneVT()
	newRD.Staging = append(newRD.Staging, &rfpb.ReplicaDescriptor{
		RangeId:   2,
		ReplicaId: 3,
		Nhid:      proto.String(s3.NHID()),
	})
	newRD.Generation++
	err := s.UpdateRangeDescriptor(ctx, rd, newRD)
	require.NoError(t, err)

	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, storesBefore, 2)
		rd = s.GetRange(2)
		_, err = s.AddReplica(ctx, &rfpb.AddReplicaRequest{
			Range: rd,
			Node: &rfpb.NodeDescriptor{
				Nhid:        s3.NHID(),
				RaftAddress: s3.RaftAddress,
				GrpcAddress: s3.GRPCAddress,
			},
		})
		return err
	})

	s = testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 2)
	replicas := getMembership(t, s, ctx, 2)
	require.Equal(t, 3, len(replicas))

	s = testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 2)
	rd = s.GetRange(2)
	require.Equal(t, 3, len(rd.GetReplicas()))
	require.Empty(t, rd.GetStaging())
	{
		maxReplicaID := uint64(0)
		for _, repl := range rd.GetReplicas() {
			if repl.GetReplicaId() > maxReplicaID {
				maxReplicaID = repl.GetReplicaId()
			}
		}
		require.Equal(t, uint64(3), maxReplicaID)
	}
}

// This test adds a staging replica that is already been added to raft as a
// non-voter and the shard is started.
func TestAddReplica_NonVoterStarted(t *testing.T) {
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	// store_test is sensitive to cpu pressure stall on remote executor. Increase
	// the single op timeout to make it less sensitive.
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	sf.StartShard(t, ctx, s1, s2)

	storesBefore := []*testutil.TestingStore{s1, s2}
	storesAfter := []*testutil.TestingStore{s1, s2, s3}
	s := testutil.GetStoreWithRangeLease(t, ctx, storesBefore, 2)

	// add a non-voter c2n3
	addNonVoting(t, s1, ctx, 2, 3, s3.NHID())

	rd := s.GetRange(2)

	newRD := rd.CloneVT()
	newRD.Staging = append(newRD.Staging, &rfpb.ReplicaDescriptor{
		RangeId:   2,
		ReplicaId: 3,
		Nhid:      proto.String(s3.NHID()),
	})
	newRD.Generation++
	err := s.UpdateRangeDescriptor(ctx, rd, newRD)
	require.NoError(t, err)

	_, err = s3.StartShard(ctx, &rfpb.StartShardRequest{
		RangeId:     2,
		ReplicaId:   3,
		Join:        true,
		IsNonVoting: true,
	})
	require.NoError(t, err)

	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, storesBefore, 2)
		rd = s.GetRange(2)
		_, err = s.AddReplica(ctx, &rfpb.AddReplicaRequest{
			Range: rd,
			Node: &rfpb.NodeDescriptor{
				Nhid:        s3.NHID(),
				RaftAddress: s3.RaftAddress,
				GrpcAddress: s3.GRPCAddress,
			},
		})
		return err
	})

	s = testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 2)
	replicas := getMembership(t, s, ctx, 2)
	require.Equal(t, 3, len(replicas))

	s = testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 2)
	rd = s.GetRange(2)
	require.Equal(t, 3, len(rd.GetReplicas()))
	require.Empty(t, rd.GetStaging())
	{
		maxReplicaID := uint64(0)
		for _, repl := range rd.GetReplicas() {
			if repl.GetReplicaId() > maxReplicaID {
				maxReplicaID = repl.GetReplicaId()
			}
		}
		require.Equal(t, uint64(3), maxReplicaID)
	}
}

// This test adds a staging replica that is already been added to raft as a
// voter, but the range descriptor has not been updated.
func TestAddReplica_Voter(t *testing.T) {
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	// store_test is sensitive to cpu pressure stall on remote executor. Increase
	// the single op timeout to make it less sensitive.
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	sf.StartShard(t, ctx, s1, s2)

	storesBefore := []*testutil.TestingStore{s1, s2}
	storesAfter := []*testutil.TestingStore{s1, s2, s3}
	s := testutil.GetStoreWithRangeLease(t, ctx, storesBefore, 2)

	rd := s.GetRange(2)

	newRD := rd.CloneVT()
	newRD.Staging = append(newRD.Staging, &rfpb.ReplicaDescriptor{
		RangeId:   2,
		ReplicaId: 3,
		Nhid:      proto.String(s3.NHID()),
	})
	newRD.Generation++
	err := s.UpdateRangeDescriptor(ctx, rd, newRD)
	require.NoError(t, err)

	addNode(t, s, ctx, 2, 3, s3.NHID())

	_, err = s3.StartShard(ctx, &rfpb.StartShardRequest{
		RangeId:     2,
		ReplicaId:   3,
		Join:        true,
		IsNonVoting: false,
	})
	require.NoError(t, err)

	for {
		// transfer leadership if the staging replica is the leader.
		s = testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 2)
		if s.NHID() != newRD.GetStaging()[0].GetNhid() {
			break
		}
		s.TransferLeadership(ctx, &rfpb.TransferLeadershipRequest{
			RangeId:         uint64(2),
			TargetReplicaId: newRD.GetReplicas()[0].GetReplicaId(),
		})
	}

	log.Infof("====test setup complete====")

	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 2)
		rd = s.GetRange(2)
		_, err = s.AddReplica(ctx, &rfpb.AddReplicaRequest{
			Range: rd,
			Node: &rfpb.NodeDescriptor{
				Nhid:        s3.NHID(),
				RaftAddress: s3.RaftAddress,
				GrpcAddress: s3.GRPCAddress,
			},
		})
		return err
	})

	s = testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 2)
	replicas := getMembership(t, s, ctx, 2)
	require.Equal(t, 3, len(replicas))

	s = testutil.GetStoreWithRangeLease(t, ctx, storesAfter, 2)
	rd = s.GetRange(2)
	require.Equal(t, 3, len(rd.GetReplicas()))
	require.Empty(t, rd.GetStaging())
	{
		maxReplicaID := uint64(0)
		for _, repl := range rd.GetReplicas() {
			if repl.GetReplicaId() > maxReplicaID {
				maxReplicaID = repl.GetReplicaId()
			}
		}
		require.Equal(t, uint64(3), maxReplicaID)
	}
}

// This test tests removing a normal replica that's started on raft.
func TestRemoveReplicaRemoveData(t *testing.T) {
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)

	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.StartShard(t, ctx, stores...)

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	remaining := make([]*testutil.TestingStore, 0, 2)

	// RemoveReplica can't remove the replica on its own machine.
	rd := s.GetRange(2)
	var replicaToRemove *rfpb.ReplicaDescriptor
	var storeRemoveFrom *testutil.TestingStore

	for _, repl := range rd.GetReplicas() {
		if repl.GetNhid() != s.NHID() {
			replicaToRemove = repl
			break
		}
	}
	for _, store := range stores {
		if store.NHID() == replicaToRemove.GetNhid() {
			storeRemoveFrom = store
		} else {
			remaining = append(remaining, store)
		}
	}
	require.NotNil(t, storeRemoveFrom)

	log.Infof("remove replica c%dn%d", rd.GetRangeId(), replicaToRemove.GetReplicaId())

	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		_, err := s.RemoveReplica(ctx, &rfpb.RemoveReplicaRequest{
			Range:     rd,
			ReplicaId: replicaToRemove.GetReplicaId(),
		})
		return err
	})

	s = testutil.GetStoreWithRangeLease(t, ctx, remaining, 2)
	replicas := getMembership(t, s, ctx, 2)
	require.Equal(t, 2, len(replicas))

	rd = s.GetRange(2)
	require.Equal(t, 2, len(rd.GetReplicas()))
	require.Equal(t, 1, len(rd.GetRemoved()))

	list := storeRemoveFrom.ListAllReplicasInHistoryForTest()
	require.Equal(t, 2, len(list))

	log.Infof("=== remove data ===")
	_, err := storeRemoveFrom.RemoveData(ctx, &rfpb.RemoveDataRequest{
		ReplicaId: replicaToRemove.GetReplicaId(),
		Range:     rd,
	})
	require.NoError(t, err)

	s = testutil.GetStoreWithRangeLease(t, ctx, remaining, 2)
	rd = s.GetRange(2)
	require.Equal(t, 0, len(rd.GetRemoved()))

	list = storeRemoveFrom.ListAllReplicasInHistoryForTest()
	require.Equal(t, 1, len(list))

	// Now add the removed replica back to range descriptor to simulate the case
	// where removeData is called on raft, but we failed to update the range
	// descriptor and we retry the RemoveData.
	log.Infof("=== set up test env to test 2nd RemoveData ===")

	s = testutil.GetStoreWithRangeLease(t, ctx, remaining, 2)
	rd = s.GetRange(2)

	newRD := rd.CloneVT()
	newRD.Removed = append(newRD.Removed, replicaToRemove)
	newRD.Generation++
	err = s.UpdateRangeDescriptor(ctx, rd, newRD)
	require.NoError(t, err)

	s = testutil.GetStoreWithRangeLease(t, ctx, remaining, 2)
	rd = s.GetRange(2)

	log.Infof("=== remove data #2 ===")
	_, err = storeRemoveFrom.RemoveData(ctx, &rfpb.RemoveDataRequest{
		ReplicaId: 3,
		Range:     rd,
	})
	require.NoError(t, err)
}

// scanKeys returns keys in [start, end), releasing its DB lease so Stop can run.
func scanKeys(t *testing.T, ts *testutil.TestingStore, start, end []byte) [][]byte {
	db, err := ts.LeaserForTest().DB()
	require.NoError(t, err)
	defer db.Close()
	iter, err := db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	require.NoError(t, err)
	defer iter.Close()
	var out [][]byte
	for iter.First(); iter.Valid(); iter.Next() {
		out = append(out, bytes.Clone(iter.Key()))
	}
	return out
}

// RemoveData deletes must survive a crash without Raft replay or cleanup retries.
func TestRemoveDataIsDurableAcrossCrash(t *testing.T) {
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)

	sf := testutil.NewStoreFactory(t)
	opts := testutil.StoreOptions{CrashablePebble: true}
	s1 := sf.NewStore(t, opts)
	s2 := sf.NewStore(t, opts)
	s3 := sf.NewStore(t, opts)
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.StartShard(t, ctx, stores...)

	const numRecords = 10
	writeNRecords(ctx, t, s1, numRecords)

	// RemoveReplica requires a remote replica.
	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	rd := s.GetRange(2)
	var replicaToRemove *rfpb.ReplicaDescriptor
	for _, repl := range rd.GetReplicas() {
		if repl.GetNhid() != s.NHID() {
			replicaToRemove = repl
			break
		}
	}
	require.NotNil(t, replicaToRemove)
	var target *testutil.TestingStore
	remaining := make([]*testutil.TestingStore, 0, 2)
	for _, store := range stores {
		if store.NHID() == replicaToRemove.GetNhid() {
			target = store
		} else {
			remaining = append(remaining, store)
		}
	}
	require.NotNil(t, target)

	start, end := rd.GetStart(), rd.GetEnd()
	localStart, localEnd := keys.Range(replica.LocalKeyPrefix(2, replicaToRemove.GetReplicaId()))

	// Persist the data so lost deletes bring it back.
	deadline := time.Now().Add(30 * time.Second)
	for len(scanKeys(t, target, start, end)) < numRecords {
		require.True(t, time.Now().Before(deadline), "target didn't apply the records")
		time.Sleep(10 * time.Millisecond)
	}
	require.NotEmpty(t, scanKeys(t, target, localStart, localEnd))
	db, err := target.LeaserForTest().DB()
	require.NoError(t, err)
	require.NoError(t, db.Flush())
	db.Close()

	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		_, err := s.RemoveReplica(ctx, &rfpb.RemoveReplicaRequest{
			Range:     rd,
			ReplicaId: replicaToRemove.GetReplicaId(),
		})
		return err
	})

	s = testutil.GetStoreWithRangeLease(t, ctx, remaining, 2)
	rd = s.GetRange(2)
	require.Equal(t, 1, len(rd.GetRemoved()))

	_, err = target.RemoveData(ctx, &rfpb.RemoveDataRequest{
		ReplicaId: replicaToRemove.GetReplicaId(),
		Range:     rd,
	})
	require.NoError(t, err)

	s = testutil.GetStoreWithRangeLease(t, ctx, remaining, 2)
	require.Equal(t, 0, len(s.GetRange(2).GetRemoved()))

	// Verify the crash drops unsynced writes.
	sentinel, sentinelEnd := []byte("crash-sentinel"), []byte("crash-sentinel\x00")
	db, err = target.LeaserForTest().DB()
	require.NoError(t, err)
	require.NoError(t, db.Set(sentinel, []byte("v"), pebble.NoSync))
	db.Close()

	target.Crash()
	sf.RecreateStore(t, target)

	require.Empty(t, scanKeys(t, target, sentinel, sentinelEnd), "crash kept an unsynced write")
	require.Empty(t, scanKeys(t, target, start, end), "range data returned after crash")
	require.Empty(t, scanKeys(t, target, localStart, localEnd), "replica-local data returned after crash")
}

func TestRemoveData_ShardStartedNoRangeDescriptor(t *testing.T) {
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)

	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.StartShard(t, ctx, stores...)

	pool := testutil.MakeNodeGRPCAddressesMap(s1, s2, s3)
	bootstrapInfo := bringup.MakeBootstrapInfo(2, 1, pool)
	_, err := s1.StartShard(ctx, &rfpb.StartShardRequest{
		RangeId:       3,
		ReplicaId:     1,
		InitialMember: bootstrapInfo.InitialMembersForTesting(),
	})
	require.NoError(t, err)

	_, err = s1.RemoveData(ctx, &rfpb.RemoveDataRequest{
		RangeId:   3,
		ReplicaId: 1,
	})
	require.NoError(t, err)
	list := s1.ListAllReplicasInHistoryForTest()
	require.Equal(t, 2, len(list))
}

// This test tests remove a staging replica that's added and started on raft.
func TestRemoveReplicaRemoveData_StagingReplicaStarted(t *testing.T) {
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)

	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.StartShard(t, ctx, stores...)

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	rd := s.GetRange(2)

	newRD := rd.CloneVT()
	newRD.Staging = append(newRD.Staging, newRD.Replicas[0])
	newRD.Replicas = newRD.Replicas[1:]
	newRD.Generation++

	log.Infof("new rd: %+v", newRD)
	err := s.UpdateRangeDescriptor(ctx, rd, newRD)
	require.NoError(t, err)

	for {
		// transfer leadership if the staging replica is the leader.
		s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		if s.NHID() != newRD.GetStaging()[0].GetNhid() {
			break
		}
		s.TransferLeadership(ctx, &rfpb.TransferLeadershipRequest{
			RangeId:         uint64(2),
			TargetReplicaId: newRD.GetReplicas()[0].GetReplicaId(),
		})
	}

	log.Infof("=== test setup completed ===")
	replicaID := newRD.GetStaging()[0].GetReplicaId()
	nhid := newRD.GetStaging()[0].GetNhid()

	log.Infof("call nhid %s to remove replica c%dn%d", s.NHID(), rd.GetRangeId(), replicaID)
	var removeRsp *rfpb.RemoveReplicaResponse
	retry(t, func() error {
		var err error
		removeRsp, err = s.RemoveReplica(ctx, &rfpb.RemoveReplicaRequest{
			Range:     newRD,
			ReplicaId: replicaID,
		})
		return err
	})

	remaining := make([]*testutil.TestingStore, 0, 2)
	var storeRemoveFrom *testutil.TestingStore
	for _, store := range stores {
		if store.NHID() == nhid {
			storeRemoveFrom = store
		} else {
			remaining = append(remaining, store)
		}
	}
	require.NotNil(t, storeRemoveFrom)

	s = testutil.GetStoreWithRangeLease(t, ctx, remaining, 2)
	replicas := getMembership(t, s, ctx, 2)
	require.Equal(t, 2, len(replicas))
	rd = s.GetRange(2)
	require.Equal(t, 0, len(rd.GetStaging()))
	require.Equal(t, 1, len(rd.GetRemoved()))

	list := storeRemoveFrom.ListAllReplicasInHistoryForTest()
	require.Equal(t, 2, len(list))

	log.Infof("=== remove data ===")
	_, err = storeRemoveFrom.RemoveData(ctx, &rfpb.RemoveDataRequest{
		ReplicaId: replicaID,
		Range:     removeRsp.GetRange(),
	})
	require.NoError(t, err)

	s = testutil.GetStoreWithRangeLease(t, ctx, remaining, 2)
	rd = s.GetRange(2)
	require.Equal(t, 0, len(rd.GetRemoved()))

	list = storeRemoveFrom.ListAllReplicasInHistoryForTest()
	require.Equal(t, 1, len(list))
}

// This test tests removing a staging replica that's added to raft but not started.
func testRemoveReplicaRemoveData_StagingReplicaNotStarted(t *testing.T, addFunc addToRaftFunc) {
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)

	// Set up 3 stores with range 1 on all three stores and range 2 on s1 and s2.
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	sf.StartShard(t, ctx, s1, s2)

	stores := []*testutil.TestingStore{s1, s2}

	retry(t, func() error {
		s := testutil.GetStoreWithRangeLease(t, ctx, stores, 1)
		rd := s.GetRange(1)
		_, err := s.AddReplica(ctx, &rfpb.AddReplicaRequest{
			Range: rd,
			Node: &rfpb.NodeDescriptor{
				Nhid:        s3.NHID(),
				RaftAddress: s3.RaftAddress,
				GrpcAddress: s3.GRPCAddress,
			},
		})
		return err
	})

	// Add staging replica c2n3.
	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	rd := s.GetRange(2)
	newRD := rd.CloneVT()
	newRD.Staging = append(newRD.Staging, &rfpb.ReplicaDescriptor{
		RangeId:   2,
		ReplicaId: 3,
		Nhid:      proto.String(s3.NHID()),
	})
	newRD.Generation++
	err := s.UpdateRangeDescriptor(ctx, rd, newRD)
	require.NoError(t, err)

	// add c2n3 on s3.
	addFunc(t, s, ctx, 2, 3, s3.NHID())

	var removeRsp *rfpb.RemoveReplicaResponse
	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		rd = s.GetRange(2)
		var err error
		removeRsp, err = s.RemoveReplica(ctx, &rfpb.RemoveReplicaRequest{
			Range:     rd,
			ReplicaId: 3,
		})
		return err
	})

	s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	replicas := getMembership(t, s, ctx, 2)
	require.Equal(t, 2, len(replicas))
	rd = s.GetRange(2)
	require.Equal(t, 0, len(rd.GetStaging()))
	require.Equal(t, 1, len(rd.GetRemoved()))

	list := s3.ListAllReplicasInHistoryForTest()
	require.Equal(t, 1, len(list))

	log.Infof("=== remove data ===")
	_, err = s3.RemoveData(ctx, &rfpb.RemoveDataRequest{
		ReplicaId: 3,
		Range:     removeRsp.GetRange(),
	})
	require.NoError(t, err)

	s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	rd = s.GetRange(2)
	require.Equal(t, 0, len(rd.GetRemoved()))

	list = s3.ListAllReplicasInHistoryForTest()
	require.Equal(t, 1, len(list))
}

// This test tests remove a replica that's been added to raft as a voter but
// not started.
func TestRemoveReplicaRemoveData_StagingReplicaVoterNotStarted(t *testing.T, addFunc addToRaftFunc) {
	testRemoveReplicaRemoveData_StagingReplicaNotStarted(t, addNode)
}

// This test tests remove a replica that's been added to raft as a non-voter but
// not started.
func TestRemoveReplicaRemoveData_StagingReplicaNonVoterNotStarted(t *testing.T, addFunc addToRaftFunc) {
	testRemoveReplicaRemoveData_StagingReplicaNotStarted(t, addNonVoting)
}

// This test tests removing a staging replica that's not added to raft.
func TestRemoveReplicaRemoveData_StagingReplicaNotAdded(t *testing.T) {
	// Set up 3 stores with range 1 on all three stores; range 2 on s1 and s2;
	// but not opened on s3.
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1, s2}
	sf.StartShard(t, ctx, stores...)

	retry(t, func() error {
		s := testutil.GetStoreWithRangeLease(t, ctx, stores, 1)
		rd := s.GetRange(1)
		_, err := s.AddReplica(ctx, &rfpb.AddReplicaRequest{
			Range: rd,
			Node: &rfpb.NodeDescriptor{
				Nhid:        s3.NHID(),
				RaftAddress: s3.RaftAddress,
				GrpcAddress: s3.GRPCAddress,
			},
		})
		return err
	})

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	rd := s.GetRange(2)
	newRD := rd.CloneVT()
	newRD.Staging = append(newRD.Staging, &rfpb.ReplicaDescriptor{
		RangeId:   2,
		ReplicaId: 3,
		Nhid:      proto.String(s3.NHID()),
	})
	newRD.Generation++

	log.Infof("new rd: %+v", newRD)
	err := s.UpdateRangeDescriptor(ctx, rd, newRD)
	require.NoError(t, err)
	log.Infof("=== test setup completed ===")
	var removeRsp *rfpb.RemoveReplicaResponse
	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		var err error
		removeRsp, err = s.RemoveReplica(ctx, &rfpb.RemoveReplicaRequest{
			Range:     newRD,
			ReplicaId: 3,
		})
		return err
	})

	s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	replicas := getMembership(t, s, ctx, 2)
	require.Equal(t, 2, len(replicas))
	rd = s.GetRange(2)
	require.Equal(t, 0, len(rd.GetStaging()))
	require.Equal(t, 1, len(rd.GetRemoved()))

	list := s3.ListAllReplicasInHistoryForTest()
	require.Equal(t, 1, len(list))

	log.Infof("=== remove data ===")
	_, err = s3.RemoveData(ctx, &rfpb.RemoveDataRequest{
		ReplicaId: 3,
		Range:     removeRsp.GetRange(),
	})
	require.NoError(t, err)

	s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	rd = s.GetRange(2)
	require.Equal(t, 0, len(rd.GetRemoved()))

	list = s3.ListAllReplicasInHistoryForTest()
	require.Equal(t, 1, len(list))
}

func TestAddRangeBack(t *testing.T) {
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	s4 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()
	stores := []*testutil.TestingStore{s1, s2, s3, s4}
	sf.StartShard(t, ctx, stores...)

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)

	// RemoveReplica can't remove the replica on its own machine.
	rd := s.GetRange(2)
	var replicaToRemove *rfpb.ReplicaDescriptor
	remaining := make([]*testutil.TestingStore, 0, 2)
	var testStore *testutil.TestingStore
	for _, repl := range rd.GetReplicas() {
		if repl.GetNhid() != s.NHID() {
			replicaToRemove = repl
			break
		}
	}

	for _, store := range stores {
		if store.NHID() != replicaToRemove.GetNhid() {
			remaining = append(remaining, store)
		} else {
			testStore = store
		}
	}
	require.NotNil(t, testStore)
	log.Infof("remove replica c%dn%d on nodehost %s", rd.GetRangeId(), replicaToRemove.GetReplicaId(), testStore.NHID())

	start := time.Now()
	for {
		s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		rsp, err := s.RemoveReplica(ctx, &rfpb.RemoveReplicaRequest{
			Range:     rd,
			ReplicaId: replicaToRemove.GetReplicaId(),
		})
		if rsp.GetRange() != nil {
			rd = rsp.GetRange()
		}
		if err != nil {
			log.Infof("RemoveReplica failed:%s", err)
			time.Sleep(10 * time.Millisecond)
			continue
		}

		removeDataRsp, err := testStore.RemoveData(ctx, &rfpb.RemoveDataRequest{
			ReplicaId: replicaToRemove.GetReplicaId(),
			Range:     rd,
		})
		if removeDataRsp.GetRange() != nil {
			rd = removeDataRsp.GetRange()
		}
		if err != nil {
			log.Infof("RemoveData failed:%s", err)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if time.Since(start) > 60*time.Second {
			require.Fail(t, "unable to remove replica and data")
		}
		break
	}

	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, remaining, 2)
		replicas := getMembership(t, s, ctx, 2)
		require.Equal(t, 3, len(replicas))

		_, err := s.AddReplica(ctx, &rfpb.AddReplicaRequest{
			Range: s.GetRange(2),
			Node: &rfpb.NodeDescriptor{
				Nhid:        testStore.NHID(),
				GrpcAddress: testStore.GRPCAddress,
				RaftAddress: testStore.RaftAddress,
			},
		})
		return err
	})

	r1, err := s.GetReplica(2)
	require.NoError(t, err)

	lastAppliedIndex, err := r1.LastAppliedIndex()
	require.NoError(t, err)

	r2 := getReplica(t, testStore, 2)
	require.NotEqual(t, replicaToRemove.GetReplicaId(), r2.ReplicaID())

	// Wait for raft replication to finish bringing the new node up to date.
	waitForReplicaToCatchUp(t, ctx, r2, lastAppliedIndex)

	for {
		// Transfer Leadership to the new node
		log.Info("transfer leader")
		_, err = s.TransferLeadership(ctx, &rfpb.TransferLeadershipRequest{
			RangeId:         2,
			TargetReplicaId: r2.ReplicaID(),
		})
		require.NoError(t, err)
		start := time.Now()

		for {
			if testStore.HaveLease(ctx, 2) {
				return
			}
			time.Sleep(10 * time.Millisecond)
			if time.Since(start) > 15*time.Second {
				break
			}
		}
	}
}

func readRecord(ctx context.Context, t *testing.T, ts *testutil.TestingStore, fr *sgpb.FileRecord) {
	fs := filestore.New()
	fk := testutil.MetadataKey(t, fr)

	readReq, err := rbuilder.NewBatchBuilder().Add(&rfpb.GetRequest{
		Key: fk,
	}).ToProto()
	require.NoError(t, err)

	rsp, err := ts.Sender().SyncRead(ctx, fk, readReq)
	require.NoError(t, err)

	rspBatch := rbuilder.NewBatchResponseFromProto(rsp)
	require.NoError(t, rspBatch.AnyError())

	getRsp, err := rspBatch.GetResponse(0)
	require.NoError(t, err)

	md := getRsp.GetFileMetadata()
	rc, err := fs.InlineReader(md.GetStorageMetadata().GetInlineMetadata(), 0, 0)
	require.NoError(t, err)
	d := testdigest.ReadDigestAndClose(t, rc)
	require.True(t, proto.Equal(d, fr.GetDigest()))
}

func writeNRecords(ctx context.Context, t *testing.T, store *testutil.TestingStore, n int) []*sgpb.FileRecord {
	return writeNRecordsAndFlush(ctx, t, store, n, 0)
}
func writeNRecordsAndFlush(ctx context.Context, t *testing.T, store *testutil.TestingStore, n int, flushFreq int) []*sgpb.FileRecord {
	out := make([]*sgpb.FileRecord, 0, n)
	for i := range n {
		out = append(out, testutil.WriteRecord(ctx, t, store, "default", 1000))
		if flushFreq != 0 && (i+1)%flushFreq == 0 {
			store.DB().Flush()
		}
	}
	return out
}

func TestSplitMetaRange(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	sf.StartShard(t, ctx, s1)

	rd := s1.GetRange(1)

	// Attempting to Split an empty range will always fail. So write a
	// a small number of records before trying to Split.
	writeNRecords(ctx, t, s1, 10)

	// Attempting to Split the metarange should fail.
	_, err := s1.SplitRange(ctx, &rfpb.SplitRangeRequest{
		Range: rd,
	})
	require.Error(t, err)
}

func waitForReplicaToCatchUp(t testing.TB, ctx context.Context, r *replica.Replica, desiredLastAppliedIndex uint64) {
	// Wait for raft replication to finish bringing the new node up to date.
	waitStart := time.Now()
	for {
		newReplicaIndex, err := r.LastAppliedIndex()
		require.True(t, err == nil || status.IsNotFoundError(err))
		if err == nil && newReplicaIndex >= desiredLastAppliedIndex {
			log.Infof("Replica caught up in %s", time.Since(waitStart))
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func includeReplicaWithNHID(rd *rfpb.RangeDescriptor, nhid string) bool {
	for _, r := range rd.GetReplicas() {
		if r.GetNhid() == nhid {
			return true
		}
	}
	return false
}

func getReplica(t testing.TB, s *testutil.TestingStore, rangeID uint64) *replica.Replica {
	for {
		res, err := s.GetReplica(rangeID)
		if err == nil {
			return res
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSplitRange_RejectsStagingOrRemovedReplicas(t *testing.T) {
	for _, tc := range []struct {
		name string
		add  func(rd *rfpb.RangeDescriptor, repl *rfpb.ReplicaDescriptor)
	}{
		{
			name: "staging",
			add: func(rd *rfpb.RangeDescriptor, repl *rfpb.ReplicaDescriptor) {
				rd.Staging = append(rd.Staging, repl)
			},
		},
		{
			name: "removed",
			add: func(rd *rfpb.RangeDescriptor, repl *rfpb.ReplicaDescriptor) {
				rd.Removed = append(rd.Removed, repl)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "cache.raft.enable_txn_cleanup", false)
			flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
			flags.Set(t, "cache.raft.enable_driver", false)
			flags.Set(t, "cache.raft.target_range_size_bytes", 0)
			// store_test is sensitive to cpu pressure stall on remote
			// executor. Increase the single op timeout to make it less
			// sensitive.
			flags.Set(t, "cache.raft.op_timeout", 3*time.Second)
			sf := testutil.NewStoreFactory(t)
			s1 := sf.NewStore(t, testutil.StoreOptions{})
			s2 := sf.NewStore(t, testutil.StoreOptions{})
			s3 := sf.NewStore(t, testutil.StoreOptions{})
			ctx := context.Background()

			stores := []*testutil.TestingStore{s1, s2}
			sf.StartShard(t, ctx, stores...)

			s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
			// Splitting an empty range always fails.
			writeNRecords(ctx, t, s, 50)

			rd := s.GetRange(2)
			pendingRD := rd.CloneVT()
			tc.add(pendingRD, &rfpb.ReplicaDescriptor{
				RangeId:   2,
				ReplicaId: 3,
				Nhid:      proto.String(s3.NHID()),
			})
			pendingRD.Generation++
			require.NoError(t, s.UpdateRangeDescriptor(ctx, rd, pendingRD))

			// split retries while the lease moves or the leaseholder hasn't
			// applied the latest descriptor yet.
			split := func() error {
				for {
					s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
					rd := s.GetRange(2)
					_, err := s.SplitRange(ctx, &rfpb.SplitRangeRequest{
						Header: header.MakeLinearizableWithRangeValidation(rd, rd.GetReplicas()[0]),
						Range:  rd,
					})
					msg := status.Message(err)
					if status.IsOutOfRangeError(err) && (strings.HasPrefix(msg, constants.RangeLeaseInvalidMsg) || strings.HasPrefix(msg, constants.RangeNotCurrentMsg)) {
						time.Sleep(10 * time.Millisecond)
						continue
					}
					return err
				}
			}

			err := split()
			require.True(t, status.IsFailedPreconditionError(err), "expected FailedPrecondition, got %v", err)
			s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
			require.Equal(t, rd.GetEnd(), s.GetRange(2).GetEnd())

			// Once the replica change is finished, the split goes through.
			clearedRD := pendingRD.CloneVT()
			clearedRD.Staging = nil
			clearedRD.Removed = nil
			clearedRD.Generation++
			require.NoError(t, s.UpdateRangeDescriptor(ctx, pendingRD, clearedRD))
			require.NoError(t, split())
			testutil.WaitForRangeLease(t, ctx, stores, 3)
		})
	}
}

func TestBuildTxnForRangeSplit_NewRangeDescriptor(t *testing.T) {
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()
	sf.StartShard(t, ctx, s1)

	// Set every field on the left range; only the expected ones may carry
	// over to the new range.
	left := s1.GetRange(2).CloneVT()
	left.PartitionId = "p1"
	left.LastAddedReplicaId = proto.Uint64(4)
	left.LastReplicaAddedAtUsec = proto.Int64(1234)
	left.Staging = []*rfpb.ReplicaDescriptor{{RangeId: 2, ReplicaId: 5, Nhid: proto.String("staging-nhid")}}
	left.Removed = []*rfpb.ReplicaDescriptor{{RangeId: 2, ReplicaId: 6, Nhid: proto.String("removed-nhid")}}
	left.Deleted = true
	require.Len(t, left.GetReplicas(), 1)

	splitKey := []byte("a")
	res, err := s1.BuildTxnForRangeSplit(left, 3, splitKey, []uint64{7})
	require.NoError(t, err)

	expectedRight := &rfpb.RangeDescriptor{
		Start:       splitKey,
		End:         left.GetEnd(),
		PartitionId: "p1",
		RangeId:     3,
		Generation:  left.GetGeneration() + 1,
		Replicas: []*rfpb.ReplicaDescriptor{{
			RangeId:   3,
			ReplicaId: 7,
			Nhid:      proto.String(left.GetReplicas()[0].GetNhid()),
		}},
	}
	require.True(t, proto.Equal(expectedRight, res.NewRightRange), "want %v, got %v", expectedRight, res.NewRightRange)

	expectedLeft := left.CloneVT()
	expectedLeft.End = splitKey
	expectedLeft.Generation++
	require.True(t, proto.Equal(expectedLeft, res.UpdatedLeftRange), "want %v, got %v", expectedLeft, res.UpdatedLeftRange)
}

func TestSplitNonMetaRange(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	// store_test is sensitive to cpu pressure stall on remote executor. Increase
	// the single op timeout to make it less sensitive.
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1, s2, s3}
	storemap := map[string]*testutil.TestingStore{
		s1.NHID(): s1,
		s2.NHID(): s2,
		s3.NHID(): s3,
	}
	sf.StartShard(t, ctx, stores...)

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	rd := s.GetRange(2)
	// Veirfy that nhid in the range descriptor matches the registry.
	for _, repl := range rd.GetReplicas() {
		raftAddr, _, err := s.Registry.Resolve(repl.GetRangeId(), repl.GetReplicaId())
		require.NoError(t, err)
		replStore := storemap[repl.GetNhid()]
		require.NotNil(t, replStore)
		require.Equal(t, replStore.RaftAddress, raftAddr)
	}
	hd := header.MakeLinearizableWithRangeValidation(rd, rd.GetReplicas()[0])

	// Attempting to Split an empty range will always fail. So write a
	// a small number of records before trying to Split.
	written := writeNRecords(ctx, t, s, 50)

	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		_, err := s.SplitRange(ctx, &rfpb.SplitRangeRequest{
			Header: hd,
			Range:  rd,
		})
		return err
	})

	rd = s.GetRange(3)
	// Veirfy that nhid in the range descriptor matches the registry.
	for _, repl := range rd.GetReplicas() {
		raftAddr, _, err := s.Registry.Resolve(repl.GetRangeId(), repl.GetReplicaId())
		require.NoError(t, err)
		replStore := storemap[repl.GetNhid()]
		require.NotNil(t, replStore)
		require.Equal(t, replStore.RaftAddress, raftAddr)
	}
	hd = header.MakeLinearizableWithRangeValidation(rd, rd.GetReplicas()[0])
	require.Equal(t, 3, len(rd.GetReplicas()))

	// Expect that a new cluster was added with rangeID = 3
	// having 3 replicas.
	replicas := getMembership(t, s1, ctx, 3)
	require.Equal(t, 3, len(replicas))

	// Check that all files are still found.
	for _, fr := range written {
		readRecord(ctx, t, s, fr)
	}

	// Write some more records to the new end range.
	written = append(written, writeNRecords(ctx, t, s1, 50)...)
	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, stores, 3)
		_, err := s.SplitRange(ctx, &rfpb.SplitRangeRequest{
			Header: hd,
			Range:  rd,
		})
		return err
	})

	testutil.WaitForRangeLease(t, ctx, stores, 4)

	// Expect that a new cluster was added with rangeID = 4
	// having 3 replicas.
	replicas = getMembership(t, s1, ctx, 4)
	require.Equal(t, 3, len(replicas))

	// Check that all files are found.
	for _, fr := range written {
		readRecord(ctx, t, s, fr)
	}
}

func TestPostFactoSplit(t *testing.T) {
	flags.Set(t, "cache.raft.min_replicas_per_range", 2)

	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1, s2}
	sf.StartShard(t, ctx, s1)

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	rd := s.GetRange(2)
	hd := header.MakeLinearizableWithRangeValidation(rd, rd.GetReplicas()[0])

	// Attempting to Split an empty range will always fail. So write a
	// a small number of records before trying to Split.
	written := writeNRecords(ctx, t, s1, 50)

	var splitResponse *rfpb.SplitRangeResponse
	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		var err error
		splitResponse, err = s.SplitRange(ctx, &rfpb.SplitRangeRequest{
			Header: hd,
			Range:  rd,
		})
		return err
	})

	// Expect that a new cluster was added with a replica.
	replicas := getMembership(t, s1, ctx, 3)
	require.Equal(t, 1, len(replicas))

	// Check that all files are found.
	for _, fr := range written {
		readRecord(ctx, t, s, fr)
	}

	// Now bring up a new replica in the original cluster.
	retry(t, func() error {
		_, err := s1.AddReplica(ctx, &rfpb.AddReplicaRequest{
			Range: s1.GetRange(2),
			Node: &rfpb.NodeDescriptor{
				Nhid:        s2.NHID(),
				RaftAddress: s2.RaftAddress,
				GrpcAddress: s2.GRPCAddress,
			},
		})
		return err
	})

	r1, err := s1.GetReplica(2)
	require.NoError(t, err)

	lastAppliedIndex, err := r1.LastAppliedIndex()
	require.NoError(t, err)

	r2 := getReplica(t, s2, 2)

	// Wait for raft replication to finish bringing the new node up to date.
	waitForReplicaToCatchUp(t, ctx, r2, lastAppliedIndex)

	// Transfer Leadership to the new node
	_, err = s.TransferLeadership(ctx, &rfpb.TransferLeadershipRequest{
		RangeId:         2,
		TargetReplicaId: 4,
	})
	require.NoError(t, err)

	// Now verify that all keys that should be on the new node are present.
	for _, fr := range written {
		fmk := testutil.MetadataKey(t, fr)
		if bytes.Compare(fmk, splitResponse.GetLeft().GetEnd()) >= 0 {
			continue
		}
		readRecord(ctx, t, s, fr)
	}
}

func TestManySplits(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()
	stores := []*testutil.TestingStore{s1}

	sf.StartShard(t, ctx, stores...)
	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)

	var written []*sgpb.FileRecord
	for range 4 {
		written = append(written, writeNRecords(ctx, t, stores[0], 100)...)

		var clusters []uint64
		var seen = make(map[uint64]struct{})
		list := s1.ListOpenReplicasForTest()

		for _, replica := range list {
			rangeID := replica.GetRangeId()
			if _, ok := seen[rangeID]; !ok {
				clusters = append(clusters, rangeID)
				seen[rangeID] = struct{}{}
			}
		}

		for _, rangeID := range clusters {
			if rangeID == 1 {
				continue
			}
			rd := s.GetRange(rangeID)
			hd := header.MakeLinearizableWithRangeValidation(rd, rd.GetReplicas()[0])
			var rsp *rfpb.SplitRangeResponse
			retry(t, func() error {
				s = testutil.GetStoreWithRangeLease(t, ctx, stores, rangeID)
				var err error
				rsp, err = s.SplitRange(ctx, &rfpb.SplitRangeRequest{
					Header: hd,
					Range:  rd,
				})
				return err
			})

			testutil.WaitForRangeLease(t, ctx, stores, rsp.GetLeft().GetRangeId())
			testutil.WaitForRangeLease(t, ctx, stores, rsp.GetRight().GetRangeId())

			// Expect that a new cluster was added with the new
			// rangeID and the replica.
			replicas := getMembership(t, s, ctx, rangeID)
			require.Equal(t, 1, len(replicas))
		}

		// Check that all files are found.
		for _, fr := range written {
			readRecord(ctx, t, s, fr)
		}
	}
}

func readSessionIDs(t *testing.T, ctx context.Context, rangeID uint64, store *testutil.TestingStore) []string {
	rd := store.GetRange(rangeID)
	start, end := keys.Range(constants.SessionPrefix)
	req, err := rbuilder.NewBatchBuilder().Add(&rfpb.ScanRequest{
		Start:    start,
		End:      end,
		ScanType: rfpb.ScanRequest_SEEKGE_SCAN_TYPE,
	}).SetHeader(&rfpb.Header{
		RangeId:         rd.GetRangeId(),
		Generation:      rd.GetGeneration(),
		ConsistencyMode: rfpb.Header_STALE,
	}).ToProto()
	require.NoError(t, err)

	maxSingleOpTimeout := 3 * time.Second
	rsp, err := client.SyncReadLocal(ctx, store.NodeHost(), rangeID, req, maxSingleOpTimeout)
	require.NoError(t, err)
	readBatch := rbuilder.NewBatchResponseFromProto(rsp)
	scanRsp, err := readBatch.ScanResponse(0)
	require.NoError(t, err)
	sessionIDs := make([]string, 0, len(scanRsp.GetKvs()))
	for _, kv := range scanRsp.GetKvs() {
		session := &rfpb.Session{}
		err := proto.Unmarshal(kv.GetValue(), session)
		require.NoError(t, err)
		sessionIDs = append(sessionIDs, string(session.GetId()))
	}
	return sessionIDs
}

func TestCleanupExpiredSessions(t *testing.T) {
	flags.Set(t, "cache.raft.client_session_ttl", 5*time.Hour)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	clock := clockwork.NewFakeClock()

	sf := testutil.NewStoreFactoryWithClock(t, clock)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1, s2}
	sf.StartShard(t, ctx, stores...)

	// write some records
	writeNRecords(ctx, t, s1, 10)

	sessionIDsShard1S1 := readSessionIDs(t, ctx, 1, s1)
	sessionIDsShard1S2 := readSessionIDs(t, ctx, 1, s2)
	require.Greater(t, len(sessionIDsShard1S1), 0)
	require.ElementsMatch(t, sessionIDsShard1S1, sessionIDsShard1S2)
	sessionIDsShard2S1 := readSessionIDs(t, ctx, 2, s1)
	sessionIDsShard2S2 := readSessionIDs(t, ctx, 2, s2)
	require.Greater(t, len(sessionIDsShard2S1), 0)
	require.ElementsMatch(t, sessionIDsShard2S1, sessionIDsShard2S2)

	// Returns true if l1 contains at least one element from l2.
	containsAny := func(l1 []string, l2 []string) bool {
		for _, s := range l2 {
			if slices.Contains(l1, s) {
				return true
			}
		}
		return false
	}

	clock.Advance(5*time.Hour + 10*time.Minute)
	for {
		sessionIDsShard1S1After := readSessionIDs(t, ctx, 1, s1)
		if !containsAny(sessionIDsShard1S1After, sessionIDsShard1S1) {
			break
		}
		sessionIDsShard1S2After := readSessionIDs(t, ctx, 1, s2)
		if !containsAny(sessionIDsShard1S2After, sessionIDsShard1S2) {
			break
		}
		sessionIDsShard2S1After := readSessionIDs(t, ctx, 2, s1)
		if !containsAny(sessionIDsShard2S1After, sessionIDsShard2S1) {
			break
		}
		sessionIDsShard2S2After := readSessionIDs(t, ctx, 2, s2)
		if !containsAny(sessionIDsShard2S2After, sessionIDsShard2S2) {
			break
		}
		clock.Advance(65 * time.Second)
	}

}

// writeRollbackMarker writes a participant-local rollback marker on rangeID by
// proposing a replicated ROLLBACK finalize (the no-prepared-batch path), so the
// marker lands on every replica with finalizedAtUsec as its retention timestamp.
func writeRollbackMarker(t *testing.T, ctx context.Context, clock clockwork.Clock, ts *testutil.TestingStore, rangeID uint64, txid []byte, finalizedAtUsec int64) {
	batch, err := rbuilder.NewBatchBuilder().
		SetTransactionID(txid).
		SetFinalizeOperation(rfpb.FinalizeOperation_ROLLBACK).
		ToProto()
	require.NoError(t, err)
	batch.TxnFinalizedAtUsec = finalizedAtUsec

	session := client.NewSessionWithClock(clock)
	rsp, err := session.SyncProposeLocal(ctx, ts.NodeHost(), rangeID, batch)
	require.NoError(t, err)
	require.NoError(t, rbuilder.NewBatchResponseFromProto(rsp).AnyError())
}

// TestTxnRollbackMarkerGC exercises the store-level GC path, which the
// replica-level tests do not cover. It writes an expired and a fresh marker,
// runs one GC pass on the leaseholder, and asserts the expired marker is
// collected while the fresh one is retained.
func TestTxnRollbackMarkerGC(t *testing.T) {
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	// Disable the periodic scan so this test owns the only GC call and stays
	// deterministic; retention defines the worker's cutoff (now - 3d).
	flags.Set(t, "cache.raft.replica_scan_interval", 0)
	flags.Set(t, "cache.raft.txn_rollback_marker_retention", 3*24*time.Hour)
	clock := clockwork.NewFakeClock()

	sf := testutil.NewStoreFactoryWithClock(t, clock)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.StartShard(t, ctx, stores...)

	leader := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	now := clock.Now()
	oldTxid := []byte("old-tx")
	newTxid := []byte("new-tx")
	writeRollbackMarker(t, ctx, clock, leader, 2, oldTxid, now.Add(-4*24*time.Hour).UnixMicro())
	writeRollbackMarker(t, ctx, clock, leader, 2, newTxid, now.UnixMicro())

	cutoffUsec := now.Add(-3 * 24 * time.Hour).UnixMicro()

	leaderRepl, err := leader.GetReplica(2)
	require.NoError(t, err)
	hasMarkers, err := leaderRepl.HasTxnRollbackMarkersBeforeForTest(cutoffUsec)
	require.NoError(t, err)
	require.True(t, hasMarkers, "expired marker should be present before GC")

	require.NoError(t, leader.GCExpiredRangeStateForTest(ctx, leaderRepl))

	hasMarkers, err = leaderRepl.HasTxnRollbackMarkersBeforeForTest(cutoffUsec)
	require.NoError(t, err)
	require.False(t, hasMarkers, "expired marker should be collected by GC")

	// The fresh marker (stamped now) is newer than the cutoff and must survive.
	hasMarkers, err = leaderRepl.HasTxnRollbackMarkersBeforeForTest(now.Add(time.Minute).UnixMicro())
	require.NoError(t, err)
	require.True(t, hasMarkers, "fresh marker should be retained")
}

func TestSplitAcrossClusters(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1, s2}
	sf.InitializeShardsForMetaRange(t, ctx, s1)
	testutil.WaitForRangeLease(t, ctx, stores, 1)

	// Only start ranges from default partition on s2.
	partition := disk.Partition{
		ID:        "default",
		NumRanges: 1,
	}
	sf.InitializeShardsForPartition(t, ctx, partition, s2)

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	rd := s.GetRange(2)
	hd := header.MakeLinearizableWithRangeValidation(rd, rd.GetReplicas()[0])

	// Attempting to Split an empty range will always fail. So write a
	// a small number of records before trying to Split.
	written := writeNRecords(ctx, t, s1, 50)
	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		_, err := s.SplitRange(ctx, &rfpb.SplitRangeRequest{
			Header: hd,
			Range:  rd,
		})
		return err
	})

	s = testutil.GetStoreWithRangeLease(t, ctx, stores, 3)

	// Expect that a new cluster was added with rangeID = 3
	// having one replica.
	replicas := getMembership(t, s, ctx, 3)
	require.Equal(t, 1, len(replicas))

	// Write some more records to the new end range.
	written = append(written, writeNRecords(ctx, t, s1, 50)...)

	// Check that all files are found.
	for _, fr := range written {
		readRecord(ctx, t, s1, fr)
	}
}

func TestUpReplicate(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.min_meta_range_replicas", 3)
	// store_test is sensitive to cpu pressure stall on remote executor. Increase
	// the single op timeout to make it less sensitive.
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)
	flags.Set(t, "gossip.retransmit_mult", 10)

	clock := clockwork.NewFakeClock()
	sf := testutil.NewStoreFactoryWithClock(t, clock)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	// start shards for s1 and s2
	stores := []*testutil.TestingStore{s1, s2}
	sf.StartShard(t, ctx, stores...)

	{ // Verify that there are 2 replicas for range 1
		s := testutil.GetStoreWithRangeLease(t, ctx, stores, 1)
		replicas := getMembership(t, s, ctx, 1)
		require.Equal(t, 2, len(replicas))
		rd := s.GetRange(1)
		require.Equal(t, 2, len(rd.GetReplicas()))
	}

	{ // Verify that there are 2 replicas for range 2, and also write 10 records
		s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		writeNRecords(ctx, t, s, 10)
		replicas := getMembership(t, s, ctx, 2)
		require.Equal(t, 2, len(replicas))
		rd := s.GetRange(2)
		require.Equal(t, 2, len(rd.GetReplicas()))
	}

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	r, err := s.GetReplica(2)
	require.NoError(t, err)
	desiredAppliedIndex, err := r.LastAppliedIndex()
	require.NoError(t, err)

	s3 := sf.NewStore(t, testutil.StoreOptions{})
	for {
		// advance the clock to trigger scan replicas
		clock.Advance(61 * time.Second)
		// wait some time to allow let driver queue execute
		time.Sleep(100 * time.Millisecond)
		list := s3.ListOpenReplicasForTest()
		if len(list) < 2 {
			continue
		}

		if len(s1.GetRange(1).GetReplicas()) == 3 &&
			len(s1.GetRange(2).GetReplicas()) == 3 &&
			len(s2.GetRange(1).GetReplicas()) == 3 &&
			len(s2.GetRange(2).GetReplicas()) == 3 {
			break
		}
	}
	r2 := getReplica(t, s3, 2)
	waitForReplicaToCatchUp(t, ctx, r2, desiredAppliedIndex)
	waitStart := time.Now()
	for {
		rd2 := s3.GetRange(2)
		l := len(rd2.GetReplicas())
		if l == 3 {
			break
		}
		if time.Since(waitStart) > 30*time.Second {
			require.Failf(t, "unexpected range descriptor", "Range 2 on s3 has %d replicas, expected 3", l)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestDownReplicate(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.min_meta_range_replicas", 3)
	flags.Set(t, "gossip.retransmit_mult", 10)
	// store_test is sensitive to cpu pressure stall on remote executor. Increase
	// the single op timeout to make it less sensitive.
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)

	clock := clockwork.NewFakeClock()
	sf := testutil.NewStoreFactoryWithClock(t, clock)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	// start shards for s1, s2, s3
	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.StartShard(t, ctx, stores...)

	s4 := sf.NewStore(t, testutil.StoreOptions{})

	// Added a replica for range 2, so the number of replicas for range 2 exceeds the cache.raft.min_replicas_per_range
	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	rd := s.GetRange(2)
	retry(t, func() error {
		s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		_, err := s.AddReplica(ctx, &rfpb.AddReplicaRequest{
			Range: rd,
			Node: &rfpb.NodeDescriptor{
				Nhid:        s4.NHID(),
				RaftAddress: s4.RaftAddress,
				GrpcAddress: s4.GRPCAddress,
			},
		})
		return err
	})

	replicas := getMembership(t, s, ctx, 2)
	require.Equal(t, 4, len(replicas))

	stores = append(stores, s4)

	s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	writeNRecords(ctx, t, s, 10)
	db := s.DB()
	db.Flush()
	iter1, err := db.NewIter(&pebble.IterOptions{
		LowerBound: rd.GetStart(),
		UpperBound: rd.GetEnd(),
	})
	require.NoError(t, err)
	defer iter1.Close()
	keysSeen := 0
	for iter1.First(); iter1.Valid(); iter1.Next() {
		keysSeen++
	}
	require.Greater(t, keysSeen, 0)

	rd = s.GetRange(2)
	require.Equal(t, 4, len(rd.GetReplicas()))

	// Advance the clock to trigger scan replicas
	clock.Advance(61 * time.Second)
	nhidToReplicaIDs := make(map[string]uint64)
	for _, r := range rd.GetReplicas() {
		nhidToReplicaIDs[r.GetNhid()] = r.GetReplicaId()
	}
	existingNHIDs := make(map[string]struct{})

	for {
		clock.Advance(3 * time.Second)
		time.Sleep(100 * time.Millisecond)

		s = testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		replicas := getMembership(t, s, ctx, 2)
		if len(replicas) > 3 {
			continue
		}

		if len(replicas) == 0 {
			// It's possible that between the function call GetStoreWithRangeLease
			// and getMembership, the replica is removed from the stores and the
			// range lease is deleted. In this case, we want to continue the
			// for loop.
			continue
		}
		rd = s.GetRange(2)
		if len(rd.GetReplicas()) == 3 {
			for _, r := range rd.GetReplicas() {
				existingNHIDs[r.GetNhid()] = struct{}{}
			}
			break
		}
	}

	var removed *testutil.TestingStore
	var removedReplicaID uint64
	for _, s := range stores {
		if _, ok := existingNHIDs[s.NHID()]; !ok {
			removed = s
			removedReplicaID = nhidToReplicaIDs[s.NHID()]
		}
	}
	require.NotNil(t, removed)
	db = removed.DB()

	for {
		clock.Advance(3 * time.Second)
		db.Flush()
		iter2, err := db.NewIter(&pebble.IterOptions{
			LowerBound: rd.GetStart(),
			UpperBound: rd.GetEnd(),
		})
		require.NoError(t, err)
		keysSeen = 0
		for iter2.First(); iter2.Valid(); iter2.Next() {
			keysSeen++
		}
		iter2.Close()
		if keysSeen > 0 {
			continue
		}

		localStart, localEnd := keys.Range(replica.LocalKeyPrefix(2, removedReplicaID))
		iter3, err := db.NewIter(&pebble.IterOptions{
			LowerBound: localStart,
			UpperBound: localEnd,
		})
		require.NoError(t, err)
		localKeysSeen := 0
		for iter3.First(); iter3.Valid(); iter3.Next() {
			localKeysSeen++
		}
		iter3.Close()
		if localKeysSeen == 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestReplaceDeadReplica(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.min_meta_range_replicas", 3)
	flags.Set(t, "gossip.retransmit_mult", 10)

	clock := clockwork.NewFakeClock()
	sf := testutil.NewStoreFactoryWithClock(t, clock)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	// start shards for s1, s2, s3
	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.StartShard(t, ctx, stores...)

	log.Info("=====StartShard finished")

	{ // Verify that there are 3 replicas for range 2, and also write 10 records
		s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		writeNRecords(ctx, t, s, 10)
		replicas := getMembership(t, s, ctx, 2)
		require.Equal(t, 3, len(replicas))
		rd := s.GetRange(2)
		require.Equal(t, 3, len(rd.GetReplicas()))
	}

	log.Info("=====3 replicas exist for range 2 and wrote 10 records")

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	r, err := s.GetReplica(2)
	require.NoError(t, err)
	desiredAppliedIndex, err := r.LastAppliedIndex()
	require.NoError(t, err)

	s4 := sf.NewStore(t, testutil.StoreOptions{})
	log.Info("=====s4 started")
	// Stop store 3
	s3.Stop()
	log.Info("=====s3 stopped")

	nhid3 := s3.NodeHost().ID()
	nhid4 := s4.NodeHost().ID()

	// Advance the clock pass the cache.raft.dead_store_timeout so s3 is considered dead.
	clock.Advance(5*time.Minute + 1*time.Second)
	for {
		// advance the clock to trigger scan replicas
		clock.Advance(61 * time.Second)
		// wait some time to allow let driver queue execute
		time.Sleep(100 * time.Millisecond)
		list := s4.ListOpenReplicasForTest()
		if len(list) < 2 {
			continue
		}

		// nhid4 should be added to range 1 and range2, and nhid3 removed
		if !includeReplicaWithNHID(s1.GetRange(1), nhid3) &&
			!includeReplicaWithNHID(s1.GetRange(2), nhid3) &&
			!includeReplicaWithNHID(s2.GetRange(1), nhid3) &&
			!includeReplicaWithNHID(s2.GetRange(2), nhid3) &&
			includeReplicaWithNHID(s1.GetRange(1), nhid4) &&
			includeReplicaWithNHID(s1.GetRange(2), nhid4) &&
			includeReplicaWithNHID(s2.GetRange(1), nhid4) &&
			includeReplicaWithNHID(s2.GetRange(2), nhid4) {
			break
		}
	}

	log.Infof("=====range 1 and 1 is added to s4(%q)", nhid4)
	r2 := getReplica(t, s4, 2)
	waitForReplicaToCatchUp(t, ctx, r2, desiredAppliedIndex)
}

func TestRemoveDeadReplica(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.min_meta_range_replicas", 3)
	flags.Set(t, "gossip.retransmit_mult", 10)
	// store_test is sensitive to cpu pressure stall on remote executor. Increase
	// the single op timeout to make it less sensitive.
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)

	clock := clockwork.NewFakeClock()
	sf := testutil.NewStoreFactoryWithClock(t, clock)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	s4 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	// start shards for s1, s2, s3, s4
	stores := []*testutil.TestingStore{s1, s2, s3, s4}
	sf.StartShard(t, ctx, stores...)

	{ // Verify that there are 4 replicas for range 2
		s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		replicas := getMembership(t, s, ctx, 2)
		require.Equal(t, 4, len(replicas))
		rd := s.GetRange(2)
		require.Equal(t, 4, len(rd.GetReplicas()))
	}

	// Stop store 4
	log.Infof("=====remove store 4: %q", s4.NHID())
	s4.Stop()

	nhid4 := s4.NodeHost().ID()

	// Advance the clock pass the cache.raft.dead_store_timeout so s4 is considered dead.
	log.Infof("=====verifying that range 1 and 2 are removed from store 4")
	clock.Advance(5*time.Minute + 1*time.Second)
	for {
		// advance the clock to trigger scan replicas
		clock.Advance(61 * time.Second)
		// wait some time to allow let driver queue execute
		time.Sleep(100 * time.Millisecond)

		if includeReplicaWithNHID(s1.GetRange(1), nhid4) {
			log.Infof("range 1 on s1(%q) include replica on nhid4", s1.NHID())
			continue
		}
		if includeReplicaWithNHID(s2.GetRange(1), nhid4) {
			log.Infof("range 1 on s2(%q) include replica on nhid4", s2.NHID())
			continue
		}
		if includeReplicaWithNHID(s3.GetRange(1), nhid4) {
			log.Infof("range 1 on s3(%q) include replica on nhid4", s3.NHID())
			continue
		}
		if includeReplicaWithNHID(s1.GetRange(2), nhid4) {
			log.Infof("range 2 on s1(%q) include replica on nhid4", s1.NHID())
			continue
		}
		if includeReplicaWithNHID(s1.GetRange(2), nhid4) {
			log.Infof("range 2 on s2(%q) include replica on nhid4", s2.NHID())
			continue
		}
		if includeReplicaWithNHID(s1.GetRange(2), nhid4) {
			log.Infof("range 2 on s3(%q) include replica on nhid4", s3.NHID())
			continue
		}
		break
	}
}

func TestRebalance(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.min_meta_range_replicas", 3)
	flags.Set(t, "gossip.retransmit_mult", 10)
	// store_test is sensitive to cpu pressure stall on remote executor. Increase
	// the single op timeout to make it less sensitive.
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)

	clock := clockwork.NewFakeClock()
	sf := testutil.NewStoreFactoryWithClock(t, clock)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	s4 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	partition := disk.Partition{
		ID:        "default",
		NumRanges: 5,
	}
	// start shards for s1, s2, s3
	log.Infof("==== start 3 shards====")
	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.InitializeShardsForMetaRange(t, ctx, stores...)
	sf.InitializeShardsForPartition(t, ctx, partition, stores...)

	{ // Verify that there are 3 replicas for range 2
		log.Infof("==== verify range 2 has 3 replicas ====")
		s := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
		replicas := getMembership(t, s, ctx, 2)
		require.Equal(t, 3, len(replicas))
		rd := s.GetRange(2)
		require.Equal(t, 3, len(rd.GetReplicas()))
	}

	size := 1 + partition.NumRanges
	for {
		// advance the clock to trigger scan replicas
		clock.Advance(61 * time.Second)
		// wait some time to allow let driver queue execute
		time.Sleep(100 * time.Millisecond)
		l1 := s1.ListOpenReplicasForTest()
		l2 := s2.ListOpenReplicasForTest()
		l3 := s3.ListOpenReplicasForTest()
		l4 := s4.ListOpenReplicasForTest()

		// store 4 should have at least one replica
		if len(l4) == 0 {
			log.Infof("==== store 4 doesn't have replicas yet ====")
			continue
		}

		if len(l1) < size || len(l2) < size || len(l3) < size {
			break
		}
		log.Infof("==== store 1 has %d replicas; store 2 has %d replicas; store 3 has %d replicas; store 4 has %d replicas", len(l1), len(l2), len(l3), len(l4))
	}
}

func TestZoneAwareRebalance(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.min_replicas_per_range", 3)
	flags.Set(t, "cache.raft.min_meta_range_replicas", 3)
	flags.Set(t, "gossip.retransmit_mult", 10)
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)

	clock := clockwork.NewFakeClock()
	sf := testutil.NewStoreFactoryWithClock(t, clock)

	// 3 stores in zone-a, 1 in zone-b, 1 in zone-c.
	s1 := sf.NewStore(t, testutil.StoreOptions{Zone: "zone-a"})
	s2 := sf.NewStore(t, testutil.StoreOptions{Zone: "zone-a"})
	s3 := sf.NewStore(t, testutil.StoreOptions{Zone: "zone-a"})
	s4 := sf.NewStore(t, testutil.StoreOptions{Zone: "zone-b"})
	s5 := sf.NewStore(t, testutil.StoreOptions{Zone: "zone-c"})
	ctx := context.Background()

	partition := disk.Partition{
		ID:        "default",
		NumRanges: 1,
	}

	// Initialize on s1, s2, s3 — all in zone-a.
	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.InitializeShardsForMetaRange(t, ctx, stores...)
	sf.InitializeShardsForPartition(t, ctx, partition, stores...)

	allStores := []*testutil.TestingStore{s1, s2, s3, s4, s5}
	// Wait for the driver to rebalance replicas across zones.
	// With 3 replicas and 3 zones, the ideal distribution is 1-1-1.
	require.Eventually(t,
		func() bool {
			clock.Advance(61 * time.Second)

			zonesWithReplica := make(map[string]bool)
			for _, s := range allStores {
				if s.GetRange(2) != nil {
					zonesWithReplica[s.NodeDescriptor().GetZone()] = true
				}
			}
			return len(zonesWithReplica) >= 3
		},
		30*time.Second, 10*time.Millisecond, "timed out waiting for zone-aware rebalancing")
}

func TestBringupSetRanges(t *testing.T) {
	flags.Set(t, "cache.raft.entries_between_usage_checks", 1)
	flags.Set(t, "cache.raft.target_range_size_bytes", 8000)
	flags.Set(t, "cache.raft.min_replicas_per_range", 1)
	flags.Set(t, "cache.raft.min_meta_range_replicas", 1)
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)

	partition := disk.Partition{
		ID:        "default",
		NumRanges: 4,
	}

	clock := clockwork.NewFakeClock()
	sf := testutil.NewStoreFactoryWithClock(t, clock)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()

	stores := []*testutil.TestingStore{s1}
	sf.InitializeShardsForMetaRange(t, ctx, stores...)
	sf.InitializeShardsForPartition(t, ctx, partition, stores...)

	testutil.WaitForRangeLease(t, ctx, stores, 1) // metarange
	testutil.WaitForRangeLease(t, ctx, stores, 2) // start -> 1st split
	testutil.WaitForRangeLease(t, ctx, stores, 3) // 1st split -> 2nd split
	testutil.WaitForRangeLease(t, ctx, stores, 4) // 2nd split -> 3rd split
	testutil.WaitForRangeLease(t, ctx, stores, 5) // 3rd split -> end

	writeNRecordsAndFlush(ctx, t, s1, 20, 1) // each write is 1000 bytes

	ranges, err := s1.Sender().LookupRangeDescriptorsByIDs(ctx, []uint64{2, 3, 4, 5})
	require.NoError(t, err)

	require.Len(t, ranges, 4)
	require.Equal(t, "PTdefault/", string(ranges[0].GetStart()))
	require.Equal(t, "PTdefault/3fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", string(ranges[0].GetEnd()))

	require.Equal(t, "PTdefault/3fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", string(ranges[1].GetStart()))
	require.Equal(t, "PTdefault/7ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffe", string(ranges[1].GetEnd()))

	require.Equal(t, "PTdefault/7ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffe", string(ranges[2].GetStart()))
	require.Equal(t, "PTdefault/bffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffd", string(ranges[2].GetEnd()))

	require.Equal(t, "PTdefault/bffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffd", string(ranges[3].GetStart()))
	require.Equal(t, "PTdefault/ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff\xff", string(ranges[3].GetEnd()))
}

func TestSetupNewPartitions(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.min_meta_range_replicas", 3)
	flags.Set(t, "gossip.retransmit_mult", 10)

	clock := clockwork.NewFakeClock()
	sf := testutil.NewStoreFactoryWithClock(t, clock)
	partitions := []disk.Partition{
		{
			ID:           "default",
			MaxSizeBytes: int64(1_000_000_000), // 1G
			NumRanges:    1,
		},
		{
			ID:           "foo",
			MaxSizeBytes: int64(1_000_000_000), // 1G
			NumRanges:    2,
		},
		{
			ID:           "zoo",
			MaxSizeBytes: int64(1_000_000_000), // 1G
			NumRanges:    3,
		},
	}
	sf.SetPartitions(partitions)

	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()
	// start shards for s1, s2, s3
	log.Infof("==== start 3 shards====")
	stores := []*testutil.TestingStore{s1, s2, s3}
	sf.InitializeShardsForMetaRange(t, ctx, stores...)
	// Set up default partition
	sf.InitializeShardsForPartition(t, ctx, partitions[0], stores...)

	testutil.WaitForRangeLease(t, ctx, stores, 1) // metarange
	testutil.WaitForRangeLease(t, ctx, stores, 2) // range 2: default partition

	// advance the clock to trigger the process to set up partitions
	clock.Advance(30 * time.Second)
	for {
		clock.Advance(2 * time.Second)

		replicas := s1.ListOpenReplicasForTest()
		if len(replicas) < 7 {
			log.Infof("====num of replicas on %s: %d", s1.NHID(), len(replicas))
			time.Sleep(50 * time.Millisecond)
			continue
		}
		log.Info("====7 shards all started")

		s := testutil.GetStoreWithRangeLease(t, ctx, stores, 1)

		// Verify partition descriptors
		partitionDescriptors, err := s.Sender().FetchPartitionDescriptors(ctx)
		require.NoError(t, err)

		if len(partitionDescriptors) < 3 {
			log.Infof("partitions are still initializing. len(partitionDescriptors)=%d", len(partitionDescriptors))
			time.Sleep(50 * time.Millisecond)
			continue
		}

		pd1 := partitionDescriptors[0]
		require.Equal(t, "default", pd1.GetId())
		require.Equal(t, int64(1), pd1.GetInitialNumRanges())
		require.Equal(t, uint64(2), pd1.GetFirstRangeId())

		pd2 := partitionDescriptors[1]
		require.Equal(t, "foo", pd2.GetId())
		require.Equal(t, int64(2), pd2.GetInitialNumRanges())

		pd3 := partitionDescriptors[2]
		require.Equal(t, "zoo", pd3.GetId())
		require.Equal(t, int64(3), pd3.GetInitialNumRanges())

		if pd2.GetState() == rfpb.PartitionDescriptor_INITIALIZING || pd3.GetState() == rfpb.PartitionDescriptor_INITIALIZING {
			log.Infof("partitions are still initializing: %+v, %+v", pd2, pd3)
			time.Sleep(50 * time.Millisecond)
			continue
		}

		log.Info("===partitions are initialized")
		{
			ranges, err := s.Sender().LookupRangeDescriptorsForPartition(ctx, "default")
			require.NoError(t, err)
			require.Len(t, ranges, 1)
			require.Equal(t, "PTdefault/", string(ranges[0].GetStart()))
			require.Equal(t, "PTdefault/ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff\xff", string(ranges[0].GetEnd()))
		}

		{
			ranges, err := s.Sender().LookupRangeDescriptorsForPartition(ctx, "foo")
			require.NoError(t, err)
			require.Len(t, ranges, 2)
			require.Equal(t, ranges[0].GetRangeId(), pd2.GetFirstRangeId())
			require.Equal(t, "PTfoo/", string(ranges[0].GetStart()))
			require.Equal(t, "PTfoo/7fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", string(ranges[0].GetEnd()))

			require.Equal(t, "PTfoo/7fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff", string(ranges[1].GetStart()))
			require.Equal(t, "PTfoo/ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff\xff", string(ranges[1].GetEnd()))
		}

		{
			ranges, err := s.Sender().LookupRangeDescriptorsForPartition(ctx, "zoo")
			require.NoError(t, err)
			require.Len(t, ranges, 3)
			require.Equal(t, ranges[0].GetRangeId(), pd3.GetFirstRangeId())
			require.Equal(t, "PTzoo/", string(ranges[0].GetStart()))
			require.Equal(t, "PTzoo/5555555555555555555555555555555555555555555555555555555555555555", string(ranges[0].GetEnd()))

			require.Equal(t, "PTzoo/5555555555555555555555555555555555555555555555555555555555555555", string(ranges[1].GetStart()))
			require.Equal(t, "PTzoo/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", string(ranges[1].GetEnd()))

			require.Equal(t, "PTzoo/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", string(ranges[2].GetStart()))
			require.Equal(t, "PTzoo/ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff\xff", string(ranges[2].GetEnd()))
		}
		break
	}
}

func TestSoftDeletePartitions(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.min_meta_range_replicas", 3)
	flags.Set(t, "gossip.retransmit_mult", 10)

	clock := clockwork.NewFakeClock()
	sf := testutil.NewStoreFactoryWithClock(t, clock)
	partitions := []disk.Partition{
		{
			ID:           "default",
			MaxSizeBytes: int64(1_000_000_000), // 1G
			NumRanges:    1,
		},
		{
			ID:           "foo",
			MaxSizeBytes: int64(1_000_000_000), // 1G
			NumRanges:    1,
			SoftDeleted:  true,
		},
	}
	sf.SetPartitions(partitions)

	ctx := context.Background()
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	stores := []*testutil.TestingStore{s1, s2, s3}
	// Initialize partitions
	log.Infof("==== start 3 shards====")
	sf.InitializeShardsForMetaRange(t, ctx, stores...)

	sf.InitializeShardsForPartition(t, ctx, partitions[0], stores...)
	// Set up 2 ranges for partition "foo" instead of 1 to test that both ranges
	// will be stopped after soft-deletion.
	sf.InitializeShardsForPartition(t, ctx, disk.Partition{
		ID:           "foo",
		MaxSizeBytes: int64(1_000_000_000), // 1G
		NumRanges:    2,
	}, stores...)

	for i := 1; i <= 4; i++ {
		testutil.WaitForRangeLease(t, ctx, stores, uint64(i)) // metarange
		log.Infof("==== got range lease for range %d", i)
	}

	require.Len(t, s1.ListOpenReplicasForTest(), 4)
	require.Len(t, s2.ListOpenReplicasForTest(), 4)
	require.Len(t, s3.ListOpenReplicasForTest(), 4)
	log.Infof("waiting for foo partition descriptor to be updated to soft deleted")
	for {
		// advance the clock to trigger the process to set up partitions
		clock.Advance(31 * time.Second)
		// Verify partition descriptors
		partitionDescriptors, err := s1.Sender().FetchPartitionDescriptors(ctx)
		require.NoError(t, err)

		require.Len(t, partitionDescriptors, 2)
		require.Equal(t, "foo", partitionDescriptors[1].GetId())
		if partitionDescriptors[1].GetState() != rfpb.PartitionDescriptor_SOFT_DELETED {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		break
	}
	log.Infof("foo partition descriptor updated to soft deleted")

	for {
		clock.Advance(11 * time.Second)
		l1 := s1.ListOpenReplicasForTest()
		l2 := s2.ListOpenReplicasForTest()
		l3 := s3.ListOpenReplicasForTest()
		if len(l1) != 2 || len(l2) != 2 || len(l3) != 2 {
			log.Infof("open replicas on s1, s2 and s3 are: %d, %d, %d", len(l1), len(l2), len(l3))
			time.Sleep(50 * time.Millisecond)
			continue
		}
		break
	}
	// Verify that the data is not roemoved
	require.Len(t, s1.ListAllReplicasInHistoryForTest(), 4)
	require.Len(t, s2.ListAllReplicasInHistoryForTest(), 4)
	require.Len(t, s3.ListAllReplicasInHistoryForTest(), 4)
}

func TestHardDeletePartitions(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.min_meta_range_replicas", 3)
	flags.Set(t, "gossip.retransmit_mult", 10)

	clock := clockwork.NewFakeClock()
	sf := testutil.NewStoreFactoryWithClock(t, clock)
	partitions := []disk.Partition{
		{
			ID:           "default",
			MaxSizeBytes: int64(1_000_000_000), // 1G
			NumRanges:    1,
		},
	}
	sf.SetPartitions(partitions)

	ctx := context.Background()
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	stores := []*testutil.TestingStore{s1, s2, s3}
	// Initialize partitions
	log.Infof("==== start 3 shards====")
	sf.InitializeShardsForMetaRange(t, ctx, stores...)

	sf.InitializeShardsForPartition(t, ctx, partitions[0], stores...)
	// Set up 2 ranges for partition "foo" instead of 1. We don't set SoftDeleted
	// to true here, otherwise, the ranges will not be set up
	sf.InitializeShardsForPartition(t, ctx, disk.Partition{
		ID:           "foo",
		MaxSizeBytes: int64(1_000_000_000), // 1G
		NumRanges:    2,
	}, stores...)

	for i := 1; i <= 4; i++ {
		testutil.WaitForRangeLease(t, ctx, stores, uint64(i)) // metarange
		log.Infof("==== got range lease for range %d", i)
	}

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 1)
	log.Infof("==== set foo partition descriptor to be soft deleted")
	fooPD, err := s.Sender().LookupPartitionDescriptor(ctx, "foo")
	require.NoError(t, err)

	// Update the partition descriptor foo to SoftDeleted before processing
	// partitions.
	partitionKey := keys.MakeKey(constants.PartitionPrefix, []byte("foo"))
	oldBuf, err := proto.Marshal(fooPD)
	require.NoError(t, err)
	fooPD.State = rfpb.PartitionDescriptor_SOFT_DELETED
	newBuf, err := proto.Marshal(fooPD)
	require.NoError(t, err)
	err = s1.Sender().UpdatePartitionDescriptor(ctx, partitionKey, newBuf, oldBuf)
	require.NoError(t, err)

	s = testutil.GetStoreWithRangeLease(t, ctx, stores, 1)
	for {
		// advance the clock to trigger the process to set up partitions
		clock.Advance(31 * time.Second)

		_, err := s.Sender().LookupPartitionDescriptor(ctx, "foo")
		if !status.IsNotFoundError(err) {
			continue
		}
		break
	}

	log.Infof("====foo partition descriptor deleted")
	log.Infof("====wait for zombie janitor cleaning up")
	for {
		clock.Advance(31 * time.Second)
		l1 := s1.ListAllReplicasInHistoryForTest()
		l2 := s2.ListAllReplicasInHistoryForTest()
		l3 := s3.ListAllReplicasInHistoryForTest()
		if len(l1) != 2 || len(l2) != 2 || len(l3) != 2 {
			log.Infof("num of replicas on s1, s2 and s3 are: %d, %d, %d", len(l1), len(l2), len(l3))
			time.Sleep(50 * time.Millisecond)
			continue
		}
		break
	}
	log.Infof("====range descriptors are deleted")
	for {
		clock.Advance(31 * time.Second)
		s = testutil.GetStoreWithRangeLease(t, ctx, stores, 1)
		rangeDescriptors, err := s.Sender().LookupRangeDescriptorsForPartition(ctx, "foo")
		require.NoError(t, err)
		if len(rangeDescriptors) > 0 {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		break
	}
}

func TestNonSoftDeletedPartitionsNotDeleted(t *testing.T) {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0) // disable auto splitting
	// disable txn cleanup and zombie scan, because advance the fake clock can
	// prematurely trigger txn cleanup and zombie cleanup.
	flags.Set(t, "cache.raft.enable_txn_cleanup", false)
	flags.Set(t, "cache.raft.min_meta_range_replicas", 3)
	flags.Set(t, "gossip.retransmit_mult", 10)

	// Initialize partition foo, but don't include foo in partition config.
	clock := clockwork.NewFakeClock()
	sf := testutil.NewStoreFactoryWithClock(t, clock)
	partitions := []disk.Partition{
		{
			ID:           "default",
			MaxSizeBytes: int64(1_000_000_000), // 1G
			NumRanges:    1,
		},
	}
	sf.SetPartitions(partitions)

	ctx := context.Background()
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	s2 := sf.NewStore(t, testutil.StoreOptions{})
	s3 := sf.NewStore(t, testutil.StoreOptions{})
	stores := []*testutil.TestingStore{s1, s2, s3}
	// Initialize partitions
	log.Infof("==== start 3 shards====")
	sf.InitializeShardsForMetaRange(t, ctx, stores...)

	sf.InitializeShardsForPartition(t, ctx, partitions[0], stores...)
	// Set up 2 ranges for partition "foo" instead of 1. We don't set SoftDeleted
	// to true here, otherwise, the ranges will not be set up
	sf.InitializeShardsForPartition(t, ctx, disk.Partition{
		ID:           "foo",
		MaxSizeBytes: int64(1_000_000_000), // 1G
		NumRanges:    2,
	}, stores...)

	for i := 1; i <= 4; i++ {
		testutil.WaitForRangeLease(t, ctx, stores, uint64(i)) // metarange
		log.Infof("==== got range lease for range %d", i)
	}

	s := testutil.GetStoreWithRangeLease(t, ctx, stores, 1)
	log.Infof("==== set foo partition descriptor to be soft deleted")

	s.ProcessPartitions(ctx)

	// Verify that the partition descriptor of foo is not touched
	fooPD, err := s.Sender().LookupPartitionDescriptor(ctx, "foo")
	require.NoError(t, err)
	require.Equal(t, rfpb.PartitionDescriptor_INITIALIZED, fooPD.GetState())
	rangeDescriptors, err := s.Sender().LookupRangeDescriptorsForPartition(ctx, "foo")
	require.NoError(t, err)
	for _, rd := range rangeDescriptors {
		require.Len(t, rd.GetReplicas(), 3)
		require.False(t, rd.GetDeleted())
	}
}

// Snapshot and split tests.
//
// The data range A [a, z) splits at m into A [a, m) and B [m, z). Ranges on a
// node share one Pebble keyspace, and B inherits A's data in [m, z) without a
// copy, so A and B on one node can overwrite each other's data.
//
// These tests assert properties of the data and eventual progress, not a
// particular mechanism, so they hold for any correct fix. Each scenario must
// be a legal Raft history: a test only delivers a snapshot that the receiving
// replica would accept, and only skips work that a crash could skip.

const (
	// leftRangeID is the data range that every test splits.
	leftRangeID = 2

	partitionID = "default"

	// settleTimeout bounds how long a test waits for the cluster to reach a
	// state that it must eventually reach.
	settleTimeout = 45 * time.Second

	// janitorScanInterval matches cache.raft.zombie_node_scan_interval.
	janitorScanInterval = 30 * time.Second
)

// Record hashes start with leftHashPrefix in A's new span and with
// rightHashPrefix in B's. The split key is the record key with hash
// splitHashPrefix followed by zeros, so it falls between the two.
const (
	leftHashPrefix  = '1'
	splitHashPrefix = '8'
	rightHashPrefix = 'c'

	// Tests that split B again do it at the key with hash secondSplitHashPrefix
	// followed by zeros. Hashes starting with farRightHashPrefix fall above it.
	secondSplitHashPrefix = 'e'
	farRightHashPrefix    = 'f'
)

// Reasons for skipping tests that fail because of known bugs. Remove a skip
// when its bug is fixed.
const (
	skipOldSnapshot   = "known bug: a replica of A that is behind the split installs an old snapshot over B's newer data"
	skipLogReplay     = "known bug: a replica of A that is behind the split replays old writes over B's newer data"
	skipInheritedData = "known bug: a replica of B started by the janitor never gets the data B inherited from A"
)

// deletedValue marks an acknowledged delete in splitCluster.written.
const deletedValue = "\x00deleted"

// splitCluster is three stores running the meta range and data range A.
type splitCluster struct {
	ctx    context.Context
	clock  *clockwork.FakeClock
	sf     *testutil.StoreFactory
	stores []*testutil.TestingStore
	down   map[*testutil.TestingStore]bool

	// dataStart and dataEnd are A's span before any split.
	dataStart, dataEnd []byte
	splitKey           []byte

	mu sync.Mutex
	// written maps each key to its latest acknowledged value.
	written map[string]string
	// records maps each key from newKeys to its file record.
	records   map[string]*sgpb.FileRecord
	nextIndex int
}

func newSplitCluster(t *testing.T) *splitCluster {
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.op_timeout", 3*time.Second)
	flags.Set(t, "cache.raft.zombie_node_scan_interval", janitorScanInterval)
	flags.Set(t, "gossip.retransmit_mult", 10)

	clock := clockwork.NewFakeClock()
	sf := testutil.NewStoreFactoryWithClock(t, clock)
	c := &splitCluster{
		ctx:     context.Background(),
		clock:   clock,
		sf:      sf,
		down:    make(map[*testutil.TestingStore]bool),
		written: make(map[string]string),
		records: make(map[string]*sgpb.FileRecord),
	}
	for range 3 {
		c.stores = append(c.stores, sf.NewStore(t, testutil.StoreOptions{}))
	}
	sf.StartShard(t, c.ctx, c.stores...)
	testutil.WaitForRangeLease(t, c.ctx, c.stores, constants.MetaRangeID)
	testutil.WaitForRangeLease(t, c.ctx, c.stores, leftRangeID)
	// A replica that is still catching up when a test splits may skip the
	// split's prepare entry by installing a later snapshot. Then only the
	// janitor starts B on its node.
	for _, s := range c.stores {
		c.waitForCatchUp(t, s, constants.MetaRangeID)
		c.waitForCatchUp(t, s, leftRangeID)
	}

	require.Eventually(t, func() bool {
		rd := c.stores[0].GetRange(leftRangeID)
		return rd != nil && len(rd.GetEnd()) > 0
	}, settleTimeout, 50*time.Millisecond)
	rd := c.stores[0].GetRange(leftRangeID)
	c.dataStart, c.dataEnd = rd.GetStart(), rd.GetEnd()
	_, c.splitKey = makeRecord(t, splitHashPrefix, 0)
	require.True(t, bytes.Compare(c.dataStart, c.splitKey) < 0 && bytes.Compare(c.splitKey, c.dataEnd) < 0,
		"split key %q is outside range [%q, %q)", c.splitKey, c.dataStart, c.dataEnd)
	return c
}

// makeRecord returns the i-th record whose hash starts with prefix, and its
// key.
func makeRecord(t testing.TB, prefix byte, i int) (*sgpb.FileRecord, []byte) {
	fr := &sgpb.FileRecord{
		Isolation: &sgpb.Isolation{
			CacheType:   rspb.CacheType_CAS,
			PartitionId: partitionID,
		},
		Digest:         &repb.Digest{Hash: fmt.Sprintf("%c%063x", prefix, i), SizeBytes: 16},
		DigestFunction: repb.DigestFunction_SHA256,
	}
	pk, err := filestore.New().PebbleKey(fr)
	require.NoError(t, err)
	key, err := pk.Bytes(filestore.Version5)
	require.NoError(t, err)
	return fr, key
}

// newKeys returns n keys that haven't been used yet, in A's new span if left
// is true and in B's otherwise.
func (c *splitCluster) newKeys(t testing.TB, left bool, n int) [][]byte {
	prefix := byte(rightHashPrefix)
	if left {
		prefix = leftHashPrefix
	}
	return c.newKeysWithPrefix(t, prefix, n)
}

// newKeysWithPrefix returns n keys that haven't been used yet, whose hashes
// start with prefix.
func (c *splitCluster) newKeysWithPrefix(t testing.TB, prefix byte, n int) [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys := make([][]byte, 0, n)
	for range n {
		c.nextIndex++
		fr, key := makeRecord(t, prefix, c.nextIndex)
		c.records[string(key)] = fr
		keys = append(keys, key)
	}
	return keys
}

func (c *splitCluster) liveStores() []*testutil.TestingStore {
	var live []*testutil.TestingStore
	for _, s := range c.stores {
		if !c.down[s] {
			live = append(live, s)
		}
	}
	return live
}

func (c *splitCluster) storeByNHID(t testing.TB, nhid string) *testutil.TestingStore {
	for _, s := range c.stores {
		if s.NHID() == nhid {
			return s
		}
	}
	require.FailNow(t, "no store with NHID "+nhid)
	return nil
}

func (c *splitCluster) leaseholder(t testing.TB, rangeID uint64) *testutil.TestingStore {
	return testutil.GetStoreWithRangeLease(t, c.ctx, c.liveStores(), rangeID)
}

// follower returns a live store that doesn't hold the lease for rangeID.
func (c *splitCluster) follower(t testing.TB, rangeID uint64) *testutil.TestingStore {
	leaseholder := c.leaseholder(t, rangeID)
	for _, s := range c.liveStores() {
		if s != leaseholder {
			return s
		}
	}
	require.FailNow(t, "no follower")
	return nil
}

// keyAt returns the key of the i-th record whose hash starts with prefix, and
// makes it usable with setRequest.
func (c *splitCluster) keyAt(t testing.TB, prefix byte, i int) []byte {
	fr, key := makeRecord(t, prefix, i)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.records[string(key)] = fr
	return key
}

// setRequest returns a request that stores value in the record for key, which
// must come from newKeys.
func (c *splitCluster) setRequest(t testing.TB, key []byte, value string) *rfpb.SetRequest {
	c.mu.Lock()
	fr, ok := c.records[string(key)]
	c.mu.Unlock()
	require.True(t, ok, "key %q didn't come from newKeys", key)
	return &rfpb.SetRequest{
		Key: key,
		FileMetadata: &sgpb.FileMetadata{
			FileRecord: fr,
			StorageMetadata: &sgpb.StorageMetadata{
				InlineMetadata: &sgpb.StorageMetadata_InlineMetadata{Data: []byte(value)},
			},
			StoredSizeBytes: int64(len(value)),
		},
	}
}

// tryWrite writes value to key once through the sender, giving up after
// timeout.
func (c *splitCluster) tryWrite(t testing.TB, key []byte, value string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(c.ctx, timeout)
	defer cancel()
	req, err := rbuilder.NewBatchBuilder().Add(c.setRequest(t, key, value)).ToProto()
	require.NoError(t, err)
	rsp, err := c.liveStores()[0].Sender().SyncPropose(ctx, key, req)
	if err != nil {
		return err
	}
	return rbuilder.NewBatchResponseFromProto(rsp).AnyError()
}

// mustWrite writes value to key, retrying until the write succeeds, and
// records it as acknowledged.
func (c *splitCluster) mustWrite(t testing.TB, key []byte, value string) {
	t.Helper()
	var lastErr error
	deadline := time.Now().Add(settleTimeout)
	for time.Now().Before(deadline) {
		if lastErr = c.tryWrite(t, key, value, 5*time.Second); lastErr == nil {
			c.mu.Lock()
			c.written[string(key)] = value
			c.mu.Unlock()
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.FailNowf(t, "write didn't succeed", "key %q: %s", key, lastErr)
}

func (c *splitCluster) mustWriteAll(t testing.TB, keys [][]byte, value string) {
	t.Helper()
	for _, key := range keys {
		c.mustWrite(t, key, value)
	}
}

// mustDelete deletes key, retrying until the delete succeeds, and records it
// as acknowledged.
func (c *splitCluster) mustDelete(t testing.TB, key []byte) {
	t.Helper()
	req, err := rbuilder.NewBatchBuilder().Add(&rfpb.DeleteRequest{Key: key}).ToProto()
	require.NoError(t, err)
	var lastErr error
	ok := waitUpTo(settleTimeout, func() bool {
		ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
		defer cancel()
		rsp, err := c.liveStores()[0].Sender().SyncPropose(ctx, key, req)
		if err == nil {
			err = rbuilder.NewBatchResponseFromProto(rsp).AnyError()
		}
		lastErr = err
		return err == nil
	})
	require.True(t, ok, "delete of %q didn't succeed: %v", key, lastErr)
	c.mu.Lock()
	c.written[string(key)] = deletedValue
	c.mu.Unlock()
}

// read reads key through the sender.
func (c *splitCluster) read(t testing.TB, key []byte) (string, error) {
	ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
	defer cancel()
	req, err := rbuilder.NewBatchBuilder().Add(&rfpb.DirectReadRequest{Key: key}).ToProto()
	require.NoError(t, err)
	rsp, err := c.liveStores()[0].Sender().SyncRead(ctx, key, req)
	if err != nil {
		return "", err
	}
	readRsp, err := rbuilder.NewBatchResponseFromProto(rsp).DirectReadResponse(0)
	if err != nil {
		return "", err
	}
	return inlineData(t, readRsp.GetKv().GetValue()), nil
}

func inlineData(t testing.TB, buf []byte) string {
	md := &sgpb.FileMetadata{}
	require.NoError(t, proto.Unmarshal(buf, md))
	return string(md.GetStorageMetadata().GetInlineMetadata().GetData())
}

// localValue reads key from s's Pebble database, bypassing Raft.
func localValue(t testing.TB, s *testutil.TestingStore, key []byte) (string, bool) {
	db, err := s.LeaserForTest().DB()
	require.NoError(t, err)
	defer db.Close()
	buf, closer, err := db.Get(key)
	if err == pebble.ErrNotFound {
		return "", false
	}
	require.NoError(t, err)
	defer closer.Close()
	return inlineData(t, buf), true
}

func hasLocalValues(t testing.TB, s *testutil.TestingStore, keys [][]byte, value string) bool {
	for _, key := range keys {
		if got, ok := localValue(t, s, key); !ok || got != value {
			return false
		}
	}
	return true
}

// localData returns the data in [start, end) in s's Pebble database.
func localData(t testing.TB, s *testutil.TestingStore, start, end []byte) map[string]string {
	db, err := s.LeaserForTest().DB()
	require.NoError(t, err)
	defer db.Close()
	iter, err := db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	require.NoError(t, err)
	defer iter.Close()
	data := make(map[string]string)
	for iter.First(); iter.Valid(); iter.Next() {
		data[string(iter.Key())] = string(iter.Value())
	}
	return data
}

// isOpen reports whether s runs a replica of rangeID. The replica may not have
// a range descriptor yet: a split's new range gets one only at commit.
func (c *splitCluster) isOpen(s *testutil.TestingStore, rangeID uint64) bool {
	if c.down[s] {
		return false
	}
	return slices.ContainsFunc(s.ListOpenReplicasForTest(), func(r *rfpb.ReplicaDescriptor) bool {
		return r.GetRangeId() == rangeID
	})
}

// stopReplica stops s's replica of rangeID and returns its replica ID. The
// store and its other replicas keep running.
func (c *splitCluster) stopReplica(t testing.TB, s *testutil.TestingStore, rangeID uint64) uint64 {
	var repl *replica.Replica
	var err error
	ok := waitUpTo(settleTimeout, func() bool {
		repl, err = s.GetReplica(rangeID)
		return err == nil
	})
	require.True(t, ok, "no replica of range %d on %s: %v", rangeID, s.NHID(), err)
	replicaID := repl.ReplicaID()
	require.NoError(t, s.NodeHost().StopReplica(rangeID, replicaID))
	require.Eventually(t, func() bool { return !c.isOpen(s, rangeID) }, settleTimeout, 50*time.Millisecond)
	return replicaID
}

// restartReplica restarts a replica stopped by stopReplica.
func (c *splitCluster) restartReplica(t testing.TB, s *testutil.TestingStore, rangeID, replicaID uint64) {
	_, err := s.StartShard(c.ctx, &rfpb.StartShardRequest{RangeId: rangeID, ReplicaId: replicaID})
	require.NoError(t, err)
}

func (c *splitCluster) stopStore(t testing.TB, s *testutil.TestingStore) {
	s.Stop()
	c.down[s] = true
}

func (c *splitCluster) restartStore(t *testing.T, s *testutil.TestingStore) {
	c.sf.RecreateStore(t, s)
	delete(c.down, s)
}

// propose proposes batch to rangeID's leaseholder with a header for rd, or for
// the leaseholder's current descriptor if rd is nil.
func (c *splitCluster) propose(t testing.TB, rangeID uint64, rd *rfpb.RangeDescriptor, batch *rbuilder.BatchBuilder) error {
	s := c.leaseholder(t, rangeID)
	if rd == nil {
		rd = s.GetRange(rangeID)
	}
	var repl *rfpb.ReplicaDescriptor
	for _, r := range rd.GetReplicas() {
		if r.GetNhid() == s.NHID() {
			repl = r
		}
	}
	require.NotNil(t, repl)
	req, err := batch.ToProto()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
	defer cancel()
	rsp, err := s.SyncPropose(ctx, &rfpb.SyncProposeRequest{
		Header: header.New(rd, repl, rfpb.Header_LINEARIZABLE),
		Batch:  req,
	})
	if err != nil {
		return err
	}
	return rbuilder.NewBatchResponseFromProto(rsp.GetBatch()).AnyError()
}

// advanceLog appends an entry to rangeID's log without touching data keys, so
// it succeeds while a split locks the range.
func (c *splitCluster) advanceLog(t testing.TB, rangeID uint64) {
	key := append(slices.Clone(constants.LocalPrefix), []byte("snapshotsplit-test")...)
	var err error
	// Retry while the lease moves, for example right after a test stops a
	// replica.
	ok := waitUpTo(settleTimeout, func() bool {
		err = c.propose(t, rangeID, nil, rbuilder.NewBatchBuilder().Add(&rfpb.DirectWriteRequest{
			Kv: &rfpb.KV{Key: key, Value: []byte(time.Now().String())},
		}))
		return err == nil
	})
	require.True(t, ok, "failed to append to range %d's log: %v", rangeID, err)
}

// compactLog snapshots rangeID on every live store and drops the log entries
// the snapshots cover, so a replica that's behind needs a snapshot. It first
// appends an entry, because Dragonboat doesn't take a snapshot at an index it
// already has one for.
func (c *splitCluster) compactLog(t testing.TB, rangeID uint64) {
	c.advanceLog(t, rangeID)
	for _, s := range c.liveStores() {
		if s.GetRange(rangeID) == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
		require.NoError(t, s.SnapshotCluster(ctx, rangeID))
		cancel()
	}
}

// runJanitor advances the clock past two replica janitor scans.
func (c *splitCluster) runJanitor() {
	for range 2 {
		c.clock.Advance(janitorScanInterval + time.Second)
		time.Sleep(200 * time.Millisecond)
	}
}

// runJanitorUntil runs the janitor until cond is true, at most five times, and
// reports whether cond became true. The cap bounds how far the fake clock
// moves.
func (c *splitCluster) runJanitorUntil(cond func() bool) bool {
	for range 5 {
		c.runJanitor()
		if waitUpTo(10*time.Second, cond) {
			return true
		}
	}
	return false
}

// waitForOpenEverywhere waits until every live store runs a replica of
// rangeID.
func (c *splitCluster) waitForOpenEverywhere(t testing.TB, rangeID uint64) {
	require.Eventually(t, func() bool {
		return !slices.ContainsFunc(c.liveStores(), func(s *testutil.TestingStore) bool {
			return !c.isOpen(s, rangeID)
		})
	}, settleTimeout, 50*time.Millisecond, "range %d didn't start everywhere", rangeID)
}

// waitForCatchUp waits until s's replica of rangeID has applied everything the
// leaseholder had applied when it was called.
func (c *splitCluster) waitForCatchUp(t testing.TB, s *testutil.TestingStore, rangeID uint64) {
	leader, err := c.leaseholder(t, rangeID).GetReplica(rangeID)
	require.NoError(t, err)
	want, err := leader.LastAppliedIndex()
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		r, err := s.GetReplica(rangeID)
		if err != nil {
			return false
		}
		got, err := r.LastAppliedIndex()
		return err == nil && got >= want
	}, settleTimeout, 50*time.Millisecond, "%s didn't catch up on range %d", s.NHID(), rangeID)
}

// waitUpTo polls cond until it's true or d passes, and reports whether it
// became true. It never fails the test. Tests use it to give background work a
// chance to happen without requiring that it does, because a fix may
// legitimately delay that work.
func waitUpTo(d time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return cond()
}

// phasedSplit is a range split driven one phase at a time, the way the txn
// coordinator drives Store.SplitRange.
type phasedSplit struct {
	coordinator *txn.Coordinator
	record      *rfpb.TxnRecord
	oldLeft     *rfpb.RangeDescriptor
	left        *rfpb.RangeDescriptor
	right       *rfpb.RangeDescriptor
}

// prepareSplit splits rangeID at the cluster's split key through the prepare
// phase. Every statement is prepared, and the decision isn't recorded yet.
func (c *splitCluster) prepareSplit(t testing.TB, rangeID uint64) *phasedSplit {
	return c.prepareSplitAt(t, rangeID, c.splitKey)
}

// prepareSplitAt is like prepareSplit but splits at splitKey.
func (c *splitCluster) prepareSplitAt(t testing.TB, rangeID uint64, splitKey []byte) *phasedSplit {
	s := c.leaseholder(t, rangeID)
	rd := s.GetRange(rangeID)
	newRangeID, err := s.ReserveRangeID(c.ctx)
	require.NoError(t, err)
	replicaIDs, err := s.ReserveReplicaIDsForTest(c.ctx, newRangeID, len(rd.GetReplicas()))
	require.NoError(t, err)
	splitTxn, err := s.BuildTxnForRangeSplit(rd, newRangeID, splitKey, replicaIDs)
	require.NoError(t, err)
	txnProto, err := splitTxn.TxnBuilder.ToProto()
	require.NoError(t, err)

	sp := &phasedSplit{
		coordinator: txn.NewCoordinator(s, s.APIClient(), c.clock),
		record: &rfpb.TxnRecord{
			// PrepareStatement modifies the statements it's given.
			TxnRequest:    txnProto.CloneVT(),
			TxnState:      rfpb.TxnRecord_PENDING,
			CreatedAtUsec: c.clock.Now().UnixMicro(),
		},
		oldLeft: rd,
		left:    splitTxn.UpdatedLeftRange,
		right:   splitTxn.NewRightRange,
	}
	// Like RunTxn, write the record first so the janitors leave the ranges
	// alone while the txn is in flight.
	require.NoError(t, sp.coordinator.WriteTxnRecord(c.ctx, sp.record))
	for _, stmt := range txnProto.GetStatements() {
		require.NoError(t, sp.coordinator.PrepareStatement(c.ctx, txnProto.GetTransactionId(), stmt))
	}
	t.Logf("Prepared split of range %d into %d [%q, %q) and %d [%q, %q)", rangeID,
		sp.left.GetRangeId(), sp.left.GetStart(), sp.left.GetEnd(),
		sp.right.GetRangeId(), sp.right.GetStart(), sp.right.GetEnd())
	return sp
}

// finish records op as the decision and finalizes every statement.
func (sp *phasedSplit) finish(t testing.TB, ctx context.Context, op rfpb.FinalizeOperation) {
	record := sp.decide(t, ctx, op)
	require.NoError(t, sp.coordinator.RecoverTxnRecordForTest(ctx, record))
	t.Logf("Finalized split with %s", op)
}

// decide records op as the split's decision and returns the decided record.
// It fails if the record changed since prepareSplit, for example because the
// stores' txn recovery already rolled the split back.
func (sp *phasedSplit) decide(t testing.TB, ctx context.Context, op rfpb.FinalizeOperation) *rfpb.TxnRecord {
	record := sp.record.CloneVT()
	record.TxnState = rfpb.TxnRecord_PREPARED
	record.Op = op
	matched, err := sp.coordinator.DecideTxnForTest(ctx, record)
	require.NoError(t, err)
	require.True(t, matched, "split txn record changed before the decision was recorded")
	return record
}

// snapshotGates pauses snapshot saves or recoveries, one gate per range.
type snapshotGates struct {
	nhid  string
	mu    sync.Mutex
	gates map[uint64]*snapshotGate
}

// snapshotGate pauses every snapshot save or recovery of one range until
// released.
type snapshotGate struct {
	started     chan struct{}
	release     chan struct{}
	startOnce   sync.Once
	releaseOnce sync.Once
}

// newSnapshotGates installs a hook with install that pauses snapshots of the
// ranges passed to block. If nhid is set, it only pauses snapshots on that
// node.
func newSnapshotGates(t testing.TB, nhid string, install func(func(nhid string, rangeID, replicaID uint64, quit <-chan struct{})) func()) *snapshotGates {
	gs := &snapshotGates{nhid: nhid, gates: make(map[uint64]*snapshotGate)}
	restore := install(func(nhid string, rangeID, replicaID uint64, quit <-chan struct{}) {
		if gs.nhid != "" && nhid != gs.nhid {
			return
		}
		gs.mu.Lock()
		g := gs.gates[rangeID]
		gs.mu.Unlock()
		if g == nil {
			return
		}
		g.startOnce.Do(func() { close(g.started) })
		select {
		case <-g.release:
		case <-quit:
		}
	})
	t.Cleanup(func() {
		gs.mu.Lock()
		for _, g := range gs.gates {
			g.Release()
		}
		gs.mu.Unlock()
		restore()
	})
	return gs
}

func (gs *snapshotGates) block(rangeID uint64) *snapshotGate {
	g := &snapshotGate{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	gs.mu.Lock()
	defer gs.mu.Unlock()
	gs.gates[rangeID] = g
	return g
}

// blockSnapshots pauses every snapshot of rangeID before it's sent.
func blockSnapshots(t testing.TB, rangeID uint64) *snapshotGate {
	return newSnapshotGates(t, "", replica.TestingSetSaveSnapshotHook).block(rangeID)
}

// blockRecoveries returns gates that pause snapshot recoveries on s after the
// old data is cleared.
func blockRecoveries(t testing.TB, s *testutil.TestingStore) *snapshotGates {
	return newSnapshotGates(t, s.NHID(), replica.TestingSetRecoverSnapshotHook)
}

func (g *snapshotGate) waitStarted(t testing.TB) {
	select {
	case <-g.started:
	case <-time.After(settleTimeout):
		require.FailNow(t, "no snapshot reached the gate")
	}
}

// hasStarted reports whether a snapshot has reached the gate.
func (g *snapshotGate) hasStarted() bool {
	select {
	case <-g.started:
		return true
	default:
		return false
	}
}

func (g *snapshotGate) Release() {
	g.releaseOnce.Do(func() { close(g.release) })
}

// skipPostCommitHooks skips each post-commit hook for which skip returns true,
// as if the node crashed before running it.
func skipPostCommitHooks(t testing.TB, skip func(nhid string, rangeID uint64, hook *rfpb.PostCommitHook) bool) func() {
	var once sync.Once
	restorePrev := replica.TestingSetPostCommitHookFilter(func(nhid string, rangeID uint64, hook *rfpb.PostCommitHook) bool {
		return !skip(nhid, rangeID, hook)
	})
	restore := func() { once.Do(restorePrev) }
	t.Cleanup(restore)
	return restore
}

func isSnapshotHook(hook *rfpb.PostCommitHook) bool {
	return hook.GetSnapshotCluster() != nil
}

// checkInvariants waits for the cluster to settle and checks that:
//   - every range accepts new writes,
//   - every acknowledged write reads back with its latest value,
//   - every replica of each range holds the same data,
//   - no store has two open ranges with overlapping spans, and
//   - no store has data outside the spans of its open ranges.
func (c *splitCluster) checkInvariants(t *testing.T) {
	t.Helper()
	require.Empty(t, c.down, "all stores must be running")

	// Progress. Each range contains keys with at least one of these prefixes.
	for _, prefix := range []byte{leftHashPrefix, rightHashPrefix, farRightHashPrefix} {
		c.mustWriteAll(t, c.newKeysWithPrefix(t, prefix, 1), "progress")
	}

	c.requireAcknowledgedWrites(t)
	c.requireReplicasAgree(t)
	c.requireNoOverlaps(t)
	c.requireNoOrphans(t)
}

func (c *splitCluster) requireAcknowledgedWrites(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	written := maps.Clone(c.written)
	c.mu.Unlock()
	for key, want := range written {
		var got string
		var err error
		ok := waitUpTo(settleTimeout, func() bool {
			got, err = c.read(t, []byte(key))
			if want == deletedValue {
				return status.IsNotFoundError(err)
			}
			return err == nil && got == want
		})
		require.True(t, ok, "key %q: want %q, got %q (err: %v)", key, want, got, err)
	}
}

func (c *splitCluster) rangesFromMeta(t testing.TB) []*rfpb.RangeDescriptor {
	var rds []*rfpb.RangeDescriptor
	require.Eventually(t, func() bool {
		var err error
		rds, err = c.liveStores()[0].Sender().LookupRangeDescriptorsForPartition(c.ctx, partitionID)
		return err == nil && len(rds) > 0
	}, settleTimeout, 100*time.Millisecond)
	return rds
}

// requireReplicasAgree checks that every replica of every data range
// eventually holds the same data. Reading through the leaseholder can't
// detect replicas that disagree.
func (c *splitCluster) requireReplicasAgree(t *testing.T) {
	t.Helper()
	for _, rd := range c.rangesFromMeta(t) {
		var diff string
		ok := waitUpTo(settleTimeout, func() bool {
			diff = c.replicaDiff(t, rd)
			return diff == ""
		})
		require.True(t, ok, "replicas of range %d [%q, %q) disagree:\n%s", rd.GetRangeId(), rd.GetStart(), rd.GetEnd(), diff)
	}
}

// replicaDiff describes how the replicas of rd differ. It returns "" if every
// replica is open with rd's span and holds the same data.
func (c *splitCluster) replicaDiff(t testing.TB, rd *rfpb.RangeDescriptor) string {
	type replicaData struct {
		nhid string
		data map[string]string
	}
	var all []replicaData
	for _, r := range rd.GetReplicas() {
		s := c.storeByNHID(t, r.GetNhid())
		local := s.GetRange(rd.GetRangeId())
		if local == nil {
			return fmt.Sprintf("range %d isn't open on %s", rd.GetRangeId(), r.GetNhid())
		}
		if !bytes.Equal(local.GetStart(), rd.GetStart()) || !bytes.Equal(local.GetEnd(), rd.GetEnd()) {
			return fmt.Sprintf("range %d on %s has rangeSpan [%q, %q)", rd.GetRangeId(), r.GetNhid(), local.GetStart(), local.GetEnd())
		}
		all = append(all, replicaData{r.GetNhid(), localData(t, s, rd.GetStart(), rd.GetEnd())})
	}
	var diffs []string
	for _, other := range all[1:] {
		for _, key := range unionKeys(all[0].data, other.data) {
			a, aok := all[0].data[key]
			b, bok := other.data[key]
			if aok == bok && a == b {
				continue
			}
			diffs = append(diffs, fmt.Sprintf("  key %q: %s has %s, %s has %s", key,
				all[0].nhid, describeValue(t, a, aok), other.nhid, describeValue(t, b, bok)))
		}
	}
	return strings.Join(diffs, "\n")
}

func unionKeys(a, b map[string]string) []string {
	var keys []string
	for k := range a {
		keys = append(keys, k)
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

func describeValue(t testing.TB, value string, ok bool) string {
	if !ok {
		return "nothing"
	}
	md := &sgpb.FileMetadata{}
	if err := proto.Unmarshal([]byte(value), md); err != nil {
		return fmt.Sprintf("%d bytes", len(value))
	}
	return fmt.Sprintf("%q", md.GetStorageMetadata().GetInlineMetadata().GetData())
}

type rangeSpan struct {
	rangeID    uint64
	start, end []byte
}

// openSpans returns the spans of the data ranges open on s, sorted by start.
func openSpans(s *testutil.TestingStore) []rangeSpan {
	var spans []rangeSpan
	for _, r := range s.ListOpenReplicasForTest() {
		if r.GetRangeId() == constants.MetaRangeID {
			continue
		}
		if rd := s.GetRange(r.GetRangeId()); rd != nil {
			spans = append(spans, rangeSpan{rd.GetRangeId(), rd.GetStart(), rd.GetEnd()})
		}
	}
	sort.Slice(spans, func(i, j int) bool { return bytes.Compare(spans[i].start, spans[j].start) < 0 })
	return spans
}

func overlaps(spans []rangeSpan) string {
	for i := 1; i < len(spans); i++ {
		if bytes.Compare(spans[i].start, spans[i-1].end) < 0 {
			return fmt.Sprintf("range %d [%q, %q) overlaps range %d [%q, %q)",
				spans[i-1].rangeID, spans[i-1].start, spans[i-1].end,
				spans[i].rangeID, spans[i].start, spans[i].end)
		}
	}
	return ""
}

func (c *splitCluster) requireNoOverlaps(t *testing.T) {
	t.Helper()
	for _, s := range c.stores {
		var overlap string
		ok := waitUpTo(settleTimeout, func() bool {
			overlap = overlaps(openSpans(s))
			return overlap == ""
		})
		require.True(t, ok, "%s: %s", s.NHID(), overlap)
	}
}

// requireNoOrphans checks that each store only has data in the spans of the
// data ranges open on it.
func (c *splitCluster) requireNoOrphans(t *testing.T) {
	t.Helper()
	for _, s := range c.stores {
		var orphan string
		ok := waitUpTo(settleTimeout, func() bool {
			orphan = ""
			spans := openSpans(s)
			for key := range localData(t, s, c.dataStart, c.dataEnd) {
				covered := slices.ContainsFunc(spans, func(sp rangeSpan) bool {
					return bytes.Compare(sp.start, []byte(key)) <= 0 && bytes.Compare([]byte(key), sp.end) < 0
				})
				if !covered {
					orphan = key
					return false
				}
			}
			return true
		})
		require.True(t, ok, "%s has key %q outside its open ranges %v", s.NHID(), orphan, openSpans(s))
	}
}

// TestSplitWritesAcrossTxn writes to both halves before, during, and after a
// split that commits or rolls back.
func TestSplitWritesAcrossTxn(t *testing.T) {
	for _, op := range []rfpb.FinalizeOperation{rfpb.FinalizeOperation_COMMIT, rfpb.FinalizeOperation_ROLLBACK} {
		t.Run(strings.ToLower(op.String()), func(t *testing.T) {
			c := newSplitCluster(t)
			leftKeys := c.newKeys(t, true, 3)
			rightKeys := c.newKeys(t, false, 3)
			c.mustWriteAll(t, leftKeys, "before")
			c.mustWriteAll(t, rightKeys, "before")

			sp := c.prepareSplit(t, leftRangeID)
			c.waitForOpenEverywhere(t, sp.right.GetRangeId())

			// The split locks the whole range, so writes to either half fail.
			for _, key := range [][]byte{leftKeys[0], rightKeys[0]} {
				require.Error(t, c.tryWrite(t, key, "while-prepared", 3*time.Second), "key %q", key)
			}

			sp.finish(t, c.ctx, op)

			// The rejected writes changed nothing.
			for _, key := range [][]byte{leftKeys[0], rightKeys[0]} {
				got, err := c.read(t, key)
				require.NoError(t, err)
				require.Equal(t, "before", got, "key %q", key)
			}

			// The rejected writes succeed when retried.
			c.mustWrite(t, leftKeys[0], "after")
			c.mustWrite(t, rightKeys[0], "after")

			if op == rfpb.FinalizeOperation_COMMIT {
				// A request built for A before the split can't change B's data.
				err := c.propose(t, leftRangeID, sp.oldLeft, rbuilder.NewBatchBuilder().Add(c.setRequest(t, rightKeys[1], "stale")))
				require.Error(t, err)
				require.True(t, status.IsOutOfRangeError(err), "got %v", err)
				// Neither can a request to A with the current header.
				err = c.propose(t, leftRangeID, nil, rbuilder.NewBatchBuilder().Add(c.setRequest(t, rightKeys[1], "stale")))
				require.Error(t, err)
			} else {
				// Every node started B before the rollback. The janitor removes
				// B without touching the data A owns again.
				rightRangeID := sp.right.GetRangeId()
				ok := c.runJanitorUntil(func() bool {
					return !slices.ContainsFunc(c.stores, func(s *testutil.TestingStore) bool {
						return c.isOpen(s, rightRangeID)
					})
				})
				require.True(t, ok, "range %d is still open after the rollback", rightRangeID)
			}
			c.checkInvariants(t)
		})
	}
}

// TestOldSnapshotDeliveredAfterSplit delivers a snapshot of A taken before
// the split commits to a node where B has newer writes. The snapshot is
// legal for that node's A, which hasn't applied the split commit.
func TestOldSnapshotDeliveredAfterSplit(t *testing.T) {
	// B starts on node N through the split's prepare hook. N's A then falls
	// behind and is sent a snapshot taken between prepare and commit.
	t.Run("prepare_hook", func(t *testing.T) {
		t.Skip(skipOldSnapshot)
		c := newSplitCluster(t)
		rightKeys := c.newKeys(t, false, 3)
		c.mustWriteAll(t, c.newKeys(t, true, 3), "before")
		c.mustWriteAll(t, rightKeys, "before")

		n := c.follower(t, leftRangeID)
		sp := c.prepareSplit(t, leftRangeID)
		require.Eventually(t, func() bool { return c.isOpen(n, sp.right.GetRangeId()) }, settleTimeout, 50*time.Millisecond)

		nReplicaID := c.stopReplica(t, n, leftRangeID)
		c.compactLog(t, leftRangeID)
		gate := blockSnapshots(t, leftRangeID)
		c.restartReplica(t, n, leftRangeID, nReplicaID)
		gate.waitStarted(t)

		sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
		c.mustWriteAll(t, rightKeys, "after")
		// N's B has been running since prepare, so it applies the new writes.
		require.Eventually(t, func() bool { return hasLocalValues(t, n, rightKeys, "after") }, settleTimeout, 100*time.Millisecond)

		gate.Release()
		c.checkInvariants(t)
	})

	// N's A misses the split while it waits for a snapshot taken before
	// prepare. The janitor may start B on N in the meantime.
	t.Run("janitor", func(t *testing.T) {
		t.Skip(skipOldSnapshot)
		c := newSplitCluster(t)
		rightKeys := c.newKeys(t, false, 3)
		c.mustWriteAll(t, c.newKeys(t, true, 3), "before")
		c.mustWriteAll(t, rightKeys, "before")

		n := c.follower(t, leftRangeID)
		nReplicaID := c.stopReplica(t, n, leftRangeID)
		c.compactLog(t, leftRangeID)
		gate := blockSnapshots(t, leftRangeID)
		c.restartReplica(t, n, leftRangeID, nReplicaID)
		gate.waitStarted(t)

		sp := c.prepareSplit(t, leftRangeID)
		sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
		c.mustWriteAll(t, rightKeys, "after")

		c.runJanitor()
		started := waitUpTo(15*time.Second, func() bool {
			return c.isOpen(n, sp.right.GetRangeId()) && hasLocalValues(t, n, rightKeys, "after")
		})
		t.Logf("B started on N with the new writes before the old snapshot arrived: %t", started)

		gate.Release()
		c.checkInvariants(t)
	})
}

// TestMissedSplit stops node N's replica of A for the whole split. N's store
// keeps running, so the janitor can start B on N before N's A catches up.
// N's A catches up by replaying its log or through a snapshot taken after the
// split.
func TestMissedSplit(t *testing.T) {
	for _, tc := range []struct {
		name string
		// keepLeftLog keeps the entries N's A missed, so N's A replays them
		// instead of receiving a snapshot.
		keepLeftLog bool
		// keepRightLog keeps B's log, so a new replica of B replays it
		// instead of receiving a snapshot.
		keepRightLog bool
		// overwrite writes new values through B to some of the keys written
		// before the split.
		overwrite bool
		// janitorFirst runs the janitor before N's A restarts.
		janitorFirst bool
		// skip is why the case is skipped, if it is.
		skip string
	}{
		{name: "replay/janitor_first", keepLeftLog: true, janitorFirst: true},
		{name: "replay/janitor_after", keepLeftLog: true},
		{name: "replay/overwrite/janitor_first", keepLeftLog: true, overwrite: true, janitorFirst: true, skip: skipLogReplay},
		{name: "replay/overwrite/janitor_after", keepLeftLog: true, overwrite: true},
		// Fails only if N's A stopped before applying its last committed
		// entries.
		{name: "snapshot/overwrite/janitor_first", overwrite: true, janitorFirst: true, skip: skipLogReplay},
		{name: "snapshot/overwrite/janitor_after", overwrite: true},
		{name: "snapshot/keep_right_log/janitor_first", keepRightLog: true, overwrite: true, janitorFirst: true, skip: skipInheritedData},
		{name: "snapshot/keep_right_log/janitor_after", keepRightLog: true, overwrite: true, skip: skipInheritedData},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.skip != "" {
				t.Skip(tc.skip)
			}
			c := newSplitCluster(t)
			skipPostCommitHooks(t, func(nhid string, rangeID uint64, hook *rfpb.PostCommitHook) bool {
				if !isSnapshotHook(hook) {
					return false
				}
				if rangeID == leftRangeID {
					return tc.keepLeftLog
				}
				return tc.keepRightLog
			})
			earlyLeft, earlyRight := c.newKeys(t, true, 3), c.newKeys(t, false, 3)
			c.mustWriteAll(t, earlyLeft, "early")
			c.mustWriteAll(t, earlyRight, "early")

			n := c.follower(t, leftRangeID)
			nReplicaID := c.stopReplica(t, n, leftRangeID)

			// N misses these writes and the split.
			lateLeft, lateRight := c.newKeys(t, true, 3), c.newKeys(t, false, 3)
			c.mustWriteAll(t, lateLeft, "late")
			c.mustWriteAll(t, lateRight, "late")
			// Nothing writes these again, so B's log never has them. N's B can
			// only get them from the data it inherits.
			c.mustWriteAll(t, c.newKeys(t, false, 3), "late")
			sp := c.prepareSplit(t, leftRangeID)
			sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
			if !tc.keepLeftLog {
				c.compactLog(t, leftRangeID)
			}
			if !tc.keepRightLog {
				c.compactLog(t, sp.right.GetRangeId())
			}

			newRight := c.newKeys(t, false, 3)
			c.mustWriteAll(t, c.newKeys(t, true, 3), "post")
			c.mustWriteAll(t, newRight, "post")
			if tc.overwrite {
				c.mustWriteAll(t, earlyRight, "overwritten")
				c.mustWriteAll(t, lateRight, "overwritten")
			}

			if tc.janitorFirst {
				c.runJanitor()
				started := waitUpTo(15*time.Second, func() bool {
					return c.isOpen(n, sp.right.GetRangeId()) && hasLocalValues(t, n, newRight, "post")
				})
				t.Logf("B started on N before N's A restarted: %t", started)
			}

			c.restartReplica(t, n, leftRangeID, nReplicaID)
			require.Eventually(t, func() bool {
				rd := n.GetRange(leftRangeID)
				return rd != nil && bytes.Equal(rd.GetEnd(), c.splitKey)
			}, settleTimeout, 100*time.Millisecond, "N's A didn't apply the split")
			c.runJanitor()
			c.checkInvariants(t)
		})
	}
}

// TestRestartDuringSplit restarts node N at points in the split where
// in-memory work is lost.
func TestRestartDuringSplit(t *testing.T) {
	// N applies prepare, but crashes before its hook starts B.
	t.Run("before_prepare_hook", func(t *testing.T) {
		c := newSplitCluster(t)
		c.mustWriteAll(t, c.newKeys(t, true, 3), "before")
		c.mustWriteAll(t, c.newKeys(t, false, 3), "before")

		n := c.follower(t, leftRangeID)
		restore := skipPostCommitHooks(t, func(nhid string, rangeID uint64, hook *rfpb.PostCommitHook) bool {
			return nhid == n.NHID() && hook.GetStartShard() != nil
		})
		sp := c.prepareSplit(t, leftRangeID)
		// N must apply the prepare, with its hook skipped, before it stops.
		c.waitForCatchUp(t, n, leftRangeID)
		require.False(t, c.isOpen(n, sp.right.GetRangeId()))
		c.stopStore(t, n)
		restore()
		c.restartStore(t, n)

		sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
		c.mustWriteAll(t, c.newKeys(t, false, 3), "after")
		c.runJanitor()
		c.checkInvariants(t)
	})

	// N restarts after B starts, and the split finishes while N is down.
	for _, op := range []rfpb.FinalizeOperation{rfpb.FinalizeOperation_COMMIT, rfpb.FinalizeOperation_ROLLBACK} {
		t.Run("after_child_start/"+strings.ToLower(op.String()), func(t *testing.T) {
			c := newSplitCluster(t)
			c.mustWriteAll(t, c.newKeys(t, true, 3), "before")
			c.mustWriteAll(t, c.newKeys(t, false, 3), "before")

			n := c.follower(t, leftRangeID)
			sp := c.prepareSplit(t, leftRangeID)
			c.waitForOpenEverywhere(t, sp.right.GetRangeId())
			c.stopStore(t, n)
			sp.finish(t, c.ctx, op)
			c.mustWriteAll(t, c.newKeys(t, true, 3), "after")
			c.mustWriteAll(t, c.newKeys(t, false, 3), "after")
			c.restartStore(t, n)

			if op == rfpb.FinalizeOperation_ROLLBACK {
				rightRangeID := sp.right.GetRangeId()
				ok := c.runJanitorUntil(func() bool {
					return !slices.ContainsFunc(c.stores, func(s *testutil.TestingStore) bool {
						return c.isOpen(s, rightRangeID)
					})
				})
				require.True(t, ok, "range %d is still open after the rollback", rightRangeID)
			}
			c.runJanitor()
			c.checkInvariants(t)
		})
	}

	// Every node applies the commit but crashes before its snapshot hook runs,
	// so the logs of A and B aren't compacted. N restarts afterwards.
	t.Run("before_commit_hooks", func(t *testing.T) {
		c := newSplitCluster(t)
		skipPostCommitHooks(t, func(nhid string, rangeID uint64, hook *rfpb.PostCommitHook) bool {
			return isSnapshotHook(hook)
		})
		c.mustWriteAll(t, c.newKeys(t, true, 3), "before")
		c.mustWriteAll(t, c.newKeys(t, false, 3), "before")

		n := c.follower(t, leftRangeID)
		sp := c.prepareSplit(t, leftRangeID)
		sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
		c.stopStore(t, n)
		c.mustWriteAll(t, c.newKeys(t, true, 3), "after")
		c.mustWriteAll(t, c.newKeys(t, false, 3), "after")
		c.restartStore(t, n)
		c.runJanitor()
		c.checkInvariants(t)
	})
}

// finalizeStatement finalizes statement i of the split with op.
func (c *splitCluster) finalizeStatement(t testing.TB, sp *phasedSplit, i int, op rfpb.FinalizeOperation) {
	t.Helper()
	txnProto := sp.record.GetTxnRequest()
	stmt := txnProto.GetStatements()[i]
	err := sp.coordinator.FinalizeStatementForTest(c.ctx, txnProto.GetTransactionId(), op, stmt)
	require.NoError(t, err, "failed to finalize statement %d (range %d)", i, stmt.GetRange().GetRangeId())
}

// waitForTxnRecovery advances the clock until the stores' own txn recovery
// finishes the split's txn and deletes its record.
func (c *splitCluster) waitForTxnRecovery(t testing.TB, sp *phasedSplit) {
	t.Helper()
	txnID := sp.record.GetTxnRequest().GetTransactionId()
	done := func() bool {
		records, err := sp.coordinator.FetchTxnRecords(c.ctx, true /*=includeLive*/)
		if err != nil {
			return false
		}
		return !slices.ContainsFunc(records, func(r *rfpb.TxnRecord) bool {
			return bytes.Equal(r.GetTxnRequest().GetTransactionId(), txnID)
		})
	}
	for range 10 {
		c.clock.Advance(16 * time.Second)
		if waitUpTo(5*time.Second, done) {
			return
		}
	}
	require.FailNow(t, "txn recovery didn't finish the split")
}

func replicaOn(rd *rfpb.RangeDescriptor, s *testutil.TestingStore) *rfpb.ReplicaDescriptor {
	for _, r := range rd.GetReplicas() {
		if r.GetNhid() == s.NHID() {
			return r
		}
	}
	return nil
}

// moveLeadership tries to move rangeID's leadership and lease to s, and
// reports whether s got the lease.
func (c *splitCluster) moveLeadership(t testing.TB, rangeID uint64, s *testutil.TestingStore) bool {
	return waitUpTo(settleTimeout, func() bool {
		if s.HaveLease(c.ctx, rangeID) {
			return true
		}
		leaseholder := c.leaseholder(t, rangeID)
		target := replicaOn(leaseholder.GetRange(rangeID), s)
		if target == nil {
			return false
		}
		_, _ = leaseholder.TransferLeadership(c.ctx, &rfpb.TransferLeadershipRequest{
			RangeId:         rangeID,
			TargetReplicaId: target.GetReplicaId(),
		})
		time.Sleep(500 * time.Millisecond)
		return s.HaveLease(c.ctx, rangeID)
	})
}

// removeReplica removes s's replica of rangeID from the range and deletes its
// data from s, the way a replica move does.
func (c *splitCluster) removeReplica(t testing.TB, rangeID uint64, s *testutil.TestingStore) {
	t.Helper()
	var rd *rfpb.RangeDescriptor
	var replicaID uint64
	var lastErr error
	if target := replicaOn(c.leaseholder(t, rangeID).GetRange(rangeID), s); target != nil {
		replicaID = target.GetReplicaId()
	}
	require.NotZero(t, replicaID, "%s has no replica of range %d", s.NHID(), rangeID)
	ok := waitUpTo(settleTimeout, func() bool {
		leaseholder := c.leaseholder(t, rangeID)
		current := leaseholder.GetRange(rangeID)
		// An earlier attempt may have marked the replica as removed and then
		// failed. Retrying with the current descriptor finishes the removal.
		rsp, err := leaseholder.RemoveReplica(c.ctx, &rfpb.RemoveReplicaRequest{Range: current, ReplicaId: replicaID})
		lastErr = err
		rd = rsp.GetRange()
		if rd == nil {
			rd = current
		}
		return err == nil
	})
	require.True(t, ok, "failed to remove c%dn%d: %v", rangeID, replicaID, lastErr)
	_, err := s.RemoveData(c.ctx, &rfpb.RemoveDataRequest{ReplicaId: replicaID, Range: rd})
	require.NoError(t, err)
}

// addReplica tries once to add a replica of rangeID on s.
func (c *splitCluster) addReplica(t testing.TB, rangeID uint64, s *testutil.TestingStore, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(c.ctx, timeout)
	defer cancel()
	leaseholder := c.leaseholder(t, rangeID)
	_, err := leaseholder.AddReplica(ctx, &rfpb.AddReplicaRequest{
		Range: leaseholder.GetRange(rangeID),
		Node: &rfpb.NodeDescriptor{
			Nhid:        s.NHID(),
			RaftAddress: s.RaftAddress,
			GrpcAddress: s.GRPCAddress,
		},
	})
	return err
}

// TestRequestsToWrongRangeAfterSplit sends requests for B's keys to A after
// the split. None of them may change B's data, whether they carry A's old
// descriptor (built before the split) or its current one. Deletes are covered
// by TestDeleteOutOfRange in the replica package.
func TestRequestsToWrongRangeAfterSplit(t *testing.T) {
	c := newSplitCluster(t)
	rightKeys := c.newKeys(t, false, 4)
	c.mustWriteAll(t, rightKeys, "before")
	sp := c.prepareSplit(t, leftRangeID)
	sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)

	requests := map[string]func(t testing.TB, key []byte) *rbuilder.BatchBuilder{
		"set": func(t testing.TB, key []byte) *rbuilder.BatchBuilder {
			return rbuilder.NewBatchBuilder().Add(c.setRequest(t, key, "wrong-range"))
		},
		"update_atime": func(t testing.TB, key []byte) *rbuilder.BatchBuilder {
			return rbuilder.NewBatchBuilder().Add(&rfpb.UpdateAtimeRequest{Key: key, AccessTimeUsec: time.Now().UnixMicro()})
		},
	}
	i := 0
	for _, descriptor := range []string{"old_descriptor", "current_descriptor"} {
		for name, request := range requests {
			// Each case uses its own key.
			key := rightKeys[i]
			i++
			t.Run(descriptor+"/"+name, func(t *testing.T) {
				rd := sp.oldLeft
				if descriptor == "current_descriptor" {
					rd = nil
				}
				// The request may fail or succeed; only its effect on B
				// matters.
				err := c.propose(t, leftRangeID, rd, request(t, key))
				t.Logf("%s with %s returned %v", name, descriptor, err)
				// The read goes to B's leaseholder. Wait until A applied the
				// request on every node.
				for _, s := range c.stores {
					c.waitForCatchUp(t, s, leftRangeID)
				}
				got, err := c.read(t, key)
				require.NoError(t, err, "B's record is gone")
				require.Equal(t, "before", got)
			})
		}
	}
	c.checkInvariants(t)
}

// TestPartialSplitFinalize stops the coordinator after it finalizes only some
// of the split's statements (in order: A, B, meta). The stores' own txn
// recovery must finish the split without losing data.
func TestPartialSplitFinalize(t *testing.T) {
	for _, tc := range []struct {
		name      string
		finalized int
	}{
		{name: "left_committed", finalized: 1},
		{name: "left_and_right_committed", finalized: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newSplitCluster(t)
			c.mustWriteAll(t, c.newKeys(t, true, 3), "before")
			c.mustWriteAll(t, c.newKeys(t, false, 3), "before")

			sp := c.prepareSplit(t, leftRangeID)
			// Record the decision, then finalize only some of the statements.
			sp.decide(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
			for i := range tc.finalized {
				c.finalizeStatement(t, sp, i, rfpb.FinalizeOperation_COMMIT)
			}

			c.waitForTxnRecovery(t, sp)
			c.mustWriteAll(t, c.newKeys(t, true, 3), "after")
			c.mustWriteAll(t, c.newKeys(t, false, 3), "after")
			c.checkInvariants(t)
		})
	}
}

// TestSnapshotsRecoverConcurrently pauses N's A halfway through installing a
// snapshot of A taken before the split, while B starts and recovers on N.
func TestSnapshotsRecoverConcurrently(t *testing.T) {
	for _, tc := range []struct {
		name string
		// pauseRight also pauses N's B halfway through a snapshot of B.
		pauseRight bool
		// releaseRightFirst lets N's B finish recovering before N's A.
		releaseRightFirst bool
		// skip is why the case is skipped, if it is.
		skip string
	}{
		{name: "right_starts_during_left_recovery", skip: skipOldSnapshot},
		{name: "both_recover/left_finishes_first", pauseRight: true},
		{name: "both_recover/right_finishes_first", pauseRight: true, releaseRightFirst: true, skip: skipOldSnapshot},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.skip != "" {
				t.Skip(tc.skip)
			}
			c := newSplitCluster(t)
			rightKeys := c.newKeys(t, false, 3)
			c.mustWriteAll(t, c.newKeys(t, true, 3), "before")
			c.mustWriteAll(t, rightKeys, "before")

			n := c.follower(t, leftRangeID)
			nReplicaID := c.stopReplica(t, n, leftRangeID)
			c.compactLog(t, leftRangeID)
			recoveries := blockRecoveries(t, n)
			leftGate := recoveries.block(leftRangeID)
			c.restartReplica(t, n, leftRangeID, nReplicaID)
			leftGate.waitStarted(t)

			sp := c.prepareSplit(t, leftRangeID)
			rightGate := &snapshotGate{started: make(chan struct{}), release: make(chan struct{})}
			if tc.pauseRight {
				rightGate = recoveries.block(sp.right.GetRangeId())
			}
			sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
			c.compactLog(t, sp.right.GetRangeId())
			c.mustWriteAll(t, rightKeys, "after")

			c.runJanitor()
			if tc.pauseRight {
				paused := waitUpTo(15*time.Second, rightGate.hasStarted)
				t.Logf("N's B paused in recovery: %t", paused)
			} else {
				started := waitUpTo(15*time.Second, func() bool { return hasLocalValues(t, n, rightKeys, "after") })
				t.Logf("N's B applied the new writes while N's A was recovering: %t", started)
			}

			if tc.releaseRightFirst {
				rightGate.Release()
				time.Sleep(time.Second)
			}
			leftGate.Release()
			time.Sleep(time.Second)
			rightGate.Release()
			c.checkInvariants(t)
		})
	}
}

// TestInterruptedSnapshotRecovery stops N while its A is halfway through
// installing a snapshot, after the old data is cleared. The janitor also runs.
// The partial install must not become authoritative.
func TestInterruptedSnapshotRecovery(t *testing.T) {
	c := newSplitCluster(t)
	c.mustWriteAll(t, c.newKeys(t, true, 3), "early")
	c.mustWriteAll(t, c.newKeys(t, false, 3), "early")

	n := c.follower(t, leftRangeID)
	nReplicaID := c.stopReplica(t, n, leftRangeID)
	c.mustWriteAll(t, c.newKeys(t, true, 3), "late")
	c.mustWriteAll(t, c.newKeys(t, false, 3), "late")
	sp := c.prepareSplit(t, leftRangeID)
	sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
	c.compactLog(t, leftRangeID)

	gate := blockRecoveries(t, n).block(leftRangeID)
	c.restartReplica(t, n, leftRangeID, nReplicaID)
	gate.waitStarted(t)
	c.runJanitor()

	// Stopping N closes the recovery's quit channel, which ends the pause.
	c.stopStore(t, n)
	gate.Release()
	c.restartStore(t, n)
	c.runJanitor()
	c.checkInvariants(t)
}

// TestIncompleteRightRangeLeads gives B on N authority while N's B may be
// missing data it inherited from A: B's log was never compacted, so a B
// started by the janitor replays only B's own writes. Reads through N must
// still return the inherited data, and snapshots N sends must not copy a hole
// to other replicas.
func TestIncompleteRightRangeLeads(t *testing.T) {
	t.Skip(skipInheritedData)
	c := newSplitCluster(t)
	skipPostCommitHooks(t, func(nhid string, rangeID uint64, hook *rfpb.PostCommitHook) bool {
		return isSnapshotHook(hook) && rangeID != leftRangeID
	})
	c.mustWriteAll(t, c.newKeys(t, false, 3), "early")

	n := c.follower(t, leftRangeID)
	nReplicaID := c.stopReplica(t, n, leftRangeID)
	// Only A's log and N's missed writes have these.
	c.mustWriteAll(t, c.newKeys(t, false, 3), "late")
	sp := c.prepareSplit(t, leftRangeID)
	sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
	c.compactLog(t, leftRangeID)
	rightRangeID := sp.right.GetRangeId()

	c.runJanitor()
	c.restartReplica(t, n, leftRangeID, nReplicaID)
	require.Eventually(t, func() bool {
		rd := n.GetRange(leftRangeID)
		return rd != nil && bytes.Equal(rd.GetEnd(), c.splitKey)
	}, settleTimeout, 100*time.Millisecond, "N's A didn't apply the split")
	c.runJanitor()

	moved := c.moveLeadership(t, rightRangeID, n)
	t.Logf("N got B's lease: %t", moved)
	c.requireAcknowledgedWrites(t)

	if moved {
		// Make another replica of B rebuild itself from N's snapshot.
		other := c.follower(t, rightRangeID)
		otherReplicaID := c.stopReplica(t, other, rightRangeID)
		c.compactLog(t, rightRangeID)
		c.restartReplica(t, other, rightRangeID, otherReplicaID)
	}
	c.checkInvariants(t)
}

// TestAddReplicaWhileLeftRangeBehind adds a replica of B to N while N's A
// still covers B's span with its pre-split descriptor. The add must
// eventually succeed without losing data.
func TestAddReplicaWhileLeftRangeBehind(t *testing.T) {
	c := newSplitCluster(t)
	c.mustWriteAll(t, c.newKeys(t, true, 3), "early")
	c.mustWriteAll(t, c.newKeys(t, false, 3), "early")

	n := c.follower(t, leftRangeID)
	nReplicaID := c.stopReplica(t, n, leftRangeID)
	c.mustWriteAll(t, c.newKeys(t, false, 3), "late")
	sp := c.prepareSplit(t, leftRangeID)
	sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
	rightRangeID := sp.right.GetRangeId()
	// N's replica of B never started. Take it out of B so it can be added
	// back.
	c.removeReplica(t, rightRangeID, n)
	c.mustWriteAll(t, c.newKeys(t, false, 3), "after")

	// N's A restarts and waits for a snapshot, so it's open with its
	// pre-split descriptor.
	c.compactLog(t, leftRangeID)
	gate := blockSnapshots(t, leftRangeID)
	c.restartReplica(t, n, leftRangeID, nReplicaID)
	gate.waitStarted(t)

	err := c.addReplica(t, rightRangeID, n, 15*time.Second)
	t.Logf("Adding B to N while N's A is behind returned %v", err)

	gate.Release()
	ok := waitUpTo(2*settleTimeout, func() bool {
		for _, rd := range c.rangesFromMeta(t) {
			if rd.GetRangeId() != rightRangeID {
				continue
			}
			if replicaOn(rd, n) != nil {
				return true
			}
			// An earlier attempt may still be adding N.
			if slices.ContainsFunc(rd.GetStaging(), func(r *rfpb.ReplicaDescriptor) bool { return r.GetNhid() == n.NHID() }) {
				return false
			}
		}
		err = c.addReplica(t, rightRangeID, n, 30*time.Second)
		return false
	})
	require.True(t, ok, "B was never added to N: %v", err)
	c.checkInvariants(t)
}

// TestRemoveStaleLeftReplica removes N's A, which missed the split, from A
// while N may run B. Removing N's A deletes data from N and drops N's A from
// the store, which must not affect B.
func TestRemoveStaleLeftReplica(t *testing.T) {
	for _, tc := range []struct {
		name string
		// openStale restarts N's A before the removal. It stays open with its
		// pre-split descriptor because its snapshot is held back. If N's A
		// stopped before applying its last committed entries, it applies
		// them on restart, over B's newer data. Whether any are left is
		// timing-dependent.
		openStale bool
		// skip is why the case is skipped, if it is.
		skip string
	}{
		{name: "stopped"},
		{name: "open_with_stale_descriptor", openStale: true, skip: skipLogReplay},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.skip != "" {
				t.Skip(tc.skip)
			}
			c := newSplitCluster(t)
			rightKeys := c.newKeys(t, false, 3)
			c.mustWriteAll(t, c.newKeys(t, true, 3), "early")
			c.mustWriteAll(t, rightKeys, "early")

			n := c.follower(t, leftRangeID)
			nReplicaID := c.stopReplica(t, n, leftRangeID)
			c.mustWriteAll(t, c.newKeys(t, true, 3), "late")
			sp := c.prepareSplit(t, leftRangeID)
			sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
			c.mustWriteAll(t, rightKeys, "after")

			c.runJanitor()
			started := waitUpTo(15*time.Second, func() bool { return hasLocalValues(t, n, rightKeys, "after") })
			t.Logf("B started on N before N's A was removed: %t", started)

			var gate *snapshotGate
			if tc.openStale {
				c.compactLog(t, leftRangeID)
				gate = blockSnapshots(t, leftRangeID)
				c.restartReplica(t, n, leftRangeID, nReplicaID)
				gate.waitStarted(t)
			}

			c.removeReplica(t, leftRangeID, n)
			if gate != nil {
				gate.Release()
			}
			c.runJanitor()
			require.Eventually(t, func() bool { return c.isOpen(n, sp.right.GetRangeId()) }, settleTimeout, 100*time.Millisecond)
			c.checkInvariants(t)
		})
	}
}

// TestSplitCommitNeedsLaggingReplica commits a split when the only quorum for
// A includes a replica that needs a snapshot taken while the split is
// prepared. Snapshot recovery must not wait on the split it is needed for.
func TestSplitCommitNeedsLaggingReplica(t *testing.T) {
	c := newSplitCluster(t)
	c.mustWriteAll(t, c.newKeys(t, true, 3), "before")
	c.mustWriteAll(t, c.newKeys(t, false, 3), "before")

	leaseholder := c.leaseholder(t, leftRangeID)
	n := c.follower(t, leftRangeID)
	var x *testutil.TestingStore
	for _, s := range c.stores {
		if s != leaseholder && s != n {
			x = s
		}
	}

	sp := c.prepareSplit(t, leftRangeID)
	c.waitForOpenEverywhere(t, sp.right.GetRangeId())
	nReplicaID := c.stopReplica(t, n, leftRangeID)
	c.compactLog(t, leftRangeID)
	// Stop X before N's A restarts. Then A's only quorum is the leaseholder
	// and N, so the commit can't apply until N installs a snapshot taken
	// while the split is prepared.
	c.stopStore(t, x)
	c.restartReplica(t, n, leftRangeID, nReplicaID)

	ctx, cancel := context.WithTimeout(c.ctx, 2*time.Minute)
	defer cancel()
	sp.finish(t, ctx, rfpb.FinalizeOperation_COMMIT)

	c.restartStore(t, x)
	c.runJanitor()
	c.checkInvariants(t)
}

// TestBlockedSnapshotDoesNotBlockOtherRanges keeps a snapshot of A stuck
// while N's replica of the meta range also needs a snapshot. The meta range
// must still catch up.
func TestBlockedSnapshotDoesNotBlockOtherRanges(t *testing.T) {
	c := newSplitCluster(t)
	c.mustWriteAll(t, c.newKeys(t, true, 3), "before")

	n := c.follower(t, leftRangeID)
	if n.HaveLease(c.ctx, constants.MetaRangeID) {
		require.True(t, c.moveLeadership(t, constants.MetaRangeID, c.leaseholder(t, leftRangeID)))
	}
	nLeftReplicaID := c.stopReplica(t, n, leftRangeID)
	c.compactLog(t, leftRangeID)
	gate := blockSnapshots(t, leftRangeID)
	c.restartReplica(t, n, leftRangeID, nLeftReplicaID)
	gate.waitStarted(t)

	nMetaReplicaID := c.stopReplica(t, n, constants.MetaRangeID)
	c.compactLog(t, constants.MetaRangeID)
	c.restartReplica(t, n, constants.MetaRangeID, nMetaReplicaID)
	c.waitForCatchUp(t, n, constants.MetaRangeID)

	gate.Release()
	c.checkInvariants(t)
}

// TestAbandonedSplit leaves a split prepared and never records a decision,
// as if the coordinator died, while a replica of A needs a snapshot. The
// stores' txn recovery rolls the split back, and the replica catches up.
func TestAbandonedSplit(t *testing.T) {
	c := newSplitCluster(t)
	c.mustWriteAll(t, c.newKeys(t, true, 3), "before")
	c.mustWriteAll(t, c.newKeys(t, false, 3), "before")

	sp := c.prepareSplit(t, leftRangeID)
	c.waitForOpenEverywhere(t, sp.right.GetRangeId())
	n := c.follower(t, leftRangeID)
	nReplicaID := c.stopReplica(t, n, leftRangeID)
	c.compactLog(t, leftRangeID)
	c.restartReplica(t, n, leftRangeID, nReplicaID)

	c.waitForTxnRecovery(t, sp)
	rightRangeID := sp.right.GetRangeId()
	ok := c.runJanitorUntil(func() bool {
		return !slices.ContainsFunc(c.stores, func(s *testutil.TestingStore) bool {
			return c.isOpen(s, rightRangeID)
		})
	})
	require.True(t, ok, "range %d is still open after the rollback", rightRangeID)
	c.waitForCatchUp(t, n, leftRangeID)
	c.mustWriteAll(t, c.newKeys(t, false, 3), "after")
	c.checkInvariants(t)
}

// TestRepeatedSplits splits A into A and B, then B into B and C, while N's A
// misses both splits.
func TestRepeatedSplits(t *testing.T) {
	// N's A is sent a snapshot taken before the first split, and it arrives
	// after B and C have newer writes.
	t.Run("old_snapshot", func(t *testing.T) {
		t.Skip(skipOldSnapshot)
		c := newSplitCluster(t)
		midKeys := c.newKeysWithPrefix(t, rightHashPrefix, 3)
		farKeys := c.newKeysWithPrefix(t, farRightHashPrefix, 3)
		c.mustWriteAll(t, midKeys, "before")
		c.mustWriteAll(t, farKeys, "before")

		n := c.follower(t, leftRangeID)
		nReplicaID := c.stopReplica(t, n, leftRangeID)
		c.compactLog(t, leftRangeID)
		gate := blockSnapshots(t, leftRangeID)
		c.restartReplica(t, n, leftRangeID, nReplicaID)
		gate.waitStarted(t)

		first := c.prepareSplit(t, leftRangeID)
		first.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
		second := c.prepareSplitAt(t, first.right.GetRangeId(), c.keyAt(t, secondSplitHashPrefix, 0))
		second.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
		c.mustWriteAll(t, midKeys, "after")
		c.mustWriteAll(t, farKeys, "after")

		c.runJanitor()
		started := waitUpTo(15*time.Second, func() bool { return hasLocalValues(t, n, farKeys, "after") })
		t.Logf("C started on N with the new writes before the old snapshot arrived: %t", started)
		gate.Release()
		c.checkInvariants(t)
	})

	// N's A replays both splits from its log after the janitor may have
	// started B and C on N.
	t.Run("replay", func(t *testing.T) {
		t.Skip(skipLogReplay)
		c := newSplitCluster(t)
		skipPostCommitHooks(t, func(nhid string, rangeID uint64, hook *rfpb.PostCommitHook) bool {
			return isSnapshotHook(hook) && rangeID == leftRangeID
		})
		farKeys := c.newKeysWithPrefix(t, farRightHashPrefix, 3)
		c.mustWriteAll(t, c.newKeysWithPrefix(t, rightHashPrefix, 3), "early")
		c.mustWriteAll(t, farKeys, "early")

		n := c.follower(t, leftRangeID)
		nReplicaID := c.stopReplica(t, n, leftRangeID)
		c.mustWriteAll(t, farKeys, "late")
		first := c.prepareSplit(t, leftRangeID)
		first.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
		second := c.prepareSplitAt(t, first.right.GetRangeId(), c.keyAt(t, secondSplitHashPrefix, 0))
		second.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
		c.mustWriteAll(t, farKeys, "overwritten")

		c.runJanitor()
		started := waitUpTo(15*time.Second, func() bool { return hasLocalValues(t, n, farKeys, "overwritten") })
		t.Logf("C started on N before N's A restarted: %t", started)
		c.restartReplica(t, n, leftRangeID, nReplicaID)
		require.Eventually(t, func() bool {
			rd := n.GetRange(leftRangeID)
			return rd != nil && bytes.Equal(rd.GetEnd(), c.splitKey)
		}, settleTimeout, 100*time.Millisecond, "N's A didn't apply the first split")
		c.runJanitor()
		c.checkInvariants(t)
	})
}

// TestSplitEdgeCases splits at unusual points.
func TestSplitEdgeCases(t *testing.T) {
	t.Run("empty_right_half", func(t *testing.T) {
		c := newSplitCluster(t)
		c.mustWriteAll(t, c.newKeys(t, true, 3), "before")
		c.mustWriteAll(t, c.newKeys(t, false, 3), "before")
		// No data sorts above this key.
		sp := c.prepareSplitAt(t, leftRangeID, c.keyAt(t, secondSplitHashPrefix, 0))
		sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
		c.checkInvariants(t)
	})

	t.Run("split_key_is_existing_key", func(t *testing.T) {
		c := newSplitCluster(t)
		c.mustWriteAll(t, c.newKeys(t, true, 3), "before")
		c.mustWrite(t, c.keyAt(t, splitHashPrefix, 0), "at-split-key")
		sp := c.prepareSplit(t, leftRangeID)
		sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
		c.mustWrite(t, c.splitKey, "after")
		c.checkInvariants(t)
	})

	t.Run("delete_before_prepare", func(t *testing.T) {
		c := newSplitCluster(t)
		rightKeys := c.newKeys(t, false, 3)
		c.mustWriteAll(t, rightKeys, "before")
		c.mustDelete(t, rightKeys[0])
		sp := c.prepareSplit(t, leftRangeID)
		sp.finish(t, c.ctx, rfpb.FinalizeOperation_COMMIT)
		c.checkInvariants(t)
	})
}
