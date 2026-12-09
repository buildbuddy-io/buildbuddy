package store_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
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

// A store must not wait for a removed replica at startup.
func TestReplicasInitDone_RemovedReplica(t *testing.T) {
	flags.Set(t, "cache.raft.zombie_node_scan_interval", 0)
	flags.Set(t, "cache.raft.enable_driver", false)
	flags.Set(t, "cache.raft.target_range_size_bytes", 0)
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStore(t, testutil.StoreOptions{})
	ctx := context.Background()
	stores := []*testutil.TestingStore{s1}
	sf.StartShard(t, ctx, stores...)
	testutil.WaitForRangeLease(t, ctx, stores, 2)

	replicaID := getReplica(t, s1, 2).ReplicaID()
	_, err := s1.RemoveData(ctx, &rfpb.RemoveDataRequest{RangeId: 2, ReplicaId: replicaID})
	require.NoError(t, err)
	// This fails, but leaves a record of the replica on disk.
	_, err = s1.StartShard(ctx, &rfpb.StartShardRequest{
		RangeId:       2,
		ReplicaId:     replicaID,
		InitialMember: map[uint64]string{replicaID: s1.NHID()},
	})
	require.ErrorContains(t, err, dragonboat.ErrReplicaRemoved.Error())
	require.True(t, s1.NodeHost().HasNodeInfo(2, replicaID))

	s1.Stop()
	sf.RecreateStore(t, s1)
	require.Eventually(t, s1.ReplicasInitDone, 30*time.Second, 10*time.Millisecond)
}

// A replica that restarts without its store can still get the range lease.
func TestRestartedReplicaAcquiresLease(t *testing.T) {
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

	leaseholder := testutil.GetStoreWithRangeLease(t, ctx, stores, 2)
	restarted := s1
	if leaseholder == s1 {
		restarted = s2
	}
	replicaID := getReplica(t, restarted, 2).ReplicaID()

	require.NoError(t, restarted.NodeHost().StopReplica(2, replicaID))
	// The replica closes in the background.
	require.Eventually(t, func() bool {
		_, err := restarted.GetReplica(2)
		return err != nil
	}, 30*time.Second, 10*time.Millisecond)
	_, err := restarted.StartShard(ctx, &rfpb.StartShardRequest{RangeId: 2, ReplicaId: replicaID})
	require.NoError(t, err)

	leader, err := leaseholder.GetReplica(2)
	require.NoError(t, err)
	lastAppliedIndex, err := leader.LastAppliedIndex()
	require.NoError(t, err)
	waitForReplicaToCatchUp(t, ctx, getReplica(t, restarted, 2), lastAppliedIndex)

	require.Eventually(t, func() bool {
		// Transfer requests can be dropped, so retry.
		_, err := leaseholder.TransferLeadership(ctx, &rfpb.TransferLeadershipRequest{
			RangeId:         2,
			TargetReplicaId: replicaID,
		})
		if err != nil {
			log.Infof("TransferLeadership failed: %s", err)
		}
		return restarted.HaveLease(ctx, 2)
	}, 30*time.Second, 500*time.Millisecond, "the restarted replica never got the lease")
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
