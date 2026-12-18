package testutil

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/bringup"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/client"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/config"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/constants"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/header"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/rbuilder"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/registry"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/replica"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/sender"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/store"
	"github.com/buildbuddy-io/buildbuddy/server/gossip"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/mockgcs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testdigest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testport"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_server"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/jonboulle/clockwork"
	"github.com/lni/dragonboat/v4"
	"github.com/lni/dragonboat/v4/raftio"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	_ "github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/logger"
	pebble "github.com/buildbuddy-io/buildbuddy/enterprise/server/util/pebblev2"
	rfpb "github.com/buildbuddy-io/buildbuddy/proto/raft"
	sgpb "github.com/buildbuddy-io/buildbuddy/proto/storage"
	guuid "github.com/google/uuid"
	dbcl "github.com/lni/dragonboat/v4/client"
	dbConfig "github.com/lni/dragonboat/v4/config"
	dbsm "github.com/lni/dragonboat/v4/statemachine"
	dbrd "github.com/lni/goutils/random"
)

func localAddr(t *testing.T) string {
	return fmt.Sprintf("127.0.0.1:%d", testport.FindFree(t))
}

type StoreFactory struct {
	rootDir     string
	gossipAddrs []string
	clock       clockwork.Clock
	session     *client.Session
	stores      []*TestingStore

	partitions []disk.Partition
}

func NewStoreFactory(t *testing.T) *StoreFactory {
	return NewStoreFactoryWithClock(t, clockwork.NewRealClock())
}

func NewStoreFactoryWithClock(t *testing.T, clock clockwork.Clock) *StoreFactory {
	rootDir := testfs.MakeTempDir(t)
	return newStoreFactory(t, rootDir, clock)
}

// NewStoreFactoryWithRootDir creates a StoreFactory that uses the
// given root directory for store data. Use t.TempDir() to write to
// /tmp instead of TEST_TMPDIR when disk space is limited.
func NewStoreFactoryWithRootDir(t *testing.T, rootDir string) *StoreFactory {
	return newStoreFactory(t, rootDir, clockwork.NewRealClock())
}

func newStoreFactory(t *testing.T, rootDir string, clock clockwork.Clock) *StoreFactory {
	fileDir := filepath.Join(rootDir, "files")
	err := disk.EnsureDirectoryExists(fileDir)
	require.NoError(t, err)
	session := client.NewSessionWithClock(clock)
	t.Cleanup(session.Close)
	sf := &StoreFactory{
		rootDir: rootDir,
		clock:   clock,
		session: session,
	}
	t.Cleanup(func() {
		sf.stopStores(t)
	})
	return sf
}

type nodeRegistryFactory func(nhid string, streamConnections uint64, v dbConfig.TargetValidator) (raftio.INodeRegistry, error)

func (nrf nodeRegistryFactory) Create(nhid string, streamConnections uint64, v dbConfig.TargetValidator) (raftio.INodeRegistry, error) {
	return nrf(nhid, streamConnections, v)
}

func (sf *StoreFactory) RecreateStore(t *testing.T, ts *TestingStore) {
	require.Nil(t, disk.EnsureDirectoryExists(ts.RootDir))

	// If the store was previously stopped, Stop() will have torn
	// down the gossip manager. Create a fresh one on the same
	// address so the node rejoins the cluster.
	if ts.closed {
		gm, err := gossip.NewWithArgs("name-"+ts.GossipAddress, ts.GossipAddress, sf.gossipAddrs)
		require.NoError(t, err)
		ts.gm = gm
		ts.closed = false
	}

	te := testenv.GetTestEnv(t)
	te.SetClock(sf.clock)

	partitions := sf.partitions
	if len(partitions) == 0 {
		partitions = []disk.Partition{
			{
				ID:           "default",
				MaxSizeBytes: int64(1_000_000_000), // 1G
			},
		}
	}

	nrf := nodeRegistryFactory(func(nhid string, streamConnections uint64, v dbConfig.TargetValidator) (raftio.INodeRegistry, error) {
		nhLog := log.NamedSubLogger(nhid)
		r := registry.NewDynamicNodeRegistry(ts.gm, streamConnections, v, nhLog)
		r.AddNode(nhid, ts.RaftAddress, ts.GRPCAddress)
		ts.Registry = r
		return r, nil
	})
	pebbleOptionsGetter := func(mc *pebble.MetricsCollector) *pebble.Options {
		opts := &pebble.Options{
			EventListener: &pebble.EventListener{
				WriteStallBegin: mc.WriteStallBegin,
				WriteStallEnd:   mc.WriteStallEnd,
				DiskSlow:        mc.DiskSlow,
			},
		}
		if ts.pebbleFS != nil {
			opts.FS = ts.pebbleFS
		}
		return opts
	}
	registryGetter := func() registry.NodeRegistry {
		return ts.Registry
	}
	mockGCS := mockgcs.New(sf.clock)
	fileStorer := filestore.New(filestore.WithGCSBlobstore(mockGCS, "app-name"))

	serverConfig := &config.ServerConfig{
		RootDir:           ts.RootDir,
		RaftAddr:          ts.RaftAddress,
		GRPCAddr:          ts.GRPCAddress,
		GRPCListeningAddr: ts.GRPCAddress,
		NHID:              ts.nhid,
		Partitions:        partitions,
		LogDBConfigType:   config.SmallMemLogDBConfigType,
		FileStorer:        fileStorer,
		GossipManager:     ts.gm,
	}
	if ts.wrapGossip != nil {
		serverConfig.GossipManager = ts.wrapGossip(ts.gm)
	}

	store, err := store.New(te, serverConfig,
		store.WithNodeRegistryFactory(nrf),
		store.WithPebbleOptsGetter(pebbleOptionsGetter),
		store.WithTestNodeHostConfig(),
		store.WithRegistryGetter(registryGetter),
		store.WithZone(ts.Zone),
		store.WithGRPCServerConfig(ts.GRPCServerConfig),
	)
	require.NoError(t, err)
	require.NotNil(t, store)
	store.Start()
	store.StartReplicaJanitor()
	ts.Store = store
	ts.leaser = store.LeaserForTest()
}

type StoreOptions struct {
	Zone             string
	GrpcServerConfig grpc_server.GRPCServerConfig

	// CrashablePebble lets Crash drop unsynced Pebble writes, preserving Raft logs.
	CrashablePebble bool

	// WrapGossip, if set, wraps the gossip service passed to the store. The
	// node registry still uses the unwrapped gossip manager because
	// RecreateStore installs its own node registry factory.
	WrapGossip func(interfaces.GossipService) interfaces.GossipService
}

// newCrashableFS syncs dir and its parents so they survive CrashClone.
func newCrashableFS(t testing.TB, dir string) *vfs.MemFS {
	fs := vfs.NewCrashableMem()
	require.NoError(t, fs.MkdirAll(dir, 0755))
	for {
		d, err := fs.OpenDir(dir)
		require.NoError(t, err)
		require.NoError(t, d.Sync())
		require.NoError(t, d.Close())
		parent := filepath.Dir(dir)
		if parent == dir {
			return fs
		}
		dir = parent
	}
}

func (sf *StoreFactory) NewStore(t *testing.T, opts StoreOptions) *TestingStore {
	nodeAddr := localAddr(t)
	gm, err := gossip.NewWithArgs("name-"+nodeAddr, nodeAddr, sf.gossipAddrs)
	require.NoError(t, err)
	sf.gossipAddrs = append(sf.gossipAddrs, nodeAddr)
	id, err := guuid.NewRandom()
	require.NoError(t, err)

	ts := &TestingStore{
		t:                t,
		gm:               gm,
		RaftAddress:      localAddr(t),
		GRPCAddress:      localAddr(t),
		GossipAddress:    nodeAddr,
		RootDir:          filepath.Join(sf.rootDir, fmt.Sprintf("store-%d", len(sf.gossipAddrs))),
		nhid:             id.String(),
		Zone:             opts.Zone,
		GRPCServerConfig: opts.GrpcServerConfig,
		wrapGossip:       opts.WrapGossip,
	}
	if opts.CrashablePebble {
		ts.pebbleFS = newCrashableFS(t, ts.RootDir)
	}
	sf.RecreateStore(t, ts)
	sf.stores = append(sf.stores, ts)
	return ts
}

// stopStores stops the stores that are still running. It stops them
// concurrently because stopping a store is mostly waiting.
//
// Serf warns "timeout waiting for leave broadcast" for the last store to
// leave gossip: by then the others have left, so it has no one to tell.
func (sf *StoreFactory) stopStores(t testing.TB) {
	var eg errgroup.Group
	for _, ts := range sf.stores {
		eg.Go(ts.stop)
	}
	require.NoError(t, eg.Wait())
}

func (sf *StoreFactory) NewStoreWithGRPCServerConfig(t *testing.T, grpcServerConfig grpc_server.GRPCServerConfig) *TestingStore {
	return sf.NewStore(t, StoreOptions{
		Zone:             "",
		GrpcServerConfig: grpcServerConfig,
	})
}

func (sf *StoreFactory) SetPartitions(partitions []disk.Partition) {
	sf.partitions = partitions
}

func MakeNodeGRPCAddressesMap(stores ...*TestingStore) map[string]string {
	res := make(map[string]string, len(stores))
	for _, s := range stores {
		res[s.NHID()] = s.GRPCAddress
	}
	return res
}

type TestingStore struct {
	t testing.TB
	*store.Store

	leaser pebble.Leaser
	nhid   string
	Zone   string

	gm               *gossip.GossipManager
	Registry         registry.NodeRegistry
	RootDir          string
	RaftAddress      string
	GRPCAddress      string
	GRPCServerConfig grpc_server.GRPCServerConfig
	GossipAddress    string
	closed           bool
	wrapGossip       func(interfaces.GossipService) interfaces.GossipService

	pebbleFS *vfs.MemFS
}

func (ts *TestingStore) DB() pebble.IPebbleDB {
	db, err := ts.leaser.DB()
	require.NoError(ts.t, err)
	ts.t.Cleanup(func() {
		db.Close()
	})
	return db
}

func (ts *TestingStore) NewReplica(rangeID, replicaID uint64) *replica.Replica {
	sm := ts.Store.ReplicaFactoryFn(rangeID, replicaID)
	return sm.(*replica.Replica)
}

func (ts *TestingStore) Stop() {
	require.NoError(ts.t, ts.stop())
}

func (ts *TestingStore) stop() error {
	if ts.closed {
		return nil
	}
	ctx, cancelFn := context.WithTimeout(context.Background(), time.Second)
	defer cancelFn()
	if err := ts.Store.Stop(ctx); err != nil {
		return err
	}
	if err := ts.gm.Leave(); err != nil {
		return err
	}
	if err := ts.gm.Shutdown(); err != nil {
		return err
	}
	ts.closed = true
	return nil
}

// Crash drops unsynced Pebble writes, ignoring shutdown syncs.
// Requires CrashablePebble; restart with StoreFactory.RecreateStore.
func (ts *TestingStore) Crash() {
	require.NotNil(ts.t, ts.pebbleFS, "Crash requires StoreOptions.CrashablePebble")
	// Clone before Stop so syncs during shutdown are not kept.
	crashedFS := ts.pebbleFS.CrashClone(vfs.CrashCloneCfg{})
	ts.Stop()
	ts.pebbleFS = crashedFS
}

func (sf *StoreFactory) StartShard(t *testing.T, ctx context.Context, stores ...*TestingStore) {
	require.Greater(t, len(stores), 0)
	err := bringup.InitializeShardsForMetaRange(ctx, sf.session, stores[0], MakeNodeGRPCAddressesMap(stores...))
	require.NoError(t, err)
	partition := disk.Partition{
		ID: constants.DefaultPartitionID,
	}
	err = bringup.InitializeShardsForPartition(ctx, stores[0], MakeNodeGRPCAddressesMap(stores...), partition)
	require.NoError(t, err)
}

func (sf *StoreFactory) InitializeShardsForMetaRange(t *testing.T, ctx context.Context, stores ...*TestingStore) {
	require.Greater(t, len(stores), 0)
	err := bringup.InitializeShardsForMetaRange(ctx, sf.session, stores[0], MakeNodeGRPCAddressesMap(stores...))
	require.NoError(t, err)
}

func (sf *StoreFactory) InitializeShardsForPartition(t *testing.T, ctx context.Context, partition disk.Partition, stores ...*TestingStore) {
	require.Greater(t, len(stores), 0)
	err := bringup.InitializeShardsForPartition(ctx, stores[0], MakeNodeGRPCAddressesMap(stores...), partition)
	require.NoError(t, err)
}

func GetStoreWithRangeLease(t testing.TB, ctx context.Context, stores []*TestingStore, rangeID uint64) *TestingStore {
	t.Helper()

	start := time.Now()
	for {
		for _, store := range stores {
			if store.HaveLease(ctx, rangeID) {
				return store
			}
		}
		time.Sleep(10 * time.Millisecond)
		if time.Since(start) > 60*time.Second {
			break
		}
	}

	require.Failf(t, "getStoreWithRangeLease failed", "No store found holding rangelease for range: %d", rangeID)
	return nil
}

func WaitForRangeLease(t testing.TB, ctx context.Context, stores []*TestingStore, rangeID uint64) {
	t.Helper()
	s := GetStoreWithRangeLease(t, ctx, stores, rangeID)
	log.Printf("%s got range lease for range: %d", s.NHID(), rangeID)
}

// TestingProposer can be used in the place of NodeHost.
type TestingProposer struct {
	t   testing.TB
	id  string
	r   *replica.Replica
	idx uint64
}

// SplitRange splits the given range, waits for the new range to be up on every
// store that has a replica of it, and returns the new range's ID. It writes
// records to the range's partition first, because an empty range cannot be
// split.
func SplitRange(t testing.TB, ctx context.Context, stores []*TestingStore, rangeID uint64) uint64 {
	s := GetStoreWithRangeLease(t, ctx, stores, rangeID)
	rd := s.GetRange(rangeID)
	for range 50 {
		WriteRecord(ctx, t, s, rd.GetPartitionId(), 1000)
	}
	req := &rfpb.SplitRangeRequest{
		Header: header.MakeLinearizableWithRangeValidation(rd, rd.GetReplicas()[0]),
		Range:  rd,
	}
	var right *rfpb.RangeDescriptor
	for right == nil {
		s = GetStoreWithRangeLease(t, ctx, stores, rangeID)
		rsp, err := s.SplitRange(ctx, req)
		if status.IsOutOfRangeError(err) && strings.HasPrefix(status.Message(err), constants.RangeLeaseInvalidMsg) {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		require.NoError(t, err)
		right = rsp.GetRight()
	}
	// A store that catches up on the split from a snapshot does not start the
	// new shard. The replica janitor would start it on its next scan; start it
	// here, so that the test does not depend on the janitor.
	initialMembers := make(map[uint64]string, len(right.GetReplicas()))
	for _, repl := range right.GetReplicas() {
		initialMembers[repl.GetReplicaId()] = repl.GetNhid()
	}
	var replicaStores []*TestingStore
	for _, repl := range right.GetReplicas() {
		for _, s := range stores {
			if s.NHID() != repl.GetNhid() {
				continue
			}
			_, err := s.StartShard(ctx, &rfpb.StartShardRequest{
				RangeId:       right.GetRangeId(),
				ReplicaId:     repl.GetReplicaId(),
				InitialMember: initialMembers,
			})
			if !status.IsAlreadyExistsError(err) {
				require.NoError(t, err)
			}
			replicaStores = append(replicaStores, s)
		}
	}
	require.Eventually(t, func() bool {
		for _, s := range replicaStores {
			if s.GetRange(right.GetRangeId()) == nil {
				return false
			}
		}
		return true
	}, 30*time.Second, 10*time.Millisecond, "range %d is not up on every store", right.GetRangeId())
	WaitForRangeLease(t, ctx, stores, right.GetRangeId())
	return right.GetRangeId()
}

func NewTestingProposer(t testing.TB, id string, r *replica.Replica) *TestingProposer {
	return &TestingProposer{
		t:  t,
		id: id,
		r:  r,
	}
}

func (tp *TestingProposer) ID() string {
	return tp.id
}

func (tp *TestingProposer) GetNoOPSession(rangeID uint64) *dbcl.Session {
	return dbcl.NewNoOPSession(rangeID, dbrd.LockGuardedRand)
}

func (tp *TestingProposer) makeEntry(cmd []byte) dbsm.Entry {
	tp.idx += 1
	return dbsm.Entry{Cmd: cmd, Index: tp.idx}
}

func (tp *TestingProposer) SyncPropose(ctx context.Context, session *dbcl.Session, cmd []byte) (dbsm.Result, error) {
	entries, err := tp.r.Update([]dbsm.Entry{tp.makeEntry(cmd)})
	if err != nil {
		return dbsm.Result{}, err
	}
	return entries[0].Result, nil
}

func (tp *TestingProposer) SyncRead(ctx context.Context, rangeID uint64, query any) (any, error) {
	return nil, status.UnimplementedError("not implemented in testingProposer")
}
func (tp *TestingProposer) ReadIndex(rangeID uint64, timeout time.Duration) (*dragonboat.RequestState, error) {
	return nil, status.UnimplementedError("not implemented in testingProposer")
}
func (tp *TestingProposer) ReadLocalNode(rs *dragonboat.RequestState, query any) (any, error) {
	return nil, status.UnimplementedError("not implemented in testingProposer")
}
func (tp *TestingProposer) StaleRead(rangeID uint64, query any) (any, error) {
	return nil, status.UnimplementedError("not implemented in testingProposer")
}

// FakeStore implements replica.IStore without real functionality.
type FakeStore struct{}

func (fs *FakeStore) UpdateRange(rd *rfpb.RangeDescriptor, r *replica.Replica) {}
func (fs *FakeStore) RemoveRange(rd *rfpb.RangeDescriptor, r *replica.Replica) {}
func (fs *FakeStore) Sender() *sender.Sender {
	return nil
}
func (fs *FakeStore) SnapshotCluster(ctx context.Context, rangeID uint64) error {
	return nil
}
func (fs *FakeStore) StartShard(ctx context.Context, req *rfpb.StartShardRequest) (*rfpb.StartShardResponse, error) {
	return nil, nil
}
func (fs *FakeStore) StartShardWithIngest(ctx context.Context, req *rfpb.StartShardRequest, sstPaths []string, atimeKeys [][]byte) (*rfpb.StartShardResponse, error) {
	return fs.StartShard(ctx, req)
}
func (fs *FakeStore) SSTTempDir() string {
	return ""
}
func (fs *FakeStore) NHID() string {
	return ""
}
func (fs *FakeStore) Zone() string {
	return ""
}

type TestingReplica struct {
	t testing.TB
	*replica.Replica
	leaser pebble.Leaser
}

func NewTestingReplica(t testing.TB, rangeID, replicaID uint64) *TestingReplica {
	rootDir := testfs.MakeTempDir(t)
	db, err := pebble.Open(rootDir, "test", &pebble.Options{})
	require.NoError(t, err)

	leaser := pebble.NewDBLeaser(db)
	t.Cleanup(func() {
		leaser.Close()
		db.Close()
	})

	store := &FakeStore{}
	return &TestingReplica{
		t:       t,
		Replica: replica.New(leaser, rangeID, replicaID, store, nil /*=usageUpdates=*/),
		leaser:  leaser,
	}
}

func NewTestingReplicaWithLeaser(t testing.TB, rangeID, replicaID uint64, leaser pebble.Leaser) *TestingReplica {
	store := &FakeStore{}
	return &TestingReplica{
		t:       t,
		Replica: replica.New(leaser, rangeID, replicaID, store, nil /*=usageUpdates=*/),
		leaser:  leaser,
	}
}

func (tr *TestingReplica) Leaser() pebble.Leaser {
	return tr.leaser
}

func (tr *TestingReplica) DB() pebble.IPebbleDB {
	db, err := tr.leaser.DB()
	require.NoError(tr.t, err)
	tr.t.Cleanup(func() {
		db.Close()
	})
	return db
}

// MetadataKey generates a pebble key for a FileRecord, matching the
// key format used by the metadata server.
func MetadataKey(t testing.TB, fr *sgpb.FileRecord) []byte {
	keyBytes, err := filestore.RaftKey(fr)
	require.NoError(t, err)
	return keyBytes
}

// WriteRecord writes a single file record to the store using the same
// format as the metadata server. Returns the FileRecord for later
// reads.
func WriteRecord(ctx context.Context, t testing.TB, ts *TestingStore, groupID string, sizeBytes int64) *sgpb.FileRecord {
	r, buf := testdigest.RandomCASResourceBuf(t, sizeBytes)
	fr := &sgpb.FileRecord{
		Isolation: &sgpb.Isolation{
			CacheType:   r.GetCacheType(),
			PartitionId: groupID,
			GroupId:     "GR123",
		},
		Digest:         r.GetDigest(),
		DigestFunction: r.GetDigestFunction(),
	}

	key := MetadataKey(t, fr)

	_, err := ts.APIClient().Get(ctx, ts.GRPCAddress)
	require.NoError(t, err)

	now := time.Now()
	md := &sgpb.FileMetadata{
		FileRecord: fr,
		StorageMetadata: &sgpb.StorageMetadata{
			InlineMetadata: &sgpb.StorageMetadata_InlineMetadata{
				Data:          buf,
				CreatedAtNsec: now.UnixNano(),
			},
		},
		StoredSizeBytes: int64(len(buf)),
		LastModifyUsec:  now.UnixMicro(),
		LastAccessUsec:  now.UnixMicro(),
	}
	writeReq, err := rbuilder.NewBatchBuilder().Add(&rfpb.SetRequest{
		Key:          key,
		FileMetadata: md,
	}).ToProto()
	require.NoError(t, err)
	writeRsp, err := ts.Sender().SyncPropose(ctx, key, writeReq)
	require.NoError(t, err)
	require.NoError(t, rbuilder.NewBatchResponseFromProto(writeRsp).AnyError())

	return fr
}
