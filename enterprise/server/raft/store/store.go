package store

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"maps"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/bringup"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/client"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/constants"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/driver"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/events"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/header"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/keys"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/leasekeeper"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/listener"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/nodeliveness"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/rangecache"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/rangelease"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/rbuilder"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/registry"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/replica"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/sender"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/txn"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/usagetracker"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/resources"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/canary"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_server"
	"github.com/buildbuddy-io/buildbuddy/server/util/kuberesolver"
	"github.com/buildbuddy-io/buildbuddy/server/util/lib/set"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/rangemap"
	"github.com/buildbuddy-io/buildbuddy/server/util/retry"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/statusz"
	"github.com/elastic/gosigar"
	"github.com/hashicorp/serf/serf"
	"github.com/jonboulle/clockwork"
	"github.com/lni/dragonboat/v4"
	"github.com/lni/dragonboat/v4/raftio"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	raftConfig "github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/config"
	pebble "github.com/buildbuddy-io/buildbuddy/enterprise/server/util/pebblev2"
	rfpb "github.com/buildbuddy-io/buildbuddy/proto/raft"
	rfspb "github.com/buildbuddy-io/buildbuddy/proto/raft_service"
	dbConfig "github.com/lni/dragonboat/v4/config"
	dbsm "github.com/lni/dragonboat/v4/statemachine"
)

var (
	zombieNodeScanInterval        = flag.Duration("cache.raft.zombie_node_scan_interval", 30*time.Second, "Check if one replica is a zombie every this often. 0 to disable.")
	replicaScanInterval           = flag.Duration("cache.raft.replica_scan_interval", 1*time.Minute, "The interval we wait to check if the replicas need to be queued for replication")
	clientSessionTTL              = flag.Duration("cache.raft.client_session_ttl", 24*time.Hour, "The duration we keep the sessions stored.")
	txnRollbackMarkerRetention    = flag.Duration("cache.raft.txn_rollback_marker_retention", 3*24*time.Hour, "How long participant-local txn rollback markers are retained before GC. Must exceed the longest possible coordinator lifetime so no late prepare can arrive after a marker is deleted. 0 disables marker GC.")
	enableDriver                  = flag.Bool("cache.raft.enable_driver", true, "If true, enable placement driver")
	enableTxnCleanup              = flag.Bool("cache.raft.enable_txn_cleanup", true, "If true, clean up stuck transactions periodically")
	enableRegistryPreload         = flag.Bool("cache.raft.enable_registry_preload", false, "If true, preload the registry on start-up")
	enableAutoRatchet             = flag.Bool("cache.raft.enable_auto_ratchet", true, "If true, automatically upgrade on-disk format to the version set by cache.raft.auto_ratchet_format_major_version.")
	autoRatchetFormatMajorVersion = flag.Uint64("cache.raft.auto_ratchet_format_major_version", uint64(pebble.FormatVirtualSSTables), "The pebble format major version to upgrade to when cache.raft.enable_auto_ratchet is set. The default, 16 (FormatVirtualSSTables), is the newest format pebble v1 can open. Upgrades cannot be undone, and versions above 16 prevent rolling back to a pebble v1 binary.")
	blockCacheSizeBytes           = flag.Int64("cache.raft.block_cache_size_bytes", 1e9, "How much ram to give the block cache")
	dragonboatBlockCacheSizeBytes = flag.Uint64("cache.raft.dragonboat_block_cache_size_bytes", 1e9, "How much ram to give the block cache in dragonboat")
)

const (
	deleteSessionsRateLimit = 1
	removeZombieRateLimit   = 1
	numReplicaStarter       = 50
	metricsRefreshPeriod    = 30 * time.Second
	minVoteBufferPeriod     = 5 * time.Second

	// listenerID for replicaStatusWaiter
	listenerID = "replicaStatusWaiter"
)

type Store struct {
	env                      environment.Env
	rootDir                  string
	grpcAddr                 string
	partitions               []disk.Partition
	partitionsAllInitialized bool

	nodeHost      *dragonboat.NodeHost
	gossipManager interfaces.GossipService
	sender        *sender.Sender
	registry      registry.NodeRegistry
	grpcServer    *grpc.Server
	apiClient     *client.APIClient
	liveness      *nodeliveness.Liveness
	// session is used for batches that arrive at gRPC Store.SyncPropose
	// without a pre-attached session. The txn Coordinator always pre-attaches
	// sessions, while generic multi-key write paths such as metadata Set/Delete
	// and metadata atime updates currently do not.
	session *client.Session
	// evictionSession is a dedicated session for eviction deletes. It gives
	// eviction its own (session ID, range ID) dedup namespace and, more
	// importantly, its own propose locker, so high-volume eviction does not
	// serialize against atime/metadata writes on the same range.
	evictionSession *client.Session
	// session for StartShard
	shardStarterSession *client.Session

	log log.Logger

	db     pebble.IPebbleDB
	leaser pebble.Leaser

	configuredClusters atomic.Int32

	rangeMu    sync.RWMutex
	openRanges map[uint64]*rfpb.RangeDescriptor
	rangeMap   *rangemap.RangeMap[*rfpb.RangeDescriptor]

	leaseKeeper *leasekeeper.LeaseKeeper
	replicas    sync.Map // map of uint64 rangeID -> *replica.Replica

	eventsMu       sync.Mutex
	events         chan events.Event
	eventListeners map[string]chan events.Event

	usages *usagetracker.Tracker

	metaRangeMu   sync.Mutex
	metaRangeData []byte

	eg       *errgroup.Group
	egCtx    context.Context
	egCancel context.CancelFunc

	updateTagsWorker *updateTagsWorker
	txnCoordinator   *txn.Coordinator

	driverQueue    *driver.Queue
	rangeGCWorker  *rangeGCWorker
	replicaJanitor *replicaJanitor

	clock clockwork.Clock

	replicaInitStatusWaiter *replicaStatusWaiter
	// existingReplicasStarted is closed once New finishes starting all
	// replicas already present on disk. StartShard waits on it so hooks
	// re-run during Open don't race with startup's StartOnDiskReplica loop.
	existingReplicasStarted chan struct{}

	oldMetrics       pebble.Metrics
	metricsCollector *pebble.MetricsCollector

	mu      sync.Mutex // protects stopped
	stopped bool

	pebbleFS    pebble.FS
	splitSSTDir string

	rangeOpMu    sync.Mutex
	rangeOpLocks map[uint64]*rangeOpLock

	maxSingleOpTimeout time.Duration

	zone string
}

type registryHolder struct {
	raftAddr string
	grpcAddr string
	g        interfaces.GossipService
	r        registry.NodeRegistry
}

// registryHolder implements NodeRegistryFactory. When nodeHost is created, it
// will call this method to create the registry and use it until nodehost close.
func (rc *registryHolder) Create(nhid string, streamConnections uint64, v dbConfig.TargetValidator) (raftio.INodeRegistry, error) {
	nhLog := log.NamedSubLogger(nhid)
	r := registry.NewDynamicNodeRegistry(rc.g, streamConnections, v, nhLog)
	if kuberesolver.RunningInKubernetes() {
		r.SetPodWatcherManager(kuberesolver.DefaultManager())
	}
	rc.r = r
	r.AddNode(nhid, rc.raftAddr, rc.grpcAddr)
	return r, nil
}

func getNodehostConfig(cfg *raftConfig.ServerConfig, raftListener *listener.RaftListener, nrf dbConfig.NodeRegistryFactory) dbConfig.NodeHostConfig {
	logDBConfig := raftConfig.GetLogDBConfig(cfg.LogDBConfigType)
	logDBConfig.KVLRUCacheSize = *dragonboatBlockCacheSizeBytes
	nhc := dbConfig.NodeHostConfig{
		DeploymentID:   cfg.DeploymentID,
		NodeHostID:     cfg.NHID,
		WALDir:         filepath.Join(cfg.RootDir, "wal"),
		NodeHostDir:    filepath.Join(cfg.RootDir, "nodehost"),
		RTTMillisecond: constants.RTTMillisecond,
		RaftAddress:    cfg.RaftAddr,
		Expert: dbConfig.ExpertConfig{
			NodeRegistryFactory: nrf,
			LogDB:               logDBConfig,
		},
		RaftEventListener:   raftListener,
		SystemEventListener: raftListener,
		EnableMetrics:       true,
	}
	return nhc
}

func getNodehostConfigForTest(cfg *raftConfig.ServerConfig, raftListener *listener.RaftListener, nrf dbConfig.NodeRegistryFactory) dbConfig.NodeHostConfig {
	nhc := getNodehostConfig(cfg, raftListener, nrf)

	nhc.RTTMillisecond = 1
	nhc.Expert.LogDB = dbConfig.GetSmallMemLogDBConfig()
	// Fewer Pebble instances speed up test startup.
	nhc.Expert.LogDB.Shards = 2
	nhc.EnableMetrics = false
	return nhc
}

func getPebbleOptions(mc *pebble.MetricsCollector) *pebble.Options {
	pebbleOpts := &pebble.Options{
		MemTableSize: 64 << 20, // 64 MB
		MaxOpenFiles: 2000,     // double the default
		EventListener: &pebble.EventListener{
			BackgroundError: mc.BackgroundError,
			WriteStallBegin: mc.WriteStallBegin,
			WriteStallEnd:   mc.WriteStallEnd,
			DiskSlow:        mc.DiskSlow,
		},
	}
	// Bloom filters let a lookup skip a table that does not have the key
	// without reading a data block. The other levels inherit this policy.
	// A Get does not use the last level's filters; only a prefix seek with
	// IterOptions.UseL6Filters does.
	pebbleOpts.Levels[0].FilterPolicy = pebble.BloomFilterPolicy(10)
	if *blockCacheSizeBytes > 0 {
		c := pebble.NewCache(*blockCacheSizeBytes)
		pebbleOpts.Cache = c
	}
	return pebbleOpts
}

type options struct {
	nodeRegistryFactory dbConfig.NodeRegistryFactory
	getNodehostConfigFn func(cfg *raftConfig.ServerConfig, raftListener *listener.RaftListener, nrf dbConfig.NodeRegistryFactory) dbConfig.NodeHostConfig
	getPebbleOptsFn     func(mc *pebble.MetricsCollector) *pebble.Options
	getRegistryFn       func() registry.NodeRegistry
	zone                string
	grpcServerConfig    grpc_server.GRPCServerConfig
}

type Option func(*options)

func WithTestNodeHostConfig() Option {
	return func(o *options) {
		o.getNodehostConfigFn = getNodehostConfigForTest
	}
}

func WithPebbleOptsGetter(getter func(mc *pebble.MetricsCollector) *pebble.Options) Option {
	return func(o *options) {
		o.getPebbleOptsFn = getter
	}
}

func WithNodeRegistryFactory(nrf dbConfig.NodeRegistryFactory) Option {
	return func(o *options) {
		o.nodeRegistryFactory = nrf
	}
}

func WithRegistryGetter(getter func() registry.NodeRegistry) Option {
	return func(o *options) {
		o.getRegistryFn = getter
	}
}

// Override the zone for this store. If not set or empty, defaults to
// resources.GetZone() or "local" if that returns empty.
func WithZone(zone string) Option {
	return func(o *options) {
		o.zone = zone
	}
}

func WithGRPCServerConfig(config grpc_server.GRPCServerConfig) Option {
	return func(o *options) {
		o.grpcServerConfig = config
	}
}

func New(env environment.Env, cfg *raftConfig.ServerConfig, opts ...Option) (*Store, error) {
	regHolder := &registryHolder{cfg.RaftAddr, cfg.GRPCAddr, cfg.GossipManager, nil}
	o := &options{
		nodeRegistryFactory: regHolder,
		getPebbleOptsFn:     getPebbleOptions,
		getNodehostConfigFn: getNodehostConfig,
	}
	o.getRegistryFn = func() registry.NodeRegistry {
		return regHolder.r
	}

	for _, opt := range opts {
		opt(o)
	}

	if !*enableDriver && raftConfig.TargetRangeSizeBytes() > 0 {
		return nil, status.FailedPreconditionError("misconfigured: enable_driver is false but target_range_size_bytes is set; splitting requires the driver to be enabled")
	}
	ratchetFormat := pebble.FormatMajorVersion(*autoRatchetFormatMajorVersion)
	if *enableAutoRatchet && (ratchetFormat < pebble.FormatMinSupported || ratchetFormat > pebble.FormatNewest) {
		return nil, status.InvalidArgumentErrorf("misconfigured: auto_ratchet_format_major_version %d is outside the supported range [%s, %s]", *autoRatchetFormatMajorVersion, pebble.FormatMinSupported, pebble.FormatNewest)
	}

	raftListener := listener.NewRaftListener()

	nhc := o.getNodehostConfigFn(cfg, raftListener, o.nodeRegistryFactory)

	nodeHost, err := dragonboat.NewNodeHost(nhc)
	if err != nil {
		return nil, err
	}

	nodeRegistry := o.getRegistryFn()
	apiClient := client.NewAPIClient(env, nodeHost.ID(), nodeRegistry)
	rangeCache := rangecache.New()
	sender := sender.New(rangeCache, apiClient)
	mc := &pebble.MetricsCollector{}
	pebbleOpts := o.getPebbleOptsFn(mc)
	if pebbleOpts.Cache != nil {
		defer pebbleOpts.Cache.Unref()
	}
	pebbleFS := pebbleOpts.FS
	if pebbleFS == nil {
		pebbleFS = pebble.DefaultFS
	}
	if *enableAutoRatchet {
		pebbleOpts.FormatMajorVersion = ratchetFormat
		// Peek requires RootDir to exist. Callers create it before New, and
		// dragonboat.NewNodeHost creates subdirectories under it.
		// Peek is only used for logging; pebble.Open reports real errors.
		if desc, err := pebble.Peek(cfg.RootDir, pebbleFS); err != nil {
			log.Warningf("Raft store: failed to read pebble format before open: %s", err)
		} else if desc.Exists && desc.FormatMajorVersion < pebbleOpts.FormatMajorVersion {
			log.Infof("Raft store: upgrading pebble format from %s to %s", desc.FormatMajorVersion, pebbleOpts.FormatMajorVersion)
		}
	}
	db, err := pebble.Open(cfg.RootDir, "raft_store", pebbleOpts)
	if err != nil {
		return nil, err
	}
	log.Infof("Raft store: pebble format major version is %s", db.FormatMajorVersion())
	leaser := pebble.NewDBLeaser(db)

	nodeLiveness := nodeliveness.New(env.GetServerContext(), nodeHost.ID(), sender)

	nhLog := log.NamedSubLogger(nodeHost.ID())
	eventsChan := make(chan events.Event, 1000)

	clock := env.GetClock()
	session := client.NewSessionWithClock(clock)
	evictionSession := client.NewSessionWithClock(clock)
	shardStarterSession := client.NewSessionWithClock(clock)
	lkSession := client.NewSessionWithClock(clock)

	zone := o.zone
	if zone == "" {
		zone = resources.GetZone()
		if zone == "" {
			zone = "local"
		}
	}
	splitSSTDir := pebbleFS.PathJoin(cfg.RootDir, "split_sst_tmp")
	if err := pebbleFS.RemoveAll(splitSSTDir); err != nil {
		return nil, status.WrapErrorf(err, "failed to clear split SST temp dir %q", splitSSTDir)
	}
	if err := pebbleFS.MkdirAll(splitSSTDir, 0o755); err != nil {
		return nil, status.WrapErrorf(err, "failed to create split SST temp dir %q", splitSSTDir)
	}

	s := &Store{
		env:                 env,
		rootDir:             cfg.RootDir,
		pebbleFS:            pebbleFS,
		splitSSTDir:         splitSSTDir,
		rangeOpLocks:        make(map[uint64]*rangeOpLock),
		grpcAddr:            cfg.GRPCAddr,
		zone:                zone,
		nodeHost:            nodeHost,
		partitions:          cfg.Partitions,
		gossipManager:       cfg.GossipManager,
		sender:              sender,
		registry:            nodeRegistry,
		apiClient:           apiClient,
		liveness:            nodeLiveness,
		session:             session,
		evictionSession:     evictionSession,
		shardStarterSession: shardStarterSession,
		log:                 nhLog,

		rangeMu:    sync.RWMutex{},
		openRanges: make(map[uint64]*rfpb.RangeDescriptor),
		rangeMap:   rangemap.New[*rfpb.RangeDescriptor](),

		leaseKeeper: leasekeeper.New(nodeHost, zone, nhLog, nodeLiveness, raftListener, eventsChan, lkSession),
		replicas:    sync.Map{},

		eventsMu:       sync.Mutex{},
		events:         eventsChan,
		eventListeners: make(map[string]chan events.Event),

		metaRangeMu:   sync.Mutex{},
		metaRangeData: make([]byte, 0),

		db:                      db,
		leaser:                  leaser,
		clock:                   clock,
		replicaInitStatusWaiter: newReplicaStatusWaiter(raftListener, nhLog),
		existingReplicasStarted: make(chan struct{}),
		metricsCollector:        mc,
		maxSingleOpTimeout:      raftConfig.SingleRaftOpTimeout(),
	}

	updateTagsWorker := &updateTagsWorker{
		store:          s,
		tasks:          make(chan *updateTagsTask, 2000),
		lastExecutedAt: time.Now(),
	}

	s.updateTagsWorker = updateTagsWorker

	txnCoordinator := txn.NewCoordinator(s, apiClient, clock)
	s.txnCoordinator = txnCoordinator

	usages, err := usagetracker.New(s.sender, s.leaser, cfg.GossipManager, s.NodeDescriptor(), cfg.Partitions, clock, cfg.FileStorer, s.localPartitionReplicas, s.hasLocalReplica, s.replicaInitStatusWaiter.ReadyCh())

	if *enableDriver {
		s.driverQueue = driver.NewQueue(s, s.sender, cfg.GossipManager, nhLog, apiClient, clock, env.GetExperimentFlagProvider())
	}
	s.rangeGCWorker = newRangeGCWorker(clock, s, *clientSessionTTL, *txnRollbackMarkerRetention)
	s.replicaJanitor = newReplicaJanitor(clock, s, *zombieNodeScanInterval)

	if err != nil {
		return nil, err
	}
	s.usages = usages

	if err := s.sweepOrphanedReplicas(); err != nil {
		return nil, err
	}

	grpcOptions := grpc_server.CommonGRPCServerOptionsWithConfig(s.env, o.grpcServerConfig)
	s.grpcServer = grpc.NewServer(grpcOptions...)
	if grpc_server.ReflectionEnabled() {
		reflection.Register(s.grpcServer)
	}
	grpc_server.Metrics().InitializeMetrics(s.grpcServer)
	rfspb.RegisterApiServer(s.grpcServer, s)

	lis, err := net.Listen("tcp", cfg.GRPCListeningAddr)
	if err != nil {
		return nil, err
	}
	go func() {
		log.Debugf("Store started to serve on listener %s", s.grpcAddr)
		s.grpcServer.Serve(lis)
	}()

	// Start the leaseKeeper before we rejoin configured clusters, otherwise,
	// StartOnDiskReplica can be blocked when the the buffered leaderChangeListener channel is full.
	s.leaseKeeper.Start()

	ctx, cancelFunc := context.WithCancel(context.Background())
	s.egCancel = cancelFunc

	eg, gctx := errgroup.WithContext(ctx)
	s.eg = eg
	s.egCtx = gctx
	// The worker uses egCtx, so start it after that is set.
	s.updateTagsWorker.Start()
	eg.Go(func() error {
		s.queryForMetarange(gctx)
		return nil
	})
	eg.Go(func() error {
		s.replicaInitStatusWaiter.Start(gctx)
		return nil
	})
	nodeHostInfo := nodeHost.GetNodeHostInfo(dragonboat.NodeHostInfoOption{})

	egStarter := &errgroup.Group{}
	egStarter.SetLimit(numReplicaStarter)
	numReplicas := len(nodeHostInfo.LogInfo)
	for i, logInfo := range nodeHostInfo.LogInfo {
		if !nodeHost.HasNodeInfo(logInfo.ShardID, logInfo.ReplicaID) {
			// Skip nodes not on this machine.
			continue
		}
		egStarter.Go(func() error {
			start := time.Now()
			s.log.Infof("Replica c%dn%d is active. (%d/%d)", logInfo.ShardID, logInfo.ReplicaID, i+1, numReplicas)
			rc := raftConfig.GetRaftConfig(logInfo.ShardID, logInfo.ReplicaID)
			s.replicaInitStatusWaiter.MarkStarted(logInfo.ShardID, logInfo.ReplicaID)
			if err := nodeHost.StartOnDiskReplica(nil, false /*=join*/, s.ReplicaFactoryFn, rc); err != nil {
				if errors.Is(err, dragonboat.ErrReplicaRemoved) {
					s.log.Debugf("Replica c%dn%d was removed in the past, skipping.", logInfo.ShardID, logInfo.ReplicaID)
					s.replicaInitStatusWaiter.StopWaiting(logInfo.ShardID, logInfo.ReplicaID)
					return nil
				}
				return status.InternalErrorf("failed to start c%dn%d: %w", logInfo.ShardID, logInfo.ReplicaID, err)
			}
			s.configuredClusters.Add(1)
			s.log.Infof("Recreated c%dn%d in %s. (%d/%d)", logInfo.ShardID, logInfo.ReplicaID, time.Since(start), i+1, numReplicas)
			return nil
		})
	}

	err = egStarter.Wait()
	if err == nil {
		s.replicaInitStatusWaiter.MarkAllScheduled()
	}
	close(s.existingReplicasStarted)

	ctx = context.Background()
	if *enableRegistryPreload {
		s.log.Debug("Start to preloadRegistry")
		err := s.preloadRegistry(ctx)
		if err != nil {
			s.log.Debugf("preloadRegistry failed: %s", err)
		}
		s.log.Debug("preloadRegistry finished")
	}
	if err != nil {
		return nil, err
	}

	s.gossipManager.AddListener(s)
	statusz.AddSection("raft_store", "Store", s)

	// Whenever we bring up a brand new store with no ranges, we need to inform
	// other stores about its existence using store_usage tag, in order to make
	// it a potentia replication target.
	updateTagsWorker.Enqueue()

	return s, nil
}

func (s *Store) preloadRegistry(ctx context.Context) error {
	localMember := s.gossipManager.LocalMember()
	members := s.gossipManager.Members()

	eg := &errgroup.Group{}
	for _, m := range members {
		if m.Status != serf.StatusAlive {
			continue
		}
		if m.Name == localMember.Name {
			continue
		}
		addr, ok := m.Tags[constants.GRPCAddressTag]
		if !ok {
			s.log.Warningf("not pre-load registry from member %s, because grpc address tag doesn't exist", m.Addr.String())
			continue
		}
		eg.Go(func() error {
			c, err := s.apiClient.Get(ctx, addr)
			if err != nil {
				s.log.Errorf("preloadRegistry: unable to get client for addr (%q): %s", addr, err)
				return nil
			}
			rsp, err := c.GetRegistry(ctx, &rfpb.GetRegistryRequest{})
			if err != nil {
				s.log.Errorf("preloadRegistry: unable to get registry from addr (%q): %s", addr, err)
				return nil
			}
			for _, conn := range rsp.GetConnections() {
				if conn.GetNhid() == "" {
					s.log.Warningf("preloadRegistry ignoring malformed connection: %+v", conn)
					continue
				}
				s.registry.AddNode(conn.GetNhid(), conn.GetRaftAddress(), conn.GetGrpcAddress())
			}
			return nil
		})
	}

	return eg.Wait()
}

func (s *Store) getMetaRangeBuf() []byte {
	s.metaRangeMu.Lock()
	defer s.metaRangeMu.Unlock()
	if len(s.metaRangeData) == 0 {
		return nil
	}
	buf := make([]byte, len(s.metaRangeData))
	copy(buf, s.metaRangeData)
	return buf
}

func (s *Store) setMetaRangeBuf(buf []byte) {
	if len(buf) == 0 {
		return
	}
	s.metaRangeMu.Lock()
	defer s.metaRangeMu.Unlock()
	new := &rfpb.RangeDescriptor{}
	if err := proto.Unmarshal(buf, new); err != nil {
		s.log.Errorf("Error unmarshaling new metarange data: %s", err)
		return
	}
	if len(s.metaRangeData) > 0 {
		// Compare existing to new -- only update if generation is greater.
		existing := &rfpb.RangeDescriptor{}
		if err := proto.Unmarshal(s.metaRangeData, existing); err != nil {
			s.log.Errorf("Error unmarshaling existing metarange data: %s", err)
			return
		}
		if new.GetGeneration() <= existing.GetGeneration() {
			return
		}
	}
	// Update the value
	s.metaRangeData = buf
	s.log.Infof("update meta range to generation %d", new.GetGeneration())
	s.sender.UpdateRange(new)
}

// queryForMetarange queries gossip for the meta range descriptor and retries
// with backoff until the meta range is set, either by a query response, a
// gossip user event, or a local meta range replica.
func (s *Store) queryForMetarange(ctx context.Context) {
	start := time.Now()
	r := retry.New(ctx, &retry.Options{
		InitialBackoff: 100 * time.Millisecond,
		MaxBackoff:     5 * time.Second,
		Multiplier:     2,
		MaxRetries:     math.MaxInt,
	})
	for r.Next() {
		if len(s.getMetaRangeBuf()) > 0 {
			s.log.Infof("Discovered metarange in %s", time.Since(start))
			return
		}
		found, err := s.queryForMetarangeOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			s.log.Warningf("Error querying for metarange: %s", err)
			continue
		}
		if found {
			s.log.Infof("Discovered metarange in %s", time.Since(start))
			return
		}
		if n := r.AttemptNumber(); n%10 == 0 {
			s.log.Infof("Still waiting for metarange after %d queries (%s)", n, time.Since(start))
		} else {
			s.log.Debugf("No metarange in gossip query response; retrying")
		}
	}
}

// queryForMetarangeOnce sends one gossip query for the meta range and
// returns true if a response set the meta range before the query timed out.
func (s *Store) queryForMetarangeOnce(ctx context.Context) (bool, error) {
	stream, err := s.gossipManager.Query(constants.MetaRangeTag, nil, nil)
	if err != nil {
		return false, err
	}
	defer stream.Close()
	for {
		select {
		case p, ok := <-stream.ResponseCh():
			if !ok {
				// The query timed out.
				return false, nil
			}
			if len(p.Payload) == 0 {
				continue
			}
			// setMetaRangeBuf ignores payloads that fail to unmarshal.
			s.setMetaRangeBuf(p.Payload)
			if len(s.getMetaRangeBuf()) > 0 {
				return true, nil
			}
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}
func (s *Store) GetRangeDebugInfo(ctx context.Context, req *rfpb.GetRangeDebugInfoRequest) (*rfpb.GetRangeDebugInfoResponse, error) {
	leaderID, term, valid, _ := s.nodeHost.GetLeaderID(req.GetRangeId())
	lastReplicaIDKey := keys.MakeKey(constants.LastReplicaIDKeyPrefix, []byte(fmt.Sprintf("%d", req.GetRangeId())))
	lastReplicaIDBytes, err := s.sender.DirectRead(ctx, lastReplicaIDKey)
	if err != nil {
		return nil, status.WrapErrorf(err, "failed to read last replica ID for range %d with key %q", req.GetRangeId(), lastReplicaIDKey)
	} else if len(lastReplicaIDBytes) != 8 {
		return nil, status.InternalErrorf("failed to read last replica ID for range %d with key %q: expected 8 bytes, got %d", req.GetRangeId(), lastReplicaIDKey, len(lastReplicaIDBytes))
	}
	rsp := &rfpb.GetRangeDebugInfoResponse{
		Nhid:            s.NHID(),
		RangeDescriptor: s.lookupRange(req.GetRangeId()),
		HasLease:        s.leaseKeeper.HaveLease(ctx, req.GetRangeId()),
		Leader: &rfpb.RaftLeaderInfo{
			LeaderId: leaderID,
			Term:     term,
			Valid:    valid,
		},
		LastReplicaId: bytesToUint64(lastReplicaIDBytes),
	}
	// Fetch the range descriptor from meta range to make sure it's the most-up-to-date.
	ranges, err := s.sender.LookupRangeDescriptorsByIDs(ctx, []uint64{req.GetRangeId()})
	if err != nil {
		s.log.Errorf("GetRangeDebugInfo failed to look up range descriptor from meta range: %s", err)
	} else if len(ranges) > 0 {
		rsp.RangeDescriptorInMetaRange = ranges[0]
	}
	membership, err := s.GetMembership(ctx, req.GetRangeId())
	if err != nil {
		return rsp, err
	}

	membershipRsp := &rfpb.RaftMembership{}
	for replicaID, addr := range membership.Nodes {
		membershipRsp.Voters = append(membershipRsp.Voters, &rfpb.ReplicaDescriptor{
			RangeId:   req.GetRangeId(),
			ReplicaId: replicaID,
			Nhid:      proto.String(addr),
		})
	}
	for replicaID, addr := range membership.NonVotings {
		membershipRsp.NonVoters = append(membershipRsp.NonVoters, &rfpb.ReplicaDescriptor{
			RangeId:   req.GetRangeId(),
			ReplicaId: replicaID,
			Nhid:      proto.String(addr),
		})
	}
	for replicaID, addr := range membership.Witnesses {
		membershipRsp.Witnesses = append(membershipRsp.Witnesses, &rfpb.ReplicaDescriptor{
			RangeId:   req.GetRangeId(),
			ReplicaId: replicaID,
			Nhid:      proto.String(addr),
		})
	}
	for replicaID := range membership.Removed {
		membershipRsp.Removed = append(membershipRsp.Removed, replicaID)
	}
	rsp.Membership = membershipRsp
	return rsp, nil
}

func (s *Store) AdminUpdateDescriptor(ctx context.Context, req *rfpb.AdminUpdateDescriptorRequest) (*rfpb.AdminUpdateDescriptorResponse, error) {
	if rangeChange := req.GetRangeDescriptorChange(); rangeChange != nil {
		oldDesc := rangeChange.GetOldDescriptor()
		newDesc := rangeChange.GetNewDescriptor()

		if oldDesc == nil || newDesc == nil {
			return nil, status.InvalidArgumentError("both old and new range descriptors must be provided")
		}

		if expected := oldDesc.GetGeneration() + 1; newDesc.GetGeneration() != expected {
			return nil, status.InvalidArgumentErrorf("the new generation should be %d, but is %d instead", expected, newDesc.GetGeneration())
		}

		err := s.UpdateRangeDescriptor(ctx, oldDesc, newDesc)
		if err != nil {
			return nil, status.WrapErrorf(err, "failed to update range descriptor")
		}
		return &rfpb.AdminUpdateDescriptorResponse{}, nil
	}

	if len(req.GetPartitionDescriptorChange()) == 0 {
		return &rfpb.AdminUpdateDescriptorResponse{}, nil
	}

	batch := rbuilder.NewBatchBuilder()
	for _, partitionChange := range req.GetPartitionDescriptorChange() {
		oldDesc := partitionChange.GetOldDescriptor()
		newDesc := partitionChange.GetNewDescriptor()

		if oldDesc == nil || newDesc == nil {
			return nil, status.InvalidArgumentError("both old and new partition descriptors must be provided")
		}

		if oldDesc.GetId() != newDesc.GetId() {
			return nil, status.InvalidArgumentError("both partition ID must be provided")
		}

		if expected := oldDesc.GetGeneration() + 1; newDesc.GetGeneration() != expected {
			return nil, status.InvalidArgumentErrorf("the new generation should be %d, but is %d instead", expected, newDesc.GetGeneration())
		}

		key := keys.MakeKey(constants.PartitionPrefix, []byte(oldDesc.GetId()))
		oldBuf, err := proto.Marshal(oldDesc)
		if err != nil {
			return nil, status.InternalErrorf("failed to marshal old partition descriptor: %w", err)
		}

		newBuf, err := proto.Marshal(newDesc)
		if err != nil {
			return nil, status.InternalErrorf("failed to marshal new partition descriptor: %w", err)
		}
		batch.Add(&rfpb.CASRequest{
			Kv: &rfpb.KV{
				Key:   key,
				Value: newBuf,
			},
			ExpectedValue: oldBuf,
		})
	}

	batchProto, err := batch.ToProto()
	if err != nil {
		return nil, err
	}
	rsp, err := s.sender.SyncPropose(ctx, constants.MetaRangePrefix, batchProto)
	if err != nil {
		return nil, err
	}
	batchResp := rbuilder.NewBatchResponseFromProto(rsp)
	err = batchResp.AnyError()
	return &rfpb.AdminUpdateDescriptorResponse{}, err
}

type keyValue struct {
	key   string
	value uint64
}

// getLocalSystemKeysInMetaRangeForDebug returns a slice of system keys and
// their values in the pebble db except for partition descriptors.
func (s *Store) getLastUsedIDsInMetaRangeForDebug() ([]keyValue, error) {
	db, err := s.leaser.DB()
	if err != nil {
		return nil, err
	}
	defer db.Close()
	start, end := keys.Range(keys.MakeKey(constants.LocalPrefix, []byte("c1n")))
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	})
	if err != nil {
		return nil, err
	}

	var res []keyValue
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if bytes.Contains(key, constants.LastReplicaIDKeyPrefix) || bytes.Contains(key, constants.LastRangeIDKey) {
			res = append(res, keyValue{
				key:   string(key),
				value: binary.LittleEndian.Uint64(iter.Value()),
			})
		}
	}
	return res, nil
}

func (s *Store) Statusz(ctx context.Context) string {
	var buf strings.Builder
	buf.WriteString("<pre>")
	buf.WriteString(s.liveness.String() + "\n")

	su := s.usage(ctx)
	buf.WriteString(fmt.Sprintf("%36s | Replicas: %4d | Leases: %7d | QPS (R): %5d | (W): %5d | Size: %d MB\n",
		su.GetNode().GetNhid(),
		su.GetReplicaCount(),
		su.GetLeaseCount(),
		su.GetReadQps(),
		su.GetRaftProposeQps(),
		su.GetTotalBytesUsed()/1e6,
	))

	replicas := make([]*replica.Replica, 0)
	s.replicas.Range(func(key, value any) bool {
		if r, ok := value.(*replica.Replica); ok {
			replicas = append(replicas, r)
		}
		return true
	})
	sort.Slice(replicas, func(i, j int) bool {
		return replicas[i].RangeID() < replicas[j].RangeID()
	})
	for _, r := range replicas {
		replicaName := fmt.Sprintf("  Shard: %5d   Replica: %5d", r.RangeID(), r.ReplicaID())
		readQPS, raftProposeQPS := r.QPS()
		haveLease := 0
		isLeader := 0
		if s.isLeader(r.RangeID(), r.ReplicaID()) {
			isLeader = 1
		}
		numStaging := 0
		numRemoving := 0
		if rd := s.lookupRange(r.RangeID()); rd != nil {
			if s.leaseKeeper.HaveLease(ctx, rd.GetRangeId()) {
				haveLease = 1
			}
			numStaging = len(rd.GetStaging())
			numRemoving = len(rd.GetRemoved())
		}

		buf.WriteString(fmt.Sprintf("%36s | Leader: %6d | HaveLease: %4d | QPS (R): %5d | (W): %5d | # Staging: %4d | # Removing: %4d | %s\n",
			replicaName,
			isLeader,
			haveLease,
			readQPS,
			raftProposeQPS,
			numStaging,
			numRemoving,
			s.replicaInitStatusWaiter.InitStatus(r.RangeID(), r.ReplicaID()),
		))
	}
	buf.WriteString(s.usages.Statusz(ctx))
	buf.WriteString("Partitions from meta range:\n")
	partitions, err := s.sender.FetchPartitionDescriptors(ctx)
	if err != nil {
		buf.WriteString(fmt.Sprintf("failed to fetch partition descriptors error: %s\n", err))
	} else {
		for _, p := range partitions {
			buf.WriteString(fmt.Sprintf("\t%s: %s\n", p.GetId(), p.GetState()))
		}
	}
	buf.WriteString("System Keys\n")
	sysKeys, err := s.getLastUsedIDsInMetaRangeForDebug()
	if err != nil {
		buf.WriteString(fmt.Sprintf("failed to fetch system keys: %s\n", err))
	} else if len(sysKeys) == 0 {
		buf.WriteString("no system keys found\n")
	} else {
		for _, entry := range sysKeys {
			buf.WriteString(fmt.Sprintf("\t%q: %d\n", entry.key, entry.value))
		}
	}
	buf.WriteString("</pre>")

	return buf.String()
}

func (s *Store) handleEvents(ctx context.Context) {
	for {
		select {
		case e := <-s.events:
			s.eventsMu.Lock()
			for id, ch := range s.eventListeners {
				select {
				case ch <- e:
					continue
				default:
					metrics.RaftStoreEventListenerDropped.With(prometheus.Labels{
						metrics.RaftListenerID: id,
						metrics.RaftEventType:  e.EventType().String(),
					}).Inc()
					s.log.Warningf("EventListener(%s) dropped event: %s", id, e)
				}
			}
			s.eventsMu.Unlock()
		case <-ctx.Done():
			return
		}
	}
}

func (s *Store) AddEventListener(id string) <-chan events.Event {
	s.eventsMu.Lock()
	defer s.eventsMu.Unlock()

	ch := make(chan events.Event, 1000)
	s.eventListeners[id] = ch
	return ch
}

// Start starts a new grpc server which exposes an API that can be used to manage
// ranges on this node.
func (s *Store) Start() error {
	s.usages.Start()
	if s.driverQueue != nil {
		s.driverQueue.Start()
	}
	s.eg.Go(func() error {
		s.handleEvents(s.egCtx)
		return nil
	})
	s.eg.Go(func() error {
		s.acquireNodeLiveness(s.egCtx)
		return nil
	})

	if targetRangeSizeBytes := raftConfig.TargetRangeSizeBytes(); targetRangeSizeBytes != 0 {
		s.eg.Go(func() error {
			s.checkIfReplicasNeedSplitting(s.egCtx, targetRangeSizeBytes, raftConfig.RangeSizeJitterFactor())
			return nil
		})
	}
	s.eg.Go(func() error {
		s.updateStoreUsageTag(s.egCtx)
		return nil
	})
	s.eg.Go(func() error {
		s.refreshMetrics(s.egCtx)
		return nil
	})
	if *enableTxnCleanup {
		s.eg.Go(func() error {
			s.txnCoordinator.Start(s.egCtx)
			return nil
		})
	}
	if scanInterval := *replicaScanInterval; scanInterval != 0 {
		s.eg.Go(func() error {
			s.scanReplicas(s.egCtx, scanInterval)
			return nil
		})
	}
	s.eg.Go(func() error {
		s.rangeGCWorker.Start(s.egCtx)
		return nil
	})
	s.eg.Go(func() error {
		s.setupPartitions(s.egCtx)
		return nil
	})
	return nil
}

// StartReplicaJanitor starts the replica janitor.
func (s *Store) StartReplicaJanitor() {
	s.eg.Go(func() error {
		s.replicaJanitor.Start(s.egCtx)
		return nil
	})
}

func (s *Store) Stop(ctx context.Context) error {
	s.log.Info("Store: started to shut down")
	s.mu.Lock()
	s.stopped = true
	s.mu.Unlock()

	now := time.Now()
	defer func() {
		s.log.Infof("Store: shutdown finished in %s", time.Since(now))
	}()
	if s.driverQueue != nil {
		s.driverQueue.Stop()
	}
	s.dropLeadershipForShutdown(ctx)
	voteBufferStart := time.Now()
	s.log.Info("Store: dropped leadership for shutdown")

	s.usages.Stop(ctx)
	if s.egCancel != nil {
		s.egCancel()
		// Liveness should be shutdown before leasekeeper; Otherwise,
		// liveness.ensureValidLease can keep sending requests to the store; and
		// the leasekeeper can keep queuing the lease instructions; and thus
		// leaseAgent.runloop unable to finish in time.
		s.liveness.Stop()
		s.leaseKeeper.Stop()
		s.eg.Wait()
		s.log.Info("Store: waitgroups finished")
	}
	s.updateTagsWorker.Stop()

	err := grpc_server.GRPCShutdown(ctx, s.grpcServer)
	if err != nil {
		return err
	}
	s.log.Info("Store: grpc server shutdown")

	elapsed := time.Since(voteBufferStart)

	if elapsed < minVoteBufferPeriod {
		//If not enough time passed since we dropped leadership, wait a bit to
		//allow this node to cast a vote in the new leader election.
		remaining := minVoteBufferPeriod - elapsed
		select {
		case <-time.After(remaining):
		case <-ctx.Done():
			log.Info("Context cancelled, skipping vote buffer wait")
		}
	}

	s.nodeHost.Close()
	s.log.Info("Store: nodehost closed")

	if err := s.db.Flush(); err != nil {
		return err
	}
	s.log.Info("Store: db flushed")

	// Wait for all active requests to be finished.
	s.leaser.Close()
	s.log.Info("Store: leaser closed")

	s.sender.Close()
	s.apiClient.Close()
	s.session.Close()
	s.evictionSession.Close()
	s.shardStarterSession.Close()

	return s.db.Close()
}

func (s *Store) lookupRange(rangeID uint64) *rfpb.RangeDescriptor {
	s.rangeMu.RLock()
	defer s.rangeMu.RUnlock()

	return s.openRanges[rangeID]
}

// findTargetReplicaIDForLeadershipTransfer finds a target replica ID to tranfer
// leader to. Returns 0 if no such replica is found.
func (s *Store) findTargetReplicaIDForLeadershipTransfer(ctx context.Context, rd *rfpb.RangeDescriptor, fromReplicaID uint64) uint64 {
	// Pick the first node in the map that isn't us. Map ordering is
	// random; which is a good thing, it means we're randomly picking
	// another node in the cluster and requesting they take the lead.
	targetReplicaID := uint64(0)
	backupReplicaID := uint64(0)
	for _, repl := range rd.GetReplicas() {
		if repl.GetReplicaId() == fromReplicaID {
			continue
		}
		if connReady, err := s.apiClient.HaveReadyConnections(ctx, repl); err != nil || !connReady {
			// During rollout, after a machine restarted, it takes some time
			// for the connections to that machine to be re-established. If
			// we move leader to such machines, it can cause
			// sender.SyncPropose to retry until the connections are
			// re-established. To prevent such scenerios, we don't want to
			// move leaders to such machines if possible.
			backupReplicaID = repl.GetReplicaId()
			continue
		}
		targetReplicaID = repl.GetReplicaId()
		break
	}

	if targetReplicaID == 0 {
		log.Debugf("cannot find a replica with ready connections to transfer leadership to for shard %d, choose a random replica: %d", rd.GetRangeId(), backupReplicaID)
		targetReplicaID = backupReplicaID
	}
	return targetReplicaID
}

// getNHIDToPodIndex builds a map from NHID to pod index using gossip members.
func (s *Store) getNHIDToPodIndex() map[string]int {
	members := s.gossipManager.Members()
	m := make(map[string]int, len(members))
	for _, member := range members {
		usageTag := member.Tags[constants.StoreUsageTag]
		if usageTag == "" {
			continue
		}
		usageBuf, err := base64.StdEncoding.DecodeString(usageTag)
		if err != nil {
			continue
		}
		usage := &rfpb.StoreUsage{}
		if err := proto.Unmarshal(usageBuf, usage); err != nil {
			continue
		}
		nhid := usage.GetNode().GetNhid()
		if nhid == "" {
			continue
		}
		pidStr := member.Tags[constants.PodIndexTag]
		if pidStr == "" {
			continue
		}
		pid, err := strconv.Atoi(pidStr)
		if err != nil {
			continue
		}
		m[nhid] = pid
	}
	return m
}

// pickLeaderTransferTarget picks exactly one replica to transfer leadership to
// for a shard that is shutting down. When pod-index information is available it
// prefers higher-index pods (already restarted and stable), then lower-index
// pods sorted farthest-first (so the adjacent pod, which is about to restart
// next, is tried last). Ready connections are preferred within each tier.
// Previously-attempted replicas are deprioritized to the end so retries
// cycle through the candidate list.
func (s *Store) pickLeaderTransferTarget(ctx context.Context, rd *rfpb.RangeDescriptor, fromReplicaID uint64, nhidToPodIndex map[string]int, attempted []uint64) uint64 {
	type candidate struct {
		repl     *rfpb.ReplicaDescriptor
		podIndex int
		known    bool // whether we have a pod index for this replica
	}

	attemptedSet := set.From(attempted...)

	myPodIndex, havePodIndex := 0, false
	var candidates, deprioritized []candidate
	for _, repl := range rd.GetReplicas() {
		idx, known := nhidToPodIndex[repl.GetNhid()]
		if repl.GetReplicaId() == fromReplicaID {
			myPodIndex, havePodIndex = idx, known
			continue
		}
		c := candidate{repl: repl, podIndex: idx, known: known}
		if attemptedSet.Contains(repl.GetReplicaId()) {
			deprioritized = append(deprioritized, c)
			continue
		}
		candidates = append(candidates, c)
	}

	if !havePodIndex {
		// No pod-index info: pick first with ready connection, else first overall.
		all := append(candidates, deprioritized...)
		var backupReplicaID uint64
		for _, c := range all {
			if ready, err := s.apiClient.HaveReadyConnections(ctx, c.repl); err == nil && ready {
				return c.repl.GetReplicaId()
			}
			if backupReplicaID == 0 {
				backupReplicaID = c.repl.GetReplicaId()
			}
		}
		return backupReplicaID
	}

	// Partition candidates into tiers.
	var higher, lower, unknown []candidate
	for _, c := range candidates {
		if !c.known {
			unknown = append(unknown, c)
			continue
		}
		if c.podIndex > myPodIndex {
			higher = append(higher, c)
		} else if c.podIndex < myPodIndex {
			lower = append(lower, c)
		}
		// Skip replicas with the same pod index.
	}

	// Sort higher ascending (prefer the next-higher pod).
	slices.SortFunc(higher, func(a, b candidate) int { return a.podIndex - b.podIndex })
	// Sort lower ascending (prefer the farthest lower pod — it's least
	// likely to restart soon, with adjacent pods naturally last).
	slices.SortFunc(lower, func(a, b candidate) int { return a.podIndex - b.podIndex })

	ordered := make([]candidate, 0, len(higher)+len(lower)+len(unknown)+len(deprioritized))
	ordered = append(ordered, higher...)
	ordered = append(ordered, lower...)
	ordered = append(ordered, unknown...)
	ordered = append(ordered, deprioritized...)

	var backupReplicaID uint64
	for _, c := range ordered {
		if ready, err := s.apiClient.HaveReadyConnections(ctx, c.repl); err == nil && ready {
			return c.repl.GetReplicaId()
		}
		if backupReplicaID == 0 {
			backupReplicaID = c.repl.GetReplicaId()
		}
	}
	return backupReplicaID
}

// tryDroppingLeadership tries to drop leadership, returns the number of
// remaining leaders and error. attempted tracks all previously-tried targets
// per shard so retries cycle through candidates.
func (s *Store) tryDroppingLeadership(ctx context.Context, nhidToPodIndex map[string]int, attempted map[uint64][]uint64) (int, error) {
	nodeHostInfo := s.nodeHost.GetNodeHostInfo(dragonboat.NodeHostInfoOption{
		SkipLogInfo: true,
	})
	if nodeHostInfo == nil {
		return 0, errors.New("missing nodehost info")
	}

	type result struct {
		shardID         uint64
		targetReplicaID uint64
	}
	var mu sync.Mutex
	var results []result

	eg := errgroup.Group{}
	remainingLeader := 0
	for _, clusterInfo := range nodeHostInfo.ShardInfoList {
		if clusterInfo.LeaderID != clusterInfo.ReplicaID || clusterInfo.Term == 0 {
			// skip if not the leader
			continue
		}

		remainingLeader++
		eg.Go(func() error {
			rd := s.GetRange(clusterInfo.ShardID)
			targetReplicaID := s.pickLeaderTransferTarget(ctx, rd, clusterInfo.ReplicaID, nhidToPodIndex, attempted[clusterInfo.ShardID])
			if targetReplicaID == 0 {
				log.Debugf("Drop leadership of shard %d: no suitable target found", clusterInfo.ShardID)
				return nil
			}
			mu.Lock()
			results = append(results, result{shardID: clusterInfo.ShardID, targetReplicaID: targetReplicaID})
			mu.Unlock()
			log.Debugf("Dropping leadership of shard %d: transferring from c%dn%d to c%dn%d", clusterInfo.ShardID, clusterInfo.ShardID, clusterInfo.ReplicaID, clusterInfo.ShardID, targetReplicaID)
			if err := s.nodeHost.RequestLeaderTransfer(clusterInfo.ShardID, targetReplicaID); err != nil {
				s.log.Warningf("Error transferring leadership of shard %d to replica %d: %s", clusterInfo.ShardID, targetReplicaID, err)
			}
			return nil
		})
	}
	err := eg.Wait()
	for _, r := range results {
		attempted[r.shardID] = append(attempted[r.shardID], r.targetReplicaID)
	}
	return remainingLeader, err
}

func (s *Store) dropLeadershipForShutdown(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	nhidToPodIndex := s.getNHIDToPodIndex()
	log.Debugf("Drop leadership: nhidToPodIndex=%v", nhidToPodIndex)

	attempted := make(map[uint64][]uint64)
	remainingLeaders := 0
	var err error

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Warningf("Timed out waiting for leadership transfer: %d leaders remaining", remainingLeaders)
			return
		case <-ticker.C:
			remainingLeaders, err = s.tryDroppingLeadership(ctx, nhidToPodIndex, attempted)
			if err != nil {
				log.Warningf("failed to drop leadership: %s", err)
				return
			}
			if remainingLeaders == 0 {
				log.Info("Successfully transferred all leaderships")
				return
			}
		}
	}
}

func (s *Store) GetRange(rangeID uint64) *rfpb.RangeDescriptor {
	rd := s.lookupRange(rangeID)
	if rd != nil && rangeID != constants.MetaRangeID && rd.GetPartitionId() == "" {
		alert.UnexpectedEvent("range_missing_partition_id", "range %d descriptor is missing partition_id (derivable as %q from start key)", rangeID, keys.PartitionIDFromRangeStart(rd.GetStart()))
	}
	return rd
}

// localPartitionReplicas returns the open local replicas belonging to
// partitionID.
func (s *Store) localPartitionReplicas(partitionID string) []usagetracker.LocalReplica {
	s.rangeMu.RLock()
	defer s.rangeMu.RUnlock()
	var res []usagetracker.LocalReplica
	for rangeID, rd := range s.openRanges {
		partID := rd.GetPartitionId()
		if partID == "" {
			partID = keys.PartitionIDFromRangeStart(rd.GetStart())
		}
		if partID != partitionID {
			continue
		}
		v, ok := s.replicas.Load(rangeID)
		if !ok {
			continue
		}
		res = append(res, usagetracker.LocalReplica{
			RangeID:   rangeID,
			ReplicaID: v.(*replica.Replica).ReplicaID(),
			Start:     rd.GetStart(),
			End:       rd.GetEnd(),
		})
	}
	return res
}

// hasLocalReplica reports whether this store hosts open replica (rangeID,
// replicaID) and whether its current descriptor contains logicalKey.
func (s *Store) hasLocalReplica(rangeID, replicaID uint64, logicalKey []byte) usagetracker.LocalReplicaStatus {
	v, ok := s.replicas.Load(rangeID)
	if !ok || v.(*replica.Replica).ReplicaID() != replicaID {
		return usagetracker.LocalReplicaNotOpen
	}
	s.rangeMu.RLock()
	rd := s.openRanges[rangeID]
	s.rangeMu.RUnlock()
	if rd == nil || rd.GetStart() == nil || rd.GetEnd() == nil {
		return usagetracker.LocalReplicaNotOpen
	}
	if bytes.Compare(logicalKey, rd.GetStart()) >= 0 && bytes.Compare(logicalKey, rd.GetEnd()) < 0 {
		return usagetracker.LocalReplicaPresent
	}
	return usagetracker.LocalReplicaKeyOutOfRange
}

func (s *Store) UpdateRange(rd *rfpb.RangeDescriptor, r *replica.Replica) {
	s.log.Debugf("Update range %d: [%q, %q) gen %d", rd.GetRangeId(), rd.GetStart(), rd.GetEnd(), rd.GetGeneration())
	_, loaded := s.replicas.LoadOrStore(rd.GetRangeId(), r)

	var err error
	added := false
	s.rangeMu.Lock()
	s.openRanges[rd.GetRangeId()] = rd

	if rd.GetStart() != nil && rd.GetEnd() != nil {
		checkFn := func(v *rfpb.RangeDescriptor) bool {
			return v.GetGeneration() < rd.GetGeneration()
		}
		added, err = s.rangeMap.AddAndRemoveOverlapping(rd.GetStart(), rd.GetEnd(), rd, checkFn)
		if !added {
			s.log.Debugf("UpdateRange: Ignoring rangeDescriptor %+v, because current has same or later generation", rd)
		}
	}
	s.rangeMu.Unlock()

	// MarkCompleted after publishing to openRanges so listeners woken by
	// ReadyCh (such as usagetracker's atimeIndexPass) always see this replica.
	s.replicaInitStatusWaiter.MarkCompleted(rd.GetRangeId(), r.ReplicaID())

	if err != nil {
		s.log.Warningf("failed to add range %d: [%q, %q) gen %d failed: %s", rd.GetRangeId(), rd.GetStart(), rd.GetEnd(), rd.GetGeneration(), err)
		return
	}

	if !loaded {
		metrics.RaftRanges.With(prometheus.Labels{
			metrics.RaftNodeHostIDLabel: s.nodeHost.ID(),
		}).Inc()
	}
	metrics.RaftRangeReplica.With(s.rangeMetricLabels(rd)).Set(1)

	if len(rd.GetReplicas()) == 0 {
		s.log.Debugf("range %d has no replicas (yet?)", rd.GetRangeId())
		return
	}

	if rd.GetStart() == nil || rd.GetEnd() == nil {
		s.log.Debugf("range %d has no bounds (yet?)", rd.GetRangeId())
		return
	}

	s.mu.Lock()
	stopped := s.stopped
	s.mu.Unlock()

	if stopped {
		return
	}

	if rangelease.ContainsMetaRange(rd) {
		// If we own the metarange, use gossip to notify other nodes
		// of that fact.
		buf, err := proto.Marshal(rd)
		if err != nil {
			s.log.Errorf("Error marshaling metarange descriptor: %s", err)
			return
		}
		go s.setMetaRangeBuf(buf)
		go s.gossipManager.SendUserEvent(constants.MetaRangeTag, buf /*coalesce=*/, false)
	}

	s.leaseKeeper.AddRange(rd, r)
	s.updateTagsWorker.Enqueue()
}

func (s *Store) RemoveRange(rd *rfpb.RangeDescriptor, r *replica.Replica) {
	s.log.Debugf("Removing range %d: [%q, %q) gen %d", rd.GetRangeId(), rd.GetStart(), rd.GetEnd(), rd.GetGeneration())
	s.replicas.Delete(rd.GetRangeId())

	s.rangeMu.Lock()
	delete(s.openRanges, rd.GetRangeId())
	if rd.GetStart() != nil && rd.GetEnd() != nil {
		s.rangeMap.Remove(rd.GetStart(), rd.GetEnd())
	}
	s.rangeMu.Unlock()

	metrics.RaftRanges.With(prometheus.Labels{
		metrics.RaftNodeHostIDLabel: s.nodeHost.ID(),
	}).Dec()
	metrics.RaftRangeReplica.Delete(s.rangeMetricLabels(rd))

	if len(rd.GetReplicas()) == 0 {
		s.log.Debugf("range descriptor had no replicas yet")
		return
	}

	s.mu.Lock()
	stopped := s.stopped
	s.mu.Unlock()

	if stopped {
		return
	}

	s.leaseKeeper.RemoveRange(rd, r)
	s.updateTagsWorker.Enqueue()
}

func (s *Store) replicaForRange(rangeID uint64) (*replica.Replica, *rfpb.RangeDescriptor, error) {
	s.rangeMu.RLock()
	rd, rangeOK := s.openRanges[rangeID]
	s.rangeMu.RUnlock()
	if !rangeOK {
		return nil, nil, status.OutOfRangeErrorf("%s: range %d", constants.RangeNotFoundMsg, rangeID)
	}

	if len(rd.GetReplicas()) == 0 {
		return nil, nil, status.OutOfRangeErrorf("%s: range had no replicas %d", constants.RangeNotFoundMsg, rangeID)
	}

	r, err := s.GetReplica(rangeID)
	if err != nil {
		return nil, nil, err
	}
	return r, rd, nil
}

// validatedRangeAgainstMetaRange fetches the range descriptor from meta range and
// verifies that the generation is up-to-date. It's stricter than validatedRange.
func (s *Store) validatedRangeAgainstMetaRange(ctx context.Context, rd *rfpb.RangeDescriptor) (*rfpb.RangeDescriptor, error) {
	if rd.GetStart() == nil {
		return nil, status.InvalidArgumentErrorf("start is not specified in range descriptor")
	}
	// Fetch the range descriptor from meta range to make sure it's the most-up-to-date.
	remoteRD, err := s.Sender().LookupRangeDescriptor(ctx, rd.GetStart(), true /*skip Cache */)
	if err != nil {
		return nil, status.WrapError(err, "failed to look up range descriptor")
	}

	if remoteRD.GetRangeId() != rd.GetRangeId() {
		return nil, status.OutOfRangeErrorf("%s: found range_id: %d with range [%q, %q), expected: %d [%q, %q)", constants.RangeNotFoundMsg, remoteRD.GetRangeId(), remoteRD.GetStart(), remoteRD.GetEnd(), rd.GetRangeId(), rd.GetStart(), rd.GetEnd())
	}

	if remoteRD.GetGeneration() != rd.GetGeneration() {
		return nil, status.OutOfRangeErrorf("%s: generation: %d requested: %d", constants.RangeNotCurrentMsg, remoteRD.GetGeneration(), rd.GetGeneration())
	}
	return remoteRD, nil

}

func validateHeaderRangeGen(header *rfpb.Header, rd *rfpb.RangeDescriptor) error {
	// Ensure the header generation matches what we have locally -- if not,
	// force client to go back and re-pull the rangeDescriptor from the meta
	// range.
	if header.GetSkipGenerationCheck() {
		return nil
	}
	if rd.GetGeneration() != header.GetGeneration() {
		return status.OutOfRangeErrorf("%s: range_id %d generation on store: %d requested: %d", constants.RangeNotCurrentMsg, rd.GetRangeId(), rd.GetGeneration(), header.GetGeneration())
	}
	return nil
}

// validatedRange verifies that the header is valid and the client is using
// an up-to-date range descriptor. In most cases, it's also necessary to verify
// that a local replica has a range lease for the given range ID which can be
// done by using the LeasedRange function.
func (s *Store) validatedRange(header *rfpb.Header) (*replica.Replica, *rfpb.RangeDescriptor, error) {
	if header == nil {
		return nil, nil, status.FailedPreconditionError("Header must be set (was nil)")
	}

	r, rd, err := s.replicaForRange(header.GetRangeId())
	if err != nil {
		return nil, nil, err
	}

	err = validateHeaderRangeGen(header, rd)
	if err != nil {
		return nil, nil, err
	}

	return r, rd, nil
}

func (s *Store) HaveLease(ctx context.Context, rangeID uint64) bool {
	if r, err := s.GetReplica(rangeID); err == nil {
		return s.leaseKeeper.HaveLease(ctx, r.RangeID())
	}
	s.log.Warningf("HaveLease check for unheld range: %d", rangeID)
	return false
}

// LeasedRange verifies that the header is valid and the client is using
// an up-to-date range descriptor. It also checks that a local replica owns
// the range lease for the requested range.
func (s *Store) LeasedRange(ctx context.Context, header *rfpb.Header) (*replica.Replica, error) {
	if header == nil {
		return nil, status.FailedPreconditionError("Header must be set (was nil)")
	}

	r, rd, err := s.replicaForRange(header.GetRangeId())
	if err != nil {
		return nil, err
	}

	// HaveLease should be checked before generation check. This is because a
	// replica that is behind can fail the generation check because its
	// generation is less than the requested one. The sender is not going to
	// try a different replica when the generation check failed.
	if header.GetConsistencyMode() != rfpb.Header_STALE {
		if !s.HaveLease(ctx, header.GetRangeId()) {
			return nil, status.OutOfRangeErrorf("%s: no lease found for range: %d", constants.RangeLeaseInvalidMsg, header.GetRangeId())
		}
	}

	err = validateHeaderRangeGen(header, rd)
	if err != nil {
		return nil, err
	}

	return r, nil
}

func (s *Store) ReplicaFactoryFn(rangeID, replicaID uint64) dbsm.IOnDiskStateMachine {
	r := replica.New(s.leaser, rangeID, replicaID, s, s.events)
	return r
}

func (s *Store) Sender() *sender.Sender {
	return s.sender
}

func (s *Store) TxnCoordinator() *txn.Coordinator {
	return s.txnCoordinator
}

func (s *Store) APIClient() *client.APIClient {
	return s.apiClient
}

func (s *Store) ConfiguredClusters() int {
	return int(s.configuredClusters.Load())
}

func (s *Store) NodeHost() *dragonboat.NodeHost {
	return s.nodeHost
}

func (s *Store) NHID() string {
	return s.nodeHost.ID()
}

func (s *Store) Zone() string {
	return s.zone
}

func (s *Store) NodeDescriptor() *rfpb.NodeDescriptor {
	return &rfpb.NodeDescriptor{
		Nhid:        s.nodeHost.ID(),
		RaftAddress: s.nodeHost.RaftAddress(),
		GrpcAddress: s.grpcAddr,
		Zone:        s.zone,
	}
}

func (s *Store) LeaserForTest() pebble.Leaser {
	return s.leaser
}

func (s *Store) GetReplica(rangeID uint64) (*replica.Replica, error) {
	// This code will be called by all replicas in a range when
	// doing a split, so we do not check for range leases here.
	rIface, ok := s.replicas.Load(rangeID)
	if !ok {
		return nil, status.OutOfRangeErrorf("%s: replica for range %d not found", constants.RangeNotFoundMsg, rangeID)
	}
	r, ok := rIface.(*replica.Replica)
	if !ok {
		alert.UnexpectedEvent("unexpected_replicas_map_type_error")
		return nil, status.FailedPreconditionError("Replica type-mismatch; this should not happen")
	}
	return r, nil
}

// HasReplicaAndIsLeader checks whether the store has the replica loaded and if
// so, whether is replica is the leader or not
func (s *Store) HasReplicaAndIsLeader(rangeID uint64) bool {
	repl, err := s.GetReplica(rangeID)
	if err != nil {
		return false
	}
	return s.isLeader(rangeID, repl.ReplicaID())
}

// isLeader checks whether a replica is a leader in raft.
func (s *Store) isLeader(rangeID uint64, replicaID uint64) bool {
	leaderID, term, valid, err := s.nodeHost.GetLeaderID(rangeID)
	if err != nil {
		s.log.Debugf("failed to get leader id for range %d: %s", rangeID, err)
		return false
	}
	if !valid {
		return false
	}
	return leaderID == replicaID && term > 0
}

// rangeDescriptorHasReplica checks whether replica ID exists in staging,
// replicas, or removed list.
func rangeDescriptorHasReplica(rd *rfpb.RangeDescriptor, replicaID uint64) bool {
	replicas := append(rd.GetReplicas(), rd.GetStaging()...)
	replicas = append(replicas, rd.GetRemoved()...)
	return hasReplica(replicas, replicaID)
}

func hasReplica(replicas []*rfpb.ReplicaDescriptor, replicaID uint64) bool {
	for _, repl := range replicas {
		if repl.GetReplicaId() == replicaID {
			return true
		}
	}
	return false
}

func (s *Store) GetRegistry(ctx context.Context, req *rfpb.GetRegistryRequest) (*rfpb.GetRegistryResponse, error) {
	connections := s.registry.ListNodes()
	return &rfpb.GetRegistryResponse{
		Connections: connections,
	}, nil
}

func (s *Store) TransferLeadership(ctx context.Context, req *rfpb.TransferLeadershipRequest) (*rfpb.TransferLeadershipResponse, error) {
	log.CtxDebugf(ctx, "request to transfer leadership of range %d to replica %d", req.GetRangeId(), req.GetTargetReplicaId())
	if err := s.nodeHost.RequestLeaderTransfer(req.GetRangeId(), req.GetTargetReplicaId()); err != nil {
		return nil, err
	}
	return &rfpb.TransferLeadershipResponse{}, nil
}

// SnapshotCluster snapshots the cluster *on this node*. This is a local operation and does not
// create a snapshot on other nodes that are members of this cluster.
func (s *Store) SnapshotCluster(ctx context.Context, rangeID uint64) error {
	defer canary.Start("SnapshotCluster", 10*time.Second)()
	if _, ok := ctx.Deadline(); !ok {
		c, cancel := context.WithTimeout(ctx, client.DefaultContextTimeout)
		defer cancel()
		ctx = c
	}
	opts := dragonboat.SnapshotOption{
		OverrideCompactionOverhead: true,
		CompactionOverhead:         0,
	}

	// Wait a little longer for the replica to accept the snapshot request
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			_, err := s.nodeHost.SyncRequestSnapshot(ctx, rangeID, opts)
			if err == nil {
				return nil
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// ListReplicasForTest lists replicas that are opened in the machine
func (s *Store) ListOpenReplicasForTest() []*rfpb.ReplicaDescriptor {
	replicas := []*rfpb.ReplicaDescriptor{}
	nhInfo := s.nodeHost.GetNodeHostInfo(dragonboat.NodeHostInfoOption{
		SkipLogInfo: true,
	})
	for _, shardInfo := range nhInfo.ShardInfoList {
		replicas = append(replicas, &rfpb.ReplicaDescriptor{
			RangeId:   shardInfo.ShardID,
			ReplicaId: shardInfo.ReplicaID,
		})
	}
	return replicas
}

// ListAllReplicasInHistoryForTest lists all replicas that have been opened on
// the machine; even if they are removed from membership.
func (s *Store) ListAllReplicasInHistoryForTest() []*rfpb.ReplicaDescriptor {
	replicas := []*rfpb.ReplicaDescriptor{}
	nhInfo := s.nodeHost.GetNodeHostInfo(dragonboat.NodeHostInfoOption{})
	for _, logInfo := range nhInfo.LogInfo {
		if s.nodeHost.HasNodeInfo(logInfo.ShardID, logInfo.ReplicaID) {
			replicas = append(replicas, &rfpb.ReplicaDescriptor{
				RangeId:   logInfo.ShardID,
				ReplicaId: logInfo.ReplicaID,
			})
		}
	}
	return replicas
}

func (s *Store) getLeasedReplicas(ctx context.Context) []*replica.Replica {
	s.rangeMu.RLock()
	openRanges := make([]*rfpb.RangeDescriptor, 0, len(s.openRanges))
	for _, rd := range s.openRanges {
		openRanges = append(openRanges, rd)
	}
	s.rangeMu.RUnlock()

	res := make([]*replica.Replica, 0, len(openRanges))
	for _, rd := range openRanges {
		header := &rfpb.Header{
			RangeId:    rd.GetRangeId(),
			Generation: rd.GetGeneration(),
		}
		r, err := s.LeasedRange(ctx, header)
		if err != nil {
			continue
		}
		res = append(res, r)
	}
	return res
}

type rangeOpLock struct {
	mu   sync.Mutex
	refs int
}

func (s *Store) SSTTempDir() string {
	return s.splitSSTDir
}

func (s *Store) lockRangeOp(rangeID uint64) func() {
	s.rangeOpMu.Lock()
	l, ok := s.rangeOpLocks[rangeID]
	if !ok {
		l = &rangeOpLock{}
		s.rangeOpLocks[rangeID] = l
	}
	l.refs++
	s.rangeOpMu.Unlock()

	l.mu.Lock()
	return func() {
		l.mu.Unlock()
		s.rangeOpMu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(s.rangeOpLocks, rangeID)
		}
		s.rangeOpMu.Unlock()
	}
}

func (s *Store) removeSSTFiles(paths []string) {
	for _, p := range paths {
		_ = s.pebbleFS.Remove(p)
	}
}

const splitAtimeBatchSize = 4096

func writeAtimeIndexKeys(db pebble.IPebbleDB, atimeKeys [][]byte) error {
	for i := 0; i < len(atimeKeys); i += splitAtimeBatchSize {
		end := min(i+splitAtimeBatchSize, len(atimeKeys))
		wb := db.NewBatch()
		for _, k := range atimeKeys[i:end] {
			if err := wb.Set(k, nil, nil /*ignored write options*/); err != nil {
				wb.Close()
				return err
			}
		}
		wo := pebble.NoSync
		if end == len(atimeKeys) {
			wo = pebble.Sync
		}
		err := wb.Commit(wo)
		wb.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func deleteAtimeIndexKeys(db pebble.IPebbleDB, atimeKeys [][]byte) error {
	for i := 0; i < len(atimeKeys); i += splitAtimeBatchSize {
		end := min(i+splitAtimeBatchSize, len(atimeKeys))
		wb := db.NewBatch()
		for _, k := range atimeKeys[i:end] {
			if err := wb.Delete(k, nil /*ignored write options*/); err != nil {
				wb.Close()
				return err
			}
		}
		wo := pebble.NoSync
		if end == len(atimeKeys) {
			wo = pebble.Sync
		}
		err := wb.Commit(wo)
		wb.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) StartShard(ctx context.Context, req *rfpb.StartShardRequest) (*rfpb.StartShardResponse, error) {
	return s.StartShardWithIngest(ctx, req, nil, nil)
}

// StartShardWithIngest atomically guards SST ingestion and split atime-index
// writes against concurrent or prior starts/removals of the target range.
// atimeKeys are full Pebble atime-index keys (from keys.AtimeIndexKey)
// referencing the destination replica's storage keys
// (c<rangeID>n<replicaID>-<logicalKey>). StartShardWithIngest takes ownership
// of sstPaths and removes any files that are skipped or fail to ingest.
func (s *Store) StartShardWithIngest(ctx context.Context, req *rfpb.StartShardRequest, sstPaths []string, atimeKeys [][]byte) (*rfpb.StartShardResponse, error) {
	ingested := false
	defer func() {
		if !ingested {
			s.removeSSTFiles(sstPaths)
		}
	}()

	select {
	case <-s.existingReplicasStarted:
	case <-ctx.Done():
		return nil, status.FromContextError(ctx)
	}
	if ctx.Err() != nil {
		return nil, status.FromContextError(ctx)
	}

	rangeID := req.GetRangeId()
	replicaID := req.GetReplicaId()

	var startShardErr error
	ingested, startShardErr = s.startShardLocked(ctx, req, sstPaths, atimeKeys)
	if startShardErr != nil {
		if !errors.Is(startShardErr, dragonboat.ErrShardAlreadyExist) {
			return nil, status.WrapErrorf(startShardErr, "failed to start node c%dn%d on dragonboat", rangeID, replicaID)
		}
		nu, nuErr := s.nodeHost.GetNodeUser(rangeID)
		if nuErr != nil {
			return nil, status.WrapErrorf(startShardErr, "failed to get node user")
		}
		if nu.ReplicaID() != replicaID {
			return nil, status.InternalErrorf("cannot start c%dn%d because c%dn%d already exists", nu.ShardID(), nu.ReplicaID(), rangeID, replicaID)
		}

		// If the shard already exists, we want to wait for the replica to catch up
		// if last_applied_index is set in the request
		startShardErr = status.AlreadyExistsError(startShardErr.Error())
	}

	if req.GetLastAppliedIndex() > 0 {
		if err := s.waitForReplicaToCatchUp(ctx, rangeID, req.GetLastAppliedIndex()); err != nil {
			return nil, status.WrapErrorf(err, "failed to wait for c%dn%d to catch up", rangeID, replicaID)
		}
	}

	rsp := &rfpb.StartShardResponse{}
	return rsp, startShardErr
}

func (s *Store) startShardLocked(ctx context.Context, req *rfpb.StartShardRequest, sstPaths []string, atimeKeys [][]byte) (ingested bool, err error) {
	rangeID := req.GetRangeId()
	replicaID := req.GetReplicaId()

	unlock := s.lockRangeOp(rangeID)
	defer unlock()

	var wroteAtime bool
	if len(sstPaths) > 0 || len(atimeKeys) > 0 {
		ingested, wroteAtime, err = s.ingestSplitData(ctx, rangeID, replicaID, sstPaths, atimeKeys)
		if err != nil {
			return ingested, err
		}
	}

	s.log.Infof("Starting new raft node c%dn%d", rangeID, replicaID)
	rc := raftConfig.GetRaftConfig(rangeID, replicaID)
	rc.IsNonVoting = req.GetIsNonVoting()
	err = s.nodeHost.StartOnDiskReplica(req.GetInitialMember(), req.GetJoin(), s.ReplicaFactoryFn, rc)
	if err != nil && (ingested || wroteAtime) {
		// StartOnDiskReplica failed (e.g. ErrReplicaRemoved); clean up the
		// copied keys before releasing the lock so no orphans remain.
		if db, dbErr := s.leaser.DB(); dbErr == nil {
			s.cleanupSplitCopy(db, rangeID, replicaID, sstPaths, atimeKeys, wroteAtime)
			db.Close()
		}
	}
	return ingested, err
}

func (s *Store) isReplicaStarted(rangeID, replicaID uint64) (bool, error) {
	if s.nodeHost.HasNodeInfo(rangeID, replicaID) {
		return true, nil
	}
	_, err := s.nodeHost.GetNodeUser(rangeID)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, dragonboat.ErrShardNotFound) {
		return false, nil
	}
	// NodeHost may be closing (e.g. ErrClosed); never ingest or run cleanup
	// against a replica whose state we cannot verify.
	return false, err
}

func (s *Store) ingestSplitData(ctx context.Context, rangeID, replicaID uint64, sstPaths []string, atimeKeys [][]byte) (ingested, wroteAtime bool, err error) {
	if ctx.Err() != nil {
		return false, false, status.FromContextError(ctx)
	}
	started, err := s.isReplicaStarted(rangeID, replicaID)
	if err != nil {
		return false, false, status.WrapErrorf(err, "failed to check node user for c%dn%d before ingest", rangeID, replicaID)
	}
	if started {
		return false, false, nil
	}

	db, err := s.leaser.DB()
	if err != nil {
		return false, false, status.WrapErrorf(err, "failed to lease DB for SST ingest of c%dn%d", rangeID, replicaID)
	}
	defer db.Close()

	var ingestDur, atimeDur time.Duration
	if len(sstPaths) > 0 {
		ingestStart := time.Now()
		if err := db.Ingest(ctx, sstPaths); err != nil {
			return false, false, status.WrapErrorf(err, "failed to ingest split SSTs for c%dn%d", rangeID, replicaID)
		}
		ingestDur = time.Since(ingestStart)
		ingested = true
	}
	if len(atimeKeys) > 0 {
		atimeStart := time.Now()
		if err := writeAtimeIndexKeys(db, atimeKeys); err != nil {
			s.cleanupSplitCopy(db, rangeID, replicaID, sstPaths, atimeKeys, true)
			return ingested, false, status.WrapErrorf(err, "failed to write split atime index entries for c%dn%d", rangeID, replicaID)
		}
		atimeDur = time.Since(atimeStart)
		wroteAtime = true
	}
	s.log.Infof("Copied split data for c%dn%d: ingested %d SST(s) in %s, wrote %d atime index entries in %s", rangeID, replicaID, len(sstPaths), ingestDur, len(atimeKeys), atimeDur)
	return ingested, wroteAtime, nil
}

func (s *Store) cleanupSplitCopy(db pebble.IPebbleDB, rangeID, replicaID uint64, sstPaths []string, atimeKeys [][]byte, wroteAtime bool) {
	lower, upper := keys.ReplicaDataPrefixBounds(rangeID, replicaID)
	if delErr := replica.DeleteRangeDataAndAtimeIndexEntries(db, lower, upper, pebble.Sync); delErr != nil {
		s.log.Errorf("failed to clean up ingested data for c%dn%d: %s", rangeID, replicaID, delErr)
	}
	if wroteAtime && len(atimeKeys) > 0 && len(sstPaths) == 0 {
		if delErr := deleteAtimeIndexKeys(db, atimeKeys); delErr != nil {
			s.log.Errorf("failed to clean up split atime keys for c%dn%d: %s", rangeID, replicaID, delErr)
		}
	}
}

func (s *Store) syncRequestDeleteReplica(ctx context.Context, rangeID, replicaID uint64) error {
	configChangeID, err := s.getConfigChangeID(ctx, rangeID)
	if err != nil {
		return status.WrapErrorf(err, "failed to get configChangeID for range %d", rangeID)
	}

	// Propose the config change (this removes the node from the raft cluster).
	err = client.RunNodehostFn(ctx, s.maxSingleOpTimeout, func(ctx context.Context) error {
		return s.nodeHost.SyncRequestDeleteReplica(ctx, rangeID, replicaID, configChangeID)
	})
	return err
}

func (s *Store) stopReplica(ctx context.Context, rangeID, replicaID uint64) error {
	if rangeID == 0 || replicaID == 0 {
		return status.InvalidArgumentErrorf("rangeID or replicaID is not set")
	}
	err := client.RunNodehostFn(ctx, s.maxSingleOpTimeout, func(ctx context.Context) error {
		err := s.nodeHost.StopReplica(rangeID, replicaID)
		if errors.Is(err, dragonboat.ErrShardClosed) {
			return nil
		}
		return err
	})
	if err != nil && !errors.Is(err, dragonboat.ErrShardNotFound) {
		// Ignore ShardNotFound error. The shard can be unloaded or deleted by
		// syncRequestDeleteReplica.
		return status.WrapErrorf(err, "failed to stop replica c%dn%d", rangeID, replicaID)
	}

	s.log.Infof("succesfully stopped replica c%dn%d", rangeID, replicaID)
	return nil
}

// removeReplica attempts to delete a replica from a Raft cluster.
func (s *Store) removeReplica(ctx context.Context, rd *rfpb.RangeDescriptor, req *rfpb.RemoveReplicaRequest) error {
	replicaID := req.GetReplicaId()
	runFn := func(ctx context.Context, c rfspb.ApiClient, h *rfpb.Header) error {
		_, err := c.RemoveReplica(ctx, req)
		return err
	}
	_, err := s.sender.TryReplicas(ctx, rd, runFn, func(rd *rfpb.RangeDescriptor, replica *rfpb.ReplicaDescriptor) *rfpb.Header {
		return nil
	})

	rangeID := req.GetRangeId()
	if rangeID == 0 {
		rangeID = rd.GetRangeId()
	}

	if err != nil {
		return status.WrapErrorf(err, "failed to remove replica c%dn%d", rangeID, replicaID)
	}

	s.log.Infof("succesfully removed replica c%dn%d", rangeID, replicaID)
	return nil
}

func (s *Store) syncRemoveData(ctx context.Context, rangeID, replicaID uint64) error {
	// stop the replica just in case it was not stopped.
	if err := s.stopReplica(ctx, rangeID, replicaID); err != nil {
		return status.WrapErrorf(err, "failed to stop replica before removing data of c%dn%d", rangeID, replicaID)
	}

	err := client.RunNodehostFn(ctx, s.maxSingleOpTimeout, func(ctx context.Context) error {
		err := s.nodeHost.SyncRemoveData(ctx, rangeID, replicaID)
		// If the shard is not stopped, we want to retry SyncRemoveData call.
		if errors.Is(err, dragonboat.ErrShardNotStopped) {
			log.Warning("shard not stopped when remove data")
			err = dragonboat.ErrTimeout
		}
		return err
	})
	if err != nil {
		return status.WrapErrorf(err, "failed to remove data of c%dn%d from raft", rangeID, replicaID)
	}
	return nil
}

// sweepOrphanedReplicas deletes Pebble data, atime index entries, and local
// keys for any c<rangeID>n<replicaID>- data prefix that has no Dragonboat node
// info on disk (for example, after a crash between syncRemoveData and
// deleteReplicaPebbleData, or between split SST ingest and StartOnDiskReplica
// when the split rolled back). It jumps prefix-to-prefix via SeekGE(upper), so
// normal restarts with no orphans do O(#replicas) seeks.
func (s *Store) sweepOrphanedReplicas() error {
	start := time.Now()
	db, err := s.leaser.DB()
	if err != nil {
		return err
	}
	// Every replica's data keys are prefixed with "c<rangeID>n<replicaID>-"
	// (keys.ReplicaDataPrefix), so ["c", "d") covers all replica data keys
	// while skipping \x01-prefixed local and atime-index keys.
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: []byte("c"),
		UpperBound: []byte("d"),
	})
	if err != nil {
		db.Close()
		return err
	}
	checked := 0
	var orphans []usagetracker.LocalReplica
	for valid := iter.First(); valid; {
		rangeID, replicaID, _, ok := keys.ParseReplicaDataKey(iter.Key())
		if !ok {
			valid = iter.Next()
			continue
		}
		checked++
		if !s.nodeHost.HasNodeInfo(rangeID, replicaID) {
			orphans = append(orphans, usagetracker.LocalReplica{
				RangeID:   rangeID,
				ReplicaID: replicaID,
			})
		}
		_, upper := keys.ReplicaDataPrefixBounds(rangeID, replicaID)
		valid = iter.SeekGE(upper)
	}
	iterErr := iter.Error()
	iter.Close()
	db.Close()
	if iterErr != nil {
		return iterErr
	}
	for _, orphan := range orphans {
		s.log.Warningf("Cleaning up orphaned Pebble data for c%dn%d (no Dragonboat node info)", orphan.RangeID, orphan.ReplicaID)
		if err := s.deleteReplicaPebbleData(orphan.RangeID, orphan.ReplicaID); err != nil {
			return err
		}
	}
	s.log.Infof("Startup orphan replica sweep checked %d replica prefix(es) and cleaned up %d orphan(s) in %s", checked, len(orphans), time.Since(start))
	return nil
}

func (s *Store) deleteReplicaPebbleData(rangeID, replicaID uint64) error {
	db, err := s.leaser.DB()
	if err != nil {
		return err
	}
	defer db.Close()
	// Use Sync, not NoSync: a machine crash can drop NoSync writes. Once
	// the replica is cleared from the removed list, neither Raft replay,
	// RemoveData retries, nor the zombie janitor will redo these deletes, so
	// lost deletes leave orphaned keys.
	lower, upper := keys.ReplicaDataPrefixBounds(rangeID, replicaID)
	if err := replica.DeleteRangeDataAndAtimeIndexEntries(db, lower, upper, pebble.Sync); err != nil {
		return status.InternalErrorf("failed to delete data of c%dn%d from pebble: %w", rangeID, replicaID, err)
	}
	localStart, localEnd := keys.Range(replica.LocalKeyPrefix(rangeID, replicaID))
	if err := db.DeleteRange(localStart, localEnd, pebble.Sync); err != nil {
		return status.InternalErrorf("failed to delete data of local range of c%dn%d from pebble: %w", rangeID, replicaID, err)
	}
	return nil
}

// RemoveData tries to remove all data associated with the specified node (shard,
// replica). It waits for the node (shard, replica) to be fully offloaded or the
// context is cancelled. This method should only be used after the node is
// deleted from its Raft cluster; or if it is the last node of this cluster then
// the method can be used once the node is stopped.
//
// Note: after RemoveData is successfully executed, the node info won't be shown
// up in the result of dragonboat.GetNodeHostInfo even when skipLogInfo is false.
func (s *Store) RemoveData(ctx context.Context, req *rfpb.RemoveDataRequest) (*rfpb.RemoveDataResponse, error) {
	if req.GetReplicaId() == 0 {
		return nil, status.InvalidArgumentError("replica_id is not specified")
	}
	if req.GetRangeId() != 0 {
		unlock := s.lockRangeOp(req.GetRangeId())
		err := s.syncRemoveData(ctx, req.GetRangeId(), req.GetReplicaId())
		if err == nil {
			err = s.deleteReplicaPebbleData(req.GetRangeId(), req.GetReplicaId())
		}
		unlock()
		if err != nil {
			return nil, err
		}
		return &rfpb.RemoveDataResponse{}, nil
	}
	rd := req.GetRange()
	if rd == nil {
		return nil, status.InvalidArgumentError("need to specify either range_id or range")
	}
	remoteRD, err := s.Sender().LookupRangeDescriptor(ctx, rd.GetStart(), true /*skip Cache */)
	if err != nil {
		return nil, status.WrapErrorf(err, "failed to look up range descriptor")
	}

	if rd.GetRangeId() != remoteRD.GetRangeId() {
		err := status.InternalErrorf("range descriptor from req doesn't match metarange. requested range_id=%d, but remote range_id=%d", rd.GetRangeId(), remoteRD.GetRangeId())
		return nil, err
	}

	markedForRemoval := false
	for _, repl := range remoteRD.GetRemoved() {
		if repl.GetReplicaId() == req.GetReplicaId() {
			markedForRemoval = true
			break
		}
	}

	shouldDeleteRange := rd.GetStart() != nil && rd.GetEnd() != nil && markedForRemoval

	if shouldDeleteRange {
		// This should not happen because we don't allow a range to be split while there are removals in progress.
		if !bytes.Equal(remoteRD.GetStart(), rd.GetStart()) || !bytes.Equal(remoteRD.GetEnd(), rd.GetEnd()) {
			err := status.InternalErrorf("range descriptor's range changed from [%q, %q) (gen: %d) to [%q, %q) (gen: %d) while there are replicas in process of removal", rd.GetStart(), rd.GetEnd(), rd.GetGeneration(), remoteRD.GetStart(), remoteRD.GetEnd(), remoteRD.GetGeneration())
			return nil, err
		}
	}
	unlock := s.lockRangeOp(rd.GetRangeId())
	err = s.syncRemoveData(ctx, rd.GetRangeId(), req.GetReplicaId())
	if err == nil {
		// Replica data is isolated under c<rangeID>n<replicaID>-, so always
		// clean it up once Dragonboat removes the replica (including zombies
		// that are no longer listed in remoteRD.Removed).
		err = s.deleteReplicaPebbleData(rd.GetRangeId(), req.GetReplicaId())
	}
	unlock()
	if err != nil {
		return nil, err
	}

	// update range descriptor: remove the replica descriptor from the removed list.
	if markedForRemoval {
		rd, err = s.removeReplicaFromRangeDescriptor(ctx, remoteRD.GetRangeId(), req.GetReplicaId(), remoteRD)
		if err != nil {
			return nil, status.WrapErrorf(err, "failed to remove replica c%dn%d from range descriptor", remoteRD.GetRangeId(), req.GetReplicaId())
		}
	}
	return &rfpb.RemoveDataResponse{
		Range: rd,
	}, nil
}

// SyncPropose makes a synchronous proposal (writes) on the Raft shard.
func (s *Store) SyncPropose(ctx context.Context, req *rfpb.SyncProposeRequest) (*rfpb.SyncProposeResponse, error) {
	var rangeID uint64
	header := req.GetHeader()

	// Proxied SyncPropose requests don't need a lease, so don't bother
	// checking for one. If the referenced shard is not present on this
	// node, the request will fail in client.SyncProposeLocal().
	if header.GetRangeId() == 0 && header.GetReplica() != nil {
		rangeID = header.GetReplica().GetRangeId()
	} else {
		r, err := s.LeasedRange(ctx, req.GetHeader())
		if err != nil {
			return nil, err
		}
		rangeID = r.RangeID()
	}

	// Eviction deletes use a dedicated session so they don't serialize
	// against atime/metadata writes on the same range. A batch is treated as
	// eviction when its first union is a Delete.
	session := s.session
	if unions := req.GetBatch().GetUnion(); len(unions) > 0 && unions[0].GetDelete() != nil {
		session = s.evictionSession
	}
	batchResponse, err := session.SyncProposeLocal(ctx, s.nodeHost, rangeID, req.GetBatch())
	if err != nil {
		if errors.Is(err, dragonboat.ErrShardNotFound) {
			return nil, status.OutOfRangeErrorf("%s: range %d not found", constants.RangeNotFoundMsg, rangeID)
		}
		return nil, err
	}
	return &rfpb.SyncProposeResponse{
		Batch: batchResponse,
	}, nil
}

// SyncRead performs a synchronous linearizable read on the specified Raft shard.
func (s *Store) SyncRead(ctx context.Context, req *rfpb.SyncReadRequest) (*rfpb.SyncReadResponse, error) {
	batch := req.GetBatch()
	batch.Header = req.GetHeader()

	if batch.Header != nil {
		if _, err := s.LeasedRange(ctx, batch.Header); err != nil {
			return nil, err
		}
	} else {
		s.log.Warningf("SyncRead without header: %+v", req)
	}

	rangeID := req.GetHeader().GetReplica().GetRangeId()
	batchResponse, err := client.SyncReadLocal(ctx, s.nodeHost, rangeID, batch, s.maxSingleOpTimeout)
	if err != nil {
		if errors.Is(err, dragonboat.ErrShardNotFound) {
			return nil, status.OutOfRangeErrorf("%s: cluster not found for %+v", constants.RangeLeaseInvalidMsg, req.GetHeader())
		}
		return nil, err
	}

	return &rfpb.SyncReadResponse{
		Batch: batchResponse,
	}, nil
}

func (s *Store) OnEvent(updateType serf.EventType, event serf.Event) {
	switch updateType {
	case serf.EventQuery:
		query, _ := event.(*serf.Query)
		if query.Name == constants.MetaRangeTag {
			if buf := s.getMetaRangeBuf(); len(buf) > 0 {
				if err := query.Respond(buf); err != nil {
					s.log.Debugf("Error responding to metarange query: %s", err)
				}
			}
		}
	case serf.EventUser:
		userEvent, _ := event.(serf.UserEvent)
		if userEvent.Name == constants.MetaRangeTag {
			s.setMetaRangeBuf(userEvent.Payload)
		}
	default:
		break
	}
}

func (s *Store) acquireNodeLiveness(ctx context.Context) {
	start := time.Now()
	defer func() {
		s.log.Infof("Acquired node liveness in %s", time.Since(start))
	}()

	ticker := s.clock.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.Chan():
			s.metaRangeMu.Lock()
			haveMetaRange := len(s.metaRangeData) > 0
			s.metaRangeMu.Unlock()

			if !haveMetaRange {
				continue
			}
			if s.liveness.Valid(ctx) {
				return
			}
			err := s.liveness.Lease(ctx)
			if err == nil {
				return
			}
			s.log.Errorf("Error leasing node liveness record: %s", err)
		}
	}
}

type membershipStatus int

const (
	membershipStatusUnknown membershipStatus = iota
	membershipStatusMember
	membershipStatusNotMember
	membershipStatusShardNotFound
)

// checkMembershipStatus checks the status of the membership given the shard info.
// Returns membershipStatusMember when the replica's config change is current and
// it's one of the voters, non-voters, or witnesses;
// Returns membershipStatusUnknown when the replica's config change is behind or
// there is error to get membership info.
func (s *Store) checkMembershipStatus(ctx context.Context, shardInfo dragonboat.ShardInfo) membershipStatus {
	// Get the config change index for this shard.
	membership, err := s.GetMembership(ctx, shardInfo.ShardID)
	if err != nil {
		if errors.Is(err, dragonboat.ErrShardNotFound) {
			return membershipStatusShardNotFound
		}
		s.log.Errorf("checkMembershipStatus failed to get membership for shard %d: %s", shardInfo.ShardID, err)
		return membershipStatusUnknown
	}

	if shardInfo.ConfigChangeIndex > 0 && shardInfo.ConfigChangeIndex <= membership.ConfigChangeID {
		return membershipStatusUnknown
	}

	for replicaID := range membership.Nodes {
		if replicaID == shardInfo.ReplicaID {
			return membershipStatusMember
		}
	}
	for replicaID := range membership.NonVotings {
		if replicaID == shardInfo.ReplicaID {
			return membershipStatusMember
		}
	}
	for replicaID := range membership.Witnesses {
		if replicaID == shardInfo.ReplicaID {
			return membershipStatusMember
		}
	}
	return membershipStatusNotMember
}

type replicaMembership struct {
	replicaID      uint64
	isNonVoting    bool
	usedReplicaIDs set.Set[uint64]
}

func (s *Store) checkReplicaMembership(ctx context.Context, rangeID uint64, nhid string) (*replicaMembership, error) {
	membership, err := s.GetMembership(ctx, rangeID)
	if err != nil {
		return nil, err
	}
	usedReplicaIDs := set.FromSeq(maps.Keys(membership.Removed))
	usedReplicaIDs.AddSeq(maps.Keys(membership.NonVotings))
	usedReplicaIDs.AddSeq(maps.Keys(membership.Nodes))
	usedReplicaIDs.AddSeq(maps.Keys(membership.Witnesses))
	res := &replicaMembership{
		usedReplicaIDs: usedReplicaIDs,
	}
	for replicaID, addr := range membership.NonVotings {
		if addr == nhid {
			res.replicaID = replicaID
			res.isNonVoting = true
			return res, nil
		}
	}
	for replicaID, addr := range membership.Nodes {
		if addr == nhid {
			res.replicaID = replicaID
			res.isNonVoting = false
			return res, nil
		}
	}
	return res, nil
}

func (s *Store) newRangeDescriptorFromRaftMembership(ctx context.Context, rangeID uint64) (*rfpb.RangeDescriptor, error) {
	membership, err := s.GetMembership(ctx, rangeID)
	if err != nil {
		return nil, err
	}
	res := &rfpb.RangeDescriptor{RangeId: rangeID}
	for replicaID, addr := range membership.Nodes {
		res.Replicas = append(res.Replicas, &rfpb.ReplicaDescriptor{
			RangeId:   rangeID,
			ReplicaId: replicaID,
			Nhid:      proto.String(addr),
		})
	}
	return res, nil
}

type zombieCleanupAction int

const (
	zombieCleanupNoAction zombieCleanupAction = iota
	zombieCleanupRemoveReplica
	zombieCleanupRemoveData
	zombieCleanupStopReplica
	zombieCleanupStartShard
	zombieCleanupWait
)

type zombieCleanupTask struct {
	rangeID   uint64
	replicaID uint64
	shardInfo dragonboat.ShardInfo
	rd        *rfpb.RangeDescriptor
	opened    bool

	action          zombieCleanupAction
	attempts        int
	nextAttemptTime time.Time
}

type replicaJanitor struct {
	scanInterval time.Duration

	rateLimiter *rate.Limiter
	clock       clockwork.Clock
	tasks       chan zombieCleanupTask

	mu              sync.Mutex // protects rangeIDsInQueue
	rangeIDsInQueue map[uint64]bool

	store    *Store
	ctx      context.Context
	cancelFn context.CancelFunc
	eg       errgroup.Group
}

func newReplicaJanitor(clock clockwork.Clock, store *Store, scanInterval time.Duration) *replicaJanitor {
	return &replicaJanitor{
		scanInterval:    scanInterval,
		rateLimiter:     rate.NewLimiter(rate.Limit(removeZombieRateLimit), 1),
		clock:           clock,
		tasks:           make(chan zombieCleanupTask, 500),
		rangeIDsInQueue: make(map[uint64]bool),
		store:           store,
	}
}

func (rj *replicaJanitor) nextAttemptTime(attemptNumber int) time.Time {
	backoff := float64(1*time.Second) * math.Pow(2, float64(attemptNumber))
	return rj.clock.Now().Add(time.Duration(backoff))
}

func isSoftDeleted(softDeletedPartitions []*rfpb.PartitionDescriptor, rd *rfpb.RangeDescriptor) bool {
	for _, p := range softDeletedPartitions {
		partDir := filestore.PartitionDirectoryPrefix + p.GetId() + "/"
		if bytes.HasPrefix(rd.GetStart(), []byte(partDir)) {
			return true
		}
	}
	return false
}

func setZombieAction(ss *zombieCleanupTask, rangeMap map[uint64]*rfpb.RangeDescriptor, softDeletedPartitions []*rfpb.PartitionDescriptor) *zombieCleanupTask {
	rd, foundRange := rangeMap[ss.rangeID]
	if foundRange {
		ss.rd = rd
		if isSoftDeleted(softDeletedPartitions, rd) {
			if ss.opened {
				ss.action = zombieCleanupStopReplica
				return ss
			} else {
				ss.action = zombieCleanupNoAction
				return ss
			}
		}

		if hasReplica(rd.GetReplicas(), ss.replicaID) || hasReplica(rd.GetStaging(), ss.replicaID) {
			ss.action = zombieCleanupNoAction
			return ss
		}
		if hasReplica(rd.GetRemoved(), ss.replicaID) {
			if rd.GetDeleted() {
				// This range descriptor is going to be deleted; remove the data directly.
				ss.action = zombieCleanupRemoveData
				return ss
			} else {
				ss.action = zombieCleanupNoAction
				return ss
			}
		}
		// The replica is a zombie, and it should be removed.
		ss.action = zombieCleanupRemoveReplica
		return ss
	}
	// This shard is in LogInfo, but not started and it's not found in
	// meta range; so we should remove the data of this shard so that
	// it won't be re-created during start-up
	ss.action = zombieCleanupRemoveData
	return ss
}

func (j *replicaJanitor) Start(ctx context.Context) {
	if j.scanInterval == 0 {
		return
	}
	eg := &errgroup.Group{}
	eg.Go(func() error {
		j.scan(ctx)
		return nil
	})
	eg.Go(func() error {
		for {
			select {
			case <-ctx.Done():
				return nil
			case task := <-j.tasks:
				action, err := j.removeZombie(ctx, task)
				metrics.RaftZombieCleanup.With(prometheus.Labels{
					metrics.StatusHumanReadableLabel: status.MetricsLabel(err),
				}).Inc()
				if err != nil {
					j.store.log.Errorf("failed to remove zombie c%dn%d: %s", task.rangeID, task.replicaID, err)
					task.attempts++
					task.nextAttemptTime = j.nextAttemptTime(task.attempts)
				} else {
					task.attempts = 0
					task.nextAttemptTime = time.Time{}
				}
				if action != zombieCleanupNoAction {
					if action != zombieCleanupWait {
						task.action = action
					}
					j.tasks <- task
				} else {
					j.store.log.Debugf("removed zombie c%dn%d", task.rangeID, task.replicaID)
					j.mu.Lock()
					delete(j.rangeIDsInQueue, task.rangeID)
					j.mu.Unlock()
				}
			}
		}
	})

	eg.Wait()

	for len(j.tasks) > 0 {
		<-j.tasks
	}
}

func (j *replicaJanitor) scan(ctx context.Context) {
	if j.scanInterval == 0 {
		return
	}
	timer := j.clock.NewTicker(j.scanInterval)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.Chan():
			if _, err := j.scanForZombies(ctx); err != nil {
				j.store.log.Warningf("replica janitor scan failed: %s", err)
			}
		}
	}
}

// scanForZombies queues a cleanup task for each local replica that shouldn't
// exist and each missing replica that should. It returns the IDs of the ranges
// it found work for, including ones whose task was already queued.
func (j *replicaJanitor) scanForZombies(ctx context.Context) ([]uint64, error) {
	nInfo := j.store.nodeHost.GetNodeHostInfo(dragonboat.NodeHostInfoOption{})
	rangeIDs := make([]uint64, 0, len(nInfo.ShardInfoList))
	shardStateMap := make(map[uint64]zombieCleanupTask, len(nInfo.LogInfo))

	// Add all the replicas on the machine to shardStateMap, including
	// replicas that are not currently open.
	for _, logInfo := range nInfo.LogInfo {
		if j.store.nodeHost.HasNodeInfo(logInfo.ShardID, logInfo.ReplicaID) {
			rangeIDs = append(rangeIDs, logInfo.ShardID)
			shardStateMap[logInfo.ShardID] = zombieCleanupTask{
				rangeID:   logInfo.ShardID,
				replicaID: logInfo.ReplicaID,
			}
		}
	}

	// Go through the list of replicas that are currently open on raft,
	// and mark them in shardStateMap
	for _, sInfo := range nInfo.ShardInfoList {
		ss, ok := shardStateMap[sInfo.ShardID]
		if ok {
			ss.shardInfo = sInfo
			ss.opened = true
			shardStateMap[sInfo.ShardID] = ss
		}
	}

	txnRecords, err := j.store.txnCoordinator.FetchTxnRecords(ctx, true /*=includeLive*/)
	if err != nil {
		return nil, status.WrapError(err, "failed to fetch txnRecords")
	}
	rangeIDsToSkip := make(set.Set[uint64])
	for _, tr := range txnRecords {
		for _, stmt := range tr.GetTxnRequest().GetStatements() {
			rangeIDsToSkip.Add(stmt.GetRange().GetRangeId())
		}
	}

	partitions, err := j.store.sender.FetchPartitionDescriptors(ctx)
	if err != nil {
		return nil, status.WrapError(err, "failed to fetch partitions")
	}

	// Skip the range of a partition that's in the progress of initialization
	softDeletedPartitions := []*rfpb.PartitionDescriptor{}
	for _, p := range partitions {
		if p.GetState() == rfpb.PartitionDescriptor_INITIALIZING {
			rangeIDsToSkip.Add(p.GetFirstRangeId())
		} else if p.GetState() == rfpb.PartitionDescriptor_SOFT_DELETED {
			softDeletedPartitions = append(softDeletedPartitions, p)
		}
	}

	// Fetch all range descriptors that should have a replica on this node.
	ranges, err := j.store.sender.FetchRangeDescriptors(ctx, &rfpb.FetchRangesRequest{
		RangeIds: rangeIDs,
		Nhid:     j.store.NHID(),
	})
	if err != nil {
		return nil, status.WrapError(err, "failed to lookup ranges by NHID")
	}
	rangeMap := make(map[uint64]*rfpb.RangeDescriptor, len(ranges))
	for _, rd := range ranges {
		rangeMap[rd.GetRangeId()] = rd
	}

	var found []uint64
	// Find zombie shards: shards that exist locally but shouldn't.
	for rangeID, ss := range shardStateMap {
		if rangeIDsToSkip.Contains(rangeID) {
			continue
		}
		newSS := setZombieAction(&ss, rangeMap, softDeletedPartitions)
		if newSS.action == zombieCleanupNoAction {
			continue
		}
		found = append(found, rangeID)
		// this is a zombie.
		j.mu.Lock()
		inQueue := j.rangeIDsInQueue[rangeID]
		j.mu.Unlock()
		if !inQueue {
			j.tasks <- *newSS
		}
		j.mu.Lock()
		j.rangeIDsInQueue[rangeID] = true
		j.mu.Unlock()
	}

	// Find missing shards: ranges that should have a replica on this node but don't.
	// This can happen when a range is split while this node is down.
	for _, rd := range ranges {
		rangeID := rd.GetRangeId()
		if rd.GetDeleted() || isSoftDeleted(softDeletedPartitions, rd) {
			continue
		}
		// Check if the shard has been opened on this node before. Skip if this
		// shard have been started in the past. We only deal with shards that
		// have never started here to prevent from accidentally starting a shard
		// that is stopped by other goroutines for example soft-deleting a
		// partition.
		if _, exists := shardStateMap[rangeID]; exists {
			continue
		}
		// Find our replica in the range descriptor.
		var ourReplica *rfpb.ReplicaDescriptor
		for _, r := range rd.GetReplicas() {
			if r.GetNhid() == j.store.NHID() {
				ourReplica = r
				break
			}
		}
		if ourReplica == nil {
			continue
		}
		found = append(found, rangeID)
		j.mu.Lock()
		inQueue := j.rangeIDsInQueue[rangeID]
		j.mu.Unlock()
		if !inQueue {
			j.store.log.Infof("Found missing shard c%dn%d, scheduling start", rangeID, ourReplica.GetReplicaId())
			j.tasks <- zombieCleanupTask{
				rangeID:   rangeID,
				replicaID: ourReplica.GetReplicaId(),
				rd:        rd,
				action:    zombieCleanupStartShard,
			}
		}
		j.mu.Lock()
		j.rangeIDsInQueue[rangeID] = true
		j.mu.Unlock()
	}

	metrics.RaftZombieCleanupTasks.Set(float64(len(j.tasks)))
	return found, nil
}

// ScanForZombiesForTest runs one replica janitor scan and returns the IDs of
// the ranges it found cleanup work for. It must not run at the same time as a
// scan started by the janitor's ticker.
func (s *Store) ScanForZombiesForTest(ctx context.Context) ([]uint64, error) {
	return s.replicaJanitor.scanForZombies(ctx)
}

func (j *replicaJanitor) removeZombie(ctx context.Context, task zombieCleanupTask) (zombieCleanupAction, error) {
	if task.action == zombieCleanupNoAction {
		return zombieCleanupNoAction, nil
	}

	if err := j.rateLimiter.Wait(ctx); err != nil {
		return task.action, err
	}

	if !task.nextAttemptTime.IsZero() && j.clock.Now().Before(task.nextAttemptTime) {
		return zombieCleanupWait, nil
	}

	if task.action == zombieCleanupStopReplica {
		if err := j.store.stopReplica(ctx, task.rangeID, task.replicaID); err != nil {
			return zombieCleanupStopReplica, status.WrapErrorf(err, "failed to stop replica c%dn%d", task.rangeID, task.replicaID)
		}
		return zombieCleanupNoAction, nil
	}

	if task.action == zombieCleanupStartShard {
		if task.rd == nil {
			return zombieCleanupNoAction, status.InternalErrorf("missing range descriptor for starting shard c%dn%d", task.rangeID, task.replicaID)
		}
		initialMembers := make(map[uint64]string, len(task.rd.GetReplicas()))
		for _, r := range task.rd.GetReplicas() {
			initialMembers[r.GetReplicaId()] = r.GetNhid()
		}
		j.store.log.Infof("Starting missing shard c%dn%d", task.rangeID, task.replicaID)
		_, err := j.store.StartShard(ctx, &rfpb.StartShardRequest{
			RangeId:       task.rangeID,
			ReplicaId:     task.replicaID,
			InitialMember: initialMembers,
		})
		if err != nil && !status.IsAlreadyExistsError(err) {
			return zombieCleanupStartShard, status.WrapErrorf(err, "failed to start shard c%dn%d", task.rangeID, task.replicaID)
		}
		return zombieCleanupNoAction, nil
	}

	log.Debugf("removing zombie c%dn%d, action=%d", task.rangeID, task.replicaID, task.action)
	removeDataReq := &rfpb.RemoveDataRequest{
		ReplicaId: task.replicaID,
	}
	if task.action == zombieCleanupRemoveData {
		if task.rd == nil {
			removeDataReq.RangeId = task.rangeID
		} else {
			removeDataReq.Range = task.rd
		}
	} else if task.action == zombieCleanupRemoveReplica {
		// fetched the up-to-date range from meta range
		var rd *rfpb.RangeDescriptor
		var err error
		removeReplicaReq := &rfpb.RemoveReplicaRequest{
			ReplicaId: task.replicaID,
		}

		if task.rd == nil {
			// When SplitRange failed in the middle, it can cause the shards to be
			// created without any range descriptors created.
			rd, err = j.store.newRangeDescriptorFromRaftMembership(ctx, task.rangeID)
			if err != nil {
				if errors.Is(err, dragonboat.ErrShardNotReady) || errors.Is(err, dragonboat.ErrShardNotFound) {
					// This can happen when SplitRange failed to initialize all initial members.
					// move on to stop replica
					log.Warningf("getMembership for c%dn%d failed: %s", task.rangeID, task.replicaID, err)
				} else {
					return zombieCleanupRemoveReplica, status.WrapErrorf(err, "failed to create range descriptor from meta range")
				}
			}
			// Set RangeId instead of Range in RemoveDataRequest and RemoveReplicaRequest to skip range descriptor check because there is
			// no range descriptor in meta range.
			removeDataReq.RangeId = task.rangeID
			removeReplicaReq.RangeId = task.rangeID
		} else {
			rd, err = j.store.validatedRangeAgainstMetaRange(ctx, task.rd)
			if err != nil {
				// Drop the task: a retry would use the same, possibly stale,
				// descriptor. The next scan makes a new task.
				return zombieCleanupNoAction, status.WrapErrorf(err, "failed to fetch up-to-date range descriptor from meta range")
			}

			if j.store.isLeader(task.rangeID, task.replicaID) && !rangeDescriptorHasReplica(rd, task.replicaID) {
				// The replica is not in the range descriptor; and if it is the
				// leader, we won't be able to call the sender to remove it from
				// raft membership. This is because, none of the replicas in the
				// range descriptor can get lease.
				if targetReplicaID := j.store.findTargetReplicaIDForLeadershipTransfer(ctx, rd, task.replicaID); targetReplicaID != 0 {
					if err := j.store.nodeHost.RequestLeaderTransfer(task.rangeID, targetReplicaID); err != nil {
						return zombieCleanupRemoveReplica, status.WrapErrorf(err, "failed to transfer leader for range %d from %d to %d", task.rangeID, task.replicaID, targetReplicaID)
					}
				}
			}
			removeReplicaReq.Range = rd
			removeDataReq.Range = rd
		}

		// Skip removeReplica if we don't have rd. This is possible when we were
		// not able to create rd from the membership because the shard is not
		// ready. In that case, we stopped the replica directly.
		if rd != nil {
			err = j.store.removeReplica(ctx, rd, removeReplicaReq)
			if err != nil {
				if errors.Is(err, dragonboat.ErrRejected) {
					// move on to stop replica
					log.Warningf("request to delete replica c%dn%d was rejected, attempting to stop: %s", task.rangeID, task.replicaID, err)
				} else {
					return zombieCleanupRemoveReplica, err
				}
			}
		}

		if removeDataReq.GetRange() != nil {
			// RemoveData only deletes the range data of a replica that is
			// marked as removed.
			rd, err = j.store.markZombieForRemoval(ctx, task.replicaID, rd)
			if err != nil {
				// Drop the task: the descriptor may have changed, and a
				// retry would use the old one. The next scan makes a new task.
				return zombieCleanupNoAction, status.WrapErrorf(err, "failed to mark zombie c%dn%d for removal", task.rangeID, task.replicaID)
			}
			removeDataReq.Range = rd
		}
	}

	_, err := j.store.RemoveData(ctx, removeDataReq)
	if err != nil {
		return zombieCleanupRemoveData, status.WrapErrorf(err, "failed to remove data")
	}
	return zombieCleanupNoAction, nil
}

func (s *Store) checkIfReplicasNeedSplitting(ctx context.Context, targetRangeSizeBytes int64, jitterFactor float64) {
	if s.driverQueue == nil {
		return
	}
	eventsCh := s.AddEventListener("splitRanges")
	for {
		select {
		case <-ctx.Done():
			return
		case e := <-eventsCh:
			switch e.EventType() {
			case events.EventRangeUsageUpdated:
				rangeUsageEvent := e.(events.RangeUsageEvent)
				rangeID := rangeUsageEvent.RangeDescriptor.GetRangeId()
				estimatedDiskBytes := rangeUsageEvent.ReplicaUsage.GetEstimatedDiskBytesUsed()
				metrics.RaftBytes.With(s.rangeMetricLabels(rangeUsageEvent.RangeDescriptor)).Set(float64(estimatedDiskBytes))
				if rangeID == constants.MetaRangeID {
					continue
				}
				if !s.leaseKeeper.HaveLease(ctx, rangeID) {
					continue
				}

				lowerBound := (1 - jitterFactor) * float64(targetRangeSizeBytes)
				if float64(estimatedDiskBytes) < lowerBound {
					continue
				}
				repl, err := s.GetReplica(rangeID)
				if err != nil {
					s.log.Errorf("failed to get replica with rangeID=%d: %s", rangeID, err)
					continue
				}
				s.driverQueue.MaybeAddRangeTask(ctx, repl)
			default:
				break
			}
		}
	}
}

func (s *Store) updateStoreUsageTag(ctx context.Context) {
	eventsCh := s.AddEventListener("updateTags")
	for {
		select {
		case <-ctx.Done():
			return
		case e := <-eventsCh:
			switch e.EventType() {
			case events.EventRangeUsageUpdated:
				rangeUsageEvent := e.(events.RangeUsageEvent)
				if !s.leaseKeeper.HaveLease(ctx, rangeUsageEvent.RangeDescriptor.GetRangeId()) {
					continue
				}
				s.updateTagsWorker.Enqueue()
			case events.EventRangeLeaseAcquired, events.EventRangeLeaseDropped:
				s.updateTagsWorker.Enqueue()
			default:
				break
			}
		}
	}
}

func (s *Store) usage(ctx context.Context) *rfpb.StoreUsage {
	su := &rfpb.StoreUsage{
		Node: s.NodeDescriptor(),
	}

	s.rangeMu.RLock()
	su.ReplicaCount = int64(len(s.openRanges))
	s.rangeMu.RUnlock()

	su.LeaseCount = s.leaseKeeper.LeaseCount(ctx)
	s.replicas.Range(func(key, value any) bool {
		r, _ := value.(*replica.Replica)
		readQPS, raftProposeQPS := r.QPS()
		su.ReadQps += readQPS
		su.RaftProposeQps += raftProposeQPS
		return true
	})

	fsu, err := s.getFileSystemUsage()
	if err != nil {
		log.Warningf("cannot get file system usage: %s", err)
	}
	su.TotalBytesUsed = int64(fsu.Used)
	su.TotalBytesFree = int64(fsu.Free)

	replicaInitDone := s.ReplicasInitDone()
	s.mu.Lock()
	stopped := s.stopped
	s.mu.Unlock()
	su.IsReady = replicaInitDone && !stopped
	return su
}

type replicaInitStatus int

const (
	replicaInitStatusStarted replicaInitStatus = iota
	replicaInitStatusCompleted
)

func replicaKey(rangeID, replicaID uint64) string {
	return fmt.Sprintf("%d-%d", rangeID, replicaID)
}

type replicaStatusWaiter struct {
	initStates sync.Map // map of replicaKey(rangeID-replicaID) -> replica init status
	scheduled  atomic.Bool
	readyOnce  sync.Once
	readyCh    chan struct{}

	log          log.Logger
	listener     *listener.RaftListener
	nodeReady    <-chan raftio.NodeInfo
	nodeUnloaded <-chan raftio.NodeInfo
	quitChan     chan struct{}
}

func newReplicaStatusWaiter(listener *listener.RaftListener, log log.Logger) *replicaStatusWaiter {
	return &replicaStatusWaiter{
		readyCh:      make(chan struct{}),
		log:          log,
		listener:     listener,
		nodeReady:    listener.AddNodeReadyListener(listenerID),
		nodeUnloaded: listener.AddNodeUnloadedListener(listenerID),
	}
}

// ReadyCh returns a channel that is closed once all replicas scheduled at
// startup have finished opening.
func (w *replicaStatusWaiter) ReadyCh() <-chan struct{} {
	return w.readyCh
}

// MarkAllScheduled marks that every replica present at startup has been
// registered via MarkStarted.
func (w *replicaStatusWaiter) MarkAllScheduled() {
	w.scheduled.Store(true)
	w.checkAllReady(false /*verbose*/)
}

func (w *replicaStatusWaiter) MarkStarted(rangeID, replicaID uint64) error {
	key := replicaKey(rangeID, replicaID)
	_, ok := w.initStates.Load(key)
	if ok {
		return status.InternalErrorf("c%dn%d has been configured", rangeID, replicaID)
	}

	w.initStates.Store(key, replicaInitStatusStarted)
	return nil
}

// MarkCompleted marks a startup replica as ready. Called both from NodeReady
// events and directly from UpdateRange so a dropped listener event cannot keep
// ReadyCh blocked.
func (w *replicaStatusWaiter) MarkCompleted(rangeID, replicaID uint64) {
	key := replicaKey(rangeID, replicaID)
	if _, ok := w.initStates.Load(key); ok {
		w.initStates.Store(key, replicaInitStatusCompleted)
		w.checkAllReady(false /*verbose*/)
	}
}

// StopWaiting stops waiting for a replica that was removed or unloaded.
func (w *replicaStatusWaiter) StopWaiting(rangeID, replicaID uint64) {
	w.initStates.Delete(replicaKey(rangeID, replicaID))
	w.checkAllReady(false /*verbose*/)
}

func (w *replicaStatusWaiter) InitStatus(rangeID, replicaID uint64) string {
	key := replicaKey(rangeID, replicaID)
	statusI, loaded := w.initStates.Load(key)
	if !loaded {
		return "unknown"
	}
	status := statusI.(replicaInitStatus)
	switch status {
	case replicaInitStatusStarted:
		return "started"
	case replicaInitStatusCompleted:
		return "completed"
	}
	return "unknown"
}

func (w *replicaStatusWaiter) Start(ctx context.Context) {
	for {
		select {
		case info, ok := <-w.nodeReady:
			if !ok {
				// channel was closed and drained
				continue
			}
			w.MarkCompleted(info.ShardID, info.ReplicaID)
		case info, ok := <-w.nodeUnloaded:
			if !ok {
				// channel was closed and drained
				continue
			}
			w.StopWaiting(info.ShardID, info.ReplicaID)
		case <-ctx.Done():
			w.listener.RemoveNodeReadyListener(listenerID)
			w.listener.RemoveNodeUnloadedListener(listenerID)
			return
		}
	}
}

func (w *replicaStatusWaiter) Done() bool {
	return w.checkAllReady(true /*verbose*/)
}

func (w *replicaStatusWaiter) checkAllReady(verbose bool) bool {
	select {
	case <-w.readyCh:
		return true
	default:
	}
	if !w.scheduled.Load() {
		return false
	}

	allReady := true
	w.initStates.Range(func(key, value any) bool {
		if status, ok := value.(replicaInitStatus); ok {
			if status == replicaInitStatusCompleted {
				return true
			}

			allReady = false
			if verbose {
				log.Infof("replica %s is not ready", key.(string))
			}
			return false
		}
		return true
	})

	if allReady {
		w.readyOnce.Do(func() { close(w.readyCh) })
		return true
	}
	return false
}

func (s *Store) ReplicasInitDone() bool {
	return s.replicaInitStatusWaiter.Done()
}

type updateTagsTask struct {
	// createdAt is the time at which this task was created
	createdAt time.Time
}

type updateTagsWorker struct {
	mu sync.Mutex // protects(lastExecutedAt, tasks)
	// lastExecutedAt is the time at which udpateTagsWorker finished execution.
	lastExecutedAt time.Time
	tasks          chan *updateTagsTask

	quitChan chan struct{}
	eg       errgroup.Group

	store *Store
}

func (w *updateTagsWorker) Enqueue() {
	task := &updateTagsTask{
		createdAt: time.Now(),
	}

	select {
	case w.tasks <- task:
		break
	default:
		alert.UnexpectedEvent(
			"update_tags_channel_buffer_full",
			"Failed to update tags: update tags task buffer is full")
	}
}

func (w *updateTagsWorker) Start() {
	w.quitChan = make(chan struct{})
	w.eg.Go(func() error {
		w.processUpdateTags()
		return nil
	})
}

func (w *updateTagsWorker) processUpdateTags() error {
	eg := &errgroup.Group{}
	eg.Go(func() error {
		for {
			select {
			case <-w.quitChan:
				return nil
			case task := <-w.tasks:
				w.handleTask(task)
			}
		}
	})
	eg.Wait()

	for len(w.tasks) > 0 {
		<-w.tasks
	}
	return nil

}

func (w *updateTagsWorker) Stop() {
	close(w.quitChan)

	w.store.log.Info("updateTagsWorker shutdown started")
	now := time.Now()
	defer func() {
		w.store.log.Infof("updateTagsWorker shutdown finished in %s", time.Since(now))
	}()
	if err := w.eg.Wait(); err != nil {
		w.store.log.Error(err.Error())
	}
}

func (w *updateTagsWorker) handleTask(task *updateTagsTask) {
	w.mu.Lock()
	if task.createdAt.Before(w.lastExecutedAt) {
		w.mu.Unlock()
		return
	}

	w.lastExecutedAt = time.Now()
	w.mu.Unlock()
	w.updateTags()
}

func (w *updateTagsWorker) updateTags() error {
	storeTags := make(map[string]string, 4)

	storeTags[constants.ZoneTag] = w.store.zone

	if podIndex := os.Getenv("MY_POD_INDEX"); podIndex != "" {
		storeTags[constants.PodIndexTag] = podIndex
	}

	storeTags[constants.GRPCAddressTag] = w.store.grpcAddr

	su := w.store.usage(w.store.egCtx)
	buf, err := proto.Marshal(su)
	if err != nil {
		return err
	}
	storeTags[constants.StoreUsageTag] = base64.StdEncoding.EncodeToString(buf)
	err = w.store.gossipManager.SetTags(storeTags)
	return err
}

type handleTaskFunc func(context.Context, *replica.Replica) error

type replicaWorker struct {
	name     string
	tasks    chan *replica.Replica
	handleFn handleTaskFunc
}

func (w *replicaWorker) Enqueue(repl *replica.Replica) {
	select {
	case w.tasks <- repl:
		break
	default:
		log.Warningf("%s queue full", w.name)
	}
}

func (w *replicaWorker) Start(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			for len(w.tasks) > 0 {
				<-w.tasks
			}
			return
		case repl := <-w.tasks:
			if err := w.handleFn(ctx, repl); err != nil {
				log.Warningf("%s failed to handle task: %s", w.name, err)
			}
		}
	}
}

// rangeGCWorker garbage-collects expired per-range state on the leaseholder:
// expired client sessions and expired txn rollback markers.
type rangeGCWorker struct {
	rateLimiter       *rate.Limiter
	lastExecutionTime sync.Map // map of uint64 rangeID -> the timestamp we last ran GC
	session           *client.Session
	clock             clockwork.Clock
	store             *Store
	clientSessionTTL  time.Duration
	// txnRollbackMarkerRetention is how long rollback markers are kept before GC.
	// 0 disables marker GC.
	txnRollbackMarkerRetention time.Duration

	*replicaWorker
}

func newRangeGCWorker(clock clockwork.Clock, store *Store, clientSessionTTL, txnRollbackMarkerRetention time.Duration) *rangeGCWorker {
	res := &rangeGCWorker{
		rateLimiter:                rate.NewLimiter(rate.Limit(deleteSessionsRateLimit), 1),
		store:                      store,
		lastExecutionTime:          sync.Map{},
		session:                    client.NewSessionWithClock(clock),
		clock:                      clock,
		clientSessionTTL:           clientSessionTTL,
		txnRollbackMarkerRetention: txnRollbackMarkerRetention,
	}
	res.replicaWorker = &replicaWorker{
		name:     "rangeGCWorker",
		tasks:    make(chan *replica.Replica, 10000),
		handleFn: res.gcExpiredRangeState,
	}
	return res
}

// Start runs the worker until ctx is done, then closes its session.
func (w *rangeGCWorker) Start(ctx context.Context) {
	defer w.session.Close()
	w.replicaWorker.Start(ctx)
}

// gcExpiredRangeState runs on the leaseholder and deletes expired per-range
// state in a single raft proposal: expired client sessions and (when enabled)
// expired txn rollback markers.
func (w *rangeGCWorker) gcExpiredRangeState(ctx context.Context, repl *replica.Replica) error {
	if repl.RangeID() == 0 {
		return nil
	}
	rd := w.store.lookupRange(repl.RangeID())
	lastExecutionTimeI, found := w.lastExecutionTime.Load(rd.GetRangeId())
	if found {
		lastExecutionTime, ok := lastExecutionTimeI.(time.Time)
		if ok {
			if w.clock.Since(lastExecutionTime) <= client.SessionLifetime() {
				// There is probably nothing to GC yet.
				return nil
			}
		} else {
			return status.InternalErrorf("unable to GC rangeID=%d: unable to parse lastExecutionTime", rd.GetRangeId())
		}
	}

	if !w.store.HaveLease(ctx, rd.GetRangeId()) {
		log.Infof("skip because the store doesn't have lease for range ID:= %d", rd.GetRangeId())
		// The replica doesn't have the lease right now. skip.
		return nil
	}

	if err := w.rateLimiter.Wait(ctx); err != nil {
		return err
	}
	now := w.clock.Now()
	bb := rbuilder.NewBatchBuilder().Add(&rfpb.DeleteSessionsRequest{
		CreatedAtUsec: now.Add(-w.clientSessionTTL).UnixMicro(),
	})
	// retention <= 0 disables marker GC; a positive retention must outlast any
	// coordinator so no late prepare can arrive after a marker is deleted.
	if w.txnRollbackMarkerRetention > 0 {
		cutoffUsec := now.Add(-w.txnRollbackMarkerRetention).UnixMicro()
		bb.Add(&rfpb.DeleteTxnRollbackMarkersBeforeRequest{CutoffUsec: cutoffUsec})
	}
	request, err := bb.ToProto()
	if err != nil {
		return status.WrapErrorf(err, "unable to GC rangeID=%d: unable to build request", rd.GetRangeId())
	}
	rsp, err := w.session.SyncProposeLocal(ctx, w.store.NodeHost(), repl.RangeID(), request)
	if err != nil {
		return status.WrapErrorf(err, "unable to GC rangeID=%d: SyncProposeLocal fails", rd.GetRangeId())
	}
	w.lastExecutionTime.Store(rd.GetRangeId(), now)
	if err := rbuilder.NewBatchResponseFromProto(rsp).AnyError(); err != nil {
		return status.WrapErrorf(err, "unable to GC rangeID=%d", rd.GetRangeId())
	}
	return nil
}

// GCExpiredRangeStateForTest runs one rangeGCWorker pass (expired sessions + txn
// rollback markers) for repl. Exported only for tests; production GC runs via
// scanReplicas enqueueing onto the worker.
func (s *Store) GCExpiredRangeStateForTest(ctx context.Context, repl *replica.Replica) error {
	return s.rangeGCWorker.gcExpiredRangeState(ctx, repl)
}

type SplitRangeTxn struct {
	TxnBuilder       *rbuilder.TxnBuilder
	NewRightRange    *rfpb.RangeDescriptor
	UpdatedLeftRange *rfpb.RangeDescriptor
}

func (s *Store) BuildTxnForRangeSplit(leftRange *rfpb.RangeDescriptor, newRangeID uint64, splitKey []byte, replicaIDs []uint64) (SplitRangeTxn, error) {
	res := SplitRangeTxn{}
	initialMembers := make(map[uint64]string, len(leftRange.GetReplicas()))
	replicas := make([]*rfpb.ReplicaDescriptor, 0, len(leftRange.GetReplicas()))

	for i, r := range leftRange.GetReplicas() {
		if r.GetNhid() == "" {
			return res, status.InternalErrorf("empty nhid in ReplicaDescriptor %+v", r)
		}
		replicaID := replicaIDs[i]
		replicas = append(replicas, &rfpb.ReplicaDescriptor{
			RangeId:   newRangeID,
			ReplicaId: replicaID,
			Nhid:      proto.String(r.GetNhid()),
		})
		initialMembers[replicaID] = r.GetNhid()
	}

	newRightRange := &rfpb.RangeDescriptor{
		Start:       splitKey,
		End:         bytes.Clone(leftRange.GetEnd()),
		PartitionId: leftRange.GetPartitionId(),
		RangeId:     newRangeID,
		Replicas:    replicas,
		Generation:  leftRange.GetGeneration() + 1,
	}

	updatedLeftRange := proto.Clone(leftRange).(*rfpb.RangeDescriptor)
	updatedLeftRange.End = splitKey
	updatedLeftRange.Generation += 1

	newLeftRangeBuf, err := proto.Marshal(updatedLeftRange)
	if err != nil {
		return res, err
	}
	oldLeftRangeBuf, err := proto.Marshal(leftRange)
	if err != nil {
		return res, err
	}
	newRightRangeBuf, err := proto.Marshal(newRightRange)
	if err != nil {
		return res, err
	}

	leftBatch := rbuilder.NewBatchBuilder()

	if err := addLocalRangeEdits(oldLeftRangeBuf, newLeftRangeBuf, leftBatch); err != nil {
		return res, err
	}
	// lock the left range when we prepare the transaction. Before we finalize
	// the transaction, we don't allow keys in the old left range to be written.
	leftBatch.SetLockMappedRange(true)

	rightBatch := rbuilder.NewBatchBuilder().Add(&rfpb.DirectWriteRequest{
		Kv: &rfpb.KV{
			Key:   constants.LocalRangeKey,
			Value: newRightRangeBuf,
		},
	})
	metaBatch := rbuilder.NewBatchBuilder()
	// Send a single request that:
	//  - CAS sets the newLeftRange value to newNewStartBuf
	//  - inserts the new newRightRangeBuf
	//
	// if the CAS fails, check the existing value
	//  if it's generation is past ours, ignore the error, we're out of date
	//  if the existing value already matches what we were trying to set, we're done.
	//  else return an error
	metaBatch.Add(&rfpb.CASRequest{
		Kv: &rfpb.KV{
			Key:   keys.RangeMetaKey(newRightRange.GetEnd()),
			Value: newRightRangeBuf,
		},
		ExpectedValue: oldLeftRangeBuf,
	}).Add(&rfpb.CASRequest{
		Kv: &rfpb.KV{
			Key:   keys.RangeMetaKey(updatedLeftRange.GetEnd()),
			Value: newLeftRangeBuf,
		},
	})
	mrd := s.sender.GetMetaRangeDescriptor()

	tb := rbuilder.NewTxn()
	leftStmt := tb.AddStatement()
	leftStmt = leftStmt.SetRangeDescriptor(leftRange).SetBatch(leftBatch)
	leftStmt.AddPostCommitHook(rfpb.TransactionHook_COMMIT, &rfpb.SnapshotClusterHook{})
	leftStmt.AddPostCommitHook(rfpb.TransactionHook_PREPARE, &rfpb.StartShardHook{
		RangeId:       newRangeID,
		InitialMember: initialMembers,
		CopyStart:     splitKey,
		CopyEnd:       leftRange.GetEnd(),
	})
	// Range Validation is required on the existing range to make sure that the
	// existing leader/range lease holder has the update-to-date range descriptor.
	// See go/raft-range-validation-in-txn.
	leftStmt.SetRangeValidationRequired(true)

	rightStmt := tb.AddStatement()
	rightStmt.SetRangeDescriptor(newRightRange).SetBatch(rightBatch)
	rightStmt.AddPostCommitHook(rfpb.TransactionHook_COMMIT, &rfpb.SnapshotClusterHook{})

	// No range validation b/c the range descriptor is a new one.
	// See go/raft-range-validation-in-txn
	rightStmt.SetRangeValidationRequired(false)

	metaStmt := tb.AddStatement()
	metaStmt.SetRangeDescriptor(mrd).SetBatch(metaBatch)
	// The meta range descriptor is from range cache and can be not-up-to date.
	// Validating meta range can make the txn difficult to succeed.
	// See go/raft-range-validation-in-txn.
	metaStmt.SetRangeValidationRequired(false)

	res.TxnBuilder = tb
	res.NewRightRange = newRightRange
	res.UpdatedLeftRange = updatedLeftRange
	return res, nil
}

func (s *Store) SplitRange(ctx context.Context, req *rfpb.SplitRangeRequest) (*rfpb.SplitRangeResponse, error) {
	startTime := time.Now()

	if req.GetRange() == nil {
		return nil, status.FailedPreconditionErrorf("no range provided to split: %+v", req)
	}
	if len(req.GetRange().GetReplicas()) == 0 {
		return nil, status.FailedPreconditionErrorf("no replicas in range: %+v", req.GetRange())
	}
	if rangeID := req.GetRange().GetRangeId(); !s.HaveLease(ctx, rangeID) {
		return nil, status.OutOfRangeErrorf("%s: no lease found for range: %d", constants.RangeLeaseInvalidMsg, rangeID)
	}

	// Validate the header to ensure we don't start new raft nodes if the
	// split is gonna fail later when the transaction is run on an out-of
	// -date range.
	remoteRD, err := s.validatedRangeAgainstMetaRange(ctx, req.GetRange())
	if err != nil {
		return nil, err
	}

	// Don't split while replicas are being added or removed.
	if len(remoteRD.GetStaging()) > 0 || len(remoteRD.GetRemoved()) > 0 {
		return nil, status.FailedPreconditionErrorf("range %d has %d staging and %d removed replicas; finish the replica changes before splitting", remoteRD.GetRangeId(), len(remoteRD.GetStaging()), len(remoteRD.GetRemoved()))
	}

	leftRange := remoteRD

	// Copy left range, because it's a pointer and will change when we
	// propose the split.
	leftRange = leftRange.CloneVT()
	rangeID := leftRange.GetRangeId()

	// Reserve new IDs for this cluster.
	newRangeID, err := s.ReserveRangeID(ctx)
	if err != nil {
		return nil, status.WrapErrorf(err, "could not reserve RangeID for range %d", rangeID)
	}

	// Find Split Point.
	fsp := rbuilder.NewBatchBuilder().Add(&rfpb.FindSplitPointRequest{}).SetHeader(req.GetHeader())
	fspRsp, err := client.SyncReadLocalBatch(ctx, s.nodeHost, rangeID, fsp, s.maxSingleOpTimeout)
	if err != nil {
		return nil, status.WrapErrorf(err, "find split point err")
	}
	splitPointResponse, err := fspRsp.FindSplitPointResponse(0)
	if err != nil {
		return nil, err
	}

	replicaIDs, err := s.reserveReplicaIDs(ctx, newRangeID, len(leftRange.GetReplicas()))
	if err != nil {
		return nil, status.WrapErrorf(err, "could not reserve replica IDs for new range %d", newRangeID)
	}

	splitRangeTxn, err := s.BuildTxnForRangeSplit(leftRange, newRangeID, splitPointResponse.GetSplitKey(), replicaIDs)
	if err != nil {
		return nil, status.WrapErrorf(err, "could not build txn for split range %d and range %d", rangeID, newRangeID)
	}

	if err := s.txnCoordinator.RunTxn(ctx, splitRangeTxn.TxnBuilder); err != nil {
		return nil, err
	}

	// Observe split duration.
	metrics.RaftSplitDurationUs.With(prometheus.Labels{
		metrics.RaftRangeIDLabel: strconv.Itoa(int(leftRange.GetRangeId())),
	}).Observe(float64(time.Since(startTime).Microseconds()))

	return &rfpb.SplitRangeResponse{
		Left:  splitRangeTxn.UpdatedLeftRange,
		Right: splitRangeTxn.NewRightRange,
	}, nil
}

// getLocalLastAppliedIndex returns the last applied index of the replica of a
// given range on the store
func (s *Store) getLocalLastAppliedIndex(header *rfpb.Header) (uint64, error) {
	r, _, err := s.validatedRange(header)
	if err != nil {
		return 0, err
	}
	return r.LastAppliedIndex()
}

func (s *Store) GetRemoteLastAppliedIndex(ctx context.Context, rd *rfpb.RangeDescriptor, replicaIdx int) (uint64, error) {
	r := rd.GetReplicas()[replicaIdx]
	client, err := s.apiClient.GetForReplica(ctx, r)
	if err != nil {
		return 0, status.UnavailableErrorf("failed to get client: %w", err)
	}
	readReq, err := rbuilder.NewBatchBuilder().Add(&rfpb.DirectReadRequest{
		Key: constants.LastAppliedIndexKey,
	}).ToProto()
	if err != nil {
		return 0, status.InternalErrorf("failed to construct direct read request: %w", err)
	}
	// To read a local key for a replica, we don't need to check whether the
	// replica has lease or not.
	header := header.New(rd, r, rfpb.Header_STALE)
	syncResp, err := client.SyncRead(ctx, &rfpb.SyncReadRequest{
		Header: header,
		Batch:  readReq,
	})
	if err != nil {
		return 0, status.WrapErrorf(err, "failed to read last index")
	}
	batchResp := rbuilder.NewBatchResponseFromProto(syncResp.GetBatch())
	readResponse, err := batchResp.DirectReadResponse(0)
	if err != nil {
		return 0, status.WrapErrorf(err, "failed to parse direct read response")
	}
	index := bytesToUint64(readResponse.GetKv().GetValue())
	return index, nil
}

// GetRemoteLastAppliedIndices queries remote stores to get a map from replica
// ID to last applied indices.
func (s *Store) GetRemoteLastAppliedIndices(ctx context.Context, rd *rfpb.RangeDescriptor, localReplica *replica.Replica) map[uint64]uint64 {
	res := make(map[uint64]uint64)
	for i, r := range rd.GetReplicas() {
		if r.GetReplicaId() == localReplica.ReplicaID() {
			continue
		}
		index, err := s.GetRemoteLastAppliedIndex(ctx, rd, i)
		if err != nil {
			s.log.Errorf("failed to get remote last applied index for replica %+v: %s", r, err)
			continue
		}
		res[r.GetReplicaId()] = index
	}
	return res
}

func (s *Store) waitForReplicaToCatchUp(ctx context.Context, rangeID uint64, desiredLastAppliedIndex uint64) error {
	start := time.Now()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			// continue with for loop
		}
		if r, err := s.GetReplica(rangeID); err == nil {
			if lastApplied, err := r.LastAppliedIndex(); err == nil {
				if lastApplied >= desiredLastAppliedIndex {
					s.log.Infof("Range %d took %s to catch up", rangeID, time.Since(start))
					break
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil
}

func (s *Store) GetMembership(ctx context.Context, rangeID uint64) (*dragonboat.Membership, error) {
	var membership *dragonboat.Membership
	var err error
	err = client.RunNodehostFn(ctx, s.maxSingleOpTimeout, func(ctx context.Context) error {
		// Get the config change index for this cluster.
		membership, err = s.nodeHost.SyncGetShardMembership(ctx, rangeID)
		if err != nil {
			return err
		}
		// Trick client.RunNodehostFn into running this again if we got a nil
		// membership back
		if membership == nil {
			return status.OutOfRangeErrorf("cluster not ready")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if membership == nil {
		return nil, status.InternalErrorf("nil cluster membership for range: %d", rangeID)
	}
	return membership, nil
}

func (s *Store) getConfigChangeID(ctx context.Context, rangeID uint64) (uint64, error) {
	membership, err := s.GetMembership(ctx, rangeID)
	if err != nil {
		return 0, err
	}
	return membership.ConfigChangeID, nil
}

// CheckRangeOverlaps checks whether there is an open range overlapped with the
// [start, end) in the request.
func (s *Store) CheckRangeOverlaps(ctx context.Context, req *rfpb.CheckRangeOverlapsRequest) (*rfpb.CheckRangeOverlapsResponse, error) {
	if req.GetStart() == nil || req.GetEnd() == nil {
		return nil, status.FailedPreconditionError("req.Start or req.End cannot be nil")
	}
	s.rangeMu.RLock()
	defer s.rangeMu.RUnlock()
	overlapping := s.rangeMap.GetOverlapping(req.GetStart(), req.GetEnd())
	rsp := &rfpb.CheckRangeOverlapsResponse{}
	for _, overlapped := range overlapping {
		rsp.Ranges = append(rsp.Ranges, overlapped.Val)
	}
	return rsp, nil
}

func (s *Store) validateAddReplicaRequest(ctx context.Context, req *rfpb.AddReplicaRequest) error {
	// Check the request looks valid.
	if len(req.GetRange().GetReplicas()) == 0 {
		return status.FailedPreconditionErrorf("No replicas in range: %+v", req.GetRange())
	}
	node := req.GetNode()
	if node.GetNhid() == "" || node.GetRaftAddress() == "" || node.GetGrpcAddress() == "" {
		return status.FailedPreconditionErrorf("Incomplete node descriptor: %+v", node)
	}

	rangeID := req.GetRange().GetRangeId()
	// Check this is a range we have and the range descriptor provided is up to date
	s.rangeMu.RLock()
	_, rangeOK := s.openRanges[rangeID]
	s.rangeMu.RUnlock()

	if !rangeOK {
		return status.OutOfRangeErrorf("%s: range %d", constants.RangeNotFoundMsg, rangeID)
	}

	if !s.HaveLease(ctx, req.GetRange().GetRangeId()) {
		return status.OutOfRangeErrorf("%s: no lease found for range: %d", constants.RangeLeaseInvalidMsg, rangeID)
	}

	remoteRD, err := s.validatedRangeAgainstMetaRange(ctx, req.GetRange())
	if err != nil {
		return err
	}

	for _, repl := range remoteRD.GetReplicas() {
		if repl.GetNhid() == node.GetNhid() {
			return status.AlreadyExistsErrorf("range %d is already on the node %q", req.GetRange().GetRangeId(), node.GetNhid())
		}
	}

	for _, repl := range remoteRD.GetRemoved() {
		if repl.GetNhid() == node.GetNhid() {
			return status.FailedPreconditionErrorf("range %d is being removed from node %q", req.GetRange().GetRangeId(), node.GetNhid())
		}
	}
	c, err := s.apiClient.Get(ctx, node.GetGrpcAddress())
	if err != nil {
		return status.WrapErrorf(err, "failed to get the client for the node %q", node.GetNhid())
	}

	// Check the target node doesn't have an overlapping range. An overlapping
	// range can be caused by a slow node that hasn't committed the split txn.
	// Since we don't support range merge operations, we don't need to worry
	// about the case where overlapping ranges occur between the check and when
	// the replica is added to the node.
	if remoteRD.GetStart() != nil && remoteRD.GetEnd() != nil {
		rsp, err := c.CheckRangeOverlaps(ctx, &rfpb.CheckRangeOverlapsRequest{
			Start: remoteRD.GetStart(),
			End:   remoteRD.GetEnd(),
		})
		if err != nil {
			return status.WrapErrorf(err, "failed to check range overlap on node %q", node.GetNhid())
		}

		for _, overlap := range rsp.GetRanges() {
			// If the range was added to the node, but the range descriptor was
			// not successfully updated to meta range, don't consider it as an
			// overlap range.
			if overlap.GetRangeId() != remoteRD.GetRangeId() || !bytes.Equal(overlap.GetStart(), remoteRD.GetStart()) || !bytes.Equal(overlap.GetEnd(), remoteRD.GetEnd()) {
				return status.FailedPreconditionErrorf("node %q has overlapping ranges, e.g. range_id: %d: [%q, %q)", node.GetNhid(), overlap.GetRangeId(), overlap.GetStart(), overlap.GetEnd())
			}
		}
	}

	return nil
}

// addNonVoting adds the range to the specified node.
func (s *Store) addNonVoting(ctx context.Context, rangeID uint64, newReplicaID uint64, node *rfpb.NodeDescriptor) error {
	// Get the config change index for adding a non-voter.
	configChangeID, err := s.getConfigChangeID(ctx, rangeID)
	if err != nil {
		return status.WrapErrorf(err, "failed to get config change ID")
	}

	// Propose the config change (this adds the node as a non-voter to the raft cluster).
	err = client.RunNodehostFn(ctx, s.maxSingleOpTimeout, func(ctx context.Context) error {
		return s.nodeHost.SyncRequestAddNonVoting(ctx, rangeID, newReplicaID, node.GetNhid(), configChangeID)
	})
	if err != nil {
		return status.WrapErrorf(err, "nodeHost.SyncRequestAddNonVoting failed (configChangeID=%d)", configChangeID)
	}
	return nil
}

func (s *Store) promoteToVoter(ctx context.Context, rd *rfpb.RangeDescriptor, newReplicaID uint64, node *rfpb.NodeDescriptor) error {
	// Start the cluster on the newly added node.
	lastAppliedIndex, err := s.getLocalLastAppliedIndex(&rfpb.Header{
		RangeId:    rd.GetRangeId(),
		Generation: rd.GetGeneration(),
	})
	if err != nil {
		return status.WrapErrorf(err, "failed to get last applied index")
	}
	c, err := s.apiClient.Get(ctx, node.GetGrpcAddress())
	if err != nil {
		return status.WrapErrorf(err, "failed to get the client for the node %q", node.GetNhid())
	}
	_, err = c.StartShard(ctx, &rfpb.StartShardRequest{
		RangeId:          rd.GetRangeId(),
		ReplicaId:        newReplicaID,
		Join:             true,
		LastAppliedIndex: lastAppliedIndex,
		IsNonVoting:      true,
	})
	if err != nil {
		if !status.IsAlreadyExistsError(err) {
			return status.WrapErrorf(err, "failed to start shard c%dn%d", rd.GetRangeId(), newReplicaID)
		}
	}
	// StartShard ensures the node is up-to-date. We can promote non-voter to voter.
	// Propose the config change (this adds the node as a non-voter to the raft cluster).
	// Get the config change index for promoting a non-voter to a voter
	configChangeID, err := s.getConfigChangeID(ctx, rd.GetRangeId())
	if err != nil {
		return status.WrapErrorf(err, "failed to get config change ID")
	}
	s.log.Infof("promote c%dn%d to voter, ccid=%d", rd.GetRangeId(), newReplicaID, configChangeID)
	err = client.RunNodehostFn(ctx, s.maxSingleOpTimeout, func(ctx context.Context) error {
		return s.nodeHost.SyncRequestAddReplica(ctx, rd.GetRangeId(), newReplicaID, node.GetNhid(), configChangeID)
	})
	if err != nil {
		if errors.Is(err, dragonboat.ErrRejected) {
			// SyncRequestAddReplica can be retried by RunNodehostFn. In some
			// rare cases, when it returns a temp dragonboat error such as system
			// busy, the config change can actually be applied in the background.
			// However, the next attempt of SyncRequestAddReplica can fail
			// because the config change ID is equal to the last applied change
			// id.
			membership, membershipErr := s.GetMembership(ctx, rd.GetRangeId())
			if membershipErr != nil {
				return status.InternalErrorf("nodeHost.SyncRequestAddReplica failed (configChangeID=%d): %w, and getMembership failed: %w", configChangeID, err, membershipErr)
			}
			for replicaID := range membership.Nodes {
				if replicaID == newReplicaID {
					// the replica has been promoted to the voter
					return nil
				}
			}
		}
		return status.WrapErrorf(err, "nodeHost.SyncRequestAddReplica failed (configChangeID=%d)", configChangeID)
	}
	return nil
}

type addReplicaState int

const (
	addReplicaStateAbsent addReplicaState = iota
	addReplicaStateNonVoter
	addReplicaStateVoter
)

// AddReplica adds a range to the node with the specified NHID.
// Pre-reqs are:
//   - The request must be valid and contain all information
//   - This node must be a member of the cluster that is being added to
//   - The provided range descriptor must be up to date
//
// Depending on whether and when the same request has run and failed in the past,
// there can be four potential states:
// 1. No replicas of the range is present on the node.
// 2. A replica has been added to the node as a non-voter.
// 3. A replica has been added to the node as a voter, but the range descriptor
// hasn't been updated.
// 4. The desired state: a replica has been added to the node as a voter, and the
// range descriptor has been updated.
//
// Therefore, AddReplica first queries raft to check which membership status the
// range is in with the specified node; and then move the state to the desired
// state.
func (s *Store) AddReplica(ctx context.Context, req *rfpb.AddReplicaRequest) (*rfpb.AddReplicaResponse, error) {
	if err := s.validateAddReplicaRequest(ctx, req); err != nil {
		return nil, err
	}

	rd := req.GetRange()
	rangeID := rd.GetRangeId()
	node := req.GetNode()

	// Check raft membership for the replica.
	replicaMembership, err := s.checkReplicaMembership(ctx, rangeID, node.GetNhid())
	if err != nil {
		return nil, err
	}

	state := addReplicaStateAbsent

	// check if staging replica is present

	// Determine the replica ID and the state.
	// When there was previous attempts to add the range to the specified node,
	// we should use the existing replicaID; otherwise, the request will be
	// rejected by raft.
	var newReplicaID uint64

	var existingStaging *rfpb.ReplicaDescriptor
	for _, repl := range rd.GetStaging() {
		if repl.GetNhid() == node.GetNhid() {
			existingStaging = repl
		}
	}

	if existingStaging != nil {
		newReplicaID = existingStaging.GetReplicaId()
		if replicaMembership.replicaID == 0 && replicaMembership.usedReplicaIDs.Contains(newReplicaID) {
			s.log.CtxWarningf(ctx, "staging replica c%dn%d is a replica previously used on raft", rangeID, newReplicaID)
			_, err = s.removeStagingReplicaFromRangeDescriptor(ctx, rangeID, newReplicaID, rd)
			if err != nil {
				return nil, status.WrapErrorf(err, "AddReplica failed to add staging replica c%dn%d on %q, staging replica id is previously used on raft, failed to clean up staging replica", rangeID, newReplicaID, node.GetNhid())
			}
			return nil, status.InternalErrorf("AddReplica failed to add staging replica c%dn%d on %q, staging replica id is previously used on raft. (staging replica is successfully removed)", rangeID, newReplicaID, node.GetNhid())
		}
		if replicaMembership.replicaID != 0 {
			if newReplicaID != replicaMembership.replicaID {
				errStr := fmt.Sprintf("c%dn%d is on nhid %q in staging replicas, but raft membership holds replica id %d", rangeID, newReplicaID, node.GetNhid(), replicaMembership.replicaID)
				alert.UnexpectedEvent("staging-replica-id-mismatch", errStr)
				return nil, status.InternalError(errStr)
			}
			if replicaMembership.isNonVoting {
				state = addReplicaStateNonVoter
			} else {
				state = addReplicaStateVoter
			}
		}
	} else {
		// Reserve a new replica ID for the replica to be added on the node.
		replicaIDs, err := s.reserveReplicaIDs(ctx, rangeID, 1)
		if err != nil {
			return nil, status.WrapErrorf(err, "AddReplica failed to add range(%d) to node %q: failed to reserve replica IDs", rangeID, node.GetNhid())
		}
		newReplicaID = replicaIDs[0]
		if replicaMembership.usedReplicaIDs.Contains(newReplicaID) {
			return nil, status.WrapErrorf(err, "AddReplica failed to add range(%d) to node %q: the reserved ID %d is previously used", rangeID, node.GetNhid(), newReplicaID)
		}
		rd, err = s.addStagingReplicaToRangeDescriptor(ctx, rangeID, newReplicaID, node.GetNhid(), rd)
		if err != nil {
			return nil, status.WrapErrorf(err, "AddReplica failed to add staging replica c%dn%d on %q", rangeID, newReplicaID, node.GetNhid())
		}
	}

	// addReplicaStateAbsent -> addReplicaStateNonVoter
	if state == addReplicaStateAbsent {
		if err = s.addNonVoting(ctx, rangeID, newReplicaID, node); err != nil {
			return nil, status.WrapErrorf(err, "AddReplica failed to add c%dn%d to node %q as a non-voter", rangeID, newReplicaID, node.GetNhid())
		}
		state = addReplicaStateNonVoter
	}

	if state == addReplicaStateNonVoter {
		if err = s.promoteToVoter(ctx, rd, newReplicaID, node); err != nil {
			return nil, status.WrapErrorf(err, "promote c%dn%d to voter failed", rd.GetRangeId(), newReplicaID)
		}
		state = addReplicaStateVoter
	}

	// Finally, update the range descriptor information to reflect the
	// membership of this new node in the range.
	rd, err = s.addReplicaToRangeDescriptor(ctx, rangeID, newReplicaID, rd)
	if err != nil {
		return nil, status.WrapErrorf(err, "AddReplica failed to add replica to range descriptor")
	}

	return &rfpb.AddReplicaResponse{
		Range: rd,
	}, nil
}

// RemoveReplica removes a new node from the specified cluster if pre-reqs are
// met. Pre-reqs are:
//   - The request must be valid and contain all information
//   - This node must be a member of the cluster that is being removed from
//   - The provided range descriptor must be up to date
func (s *Store) RemoveReplica(ctx context.Context, req *rfpb.RemoveReplicaRequest) (*rfpb.RemoveReplicaResponse, error) {
	rangeID := uint64(0)
	if r := req.GetRange(); r != nil {
		rangeID = r.GetRangeId()
	} else {
		rangeID = req.GetRangeId()
	}

	if rangeID == 0 {
		return nil, status.InvalidArgumentError("no range id is specified")
	}

	if !s.HaveLease(ctx, rangeID) {
		return nil, status.OutOfRangeErrorf("%s: no lease found for range: %d", constants.RangeLeaseInvalidMsg, rangeID)
	}

	rsp := &rfpb.RemoveReplicaResponse{}

	if req.GetRange() != nil {
		// Check this is a range we have.
		s.rangeMu.RLock()
		rd, rangeOK := s.openRanges[rangeID]
		s.rangeMu.RUnlock()

		if !rangeOK {
			return nil, status.OutOfRangeErrorf("%s: range %d", constants.RangeNotFoundMsg, req.GetRange().GetRangeId())
		}

		if rd.GetGeneration() != req.GetRange().GetGeneration() {
			return nil, status.OutOfRangeErrorf("%s: generation: %d  on store requested: %d", constants.RangeNotCurrentMsg, rd.GetGeneration(), req.GetRange().GetGeneration())
		}

		var replicaDesc *rfpb.ReplicaDescriptor
		replicas := append(rd.GetReplicas(), rd.GetStaging()...)
		for _, replica := range replicas {
			if replica.GetReplicaId() == req.GetReplicaId() {
				if replica.GetNhid() == s.NHID() {
					return nil, status.FailedPreconditionErrorf("cannot remove leader c%dn%d", rangeID, req.GetReplicaId())
				}
				replicaDesc = replica
				break
			}
		}

		var err error
		if replicaDesc != nil {
			// First, update the range descriptor information to reflect the
			// the node being removed.
			rd, err = s.markReplicaForRemovalFromRangeDescriptor(ctx, replicaDesc.GetRangeId(), replicaDesc.GetReplicaId(), req.GetRange())
			if err != nil {
				return nil, err
			}

			rsp.Range = rd
		}
	}

	if err := s.syncRequestDeleteReplica(ctx, rangeID, req.GetReplicaId()); err != nil {
		return rsp, status.WrapErrorf(err, "nodehost.SyncRequestDeleteReplica failed for c%dn%d", rangeID, req.GetReplicaId())
	}

	return rsp, nil
}

func (s *Store) reserveIDs(ctx context.Context, key []byte, n int) ([]uint64, error) {
	newVal, err := s.sender.Increment(ctx, key, uint64(n))
	if err != nil {
		return nil, err
	}
	ids := make([]uint64, 0, n)
	for i := 1; i <= n; i++ {
		ids = append(ids, newVal-uint64(n-i))
	}
	return ids, nil
}

func (s *Store) reserveReplicaIDs(ctx context.Context, rangeID uint64, n int) ([]uint64, error) {
	key := keys.MakeKey(constants.LastReplicaIDKeyPrefix, []byte(fmt.Sprintf("%d", rangeID)))
	return s.reserveIDs(ctx, key, n)
}

// ReserveReplicaIDsForTest reserves n replica IDs for rangeID, the way
// SplitRange does for a new range.
func (s *Store) ReserveReplicaIDsForTest(ctx context.Context, rangeID uint64, n int) ([]uint64, error) {
	return s.reserveReplicaIDs(ctx, rangeID, n)
}

func (s *Store) ReserveRangeID(ctx context.Context) (uint64, error) {
	ids, err := s.ReserveRangeIDs(ctx, 1)
	if err != nil {
		return 0, err
	}
	return ids[0], nil
}

func (s *Store) ReserveRangeIDs(ctx context.Context, n int) ([]uint64, error) {
	return s.reserveIDs(ctx, constants.LastRangeIDKey, n)
}

func addLocalRangeEdits(oldBuf, newBuf []byte, b *rbuilder.BatchBuilder) error {
	cas := &rfpb.CASRequest{
		Kv: &rfpb.KV{
			Key:   constants.LocalRangeKey,
			Value: newBuf,
		},
		ExpectedValue: oldBuf,
	}
	b.Add(cas)
	return nil
}

func addMetaRangeEdits(key, oldBuf, newBuf []byte, b *rbuilder.BatchBuilder) error {
	req := &rfpb.CASRequest{
		Kv: &rfpb.KV{
			Key:   key,
			Value: newBuf,
		},
		ExpectedValue: oldBuf,
	}
	b.Add(req)
	return nil
}

func (s *Store) GetTxnForRangeDescriptorUpdate(ctx context.Context, rangeID uint64, old, new *rfpb.RangeDescriptor) (*rbuilder.TxnBuilder, error) {
	oldBuf, err := proto.Marshal(old)
	if err != nil {
		return nil, err
	}
	newBuf, err := proto.Marshal(new)
	if err != nil {
		return nil, err
	}

	localBatch := rbuilder.NewBatchBuilder()
	if err := addLocalRangeEdits(oldBuf, newBuf, localBatch); err != nil {
		return nil, err
	}
	metaRangeDescriptorKey := keys.RangeMetaKey(new.GetEnd())

	mrd := s.sender.GetMetaRangeDescriptor()

	txn := rbuilder.NewTxn()
	metaRangeBatch := rbuilder.NewBatchBuilder()
	addMetaRangeEdits(metaRangeDescriptorKey, oldBuf, newBuf, metaRangeBatch)

	stmt := txn.AddStatement()
	stmt.SetRangeDescriptor(old).SetBatch(localBatch)
	// Range Validation is required on the existing range to make sure that the
	// existing leader/range lease holder has the update-to-date range descriptor.
	// See go/raft-range-validation-in-txn.
	stmt.SetRangeValidationRequired(true)

	stmt = txn.AddStatement()
	stmt.SetRangeDescriptor(mrd).SetBatch(metaRangeBatch)
	// No range validation for meta range. See
	// go/raft-range-validation-in-txn for more details.
	stmt.SetRangeValidationRequired(false)
	return txn, nil
}

func (s *Store) updateMetaRangeDescriptor(ctx context.Context, old, new *rfpb.RangeDescriptor) error {
	oldBuf, err := proto.Marshal(old)
	if err != nil {
		return err
	}
	newBuf, err := proto.Marshal(new)
	if err != nil {
		return err
	}

	localBatch := rbuilder.NewBatchBuilder()
	if err := addLocalRangeEdits(oldBuf, newBuf, localBatch); err != nil {
		return err
	}
	metaRangeDescriptorKey := keys.RangeMetaKey(new.GetEnd())

	addMetaRangeEdits(metaRangeDescriptorKey, oldBuf, newBuf, localBatch)

	batchProto, err := localBatch.ToProto()
	if err != nil {
		return err
	}
	rsp, err := s.sender.SyncPropose(ctx, constants.MetaRangePrefix, batchProto)
	if err != nil {
		return err
	}

	return rbuilder.NewBatchResponseFromProto(rsp).AnyError()
}

func (s *Store) UpdateRangeDescriptor(ctx context.Context, old, new *rfpb.RangeDescriptor) error {
	if old.GetRangeId() != new.GetRangeId() {
		return status.InvalidArgumentErrorf("range IDs do not match: old=%d, new=%d", old.GetRangeId(), new.GetRangeId())
	}
	rangeID := new.GetRangeId()
	s.log.Infof("start to update range descriptor for rangeID %d to gen %d", rangeID, new.GetGeneration())
	if rangeID == constants.MetaRangeID {
		if err := s.updateMetaRangeDescriptor(ctx, old, new); err != nil {
			return status.WrapErrorf(err, "failed to update range descriptor for rangeID=%d", rangeID)
		}
	} else {
		txn, err := s.GetTxnForRangeDescriptorUpdate(ctx, rangeID, old, new)
		if err != nil {
			return err
		}
		err = s.txnCoordinator.RunTxn(ctx, txn)
		if err != nil {
			return status.WrapErrorf(err, "failed to update range descriptor for rangeID=%d", rangeID)
		}
	}
	s.log.Infof("range descriptor for rangeID %d updated to gen %d", rangeID, new.GetGeneration())

	if stagingDiff := len(new.GetStaging()) - len(old.GetStaging()); stagingDiff != 0 {
		metrics.RaftIntermediateReplicaCount.With(prometheus.Labels{
			metrics.RaftRangeIDLabel: strconv.Itoa(int(rangeID)),
			metrics.RaftReplicaState: "staging",
		}).Add(float64(stagingDiff))
	}

	if removedDiff := len(new.GetRemoved()) - len(old.GetRemoved()); removedDiff != 0 {
		metrics.RaftIntermediateReplicaCount.With(prometheus.Labels{
			metrics.RaftRangeIDLabel: strconv.Itoa(int(rangeID)),
			metrics.RaftReplicaState: "removed",
		}).Add(float64(removedDiff))
	}

	return nil
}

func (s *Store) addStagingReplicaToRangeDescriptor(ctx context.Context, rangeID, replicaID uint64, nhid string, oldDescriptor *rfpb.RangeDescriptor) (*rfpb.RangeDescriptor, error) {
	newDescriptor := proto.Clone(oldDescriptor).(*rfpb.RangeDescriptor)
	newDescriptor.Staging = append(newDescriptor.GetStaging(), &rfpb.ReplicaDescriptor{
		RangeId:   rangeID,
		ReplicaId: replicaID,
		Nhid:      proto.String(nhid),
	})
	newDescriptor.Generation = oldDescriptor.GetGeneration() + 1
	if err := s.UpdateRangeDescriptor(ctx, oldDescriptor, newDescriptor); err != nil {
		return nil, err
	}
	return newDescriptor, nil
}

func (s *Store) addReplicaToRangeDescriptor(ctx context.Context, rangeID, replicaID uint64, oldDescriptor *rfpb.RangeDescriptor) (*rfpb.RangeDescriptor, error) {
	newDescriptor := proto.Clone(oldDescriptor).(*rfpb.RangeDescriptor)

	for i, replica := range newDescriptor.GetStaging() {
		if replica.GetReplicaId() == replicaID {
			newDescriptor.Replicas = append(newDescriptor.GetReplicas(), newDescriptor.Staging[i])
			newDescriptor.Staging = append(newDescriptor.Staging[:i], newDescriptor.Staging[i+1:]...)
			break
		}
	}
	newDescriptor.Generation = oldDescriptor.GetGeneration() + 1
	newDescriptor.LastAddedReplicaId = proto.Uint64(replicaID)
	newDescriptor.LastReplicaAddedAtUsec = proto.Int64(time.Now().UnixMicro())
	if err := s.UpdateRangeDescriptor(ctx, oldDescriptor, newDescriptor); err != nil {
		return nil, err
	}

	return newDescriptor, nil
}

func (s *Store) removeStagingReplicaFromRangeDescriptor(ctx context.Context, rangeID, replicaID uint64, oldDescriptor *rfpb.RangeDescriptor) (*rfpb.RangeDescriptor, error) {
	newDescriptor := proto.Clone(oldDescriptor).(*rfpb.RangeDescriptor)
	newDescriptor.Staging = slices.DeleteFunc(newDescriptor.Staging, func(repl *rfpb.ReplicaDescriptor) bool {
		return repl.GetReplicaId() == replicaID
	})

	newDescriptor.Generation = oldDescriptor.GetGeneration() + 1
	if err := s.UpdateRangeDescriptor(ctx, oldDescriptor, newDescriptor); err != nil {
		return nil, err
	}
	return newDescriptor, nil
}

func (s *Store) markReplicaForRemovalFromRangeDescriptor(ctx context.Context, rangeID, replicaID uint64, oldDescriptor *rfpb.RangeDescriptor) (*rfpb.RangeDescriptor, error) {
	newDescriptor := proto.Clone(oldDescriptor).(*rfpb.RangeDescriptor)
	for i, replica := range newDescriptor.Replicas {
		if replica.GetReplicaId() == replicaID {
			newDescriptor.Removed = append(newDescriptor.Removed, newDescriptor.Replicas[i])
			newDescriptor.Replicas = append(newDescriptor.Replicas[:i], newDescriptor.Replicas[i+1:]...)
			break
		}
	}
	for i, replica := range newDescriptor.Staging {
		if replica.GetReplicaId() == replicaID {
			newDescriptor.Removed = append(newDescriptor.Removed, newDescriptor.Staging[i])
			newDescriptor.Staging = append(newDescriptor.Staging[:i], newDescriptor.Staging[i+1:]...)
		}

	}
	newDescriptor.Generation = oldDescriptor.GetGeneration() + 1
	if newDescriptor.GetLastAddedReplicaId() == replicaID {
		newDescriptor.LastAddedReplicaId = nil
		newDescriptor.LastReplicaAddedAtUsec = nil
	}
	if err := s.UpdateRangeDescriptor(ctx, oldDescriptor, newDescriptor); err != nil {
		return nil, err
	}
	return newDescriptor, nil
}

// markZombieForRemoval adds a replica on this node that is not in the range
// descriptor to its removed list. That makes RemoveData delete the replica's
// range data, and keeps the range from being added to this node until then.
//
// It does nothing if the descriptor has another replica on this node, because
// the range data is then that replica's.
func (s *Store) markZombieForRemoval(ctx context.Context, replicaID uint64, oldDescriptor *rfpb.RangeDescriptor) (*rfpb.RangeDescriptor, error) {
	onThisNode := func(repl *rfpb.ReplicaDescriptor) bool {
		return repl.GetNhid() == s.NHID()
	}
	// A deleted range has no replicas left to apply a descriptor update.
	if oldDescriptor.GetDeleted() ||
		rangeDescriptorHasReplica(oldDescriptor, replicaID) ||
		slices.ContainsFunc(oldDescriptor.GetReplicas(), onThisNode) ||
		slices.ContainsFunc(oldDescriptor.GetStaging(), onThisNode) {
		return oldDescriptor, nil
	}
	newDescriptor := proto.Clone(oldDescriptor).(*rfpb.RangeDescriptor)
	newDescriptor.Removed = append(newDescriptor.Removed, &rfpb.ReplicaDescriptor{
		RangeId:   oldDescriptor.GetRangeId(),
		ReplicaId: replicaID,
		Nhid:      proto.String(s.NHID()),
	})
	newDescriptor.Generation = oldDescriptor.GetGeneration() + 1
	if err := s.UpdateRangeDescriptor(ctx, oldDescriptor, newDescriptor); err != nil {
		return nil, err
	}
	return newDescriptor, nil
}

func (s *Store) removeReplicaFromRangeDescriptor(ctx context.Context, rangeID, replicaID uint64, oldDescriptor *rfpb.RangeDescriptor) (*rfpb.RangeDescriptor, error) {
	s.log.Infof("removing c%dn%d from range descriptor", rangeID, replicaID)
	newDescriptor := proto.Clone(oldDescriptor).(*rfpb.RangeDescriptor)
	for i, replica := range newDescriptor.Removed {
		if replica.GetReplicaId() == replicaID {
			newDescriptor.Removed = append(newDescriptor.Removed[:i], newDescriptor.Removed[i+1:]...)
			break
		}
	}
	newDescriptor.Generation = oldDescriptor.GetGeneration() + 1

	if !newDescriptor.GetDeleted() {
		if err := s.UpdateRangeDescriptor(ctx, oldDescriptor, newDescriptor); err != nil {
			return nil, err
		}
		return newDescriptor, nil
	}

	// This descriptor is marked for deletion; so we only want to update it in
	// meta range and not in local range.
	batch := rbuilder.NewBatchBuilder()
	metaRangeDescriptorKey := keys.RangeMetaKey(newDescriptor.GetEnd())

	if len(newDescriptor.GetReplicas()) == 0 && len(newDescriptor.GetStaging()) == 0 && len(newDescriptor.GetRemoved()) == 0 {
		batch = batch.Add(&rfpb.DirectDeleteRequest{
			Key: metaRangeDescriptorKey,
		})

	} else {
		oldBuf, err := proto.Marshal(oldDescriptor)
		if err != nil {
			return nil, err
		}
		newBuf, err := proto.Marshal(newDescriptor)
		if err != nil {
			return nil, err
		}

		addMetaRangeEdits(metaRangeDescriptorKey, oldBuf, newBuf, batch)
	}

	batchProto, err := batch.ToProto()
	if err != nil {
		return nil, err
	}
	rsp, err := s.sender.SyncPropose(ctx, constants.MetaRangePrefix, batchProto)
	if err != nil {
		return nil, err
	}

	if err = rbuilder.NewBatchResponseFromProto(rsp).AnyError(); err != nil {
		return nil, err
	}
	return newDescriptor, nil
}

func (store *Store) scanReplicas(ctx context.Context, scanInterval time.Duration) {
	scanDelay := store.clock.NewTicker(scanInterval)
	for {
		select {
		case <-ctx.Done():
			return
		case <-scanDelay.Chan():
		}
		replicas := store.getLeasedReplicas(ctx)
		for _, repl := range replicas {
			if store.driverQueue != nil {
				store.driverQueue.MaybeAddRangeTask(ctx, repl)
			}
			store.rangeGCWorker.Enqueue(repl)
		}
	}
}

func bytesToUint64(buf []byte) uint64 {
	return binary.LittleEndian.Uint64(buf)
}

func (s *Store) GetReplicaStates(ctx context.Context, rd *rfpb.RangeDescriptor) map[uint64]constants.ReplicaState {
	localReplica, err := s.GetReplica(rd.GetRangeId())
	if err != nil {
		s.log.Errorf("GetReplicaStates failed to get replica(range_id=%d): %s", rd.GetRangeId(), err)
		return nil
	}
	if !s.isLeader(localReplica.RangeID(), localReplica.ReplicaID()) {
		// we are not the leader. we don't know whether the replica is behind
		// or not.
		return nil
	}
	curIndex, err := localReplica.LastAppliedIndex()
	if err != nil {
		s.log.Errorf("ReplicaIsBehind failed to get last applied index(range_id=%d): %s", rd.GetRangeId(), err)
		return nil
	}

	res := make(map[uint64]constants.ReplicaState, 0)
	for _, r := range rd.GetReplicas() {
		if r.GetReplicaId() == localReplica.ReplicaID() {
			res[r.GetReplicaId()] = constants.ReplicaStateCurrent
		} else {
			res[r.GetReplicaId()] = constants.ReplicaStateUnknown
		}
	}

	rd = s.lookupRange(localReplica.RangeID())
	indicesByReplicaID := s.GetRemoteLastAppliedIndices(ctx, rd, localReplica)
	for replicaID, index := range indicesByReplicaID {
		if index >= curIndex {
			res[replicaID] = constants.ReplicaStateCurrent
		} else {
			res[replicaID] = constants.ReplicaStateBehind
		}
	}
	return res
}

func (s *Store) TestingWaitForGC(ctx context.Context) error {
	return s.usages.TestingWaitForGC(ctx)
}

func (s *Store) TestingFlush() {
	s.db.Flush()
}

func (s *Store) refreshMetrics(ctx context.Context) {
	ticker := s.clock.NewTicker(metricsRefreshPeriod)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.Chan():
			if err := s.updatePebbleMetrics(); err != nil {
				log.Warningf("[%s] could not update pebble metrics: %s", constants.CacheName, err)
			}

			if fsu, err := s.getFileSystemUsage(); err != nil {
				log.Warningf("[%s] could not update file system usage: %s", constants.CacheName, err)
			} else {
				metrics.DiskCacheFilesystemTotalBytes.With(prometheus.Labels{metrics.CacheNameLabel: constants.CacheName}).Set(float64(fsu.Total))
				metrics.DiskCacheFilesystemAvailBytes.With(prometheus.Labels{metrics.CacheNameLabel: constants.CacheName}).Set(float64(fsu.Avail))
			}
			metrics.RaftStoreEventsChanSize.Set(float64(len(s.events)))
		}
	}
}

func (s *Store) getFileSystemUsage() (gosigar.FileSystemUsage, error) {
	fsu := gosigar.FileSystemUsage{}
	err := fsu.Get(s.rootDir)
	return fsu, err
}

// rangeMetricLabels builds the standard per-range labelset (range, nodehost,
// partition, zone) shared by the raft range metrics.
func (s *Store) rangeMetricLabels(rd *rfpb.RangeDescriptor) prometheus.Labels {
	return keys.RangeMetricLabels(rd, s.nodeHost.ID(), s.zone)
}

func (s *Store) setupPartitions(ctx context.Context) {
	if s.driverQueue == nil {
		return
	}
	ticker := s.clock.NewTicker(30 * time.Second) // Check every 30 seconds
	for {
		if s.partitionsAllInitialized {
			s.log.Infof("partitions are all initialized")
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.Chan():
			// Only run Process partitions on the meta range leader.
			if s.HasReplicaAndIsLeader(constants.MetaRangeID) {
				s.ProcessPartitions(ctx)
			}
		}
	}
}

func (s *Store) deletePartitions(ctx context.Context, partitionID string) error {
	// 1. Use directDelete to remove the partition descriptor
	partitionKey := keys.MakeKey(constants.PartitionPrefix, []byte(partitionID))
	batchBuilder := rbuilder.NewBatchBuilder().Add(&rfpb.DirectDeleteRequest{
		Key: partitionKey,
	})

	// 2. Use sender.LookupRangeDescriptorsForPartition to get all range descriptors for this partition
	rangeDescriptors, err := s.sender.LookupRangeDescriptorsForPartition(ctx, partitionID)
	if err != nil {
		return err
	}

	// 3. Add CAS requests to update each range descriptor
	// Set all replicas from the old one to the new rd's removed field
	for _, rd := range rangeDescriptors {
		// Create new range descriptor with replicas moved to removed field
		newRd := rd.CloneVT()

		// Move all current replicas to the removed field
		newRd.Removed = append(newRd.Removed, newRd.Replicas...)
		newRd.Replicas = nil

		// Move staging replicas to removed as well
		newRd.Removed = append(newRd.Removed, newRd.Staging...)
		newRd.Staging = nil

		// Increment generation for the change
		newRd.Generation++

		newRd.Deleted = true

		// Serialize the old and new range descriptors for CAS
		oldValue, err := proto.Marshal(rd)
		if err != nil {
			return err
		}
		newValue, err := proto.Marshal(newRd)
		if err != nil {
			return err
		}

		// Add CAS request to update the range descriptor
		rangeMetaKey := keys.RangeMetaKey(rd.GetEnd())
		batchBuilder.Add(&rfpb.CASRequest{
			Kv: &rfpb.KV{
				Key:   rangeMetaKey,
				Value: newValue,
			},
			ExpectedValue: oldValue,
		})
	}

	// Execute all the requests in a single batch
	batchProto, err := batchBuilder.ToProto()
	if err != nil {
		return err
	}

	retrier := retry.DefaultWithContext(ctx)
	for retrier.Next() {
		rsp, err := s.sender.SyncPropose(ctx, partitionKey, batchProto)
		if err != nil {
			return err
		}
		batchResp := rbuilder.NewBatchResponseFromProto(rsp)
		shouldRetry := false

		_, err = batchResp.DirectDeleteResponse(0)
		if err != nil {
			return err
		}

		for i := 1; i < batchResp.Len(); i++ {
			casRsp, err := batchResp.CASResponse(i)
			if err == nil {
				continue
			} else if status.IsFailedPreconditionError(err) && strings.Contains(err.Error(), constants.CASErrorMessage) {
				val := casRsp.GetKv().GetValue()
				cas := batchProto.GetUnion()[i].GetCas()
				if cas != nil {
					cas.ExpectedValue = val
					shouldRetry = true
				}
			} else {
				return err
			}
		}
		if !shouldRetry {
			return batchResp.AnyError()
		}
	}

	return status.InternalErrorf("failed to delete partition descriptor and update range descriptors: number of attempts exceeded")
}

func (s *Store) ProcessPartitions(ctx context.Context) {
	partitionsFromMetaRange, err := s.sender.FetchPartitionDescriptors(ctx)
	if err != nil {
		s.log.Warningf("Failed to fetch partitions from meta range: %s", err)
		return
	}

	s.log.Debugf("Found %d partitions in meta range", len(partitionsFromMetaRange))

	// Check if each store partition exists in the meta range partitions
	partitionsNeedsSetup := false
	for _, p := range s.partitions {
		var pd *rfpb.PartitionDescriptor
		for _, pFromMD := range partitionsFromMetaRange {
			if p.ID == pFromMD.GetId() {
				pd = pFromMD
				break
			}
		}

		if p.SoftDeleted {
			if pd == nil {
				// The partition descriptor was not added to the meta range in
				// the first place or has been cleaned up.
				continue
			}
			if pd.GetState() == rfpb.PartitionDescriptor_SOFT_DELETED {
				continue
			}

			partitionKey := keys.MakeKey(constants.PartitionPrefix, []byte(p.ID))
			oldBuf, err := proto.Marshal(pd)
			if err != nil {
				alert.UnexpectedEvent("raft-partition-descriptor-marshal-failure", "failed to marshal partition descriptor %v: %s", pd, err)
				continue
			}

			pd.State = rfpb.PartitionDescriptor_SOFT_DELETED
			newBuf, err := proto.Marshal(pd)
			if err != nil {
				alert.UnexpectedEvent("raft-partition-descriptor-marshal-failure", "failed to marshal partition descriptor %v: %s", pd, err)
				continue
			}

			err = s.sender.UpdatePartitionDescriptor(ctx, partitionKey, newBuf, oldBuf)
			if err != nil {
				s.log.Errorf("failed to set soft deleted for partition %q: %s", p.ID, err)
				partitionsNeedsSetup = true
			}
			metrics.RaftPartitionOperations.With(prometheus.Labels{
				metrics.PartitionID:              p.ID,
				metrics.RaftPartitionOpLabel:     "soft-delete",
				metrics.StatusHumanReadableLabel: status.MetricsLabel(err),
			}).Inc()
		} else {
			if pd != nil && pd.GetState() == rfpb.PartitionDescriptor_INITIALIZED {
				continue
			}

			// set up the partition
			s.driverQueue.MaybeAddPartitionTask(ctx, p, pd)
			partitionsNeedsSetup = true
		}
	}

	for _, pd := range partitionsFromMetaRange {
		if pd.GetState() != rfpb.PartitionDescriptor_SOFT_DELETED {
			continue
		}
		found := false
		for _, p := range s.partitions {
			if pd.GetId() == p.ID {
				found = true
				break
			}
		}
		if found {
			continue
		}

		err = s.deletePartitions(ctx, pd.GetId())
		if err != nil {
			s.log.Errorf("failed to delete partition and range descriptors for partition id %q: %s", pd.GetId(), err)
			partitionsNeedsSetup = true
		}
		metrics.RaftPartitionOperations.With(prometheus.Labels{
			metrics.PartitionID:              pd.GetId(),
			metrics.RaftPartitionOpLabel:     "hard-delete",
			metrics.StatusHumanReadableLabel: status.MetricsLabel(err),
		}).Inc()
	}

	if !partitionsNeedsSetup {
		s.partitionsAllInitialized = true
	}
}

// InitializeShardsForPartition is a wrapper so that the driver can call bringup.InitializeShardsForPartition.
func (s *Store) InitializeShardsForPartition(ctx context.Context, nodeGrpcAddrs map[string]string, partition disk.Partition) error {
	return bringup.InitializeShardsForPartition(ctx, s, nodeGrpcAddrs, partition)
}

func (s *Store) updatePebbleMetrics() error {
	db, err := s.leaser.DB()
	if err != nil {
		return err
	}
	defer db.Close()

	m := db.Metrics()
	om := s.oldMetrics

	s.metricsCollector.UpdateMetrics(m, om, constants.CacheName)
	s.oldMetrics = *m

	return nil
}
