// Internal test, unlike metadata_test.go: builds a Server directly rather than
// standing up a cluster through New().

package metadata

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/filestore"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/constants"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/raft/testutil"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/mockgcs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_server"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	mdpb "github.com/buildbuddy-io/buildbuddy/proto/metadata"
	rfpb "github.com/buildbuddy-io/buildbuddy/proto/raft"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	sgpb "github.com/buildbuddy-io/buildbuddy/proto/storage"
)

const testBlobName = "test-blob"

// gcsAtimeFixture wires a Server up to a mock GCS holding a single blob.
type gcsAtimeFixture struct {
	server *Server
	clock  *clockwork.FakeClock
	// callCount reports how many UpdateCustomTime calls GCS has seen.
	callCount func() int
}

func newGCSAtimeFixture(t *testing.T, ttlDays int64, threshold time.Duration) *gcsAtimeFixture {
	t.Helper()
	ctx := context.Background()
	clock := clockwork.NewFakeClockAt(time.Now())

	gcs := mockgcs.New(clock)
	require.NoError(t, gcs.SetBucketCustomTimeTTL(ctx, ttlDays))

	wc, err := gcs.ConditionalWriter(ctx, testBlobName, true /*=overwriteExisting*/, clock.Now(), 4)
	require.NoError(t, err)
	_, err = wc.Write([]byte("data"))
	require.NoError(t, err)
	require.NoError(t, wc.Commit())
	require.NoError(t, wc.Close())

	return &gcsAtimeFixture{
		server: &Server{
			clock:                   clock,
			fileStorer:              filestore.New(filestore.WithGCSBlobstore(gcs, "app-name"), filestore.WithClock(clock)),
			gcsTTLDays:              ttlDays,
			gcsAtimeUpdateThreshold: threshold,
		},
		clock:     clock,
		callCount: gcs.UpdateCustomTimeCallCount,
	}
}

// metadataWithCustomTime returns metadata for the fixture's blob, recording a
// custom time offsetFromNow from the current fake clock time.
func (f *gcsAtimeFixture) metadataWithCustomTime(offsetFromNow time.Duration) *sgpb.StorageMetadata_GCSMetadata {
	return &sgpb.StorageMetadata_GCSMetadata{
		BlobName:           testBlobName,
		LastCustomTimeUsec: f.clock.Now().Add(offsetFromNow).UnixMicro(),
	}
}

func TestMaybeUpdateGCSAtime_NilMetadataIsNoop(t *testing.T) {
	f := newGCSAtimeFixture(t, 7 /*=ttlDays*/, 0 /*=threshold*/)

	customTime, err := f.server.maybeUpdateGCSAtime(context.Background(), nil)
	require.NoError(t, err)
	require.Zero(t, customTime, "inline records have no GCS object to refresh")
	require.Equal(t, 0, f.callCount())
}

func TestMaybeUpdateGCSAtime_ZeroThresholdRefreshesEveryTime(t *testing.T) {
	f := newGCSAtimeFixture(t, 7 /*=ttlDays*/, 0 /*=threshold*/)
	md := f.metadataWithCustomTime(0)

	// The default threshold of 0 must preserve refresh-on-every-update.
	for i := 1; i <= 3; i++ {
		f.clock.Advance(time.Minute)
		customTime, err := f.server.maybeUpdateGCSAtime(context.Background(), md)
		require.NoError(t, err)
		require.Equal(t, f.clock.Now().UnixMicro(), customTime)
		require.Equal(t, i, f.callCount())
	}
}

func TestMaybeUpdateGCSAtime_WithinThresholdSkipsRefresh(t *testing.T) {
	f := newGCSAtimeFixture(t, 7 /*=ttlDays*/, 24*time.Hour /*=threshold*/)
	md := f.metadataWithCustomTime(-1 * time.Hour)

	customTime, err := f.server.maybeUpdateGCSAtime(context.Background(), md)
	require.NoError(t, err)
	require.Zero(t, customTime, "a refresh 1h ago is inside the 24h threshold")
	require.Equal(t, 0, f.callCount(), "no GCS call should be made")
}

func TestMaybeUpdateGCSAtime_PastThresholdRefreshes(t *testing.T) {
	f := newGCSAtimeFixture(t, 7 /*=ttlDays*/, 24*time.Hour /*=threshold*/)
	md := f.metadataWithCustomTime(-25 * time.Hour)

	customTime, err := f.server.maybeUpdateGCSAtime(context.Background(), md)
	require.NoError(t, err)
	require.Equal(t, f.clock.Now().UnixMicro(), customTime)
	require.Equal(t, 1, f.callCount())
}

func TestMaybeUpdateGCSAtime_PastTTLSkipsRefresh(t *testing.T) {
	f := newGCSAtimeFixture(t, 7 /*=ttlDays*/, 0 /*=threshold*/)
	md := f.metadataWithCustomTime(-8 * 24 * time.Hour)

	// A recorded custom time past the TTL means GCS lifecycle has likely
	// deleted the object already, so don't refresh it.
	customTime, err := f.server.maybeUpdateGCSAtime(context.Background(), md)
	require.NoError(t, err)
	require.Zero(t, customTime)
	require.Equal(t, 0, f.callCount())
}

func TestMaybeUpdateGCSAtime_TTLDisabledSkipsRefresh(t *testing.T) {
	f := newGCSAtimeFixture(t, 0 /*=ttlDays*/, 0 /*=threshold*/)
	md := f.metadataWithCustomTime(0)

	// With no bucket TTL there is no lifecycle deletion to defend against.
	customTime, err := f.server.maybeUpdateGCSAtime(context.Background(), md)
	require.NoError(t, err)
	require.Zero(t, customTime)
	require.Equal(t, 0, f.callCount())
}

func TestMaybeUpdateGCSAtime_FutureCustomTimeSkipsRefresh(t *testing.T) {
	f := newGCSAtimeFixture(t, 7 /*=ttlDays*/, 24*time.Hour /*=threshold*/)
	// A future-dated value means another node just refreshed the object (the
	// recorded value is only ever one we really wrote), so treat it as recent.
	md := f.metadataWithCustomTime(5 * time.Minute)

	customTime, err := f.server.maybeUpdateGCSAtime(context.Background(), md)
	require.NoError(t, err)
	require.Zero(t, customTime)
	require.Equal(t, 0, f.callCount())
}

func TestMaybeUpdateGCSAtime_FailedRefreshRecordsNoCustomTime(t *testing.T) {
	f := newGCSAtimeFixture(t, 7 /*=ttlDays*/, 0 /*=threshold*/)
	md := f.metadataWithCustomTime(0)
	md.BlobName = "does-not-exist"

	// Never report a custom time we didn't persist: recording one would
	// throttle refreshes of an object whose real custom time never moved.
	customTime, err := f.server.maybeUpdateGCSAtime(context.Background(), md)
	require.Error(t, err)
	require.Zero(t, customTime)
}

func TestGCSObjectMayBeExpired_RecentObject(t *testing.T) {
	f := newGCSAtimeFixture(t, 7 /*=ttlDays*/, 0 /*=threshold*/)
	md := f.metadataWithCustomTime(-1 * time.Hour)

	require.False(t, f.server.gcsObjectMayBeExpired(md))
}

func TestGCSObjectMayBeExpired_PastTTL(t *testing.T) {
	f := newGCSAtimeFixture(t, 7 /*=ttlDays*/, 0 /*=threshold*/)
	md := f.metadataWithCustomTime(-8 * 24 * time.Hour)

	require.True(t, f.server.gcsObjectMayBeExpired(md))
}

func TestGCSObjectMayBeExpired_WithinBufferOfTTL(t *testing.T) {
	f := newGCSAtimeFixture(t, 7 /*=ttlDays*/, 0 /*=threshold*/)
	// 30m short of the 7d TTL, but the 1h safety buffer pushes it over.
	md := f.metadataWithCustomTime(-(7*24*time.Hour - 30*time.Minute))

	require.True(t, f.server.gcsObjectMayBeExpired(md))
}

func TestGCSObjectMayBeExpired_TTLDisabled(t *testing.T) {
	f := newGCSAtimeFixture(t, 0 /*=ttlDays*/, 0 /*=threshold*/)
	md := f.metadataWithCustomTime(-8 * 24 * time.Hour)

	// No bucket TTL: nothing is reaped, so never treat it as expired.
	require.False(t, f.server.gcsObjectMayBeExpired(md))
}

func TestGCSObjectMayBeExpired_InlineRecord(t *testing.T) {
	// Inline records have no GCS object, so the TTL check does not apply.
	f := newGCSAtimeFixture(t, 7 /*=ttlDays*/, 0 /*=threshold*/)

	require.False(t, f.server.gcsObjectMayBeExpired(nil))
}

// newSingleStoreServer returns a Server backed by one store that holds every
// range.
func newSingleStoreServer(t *testing.T, grpcServerConfig grpc_server.GRPCServerConfig) *Server {
	t.Helper()
	ctx := context.Background()
	sf := testutil.NewStoreFactory(t)
	s1 := sf.NewStoreWithGRPCServerConfig(t, grpcServerConfig)
	sf.StartShard(t, ctx, s1)
	testutil.WaitForRangeLease(t, ctx, []*testutil.TestingStore{s1}, 1)
	testutil.WaitForRangeLease(t, ctx, []*testutil.TestingStore{s1}, 2)

	return &Server{
		env:        testenv.GetTestEnv(t),
		store:      s1.Store,
		fileStorer: filestore.New(),
		clock:      clockwork.NewRealClock(),
		accesses:   make(chan *accessTimeUpdate, 10),
	}
}

func testFileRecord() *sgpb.FileRecord {
	return &sgpb.FileRecord{
		Isolation: &sgpb.Isolation{
			CacheType:   rspb.CacheType_CAS,
			PartitionId: constants.DefaultPartitionID,
			GroupId:     interfaces.AuthAnonymousUser,
		},
		Digest:         &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 1},
		DigestFunction: repb.DigestFunction_SHA256,
	}
}

// Updates that are batched but not yet written when the server stops must
// still be written.
func TestAtimeUpdatesFlushedOnShutdown(t *testing.T) {
	ctx := context.Background()
	clock := clockwork.NewFakeClock()
	server := newSingleStoreServer(t, grpc_server.GRPCServerConfig{})
	server.clock = clock
	// Unbuffered, so a send returns only once the update loop has taken it.
	server.accesses = make(chan *accessTimeUpdate)
	fr := testFileRecord()

	_, err := server.Set(ctx, &mdpb.SetRequest{
		SetOperations: []*mdpb.SetRequest_SetOperation{{FileMetadata: &sgpb.FileMetadata{FileRecord: fr}}},
	})
	require.NoError(t, err)

	atimeCtx, atimeCancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	// The batch never fills, so only stopping the loop can flush it.
	go func() { done <- server.processAccessTimeUpdates(atimeCtx, 100 /*=atimeWriteBatchSize*/) }()
	key, err := filestore.RaftKey(fr)
	require.NoError(t, err)
	clock.Advance(time.Hour)
	server.accesses <- &accessTimeUpdate{key: key}
	atimeCancel()
	require.NoError(t, <-done)

	rsp, err := server.Get(ctx, &mdpb.GetRequest{FileRecords: []*sgpb.FileRecord{fr}})
	require.NoError(t, err)
	require.Equal(t, clock.Now().UnixMicro(), rsp.GetFileMetadatas()[0].GetLastAccessUsec())
}

// Writes must set the header on the batch, not only on the request. Otherwise
// the replica doesn't notice if the range changes before it applies the batch.
func TestWritesSetBatchHeader(t *testing.T) {
	// The last request the store received for each kind of write.
	var mu sync.Mutex
	var setReq, atimeReq, deleteReq *rfpb.SyncProposeRequest
	interceptor := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if r, ok := req.(*rfpb.SyncProposeRequest); ok && len(r.GetBatch().GetUnion()) > 0 {
			mu.Lock()
			switch r.GetBatch().GetUnion()[0].GetValue().(type) {
			case *rfpb.RequestUnion_Set:
				setReq = r.CloneVT()
			case *rfpb.RequestUnion_UpdateAtime:
				atimeReq = r.CloneVT()
			case *rfpb.RequestUnion_Delete:
				deleteReq = r.CloneVT()
			}
			mu.Unlock()
		}
		return handler(ctx, req)
	}

	ctx := context.Background()
	server := newSingleStoreServer(t, grpc_server.GRPCServerConfig{
		ExtraChainedUnaryInterceptors: []grpc.UnaryServerInterceptor{interceptor},
	})
	fr := testFileRecord()

	_, err := server.Set(ctx, &mdpb.SetRequest{
		SetOperations: []*mdpb.SetRequest_SetOperation{{FileMetadata: &sgpb.FileMetadata{FileRecord: fr}}},
	})
	require.NoError(t, err)

	atimeCtx, atimeCancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- server.processAccessTimeUpdates(atimeCtx, 1 /*=atimeWriteBatchSize*/) }()
	key, err := filestore.RaftKey(fr)
	require.NoError(t, err)
	server.sendAccessTimeUpdate(atimeUpdateData{key: key})
	server.TestingFlushAtimeUpdates()
	atimeCancel()
	require.NoError(t, <-done)

	_, err = server.Delete(ctx, &mdpb.DeleteRequest{
		DeleteOperations: []*mdpb.DeleteRequest_DeleteOperation{{FileRecord: fr}},
	})
	require.NoError(t, err)

	mu.Lock()
	defer mu.Unlock()
	for name, req := range map[string]*rfpb.SyncProposeRequest{
		"Set":         setReq,
		"UpdateAtime": atimeReq,
		"Delete":      deleteReq,
	} {
		require.NotNil(t, req, "%s: no request", name)
		require.NotZero(t, req.GetBatch().GetHeader().GetGeneration(), "%s: no generation on the batch", name)
		require.True(t, proto.Equal(req.GetHeader(), req.GetBatch().GetHeader()), "%s: batch header %v, want %v", name, req.GetBatch().GetHeader(), req.GetHeader())
	}
}
