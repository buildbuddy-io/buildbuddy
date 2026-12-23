package vfs_server_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/container"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/filecache"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/vfs_server"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/vfscommon"
	"github.com/buildbuddy-io/buildbuddy/server/cache/dirtools"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/byte_stream_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/content_addressable_storage_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/util/hash"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/google/go-cmp/cmp"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"

	bspb "github.com/buildbuddy-io/buildbuddy/proto/bytestream"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
	vfspb "github.com/buildbuddy-io/buildbuddy/proto/vfs"
	gstatus "google.golang.org/grpc/status"
)

func testEnv(t *testing.T) (*testenv.TestEnv, context.Context) {
	env := testenv.GetTestEnv(t)
	ctx := context.Background()
	ctx, err := prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
	require.NoError(t, err)
	casServer, err := content_addressable_storage_server.NewContentAddressableStorageServer(env)
	require.NoError(t, err)
	byteStreamServer, err := byte_stream_server.NewByteStreamServer(env)
	require.NoError(t, err)
	grpcServer, runFunc, lis := testenv.RegisterLocalGRPCServer(t, env)
	repb.RegisterContentAddressableStorageServer(grpcServer, casServer)
	bspb.RegisterByteStreamServer(grpcServer, byteStreamServer)
	go runFunc()

	conn, err := testenv.LocalGRPCConn(t, ctx, lis)
	require.NoError(t, err)
	env.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))
	env.SetByteStreamClient(bspb.NewByteStreamClient(conn))
	filecacheRootDir := testfs.MakeTempDir(t)
	fileCacheMaxSizeBytes := int64(10e9)
	fc, err := filecache.NewFileCache(filecacheRootDir, fileCacheMaxSizeBytes, false)
	require.NoError(t, err)
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)
	return env, ctx
}

func setFile(t *testing.T, env *testenv.TestEnv, ctx context.Context, instanceName, data string) *repb.Digest {
	dataBytes := []byte(data)
	hashString := hash.String(data)
	d := &repb.Digest{
		Hash:      hashString,
		SizeBytes: int64(len(dataBytes)),
	}
	r := &rspb.ResourceName{
		Digest:       d,
		CacheType:    rspb.CacheType_CAS,
		InstanceName: instanceName,
	}
	env.GetCache().Set(ctx, r, dataBytes)
	t.Logf("Added digest %s/%d to cache (content: %q)", d.GetHash(), d.GetSizeBytes(), data)
	return d
}

func requireSyscallError(t *testing.T, err error, errno syscall.Errno) {
	s, ok := gstatus.FromError(err)
	if !ok {
		assert.FailNow(t, "Expected an RPC status error", "error: %s", err)
	}
	for _, d := range s.Details() {
		if se, ok := d.(*vfspb.SyscallError); ok {
			require.Equal(t, errno, syscall.Errno(se.Errno))
			return
		}
	}
	assert.FailNow(t, "RPC status error did not contain a syscall error number", "RPC error: %s", err)
}

func newServer(t *testing.T) (*vfs_server.Server, environment.Env) {
	env := testenv.GetTestEnv(t)
	tmpDir := testfs.MakeTempDir(t)

	server, err := vfs_server.New(env, tmpDir)
	require.NoError(t, err)
	return server, env
}

func newServerWithEnv(t *testing.T) (context.Context, *testenv.TestEnv, *vfs_server.Server, string) {
	env, ctx := testEnv(t)
	tmpDir := testfs.MakeTempDir(t)

	server, err := vfs_server.New(env, tmpDir)
	require.NoError(t, err)
	return ctx, env, server, tmpDir
}

func writeToVFS(t *testing.T, server *vfs_server.Server, name string, content string) uint64 {
	ctx := context.Background()

	rsp, err := server.Lookup(ctx, &vfspb.LookupRequest{ParentId: vfscommon.RootInodeId, Name: name})
	var id, handleID uint64
	if err == nil {
		openRsp, err := server.Open(ctx, &vfspb.OpenRequest{
			Id:    rsp.GetId(),
			Flags: uint32(os.O_TRUNC | os.O_RDWR),
		})
		require.NoError(t, err)
		id = rsp.GetId()
		handleID = openRsp.GetHandleId()
	} else {
		createRsp, err := server.Create(ctx, &vfspb.CreateRequest{
			ParentId: vfscommon.RootInodeId,
			Name:     name,
			Mode:     0644,
			Flags:    uint32(os.O_CREATE | os.O_RDWR),
		})
		require.NoError(t, err)
		id = createRsp.GetId()
		handleID = createRsp.GetHandleId()
	}
	defer func() {
		_, err := server.Release(ctx, &vfspb.ReleaseRequest{
			HandleId: handleID,
		})
		require.NoError(t, err, "release %s", name)
	}()
	_, err = server.Write(ctx, &vfspb.WriteRequest{
		HandleId: handleID,
		Data:     []byte(content),
	})
	require.NoError(t, err, "write %s", name)
	return id
}

func readFromVFS(t *testing.T, server *vfs_server.Server, name string) string {
	ctx := context.Background()
	rsp, err := server.Lookup(ctx, &vfspb.LookupRequest{ParentId: vfscommon.RootInodeId, Name: name})
	require.NoError(t, err)

	f, err := server.Open(ctx, &vfspb.OpenRequest{
		Id:    rsp.GetId(),
		Flags: uint32(os.O_RDONLY)},
	)
	require.NoError(t, err, "open %s", name)
	defer func() {
		_, err := server.Release(ctx, &vfspb.ReleaseRequest{
			HandleId: f.GetHandleId(),
		})
		require.NoError(t, err, "release %s", name)
	}()
	res, err := server.Read(ctx, &vfspb.ReadRequest{
		HandleId: f.GetHandleId(),
		NumBytes: 10_000,
	})
	require.NoError(t, err, "read %s", name)
	return string(res.Data)
}

func prepare(t *testing.T, env environment.Env, server *vfs_server.Server, tree *repb.Tree) {
	tf, err := dirtools.NewTreeFetcher(t.Context(), env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{})
	require.NoError(t, err)
	_, err = server.Prepare(t.Context(), &container.FileSystemLayout{Inputs: tree}, tf)
	require.NoError(t, err)
}

type evictingFileCache struct {
	interfaces.FileCache
	once sync.Once
}

func (fc *evictingFileCache) Open(ctx context.Context, node *repb.FileNode) (*os.File, error) {
	fc.once.Do(func() {
		fc.FileCache.DeleteFile(ctx, node)
	})
	return fc.FileCache.Open(ctx, node)
}

func TestCASFileFetchedOnDemand(t *testing.T) {
	ctx, env, server, _ := newServerWithEnv(t)
	d := setFile(t, env, ctx, "", "only fetched after open")
	fileNode := &repb.FileNode{Name: "input.txt", Digest: d}
	layout := &container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{Root: &repb.Directory{
			Files: []*repb.FileNode{fileNode},
		}},
	}

	_, err := server.Prepare(ctx, layout, nil)
	require.NoError(t, err)
	require.False(t, env.GetFileCache().ContainsFile(ctx, fileNode))

	require.Equal(t, "only fetched after open", readFromVFS(t, server, "input.txt"))
	require.True(t, env.GetFileCache().ContainsFile(ctx, fileNode))
	stats := server.ComputeStats()
	require.EqualValues(t, 1, stats.GetCasFilesAccessedCount())
	require.EqualValues(t, 1, stats.GetFileDownloadCount())
	require.Equal(t, d.GetSizeBytes(), stats.GetFileDownloadSizeBytes())
}

type failingByteStreamClient struct {
	bspb.ByteStreamClient
	err      error
	failures int
	attempts int
}

func (c *failingByteStreamClient) Read(ctx context.Context, req *bspb.ReadRequest, opts ...grpc.CallOption) (bspb.ByteStream_ReadClient, error) {
	c.attempts++
	if c.attempts <= c.failures {
		return nil, c.err
	}
	return c.ByteStreamClient.Read(ctx, req, opts...)
}

func TestCASFileDownloadRetried(t *testing.T) {
	ctx, env, server, _ := newServerWithEnv(t)
	contents := "download succeeds after retrying"
	d := setFile(t, env, ctx, "", contents)
	client := &failingByteStreamClient{
		ByteStreamClient: env.GetByteStreamClient(),
		err:              status.UnavailableError("cache unavailable"),
		failures:         2,
	}
	env.SetByteStreamClient(client)
	_, err := server.Prepare(ctx, &container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
			{Name: "input.txt", Digest: d},
		}}},
	}, nil)
	require.NoError(t, err)

	// GetBlob's existing retries recover the download without poisoning the
	// action result or its contents.
	require.Equal(t, contents, readFromVFS(t, server, "input.txt"))
	require.Equal(t, 3, client.attempts)
	require.NoError(t, server.TaskError())
}

func TestInputFileOpener_OpenForTask_RecordsAccessedPaths(t *testing.T) {
	ctx, env, _, _ := newServerWithEnv(t)
	d := setFile(t, env, ctx, "", "contents")
	opener := vfs_server.NewInputFileOpener(env, "" /*=remoteInstanceName*/, repb.DigestFunction_SHA256, nil /*=inputFetcher*/)

	// Initially, AccessedPaths should be empty but not nil, since the executor
	// treats nil as "the accessed paths weren't recorded" and skips uploading
	// them.
	noPaths := opener.AccessedPaths()
	require.Equal(t, []string{}, noPaths)

	// Access the same file twice.
	for range 2 {
		f, err := opener.OpenForTask(ctx, "dir/input.txt", &repb.FileNode{Name: "input.txt", Digest: d})
		require.NoError(t, err)
		err = f.Close()
		require.NoError(t, err)
	}

	// The file should appear exactly once in the list.
	paths := opener.AccessedPaths()
	require.Equal(t, []string{"dir/input.txt"}, paths)
}

func TestInputFileOpener_PinnedInputEvicted_OpensWithoutDownloading(t *testing.T) {
	ctx, env, _, _ := newServerWithEnv(t)
	fc, err := filecache.NewFileCache(testfs.MakeTempDir(t), 100_000 /*=maxSizeBytes*/, false)
	require.NoError(t, err)
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)
	node := &repb.FileNode{Name: "input.txt", Digest: setFile(t, env, ctx, "", "contents")}
	tree := &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{node}}}
	tf, err := dirtools.NewTreeFetcher(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{PinFiles: true})
	require.NoError(t, err)
	_, err = tf.Start()
	require.NoError(t, err)
	_, err = tf.Wait()
	require.NoError(t, err)

	// Add files to the file cache until it evicts the input.
	for i := range 10 {
		contents := bytes.Repeat([]byte{byte(i)}, 50_000)
		d, err := digest.Compute(bytes.NewReader(contents), repb.DigestFunction_SHA256)
		require.NoError(t, err)
		_, err = fc.Write(ctx, &repb.FileNode{Digest: d}, contents)
		require.NoError(t, err)
	}
	require.False(t, fc.ContainsFile(ctx, node))
	client := &failingByteStreamClient{err: status.UnavailableError("cache unavailable"), failures: 100}
	env.SetByteStreamClient(client)
	opener := vfs_server.NewInputFileOpener(env, "" /*=remoteInstanceName*/, repb.DigestFunction_SHA256, tf)

	f, err := opener.OpenForTask(ctx, "input.txt", node)

	require.NoError(t, err)
	defer f.Close()
	b, err := io.ReadAll(f)
	require.NoError(t, err)
	require.Equal(t, "contents", string(b))
	require.Equal(t, 0, client.attempts)
	// The evicted file should be deleted once it is unpinned.
	tf.UnpinFiles()
	require.NoFileExists(t, f.Name())
}

func TestFailedPrefetchRetriedFromCAS(t *testing.T) {
	ctx, env, server, _ := newServerWithEnv(t)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	contents := "downloaded without the failed prefetcher"
	d := &repb.Digest{Hash: hash.String(contents), SizeBytes: int64(len(contents))}
	layout := &container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
			{Name: "a.txt", Digest: d},
			{Name: "b.txt", Digest: d},
		}}},
	}

	// Prefetch fails because the input is initially unavailable in CAS.
	fetcher, err := dirtools.NewTreeFetcher(ctx, env, "", repb.DigestFunction_SHA256, layout.Inputs, &dirtools.DownloadTreeOpts{})
	require.NoError(t, err)
	_, err = fetcher.Start()
	require.NoError(t, err)
	_, err = fetcher.Wait()
	require.Error(t, err)
	setFile(t, env, ctx, "", contents)
	_, err = server.Prepare(ctx, layout, fetcher)
	require.NoError(t, err)

	// Every reader must observe the prefetch failure and fall back to CAS,
	// including readers that arrive after an earlier reader consumed the error.
	require.Equal(t, contents, readFromVFS(t, server, "a.txt"))
	require.Equal(t, contents, readFromVFS(t, server, "b.txt"))
	require.NoError(t, server.TaskError())
}

func TestCASFileDownloadErrorRetainedUntilNextTask(t *testing.T) {
	for _, testCase := range []struct {
		name         string
		err          error
		code         codes.Code
		wantAttempts int
	}{
		{name: "missing", err: status.NotFoundError("blob evicted"), code: codes.FailedPrecondition, wantAttempts: 1},
		{name: "unavailable", err: status.UnavailableError("cache unavailable"), code: codes.Unavailable, wantAttempts: 4},
		{name: "timeout", err: status.DeadlineExceededError("download timed out"), code: codes.DeadlineExceeded, wantAttempts: 4},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx, env, server, _ := newServerWithEnv(t)
			d := setFile(t, env, ctx, "", "input contents")
			client := &failingByteStreamClient{
				ByteStreamClient: env.GetByteStreamClient(),
				err:              testCase.err,
				failures:         100,
			}
			env.SetByteStreamClient(client)
			layout := &container.FileSystemLayout{
				DigestFunction: repb.DigestFunction_SHA256,
				Inputs: &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
					{Name: "input.txt", Digest: d},
				}}},
			}
			_, err := server.Prepare(ctx, layout, nil)
			require.NoError(t, err)
			node, err := server.Lookup(ctx, &vfspb.LookupRequest{ParentId: vfscommon.RootInodeId, Name: "input.txt"})
			require.NoError(t, err)

			// Preserve the final gRPC status without retrying missing blobs or
			// multiplying the CAS downloader's retries for transient failures.
			_, err = server.Open(ctx, &vfspb.OpenRequest{Id: node.GetId()})
			require.Equal(t, testCase.code, gstatus.Code(err))
			require.Equal(t, testCase.wantAttempts, client.attempts)
			require.Equal(t, err, server.TaskError())
			require.Contains(t, err.Error(), "input.txt")
			if testCase.code == codes.FailedPrecondition {
				failure := gstatus.Convert(err).Details()[0].(*errdetails.PreconditionFailure)
				require.Equal(t, "MISSING", failure.GetViolations()[0].GetType())
				require.Contains(t, failure.GetViolations()[0].GetSubject(), d.GetHash())
			}

			// A later successful open cannot undo the error already seen by the
			// action, but a recycled workspace must start without that error.
			client.failures = 0
			require.Equal(t, "input contents", readFromVFS(t, server, "input.txt"))
			require.Equal(t, err, server.TaskError())
			_, err = server.Prepare(ctx, layout, nil)
			require.NoError(t, err)
			require.NoError(t, server.TaskError())
		})
	}
}

func TestCASFileDownloadCanceled(t *testing.T) {
	ctx, _, server, _ := newServerWithEnv(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	_, err := server.Prepare(ctx, &container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
			{Name: "input.txt", Digest: &repb.Digest{Hash: hash.String("input"), SizeBytes: 5}},
		}}},
	}, nil)
	require.NoError(t, err)
	node, err := server.Lookup(ctx, &vfspb.LookupRequest{ParentId: vfscommon.RootInodeId, Name: "input.txt"})
	require.NoError(t, err)

	// Cancellation must stop retries promptly and remain a gRPC cancellation.
	cancel()
	start := time.Now()
	_, err = server.Open(ctx, &vfspb.OpenRequest{Id: node.GetId()})
	require.Equal(t, codes.Canceled, gstatus.Code(err))
	require.Equal(t, err, server.TaskError())
	require.Less(t, time.Since(start), time.Second)
}

func TestCASFileRefetchedIfEvictedBeforeOpen(t *testing.T) {
	ctx, env, server, _ := newServerWithEnv(t)
	contents := "refetched after eviction"
	d := setFile(t, env, ctx, "", contents)
	fileNode := &repb.FileNode{Name: "input.txt", Digest: d}

	tmpPath := filepath.Join(testfs.MakeTempDir(t), "input.txt")
	require.NoError(t, os.WriteFile(tmpPath, []byte(contents), 0644))
	require.NoError(t, env.GetFileCache().AddFile(ctx, fileNode, tmpPath))
	env.SetFileCache(&evictingFileCache{FileCache: env.GetFileCache()})

	_, err := server.Prepare(ctx, &container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{Root: &repb.Directory{
			Files: []*repb.FileNode{fileNode},
		}},
	}, nil)
	require.NoError(t, err)

	require.Equal(t, contents, readFromVFS(t, server, "input.txt"))
}

func TestPrefetchedFileRefetchedIfEvictedBeforeOpen(t *testing.T) {
	ctx, env, server, _ := newServerWithEnv(t)
	contents := "refetched after prefetch eviction"
	d := setFile(t, env, ctx, "", contents)
	fileNode := &repb.FileNode{Name: "input.txt", Digest: d}
	layout := &container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{Root: &repb.Directory{
			Files: []*repb.FileNode{fileNode},
		}},
	}
	tf, err := dirtools.NewTreeFetcher(ctx, env, "", repb.DigestFunction_SHA256, layout.Inputs, &dirtools.DownloadTreeOpts{})
	require.NoError(t, err)
	_, err = tf.Start()
	require.NoError(t, err)
	_, err = tf.Wait()
	require.NoError(t, err)
	require.True(t, env.GetFileCache().ContainsFile(ctx, fileNode))
	env.SetFileCache(&evictingFileCache{FileCache: env.GetFileCache()})

	_, err = server.Prepare(ctx, layout, tf)
	require.NoError(t, err)
	require.Equal(t, contents, readFromVFS(t, server, "input.txt"))
}

func TestMaterializeOutputs(t *testing.T) {
	ctx, _, server, _ := newServerWithEnv(t)
	layout := &container.FileSystemLayout{
		DigestFunction:   repb.DigestFunction_SHA256,
		Inputs:           &repb.Tree{Root: &repb.Directory{}},
		WorkingDirectory: "work",
		OutputFiles:      []string{"out/result.txt"},
	}
	_, err := server.Prepare(ctx, layout, nil)
	require.NoError(t, err)

	workRsp, err := server.Lookup(ctx, &vfspb.LookupRequest{ParentId: vfscommon.RootInodeId, Name: "work"})
	require.NoError(t, err)
	outRsp, err := server.Lookup(ctx, &vfspb.LookupRequest{ParentId: workRsp.GetId(), Name: "out"})
	require.NoError(t, err)
	createRsp, err := server.Create(ctx, &vfspb.CreateRequest{
		ParentId: outRsp.GetId(),
		Name:     "result.txt",
		Flags:    uint32(os.O_CREATE | os.O_RDWR),
		Mode:     0755,
	})
	require.NoError(t, err)
	_, err = server.Write(ctx, &vfspb.WriteRequest{HandleId: createRsp.GetHandleId(), Data: []byte("result")})
	require.NoError(t, err)
	_, err = server.Release(ctx, &vfspb.ReleaseRequest{HandleId: createRsp.GetHandleId()})
	require.NoError(t, err)

	outputRoot := testfs.MakeTempDir(t)
	require.NoError(t, server.MaterializeOutputs(ctx, layout, outputRoot))
	b, err := os.ReadFile(filepath.Join(outputRoot, "work", "out", "result.txt"))
	require.NoError(t, err)
	require.Equal(t, "result", string(b))
}

func TestMaterializeOutputsOutsideWorkingDirectory(t *testing.T) {
	ctx, _, server, _ := newServerWithEnv(t)
	layout := &container.FileSystemLayout{
		DigestFunction:   repb.DigestFunction_SHA256,
		Inputs:           &repb.Tree{Root: &repb.Directory{}},
		WorkingDirectory: "out/Default",
		OutputPaths:      []string{"../../gen/result.txt"},
	}
	_, err := server.Prepare(ctx, layout, nil)
	require.NoError(t, err)

	genRsp, err := server.Lookup(ctx, &vfspb.LookupRequest{ParentId: vfscommon.RootInodeId, Name: "gen"})
	require.NoError(t, err)
	createRsp, err := server.Create(ctx, &vfspb.CreateRequest{
		ParentId: genRsp.GetId(),
		Name:     "result.txt",
		Flags:    uint32(os.O_CREATE | os.O_RDWR),
		Mode:     0644,
	})
	require.NoError(t, err)
	_, err = server.Write(ctx, &vfspb.WriteRequest{HandleId: createRsp.GetHandleId(), Data: []byte("result")})
	require.NoError(t, err)
	_, err = server.Release(ctx, &vfspb.ReleaseRequest{HandleId: createRsp.GetHandleId()})
	require.NoError(t, err)

	outputRoot := testfs.MakeTempDir(t)
	require.NoError(t, server.MaterializeOutputs(ctx, layout, outputRoot))
	b, err := os.ReadFile(filepath.Join(outputRoot, "gen", "result.txt"))
	require.NoError(t, err)
	require.Equal(t, "result", string(b))
}

func TestMaterializeOutputsRejectsInvalidNames(t *testing.T) {
	ctx, env, server, _ := newServerWithEnv(t)
	d := setFile(t, env, ctx, "", "content")
	outDir := &repb.Directory{
		Files: []*repb.FileNode{{Name: "../../escaped.txt", Digest: d}},
	}
	outDirDigest, err := digest.ComputeForMessage(outDir, repb.DigestFunction_SHA256)
	require.NoError(t, err)
	layout := &container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{
			Root: &repb.Directory{
				Directories: []*repb.DirectoryNode{{Name: "out", Digest: outDirDigest}},
			},
			Children: []*repb.Directory{outDir},
		},
		OutputDirectories: []string{"out"},
	}
	baseDir := testfs.MakeTempDir(t)
	outputRoot := filepath.Join(baseDir, "root")
	require.NoError(t, os.MkdirAll(outputRoot, 0755))

	_, prepareErr := server.Prepare(ctx, layout, nil)
	var materializeErr error
	if prepareErr == nil {
		materializeErr = server.MaterializeOutputs(ctx, layout, outputRoot)
	}
	assert.NoFileExists(t, filepath.Join(baseDir, "escaped.txt"))
	require.True(t, prepareErr != nil || materializeErr != nil, "expected Prepare or MaterializeOutputs to reject input name %q", "../../escaped.txt")
}

func TestMaterializeOutputsDoesNotFollowHostSymlinks(t *testing.T) {
	ctx, _, server, _ := newServerWithEnv(t)
	layout := &container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs:         &repb.Tree{Root: &repb.Directory{}},
		OutputFiles:    []string{"a/b/c"},
	}
	_, err := server.Prepare(ctx, layout, nil)
	require.NoError(t, err)
	aRsp, err := server.Lookup(ctx, &vfspb.LookupRequest{ParentId: vfscommon.RootInodeId, Name: "a"})
	require.NoError(t, err)
	bRsp, err := server.Lookup(ctx, &vfspb.LookupRequest{ParentId: aRsp.GetId(), Name: "b"})
	require.NoError(t, err)
	createRsp, err := server.Create(ctx, &vfspb.CreateRequest{
		ParentId: bRsp.GetId(),
		Name:     "c",
		Flags:    uint32(os.O_CREATE | os.O_RDWR),
		Mode:     0644,
	})
	require.NoError(t, err)
	_, err = server.Release(ctx, &vfspb.ReleaseRequest{HandleId: createRsp.GetHandleId()})
	require.NoError(t, err)

	// An earlier output left a symlink at a/b pointing outside the output
	// root.
	baseDir := testfs.MakeTempDir(t)
	outsideDir := filepath.Join(baseDir, "outside")
	outputRoot := filepath.Join(baseDir, "root")
	require.NoError(t, os.MkdirAll(outsideDir, 0755))
	require.NoError(t, os.MkdirAll(filepath.Join(outputRoot, "a"), 0755))
	require.NoError(t, os.Symlink(outsideDir, filepath.Join(outputRoot, "a", "b")))

	_ = server.MaterializeOutputs(ctx, layout, outputRoot)
	assert.NoFileExists(t, filepath.Join(outsideDir, "c"))
}

func TestMaterializeOutputsStopsAtDirectoryCycle(t *testing.T) {
	ctx, _, server, _ := newServerWithEnv(t)
	layout := &container.FileSystemLayout{
		DigestFunction:    repb.DigestFunction_SHA256,
		Inputs:            &repb.Tree{Root: &repb.Directory{}},
		OutputDirectories: []string{"out"},
	}
	_, err := server.Prepare(ctx, layout, nil)
	require.NoError(t, err)
	outRsp, err := server.Lookup(ctx, &vfspb.LookupRequest{ParentId: vfscommon.RootInodeId, Name: "out"})
	require.NoError(t, err)
	_, err = server.Link(ctx, &vfspb.LinkRequest{ParentId: outRsp.GetId(), Name: "loop", TargetId: outRsp.GetId()})
	require.NoError(t, err)

	err = server.MaterializeOutputs(ctx, layout, testfs.MakeTempDir(t))
	require.True(t, status.IsInvalidArgumentError(err), "error: %v", err)
}

func TestPrepareRejectsEscapingOutputPath(t *testing.T) {
	ctx, _, server, _ := newServerWithEnv(t)
	_, err := server.Prepare(ctx, &container.FileSystemLayout{
		Inputs:           &repb.Tree{Root: &repb.Directory{}},
		WorkingDirectory: "work",
		OutputFiles:      []string{"../../escape"},
	}, nil)
	require.Error(t, err)
}

func TestGetLayout(t *testing.T) {
	server, env := newServer(t)
	ctx := context.Background()

	fileNode1 := &repb.FileNode{
		Name:   "afile.txt",
		Digest: &repb.Digest{Hash: digest.EmptySha256, SizeBytes: 123},
	}
	fileNode2 := &repb.FileNode{
		Name:         "anotherfile.txt",
		Digest:       &repb.Digest{Hash: digest.EmptySha256, SizeBytes: 456},
		IsExecutable: true,
	}
	symlinkNode := &repb.SymlinkNode{
		Name:   "asymlink",
		Target: "somefile.txt",
	}

	subDirFileNode1 := &repb.FileNode{
		Name:         "subfile.txt",
		Digest:       &repb.Digest{Hash: digest.EmptySha256, SizeBytes: 111},
		IsExecutable: true,
	}
	subDirFileNode2 := &repb.FileNode{
		Name:   "anothersubfile.txt",
		Digest: &repb.Digest{Hash: digest.EmptySha256, SizeBytes: 222},
	}

	subDir := &repb.Directory{
		Files: []*repb.FileNode{subDirFileNode1, subDirFileNode2},
	}
	subDirDigest, err := digest.ComputeForMessage(subDir, repb.DigestFunction_SHA256)
	require.NoError(t, err)
	subDirNode := &repb.DirectoryNode{
		Name:   "adirectory",
		Digest: subDirDigest,
	}

	inputTree := &repb.Tree{
		Root: &repb.Directory{
			Files:       []*repb.FileNode{fileNode1, fileNode2},
			Symlinks:    []*repb.SymlinkNode{symlinkNode},
			Directories: []*repb.DirectoryNode{subDirNode},
		},
		Children: []*repb.Directory{subDir},
	}

	require.NoError(t, err)
	prepare(t, env, server, inputTree)
	require.NoError(t, err)

	rsp, err := server.GetDirectoryContents(ctx, &vfspb.GetDirectoryContentsRequest{Id: vfscommon.RootInodeId})
	require.NoError(t, err)

	expectedRsp := &vfspb.GetDirectoryContentsResponse{
		Nodes: []*vfspb.Node{
			{Name: "adirectory", Attrs: &vfspb.Attrs{Size: 1000, Perm: 0755, Nlink: 1}, Mode: syscall.S_IFDIR},
			{Name: "afile.txt", Attrs: &vfspb.Attrs{Size: 123, Perm: 0644, Immutable: true, Nlink: 1}, Mode: syscall.S_IFREG},
			{Name: "anotherfile.txt", Attrs: &vfspb.Attrs{Size: 456, Perm: 0755, Immutable: true, Nlink: 1}, Mode: syscall.S_IFREG},
			{Name: "asymlink", Attrs: &vfspb.Attrs{Size: 1000, Perm: 0644}, Mode: syscall.S_IFLNK},
		},
	}
	require.Empty(t, cmp.Diff(expectedRsp, rsp, protocmp.Transform(),
		protocmp.IgnoreFields(&vfspb.Node{}, "id", "directory_offset"), protocmp.IgnoreFields(&vfspb.Attrs{}, "atime_nanos", "mtime_nanos")))

	subdirLookupRsp, err := server.Lookup(ctx, &vfspb.LookupRequest{ParentId: vfscommon.RootInodeId, Name: "adirectory"})
	require.NoError(t, err)

	rsp, err = server.GetDirectoryContents(ctx, &vfspb.GetDirectoryContentsRequest{Id: subdirLookupRsp.GetId()})
	require.NoError(t, err)

	expectedRsp = &vfspb.GetDirectoryContentsResponse{
		Nodes: []*vfspb.Node{
			{Name: "anothersubfile.txt", Attrs: &vfspb.Attrs{Size: 222, Perm: 0644, Immutable: true, Nlink: 1}, Mode: syscall.S_IFREG},
			{Name: "subfile.txt", Attrs: &vfspb.Attrs{Size: 111, Perm: 0755, Immutable: true, Nlink: 1}, Mode: syscall.S_IFREG},
		},
	}
	require.Empty(t, cmp.Diff(expectedRsp, rsp, protocmp.Transform(),
		protocmp.IgnoreFields(&vfspb.Node{}, "id", "directory_offset"), protocmp.IgnoreFields(&vfspb.Attrs{}, "atime_nanos", "mtime_nanos")))
}

func TestGetDirectoryContentsOffsetsRemainStableAcrossMutations(t *testing.T) {
	server, _ := newServer(t)
	ctx := t.Context()
	writeToVFS(t, server, "b", "x")
	id := writeToVFS(t, server, "c", "x")
	writeToVFS(t, server, "d", "x")
	_, err := server.Link(ctx, &vfspb.LinkRequest{ParentId: vfscommon.RootInodeId, TargetId: id, Name: "e"})
	require.NoError(t, err)

	req := &vfspb.GetDirectoryContentsRequest{Id: vfscommon.RootInodeId}
	before, err := server.GetDirectoryContents(ctx, req)
	require.NoError(t, err)
	offsets := make(map[string]uint64)
	for _, node := range before.GetNodes() {
		require.NotZero(t, node.GetDirectoryOffset())
		offsets[node.GetName()] = node.GetDirectoryOffset()
	}
	require.Len(t, offsets, 4)
	require.NotEqual(t, offsets["c"], offsets["e"], "hardlinks need distinct directory offsets")

	_, err = server.Unlink(ctx, &vfspb.UnlinkRequest{ParentId: vfscommon.RootInodeId, Name: "b"})
	require.NoError(t, err)
	writeToVFS(t, server, "a", "x")
	_, err = server.Rename(ctx, &vfspb.RenameRequest{OldParentId: vfscommon.RootInodeId, OldName: "d", NewParentId: vfscommon.RootInodeId, NewName: "z"})
	require.NoError(t, err)

	after, err := server.GetDirectoryContents(ctx, req)
	require.NoError(t, err)
	require.Len(t, after.GetNodes(), 4)
	var afterOffsets []uint64
	for _, node := range after.GetNodes() {
		offset := node.GetDirectoryOffset()
		require.NotZero(t, offset)
		afterOffsets = append(afterOffsets, offset)
		if node.GetName() == "c" || node.GetName() == "e" {
			require.Equal(t, offsets[node.GetName()], offset)
		} else {
			for _, oldOffset := range offsets {
				require.Greater(t, offset, oldOffset, "new entries must not reuse old offsets")
			}
		}
	}
	// Increasing order also implies that the offsets are unique.
	require.IsIncreasing(t, afterOffsets, "entries must be returned in increasing offset order")
}

func TestLookupNonExistentFile(t *testing.T) {
	server, _ := newServer(t)

	ctx := context.Background()
	_, err := server.Lookup(ctx, &vfspb.LookupRequest{Name: "file"})
	requireSyscallError(t, err, syscall.ENOENT)
}

func TestFileHandles(t *testing.T) {
	server, env := newServer(t)
	ctx := context.Background()

	prepare(t, env, server, &repb.Tree{})

	testFile := "test.file"
	createRsp, err := server.Create(ctx, &vfspb.CreateRequest{
		ParentId: vfscommon.RootInodeId,
		Name:     testFile,
		Flags:    uint32(os.O_CREATE | os.O_RDWR),
		Mode:     0644,
	})
	require.NoError(t, err)
	handleID := createRsp.HandleId

	// File should have size 0 and should have the right perms.
	getAttrRsp, err := server.GetAttr(ctx, &vfspb.GetAttrRequest{Id: createRsp.GetId()})
	require.NoError(t, err)
	require.EqualValues(t, 0, getAttrRsp.GetAttrs().Size)
	require.EqualValues(t, 0644, getAttrRsp.GetAttrs().GetPerm())

	_, err = server.Allocate(ctx, &vfspb.AllocateRequest{HandleId: handleID, NumBytes: 3000})
	if runtime.GOOS == "linux" {
		require.NoError(t, err)

		getAttrRsp, err = server.GetAttr(ctx, &vfspb.GetAttrRequest{Id: createRsp.GetId()})
		require.NoError(t, err)
		require.EqualValues(t, 3000, getAttrRsp.GetAttrs().Size)

		// Overlapping request. Total size should grow by 1000.
		_, err = server.Allocate(ctx, &vfspb.AllocateRequest{HandleId: handleID, Offset: 2000, NumBytes: 2000})
		require.NoError(t, err)

		getAttrRsp, err = server.GetAttr(ctx, &vfspb.GetAttrRequest{Id: createRsp.GetId()})
		require.NoError(t, err)
		require.EqualValues(t, 4000, getAttrRsp.GetAttrs().Size)
	} else {
		requireSyscallError(t, err, syscall.ENOSYS)

		data := make([]byte, 4000)
		writeRsp, err := server.Write(ctx, &vfspb.WriteRequest{HandleId: handleID, Data: data})
		require.NoError(t, err)
		require.EqualValues(t, 4000, writeRsp.GetNumBytes())
	}

	// This should truncate the file. Perms should not be affected.
	setAttrRsp, err := server.SetAttr(ctx, &vfspb.SetAttrRequest{
		Id:      createRsp.GetId(),
		SetSize: &vfspb.SetAttrRequest_SetSize{Size: 2000}})
	require.NoError(t, err)
	require.EqualValues(t, 2000, setAttrRsp.GetAttrs().Size)
	require.EqualValues(t, 0644, setAttrRsp.GetAttrs().Perm)

	// Change perms.
	setAttrRsp, err = server.SetAttr(ctx, &vfspb.SetAttrRequest{
		Id:       createRsp.GetId(),
		SetPerms: &vfspb.SetAttrRequest_SetPerms{Perms: 0444}})
	require.NoError(t, err)
	require.EqualValues(t, 2000, setAttrRsp.GetAttrs().Size)
	require.EqualValues(t, 0444, setAttrRsp.GetAttrs().Perm)

	// Test basic read/write ops.
	writeRsp, err := server.Write(ctx, &vfspb.WriteRequest{HandleId: handleID, Offset: 30, Data: []byte("hello")})
	require.NoError(t, err)
	require.EqualValues(t, 5, writeRsp.GetNumBytes())

	// Read "ell" from the previous written data.
	readRsp, err := server.Read(ctx, &vfspb.ReadRequest{HandleId: handleID, Offset: 31, NumBytes: 3})
	require.NoError(t, err)
	require.Equal(t, []byte("ell"), readRsp.GetData())
}

func TestDirOps(t *testing.T) {
	server, env := newServer(t)
	ctx := context.Background()

	prepare(t, env, server, &repb.Tree{})

	mkdirRsp, err := server.Mkdir(ctx, &vfspb.MkdirRequest{ParentId: vfscommon.RootInodeId, Name: "dir", Perms: 0700})
	require.NoError(t, err)

	getAttrRsp, err := server.GetAttr(ctx, &vfspb.GetAttrRequest{Id: mkdirRsp.GetId()})
	require.NoError(t, err)
	require.EqualValues(t, 0700, getAttrRsp.GetAttrs().GetPerm())

	// Creating subdir should succeed.
	_, err = server.Mkdir(ctx, &vfspb.MkdirRequest{ParentId: mkdirRsp.GetId(), Name: "subdir", Perms: 0700})
	require.NoError(t, err)

	// Deleting non-empty dir should fail.
	_, err = server.Rmdir(ctx, &vfspb.RmdirRequest{ParentId: vfscommon.RootInodeId, Name: "dir"})
	requireSyscallError(t, err, syscall.ENOTEMPTY)

	_, err = server.Rmdir(ctx, &vfspb.RmdirRequest{ParentId: mkdirRsp.GetId(), Name: "subdir"})
	require.NoError(t, err)
}

func TestFilenameOps(t *testing.T) {
	server, env := newServer(t)
	ctx := context.Background()

	prepare(t, env, server, &repb.Tree{})

	testFile := "a.file"
	writeToVFS(t, server, testFile, "some data")

	newName := "b.file"
	_, err := server.Rename(ctx, &vfspb.RenameRequest{
		OldParentId: vfscommon.RootInodeId,
		OldName:     testFile,
		NewParentId: vfscommon.RootInodeId,
		NewName:     newName,
	})
	require.NoError(t, err)

	// Old file shouldn't exist anymore.
	_, err = server.Lookup(ctx, &vfspb.LookupRequest{Name: testFile})
	requireSyscallError(t, err, syscall.ENOENT)

	lookupRsp, err := server.Lookup(ctx, &vfspb.LookupRequest{ParentId: vfscommon.RootInodeId, Name: newName})
	require.NoError(t, err)

	getAttrRsp, err := server.GetAttr(ctx, &vfspb.GetAttrRequest{Id: lookupRsp.GetId()})
	require.NoError(t, err)
	require.EqualValues(t, 0644, getAttrRsp.GetAttrs().GetPerm())

	_, err = server.Unlink(ctx, &vfspb.UnlinkRequest{ParentId: vfscommon.RootInodeId, Name: newName})
	require.NoError(t, err)

	// File shouldn't exist anymore.
	_, err = server.Lookup(ctx, &vfspb.LookupRequest{Name: newName})
	requireSyscallError(t, err, syscall.ENOENT)
}

func TestCreateKeepsBackingFileInWorkspace(t *testing.T) {
	env := testenv.GetTestEnv(t)
	baseDir := testfs.MakeTempDir(t)
	workspaceDir := filepath.Join(baseDir, "workspace")
	require.NoError(t, os.MkdirAll(workspaceDir, 0755))
	server, err := vfs_server.New(env, workspaceDir)
	require.NoError(t, err)
	ctx := context.Background()
	prepare(t, env, server, &repb.Tree{})

	// The guest-chosen name must not end up in the backing file's path.
	_, err = server.Create(ctx, &vfspb.CreateRequest{
		ParentId: vfscommon.RootInodeId,
		Name:     "../x",
		Mode:     0644,
		Flags:    uint32(os.O_CREATE | os.O_RDWR),
	})
	requireSyscallError(t, err, syscall.EINVAL)
	matches, err := filepath.Glob(filepath.Join(baseDir, "x*"))
	require.NoError(t, err)
	require.Empty(t, matches)
}

func TestMkdirRejectsInvalidName(t *testing.T) {
	server, env := newServer(t)
	ctx := context.Background()
	prepare(t, env, server, &repb.Tree{})

	_, err := server.Mkdir(ctx, &vfspb.MkdirRequest{ParentId: vfscommon.RootInodeId, Name: "../x", Perms: 0755})
	requireSyscallError(t, err, syscall.EINVAL)
}

func TestRenameRejectsInvalidName(t *testing.T) {
	server, env := newServer(t)
	ctx := context.Background()
	prepare(t, env, server, &repb.Tree{})
	writeToVFS(t, server, "a.file", "some data")

	_, err := server.Rename(ctx, &vfspb.RenameRequest{
		OldParentId: vfscommon.RootInodeId,
		OldName:     "a.file",
		NewParentId: vfscommon.RootInodeId,
		NewName:     "../x",
	})
	requireSyscallError(t, err, syscall.EINVAL)
	require.Equal(t, "some data", readFromVFS(t, server, "a.file"))
}

func TestHardlink(t *testing.T) {
	server, env := newServer(t)
	ctx := context.Background()

	prepare(t, env, server, &repb.Tree{})

	fileID := writeToVFS(t, server, "src", "hello")
	_, err := server.Link(ctx, &vfspb.LinkRequest{
		ParentId: vfscommon.RootInodeId,
		Name:     "dst",
		TargetId: fileID,
	})
	require.NoError(t, err)

	content := readFromVFS(t, server, "dst")
	require.Equal(t, "hello", content, "hardlink content should match source file")

	// Update src with new contents
	writeToVFS(t, server, "src", "world")

	content = readFromVFS(t, server, "dst")
	require.Equal(t, "world", content, "hardlink content should match updated source file")

	// Unlink src; hardlink should still be readable
	_, err = server.Unlink(ctx, &vfspb.UnlinkRequest{ParentId: vfscommon.RootInodeId, Name: "src"})
	require.NoError(t, err)

	content = readFromVFS(t, server, "dst")
	require.Equal(t, "world", content, "hardlink should be readable after unlinking source file")
}

func TestFileLocking(t *testing.T) {
	server, env := newServer(t)
	ctx := context.Background()

	prepare(t, env, server, &repb.Tree{})

	var nodeID uint64
	// Init two different file handle IDs referring to the same inode.
	var id1, id2 uint64
	{
		req := &vfspb.CreateRequest{
			ParentId: vfscommon.RootInodeId,
			Name:     "lock",
			Flags:    uint32(os.O_CREATE),
			Mode:     0644,
		}
		res, err := server.Create(ctx, req)
		require.NoError(t, err)
		id1 = res.HandleId
		nodeID = res.GetId()
	}
	{
		req := &vfspb.OpenRequest{
			Id:    nodeID,
			Flags: uint32(os.O_RDWR),
		}
		res, err := server.Open(ctx, req)
		require.NoError(t, err)
		id2 = res.HandleId
	}
	require.NotEqual(t, id1, id2, "sanity check: file handle IDs should be different")

	// Acquire exclusive flock (blocking) on fd 1, should succeed.
	{
		_, err := server.SetLkw(ctx, flock(id1, syscall.F_WRLCK))
		require.NoError(t, err)
	}
	// Acquire exclusive flock (blocking) on fd 1 again, should succeed.
	// Verify this behavior with the following shell code:
	// ( flock -x 100 && flock -x 100 && echo OK ) 100>/tmp/lock
	{
		_, err := server.SetLkw(ctx, flock(id1, syscall.F_WRLCK))
		require.NoError(t, err)
	}
	// Acquire exclusive lock with flock (non-blocking) on fd 2, should fail
	// since fd 1 is locked and points to the same inode.
	{
		_, err := server.SetLk(ctx, flock(id2, syscall.F_WRLCK))
		require.Error(t, err)
	}
	// Unlock fd 1, should succeed.
	{
		_, err := server.SetLk(ctx, flock(id1, syscall.F_UNLCK))
		require.NoError(t, err)
	}
	// Unlock fd 1 again, should succeed.
	// Verify this behavior with the following shell code:
	// ( flock -x 100 && flock -u 100 && flock -u 100 && echo OK ) 100>/tmp/lock
	{
		_, err := server.SetLk(ctx, flock(id1, syscall.F_UNLCK))
		require.NoError(t, err)
	}
	// Try locking fd 2 again, should succeed.
	{
		_, err := server.SetLk(ctx, flock(id2, syscall.F_WRLCK))
		require.NoError(t, err)
	}
}

// flock returns a flock(2) setlk request for the given file handle ID, pid, and
// lock state (typ), which can be one of the syscall package constants F_WRLCK,
// F_RDLCK, or F_UNLCK.
func flock(id uint64, typ uint32) *vfspb.SetLkRequest {
	return &vfspb.SetLkRequest{
		HandleId: id,
		Flags:    fuse.FUSE_LK_FLOCK,
		FileLock: &vfspb.FileLock{
			Typ: typ,
			// Note: start and end are not needed, since these are only
			// supported by the fcntl(2) API, but we are using flock(2). Also,
			// pid is not needed since it is redundant, as file handle IDs are
			// already isolated by pid.
		},
	}
}
