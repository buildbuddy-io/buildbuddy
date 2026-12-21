package firecracker_test

import (
	"bufio"
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/bazelbuild/rules_go/go/runfiles"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/action_cache_server_proxy"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/auth"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/byte_stream_server_proxy"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/clientidentity"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/oci/ociconv"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/oci/ociregistry"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/commandutil"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/container"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/containers/firecracker"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/copy_on_write"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/filecache"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/oom"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/snaploader"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/snaputil"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/workspace"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/tasksize"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/testcontainer"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/testregistry"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/cpuset"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/diskimage"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ext4"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oci"
	"github.com/buildbuddy-io/buildbuddy/server/backends/disk_cache"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/action_cache_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/byte_stream_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/content_addressable_storage_server"
	"github.com/buildbuddy-io/buildbuddy/server/resources"
	"github.com/buildbuddy-io/buildbuddy/server/rpc/interceptors"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testdigest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testmetrics"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testnetworking"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testport"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/networking"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/random"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/google/go-cmp/cmp"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/testing/protocmp"

	bspb "github.com/buildbuddy-io/buildbuddy/proto/bytestream"
	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	fcpb "github.com/buildbuddy-io/buildbuddy/proto/firecracker"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
	dto "github.com/prometheus/client_model/go"
)

const (
	// Minimum memory needed for a firecracker VM.
	// The tasksize constant may need to be increased if the size of initrd.cpio increases.
	minMemSizeMB = tasksize.FirecrackerAdditionalMemEstimateBytes / 1e6

	diskCacheSize = 10_000_000_000  // 10GB
	fileCacheSize = 100_000_000_000 // 100GB

	mib = 1 << 20
)

var (
	// Populated by x_defs in the BUILD file so the image references used by the
	// tests always match the images converted by the genrules.
	busyboxImage                        string
	busyboxOCIImageRlocationpath        string
	dockerDindImage                     string
	dockerHubBusyboxImage               string
	imageWithDockerInstalled            string
	imageWithDockerV28Installed         string
	ubuntuImage                         string
	workflowsImage                      string
	busyboxExt4ImageRlocationpath       string
	dockerDindExt4ImageRlocationpath    string
	dockerEnabledExt4ImageRlocationpath string
	ubuntu20_04Ext4ImageRlocationpath   string
	ubuntu24_04Ext4ImageRlocationpath   string
	workflowsExt4ImageRlocationpath     string

	testExecutorRoot = flag.String("test_executor_root", "/tmp/test-executor-root", "If set, use this as the executor root data dir. Helps avoid excessive image pulling when re-running tests.")
	// TODO(bduffany): make the bazel test a benchmark, and run it for both
	// NBD and non-NBD.
	testBazelBuild = flag.Bool("test_bazel_build", false, "Whether to test a bazel build.")
	filecacheDir   = flag.String("persistent_filecache_dir", "", "Filecache directory to be used across test runs.")

	genericPoolBenchmarkConcurrency = flag.Int("generic_pool_benchmark_concurrency", 4, "Concurrent actions in BenchmarkFirecrackerGenericSnapshotPool.")
	genericPoolBenchmarkSize        = flag.Int("generic_pool_benchmark_size", 2, "Maximum idle plus restoring VMs in the benchmark pool.")
	skipDockerTests                 = flag.Bool("skip_docker_tests", false, "Whether to skip docker-in-firecracker tests")
)

var (
	cleaned = map[testing.TB]bool{}
)

func init() {
	// Set umask to match the executor process.
	syscall.Umask(0)

	// Configure resource limits to ensure we allocate enough memory for the
	// shared LRU in copy_on_write.
	if err := resources.Configure(true /*=snapshotSharingEnabled*/); err != nil {
		log.Fatalf("Failed to configure resources: %s", err)
	}

	// Some tests need iptables which is in /usr/sbin.
	err := os.Setenv("PATH", os.Getenv("PATH")+":/usr/sbin")
	if err != nil {
		log.Fatal(err.Error())
	}
}

func TestGuestAPIVersion(t *testing.T) {
	// When changing either `goinit/main.go` or `vmexec.go`, the
	// "guest API hash" below will change, as a very rough way to detect
	// breaking changes in the API exported by the guest.
	//
	// When this happens, first identify whether you've made a compatible or
	// incompatible change to the guest API.
	//
	// Examples of compatible changes:
	// - Adding comments
	// - Small cleanups/refactoring which do not change behavior
	// - Adding a new flag to goinit, which firecracker.go does not yet set
	//   at the guest command line
	// - Adding a new proto field to vmexec.proto that is not yet used
	// - Exposing *optional* new metadata from the Exec API
	//
	// Examples of incompatible changes:
	// - Passing a new flag to goinit which older versions don't support
	// - Relying on new vmexec server behavior
	//
	// When this happens, the test below will fail, and you can do one of two
	// things:
	//
	// (1) If you made an incompatible change to the guest API (or you fixed a
	//     bug etc. that you really want fixed for all actions ASAP), update the
	//     hash below and bump the expected version.
	//     Then update GuestAPIVersion in firecracker.go to match.
	// (2) If you made a compatible change, just update the hash but do not
	//     bump the expected version.
	//
	// Note that if you go with option 1, ALL VM snapshots will be invalidated
	// which will negatively affect customer experience. Be careful!
	// Compatible change: MountWorkspaceRequest.mount_path is only sent when
	// execroot-path is customized (not empty or /workspace), non-generic
	// snapshots with a custom execroot-path use a distinct GuestApiVersion
	// suffix so stale snapshots aren't resumed, and the host verifies
	// MountWorkspaceResponse.mount_path matches.
	const (
		expectedHash    = "56212fcde13ce02c8a9a1d5acb97253b2e9f418196ea1666f8ee7af6e44213d1"
		expectedVersion = "20"
	)
	assert.Equal(t, expectedHash, firecracker.GuestAPIHash)
	assert.Equal(t, expectedVersion, firecracker.GuestAPIVersion)
	if t.Failed() {
		t.Log("Possible breaking change in VM guest API detected. Please see the instructions in firecracker_test.go > TestGuestAPIVersion")
	}
}

func TestPrebuiltImagesMatchPlatformImages(t *testing.T) {
	// The Starlark image references used to build ext4 runfiles must be updated
	// whenever the platform defaults change, or these tests would exercise stale
	// images while continuing to pass.
	assert.Equal(t, platform.Ubuntu24_04Image, imageWithDockerV28Installed)
	assert.Equal(t, platform.Ubuntu20_04WorkflowsImage, workflowsImage)
}

type envOpts struct {
	cacheRootDir     string
	cacheSize        int64
	filecacheRootDir string
	runProxy         bool
}

// newTestFileCache preloads the ext4 images used by Firecracker tests so a new
// cache does not trigger slow OCI downloads and conversion.
func newTestFileCache(ctx context.Context, t testing.TB, rootDir string, maxSizeBytes int64) interfaces.FileCache {
	fc, err := filecache.NewFileCache(rootDir, maxSizeBytes, false)
	require.NoError(t, err)
	fc.WaitForDirectoryScanToComplete()

	for _, image := range []struct {
		ref               string
		ext4Rlocationpath string
	}{
		{busyboxImage, busyboxExt4ImageRlocationpath},
		{dockerDindImage, dockerDindExt4ImageRlocationpath},
		{imageWithDockerInstalled, dockerEnabledExt4ImageRlocationpath},
		{imageWithDockerV28Installed, ubuntu24_04Ext4ImageRlocationpath},
		{ubuntuImage, ubuntu20_04Ext4ImageRlocationpath},
		{workflowsImage, workflowsExt4ImageRlocationpath},
	} {
		if image.ext4Rlocationpath == "" {
			continue
		}
		addTestImageToFileCache(ctx, t, fc, rootDir, image.ref, image.ext4Rlocationpath)
	}
	return fc
}

func skipUnsupportedImage(t testing.TB, image string) {
	if runtime.GOARCH == "arm64" && (image == imageWithDockerInstalled || image == workflowsImage) {
		t.Skipf("OCI image %s is only available for amd64", image)
	}
}

func addTestImageToFileCache(ctx context.Context, t testing.TB, fc interfaces.FileCache, rootDir, imageRef, ext4Rlocationpath string) {
	imagePath, err := runfiles.Rlocation(ext4Rlocationpath)
	require.NoError(t, err)

	imageInfo, err := os.Stat(imagePath)
	require.NoError(t, err)
	cacheInfo, err := os.Stat(rootDir)
	require.NoError(t, err)

	// Filecache preloads hardlink the runfile, so both paths must be on the same
	// device. Fail during setup with a clear error instead of relying on EXDEV.
	require.Equal(t, imageInfo.Sys().(*syscall.Stat_t).Dev, cacheInfo.Sys().(*syscall.Stat_t).Dev, "runfile %q and filecache root %q must be on the same device", imagePath, rootDir)
	require.NoError(t, ociconv.AddDiskImageToFileCache(ctx, fc, imageRef, diskimage.Ext4, imagePath))
}

func getTestEnv(ctx context.Context, t testing.TB, opts envOpts) *testenv.TestEnv {
	// Clean up stale veth devices from previous test runs that were killed
	// without cleanup (e.g. SIGKILL from the test runner).
	flags.Set(t, "executor.cleanup_stale_veth_devices", true)
	err := networking.Configure(ctx)
	require.NoError(t, err)
	testnetworking.Setup(t)
	err = networking.EnableMasquerading(ctx)
	require.NoError(t, err)

	// Set up a lockfile directory to coordinate network locking across sharded
	// test processes on the host.
	flags.Set(t, "executor.network_lock_directory", "/tmp/buildbuddy/networking/locks")

	env := testenv.GetTestEnv(t)

	// Use a permissive image cache authenticator to avoid registry requests.
	env.SetImageCacheAuthenticator(testcontainer.PermissiveImageCacheAuthenticator())

	// Use temp file for skopeo auth file.
	// See https://github.com/containers/skopeo/issues/1240
	tmp := testfs.MakeTempDir(t)
	err = os.Setenv("REGISTRY_AUTH_FILE", filepath.Join(tmp, "auth.json"))
	require.NoError(t, err)

	testRootDir := opts.cacheRootDir
	if testRootDir == "" {
		testRootDir = testfs.MakeTempDir(t)
	}
	cacheSize := opts.cacheSize
	if cacheSize == 0 {
		cacheSize = diskCacheSize
	}
	dc, err := disk_cache.NewDiskCache(env, &disk_cache.Options{RootDirectory: testRootDir}, cacheSize)
	if err != nil {
		t.Error(err)
	}
	env.SetCache(dc)

	casServer, err := content_addressable_storage_server.NewContentAddressableStorageServer(env)
	if err != nil {
		t.Error(err)
	}
	byteStreamServer, err := byte_stream_server.NewByteStreamServer(env)
	if err != nil {
		t.Error(err)
	}
	actionCacheServer, err := action_cache_server.NewActionCacheServer(env)
	if err != nil {
		t.Error(err)
	}
	grpcServer, runFunc, lis := testenv.RegisterLocalGRPCServer(t, env)
	repb.RegisterContentAddressableStorageServer(grpcServer, casServer)
	repb.RegisterActionCacheServer(grpcServer, actionCacheServer)
	bspb.RegisterByteStreamServer(grpcServer, byteStreamServer)
	go runFunc()

	conn, err := testenv.LocalGRPCConn(t,
		env.GetServerContext(),
		lis,
		interceptors.GetUnaryClientIdentityInterceptor(env),
		interceptors.GetStreamClientIdentityInterceptor(env),
	)
	if err != nil {
		t.Error(err)
	}
	t.Cleanup(func() { conn.Close() })

	bsClient := bspb.NewByteStreamClient(conn)
	env.SetByteStreamClient(bsClient)
	acClient := repb.NewActionCacheClient(conn)
	env.SetActionCacheClient(acClient)
	env.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))

	if opts.runProxy {
		// Initialize proxies in their own env.
		proxyEnv := testenv.GetTestEnv(t)
		proxyEnv.SetActionCacheClient(acClient)
		proxyEnv.SetByteStreamClient(bsClient)
		runProxyServers(ctx, proxyEnv, t)

		acProxy, err := action_cache_server_proxy.NewActionCacheServerProxy(proxyEnv)
		require.NoError(t, err)
		bsProxy, err := byte_stream_server_proxy.New(proxyEnv)
		require.NoError(t, err)

		proxyGrpcServer, proxyRunFunc, proxyLis := testenv.RegisterLocalGRPCServer(t, proxyEnv)
		repb.RegisterActionCacheServer(proxyGrpcServer, acProxy)
		bspb.RegisterByteStreamServer(proxyGrpcServer, bsProxy)
		go proxyRunFunc()

		proxyConn, err := testenv.LocalGRPCConn(t, ctx, proxyLis)
		require.NoError(t, err)
		t.Cleanup(func() { proxyConn.Close() })

		// Point cache clients on primary env towards proxies.
		env.SetActionCacheClient(repb.NewActionCacheClient(proxyConn))
		env.SetByteStreamClient(bspb.NewByteStreamClient(proxyConn))
	}

	fcDir := opts.filecacheRootDir
	if *filecacheDir != "" {
		fcDir = *filecacheDir
	} else if fcDir == "" {
		fcDir = testRootDir
	}
	fc := newTestFileCache(ctx, t, fcDir, fileCacheSize)
	env.SetFileCache(fc)

	leaser, err := cpuset.NewLeaser(cpuset.LeaserOpts{})
	require.NoError(t, err)
	env.SetCPULeaser(leaser)
	flags.Set(t, "executor.cpu_leaser.enable", true)
	t.Cleanup(func() {
		orphanedLeases := leaser.TestOnlyGetOpenLeases()
		require.Equal(t, 0, len(orphanedLeases))
	})

	return env
}

func runProxyServers(ctx context.Context, proxyEnv *testenv.TestEnv, t testing.TB) {
	server, err := byte_stream_server.NewByteStreamServer(proxyEnv)
	require.NoError(t, err)
	acServer, err := action_cache_server.NewActionCacheServer(proxyEnv)
	require.NoError(t, err)
	proxyEnv.SetLocalByteStreamServer(server)
	proxyEnv.SetLocalActionCacheServer(acServer)
}

func executorRootDir(t testing.TB) string {
	// When running this test on the bare executor pool, ensure the jailer root
	// is under /buildbuddy so that it's on the same device as the executor data
	// dir (with action workspaces and filecache).
	// Using a fixed directory also means that separate runs can share the image
	// cache instead of each having to pull their own images.
	if testfs.Exists(t, "/buildbuddy", "") {
		*testExecutorRoot = "/buildbuddy/test-executor-root"
	}

	if *testExecutorRoot != "" {
		return *testExecutorRoot
	}

	// NOTE: JailerRoot needs to be < 38 chars long, so can't just use
	// testfs.MakeTempDir(t).
	return testfs.MakeTempSymlink(t, "/tmp", "buildbuddy-*-jailer", testfs.MakeTempDir(t))
}

func getExecutorConfig(t testing.TB) *firecracker.ExecutorConfig {
	root := executorRootDir(t)
	buildRoot := filepath.Join(root, "build")
	cacheRoot := filepath.Join(root, "cache")

	err := os.MkdirAll(cacheRoot, 0755)
	require.NoError(t, err)

	cfg, err := firecracker.GetExecutorConfig(context.Background(), buildRoot, cacheRoot)
	require.NoError(t, err)
	return cfg
}

func TestFirecrackerRunSimple(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")

	path := filepath.Join(workDir, "world.txt")
	if err := os.WriteFile(path, []byte("world"), 0660); err != nil {
		t.Fatal(err)
	}
	// Sanity check some basic properties of the filesystem that goinit
	// provisions.
	permPaths := "/dev/fuse /run/lock"
	expectedPerms := "666 /dev/fuse\n1777 /run/lock\n"
	// TODO: enable TUN for arm64 kernel and remove this conditional.
	if runtime.GOARCH == "amd64" {
		permPaths += " /dev/net/tun"
		expectedPerms += "666 /dev/net/tun\n"
	}
	cmd := &repb.Command{
		Arguments: []string{"sh", "-ec", `
			printf "$GREETING $(cat world.txt)\n"
			printf "foo" >&2

			stat -c '%a %n' ` + permPaths + `
		`},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "GREETING", Value: "Hello"},
		},
	}
	expectedResult := &interfaces.CommandResult{
		ExitCode: 0,
		Stdout:   []byte("Hello world\n" + expectedPerms),
		Stderr:   []byte("foo"),
	}

	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	if err != nil {
		t.Fatal(err)
	}

	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	if res.Error != nil {
		t.Fatal(res.Error)
	}

	assertCommandResult(t, expectedResult, res)
}

func TestFirecrackerVMLogs(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	cfg := getExecutorConfig(t)
	for _, uploadOnSuccess := range []bool{true, false} {
		t.Run(fmt.Sprintf("upload_on_success=%t", uploadOnSuccess), func(t *testing.T) {
			flags.Set(t, "executor.firecracker_upload_vm_logs_on_success", uploadOnSuccess)
			for _, tc := range []struct {
				name      string
				args      []string
				exitCode  int
				wantError bool
			}{
				{name: "success", args: []string{"sh", "-c", "echo stdout; echo stderr >&2"}},
				{name: "nonzero exit", args: []string{"sh", "-c", "exit 7"}, exitCode: 7},
				{name: "execution error", args: []string{"/nonexistent-command"}, wantError: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					workDir := testfs.MakeTempDir(t)
					c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, firecracker.ContainerOpts{
						ContainerImage: busyboxImage, ExecutorConfig: cfg,
						VMConfiguration: &fcpb.VMConfiguration{NumCpus: 1, MemSizeMb: 256, ScratchDiskSizeMb: 100, NetworkMode: fcpb.NetworkMode_NETWORK_MODE_OFF},
					})
					require.NoError(t, err)
					result := c.Run(ctx, &repb.Command{Arguments: tc.args}, workDir, oci.Credentials{})
					require.NoError(t, c.Remove(context.Background()))
					if tc.wantError {
						require.Error(t, result.Error)
					} else {
						require.NoError(t, result.Error)
						require.Equal(t, tc.exitCode, result.ExitCode)
					}
					if uploadOnSuccess || tc.wantError || tc.exitCode != 0 {
						assert.NotEmpty(t, result.AuxiliaryLogs["vm_log_tail.txt"])
					} else {
						assert.NotContains(t, result.AuxiliaryLogs, "vm_log_tail.txt")
					}
					if tc.name == "success" {
						assert.Equal(t, "stdout\n", string(result.Stdout))
						assert.Equal(t, "stderr\n", string(result.Stderr))
					}
				})
			}
		})
	}
}

func TestFirecrackerRunVFS(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	authenticator := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(authenticator)
	ctx, err := authenticator.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	ctx, err = prefix.AttachUserPrefixToContext(ctx, authenticator)
	require.NoError(t, err)
	workDir := testfs.MakeTempDir(t)

	inputResource, inputContents := testdigest.RandomCASResourceBuf(t, 32)
	require.NoError(t, env.GetCache().Set(ctx, inputResource, inputContents))
	cmd := &repb.Command{
		Arguments:   []string{"sh", "-c", "cat input.txt; printf result > out/result.txt; printf ignored > ignored.txt"},
		OutputFiles: []string{"out/result.txt"},
	}
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
			EnableVfs:         true,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{Command: cmd}, opts)
	require.NoError(t, err)
	c.SetTaskFileSystemLayout(&container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
			{Name: "input.txt", Digest: inputResource.GetDigest()},
		}}},
		OutputFiles: cmd.GetOutputFiles(),
	})

	res := c.Run(ctx, cmd, workDir, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	require.NoError(t, res.Error)
	require.Equal(t, 0, res.ExitCode)
	require.Equal(t, inputContents, res.Stdout)
	require.True(t, res.DoNotRecycle)
	require.Equal(t, "result", testfs.ReadFileAsString(t, workDir, "out/result.txt"))
	_, err = os.Stat(filepath.Join(workDir, "ignored.txt"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestFirecrackerRunVFSDownloadError(t *testing.T) {
	ctx := t.Context()
	env := getTestEnv(ctx, t, envOpts{})
	authenticator := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(authenticator)
	ctx, err := authenticator.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	ctx, err = prefix.AttachUserPrefixToContext(ctx, authenticator)
	require.NoError(t, err)
	workDir := testfs.MakeTempDir(t)

	// The command ignores the filesystem error and exits successfully. The
	// host must still return the missing input's gRPC status to the executor.
	inputResource, _ := testdigest.RandomCASResourceBuf(t, 32)
	cmd := &repb.Command{Arguments: []string{"sh", "-c", "cat input.txt || true"}}
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
			EnableVfs:         true,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{Command: cmd}, opts)
	require.NoError(t, err)
	c.SetTaskFileSystemLayout(&container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
			{Name: "input.txt", Digest: inputResource.GetDigest()},
		}}},
	})

	res := c.Run(ctx, cmd, workDir, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	require.True(t, status.IsFailedPreconditionError(res.Error), "%v", res.Error)
	require.Equal(t, commandutil.NoExitCode, res.ExitCode)
	require.Contains(t, string(res.Stderr), "Input/output error")
}

func TestFirecrackerRun_LazyInputs_ServesInputsAndCopiesOutputs(t *testing.T) {
	ctx := t.Context()
	env := getTestEnv(ctx, t, envOpts{})
	authenticator := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(authenticator)
	ctx, err := authenticator.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	ctx, err = prefix.AttachUserPrefixToContext(ctx, authenticator)
	require.NoError(t, err)
	workDir := testfs.MakeTempDir(t)

	inputResource, inputContents := testdigest.RandomCASResourceBuf(t, 32)
	err = env.GetCache().Set(ctx, inputResource, inputContents)
	require.NoError(t, err)
	cmd := &repb.Command{
		Arguments:   []string{"sh", "-c", "cat input.txt; printf result > out/result.txt; printf ignored > ignored.txt"},
		OutputFiles: []string{"out/result.txt"},
	}
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{Command: cmd}, opts)
	require.NoError(t, err)
	// There's no prefetcher, so the container downloads the input when the
	// guest reads it.
	c.SetTaskFileSystemLayout(&container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
			{Name: "input.txt", Digest: inputResource.GetDigest()},
		}}},
		OutputFiles: cmd.GetOutputFiles(),
	})

	res := c.Run(ctx, cmd, workDir, oci.Credentials{})

	err = c.Remove(context.Background())
	require.NoError(t, err)
	require.NoError(t, res.Error)
	require.Equal(t, 0, res.ExitCode)
	require.Equal(t, inputContents, res.Stdout)
	require.Equal(t, int64(1), res.VfsStats.GetFileDownloadCount())
	require.Equal(t, int64(len(inputContents)), res.VfsStats.GetFileDownloadSizeBytes())
	require.Positive(t, res.VfsStats.GetFileDownloadDurationUsec())
	require.Equal(t, "result", testfs.ReadFileAsString(t, workDir, "out/result.txt"))
	// The input never reaches the workspace directory, and only the declared
	// outputs are copied back to it.
	_, err = os.Stat(filepath.Join(workDir, "input.txt"))
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(filepath.Join(workDir, "ignored.txt"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestFirecrackerRun_LazyInputDownloadFails_ReturnsDownloadError(t *testing.T) {
	ctx := t.Context()
	env := getTestEnv(ctx, t, envOpts{})
	authenticator := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(authenticator)
	ctx, err := authenticator.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	ctx, err = prefix.AttachUserPrefixToContext(ctx, authenticator)
	require.NoError(t, err)
	workDir := testfs.MakeTempDir(t)

	// The input isn't in the cache, and the command ignores the read error and
	// exits successfully. The result must still have the download error.
	inputResource, _ := testdigest.RandomCASResourceBuf(t, 32)
	cmd := &repb.Command{Arguments: []string{"sh", "-c", "cat input.txt || true"}}
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{Command: cmd}, opts)
	require.NoError(t, err)
	c.SetTaskFileSystemLayout(&container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
			{Name: "input.txt", Digest: inputResource.GetDigest()},
		}}},
	})

	res := c.Run(ctx, cmd, workDir, oci.Credentials{})

	err = c.Remove(context.Background())
	require.NoError(t, err)
	require.True(t, status.IsFailedPreconditionError(res.Error), "%v", res.Error)
	require.Equal(t, commandutil.NoExitCode, res.ExitCode)
	require.Contains(t, string(res.Stderr), "Input/output error")
}

func TestFirecrackerRun_LazyInputs_ReportsAccessedPaths(t *testing.T) {
	// Set up a tree containing two files, a.txt and b.txt.
	aResource, aContents := testdigest.RandomCASResourceBuf(t, 32)
	bResource, bContents := testdigest.RandomCASResourceBuf(t, 32)
	paddingResource, paddingContents := testdigest.RandomCASResourceBuf(t, 1<<20)
	inputs := &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
		{Name: "a.txt", Digest: aResource.GetDigest()},
		// .padding adds extra data blocks between a.txt and b.txt to work
		// around the host kernel's readahead, since otherwise the kernel would
		// read past a.txt into the data blocks for b.txt.
		// TODO(bduffany): investigate whether we should disable readahead.
		// This can cause extra files to get reported in AccessedPaths which
		// never actually get accessed.
		{Name: ".padding", Digest: paddingResource.GetDigest()},
		{Name: "b.txt", Digest: bResource.GetDigest()},
	}}}

	for _, tc := range []struct {
		name         string
		command      []string
		wantAccessed []string
	}{
		{
			name:         "ReadFile",
			command:      []string{"cat", "a.txt"},
			wantAccessed: []string{"a.txt"},
		},
		{
			name:    "ListDirectory",
			command: []string{"ls", "-la"},
			// Listing a directory only reads metadata, so we should not report
			// any accessed files.
			wantAccessed: nil,
		},
		{
			name:    "CreateFile",
			command: []string{"touch", "c.txt"},
			// c.txt isn't an input, and creating it doesn't read any inputs.
			wantAccessed: nil,
		},
		{
			name:    "HardLinkFile",
			command: []string{"ln", "a.txt", "c.txt"},
			// Hard-linking a.txt only changes metadata, so we should not report
			// a.txt.
			wantAccessed: nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			env := getTestEnv(ctx, t, envOpts{})
			authenticator := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
			env.SetAuthenticator(authenticator)
			ctx, err := authenticator.WithAuthenticatedUser(ctx, "US1")
			require.NoError(t, err)
			ctx, err = prefix.AttachUserPrefixToContext(ctx, authenticator)
			require.NoError(t, err)
			workDir := testfs.MakeTempDir(t)

			err = env.GetCache().Set(ctx, aResource, aContents)
			require.NoError(t, err)
			err = env.GetCache().Set(ctx, paddingResource, paddingContents)
			require.NoError(t, err)
			err = env.GetCache().Set(ctx, bResource, bContents)
			require.NoError(t, err)
			cmd := &repb.Command{Arguments: tc.command}
			opts := firecracker.ContainerOpts{
				ContainerImage:         busyboxImage,
				ActionWorkingDirectory: workDir,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:           1,
					MemSizeMb:         2500,
					NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
					ScratchDiskSizeMb: 100,
				},
				ExecutorConfig: getExecutorConfig(t),
			}
			c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{Command: cmd}, opts)
			require.NoError(t, err)
			c.SetTaskFileSystemLayout(&container.FileSystemLayout{
				DigestFunction: repb.DigestFunction_SHA256,
				Inputs:         inputs,
			})

			res := c.Run(ctx, cmd, workDir, oci.Credentials{})

			err = c.Remove(context.Background())
			require.NoError(t, err)
			require.NoError(t, res.Error)
			require.Equal(t, 0, res.ExitCode, "stderr: %s", res.Stderr)

			// Ignore .padding, since the host may read ahead into it.
			accessed := slices.DeleteFunc(slices.Clone(res.AccessedPaths), func(path string) bool {
				return path == ".padding"
			})
			require.ElementsMatch(t, tc.wantAccessed, accessed)
		})
	}
}

func TestFirecrackerExec_LazyInputsExecCanceled_CopiesUnreadInputDeclaredAsOutput(t *testing.T) {
	ctx := t.Context()
	env := getTestEnv(ctx, t, envOpts{})
	authenticator := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(authenticator)
	ctx, err := authenticator.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	ctx, err = prefix.AttachUserPrefixToContext(ctx, authenticator)
	require.NoError(t, err)
	workDir := testfs.MakeTempDir(t)

	// input.txt is an input and also an output. The command never reads it,
	// so the container only fetches it when it copies the outputs, which is
	// after the test cancels the exec context.
	inputResource, inputContents := testdigest.RandomCASResourceBuf(t, 32)
	err = env.GetCache().Set(ctx, inputResource, inputContents)
	require.NoError(t, err)
	cmd := &repb.Command{
		Arguments:   []string{"sh", "-c", "echo started >&2; sleep infinity"},
		OutputFiles: []string{"input.txt"},
	}
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{Command: cmd}, opts)
	require.NoError(t, err)
	c.SetTaskFileSystemLayout(&container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
			{Name: "input.txt", Digest: inputResource.GetDigest()},
		}}},
		OutputFiles: cmd.GetOutputFiles(),
	})
	err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.NoError(t, err)
	err = c.Create(ctx, opts.ActionWorkingDirectory)
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(context.Background())
		require.NoError(t, err)
	})
	// Cancel the exec context once the command is running, as is the case
	// when a task times out.
	stderrReader, stderrWriter := io.Pipe()
	execCtx, cancel := context.WithCancel(ctx)
	go func() {
		defer cancel()
		_, _ = io.ReadFull(stderrReader, make([]byte, len("started\n")))
	}()

	res := c.Exec(execCtx, cmd, &interfaces.Stdio{Stderr: stderrWriter})

	require.True(t, status.IsCanceledError(res.Error), "expected Canceled, but got: %s", res.Error)
	copiedInput := testfs.ReadFileAsString(t, workDir, "input.txt")
	require.Equal(t, string(inputContents), copiedInput)
}

func TestFirecrackerLifecycle(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")

	path := filepath.Join(workDir, "world.txt")
	if err := os.WriteFile(path, []byte("world"), 0660); err != nil {
		t.Fatal(err)
	}
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `printf "$GREETING $(cat world.txt)" && printf "foo" >&2`},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "GREETING", Value: "Hello"},
		},
	}
	expectedResult := &interfaces.CommandResult{
		ExitCode: 0,
		Stdout:   []byte("Hello world"),
		Stderr:   []byte("foo"),
	}

	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	if err != nil {
		t.Fatal(err)
	}

	cached, err := c.IsImageCached(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !cached {
		if err := c.PullImage(ctx, oci.Credentials{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Create(ctx, opts.ActionWorkingDirectory); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		log.Debugf("Cleaning up...")
		if err := c.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	})
	res := c.Exec(ctx, cmd, nil)
	if res.Error != nil {
		t.Fatal(res.Error)
	}
	assertCommandResult(t, expectedResult, res)
}

// All other tests start with pre-warmed EXT4 images (because image conversion
// is expensive), so this test exists just to exercise the case where we have to
// convert an image. It uses a small image hosted locally (busybox) so it runs
// relatively quickly.
func TestFirecrackerRunWithColdImageCache(t *testing.T) {
	ctx := t.Context()
	flags.Set(t, "executor.container_registry_allowed_private_ips", []string{"127.0.0.1/32"})

	// Serve the busybox image from a local registry under a digest-qualified
	// reference that doesn't match any of the preloaded image references.
	reg := testregistry.Run(t, testregistry.Opts{})
	t.Cleanup(func() {
		require.NoError(t, reg.Shutdown())
	})
	image := testregistry.ImageFromRlocationpath(t, busyboxOCIImageRlocationpath)
	imageDigest, err := image.Digest()
	require.NoError(t, err)
	reg.Push(t, image, "busybox", nil)
	imageRef := reg.ImageAddress("busybox") + "@" + imageDigest.String()

	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	require.NoError(t, os.WriteFile(filepath.Join(workDir, "world.txt"), []byte("world"), 0660))

	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `printf "$GREETING $(cat world.txt)" && printf "foo" >&2`},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "GREETING", Value: "Hello"},
		},
	}
	expectedResult := &interfaces.CommandResult{
		ExitCode: 0,
		Stdout:   []byte("Hello world"),
		Stderr:   []byte("foo"),
	}
	opts := firecracker.ContainerOpts{
		ContainerImage:         imageRef,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	require.NoError(t, err)

	// Verify the image is not cached initially.
	cached, err := c.IsImageCached(ctx)
	require.NoError(t, err)
	require.False(t, cached)

	// Run the full lifecycle, which must pull and convert the image before the VM
	// can start.
	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	require.NoError(t, res.Error)
	assertCommandResult(t, expectedResult, res)

	// Image conversion should populate the cache for future runs.
	cached, err = c.IsImageCached(ctx)
	require.NoError(t, err)
	require.True(t, cached)
}

func TestFirecrackerPullImageIfNecessary_CachedImageRequiresReauth(t *testing.T) {
	ctx := context.Background()
	flags.Set(t, "executor.container_registry_allowed_private_ips", []string{"127.0.0.1/32"})
	flags.Set(t, "executor.local_cache_store_ext4_images", true)

	env := getTestEnv(ctx, t, envOpts{})
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1", "US2", "GR2"))
	env.SetAuthenticator(ta)
	env.SetImageCacheAuthenticator(container.NewImageCacheAuthenticator(container.ImageCacheAuthenticatorOpts{}))

	registryCreds := &testregistry.BasicAuthCreds{
		Username: "test",
		Password: "test",
	}
	reg := testregistry.Run(t, testregistry.Opts{Creds: registryCreds})
	t.Cleanup(func() {
		require.NoError(t, reg.Shutdown())
	})
	imageRef, image := reg.PushNamedImage(t, "firecracker-private-image:latest", registryCreds)
	imageDigest, err := image.Digest()
	require.NoError(t, err)
	imageRef = strings.TrimSuffix(imageRef, ":latest") + "@" + imageDigest.String()

	opts := firecracker.ContainerOpts{
		ContainerImage:         imageRef,
		ActionWorkingDirectory: testfs.MakeTempDir(t),
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	newContainer := func(ctx context.Context) *firecracker.FirecrackerContainer {
		containerOpts := opts
		containerOpts.ActionWorkingDirectory = testfs.MakeTempDir(t)
		c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, containerOpts)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, c.Remove(context.Background()))
		})
		return c
	}
	requireCached := func(ctx context.Context, c *firecracker.FirecrackerContainer) {
		cached, err := c.IsImageCached(ctx)
		require.NoError(t, err)
		require.True(t, cached, "sanity check: image should already be cached")
	}

	authedCtx, err := ta.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)

	// Do an authorized pull as GR1.
	gr1Container := newContainer(authedCtx)
	require.NoError(t, container.PullImageIfNecessary(
		authedCtx, env, gr1Container,
		oci.Credentials{Username: registryCreds.Username, Password: registryCreds.Password},
		opts.ContainerImage, opts.UseOCIFetcher,
	))
	requireCached(ctx, gr1Container)

	// Try an unauthorized pull as GR1 (with wrong creds). Should fail
	gr1WrongCredsContainer := newContainer(authedCtx)
	requireCached(ctx, gr1WrongCredsContainer)
	err = gr1WrongCredsContainer.PullImage(
		authedCtx,
		oci.Credentials{Username: registryCreds.Username, Password: "wrong"},
	)
	require.Error(t, err)
	require.True(
		t,
		status.IsPermissionDeniedError(err) || status.IsUnauthenticatedError(err),
		"expected auth error for cached image access with wrong creds, got %s",
		err,
	)

	// Try to do an unauthorized pull as ANON (should fail)
	anonymousContainer := newContainer(ctx)
	requireCached(ctx, anonymousContainer)
	err = container.PullImageIfNecessary(ctx, env, anonymousContainer, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.Error(t, err)
	require.True(
		t,
		status.IsPermissionDeniedError(err) || status.IsUnauthenticatedError(err),
		"expected auth error for cached image access without re-auth, got %s",
		err,
	)

	// Try to do an unauthorized pull as GR2 (should fail)
	gr2Ctx, err := ta.WithAuthenticatedUser(ctx, "US2")
	require.NoError(t, err)
	gr2Container := newContainer(gr2Ctx)
	requireCached(ctx, gr2Container)
	err = container.PullImageIfNecessary(gr2Ctx, env, gr2Container, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.Error(t, err)
	require.True(
		t,
		status.IsPermissionDeniedError(err) || status.IsUnauthenticatedError(err),
		"expected auth error for cached image access from another group without re-auth, got %s",
		err,
	)
}

func TestFirecrackerPullImage_SkipsPullWhenContainerfsCached(t *testing.T) {
	ctx := context.Background()
	flags.Set(t, "executor.container_registry_allowed_private_ips", []string{"127.0.0.1/32"})

	// Mock requests to the container registry.
	var manifestRequests, blobRequests atomic.Int32
	reg := testregistry.Run(t, testregistry.Opts{
		HttpInterceptor: func(w http.ResponseWriter, r *http.Request) bool {
			if strings.Contains(r.URL.Path, "/blobs/") {
				blobRequests.Add(1)
			} else if strings.Contains(r.URL.Path, "/manifests/") {
				manifestRequests.Add(1)
			}
			return true
		},
	})
	t.Cleanup(func() {
		require.NoError(t, reg.Shutdown())
	})

	// The test registry listens on a random port, so this image ref is unique
	// to this test run and is guaranteed not to be present in the executor
	// image cache, which may be shared across runs.
	imageRef, _ := reg.PushNamedImage(t, "firecracker-skip-redundant-pull:latest", nil)

	// Reset the registry counters so they only reflect requests made by following code.
	manifestRequests.Store(0)
	blobRequests.Store(0)

	env := getTestEnv(ctx, t, envOpts{})
	opts := firecracker.ContainerOpts{
		ContainerImage:         imageRef,
		ActionWorkingDirectory: testfs.MakeTempDir(t),
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	instanceName := snaputil.SnapshotPartitionPrefix + "/instance"
	newContainer := func() *firecracker.FirecrackerContainer {
		containerOpts := opts
		containerOpts.ActionWorkingDirectory = testfs.MakeTempDir(t)
		c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{
			ExecuteRequest: &repb.ExecuteRequest{InstanceName: instanceName},
		}, containerOpts)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, c.Remove(context.Background()))
		})
		return c
	}

	// Sanity check: the image should not be cached yet.
	coldContainer := newContainer()
	cached, err := coldContainer.IsImageCached(ctx)
	require.NoError(t, err)
	require.False(t, cached)
	require.Equal(t, int32(0), blobRequests.Load())

	// Cache a chunked containerfs for the image, as a previous VM run would've.
	loader, err := snaploader.New(env)
	require.NoError(t, err)
	const chunkSize = 512 * 1024
	workDir := testfs.MakeTempDir(t)
	// The chunk contents are arbitrary: no VM is booted here, so only the presence
	// of the cache entry matters.
	testfs.WriteRandomString(t, workDir, "containerfs.ext4", 4*chunkSize)
	ext4Path := filepath.Join(workDir, "containerfs.ext4")
	cow, err := snaploader.UnpackContainerImage(
		ctx, loader, instanceName, imageRef, diskimage.Ext4, ext4Path,
		testfs.MakeDirAll(t, workDir, "chunks"), chunkSize,
		snaploader.RemoteContainerImageAccessOptions{RemoteReadsEnabled: true, RemoteWritesEnabled: true})
	require.NoError(t, err)
	t.Cleanup(func() {
		cow.Close()
	})

	// A container for a subsequent task should now see the cached containerfs.
	c := newContainer()
	cached, err = c.IsImageCached(ctx)
	require.NoError(t, err)
	require.True(t, cached)

	// Call PullImage, as a clean VM run would.
	require.NoError(t, c.PullImage(ctx, oci.Credentials{}))

	// Because the chunked containerfs is already cached, PullImage should not download the image layers
	// from the registry.
	require.Equal(t, int32(0), blobRequests.Load())
	// The manifest should still have been fetched, in order to authenticate with the registry.
	require.Greater(t, manifestRequests.Load(), int32(0))
}

func TestFirecrackerVMExecReadySignalAfterSnapshotResume(t *testing.T) {
	flags.Set(t, "executor.firecracker_vmexec_ready_signal", true)
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	workDir := testfs.MakeDirAll(t, testfs.MakeTempDir(t), "work")
	cfg := getExecutorConfig(t)
	task := &repb.ExecutionTask{
		Command: &repb.Command{
			Arguments: []string{"true"},
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
				{Name: platform.SnapshotSavePolicyPropertyName, Value: platform.AlwaysSaveSnapshot},
			}},
		},
	}
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:            1,
			MemSizeMb:          minMemSizeMB,
			NetworkMode:        fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb:  100,
			GuestKernelVersion: cfg.DefaultGuestKernelVersion,
			FirecrackerVersion: cfg.FirecrackerVersion,
			GuestApiVersion:    cfg.GuestAPIVersion,
		},
		ExecutorConfig: cfg,
	}
	c, err := firecracker.NewContainer(ctx, env, task, opts)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Remove(ctx))
	})
	require.NoError(t, container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher))
	require.NoError(t, c.Create(ctx, workDir))

	res := c.Exec(ctx, task.Command, nil /*=stdio*/)
	require.NoError(t, res.Error)
	require.NoError(t, c.Pause(ctx))
	require.NoError(t, c.Unpause(ctx))

	res = c.Exec(ctx, task.Command, nil /*=stdio*/)
	require.NoError(t, res.Error)
	require.True(t, res.VMMetrics.GetVmExecReadySignalReceived())
	require.EqualValues(t, 1, res.VMMetrics.GetVmExecDialAttempts())
}

func TestFirecrackerSnapshotAndResume(t *testing.T) {
	// Test for both small and large memory sizes
	for _, memorySize := range []int64{minMemSizeMB, 4000} {
		ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
		env := getTestEnv(ctx, t, envOpts{})
		env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
		rootDir := testfs.MakeTempDir(t)
		workDir := testfs.MakeDirAll(t, rootDir, "work")

		cfg := getExecutorConfig(t)
		opts := firecracker.ContainerOpts{
			ContainerImage:         busyboxImage,
			ActionWorkingDirectory: workDir,
			VMConfiguration: &fcpb.VMConfiguration{
				NumCpus:            1,
				MemSizeMb:          memorySize,
				NetworkMode:        fcpb.NetworkMode_NETWORK_MODE_OFF,
				ScratchDiskSizeMb:  100,
				GuestKernelVersion: cfg.DefaultGuestKernelVersion,
				FirecrackerVersion: cfg.FirecrackerVersion,
				GuestApiVersion:    cfg.GuestAPIVersion,
			},
			ExecutorConfig: cfg,
		}
		task := &repb.ExecutionTask{
			Command: &repb.Command{
				// Note: platform must match in order to share snapshots
				Platform: &repb.Platform{Properties: []*repb.Platform_Property{
					{Name: "recycle-runner", Value: "true"},
					{Name: platform.MinTimeBetweenSnapshotWritesPropertyName, Value: "0s"},
				}},
				Arguments: []string{"./buildbuddy_ci_runner"},
			},
		}

		c, err := firecracker.NewContainer(ctx, env, task, opts)
		if err != nil {
			t.Fatal(err)
		}

		if err := container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher); err != nil {
			t.Fatalf("unable to pull image: %s", err)
		}

		if err := c.Create(ctx, opts.ActionWorkingDirectory); err != nil {
			t.Fatalf("unable to Create container: %s", err)
		}
		t.Cleanup(func() {
			if err := c.Remove(ctx); err != nil {
				t.Fatal(err)
			}
		})

		cmd := &repb.Command{
			// Run a script that increments /workspace/count (on workspacefs) and
			// /root/count (on scratchfs), or writes 0 if the file doesn't exist.
			// This will let us test whether the scratchfs is sticking around across
			// runs, and whether workspacefs is being correctly reset across runs.
			Arguments: []string{"sh", "-c", `
			for dir in /workspace /root; do
				(
					cd "$dir"
					if [[ -e ./count ]]; then
						count=$(cat ./count)
						count=$((count+1))
						printf "$count" > ./count
					else
						printf 0 > ./count
					fi
					echo "$PWD/count: $(cat count)"
				)
			done
			# Accumulate some CPU usage.
			cat /dev/zero | head -c 100000000 >/dev/null
		`},
		}

		res := c.Exec(ctx, cmd, nil /*=stdio*/)
		require.NoError(t, res.Error)
		assert.Equal(t, int64(0), res.VMMetadata.GetSavedSnapshotVersionNumber())
		require.Equal(t, "/workspace/count: 0\n/root/count: 0\n", string(res.Stdout))
		require.NotContains(t, string(res.AuxiliaryLogs["vm_log_tail.txt"]), "is not a multiple of sector size")
		// The first task on the VM paid the boot cost, so it should report the
		// vmexec init duration. The dockerd/DNS waits should be zero since
		// neither is enabled for this VM.
		assert.Greater(t, res.VMMetrics.GetVmExecInitDurationUsec(), int64(0))
		assert.Zero(t, res.VMMetrics.GetDockerdWaitDurationUsec())
		assert.Zero(t, res.VMMetrics.GetVmDnsWaitDurationUsec())
		assert.Greater(t, res.VMMetrics.GetVmExecDialDurationUsec(), int64(0))

		// Try pause, unpause, exec several times.
		var cpuMillisObservations []float64
		for i := 1; i <= 4; i++ {
			if err := c.Pause(ctx); err != nil {
				t.Fatalf("unable to pause container: %s", err)
			}

			countBefore := rand.Intn(100)
			err := os.WriteFile(filepath.Join(workDir, "count"), []byte(fmt.Sprint(countBefore)), 0644)
			require.NoError(t, err)

			if err := c.Unpause(ctx); err != nil {
				t.Fatalf("unable to unpause container: %s", err)
			}

			res := c.Exec(ctx, cmd, nil /*=stdio*/)
			require.NoError(t, res.Error)
			assert.Equal(t, int64(i), res.VMMetadata.GetSavedSnapshotVersionNumber())
			// Tasks on a VM resumed from a snapshot did not pay the boot cost,
			// so boot timings should be cleared.
			assert.Zero(t, res.VMMetrics.GetVmExecInitDurationUsec())
			// The vmexec connection is re-established for each task, so the
			// dial duration should be reported even on resumed VMs.
			assert.Greater(t, res.VMMetrics.GetVmExecDialDurationUsec(), int64(0))
			assert.Equal(t, fmt.Sprintf("/workspace/count: %d\n/root/count: %d\n", countBefore+1, i), string(res.Stdout))
			require.NotContains(t, string(res.AuxiliaryLogs["vm_log_tail.txt"]), "is not a multiple of sector size")
			cpuMillisObservations = append(cpuMillisObservations, float64(res.UsageStats.GetCpuNanos())/1e6)
		}

		// CPU usage should be reported per-task rather than accumulated over
		// time. This means that the CPU usage observations should not be
		// strictly increasing, or in the rare case that it's strictly
		// increasing, the difference between the max and min reported usage
		// should be pretty low.
		spread := slices.Max(cpuMillisObservations) - slices.Min(cpuMillisObservations)
		require.True(t, !slices.IsSorted(cpuMillisObservations) || spread < slices.Min(cpuMillisObservations), "unexpected CPU usage measurements %v", cpuMillisObservations)
	}

}

func TestFirecrackerSnapshotAndResume_GuestKernelVersionChange(t *testing.T) {
	ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
	env := getTestEnv(ctx, t, envOpts{})
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	workDir := testfs.MakeDirAll(t, testfs.MakeTempDir(t), "work")
	cfg := getExecutorConfig(t)
	originalGuestKernelVersion := cfg.DefaultGuestKernelVersion
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: cfg,
	}
	task := &repb.ExecutionTask{
		Command: &repb.Command{
			Arguments: []string{"./buildbuddy_ci_runner"},
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
				{Name: platform.SnapshotSavePolicyPropertyName, Value: platform.AlwaysSaveSnapshot},
				{Name: platform.MinTimeBetweenSnapshotWritesPropertyName, Value: "0s"},
			}},
		},
	}
	createVM := func(task *repb.ExecutionTask) *firecracker.FirecrackerContainer {
		t.Helper()
		vm, err := firecracker.NewContainer(ctx, env, task, opts)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, vm.Remove(ctx)) })
		require.NoError(t, container.PullImageIfNecessary(ctx, env, vm, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher))
		require.NoError(t, vm.Create(ctx, workDir))
		return vm
	}

	original := createVM(task)
	require.Equal(t, cfg.DefaultGuestKernelVersion, original.VMConfig().GetGuestKernelVersion())
	res := original.Exec(ctx, &repb.Command{Arguments: []string{"sh", "-c", "echo preserved > /root/kernel-version-test"}}, nil /*=stdio*/)
	require.NoError(t, res.Error)
	require.Zero(t, res.ExitCode)
	require.Equal(t, originalGuestKernelVersion, res.VMMetrics.GetGuestKernelImageHash())
	require.NoError(t, original.Pause(ctx))

	// Simulate a change to the default guest kernel version.
	// We should still be able to resume from the snapshot with the original guest kernel version.
	updatedCfg := *cfg
	updatedCfg.DefaultGuestKernelVersion = "updated-guest-kernel"
	opts.ExecutorConfig = &updatedCfg
	resumed := createVM(task)
	require.Empty(t, cmp.Diff(original.SnapshotKeySet(), resumed.SnapshotKeySet(), protocmp.Transform()))
	require.Equal(t, originalGuestKernelVersion, resumed.VMConfig().GetGuestKernelVersion())
	res = resumed.Exec(ctx, &repb.Command{Arguments: []string{"cat", "/root/kernel-version-test"}}, nil /*=stdio*/)
	require.NoError(t, res.Error)
	require.Zero(t, res.ExitCode)
	// The output from the original run should be present in the snapshot.
	require.Equal(t, "preserved\n", string(res.Stdout))
	// The resumed VM is still running the original kernel, so that's the
	// version that should be reported for the execution.
	require.Equal(t, originalGuestKernelVersion, res.VMMetrics.GetGuestKernelImageHash())

	// Changing other fields in the snapshot key should still cause a cold boot.
	// Cold boots should use the updated default guest kernel version.
	coldTask := task.CloneVT()
	coldTask.Command.Platform = nil
	cold := createVM(coldTask)
	require.Equal(t, updatedCfg.DefaultGuestKernelVersion, cold.VMConfig().GetGuestKernelVersion())
}

func TestFirecracker_LocalSnapshotSharing(t *testing.T) {
	ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
	env := getTestEnv(ctx, t, envOpts{})
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	rootDir := testfs.MakeTempDir(t)
	cfg := getExecutorConfig(t)

	var containersToCleanup []*firecracker.FirecrackerContainer
	t.Cleanup(func() {
		for _, vm := range containersToCleanup {
			err := vm.Remove(ctx)
			assert.NoError(t, err)
		}
	})

	workDir := testfs.MakeDirAll(t, rootDir, "work")
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB, // small to make snapshotting faster.
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: cfg,
	}
	task := &repb.ExecutionTask{
		Command: &repb.Command{
			// Note: platform must match in order to share snapshots
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
				// Save a snapshot for every run.
				{Name: platform.SnapshotSavePolicyPropertyName, Value: platform.AlwaysSaveSnapshot},
			}},
			Arguments: []string{"./buildbuddy_ci_runner"},
		},
	}
	baseVM, err := firecracker.NewContainer(ctx, env, task, opts)
	require.NoError(t, err)
	containersToCleanup = append(containersToCleanup, baseVM)
	err = container.PullImageIfNecessary(ctx, env, baseVM, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.NoError(t, err)
	err = baseVM.Create(ctx, opts.ActionWorkingDirectory)
	require.NoError(t, err)

	// Create a snapshot. Data written to this snapshot should persist
	// when other VMs reuse the snapshot
	cmd := appendToLog("Base")
	res := baseVM.Exec(ctx, cmd, nil /*=stdio*/)
	require.NoError(t, res.Error)
	assert.Equal(t, int64(0), res.VMMetadata.GetSavedSnapshotVersionNumber())
	require.Equal(t, "Base\n", string(res.Stdout))
	err = baseVM.Pause(ctx)
	require.NoError(t, err)

	containers := make([]*firecracker.FirecrackerContainer, 0, 4)
	// Load the same base snapshot from multiple VMs - there should be no
	// corruption or data transfer from snapshot sharing
	for i := range 4 {
		workDir = testfs.MakeDirAll(t, rootDir, fmt.Sprintf("work-%d", i))
		opts = firecracker.ContainerOpts{
			ContainerImage:         busyboxImage,
			ActionWorkingDirectory: workDir,
			VMConfiguration: &fcpb.VMConfiguration{
				NumCpus:           1,
				MemSizeMb:         minMemSizeMB, // small to make snapshotting faster.
				NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
				ScratchDiskSizeMb: 100,
			},
			ExecutorConfig: cfg,
		}
		forkedVM, err := firecracker.NewContainer(ctx, env, task, opts)
		require.NoError(t, err)
		containers = append(containers, forkedVM)
		containersToCleanup = append(containersToCleanup, forkedVM)

		// The new VM should reuse the Base VM's snapshot, whether we call
		// Create() or Unpause()
		if i%2 == 0 {
			err = forkedVM.Unpause(ctx)
			require.NoError(t, err)
		} else {
			err = forkedVM.Create(ctx, workDir)
			require.NoError(t, err)
		}

		// Write VM-specific data to the log
		cmd = appendToLog(fmt.Sprintf("Fork-%d", i))
		res = forkedVM.Exec(ctx, cmd, nil /*=stdio*/)
		require.NoError(t, res.Error)
		assert.Equal(t, int64(1), res.VMMetadata.GetSavedSnapshotVersionNumber())
		// The log should contain data written to the original snapshot
		// and the current VM, but not from any of the other VMs sharing
		// the same original snapshot
		require.Equal(t, fmt.Sprintf("Base\nFork-%d\n", i), string(res.Stdout))
	}

	// We want to test having multiple VMs start from the same snapshot. Pausing
	// overwrites any pre-existing snapshot, so to ensure all the forked VMs
	// start from the same base snapshot, don't pause them until after all
	// forked VMs have started from the base snapshot
	//
	// Pause multiple VMs simultaneously to test no race conditions / corruption
	// when writing sharable snapshots
	var wg sync.WaitGroup
	for i := range 3 {
		wg.Go(func() {
			c := containers[i]
			// Each new VM shouldn't have trouble saving snapshots themselves
			err := c.Pause(ctx)
			require.NoError(t, err)
		})
	}
	wg.Wait()

	// Test that a new VM uses the newest snapshot

	// Create a snapshot from Fork-3
	c := containers[3]
	err = c.Pause(ctx)
	require.NoError(t, err)

	// A new VM should use the snapshot from Fork-3
	workDir = testfs.MakeDirAll(t, rootDir, "work-last")
	opts = firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB, // small to make snapshotting faster.
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: cfg,
	}
	c, err = firecracker.NewContainer(ctx, env, task, opts)
	require.NoError(t, err)
	containersToCleanup = append(containersToCleanup, c)

	// This VM should load the snapshot saved by the last forked VM to Pause
	err = c.Create(ctx, workDir)
	require.NoError(t, err)
	cmd = appendToLog("Last")
	res = c.Exec(ctx, cmd, nil /*=stdio*/)
	require.NoError(t, res.Error)
	assert.Equal(t, int64(2), res.VMMetadata.GetSavedSnapshotVersionNumber())
	require.Equal(t, "Base\nFork-3\nLast\n", string(res.Stdout))

	err = c.Pause(ctx)
	require.NoError(t, err)
}

func TestFirecracker_LocalSnapshotSharing_DontResave(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	rootDir := testfs.MakeTempDir(t)
	cfg := getExecutorConfig(t)

	var containersToCleanup []*firecracker.FirecrackerContainer
	t.Cleanup(func() {
		for _, vm := range containersToCleanup {
			err := vm.Remove(ctx)
			assert.NoError(t, err)
		}
	})

	workDir := testfs.MakeDirAll(t, rootDir, "work")
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB, // small to make snapshotting faster.
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: cfg,
	}
	task := &repb.ExecutionTask{
		Command: &repb.Command{
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			}},
			// Not a .buildbuddy_ci_runner command, so we shouldn't save multiple snapshots
		},
	}
	baseVM, err := firecracker.NewContainer(ctx, env, task, opts)
	require.NoError(t, err)
	containersToCleanup = append(containersToCleanup, baseVM)
	err = container.PullImageIfNecessary(ctx, env, baseVM, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.NoError(t, err)
	err = baseVM.Create(ctx, opts.ActionWorkingDirectory)
	require.NoError(t, err)

	// Create a snapshot. Data written to this snapshot should persist
	// when other VMs reuse the snapshot
	cmd := appendToLog("Base")
	res := baseVM.Exec(ctx, cmd, nil /*=stdio*/)
	require.NoError(t, res.Error)
	assert.Equal(t, int64(0), res.VMMetadata.GetSavedSnapshotVersionNumber())
	require.Equal(t, "Base\n", string(res.Stdout))
	err = baseVM.Pause(ctx)
	require.NoError(t, err)

	// Load the same base snapshot from multiple VMs - there should be no
	// corruption or data transfer from snapshot sharing
	for i := range 4 {
		workDir = testfs.MakeDirAll(t, rootDir, fmt.Sprintf("work-%d", i))
		opts = firecracker.ContainerOpts{
			ContainerImage:         busyboxImage,
			ActionWorkingDirectory: workDir,
			VMConfiguration: &fcpb.VMConfiguration{
				NumCpus:           1,
				MemSizeMb:         minMemSizeMB, // small to make snapshotting faster.
				NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
				ScratchDiskSizeMb: 100,
			},
			ExecutorConfig: cfg,
		}
		forkedVM, err := firecracker.NewContainer(ctx, env, task, opts)
		require.NoError(t, err)
		containersToCleanup = append(containersToCleanup, forkedVM)

		// The new VM should reuse the Base VM's snapshot, whether we call
		// Create() or Unpause()
		if i%2 == 0 {
			err = forkedVM.Unpause(ctx)
			require.NoError(t, err)
		} else {
			err = forkedVM.Create(ctx, workDir)
			require.NoError(t, err)
		}

		// Write VM-specific data to the log
		cmd = appendToLog(fmt.Sprintf("Fork-%d", i))
		res = forkedVM.Exec(ctx, cmd, nil /*=stdio*/)
		require.NoError(t, res.Error)
		assert.Equal(t, int64(1), res.VMMetadata.GetSavedSnapshotVersionNumber())
		// The log should contain data written to the original snapshot
		// and the current VM, but not from any of the other VMs sharing
		// the same original snapshot
		require.Equal(t, fmt.Sprintf("Base\nFork-%d\n", i), string(res.Stdout))
		// This shouldn't save a snapshot
		err = forkedVM.Pause(ctx)
		require.NoError(t, err)
	}
}

func TestFirecracker_LocalSnapshotSharing_DontResave_RemoteChunkFallback(t *testing.T) {
	ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
	env := getTestEnv(ctx, t, envOpts{})
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))

	filecacheRoot := testfs.MakeTempDir(t)
	fc := newTestFileCache(ctx, t, filecacheRoot, fileCacheSize)
	env.SetFileCache(fc)

	rootDir := testfs.MakeTempDir(t)
	cfg := getExecutorConfig(t)

	var containersToCleanup []*firecracker.FirecrackerContainer
	t.Cleanup(func() {
		for _, vm := range containersToCleanup {
			err := vm.Remove(ctx)
			assert.NoError(t, err)
		}
	})

	task := &repb.ExecutionTask{
		Command: &repb.Command{
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
				// Only a snapshot it none exists
				{Name: platform.SnapshotSavePolicyPropertyName, Value: platform.OnlySaveNonDefaultSnapshotIfNoneAvailable},
			}},
			// Use ci_runner so it supports remote snapshots
			Arguments: []string{"./buildbuddy_ci_runner"},
			EnvironmentVariables: []*repb.Command_EnvironmentVariable{
				{Name: "GIT_REPO_DEFAULT_BRANCH", Value: "main"},
				{Name: "GIT_BRANCH", Value: "pr"},
			},
		},
	}

	workDir := testfs.MakeDirAll(t, rootDir, "work")
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: cfg,
	}
	baseVM, err := firecracker.NewContainer(ctx, env, task, opts)
	require.NoError(t, err)
	containersToCleanup = append(containersToCleanup, baseVM)
	err = container.PullImageIfNecessary(ctx, env, baseVM, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.NoError(t, err)
	err = baseVM.Create(ctx, opts.ActionWorkingDirectory)
	require.NoError(t, err)

	// Create an initial snapshot. Data written to this snapshot should persist
	// when other VMs reuse the snapshot
	cmd := appendToLog("Base")
	res := baseVM.Exec(ctx, cmd, nil /*=stdio*/)
	require.NoError(t, res.Error)
	require.Equal(t, "Base\n", string(res.Stdout))
	assert.True(t, res.VMMetadata.GetSavedLocalSnapshot())
	err = baseVM.Pause(ctx)
	require.NoError(t, err)

	// Delete some chunks from the local filecache. The chunks should still
	// exist in the remote cache, so the local manifest should still be valid.
	loader, err := snaploader.New(env)
	require.NoError(t, err)
	snapshotKeys := baseVM.SnapshotKeySet()
	snap, err := loader.GetSnapshot(ctx, snapshotKeys, &snaploader.GetSnapshotOptions{
		SupportsRemoteChunks:   true,
		SupportsRemoteManifest: true,
		ReadPolicy:             platform.AlwaysReadNewestSnapshot,
	})
	require.NoError(t, err)

	deletedCount := 0
	for _, cf := range snap.GetChunkedFiles() {
		for i, c := range cf.GetChunks() {
			// Delete every other chunk
			if i%2 == 0 {
				deleted := fc.DeleteFile(ctx, &repb.FileNode{Digest: c.GetDigest()})
				if deleted {
					deletedCount++
				}
			}
		}
	}
	require.Greater(t, deletedCount, 0, "should have deleted at least one chunk")

	// Create a new VM that loads from the snapshot. Even though some chunks
	// are missing locally, they should be fetched from the remote cache.
	workDir2 := testfs.MakeDirAll(t, rootDir, "fork")
	opts.ActionWorkingDirectory = workDir2
	forkVM, err := firecracker.NewContainer(ctx, env, task, opts)
	require.NoError(t, err)
	containersToCleanup = append(containersToCleanup, forkVM)

	err = forkVM.Unpause(ctx)
	require.NoError(t, err)

	cmd = appendToLog("Fork")
	res = forkVM.Exec(ctx, cmd, nil /*=stdio*/)
	require.NoError(t, res.Error)
	require.Equal(t, "Base\nFork\n", string(res.Stdout))

	// The fork should not save a new local snapshot because the local manifest
	// exists and all chunks are available (locally or remotely).
	assert.False(t, res.VMMetadata.GetSavedLocalSnapshot())
}

func TestFirecracker_SnapshotSave_ACWriteCapability(t *testing.T) {
	flags.Set(t, "executor.enable_remote_snapshot_sharing", true)
	for _, tc := range []struct {
		name                   string
		capabilities           []cappb.Capability
		anonymous              bool
		malformedJWT           bool
		skipRemote             bool
		requireACWriteForLocal bool
		wantLocal              bool
		wantRemote             bool
	}{
		{name: "CAS-only key", capabilities: []cappb.Capability{cappb.Capability_CAS_WRITE}, wantLocal: true},
		{name: "Read only key", wantLocal: true},
		{name: "AC write key", capabilities: []cappb.Capability{cappb.Capability_CACHE_WRITE}, wantLocal: true, wantRemote: true},
		{name: "quota still applies", capabilities: []cappb.Capability{cappb.Capability_CACHE_WRITE}, skipRemote: true, wantLocal: true},
		{name: "anonymous", anonymous: true, wantLocal: true},
		{name: "malformed JWT", malformedJWT: true, wantLocal: true},
		{name: "local check with CAS-only key", requireACWriteForLocal: true, capabilities: []cappb.Capability{cappb.Capability_CAS_WRITE}},
		{name: "local check with AC write key", requireACWriteForLocal: true, capabilities: []cappb.Capability{cappb.Capability_CACHE_WRITE}, wantLocal: true, wantRemote: true},
		{name: "local check with anonymous caller", requireACWriteForLocal: true, anonymous: true},
		{name: "local check with malformed JWT", requireACWriteForLocal: true, malformedJWT: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.requireACWriteForLocal {
				flags.Set(t, "executor.firecracker_require_ac_write_for_local_snapshots", true)
			}
			ctx := context.Background()
			env := getTestEnv(ctx, t, envOpts{})
			workDir := testfs.MakeTempDir(t)
			// An explicit save policy and platform override cannot grant AC write.
			task := &repb.ExecutionTask{
				Command: &repb.Command{
					Arguments: []string{"./buildbuddy_ci_runner"},
					Platform: &repb.Platform{Properties: []*repb.Platform_Property{
						{Name: "recycle-runner", Value: "true"},
					}},
				},
				PlatformOverrides: &repb.Platform{Properties: []*repb.Platform_Property{
					{Name: platform.SnapshotSavePolicyPropertyName, Value: platform.AlwaysSaveSnapshot},
					{Name: platform.SkipRemoteSnapshotSavePropertyName, Value: "false"},
					{Name: platform.SkipLocalSnapshotSavePropertyName, Value: "false"},
				}},
			}
			if tc.skipRemote {
				platform.SetValue(task.PlatformOverrides, platform.SkipRemoteSnapshotSavePropertyName, "true")
			}
			opts := firecracker.ContainerOpts{
				ContainerImage:         busyboxImage,
				ActionWorkingDirectory: workDir,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:           1,
					MemSizeMb:         minMemSizeMB,
					NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
					ScratchDiskSizeMb: 100,
				},
				ExecutorConfig: getExecutorConfig(t),
			}
			c, err := firecracker.NewContainer(ctx, env, task, opts)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, c.Remove(ctx)) })
			require.NoError(t, container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher))
			require.NoError(t, c.Create(ctx, workDir))
			res := c.Exec(ctx, &repb.Command{Arguments: []string{"true"}}, nil /*=stdio*/)
			require.NoError(t, res.Error)
			require.Zero(t, res.ExitCode)

			saveCtx := ctx
			if tc.malformedJWT {
				saveCtx = auth.ContextWithTrustedJWT(ctx, "invalid")
			} else if !tc.anonymous {
				saveCtx = claims.AuthContextWithJWT(ctx, &claims.Claims{Capabilities: tc.capabilities}, nil)
				saveCtx = auth.ContextWithTrustedJWT(saveCtx, saveCtx.Value(authutil.ContextTokenStringKey).(string))
			}
			require.NoError(t, c.Pause(saveCtx))
			stats := c.PostCompletionStats().GetFirecrackerPostExecStats()
			assert.Equal(t, tc.wantRemote, stats.GetSnapshotSavedRemotely())
			assert.Equal(t, tc.wantLocal, stats.GetSnapshotSavedLocally())
		})
	}
}

func TestFirecracker_RemoteSnapshotSharing_SavePolicy(t *testing.T) {
	tests := []struct {
		name               string
		branch             string
		snapshotSavePolicy string
	}{
		{
			name:               "Always save - on main",
			branch:             "main",
			snapshotSavePolicy: platform.AlwaysSaveSnapshot,
		},
		{
			name:               "Always save - on feature branch",
			branch:             "pr-branch",
			snapshotSavePolicy: platform.AlwaysSaveSnapshot,
		},
		{
			name:               "Only save first non-default snapshot - on main",
			branch:             "main",
			snapshotSavePolicy: platform.OnlySaveFirstNonDefaultSnapshot,
		},
		{
			name:               "Only save first non-default snapshot - on feature branch",
			branch:             "pr-branch",
			snapshotSavePolicy: platform.OnlySaveFirstNonDefaultSnapshot,
		},
		{
			name:               "Only save non-default snapshot if no snapshots available - on main",
			branch:             "main",
			snapshotSavePolicy: platform.OnlySaveNonDefaultSnapshotIfNoneAvailable,
		},
		{
			name:               "Only save non-default snapshot if no snapshots available - on feature branch",
			branch:             "pr-branch",
			snapshotSavePolicy: platform.OnlySaveNonDefaultSnapshotIfNoneAvailable,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
			env := getTestEnv(ctx, t, envOpts{})
			rootDir := testfs.MakeTempDir(t)
			cfg := getExecutorConfig(t)

			env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
			filecacheRoot := testfs.MakeTempDir(t)
			fc := newTestFileCache(ctx, t, filecacheRoot, fileCacheSize)
			env.SetFileCache(fc)

			var containersToCleanup []*firecracker.FirecrackerContainer
			t.Cleanup(func() {
				for _, vm := range containersToCleanup {
					err := vm.Remove(ctx)
					assert.NoError(t, err)
				}
			})

			instanceName := "test-instance-name"
			task := &repb.ExecutionTask{
				Command: &repb.Command{
					// Note: platform must match in order to share snapshots
					Platform: &repb.Platform{Properties: []*repb.Platform_Property{
						{Name: "recycle-runner", Value: "true"},
						{Name: platform.SnapshotSavePolicyPropertyName, Value: tc.snapshotSavePolicy},
						{Name: platform.MinTimeBetweenSnapshotWritesPropertyName, Value: "0s"},
					}},
					Arguments: []string{"./buildbuddy_ci_runner"},
					EnvironmentVariables: []*repb.Command_EnvironmentVariable{
						{Name: "GIT_REPO_DEFAULT_BRANCH", Value: "main"},
						{Name: "GIT_BRANCH", Value: tc.branch},
					},
				},
				ExecuteRequest: &repb.ExecuteRequest{
					InstanceName: instanceName,
				},
			}

			runAndSnapshotVM := func(workDir string, stringToLog string, expectedOutput string, snapshotKeyOverride *fcpb.SnapshotKey, task *repb.ExecutionTask) *interfaces.CommandResult {
				opts := firecracker.ContainerOpts{
					ContainerImage:         busyboxImage,
					ActionWorkingDirectory: workDir,
					VMConfiguration: &fcpb.VMConfiguration{
						NumCpus:           1,
						MemSizeMb:         minMemSizeMB, // small to make snapshotting faster.
						NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
						ScratchDiskSizeMb: 100,
					},
					ExecutorConfig:      cfg,
					OverrideSnapshotKey: snapshotKeyOverride,
				}
				vm, err := firecracker.NewContainer(ctx, env, task, opts)
				require.NoError(t, err)
				containersToCleanup = append(containersToCleanup, vm)
				require.NoError(t, container.PullImageIfNecessary(ctx, env, vm, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher))
				err = vm.Create(ctx, workDir)
				require.NoError(t, err)
				cmd := appendToLog(stringToLog)
				res := vm.Exec(ctx, cmd, nil /*=stdio*/)
				require.NoError(t, res.Error)
				require.Equal(t, expectedOutput, string(res.Stdout))
				require.NotEmpty(t, res.VMMetadata.GetSnapshotId())
				err = vm.Pause(ctx)
				require.NoError(t, err)

				return res
			}

			// Create a snapshot for the default branch.
			mainTask := task.CloneVT()
			mainTask.Command.EnvironmentVariables = []*repb.Command_EnvironmentVariable{
				{
					Name:  "GIT_BRANCH",
					Value: "main",
				},
			}
			mainWorkDir := testfs.MakeDirAll(t, rootDir, "work")
			res := runAndSnapshotVM(mainWorkDir, "Main", "Main\n", nil, mainTask)
			assert.Equal(t, int64(0), res.VMMetadata.GetSavedSnapshotVersionNumber())

			// Create a snapshot on the branch specified by the test case.
			workDir := testfs.MakeDirAll(t, rootDir, "work")
			res = runAndSnapshotVM(workDir, "Test Branch 1", "Main\nTest Branch 1\n", nil, task)
			baseSnapshotId := res.VMMetadata.GetSnapshotId()
			assert.Equal(t, int64(1), res.VMMetadata.GetSavedSnapshotVersionNumber())

			// Start a VM from the snapshot. Artifacts should be stored locally in the filecache.
			// The log should contain data written to the original snapshot
			// and the current VM.
			workDirForkLocalFetch := testfs.MakeDirAll(t, rootDir, "work-fork-local-fetch")
			res = runAndSnapshotVM(workDirForkLocalFetch, "Test Branch 2", "Main\nTest Branch 1\nTest Branch 2\n", nil, task)
			assert.Equal(t, int64(2), res.VMMetadata.GetSavedSnapshotVersionNumber())

			// Clear the local filecache. Vms should still be able to unpause the snapshot
			// by pulling artifacts from the remote cache
			err := os.RemoveAll(filecacheRoot)
			require.NoError(t, err)
			filecacheRoot2 := testfs.MakeTempDir(t)
			fc2 := newTestFileCache(ctx, t, filecacheRoot2, fileCacheSize)
			env.SetFileCache(fc2)

			// Start a VM from the remote snapshot.
			var expectedOutput string
			var expectedVersionNumber int64
			if tc.branch == "main" || tc.snapshotSavePolicy == platform.AlwaysSaveSnapshot {
				expectedOutput = "Main\nTest Branch 1\nTest Branch 2\nTest Branch 3\n"
				expectedVersionNumber = 3
			} else if tc.snapshotSavePolicy == platform.OnlySaveFirstNonDefaultSnapshot {
				expectedOutput = "Main\nTest Branch 1\nTest Branch 3\n"
				expectedVersionNumber = 2
			} else if tc.snapshotSavePolicy == platform.OnlySaveNonDefaultSnapshotIfNoneAvailable {
				expectedOutput = "Main\nTest Branch 3\n"
				expectedVersionNumber = 1
			}
			workDirForkRemoteFetch := testfs.MakeDirAll(t, rootDir, "work-fork-remote-fetch")
			res = runAndSnapshotVM(workDirForkRemoteFetch, "Test Branch 3", expectedOutput, nil, task)
			assert.Equal(t, expectedVersionNumber, res.VMMetadata.GetSavedSnapshotVersionNumber())

			if tc.snapshotSavePolicy != platform.OnlySaveNonDefaultSnapshotIfNoneAvailable {
				// Should still be able to start from the original snapshot if we use
				// a snapshot key containing the original VM's snapshot ID.
				// Note that when using a snapshot ID as the key, we only include the
				// snapshot_id and instance_name fields.
				// The log should contain data written to the original snapshot
				// and the current VM, but not from any of the other VMs, including the master
				// snapshot
				workDirForkOriginalSnapshot := testfs.MakeDirAll(t, rootDir, "work-fork-og-snapshot")
				originalSnapshotKey := &fcpb.SnapshotKey{
					InstanceName: instanceName,
					SnapshotId:   baseSnapshotId,
				}
				res = runAndSnapshotVM(workDirForkOriginalSnapshot, "Fork from original vm", "Main\nTest Branch 1\nFork from original vm\n", originalSnapshotKey, task)
				assert.Equal(t, int64(2), res.VMMetadata.GetSavedSnapshotVersionNumber())
			}
		})
	}
}

func TestFirecracker_SnapshotSharing_NeverSavePolicy(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	fc := newTestFileCache(ctx, t, testfs.MakeTempDir(t), fileCacheSize)
	env.SetFileCache(fc)
	rootDir := testfs.MakeTempDir(t)
	cfg := getExecutorConfig(t)

	var containersToCleanup []*firecracker.FirecrackerContainer
	t.Cleanup(func() {
		for _, vm := range containersToCleanup {
			err := vm.Remove(ctx)
			assert.NoError(t, err)
		}
	})

	// The default branch, where the other policies always save, so a save
	// here can only be stopped by the never policy.
	task := &repb.ExecutionTask{
		Command: &repb.Command{
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
				{Name: platform.SnapshotSavePolicyPropertyName, Value: platform.NeverSaveSnapshot},
				{Name: platform.MinTimeBetweenSnapshotWritesPropertyName, Value: "0s"},
			}},
			Arguments: []string{"./buildbuddy_ci_runner"},
			EnvironmentVariables: []*repb.Command_EnvironmentVariable{
				{Name: "GIT_REPO_DEFAULT_BRANCH", Value: "main"},
				{Name: "GIT_BRANCH", Value: "main"},
			},
		},
		ExecuteRequest: &repb.ExecuteRequest{
			InstanceName: "test-instance-name",
		},
	}

	for _, run := range []string{"First", "Second"} {
		workDir := testfs.MakeDirAll(t, rootDir, "work-"+run)
		opts := firecracker.ContainerOpts{
			ContainerImage:         busyboxImage,
			ActionWorkingDirectory: workDir,
			VMConfiguration: &fcpb.VMConfiguration{
				NumCpus:           1,
				MemSizeMb:         minMemSizeMB,
				NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
				ScratchDiskSizeMb: 100,
			},
			ExecutorConfig: cfg,
		}
		vm, err := firecracker.NewContainer(ctx, env, task, opts)
		require.NoError(t, err)
		containersToCleanup = append(containersToCleanup, vm)
		require.NoError(t, container.PullImageIfNecessary(ctx, env, vm, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher))
		require.NoError(t, vm.Create(ctx, workDir))

		res := vm.Exec(ctx, appendToLog(run), nil /*=stdio*/)
		require.NoError(t, res.Error)
		// The second run starts clean because the first saved nothing.
		require.Equal(t, run+"\n", string(res.Stdout))
		assert.False(t, res.VMMetadata.GetSavedLocalSnapshot())
		assert.False(t, res.VMMetadata.GetSavedRemoteSnapshot())
		require.NoError(t, vm.Pause(ctx))
	}
}

func TestFirecracker_SnapshotSharing_ReadPolicy(t *testing.T) {
	tests := []struct {
		name                      string
		snapshotReadPolicy        string
		expectedOutputAfterResume string
	}{
		{
			name:               "By default, apply local first policy",
			snapshotReadPolicy: platform.ReadLocalSnapshotFirst,
			// Even though a newer remote snapshot was written by executor 2, expect to
			// start from the local snapshot written by executor 1.
			expectedOutputAfterResume: "Executor1\nResume\n",
		},
		{
			name:               "Always read newest",
			snapshotReadPolicy: platform.AlwaysReadNewestSnapshot,
			// Even though a local snapshot exists on executor 1, expect to
			// start from the remote snapshot written from executor 2 because
			// it is newer.
			expectedOutputAfterResume: "Executor1\nExecutor2\nResume\n",
		},
		{
			name:               "Local first",
			snapshotReadPolicy: platform.ReadLocalSnapshotFirst,
			// Even though a newer remote snapshot was written by executor 2, expect to
			// start from the local snapshot written by executor 1.
			expectedOutputAfterResume: "Executor1\nResume\n",
		},
		{
			name:               "Local only",
			snapshotReadPolicy: platform.ReadLocalSnapshotOnly,
			// Even though a newer remote snapshot was written by executor 2, expect to
			// start from the local snapshot written by executor 1.
			expectedOutputAfterResume: "Executor1\nResume\n",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
			cfg := getExecutorConfig(t)
			rootDir1 := testfs.MakeTempDir(t)
			rootDir2 := testfs.MakeTempDir(t)

			// Both "executors" should use the same remote cache, but have different
			// local filecaches.
			env := getTestEnv(ctx, t, envOpts{})
			env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))

			filecacheRoot1 := testfs.MakeTempDir(t)
			fc := newTestFileCache(ctx, t, filecacheRoot1, fileCacheSize/2)
			filecacheRoot2 := testfs.MakeTempDir(t)
			fc2 := newTestFileCache(ctx, t, filecacheRoot2, fileCacheSize/2)

			getEnvWithFC := func(fc interfaces.FileCache) *testenv.TestEnv {
				env.SetFileCache(fc)
				return env
			}

			var containersToCleanup []*firecracker.FirecrackerContainer
			t.Cleanup(func() {
				for _, vm := range containersToCleanup {
					err := vm.Remove(ctx)
					assert.NoError(t, err)
				}
			})

			instanceName := "test-instance-name"
			task := &repb.ExecutionTask{
				Command: &repb.Command{
					// Note: platform must match in order to share snapshots
					Platform: &repb.Platform{Properties: []*repb.Platform_Property{
						{Name: "recycle-runner", Value: "true"},
						{Name: platform.SnapshotSavePolicyPropertyName, Value: platform.AlwaysSaveSnapshot},
						{Name: platform.SnapshotReadPolicyPropertyName, Value: tc.snapshotReadPolicy},
					}},
					Arguments: []string{"./buildbuddy_ci_runner"},
					EnvironmentVariables: []*repb.Command_EnvironmentVariable{
						{Name: "GIT_BRANCH", Value: "pr-branch"},
					},
				},
				ExecuteRequest: &repb.ExecuteRequest{
					InstanceName: instanceName,
				},
			}
			opts := firecracker.ContainerOpts{
				ContainerImage: busyboxImage,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:           1,
					MemSizeMb:         minMemSizeMB, // small to make snapshotting faster.
					NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
					ScratchDiskSizeMb: 100,
				},
				ExecutorConfig: cfg,
			}

			runAndSnapshotVM := func(env *testenv.TestEnv, workDir string, stringToLog string) {
				opts.ActionWorkingDirectory = workDir
				vm, err := firecracker.NewContainer(ctx, env, task, opts)
				require.NoError(t, err)
				containersToCleanup = append(containersToCleanup, vm)
				require.NoError(t, container.PullImageIfNecessary(ctx, env, vm, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher))
				err = vm.Create(ctx, workDir)
				require.NoError(t, err)
				cmd := appendToLog(stringToLog)
				res := vm.Exec(ctx, cmd, nil /*=stdio*/)
				require.NoError(t, res.Error)
				err = vm.Pause(ctx)
				require.NoError(t, err)
			}

			resumeFromSnapshot := func(env *testenv.TestEnv, workDir string, stringToLog string, expectedOutput string) {
				opts.ActionWorkingDirectory = workDir
				vm, err := firecracker.NewContainer(ctx, env, task, opts)
				require.NoError(t, err)
				containersToCleanup = append(containersToCleanup, vm)
				err = vm.Unpause(ctx)
				require.NoError(t, err)
				cmd := appendToLog(stringToLog)
				res := vm.Exec(ctx, cmd, nil /*=stdio*/)
				require.NoError(t, res.Error)
				require.Equal(t, expectedOutput, string(res.Stdout))
			}

			if tc.snapshotReadPolicy == platform.ReadLocalSnapshotOnly {
				// Save a snapshot from executor 2.
				workDir2 := testfs.MakeDirAll(t, rootDir2, "executor-2")
				runAndSnapshotVM(getEnvWithFC(fc2), workDir2, "Executor2")

				// Ensure that executor 1 cannot resume from a snapshot, even though
				// a remote snapshot exists for the same key.
				workDir := testfs.MakeDirAll(t, rootDir1, "executor-1")
				opts.ActionWorkingDirectory = workDir
				vm, err := firecracker.NewContainer(ctx, getEnvWithFC(fc), task, opts)
				require.NoError(t, err)
				containersToCleanup = append(containersToCleanup, vm)
				err = vm.Unpause(ctx)
				require.Error(t, err)
			}

			// Save a snapshot from executor 1.
			workDir1 := testfs.MakeDirAll(t, rootDir1, "executor-1")
			runAndSnapshotVM(getEnvWithFC(fc), workDir1, "Executor1")

			// Save a snapshot from executor 2.
			workDir2 := testfs.MakeDirAll(t, rootDir2, "executor-2")
			runAndSnapshotVM(getEnvWithFC(fc2), workDir2, "Executor2")

			// Resume from snapshot on executor 1.
			resumeFromSnapshot(getEnvWithFC(fc), workDir1, "Resume", tc.expectedOutputAfterResume)
		})
	}
}

func TestFirecracker_SnapshotSharing_UniversalFallback(t *testing.T) {
	fakeClock := clockwork.NewFakeClock()
	tests := []struct {
		name              string
		testStaleSnapshot bool
	}{
		{
			name: "Successful resume from universal snapshot",
		},
		{
			name:              "Failure - Universal snapshot was too old",
			testStaleSnapshot: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
			env := getTestEnv(ctx, t, envOpts{})
			env.SetClock(fakeClock)
			rootDir := testfs.MakeTempDir(t)
			cfg := getExecutorConfig(t)

			env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
			filecacheRoot := testfs.MakeTempDir(t)
			fc, err := filecache.NewFileCache(filecacheRoot, fileCacheSize, false)
			require.NoError(t, err)
			fc.WaitForDirectoryScanToComplete()
			env.SetFileCache(fc)

			var containersToCleanup []*firecracker.FirecrackerContainer
			t.Cleanup(func() {
				for _, vm := range containersToCleanup {
					err := vm.Remove(ctx)
					assert.NoError(t, err)
				}
			})

			workDir := testfs.MakeDirAll(t, rootDir, "work")
			opts := firecracker.ContainerOpts{
				ContainerImage:         busyboxImage,
				ActionWorkingDirectory: workDir,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:           1,
					MemSizeMb:         minMemSizeMB, // small to make snapshotting faster.
					NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
					ScratchDiskSizeMb: 100,
				},
				ExecutorConfig: cfg,
			}

			instanceName := "test-instance-name"
			taskTemplate := &repb.ExecutionTask{
				Command: &repb.Command{
					Platform: &repb.Platform{Properties: []*repb.Platform_Property{
						{Name: "recycle-runner", Value: "true"},
					}},
					Arguments: []string{"./buildbuddy_ci_runner"},
					EnvironmentVariables: []*repb.Command_EnvironmentVariable{
						{Name: "GIT_REPO_DEFAULT_BRANCH", Value: "main"},
					},
				},
				ExecuteRequest: &repb.ExecuteRequest{
					InstanceName: instanceName,
				},
			}

			// pr-1 saves a snapshot
			taskPR1 := taskTemplate.CloneVT()
			taskPR1.Command.EnvironmentVariables = append(taskPR1.Command.EnvironmentVariables, &repb.Command_EnvironmentVariable{
				Name: "GIT_BRANCH", Value: "pr-1",
			})
			vm, err := firecracker.NewContainer(ctx, env, taskPR1, opts)
			require.NoError(t, err)
			containersToCleanup = append(containersToCleanup, vm)
			require.NoError(t, container.PullImageIfNecessary(ctx, env, vm, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher))
			err = vm.Create(ctx, workDir)
			require.NoError(t, err)
			cmd := appendToLog("pr-1")
			res := vm.Exec(ctx, cmd, nil /*=stdio*/)
			require.NoError(t, res.Error)
			require.Equal(t, "pr-1\n", string(res.Stdout))
			err = vm.Pause(ctx)
			require.NoError(t, err)

			if tc.testStaleSnapshot {
				fakeClock.Advance(snaputil.DefaultMaxStaleFallbackSnapshotAge + 1*time.Hour)
			}

			// pr-2 tries to resume from a snapshot. Should only succeed if the universal
			// snapshot is still valid.
			taskPR2 := taskTemplate.CloneVT()
			taskPR2.Command.EnvironmentVariables = append(taskPR2.Command.EnvironmentVariables, &repb.Command_EnvironmentVariable{
				Name: "GIT_BRANCH", Value: "pr-2",
			})
			vm2, err := firecracker.NewContainer(ctx, env, taskPR2, opts)
			require.NoError(t, err)
			containersToCleanup = append(containersToCleanup, vm2)
			require.NoError(t, container.PullImageIfNecessary(ctx, env, vm2, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher))

			if tc.testStaleSnapshot {
				// The universal snapshot is too old to read, so pr-2 should have to boot cold.
				err = vm2.Create(ctx, workDir)
				require.NoError(t, err)
				cmd = appendToLog("pr-2")
				res = vm2.Exec(ctx, cmd, nil /*=stdio*/)
				require.NoError(t, res.Error)
				require.Equal(t, "pr-2\n", string(res.Stdout))
			} else {
				// The universal snapshot is still valid, so pr-2 should be able to resume from it.
				err = vm2.Unpause(ctx)
				require.NoError(t, err)
				cmd = appendToLog("pr-2")
				res = vm2.Exec(ctx, cmd, nil /*=stdio*/)
				require.NoError(t, res.Error)
				require.Equal(t, "pr-1\npr-2\n", string(res.Stdout))
			}
		})
	}
}

func TestFirecracker_SnapshotSharing_UniversalFallback_SavePolicy(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		expireUniversalSnapshot bool
		expectedFinalLogs       string
	}{
		{
			// pr-2 resumes from the universal snapshot and does not save one
			// of its own, so re-running it resumes from the universal snapshot
			// again and prints exactly what it printed the first time.
			name:                    "valid universal snapshot, don't write another one",
			expireUniversalSnapshot: false,
			expectedFinalLogs:       "pr-1\npr-2\n",
		},
		{
			// The universal snapshot is too stale to read, so pr-2 boots cold
			// and saves a new snapshot. Re-running it resumes from that newly written snapshot.
			name:                    "stale universal snapshot, should save a snapshot",
			expireUniversalSnapshot: true,
			expectedFinalLogs:       "pr-2\npr-2\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
			env := getTestEnv(ctx, t, envOpts{})
			cfg := getExecutorConfig(t)
			env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))

			fakeClock := clockwork.NewFakeClock()
			env.SetClock(fakeClock)

			var containersToCleanup []*firecracker.FirecrackerContainer
			t.Cleanup(func() {
				for _, vm := range containersToCleanup {
					assert.NoError(t, vm.Remove(ctx))
				}
			})

			const defaultBranch = "main"
			prTask := func(branch string) *repb.ExecutionTask {
				return &repb.ExecutionTask{
					Command: &repb.Command{
						Arguments: []string{"./buildbuddy_ci_runner"},
						Platform: &repb.Platform{Properties: []*repb.Platform_Property{
							{Name: "recycle-runner", Value: "true"},
							{Name: platform.SnapshotSavePolicyPropertyName, Value: platform.OnlySaveNonDefaultSnapshotIfNoneAvailable},
						}},
						EnvironmentVariables: []*repb.Command_EnvironmentVariable{
							{Name: "GIT_BRANCH", Value: branch},
							{Name: "GIT_REPO_DEFAULT_BRANCH", Value: defaultBranch},
						},
					},
				}
			}

			rootDir := testfs.MakeTempDir(t)
			run := func(name, branch, expectedLogs string) {
				// We're testing remote cache behavior, so start each run with an
				// empty filecache. Otherwise the run could resume from a snapshot
				// that an earlier run saved locally.
				env.SetFileCache(newTestFileCache(ctx, t, testfs.MakeTempDir(t), fileCacheSize))

				workDir := testfs.MakeDirAll(t, rootDir, name)
				opts := firecracker.ContainerOpts{
					ContainerImage:         busyboxImage,
					ActionWorkingDirectory: workDir,
					VMConfiguration: &fcpb.VMConfiguration{
						NumCpus:           1,
						MemSizeMb:         minMemSizeMB, // small to make snapshotting faster.
						NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
						ScratchDiskSizeMb: 100,
					},
					ExecutorConfig: cfg,
				}
				vm, err := firecracker.NewContainer(ctx, env, prTask(branch), opts)
				require.NoError(t, err)
				containersToCleanup = append(containersToCleanup, vm)
				require.NoError(t, container.PullImageIfNecessary(ctx, env, vm, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher))
				require.NoError(t, vm.Create(ctx, workDir))
				res := vm.Exec(ctx, appendToLog(branch), nil /*=stdio*/)
				require.NoError(t, res.Error)
				require.NoError(t, vm.Pause(ctx))
				assert.Equal(t, expectedLogs, string(res.Stdout))
			}

			// pr-1 has nothing to resume from, so it boots cold. It should save a universal snapshot.
			run("pr-1", "pr-1", "pr-1\n")

			if tc.expireUniversalSnapshot {
				fakeClock.Advance(snaputil.DefaultMaxStaleFallbackSnapshotAge + time.Hour)
			}

			// Start a run from pr-2.
			if tc.expireUniversalSnapshot {
				// The universal snapshot is too old to read, so pr-2 boots cold.
				run("pr-2", "pr-2", "pr-2\n")
			} else {
				// The universal snapshot is still valid, so pr-2 should be able to resume from it.
				// The snapshot should contain the log from pr-1.
				run("pr-2", "pr-2", "pr-1\npr-2\n")
			}

			// Start a second run from pr-2.
			// Depending on the test case, it should either resume from the universal snapshot written by pr-1,
			// or the newly written snapshot written by pr-2.
			run("pr-2-again", "pr-2", tc.expectedFinalLogs)
		})
	}
}

func TestFirecracker_SnapshotSharing_ReadPolicy_FallbackSnapshot(t *testing.T) {
	tests := []struct {
		name                      string
		snapshotReadPolicy        string
		expectedOutputAfterResume string
	}{
		{
			name:               "Always read newest",
			snapshotReadPolicy: platform.AlwaysReadNewestSnapshot,
			// We always expect to resume from the newest main snapshot.
			expectedOutputAfterResume: "MainExecutor1\nMainExecutor2\nPR2Executor1\n",
		},
		{
			name:               "By default, use local first policy",
			snapshotReadPolicy: "",
			// Even though a newer main snapshot was written on executor 2, we should
			// start from the local main snapshot on executor 1.
			expectedOutputAfterResume: "MainExecutor1\nPR2Executor1\n",
		},
		{
			name:               "Local first",
			snapshotReadPolicy: platform.ReadLocalSnapshotFirst,
			// Even though a newer main snapshot was written on executor 2, we should
			// start from the local main snapshot on executor 1.
			expectedOutputAfterResume: "MainExecutor1\nPR2Executor1\n",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
			cfg := getExecutorConfig(t)
			rootDir1 := testfs.MakeTempDir(t)
			rootDir2 := testfs.MakeTempDir(t)

			// Both "executors" should use the same remote cache, but have different
			// local filecaches.
			env := getTestEnv(ctx, t, envOpts{})
			env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))

			filecacheRoot1 := testfs.MakeTempDir(t)
			fc := newTestFileCache(ctx, t, filecacheRoot1, fileCacheSize/2)
			filecacheRoot2 := testfs.MakeTempDir(t)
			fc2 := newTestFileCache(ctx, t, filecacheRoot2, fileCacheSize/2)

			getEnvWithFC := func(fc interfaces.FileCache) *testenv.TestEnv {
				env.SetFileCache(fc)
				return env
			}

			var containersToCleanup []*firecracker.FirecrackerContainer
			t.Cleanup(func() {
				for _, vm := range containersToCleanup {
					err := vm.Remove(ctx)
					assert.NoError(t, err)
				}
			})

			instanceName := "test-instance-name"
			prBranchTask := &repb.ExecutionTask{
				Command: &repb.Command{
					// Note: platform must match in order to share snapshots
					Platform: &repb.Platform{Properties: []*repb.Platform_Property{
						{Name: "recycle-runner", Value: "true"},
						{Name: platform.SnapshotSavePolicyPropertyName, Value: platform.AlwaysSaveSnapshot},
						{Name: platform.SnapshotReadPolicyPropertyName, Value: tc.snapshotReadPolicy},
					}},
					Arguments: []string{"./buildbuddy_ci_runner"},
					EnvironmentVariables: []*repb.Command_EnvironmentVariable{
						{Name: "GIT_BRANCH", Value: "pr-branch"},
						{Name: "GIT_REPO_DEFAULT_BRANCH", Value: "main"},
					},
				},
				ExecuteRequest: &repb.ExecuteRequest{
					InstanceName: instanceName,
				},
			}
			mainBranchTask := prBranchTask.CloneVT()
			mainBranchTask.Command.EnvironmentVariables = []*repb.Command_EnvironmentVariable{
				{Name: "GIT_BRANCH", Value: "main"},
			}
			prBranchTask2 := prBranchTask.CloneVT()
			prBranchTask2.Command.EnvironmentVariables = []*repb.Command_EnvironmentVariable{
				{Name: "GIT_BRANCH", Value: "pr-branch-2"},
				{Name: "GIT_REPO_DEFAULT_BRANCH", Value: "main"},
			}
			opts := firecracker.ContainerOpts{
				ContainerImage: busyboxImage,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:           1,
					MemSizeMb:         minMemSizeMB, // small to make snapshotting faster.
					NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
					ScratchDiskSizeMb: 100,
				},
				ExecutorConfig: cfg,
			}

			runAndSnapshotVM := func(env *testenv.TestEnv, workDir string, task *repb.ExecutionTask, stringToLog string, expectedOutput string) {
				opts.ActionWorkingDirectory = workDir
				vm, err := firecracker.NewContainer(ctx, env, task, opts)
				require.NoError(t, err)
				containersToCleanup = append(containersToCleanup, vm)
				require.NoError(t, container.PullImageIfNecessary(ctx, env, vm, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher))
				err = vm.Create(ctx, workDir)
				require.NoError(t, err)
				cmd := appendToLog(stringToLog)
				res := vm.Exec(ctx, cmd, nil /*=stdio*/)
				require.NoError(t, res.Error)
				require.Equal(t, expectedOutput, string(res.Stdout))
				err = vm.Pause(ctx)
				require.NoError(t, err)
			}

			// Save a main snapshot from executor 1.
			workDir1 := testfs.MakeDirAll(t, rootDir1, "executor-1")
			runAndSnapshotVM(getEnvWithFC(fc), workDir1, mainBranchTask, "MainExecutor1", "MainExecutor1\n")

			// On a PR branch, resume from the fallback main snapshot on executor 1.
			runAndSnapshotVM(getEnvWithFC(fc), workDir1, prBranchTask, "PRExecutor1", "MainExecutor1\nPRExecutor1\n")

			// Save a main snapshot from executor 2.
			workDir2 := testfs.MakeDirAll(t, rootDir2, "executor-2")
			runAndSnapshotVM(getEnvWithFC(fc2), workDir2, mainBranchTask, "MainExecutor2", "MainExecutor1\nMainExecutor2\n")

			// On a new PR branch on executor 1, resume from the fallback main snapshot.
			// Depending on the read policy, it should either resume from the local main snapshot or the newest remote main snapshot.
			runAndSnapshotVM(getEnvWithFC(fc), workDir1, prBranchTask2, "PR2Executor1", tc.expectedOutputAfterResume)
		})
	}
}

func TestFirecracker_SnapshotSharing_MinWriteInterval(t *testing.T) {
	tests := []struct {
		name                      string
		branch                    string
		snapshotWritePolicy       string
		expectedOutputAfterResume string
	}{
		{
			name:                "Always save snapshot, main branch",
			branch:              "main",
			snapshotWritePolicy: platform.AlwaysSaveSnapshot,
			// Even though the second write was within the min write interval, the snapshot
			// write policy should take precedence.
			expectedOutputAfterResume: "Run1\nRun2\nRun3\n",
		},
		{
			name:                "Default write policy, main branch",
			branch:              "main",
			snapshotWritePolicy: "",
			// By default, because the min write interval has not passed, we shouldn't
			// save a snapshot on the second run.
			expectedOutputAfterResume: "Run1\nRun3\n",
		},
		{
			name:                "Always save snapshot, merge queue branch",
			branch:              "gh-readonly-queue/main/",
			snapshotWritePolicy: platform.AlwaysSaveSnapshot,
			// Even though the second write was within the min write interval, the snapshot
			// write policy should take precedence.
			expectedOutputAfterResume: "Run1\nRun2\nRun3\n",
		},
		{
			name:                "Default write policy, merge queue branch",
			branch:              "gh-readonly-queue/main/",
			snapshotWritePolicy: "",
			// By default, because the min write interval has not passed, we shouldn't
			// save a snapshot on the second run.
			expectedOutputAfterResume: "Run1\nRun3\n",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
			rootDir := testfs.MakeTempDir(t)
			workDir := testfs.MakeDirAll(t, rootDir, "work")
			env := getTestEnv(ctx, t, envOpts{})
			env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))

			var containersToCleanup []*firecracker.FirecrackerContainer
			t.Cleanup(func() {
				for _, vm := range containersToCleanup {
					err := vm.Remove(ctx)
					require.NoError(t, err)
				}
			})

			task := &repb.ExecutionTask{
				Command: &repb.Command{
					Platform: &repb.Platform{Properties: []*repb.Platform_Property{
						{Name: "recycle-runner", Value: "true"},
						{Name: platform.SnapshotSavePolicyPropertyName, Value: tc.snapshotWritePolicy},
						// Set a long min write interval. Unless something else overrides it,
						// duplicate snapshots on the same branch should not be saved.
						{Name: platform.MinTimeBetweenSnapshotWritesPropertyName, Value: "10h"},
					}},
					Arguments: []string{"./buildbuddy_ci_runner"},
					EnvironmentVariables: []*repb.Command_EnvironmentVariable{
						{Name: "GIT_BRANCH", Value: tc.branch},
						{Name: "GIT_REPO_DEFAULT_BRANCH", Value: "main"},
					},
				},
			}
			opts := firecracker.ContainerOpts{
				ContainerImage:         busyboxImage,
				ActionWorkingDirectory: workDir,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:           1,
					MemSizeMb:         minMemSizeMB,
					NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_LOCAL,
					ScratchDiskSizeMb: 100,
				},
				ExecutorConfig: getExecutorConfig(t),
			}

			count := 0
			runAndSnapshotVM := func(env *testenv.TestEnv, taskTemplate *repb.ExecutionTask, stringToLog string, expectedOutput string) {
				task := taskTemplate.CloneVT()

				// If it's a merge queue branch, create a task with a new branch name for each run, simulating realistic
				// merge queue behavior.
				for _, ev := range task.Command.EnvironmentVariables {
					if ev.Name == "GIT_BRANCH" {
						if strings.HasPrefix(ev.Value, "gh-readonly-queue") {
							ev.Value += fmt.Sprintf("%d", count)
							break
						}
					}
				}
				vm, err := firecracker.NewContainer(ctx, env, task, opts)
				require.NoError(t, err)
				containersToCleanup = append(containersToCleanup, vm)
				require.NoError(t, container.PullImageIfNecessary(ctx, env, vm, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher))
				err = vm.Create(ctx, workDir)
				require.NoError(t, err)
				cmd := appendToLog(stringToLog)
				res := vm.Exec(ctx, cmd, nil /*=stdio*/)
				require.NoError(t, res.Error)
				require.Equal(t, expectedOutput, string(res.Stdout))
				err = vm.Pause(ctx)
				require.NoError(t, err)
				count++
			}

			// Run the same workload 3X. The first run should always save a snapshot.
			// The second run will only save a snapshot based on its min write interval + platform properties.
			runAndSnapshotVM(env, task, "Run1", "Run1\n")
			runAndSnapshotVM(env, task, "Run2", "Run1\nRun2\n")
			runAndSnapshotVM(env, task, "Run3", tc.expectedOutputAfterResume)
		})
	}
}

func TestFirecracker_RemoteSnapshotSharing_RemoteInstanceName(t *testing.T) {
	skipUnsupportedImage(t, workflowsImage)
	ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
	env := getTestEnv(ctx, t, envOpts{})
	cfg := getExecutorConfig(t)
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))

	// Set up a task with remote snapshot sharing enabled.
	task := &repb.ExecutionTask{
		ExecuteRequest: &repb.ExecuteRequest{
			InstanceName: "",
		},
		Command: &repb.Command{
			// Enable remote snapshotting
			Arguments: []string{"./buildbuddy_ci_runner"},
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			}},
		},
	}
	workdir := testfs.MakeTempDir(t)
	opts := firecracker.ContainerOpts{
		ExecutorConfig: cfg,
		// The image name here matters - the issue which originally prompted
		// this test didn't reproduce on busybox, likely because the image is
		// smaller and disk chunks were more likely to be dirtied.
		ContainerImage: workflowsImage,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB,
			ScratchDiskSizeMb: 100,
		},
		ActionWorkingDirectory: workdir,
	}

	// This command just increments the current value in a counter file
	// "/root/attempts" (if missing, defaults to 0), then prints the new value.
	cmd := &repb.Command{Arguments: []string{"sh", "-c", `
cd /root
ATTEMPT_NUMBER=$(cat ./attempts 2>/dev/null || echo 0)
ATTEMPT_NUMBER=$(( ATTEMPT_NUMBER + 1 ))
printf '%s' $ATTEMPT_NUMBER | tee ./attempts
`}}

	run := func(instanceName string, expectedLogs string, expectedVersionNumber int64) {
		task.ExecuteRequest.InstanceName = instanceName
		c, err := firecracker.NewContainer(ctx, env, task, opts)
		require.NoError(t, err)
		container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
		err = c.Create(ctx, workdir)
		require.NoError(t, err)
		res := c.Exec(ctx, cmd, nil)
		// Make sure we pause before doing any other assertions,
		// since this also cleans up the VM.
		{
			err = c.Pause(ctx)
			require.NoError(t, err)
		}
		require.Empty(t, string(res.Stderr))
		require.Equal(t, 0, res.ExitCode)
		require.NoError(t, res.Error)
		assert.Equal(t, expectedLogs, string(res.Stdout))
		assert.Equal(t, expectedVersionNumber, res.VMMetadata.GetSavedSnapshotVersionNumber())
	}

	run("", "1", 0)  // Should start clean
	run("A", "1", 0) // New instance name "A"; should start clean
	run("A", "2", 1) // Should resume from previous, and increment the counter
}

func TestFirecracker_RemoteSnapshotSharing_Devbox(t *testing.T) {
	ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
	env := getTestEnv(ctx, t, envOpts{})
	cfg := getExecutorConfig(t)
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))

	// Manage our own filecache so we can clear it between runs to force
	// remote snapshot lookups.
	filecacheRoot := testfs.MakeTempDir(t)
	fc := newTestFileCache(ctx, t, filecacheRoot, fileCacheSize)
	env.SetFileCache(fc)

	// Set up a non-CI task with a devbox instance name. The devbox instance
	// name prefix should enable remote snapshotting independently of
	// isCICommand.
	devboxInstanceName := snaputil.DevboxPartitionPrefix + "/my-devbox"
	task := &repb.ExecutionTask{
		ExecuteRequest: &repb.ExecuteRequest{
			InstanceName: devboxInstanceName,
		},
		Command: &repb.Command{
			// Intentionally not ./buildbuddy_ci_runner.
			Arguments: []string{"sh"},
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
				{Name: "allow-remote-snapshots", Value: "true"},
			}},
		},
	}
	workdir := testfs.MakeTempDir(t)
	opts := firecracker.ContainerOpts{
		ExecutorConfig: cfg,
		ContainerImage: busyboxImage,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ActionWorkingDirectory: workdir,
	}

	// Increments /root/attempts and prints the new value.
	cmd := &repb.Command{Arguments: []string{"sh", "-c", `
cd /root
ATTEMPT_NUMBER=$(cat ./attempts 2>/dev/null || echo 0)
ATTEMPT_NUMBER=$(( ATTEMPT_NUMBER + 1 ))
printf '%s' $ATTEMPT_NUMBER | tee ./attempts
`}}

	run := func(expectedOut string, expectedVersionNumber int64) {
		c, err := firecracker.NewContainer(ctx, env, task, opts)
		require.NoError(t, err)
		t.Cleanup(func() { c.Remove(ctx) })
		container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
		err = c.Create(ctx, workdir)
		require.NoError(t, err)
		res := c.Exec(ctx, cmd, nil)
		{
			err = c.Pause(ctx)
			require.NoError(t, err)
		}
		require.NoError(t, res.Error)
		require.Equal(t, 0, res.ExitCode)
		assert.Equal(t, expectedOut, string(res.Stdout))
		assert.Equal(t, expectedVersionNumber, res.VMMetadata.GetSavedSnapshotVersionNumber())
	}

	// First run: fresh start, snapshot saved to remote cache.
	run("1", 0)

	// Clear the local filecache to force the next run to fetch from remote.
	err := os.RemoveAll(filecacheRoot)
	require.NoError(t, err)
	filecacheRoot2 := testfs.MakeTempDir(t)
	fc2 := newTestFileCache(ctx, t, filecacheRoot2, fileCacheSize)
	env.SetFileCache(fc2)

	// Second run: resumes from the remote snapshot despite empty local cache,
	// proving the devbox instance name enabled remote snapshotting.
	run("2", 1)
}

func TestFirecracker_SnapshotSharing_MergeQueueBranches(t *testing.T) {
	ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
	env := getTestEnv(ctx, t, envOpts{})
	cfg := getExecutorConfig(t)
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))

	defaultBranch := "main"
	mergeQueueBranch := "gh-readonly-queue/main/abc"
	prBranch := "cool"

	// Set up a CI task on a merge queue branch
	mergeQueueTask := &repb.ExecutionTask{
		Command: &repb.Command{
			Arguments: []string{"./buildbuddy_ci_runner"},
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			}},
			EnvironmentVariables: []*repb.Command_EnvironmentVariable{
				{
					Name:  "GIT_BRANCH",
					Value: mergeQueueBranch,
				},
				{
					Name:  "GIT_REPO_DEFAULT_BRANCH",
					Value: defaultBranch,
				},
			},
		},
	}

	// Set up a CI task on a PR branch
	prTask := &repb.ExecutionTask{
		Command: &repb.Command{
			Arguments: []string{"./buildbuddy_ci_runner"},
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			}},
			EnvironmentVariables: []*repb.Command_EnvironmentVariable{
				{
					Name:  "GIT_BRANCH",
					Value: prBranch,
				},
				{
					Name:  "GIT_REPO_DEFAULT_BRANCH",
					Value: defaultBranch,
				},
			},
		},
	}
	workdir := testfs.MakeTempDir(t)
	opts := firecracker.ContainerOpts{
		ExecutorConfig: cfg,
		ContainerImage: busyboxImage,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB,
			ScratchDiskSizeMb: 100,
		},
		ActionWorkingDirectory: workdir,
	}

	run := func(task *repb.ExecutionTask, expectedLogs string, expectedVersionNumber int64) {
		// This command writes the task branch name to a file.
		branchName := ""
		for _, ev := range task.Command.EnvironmentVariables {
			if ev.Name == "GIT_BRANCH" {
				branchName = ev.Value
			}
		}
		require.NotEmpty(t, branchName)
		cmd := &repb.Command{Arguments: []string{"sh", "-c", `
cd /root
echo -n ` + branchName + ` >> ./attempts
cat ./attempts
`}}

		c, err := firecracker.NewContainer(ctx, env, task, opts)
		require.NoError(t, err)
		container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
		err = c.Create(ctx, workdir)
		require.NoError(t, err)
		res := c.Exec(ctx, cmd, nil)
		// Make sure we pause before doing any other assertions,
		// since this also cleans up the VM.
		{
			err = c.Pause(ctx)
			require.NoError(t, err)
		}
		require.Empty(t, string(res.Stderr))
		require.Equal(t, 0, res.ExitCode)
		require.NoError(t, res.Error)
		assert.Equal(t, expectedLogs, string(res.Stdout))
		assert.Equal(t, expectedVersionNumber, res.VMMetadata.GetSavedSnapshotVersionNumber())
	}

	// Run the merge queue task.
	run(mergeQueueTask, mergeQueueBranch, 0)
	// PR task should be able to start from merge branch snapshot.
	run(prTask, mergeQueueBranch+prBranch, 1)
	// Merge queue task should be able to start from merge branch snapshot.
	// Should not include changes from PR task.
	run(mergeQueueTask, mergeQueueBranch+mergeQueueBranch, 1)
	// PR task should be able to start from the latest PR branch snapshot.
	run(prTask, mergeQueueBranch+prBranch+prBranch, 2)
}

func TestFirecracker_LocalSnapshotSharing_ContainerImageChunksExpiredFromCache(t *testing.T) {
	skipUnsupportedImage(t, workflowsImage)
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	cfg := getExecutorConfig(t)
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))

	// Set up a task with only local snapshotting enabled.
	task := &repb.ExecutionTask{
		Command: &repb.Command{
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			}},
		},
	}
	workdir := testfs.MakeTempDir(t)
	opts := firecracker.ContainerOpts{
		ExecutorConfig: cfg,
		ContainerImage: workflowsImage,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB,
			ScratchDiskSizeMb: 100,
		},
		ActionWorkingDirectory: workdir,
	}

	// This command just increments the current value in a counter file
	// "/root/attempts" (if missing, defaults to 0), then prints the new value.
	cmd := &repb.Command{Arguments: []string{"sh", "-c", `
cd /root
ATTEMPT_NUMBER=$(cat ./attempts 2>/dev/null || echo 0)
ATTEMPT_NUMBER=$(( ATTEMPT_NUMBER + 1 ))
printf '%s' $ATTEMPT_NUMBER | tee ./attempts
`}}

	run := func(expectedLogs string, expectedVersionNumber int64) {
		c, err := firecracker.NewContainer(ctx, env, task, opts)
		require.NoError(t, err)
		container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
		err = c.Create(ctx, workdir)
		require.NoError(t, err)
		res := c.Exec(ctx, cmd, nil)
		// Make sure we pause before doing any other assertions,
		// since this also cleans up the VM.
		{
			err = c.Pause(ctx)
			require.NoError(t, err)
		}
		require.Empty(t, string(res.Stderr))
		require.Equal(t, 0, res.ExitCode)
		require.NoError(t, res.Error)
		assert.Equal(t, expectedLogs, string(res.Stdout))
		assert.Equal(t, expectedVersionNumber, res.VMMetadata.GetSavedSnapshotVersionNumber())
	}

	run("1", 0) // Should start clean

	// Replace the filecache to evict the cached containerfs COW chunks and local
	// VM snapshot. Preload the materialized ext4 image so rebuilding the
	// containerfs does not require pulling and converting the OCI image.
	fcDir := testfs.MakeTempDir(t)
	fc := newTestFileCache(ctx, t, fcDir, fileCacheSize)
	env.SetFileCache(fc)

	run("1", 0) // Should start clean
	run("2", 1) // Should resume from previous, and increment the counter
}

func TestFirecrackerSnapshotVersioning(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	task := &repb.ExecutionTask{
		Command: &repb.Command{Platform: &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "recycle-runner", Value: "true"},
		}}},
	}

	opts := firecracker.ContainerOpts{
		ExecutorConfig:         getExecutorConfig(t),
		ActionWorkingDirectory: workDir,
		VMConfiguration:        &fcpb.VMConfiguration{},
	}

	// Two containers with same executorConfig: snapshot keys should be equal.
	c1, err := firecracker.NewContainer(ctx, env, task, opts)
	require.NoError(t, err)
	c2, err := firecracker.NewContainer(ctx, env, task, opts)
	require.NoError(t, err)
	require.Empty(t, cmp.Diff(c1.SnapshotKeySet(), c2.SnapshotKeySet(), protocmp.Transform()))

	// Change guest API version; snapshot keys should not be equal.
	opts.ExecutorConfig.GuestAPIVersion = "something-else"
	c3, err := firecracker.NewContainer(ctx, env, task, opts)
	require.NoError(t, err)
	require.NotEmpty(t, cmp.Diff(c1.SnapshotKeySet(), c3.SnapshotKeySet(), protocmp.Transform()))
}

func TestFirecracker_RemoteSnapshotSharing_CacheProxy(t *testing.T) {
	// Enable cache proxy cluster-local snapshot storage
	flags.Set(t, "executor.store_snapshots_in_local_cluster_only", true)

	ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))
	env := getTestEnv(ctx, t, envOpts{runProxy: true})
	rootDir := testfs.MakeTempDir(t)
	cfg := getExecutorConfig(t)

	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	filecacheRoot := testfs.MakeDirAll(t, cfg.JailerRoot, "filecache")
	fc := newTestFileCache(ctx, t, filecacheRoot, fileCacheSize)
	env.SetFileCache(fc)

	workDir := testfs.MakeDirAll(t, rootDir, "work")
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:            1,
			MemSizeMb:          minMemSizeMB, // small to make snapshotting faster.
			NetworkMode:        fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb:  100,
			GuestKernelVersion: cfg.DefaultGuestKernelVersion,
			FirecrackerVersion: cfg.FirecrackerVersion,
			GuestApiVersion:    cfg.GuestAPIVersion,
		},
		ExecutorConfig: cfg,
	}
	instanceName := "test-instance-name"
	task := &repb.ExecutionTask{
		Command: &repb.Command{
			// Note: platform must match in order to share snapshots
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			}},
			Arguments: []string{"./buildbuddy_ci_runner"},
		},
		ExecuteRequest: &repb.ExecuteRequest{
			InstanceName: instanceName,
		},
	}

	vm, err := firecracker.NewContainer(ctx, env, task, opts)
	require.NoError(t, err)
	t.Cleanup(func() {
		err := vm.Remove(ctx)
		assert.NoError(t, err)
	})
	err = container.PullImageIfNecessary(ctx, env, vm, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.NoError(t, err)
	err = vm.Create(ctx, opts.ActionWorkingDirectory)
	require.NoError(t, err)

	// Create a snapshot.
	cmd := appendToLog("Base")
	res := vm.Exec(ctx, cmd, nil /*=stdio*/)
	require.NoError(t, res.Error)
	assert.Equal(t, int64(0), res.VMMetadata.GetSavedSnapshotVersionNumber())
	require.Equal(t, "Base\n", string(res.Stdout))
	err = vm.Pause(ctx)
	require.NoError(t, err)

	// Only the snapshot version should've been saved to the remote cache. All
	// other shapsnot artifacts should only be cached in the proxy.
	remoteCacheStats := env.GetCache().(*disk_cache.DiskCache).Statusz(ctx)
	require.Contains(t, remoteCacheStats, "Items: 1")

	// Clear the local filecache to force the snapshot to be fetched from the
	// proxy.
	filecacheRoot2 := testfs.MakeDirAll(t, cfg.JailerRoot, "filecache2")
	fc2 := newTestFileCache(ctx, t, filecacheRoot2, fileCacheSize)
	env.SetFileCache(fc2)

	// Make sure we can start from a snapshot fetched from the proxy
	err = vm.Unpause(ctx)
	require.NoError(t, err)
	cmd = appendToLog("Child")
	res = vm.Exec(ctx, cmd, nil /*=stdio*/)
	require.NoError(t, res.Error)
	assert.Equal(t, int64(1), res.VMMetadata.GetSavedSnapshotVersionNumber())
	require.Equal(t, "Base\nChild\n", string(res.Stdout))
}

func TestFirecrackerBalloon(t *testing.T) {
	flags.Set(t, "executor.firecracker_enable_balloon", true)
	ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))

	env := getTestEnv(ctx, t, envOpts{})
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")

	cfg := getExecutorConfig(t)
	opts := firecracker.ContainerOpts{
		// Ubuntu provides Bash for the memory workload script.
		// TODO: Use imageWithDockerV28Installed; this test does not require Ubuntu 20.04.
		ContainerImage:         ubuntuImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:            2,
			MemSizeMb:          2000,
			NetworkMode:        fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
			ScratchDiskSizeMb:  500,
			GuestKernelVersion: cfg.DefaultGuestKernelVersion,
			FirecrackerVersion: cfg.FirecrackerVersion,
			GuestApiVersion:    cfg.GuestAPIVersion,
		},
		ExecutorConfig: cfg,
	}
	task := &repb.ExecutionTask{
		Command: &repb.Command{
			// Note: platform must match in order to share snapshots
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
				{Name: platform.MinTimeBetweenSnapshotWritesPropertyName, Value: "0s"},
			}},
			Arguments: []string{"./buildbuddy_ci_runner"},
		},
	}

	c, err := firecracker.NewContainer(ctx, env, task, opts)
	if err != nil {
		t.Fatal(err)
	}

	if err := container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher); err != nil {
		t.Fatalf("unable to pull image: %s", err)
	}

	if err := c.Create(ctx, opts.ActionWorkingDirectory); err != nil {
		t.Fatalf("unable to Create container: %s", err)
	}
	t.Cleanup(func() {
		if err := c.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	})

	cmd := &repb.Command{
		// Mount a RAM-based filesystem to /tmp/randomdata to simulate memory usage.
		Arguments: []string{"bash", "-c", `
set -eo pipefail
mkdir /tmp/randomdata && mount -t tmpfs -o size=1700M tmpfs /tmp/randomdata
dd if=/dev/urandom of=/tmp/randomdata/data bs=1M count=1600
free -h
`},
	}

	res := c.Exec(ctx, cmd, nil /*=stdio*/)
	require.NoError(t, res.Error)
	require.Equal(t, 0, res.ExitCode)
	require.Equal(t, int64(0), res.VMMetadata.GetSavedSnapshotVersionNumber())

	// Try pause, unpause, exec several times.
	for i := 1; i <= 4; i++ {
		err = c.Pause(ctx)
		require.NoError(t, err)

		if err := c.Unpause(ctx); err != nil {
			t.Fatalf("unable to unpause container: %s", err)
		}

		res := c.Exec(ctx, cmd, nil /*=stdio*/)
		require.NoError(t, res.Error)
		assert.Equal(t, int64(i), res.VMMetadata.GetSavedSnapshotVersionNumber())
	}
}

func TestFirecrackerBalloon_DecreasesMemorySnapshotSize(t *testing.T) {
	ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testauth.User("US1", "GR1"))

	// execAndPause runs a memory intensive command in a VM and saves the snapshot.
	// Returns the number of bytes written to the cache.
	execAndPause := func(enableBalloon bool) int64 {
		flags.Set(t, "executor.firecracker_enable_balloon", enableBalloon)
		metrics.SnapshotRemoteCacheUploadSizeBytes.Reset()

		env := getTestEnv(ctx, t, envOpts{})
		env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
		rootDir := testfs.MakeTempDir(t)
		workDir := testfs.MakeDirAll(t, rootDir, "work")

		cfg := getExecutorConfig(t)
		opts := firecracker.ContainerOpts{
			// Ubuntu provides the memory utilities used by the workload.
			// TODO: Use imageWithDockerV28Installed; this test does not require Ubuntu 20.04.
			ContainerImage:         ubuntuImage,
			ActionWorkingDirectory: workDir,
			VMConfiguration: &fcpb.VMConfiguration{
				NumCpus:            2,
				MemSizeMb:          500,
				NetworkMode:        fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
				ScratchDiskSizeMb:  500,
				GuestKernelVersion: cfg.DefaultGuestKernelVersion,
				FirecrackerVersion: cfg.FirecrackerVersion,
				GuestApiVersion:    cfg.GuestAPIVersion,
			},
			ExecutorConfig: cfg,
		}
		task := &repb.ExecutionTask{
			Command: &repb.Command{
				// Note: platform must match in order to share snapshots
				Platform: &repb.Platform{Properties: []*repb.Platform_Property{
					{Name: "recycle-runner", Value: "true"},
				}},
				Arguments: []string{"./buildbuddy_ci_runner"},
			},
		}

		c, err := firecracker.NewContainer(ctx, env, task, opts)
		if err != nil {
			t.Fatal(err)
		}

		if err := container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher); err != nil {
			t.Fatalf("unable to pull image: %s", err)
		}

		if err := c.Create(ctx, opts.ActionWorkingDirectory); err != nil {
			t.Fatalf("unable to Create container: %s", err)
		}
		t.Cleanup(func() {
			if err := c.Remove(ctx); err != nil {
				t.Fatal(err)
			}
		})

		cmd := &repb.Command{
			// Write a 350MB file of random data.
			// This will dirty memory in the VM before the data gets written to disk.
			Arguments: []string{"sh", "-c", `
dd if=/dev/urandom of=/tmp/bigfile bs=1M count=350
free -h
		`},
		}

		res := c.Exec(ctx, cmd, nil /*=stdio*/)
		require.NoError(t, res.Error)
		err = c.Pause(ctx)
		require.NoError(t, err)

		cachedBytes := testmetrics.CounterValueForLabels(
			t, metrics.SnapshotRemoteCacheUploadSizeBytes,
			prometheus.Labels{metrics.FileName: "memory"})

		return int64(cachedBytes)
	}

	bytesCachedNoBalloon := execAndPause(false)
	bytesCachedWithBalloon := execAndPause(true)

	require.Less(t, bytesCachedWithBalloon, bytesCachedNoBalloon)
}

func TestFirecrackerComplexFileMapping(t *testing.T) {
	numFiles := 100
	fileSizeBytes := int64(1_000_000)
	scratchTestFileSizeBytes := int64(50_000_000)
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})

	rootDir := testfs.MakeTempDir(t)
	subDirs := []string{"a", "b", "c", "d", "e"}
	files := make([]string, 0, numFiles)

	for range numFiles {
		rand.Shuffle(len(subDirs), func(i, j int) {
			subDirs[i], subDirs[j] = subDirs[j], subDirs[i]
		})
		pathDirs := append([]string{rootDir}, subDirs[:rand.Intn(len(subDirs)-1)+1]...)
		parentDir := filepath.Join(pathDirs...)
		if err := disk.EnsureDirectoryExists(parentDir); err != nil {
			t.Fatal(err)
		}
		r, buf := testdigest.RandomCASResourceBuf(t, fileSizeBytes)
		fullPath := filepath.Join(parentDir, r.GetDigest().GetHash()+".txt")
		if err := os.WriteFile(fullPath, buf, 0660); err != nil {
			t.Fatal(err)
		}
	}

	workspaceDirSize, err := ext4.DiskSizeBytes(ctx, rootDir)
	require.NoError(t, err)

	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			find -name '*.txt' -exec cp {} {}.out \;
			</dev/zero head -c ` + fmt.Sprint(scratchTestFileSizeBytes) + ` > ~/scratch_file.txt
			# Sleep a bit to ensure we get a good disk usage sample.
			sleep 1
		`},
	}
	expectedResult := &interfaces.CommandResult{
		ExitCode: 0,
		Stdout:   nil,
		Stderr:   nil,
	}
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: rootDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	if err != nil {
		t.Fatal(err)
	}
	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	if res.Error != nil {
		t.Fatalf("error: %s", res.Error)
	}

	// Check that the result has the expected disk usage stats.
	assert.True(t, res.UsageStats != nil)
	var workspaceFSU, rootFSU *repb.UsageStats_FileSystemUsage
	for _, fsu := range res.UsageStats.PeakFileSystemUsage {
		if fsu.Target == "/workspace" {
			workspaceFSU = fsu
		} else if fsu.Target == "/" {
			rootFSU = fsu
		}
	}

	const workspaceDiskSlackSpaceBytes = 2_000_000_000
	if workspaceFSU == nil {
		assert.Fail(t, "/workspace disk usage was not reported")
	} else {
		assert.Equal(t, "ext4", workspaceFSU.GetFstype())
		assert.Equal(t, "/dev/vdb", workspaceFSU.GetSource(), "workspace mount source")
		assert.InDelta(
			t, workspaceFSU.GetUsedBytes(),
			// Expected size is twice the input size, since we duplicate the inputs.
			2*workspaceDirSize,
			10_000_000,
			"used workspace disk size")
		// With VEXT4, the disk has room for the workspace plus the slack
		// space, plus up to 16 MiB that the kernel reserves. The size is then
		// rounded up to a whole number of block groups (128 MiB each).
		minTotalSize := workspaceDirSize + workspaceDiskSlackSpaceBytes
		assert.GreaterOrEqual(t, workspaceFSU.GetTotalBytes(), minTotalSize, "total workspace disk size")
		assert.Less(t, workspaceFSU.GetTotalBytes(), minTotalSize+160_000_000, "total workspace disk size")
	}
	if rootFSU == nil {
		assert.Fail(t, "root (/) disk usage was not reported")
	} else {
		assert.Equal(t, "ext4", rootFSU.GetFstype())
		assert.Equal(t, "/dev/vda", rootFSU.GetSource())
	}

	assertCommandResult(t, expectedResult, res)

	for _, fullPath := range files {
		if exists, err := disk.FileExists(ctx, fullPath); err != nil || !exists {
			t.Fatalf("File %q not found in workspace.", fullPath)
		}
		if exists, err := disk.FileExists(ctx, fullPath+".out"); err != nil || !exists {
			t.Fatalf("File %q not found in workspace.", fullPath)
		}
	}
}

func TestUnreclaimableHostMemoryBytesDuringExec(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	workDir := testfs.MakeTempDir(t)
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	require.NoError(t, err)
	err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.NoError(t, err)
	err = c.Create(ctx, workDir)
	require.NoError(t, err)
	defer func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	}()

	// Start a command blocked on stdin so the host can read unreclaimable
	// memory while the VM is actively running.
	execCtx, cancel := context.WithCancel(ctx)
	stdinReader, stdinWriter := io.Pipe()
	done := make(chan struct{})
	var res *interfaces.CommandResult
	go func() {
		defer close(done)
		res = c.Exec(execCtx, &repb.Command{Arguments: []string{"cat"}}, &interfaces.Stdio{Stdin: stdinReader})
	}()
	defer func() {
		cancel()
		_ = stdinWriter.Close()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("timed out waiting for firecracker exec to stop")
		}
	}()

	// Wait until the VM reports nonzero unreclaimable host memory.
	require.Eventually(t, func() bool {
		mem, err := c.UnreclaimableHostMemoryBytes(ctx)
		if err != nil {
			return false
		}
		return mem != nil && *mem > 0
	}, 10*time.Second, 50*time.Millisecond)
	select {
	case <-done:
		require.Failf(t, "exec completed before live memory was observed", "result: %v", res)
	default:
	}

	// Finish the command and check again to make sure it still reports nonzero
	// memory, since we haven't yet torn down the VM.
	err = stdinWriter.Close()
	require.NoError(t, err)
	<-done
	require.NotNil(t, res)
	require.NoError(t, res.Error)
	require.Equal(t, 0, res.ExitCode)

	mem, err := c.UnreclaimableHostMemoryBytes(ctx)
	require.NoError(t, err)
	require.NotNil(t, mem)
	require.Greater(t, *mem, int64(0))

	// After Pause tears down the VM, the container is no longer consuming live
	// resources, so UnreclaimableHostMemoryBytes should go back to 0.
	err = c.Pause(ctx)
	require.NoError(t, err)
	mem, err = c.UnreclaimableHostMemoryBytes(ctx)
	require.NoError(t, err)
	require.NotNil(t, mem)
	require.Zero(t, *mem)
}

func TestUnreclaimableHostMemoryBytesIncludesGuestPageCache(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	workDir := testfs.MakeTempDir(t)

	// Stage a 96 MiB non-zero file in the workspace so reading it inside the
	// guest populates clean guest page cache without using guest anon memory.
	const fileSizeBytes = 96 << 20
	bigFile, err := os.Create(filepath.Join(workDir, "bigfile"))
	require.NoError(t, err)
	chunk := bytes.Repeat([]byte("a"), 1<<20)
	for range fileSizeBytes / len(chunk) {
		_, err := bigFile.Write(chunk)
		require.NoError(t, err)
	}
	require.NoError(t, bigFile.Close())

	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         512,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 256,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	require.NoError(t, err)
	err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.NoError(t, err)
	err = c.Create(ctx, workDir)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Remove(ctx))
	}()

	execCtx, cancel := context.WithCancel(ctx)
	stdinReader, stdinWriter := io.Pipe()
	stdoutReader, stdoutWriter := io.Pipe()
	done := make(chan struct{})
	var res *interfaces.CommandResult
	go func() {
		defer close(done)
		defer stdoutWriter.Close()
		cmd := &repb.Command{Arguments: []string{"sh", "-ec", "cat /workspace/bigfile > /dev/null && echo ready && exec cat"}}
		res = c.Exec(execCtx, cmd, &interfaces.Stdio{Stdin: stdinReader, Stdout: stdoutWriter})
	}()
	defer func() {
		cancel()
		_ = stdinWriter.Close()
		_ = stdoutReader.Close()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("timed out waiting for firecracker exec to stop")
		}
	}()

	br := bufio.NewReader(stdoutReader)
	readyCh := make(chan error, 1)
	go func() {
		line, err := br.ReadString('\n')
		if err != nil {
			readyCh <- err
			return
		}
		if line != "ready\n" {
			readyCh <- fmt.Errorf("unexpected readiness line: %q", line)
			return
		}
		readyCh <- nil
		// Keep draining stdout so vmexec_client's io.Pipe writes (including empty
		// writes on stats-only stream messages) never block shutdown.
		_, _ = io.Copy(io.Discard, br)
	}()
	select {
	case err := <-readyCh:
		require.NoError(t, err)
	case <-done:
		require.Failf(t, "exec exited before reporting ready", "result: %v", res)
	case <-time.After(30 * time.Second):
		require.Fail(t, "timed out waiting for guest command to report ready")
	}

	// Guest page cache is unreclaimable anonymous memory on the host, so
	// UnreclaimableHostMemoryBytes must include it for executor OOM killer
	// accounting.
	mem, err := c.UnreclaimableHostMemoryBytes(ctx)
	require.NoError(t, err)
	require.NotNil(t, mem)
	require.GreaterOrEqual(t, *mem, int64(80<<20),
		"UnreclaimableHostMemoryBytes should include the ~96 MiB guest page cache resident on the host")

	require.NoError(t, stdinWriter.Close())
	<-done
	require.NotNil(t, res)
	require.NoError(t, res.Error)
	require.Equal(t, 0, res.ExitCode)
	// Confirm that host UnreclaimableHostMemoryBytes captured the ~96 MiB guest
	// page cache that guest ActualUsed (reported as task PeakMemoryBytes) excludes.
	require.GreaterOrEqual(t, *mem-res.UsageStats.GetPeakMemoryBytes(), int64(64<<20),
		"UnreclaimableHostMemoryBytes (%d) should exceed guest ActualUsed (%d) by at least 64 MiB for the 96 MiB guest page cache",
		*mem, res.UsageStats.GetPeakMemoryBytes())
}

func TestFirecrackerRunWithNetwork(t *testing.T) {
	for _, tc := range []struct {
		name                string
		userspaceNetworking bool
	}{
		{name: "veth"},
		{name: "userspace", userspaceNetworking: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := getTestEnv(ctx, t, envOpts{})
			rootDir := testfs.MakeTempDir(t)
			workDir := testfs.MakeDirAll(t, rootDir, "work")
			flags.Set(t, "executor.network_stats_enabled", true)
			flags.Set(t, "executor.userspace_networking", tc.userspaceNetworking)

			// Make sure the container can send packets to something external to the VM
			googleDNS := "8.8.8.8"
			cmd := &repb.Command{Arguments: []string{"ping", "-c1", googleDNS}}

			opts := firecracker.ContainerOpts{
				ContainerImage:         busyboxImage,
				ActionWorkingDirectory: workDir,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:           1,
					MemSizeMb:         2500,
					NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
					ScratchDiskSizeMb: 100,
				},
				ExecutorConfig: getExecutorConfig(t),
			}
			c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
			if err != nil {
				t.Fatal(err)
			}

			res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
			require.NoError(t, c.Remove(context.Background()))
			if res.Error != nil {
				t.Fatal(res.Error)
			}

			assert.Equal(t, 0, res.ExitCode)
			assert.Contains(t, string(res.Stdout), "64 bytes from "+googleDNS)
			assert.GreaterOrEqual(t, res.UsageStats.GetNetworkStats().GetBytesSent(), int64(100))
			assert.GreaterOrEqual(t, res.UsageStats.GetNetworkStats().GetBytesReceived(), int64(100))
		})
	}
}

func TestFirecrackerRunWithoutNetwork(t *testing.T) {
	for _, tc := range []struct {
		name                string
		userspaceNetworking bool
	}{
		{name: "veth"},
		{name: "userspace", userspaceNetworking: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := getTestEnv(ctx, t, envOpts{})
			rootDir := testfs.MakeTempDir(t)
			workDir := testfs.MakeDirAll(t, rootDir, "work")
			flags.Set(t, "executor.network_stats_enabled", true)
			flags.Set(t, "executor.userspace_networking", tc.userspaceNetworking)

			// Make sure the container can't send packets to the internet when
			// NetworkMode is LOCAL.
			googleDNS := "8.8.8.8"
			cmd := &repb.Command{Arguments: []string{"ping", "-c1", "-W1", googleDNS}}

			opts := firecracker.ContainerOpts{
				ContainerImage:         busyboxImage,
				ActionWorkingDirectory: workDir,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:           1,
					MemSizeMb:         2500,
					NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_LOCAL,
					ScratchDiskSizeMb: 100,
				},
				ExecutorConfig: getExecutorConfig(t),
			}
			c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
			if err != nil {
				t.Fatal(err)
			}

			res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
			require.NoError(t, c.Remove(context.Background()))
			if res.Error != nil {
				t.Fatal(res.Error)
			}

			// Ping should fail because external network is disabled.
			assert.NotEqual(t, 0, res.ExitCode)
			// Note: some bytes are sent (the ping request) and received (ICMP reject).
			assert.GreaterOrEqual(t, res.UsageStats.GetNetworkStats().GetBytesSent(), int64(100))
			assert.GreaterOrEqual(t, res.UsageStats.GetNetworkStats().GetBytesReceived(), int64(100))
		})
	}
}

func TestFirecrackerLoopback(t *testing.T) {
	for _, testCase := range []struct {
		name        string
		networkMode fcpb.NetworkMode
		ipv6Enabled bool
	}{
		{name: "off", networkMode: fcpb.NetworkMode_NETWORK_MODE_OFF},
		{name: "off_ipv6", networkMode: fcpb.NetworkMode_NETWORK_MODE_OFF, ipv6Enabled: true},
		{name: "local", networkMode: fcpb.NetworkMode_NETWORK_MODE_LOCAL},
		{name: "external", networkMode: fcpb.NetworkMode_NETWORK_MODE_EXTERNAL},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			if testCase.ipv6Enabled && runtime.GOARCH != "amd64" {
				t.Skip("IPv6 is not yet supported by the arm64 guest kernel")
			}
			ctx := t.Context()
			env := getTestEnv(ctx, t, envOpts{})
			workDir := testfs.MakeTempDir(t)
			script := "ping -c1 -W1 127.0.0.1"
			if testCase.ipv6Enabled {
				script += " && ping6 -c1 -W1 ::1"
			}
			if testCase.networkMode == fcpb.NetworkMode_NETWORK_MODE_OFF {
				// Loopback must work without attaching an external interface.
				script += " && test ! -e /sys/class/net/eth0 && ! ping -c1 -W1 8.8.8.8"
			}
			opts := firecracker.ContainerOpts{
				ContainerImage:         busyboxImage,
				ActionWorkingDirectory: workDir,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:           1,
					MemSizeMb:         minMemSizeMB,
					NetworkMode:       testCase.networkMode,
					Ipv6Enabled:       testCase.ipv6Enabled,
					ScratchDiskSizeMb: 100,
				},
				ExecutorConfig: getExecutorConfig(t),
			}
			c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
			require.NoError(t, err)

			res := c.Run(ctx, &repb.Command{Arguments: []string{"sh", "-c", script}}, workDir, oci.Credentials{})
			require.NoError(t, c.Remove(context.Background()))
			require.NoError(t, res.Error)
			assert.Equal(t, 0, res.ExitCode, "stdout: %s\nstderr: %s", res.Stdout, res.Stderr)
		})
	}
}

func TestFirecrackerResolvConf(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")

	// Read the host's resolv.conf to verify the VM receives the same content.
	hostResolvConf, err := os.ReadFile("/etc/resolv.conf")
	require.NoError(t, err)

	cmd := &repb.Command{Arguments: []string{"cat", "/etc/resolv.conf"}}
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_LOCAL,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
		HostResolvConf: string(hostResolvConf),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	require.NoError(t, err)

	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	require.NoError(t, res.Error)

	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, string(hostResolvConf), string(res.Stdout))
}

func TestSnapshotAndResumeWithNetwork(t *testing.T) {
	for _, tc := range []struct {
		name                string
		userspaceNetworking bool
	}{
		{name: "veth"},
		{name: "userspace", userspaceNetworking: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := getTestEnv(ctx, t, envOpts{})
			rootDir := testfs.MakeTempDir(t)
			workDir := testfs.MakeDirAll(t, rootDir, "work")
			flags.Set(t, "executor.network_stats_enabled", true)
			flags.Set(t, "executor.userspace_networking", tc.userspaceNetworking)

			// Make sure the container can send packets to something external of the VM
			googleDNS := "8.8.8.8"
			cmd := &repb.Command{
				Platform: &repb.Platform{Properties: []*repb.Platform_Property{
					{Name: "recycle-runner", Value: "true"},
				}},
				Arguments: []string{"ping", "-c1", googleDNS},
			}

			opts := firecracker.ContainerOpts{
				ContainerImage:         busyboxImage,
				ActionWorkingDirectory: workDir,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:           1,
					MemSizeMb:         2500,
					NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
					ScratchDiskSizeMb: 100,
				},
				ExecutorConfig: getExecutorConfig(t),
			}
			c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{Command: cmd}, opts)
			require.NoError(t, err)
			require.NoError(t, container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher))
			err = c.Create(ctx, opts.ActionWorkingDirectory)
			require.NoError(t, err)
			t.Cleanup(func() {
				err := c.Remove(ctx)
				require.NoError(t, err)
			})

			res := c.Exec(ctx, cmd, &interfaces.Stdio{})
			require.NoError(t, res.Error)
			assert.Equal(t, int64(0), res.VMMetadata.GetSavedSnapshotVersionNumber())
			assert.Equal(t, 0, res.ExitCode)
			assert.Contains(t, string(res.Stdout), "64 bytes from "+googleDNS)
			assert.GreaterOrEqual(t, res.UsageStats.GetNetworkStats().GetBytesSent(), int64(100))
			assert.GreaterOrEqual(t, res.UsageStats.GetNetworkStats().GetBytesReceived(), int64(100))

			err = c.Pause(ctx)
			require.NoError(t, err)

			err = c.Unpause(ctx)
			require.NoError(t, err)

			res = c.Exec(ctx, cmd, &interfaces.Stdio{})
			require.NoError(t, res.Error)
			assert.Equal(t, int64(1), res.VMMetadata.GetSavedSnapshotVersionNumber())
			assert.Equal(t, 0, res.ExitCode)
			assert.Contains(t, string(res.Stdout), "64 bytes from "+googleDNS)
			assert.GreaterOrEqual(t, res.UsageStats.GetNetworkStats().GetBytesSent(), int64(100))
			assert.GreaterOrEqual(t, res.UsageStats.GetNetworkStats().GetBytesReceived(), int64(100))

			err = c.Pause(ctx)
			require.NoError(t, err)
		})
	}
}

func TestFirecrackerRunWithNetworkPooling(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")

	networkPool := networking.NewVMNetworkPool(-1 /*use default size limit*/)
	t.Cleanup(func() {
		err := networkPool.Shutdown(ctx)
		require.NoError(t, err)
	})

	for range 3 {
		googleDNS := "8.8.8.8"
		cmd := &repb.Command{Arguments: []string{"ping", "-c1", googleDNS}}
		opts := firecracker.ContainerOpts{
			ContainerImage:         busyboxImage,
			ActionWorkingDirectory: workDir,
			VMConfiguration: &fcpb.VMConfiguration{
				NumCpus:           1,
				MemSizeMb:         1000,
				NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
				ScratchDiskSizeMb: 100,
			},
			ExecutorConfig:      getExecutorConfig(t),
			ExternalNetworkPool: networkPool,
		}
		c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
		require.NoError(t, err)
		res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
		require.NoError(t, c.Remove(context.Background()))
		require.NoError(t, err)
		assert.Equal(t, 0, res.ExitCode)
		assert.Contains(t, string(res.Stdout), "64 bytes from "+googleDNS)
	}
}

func TestFirecrackerRunWithNetworkPooling_MixedNetworkModes(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")

	externalNetworkPool := networking.NewVMNetworkPool(-1 /*use default size limit*/)
	localNetworkPool := networking.NewVMNetworkPool(-1 /*use default size limit*/)
	t.Cleanup(func() {
		require.NoError(t, externalNetworkPool.Shutdown(ctx))
		require.NoError(t, localNetworkPool.Shutdown(ctx))
	})

	newContainer := func(mode fcpb.NetworkMode) *firecracker.FirecrackerContainer {
		opts := firecracker.ContainerOpts{
			ContainerImage:         busyboxImage,
			ActionWorkingDirectory: workDir,
			VMConfiguration: &fcpb.VMConfiguration{
				NumCpus:           1,
				MemSizeMb:         1000,
				NetworkMode:       mode,
				ScratchDiskSizeMb: 100,
			},
			ExecutorConfig:      getExecutorConfig(t),
			ExternalNetworkPool: externalNetworkPool,
			LocalNetworkPool:    localNetworkPool,
		}
		c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
		require.NoError(t, err)
		return c
	}

	// Run a VM with networking enabled but external networking disabled
	// (NETWORK_MODE_LOCAL). Its network setup rejects all traffic forwarded
	// through the host. On teardown the network goes back to a pool.
	{
		cmd := &repb.Command{Arguments: []string{"sh", "-c", "true"}}
		c := newContainer(fcpb.NetworkMode_NETWORK_MODE_LOCAL)
		res := c.Run(ctx, cmd, workDir, oci.Credentials{})
		require.NoError(t, c.Remove(context.Background()))
		require.NoError(t, res.Error)
		require.Equal(t, 0, res.ExitCode)
	}

	// Run a VM with external networking, using the same pools. We expect it
	// to reach the internet: the loopback-only network pooled by the previous
	// VM must not be handed to a VM that requested external access.
	{
		googleDNS := "8.8.8.8"
		cmd := &repb.Command{Arguments: []string{"ping", "-c1", "-W2", googleDNS}}
		c := newContainer(fcpb.NetworkMode_NETWORK_MODE_EXTERNAL)
		res := c.Run(ctx, cmd, workDir, oci.Credentials{})
		require.NoError(t, c.Remove(context.Background()))
		require.NoError(t, res.Error)
		assert.Equal(t, 0, res.ExitCode)
		assert.Contains(t, string(res.Stdout), "64 bytes from "+googleDNS)
	}
}

func TestFirecrackerRun_ReapOrphanedZombieProcess(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	// Write a helper script that prints process info for a pid.
	// The ":1" disables whitespace padding in the printed column values.
	testfs.WriteAllFileContents(t, workDir, map[string]string{
		"procinfo": `#!/usr/bin/env sh
			exec ps -p "$1" -o pid:1,ppid:1,state:1,comm:1 --no-headers
		`,
	})
	testfs.MakeExecutable(t, workDir, "procinfo")

	// Run a shell subprocess that spawns child process (block) in the
	// background, and exits immediately. "block" waits for a read on a named
	// pipe before it exits. "block" should be orphaned once the parent shell
	// exits, then reparented to pid 1 (init).
	// Once "block" exits, it should be reaped by the init process.

	cmd := &repb.Command{
		Arguments: []string{"bash", "-e", "-c", `
			mkfifo sync_pipe
			sh -c '
				sh -c "message=''; read message <sync_pipe" &
				printf "%s" "$!" > block.pid

				echo "Before reparent:"
				./procinfo "$(cat block.pid)"
			' &
			printf "%s" "$!" > sh.pid
			wait

			echo "After reparent:"
			./procinfo "$(cat block.pid)"

			# Tell the child it can exit
			echo "" >sync_pipe

			echo "After exit:"
			# Note: procinfo is expected to fail here.
			./procinfo "$(cat block.pid)" || true
		`},
	}

	opts := firecracker.ContainerOpts{
		// Ubuntu provides Bash and procps ps, whose options the procinfo helper
		// needs to observe reparenting and zombie reaping.
		// TODO: Use imageWithDockerV28Installed; this test does not require Ubuntu 20.04.
		ContainerImage:         ubuntuImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{
		Command: &repb.Command{
			OutputPaths: []string{"sh.pid", "block.pid"},
		},
	}, opts)
	if err != nil {
		t.Fatal(err)
	}

	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	if res.Error != nil {
		t.Fatal(res.Error)
	}
	assert.Empty(t, string(res.Stderr))
	assert.Equal(t, 0, res.ExitCode)

	initPID := 1
	shPID := testfs.ReadFileAsString(t, opts.ActionWorkingDirectory, "sh.pid")
	blockPID := testfs.ReadFileAsString(t, opts.ActionWorkingDirectory, "block.pid")

	// Note, state codes are documented here:
	// https://man7.org/linux/man-pages/man1/ps.1.html#PROCESS_STATE_CODES

	expectedOutput := "Before reparent:\n" +
		// Just after starting, the block process should be in state "S"
		// (sleeping) and still parented to the sh process that spawned it.
		fmt.Sprintf("%s %s S sh\n", blockPID, shPID) +
		"After reparent:\n" +
		// After the sh process exits it should have been reparented to pid 1
		// (init) and still in sleeping state.
		fmt.Sprintf("%s %d S sh\n", blockPID, initPID) +
		"After exit:\n" +
		// ps output should be empty after the block proces exits.
		// If it shows state "Z" ("zombie"), it wasn't properly reaped.
		""

	assert.Equal(t, expectedOutput, string(res.Stdout))
}

func TestFirecrackerNonRoot(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	ws, err := workspace.New(env, rootDir, &workspace.Opts{})
	require.NoError(t, err)
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			# print out the uid/gid
			id

			# make sure the workspace root dir is writable
			touch foo || exit 1
			# make sure output directories are writable too
			touch outputs/bar || exit 1
			touch nested/outputs/baz || exit 1
		`},
		OutputDirectories: []string{"outputs", "nested/outputs"},
	}
	ws.SetTask(ctx, &repb.ExecutionTask{Command: cmd})
	err = ws.CreateOutputDirs()
	require.NoError(t, err)

	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		User:                   "nobody",
		ActionWorkingDirectory: ws.Path(),
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         1000,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	if err != nil {
		t.Fatal(err)
	}
	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	if res.Error != nil {
		t.Fatal(res.Error)
	}
	require.NoError(t, res.Error)
	require.Empty(t, string(res.Stderr))
	require.Equal(t, 0, res.ExitCode)
	require.Regexp(t, regexp.MustCompile(`uid=[0-9]+\(nobody\) gid=[0-9]+\(nobody\)`), string(res.Stdout))
}

func TestFirecrackerRunAsNonExistentUser(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	ws, err := workspace.New(env, rootDir, &workspace.Opts{})
	require.NoError(t, err)
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			# print out the uid/gid
			id
			# make sure the workspace root dir is writable
			touch foo || exit 1
			# make sure output directories are writable too
			touch outputs/bar || exit 1
			touch nested/outputs/baz || exit 1
		`},
		OutputDirectories: []string{"outputs", "nested/outputs"},
	}
	ws.SetTask(ctx, &repb.ExecutionTask{Command: cmd})
	err = ws.CreateOutputDirs()
	require.NoError(t, err)

	opts := firecracker.ContainerOpts{
		ContainerImage: busyboxImage,
		// Numeric uid that doesn't correspond to a real user in /etc/passwd
		// in the busybox image - this is valid.
		User:                   "1234",
		ActionWorkingDirectory: ws.Path(),
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         200,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	require.NoError(t, err)
	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	require.NoError(t, res.Error)
	require.Empty(t, string(res.Stderr))
	require.Equal(t, 0, res.ExitCode)
	require.Equal(t, "uid=1234 gid=0(root) groups=0(root)\n", string(res.Stdout))
}

func TestFirecrackerRunNOPWithZeroDisk(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	cmd := &repb.Command{Arguments: []string{"pwd"}}
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:     1,
			MemSizeMb:   2500,
			NetworkMode: fcpb.NetworkMode_NETWORK_MODE_OFF,
			// Request 0 disk; implementation should ensure the disk is at least as big
			// as is required to run a NOP command. Otherwise, users might have to
			// keep on top of our min disk requirements which is not really feasible.
			ScratchDiskSizeMb: 0,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	require.NoError(t, err)

	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "", string(res.Stderr))
	assert.Equal(t, "/workspace\n", string(res.Stdout))
}

func TestFirecrackerRunWithIPv6Enabled(t *testing.T) {
	if runtime.GOARCH != "amd64" {
		// TODO(bduffany): update arm64 image and enable this test
		t.Skipf("test is not yet supported on arm64")
	}

	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			set -e

			# Test ICMP, both ipv4 and ipv6

			ping -c1 127.0.0.1 >/dev/null
			ping -c1 8.8.8.8 >/dev/null
			ping6 -c1 ::1 >/dev/null

			# Test TCP (using HTTP, via httpd), both ipv4 and ipv6

			mkdir -p /tmp/http
			printf 'hello\n' >/tmp/http/index.html
			httpd -f -p 18080 -h /tmp/http >/tmp/http/httpd.log 2>&1 &
			httpd_pid=$!
			trap 'kill "$httpd_pid"' EXIT
			check_http() {
				url="$1"
				out="$2"
				ok=false
				for _ in $(seq 50); do
					if wget -q -O "$out" "$url"; then
						ok=true
						break
					fi
					sleep 0.1
				done
				if [ "$ok" != "true" ]; then
					cat /tmp/http/httpd.log >&2 || true
					exit 1
				fi
			}

			check_http http://127.0.0.1:18080/ /tmp/http/out-v4
			grep -qx 'hello' /tmp/http/out-v4

			check_http http://[::1]:18080/ /tmp/http/out
			grep -qx 'hello' /tmp/http/out
			echo ipv4_ipv6_enabled
		`},
	}
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
			Ipv6Enabled:       true,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	require.NoError(t, err)

	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "", string(res.Stderr))
	assert.Equal(t, "ipv4_ipv6_enabled\n", string(res.Stdout))
}

func testFirecrackerRunWithDockerOverUDS(t *testing.T, opts firecracker.ContainerOpts) {
	if *skipDockerTests {
		t.Skip()
	}

	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			set -e

			# Discard pull output to make the output deterministic
			docker pull ` + busyboxImage + ` >/dev/null 2>&1

			# Test basic command
			docker run --rm ` + busyboxImage + ` echo Hello

			# Test port publishing
			docker run --rm -p 127.0.0.1:18080:80 ` + busyboxImage + ` echo world

			# Check what storage driver docker is using
			docker info 2>/dev/null | grep 'Storage Driver'
		`},
	}

	opts.ActionWorkingDirectory = workDir
	opts.VMConfiguration = &fcpb.VMConfiguration{
		NumCpus:           1,
		MemSizeMb:         2500,
		NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
		InitDockerd:       true,
		ScratchDiskSizeMb: 100,
	}
	opts.ExecutorConfig = getExecutorConfig(t)
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	if err != nil {
		t.Fatal(err)
	}

	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	if res.Error != nil {
		t.Fatal(res.Error)
	}

	assert.Equal(t, 0, res.ExitCode)
	stdout := string(res.Stdout)
	// Docker may report the native overlay-backed fast path as either the
	// legacy graphdriver name ("overlay2") or the newer containerd
	// snapshotter name ("overlayfs"), depending on daemon configuration.
	assert.Regexp(t, `^Hello\nworld\n Storage Driver: (overlay2|overlayfs)\n$`, stdout, "stdout should contain docker output with a native overlay storage driver")
	assert.Equal(t, "", string(res.Stderr), "stderr should be empty")
}

func TestFirecrackerRunWithDockerOverUDS(t *testing.T) {
	skipUnsupportedImage(t, imageWithDockerInstalled)
	testFirecrackerRunWithDockerOverUDS(t, firecracker.ContainerOpts{
		// Exercise Docker 20.10.7 startup and networking compatibility, which
		// newer Docker images do not cover. This Ubuntu 16.04 image uses the
		// legacy implementation of iptables 1.6.0.
		ContainerImage: imageWithDockerInstalled,
	})
}

func TestFirecrackerRunWithDockerV28OverUDS(t *testing.T) {
	testFirecrackerRunWithDockerOverUDS(t, firecracker.ContainerOpts{
		// Exercise Docker 28 port publishing through legacy iptables, which
		// requires the guest kernel's raw table on amd64. goinit disables raw
		// table rules on arm64. This Ubuntu 24.04 image has Docker 28.1.0 and
		// iptables 1.8.10, with alternatives selecting the legacy implementation.
		ContainerImage: imageWithDockerV28Installed,
	})
}

func TestFirecrackerRunWithDockerDindOverUDS(t *testing.T) {
	if runtime.GOARCH != "amd64" {
		// TODO(bduffany): make this work on arm64
		t.Skipf("test is not yet supported on arm64")
	}

	testFirecrackerRunWithDockerOverUDS(t, firecracker.ContainerOpts{
		// Exercise Docker networking and port publishing through nftables.
		// This Alpine 3.23 image has Docker 29.2.1 and iptables 1.8.11, with
		// iptables pointing to the nft implementation. goinit starts dockerd
		// directly, bypassing the image entrypoint that can select legacy iptables.
		ContainerImage: dockerDindImage,
	})
}

func TestFirecrackerRunWithDockerOverTCP(t *testing.T) {
	skipUnsupportedImage(t, imageWithDockerInstalled)
	if *skipDockerTests {
		t.Skip()
	}

	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	cmd := &repb.Command{
		Arguments: []string{"bash", "-c", `
			set -e
			# Discard pull output to make the output deterministic
			docker -H tcp://127.0.0.1:2375 pull ` + busyboxImage + ` &>/dev/null

			# Try running a few commands
			docker -H tcp://127.0.0.1:2375 run --rm ` + busyboxImage + ` echo Hello
			docker -H tcp://127.0.0.1:2375 run --rm ` + busyboxImage + ` echo world
		`},
	}

	opts := firecracker.ContainerOpts{
		ContainerImage:         imageWithDockerInstalled,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
			InitDockerd:       true,
			ScratchDiskSizeMb: 100,
			EnableDockerdTcp:  true,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	if err != nil {
		t.Fatal(err)
	}

	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	if res.Error != nil {
		t.Fatal(res.Error)
	}

	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "Hello\nworld\n", string(res.Stdout), "stdout should contain pwd output")
	assert.Equal(t, "", string(res.Stderr), "stderr should be empty")
}

func TestFirecrackerRunWithDockerOverTCPDisabled(t *testing.T) {
	skipUnsupportedImage(t, imageWithDockerInstalled)
	if *skipDockerTests {
		t.Skip()
	}

	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	cmd := &repb.Command{
		Arguments: []string{"bash", "-c", `
			set -e
			# Discard pull output to make the output deterministic
			docker -H tcp://127.0.0.1:2375 pull ` + busyboxImage + ` &>/dev/null
		`},
	}

	opts := firecracker.ContainerOpts{
		ContainerImage:         imageWithDockerInstalled,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	if err != nil {
		t.Fatal(err)
	}

	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	assert.NotEqual(t, 0, res.ExitCode)
}

func TestFirecrackerRunWithDockerMirror(t *testing.T) {
	skipUnsupportedImage(t, imageWithDockerInstalled)
	if *skipDockerTests {
		t.Skip()
	}

	// Pulling by digest avoids a tag resolution request, so these counts cover
	// only the registry and content requests needed for the pinned image.
	tests := []struct {
		name                 string
		return404            bool
		expectedRequestCount int32
	}{
		{
			name:                 "pull_busybox_through_mirror",
			return404:            false,
			expectedRequestCount: 5,
		},
		{
			name:                 "mirror_404_fallback",
			return404:            true,
			expectedRequestCount: 2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			hostIP, err := networking.DefaultIP(ctx)
			require.NoError(t, err)

			port := testport.FindFree(t)
			listenAddr := fmt.Sprintf("%s:%d", hostIP, port)
			registryHost := fmt.Sprintf("%s:%d", hostIP, port)
			registryURL := fmt.Sprintf("http://%s", registryHost)

			flags.Set(t, "executor.task_allowed_private_ips", []string{"default"})
			flags.Set(t, "executor.firecracker_vm_docker_mirrors", []string{registryURL})
			flags.Set(t, "executor.firecracker_vm_docker_insecure_registries", []string{registryHost})

			te := getTestEnv(ctx, t, envOpts{})
			flags.Set(t, "app.client_identity.client", interfaces.ClientIdentityExecutor)
			key, err := random.RandomString(16)
			require.NoError(t, err)
			flags.Set(t, "app.client_identity.key", string(key))
			require.NoError(t, err)
			err = clientidentity.Register(te)
			require.NoError(t, err)
			require.NotNil(t, te.GetClientIdentityService())

			rootDir := testfs.MakeTempDir(t)
			workDir := testfs.MakeDirAll(t, rootDir, "work")

			ocireg, err := ociregistry.New(te)
			require.NoError(t, err)

			var mirrorCounter atomic.Int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				log.Infof("Received registry request: %s %s", r.Method, r.URL.Path)
				mirrorCounter.Add(1)
				if tc.return404 && strings.HasPrefix(r.URL.Path, "/v2/library/") {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				ocireg.ServeHTTP(w, r)
			})

			server := &http.Server{Handler: handler}
			lis, err := net.Listen("tcp", listenAddr)
			require.NoError(t, err)
			go func() { _ = server.Serve(lis) }()
			t.Cleanup(func() {
				server.Shutdown(context.Background())
			})

			opts := firecracker.ContainerOpts{
				// Exercise Docker 20.10's registry mirror and Docker Hub fallback.
				// The nested pull below uses docker.io; pulling from mirror.gcr.io
				// directly would bypass the configured mirror under test.
				ContainerImage:         imageWithDockerInstalled,
				ActionWorkingDirectory: workDir,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:           1,
					MemSizeMb:         2500,
					NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
					InitDockerd:       true,
					ScratchDiskSizeMb: 100,
				},
				ExecutorConfig: getExecutorConfig(t),
			}
			c, err := firecracker.NewContainer(ctx, te, &repb.ExecutionTask{}, opts)
			require.NoError(t, err)

			cmd := &repb.Command{
				Arguments: []string{
					"bash",
					"-c",
					`set -e
					docker pull ` + dockerHubBusyboxImage,
				},
			}

			res := c.Run(ctx, cmd, workDir, oci.Credentials{})
			require.NoError(t, c.Remove(context.Background()))
			require.NoError(t, res.Error)

			assert.Equal(t, 0, res.ExitCode)
			assert.Equal(t, "", string(res.Stderr))
			stdoutString := strings.Trim(string(res.Stdout), "\n")
			assert.Truef(t, strings.HasSuffix(stdoutString, dockerHubBusyboxImage), "did not find pinned busybox image in `%s`", stdoutString)

			actualRequestCount := mirrorCounter.Load()
			assert.Equal(t, tc.expectedRequestCount, actualRequestCount)
		})
	}
}

func TestFirecrackerRun_InputSymlinkOutOfWorkspace(t *testing.T) {
	ctx := t.Context()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	outsideDir := testfs.MakeDirAll(t, rootDir, "outside")
	err := os.Symlink(outsideDir, filepath.Join(workDir, "link"))
	require.NoError(t, err)
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	task := &repb.ExecutionTask{
		Command: &repb.Command{OutputPaths: []string{"link"}},
	}
	c, err := firecracker.NewContainer(ctx, env, task, opts)
	require.NoError(t, err)
	cmd := &repb.Command{Arguments: []string{"sh", "-c", "rm link && mkdir link && echo output > link/output.txt"}}

	res := c.Run(ctx, cmd, workDir, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))

	assert.Error(t, res.Error)
	outsideEntries, err := os.ReadDir(outsideDir)
	require.NoError(t, err)
	assert.Empty(t, outsideEntries)
}

func TestFirecrackerVMNotRecycledIfWorkspaceDeviceStillBusy(t *testing.T) {
	skipUnsupportedImage(t, imageWithDockerInstalled)
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	testfs.WriteAllFileContents(t, workDir, map[string]string{"foo.txt": ""})
	cmd := &repb.Command{
		// Have the guest create a bind-mount that will cause the workspace
		// block device to stay busy even after we've unmounted the /workspace
		// dir.
		Arguments: []string{"bash", "-c", `
			touch /root/foo.txt
			mount --bind /workspace/foo.txt /root/foo.txt
		`},
	}
	opts := firecracker.ContainerOpts{
		ContainerImage:         imageWithDockerInstalled,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         minMemSizeMB,
			ScratchDiskSizeMb: 200,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})
	err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.NoError(t, err)
	err = c.Create(ctx, workDir)
	require.NoError(t, err)

	res := c.Exec(ctx, cmd, nil)
	require.NoError(t, res.Error)
	require.True(t, res.DoNotRecycle, "should not recycle VM since filesystem is still busy")
}

func TestFirecrackerExecWithRecycledWorkspaceWithNewContents(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))

	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")

	testfs.WriteAllFileContents(t, workDir, map[string]string{
		"test1.sh": "echo Hello; echo world > /root/should_be_persisted.txt",
	})

	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			ScratchDiskSizeMb: 2000,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	task := &repb.ExecutionTask{
		Command: &repb.Command{
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			}},
		},
	}
	c, err := firecracker.NewContainer(ctx, env, task, opts)
	require.NoError(t, err)
	err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.NoError(t, err)
	err = c.Create(ctx, opts.ActionWorkingDirectory)
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		assert.NoError(t, err)
	})
	res := c.Exec(ctx, &repb.Command{Arguments: []string{"sh", "test1.sh"}}, nil /*=stdio*/)
	require.NoError(t, res.Error)
	assert.Equal(t, int64(0), res.VMMetadata.GetSavedSnapshotVersionNumber())
	require.Equal(t, "", string(res.Stderr))
	require.Equal(t, "Hello\n", string(res.Stdout))

	err = c.Pause(ctx)
	require.NoError(t, err)

	// While we're paused, write new workspace contents.
	// Then unpause and execute a command that requires the new contents.
	err = os.Remove(filepath.Join(workDir, "test1.sh"))
	require.NoError(t, err)
	testfs.WriteAllFileContents(t, workDir, map[string]string{
		"test2.sh": "cat /root/should_be_persisted.txt",
	})

	err = c.Unpause(ctx)
	require.NoError(t, err)

	res = c.Exec(ctx, &repb.Command{Arguments: []string{"sh", "test2.sh"}}, nil /*=stdio*/)
	require.NoError(t, res.Error)
	assert.Equal(t, int64(1), res.VMMetadata.GetSavedSnapshotVersionNumber())
	require.Equal(t, "", string(res.Stderr))
	require.Equal(t, "world\n", string(res.Stdout))

	err = c.Pause(ctx)
	require.NoError(t, err)

	// Try resuming again. RBE actions won't write new snapshots if one already exists,
	// so this will load the original snapshot.
	err = os.Remove(filepath.Join(workDir, "test2.sh"))
	require.NoError(t, err)
	testfs.WriteAllFileContents(t, workDir, map[string]string{
		"test3.sh": "echo world",
	})

	err = c.Unpause(ctx)
	require.NoError(t, err)

	res = c.Exec(ctx, &repb.Command{Arguments: []string{"sh", "test3.sh"}}, nil /*=stdio*/)
	require.NoError(t, res.Error)
	assert.Equal(t, int64(1), res.VMMetadata.GetSavedSnapshotVersionNumber())
	require.Equal(t, "", string(res.Stderr))
	require.Equal(t, "world\n", string(res.Stdout))

	err = c.Pause(ctx)
	require.NoError(t, err)
}

func TestFirecrackerExecWithRecycledWorkspaceWithDocker(t *testing.T) {
	skipUnsupportedImage(t, imageWithDockerInstalled)
	if *skipDockerTests {
		t.Skip()
	}

	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))

	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")

	testfs.WriteAllFileContents(t, workDir, map[string]string{
		"test1.sh": "echo Hello; echo world > /root/should_be_persisted.txt",
	})

	opts := firecracker.ContainerOpts{
		ContainerImage:         imageWithDockerInstalled,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			ScratchDiskSizeMb: 4000, // 4 GB
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
			InitDockerd:       true,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{
		Command: &repb.Command{
			OutputPaths: []string{"preserves.txt"},
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			}},
		},
	}, opts)
	require.NoError(t, err)
	err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.NoError(t, err)
	err = c.Create(ctx, opts.ActionWorkingDirectory)
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		assert.NoError(t, err)
	})

	cmd := &repb.Command{
		Arguments: []string{"bash", "-c", `
			set -e
			# Discard pull output to make the output deterministic
			docker pull ` + ubuntuImage + ` 2>&1 >/dev/null

			# Try running a few commands
			docker run --rm ` + ubuntuImage + ` echo Hello
			docker run --rm ` + ubuntuImage + ` echo world

			# Write some output to the workspace to be preserved
			touch preserves.txt
		`},
		OutputFiles: []string{"preserves.txt"},
	}
	res := c.Exec(ctx, cmd, nil /*=stdio*/)
	require.NoError(t, res.Error)
	assert.Equal(t, int64(0), res.VMMetadata.GetSavedSnapshotVersionNumber())
	require.Equal(t, "", string(res.Stderr))
	require.Equal(t, "Hello\nworld\n", string(res.Stdout))

	err = c.Pause(ctx)
	require.NoError(t, err)

	// Check that we copied the output file to the host workspace.
	_, err = os.Stat(filepath.Join(workDir, "preserves.txt"))
	require.NoError(t, err)

	// While we're paused, write new workspace contents.
	// Then unpause and execute a command that requires the new contents.
	err = os.Remove(filepath.Join(workDir, "test1.sh"))
	require.NoError(t, err)

	testfs.WriteAllFileContents(t, workDir, map[string]string{
		"test2.sh": `
		set -e

		# Make sure we can read the output from the previous command
		stat preserves.txt >/dev/null

		# Make sure we can run docker images from cache
		docker run --rm ` + ubuntuImage + ` echo world
		`,
	})

	start := time.Now()
	err = c.Unpause(ctx)
	require.NoError(t, err)

	res = c.Exec(ctx, &repb.Command{Arguments: []string{"sh", "test2.sh"}}, nil /*=stdio*/)

	log.Debugf("Resumed VM and executed docker-in-firecracker command in %s", time.Since(start))

	require.NoError(t, res.Error)
	assert.Equal(t, int64(1), res.VMMetadata.GetSavedSnapshotVersionNumber())
	require.Equal(t, "", string(res.Stderr))
	require.Equal(t, "world\n", string(res.Stdout))
	require.Equal(t, 0, res.ExitCode)

	err = c.Pause(ctx)
	require.NoError(t, err)
}

func TestFirecrackerExecWithDockerFromSnapshot(t *testing.T) {
	skipUnsupportedImage(t, imageWithDockerInstalled)
	if *skipDockerTests {
		t.Skip()
	}

	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")

	opts := firecracker.ContainerOpts{
		// Verify that Docker 20.10.7 can run containers after restoring a VM
		// snapshot, preserving coverage for the older daemon version.
		ContainerImage:         imageWithDockerInstalled,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			InitDockerd:       true,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
			ScratchDiskSizeMb: 1000,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	task := &repb.ExecutionTask{
		Command: &repb.Command{
			// Note: platform must match in order to share snapshots
			Platform: &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: "true"},
			}},
		},
	}
	c, err := firecracker.NewContainer(ctx, env, task, opts)
	if err != nil {
		t.Fatal(err)
	}

	if err := container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher); err != nil {
		t.Fatalf("unable to pull image: %s", err)
	}

	if err := c.Create(ctx, opts.ActionWorkingDirectory); err != nil {
		t.Fatalf("unable to Create container: %s", err)
	}
	t.Cleanup(func() {
		if err := c.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	})

	cmd := &repb.Command{
		Arguments: []string{"bash", "-c", `
			set -e
			# Discard pull output to make the output deterministic
			docker pull ` + busyboxImage + ` &>/dev/null

			docker run --rm ` + busyboxImage + ` echo Hello
		`},
	}

	res := c.Exec(ctx, cmd, nil /*=stdio*/)

	require.NoError(t, res.Error)
	assert.Equal(t, int64(0), res.VMMetadata.GetSavedSnapshotVersionNumber())
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "Hello\n", string(res.Stdout), "stdout should contain expected output")
	assert.Equal(t, "", string(res.Stderr), "stderr should be empty")

	if err := c.Pause(ctx); err != nil {
		t.Fatalf("unable to pause container: %s", err)
	}
	if err := c.Unpause(ctx); err != nil {
		t.Fatalf("unable to unpause container: %s", err)
	}

	cmd = &repb.Command{
		Arguments: []string{"bash", "-c", `
		  # Note: Image should be cached from previous command.
			docker run --rm ` + busyboxImage + ` echo world
		`},
	}

	res = c.Exec(ctx, cmd, nil /*=stdio*/)

	require.NoError(t, res.Error)
	assert.Equal(t, int64(1), res.VMMetadata.GetSavedSnapshotVersionNumber())
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "world\n", string(res.Stdout), "stdout should contain expected output")
	assert.Equal(t, "", string(res.Stderr), "stderr should be empty")
}

// NOTE: These Timeout tests are somewhat slow and may be a bit flaky because
// they rely on timing of events that is difficult to coordinate with the VM. If
// we ever change this to run on CI, we probably want to move this to a manual
// test, or figure out some way to determine that the VM has started the
// `sleep` command.
func TestFirecrackerRun_Timeout_DebugOutputIsAvailable(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{
		Command: &repb.Command{
			OutputPaths: []string{"output.txt"},
		},
	}, opts)
	require.NoError(t, err)

	cmd := &repb.Command{Arguments: []string{"sh", "-c", `
		echo stdout >&1
		echo stderr >&2
		echo output > output.txt
		sleep infinity
	`}}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))

	require.True(
		t, status.IsDeadlineExceededError(res.Error),
		"expected DeadlineExceeded, but got: %s", res.Error)
	assert.Equal(
		t, "stdout\n", string(res.Stdout),
		"should get partial stdout if the exec times out")
	assert.Equal(
		t, "stderr\n", string(res.Stderr),
		"should get partial stderr if the exec times out")
	out := testfs.ReadFileAsString(t, workDir, "output.txt")
	assert.Equal(
		t, "output\n", out,
		"should get partial output files even if the exec times out")
}

func TestFirecrackerExec_Timeout_DebugOutputIsAvailable(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{
		Command: &repb.Command{
			OutputPaths: []string{"output.txt"},
		},
	}, opts)
	require.NoError(t, err)
	err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.NoError(t, err)
	err = c.Create(ctx, opts.ActionWorkingDirectory)
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(context.Background())
		require.NoError(t, err)
	})

	cmd := &repb.Command{Arguments: []string{"sh", "-c", `
		echo output > output.txt
		echo stdout >&1
		# Wait a little bit for stdout to be flushed.
		sleep 1

		# Send a message on stderr to let the test know we're done.
		echo stderr >&2

		sleep infinity
	`}}

	stderrReader, stderrWriter := io.Pipe()
	// Use an exec context that is canceled as soon as we get a message on
	// stderr, simulating a timeout.
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		defer cancel()
		expectedStderr := "stderr\n"
		b := make([]byte, len(expectedStderr))
		_, err := io.ReadFull(stderrReader, b)
		require.NoError(t, err)
		require.Equal(t, expectedStderr, string(b))
	}()

	res := c.Exec(ctx, cmd, &interfaces.Stdio{
		// Write stderr to the pipe but buffer stdout in the result as usual.
		Stderr: stderrWriter,
	})

	require.True(
		t, status.IsCanceledError(res.Error),
		"expected Canceled, but got: %s", res.Error)
	assert.Equal(
		t, "stdout\n", string(res.Stdout),
		"should get partial stdout if the exec times out")
	out := testfs.ReadFileAsString(t, workDir, "output.txt")
	assert.Equal(
		t, "output\n", out,
		"should get partial output files even if the exec times out")
}

func TestFirecrackerLargeResult(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         2500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb: 100,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	require.NoError(t, err)
	const stdoutSize = 10_000_000
	cmd := &repb.Command{Arguments: []string{"sh", "-c", fmt.Sprintf(`yes | head -c %d`, stdoutSize)}}
	res := c.Run(ctx, cmd, workDir, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))

	require.NoError(t, res.Error)
	assert.Equal(t, string(res.Stderr), "")
	assert.Len(t, res.Stdout, stdoutSize)
}

func TestMergeDiffSnapshot(t *testing.T) {
	for _, cow := range []bool{false, true} {
		t.Run(fmt.Sprintf("COW=%v", cow), func(t *testing.T) {
			testMergeDiffSnapshot(t, cow)
		})
	}
}

func testMergeDiffSnapshot(t *testing.T, cow bool) {
	tmp := testfs.MakeTempDir(t)
	for i := range 100 {
		copy_on_write.ResetMmmapedBytesMetricForTest()

		ctx := context.Background()
		snapSize := 1e6 + rand.Int63n(1e6)
		// Make a buffer to keep track of our expected bytes.
		b := make([]byte, snapSize)
		// Create a base snapshot with some random data pages.
		// Regions which are not written are holes, in order to test that
		// we handle holes in the base snapshot properly.
		basePath := filepath.Join(tmp, fmt.Sprintf("%d.base", i))
		{
			bf, err := os.Create(basePath)
			require.NoError(t, err)
			err = bf.Truncate(snapSize)
			require.NoError(t, err)
			writeRandomPages(t, bf, rand.Intn(100), b)
			err = bf.Close()
			require.NoError(t, err)
		}

		// Sanity check: base snapshot file contents should match our expected
		// buffer contents.
		baseBytes, err := os.ReadFile(basePath)
		require.NoError(t, err)
		if !bytes.Equal(baseBytes, b) {
			assert.FailNowf(t, "Base file bytes are not equal to expected bytes", "")
		}

		// Write some random diffs to the diff snapshot.
		// Regions which are not written are holes, in order to test that
		// we handle holes in the diff snapshot properly.
		diffPath := filepath.Join(tmp, fmt.Sprintf("%d.diff", i))
		{
			df, err := os.Create(diffPath)
			require.NoError(t, err)
			err = df.Truncate(snapSize)
			require.NoError(t, err)
			writeRandomPages(t, df, rand.Intn(100), b)
			err = df.Close()
			require.NoError(t, err)
		}
		var store *copy_on_write.COWStore
		cowDirName := fmt.Sprintf("cow-%d", i)
		if cow {
			env := getTestEnv(ctx, t, envOpts{})
			dataDir := testfs.MakeDirAll(t, tmp, cowDirName)
			c, err := copy_on_write.ConvertFileToCOW(ctx, env, basePath, 4096*16, dataDir, "", false /*=remoteEnabled*/, snaputil.ConvertToCOWConcurrency)
			require.NoError(t, err)
			store = c
		}
		err = firecracker.MergeDiffSnapshot(ctx, basePath, store, diffPath, 4 /*=concurrency*/, 4096 /*=bufSize*/)
		require.NoError(t, err)

		var merged []byte
		if cow {
			// All bytes should have been unmapped afterwards, even though
			// we haven't closed the COWStore yet.
			mmappedBytes := testmetrics.GaugeValueForLabels(
				t, metrics.COWSnapshotMemoryMappedBytes,
				prometheus.Labels{metrics.FileName: cowDirName})
			require.Equal(t, float64(0), mmappedBytes)

			r, err := interfaces.StoreReader(store)
			require.NoError(t, err)
			merged, err = io.ReadAll(r)
			require.NoError(t, err)
			err = store.Close()
			require.NoError(t, err)
		} else {
			merged, err = os.ReadFile(basePath)
			require.NoError(t, err)
		}
		if !bytes.Equal(merged, b) {
			require.FailNowf(t, "Merged bytes not equal to expected bytes", "")
		}
	}
}

// Writes n random data pages to the given file. The data pages written are
// copied into expectedBuf at the same offsets.
func writeRandomPages(t *testing.T, f *os.File, n int, expectedBuf []byte) {
	const pageSize = 4096
	for range n {
		offset := rand.Intn(len(expectedBuf))
		// Round offset down to page-level resolution
		offset = (offset / pageSize) * pageSize
		// Write 1 page if possible, or the remainder of the file if we're at
		// the end
		length := min(pageSize, len(expectedBuf)-offset)
		for i := offset; i < offset+length; i++ {
			expectedBuf[i] = byte(rand.Intn(128))
		}
		_, err := f.WriteAt(expectedBuf[offset:offset+length], int64(offset))
		require.NoError(t, err)
	}
}

func TestFirecrackerExecScriptLoadedFromDisk(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	// Write an NOP script and exec it directly, to test a fork/exec that
	// depends on the NBD in order to complete.
	err := os.WriteFile(filepath.Join(workDir, "script.sh"), []byte("#!/usr/bin/env bash"), 0777)
	require.NoError(t, err)
	cmd := &repb.Command{Arguments: []string{"./script.sh"}}
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			// Important: NumCpus is 1 here to test that we can serve the NBD
			// request for the script, and execute the script, while only having
			// a single CPU core available (Go defaults GOMAXPROCS to this
			// value).
			NumCpus:           1,
			MemSizeMb:         500,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
			ScratchDiskSizeMb: 200,
		},
		ExecutorConfig: getExecutorConfig(t),
	}

	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	require.NoError(t, err)

	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	require.NoError(t, res.Error)
}

func TestFirecrackerHealthChecking(t *testing.T) {
	skipUnsupportedImage(t, imageWithDockerInstalled)
	// Set health check durations to be short so that this test doesn't take a
	// long time.
	flags.Set(t, "executor.firecracker_health_check_interval", 1*time.Second)
	flags.Set(t, "executor.firecracker_health_check_timeout", 2*time.Second)

	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	workDir := testfs.MakeTempDir(t)
	opts := firecracker.ContainerOpts{
		ContainerImage:         imageWithDockerInstalled,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           1,
			MemSizeMb:         250,
			ScratchDiskSizeMb: 50,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	require.NoError(t, err)
	err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.NoError(t, err)
	err = c.Create(ctx, workDir)
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})

	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			set -e
			# Wait a little bit so that we can collect stats
			sleep 0.5
			# Freeze vmexec server (SIGSTOP)
			ps aux | grep '\--vmexec' | grep -v grep | awk '{print $2}' | xargs kill -STOP
		`},
	}
	res := c.Exec(ctx, cmd, nil /*=stdio*/)
	require.True(t, status.IsUnavailableError(res.Error), "expected Unavailable err, got %s", res.Error)
	require.GreaterOrEqual(t, res.UsageStats.GetPeakMemoryBytes(), int64(0))
	// The dial duration should be recorded even though the exec failed.
	require.Greater(t, res.VMMetrics.GetVmExecDialDurationUsec(), int64(0))
}

func TestFirecrackerStressIO(t *testing.T) {
	skipUnsupportedImage(t, imageWithDockerInstalled)
	// TODO: make these configurable via flags

	// High-level orchestration options
	const (
		// Total number of runs
		runs = 10
		// Max number of VMs to run concurrently
		concurrency = 1
	)
	// Per-exec options
	const (
		// Number of files to write per run.
		// After writing all files, they will all be read back.
		// Between read/write phases, the FS is synced and the page cache is
		// dropped.
		// If set to 0, each task does nothing (basically: sh -c '').
		// If set to < 0, skips Exec entirely and just does pause/unpause.
		ops = 100
		// File size of each file written, in bytes.
		fileSize = 10 * 1024
		// Whether to execute each run inside a docker container in the VM.
		// Requires dockerd.
		dockerize = false
	)
	// VM lifecycle options
	const (
		// Max number of times a single VM can be used before it is removed
		maxRunsPerVM = 1
	)
	// VM configuration
	const (
		cpus      = 4
		memoryMB  = 800
		scratchMB = 800
		dockerd   = false
	)
	networkMode := fcpb.NetworkMode_NETWORK_MODE_OFF

	if dockerize && (!dockerd || networkMode == fcpb.NetworkMode_NETWORK_MODE_OFF) {
		require.FailNow(t, "dockerize option requires dockerd and networking")
	}

	ctx := context.Background()
	te := getTestEnv(ctx, t, envOpts{})
	cfg := getExecutorConfig(t)

	// Create a little test setup that's like a simpler version of the runner
	// pool.
	type VM struct {
		Instance *firecracker.FirecrackerContainer
		Runs     int
	}
	pool := make(chan *VM, runs)
	get := func() (*VM, error) {
		select {
		case vm := <-pool:
			if err := vm.Instance.Unpause(ctx); err != nil {
				_ = vm.Instance.Remove(context.Background())
				return nil, err
			}
			return vm, nil
		default:
		}
		workDir := testfs.MakeTempDir(t)
		opts := firecracker.ContainerOpts{
			ContainerImage:         imageWithDockerInstalled,
			ActionWorkingDirectory: workDir,
			ExecutorConfig:         cfg,
			VMConfiguration: &fcpb.VMConfiguration{
				NumCpus:           cpus,
				MemSizeMb:         memoryMB,
				ScratchDiskSizeMb: scratchMB,
				InitDockerd:       dockerd,
				NetworkMode:       networkMode,
			},
		}
		c, err := firecracker.NewContainer(ctx, te, &repb.ExecutionTask{}, opts)
		if err != nil {
			return nil, err
		}
		if err := c.PullImage(ctx, oci.Credentials{}); err != nil {
			return nil, err
		}
		if err := c.Create(ctx, opts.ActionWorkingDirectory); err != nil {
			return nil, err
		}
		return &VM{Instance: c}, nil
	}
	pause := func(vm *VM) error {
		if err := vm.Instance.Pause(ctx); err != nil {
			_ = vm.Instance.Remove(context.Background())
			assert.FailNowf(t, "pause failed", "%s", err)
			return err
		}

		vm.Runs++
		if vm.Runs < maxRunsPerVM {
			pool <- vm
		}
		return nil
	}

	script := `
		set -e

		OPS=` + fmt.Sprint(ops) + `
		if [ "$OPS" -eq 0 ]; then exit 0; fi

		SIZE=` + fmt.Sprint(fileSize) + `
		RUN_NUMBER=$(cat /root/run_number 2>/dev/null || echo 0)
		echo "Writing $OPS files..."
		for i in $(seq $OPS); do
			DIR=/root/$RUN_NUMBER
			if [ $(( i % 2 )) -eq 0 ]; then
				DIR=/workspace/$RUN_NUMBER
			fi
			mkdir -p "$DIR"
			yes | head -c "$SIZE" > "${DIR}/${i}".txt
		done
		# Flush to disk, then clear caches to read back from disk
		sync
		echo 3 > /proc/sys/vm/drop_caches
		echo "Reading back $OPS files..."
		for i in $(seq $OPS); do
			DIR=/root/$RUN_NUMBER
			if [ $(( i % 2 )) -eq 0 ]; then
				DIR=/workspace/$RUN_NUMBER
			fi
			cat "${DIR}/${i}".txt > /dev/null
		done
		echo $(( RUN_NUMBER + 1 )) > /root/run_number
	`
	cmd := &repb.Command{Arguments: []string{"/bin/sh", "-c", script}}
	if dockerize {
		cmd.Arguments = append([]string{
			"docker", "run", "--rm",
			"--privileged",
			"--net=host",
			"--volume=/root:/root",
			"--volume=/workspace:/workspace",
			busyboxImage,
		}, cmd.Arguments...)
	}
	eg, ctx := errgroup.WithContext(context.Background())
	eg.SetLimit(concurrency)
	for i := 1; i <= runs; i++ {
		eg.Go(func() (err error) {
			if t.Failed() {
				return nil
			}
			defer func() { assert.NoError(t, err) }()

			vm, err := get()
			if err != nil {
				return err
			}
			defer pause(vm)

			log.Infof("Run %d of %d, VM exec %d of %d", i, runs, vm.Runs+1, maxRunsPerVM)

			if ops < 0 {
				return nil
			}

			res := vm.Instance.Exec(ctx, cmd, nil)
			if res.Error != nil {
				return res.Error
			}
			if res.ExitCode != 0 {
				return fmt.Errorf("exit code %d; stderr: %s", res.ExitCode, string(res.Stderr))
			}
			return nil
		})
		if t.Failed() {
			break
		}
	}
	err := eg.Wait()
	assert.NoError(t, err)
}

func Benchmark_FullSnapshotPause(b *testing.B) {
	for _, memorySizeMb := range []int64{1000, 2000, 4000, 8000} {
		b.Run(fmt.Sprintf("memory_size_%d_mb", memorySizeMb), func(b *testing.B) {
			ctx := context.Background()
			env := getTestEnv(ctx, b, envOpts{})
			rootDir := testfs.MakeTempDir(b)
			cfg := getExecutorConfig(b)

			var containersToCleanup []*firecracker.FirecrackerContainer
			b.Cleanup(func() {
				for _, vm := range containersToCleanup {
					err := vm.Remove(ctx)
					assert.NoError(b, err)
				}
			})

			opts := firecracker.ContainerOpts{
				ContainerImage: ubuntuImage,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:            2,
					MemSizeMb:          memorySizeMb,
					NetworkMode:        fcpb.NetworkMode_NETWORK_MODE_OFF,
					ScratchDiskSizeMb:  500,
					GuestKernelVersion: cfg.DefaultGuestKernelVersion,
					FirecrackerVersion: cfg.FirecrackerVersion,
					GuestApiVersion:    cfg.GuestAPIVersion,
				},
				ExecutorConfig: cfg,
			}

			// Don't try to write the full memory size of the VM, or it will OOM.
			mbToWrite := int(.8 * float64(memorySizeMb))
			cmd := &repb.Command{
				// Mount a RAM-based filesystem to /tmp/randomdata to simulate memory usage.
				Arguments: []string{"sh", "-c", `
mkdir /tmp/randomdata && mount -t tmpfs -o size=` + strconv.Itoa(mbToWrite) + `M tmpfs /tmp/randomdata
dd if=/dev/urandom of=/tmp/randomdata/data bs=1M count=` + strconv.Itoa(mbToWrite) + `
free -h
		`},
			}

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				task := &repb.ExecutionTask{
					Command: &repb.Command{
						Platform: &repb.Platform{Properties: []*repb.Platform_Property{
							{Name: "recycle-runner", Value: "true"},
							// This is testing full snapshot generation, so ensure there's no snapshot sharing between runs.
							{Name: "salt", Value: fmt.Sprintf("%d_%d", memorySizeMb, i)},
						}},
						Arguments: []string{"./buildbuddy_ci_runner"},
					},
				}

				workDir := testfs.MakeDirAll(b, rootDir, fmt.Sprintf("work%d", i))
				opts.ActionWorkingDirectory = workDir
				c, err := firecracker.NewContainer(ctx, env, task, opts)
				require.NoError(b, err)
				containersToCleanup = append(containersToCleanup, c)

				err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
				require.NoError(b, err)
				err = c.Create(ctx, opts.ActionWorkingDirectory)
				require.NoError(b, err)
				res := c.Exec(ctx, cmd, nil /*=stdio*/)
				require.NoError(b, res.Error)

				b.StartTimer()
				err = c.Pause(ctx)
				b.StopTimer()
				require.NoError(b, err)
			}
		})
	}
}

func Benchmark_DiffSnapshotPause(b *testing.B) {
	// Disable remote snapshot sharing to make caching a bit faster.
	flags.Set(b, "executor.enable_remote_snapshot_sharing", false)

	for _, memorySizeMb := range []int64{1000, 2000, 4000, 8000} {
		b.Run(fmt.Sprintf("memory_size_%d_mb", memorySizeMb), func(b *testing.B) {
			ctx := context.Background()
			env := getTestEnv(ctx, b, envOpts{})
			cfg := getExecutorConfig(b)
			rootDir := testfs.MakeTempDir(b)
			workDir := testfs.MakeDirAll(b, rootDir, "work")

			opts := firecracker.ContainerOpts{
				ActionWorkingDirectory: workDir,
				ContainerImage:         ubuntuImage,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:            2,
					MemSizeMb:          memorySizeMb,
					NetworkMode:        fcpb.NetworkMode_NETWORK_MODE_OFF,
					ScratchDiskSizeMb:  500,
					GuestKernelVersion: cfg.DefaultGuestKernelVersion,
					FirecrackerVersion: cfg.FirecrackerVersion,
					GuestApiVersion:    cfg.GuestAPIVersion,
				},
				ExecutorConfig: cfg,
			}
			task := &repb.ExecutionTask{
				Command: &repb.Command{
					Platform: &repb.Platform{Properties: []*repb.Platform_Property{
						{Name: "recycle-runner", Value: "true"},
						{Name: platform.MinTimeBetweenSnapshotWritesPropertyName, Value: "0s"},
						{Name: platform.SnapshotSavePolicyPropertyName, Value: platform.AlwaysSaveSnapshot},
					}},
					Arguments: []string{"./buildbuddy_ci_runner"},
				},
			}

			// Don't try to write the full memory size of the VM, or it will OOM.
			mbToWrite := int(.8 * float64(memorySizeMb))
			initialCmd := &repb.Command{
				// Mount a RAM-based filesystem to /tmp/randomdata. Later we'll write to it to simulate memory usage.
				Arguments: []string{"sh", "-c", `
mkdir /tmp/randomdata && mount -t tmpfs -o size=` + strconv.Itoa(mbToWrite) + `M tmpfs /tmp/randomdata
		`},
			}

			c, err := firecracker.NewContainer(ctx, env, task, opts)
			if err != nil {
				b.Fatal(err)
			}

			if err := container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher); err != nil {
				b.Fatalf("unable to pull image: %s", err)
			}

			if err := c.Create(ctx, opts.ActionWorkingDirectory); err != nil {
				b.Fatalf("unable to Create container: %s", err)
			}
			b.Cleanup(func() {
				if err := c.Remove(ctx); err != nil {
					b.Fatal(err)
				}
			})

			// Generate one full snapshot outside of the loop. Within the loop, it will always create a diff snapshot.
			res := c.Exec(ctx, initialCmd, nil /*=stdio*/)
			require.NoError(b, res.Error)
			err = c.Pause(ctx)
			require.NoError(b, err)

			cmdOnResumedRunner := &repb.Command{
				// Write to the RAM-based filesystem to simulate memory usage.
				Arguments: []string{"sh", "-c", `
dd if=/dev/urandom of=/tmp/randomdata/data bs=1M count=` + strconv.Itoa(mbToWrite) + `
free -h
		`},
			}

			b.ResetTimer()
			b.StopTimer()
			for i := 0; i < b.N; i++ {
				err = c.Unpause(ctx)
				require.NoError(b, err)
				res = c.Exec(ctx, cmdOnResumedRunner, nil /*=stdio*/)
				require.NoError(b, res.Error)
				b.StartTimer()
				err = c.Pause(ctx)
				b.StopTimer()
				require.NoError(b, err)
			}
		})
	}
}

func TestBazelBuild(t *testing.T) {
	skipUnsupportedImage(t, workflowsImage)
	if !*testBazelBuild {
		t.Skip()
	}

	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	cmd := &repb.Command{Arguments: []string{"bash", "-c", `
		cd ~
		git clone https://github.com/bazelbuild/rules_foreign_cc
		cd rules_foreign_cc
		bazelisk test //...
	`}}
	opts := firecracker.ContainerOpts{
		// The workflows image includes Bazelisk for the Bazel build below.
		ContainerImage:         workflowsImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:           6,
			MemSizeMb:         8000,
			NetworkMode:       fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
			ScratchDiskSizeMb: 20_000,
		},
		ExecutorConfig: getExecutorConfig(t),
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, opts)
	require.NoError(t, err)

	res := c.Run(ctx, cmd, opts.ActionWorkingDirectory, oci.Credentials{})
	require.NoError(t, c.Remove(context.Background()))
	require.NoError(t, res.Error)
}

func tree(label string) {
	fmt.Println("jailer root", label, ":")
	b, err := exec.Command("tree", "-A", "-C", "--inodes", "/tmp/buildbuddy-test-jailer-root", "-I", "executor").CombinedOutput()
	if err != nil {
		fmt.Println("error:", err)
	}
	fmt.Println(string(b))
}

// Returns a task that appends the message to a logfile, then prints the logfile so far
func appendToLog(message string) *repb.Command {
	return &repb.Command{
		Arguments: []string{"sh", "-c", `
				# Write to the scratchfs, which should be persisted in the snapshot
				cd /root
				# Clear the memory page cache to ensure the file is read from disk
				# NBD has unlocked immutable disk snapshots, which is what we
				# want to test here
				echo 3 > /proc/sys/vm/drop_caches
				echo ` + message + ` >> ./log
				cat ./log
			`},
	}
}

// Compares a CommandResult against an expected one, ignoring non-deterministic
// fields.
func assertCommandResult(t testing.TB, expected *interfaces.CommandResult, actual *interfaces.CommandResult) {
	{
		// Shallow copy
		a := *actual
		actual = &a
	}
	actual.UsageStats = nil
	actual.AuxiliaryLogs = nil
	actual.VMMetadata = nil
	actual.VMMetrics = nil
	assert.Equal(t, expected, actual)
}

func assertSharedVBDMount(t *testing.T, chroot string, erofsRoot bool) {
	t.Helper()
	mount := filepath.Join(chroot, "fuse")
	if erofsRoot {
		require.FileExists(t, filepath.Join(mount, "rootfs.erofs"))
		require.FileExists(t, filepath.Join(mount, "scratchfs.ext4"))
		_, err := os.Stat(filepath.Join(chroot, "rootfs.vbd"))
		require.ErrorIs(t, err, os.ErrNotExist)
	} else {
		require.FileExists(t, filepath.Join(mount, "rootfs.ext4"))
		target, err := os.Readlink(filepath.Join(chroot, "rootfs.vbd", "file"))
		require.NoError(t, err)
		require.Equal(t, filepath.Join("..", "fuse", "rootfs.ext4"), target)
		require.FileExists(t, filepath.Join(chroot, "rootfs.vbd", "file"))
	}
	_, err := os.Stat(filepath.Join(chroot, "scratchfs.vbd"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestFirecrackerGenericSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name        string
		experiments []string
		erofsRoot   bool
	}{
		{name: "default kernel"},
		{name: "6.18 kernel", experiments: []string{"upgrade-fc-guest-kernel"}},
		{name: "default kernel with EROFS root", erofsRoot: true},
		{name: "6.18 kernel with EROFS root", experiments: []string{"upgrade-fc-guest-kernel"}, erofsRoot: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testFirecrackerGenericSnapshot(t, tc.experiments, tc.erofsRoot)
		})
	}
}

func testFirecrackerGenericSnapshot(t *testing.T, experiments []string, erofsRoot bool) {
	ctx := context.Background()
	flags.Set(t, "executor.firecracker_generic_erofs_root", erofsRoot)
	format := diskimage.Ext4
	if erofsRoot {
		format = diskimage.Erofs
	}
	env := getTestEnv(ctx, t, envOpts{})
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1", "US2", "GR2"))
	env.SetAuthenticator(auth)
	ctx, err := auth.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	cfg := getExecutorConfig(t)
	cfg.JailerRoot = testfs.MakeTempSymlink(t, "/tmp", "fc-vbd-*", testfs.MakeTempDir(t))
	loader, err := snaploader.New(env)
	require.NoError(t, err)
	genericSnapshotCtx := snaploader.WithGenericSnapshotNamespace(context.Background(), env)
	vmConfig := func(cpus int64, mode fcpb.NetworkMode) *fcpb.VMConfiguration {
		return &fcpb.VMConfiguration{
			NumCpus: cpus, MemSizeMb: (cpus*2_500_000_000 + 2*mib - 1) / (2 * mib) * 2,
			ScratchDiskSizeMb: 100, NetworkMode: mode,
		}
	}
	for _, cpus := range []int64{1, 2, 4} {
		err := firecracker.BuildGenericSnapshot(ctx, env, experiments, firecracker.ContainerOpts{ExecutorConfig: cfg, VMConfiguration: vmConfig(cpus, fcpb.NetworkMode_NETWORK_MODE_LOCAL)})
		require.NoError(t, err)
	}
	task := &repb.ExecutionTask{
		InvocationId:   "generic-invocation",
		ExecutionId:    "generic-execution",
		ExecuteRequest: &repb.ExecuteRequest{InstanceName: "generic-instance", ActionDigest: &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 1}},
		Command:        &repb.Command{OutputFiles: []string{"output"}},
		Experiments:    experiments,
	}
	newContainer := func(t *testing.T, ctx context.Context, image, user string, cpus int64, mode fcpb.NetworkMode) *firecracker.FirecrackerContainer {
		opts := firecracker.ContainerOpts{ContainerImage: image, User: user, ExecutorConfig: cfg, VMConfiguration: vmConfig(cpus, mode), GenericSnapshot: true, GuestMemoryLimitBytes: 1 << 30}
		c, err := firecracker.NewContainer(ctx, env, task, opts)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, c.Remove(context.Background())) })
		return c
	}
	var bootIDsMu sync.Mutex
	bootIDs := map[string]bool{}
	run := func(t *testing.T, ctx context.Context, image, user string, cpus int64, mode fcpb.NetworkMode) *snaploader.Snapshot {
		workDir := testfs.MakeTempDir(t)
		require.NoError(t, os.WriteFile(filepath.Join(workDir, "input"), []byte("hello"), 0644))
		c := newContainer(t, ctx, image, user, cpus, mode)
		command := `test ! -e /tmp/root-marker; touch /tmp/root-marker; test ! -e stale; cp input output; touch stale; test -d /proc/self; test -c /dev/null; test -s /etc/hosts; cat /proc/sys/kernel/random/boot_id; /bin/true`
		if image == ubuntuImage {
			// If `unshare` is available in the image, then test creating a user namespace.
			// This could fail if we don't properly mount the rootfs.
			command += "; test -e /etc/lsb-release; unshare -Ur true"
			// File ownership comes from the image.
			command += `; test "$(stat -c %G /etc/shadow)" = shadow`
		} else {
			command += "; test ! -e /etc/lsb-release"
		}
		command += fmt.Sprintf("; test \"$(grep -c '^processor' /proc/cpuinfo)\" -eq %d", cpus)
		// Generic VMs always have a network interface.
		command += `; test -n "$(awk '$2 == "00000000"' /proc/net/route)"`
		command += `; test "$(cat /sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)/memory.max)" = 1073741824`
		if erofsRoot {
			// Root writes go to an overlay over the read-only image.
			command += `; test "$(awk '$2 == "/" {print $3}' /proc/mounts)" = overlay; touch /etc/written`
			// Room for the largest disk estimate a generic VM can get.
			command += fmt.Sprintf(`; test "$(df -kP / | awk 'NR == 2 {print $4}')" -ge %d`, tasksize.MaxEstimatedFreeDiskRecycleFalse/1024)
		}
		if user != "" {
			command = "id -u; touch /tmp/user-marker; /bin/true"
		}
		result := c.Run(ctx, &repb.Command{Arguments: []string{"sh", "-ec", command}, OutputFiles: []string{"output"}}, workDir, oci.Credentials{})
		require.NoError(t, result.Error, "%s", result.AuxiliaryLogs)
		require.Equal(t, 0, result.ExitCode, "%s", result.Stderr)
		assertSharedVBDMount(t, c.TestOnlyChroot(), erofsRoot)
		if user == "" {
			data, err := os.ReadFile(filepath.Join(workDir, "output"))
			require.NoError(t, err)
			assert.Equal(t, "hello", string(data))
			// The kernel generates boot_id on first read, so each VM restored
			// from the snapshot must get its own as long as nothing reads it
			// before the snapshot is taken.
			bootID := string(result.Stdout)
			require.Regexp(t, `^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\n$`, bootID)
			bootIDsMu.Lock()
			assert.False(t, bootIDs[bootID], "boot_id %q was reused", bootID)
			bootIDs[bootID] = true
			bootIDsMu.Unlock()
		} else {
			assert.Equal(t, "65534\n", string(result.Stdout))
		}
		snap, err := loader.GetSnapshot(genericSnapshotCtx, c.SnapshotKeySet(), &snaploader.GetSnapshotOptions{ReadPolicy: platform.ReadLocalSnapshotOnly})
		require.NoError(t, err)
		assert.Equal(t, snap.GetVMMetadata().GetSnapshotId(), result.VMMetadata.GetLastExecutedTask().GetSnapshotId())
		// Generic snapshots are shared across groups, so they must not identify the task that built them.
		lastTask := result.VMMetadata.GetLastExecutedTask()
		assert.Empty(t, lastTask.GetInvocationId())
		assert.Empty(t, lastTask.GetExecutionId())
		assert.Nil(t, lastTask.GetActionDigest())
		// Images are cached under the task's instance, not the generic snapshot's.
		_, err = snaploader.GetCachedContainerImage(ctx, loader, "generic-instance", image, format, false /*=remoteEnabled*/)
		assert.NoError(t, err)
		return snap
	}
	// Generic VMs with network=off use local networking.
	off := fcpb.NetworkMode_NETWORK_MODE_LOCAL
	var snapshots [2]*snaploader.Snapshot
	t.Run("concurrent", func(t *testing.T) {
		for i := range snapshots {
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				t.Parallel()
				snapshots[i] = run(t, ctx, busyboxImage, "", 1, off)
			})
		}
	})
	require.NotNil(t, snapshots[0])
	require.NotNil(t, snapshots[1])
	genericSnapshotID := snapshots[0].GetVMMetadata().GetSnapshotId()
	require.NotEmpty(t, genericSnapshotID)
	require.Equal(t, genericSnapshotID, snapshots[1].GetVMMetadata().GetSnapshotId())
	for _, image := range []string{ubuntuImage, busyboxImage} {
		t.Run(image, func(t *testing.T) {
			assert.Equal(t, genericSnapshotID, run(t, ctx, image, "", 1, off).GetVMMetadata().GetSnapshotId())
		})
	}
	t.Run("nonroot", func(t *testing.T) {
		assert.Equal(t, genericSnapshotID, run(t, ctx, ubuntuImage, "nobody", 1, off).GetVMMetadata().GetSnapshotId())
	})
	t.Run("external networking", func(t *testing.T) {
		assert.Equal(t, genericSnapshotID, run(t, ctx, busyboxImage, "", 1, fcpb.NetworkMode_NETWORK_MODE_EXTERNAL).GetVMMetadata().GetSnapshotId())
	})
	runDockerd := func(t *testing.T, cpus int64, expectSnapshot bool) {
		skipUnsupportedImage(t, imageWithDockerInstalled)
		dockerVMConfig := vmConfig(cpus, fcpb.NetworkMode_NETWORK_MODE_EXTERNAL)
		dockerVMConfig.InitDockerd = true
		opts := firecracker.ContainerOpts{
			ContainerImage:        imageWithDockerInstalled,
			ExecutorConfig:        cfg,
			VMConfiguration:       dockerVMConfig,
			GenericSnapshot:       true,
			GuestMemoryLimitBytes: 1 << 30,
		}
		c, err := firecracker.NewContainer(ctx, env, task, opts)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, c.Remove(context.Background())) })
		workDir := testfs.MakeTempDir(t)
		cmd := &repb.Command{
			Arguments: []string{"bash", "-c", `
				docker info 2>/dev/null | grep 'Storage Driver'
				docker run --rm ` + busyboxImage + ` echo hello
			`},
		}
		result := c.Run(ctx, cmd, workDir, oci.Credentials{})
		require.NoError(t, result.Error, "%s", result.AuxiliaryLogs)
		require.Equal(t, 0, result.ExitCode, "%s", result.Stderr)
		if expectSnapshot {
			assert.Equal(t, genericSnapshotID, result.VMMetadata.GetLastExecutedTask().GetSnapshotId())
		} else {
			assert.NotEqual(t, genericSnapshotID, result.VMMetadata.GetLastExecutedTask().GetSnapshotId())
		}
		assert.Regexp(t, `Storage Driver: (overlay2|overlayfs)`, string(result.Stdout))
		assert.Contains(t, string(result.Stdout), "hello")
	}
	t.Run("dockerd", func(t *testing.T) {
		runDockerd(t, 1, true)
	})
	t.Run("two CPUs", func(t *testing.T) {
		assert.NotEqual(t, genericSnapshotID, run(t, ctx, busyboxImage, "", 2, off).GetVMMetadata().GetSnapshotId())
	})
	t.Run("other group", func(t *testing.T) {
		otherCtx, err := auth.WithAuthenticatedUser(ctx, "US2")
		require.NoError(t, err)
		assert.Equal(t, genericSnapshotID, run(t, otherCtx, busyboxImage, "", 1, off).GetVMMetadata().GetSnapshotId())
	})
	t.Run("memory limit", func(t *testing.T) {
		// The guest has about 2.3GB, but commands are limited to 1GiB.
		c := newContainer(t, ctx, busyboxImage, "", 1, off)
		require.NoError(t, c.Create(ctx, testfs.MakeTempDir(t)))
		command := "dd if=/dev/zero of=/dev/null bs=512M count=1 2>/dev/null; echo $?; dd if=/dev/zero of=/dev/null bs=1536M count=1 2>/dev/null; echo $?"
		result := c.Exec(ctx, &repb.Command{Arguments: []string{"sh", "-c", command}}, nil)
		require.NoError(t, result.Error, "%s", result.AuxiliaryLogs)
		assert.Equal(t, "0\n137\n", string(result.Stdout), "%s", result.Stderr)
		// The OOM kill happens inside the guest, so the VM keeps working.
		result = c.Exec(ctx, &repb.Command{Arguments: []string{"true"}}, nil)
		require.NoError(t, result.Error)
		require.Equal(t, 0, result.ExitCode)
	})
	t.Run("transparent huge pages", func(t *testing.T) {
		thp, err := os.ReadFile("/sys/kernel/mm/transparent_hugepage/enabled")
		require.NoError(t, err)
		if strings.Contains(string(thp), "[never]") {
			t.Skip("transparent huge pages are disabled on this host")
		}
		for _, enabled := range []bool{false, true} {
			flags.Set(t, "executor.firecracker_transparent_huge_pages", enabled)
			// 4 CPUs puts guest memory in two regions, around the MMIO gap.
			c := newContainer(t, ctx, busyboxImage, "", 4, off)
			require.NoError(t, c.Create(ctx, testfs.MakeTempDir(t)))
			pid := firecrackerPID(t)
			before := anonHugePagesKB(t, pid)
			result := c.Exec(ctx, &repb.Command{Arguments: []string{"sh", "-ec", "dd if=/dev/zero of=/dev/null bs=512M count=1; grep -c '^processor' /proc/cpuinfo"}}, nil)
			require.NoError(t, result.Error, "%s", result.AuxiliaryLogs)
			require.Equal(t, 0, result.ExitCode, "%s", result.Stderr)
			assert.Equal(t, "4\n", string(result.Stdout))
			if enabled {
				assert.Greater(t, anonHugePagesKB(t, pid), before)
			} else {
				assert.Equal(t, before, anonHugePagesKB(t, pid))
			}
			require.NoError(t, c.Remove(ctx))
		}
	})
	t.Run("pooled", func(t *testing.T) {
		flags.Set(t, "executor.firecracker_generic_vm_pool_max_size", 1)
		// The executor starts the pool without task credentials.
		restores := func() uint64 {
			m := &dto.Metric{}
			require.NoError(t, metrics.FirecrackerGenericVMPoolRestoreDurationUsec.Write(m))
			return m.GetHistogram().GetSampleCount()
		}
		restoresBefore := restores()
		poolOpts := firecracker.ContainerOpts{ExecutorConfig: cfg, VMConfiguration: vmConfig(1, off)}
		t.Cleanup(firecracker.StartGenericVMPool(context.Background(), env, experiments, poolOpts))
		hits := func() float64 {
			return testmetrics.CounterValueForLabels(t, metrics.FirecrackerGenericVMPoolTakes, prometheus.Labels{metrics.CacheHitMissStatus: metrics.HitStatusLabel})
		}
		t.Run("lease", func(t *testing.T) {
			require.Eventually(t, func() bool { return restores() > restoresBefore }, 30*time.Second, 10*time.Millisecond)
			leaser := env.GetCPULeaser().(*cpuset.CPULeaser)
			require.Eventually(t, func() bool { return len(leaser.TestOnlyGetOpenLeases()) == 0 }, 30*time.Second, 10*time.Millisecond, "idle VM must not hold a lease")
			hitsBefore := hits()
			c := newContainer(t, ctx, busyboxImage, "", 1, off)
			require.NoError(t, c.Create(ctx, testfs.MakeTempDir(t)))
			require.Equal(t, hitsBefore+1, hits())
			require.NotEmpty(t, leaser.TestOnlyGetOpenLeases(), "adoption must lease CPUs")
			assertSharedVBDMount(t, c.TestOnlyChroot(), erofsRoot)
			require.NoError(t, c.Remove(ctx))
			// Refilling the pool may hold a lease until its restore finishes.
			require.Eventually(t, func() bool { return len(leaser.TestOnlyGetOpenLeases()) == 0 }, 30*time.Second, 10*time.Millisecond, "removal must release the adopted lease")
		})
		for _, tc := range []struct {
			name, check string
			mode        fcpb.NetworkMode
			drain       bool
		}{
			{name: "external", mode: fcpb.NetworkMode_NETWORK_MODE_EXTERNAL, check: "ping -c1 -W5 8.8.8.8"},
			{name: "off", mode: off, check: "! ping -c1 -W1 8.8.8.8"},
			{name: "drained", mode: off, drain: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if tc.drain {
					// A rebuild restarts the pool, which drains the existing one.
					firecracker.StartGenericVMPool(context.Background(), env, experiments, poolOpts)
				}
				createCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				hitsBefore := hits()
				var c *firecracker.FirecrackerContainer
				for start := time.Now(); ; time.Sleep(100 * time.Millisecond) {
					c = newContainer(t, createCtx, busyboxImage, "", 1, tc.mode)
					snapshotID := c.SnapshotID()
					require.NoError(t, c.Create(createCtx, testfs.MakeTempDir(t)))
					if c.SnapshotID() != snapshotID {
						break
					}
					require.Less(t, time.Since(start), 30*time.Second, "no task adopted a pooled VM")
				}
				require.Equal(t, hitsBefore+1, hits())
				// Task cancellation must not cancel the VM's lazy image reads.
				cancel()
				command := `test -e /etc/hostname; test "$(grep -c '^processor' /proc/cpuinfo)" -eq 1; test "$(cat /sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)/memory.max)" = 1073741824`
				if tc.check != "" {
					command += "; " + tc.check
				}
				result := c.Exec(ctx, &repb.Command{Arguments: []string{"sh", "-ec", command}}, nil)
				require.NoError(t, result.Error, "%s", result.AuxiliaryLogs)
				require.Equal(t, 0, result.ExitCode, "%s", result.Stderr)
			})
		}
	})
	// Without a usable snapshot, generic VMs boot from scratch.
	runFromScratch := func(t *testing.T, cpus int64) {
		c := newContainer(t, ctx, busyboxImage, "", cpus, off)
		result := c.Run(ctx, &repb.Command{Arguments: []string{"sh", "-ec", "test -e /etc/hostname"}}, testfs.MakeTempDir(t), oci.Credentials{})
		require.NoError(t, result.Error, "%s", result.AuxiliaryLogs)
		require.Equal(t, 0, result.ExitCode, "%s", result.Stderr)
		assert.NotEqual(t, genericSnapshotID, result.VMMetadata.GetLastExecutedTask().GetSnapshotId())
	}
	t.Run("not built", func(t *testing.T) {
		runFromScratch(t, 3)
	})
	t.Run("dockerd from scratch", func(t *testing.T) {
		runDockerd(t, 3, false)
	})
	t.Run("evicted memory", func(t *testing.T) {
		var memory *fcpb.ChunkedFile
		for _, f := range snapshots[0].GetChunkedFiles() {
			if f.GetName() == snaputil.MemoryFileName {
				memory = f
			}
		}
		require.NotNil(t, memory)
		require.NotEmpty(t, memory.GetChunks())
		require.True(t, env.GetFileCache().DeleteFile(genericSnapshotCtx, &repb.FileNode{Digest: memory.GetChunks()[0].GetDigest()}))
		runFromScratch(t, 1)
	})
}

// firecrackerPID returns the PID of the only firecracker process started by
// this test process.
func firecrackerPID(t *testing.T) int {
	entries, err := os.ReadDir("/proc")
	require.NoError(t, err)
	var pids []int
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		// The stat fields after comm start with the state and the parent PID.
		stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil || !bytes.HasPrefix(stat, fmt.Appendf(nil, "%d (firecracker) ", pid)) {
			continue
		}
		if fields := strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:])); len(fields) > 1 && fields[0] != "Z" && fields[1] == strconv.Itoa(os.Getpid()) {
			pids = append(pids, pid)
		}
	}
	require.Len(t, pids, 1)
	return pids[0]
}

func anonHugePagesKB(t *testing.T, pid int) int64 {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/smaps_rollup", pid))
	require.NoError(t, err)
	m := regexp.MustCompile(`(?m)^AnonHugePages:\s+(\d+) kB$`).FindSubmatch(b)
	require.NotNil(t, m)
	kb, err := strconv.ParseInt(string(m[1]), 10, 64)
	require.NoError(t, err)
	return kb
}

func BenchmarkFirecrackerGenericSnapshot(b *testing.B) {
	ctx := context.Background()
	env := getTestEnv(ctx, b, envOpts{})
	env.SetAuthenticator(testauth.NewTestAuthenticator(b, testauth.TestUsers("US1", "GR1")))
	ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(ctx, "US1")
	require.NoError(b, err)
	cfg := getExecutorConfig(b)
	vmConfig := &fcpb.VMConfiguration{NumCpus: 1, MemSizeMb: 2386, ScratchDiskSizeMb: 100, NetworkMode: fcpb.NetworkMode_NETWORK_MODE_LOCAL}
	require.NoError(b, firecracker.BuildGenericSnapshot(ctx, env, nil /*=experiments*/, firecracker.ContainerOpts{ExecutorConfig: cfg, VMConfiguration: vmConfig}))
	for _, tc := range []struct {
		name    string
		command []string
	}{
		{"true", []string{"/bin/true"}},
		// Allocates and fills 1GiB, which touches that much guest memory.
		{"touch_1GiB", []string{"dd", "if=/dev/zero", "of=/dev/null", "bs=1G", "count=1"}},
	} {
		for _, v := range []struct{ generic, pool bool }{{false, false}, {true, false}, {true, true}} {
			generic := v.generic
			b.Run(fmt.Sprintf("command=%s/generic=%t/pool=%t", tc.name, v.generic, v.pool), func(b *testing.B) {
				if v.pool {
					flags.Set(b, "executor.firecracker_generic_vm_pool_max_size", 2)
					b.Cleanup(firecracker.StartGenericVMPool(ctx, env, nil /*=experiments*/, firecracker.ContainerOpts{ExecutorConfig: cfg, VMConfiguration: vmConfig}))
				}
				var createTime, execTime time.Duration
				run := func() {
					b.StopTimer()
					workDir := testfs.MakeTempDir(b)
					c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, firecracker.ContainerOpts{
						ContainerImage: busyboxImage, ExecutorConfig: cfg,
						VMConfiguration: vmConfig, GenericSnapshot: generic,
					})
					require.NoError(b, err)
					require.NoError(b, container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, busyboxImage, false))
					b.StartTimer()
					start := time.Now()
					err = c.Create(ctx, workDir)
					created := time.Now()
					if err != nil {
						c.Remove(ctx)
						b.Fatal(err)
					}
					result := c.Exec(ctx, &repb.Command{Arguments: tc.command}, nil)
					done := time.Now()
					b.StopTimer()
					createTime += created.Sub(start)
					execTime += done.Sub(created)
					require.NoError(b, c.Remove(ctx))
					require.NoError(b, result.Error)
					require.Equal(b, 0, result.ExitCode)
					b.StartTimer()
				}
				run() // warmup
				createTime, execTime = 0, 0
				for b.Loop() {
					run()
				}
				b.ReportMetric(float64(createTime.Microseconds())/float64(b.N), "create-us/op")
				b.ReportMetric(float64(execTime.Microseconds())/float64(b.N), "exec-us/op")
			})
		}
	}
}

// Includes VM creation, execution, and teardown. Setup and cache warmup are untimed.
func BenchmarkFirecrackerGenericSnapshotPool(b *testing.B) {
	require.NoError(b, log.Configure())
	require.Positive(b, *genericPoolBenchmarkConcurrency)
	require.Positive(b, *genericPoolBenchmarkSize)
	flags.Set(b, "executor.firecracker_generic_vm_pool_max_size", *genericPoolBenchmarkSize)
	ctx := context.Background()
	env := getTestEnv(ctx, b, envOpts{})
	auth := testauth.NewTestAuthenticator(b, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(auth)
	ctx, err := auth.WithAuthenticatedUser(ctx, "US1")
	require.NoError(b, err)
	cfg := getExecutorConfig(b)
	opts := firecracker.ContainerOpts{
		ExecutorConfig: cfg, GenericSnapshot: true,
		VMConfiguration: &fcpb.VMConfiguration{NumCpus: 1, MemSizeMb: 2386, ScratchDiskSizeMb: 100, NetworkMode: fcpb.NetworkMode_NETWORK_MODE_LOCAL},
	}
	require.NoError(b, firecracker.BuildGenericSnapshot(ctx, env, nil, opts))
	command := &repb.Command{Arguments: []string{"/bin/true"}}
	task := &repb.ExecutionTask{Command: command}
	root := testfs.MakeTempDir(b)
	run := func() (bool, error) {
		dir, err := os.MkdirTemp(root, "action-")
		if err != nil {
			return false, err
		}
		defer os.RemoveAll(dir)
		taskOpts := opts
		taskOpts.ContainerImage = busyboxImage
		c, err := firecracker.NewContainer(ctx, env, task, taskOpts)
		if err != nil {
			return false, err
		}
		defer c.Remove(context.Background())
		id := c.SnapshotID()
		result := c.Run(ctx, command, dir, oci.Credentials{})
		if result.Error != nil {
			return false, result.Error
		}
		if result.ExitCode != 0 {
			return false, fmt.Errorf("command exited %d: %s", result.ExitCode, result.Stderr)
		}
		return id != c.SnapshotID(), nil
	}
	_, err = run() // Cache the image before starting the pool.
	require.NoError(b, err)
	stopPool := firecracker.StartGenericVMPool(context.Background(), env, nil, opts)
	defer stopPool()
	// Ensure at least one ready VM has actually been adopted before measuring.
	for start := time.Now(); ; time.Sleep(10 * time.Millisecond) {
		hit, err := run()
		require.NoError(b, err)
		if hit {
			break
		}
		require.Less(b, time.Since(start), 30*time.Second, "pool did not become ready")
	}
	counter := func(status string) float64 {
		return testmetrics.CounterValueForLabels(b, metrics.FirecrackerGenericVMPoolTakes, prometheus.Labels{metrics.CacheHitMissStatus: status})
	}
	hits, misses := counter(metrics.HitStatusLabel), counter(metrics.MissStatusLabel)
	latencies := make([]time.Duration, b.N)
	var next atomic.Int64
	var eg errgroup.Group
	b.ResetTimer()
	start := time.Now()
	for range min(*genericPoolBenchmarkConcurrency, b.N) {
		eg.Go(func() error {
			for {
				i := int(next.Add(1)) - 1
				if i >= b.N {
					return nil
				}
				start := time.Now()
				if _, err := run(); err != nil {
					return err
				}
				latencies[i] = time.Since(start)
			}
		})
	}
	err = eg.Wait()
	elapsed := time.Since(start)
	b.StopTimer()
	require.NoError(b, err)
	var total time.Duration
	for _, d := range latencies {
		total += d
	}
	slices.Sort(latencies)
	b.ReportMetric(float64(b.N)/elapsed.Seconds(), "actions/s")
	b.ReportMetric(float64(total.Microseconds())/float64(b.N)/1000, "mean-ms")
	b.ReportMetric(float64(latencies[(b.N*95+99)/100-1].Microseconds())/1000, "p95-ms")
	b.ReportMetric(float64(latencies[(b.N*99+99)/100-1].Microseconds())/1000, "p99-ms")
	b.ReportMetric(float64(latencies[b.N-1].Microseconds())/1000, "max-ms")
	b.ReportMetric(counter("hit")-hits, "pool-hits")
	b.ReportMetric(counter("miss")-misses, "pool-misses")
}

// Runs commands that leave dirty data in and outside the workspace, which the
// guest flushes after each command.
func BenchmarkFirecrackerExecSync(b *testing.B) {
	ctx := context.Background()
	env := getTestEnv(ctx, b, envOpts{})
	cfg := getExecutorConfig(b)
	for _, tc := range []struct {
		name   string
		script string
	}{
		{"true", "true"},
		{"write_workspace_64MiB", "dd if=/dev/zero of=out bs=1M count=64 2>/dev/null"},
		{"write_rootfs_256MiB", "dd if=/dev/zero of=/root/cache bs=1M count=256 2>/dev/null && echo x > out"},
	} {
		b.Run("command="+tc.name, func(b *testing.B) {
			workDir := testfs.MakeTempDir(b)
			c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{}, firecracker.ContainerOpts{
				ContainerImage: busyboxImage, ExecutorConfig: cfg, ActionWorkingDirectory: workDir,
				VMConfiguration: &fcpb.VMConfiguration{NumCpus: 2, MemSizeMb: 2048, ScratchDiskSizeMb: 1000, NetworkMode: fcpb.NetworkMode_NETWORK_MODE_OFF},
			})
			require.NoError(b, err)
			require.NoError(b, container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, busyboxImage, false))
			require.NoError(b, c.Create(ctx, workDir))
			b.Cleanup(func() { assert.NoError(b, c.Remove(ctx)) })
			cmd := &repb.Command{Arguments: []string{"sh", "-c", tc.script}}
			run := func() {
				res := c.Exec(ctx, cmd, nil)
				require.NoError(b, res.Error)
				require.Equal(b, 0, res.ExitCode, string(res.Stderr))
			}
			run() // warmup
			for b.Loop() {
				run()
			}
		})
	}
}

// setExecutorSize sets the CPU and memory that the executor can allocate.
func setExecutorSize(t *testing.T, milliCPU, memoryBytes int64) {
	// Registered first so that it runs after the flags are restored.
	t.Cleanup(func() { require.NoError(t, resources.Configure(true /*=snapshotSharingEnabled*/)) })
	flags.Set(t, "executor.millicpu", milliCPU)
	flags.Set(t, "executor.memory_bytes", memoryBytes)
	require.NoError(t, resources.Configure(false /*=snapshotSharingEnabled*/))
}

func TestGenericSnapshotShape(t *testing.T) {
	require.Nil(t, firecracker.GenericSnapshotShape(nil))
	// The shape's memory is 2.5GB per CPU, rounded up to a multiple of 2 MiB.
	wantMemoryMiB := map[int64]int64{1: 2386, 2: 4770, 3: 7154, 8: 19074, 10: 23842, 16: 38148}
	for _, tc := range []struct{ executorCPU, executorMemory, cpu, memory, wantCPU int64 }{
		{64000, 64e9, 250, 200_000_000, 1}, {64000, 64e9, 1000, 2_500_000_000, 1},
		{64000, 64e9, 1001, 200_000_000, 2}, {64000, 64e9, 1000, 2386*mib + 1, 2},
		{64000, 64e9, 8001, 200_000_000, 10}, {64000, 64e9, 1000, 19074*mib + 1, 10},
		{64000, 64e9, 14001, 200_000_000, 16}, {64000, 64e9, 16000, 40_000_000_000, 16},
		{64000, 64e9, 16001, 200_000_000, 0}, {64000, 64e9, 1000, 38148*mib + 1, 0},
		// Shapes larger than the executor aren't used.
		{8000, 64e9, 7001, 200_000_000, 8}, {8000, 64e9, 8001, 200_000_000, 0},
		{64000, 10e9, 2001, 200_000_000, 3}, {64000, 10e9, 3001, 200_000_000, 0},
	} {
		t.Run(fmt.Sprintf("executor=%d,%d/cpu=%d/memory=%d", tc.executorCPU, tc.executorMemory, tc.cpu, tc.memory), func(t *testing.T) {
			setExecutorSize(t, tc.executorCPU, tc.executorMemory)
			input := &scpb.TaskSize{EstimatedMilliCpu: tc.cpu, EstimatedMemoryBytes: tc.memory, EstimatedFreeDiskBytes: 1234}
			original := input.CloneVT()
			got := firecracker.GenericSnapshotShape(input)
			if tc.wantCPU == 0 {
				require.Nil(t, got)
				return
			}
			assert.Equal(t, tc.wantCPU*1000, got.GetEstimatedMilliCpu())
			assert.Equal(t, wantMemoryMiB[tc.wantCPU]*mib, got.GetEstimatedMemoryBytes())
			assert.Equal(t, int64(1234), got.GetEstimatedFreeDiskBytes())
			assert.Empty(t, cmp.Diff(original, input, protocmp.Transform()))
		})
	}
}

func TestFirecrackerGenericSnapshotRebuild(t *testing.T) {
	ctx := context.Background()
	flags.Set(t, "executor.firecracker_enable_generic_snapshots", true)
	// Only build the 1 CPU shape.
	setExecutorSize(t, 1000, 64e9)
	env := getTestEnv(ctx, t, envOpts{})
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(auth)
	ctx, err := auth.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	root := executorRootDir(t)
	p, err := firecracker.NewProvider(ctx, env, filepath.Join(root, "build"), filepath.Join(root, "cache"), "")
	require.NoError(t, err)

	task := &repb.ExecutionTask{Command: &repb.Command{Platform: &repb.Platform{Properties: []*repb.Platform_Property{
		{Name: platform.UseGenericSnapshotPropertyName, Value: "true"},
	}}}}
	props, err := platform.ParseProperties(task)
	require.NoError(t, err)
	props.ContainerImage = busyboxImage
	newContainer := func(t *testing.T) (*firecracker.FirecrackerContainer, error) {
		c, err := p.New(ctx, &container.Init{
			WorkDir: testfs.MakeTempDir(t),
			Task: &repb.ScheduledTask{ExecutionTask: task, SchedulingMetadata: &scpb.SchedulingMetadata{
				TaskSize: &scpb.TaskSize{EstimatedMilliCpu: 1000, EstimatedMemoryBytes: 1e9, EstimatedFreeDiskBytes: 1e8},
			}},
			Props: props,
		})
		if err != nil {
			return nil, err
		}
		t.Cleanup(func() { assert.NoError(t, c.Remove(context.Background())) })
		return c.(*firecracker.FirecrackerContainer), nil
	}
	snapshotHash := func(t *testing.T) string {
		c, err := newContainer(t)
		require.NoError(t, err)
		return c.SnapshotKeySet().GetWriteKey().GetConfigurationHash()
	}

	c, err := newContainer(t)
	require.NoError(t, err)
	genericHash := c.SnapshotKeySet().GetWriteKey().GetConfigurationHash()
	loader, err := snaploader.New(env)
	require.NoError(t, err)
	genericSnapshotCtx := snaploader.WithGenericSnapshotNamespace(context.Background(), env)
	snap, err := loader.GetSnapshot(genericSnapshotCtx, c.SnapshotKeySet(), &snaploader.GetSnapshotOptions{ReadPolicy: platform.ReadLocalSnapshotOnly})
	require.NoError(t, err)
	chunks := snap.GetChunkedFiles()[0].GetChunks()
	require.True(t, env.GetFileCache().DeleteFile(genericSnapshotCtx, &repb.FileNode{Digest: chunks[0].GetDigest()}))

	// The first task finds the snapshot evicted and boots from scratch.
	result := c.Run(ctx, &repb.Command{Arguments: []string{"true"}}, testfs.MakeTempDir(t), oci.Credentials{})
	require.NoError(t, result.Error, "%s", result.AuxiliaryLogs)
	require.Equal(t, 0, result.ExitCode, "%s", result.Stderr)

	// Later tasks boot normally until the snapshot is rebuilt.
	assert.NotEqual(t, genericHash, snapshotHash(t))
	assert.Eventually(t, func() bool {
		c, err := newContainer(t)
		return err == nil && c.SnapshotKeySet().GetWriteKey().GetConfigurationHash() == genericHash
	}, time.Minute, 100*time.Millisecond)

	// Tasks on another kernel get their own snapshot.
	task.Experiments = []string{"upgrade-fc-guest-kernel"}
	assert.Eventually(t, func() bool {
		c, err := newContainer(t)
		if err != nil || c.SnapshotKeySet().GetWriteKey().GetConfigurationHash() == genericHash {
			return false
		}
		_, err = loader.GetSnapshot(genericSnapshotCtx, c.SnapshotKeySet(), &snaploader.GetSnapshotOptions{ReadPolicy: platform.ReadLocalSnapshotOnly})
		return err == nil
	}, time.Minute, 100*time.Millisecond)
}

func TestFirecrackerExec_CommandChangesInputs_CopiesOutputsAndLeavesInputsUnchanged(t *testing.T) {
	// The Go extractor reads the VEXT4 store directly instead of going through VBD.
	for _, useGoExtractor := range []bool{false, true} {
		t.Run(fmt.Sprintf("go_extractor=%t", useGoExtractor), func(t *testing.T) {
			flags.Set(t, "executor.use_go_ext4_extractor", useGoExtractor)
			ctx := context.Background()
			env := getTestEnv(ctx, t, envOpts{})
			env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
			workDir := testfs.MakeDirAll(t, testfs.MakeTempDir(t), "work")
			// large takes several blocks and ends in the middle of a block.
			large := strings.Repeat("0123456789abcdef", 3*4096/16) + "partial block"
			unchanged := strings.Repeat("unchanged\n", 1000)
			testfs.WriteAllFileContents(t, workDir, map[string]string{
				"in/large":     large,
				"in/unchanged": unchanged,
				"in/small":     "hello\n",
				"in/empty":     "",
			})
			// Input files are hard links to files in the file cache, so the same file
			// can be in the workspace at several paths.
			err := os.Link(filepath.Join(workDir, "in/large"), filepath.Join(workDir, "in/large-link"))
			require.NoError(t, err)
			err = os.Symlink("small", filepath.Join(workDir, "in/symlink"))
			require.NoError(t, err)
			// The command reads the inputs and then changes them. It overwrites bytes
			// in the middle of a block, replaces a file and removes a file. Only the
			// guest should see these changes.
			cmd := &repb.Command{
				Arguments: []string{"sh", "-ec", `
					cat in/small
					readlink in/symlink
					stat -c %s in/empty
					printf XY | dd of=in/large bs=1 seek=4100 conv=notrunc 2>/dev/null
					printf new > in/small
					rm in/empty
					mkdir -p out/dir
					cat in/large > out/dir/large
					cat in/large-link > out/dir/large-link
					ln in/unchanged out/dir/unchanged-link
				`},
				OutputDirectories: []string{"out"},
			}
			cfg := getExecutorConfig(t)
			opts := firecracker.ContainerOpts{
				ContainerImage:         busyboxImage,
				ActionWorkingDirectory: workDir,
				VMConfiguration: &fcpb.VMConfiguration{
					NumCpus:            1,
					MemSizeMb:          minMemSizeMB,
					NetworkMode:        fcpb.NetworkMode_NETWORK_MODE_OFF,
					ScratchDiskSizeMb:  100,
					GuestKernelVersion: cfg.DefaultGuestKernelVersion,
					FirecrackerVersion: cfg.FirecrackerVersion,
					GuestApiVersion:    cfg.GuestAPIVersion,
				},
				ExecutorConfig: cfg,
			}
			c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{Command: cmd}, opts)
			require.NoError(t, err)
			t.Cleanup(func() {
				err := c.Remove(ctx)
				require.NoError(t, err)
			})
			err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
			require.NoError(t, err)
			err = c.Create(ctx, workDir)
			require.NoError(t, err)

			res := c.Exec(ctx, cmd, nil /*=stdio*/)
			require.NoError(t, res.Error)

			require.Equal(t, "", string(res.Stderr))
			require.Equal(t, 0, res.ExitCode)
			require.Equal(t, "hello\nsmall\n0\n", string(res.Stdout))
			wantLarge := large[:4100] + "XY" + large[4102:]
			gotLarge := testfs.ReadFileAsString(t, workDir, "out/dir/large")
			require.Equal(t, wantLarge, gotLarge)
			// Both paths are the same inode in the image, so the write to in/large
			// also shows at in/large-link.
			gotLargeLink := testfs.ReadFileAsString(t, workDir, "out/dir/large-link")
			require.Equal(t, wantLarge, gotLargeLink)
			// The hard link doesn't add any data blocks to the image, so the file
			// data is still virtual when we copy the outputs. We only get the right
			// contents if we read the image through VBD or the VEXT4 store.
			gotUnchangedLink := testfs.ReadFileAsString(t, workDir, "out/dir/unchanged-link")
			require.Equal(t, unchanged, gotUnchangedLink)
			hostLarge := testfs.ReadFileAsString(t, workDir, "in/large")
			require.Equal(t, large, hostLarge)
			hostSmall := testfs.ReadFileAsString(t, workDir, "in/small")
			require.Equal(t, "hello\n", hostSmall)
			hostEmptyExists := testfs.Exists(t, workDir, "in/empty")
			require.True(t, hostEmptyExists)

		})
	}
}

func TestFirecrackerExec_VMRecycled_GuestSeesNewWorkspace(t *testing.T) {
	ctx := context.Background()
	env := getTestEnv(ctx, t, envOpts{})
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	workDir := testfs.MakeDirAll(t, testfs.MakeTempDir(t), "work")
	testfs.WriteFile(t, workDir, "input", "first\n")
	// The command checks for the output before it writes the output. In a
	// second run, the output only exists at that point if the guest still has
	// the first workspace.
	cmd := &repb.Command{
		Arguments: []string{"sh", "-ec", "cat input; if [ -e output ]; then echo stale output; fi; touch output"},
		Platform: &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "recycle-runner", Value: "true"},
			{Name: platform.SnapshotSavePolicyPropertyName, Value: platform.AlwaysSaveSnapshot},
		}},
		OutputFiles: []string{"output"},
	}
	cfg := getExecutorConfig(t)
	opts := firecracker.ContainerOpts{
		ContainerImage:         busyboxImage,
		ActionWorkingDirectory: workDir,
		VMConfiguration: &fcpb.VMConfiguration{
			NumCpus:            1,
			MemSizeMb:          minMemSizeMB,
			NetworkMode:        fcpb.NetworkMode_NETWORK_MODE_OFF,
			ScratchDiskSizeMb:  100,
			GuestKernelVersion: cfg.DefaultGuestKernelVersion,
			FirecrackerVersion: cfg.FirecrackerVersion,
			GuestApiVersion:    cfg.GuestAPIVersion,
		},
		ExecutorConfig: cfg,
	}
	c, err := firecracker.NewContainer(ctx, env, &repb.ExecutionTask{Command: cmd}, opts)
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})
	err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, opts.ContainerImage, opts.UseOCIFetcher)
	require.NoError(t, err)
	err = c.Create(ctx, workDir)
	require.NoError(t, err)
	res := c.Exec(ctx, cmd, nil /*=stdio*/)
	require.NoError(t, res.Error)
	require.Equal(t, "first\n", string(res.Stdout))
	err = c.Pause(ctx)
	require.NoError(t, err)
	// Change the workspace for the next task, as the runner does while the VM
	// is paused.
	testfs.WriteFile(t, workDir, "input", "second\n")
	err = os.Remove(filepath.Join(workDir, "output"))
	require.NoError(t, err)
	err = c.Unpause(ctx)
	require.NoError(t, err)

	res = c.Exec(ctx, cmd, nil /*=stdio*/)
	require.NoError(t, res.Error)

	require.Equal(t, "second\n", string(res.Stdout))
}

func TestFirecrackerProviderNetworkMode(t *testing.T) {
	ctx := context.Background()
	flags.Set(t, "executor.firecracker_enable_generic_snapshots", true)
	setExecutorSize(t, 1000, 64e9)
	env := getTestEnv(ctx, t, envOpts{})
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(auth)
	ctx, err := auth.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	root := executorRootDir(t)

	p, err := firecracker.NewProvider(ctx, env, filepath.Join(root, "build"), filepath.Join(root, "cache"), "")
	require.NoError(t, err)

	for _, tc := range []struct {
		name               string
		isolationProp      string
		networkProp        string
		dockerNetworkProp  string
		initDockerd        bool
		useGenericSnapshot bool
		wantMode           fcpb.NetworkMode
		wantErr            bool
	}{
		// Explicit workload-isolation-type=firecracker preserves existing behavior.
		{
			name:              "explicit firecracker defaults to external and ignores dockerNetwork=off",
			isolationProp:     "firecracker",
			dockerNetworkProp: "off",
			wantMode:          fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
		},
		{
			name:          "explicit firecracker defaults to external when unset",
			isolationProp: "firecracker",
			wantMode:      fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
		},
		{
			name:          "explicit firecracker network=off",
			isolationProp: "firecracker",
			networkProp:   "off",
			wantMode:      fcpb.NetworkMode_NETWORK_MODE_OFF,
		},
		{
			name:          "explicit firecracker network=off with initDockerd",
			isolationProp: "firecracker",
			networkProp:   "off",
			initDockerd:   true,
			wantMode:      fcpb.NetworkMode_NETWORK_MODE_LOCAL,
		},
		{
			name:          "explicit firecracker network=external",
			isolationProp: "firecracker",
			networkProp:   "external",
			wantMode:      fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
		},
		// Unset workload-isolation-type defaults to off and honors network/dockerNetwork.
		{
			name:     "unset isolation defaults to off",
			wantMode: fcpb.NetworkMode_NETWORK_MODE_OFF,
		},
		{
			name:        "unset isolation defaults to local with initDockerd",
			initDockerd: true,
			wantMode:    fcpb.NetworkMode_NETWORK_MODE_LOCAL,
		},
		{
			name:              "unset isolation respects dockerNetwork=off",
			dockerNetworkProp: "off",
			wantMode:          fcpb.NetworkMode_NETWORK_MODE_OFF,
		},
		{
			name:              "unset isolation respects dockerNetwork=none",
			dockerNetworkProp: "none",
			wantMode:          fcpb.NetworkMode_NETWORK_MODE_OFF,
		},
		{
			name:              "unset isolation respects dockerNetwork=off with initDockerd",
			dockerNetworkProp: "off",
			initDockerd:       true,
			wantMode:          fcpb.NetworkMode_NETWORK_MODE_LOCAL,
		},
		{
			name:              "unset isolation dockerNetwork=bridge enables external",
			dockerNetworkProp: "bridge",
			wantMode:          fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
		},
		{
			name:              "unset isolation network=off overrides dockerNetwork=bridge",
			networkProp:       "off",
			dockerNetworkProp: "bridge",
			wantMode:          fcpb.NetworkMode_NETWORK_MODE_OFF,
		},
		{
			name:              "unset isolation network=external overrides dockerNetwork=off",
			networkProp:       "external",
			dockerNetworkProp: "off",
			wantMode:          fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
		},
		{
			name:              "unset isolation rejects dockerNetwork=host",
			dockerNetworkProp: "host",
			wantErr:           true,
		},
		{
			name:              "unset isolation rejects invalid dockerNetwork",
			dockerNetworkProp: "bogus",
			wantErr:           true,
		},
		{
			name:               "generic snapshot with unset isolation defaults to local",
			useGenericSnapshot: true,
			wantMode:           fcpb.NetworkMode_NETWORK_MODE_LOCAL,
		},
		{
			name:               "generic snapshot with unset isolation and dockerNetwork=bridge uses external",
			dockerNetworkProp:  "bridge",
			useGenericSnapshot: true,
			wantMode:           fcpb.NetworkMode_NETWORK_MODE_EXTERNAL,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var platProps []*repb.Platform_Property
			if tc.isolationProp != "" {
				platProps = append(platProps, &repb.Platform_Property{
					Name:  platform.WorkloadIsolationPropertyName,
					Value: tc.isolationProp,
				})
			}
			task := &repb.ExecutionTask{
				Command: &repb.Command{
					Platform: &repb.Platform{Properties: platProps},
				},
			}
			props := &platform.Properties{
				ContainerImage:        busyboxImage,
				WorkloadIsolationType: string(platform.FirecrackerContainerType),
				Network:               tc.networkProp,
				DockerNetwork:         tc.dockerNetworkProp,
				InitDockerd:           tc.initDockerd,
				UseGenericSnapshot:    tc.useGenericSnapshot,
			}
			c, err := p.New(ctx, &container.Init{
				WorkDir: testfs.MakeTempDir(t),
				Task: &repb.ScheduledTask{
					ExecutionTask: task,
					SchedulingMetadata: &scpb.SchedulingMetadata{
						TaskSize: &scpb.TaskSize{
							EstimatedMilliCpu:      1000,
							EstimatedMemoryBytes:   1e9,
							EstimatedFreeDiskBytes: 1e8,
						},
					},
				},
				Props: props,
			})
			if tc.wantErr {
				require.Error(t, err)
				assert.True(t, status.IsInvalidArgumentError(err), "got err: %v", err)
				return
			}
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, c.Remove(context.Background())) })
			assert.Equal(t, tc.wantMode, c.(*firecracker.FirecrackerContainer).VMConfig().GetNetworkMode())
		})
	}
}

func TestFirecrackerProviderDockerRunAsRoot(t *testing.T) {
	ctx := context.Background()
	flags.Set(t, "executor.firecracker_enable_generic_snapshots", true)
	setExecutorSize(t, 1000, 64e9)
	env := getTestEnv(ctx, t, envOpts{})
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(auth)
	ctx, err := auth.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	root := executorRootDir(t)
	p, err := firecracker.NewProvider(ctx, env, filepath.Join(root, "build"), filepath.Join(root, "cache"), "")
	require.NoError(t, err)

	for _, tc := range []struct {
		name               string
		useGenericSnapshot bool
		dockerUser         string
		dockerRunAsRoot    bool
		wantUIDPattern     string
	}{
		{
			name:           "dockerUser without dockerRunAsRoot",
			dockerUser:     "nobody",
			wantUIDPattern: `uid=[0-9]+\(nobody\)`,
		},
		{
			name:            "dockerRunAsRoot overrides dockerUser",
			dockerUser:      "nobody",
			dockerRunAsRoot: true,
			wantUIDPattern:  `uid=0\(root\)`,
		},
		{
			name:               "generic snapshot dockerRunAsRoot overrides dockerUser",
			useGenericSnapshot: true,
			dockerUser:         "nobody",
			dockerRunAsRoot:    true,
			wantUIDPattern:     `uid=0\(root\)`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workDir := testfs.MakeTempDir(t)
			props := &platform.Properties{
				ContainerImage:     busyboxImage,
				DockerUser:         tc.dockerUser,
				DockerForceRoot:    tc.dockerRunAsRoot,
				Network:            "off",
				UseGenericSnapshot: tc.useGenericSnapshot,
			}
			cmd := &repb.Command{Arguments: []string{"id"}}
			c, err := p.New(ctx, &container.Init{
				WorkDir: workDir,
				Task: &repb.ScheduledTask{
					ExecutionTask: &repb.ExecutionTask{Command: cmd},
					SchedulingMetadata: &scpb.SchedulingMetadata{
						TaskSize: &scpb.TaskSize{
							EstimatedMilliCpu:      1000,
							EstimatedMemoryBytes:   1e9,
							EstimatedFreeDiskBytes: 1e8,
						},
					},
				},
				Props: props,
			})
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, c.Remove(context.Background())) })

			res := c.Run(ctx, cmd, workDir, oci.Credentials{})
			require.NoError(t, res.Error, "%s", res.AuxiliaryLogs)
			require.Equal(t, 0, res.ExitCode, "%s", res.Stderr)
			require.Regexp(t, regexp.MustCompile(tc.wantUIDPattern), string(res.Stdout))
			if tc.useGenericSnapshot {
				require.NotEmpty(t, res.VMMetadata.GetLastExecutedTask().GetSnapshotId())
			}
		})
	}
}

func TestFirecrackerProviderExecrootPath(t *testing.T) {
	ctx := context.Background()
	flags.Set(t, "executor.firecracker_enable_generic_snapshots", true)
	setExecutorSize(t, 1000, 64e9)
	env := getTestEnv(ctx, t, envOpts{})
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(auth)
	ctx, err := auth.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	root := executorRootDir(t)
	p, err := firecracker.NewProvider(ctx, env, filepath.Join(root, "build"), filepath.Join(root, "cache"), "")
	require.NoError(t, err)

	for _, tc := range []struct {
		name               string
		execrootPath       string
		workingDir         string
		enableVFS          bool
		useGenericSnapshot bool
		wantMountPath      string
		wantPwd            string
		wantGuestAPISuffix string
		wantErr            bool
	}{
		{
			name:          "default mount path",
			wantMountPath: "/workspace",
			wantPwd:       "/workspace",
		},
		{
			name:               "custom execroot path",
			execrootPath:       "/custom-execroot",
			wantMountPath:      "/custom-execroot",
			wantPwd:            "/custom-execroot",
			wantGuestAPISuffix: "-execroot",
		},
		{
			name:               "nested custom execroot path with working directory",
			execrootPath:       "/a/b/execroot/",
			workingDir:         "sub",
			wantMountPath:      "/a/b/execroot",
			wantPwd:            "/a/b/execroot/sub",
			wantGuestAPISuffix: "-execroot",
		},
		{
			name:               "generic snapshot with custom execroot path",
			execrootPath:       "/custom-execroot",
			useGenericSnapshot: true,
			wantMountPath:      "/custom-execroot",
			wantPwd:            "/custom-execroot",
		},
		{
			name:         "rejects relative path",
			execrootPath: "relative/path",
			wantErr:      true,
		},
		{
			name:         "rejects root path",
			execrootPath: "/",
			wantErr:      true,
		},
		{
			name:         "rejects cleaned root path",
			execrootPath: "/a/..",
			wantErr:      true,
		},
		{
			name:         "rejects custom execroot with VFS enabled",
			execrootPath: "/custom-execroot",
			enableVFS:    true,
			wantErr:      true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workDir := testfs.MakeTempDir(t)
			inputRel := "input.txt"
			outputRel := "output.txt"
			if tc.workingDir != "" {
				inputRel = filepath.Join(tc.workingDir, "input.txt")
				outputRel = filepath.Join(tc.workingDir, "output.txt")
			}
			testfs.WriteFile(t, workDir, inputRel, "hello\n")

			cmd := &repb.Command{
				Arguments:        []string{"sh", "-c", "pwd && cat input.txt && printf out > output.txt"},
				WorkingDirectory: tc.workingDir,
				OutputFiles:      []string{outputRel},
			}
			props := &platform.Properties{
				ContainerImage:     busyboxImage,
				ExecrootPath:       tc.execrootPath,
				EnableVFS:          tc.enableVFS,
				Network:            "off",
				UseGenericSnapshot: tc.useGenericSnapshot,
			}
			c, err := p.New(ctx, &container.Init{
				WorkDir: workDir,
				Task: &repb.ScheduledTask{
					ExecutionTask: &repb.ExecutionTask{Command: cmd},
					SchedulingMetadata: &scpb.SchedulingMetadata{
						TaskSize: &scpb.TaskSize{
							EstimatedMilliCpu:      1000,
							EstimatedMemoryBytes:   1e9,
							EstimatedFreeDiskBytes: 1e8,
						},
					},
				},
				Props: props,
			})
			if tc.wantErr {
				require.Error(t, err)
				assert.True(t, status.IsInvalidArgumentError(err), "got err: %v", err)
				return
			}
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, c.Remove(context.Background())) })
			assert.Equal(t, firecracker.GuestAPIVersion+tc.wantGuestAPISuffix, c.(*firecracker.FirecrackerContainer).VMConfig().GetGuestApiVersion())

			res := c.Run(ctx, cmd, workDir, oci.Credentials{})
			require.NoError(t, res.Error, "%s", res.AuxiliaryLogs)
			require.Equal(t, 0, res.ExitCode, "%s", res.Stderr)
			assert.Equal(t, tc.wantPwd+"\nhello\n", string(res.Stdout))

			gotOut, err := os.ReadFile(filepath.Join(workDir, outputRel))
			require.NoError(t, err)
			assert.Equal(t, "out", string(gotOut))

			var fsTargets []string
			for _, fsu := range res.UsageStats.GetPeakFileSystemUsage() {
				fsTargets = append(fsTargets, fsu.GetTarget())
			}
			assert.Contains(t, fsTargets, tc.wantMountPath)

			if tc.useGenericSnapshot {
				require.NotEmpty(t, res.VMMetadata.GetLastExecutedTask().GetSnapshotId())
			}
		})
	}
}

func TestFirecrackerProviderGenericSnapshotSizing(t *testing.T) {
	ctx := context.Background()
	flags.Set(t, "executor.firecracker_enable_generic_snapshots", true)
	// Build only the 1-CPU (2386 MiB) and 2-CPU (4770 MiB) shapes.
	setExecutorSize(t, 2000, 64e9)
	env := getTestEnv(ctx, t, envOpts{})
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(auth)
	ctx, err := auth.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	root := executorRootDir(t)
	p, err := firecracker.NewProvider(ctx, env, filepath.Join(root, "build"), filepath.Join(root, "cache"), "")
	require.NoError(t, err)

	for _, tc := range []struct {
		name               string
		useGenericSnapshot bool
		initDockerd        bool
		oomResizeEnabled   bool
		taskSize           *scpb.TaskSize
		cgroupMemLimit     int64
		wantMemSizeMB      int64
		wantGuestMemMax    int64
		verifyGuestLimit   bool
	}{
		{
			name:               "small estimate fits 1-vCPU shape with bounded /task memory.max",
			useGenericSnapshot: true,
			taskSize:           &scpb.TaskSize{EstimatedMilliCpu: 600, EstimatedMemoryBytes: 400 * mib, EstimatedFreeDiskBytes: 1e8},
			wantMemSizeMB:      2386,
			wantGuestMemMax:    (400*3/2 + 512) * mib,
			verifyGuestLimit:   true,
		},
		{
			name:               "1000 mCPU stays on 1-vCPU shape since vcpuCount already overprovisions",
			useGenericSnapshot: true,
			taskSize:           &scpb.TaskSize{EstimatedMilliCpu: 1000, EstimatedMemoryBytes: 400 * mib, EstimatedFreeDiskBytes: 1e8},
			wantMemSizeMB:      2386,
		},
		{
			name:               "memory near 1-vCPU shape is buffered up to 2-vCPU shape",
			useGenericSnapshot: true,
			taskSize:           &scpb.TaskSize{EstimatedMilliCpu: 600, EstimatedMemoryBytes: 2e9, EstimatedFreeDiskBytes: 1e8},
			wantMemSizeMB:      4770,
		},
		{
			name:               "CPU-heavy low-RAM task on 2-vCPU shape still bounds /task memory.max by estimate",
			useGenericSnapshot: true,
			taskSize:           &scpb.TaskSize{EstimatedMilliCpu: 2000, EstimatedMemoryBytes: 200 * mib, EstimatedFreeDiskBytes: 1e8},
			wantMemSizeMB:      4770,
			wantGuestMemMax:    (200*3/2 + 512) * mib,
			verifyGuestLimit:   true,
		},
		{
			name:               "buffer exceeding max executor shape falls back to unbuffered fit with kernel reserve",
			useGenericSnapshot: true,
			taskSize:           &scpb.TaskSize{EstimatedMilliCpu: 2000, EstimatedMemoryBytes: 4000 * mib, EstimatedFreeDiskBytes: 1e8},
			wantMemSizeMB:      4770,
			wantGuestMemMax:    (4770 - 256) * mib,
			verifyGuestLimit:   true,
		},
		{
			name:               "lower cgroup memory limit clamps guest /task memory.max",
			useGenericSnapshot: true,
			taskSize:           &scpb.TaskSize{EstimatedMilliCpu: 600, EstimatedMemoryBytes: 400 * mib, EstimatedFreeDiskBytes: 1e8},
			cgroupMemLimit:     512 * mib,
			wantMemSizeMB:      2386,
			wantGuestMemMax:    512 * mib,
			verifyGuestLimit:   true,
		},
		{
			name:             "non-generic fallback adds buffer and Firecracker overhead",
			oomResizeEnabled: true,
			taskSize:         &scpb.TaskSize{EstimatedMilliCpu: 600, EstimatedMemoryBytes: 500e6, EstimatedFreeDiskBytes: 1e8},
			wantMemSizeMB:    800,
		},
		{
			name:             "non-generic fallback with dockerd adds dockerd overhead",
			initDockerd:      true,
			oomResizeEnabled: true,
			taskSize:         &scpb.TaskSize{EstimatedMilliCpu: 600, EstimatedMemoryBytes: 500e6, EstimatedFreeDiskBytes: 1e8},
			wantMemSizeMB:    1600,
		},
		{
			name:             "non-generic fallback caps VM RAM at cgroup limit without starving boot",
			oomResizeEnabled: true,
			taskSize:         &scpb.TaskSize{EstimatedMilliCpu: 600, EstimatedMemoryBytes: 500e6, EstimatedFreeDiskBytes: 1e8},
			cgroupMemLimit:   600e6,
			wantMemSizeMB:    600,
		},
		{
			name:             "non-generic fallback keeps boot overhead when cgroup limit is smaller",
			oomResizeEnabled: true,
			taskSize:         &scpb.TaskSize{EstimatedMilliCpu: 600, EstimatedMemoryBytes: 20e6, EstimatedFreeDiskBytes: 1e8},
			cgroupMemLimit:   24e6,
			wantMemSizeMB:    200,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workDir := testfs.MakeTempDir(t)
			cmd := &repb.Command{Arguments: []string{"sh", "-ec", `cat /sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)/memory.max`}}
			meta := &scpb.SchedulingMetadata{TaskSize: tc.taskSize, OomResizeEnabled: tc.oomResizeEnabled}
			if tc.cgroupMemLimit > 0 {
				meta.CgroupSettings = &scpb.CgroupSettings{MemoryLimitBytes: proto.Int64(tc.cgroupMemLimit)}
			}
			c, err := p.New(ctx, &container.Init{
				WorkDir: workDir,
				Task: &repb.ScheduledTask{
					ExecutionTask:      &repb.ExecutionTask{Command: cmd},
					SchedulingMetadata: meta,
				},
				Props: &platform.Properties{
					ContainerImage:        busyboxImage,
					WorkloadIsolationType: string(platform.FirecrackerContainerType),
					Network:               "off",
					InitDockerd:           tc.initDockerd,
					UseGenericSnapshot:    tc.useGenericSnapshot,
				},
			})
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, c.Remove(context.Background())) })

			fc := c.(*firecracker.FirecrackerContainer)
			assert.Equal(t, tc.wantMemSizeMB, fc.VMConfig().GetMemSizeMb())
			if tc.verifyGuestLimit {
				res := fc.Run(ctx, cmd, workDir, oci.Credentials{})
				require.NoError(t, res.Error, "%s", res.AuxiliaryLogs)
				require.Equal(t, 0, res.ExitCode, "%s", res.Stderr)
				assert.Equal(t, fmt.Sprintf("%d\n", tc.wantGuestMemMax), string(res.Stdout))
			}
		})
	}
}

func TestFirecrackerGenericSnapshotGuestOOM(t *testing.T) {
	ctx := context.Background()
	flags.Set(t, "executor.firecracker_enable_generic_snapshots", true)
	setExecutorSize(t, 1000, 64e9)
	env := getTestEnv(ctx, t, envOpts{})
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
	env.SetAuthenticator(auth)
	ctx, err := auth.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	root := executorRootDir(t)
	p, err := firecracker.NewProvider(ctx, env, filepath.Join(root, "build"), filepath.Join(root, "cache"), "")
	require.NoError(t, err)

	const estMem = 32 << 20
	const expectedGuestLimit = (32*3/2 + 512) << 20 // 560 MiB
	const allocCmd = `dd if=/dev/zero of=/dev/null bs=768M count=1`
	const subCgroupAllocCmd = `mkdir -p /sys/fs/cgroup/sub && echo 33554432 > /sys/fs/cgroup/sub/memory.max && sh -c 'echo $$ > /sys/fs/cgroup/sub/cgroup.procs && exec dd if=/dev/zero of=/dev/null bs=64M count=1'; rc=$?; exit $rc`

	for _, tc := range []struct {
		name              string
		shellCmd          string
		oomResizeEnabled  bool
		cgroupMemLimit    int64
		wantOOMError      bool
		wantNonZeroExit   bool
		wantExitCode      int
		wantZeroExitNoErr bool
	}{
		{
			name:             "oom resize enabled top-level oom returns retryable oom error",
			shellCmd:         allocCmd,
			oomResizeEnabled: true,
			wantOOMError:     true,
		},
		{
			name:             "oom resize enabled child oom returns retryable oom error",
			shellCmd:         allocCmd + "; rc=$?; exit $rc",
			oomResizeEnabled: true,
			wantOOMError:     true,
		},
		{
			name:             "oom resize disabled preserves non-zero exit without retryable oom error",
			shellCmd:         allocCmd + "; rc=$?; exit $rc",
			oomResizeEnabled: false,
			wantNonZeroExit:  true,
			wantExitCode:     137,
		},
		{
			name:             "cgroup memory limit clamp disables retryable oom error",
			shellCmd:         `dd if=/dev/zero of=/dev/null bs=128M count=1 2>/dev/null; rc=$?; exit $rc`,
			oomResizeEnabled: true,
			cgroupMemLimit:   64 << 20,
			wantNonZeroExit:  true,
			wantExitCode:     137,
		},
		{
			name:             "sibling sub-cgroup oom does not return retryable oom error",
			shellCmd:         subCgroupAllocCmd,
			oomResizeEnabled: true,
			wantNonZeroExit:  true,
			wantExitCode:     137,
		},
		{
			name:              "child oom with exit code 0 succeeds",
			shellCmd:          allocCmd + " || true",
			oomResizeEnabled:  true,
			wantZeroExitNoErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workDir := testfs.MakeTempDir(t)
			props := &platform.Properties{
				ContainerImage:        busyboxImage,
				WorkloadIsolationType: string(platform.FirecrackerContainerType),
				Network:               "off",
				UseGenericSnapshot:    true,
			}
			cmd := &repb.Command{Arguments: []string{"sh", "-c", tc.shellCmd}}
			meta := &scpb.SchedulingMetadata{
				TaskSize: &scpb.TaskSize{
					EstimatedMilliCpu:      600,
					EstimatedMemoryBytes:   estMem,
					EstimatedFreeDiskBytes: 1e8,
				},
				OomResizeEnabled: tc.oomResizeEnabled,
			}
			if tc.cgroupMemLimit > 0 {
				meta.CgroupSettings = &scpb.CgroupSettings{
					MemoryLimitBytes: proto.Int64(tc.cgroupMemLimit),
				}
			}
			c, err := p.New(ctx, &container.Init{
				WorkDir: workDir,
				Task: &repb.ScheduledTask{
					ExecutionTask:      &repb.ExecutionTask{Command: cmd},
					SchedulingMetadata: meta,
				},
				Props: props,
			})
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, c.Remove(context.Background())) })

			res := c.Run(ctx, cmd, workDir, oci.Credentials{})
			switch {
			case tc.wantOOMError:
				require.True(t, oom.IsError(res.Error), "expected oom.Error, got err=%v exit=%d logs=%s", res.Error, res.ExitCode, res.AuxiliaryLogs["vm_log_tail.txt"])
				assert.Equal(t, commandutil.NoExitCode, res.ExitCode)
				details, ok := oom.DetailsFromError(res.Error)
				require.True(t, ok)
				assert.Equal(t, int64(estMem), details.EstimatedMemoryBytes)
				assert.Greater(t, details.ObservedMemoryBytes, int64(expectedGuestLimit))
			case tc.wantNonZeroExit:
				require.NoError(t, res.Error)
				assert.Equal(t, tc.wantExitCode, res.ExitCode, "stderr=%s", res.Stderr)
			case tc.wantZeroExitNoErr:
				require.NoError(t, res.Error)
				assert.Equal(t, 0, res.ExitCode)
			}
		})
	}
}

func TestFirecrackerGenericSnapshotLiveRecycle(t *testing.T) {
	for _, tc := range []struct {
		name      string
		poolSize  int
		enableTHP bool
	}{
		{
			name: "direct restore",
		},
		{
			name:      "skips generic pool with THP",
			poolSize:  1,
			enableTHP: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			flags.Set(t, "executor.firecracker_enable_generic_snapshots", true)
			flags.Set(t, "executor.firecracker_generic_vm_pool_max_size", tc.poolSize)
			flags.Set(t, "executor.firecracker_transparent_huge_pages", tc.enableTHP)
			setExecutorSize(t, 1000, 64e9)
			env := getTestEnv(ctx, t, envOpts{})
			auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1"))
			env.SetAuthenticator(auth)
			ctx, err := auth.WithAuthenticatedUser(ctx, "US1")
			require.NoError(t, err)
			root := executorRootDir(t)

			poolRestores := func() uint64 {
				m := &dto.Metric{}
				require.NoError(t, metrics.FirecrackerGenericVMPoolRestoreDurationUsec.Write(m))
				return m.GetHistogram().GetSampleCount()
			}
			poolTakes := func() float64 {
				return testmetrics.CounterValueForLabels(t, metrics.FirecrackerGenericVMPoolTakes, prometheus.Labels{metrics.CacheHitMissStatus: metrics.HitStatusLabel}) +
					testmetrics.CounterValueForLabels(t, metrics.FirecrackerGenericVMPoolTakes, prometheus.Labels{metrics.CacheHitMissStatus: metrics.MissStatusLabel})
			}
			restoresBefore := poolRestores()
			p, err := firecracker.NewProvider(ctx, env, filepath.Join(root, "build"), filepath.Join(root, "cache"), "")
			require.NoError(t, err)
			if tc.poolSize > 0 {
				require.Eventually(t, func() bool { return poolRestores() > restoresBefore }, 30*time.Second, 10*time.Millisecond)
			}

			workDir := testfs.MakeTempDir(t)
			testfs.WriteFile(t, workDir, "in1.txt", "first-input\n")

			const mem1Bytes int64 = 512 << 20
			const mem2Bytes int64 = 1024 << 20
			const wantLimit1 int64 = (512*3/2 + 512) << 20
			const wantLimit2 int64 = (1024*3/2 + 512) << 20

			cmd1 := &repb.Command{
				Arguments: []string{"sh", "-c", `
					set -e
					echo persisted-state > /tmp/marker
					cat in1.txt
					cat /sys/fs/cgroup/task/memory.max
					printf out1 > out1.txt
				`},
				OutputFiles: []string{"out1.txt"},
				Platform: &repb.Platform{Properties: []*repb.Platform_Property{
					{Name: platform.UseGenericSnapshotPropertyName, Value: "true"},
					{Name: "recycle-runner", Value: "true"},
				}},
			}
			task1 := &repb.ScheduledTask{
				ExecutionTask: &repb.ExecutionTask{Command: cmd1},
				SchedulingMetadata: &scpb.SchedulingMetadata{
					TaskSize: &scpb.TaskSize{
						EstimatedMilliCpu:      1000,
						EstimatedMemoryBytes:   mem1Bytes,
						EstimatedFreeDiskBytes: 1e8,
					},
				},
			}
			props := &platform.Properties{
				ContainerImage:     busyboxImage,
				Network:            "off",
				UseGenericSnapshot: true,
				RecycleRunner:      true,
			}

			ctr, err := p.New(ctx, &container.Init{
				WorkDir: workDir,
				Task:    task1,
				Props:   props,
			})
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, ctr.Remove(context.Background())) })

			fc := ctr.(*firecracker.FirecrackerContainer)
			require.True(t, fc.LiveRecyclable())

			takesBefore := poolTakes()
			require.NoError(t, container.PullImageIfNecessary(ctx, env, fc, oci.Credentials{}, props.ContainerImage, props.UseOCIFetcher))
			require.NoError(t, fc.Create(ctx, workDir))
			require.True(t, fc.Alive())
			assert.Equal(t, takesBefore, poolTakes(), "live-recyclable VMs must not pull from the generic VM pool")

			res1 := fc.Exec(ctx, cmd1, nil /*=stdio*/)
			require.NoError(t, res1.Error, "%s", res1.AuxiliaryLogs)
			require.Equal(t, 0, res1.ExitCode, "%s", res1.Stderr)
			require.False(t, res1.DoNotRecycle)
			require.NotEmpty(t, res1.VMMetadata.GetLastExecutedTask().GetSnapshotId())
			assert.Equal(t, fmt.Sprintf("first-input\n%d\n", wantLimit1), string(res1.Stdout))
			gotOut1, err := os.ReadFile(filepath.Join(workDir, "out1.txt"))
			require.NoError(t, err)
			assert.Equal(t, "out1", string(gotOut1))

			// Live-pause the VM and confirm it stays alive with host memory accounting.
			require.NoError(t, fc.Pause(ctx))
			require.True(t, fc.Alive())
			memBytes, err := fc.UnreclaimableHostMemoryBytes(ctx)
			require.NoError(t, err)
			require.NotNil(t, memBytes)
			assert.Greater(t, *memBytes, int64(0))

			// Swap workspace contents and rebind the VM to a second task with
			// a different output file and guest memory limit.
			require.NoError(t, os.Remove(filepath.Join(workDir, "in1.txt")))
			require.NoError(t, os.Remove(filepath.Join(workDir, "out1.txt")))
			testfs.WriteFile(t, workDir, "in2.txt", "second-input\n")

			cmd2 := &repb.Command{
				Arguments: []string{"sh", "-c", `
					set -e
					cat /tmp/marker
					test ! -e in1.txt
					cat in2.txt
					cat /sys/fs/cgroup/task/memory.max
					printf out2 > out2.txt
				`},
				OutputFiles: []string{"out2.txt"},
				Platform:    cmd1.Platform,
			}
			task2 := &repb.ScheduledTask{
				ExecutionTask: &repb.ExecutionTask{Command: cmd2},
				SchedulingMetadata: &scpb.SchedulingMetadata{
					TaskSize: &scpb.TaskSize{
						EstimatedMilliCpu:      1000,
						EstimatedMemoryBytes:   mem2Bytes,
						EstimatedFreeDiskBytes: 1e8,
					},
				},
			}
			fc.SetTask(task2)
			require.NoError(t, fc.Unpause(ctx))

			res2 := fc.Exec(ctx, cmd2, nil /*=stdio*/)
			require.NoError(t, res2.Error, "%s", res2.AuxiliaryLogs)
			require.Equal(t, 0, res2.ExitCode, "%s", res2.Stderr)
			require.False(t, res2.DoNotRecycle)
			assert.Equal(t, fmt.Sprintf("persisted-state\nsecond-input\n%d\n", wantLimit2), string(res2.Stdout))
			gotOut2, err := os.ReadFile(filepath.Join(workDir, "out2.txt"))
			require.NoError(t, err)
			assert.Equal(t, "out2", string(gotOut2))

			// Verify remoteable and workflow tasks stay on snapshot-based recycling.
			for _, wfCmd := range []*repb.Command{
				{
					Arguments: []string{"true"},
					Platform: &repb.Platform{Properties: []*repb.Platform_Property{
						{Name: platform.UseGenericSnapshotPropertyName, Value: "true"},
						{Name: "recycle-runner", Value: "true"},
						{Name: platform.AllowRemoteSnapshotsPropertyName, Value: "true"},
					}},
				},
				{
					Arguments: []string{"./" + platform.CIRunnerExecutableBaseName},
					Platform:  cmd1.Platform,
				},
			} {
				wfCtr, err := p.New(ctx, &container.Init{
					WorkDir: testfs.MakeTempDir(t),
					Task: &repb.ScheduledTask{
						ExecutionTask: &repb.ExecutionTask{Command: wfCmd},
						SchedulingMetadata: &scpb.SchedulingMetadata{
							TaskSize: &scpb.TaskSize{
								EstimatedMilliCpu:      1000,
								EstimatedMemoryBytes:   mem1Bytes,
								EstimatedFreeDiskBytes: 1e8,
							},
						},
					},
					Props: props,
				})
				require.NoError(t, err)
				t.Cleanup(func() { assert.NoError(t, wfCtr.Remove(context.Background())) })
				assert.False(t, wfCtr.(*firecracker.FirecrackerContainer).LiveRecyclable())
			}
		})
	}
}
