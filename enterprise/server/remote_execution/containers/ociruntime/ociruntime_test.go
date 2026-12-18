package ociruntime_test

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bazelbuild/rules_go/go/runfiles"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/oci/ociconv"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/cgroup"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/container"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/containers/ociruntime"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/containers/ociruntime/fileaccess"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/filecache"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/persistentworker"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/workspace"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/testregistry"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/cpuset"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oci"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testnetworking"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testshell"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testtar"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/networking"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/buildbuddy-io/buildbuddy/server/util/uuid"
	"github.com/google/go-containerregistry/pkg/crane"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
	wkpb "github.com/buildbuddy-io/buildbuddy/proto/worker"
	ctr "github.com/google/go-containerregistry/pkg/v1"
	specs "github.com/opencontainers/runtime-spec/specs-go"
)

// Set via x_defs in BUILD file.
var (
	crunRlocationpath          string
	busyboxImageRlocationpath  string
	busyboxBinaryRlocationpath string
	netToolsImageRlocationpath string
	testworkerRlocationpath    string
	testsyscallRlocationpath   string
)

func init() {
	runtimePath, err := runfiles.Rlocation(crunRlocationpath)
	if err != nil {
		log.Fatalf("Failed to locate crun in runfiles: %s", err)
	}
	*ociruntime.Runtime = runtimePath
}

func TestMain(m *testing.M) {
	// Mirror executor startup, which enables the cgroup controllers that task
	// cgroups need in the parent cgroup of task cgroups. Tests create task
	// cgroups directly under the cgroupfs root.
	for _, controller := range cgroup.SetupControllers {
		if err := cgroup.WriteSubtreeControl(cgroup.RootPath, map[string]bool{controller: true}); err != nil {
			log.Printf("Could not enable cgroup controller %q for child cgroups of %q: %s", controller, cgroup.RootPath, err)
		}
	}
	os.Exit(m.Run())
}

func setupNetworking(t testing.TB) {
	err := networking.Configure(context.Background())
	require.NoError(t, err)
	testnetworking.Setup(t)
	// Disable network pooling in tests to simplify cleanup.
	flags.Set(t, "executor.oci.network_pool_size", 0)
}

// Runs a test image registry and pushes an image from runfiles to it.
// It returns a ref that can be used to pull the image.
func serveImageFromRunfiles(t testing.TB, name, rlocationpath string) string {
	registry := testregistry.Run(t, testregistry.Opts{})
	image := testregistry.ImageFromRlocationpath(t, rlocationpath)
	registry.Push(t, image, name, nil)
	return registry.ImageAddress(name)
}

func busyboxImage(t testing.TB) string {
	return serveImageFromRunfiles(t, "busybox", busyboxImageRlocationpath)
}

func netToolsImage(t *testing.T) string {
	return serveImageFromRunfiles(t, "net-tools", netToolsImageRlocationpath)
}

// Returns a remote reference to the image in //dockerfiles/test_images/ociruntime_test/image_config_test_image
func imageConfigTestImage(t *testing.T) string {
	if !hasMountPermissions(t) {
		t.Skipf("using a real container image with overlayfs requires mount permissions")
	}
	return "gcr.io/flame-public/image-config-test@sha256:44dc4623f3709eef89b0a6d6c8e1c3a9d54db73f6beb8cf99f402052ba9abe56"
}

func installLeaserInEnv(t testing.TB, env *real_environment.RealEnv) {
	leaser, err := cpuset.NewLeaser(cpuset.LeaserOpts{})
	require.NoError(t, err)
	env.SetCPULeaser(leaser)
	flags.Set(t, "executor.cpu_leaser.enable", true)

	t.Cleanup(func() {
		orphanedLeases := leaser.TestOnlyGetOpenLeases()
		require.Equal(t, 0, len(orphanedLeases))
	})
}

func installFileCacheInEnv(t testing.TB, env *real_environment.RealEnv) {
	fcDir := testfs.MakeTempDir(t)
	fc, err := filecache.NewFileCache(fcDir, 10_000_000_000, false)
	require.NoError(t, err)
	t.Cleanup(func() { fc.Close() })
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)
}

func TestPullImageIfNecessaryReauthenticatesCachedOCIImage(t *testing.T) {
	setupNetworking(t)

	registryCreds := &testregistry.BasicAuthCreds{
		Username: "authorized-user",
		Password: "authorized-password",
	}
	reg := testregistry.Run(t, testregistry.Opts{Creds: registryCreds})
	imageRef, _ := reg.PushNamedImageWithFiles(t, "private-image", map[string][]byte{
		"/private.txt": []byte("group A private contents"),
	}, registryCreds)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1", "US2", "GR2"))
	env.SetAuthenticator(ta)
	env.SetImageCacheAuthenticator(container.NewImageCacheAuthenticator(container.ImageCacheAuthenticatorOpts{}))
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)
	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)

	groupACtx, err := ta.WithAuthenticatedUser(ctx, "US1")
	require.NoError(t, err)
	groupAContainer, err := provider.New(groupACtx, &container.Init{Props: &platform.Properties{
		ContainerImage: imageRef,
	}})
	require.NoError(t, err)
	err = container.PullImageIfNecessary(groupACtx, env, groupAContainer, oci.Credentials{
		Username: registryCreds.Username,
		Password: registryCreds.Password,
	}, imageRef, false)
	require.NoError(t, err)
	require.NoError(t, groupAContainer.Remove(groupACtx))

	groupBCtx, err := ta.WithAuthenticatedUser(ctx, "US2")
	require.NoError(t, err)
	groupBContainer, err := provider.New(groupBCtx, &container.Init{Props: &platform.Properties{
		ContainerImage: imageRef,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, groupBContainer.Remove(groupBCtx))
	})

	err = container.PullImageIfNecessary(groupBCtx, env, groupBContainer, oci.Credentials{
		Username: registryCreds.Username,
		Password: "wrong-password",
	}, imageRef, false)

	require.Error(t, err)
	require.True(t, status.IsUnauthenticatedError(err) || status.IsPermissionDeniedError(err), "cached private OCI image must still be re-authenticated for a different group; got %v", err)
}

func TestRun(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	// Observe the namespace that crun uses for forced deletion without
	// relying on a particular process occupying the saved PID in this test.
	parentPIDNS, err := os.Readlink("/proc/self/ns/pid")
	require.NoError(t, err)
	deletePIDNS := filepath.Join(runtimeRoot, "delete-pidns")
	t.Setenv("DELETE_PIDNS", deletePIDNS)
	t.Setenv("REAL_CRUN", *ociruntime.Runtime)
	wrapper := filepath.Join(runtimeRoot, "crun")
	require.NoError(t, os.WriteFile(wrapper, []byte(`#!/bin/sh
for arg; do
  if [ "$arg" = delete ]; then readlink /proc/self/ns/pid > "$DELETE_PIDNS"; fi
done
exec "$REAL_CRUN" "$@"
`), 0755))
	flags.Set(t, "executor.oci.runtime", wrapper)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")
	testfs.WriteAllFileContents(t, wd, map[string]string{
		"input.txt": "world",
	})

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
		data, err := os.ReadFile(deletePIDNS)
		require.NoError(t, err)
		require.NotEmpty(t, data)
		assert.NotEqual(t, parentPIDNS, strings.TrimSpace(string(data)))
	})

	// Run
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			echo "$GREETING $(cat input.txt)!"
			touch output.txt
		`},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "GREETING", Value: "Hello"},
		},
	}
	res := c.Run(ctx, cmd, wd, oci.Credentials{})
	require.NoError(t, res.Error)
	assert.Equal(t, "Hello world!\n", string(res.Stdout))
	assert.Empty(t, string(res.Stderr))
	assert.Equal(t, 0, res.ExitCode)
	assert.True(t, testfs.Exists(t, wd, "output.txt"), "output.txt should exist")
}

func TestRunRecordFileAccesses(t *testing.T) {
	if _, err := os.Stat("/sys/kernel/btf/vmlinux"); err != nil {
		t.Skip("kernel BTF is required for file access recording")
	}
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	flags.Set(t, "executor.oci.runtime_root", testfs.MakeTempDir(t))
	flags.Set(t, "executor.oci.record_file_accesses", true)

	buildRoot := testfs.MakeTempDir(t)
	provider, err := ociruntime.NewProvider(env, buildRoot, testfs.MakeTempDir(t))
	if errors.Is(err, fileaccess.ErrBPFLSMNotActive) {
		t.Skip(err)
	}
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")
	testfs.WriteAllFileContents(t, wd, map[string]string{
		"read.txt":      "a",
		"dir/read.txt":  "b",
		"unread.txt":    "c",
		"overwrite.txt": "d",
	})

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})

	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			cat read.txt dir/read.txt >/dev/null
			echo x > overwrite.txt
			echo x > output.txt
		`},
	}
	res := c.Run(ctx, cmd, wd, oci.Credentials{})
	require.NoError(t, res.Error)
	require.Equal(t, 0, res.ExitCode, string(res.Stderr))
	assert.ElementsMatch(t, []string{"read.txt", "dir/read.txt"}, res.AccessedPaths)
}

func TestRunWithEmptyRootfs(t *testing.T) {
	setupNetworking(t)
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)
	flags.Set(t, "executor.oci.runtime_root", testfs.MakeTempDir(t))
	buildRoot := testfs.MakeTempDir(t)
	provider, err := ociruntime.NewProvider(env, buildRoot, testfs.MakeTempDir(t))
	require.NoError(t, err)

	worker, err := runfiles.Rlocation(testworkerRlocationpath)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")
	testfs.CopyFile(t, worker, wd, "testworker")

	reg := testregistry.Run(t, testregistry.Opts{})
	emptyLayer, err := crane.Layer(nil)
	require.NoError(t, err)
	for _, tc := range []struct {
		name   string
		layers []ctr.Layer
	}{
		{"no-layers", nil},
		{"empty-layers", []ctr.Layer{emptyLayer, emptyLayer}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			img, err := mutate.AppendLayers(empty.Image, tc.layers...)
			require.NoError(t, err)
			ref := reg.Push(t, img, tc.name+":latest", nil)
			c, err := provider.New(t.Context(), &container.Init{Props: &platform.Properties{ContainerImage: ref}})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, c.Remove(env.GetServerContext())) })

			res := c.Run(t.Context(), &repb.Command{Arguments: []string{"./testworker", "-help"}}, wd, oci.Credentials{})
			require.NoError(t, res.Error)
			require.Zero(t, res.ExitCode, "stderr: %s", res.Stderr)
			assert.Contains(t, string(res.Stderr), "persistent_worker")
		})
	}
}

func TestRunNofileLimit(t *testing.T) {
	setupNetworking(t)
	flags.Set(t, "executor.oci.nofile_limit", uint64(65536))
	flags.Set(t, "executor.oci.runtime_root", testfs.MakeTempDir(t))

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)
	buildRoot := testfs.MakeTempDir(t)
	provider, err := ociruntime.NewProvider(env, buildRoot, testfs.MakeTempDir(t))
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")
	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: busyboxImage(t),
	}})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Remove(ctx)) })

	cmd := &repb.Command{Arguments: []string{"sh", "-ec", "ulimit -Sn; ulimit -Hn"}}
	res := c.Run(ctx, cmd, wd, oci.Credentials{})
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Empty(t, string(res.Stderr))
	assert.Equal(t, "65536\n65536\n", string(res.Stdout))
}

func TestSeccompSyscalls(t *testing.T) {
	setupNetworking(t)
	flags.Set(t, "executor.oci.runtime_root", testfs.MakeTempDir(t))
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)
	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)
	image := busyboxImage(t)
	testsyscallPath, err := runfiles.Rlocation(testsyscallRlocationpath)
	require.NoError(t, err)

	for _, testCase := range []struct {
		name    string
		syscall string
		// Container user. Non-root users are the ones that would gain
		// capabilities from a new user namespace, so the filter must apply to
		// them as well as to root.
		user               string
		disableNewUserNS   bool
		additionalSyscalls []string
		capAdd             []string
		createExec         bool
		wantErrno          unix.Errno
	}{
		{name: "run_unshare_default", syscall: "unshare", wantErrno: unix.EINVAL},
		{name: "run_unshare_default_nonroot", syscall: "unshare", user: "1000:1000", wantErrno: unix.EINVAL},
		{name: "run_unshare_denied", syscall: "unshare", disableNewUserNS: true, wantErrno: unix.EPERM},
		{name: "run_unshare_denied_nonroot", syscall: "unshare", user: "1000:1000", disableNewUserNS: true, wantErrno: unix.EPERM},
		{name: "run_unshare_additional", syscall: "unshare", disableNewUserNS: true, additionalSyscalls: []string{"unshare"}, wantErrno: unix.EINVAL},
		{name: "run_unshare_sys_admin", syscall: "unshare", disableNewUserNS: true, capAdd: []string{"CAP_SYS_ADMIN"}, wantErrno: unix.EINVAL},
		{name: "exec_unshare_denied", syscall: "unshare", disableNewUserNS: true, createExec: true, wantErrno: unix.EPERM},
		{name: "exec_unshare_additional", syscall: "unshare", disableNewUserNS: true, additionalSyscalls: []string{"unshare"}, createExec: true, wantErrno: unix.EINVAL},
		{name: "run_clone_default", syscall: "clone", wantErrno: unix.EINVAL},
		{name: "run_clone_denied", syscall: "clone", disableNewUserNS: true, wantErrno: unix.EPERM},
		{name: "run_clone_additional", syscall: "clone", disableNewUserNS: true, additionalSyscalls: []string{"clone"}, wantErrno: unix.EINVAL},
		{name: "run_clone_sys_admin", syscall: "clone", disableNewUserNS: true, capAdd: []string{"CAP_SYS_ADMIN"}, wantErrno: unix.EINVAL},
		{name: "run_clone3_default", syscall: "clone3", wantErrno: unix.EINVAL},
		{name: "run_clone3_denied", syscall: "clone3", disableNewUserNS: true, wantErrno: unix.ENOSYS},
		{name: "run_clone3_additional", syscall: "clone3", disableNewUserNS: true, additionalSyscalls: []string{"clone3"}, wantErrno: unix.EINVAL},
		{name: "run_clone3_sys_admin", syscall: "clone3", disableNewUserNS: true, capAdd: []string{"CAP_SYS_ADMIN"}, wantErrno: unix.EINVAL},
		{name: "exec_clone3_denied", syscall: "clone3", disableNewUserNS: true, createExec: true, wantErrno: unix.ENOSYS},
		{name: "exec_clone3_sys_admin", syscall: "clone3", disableNewUserNS: true, capAdd: []string{"CAP_SYS_ADMIN"}, createExec: true, wantErrno: unix.EINVAL},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			flags.Set(t, "executor.oci.seccomp_disable_new_userns", testCase.disableNewUserNS)
			flags.Set(t, "executor.oci.seccomp_additional_syscalls", testCase.additionalSyscalls)
			flags.Set(t, "executor.oci.cap_add", testCase.capAdd)
			provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
			require.NoError(t, err)
			ctx := t.Context()
			c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
				ContainerImage: image,
				DockerUser:     testCase.user,
			}})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, c.Remove(env.GetServerContext())) })
			wd := testfs.MakeDirAll(t, buildRoot, testCase.name)
			testfs.CopyFile(t, testsyscallPath, wd, "testsyscall")
			cmd := &repb.Command{Arguments: []string{"./testsyscall", testCase.syscall}}
			var res *interfaces.CommandResult
			if testCase.createExec {
				require.NoError(t, c.PullImage(ctx, oci.Credentials{}))
				require.NoError(t, c.Create(ctx, wd))
				res = c.Exec(ctx, cmd, &interfaces.Stdio{})
			} else {
				res = c.Run(ctx, cmd, wd, oci.Credentials{})
			}
			require.NoError(t, res.Error)
			assert.Equal(t, int(testCase.wantErrno), res.ExitCode, "stderr: %s", res.Stderr)
			assert.Equal(t, fmt.Sprintf("errno=%d\n", testCase.wantErrno), string(res.Stdout))
			assert.Empty(t, string(res.Stderr))
		})
	}
}

func TestCgroupSettings(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{
		Task: &repb.ScheduledTask{
			SchedulingMetadata: &scpb.SchedulingMetadata{
				CgroupSettings: &scpb.CgroupSettings{
					CpuQuotaLimitUsec:  proto.Int64(300000),
					CpuQuotaPeriodUsec: proto.Int64(100000),
					PidsMax:            proto.Int64(256),
				},
			},
		},
		Props: &platform.Properties{
			ContainerImage: image,
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})

	// Run
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			cat /sys/fs/cgroup/cpu.max
			cat /sys/fs/cgroup/pids.max
		`},
	}

	res := c.Run(ctx, cmd, wd, oci.Credentials{})
	require.NoError(t, res.Error)
	assert.Equal(t, "300000 100000\n256\n", string(res.Stdout))
	assert.Empty(t, string(res.Stderr))
	assert.Equal(t, 0, res.ExitCode)
}

func TestRunUsageStats(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})

	// Run (sleep long enough to collect stats)
	// TODO: in the Run case, we should be able to use the memory.peak file and
	// cumulative CPU usage file to reliably return stats even if we don't have
	// a chance to poll
	cmd := &repb.Command{Arguments: []string{"sleep", "0.5"}}
	res := c.Run(ctx, cmd, wd, oci.Credentials{})
	require.NoError(t, res.Error)
	require.Equal(t, 0, res.ExitCode)
	assert.Greater(t, res.UsageStats.GetPeakMemoryBytes(), int64(0), "memory")
	assert.Greater(t, res.UsageStats.GetCpuNanos(), int64(0), "CPU")
}

func TestRunWithImage(t *testing.T) {
	setupNetworking(t)

	image := imageConfigTestImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})

	// Run
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			echo "$GREETING world!"
			env | sort
		`},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "GREETING", Value: "Hello"},
		},
	}
	res := c.Run(ctx, cmd, wd, oci.Credentials{})
	require.NoError(t, res.Error)
	assert.Equal(t, `Hello world!
GREETING=Hello
HOME=/home/buildbuddy
HOSTNAME=localhost
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/test/bin
PWD=/buildbuddy-execroot
SHLVL=1
TEST_ENV_VAR=foo
`, string(res.Stdout))
	assert.Empty(t, string(res.Stderr))
	assert.Equal(t, 0, res.ExitCode)
}

func TestRunOOM(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	// Enable CAP_SYS_RESOURCE just for this test so that we can write to
	// oom_score_adj. Otherwise it's hard to guarantee that our top-level shell
	// process doesn't get killed, because we're at the whim of the OOM killer.
	flags.Set(t, "executor.oci.cap_add", []string{"CAP_SYS_RESOURCE"})

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{
		Task: &repb.ScheduledTask{
			SchedulingMetadata: &scpb.SchedulingMetadata{
				CgroupSettings: &scpb.CgroupSettings{
					// Set a relatively small memory limit to trigger an OOM.
					MemoryLimitBytes: proto.Int64(8_000_000),
					// Eagerly kill the whole container on OOM - errors are
					// returned on OOM anyway and the task is retried, so there
					// is no need to continue once an OOM has occurred.
					MemoryOomGroup: proto.Bool(true),
				},
			},
		},
		Props: &platform.Properties{
			ContainerImage: image,
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})

	cmd := &repb.Command{Arguments: []string{"sh", "-c", `

# Make this top-level shell process extremely unlikely to be killed by the OOM
# killer by setting a score of -999. We don't go all the way to -1000, since
# that is equivalent to disabling the OOM killer completely, according to
# 'man 5 proc_pid_oom_score_adj'.
#
# Note, we need CAP_SYS_RESOURCE to decrease our OOM score.

echo -999 > /proc/$$/oom_score_adj

# Start several child processes in the background, which each increase their
# OOM score so that they are more likely to be targeted by the OOM killer, then
# perform lots of memory allocations until they are killed.
#
# Note, CAP_SYS_RESOURCE is not needed to increase the OOM score; it's only
# needed to decrease it.

for _ in $(seq 1 4); do
	sh -ec '
		echo 1000 > /proc/$$/oom_score_adj;
		STR=A; while true; do STR="${STR}${STR}"; done
	' &
done

# Wait for all child shells to terminate.
# Since we're setting memory.oom.group=true, we shouldn't actually get past
# this statement.
wait

# Run a few commands - if we actually observe their output,
# the test should fail, since we shouldn't be getting this far.

echo "All child processes were killed!"
cat /sys/fs/cgroup/memory.events

`}}
	res := c.Run(ctx, cmd, wd, oci.Credentials{})
	assert.True(t, status.IsUnavailableError(res.Error), "expected UnavailableError, got %#+v", res.Error)
	assert.Equal(t, "task process or child process killed by oom killer", status.Message(res.Error))
	assert.Empty(t, string(res.Stdout))
	assert.Empty(t, string(res.Stderr))
}

func TestCreateExecRemove(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)

	// Pull and create
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c.Create(ctx, wd)
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		require.NoError(t, err)
	})

	// Exec
	cmd := &repb.Command{Arguments: []string{"sh", "-c", "cat && pwd"}}
	stdio := interfaces.Stdio{
		Stdin: strings.NewReader("buildbuddy was here: "),
	}
	res := c.Exec(ctx, cmd, &stdio)
	require.NoError(t, res.Error)

	assert.Equal(t, 0, res.ExitCode)
	assert.Empty(t, string(res.Stderr))
	assert.Equal(t, "buildbuddy was here: /buildbuddy-execroot\n", string(res.Stdout))
}

func TestTini_Run(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)
	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")
	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
		DockerInit:     true, // enable tini
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		require.NoError(t, err)
	})

	// For now just check that tini is pid 1. It's difficult to write a shell
	// script that intentionally creates a zombie process, since shells will
	// handle SIGCHLD and reap processes.
	cmd := &repb.Command{Arguments: []string{"cat", "/proc/1/stat"}}
	res := c.Run(ctx, cmd, wd, oci.Credentials{})
	require.NoError(t, res.Error)
	assert.Empty(t, string(res.Stderr))
	assert.True(t, strings.HasPrefix(string(res.Stdout), "1 (tini)"), "tini should be pid 1. /proc/1/stat contents: %q", string(res.Stdout))
	assert.Equal(t, 0, res.ExitCode)
}

func TestTini_CreateExec(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)
	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
		DockerInit:     true, // enable tini
	}})
	require.NoError(t, err)

	// Pull
	require.NoError(t, err)
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)

	// Create
	require.NoError(t, err)
	err = c.Create(ctx, wd)
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		require.NoError(t, err)
	})

	// Exec 1: create an orphaned process that writes its PID to a pipe
	// and waits for it to be read, then exits.
	cmd := &repb.Command{Arguments: []string{"sh", "-c", `
		mkfifo pid.pipe
		sh -c 'echo $$ >> pid.pipe' &>/dev/null &
	`}}
	res := c.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	require.Empty(t, string(res.Stderr))
	require.Equal(t, 0, res.ExitCode)

	// Exec 2: read the PID from the pipe and wait for the process to be reaped.
	// If it is never reaped then the test will time out.
	cmd = &repb.Command{Arguments: []string{"sh", "-c", `
		read PID < pid.pipe
		while [ -e /proc/$PID/stat ]; do
			sleep 0.1
		done
	`}}
	res = c.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)

	assert.Equal(t, 0, res.ExitCode)
	assert.Empty(t, string(res.Stdout))
	assert.Empty(t, string(res.Stderr))
}

func TestExecUsageStats(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c.Create(ctx, wd)
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		require.NoError(t, err)
	})

	// Exec
	cmd := &repb.Command{Arguments: []string{"sleep", "0.5"}}
	res := c.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	require.Equal(t, 0, res.ExitCode)
	assert.Greater(t, res.UsageStats.GetMemoryBytes(), int64(0), "memory")
	assert.Greater(t, res.UsageStats.GetCpuNanos(), int64(0), "CPU")

	// UnreclaimableHostMemoryBytes
	mem, err := c.UnreclaimableHostMemoryBytes(ctx)
	require.NoError(t, err)
	require.NotNil(t, mem)
	assert.Greater(t, *mem, int64(0), "memory")
}

func TestUnreclaimableHostMemoryBytesPostExec(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c.Create(ctx, wd)
	require.NoError(t, err)

	cmd := &repb.Command{Arguments: []string{"sh", "-c", `
		# Use 32MB of memory (in /dev/shm).
		# Using this approach instead of allocating a big string,
		# because it seems like 'sh' takes a while to actually free the string,
		# but for what we're trying to test here, we need the memory to be freed
		# immediately (before it can be caught by our stats polling).
		cat /dev/zero | head -c 32000000 > /dev/shm/FILE

		# Hold the memory long enough for the stats polling to register it.
		sleep 0.25

		# Free the memory then immediately exit.
		rm /dev/shm/FILE
	`}}
	res := c.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	assert.Empty(t, string(res.Stderr))
	require.Equal(t, 0, res.ExitCode)

	// UnreclaimableHostMemoryBytes should report ~0 memory usage since the
	// task has completed, even though it used 32MB of memory.
	mem, err := c.UnreclaimableHostMemoryBytes(ctx)
	require.NoError(t, err)
	require.NotNil(t, mem)
	require.Less(t, *mem, int64(2e6), "final memory usage should be much less than 32MB")
}

func TestUnreclaimableHostMemoryBytesExcludesCleanFilePageCache(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Remove(ctx))
	})
	require.NoError(t, c.PullImage(ctx, oci.Credentials{}))
	require.NoError(t, c.Create(ctx, wd))

	execCtx, cancel := context.WithCancel(ctx)
	stdinReader, stdinWriter := io.Pipe()
	stdoutReader, stdoutWriter := io.Pipe()
	done := make(chan struct{})
	var res *interfaces.CommandResult
	go func() {
		defer close(done)
		defer stdoutWriter.Close()
		// Write and sync 64 MiB from inside the container so its cgroup is
		// charged for the clean file page cache, then pause while the test
		// samples UnreclaimableHostMemoryBytes.
		cmd := &repb.Command{Arguments: []string{
			"sh", "-ec",
			"dd if=/dev/zero bs=1M count=64 2>/dev/null | tr '\\0' 'a' > bigfile && sync && echo ready && exec cat",
		}}
		res = c.Exec(execCtx, cmd, &interfaces.Stdio{Stdin: stdinReader, Stdout: stdoutWriter})
	}()
	defer func() {
		cancel()
		_ = stdinWriter.Close()
		_ = stdoutReader.Close()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("timed out waiting for oci exec to stop")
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
		_, _ = io.Copy(io.Discard, br)
	}()
	select {
	case err := <-readyCh:
		require.NoError(t, err)
	case <-done:
		require.Failf(t, "exec exited before reporting ready", "result: %v", res)
	case <-time.After(30 * time.Second):
		require.Fail(t, "timed out waiting for container command to report ready")
	}

	// Clean host file page cache is reclaimable by the host kernel, so
	// UnreclaimableHostMemoryBytes should exclude it.
	mem, err := c.UnreclaimableHostMemoryBytes(ctx)
	require.NoError(t, err)
	require.NotNil(t, mem)
	require.Less(t, *mem, int64(32<<20),
		"UnreclaimableHostMemoryBytes should exclude the 64 MiB clean file page cache")

	require.NoError(t, stdinWriter.Close())
	<-done
	require.NotNil(t, res)
	require.NoError(t, res.Error)
	require.Equal(t, 0, res.ExitCode)
}

func TestPullCreateExecRemove(t *testing.T) {
	setupNetworking(t)

	image := imageConfigTestImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{
		Props: &platform.Properties{
			ContainerImage: image,
		},
	})
	require.NoError(t, err)

	// Pull
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)

	// Ensure cached
	cached, err := c.IsImageCached(ctx)
	require.NoError(t, err)
	assert.True(t, cached, "IsImageCached")

	// Create
	require.NoError(t, err)
	err = c.Create(ctx, wd)
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		require.NoError(t, err)
	})

	// Exec
	cmd := &repb.Command{
		Arguments: []string{"sh", "-ec", `
			touch ~/foo.txt
			pwd
			env | sort
		`},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "GREETING", Value: "Hello"},
			{Name: "TEST_ENV_VAR", Value: "overridden"},
		},
	}
	stdio := interfaces.Stdio{}
	res := c.Exec(ctx, cmd, &stdio)
	require.NoError(t, res.Error)

	assert.Equal(t, 0, res.ExitCode)
	assert.Empty(t, string(res.Stderr))
	assert.Equal(t, `/buildbuddy-execroot
GREETING=Hello
HOME=/home/buildbuddy
HOSTNAME=localhost
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/test/bin
PWD=/buildbuddy-execroot
SHLVL=1
TEST_ENV_VAR=overridden
`, string(res.Stdout))

	// Make sure that no cached images were modified.
	layersRoot := filepath.Join(cacheRoot, "images", "oci")
	err = filepath.WalkDir(layersRoot, func(path string, entry fs.DirEntry, err error) error {
		require.NoError(t, err)
		assert.NotEqual(t, entry.Name(), "foo.txt")
		return nil
	})
	require.NoError(t, err)
}

func TestCreateExecUser(t *testing.T) {
	setupNetworking(t)

	image := imageConfigTestImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	const (
		testUser   = "buildbuddy"
		expectedID = "uid=1000 gid=1000"
	)
	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
		DockerUser:     testUser,
	}})
	require.NoError(t, err)

	// Pull
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)

	// Create
	err = c.Create(ctx, wd)
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		require.NoError(t, err)
	})

	// Exec
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", "printf 'uid=%s gid=%s\\n' \"$(id -u)\" \"$(id -g)\""},
	}
	res := c.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)

	assert.Empty(t, string(res.Stderr))
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, expectedID, strings.TrimSpace(string(res.Stdout)))
}

func TestCreateExecPauseUnpause(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)

	// Pull and create
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c.Create(ctx, wd)
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		require.NoError(t, err)
	})

	// Exec: start a bg process that increments a counter file every 10ms.
	const updateInterval = 10 * time.Millisecond
	cmd := &repb.Command{Arguments: []string{"sh", "-c", `
		printf 0 > count.txt
		(
			count=0
			while true; do
				count=$((count+1))
				printf '%d' "$count" > count.txt
				sleep ` + fmt.Sprintf("%f", updateInterval.Seconds()) + `
			done
		) &
	`}}
	res := c.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)

	t.Logf("Started update process in container")

	assert.Empty(t, string(res.Stderr))
	assert.Empty(t, string(res.Stdout))
	require.Equal(t, 0, res.ExitCode)

	readCounterFile := func() int {
		for {
			b, err := os.ReadFile(filepath.Join(wd, "count.txt"))
			require.NoError(t, err)
			s := string(b)
			if s == "" {
				// File is being written concurrently; retry
				continue
			}
			c, err := strconv.Atoi(s)
			require.NoError(t, err)
			return c
		}
	}

	waitUntilCounterIncremented := func() {
		var lastCount *int
		for {
			count := readCounterFile()
			if lastCount != nil && count > *lastCount {
				return
			}
			lastCount = &count
			time.Sleep(updateInterval)
		}
	}

	// Counter should be getting continually updated since we started a
	// background process in the container and we haven't paused yet.
	waitUntilCounterIncremented()

	// Pause
	err = c.Pause(ctx)
	require.NoError(t, err)

	// Counter should not be getting updated anymore since we're paused.
	d1 := readCounterFile()
	require.NotEmpty(t, d1)
	time.Sleep(updateInterval * 10)
	d2 := readCounterFile()
	require.Equal(t, d1, d2, "expected counter file not to be updated")

	// Unpause
	err = c.Unpause(ctx)
	require.NoError(t, err)

	// Counter should be getting continually updated again since we're unpaused.
	waitUntilCounterIncremented()
}

func TestCreateFailureHasStderr(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	// Create
	c, err := provider.New(ctx, &container.Init{
		Props: &platform.Properties{
			ContainerImage: image,
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c.Create(ctx, wd+"nonexistent")
	require.ErrorContains(t, err, "nonexistent")
}

func TestDevices(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	// Create
	c, err := provider.New(ctx, &container.Init{
		Props: &platform.Properties{
			ContainerImage: image,
		},
	})

	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})
	require.NoError(t, err)
	res := c.Run(ctx, &repb.Command{
		Arguments: []string{"sh", "-e", "-c", `
			# Print out device file types and major/minor device numbers
			stat -c '%n: %F (%t,%T)' /dev/null /dev/zero /dev/random /dev/urandom

			# Perform a bit of device I/O
			cat /dev/random | head -c1 >/dev/null
			cat /dev/urandom | head -c1 >/dev/null
			cat /dev/zero | head -c1 >/dev/null
			echo foo >/dev/null
		`},
	}, wd, oci.Credentials{})
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	expectedLines := []string{
		"/dev/null: character special file (1,3)",
		"/dev/zero: character special file (1,5)",
		"/dev/random: character special file (1,8)",
		"/dev/urandom: character special file (1,9)",
	}
	assert.Equal(t, strings.Join(expectedLines, "\n")+"\n", string(res.Stdout))
	assert.Equal(t, "", string(res.Stderr))
}

func TestSignal(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})

	cmd := &repb.Command{Arguments: []string{"sh", "-c", `
		trap 'echo "Got SIGTERM" && touch .SIGNALED && exit 1' TERM
		touch .STARTED
		sleep 999999999
	`}}

	go func() {
		// Wait for command to start
		err := disk.WaitUntilExists(ctx, filepath.Join(wd, ".STARTED"), disk.WaitOpts{Timeout: -1})
		require.NoError(t, err)
		// Send SIGTERM
		err = c.Signal(ctx, syscall.SIGTERM)
		require.NoError(t, err)
	}()

	res := c.Run(ctx, cmd, wd, oci.Credentials{})
	assert.NoError(t, res.Error)
	assert.Equal(t, "Got SIGTERM\n", string(res.Stdout))
	assert.Empty(t, string(res.Stderr))
}

func TestOfflineOCI(t *testing.T) {
	flags.Set(t, "executor.cgroup_stats_poll_interval", 25*time.Millisecond)
	flags.Set(t, "executor.oci.offline", true)
	flags.Set(t, "executor.oci.runtime_root", testfs.MakeTempDir(t))
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)
	buildRoot := testfs.MakeTempDir(t)
	t.Run("conflicting default", func(t *testing.T) {
		flags.Set(t, "executor.oci.default_network_mode", "bridge")
		_, err := ociruntime.NewProvider(env, buildRoot, testfs.MakeTempDir(t))
		require.ErrorContains(t, err, "conflicts")
	})
	provider, err := ociruntime.NewProvider(env, buildRoot, testfs.MakeTempDir(t))
	require.NoError(t, err)
	_, err = provider.New(t.Context(), &container.Init{Props: &platform.Properties{Network: "external"}})
	require.ErrorContains(t, err, "offline OCI executor")

	// Use a single-owner layer so this test also runs in a user namespace
	// with only one mapped UID/GID.
	path, err := runfiles.Rlocation(busyboxBinaryRlocationpath)
	require.NoError(t, err)
	bin, err := os.ReadFile(path)
	require.NoError(t, err)
	layer := testregistry.NewBytesLayer(t, testtar.EntriesBytes(t, []testtar.Entry{
		{Header: &tar.Header{Name: "bin/busybox", Mode: 0755, Typeflag: tar.TypeReg}, Data: bin},
		{Header: &tar.Header{Name: "bin/sleep", Linkname: "busybox", Typeflag: tar.TypeSymlink}},
	}))
	// A root whiteout can be the only entry in its layer. It must hide
	// earlier files without hiding the executable in the next layer.
	lower, err := crane.Layer(map[string][]byte{"old": []byte("hidden")})
	require.NoError(t, err)
	clearRoot, err := crane.Layer(map[string][]byte{".wh..wh..opq": nil})
	require.NoError(t, err)
	img, err := mutate.AppendLayers(empty.Image, lower, clearRoot, layer)
	require.NoError(t, err)
	reg := testregistry.Run(t, testregistry.Opts{})
	image := reg.Push(t, img, "offline:latest", nil)
	parentNet, err := os.Readlink("/proc/self/ns/net")
	require.NoError(t, err)
	parentPID, err := os.Readlink("/proc/self/ns/pid")
	require.NoError(t, err)
	// A Kubernetes pod may already have a seccomp filter. Mode 2 alone
	// wouldn't tell us whether the runtime installed the action filter.
	statusData, err := os.ReadFile("/proc/self/status")
	require.NoError(t, err)
	_, counts, found := strings.Cut(string(statusData), "Seccomp_filters:")
	require.True(t, found)
	var parentFilters int
	_, err = fmt.Sscan(counts, &parentFilters)
	require.NoError(t, err)
	for _, method := range []string{"Run", "CreateExec"} {
		t.Run(method, func(t *testing.T) {
			ctx := t.Context()
			wd := testfs.MakeDirAll(t, buildRoot, method)
			require.NoError(t, os.WriteFile(filepath.Join(wd, "input"), []byte("hello"), 0644))
			c, err := provider.New(ctx, &container.Init{
				Props: &platform.Properties{ContainerImage: image},
				Task: &repb.ScheduledTask{SchedulingMetadata: &scpb.SchedulingMetadata{
					CgroupSettings: &scpb.CgroupSettings{PidsMax: proto.Int64(256)},
				}},
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, c.Remove(env.GetServerContext())) })

			cmd := &repb.Command{Arguments: []string{"/bin/busybox", "sh", "-ec", `
				b=/bin/busybox
				$b readlink /proc/self/ns/net
				$b readlink /proc/self/ns/pid
				test "$($b readlink /proc/1/ns/pid)" = "$($b readlink /proc/self/ns/pid)"
				$b awk '/^Seccomp_filters:/ {print $2}' /proc/self/status
				$b grep -qx '0::/' /proc/self/cgroup
				$b awk -F: 'NR > 2 {print $1}' /proc/net/dev
				$b grep -q 127.0.0.1 /proc/net/fib_trie
				$b cat /sys/fs/cgroup/pids.max
				test ! -e /old
				$b cat input > output
				# Allow the executor to sample the live action cgroup.
				$b sleep 0.2
			`}}
			var res *interfaces.CommandResult
			if method == "Run" {
				res = c.Run(ctx, cmd, wd, oci.Credentials{})
			} else {
				require.NoError(t, c.PullImage(ctx, oci.Credentials{}))
				require.NoError(t, c.Create(ctx, wd))
				res = c.Exec(ctx, cmd, &interfaces.Stdio{})
			}
			require.NoError(t, res.Error, "stderr: %s", res.Stderr)
			require.Zero(t, res.ExitCode, "stdout: %s stderr: %s", res.Stdout, res.Stderr)
			fields := strings.Fields(string(res.Stdout))
			require.Len(t, fields, 5)
			assert.NotEqual(t, parentNet, fields[0])
			assert.NotEqual(t, parentPID, fields[1])
			actionFilters, err := strconv.Atoi(fields[2])
			require.NoError(t, err)
			assert.Greater(t, actionFilters, parentFilters)
			assert.Equal(t, []string{"lo", "256"}, fields[3:])
			assert.Positive(t, res.UsageStats.GetCpuNanos())
			assert.Positive(t, res.UsageStats.GetPeakMemoryBytes())
			output, err := os.ReadFile(filepath.Join(wd, "output"))
			require.NoError(t, err)
			assert.Equal(t, "hello", string(output))
		})
	}
}

func TestNetworking(t *testing.T) {
	setupNetworking(t)

	// Note: busybox has ping, but it fails with 'permission denied (are you
	// root?)' This is fixed by adding CAP_NET_RAW but we don't want to do this.
	// So just use the net-tools image which doesn't have this issue for
	// whatever reason (presumably it's some difference in the ping
	// implementation) - it's enough to just set `net.ipv4.ping_group_range`.
	// (Note that podman has this same issue.)
	image := netToolsImage(t)

	for _, tc := range []struct {
		name                       string
		defaultNetworkFlag         string
		networkProp                string
		dockerNetworkProp          string
		userspaceNetworking        bool
		expectExternalConnectivity bool
	}{
		{
			name:                       "default enabled",
			expectExternalConnectivity: true,
		},
		{
			name:                       "enabled explicitly via prop",
			dockerNetworkProp:          "bridge",
			expectExternalConnectivity: true,
		},
		{
			name:              "disabled via network prop overrides dockerNetwork",
			networkProp:       "off",
			dockerNetworkProp: "bridge",
		},
		{
			name:              "disabled via dockerNetwork none",
			dockerNetworkProp: "none",
		},
		{
			name:                       "disabled via flag",
			defaultNetworkFlag:         "off",
			expectExternalConnectivity: false,
		},
		{
			name:                       "disabled via flag but overridden via prop",
			defaultNetworkFlag:         "off",
			dockerNetworkProp:          "bridge",
			expectExternalConnectivity: true,
		},
		{
			name:                       "userspace networking",
			userspaceNetworking:        true,
			expectExternalConnectivity: true,
		},
		{
			name:                       "userspace networking disabled via flag",
			defaultNetworkFlag:         "off",
			userspaceNetworking:        true,
			expectExternalConnectivity: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := testenv.GetTestEnv(t)
			installLeaserInEnv(t, env)
			installFileCacheInEnv(t, env)

			runtimeRoot := testfs.MakeTempDir(t)
			flags.Set(t, "executor.network_stats_enabled", true)
			flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
			if tc.defaultNetworkFlag != "" {
				flags.Set(t, "executor.oci.default_network_mode", tc.defaultNetworkFlag)
			}
			flags.Set(t, "executor.userspace_networking", tc.userspaceNetworking)

			buildRoot := testfs.MakeTempDir(t)
			cacheRoot := testfs.MakeTempDir(t)

			provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
			require.NoError(t, err)
			wd := testfs.MakeDirAll(t, buildRoot, "work")

			c, err := provider.New(ctx, &container.Init{
				Props: &platform.Properties{
					ContainerImage: image,
					Network:        tc.networkProp,
					DockerNetwork:  tc.dockerNetworkProp,
				},
				Task: &repb.ScheduledTask{ExecutionTask: &repb.ExecutionTask{}},
			})
			require.NoError(t, err)
			t.Cleanup(func() {
				err := c.Remove(ctx)
				require.NoError(t, err)
			})

			// Run
			cmd := &repb.Command{
				Arguments: []string{"sh", "-c", `
					# Should still have a loopback device available.
					if ping -c1 -W1 $(hostname) >&2 ; then
						echo PING_LOOPBACK_OK=true
					else
						echo PING_LOOPBACK_OK=false
					fi
					if ping -c1 -W2 8.8.8.8 >&2 ; then
						echo PING_EXTERNAL_OK=true
					else
						echo PING_EXTERNAL_OK=false
					fi
				`},
			}
			res := c.Run(ctx, cmd, wd, oci.Credentials{})
			require.NoError(t, res.Error)
			t.Logf("stderr: %s", string(res.Stderr))
			if tc.expectExternalConnectivity {
				assert.Equal(t, "PING_LOOPBACK_OK=true\nPING_EXTERNAL_OK=true\n", string(res.Stdout))
				assert.GreaterOrEqual(t, res.UsageStats.GetNetworkStats().GetBytesSent(), int64(100))
				assert.GreaterOrEqual(t, res.UsageStats.GetNetworkStats().GetBytesReceived(), int64(100))
			} else {
				assert.Equal(t, "PING_LOOPBACK_OK=true\nPING_EXTERNAL_OK=false\n", string(res.Stdout))
				assert.Equal(t, int64(0), res.UsageStats.GetNetworkStats().GetBytesSent())
				assert.Equal(t, int64(0), res.UsageStats.GetNetworkStats().GetBytesReceived())
			}
		})
	}
}

func TestUser(t *testing.T) {
	setupNetworking(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)

	for _, test := range []struct {
		name       string
		props      *platform.Properties
		expectedID string
	}{
		{
			name: "Busybox/Default",
			props: &platform.Properties{
				ContainerImage: busyboxImage(t),
			},
			expectedID: "uid=0(root) gid=0(root) groups=0(root)",
		},
		{
			name: "Busybox/UnknownUID",
			props: &platform.Properties{
				ContainerImage: busyboxImage(t),
				DockerUser:     "2024",
			},
			expectedID: "uid=2024 gid=0(root) groups=0(root)",
		},
		{
			name: "Busybox/UnknownUIDAndGID",
			props: &platform.Properties{
				ContainerImage: busyboxImage(t),
				DockerUser:     "2024:2024",
			},
			expectedID: "uid=2024 gid=2024 groups=2024",
		},
		{
			name: "TestImage/ForceRoot",
			props: &platform.Properties{
				ContainerImage:  imageConfigTestImage(t),
				DockerForceRoot: true,
			},
			// With force-root, we only specify uid=0, and no gid.
			// So we should be running with all groups that uid 0 is a part of.
			expectedID: "uid=0(root) gid=0(root) groups=0(root),1(bin),2(daemon),3(sys),4(adm),6(disk),10(wheel),11(floppy),20(dialout),26(tape),27(video)",
		},
		{
			name: "TestImage/DefaultToImageUSER",
			props: &platform.Properties{
				ContainerImage: imageConfigTestImage(t),
			},
			// There's a USER directive specifying that buildbuddy should be
			// used, so this should override the default (root).
			expectedID: "uid=1000(buildbuddy) gid=1000(buildbuddy) groups=1000(buildbuddy)",
		},
		{
			name: "TestImage/UserProp=buildbuddy",
			props: &platform.Properties{
				ContainerImage: imageConfigTestImage(t),
				DockerUser:     "buildbuddy",
			},
			expectedID: "uid=1000(buildbuddy) gid=1000(buildbuddy) groups=1000(buildbuddy)",
		},
		{
			name: "TestImage/UserProp=1001(basil)",
			props: &platform.Properties{
				ContainerImage: imageConfigTestImage(t),
				DockerUser:     "1001",
			},
			expectedID: "uid=1001(basil) gid=1001(basil) groups=1001(basil),1002(auxgroup)",
		},
		{
			name: "TestImage/UserProp=basil:basil",
			props: &platform.Properties{
				ContainerImage: imageConfigTestImage(t),
				DockerUser:     "basil:basil",
			},
			// Extra groups aren't included when explicitly setting a group ID
			expectedID: "uid=1001(basil) gid=1001(basil) groups=1001(basil)",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			wd := testfs.MakeDirAll(t, buildRoot, uuid.New())
			c, err := provider.New(ctx, &container.Init{Props: test.props})
			require.NoError(t, err)
			t.Cleanup(func() {
				err := c.Remove(ctx)
				require.NoError(t, err)
			})
			cmd := &repb.Command{Arguments: []string{"id"}}
			res := c.Run(ctx, cmd, wd, oci.Credentials{})
			require.NoError(t, res.Error)
			assert.Equal(t, test.expectedID, strings.TrimSpace(string(res.Stdout)))
			assert.Empty(t, string(res.Stderr))
			assert.Equal(t, 0, res.ExitCode)
		})
	}

}

func TestOverlayfsEdgeCases(t *testing.T) {
	setupNetworking(t)

	image := imageConfigTestImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})

	// Run
	cmd := &repb.Command{Arguments: []string{"sh", "-c", `
		test "$(cat /test/foo)" -eq 2 || echo >&2 "/test/foo contains $(cat /test/foo) but should contain '2'"
		test -e /test/DELETED_DIR && echo >&2 "/test/DELETED_DIR unexpectedly exists"
		test -e /test/DELETED_FILE && echo >&2 "/test/DELETED_FILE unexpectedly exists"
		exit 0
	`}}
	res := c.Run(ctx, cmd, wd, oci.Credentials{})
	require.NoError(t, res.Error)
	assert.Empty(t, string(res.Stdout))
	assert.Empty(t, string(res.Stderr))
	assert.Equal(t, 0, res.ExitCode)
}

func TestHighLayerCount(t *testing.T) {
	// Load busybox oci image
	busyboxImg := testregistry.ImageFromRlocationpath(t, busyboxImageRlocationpath)

	for _, tc := range []struct {
		layerCount int
	}{
		{layerCount: 5},
		{layerCount: 20},
		{layerCount: 21},
		{layerCount: 58},
		{layerCount: 128},
	} {
		// Note that the "busybox" oci image has 1 layer
		// and the following tests will add more layers on top of it.
		t.Run(fmt.Sprintf("1And%dLayers", tc.layerCount), func(t *testing.T) {
			// Create new layers on top of busybox
			var lastContent string
			var layers []ctr.Layer
			for i := range tc.layerCount {
				lastContent = fmt.Sprintf("layer %d", i)
				content := []byte(lastContent)

				layer, err := crane.Layer(map[string][]byte{
					"a.txt": content,
				})
				require.NoError(t, err)

				layers = append(layers, layer)
			}
			testImg, err := mutate.AppendLayers(busyboxImg, layers...)
			require.NoError(t, err)

			// Start registry and push our new image there
			reg := testregistry.Run(t, testregistry.Opts{})
			imageRef := reg.Push(t, testImg, "foo:latest", nil)

			// Start container to verify content
			setupNetworking(t)
			ctx := context.Background()
			env := testenv.GetTestEnv(t)
			installLeaserInEnv(t, env)
			installFileCacheInEnv(t, env)
			buildRoot := testfs.MakeTempDir(t)
			cacheRoot := testfs.MakeTempDir(t)
			provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
			require.NoError(t, err)
			wd := testfs.MakeDirAll(t, buildRoot, "work")
			c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
				ContainerImage: imageRef,
			}})
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, c.Remove(ctx))
			})
			cmd := &repb.Command{Arguments: []string{"sh", "-c", `cat /a.txt`}}
			res := c.Run(ctx, cmd, wd, oci.Credentials{})
			require.NoError(t, res.Error)
			// Verify last layer wins
			assert.Equal(t, lastContent, string(res.Stdout))
			assert.Empty(t, string(res.Stderr))
			assert.Equal(t, 0, res.ExitCode)
		})
	}
}

func TestEntrypoint(t *testing.T) {
	setupNetworking(t)
	// Load busybox oci image
	busyboxImg := testregistry.ImageFromRlocationpath(t, busyboxImageRlocationpath)
	// Mutate the image with an ENTRYPOINT directive which sets an env var
	// that we expect to be visible in the command
	cfg, err := busyboxImg.ConfigFile()
	require.NoError(t, err)
	cfg = cfg.DeepCopy()
	cfg.Config.Entrypoint = []string{"env", "FOO=bar"}
	img, err := mutate.ConfigFile(busyboxImg, cfg)
	require.NoError(t, err)
	// Start a test registry and push the mutated busybox image to it
	reg := testregistry.Run(t, testregistry.Opts{})
	image := reg.Push(t, img, "test-entrypoint:latest", nil)
	// Set up the container
	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)
	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)
	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")
	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})

	res := c.Run(ctx, &repb.Command{
		Arguments: []string{"sh", "-c", "echo $FOO"},
	}, wd, oci.Credentials{})

	require.NoError(t, res.Error)
	assert.Equal(t, "bar\n", string(res.Stdout))
}

func TestFileOwnership(t *testing.T) {
	setupNetworking(t)
	// Load busybox oci image
	busyboxImg := testregistry.ImageFromRlocationpath(t, busyboxImageRlocationpath)
	// Append a layer with a file, dir, and symlink that are owned by a
	// non-root user
	layer := testregistry.NewBytesLayer(t, testtar.EntriesBytes(
		t,
		[]testtar.Entry{
			{
				Header: &tar.Header{
					Name:     "/foo.txt",
					Gid:      1000,
					Uid:      1000,
					Mode:     0644,
					Typeflag: tar.TypeReg,
				},
			},
			{
				Header: &tar.Header{
					Name:     "/bar",
					Gid:      1000,
					Uid:      1000,
					Mode:     0755,
					Typeflag: tar.TypeDir,
				},
			},
			{
				Header: &tar.Header{
					Name:     "/baz.ln",
					Gid:      1000,
					Uid:      1000,
					Mode:     0644,
					Typeflag: tar.TypeSymlink,
					Linkname: "foo.txt",
				},
			},
			{
				Header: &tar.Header{
					Name:     "/qux.hardlink",
					Typeflag: tar.TypeLink,
					Linkname: "/foo.txt",
				},
			},
		},
	))
	img, err := mutate.AppendLayers(busyboxImg, layer)
	require.NoError(t, err)
	// Start a test registry and push the mutated busybox image to it
	reg := testregistry.Run(t, testregistry.Opts{})
	image := reg.Push(t, img, "test-file-ownership:latest", nil)
	// Set up the container
	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)
	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)
	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")
	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})

	res := c.Run(ctx, &repb.Command{
		Arguments: []string{"stat", "-c", "%n: %u %g", "/foo.txt", "/bar", "/baz.ln", "/qux.hardlink"},
	}, wd, oci.Credentials{})

	require.NoError(t, res.Error)
	require.Empty(t, string(res.Stderr))
	assert.Equal(
		t,
		"/foo.txt: 1000 1000\n/bar: 1000 1000\n/baz.ln: 1000 1000\n/qux.hardlink: 1000 1000\n",
		string(res.Stdout),
	)
}

func TestPathSanitization(t *testing.T) {
	setupNetworking(t)
	for _, test := range []struct {
		Name          string
		Tar           []byte
		ExpectedError string
	}{
		{
			Name: "entry name",
			Tar: testtar.EntryBytes(t, &tar.Header{
				Name:     "../foo.txt",
				Uid:      os.Getuid(),
				Gid:      os.Getgid(),
				Typeflag: tar.TypeReg,
			}, nil),
			ExpectedError: "invalid tar header: name",
		},
		{
			Name: "hardlink target",
			Tar: testtar.EntryBytes(t, &tar.Header{
				Name:     "/foo.txt",
				Linkname: "../test-link-target",
				Typeflag: tar.TypeLink,
			}, nil),
			ExpectedError: "invalid tar header: link name",
		},
	} {
		t.Run(test.Name, func(t *testing.T) {
			cacheRoot := testfs.MakeTempDir(t)
			testfs.WriteAllFileContents(t, cacheRoot, map[string]string{
				"test-link-target": "Hello",
			})
			layer := testregistry.NewBytesLayer(t, test.Tar)
			image := pushSingleLayerImage(t, "test-path-sanitization:latest", layer)

			// Make sure we get an error when pulling this image.
			ctx := context.Background()
			lockedImg, err := newImageStoreForTest(t, cacheRoot).PullAndLockImage(ctx, image, oci.Credentials{}, false)
			if lockedImg != nil {
				defer lockedImg.Unlock()
			}
			require.Error(t, err)
			assert.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %T", err)
			assert.Contains(t, err.Error(), test.ExpectedError)
		})
	}
}

func newImageStoreForTest(t *testing.T, layerDir string) *ociruntime.ImageStore {
	te := testenv.GetTestEnv(t)
	resolver, err := oci.NewResolver(te)
	require.NoError(t, err)
	fcDir := testfs.MakeTempDir(t)
	fc, err := filecache.NewFileCache(fcDir, 1_000_000_000, false)
	require.NoError(t, err)
	t.Cleanup(func() { fc.Close() })
	fc.WaitForDirectoryScanToComplete()
	imageStore, err := ociruntime.NewImageStore(resolver, layerDir, fc)
	require.NoError(t, err)
	return imageStore
}

func pushSingleLayerImage(t *testing.T, name string, layer ctr.Layer) string {
	img, err := mutate.AppendLayers(empty.Image, layer)
	require.NoError(t, err)
	reg := testregistry.Run(t, testregistry.Opts{})
	return reg.Push(t, img, name, nil)
}

func pullSingleLayerImage(t *testing.T, image string) *ociruntime.LockedImage {
	lockedImg, err := newImageStoreForTest(t, testfs.MakeTempDir(t)).PullAndLockImage(context.Background(), image, oci.Credentials{}, false)
	require.NoError(t, err)
	require.NotNil(t, lockedImg)
	t.Cleanup(lockedImg.Unlock)
	return lockedImg
}

func singleLayerPath(t testing.TB, lockedImg *ociruntime.LockedImage) string {
	t.Helper()
	require.NotNil(t, lockedImg)
	require.Len(t, lockedImg.Layers, 1)
	return lockedImg.Layers[0].Path
}

// TestImageStoreRejectsLayerSymlinkEscape verifies that layer extraction cannot
// write through symlinks created by earlier entries in the same archive.
func TestImageStoreRejectsLayerSymlinkEscape(t *testing.T) {
	setupNetworking(t)

	// Cover both absolute symlink targets and relative targets that walk out of
	// the layer unpack directory.
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T) (layerDir, linkname, escapeFile string)
	}{
		{
			name: "absolute link",
			setup: func(t *testing.T) (string, string, string) {
				escapeDir := testfs.MakeTempDir(t)
				escapeFile := filepath.Join(escapeDir, "pwned.txt")
				return testfs.MakeTempDir(t), escapeFile, escapeFile
			},
		},
		{
			name: "relative link",
			setup: func(t *testing.T) (string, string, string) {
				rootDir := testfs.MakeTempDir(t)
				layerDir := filepath.Join(rootDir, "layers")
				escapeDir := filepath.Join(rootDir, "escape")
				require.NoError(t, os.MkdirAll(escapeDir, 0755))
				escapeFile := filepath.Join(escapeDir, "pwned.txt")
				// Extracted layers are unpacked below v4/<algorithm>/<digest>.tmp.
				// Compute the relative symlink target from that depth so the test
				// keeps pointing at the escape dir if the root path changes.
				unpackDir := filepath.Join(layerDir, "v4", "sha256", "layer.tmp")
				linkname, err := filepath.Rel(unpackDir, escapeFile)
				require.NoError(t, err)
				require.Equal(t, escapeFile, filepath.Clean(filepath.Join(unpackDir, linkname)))
				return layerDir, linkname, escapeFile
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			uid := os.Getuid()
			gid := os.Getgid()
			layerDir, linkname, escapeFile := tc.setup(t)
			// The first entry creates the escape symlink; the second entry tries
			// to extract a regular file through that same path.
			layerTar := testtar.EntriesBytes(t, []testtar.Entry{
				{
					Header: &tar.Header{
						Name:     "pwned.txt",
						Typeflag: tar.TypeSymlink,
						Linkname: linkname,
						Uid:      uid,
						Gid:      gid,
					},
				},
				{
					Header: &tar.Header{
						Name:     "pwned.txt",
						Typeflag: tar.TypeReg,
						Mode:     0644,
						Uid:      uid,
						Gid:      gid,
					},
					Data: []byte("pwned"),
				},
			})
			layer := testregistry.NewBytesLayer(t, layerTar)
			image := pushSingleLayerImage(t, "test-layer-symlink-escape:latest", layer)

			lockedImg, err := newImageStoreForTest(t, layerDir).PullAndLockImage(context.Background(), image, oci.Credentials{}, false)
			if lockedImg != nil {
				defer lockedImg.Unlock()
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), "create file")
			assert.Contains(t, err.Error(), "pwned.txt")

			// The pull should fail before anything is written outside the layer
			// destination, regardless of how the symlink target was spelled.
			_, err = os.Stat(escapeFile)
			assert.True(t, os.IsNotExist(err), "file outside layer destination should not be created")
		})
	}
}

// singleFileLayerTar returns a tar archive containing just file.txt with the
// given content.
func singleFileLayerTar(t *testing.T, content string) []byte {
	return testtar.EntryBytes(t, &tar.Header{
		Name:     "file.txt",
		Typeflag: tar.TypeReg,
		Mode:     0644,
		Size:     int64(len(content)),
		Uid:      os.Getuid(),
		Gid:      os.Getgid(),
	}, []byte(content))
}

// TestImageStoreRejectsLayerWithMismatchedDiffID checks that a layer whose
// content doesn't match its DiffID isn't cached.
func TestImageStoreRejectsLayerWithMismatchedDiffID(t *testing.T) {
	setupNetworking(t)

	realTar := singleFileLayerTar(t, "real")
	for _, tc := range []struct {
		name     string
		otherTar []byte
	}{
		{
			name:     "different_content",
			otherTar: singleFileLayerTar(t, "other"),
		},
		{
			// The tar entries match, but bytes after the end-of-archive marker
			// aren't covered by the claimed DiffID.
			name:     "unhashed_trailing_bytes",
			otherTar: append(slices.Clone(realTar), []byte("trailing")...),
		},
	} {
		for _, evictionEnabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/eviction=%t", tc.name, evictionEnabled), func(t *testing.T) {
				flags.Set(t, "executor.oci.image_eviction_enabled", evictionEnabled)
				ctx := context.Background()

				realLayer := testregistry.NewBytesLayer(t, realTar)
				realDiffID, err := realLayer.DiffID()
				require.NoError(t, err)
				realImage := pushSingleLayerImage(t, "test-real:latest", realLayer)

				// Config lists the real layer's DiffID for a different blob.
				otherImg, err := mutate.AppendLayers(empty.Image, testregistry.NewBytesLayer(t, tc.otherTar))
				require.NoError(t, err)
				cfg, err := otherImg.ConfigFile()
				require.NoError(t, err)
				cfg = cfg.DeepCopy()
				cfg.RootFS.DiffIDs = []ctr.Hash{realDiffID}
				otherImg, err = mutate.ConfigFile(otherImg, cfg)
				require.NoError(t, err)
				reg := testregistry.Run(t, testregistry.Opts{})
				otherImage := reg.Push(t, otherImg, "test-mismatched-diffid:latest", nil)

				layersDir := testfs.MakeTempDir(t)
				store := newImageStoreForTest(t, layersDir)

				lockedOther, err := store.PullAndLockImage(ctx, otherImage, oci.Credentials{}, false)
				if lockedOther != nil {
					defer lockedOther.Unlock()
				}
				require.Error(t, err, "pulling an image with a mismatched DiffID should fail")
				assert.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %v", err)
				_, err = os.Stat(filepath.Join(layersDir, "v4", "sha256", realDiffID.Hex))
				assert.True(t, os.IsNotExist(err), "nothing should be cached at the real layer's DiffID path")

				lockedReal, err := store.PullAndLockImage(ctx, realImage, oci.Credentials{}, false)
				require.NoError(t, err)
				defer lockedReal.Unlock()
				b, err := os.ReadFile(filepath.Join(singleLayerPath(t, lockedReal), "file.txt"))
				require.NoError(t, err)
				assert.Equal(t, "real", string(b))
			})
		}
	}
}

// TestImageStoreAcceptsLayerWithTrailingBytes verifies that the DiffID check
// covers the whole uncompressed stream, including any bytes after the tar
// end-of-archive marker.
func TestImageStoreAcceptsLayerWithTrailingBytes(t *testing.T) {
	setupNetworking(t)

	// Many tar writers pad archives with extra zero blocks; the DiffID
	// covers that padding too.
	layerTar := append(singleFileLayerTar(t, "hello"), make([]byte, 8192)...)
	image := pushSingleLayerImage(t, "test-trailing-bytes:latest", testregistry.NewBytesLayer(t, layerTar))

	lockedImg := pullSingleLayerImage(t, image)
	b, err := os.ReadFile(filepath.Join(singleLayerPath(t, lockedImg), "file.txt"))
	require.NoError(t, err)
	assert.Equal(t, "hello", string(b))
}

// TestImageStorePreservesLayerDirectoryModeBits ensures that the os.Root-backed
// fsync helpers keep tar special mode bits intact.
func TestImageStorePreservesLayerDirectoryModeBits(t *testing.T) {
	setupNetworking(t)

	uid := os.Getuid()
	gid := os.Getgid()
	// os.Root create APIs only accept permission bits, so extraction needs to
	// apply setuid, setgid, and sticky bits after creating each entry.
	layer := testregistry.NewBytesLayer(t, testtar.EntriesBytes(t, []testtar.Entry{
		{
			Header: &tar.Header{
				Name:     "sticky-dir",
				Typeflag: tar.TypeDir,
				Mode:     01777,
				Uid:      uid,
				Gid:      gid,
			},
		},
		{
			Header: &tar.Header{
				Name:     "setgid-dir",
				Typeflag: tar.TypeDir,
				Mode:     02775,
				Uid:      uid,
				Gid:      gid,
			},
		},
		{
			Header: &tar.Header{
				Name:     "setuid-file",
				Typeflag: tar.TypeReg,
				Mode:     04755,
				Uid:      uid,
				Gid:      gid,
			},
			Data: []byte("setuid"),
		},
	}))
	image := pushSingleLayerImage(t, "test-layer-directory-mode-bits:latest", layer)
	lockedImg := pullSingleLayerImage(t, image)
	layerPath := singleLayerPath(t, lockedImg)

	for _, tc := range []struct {
		name string
		mode os.FileMode
	}{
		{name: "sticky-dir", mode: os.ModeSticky | 0777},
		{name: "setgid-dir", mode: os.ModeSetgid | 0775},
		{name: "setuid-file", mode: os.ModeSetuid | 0755},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info, err := os.Stat(filepath.Join(layerPath, tc.name))
			require.NoError(t, err)
			// Compare only the permission and special bits controlled by the tar
			// header; other os.FileMode bits describe the file type.
			assert.Equal(t, tc.mode, info.Mode()&(os.ModePerm|os.ModeSticky|os.ModeSetgid|os.ModeSetuid))
		})
	}
}

// TestImageStoreAppliesLayerRootOwnership covers the tar entry for ".", which
// represents the extracted layer directory itself.
func TestImageStoreAppliesLayerRootOwnership(t *testing.T) {
	setupNetworking(t)

	uid := os.Getuid()
	gid := os.Getgid()
	// Pick a group distinct from the process default so the assertion proves that
	// extraction applied the root directory header instead of leaving defaults.
	groups, err := os.Getgroups()
	require.NoError(t, err)
	for _, groupID := range groups {
		if groupID != gid {
			gid = groupID
			break
		}
	}
	if gid == os.Getgid() {
		if os.Getuid() != 0 {
			t.Skip("no alternate group available to test layer root ownership")
		}
		gid++
	}
	layer := testregistry.NewBytesLayer(t, testtar.EntryBytes(t, &tar.Header{
		Name:     ".",
		Typeflag: tar.TypeDir,
		Mode:     0755,
		Uid:      uid,
		Gid:      gid,
	}, nil))
	image := pushSingleLayerImage(t, "test-layer-root-ownership:latest", layer)
	lockedImg := pullSingleLayerImage(t, image)

	var st syscall.Stat_t
	require.NoError(t, syscall.Stat(singleLayerPath(t, lockedImg), &st))
	assert.Equal(t, uid, int(st.Uid))
	assert.Equal(t, gid, int(st.Gid))
}

// TestImageStoreExtractsWhiteouts verifies OCI whiteout translation through
// the os.Root-backed fsync helpers.
func TestImageStoreExtractsWhiteouts(t *testing.T) {
	dir := testfs.MakeTempDir(t)
	// Whiteout extraction depends on filesystem and privilege support for the
	// user.overlay.opaque xattr and character device nodes.
	if err := syscall.Setxattr(dir, "user.overlay.opaque", []byte{'y'}, 0); err != nil {
		t.Skipf("setting user.overlay.opaque requires whiteout xattr support: %s", err)
	}
	if err := syscall.Mknod(filepath.Join(dir, "deleted"), syscall.S_IFCHR, 0); err != nil {
		t.Skipf("creating overlayfs whiteout marker requires mknod support: %s", err)
	}

	uid := os.Getuid()
	gid := os.Getgid()
	// OCI represents deletions with .wh.* archive entries. Extraction converts
	// those marker entries into overlayfs metadata in the unpacked layer.
	layer := testregistry.NewBytesLayer(t, testtar.EntriesBytes(t, []testtar.Entry{
		{
			Header: &tar.Header{
				Name:     "opaque",
				Typeflag: tar.TypeDir,
				Mode:     0755,
				Uid:      uid,
				Gid:      gid,
			},
		},
		{
			Header: &tar.Header{
				Name:     "opaque/.wh..wh..opq",
				Typeflag: tar.TypeReg,
				Mode:     0644,
				Uid:      uid,
				Gid:      gid,
			},
		},
		{
			Header: &tar.Header{
				Name:     ".wh.deleted",
				Typeflag: tar.TypeReg,
				Mode:     0644,
				Uid:      uid,
				Gid:      gid,
			},
		},
	}))
	image := pushSingleLayerImage(t, "test-layer-whiteouts:latest", layer)
	lockedImg := pullSingleLayerImage(t, image)
	layerPath := singleLayerPath(t, lockedImg)

	t.Run("merged view", func(t *testing.T) {
		// Check the merged view, not just the metadata on the upper layer.
		lower := testfs.MakeTempDir(t)
		testfs.WriteAllFileContents(t, lower, map[string]string{
			"opaque/old": "hidden",
			"deleted":    "hidden",
			"keep":       "visible",
		})
		merged := testfs.MakeTempDir(t)
		opts := fmt.Sprintf("lowerdir=%s:%s,userxattr", layerPath, lower)
		err := unix.Mount("overlay", merged, "overlay", unix.MS_RDONLY, opts)
		if errors.Is(err, unix.EPERM) {
			t.Skip("mounting overlayfs requires mount permissions")
		}
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, unix.Unmount(merged, 0)) })
		require.FileExists(t, filepath.Join(merged, "keep"))
		require.DirExists(t, filepath.Join(merged, "opaque"))
		for _, name := range []string{"opaque/old", "deleted"} {
			_, err := os.Stat(filepath.Join(merged, name))
			require.ErrorIs(t, err, os.ErrNotExist)
		}
	})

	// Exporting the layer must preserve both kinds of deletion.
	var buf bytes.Buffer
	require.NoError(t, ociconv.OverlayfsLayerToTarball(t.Context(), &buf, layerPath))
	tr := tar.NewReader(&buf)
	var names []string
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		if hdr.Name == "opaque" {
			assert.Equal(t, byte(tar.TypeDir), hdr.Typeflag)
			assert.Equal(t, int64(0755), hdr.Mode)
			assert.Equal(t, uid, hdr.Uid)
			assert.Equal(t, gid, hdr.Gid)
		}
		names = append(names, hdr.Name)
	}
	require.Contains(t, names, "opaque")
	require.Contains(t, names, "opaque/.wh..wh..opq")
	require.Contains(t, names, ".wh.deleted")

	// File whiteouts should become character-device deletion markers, and the
	// original .wh.* archive entry should not be left behind.
	var st syscall.Stat_t
	whiteoutPath := filepath.Join(layerPath, "deleted")
	require.NoError(t, syscall.Lstat(whiteoutPath, &st))
	assert.Equal(t, uint32(syscall.S_IFCHR), st.Mode&syscall.S_IFMT)
	assert.Equal(t, uint64(0), uint64(st.Rdev))
	_, err := os.Lstat(filepath.Join(layerPath, ".wh.deleted"))
	assert.True(t, os.IsNotExist(err), "whiteout marker should be represented as the deleted path")
}

func TestImageStoreTracksUncompressedLayerSize(t *testing.T) {
	setupNetworking(t)

	flags.Set(t, "executor.oci.image_eviction_enabled", true)

	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	resolver, err := oci.NewResolver(te)
	require.NoError(t, err)
	require.NotNil(t, resolver)

	content := strings.Repeat("A", 4_000_000)
	layerTar := testtar.EntryBytes(t, &tar.Header{
		Name:     "compressible.txt",
		Typeflag: tar.TypeReg,
		Mode:     0644,
		Uid:      os.Getuid(),
		Gid:      os.Getgid(),
	}, []byte(content))
	layer := testregistry.NewBytesLayer(t, layerTar)
	diffID, err := layer.DiffID()
	require.NoError(t, err)

	uncompressedReader, err := layer.Uncompressed()
	require.NoError(t, err)
	uncompressedSize, err := io.Copy(io.Discard, uncompressedReader)
	require.NoError(t, err)
	require.NoError(t, uncompressedReader.Close())

	compressedSize, err := layer.Size()
	require.NoError(t, err)
	require.Less(t, compressedSize, uncompressedSize)

	img, err := mutate.AppendLayers(empty.Image, layer)
	require.NoError(t, err)
	reg := testregistry.Run(t, testregistry.Opts{})
	image := reg.Push(t, img, "test-uncompressed-layer-size:latest", nil)

	layerDir := testfs.MakeTempDir(t)
	fcDir := testfs.MakeTempDir(t)
	fc, err := filecache.NewFileCache(fcDir, 1_000_000_000, false)
	require.NoError(t, err)
	t.Cleanup(func() { fc.Close() })
	fc.WaitForDirectoryScanToComplete()

	imageStore, err := ociruntime.NewImageStore(resolver, layerDir, fc)
	require.NoError(t, err)

	lockedImg, err := imageStore.PullAndLockImage(ctx, image, oci.Credentials{}, false)
	require.NoError(t, err)
	require.NotNil(t, lockedImg)
	defer lockedImg.Unlock()

	var pulledLayer *ociruntime.ImageLayer
	for _, layer := range lockedImg.Layers {
		if layer.DiffID == diffID {
			pulledLayer = layer
			break
		}
	}
	require.NotNil(t, pulledLayer)
	assert.Equal(t, uncompressedSize, pulledLayer.EstimatedDiskUsageBytes)
	assert.Greater(t, pulledLayer.EstimatedDiskUsageBytes, compressedSize)
}

func TestPersistentWorker(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	// Create workspace with testworker binary
	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)
	ws, err := workspace.New(env, buildRoot, &workspace.Opts{Preserve: true})
	require.NoError(t, err)
	testworkerPath, err := runfiles.Rlocation(testworkerRlocationpath)
	require.NoError(t, err)
	testfs.CopyFile(t, testworkerPath, ws.Path(), "testworker")

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage:      image,
		PersistentWorkerKey: "abc123",
	}})
	require.NoError(t, err)

	// Pull and create
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c.Create(ctx, ws.Path())
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		require.NoError(t, err)
	})

	// Prepare a static response that the persistent worker will return on each
	// request.
	responseBase64 := ""
	{
		rsp := &wkpb.WorkResponse{
			Output:   "test-output",
			ExitCode: 42,
		}
		b, err := proto.Marshal(rsp)
		require.NoError(t, err)
		size := make([]byte, binary.MaxVarintLen64)
		n := binary.PutUvarint(size, uint64(len(b)))
		responseBase64 = base64.StdEncoding.EncodeToString(append(size[:n], b...))
	}

	// Start worker (Exec)
	worker, err := persistentworker.Start(ctx, ws, c, "proto" /*=protocol*/, &repb.Command{
		Arguments: []string{"./testworker", "--response_base64", responseBase64},
	})
	require.NoError(t, err)

	// Send work request.
	// The command doesn't matter - the test worker always just returns a fixed
	// response.
	res := worker.Exec(ctx, &repb.Command{})

	assert.Equal(t, "test-output", string(res.Stderr))
	assert.Equal(t, 42, res.ExitCode)
	// Should report non-zero CPU and memory usage.
	assert.Greater(t, res.UsageStats.GetCpuNanos(), int64(0))
	assert.Greater(t, res.UsageStats.GetPeakMemoryBytes(), int64(0))

	// Pause container and stop worker
	err = c.Pause(ctx)
	require.NoError(t, err)
	err = worker.Stop()
	assert.NoError(t, err)
}

func TestPersistentWorker_WorkerCrashesBeforeReadingRequest(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	// Create workspace with testworker binary
	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)
	ws, err := workspace.New(env, buildRoot, &workspace.Opts{Preserve: true})
	require.NoError(t, err)
	testworkerPath, err := runfiles.Rlocation(testworkerRlocationpath)
	require.NoError(t, err)
	testfs.CopyFile(t, testworkerPath, ws.Path(), "testworker")

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage:      image,
		PersistentWorkerKey: "abc123",
	}})
	require.NoError(t, err)

	// Pull and create
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c.Create(ctx, ws.Path())
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		require.NoError(t, err)
	})

	// Start worker (Exec) but don't attempt to read any work requests - just
	// crash immediately.
	worker, err := persistentworker.Start(ctx, ws, c, "proto" /*=protocol*/, &repb.Command{
		Arguments: []string{
			// Crash immediately
			"sh", "-c", `echo >&2 "Crashing!" && kill -KILL $$`,
		},
	})
	require.NoError(t, err)
	defer worker.Stop()

	// Send work request.
	// The command doesn't matter - the test worker always just returns a fixed
	// response.
	res := worker.Exec(ctx, &repb.Command{})

	require.Error(t, res.Error)
	const sigkillExitCode = 128 + int(syscall.SIGKILL)
	require.Contains(t, res.Error.Error(), fmt.Sprintf("worker exited with code %d", sigkillExitCode))
}

func TestPersistentWorker_WorkerCrashesAfterReadingRequest(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	// Create workspace with testworker binary
	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)
	ws, err := workspace.New(env, buildRoot, &workspace.Opts{Preserve: true})
	require.NoError(t, err)
	testworkerPath, err := runfiles.Rlocation(testworkerRlocationpath)
	require.NoError(t, err)
	testfs.CopyFile(t, testworkerPath, ws.Path(), "testworker")

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage:      image,
		PersistentWorkerKey: "abc123",
	}})
	require.NoError(t, err)

	// Pull and create
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c.Create(ctx, ws.Path())
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		require.NoError(t, err)
	})

	// Start worker (Exec) with flags telling it to print 'test-stderr' on
	// stderr, then crash, after receiving the first request.
	worker, err := persistentworker.Start(ctx, ws, c, "proto" /*=protocol*/, &repb.Command{
		Arguments: []string{
			"./testworker",
			"--fail_with_stderr=test-stderr-message",
		},
	})
	require.NoError(t, err)
	defer worker.Stop()

	// Send work request.
	// The command doesn't matter - the test worker always just returns a fixed
	// response.
	res := worker.Exec(ctx, &repb.Command{})

	require.Error(t, res.Error)
	require.Contains(t, res.Error.Error(), "worker exited with code 1")
	require.Contains(t, res.Error.Error(), "test-stderr-message")
}

func TestCancelRun(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(context.Background())
		require.NoError(t, err)
	})

	// Run
	childID := "child" + fmt.Sprint(rand.Uint64())
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			echo "Hello world!"
			touch ./DONE
			sh -c "sleep 1000000000 # ` + childID + `" &
			sleep 1000000000
		`},
	}
	// Wait for the command to write the file "DONE" which means it is done
	// writing to stdout.
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		defer cancel()
		err := disk.WaitUntilExists(ctx, filepath.Join(wd, "DONE"), disk.WaitOpts{Timeout: -1})
		require.NoError(t, err)
	}()
	res := c.Run(ctx, cmd, wd, oci.Credentials{})
	assert.True(t, status.IsCanceledError(res.Error), "expected CanceledError, got %+#v", res.Error)
	assert.Equal(t, "Hello world!\n", string(res.Stdout))
	assert.Empty(t, string(res.Stderr))
	// Make sure all child processes were killed.
	out := testshell.Run(t, wd, `( ps aux | grep `+childID+` | grep -v grep ) || true`)
	assert.Empty(t, out)
}

func TestCancelExec(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	// Pull and create
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c.Create(ctx, wd)
	require.NoError(t, err)
	removed := false
	t.Cleanup(func() {
		if removed {
			return
		}
		err := c.Remove(context.Background())
		require.NoError(t, err)
	})
	childID := "child" + fmt.Sprint(rand.Uint64())
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			echo "Hello world!"
			touch ./DONE
			sh -c "sleep 1000000000 # ` + childID + `" &
			sleep 1000000000
		`},
	}
	// Wait for the command to write the file "DONE" which means it is done
	// writing to stdout.
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		defer cancel()
		err := disk.WaitUntilExists(ctx, filepath.Join(wd, "DONE"), disk.WaitOpts{Timeout: -1})
		require.NoError(t, err)
	}()
	res := c.Exec(ctx, cmd, &interfaces.Stdio{})
	assert.True(t, status.IsCanceledError(res.Error), "expected CanceledError, got %+#v", res.Error)
	assert.Equal(t, "Hello world!\n", string(res.Stdout))
	assert.Empty(t, string(res.Stderr))
	// Make sure all child processes were killed.
	// In the Exec() case, it's fine if child processes stick around until we
	// call Remove().
	err = c.Remove(context.Background())
	require.NoError(t, err)
	removed = true
	out := testshell.Run(t, wd, `( ps aux | grep `+childID+` | grep -v grep ) || true`)
	assert.Empty(t, out)
}

func hasMountPermissions(t *testing.T) bool {
	dir1 := testfs.MakeTempDir(t)
	dir2 := testfs.MakeTempDir(t)
	if err := syscall.Mount(dir1, dir2, "", syscall.MS_BIND, ""); err != nil {
		return false
	}
	err := syscall.Unmount(dir2, syscall.MNT_FORCE)
	require.NoError(t, err, "unmount")
	return true
}

// TestPullImage is a simple integration test that pulls images from a public repository.
// Can be used as a smoke test to verify that the image pulling functionality works.
// This is setup as a separate, manual test target in BUILD file to help aid development.
//
// Example:
//
//	bazel test \
//	     --config=remote \
//	     --test_output=all \
//	     --test_sharding_strategy=disabled \
//	     --test_tag_filters=+docker \
//	     --test_filter=TestPullImage \
//	     --test_env=TEST_PULLIMAGE=1 \
//	     enterprise/server/remote_execution/containers/ociruntime:ociruntime_test
func TestPullImage(t *testing.T) {
	if os.Getenv("TEST_PULLIMAGE") == "" {
		t.Skip("Skipping integration test..")
	}

	for _, tc := range []struct {
		name  string
		image string
	}{
		{
			name:  "dockerhub_busybox",
			image: "busybox:latest",
		},
		{
			name:  "ghcr_nix",
			image: "ghcr.io/avdv/nix-build@sha256:5f731adacf7290352fed6c1960dfb56ec3fdb31a376d0f2170961fbc96944d50",
		},
		{
			name:  "executor_image",
			image: "gcr.io/flame-public/buildbuddy-executor-enterprise:latest",
		},
		{
			name:  "executor_docker",
			image: "gcr.io/flame-public/executor-docker-default:enterprise-v1.6.0",
		},
		{
			name:  "workflow_2004",
			image: "gcr.io/flame-public/rbe-ubuntu20-04:latest",
		},
		{
			name:  "workflow_2204",
			image: "gcr.io/flame-public/rbe-ubuntu22-04:latest",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			te := testenv.GetTestEnv(t)
			resolver, err := oci.NewResolver(te)
			require.NoError(t, err)
			require.NotNil(t, resolver)
			layerDir := t.TempDir()
			fcDir := t.TempDir()
			fc, err := filecache.NewFileCache(fcDir, 10_000_000_000, false)
			require.NoError(t, err)
			t.Cleanup(func() { fc.Close() })
			fc.WaitForDirectoryScanToComplete()
			imgStore, err := ociruntime.NewImageStore(resolver, layerDir, fc)
			require.NoError(t, err)

			ctx := context.Background()
			img, err := imgStore.PullAndLockImage(ctx, tc.image, oci.Credentials{}, false)
			require.NoError(t, err)
			require.NotNil(t, img)
			defer img.Unlock()
		})
	}
}

func TestMounts(t *testing.T) {
	setupNetworking(t)
	image := busyboxImage(t)
	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)
	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)
	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	// Configure a mount
	mountDir := testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, mountDir, map[string]string{
		"foo.txt": "bar",
	})
	flags.Set(t, "executor.oci.mounts", []specs.Mount{
		{
			Type:        "bind",
			Source:      mountDir,
			Destination: "/mnt/testmount",
			Options:     []string{"bind", "ro"},
		},
	})

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})

	// Run
	cmd := &repb.Command{
		Arguments: []string{"cat", "/mnt/testmount/foo.txt"},
	}
	res := c.Run(ctx, cmd, wd, oci.Credentials{})
	require.NoError(t, res.Error)
	assert.Equal(t, "bar", string(res.Stdout))
	assert.Empty(t, string(res.Stderr))
	assert.Equal(t, 0, res.ExitCode)
}

func TestShmSize(t *testing.T) {
	setupNetworking(t)
	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)
	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)
	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	// Configure a non-default /dev/shm size for this container.
	const shmSizeBytes = 777 * 4096
	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
		ShmSizeBytes:   new(int64(shmSizeBytes)),
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})

	// Run inside the container and check the kernel-reported mount options.
	cmd := &repb.Command{
		Arguments: []string{"grep", " /dev/shm ", "/proc/mounts"},
	}
	res := c.Run(ctx, cmd, wd, oci.Credentials{})
	require.NoError(t, res.Error)
	assert.Empty(t, string(res.Stderr))
	assert.Equal(t, 0, res.ExitCode)
	assert.Contains(t, string(res.Stdout), "size=3108k")
}

func TestCDIDevicesMountsFromCDISpec(t *testing.T) {
	setupNetworking(t)
	image := busyboxImage(t)
	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	// Create a tiny local CDI spec that injects a silly bind mount.
	cdiSourceDir := testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, cdiSourceDir, map[string]string{
		"from-cdi.txt": "hello-from-cdi\n",
	})
	cdiSpecDir := testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, cdiSpecDir, map[string]string{
		"vendor1.yaml": fmt.Sprintf(`
cdiVersion: "0.3.0"
kind: "vendor1.com/device"
devices:
  - name: "dev1"
    containerEdits:
      mounts:
        - hostPath: %q
          containerPath: "/mnt/from-cdi.txt"
          options: ["bind", "ro"]
`, filepath.Join(cdiSourceDir, "from-cdi.txt")),
	})

	flags.Set(t, "executor.oci.cdi_spec_dirs", []string{cdiSpecDir})
	flags.Set(t, "executor.oci.cdi_devices", []string{"vendor1.com/device=dev1"})

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c.Remove(ctx)
		require.NoError(t, err)
	})

	res := c.Run(ctx, &repb.Command{Arguments: []string{"cat", "/mnt/from-cdi.txt"}}, wd, oci.Credentials{})
	require.NoError(t, res.Error)
	assert.Equal(t, "hello-from-cdi\n", string(res.Stdout))
	assert.Empty(t, string(res.Stderr))
	assert.Equal(t, 0, res.ExitCode)
}

func TestPersistentVolumes(t *testing.T) {
	setupNetworking(t)
	image := busyboxImage(t)
	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)
	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	flags.Set(t, "executor.oci.enable_persistent_volumes", true)
	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)
	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	volumes, err := platform.ParsePersistentVolumes("tmp_cache:/tmp/.cache", "user_cache:/root/.cache")
	require.NoError(t, err)
	wd1 := testfs.MakeDirAll(t, buildRoot, "work1")
	c1, err := provider.New(ctx, &container.Init{
		Props: &platform.Properties{
			ContainerImage:    image,
			PersistentVolumes: volumes,
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c1.Remove(ctx)
		require.NoError(t, err)
	})
	res := c1.Run(ctx, &repb.Command{
		Arguments: []string{"touch", "/tmp/.cache/foo", "/root/.cache/bar"},
	}, wd1, oci.Credentials{})
	require.NoError(t, res.Error)
	require.Empty(t, string(res.Stderr))
	require.Equal(t, 0, res.ExitCode)

	wd2 := testfs.MakeDirAll(t, buildRoot, "work2")
	c2, err := provider.New(ctx, &container.Init{
		Props: &platform.Properties{
			ContainerImage:    image,
			PersistentVolumes: volumes,
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c2.Remove(ctx)
		require.NoError(t, err)
	})
	res = c2.Run(ctx, &repb.Command{
		Arguments: []string{"stat", "/tmp/.cache/foo", "/root/.cache/bar"},
	}, wd2, oci.Credentials{})
	require.NoError(t, res.Error)
	require.Empty(t, string(res.Stderr))
	require.Equal(t, 0, res.ExitCode)
}

func TestImageEvictionWhileInUse(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	// Note: we don't call installFileCacheInEnv here because we need a custom
	// filecache with a small size to test eviction behavior.

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	flags.Set(t, "executor.oci.image_eviction_enabled", true)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	// The busybox image is ~2.5MB. Create a filecache with 5MB capacity -
	// enough to hold the image but small enough that a ~5MB file will trigger
	// eviction.
	const filecacheSize = 5_000_000
	fcDir := testfs.MakeTempDir(t)
	fc, err := filecache.NewFileCache(fcDir, filecacheSize, false)
	require.NoError(t, err)
	t.Cleanup(func() { fc.Close() })
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)

	// Pull and create
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c.Create(ctx, wd)
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		require.NoError(t, err)
	})

	// Exec a command to verify the container works
	cmd := &repb.Command{Arguments: []string{"sh", "-c", "echo hello"}}
	res := c.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "hello\n", string(res.Stdout))

	// Create a file large enough to trigger eviction of the image layers.
	// We can't use a sparse file because the filecache uses actual disk usage
	// (stat blocks), not logical file size.
	largeFile := filepath.Join(fc.TempDir(), "large_file")
	err = os.WriteFile(largeFile, make([]byte, filecacheSize), 0644)
	require.NoError(t, err)

	// Add the file to the filecache, which should trigger eviction of the
	// image layers
	node := &repb.FileNode{
		Digest: &repb.Digest{
			Hash:      "deadbeef00000000000000000000000000000000000000000000000000000000",
			SizeBytes: filecacheSize,
		},
	}
	err = fc.AddFile(ctx, node, largeFile)
	require.NoError(t, err)

	// Despite the image being evicted, we should still be able to exec commands
	// because the overlayfs lowerdir is still mounted and the filecache should
	// defer deletion until the container releases its lock.
	cmd = &repb.Command{Arguments: []string{"sh", "-c", "echo 'still works!'"}}
	res = c.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "still works!\n", string(res.Stdout))
}

func TestImageEvictionAfterContainerRemoval(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	// Note: we don't call installFileCacheInEnv here because we need a custom
	// filecache with a small size to test eviction behavior.

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	flags.Set(t, "executor.oci.image_eviction_enabled", true)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	// The busybox image is ~2.5MB. Create a filecache with 5MB capacity -
	// enough to hold the image but small enough that a ~5MB file will trigger
	// eviction.
	const filecacheSize = 5_000_000
	fcDir := testfs.MakeTempDir(t)
	fc, err := filecache.NewFileCache(fcDir, filecacheSize, false)
	require.NoError(t, err)
	t.Cleanup(func() { fc.Close() })
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)

	// Pull, create, exec, then remove - using the explicit lifecycle pattern
	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c.Create(ctx, wd)
	require.NoError(t, err)

	// Find the layer directory path by scanning the image cache.
	// The structure is: {cacheRoot}/images/oci/v4/sha256/{hash}/
	layersRoot := filepath.Join(cacheRoot, "images", "oci", "v4", "sha256")
	layerEntries, err := os.ReadDir(layersRoot)
	require.NoError(t, err)
	require.NotEmpty(t, layerEntries, "expected at least one layer directory")
	layerDir := filepath.Join(layersRoot, layerEntries[0].Name())

	// Exec a command to verify the container works
	cmd := &repb.Command{Arguments: []string{"sh", "-c", "echo hello"}}
	res := c.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "hello\n", string(res.Stdout))

	// Remove the container - this should unlock the image layers
	err = c.Remove(ctx)
	require.NoError(t, err)

	// The layer directory should still exist because we haven't applied
	// eviction pressure yet.
	_, err = os.Stat(layerDir)
	require.NoError(t, err, "layer directory should still exist before eviction pressure")

	// Create a file large enough to trigger eviction of the image layers.
	// We can't use a sparse file because the filecache uses actual disk usage
	// (stat blocks), not logical file size.
	largeFile := filepath.Join(fc.TempDir(), "large_file")
	err = os.WriteFile(largeFile, make([]byte, filecacheSize), 0644)
	require.NoError(t, err)

	// Add the file to the filecache, which should trigger eviction of the
	// now-unlocked image layers.
	node := &repb.FileNode{
		Digest: &repb.Digest{
			Hash:      "deadbeef00000000000000000000000000000000000000000000000000000001",
			SizeBytes: filecacheSize,
		},
	}
	err = fc.AddFile(ctx, node, largeFile)
	require.NoError(t, err)

	// The layer directory should now be deleted since the image was unlocked
	// and eviction pressure was applied.
	_, err = os.Stat(layerDir)
	assert.True(t, os.IsNotExist(err), "layer directory should be deleted after eviction, but got error: %v", err)
}

func TestImageEvictionWithMultipleContainers(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	// Note: we don't call installFileCacheInEnv here because we need a custom
	// filecache with a small size to test eviction behavior.

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	flags.Set(t, "executor.oci.image_eviction_enabled", true)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	// The busybox image is ~2.5MB. Create a filecache with 5MB capacity -
	// enough to hold the image but small enough that a ~5MB file will trigger
	// eviction.
	const filecacheSize = 5_000_000
	fcDir := testfs.MakeTempDir(t)
	fc, err := filecache.NewFileCache(fcDir, filecacheSize, false)
	require.NoError(t, err)
	t.Cleanup(func() { fc.Close() })
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)

	// Create two containers using the same image
	wd1 := testfs.MakeDirAll(t, buildRoot, "work1")
	c1, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)

	wd2 := testfs.MakeDirAll(t, buildRoot, "work2")
	c2, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)

	// Pull and create both containers
	err = c1.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c1.Create(ctx, wd1)
	require.NoError(t, err)

	err = c2.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c2.Create(ctx, wd2)
	require.NoError(t, err)

	// Find the layer directory path
	layersRoot := filepath.Join(cacheRoot, "images", "oci", "v4", "sha256")
	layerEntries, err := os.ReadDir(layersRoot)
	require.NoError(t, err)
	require.NotEmpty(t, layerEntries, "expected at least one layer directory")
	layerDir := filepath.Join(layersRoot, layerEntries[0].Name())

	// Verify both containers work
	cmd := &repb.Command{Arguments: []string{"sh", "-c", "echo hello from c1"}}
	res := c1.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "hello from c1\n", string(res.Stdout))

	cmd = &repb.Command{Arguments: []string{"sh", "-c", "echo hello from c2"}}
	res = c2.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "hello from c2\n", string(res.Stdout))

	// Remove container 1 - this should NOT evict the image because container 2
	// still holds a lock on it
	err = c1.Remove(ctx)
	require.NoError(t, err)

	// Apply eviction pressure
	largeFile := filepath.Join(fc.TempDir(), "large_file")
	err = os.WriteFile(largeFile, make([]byte, filecacheSize), 0644)
	require.NoError(t, err)

	node := &repb.FileNode{
		Digest: &repb.Digest{
			Hash:      "deadbeef00000000000000000000000000000000000000000000000000000002",
			SizeBytes: filecacheSize,
		},
	}
	err = fc.AddFile(ctx, node, largeFile)
	require.NoError(t, err)

	// Layer directory should still exist because container 2 still holds a lock
	_, err = os.Stat(layerDir)
	require.NoError(t, err, "layer directory should still exist while container 2 holds a lock")

	// Container 2 should still work
	cmd = &repb.Command{Arguments: []string{"sh", "-c", "echo c2 still works"}}
	res = c2.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "c2 still works\n", string(res.Stdout))

	// Remove container 2 - now the deferred deletion should kick in and
	// delete the layer directory since both locks have been released.
	err = c2.Remove(ctx)
	require.NoError(t, err)

	// The layer directory should be deleted via deferred deletion
	_, err = os.Stat(layerDir)
	assert.True(t, os.IsNotExist(err), "layer directory should be deleted after all containers released locks, but got error: %v", err)
}

func TestImageRePullAfterEviction(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	// Note: we don't call installFileCacheInEnv here because we need a custom
	// filecache with a small size to test eviction behavior.

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	flags.Set(t, "executor.oci.image_eviction_enabled", true)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	// The busybox image is ~2.5MB. Create a filecache with 5MB capacity -
	// enough to hold the image but small enough that a ~5MB file will trigger
	// eviction.
	const filecacheSize = 5_000_000
	fcDir := testfs.MakeTempDir(t)
	fc, err := filecache.NewFileCache(fcDir, filecacheSize, false)
	require.NoError(t, err)
	t.Cleanup(func() { fc.Close() })
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)

	// Create first container, run it, then remove
	wd1 := testfs.MakeDirAll(t, buildRoot, "work1")
	c1, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)

	err = c1.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c1.Create(ctx, wd1)
	require.NoError(t, err)

	// Find the layer directory path
	layersRoot := filepath.Join(cacheRoot, "images", "oci", "v4", "sha256")
	layerEntries, err := os.ReadDir(layersRoot)
	require.NoError(t, err)
	require.NotEmpty(t, layerEntries, "expected at least one layer directory")
	layerDir := filepath.Join(layersRoot, layerEntries[0].Name())

	// Verify container works
	cmd := &repb.Command{Arguments: []string{"sh", "-c", "echo hello"}}
	res := c1.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "hello\n", string(res.Stdout))

	// Remove the container to release the lock
	err = c1.Remove(ctx)
	require.NoError(t, err)

	// Apply eviction pressure to delete the image layers
	largeFile := filepath.Join(fc.TempDir(), "large_file")
	err = os.WriteFile(largeFile, make([]byte, filecacheSize), 0644)
	require.NoError(t, err)

	node := &repb.FileNode{
		Digest: &repb.Digest{
			Hash:      "deadbeef00000000000000000000000000000000000000000000000000000004",
			SizeBytes: filecacheSize,
		},
	}
	err = fc.AddFile(ctx, node, largeFile)
	require.NoError(t, err)

	// Verify the layer directory was deleted
	_, err = os.Stat(layerDir)
	require.True(t, os.IsNotExist(err), "layer directory should be deleted after eviction")

	// Now create a new container with the same image - it should re-pull
	wd2 := testfs.MakeDirAll(t, buildRoot, "work2")
	c2, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c2.Remove(ctx)
		require.NoError(t, err)
	})

	// This PullImage call should re-pull since the layers were evicted
	err = c2.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c2.Create(ctx, wd2)
	require.NoError(t, err)

	// Verify the new container works
	cmd = &repb.Command{Arguments: []string{"sh", "-c", "echo re-pulled successfully"}}
	res = c2.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "re-pulled successfully\n", string(res.Stdout))

	// Verify layer directory exists again
	layerEntries, err = os.ReadDir(layersRoot)
	require.NoError(t, err)
	require.NotEmpty(t, layerEntries, "expected layer directory to exist after re-pull")
}

func TestFileCachePopulatedOnStartup(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	flags.Set(t, "executor.oci.image_eviction_enabled", true)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	// Use a small filecache so we can test eviction behavior
	const filecacheSize = 5_000_000
	fcDir := testfs.MakeTempDir(t)
	fc1, err := filecache.NewFileCache(fcDir, filecacheSize, false)
	require.NoError(t, err)
	fc1.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc1)

	// Create a provider and pull an image
	provider1, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd1 := testfs.MakeDirAll(t, buildRoot, "work1")

	c1, err := provider1.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)

	err = c1.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c1.Create(ctx, wd1)
	require.NoError(t, err)

	// Find the layer directory
	layersRoot := filepath.Join(cacheRoot, "images", "oci", "v4", "sha256")
	layerEntries, err := os.ReadDir(layersRoot)
	require.NoError(t, err)
	require.NotEmpty(t, layerEntries)
	layerDir := filepath.Join(layersRoot, layerEntries[0].Name())

	// Remove container and close filecache (simulating shutdown)
	err = c1.Remove(ctx)
	require.NoError(t, err)
	err = fc1.Close()
	require.NoError(t, err)

	// Layer directory should still exist after shutdown
	_, err = os.Stat(layerDir)
	require.NoError(t, err, "layer directory should exist after shutdown")

	// Create a NEW filecache and provider (simulating restart)
	fc2, err := filecache.NewFileCache(fcDir, filecacheSize, false)
	require.NoError(t, err)
	t.Cleanup(func() { fc2.Close() })
	fc2.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc2)

	// This should populate the filecache with the existing layer directories
	provider2, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	_ = provider2 // We just need it to populate the cache

	// Apply eviction pressure - the layer should be evicted since it's now
	// tracked by the new filecache
	largeFile := filepath.Join(fc2.TempDir(), "large_file")
	err = os.WriteFile(largeFile, make([]byte, filecacheSize), 0644)
	require.NoError(t, err)

	node := &repb.FileNode{
		Digest: &repb.Digest{
			Hash:      "deadbeef00000000000000000000000000000000000000000000000000000005",
			SizeBytes: filecacheSize,
		},
	}
	err = fc2.AddFile(ctx, node, largeFile)
	require.NoError(t, err)

	// The layer directory should be deleted because the new ImageStore
	// populated the filecache with it on startup
	_, err = os.Stat(layerDir)
	assert.True(t, os.IsNotExist(err), "layer directory should be evicted after startup population, but got error: %v", err)
}

func TestImageResurrection(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	flags.Set(t, "executor.oci.image_eviction_enabled", true)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	// Use a small filecache so we can test eviction behavior
	const filecacheSize = 5_000_000
	fcDir := testfs.MakeTempDir(t)
	fc, err := filecache.NewFileCache(fcDir, filecacheSize, false)
	require.NoError(t, err)
	t.Cleanup(func() { fc.Close() })
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)

	// Create first container, use the image, then remove it
	wd1 := testfs.MakeDirAll(t, buildRoot, "work1")
	c1, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)

	err = c1.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c1.Create(ctx, wd1)
	require.NoError(t, err)

	// Find the layer directory
	layersRoot := filepath.Join(cacheRoot, "images", "oci", "v4", "sha256")
	layerEntries, err := os.ReadDir(layersRoot)
	require.NoError(t, err)
	require.NotEmpty(t, layerEntries)
	layerDir := filepath.Join(layersRoot, layerEntries[0].Name())

	// Run a command
	cmd := &repb.Command{Arguments: []string{"sh", "-c", "echo hello"}}
	res := c1.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	assert.Equal(t, "hello\n", string(res.Stdout))

	// Remove container 1
	err = c1.Remove(ctx)
	require.NoError(t, err)

	// Apply eviction pressure - the layer should be marked for eviction
	// but NOT actually deleted yet (since we haven't started any deletion)
	largeFile := filepath.Join(fc.TempDir(), "large_file")
	err = os.WriteFile(largeFile, make([]byte, filecacheSize), 0644)
	require.NoError(t, err)

	node := &repb.FileNode{
		Digest: &repb.Digest{
			Hash:      "deadbeef00000000000000000000000000000000000000000000000000000006",
			SizeBytes: filecacheSize,
		},
	}
	err = fc.AddFile(ctx, node, largeFile)
	require.NoError(t, err)

	// Before we check if the layer was evicted, quickly create container 2
	// with the same image. This should "resurrect" the layer if it's still
	// present, preventing deletion.
	wd2 := testfs.MakeDirAll(t, buildRoot, "work2")
	c2, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)
	t.Cleanup(func() {
		err := c2.Remove(ctx)
		require.NoError(t, err)
	})

	// Pull should succeed - either by resurrection or re-pull
	err = c2.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c2.Create(ctx, wd2)
	require.NoError(t, err)

	// Container 2 should work
	cmd = &repb.Command{Arguments: []string{"sh", "-c", "echo resurrected"}}
	res = c2.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "resurrected\n", string(res.Stdout))

	// Layer directory should exist (either resurrected or re-pulled)
	_, err = os.Stat(layerDir)
	require.NoError(t, err, "layer directory should exist after resurrection/re-pull")
}

func TestPopulateFileCacheTracksLayerDirsNotAlgorithmDir(t *testing.T) {
	// This test verifies that populateFileCache correctly tracks individual
	// layer directories (e.g., /v2/sha256/abc123...), and not some higher level
	// dir like /sha256/, which would result in all layer dirs being evicted at
	// once (which would be bad).
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)
	flags.Set(t, "executor.oci.image_eviction_enabled", true)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	// Use a small filecache so we can test eviction behavior.
	// The busybox image is ~2.5MB.
	const filecacheSize = 5_000_000
	fcDir := testfs.MakeTempDir(t)
	fc1, err := filecache.NewFileCache(fcDir, filecacheSize, false)
	require.NoError(t, err)
	fc1.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc1)

	provider1, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)

	// Pull an image to create layer directories
	wd := testfs.MakeDirAll(t, buildRoot, "work")
	c, err := provider1.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
	}})
	require.NoError(t, err)

	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c.Create(ctx, wd)
	require.NoError(t, err)

	// Remove the container and close the first filecache, simulating an
	// executor shutdown
	err = c.Remove(ctx)
	require.NoError(t, err)
	fc1.Close()

	// Sanity check that the layer directories still exist after "shutting
	// down" the executor
	algorithmDir := filepath.Join(cacheRoot, "images", "oci", "v4", "sha256")
	layerEntries, err := os.ReadDir(algorithmDir)
	require.NoError(t, err)
	require.NotEmpty(t, layerEntries, "expected at least one layer directory")

	var layerDirs []string
	for _, entry := range layerEntries {
		if entry.IsDir() {
			layerDirs = append(layerDirs, filepath.Join(algorithmDir, entry.Name()))
		}
	}
	require.NotEmpty(t, layerDirs, "expected at least one layer directory")

	// Simulate an executor restart by creating a new filecache and provider.
	// The new provider's populateFileCache should scan and track the existing
	// layer directories.
	fc2, err := filecache.NewFileCache(fcDir, filecacheSize, false)
	require.NoError(t, err)
	t.Cleanup(func() { fc2.Close() })
	fc2.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc2)

	provider2, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	_ = provider2 // We just need it to populate the cache

	// Apply eviction pressure by adding a large file
	largeFile := filepath.Join(fc2.TempDir(), "large_file")
	err = os.WriteFile(largeFile, make([]byte, filecacheSize), 0644)
	require.NoError(t, err)

	node := &repb.FileNode{
		Digest: &repb.Digest{
			Hash:      "deadbeef00000000000000000000000000000000000000000000000000000007",
			SizeBytes: filecacheSize,
		},
	}
	err = fc2.AddFile(ctx, node, largeFile)
	require.NoError(t, err)

	// The algorithm directory (sha256) must still exist, since we should only
	// be evicting the individual layer dirs.
	_, err = os.Stat(algorithmDir)
	require.NoError(t, err, "algorithm directory (sha256) should NOT be evicted - only individual layers should be tracked")

	// The individual layer directories should be evicted (moved to trash and deleted)
	for _, layerDir := range layerDirs {
		_, err = os.Stat(layerDir)
		assert.True(t, os.IsNotExist(err), "layer directory %s should be evicted, but still exists", layerDir)
	}
}

func TestExecrootPath(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	t.Run("Default", func(t *testing.T) {
		buildRoot := testfs.MakeTempDir(t)
		cacheRoot := testfs.MakeTempDir(t)

		provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
		require.NoError(t, err)
		wd := testfs.MakeDirAll(t, buildRoot, "work")
		testfs.WriteAllFileContents(t, wd, map[string]string{
			"input.txt": "hello\n",
		})

		c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
			ContainerImage: image,
		}})
		require.NoError(t, err)
		t.Cleanup(func() {
			err := c.Remove(ctx)
			require.NoError(t, err)
		})

		cmd := &repb.Command{Arguments: []string{"sh", "-c", "pwd && cat input.txt"}}
		res := c.Run(ctx, cmd, wd, oci.Credentials{})
		require.NoError(t, res.Error)
		assert.Equal(t, 0, res.ExitCode)
		assert.Equal(t, "/buildbuddy-execroot\nhello\n", string(res.Stdout))
	})

	t.Run("Custom", func(t *testing.T) {
		buildRoot := testfs.MakeTempDir(t)
		cacheRoot := testfs.MakeTempDir(t)

		provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
		require.NoError(t, err)
		wd := testfs.MakeDirAll(t, buildRoot, "work")
		testfs.WriteAllFileContents(t, wd, map[string]string{
			"input.txt": "hello\n",
		})

		c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
			ContainerImage: image,
			ExecrootPath:   "/custom-execroot",
		}})
		require.NoError(t, err)
		t.Cleanup(func() {
			err := c.Remove(ctx)
			require.NoError(t, err)
		})

		cmd := &repb.Command{Arguments: []string{"sh", "-c", "pwd && cat input.txt"}}
		res := c.Run(ctx, cmd, wd, oci.Credentials{})
		require.NoError(t, res.Error)
		assert.Equal(t, 0, res.ExitCode)
		assert.Equal(t, "/custom-execroot\nhello\n", string(res.Stdout))
	})

}

func TestExecrootPath_Exec(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)
	wd := testfs.MakeDirAll(t, buildRoot, "work")

	c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
		ExecrootPath:   "/custom-execroot",
	}})
	require.NoError(t, err)

	err = c.PullImage(ctx, oci.Credentials{})
	require.NoError(t, err)
	err = c.Create(ctx, wd)
	require.NoError(t, err)
	t.Cleanup(func() {
		err = c.Remove(ctx)
		require.NoError(t, err)
	})

	cmd := &repb.Command{Arguments: []string{"pwd"}}
	res := c.Exec(ctx, cmd, &interfaces.Stdio{})
	require.NoError(t, res.Error)
	assert.Equal(t, 0, res.ExitCode)
	assert.Equal(t, "/custom-execroot\n", string(res.Stdout))
}

func TestExecrootPath_InvalidRelativePath(t *testing.T) {
	setupNetworking(t)

	image := busyboxImage(t)

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	installLeaserInEnv(t, env)
	installFileCacheInEnv(t, env)

	runtimeRoot := testfs.MakeTempDir(t)
	flags.Set(t, "executor.oci.runtime_root", runtimeRoot)

	buildRoot := testfs.MakeTempDir(t)
	cacheRoot := testfs.MakeTempDir(t)

	provider, err := ociruntime.NewProvider(env, buildRoot, cacheRoot)
	require.NoError(t, err)

	_, err = provider.New(ctx, &container.Init{Props: &platform.Properties{
		ContainerImage: image,
		ExecrootPath:   "relative/path",
	}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must be an absolute path")
}

func TestTaskCPUControllerDisabled(t *testing.T) {
	for _, mode := range []string{"Run", "CreateExec"} {
		t.Run(mode, func(t *testing.T) {
			setupNetworking(t)
			image := busyboxImage(t)
			ctx := t.Context()
			env := testenv.GetTestEnv(t)
			installLeaserInEnv(t, env)
			installFileCacheInEnv(t, env)
			flags.Set(t, "executor.oci.runtime_root", testfs.MakeTempDir(t))
			buildRoot := testfs.MakeTempDir(t)
			provider, err := ociruntime.NewProvider(env, buildRoot, testfs.MakeTempDir(t))
			require.NoError(t, err)
			wd := testfs.MakeDirAll(t, buildRoot, "work")

			// Mirror executor startup with CPU disabled only for task cgroups,
			// including the variable that keeps the bundled crun from turning
			// it back on.
			runtimeEnv := maps.Clone(ociruntime.RuntimeEnv)
			t.Cleanup(func() { ociruntime.RuntimeEnv = runtimeEnv })
			ociruntime.RuntimeEnv["BUILDBUDDY_CRUN_SKIP_ENABLE_CONTROLLERS"] = "1"
			parent := "ociruntime-test-" + uuid.New()
			parentPath := filepath.Join(cgroup.RootPath, parent)
			require.NoError(t, os.Mkdir(parentPath, 0755))
			t.Cleanup(func() { require.NoError(t, os.Remove(parentPath)) })
			require.NoError(t, cgroup.WriteSubtreeControl(parentPath, map[string]bool{
				"cpuset": true, "memory": true, "pids": true,
			}))
			before, err := os.ReadFile(filepath.Join(parentPath, "cgroup.subtree_control"))
			require.NoError(t, err)

			c, err := provider.New(ctx, &container.Init{
				Props:        &platform.Properties{ContainerImage: image},
				CgroupParent: parent,
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, c.Remove(context.WithoutCancel(ctx))) })

			cmd := &repb.Command{Arguments: []string{"cat", "/sys/fs/cgroup/cgroup.controllers"}}
			var res *interfaces.CommandResult
			if mode == "Run" {
				res = c.Run(ctx, cmd, wd, oci.Credentials{})
			} else {
				require.NoError(t, c.PullImage(ctx, oci.Credentials{}))
				require.NoError(t, c.Create(ctx, wd))
				res = c.Exec(ctx, cmd, &interfaces.Stdio{})
			}
			require.NoError(t, res.Error)
			require.Equal(t, 0, res.ExitCode, "%s", res.Stderr)
			require.ElementsMatch(t, []string{"cpuset", "memory", "pids"}, strings.Fields(string(res.Stdout)))

			after, err := os.ReadFile(filepath.Join(parentPath, "cgroup.subtree_control"))
			require.NoError(t, err)
			require.Equal(t, string(before), string(after))
		})
	}
}

// BenchmarkPauseUnpause measures Pause and Unpause with different kinds of
// processes left running in the container.
func BenchmarkPauseUnpause(b *testing.B) {
	flags.Set(b, "app.log_level", "error")
	log.Configure()

	setupNetworking(b)
	image := busyboxImage(b)
	ctx := b.Context()
	env := testenv.GetTestEnv(b)
	installLeaserInEnv(b, env)
	installFileCacheInEnv(b, env)
	flags.Set(b, "executor.oci.runtime_root", testfs.MakeTempDir(b))
	buildRoot := testfs.MakeTempDir(b)
	provider, err := ociruntime.NewProvider(env, buildRoot, testfs.MakeTempDir(b))
	require.NoError(b, err)

	for _, tc := range []struct {
		name string
		// script starts the background processes that are running in the
		// container each time it is paused, in addition to the init process.
		script string
	}{
		{name: "idle", script: ""},
		{name: "writing_files", script: `for i in $(seq 4); do (while :; do dd if=/dev/zero of=out$i bs=1M count=16 2>/dev/null; done) & done`},
		{name: "500_processes", script: `for i in $(seq 500); do sleep 1000000 & done`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			wd := testfs.MakeDirAll(b, buildRoot, uuid.New())
			c, err := provider.New(ctx, &container.Init{Props: &platform.Properties{ContainerImage: image, DockerNetwork: "off"}})
			require.NoError(b, err)
			b.Cleanup(func() { require.NoError(b, c.Remove(context.WithoutCancel(ctx))) })
			require.NoError(b, c.PullImage(ctx, oci.Credentials{}))
			require.NoError(b, c.Create(ctx, wd))
			if tc.script != "" {
				res := c.Exec(ctx, &repb.Command{Arguments: []string{"sh", "-c", tc.script}}, &interfaces.Stdio{})
				require.NoError(b, res.Error)
				require.Equal(b, 0, res.ExitCode, "stderr: %s", res.Stderr)
			}

			var pauseDurations, unpauseDurations []time.Duration
			for b.Loop() {
				start := time.Now()
				err := c.Pause(ctx)
				pauseDurations = append(pauseDurations, time.Since(start))
				require.NoError(b, err)

				start = time.Now()
				err = c.Unpause(ctx)
				unpauseDurations = append(unpauseDurations, time.Since(start))
				require.NoError(b, err)

				// Give the processes time to get back to what they were doing
				// before pausing them again.
				time.Sleep(2 * time.Millisecond)
			}

			b.ReportMetric(0, "ns/op")
			for _, m := range []struct {
				name      string
				durations []time.Duration
			}{
				{name: "pause", durations: pauseDurations},
				{name: "unpause", durations: unpauseDurations},
			} {
				slices.Sort(m.durations)
				n := len(m.durations)
				b.ReportMetric(float64(m.durations[n/2].Nanoseconds())/1e3, m.name+"-p50-us")
				b.ReportMetric(float64(m.durations[n*99/100].Nanoseconds())/1e3, m.name+"-p99-us")
			}
		})
	}
}
