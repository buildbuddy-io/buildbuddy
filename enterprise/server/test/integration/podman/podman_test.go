package podman_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bazelbuild/rules_go/go/runfiles"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/commandutil"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/container"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/containers/podman"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/testregistry"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oci"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/testpodman"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vishvananda/netlink"

	_ "github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/containers/docker"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
)

// Populated by x_defs in BUILD file.
var (
	crunRlocationpath         string
	busyboxImageRlocationpath string
)

func serveBusyboxImage(t *testing.T, user string) string {
	registry := testregistry.Run(t, testregistry.Opts{})
	t.Cleanup(func() {
		require.NoError(t, registry.Shutdown())
	})

	// Allow HTTP pulls from the local registry without changing the host config.
	configDir := t.TempDir()
	writeFile(t, configDir, "registries.conf", fmt.Sprintf("[[registry]]\nlocation = %q\ninsecure = true\n", registry.Address()))
	t.Setenv("CONTAINERS_REGISTRIES_CONF", filepath.Join(configDir, "registries.conf"))

	image := testregistry.ImageFromRlocationpath(t, busyboxImageRlocationpath)
	if user != "" {
		config, err := image.ConfigFile()
		require.NoError(t, err)
		config = config.DeepCopy()
		config.Config.User = user
		image, err = mutate.ConfigFile(image, config)
		require.NoError(t, err)
	}
	return registry.Push(t, image, "busybox", nil)
}

func writeFile(t *testing.T, parentDir, fileName, content string) {
	path := filepath.Join(parentDir, fileName)
	if err := os.WriteFile(path, []byte(content), 0660); err != nil {
		t.Fatal(err)
	}
}

func getTestEnv(t *testing.T) *testenv.TestEnv {
	runtimePath, err := runfiles.Rlocation(crunRlocationpath)
	require.NoError(t, err)
	flags.Set(t, "executor.podman.runtime", runtimePath)

	env := testenv.GetTestEnv(t)
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1")))
	env.SetCommandRunner(&commandutil.CommandRunner{})
	return env
}

func TestMain(m *testing.M) {
	testpodman.TestMain(m, func() error {
		// Firecracker leaves loopback down with network=off, but the local
		// registry needs it. Bringing up lo does not enable external networking.
		//
		// TODO: remove once https://github.com/buildbuddy-io/buildbuddy/pull/13638
		// is rolled out in prod
		lo, err := netlink.LinkByName("lo")
		if err != nil {
			return fmt.Errorf("find loopback interface: %w", err)
		}
		if err := netlink.LinkSetUp(lo); err != nil {
			return fmt.Errorf("bring up loopback interface: %w", err)
		}

		// Prevent podman from reading ~/.docker/config.json which causes the gcr
		// credential helper to be used, which causes authentication to fail when
		// pulling our custom test images.
		if err := os.WriteFile("/tmp/auth.json", []byte("{}"), 0644); err != nil {
			return err
		}
		return os.Setenv("REGISTRY_AUTH_FILE", "/tmp/auth.json")
	})
}

func TestRunHelloWorld(t *testing.T) {
	ctx := context.Background()
	buildRoot := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, buildRoot, "work")
	testfs.WriteAllFileContents(t, workDir, map[string]string{"world.txt": "world"})

	cmd := &repb.Command{
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			&repb.Command_EnvironmentVariable{Name: "GREETING", Value: "Hello"},
		},
		Arguments: []string{"sh", "-c", `printf "$GREETING $(cat world.txt)!"`},
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	t.Cleanup(cancel)

	env := getTestEnv(t)

	provider, err := podman.NewProvider(env, buildRoot)
	require.NoError(t, err)
	props := &platform.Properties{
		ContainerImage: serveBusyboxImage(t, ""),
		DockerNetwork:  "off",
	}
	c, err := provider.New(ctx, &container.Init{Props: props})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Remove(ctx))
	})
	result := c.Run(ctx, cmd, workDir, oci.Credentials{})

	require.NoError(t, result.Error)
	assert.Equal(t, "Hello world!", string(result.Stdout),
		"stdout should equal 'Hello world!' ('$GREETING' env var should be replaced with 'Hello', and "+
			"tempfile containing 'world' should be readable.)",
	)
	assert.Empty(t, string(result.Stderr), "stderr should be empty")
	assert.Equal(t, 0, result.ExitCode, "should exit with success")
}

func TestHelloWorldExec(t *testing.T) {
	ctx := context.Background()
	buildRoot := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, buildRoot, "work")
	testfs.WriteAllFileContents(t, workDir, map[string]string{"world.txt": "world"})

	cmd := &repb.Command{
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			&repb.Command_EnvironmentVariable{Name: "GREETING", Value: "Hello"},
		},
		Arguments: []string{"sh", "-c", `printf "$GREETING $(cat world.txt)!"`},
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	env := getTestEnv(t)

	provider, err := podman.NewProvider(env, buildRoot)
	require.NoError(t, err)
	props := &platform.Properties{
		ContainerImage: serveBusyboxImage(t, ""),
		DockerNetwork:  "off",
	}
	c, err := provider.New(ctx, &container.Init{Props: props})
	require.NoError(t, err)

	err = c.Create(ctx, workDir)
	require.NoError(t, err)

	result := c.Exec(ctx, cmd, &interfaces.Stdio{})
	assert.NoError(t, result.Error)

	assert.Equal(t, "Hello world!", string(result.Stdout),
		"stdout should equal 'Hello world!' ('$GREETING' env var should be replaced with 'Hello', and "+
			"tempfile containing 'world' should be readable.)",
	)
	assert.Empty(t, string(result.Stderr), "stderr should be empty")
	assert.Equal(t, 0, result.ExitCode, "should exit with success")

	err = c.Remove(ctx)
	assert.NoError(t, err)
}

func TestExecStdio(t *testing.T) {
	ctx := context.Background()
	buildRoot := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, buildRoot, "work")
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			if ! [ $(cat) = "TestInput" ]; then
				echo "ERROR: missing expected TestInput on stdin"
				exit 1
			fi

			echo TestOutput
			echo TestError >&2
		`},
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	env := getTestEnv(t)

	provider, err := podman.NewProvider(env, buildRoot)
	require.NoError(t, err)
	props := &platform.Properties{
		ContainerImage: serveBusyboxImage(t, ""),
		DockerNetwork:  "off",
	}
	c, err := provider.New(ctx, &container.Init{Props: props})
	require.NoError(t, err)

	err = c.Create(ctx, workDir)
	require.NoError(t, err)

	var stdout, stderr bytes.Buffer
	res := c.Exec(ctx, cmd, &interfaces.Stdio{
		Stdin:  strings.NewReader("TestInput\n"),
		Stdout: &stdout,
		Stderr: &stderr,
	})

	assert.NoError(t, res.Error)
	assert.Equal(t, "TestOutput\n", stdout.String(), "stdout opt should be respected")
	assert.Empty(t, string(res.Stdout), "stdout in command result should be empty when stdout opt is specified")
	assert.Equal(t, "TestError\n", stderr.String(), "stderr opt should be respected")
	assert.Empty(t, string(res.Stderr), "stderr in command result should be empty when stderr opt is specified")

	err = c.Remove(ctx)
	assert.NoError(t, err)
}

// TestSlowRun tests that a simple command runs successfully and completes within a reasonable time.
// This is used to check for any potential performance regressions in the container execution environment.
func TestSlowRun(t *testing.T) {
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	ctx := context.Background()
	env := getTestEnv(t)

	provider, err := podman.NewProvider(env, rootDir)
	require.NoError(t, err)
	props := &platform.Properties{
		ContainerImage: serveBusyboxImage(t, ""),
		DockerNetwork:  "off",
	}
	c, err := provider.New(ctx, &container.Init{Props: props})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Remove(ctx))
	})

	// Ensure the image is cached
	err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, props.ContainerImage, false)
	require.NoError(t, err)

	cmd := &repb.Command{Arguments: []string{
		"sh", "-c", `echo 'Hello World'`,
	}}

	before := time.Now()
	res := c.Run(ctx, cmd, workDir, oci.Credentials{})
	duration := time.Since(before)
	require.NoError(t, res.Error, "Run should not return an error")
	assert.Equal(t, 0, res.ExitCode, "Run should exit with success")
	assert.Equal(t, "Hello World\n", string(res.Stdout), "Run should return expected stdout")
	assert.Empty(t, string(res.Stderr), "Run should not return any stderr")

	assert.LessOrEqual(t, duration, 5*time.Second, "Run should complete within 5 seconds")
}

func TestRun_Timeout(t *testing.T) {
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	ctx := context.Background()
	cmd := &repb.Command{Arguments: []string{
		"sh", "-c", `
			echo ExampleStdout >&1
			echo ExampleStderr >&2
			echo "output" > output.txt
      # Wait for the context to be canceled
			sleep 100
		`,
	}}
	env := getTestEnv(t)

	provider, err := podman.NewProvider(env, rootDir)
	require.NoError(t, err)
	props := &platform.Properties{
		ContainerImage: serveBusyboxImage(t, ""),
		DockerNetwork:  "off",
	}
	c, err := provider.New(ctx, &container.Init{Props: props})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Remove(ctx))
	})

	// Ensure the image is cached
	err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, props.ContainerImage, false)
	require.NoError(t, err)

	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	t.Cleanup(cancel)

	res := c.Run(runCtx, cmd, workDir, oci.Credentials{})

	assert.True(
		t, status.IsDeadlineExceededError(res.Error),
		"expected DeadlineExceeded error, got: %s", res.Error)
	assert.Less(
		t, res.ExitCode, 0,
		"if timed out, exit code should be < 0 (unset)")
	assert.Equal(
		t, "ExampleStdout\n", string(res.Stdout),
		"if timed out, should be able to see debug output on stdout")
	assert.Equal(
		t, "ExampleStderr\n", string(res.Stderr),
		"if timed out, should be able to see debug output on stderr")
	output := testfs.ReadFileAsString(t, workDir, "output.txt")
	assert.Equal(
		t, "output\n", output,
		"if timed out, should be able to read debug output files")
}

func TestExec_Timeout(t *testing.T) {
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	ctx := context.Background()
	cmd := &repb.Command{Arguments: []string{
		"sh", "-c", `
			echo ExampleStdout >&1
			echo ExampleStderr >&2
			echo "output" > output.txt
      # Wait for the context to be canceled
			sleep 100
		`,
	}}
	env := getTestEnv(t)

	provider, err := podman.NewProvider(env, rootDir)
	require.NoError(t, err)
	props := &platform.Properties{
		ContainerImage: serveBusyboxImage(t, ""),
		DockerNetwork:  "off",
	}
	c, err := provider.New(ctx, &container.Init{Props: props})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Remove(ctx))
	})

	// Ensure the image is cached
	err = container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, props.ContainerImage, false)
	require.NoError(t, err)

	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	t.Cleanup(cancel)

	res := c.Run(runCtx, cmd, workDir, oci.Credentials{})

	assert.True(
		t, status.IsDeadlineExceededError(res.Error),
		"expected DeadlineExceeded error, got: %s", res.Error)
	assert.Less(
		t, res.ExitCode, 0,
		"if timed out, exit code should be < 0 (unset)")
	assert.Equal(
		t, "ExampleStdout\n", string(res.Stdout),
		"if timed out, should be able to see debug output on stdout")
	assert.Equal(
		t, "ExampleStderr\n", string(res.Stderr),
		"if timed out, should be able to see debug output on stderr")
	output := testfs.ReadFileAsString(t, workDir, "output.txt")
	assert.Equal(
		t, "output\n", output,
		"if timed out, should be able to read debug output files")
}

func TestIsImageCached(t *testing.T) {
	rootDir := testfs.MakeTempDir(t)
	testfs.MakeDirAll(t, rootDir, "work")
	ctx := context.Background()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	env := getTestEnv(t)

	tests := []struct {
		desc    string
		image   string
		want    bool
		wantErr bool
	}{
		{
			desc:    "image cached",
			image:   serveBusyboxImage(t, ""),
			want:    true,
			wantErr: false,
		},
		{
			desc:    "image not cached",
			image:   "test.image",
			want:    false,
			wantErr: false,
		},
	}

	for _, tc := range tests {
		provider, err := podman.NewProvider(env, rootDir)
		require.NoError(t, err)
		props := &platform.Properties{
			ContainerImage: tc.image,
			DockerNetwork:  "off",
		}
		c, err := provider.New(ctx, &container.Init{Props: props})
		require.NoError(t, err)
		if tc.want {
			err := c.PullImage(ctx, oci.Credentials{})
			require.NoError(t, err)
		}
		actual, err := c.IsImageCached(ctx)
		assert.Equal(t, actual, tc.want)
		if tc.wantErr {
			assert.Error(t, err)
		} else {
			assert.NoError(t, err)
		}
	}
}

func TestForceRoot(t *testing.T) {
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	ctx := context.Background()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	env := getTestEnv(t)
	image := serveBusyboxImage(t, "1000")

	cmd := &repb.Command{
		Arguments: []string{"id", "-u"},
	}

	tests := []struct {
		desc      string
		forceRoot bool
		wantUID   string
	}{
		{
			desc:      "ForceRoot=true",
			forceRoot: true,
			wantUID:   "0",
		},
		{
			desc:      "ForceRoot=false",
			forceRoot: false,
			wantUID:   "1000",
		},
	}
	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			provider, err := podman.NewProvider(env, rootDir)
			require.NoError(t, err)
			props := &platform.Properties{
				ContainerImage:  image,
				DockerForceRoot: tc.forceRoot,
				DockerNetwork:   "off",
			}
			c, err := provider.New(ctx, &container.Init{Props: props})
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, c.Remove(ctx))
			})
			result := c.Run(ctx, cmd, workDir, oci.Credentials{})
			require.NoError(t, result.Error)
			assert.Equal(t, tc.wantUID, strings.TrimSpace(string(result.Stdout)))
			assert.Empty(t, string(result.Stderr), "stderr should be empty")
			assert.Equal(t, 0, result.ExitCode, "should exit with success")
		})
	}
}

func TestUser(t *testing.T) {
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	ctx := context.Background()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	env := getTestEnv(t)
	image := serveBusyboxImage(t, "")

	tests := []struct {
		name      string
		user      string
		wantUser  string
		wantGroup string
	}{
		{
			name:      "username_groupname",
			user:      "operator:operator",
			wantUser:  "operator",
			wantGroup: "operator",
		},
		{
			name:      "uid_guid",
			user:      "1000:1000",
			wantUser:  "",
			wantGroup: "",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			provider, err := podman.NewProvider(env, rootDir)
			require.NoError(t, err)
			props := &platform.Properties{
				ContainerImage: image,
				DockerUser:     tc.user,
				DockerNetwork:  "off",
			}
			c, err := provider.New(ctx, &container.Init{Props: props})
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, c.Remove(ctx))
			})
			result := c.Run(ctx, &repb.Command{
				Arguments: []string{"id", "-u", "-n"},
			}, workDir, oci.Credentials{})
			u := strings.TrimSpace(string(result.Stdout))
			if tc.wantUser != "" {
				assert.Equal(t, tc.wantUser, u)
				assert.Empty(t, string(result.Stderr), "stderr should be empty")
				assert.Equal(t, 0, result.ExitCode, "should exit with success")
			} else {
				assert.Contains(t, string(result.Stderr), "unknown ID")
				assert.Equal(t, 1, result.ExitCode, "should exit with error")
			}

			c, err = provider.New(ctx, &container.Init{Props: props})
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, c.Remove(ctx))
			})
			result = c.Run(ctx, &repb.Command{
				Arguments: []string{"id", "-g", "-n"},
			}, workDir, oci.Credentials{})
			g := strings.TrimSpace(string(result.Stdout))
			if tc.wantGroup != "" {
				assert.Equal(t, tc.wantGroup, g)
				assert.Empty(t, string(result.Stderr), "stderr should be empty")
				assert.Equal(t, 0, result.ExitCode, "should exit with success")
			} else {
				assert.Contains(t, string(result.Stderr), "unknown ID")
				assert.Equal(t, 1, result.ExitCode, "should exit with error")
			}
		})
	}
}

func TestPodmanRun_LongRunningProcess_CanGetAllLogs(t *testing.T) {
	ctx := context.Background()
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", `
			echo "Hello world"
			sleep 0.5
			echo "Hello again"
		`},
	}
	env := getTestEnv(t)

	provider, err := podman.NewProvider(env, rootDir)
	require.NoError(t, err)
	props := &platform.Properties{
		ContainerImage: serveBusyboxImage(t, ""),
		DockerNetwork:  "off",
	}
	c, err := provider.New(ctx, &container.Init{Props: props})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Remove(ctx))
	})

	res := c.Run(ctx, cmd, workDir, oci.Credentials{})

	assert.Equal(t, "Hello world\nHello again\n", string(res.Stdout))
}

func TestPodmanRun_CommandNotExecuted_RecordsStats(t *testing.T) {
	ctx := context.Background()
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	// Try running a command that doesn't exist, so that podman will not
	// successfully create the container. We should still report some execution
	// stats from the podman process itself.
	cmd := &repb.Command{
		Arguments: []string{"./SOME_COMMAND_THAT_DOES_NOT_EXIST"},
	}
	env := getTestEnv(t)

	provider, err := podman.NewProvider(env, rootDir)
	require.NoError(t, err)
	props := &platform.Properties{
		ContainerImage: serveBusyboxImage(t, ""),
		DockerNetwork:  "off",
	}
	c, err := provider.New(ctx, &container.Init{Props: props})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Remove(ctx))
	})

	res := c.Run(ctx, cmd, workDir, oci.Credentials{})

	require.NotEqual(t, 0, res.ExitCode, "sanity check: command should have failed")
	require.NotNil(t, res.UsageStats, "usage stats should not be nil")
	assert.Greater(t, res.UsageStats.CpuNanos, int64(0), "CPU should be > 0")
	assert.Greater(t, res.UsageStats.PeakMemoryBytes, int64(0), "peak mem usage should be > 0")
}

func TestPodmanRun_RecordsStats(t *testing.T) {
	// TODO(go/b/2942): this test is fairly flaky because sometimes the cgroup
	// cpu.stat file does not contain usage_usec.
	t.Skip()

	// Note: This test requires root. Under cgroup v2, root is not required, but
	// some devs' machines are running Ubuntu 20.04 currently, which only has
	// cgroup v1 enabled (enabling cgroup v2 requires modifying kernel boot
	// params).
	u, err := user.Current()
	require.NoError(t, err)
	if u.Uid != "0" {
		t.Skip("Test requires root")
	}
	// podman needs iptables which is in /usr/sbin.
	err = os.Setenv("PATH", os.Getenv("PATH")+":/usr/sbin")
	require.NoError(t, err)

	ctx := context.Background()
	rootDir := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, rootDir, "work")
	cmd := &repb.Command{
		Arguments: []string{"sh", "-c", "head -c 1000000000 /dev/urandom | sha256sum"},
	}
	env := getTestEnv(t)

	provider, err := podman.NewProvider(env, rootDir)
	require.NoError(t, err)
	props := &platform.Properties{
		ContainerImage: serveBusyboxImage(t, ""),
		DockerNetwork:  "off",
	}
	c, err := provider.New(ctx, &container.Init{Props: props})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Remove(ctx))
	})

	res := c.Run(ctx, cmd, workDir, oci.Credentials{})
	require.NoError(t, res.Error)
	t.Log(string(res.Stderr))
	require.Equal(t, res.ExitCode, 0)

	require.NotNil(t, res.UsageStats, "usage stats should not be nil")
	assert.Greater(t, res.UsageStats.CpuNanos, int64(0), "CPU should be > 0")
	assert.Greater(t, res.UsageStats.PeakMemoryBytes, int64(0), "peak mem usage should be > 0")
}

// TODO(http://go/b/3924): Figure out why this test fails on newer versions of busybox.
func TestSignal(t *testing.T) {
	ctx := context.Background()
	buildRoot := testfs.MakeTempDir(t)
	workDir := testfs.MakeDirAll(t, buildRoot, "work")
	testfs.WriteAllFileContents(t, workDir, map[string]string{"world.txt": "world"})
	env := getTestEnv(t)
	provider, err := podman.NewProvider(env, buildRoot)
	require.NoError(t, err)
	props := &platform.Properties{
		ContainerImage: serveBusyboxImage(t, ""),
		DockerNetwork:  "off",
	}
	c, err := provider.New(ctx, &container.Init{Props: props})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Remove(ctx))
	})

	cmd := &repb.Command{Arguments: []string{"sh", "-c", `
		trap 'echo "Got SIGTERM" && exit 1' TERM
		touch .STARTED
		sleep 999999999
	`}}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	signalErr := make(chan error, 1)
	go func() {
		if err := disk.WaitUntilExists(runCtx, filepath.Join(workDir, ".STARTED"), disk.WaitOpts{Timeout: -1}); err != nil {
			signalErr <- fmt.Errorf("wait for command to start: %w", err)
			cancel()
			return
		}
		// Do not cancel the signal itself when Run exits after receiving it.
		err := c.Signal(ctx, syscall.SIGTERM)
		signalErr <- err
		if err != nil {
			cancel()
		}
	}()

	result := c.Run(runCtx, cmd, workDir, oci.Credentials{})
	cancel() // Unblock the wait if Run returned before writing the file.
	require.NoError(t, <-signalErr, "signal running command: %v", result.Error)
	assert.NoError(t, result.Error)
	assert.Empty(t, string(result.Stderr))
	assert.Equal(t, "Got SIGTERM\n", string(result.Stdout))
}
