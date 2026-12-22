package container_test

import (
	"context"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/container"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oci"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/buildbuddy-io/buildbuddy/server/util/timeseries"
	"github.com/google/go-cmp/cmp"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/testing/protocmp"

	espb "github.com/buildbuddy-io/buildbuddy/proto/execution_stats"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
)

type FakeContainer struct {
	RequiredPullCredentials oci.Credentials
	PullCount               int
	PullErr                 error
	pullDelay               time.Duration
}

func (c *FakeContainer) IsolationType() string {
	return "fake"
}
func (c *FakeContainer) ExecutionWritesHostWorkspace() bool { return true }
func (c *FakeContainer) Run(context.Context, *repb.Command, string, oci.Credentials) *interfaces.CommandResult {
	return nil
}
func (c *FakeContainer) IsImageCached(context.Context) (bool, error) {
	return c.PullCount > 0, nil
}
func (c *FakeContainer) PullImage(ctx context.Context, creds oci.Credentials) error {
	if c.pullDelay > 0*time.Second {
		time.Sleep(c.pullDelay)
	}
	if c.PullErr != nil {
		return c.PullErr
	}
	if creds != c.RequiredPullCredentials {
		return status.PermissionDeniedError("Permission denied: wrong pull credentials")
	}
	c.PullCount++
	return nil
}
func (c *FakeContainer) Create(context.Context, string) error { return nil }
func (c *FakeContainer) Exec(context.Context, *repb.Command, *interfaces.Stdio) *interfaces.CommandResult {
	return nil
}
func (c *FakeContainer) Signal(context.Context, syscall.Signal) error {
	return status.UnimplementedError("not implemented")
}
func (c *FakeContainer) Remove(ctx context.Context) error  { return nil }
func (c *FakeContainer) Pause(ctx context.Context) error   { return nil }
func (c *FakeContainer) Unpause(ctx context.Context) error { return nil }
func (c *FakeContainer) UnreclaimableHostMemoryBytes(context.Context) (*int64, error) {
	return new(int64(0)), nil
}

func userCtx(t *testing.T, ta *testauth.TestAuthenticator, userID string) context.Context {
	ctx, err := ta.WithAuthenticatedUser(context.Background(), userID)
	require.NoError(t, err)
	return ctx
}

func TestPullImageIfNecessary_ValidCredentials(t *testing.T) {
	env := testenv.GetTestEnv(t)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1", "US2", "GR2"))
	env.SetAuthenticator(ta)
	env.SetImageCacheAuthenticator(container.NewImageCacheAuthenticator(container.ImageCacheAuthenticatorOpts{}))
	imageRef := "docker.io/some-org/some-image:v1.0.0"
	ctx := userCtx(t, ta, "US1")
	goodCreds1 := oci.Credentials{
		Username: "user",
		Password: "short-lived-token-1",
	}
	goodCreds2 := oci.Credentials{
		Username: "user",
		Password: "short-lived-token-2",
	}
	c := &FakeContainer{RequiredPullCredentials: goodCreds1}

	assert.Equal(t, 0, c.PullCount, "sanity check: pull count should be 0 initially")

	err := container.PullImageIfNecessary(ctx, env, c, goodCreds1, imageRef, false)

	require.NoError(t, err)
	assert.Equal(t, 1, c.PullCount, "should pull the image if credentials are valid")

	err = container.PullImageIfNecessary(ctx, env, c, goodCreds1, imageRef, false)

	require.NoError(t, err)
	assert.Equal(t, 1, c.PullCount, "should not need to immediately re-authenticate with the remote registry")

	err = container.PullImageIfNecessary(ctx, env, c, goodCreds2, imageRef, false)

	require.NoError(t, err)
	assert.Equal(
		t, 1, c.PullCount,
		"should not need to immediately re-authenticate even if a different short-lived token is provided, since the group just pulled the image")
}

func TestPullImageIfNecessary_InvalidCredentials_PermissionDenied(t *testing.T) {
	env := testenv.GetTestEnv(t)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1", "US2", "GR2"))
	env.SetAuthenticator(ta)
	env.SetImageCacheAuthenticator(container.NewImageCacheAuthenticator(container.ImageCacheAuthenticatorOpts{}))
	imageRef := "docker.io/some-org/some-image:v1.0.0"
	ctx := userCtx(t, ta, "US1")
	goodCreds := oci.Credentials{
		Username: "user",
		Password: "secret",
	}
	c := &FakeContainer{RequiredPullCredentials: goodCreds}
	badCreds := oci.Credentials{
		Username: "user",
		Password: "trying-to-guess-the-real-secret",
	}

	err := container.PullImageIfNecessary(ctx, env, c, badCreds, imageRef, false)

	require.True(t, status.IsPermissionDeniedError(err), "should return PermissionDenied if credentials are valid")

	err = container.PullImageIfNecessary(ctx, env, c, badCreds, imageRef, false)

	require.True(t, status.IsPermissionDeniedError(err), "should return PermissionDenied on subsequent attempts as well")

	err = container.PullImageIfNecessary(ctx, env, c, goodCreds, imageRef, false)

	require.NoError(t, err, "good creds should still work after previous incorrect attempts")
}

func TestPullImageIfNecessary_NonOCIFetcherPullErrors(t *testing.T) {
	for _, tc := range []struct {
		name        string
		pullErr     error
		wantStatus  string
		wantCounted bool
	}{
		{
			name:        "resource exhausted",
			pullErr:     status.ResourceExhaustedError("remote registry rate limited"),
			wantStatus:  metrics.OCIFetcherStatusError,
			wantCounted: true,
		},
		{
			name:        "permission denied",
			pullErr:     status.PermissionDeniedError("wrong pull credentials"),
			wantStatus:  metrics.OCIFetcherStatusUserError,
			wantCounted: false,
		},
		{
			name:        "not found",
			pullErr:     status.NotFoundError("image not found"),
			wantStatus:  metrics.OCIFetcherStatusUserError,
			wantCounted: false,
		},
		{
			name:        "unavailable",
			pullErr:     status.UnavailableError("remote registry unavailable"),
			wantStatus:  metrics.OCIFetcherStatusError,
			wantCounted: true,
		},
	} {
		for _, useOCIFetcher := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/use_oci_fetcher_%t", tc.name, useOCIFetcher), func(t *testing.T) {
				env := testenv.GetTestEnv(t)
				imageRef := "docker.io/some-org/some-image:v1.0.0"
				ctx := context.Background()
				c := &FakeContainer{PullErr: tc.pullErr}

				err := container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, imageRef, useOCIFetcher)

				require.Error(t, err)
				require.Equal(t, tc.wantStatus, container.ImagePullMetricStatus(err))
				require.Equal(t, tc.wantCounted, container.ShouldCountImagePullError(err))
			})
		}
	}
}

func TestImagePullMetricStatus(t *testing.T) {
	for _, tc := range []struct {
		name        string
		err         error
		wantStatus  string
		wantCounted bool
	}{
		{
			name:        "nil",
			err:         nil,
			wantStatus:  metrics.OCIFetcherStatusOK,
			wantCounted: false,
		},
		{
			name:        "unknown error",
			err:         status.UnknownError("network unavailable"),
			wantStatus:  metrics.OCIFetcherStatusError,
			wantCounted: true,
		},
		{
			name:        "resource exhausted",
			err:         status.ResourceExhaustedError("remote registry rate limited"),
			wantStatus:  metrics.OCIFetcherStatusError,
			wantCounted: true,
		},
		{
			name:        "permission denied",
			err:         status.PermissionDeniedError("wrong pull credentials"),
			wantStatus:  metrics.OCIFetcherStatusUserError,
			wantCounted: false,
		},
		{
			name:        "not found",
			err:         status.NotFoundError("image not found"),
			wantStatus:  metrics.OCIFetcherStatusUserError,
			wantCounted: false,
		},
		{
			name:        "unavailable",
			err:         status.UnavailableError("remote registry unavailable"),
			wantStatus:  metrics.OCIFetcherStatusError,
			wantCounted: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.wantStatus, container.ImagePullMetricStatus(tc.err))
			require.Equal(t, tc.wantCounted, container.ShouldCountImagePullError(tc.err))
		})
	}
}

func TestPullImageIfNecessary_ParallelCallsSerialized(t *testing.T) {
	env := testenv.GetTestEnv(t)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1", "US2", "GR2"))
	env.SetAuthenticator(ta)
	env.SetImageCacheAuthenticator(container.NewImageCacheAuthenticator(container.ImageCacheAuthenticatorOpts{}))
	imageRef := "docker.io/some-org/some-image:v1.0.0"
	ctx := userCtx(t, ta, "US1")
	c := &FakeContainer{pullDelay: time.Second}

	assert.Equal(t, 0, c.PullCount, "sanity check: pull count should be 0 initially")
	eg := errgroup.Group{}
	for range 20 {
		eg.Go(func() error { return container.PullImageIfNecessary(ctx, env, c, oci.Credentials{}, imageRef, false) })
	}
	require.NoError(t, eg.Wait())
	assert.Equal(t, 1, c.PullCount, "image should only be pulled once")
}

func TestImageCacheAuthenticator(t *testing.T) {
	env := testenv.GetTestEnv(t)
	ta := testauth.NewTestAuthenticator(t, testauth.TestUsers("US1", "GR1", "US2", "GR2"))
	env.SetAuthenticator(ta)

	auth := container.NewImageCacheAuthenticator(container.ImageCacheAuthenticatorOpts{})

	{
		token1, err := container.NewImageCacheToken(
			userCtx(t, ta, "US1"),
			env,
			oci.Credentials{Username: "user1", Password: "pass1"},
			"gcr.io/org1/image:latest",
		)

		require.NoError(t, err)

		isAuthorized := auth.IsAuthorized(token1)

		assert.False(t, isAuthorized, "Tokens should not be initially authorized")
	}

	{
		token1, err := container.NewImageCacheToken(
			userCtx(t, ta, "US1"),
			env,
			oci.Credentials{Username: "user1", Password: "pass1"},
			"gcr.io/org1/image:latest",
		)

		require.NoError(t, err)

		auth.Refresh(token1)
		isAuthorized := auth.IsAuthorized(token1)

		assert.True(t, isAuthorized, "Tokens should be authorized after authenticating with the remote registry")
	}

	{
		token2, err := container.NewImageCacheToken(
			userCtx(t, ta, "US2"),
			env,
			oci.Credentials{Username: "user1", Password: "pass1"},
			"gcr.io/org1/image:latest",
		)

		require.NoError(t, err)

		isAuthorized := auth.IsAuthorized(token2)

		assert.False(
			t, isAuthorized,
			"Groups should not be able to access cached images until they re-authenticate with the registry, "+
				"even if using the same creds used previously by another group")
	}

	{
		anonToken, err := container.NewImageCacheToken(
			context.Background(),
			env,
			oci.Credentials{},
			"alpine:latest",
		)

		require.NoError(t, err)

		isAuthorized := auth.IsAuthorized(anonToken)

		assert.False(
			t, isAuthorized,
			"Publicly accessible images still need an initial auth check, "+
				"since we don't know ahead of time whether images are public",
		)
	}

	{
		anonToken, err := container.NewImageCacheToken(
			context.Background(),
			env,
			oci.Credentials{},
			"alpine:latest",
		)

		require.NoError(t, err)

		auth.Refresh(anonToken)
		isAuthorized := auth.IsAuthorized(anonToken)

		assert.True(t, isAuthorized, "Anonymous access should work after refreshing")
	}

	{
		opts := container.ImageCacheAuthenticatorOpts{
			// Have tokens expire in the past relative to when they are created, so we
			// can test expiration
			TokenTTL: -1 * time.Second,
		}
		auth := container.NewImageCacheAuthenticator(opts)

		immediatelyExpiredToken, err := container.NewImageCacheToken(
			userCtx(t, ta, "US1"),
			env,
			oci.Credentials{Username: "user1", Password: "pass1"},
			"gcr.io/org1/image:latest",
		)

		require.NoError(t, err)

		auth.Refresh(immediatelyExpiredToken)
		isAuthorized := auth.IsAuthorized(immediatelyExpiredToken)

		assert.False(t, isAuthorized, "Expired tokens should not be authorized")
	}
}

func TestUsageStats(t *testing.T) {
	s := &container.UsageStats{}
	require.Empty(t, cmp.Diff(&repb.UsageStats{}, s.TaskStats(), protocmp.Transform()))

	s.Reset()
	require.Empty(t, cmp.Diff(&repb.UsageStats{}, s.TaskStats(), protocmp.Transform()))

	// Observe some cgroup usage.
	s.Update(&repb.UsageStats{
		CpuNanos:       1e9,
		MemoryBytes:    50 * 1024 * 1024,
		CgroupIoStats:  &repb.CgroupIOStats{Maj: 8, Min: 0, Rbytes: 4096, Rios: 1},
		CpuPressure:    makePSI(100, 10),
		MemoryPressure: makePSI(2_000, 200),
		IoPressure:     makePSI(30_000, 3_000),
	})

	// Observe the same usage again but with higher memory.
	s.Update(&repb.UsageStats{
		CpuNanos:       1e9,
		MemoryBytes:    55 * 1024 * 1024,
		CgroupIoStats:  &repb.CgroupIOStats{Maj: 8, Min: 0, Rbytes: 4096, Rios: 1},
		CpuPressure:    makePSI(100, 10),
		MemoryPressure: makePSI(2_000, 200),
		IoPressure:     makePSI(30_000, 3_000),
	})

	// Observe the same usage again but with lower memory than the first
	// observation. Also, accumulate some CPU, read ops, and pressure stall
	// time.
	s.Update(&repb.UsageStats{
		CpuNanos:       2e9,
		MemoryBytes:    45 * 1024 * 1024,
		CgroupIoStats:  &repb.CgroupIOStats{Maj: 8, Min: 0, Rbytes: 8192, Rios: 2},
		CpuPressure:    makePSI(150, 10),
		MemoryPressure: makePSI(2_000, 200),
		IoPressure:     makePSI(30_000, 3_000),
	})
	require.Empty(t, cmp.Diff(&repb.UsageStats{
		CpuNanos:        2e9,
		MemoryBytes:     45 * 1024 * 1024,
		PeakMemoryBytes: 55 * 1024 * 1024,
		CgroupIoStats:   &repb.CgroupIOStats{Maj: 8, Min: 0, Rbytes: 8192, Rios: 2},
		CpuPressure:     makePSI(150, 10),
		MemoryPressure:  makePSI(2_000, 200),
		IoPressure:      makePSI(30_000, 3_000),
	}, s.TaskStats(), protocmp.Transform()))

	// Start a new task, using the same UsageStats instance. The cgroup
	// accumulated CPU etc. will not be reset, but the metrics that we report
	// should appear as though they were.
	s.Reset()
	require.Empty(t, cmp.Diff(&repb.UsageStats{
		CgroupIoStats:  &repb.CgroupIOStats{Maj: 8, Min: 0},
		CpuPressure:    makePSI(0, 0),
		MemoryPressure: makePSI(0, 0),
		IoPressure:     makePSI(0, 0),
	}, s.TaskStats(), protocmp.Transform()))

	// Re-observe the last observation again. The only usage that should be
	// reported is memory, since all other usage should be relative to the last
	// observation from the previous task.
	s.Update(&repb.UsageStats{
		CpuNanos:       2e9,
		MemoryBytes:    45 * 1024 * 1024,
		CgroupIoStats:  &repb.CgroupIOStats{Maj: 8, Min: 0, Rbytes: 8192, Rios: 2},
		CpuPressure:    makePSI(150, 10),
		MemoryPressure: makePSI(2_000, 200),
		IoPressure:     makePSI(30_000, 3_000),
	})
	require.Empty(t, cmp.Diff(&repb.UsageStats{
		MemoryBytes:     45 * 1024 * 1024,
		PeakMemoryBytes: 45 * 1024 * 1024,
		CgroupIoStats:   &repb.CgroupIOStats{Maj: 8, Min: 0},
		CpuPressure:     makePSI(0, 0),
		MemoryPressure:  makePSI(0, 0),
		IoPressure:      makePSI(0, 0),
	}, s.TaskStats(), protocmp.Transform()))

	// Accumulate some CPU usage, pressure stall time, and write IO. Task stats
	// should only reflect the accumulated amount.
	s.Update(&repb.UsageStats{
		CpuNanos:       2e9 + 7e9,
		MemoryBytes:    45 * 1024 * 1024,
		CgroupIoStats:  &repb.CgroupIOStats{Maj: 8, Min: 0, Rbytes: 8192, Rios: 2, Wbytes: 4096, Wios: 1},
		CpuPressure:    makePSI(150+117, 10+17),
		MemoryPressure: makePSI(2_000+1_118, 200+118),
		IoPressure:     makePSI(30_000+11_119, 3_000+1_119),
	})
	require.Empty(t, cmp.Diff(&repb.UsageStats{
		CpuNanos:        7e9,
		MemoryBytes:     45 * 1024 * 1024,
		CgroupIoStats:   &repb.CgroupIOStats{Maj: 8, Min: 0, Wbytes: 4096, Wios: 1},
		PeakMemoryBytes: 45 * 1024 * 1024,
		CpuPressure:     makePSI(117, 17),
		MemoryPressure:  makePSI(1_118, 118),
		IoPressure:      makePSI(11_119, 1_119),
	}, s.TaskStats(), protocmp.Transform()))
}

func TestUsageStats_GPUUsageReportsPeaks(t *testing.T) {
	stats := &container.UsageStats{}
	stats.Reset()

	// Observe two GPUs whose per-device peaks occur during different samples.
	// The peak total should be the largest simultaneous sum, not the sum of the
	// independent per-device peaks.
	stats.Update(&repb.UsageStats{GpuUsage: &repb.GPUUsage{
		TotalMemoryBytes: 300,
		DeviceUsage: []*repb.GPUDeviceUsage{
			{Id: "GPU-a", MemoryBytes: 100, Vendor: repb.GPUDeviceUsage_NVIDIA},
			{Id: "GPU-b", MemoryBytes: 200, Vendor: repb.GPUDeviceUsage_NVIDIA},
		},
	}})
	stats.Update(&repb.UsageStats{GpuUsage: &repb.GPUUsage{
		TotalMemoryBytes: 300,
		DeviceUsage: []*repb.GPUDeviceUsage{
			{Id: "GPU-a", MemoryBytes: 250},
			{Id: "GPU-b", MemoryBytes: 50},
		},
	}})
	stats.Update(&repb.UsageStats{GpuUsage: &repb.GPUUsage{
		TotalMemoryBytes: 400,
		DeviceUsage: []*repb.GPUDeviceUsage{
			{Id: "GPU-a", MemoryBytes: 200},
			{Id: "GPU-b", MemoryBytes: 200},
		},
	}})

	// A final empty sample after the processes exit should not discard the GPU
	// peaks observed while the task was running.
	stats.Update(&repb.UsageStats{})
	require.Empty(t, cmp.Diff(&repb.GPUUsage{
		PeakTotalMemoryBytes: 400,
		DeviceUsage: []*repb.GPUDeviceUsage{
			{Id: "GPU-a", PeakMemoryBytes: 250, Vendor: repb.GPUDeviceUsage_NVIDIA},
			{Id: "GPU-b", PeakMemoryBytes: 200, Vendor: repb.GPUDeviceUsage_NVIDIA},
		},
	}, stats.TaskStats().GetGpuUsage(), protocmp.Transform()))

	// A recycled runner should not carry GPU peaks into the next task.
	stats.Reset()
	require.Nil(t, stats.TaskStats().GetGpuUsage())
}

func TestUsageStats_ConcurrentUpdateAndBasicTaskStats(t *testing.T) {
	flags.Set(t, "executor.record_usage_timelines", true)

	stats := &container.UsageStats{}
	stats.Reset()

	var eg errgroup.Group
	eg.Go(func() error {
		for i := range 1000 {
			stats.Update(&repb.UsageStats{
				CpuNanos:      int64(i) * 1e6,
				MemoryBytes:   int64(i) * 1024,
				CgroupIoStats: &repb.CgroupIOStats{Rbytes: int64(i), Wbytes: int64(i)},
			})
		}
		return nil
	})
	eg.Go(func() error {
		for range 1000 {
			taskStats := stats.BasicTaskStats()
			_ = taskStats.GetMemoryBytes()
			_ = taskStats.GetCpuNanos()
		}
		return nil
	})

	require.NoError(t, eg.Wait())
}

func TestUsageStats_BasicTaskStatsOmitsTimeline(t *testing.T) {
	flags.Set(t, "executor.record_usage_timelines", true)

	stats := &container.UsageStats{}
	stats.Reset()
	stats.Update(&repb.UsageStats{
		CpuNanos:      1e6,
		MemoryBytes:   1024,
		CgroupIoStats: &repb.CgroupIOStats{},
	})

	// Full execution stats should include the timeline, but live stats polling
	// should skip it to avoid returning a pointer to mutable timeline state.
	require.NotNil(t, stats.TaskStats().GetTimeline())
	require.Nil(t, stats.BasicTaskStats().GetTimeline())
}

func TestUsageStats_Timeseries(t *testing.T) {
	flags.Set(t, "executor.record_usage_timelines", true)

	start := time.Unix(100, 0)
	clock := clockwork.NewFakeClockAt(start)
	lifetimeStats := &repb.UsageStats{CgroupIoStats: &repb.CgroupIOStats{}}
	stats := &container.UsageStats{Clock: clock}

	stats.Reset()
	clock.Advance(100 * time.Millisecond)
	lifetimeStats.CpuNanos += 3e9
	lifetimeStats.MemoryBytes = 500_000
	lifetimeStats.CgroupIoStats.Rbytes += 1000
	lifetimeStats.CgroupIoStats.Wbytes += 2000
	lifetimeStats.CgroupIoStats.Rios += 10
	lifetimeStats.CgroupIoStats.Wios += 20
	stats.Update(lifetimeStats)
	timeline := stats.TaskStats().GetTimeline()

	timestamps := timeseries.DeltaDecode(timeline.GetTimestamps())
	cpuSamples := timeseries.DeltaDecode(timeline.GetCpuSamples())
	memKBSamples := timeseries.DeltaDecode(timeline.GetMemoryKbSamples())
	rbytesSamples := timeseries.DeltaDecode(timeline.GetRbytesTotalSamples())
	wbytesSamples := timeseries.DeltaDecode(timeline.GetWbytesTotalSamples())
	riosSamples := timeseries.DeltaDecode(timeline.GetRiosTotalSamples())
	wiosSamples := timeseries.DeltaDecode(timeline.GetWiosTotalSamples())
	assert.Equal(t, start.UnixNano(), timeline.GetStartTime().AsTime().UnixNano())
	assert.Equal(t, []int64{
		start.UnixMilli(),
		start.UnixMilli() + 100,
	}, timestamps, "timestamps")
	assert.Equal(t, []int64{0, 3000}, cpuSamples, "cpu samples")
	assert.Equal(t, []int64{0, 500}, memKBSamples, "memory kb samples")
	assert.Equal(t, []int64{0, 1000}, rbytesSamples, "rbytes samples")
	assert.Equal(t, []int64{0, 2000}, wbytesSamples, "wbytes samples")
	assert.Equal(t, []int64{0, 10}, riosSamples, "rios samples")
	assert.Equal(t, []int64{0, 20}, wiosSamples, "wios samples")

	clock.Advance(250 * time.Millisecond)
	start = clock.Now()
	stats.Reset()
	clock.Advance(500 * time.Millisecond)
	lifetimeStats.CpuNanos += 7e9
	lifetimeStats.CgroupIoStats.Rbytes += 500
	lifetimeStats.CgroupIoStats.Wbytes += 300
	lifetimeStats.CgroupIoStats.Rios += 5
	lifetimeStats.CgroupIoStats.Wios += 3
	stats.Update(lifetimeStats)
	clock.Advance(500 * time.Millisecond)
	lifetimeStats.CpuNanos += 2.5e9
	lifetimeStats.MemoryBytes = 400_000
	lifetimeStats.CgroupIoStats.Rbytes += 250
	lifetimeStats.CgroupIoStats.Wbytes += 150
	lifetimeStats.CgroupIoStats.Rios += 2
	lifetimeStats.CgroupIoStats.Wios += 1
	stats.Update(lifetimeStats)
	timeline = stats.TaskStats().GetTimeline()

	timestamps = timeseries.DeltaDecode(timeline.GetTimestamps())
	cpuSamples = timeseries.DeltaDecode(timeline.GetCpuSamples())
	memKBSamples = timeseries.DeltaDecode(timeline.GetMemoryKbSamples())
	rbytesSamples = timeseries.DeltaDecode(timeline.GetRbytesTotalSamples())
	wbytesSamples = timeseries.DeltaDecode(timeline.GetWbytesTotalSamples())
	riosSamples = timeseries.DeltaDecode(timeline.GetRiosTotalSamples())
	wiosSamples = timeseries.DeltaDecode(timeline.GetWiosTotalSamples())
	assert.Equal(t, start.UnixNano(), timeline.GetStartTime().AsTime().UnixNano())
	assert.Equal(t, []int64{
		start.UnixMilli(),
		start.UnixMilli() + 500,
		start.UnixMilli() + 1000,
	}, timestamps, "timestamps")
	assert.Equal(t, []int64{0, 7000, 9500}, cpuSamples, "cpu samples")
	assert.Equal(t, []int64{0, 500, 400}, memKBSamples, "memory kb samples")
	assert.Equal(t, []int64{0, 500, 750}, rbytesSamples, "rbytes samples")
	assert.Equal(t, []int64{0, 300, 450}, wbytesSamples, "wbytes samples")
	assert.Equal(t, []int64{0, 5, 7}, riosSamples, "rios samples")
	assert.Equal(t, []int64{0, 3, 4}, wiosSamples, "wios samples")
}

func TestUsageStats_ZeroGPUUsageOmitted(t *testing.T) {
	flags.Set(t, "executor.record_usage_timelines", true)

	stats := &container.UsageStats{}
	stats.Reset()

	// Successful GPU readings that never observe any memory should not add an
	// empty summary or an all-zero timeline to the task stats.
	stats.Update(&repb.UsageStats{GpuUsage: &repb.GPUUsage{
		DeviceUsage: []*repb.GPUDeviceUsage{
			{Id: "GPU-a"},
		},
	}})
	stats.Update(&repb.UsageStats{GpuUsage: &repb.GPUUsage{}})

	taskStats := stats.TaskStats()
	require.Nil(t, taskStats.GetGpuUsage())
	require.Nil(t, taskStats.GetTimeline().GetGpuUsage())
}

func TestUsageStats_GPUTimeseries(t *testing.T) {
	flags.Set(t, "executor.record_usage_timelines", true)

	start := time.Unix(100, 0)
	clock := clockwork.NewFakeClockAt(start)
	stats := &container.UsageStats{Clock: clock}
	stats.Reset()

	// GPU tracking starts after the initial timeline sample. The total GPU
	// series should be backfilled with zero for that initial sample.
	clock.Advance(100 * time.Millisecond)
	stats.Update(&repb.UsageStats{GpuUsage: &repb.GPUUsage{
		TotalMemoryBytes: 100_000,
		DeviceUsage: []*repb.GPUDeviceUsage{
			{Id: "GPU-a", MemoryBytes: 100_000},
		},
	}})

	// An unavailable reading should preserve the last observation instead of
	// reporting a false zero.
	clock.Advance(100 * time.Millisecond)
	stats.Update(&repb.UsageStats{})

	// A larger reading spread across two devices should be recorded as the
	// new total.
	clock.Advance(100 * time.Millisecond)
	stats.Update(&repb.UsageStats{GpuUsage: &repb.GPUUsage{
		TotalMemoryBytes: 400_000,
		DeviceUsage: []*repb.GPUDeviceUsage{
			{Id: "GPU-a", MemoryBytes: 150_000},
			{Id: "GPU-b", MemoryBytes: 250_000},
		},
	}})

	// A successful empty reading should bring total GPU usage back to zero.
	clock.Advance(100 * time.Millisecond)
	stats.Update(&repb.UsageStats{GpuUsage: &repb.GPUUsage{}})

	timeline := stats.TaskStats().GetTimeline()
	assert.Equal(t, []int64{0, 100, 100, 400, 0}, timeseries.DeltaDecode(timeline.GetGpuUsage().GetTotalMemoryKbSamples()))

	// Recycled runners should begin the next task without the previous task's
	// final GPU reading or timeline.
	stats.Reset()
	require.Nil(t, stats.TaskStats().GetTimeline().GetGpuUsage())
}

// fakePausableContainer is a FakeContainer whose Pause sleeps for a
// configurable duration so tests can assert on TracedCommandContainer's
// pause timing.
type fakePausableContainer struct {
	FakeContainer
	pauseDelay time.Duration
}

func (c *fakePausableContainer) Pause(ctx context.Context) error {
	if c.pauseDelay > 0 {
		time.Sleep(c.pauseDelay)
	}
	return nil
}

// fakeFirecrackerLikeContainer is a FakeContainer that exposes
// PostCompletionStats with non-pause-duration fields, simulating what
// firecracker reports. TracedCommandContainer should preserve those
// fields and overwrite only PauseDurationUsec.
type fakeFirecrackerLikeContainer struct {
	fakePausableContainer
	stats *espb.PostCompletionStats
}

func (c *fakeFirecrackerLikeContainer) PostCompletionStats() *espb.PostCompletionStats {
	return c.stats
}

func TestTracedCommandContainer_PostCompletionStats_TimesPause(t *testing.T) {
	delegate := &fakePausableContainer{pauseDelay: 10 * time.Millisecond}
	tc := container.NewTracedCommandContainer(delegate)

	require.NoError(t, tc.Pause(context.Background()))

	stats := tc.PostCompletionStats()
	require.NotNil(t, stats)
	assert.GreaterOrEqual(t, stats.GetPauseDurationUsec(), (10 * time.Millisecond).Microseconds(),
		"pause duration should reflect time spent in Pause")
	assert.Nil(t, stats.GetFirecrackerPostExecStats(),
		"delegate without PostCompletionStats should yield no firecracker stats")
}

func TestTracedCommandContainer_PostCompletionStats_PreservesDelegateStats(t *testing.T) {
	delegateStats := &espb.PostCompletionStats{
		// A stale duration on the delegate's stats; TracedCommandContainer
		// should overwrite it with the measured value.
		PauseDurationUsec: 999999,
		FirecrackerPostExecStats: &espb.FirecrackerPostExecStats{
			SnapshotSavedLocally: true,
			SnapshotSavedBytes:   4242,
		},
	}
	delegate := &fakeFirecrackerLikeContainer{
		pauseDelay: 10 * time.Millisecond,
		stats:      delegateStats,
	}
	tc := container.NewTracedCommandContainer(delegate)

	require.NoError(t, tc.Pause(context.Background()))

	stats := tc.PostCompletionStats()
	require.NotNil(t, stats)
	assert.GreaterOrEqual(t, stats.GetPauseDurationUsec(), (10 * time.Millisecond).Microseconds(),
		"pause duration should reflect measured time, not the delegate's stale value")
	require.NotNil(t, stats.GetFirecrackerPostExecStats(), "delegate's firecracker stats should be preserved")
	assert.True(t, stats.GetFirecrackerPostExecStats().GetSnapshotSavedLocally())
	assert.Equal(t, int64(4242), stats.GetFirecrackerPostExecStats().GetSnapshotSavedBytes())
}

func TestTracedCommandContainer_PostCompletionStats_ResetOnRunAndExec(t *testing.T) {
	delegate := &fakePausableContainer{pauseDelay: 10 * time.Millisecond}
	tc := container.NewTracedCommandContainer(delegate)

	require.NoError(t, tc.Pause(context.Background()))
	require.GreaterOrEqual(t, tc.PostCompletionStats().GetPauseDurationUsec(), (10 * time.Millisecond).Microseconds())

	// Run resets the pause duration so the next pause doesn't inherit the
	// previous value.
	tc.Run(context.Background(), &repb.Command{}, "", oci.Credentials{})
	assert.Zero(t, tc.PostCompletionStats().GetPauseDurationUsec(), "Run should reset pause duration")

	require.NoError(t, tc.Pause(context.Background()))
	require.GreaterOrEqual(t, tc.PostCompletionStats().GetPauseDurationUsec(), (10 * time.Millisecond).Microseconds())

	// Exec also resets.
	tc.Exec(context.Background(), &repb.Command{}, &interfaces.Stdio{})
	assert.Zero(t, tc.PostCompletionStats().GetPauseDurationUsec(), "Exec should reset pause duration")
}

func makePSI(someTotal, fullTotal int64) *repb.PSI {
	return &repb.PSI{
		Some: &repb.PSI_Metrics{
			Total: someTotal,
		},
		Full: &repb.PSI_Metrics{
			Total: fullTotal,
		},
	}
}
