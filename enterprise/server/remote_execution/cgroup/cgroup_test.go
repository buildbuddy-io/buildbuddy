package cgroup

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/block_io"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/testing/protocmp"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
)

func TestSettingsMap(t *testing.T) {
	for _, test := range []struct {
		name          string
		settings      *scpb.CgroupSettings
		expectedMap   map[string]string
		expectedError string
	}{
		{
			name:        "nil",
			settings:    nil,
			expectedMap: map[string]string{},
		},
		{
			name:        "all fields unset",
			settings:    &scpb.CgroupSettings{},
			expectedMap: map[string]string{},
		},
		{
			name: "nested fields unset",
			settings: &scpb.CgroupSettings{
				BlockIoLimit: &scpb.CgroupSettings_BlockIOLimits{},
			},
			expectedMap: map[string]string{},
		},
		{
			name: "all fields set",
			settings: &scpb.CgroupSettings{
				CpuWeight:                proto.Int64(200),
				CpuQuotaLimitUsec:        proto.Int64(400e3),
				CpuQuotaPeriodUsec:       proto.Int64(100e3),
				CpuMaxBurstUsec:          proto.Int64(50e3),
				CpuUclampMin:             proto.Float32(12.34),
				CpuUclampMax:             proto.Float32(98.76),
				PidsMax:                  proto.Int64(2048),
				MemoryThrottleLimitBytes: proto.Int64(777e6),
				MemoryLimitBytes:         proto.Int64(800e6),
				MemorySoftGuaranteeBytes: proto.Int64(100e6),
				MemoryMinimumBytes:       proto.Int64(50e6),
				MemoryOomGroup:           proto.Bool(true),
				SwapThrottleLimitBytes:   proto.Int64(800e6),
				SwapLimitBytes:           proto.Int64(1e9),
				BlockIoLatencyTargetUsec: proto.Int64(100e3),
				BlockIoWeight:            proto.Int64(300),
				BlockIoLimit: &scpb.CgroupSettings_BlockIOLimits{
					Riops: proto.Int64(1000),
					Wiops: proto.Int64(500),
					Rbps:  proto.Int64(4096e3),
					Wbps:  proto.Int64(1024e3),
				},
				CpusetCpus: []int32{0, 1, 2, 3},
				NumaNode:   proto.Int32(0),
			},
			expectedMap: map[string]string{
				"cpu.weight":       "200",
				"cpu.max":          "400000 100000",
				"cpu.max.burst":    "50000",
				"cpu.uclamp.min":   "12.34",
				"cpu.uclamp.max":   "98.76",
				"pids.max":         "2048",
				"memory.high":      "777000000",
				"memory.max":       "800000000",
				"memory.low":       "100000000",
				"memory.min":       "50000000",
				"memory.oom.group": "1",
				"memory.swap.high": "800000000",
				"memory.swap.max":  "1000000000",
				"io.latency":       "279:8 target=100000",
				"io.weight":        "279:8 300",
				"io.max":           "279:8 riops=1000 wiops=500 rbps=4096000 wbps=1024000",
				"cpuset.cpus":      "0,1,2,3",
				"cpuset.mems":      "0",
			},
		},
		{
			name: "write cpu quota with only limit",
			settings: &scpb.CgroupSettings{
				CpuQuotaLimitUsec: proto.Int64(300_000),
			},
			expectedMap: map[string]string{
				"cpu.max": "300000",
			},
		},
		{
			name: "write cpu quota with only period",
			settings: &scpb.CgroupSettings{
				CpuQuotaPeriodUsec: proto.Int64(300_000),
			},
			expectedError: "cannot set CPU period without also setting quota",
		},
		{
			name: "write partial IO limits",
			settings: &scpb.CgroupSettings{
				BlockIoLimit: &scpb.CgroupSettings_BlockIOLimits{
					Wbps: proto.Int64(1024e3),
				},
			},
			expectedMap: map[string]string{
				"io.max": "279:8 wbps=1024000",
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			device := &block_io.Device{Maj: 279, Min: 8}
			m, err := settingsMap(test.settings, device)
			if test.expectedError == "" {
				require.NoError(t, err)
				require.Equal(t, test.expectedMap, m)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), test.expectedError)
			}
		})
	}
}

func TestReadCgroupProcs(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte("123\n456\n123\n"), 0o644))
	// Place a process in a child cgroup. Some container runtime
	// configurations place container processes in a child cgroup of the
	// container's top-level cgroup, which then lists no processes of its own.
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "child"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "child", "cgroup.procs"), []byte("789\n"), 0o644))

	// Processes listed in the cgroup and in its descendants should all appear
	// in the returned set, with duplicate entries collapsed.
	pids, err := ReadCgroupProcs(dir)
	require.NoError(t, err)
	require.Equal(t, map[int]struct{}{123: {}, 456: {}, 789: {}}, pids)
}

func TestReadCgroupProcsMissingCgroup(t *testing.T) {
	dir := t.TempDir()

	// A missing cgroup should surface as ErrNotExist so callers can
	// distinguish a deleted cgroup from an unreadable one.
	_, err := ReadCgroupProcs(filepath.Join(dir, "removed"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestReadMemoryMax(t *testing.T) {
	dir := t.TempDir()

	// A numeric memory.max value should be returned as the limit in bytes.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "memory.max"), []byte("1073741824\n"), 0644))
	limit, err := ReadMemoryMax(dir)
	require.NoError(t, err)
	require.NotNil(t, limit)
	require.Equal(t, int64(1073741824), *limit)

	// The special value "max" means the cgroup has no memory limit, which is
	// reported as nil.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "memory.max"), []byte("max\n"), 0644))
	limit, err = ReadMemoryMax(dir)
	require.NoError(t, err)
	require.Nil(t, limit)
}

func TestReadMemoryStatField(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "memory.stat"), []byte("anon 1024\nfile 2048\ninactive_file 512\n"), 0644))

	// The requested field's value should be returned, ignoring other fields.
	value, err := ReadMemoryStatField(dir, "inactive_file")
	require.NoError(t, err)
	require.Equal(t, int64(512), value)

	// Requesting a field that is not present in memory.stat should return an
	// error.
	_, err = ReadMemoryStatField(dir, "nonexistent_field")
	require.Error(t, err)
}

func TestComputeUnreclaimableMemoryBytes(t *testing.T) {
	for _, testCase := range []struct {
		name         string
		memoryCurr   string
		memoryStat   string
		wantBytes    int64
		wantErrMatch string
	}{
		{
			name:       "subtracts active and inactive file cache",
			memoryCurr: "750\n",
			memoryStat: "anon 500\ninactive_file 120\nactive_file 80\n",
			wantBytes:  550,
		},
		{
			name:       "clamps negative skew to zero",
			memoryCurr: "100\n",
			memoryStat: "inactive_file 90\nactive_file 60\n",
			wantBytes:  0,
		},
		{
			name:         "errors on negative memory.current",
			memoryCurr:   "-5\n",
			memoryStat:   "inactive_file 0\nactive_file 0\n",
			wantErrMatch: "negative",
		},
		{
			name:         "errors when inactive_file is missing",
			memoryCurr:   "750\n",
			memoryStat:   "anon 500\nactive_file 80\n",
			wantErrMatch: "inactive_file",
		},
		{
			name:         "errors when active_file is missing",
			memoryCurr:   "750\n",
			memoryStat:   "anon 500\ninactive_file 120\n",
			wantErrMatch: "active_file",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "memory.current"), []byte(testCase.memoryCurr), 0644))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "memory.stat"), []byte(testCase.memoryStat), 0644))

			got, err := ComputeUnreclaimableMemoryBytes(dir)
			if testCase.wantErrMatch != "" {
				require.ErrorContains(t, err, testCase.wantErrMatch)
				return
			}
			require.NoError(t, err)
			require.Equal(t, testCase.wantBytes, got)
		})
	}
}

func TestComputeUnreclaimableMemoryBytes_MissingDir(t *testing.T) {
	_, err := ComputeUnreclaimableMemoryBytes(filepath.Join(t.TempDir(), "removed"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestParsePSI(t *testing.T) {
	r := strings.NewReader(`some avg10=0.00 avg60=1.00 avg300=4.11 total=123456
full avg10=0.01 avg60=0.50 avg300=1.23 total=23456
`)
	psi, err := readPSI(r)
	require.NoError(t, err)
	require.Empty(t, cmp.Diff(&repb.PSI{
		Some: &repb.PSI_Metrics{
			Avg10:  0.0,
			Avg60:  1.0,
			Avg300: 4.11,
			Total:  123456,
		},
		Full: &repb.PSI_Metrics{
			Avg10:  0.01,
			Avg60:  0.5,
			Avg300: 1.23,
			Total:  23456,
		},
	}, psi, protocmp.Transform()))
}

func TestParseIOStats(t *testing.T) {
	r := strings.NewReader(`259:1 rbytes=688128 wbytes=0 rios=21 wios=0 dbytes=0 dios=0
9:0 rbytes=3952640 wbytes=0 rios=48 wios=0 dbytes=0 dios=0
`)
	stats, err := readIOStat(r)
	require.NoError(t, err)
	require.Empty(t, cmp.Diff([]*repb.CgroupIOStats{
		{Maj: 259, Min: 1, Rbytes: 688128, Wbytes: 0, Rios: 21, Wios: 0, Dbytes: 0, Dios: 0},
		{Maj: 9, Min: 0, Rbytes: 3952640, Wbytes: 0, Rios: 48, Wios: 0, Dbytes: 0, Dios: 0},
	}, stats, protocmp.Transform()))
}

func TestParentPath(t *testing.T) {
	for _, test := range []struct {
		name     string
		path     string
		expected string
	}{
		{
			name:     "root",
			path:     "/",
			expected: "/",
		},
		{
			name:     "cgroup root",
			path:     "/sys/fs/cgroup",
			expected: "/sys/fs/cgroup",
		},
		{
			name:     "cgroup root with trailing slash",
			path:     "/sys/fs/cgroup/",
			expected: "/sys/fs/cgroup",
		},
		{
			name:     "single level under cgroup root",
			path:     "/sys/fs/cgroup/foo",
			expected: "/sys/fs/cgroup",
		},
		{
			name:     "multi level under cgroup root",
			path:     "/sys/fs/cgroup/foo/bar",
			expected: "/sys/fs/cgroup/foo",
		},
		{
			name:     "relative path",
			path:     "foo",
			expected: ".",
		},
		{
			name:     "relative path with dot",
			path:     "./foo",
			expected: ".",
		},
		{
			name:     "empty string",
			path:     "",
			expected: ".",
		},
		{
			name:     "dot",
			path:     ".",
			expected: ".",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.expected, ParentPath(test.path))
		})
	}
}

func TestReadEffectiveCPULimit(t *testing.T) {
	for _, testCase := range []struct {
		name string
		// Files to write, keyed by path relative to the fake cgroupfs root.
		files      map[string]string
		onlineCPUs int
		// Expected limit for the "pod/container" cgroup, in milliCPU.
		expected int64
	}{
		{
			name:       "no limits",
			files:      map[string]string{"cpuset.cpus.effective": "0-63"},
			onlineCPUs: 64,
			expected:   64_000,
		},
		{
			name: "quota on an ancestor",
			files: map[string]string{
				"cpuset.cpus.effective": "0-63",
				"pod/cpu.max":           "5600000 100000",
				"pod/container/cpu.max": "max 100000",
			},
			onlineCPUs: 64,
			expected:   56_000,
		},
		{
			name: "fractional quota",
			files: map[string]string{
				"cpuset.cpus.effective": "0-63",
				"pod/container/cpu.max": "150000 100000",
			},
			onlineCPUs: 64,
			expected:   1_500,
		},
		{
			name: "nearest cpuset",
			files: map[string]string{
				"cpuset.cpus.effective":     "0-63",
				"pod/cpuset.cpus.effective": "0-7,16-23",
			},
			onlineCPUs: 64,
			expected:   16_000,
		},
		{
			name:       "no cpuset controller",
			files:      map[string]string{},
			onlineCPUs: 8,
			expected:   8_000,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			// Build a fake cgroupfs with a pod cgroup containing a container
			// cgroup, then read the container's limit.
			root := t.TempDir()
			require.NoError(t, os.MkdirAll(filepath.Join(root, "pod", "container"), 0755))
			for path, content := range testCase.files {
				require.NoError(t, os.WriteFile(filepath.Join(root, path), []byte(content+"\n"), 0644))
			}

			limit, err := readEffectiveCPULimit(root, filepath.Join(root, "pod", "container"), testCase.onlineCPUs)
			require.NoError(t, err)
			require.Equal(t, testCase.expected, limit)
		})
	}
}

func TestWriteFreeze(t *testing.T) {
	for _, test := range []struct {
		name           string
		initialContent string
		freeze         bool
		wantContent    string
	}{
		{name: "freeze", initialContent: "0\n", freeze: true, wantContent: "1"},
		{name: "unfreeze", initialContent: "1\n", freeze: false, wantContent: "0"},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "cgroup.freeze"), []byte(test.initialContent), 0o644))

			err := WriteFreeze(dir, test.freeze)
			require.NoError(t, err)

			content, err := os.ReadFile(filepath.Join(dir, "cgroup.freeze"))
			require.NoError(t, err)
			require.Equal(t, test.wantContent, string(content))
		})
	}
}

func TestWaitFrozen(t *testing.T) {
	for _, test := range []struct {
		name          string
		initialEvents string
		frozen        bool
		updatedEvents string
	}{
		{name: "frozen", initialEvents: "populated 1\nfrozen 0\n", frozen: true, updatedEvents: "populated 1\nfrozen 1\n"},
		{name: "not frozen", initialEvents: "populated 1\nfrozen 1\n", frozen: false, updatedEvents: "populated 1\nfrozen 0\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte(test.initialEvents), 0o644))

			waitErr := make(chan error, 1)
			go func() { waitErr <- WaitFrozen(t.Context(), dir, test.frozen) }()

			// WaitFrozen should not return while cgroup.events still reports
			// the initial state.
			select {
			case err := <-waitErr:
				require.FailNowf(t, "WaitFrozen returned early", "err: %v", err)
			case <-time.After(20 * time.Millisecond):
			}

			// Replace cgroup.events with a rename so that WaitFrozen never
			// reads a partially written file.
			require.NoError(t, os.WriteFile(filepath.Join(dir, "cgroup.events.tmp"), []byte(test.updatedEvents), 0o644))
			require.NoError(t, os.Rename(filepath.Join(dir, "cgroup.events.tmp"), filepath.Join(dir, "cgroup.events")))
			err := <-waitErr
			require.NoError(t, err)
		})
	}
}

func TestWaitFrozenContextDone(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 1\nfrozen 0\n"), 0o644))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()

	err := WaitFrozen(ctx, dir, true)

	require.ErrorIs(t, err, context.DeadlineExceeded)
}
