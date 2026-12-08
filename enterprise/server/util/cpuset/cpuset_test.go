package cpuset_test

import (
	"fmt"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/cpuset"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/buildbuddy-io/buildbuddy/server/util/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseCPUs(t *testing.T) {
	for _, test := range []struct {
		name          string
		input         string      // cpuset spec for CPUs returned by getTestCPUs
		expectedCPUs  map[int]int // expected CPU => node mapping
		expectedError string
	}{
		{
			name:         "single CPU",
			input:        "0",
			expectedCPUs: map[int]int{0: 0},
		},
		{
			name:         "multiple CPUs",
			input:        "0,1",
			expectedCPUs: map[int]int{0: 0, 1: 0},
		},
		{
			name:         "CPU range",
			input:        "0-2",
			expectedCPUs: map[int]int{0: 0, 1: 0, 2: 0},
		},
		{
			name:         "multiple CPUs and ranges",
			input:        "0,1-2,3",
			expectedCPUs: map[int]int{0: 0, 1: 0, 2: 0, 3: 0},
		},
		{
			name:         "multiple nodes and ranges with nodes",
			input:        "0:0,1:128-129,1",
			expectedCPUs: map[int]int{0: 0, 128: 1, 129: 1, 1: 0},
		},
		{
			name:          "invalid CPU",
			input:         "invalid",
			expectedError: `invalid CPU index "invalid"`,
		},
		{
			name:          "valid node with invalid CPU",
			input:         "0:invalid",
			expectedError: `invalid CPU index "invalid"`,
		},
		{
			name:          "invalid CPU range start",
			input:         "0:invalid-1",
			expectedError: `invalid CPU range start index "invalid"`,
		},
		{
			name:          "invalid CPU range end",
			input:         "0:0-invalid",
			expectedError: `invalid CPU range end index "invalid"`,
		},
		{
			name:          "CPU range end less than start",
			input:         "0:1-0",
			expectedError: `invalid CPU range end index 0: must exceed start index 1`,
		},
		{
			name:          "missing CPU range end",
			input:         "0:0-",
			expectedError: `invalid CPU range end index ""`,
		},
		{
			name:          "invalid node",
			input:         "1:0",
			expectedError: `invalid node: 1 for CPU 0: does not match OS-reported node: 0`,
		},
		{
			name:          "invalid CPU ID",
			input:         "0:600",
			expectedError: `invalid CPU 600 in cpuset flag: CPU does not exist on this machine`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			flags.Set(t, "executor.cpu_leaser.enable", true)
			flags.Set(t, "executor.cpu_leaser.cpuset", test.input)
			cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
			if test.expectedError != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), test.expectedError)
				return
			}

			// Lease 1 more than the number of CPUs we're expecting,
			// and make sure all the returned CPUs are in the expected set.
			actualCPUs := map[int]int{}
			for i := 0; i < len(test.expectedCPUs)+1; i++ {
				task := uuid.New()
				node, cpus, cancel := cs.Acquire(1000, task, cpuset.WithNoOverhead())
				defer cancel()
				for _, cpu := range cpus {
					actualCPUs[cpu] = node
				}
			}
			assert.Equal(t, test.expectedCPUs, actualCPUs)
		})
	}
}

func TestCPUSetAcquireRelease(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", true)
	flags.Set(t, "executor.cpu_leaser.overhead", 0)
	flags.Set(t, "executor.cpu_leaser.min_overhead", 0)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0:0-3")

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)
	task1 := uuid.New()
	_, cpus1, cancel1 := cs.Acquire(3000, task1)
	defer cancel1()
	assert.Equal(t, 3, len(cpus1))

	task2 := uuid.New()
	_, cpus2, cancel2 := cs.Acquire(1000, task2)
	defer cancel2()
	require.Equal(t, 1, len(cpus2))

	assert.NotContains(t, cpus1, cpus2[0])
}

func TestEvenDistributionUnderLoad(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", true)
	flags.Set(t, "executor.cpu_leaser.overhead", 0)
	flags.Set(t, "executor.cpu_leaser.min_overhead", 0)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0:0-3")

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)

	counts := make(map[int]int, 4)
	for range 100 {
		task := uuid.New()
		_, cpus, cancel := cs.Acquire(1000, task)
		for _, cpu := range cpus {
			counts[cpu] += 1
		}
		// Cancel when the test is over.
		defer cancel()
	}
	for _, count := range counts {
		assert.Equal(t, 25, count)
	}
}

func TestLeastLoadedCPUsAreSelected(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", true)
	flags.Set(t, "executor.cpu_leaser.overhead", 0)
	flags.Set(t, "executor.cpu_leaser.min_overhead", 0)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0:0-2")

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)

	// Acquire and hold a single-CPU lease on each of the three CPUs.
	cancels := make(map[int]func(), 3)
	for range 3 {
		_, cpus, cancel := cs.Acquire(1000, uuid.New())
		defer cancel()
		require.Len(t, cpus, 1)
		cancels[cpus[0]] = cancel
	}
	require.Len(t, cancels, 3, "expected the held leases to land on 3 distinct CPUs")

	// Acquire and hold another single-CPU lease. The CPU it lands on now
	// holds two leases.
	_, cpus, cancel := cs.Acquire(1000, uuid.New())
	defer cancel()
	require.Len(t, cpus, 1)
	doubleLoaded := cpus[0]

	// Release one of the initial leases on a CPU other than the double-loaded
	// one, leaving that CPU with no load. The CPU loads are now 2, 1, and 0.
	for cpu := range 3 {
		if cpu != doubleLoaded {
			cancels[cpu]()
			break
		}
	}

	// Acquire two CPUs. The CPUs with loads 0 and 1 should be selected, and
	// the CPU with two leases should be avoided.
	var leastLoaded []int
	for cpu := range 3 {
		if cpu != doubleLoaded {
			leastLoaded = append(leastLoaded, cpu)
		}
	}
	_, cpus, cancel = cs.Acquire(2000, uuid.New())
	defer cancel()
	require.ElementsMatch(t, leastLoaded, cpus)
}

func TestCPUSetOverhead(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", true)
	flags.Set(t, "executor.cpu_leaser.overhead", .20)
	flags.Set(t, "executor.cpu_leaser.min_overhead", 2)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0:0-47")

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)
	task1 := uuid.New()
	_, cpus1, cancel1 := cs.Acquire(1100, task1)
	defer cancel1()
	assert.Equal(t, 4, len(cpus1))

	task2 := uuid.New()
	_, cpus2, cancel2 := cs.Acquire(1800, task2)
	defer cancel2()
	require.Equal(t, 4, len(cpus2))

	assert.NotContains(t, cpus1, cpus2[0])

	task3 := uuid.New()
	_, cpus3, cancel3 := cs.Acquire(20_000, task3)
	defer cancel3()
	require.Equal(t, 24, len(cpus3))

	// Test that setting NoOverhead also works correctly, even when overhead
	// is configured.
	task4 := uuid.New()
	_, cpus4, cancel4 := cs.Acquire(3000, task4, cpuset.WithNoOverhead())
	defer cancel4()
	require.Equal(t, 3, len(cpus4))
}

func TestCPUSetRequestExceedsLeaseableCPUs(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", true)
	flags.Set(t, "executor.cpu_leaser.overhead", .20)
	flags.Set(t, "executor.cpu_leaser.min_overhead", 2)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0:0-31")

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)

	for _, tc := range []struct {
		name     string
		milliCPU int64
		opts     []any
	}{
		{name: "request plus overhead exceeds CPUs", milliCPU: 30_000},
		{name: "request equals CPUs", milliCPU: 32_000},
		{name: "request exceeds CPUs", milliCPU: 40_000},
		{name: "request equals CPUs without overhead", milliCPU: 32_000, opts: []any{cpuset.WithNoOverhead()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, cpus, cancel := cs.Acquire(tc.milliCPU, uuid.New(), tc.opts...)
			defer cancel()
			assert.Len(t, cpus, 32)
		})
	}
}

func TestCPUSetRequestExceedsLeaseableCPUsMultiNuma(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", true)
	flags.Set(t, "executor.cpu_leaser.overhead", .20)
	flags.Set(t, "executor.cpu_leaser.min_overhead", 2)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0:0-3,1:128-133")

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)

	// Leases come from a single node: the one with the most CPUs.
	numa, cpus, cancel := cs.Acquire(10_000, uuid.New())
	defer cancel()
	assert.Equal(t, 1, numa)
	assert.ElementsMatch(t, []int{128, 129, 130, 131, 132, 133}, cpus)
}

func TestCPUSetDisabled(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", false)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0:0-47")

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)
	task1 := uuid.New()
	numa1, cpus1, cancel1 := cs.Acquire(1100, task1)
	defer cancel1()

	assert.Equal(t, 0, numa1)
	assert.Equal(t, 48, len(cpus1))
}

func TestCPUSetDisabledNumaBalancing(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", false)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0:0-3,1:130-133")

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)
	nodeFrequency := make(map[int]int, 0)
	for range 1000 {
		task := uuid.New()
		numa, _, cancel := cs.Acquire(1100, task)
		nodeFrequency[numa]++
		cancel()
	}
	assert.Equal(t, 2, len(nodeFrequency))
	require.Equal(t, map[int]int{0: 500, 1: 500}, nodeFrequency)
}

func TestCPUSetDisabledManualCPUSet(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", false)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0:0-1,3")

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)
	task1 := uuid.New()
	numa1, cpus1, cancel1 := cs.Acquire(1100, task1)
	defer cancel1()
	assert.Equal(t, 0, numa1)
	// Should return all configured CPUs.
	assert.Equal(t, []int{0, 1, 3}, cpus1)
}

func TestNumaNodeFairness(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", true)
	flags.Set(t, "executor.cpu_leaser.overhead", 0)
	flags.Set(t, "executor.cpu_leaser.min_overhead", 0)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0:0-1,1:128-131,0:2-3")

	var allCPUs []int

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)
	task1 := uuid.New()
	_, cpus1, cancel1 := cs.Acquire(4000, task1)
	defer cancel1()
	allCPUs = append(allCPUs, cpus1...)

	task2 := uuid.New()
	_, cpus2, cancel2 := cs.Acquire(4000, task2)
	defer cancel2()
	allCPUs = append(allCPUs, cpus2...)

	assert.ElementsMatch(t, []int{0, 1, 2, 3, 128, 129, 130, 131}, allCPUs)

	task3 := uuid.New()
	_, cpus3, cancel3 := cs.Acquire(8000, task3)
	defer cancel3()
	assert.Equal(t, len(cpus3), 4)
}

func TestTiedNumaNodesRotate(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", true)
	flags.Set(t, "executor.cpu_leaser.overhead", 0)
	flags.Set(t, "executor.cpu_leaser.min_overhead", 0)
	flags.Set(t, "executor.cpu_leaser.cpuset", "")

	var topology []cpuset.CPUInfo
	for i, node := range []int{2, 5, 7} {
		for cpu := 4 * i; cpu < 4*(i+1); cpu++ {
			topology = append(topology, cpuset.CPUInfo{Processor: cpu, CoreID: cpu, NumaNode: node})
		}
	}
	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: topology})
	require.NoError(t, err)
	// Released leases leave every node idle, so each acquire is a tie.
	acquire := func(opts ...any) int {
		node, _, release := cs.Acquire(1000, uuid.New(), opts...)
		release()
		return node
	}
	var nodes []int
	for range 2 {
		nodes = append(nodes, acquire())
	}
	// Pinned acquires don't move the rotation.
	require.Equal(t, 2, acquire(cpuset.WithNumaNode(2)))
	require.Equal(t, -1, acquire(cpuset.WithNumaNode(3)))
	for range 3 {
		nodes = append(nodes, acquire())
	}
	assert.Equal(t, []int{2, 5, 7, 2, 5}, nodes)
}

func TestWithNumaNode(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", true)
	flags.Set(t, "executor.cpu_leaser.overhead", 0)
	flags.Set(t, "executor.cpu_leaser.min_overhead", 0)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0:0-3,1:128-131")

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)
	// Load node 1 more heavily than node 0.
	_, busy, cancelBusy := cs.Acquire(2000, uuid.New(), cpuset.WithNumaNode(1))
	defer cancelBusy()
	require.Len(t, busy, 2)
	for _, cpu := range busy {
		require.Contains(t, []int{128, 129, 130, 131}, cpu)
	}

	// The requested node is used even though node 0 is less loaded, and the
	// least loaded CPUs on it are chosen.
	task := uuid.New()
	node, cpus, cancel := cs.Acquire(2000, task, cpuset.WithNoOverhead(), cpuset.WithNumaNode(1))
	assert.Equal(t, 1, node)
	assert.Len(t, cpus, 2)
	for _, cpu := range cpus {
		assert.Contains(t, []int{128, 129, 130, 131}, cpu)
		assert.NotContains(t, busy, cpu)
	}

	cancel()
	assert.NotContains(t, cs.TestOnlyGetOpenLeases(), task)
}

func TestNumaNodesAreNotSplit(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", true)
	flags.Set(t, "executor.cpu_leaser.overhead", 0)
	flags.Set(t, "executor.cpu_leaser.min_overhead", 0)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0:0-3,1:128-131")

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)
	task1 := uuid.New()
	_, cpus1, cancel1 := cs.Acquire(4000, task1)
	defer cancel1()
	assert.Equal(t, 4, len(cpus1))
}

func TestNonContiguousNumaNodes(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", true)
	flags.Set(t, "executor.cpu_leaser.overhead", 0)
	flags.Set(t, "executor.cpu_leaser.min_overhead", 0)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0:0-3,1:128-131")

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)

	task1 := uuid.New()
	numa1, cpus1, cancel1 := cs.Acquire(4000, task1)
	defer cancel1()

	task2 := uuid.New()
	numa2, cpus2, cancel2 := cs.Acquire(4000, task2)
	defer cancel2()

	assert.NotElementsMatch(t, cpus1, cpus2)
	assert.NotEqual(t, numa1, numa2)
}

func TestMaxNumberOfLeases(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", true)
	flags.Set(t, "executor.cpu_leaser.overhead", 0)
	flags.Set(t, "executor.cpu_leaser.min_overhead", 0)
	flags.Set(t, "executor.cpu_leaser.cpuset", "0")
	// Don't log warnings to avoid spamming test logs.
	flags.Set(t, "executor.cpu_leaser.warn_about_leaks", false)

	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
	require.NoError(t, err)

	numLeases := cpuset.MaxNumLeases * 3
	taskIDs := make([]string, numLeases)
	cancels := make([]func(), numLeases)
	for i := range numLeases {
		task := uuid.New()
		_, _, cancel := cs.Acquire(1000, task)
		taskIDs[i] = task
		cancels[i] = cancel
	}

	require.Equal(t, cpuset.MaxNumLeases, len(cs.TestOnlyGetOpenLeases()))
	for _, cancel := range cancels {
		cancel()
	}

	// There should be no open leases, and no active load after
	// cancelling all open leases.
	require.Equal(t, 0, len(cs.TestOnlyGetOpenLeases()))
	for _, load := range cs.TestOnlyGetLoads() {
		require.Equal(t, 0, load)
	}
}

// Returns test CPU info:
//
// 0-127: physical node 0
// 128-255: physical node 1
// 256-383: physical node 0
// 384-511: physical node 1
func getTestCPUs() []cpuset.CPUInfo {
	var out []cpuset.CPUInfo
	for i := range 512 {
		out = append(out, cpuset.CPUInfo{
			Processor: i,
			CoreID:    i % 256,
			NumaNode:  (i / 128) % 2,
		})
	}
	return out
}

func TestPhysicalCoreLeasing(t *testing.T) {
	for _, restricted := range []bool{false, true} {
		t.Run(fmt.Sprintf("restricted=%t", restricted), func(t *testing.T) {
			flags.Set(t, "executor.cpu_leaser.enable", true)
			flags.Set(t, "executor.cpu_leaser.cpuset", "")
			var topology []cpuset.CPUInfo
			for core := range 8 {
				for _, cpu := range []int{2 * core, 2*core + 1} {
					topology = append(topology, cpuset.CPUInfo{Processor: cpu, CoreID: 2 * core, NumaNode: 0})
				}
			}
			if restricted {
				flags.Set(t, "executor.cpu_leaser.cpuset", "0-15")
			}
			cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: topology})
			require.NoError(t, err)
			var all []int
			var releases []func()
			for i := range 4 {
				node, cpus, release := cs.Acquire(4000, uuid.New(), cpuset.WithNoOverhead())
				require.Equal(t, 0, node)
				require.Len(t, cpus, 4)
				cores := map[int]bool{}
				for _, cpu := range cpus {
					cores[cpu/2] = true
				}
				require.Len(t, cores, 4, "each lease should span distinct cores")
				if i == 1 {
					first := map[int]bool{}
					for _, cpu := range all {
						first[cpu/2] = true
					}
					for core := range cores {
						require.False(t, first[core], "use idle cores before siblings of leased cores")
					}
				}
				all = append(all, cpus...)
				releases = append(releases, release)
			}
			unique := map[int]bool{}
			for _, cpu := range all {
				unique[cpu] = true
			}
			require.Len(t, unique, 16, "SMT capacity remains available")
			for _, release := range releases {
				release()
			}
			for _, load := range cs.TestOnlyGetLoads() {
				require.Zero(t, load)
			}
			_, cpus, release := cs.Acquire(16000, uuid.New(), cpuset.WithNoOverhead())
			defer release()
			require.Len(t, cpus, 16)
		})
	}
}

func TestNUMALoadPerPhysicalCore(t *testing.T) {
	flags.Set(t, "executor.cpu_leaser.enable", true)
	flags.Set(t, "executor.cpu_leaser.cpuset", "")
	var topology []cpuset.CPUInfo
	// Equal logical CPU counts, but node 7 has twice the physical cores.
	for core := range 6 {
		node := 2
		if core >= 2 {
			node = 7
		}
		threads := []int{core}
		if core < 2 {
			threads = append(threads, core+6)
		}
		for _, cpu := range threads {
			topology = append(topology, cpuset.CPUInfo{Processor: cpu, CoreID: core, NumaNode: node})
		}
	}
	cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: topology})
	require.NoError(t, err)
	counts := map[int]int{}
	for range 12 {
		node, cpus, release := cs.Acquire(1000, uuid.New(), cpuset.WithNoOverhead())
		defer release()
		require.Len(t, cpus, 1)
		counts[node]++
		if counts[2]+counts[7] == 2 {
			require.Equal(t, 1, counts[2])
			require.Equal(t, 1, counts[7])
		}
	}
	require.Equal(t, map[int]int{2: 4, 7: 8}, counts)
}

func BenchmarkAcquirePhysicalCores(b *testing.B) {
	flags.Set(b, "executor.cpu_leaser.enable", true)
	flags.Set(b, "executor.cpu_leaser.warn_about_leaks", false)
	flags.Set(b, "executor.cpu_leaser.cpuset", "")
	for _, size := range []int64{4, 32, 256} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: getTestCPUs()})
			require.NoError(b, err)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, _, release := cs.Acquire(size*1000, "benchmark", cpuset.WithNoOverhead())
				release()
			}
		})
	}
}

func TestPhysicalCorePartialSaturation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		depth int
		keep  map[int]bool
		want  []int
	}{
		{"busy cores", 1, map[int]bool{0: true, 1: true, 2: true, 3: true}, []int{4, 5, 6, 7}},
		{"heavily busy cores", 5, map[int]bool{0: true, 1: true, 2: true, 3: true}, []int{4, 5, 6, 7}},
		{"idle siblings", 1, map[int]bool{0: true, 2: true}, []int{1, 3, 4, 6}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "executor.cpu_leaser.enable", true)
			flags.Set(t, "executor.cpu_leaser.cpuset", "")
			var topology []cpuset.CPUInfo
			for cpu := range 8 {
				topology = append(topology, cpuset.CPUInfo{Processor: cpu, CoreID: cpu / 2})
			}
			cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: topology})
			require.NoError(t, err)
			var releaseIdle []func()
			counts := map[int]int{}
			for range 8 * tc.depth {
				_, cpus, release := cs.Acquire(1000, uuid.New(), cpuset.WithNoOverhead())
				require.Len(t, cpus, 1)
				counts[cpus[0]]++
				t.Cleanup(release)
				if !tc.keep[cpus[0]] {
					releaseIdle = append(releaseIdle, release)
				}
			}
			for cpu := range 8 {
				require.Equal(t, tc.depth, counts[cpu])
			}
			for _, release := range releaseIdle {
				release()
			}
			_, cpus, release := cs.Acquire(4000, uuid.New(), cpuset.WithNoOverhead())
			t.Cleanup(release)
			require.ElementsMatch(t, tc.want, cpus)
		})
	}
}

func TestCoreIDsScopedToNUMANode(t *testing.T) {
	for _, omitted := range []bool{false, true} {
		t.Run(fmt.Sprint(omitted), func(t *testing.T) {
			flags.Set(t, "executor.cpu_leaser.enable", true)
			flags.Set(t, "executor.cpu_leaser.cpuset", "")
			var topology []cpuset.CPUInfo
			for cpu := range 8 {
				info := cpuset.CPUInfo{Processor: cpu, NumaNode: cpu / 4}
				if !omitted {
					info.CoreID = (cpu % 4) / 2
				}
				topology = append(topology, info)
			}
			cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: topology})
			require.NoError(t, err)
			counts := map[int]int{}
			for range 8 {
				node, cpus, release := cs.Acquire(1000, uuid.New(), cpuset.WithNoOverhead())
				t.Cleanup(release)
				require.Len(t, cpus, 1)
				require.Equal(t, node, cpus[0]/4)
				counts[node]++
			}
			require.Equal(t, map[int]int{0: 4, 1: 4}, counts)
		})
	}
}

func TestPartialCoreCPUSet(t *testing.T) {
	for _, restriction := range []string{"", "1-14"} {
		t.Run(fmt.Sprintf("cpuset=%s", restriction), func(t *testing.T) {
			flags.Set(t, "executor.cpu_leaser.enable", true)
			flags.Set(t, "executor.cpu_leaser.cpuset", restriction)
			var topology []cpuset.CPUInfo
			for cpu := range 16 {
				topology = append(topology, cpuset.CPUInfo{Processor: cpu, CoreID: 2 * (cpu / 2)})
			}
			cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: topology})
			require.NoError(t, err)
			_, cpus, release := cs.Acquire(10000, uuid.New(), cpuset.WithNoOverhead())
			defer release()
			require.Len(t, cpus, 10)
			cores := map[int]int{}
			for _, cpu := range cpus {
				if restriction != "" {
					require.GreaterOrEqual(t, cpu, 1)
					require.LessOrEqual(t, cpu, 14)
				}
				cores[cpu/2]++
			}
			require.Len(t, cores, 8)
			if restriction != "" {
				require.Equal(t, 1, cores[0])
				require.Equal(t, 1, cores[7])
			}
			for _, count := range cores {
				require.LessOrEqual(t, count, 2)
			}
		})
	}
}

func TestGetCPUs(t *testing.T) {
	cpus, err := cpuset.GetCPUs()
	require.NoError(t, err)
	require.NotEmpty(t, cpus)
	seen := map[int]bool{}
	for _, cpu := range cpus {
		require.False(t, seen[cpu.Processor], "duplicate logical CPU %d", cpu.Processor)
		seen[cpu.Processor] = true
		require.GreaterOrEqual(t, cpu.NumaNode, 0)
		require.GreaterOrEqual(t, cpu.CoreID, 0)
		require.LessOrEqual(t, cpu.CoreID, cpu.Processor)
	}
}

func TestPreferLeastLoadedLogicalCPUs(t *testing.T) {
	for _, tc := range []struct {
		name    string
		loads   [][]int
		request int
		want    []int
	}{
		{"idle sibling on busy core", [][]int{{0, 3, 1, 1}}, 1, []int{0}},
		{"idle CPUs on busy node", [][]int{{2, 2, 2, 2, 2, 2, 0, 0}, {1, 1, 1, 1, 1, 1, 1, 1}}, 2, []int{6, 7}},
		{"idle smaller node", [][]int{{0, 0, 0, 0}, {2, 2, 2, 2, 2, 2, 2, 2}}, 6, []int{0, 1, 2, 3}},
		{"one idle CPU on busy node", [][]int{{0, 3, 3, 3}, {1, 1, 1, 1}}, 4, []int{4, 5, 6, 7}},
		{"too small idle node", [][]int{{0, 0}, {0, 1, 1, 1, 1, 1, 1, 1}}, 8, []int{2, 3, 4, 5, 6, 7, 8, 9}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "executor.cpu_leaser.enable", true)
			flags.Set(t, "executor.cpu_leaser.cpuset", "")
			var topology []cpuset.CPUInfo
			var loads []int
			for node, nodeLoads := range tc.loads {
				for _, load := range nodeLoads {
					cpu := len(topology)
					topology = append(topology, cpuset.CPUInfo{Processor: cpu, CoreID: cpu / 2, NumaNode: node})
					loads = append(loads, load)
				}
			}
			cs, err := cpuset.NewLeaser(cpuset.LeaserOpts{SystemCPUs: topology})
			require.NoError(t, err)
			counts := make([]int, len(topology))
			var releases []func()
			for range 4 * len(topology) {
				_, cpus, release := cs.Acquire(1000, uuid.New(), cpuset.WithNoOverhead())
				t.Cleanup(release)
				cpu := cpus[0]
				counts[cpu]++
				if counts[cpu] > loads[cpu] {
					releases = append(releases, release)
				}
			}
			for cpu, load := range loads {
				require.GreaterOrEqual(t, counts[cpu], load)
			}
			for _, release := range releases {
				release()
			}
			_, cpus, release := cs.Acquire(int64(tc.request)*1000, uuid.New(), cpuset.WithNoOverhead())
			t.Cleanup(release)
			require.ElementsMatch(t, tc.want, cpus)
		})
	}
}
