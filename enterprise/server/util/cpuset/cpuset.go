package cpuset

import (
	"cmp"
	"container/heap"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"golang.org/x/exp/constraints"
)

var (
	cpuLeaserEnable      = flag.Bool("executor.cpu_leaser.enable", false, "Enable cpu leaser functionality")
	cpuLeaserOverhead    = flag.Float64("executor.cpu_leaser.overhead", .20, "The amount of extra CPU *above the task size* to include in a lease")
	cpuLeaserMinOverhead = flag.Int("executor.cpu_leaser.min_overhead", 2, "Always ensure at least this many extra cpus are included in a lease")
	cpuLeaserCPUSet      = flag.String("executor.cpu_leaser.cpuset", "", "Manual override for the set of CPUs that may be leased. Ignored if empty. Ex. '0-1,3'")
	warnAboutLeaks       = flag.Bool("executor.cpu_leaser.warn_about_leaks", true, "If set, warn about leaked leases")
)

const (
	// MaxNumLeases configures a safety valve to prevent a memory leak if
	// leasers forget to close their leases.
	MaxNumLeases = 1000
)

// Compile-time check that cpuLeaser implements the interface.
var _ interfaces.CPULeaser = (*CPULeaser)(nil)

// LeasingEnabled returns whether CPU leasing is enabled via the
// executor.cpu_leaser.enable flag.
func LeasingEnabled() bool {
	return *cpuLeaserEnable
}

type CPULeaser struct {
	mu     sync.Mutex
	cpus   []CPUInfo
	leases []lease
	load   map[int]int
	nodes  map[int]*numaNode
	// nextNode is the first node to try when nodes tie, so ties rotate.
	nextNode int
}

type CPUInfo struct {
	Processor int // cpuset id
	NumaNode  int // numa node
	CoreID    int // Physical core ID, unique within NumaNode; SMT siblings share this ID.
}

// Topology is immutable after constructing the leaser.
type numaNode struct {
	cpus  int
	cores map[int][]int
}

type leaseCore struct {
	cpus []int
	load int
	used int
}

type coreHeap struct {
	cores   []leaseCore
	cpuLoad map[int]int
}

func (h coreHeap) Len() int { return len(h.cores) }
func (h coreHeap) Less(i, j int) bool {
	a, b := h.cores[i], h.cores[j]
	ac, bc := a.cpus[0], b.cpus[0]
	if h.cpuLoad[ac] != h.cpuLoad[bc] {
		return h.cpuLoad[ac] < h.cpuLoad[bc]
	}
	if a.load != b.load {
		return a.load < b.load
	}
	if a.used != b.used {
		return a.used < b.used
	}
	return ac < bc
}
func (h coreHeap) Swap(i, j int) { h.cores[i], h.cores[j] = h.cores[j], h.cores[i] }
func (h *coreHeap) Push(x any)   { h.cores = append(h.cores, x.(leaseCore)) }
func (h *coreHeap) Pop() any {
	i := len(h.cores) - 1
	c := h.cores[i]
	h.cores = h.cores[:i]
	return c
}

type lease struct {
	taskID   string
	cpus     []int
	location string // only set if *warnAboutLeaks is enabled
}

func toCPUInfos(processors []int, numaNode int) []CPUInfo {
	infos := make([]CPUInfo, len(processors))
	for i, p := range processors {
		infos[i] = CPUInfo{
			Processor: p,
			CoreID:    p,
			NumaNode:  numaNode,
		}
	}
	return infos
}

// Format formats a set of CPUs as a cpuset list-format compatible string.
// See https://man7.org/linux/man-pages/man7/cpuset.7.html for list-format.
func Format[I constraints.Integer](cpus ...I) string {
	slices.Sort(cpus)
	cpuStrings := make([]string, len(cpus))
	for i, cpu := range cpus {
		cpuStrings[i] = strconv.Itoa(int(cpu))
	}
	return strings.Join(cpuStrings, ",")
}

// parseCPUs parses a list of CPUs from a comma-separated list of
// "NODE:CPU_RANGE" pairs where the "NODE:" prefix is optional, and CPU_RANGE
// can either be a single CPU index or a range of CPUs like "0-127".
//
// Examples:
// - Single CPU: "0"
// - Multiple CPUs: "0,1,2"
// - CPU range: "0-127"
// - CPU range with node: "0:0-127"
// - Multiple CPUs or CPU ranges, with optional nodes: "0:0-127,128-255,256"
//
// If the NODE prefix is omitted, -1 is returned, and the caller is responsible
// for mapping these processor IDs to physical IDs.
func parseCPUs(s string) ([]CPUInfo, error) {
	var cpus []CPUInfo
	nodeRanges := strings.SplitSeq(s, ",")
	for r := range nodeRanges {
		numaNode := -1
		if numaStr, rangeStr, ok := strings.Cut(r, ":"); ok {
			numaID, err := strconv.Atoi(numaStr)
			if err != nil {
				return nil, fmt.Errorf("invalid NUMA node %q", numaStr)
			}
			numaNode = numaID
			r = rangeStr
		}
		startStr, endStr, isRange := strings.Cut(r, "-")
		start, err := strconv.Atoi(startStr)
		if err != nil {
			if isRange {
				return nil, fmt.Errorf("invalid CPU range start index %q", startStr)
			}
			return nil, fmt.Errorf("invalid CPU index %q", startStr)
		}
		end := start
		if isRange {
			n, err := strconv.Atoi(endStr)
			if err != nil {
				return nil, fmt.Errorf("invalid CPU range end index %q", endStr)
			}
			if n < start {
				return nil, fmt.Errorf("invalid CPU range end index %d: must exceed start index %d", n, start)
			}
			end = n
		}
		for processor := start; processor <= end; processor++ {
			cpus = append(cpus, CPUInfo{
				Processor: processor,
				NumaNode:  numaNode,
			})
		}
	}
	return cpus, nil
}

type LeaserOpts struct {
	// SystemCPUs includes each CPU's NUMA node and physical CoreID. If empty,
	// CPU information will be fetched from the OS.
	SystemCPUs []CPUInfo
}

func NewLeaser(opts LeaserOpts) (*CPULeaser, error) {
	systemCPUs := opts.SystemCPUs
	if len(systemCPUs) == 0 {
		c, err := GetCPUs()
		if err != nil {
			return nil, fmt.Errorf("get CPUs: %w", err)
		}
		systemCPUs = c
	}

	cl := &CPULeaser{
		leases: make([]lease, 0, MaxNumLeases),
		load:   make(map[int]int, 0),
	}

	leaseableCPUs := systemCPUs
	if *cpuLeaserCPUSet != "" {
		c, err := parseCPUs(*cpuLeaserCPUSet)
		if err != nil {
			return nil, err
		}
		// Validate "NODE:" prefixes against system CPU information, or populate
		// them if they were omitted.
		sysCPUs := make(map[int]CPUInfo, len(systemCPUs))
		for _, cpu := range systemCPUs {
			sysCPUs[cpu.Processor] = cpu
		}
		for i := range c {
			cpu := &c[i]
			sysCPU, ok := sysCPUs[cpu.Processor]
			if !ok {
				return nil, fmt.Errorf("invalid CPU %d in cpuset flag: CPU does not exist on this machine", cpu.Processor)
			}
			cpu.CoreID = sysCPU.CoreID
			if cpu.NumaNode == -1 {
				cpu.NumaNode = sysCPU.NumaNode
			} else {
				if sysCPU.NumaNode != cpu.NumaNode {
					return nil, fmt.Errorf("invalid node: %d for CPU %d: does not match OS-reported node: %d", cpu.NumaNode, cpu.Processor, sysCPU.NumaNode)
				}
			}
		}
		leaseableCPUs = c
	}

	cl.cpus = make([]CPUInfo, len(leaseableCPUs))

	cl.nodes = make(map[int]*numaNode)
	for i, cpu := range leaseableCPUs {
		cl.cpus[i] = cpu
		cl.load[cpu.Processor] = 0
		if cl.nodes[cpu.NumaNode] == nil {
			cl.nodes[cpu.NumaNode] = &numaNode{cores: make(map[int][]int)}
		}
		node := cl.nodes[cpu.NumaNode]
		node.cpus++
		node.cores[cpu.CoreID] = append(node.cores[cpu.CoreID], cpu.Processor)
	}
	log.Debugf("NewLeaser with %d NUMA nodes and %d logical CPUs", len(cl.nodes), len(cl.cpus))

	return cl, nil
}

func computeNumCPUs(milliCPU int64, allowOverhead bool) int {
	rawNumCPUs := int(math.Ceil(float64(milliCPU) / 1000.0))
	if !allowOverhead {
		return rawNumCPUs
	}

	overheadCPUs := max(int(*cpuLeaserOverhead*float64(milliCPU))/1000, *cpuLeaserMinOverhead)
	return rawNumCPUs + overheadCPUs
}

type Options struct {
	disableOverhead bool
	numaNode        *int
}

type Option func(*Options)

func WithNoOverhead() Option {
	return func(o *Options) {
		o.disableOverhead = true
	}
}

// WithNumaNode leases the least loaded CPUs on the given NUMA node.
func WithNumaNode(node int) Option {
	return func(o *Options) {
		o.numaNode = &node
	}
}

// Acquire leases a set of CPUs (identified by index) for a task. The returned
// function should be called to free the CPUs when they are no longer used.
func (l *CPULeaser) Acquire(milliCPU int64, taskID string, opts ...any) (int, []int, func()) {
	l.mu.Lock()
	defer l.mu.Unlock()

	options := &Options{}
	for _, optI := range opts {
		if opt, ok := optI.(Option); ok {
			opt(options)
		}
	}

	// Overhead is extra room rather than a requirement, so never ask for more
	// CPUs than can be leased.
	numCPUs := min(computeNumCPUs(milliCPU, !options.disableOverhead), len(l.cpus))
	// If the CPU leaser is disabled; return all CPUs.
	if !*cpuLeaserEnable {
		numCPUs = len(l.cpus)
	}

	// Pick the node whose lease would have the fewest runnable threads per
	// CPU: (existing load on its numCPUs least-loaded CPUs + numCPUs) / CPUs
	// it can supply. This weighs load against a node being too small.
	selectedNode, selectedLoad := -1, 0
	var selectedLoads []int
	selectedSum := 0
	for id, node := range l.nodes {
		if options.numaNode != nil {
			if id == *options.numaNode {
				selectedNode = id
			}
			continue
		}
		load := 0
		loads := make([]int, 0, node.cpus)
		for _, cpus := range node.cores {
			for _, cpu := range cpus {
				load += l.load[cpu]
				loads = append(loads, l.load[cpu])
			}
		}
		slices.Sort(loads)
		loads = loads[:min(numCPUs, len(loads))]
		sum := numCPUs
		for _, v := range loads {
			sum += v
		}
		best := l.nodes[selectedNode]
		d := 0
		if best != nil {
			d = cmp.Compare(sum*len(selectedLoads), selectedSum*len(loads))
		}
		if d == 0 {
			d = slices.Compare(loads, selectedLoads)
		}
		if d == 0 && best != nil {
			d = cmp.Compare(load*len(best.cores), selectedLoad*len(node.cores))
		}
		if best == nil || d < 0 || (d == 0 && l.beforeInRotation(id, selectedNode)) {
			selectedNode, selectedLoad, selectedLoads, selectedSum = id, load, loads, sum
		}
	}
	if options.numaNode == nil {
		l.nextNode = selectedNode + 1
	}
	q := &coreHeap{cpuLoad: l.load}
	if node := l.nodes[selectedNode]; node != nil {
		q.cores = make([]leaseCore, 0, len(node.cores))
		for _, cpus := range node.cores {
			c := leaseCore{cpus: slices.Clone(cpus)}
			for _, cpu := range cpus {
				c.load += l.load[cpu]
			}
			slices.SortFunc(c.cpus, func(a, b int) int {
				if d := cmp.Compare(l.load[a], l.load[b]); d != 0 {
					return d
				}
				return cmp.Compare(a, b)
			})
			q.cores = append(q.cores, c)
		}
	}
	heap.Init(q)
	leaseSet := make([]int, 0, numCPUs)
	for len(leaseSet) < numCPUs && q.Len() > 0 {
		c := &q.cores[0]
		cpu := c.cpus[0]
		leaseSet = append(leaseSet, cpu)
		l.load[cpu]++
		c.cpus = c.cpus[1:]
		c.load++
		c.used++
		if len(c.cpus) == 0 {
			heap.Pop(q)
		} else {
			heap.Fix(q, 0)
		}
	}

	// If the CPULeaser is enabled, actually track the lease.
	if *cpuLeaserEnable {
		if len(l.leases) >= MaxNumLeases {
			droppedLease := l.leases[0]
			l.leases = l.leases[1:]
			for _, processor := range droppedLease.cpus {
				l.load[processor] -= 1
			}
			if *warnAboutLeaks {
				alert.UnexpectedEvent("cpu_leaser_leak", "Acquire() handle leak at %s!", droppedLease.location)
			}
		}

		lease := lease{
			taskID: taskID,
			cpus:   leaseSet,
		}
		if *warnAboutLeaks {
			if _, file, no, ok := runtime.Caller(1); ok {
				lease.location = fmt.Sprintf("%s:%d", file, no)
			}
		}

		l.leases = append(l.leases, lease)
	}

	log.Debugf("Leased %s to task: %q (%d milliCPU)", Format(leaseSet...), taskID, milliCPU)
	return selectedNode, leaseSet, func() {
		l.release(taskID)
	}
}

// beforeInRotation reports whether node a comes before node b counting up
// from l.nextNode and wrapping around.
func (l *CPULeaser) beforeInRotation(a, b int) bool {
	if aw, bw := a < l.nextNode, b < l.nextNode; aw != bw {
		return bw
	}
	return a < b
}

func (l *CPULeaser) release(taskID string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	var cpus []int
	l.leases = slices.DeleteFunc(l.leases, func(l lease) bool {
		if l.taskID == taskID {
			cpus = l.cpus
			return true
		}
		return false
	})

	for _, cpu := range cpus {
		l.load[cpu] -= 1
	}

	log.Debugf("Task: %q released CPUs", taskID)
}

func (l *CPULeaser) TestOnlyGetOpenLeases() map[string]int {
	l.mu.Lock()
	defer l.mu.Unlock()

	taskCounts := make(map[string]int)
	for _, l := range l.leases {
		taskCounts[l.taskID] = len(l.cpus)
	}
	return taskCounts
}

func (l *CPULeaser) TestOnlyGetLoads() map[int]int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.load
}
