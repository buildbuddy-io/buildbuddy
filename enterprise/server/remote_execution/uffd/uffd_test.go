package uffd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/copy_on_write"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

type fakeResolver struct {
	onZeropage func(uffd uintptr, z *uffdIoZeropage) syscall.Errno
	onCopy     func(uffd uintptr, c *uffdioCopy) syscall.Errno
}

func (f *fakeResolver) unregister(uffd uintptr, r *uffdIoRange) syscall.Errno {
	panic("unexpected UFFDIO_UNREGISTER")
}

func (f *fakeResolver) copy(uffd uintptr, c *uffdioCopy) syscall.Errno {
	return f.onCopy(uffd, c)
}

func (f *fakeResolver) zeropage(uffd uintptr, z *uffdIoZeropage) syscall.Errno {
	return f.onZeropage(uffd, z)
}

func newTestHandler(r faultResolver) *Handler {
	return &Handler{
		removedAddresses: make(map[int64]struct{}),
		faultResolver:    r,
	}
}

func newTestMemoryStore(t *testing.T, totalPages int64) *copy_on_write.COWStore {
	pageSize := int64(os.Getpagesize())
	store, err := copy_on_write.NewCOWStore(t.Context(), nil, "test", nil, copy_on_write.COWOptions{
		ChunkSizeBytes:   pageSize,
		TotalSizeBytes:   totalPages * pageSize,
		DataDir:          t.TempDir(),
		MaxMmappedChunks: 1,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func TestRemoveEventsAreHandledBeforePageFaults(t *testing.T) {
	pageSize := uintptr(os.Getpagesize())
	faultingAddress := uintptr(0x100000)
	uffd := uintptr(10)

	zeroCalls := 0
	copyCalls := 0
	h := newTestHandler(&fakeResolver{
		onZeropage: func(gotUffd uintptr, z *uffdIoZeropage) syscall.Errno {
			require.Equal(t, uffd, gotUffd)
			require.Equal(t, uint64(faultingAddress), z.Range.Start)

			// The two consecutive pages that were removed should be zeroed.
			require.Equal(t, uint64(2*pageSize), z.Range.Len)
			z.Zeropage = int64(z.Range.Len)
			zeroCalls++
			return 0
		},
		onCopy: func(gotUffd uintptr, c *uffdioCopy) syscall.Errno {
			copyCalls++
			return 0
		},
	})
	mappings := []GuestRegionUFFDMapping{{
		BaseHostVirtAddr: faultingAddress,
		Size:             4 * pageSize,
	}}
	memoryStore := newTestMemoryStore(t, 4)

	events := []*uffdEvent{
		// This page fault should be deferred until after the remove events are handled.
		{pagefault: &Pagefault{Address: uint64(faultingAddress)}},
		// Simulate a remove event for the first two pages.
		{remove: &Remove{Start: uint64(faultingAddress), End: uint64(faultingAddress + 2*pageSize)}},
		// Simulate another remove event.
		// Leave a one-page gap so the removed pages are not consecutive.
		{remove: &Remove{Start: uint64(faultingAddress + 3*pageSize), End: uint64(faultingAddress + 4*pageSize)}},
	}

	deferred, err := h.processEvents(uffd, memoryStore, mappings, events)

	require.NoError(t, err)
	require.Empty(t, deferred)

	// Because the page fault was deferred until after a remove event on the same address,
	// it should be zeroed when it is faulted in.
	require.Equal(t, 1, zeroCalls)
	require.Equal(t, 0, copyCalls)

	// Because there were 2 consecutive removed pages, they should both have been zeroed and not
	// tracked in the map.
	require.NotContains(t, h.removedAddresses, int64(faultingAddress))
	require.NotContains(t, h.removedAddresses, int64(faultingAddress+pageSize))
	// The non-consecutive page that was removed should still be in the map.
	require.Contains(t, h.removedAddresses, int64(faultingAddress+3*pageSize))
}

func TestEAGAIN_DefersRemainingPageFaults(t *testing.T) {
	pageSize := uintptr(os.Getpagesize())
	baseAddress := uintptr(0x100000)

	// Simulate 3 page faults on non-consecutive pages.
	pageFaults := []*Pagefault{
		{Address: uint64(baseAddress)},
		{Address: uint64(baseAddress + 2*pageSize)},
		{Address: uint64(baseAddress + 4*pageSize)},
	}
	events := make([]*uffdEvent, 0, 2*len(pageFaults))
	for _, pageFault := range pageFaults {
		events = append(events, &uffdEvent{pagefault: pageFault})
	}
	// Simulate remove events for all pages that were faulted in.
	for _, pageFault := range pageFaults {
		events = append(events, &uffdEvent{remove: &Remove{
			Start: pageFault.Address,
			End:   pageFault.Address + uint64(pageSize),
		}})
	}

	var zeroedAddresses []uint64
	h := newTestHandler(&fakeResolver{
		onZeropage: func(uffd uintptr, z *uffdIoZeropage) syscall.Errno {
			zeroedAddresses = append(zeroedAddresses, z.Range.Start)
			// Simulate an EAGAIN error for the second page fault.
			if z.Range.Start == pageFaults[1].Address {
				z.Zeropage = -int64(unix.EAGAIN)
				return unix.EAGAIN
			}
			z.Zeropage = int64(z.Range.Len)
			return 0
		},
	})
	mappings := []GuestRegionUFFDMapping{{
		BaseHostVirtAddr: baseAddress,
		Size:             6 * pageSize,
	}}
	memoryStore := newTestMemoryStore(t, 6)

	deferred, err := h.processEvents(0 /*=uffd*/, memoryStore, mappings, events)

	require.NoError(t, err)
	// The first two pages should have triggered the zeropage ioctl.
	require.Equal(t, []uint64{pageFaults[0].Address, pageFaults[1].Address}, zeroedAddresses)
	// The second and third page faults should have been deferred because of the EAGAIN error from the second page fault.
	require.Equal(t, pageFaults[1:], deferred)
}

func TestCopyRange_ContinuesAfterPartialEAGAIN(t *testing.T) {
	pageSize := uint64(os.Getpagesize())
	uffd := uintptr(10)
	destAddress := uint64(0x100000)
	hostAddress := uint64(0x200000)

	copyCalls := 0
	h := newTestHandler(&fakeResolver{
		onCopy: func(gotUffd uintptr, c *uffdioCopy) syscall.Errno {
			require.Equal(t, uffd, gotUffd)
			copyCalls++
			switch copyCalls {
			case 1:
				// Simulate the first UFFDIO_COPY successfully copying 1 page,
				// then returning EAGAIN.
				require.Equal(t, destAddress, c.Dst)
				require.Equal(t, hostAddress, c.Src)
				require.Equal(t, 3*pageSize, c.Len)
				c.Copy = int64(pageSize)
				return unix.EAGAIN
			case 2:
				// Simulate the second UFFDIO_COPY successfully copying the remaining 2 pages.
				require.Equal(t, destAddress+pageSize, c.Dst)
				require.Equal(t, hostAddress+pageSize, c.Src)
				require.Equal(t, 2*pageSize, c.Len)
				c.Copy = int64(2 * pageSize)
				return 0
			default:
				require.FailNow(t, "unexpected copy call")
				return 0
			}
		},
	})

	err := h.copyRange(uffd, uintptr(destAddress), uintptr(hostAddress), int64(3*pageSize))

	require.NoError(t, err)
	require.Equal(t, 2, copyCalls)
}

func TestCopyRange_ReturnsEAGAINIfNoProgressMade(t *testing.T) {
	pageSize := uint64(os.Getpagesize())
	uffd := uintptr(10)
	destAddress := uint64(0x100000)
	hostAddress := uint64(0x200000)

	copyCalls := 0
	h := newTestHandler(&fakeResolver{
		onCopy: func(gotUffd uintptr, c *uffdioCopy) syscall.Errno {
			// Simulate a successful copy of the first page.
			if copyCalls == 0 {
				c.Copy = int64(pageSize)
			} else {
				c.Copy = -int64(unix.EAGAIN)
			}
			copyCalls++
			return unix.EAGAIN
		},
	})

	err := h.copyRange(uffd, uintptr(destAddress), uintptr(hostAddress), int64(3*pageSize))

	require.True(t, errors.Is(err, unix.EAGAIN), "error should wrap EAGAIN, got %v", err)
	require.Equal(t, 2, copyCalls)
}

func TestCopyRange_SkipsAlreadyMappedPages(t *testing.T) {
	pageSize := uint64(os.Getpagesize())
	uffd := uintptr(10)
	destAddress := uint64(0x100000)
	hostAddress := uint64(0x200000)

	copyCalls := 0
	h := newTestHandler(&fakeResolver{
		onCopy: func(gotUffd uintptr, c *uffdioCopy) syscall.Errno {
			defer func() { copyCalls++ }()
			switch copyCalls {
			case 0:
				// Simulate the first page was already mapped, which returns
				// EEXIST with 0 bytes copied.
				c.Copy = -int64(unix.EEXIST)
				return unix.EEXIST
			case 1:
				// Simulate the second page was also already mapped,
				// with returns EEXIST with 0 bytes copied.
				c.Copy = -int64(unix.EEXIST)
				return unix.EEXIST
			case 2:
				// Simulate the third page was not previously mapped.
				// and is copied successfully.
				c.Copy = int64(pageSize)
				return 0
			default:
				require.FailNow(t, "unexpected copy call")
				return 0
			}
		},
	})

	err := h.copyRange(uffd, uintptr(destAddress), uintptr(hostAddress), int64(3*pageSize))

	require.NoError(t, err)
	require.Equal(t, 3, copyCalls)
}

func TestCopyRange_RejectsInvalidProgress(t *testing.T) {
	pageSize := uint64(os.Getpagesize())
	h := newTestHandler(&fakeResolver{
		onCopy: func(uffd uintptr, c *uffdioCopy) syscall.Errno {
			// Simulate copying an invalid number of bytes that is not page-aligned
			c.Copy = int64(pageSize + 1)
			return 0
		},
	})

	err := h.copyRange(0 /*=uffd*/, 0x100000, 0x200000, int64(2*pageSize))
	require.Error(t, err)
}

func TestZero_Error(t *testing.T) {
	pageSize := uintptr(os.Getpagesize())
	faultingAddress := uintptr(0x100000)

	h := newTestHandler(&fakeResolver{
		onZeropage: func(uffd uintptr, z *uffdIoZeropage) syscall.Errno {
			z.Zeropage = -int64(unix.EAGAIN)
			return unix.EAGAIN
		},
	})
	h.removedAddresses[int64(faultingAddress)] = struct{}{}
	h.removedAddresses[int64(faultingAddress+pageSize)] = struct{}{}
	mapping := &GuestRegionUFFDMapping{
		BaseHostVirtAddr: faultingAddress,
		Size:             2 * pageSize,
	}

	err := h.copyZeroes(0 /*=uffd*/, faultingAddress, mapping)

	require.True(t, errors.Is(err, unix.EAGAIN), "error should wrap EAGAIN, got %v", err)
	// The pages should still be in the map because they were never successfully zeroed.
	require.Contains(t, h.removedAddresses, int64(faultingAddress))
	require.Contains(t, h.removedAddresses, int64(faultingAddress+pageSize))
}

func TestZero_PartialEAGAIN(t *testing.T) {
	pageSize := uintptr(os.Getpagesize())
	faultingAddress := uintptr(0x100000)

	zeroCalls := 0
	h := newTestHandler(&fakeResolver{
		onZeropage: func(uffd uintptr, z *uffdIoZeropage) syscall.Errno {
			zeroCalls++
			// Simulate successfully zeroing the first page, then returning EAGAIN.
			z.Zeropage = int64(pageSize)
			return unix.EAGAIN
		},
	})
	// Simulate that all faulting addresses were previously removed by the balloon.
	for addr := faultingAddress; addr < faultingAddress+3*pageSize; addr += pageSize {
		h.removedAddresses[int64(addr)] = struct{}{}
	}
	mapping := &GuestRegionUFFDMapping{
		BaseHostVirtAddr: faultingAddress,
		Size:             3 * pageSize,
	}

	err := h.copyZeroes(0 /*=uffd*/, faultingAddress, mapping)

	// Even though the entire range was not successfully eagerly zeroed,
	// as long as mapping the first page succeeded, we should not return an error.
	require.NoError(t, err)
	require.Equal(t, 1, zeroCalls)
	require.NotContains(t, h.removedAddresses, int64(faultingAddress))
	require.Contains(t, h.removedAddresses, int64(faultingAddress+pageSize))
	require.Contains(t, h.removedAddresses, int64(faultingAddress+2*pageSize))
}

func TestZero_EEXIST(t *testing.T) {
	pageSize := uintptr(os.Getpagesize())
	faultingAddress := uintptr(0x100000)

	h := newTestHandler(&fakeResolver{
		onZeropage: func(uffd uintptr, z *uffdIoZeropage) syscall.Errno {
			z.Zeropage = -int64(unix.EEXIST)
			return unix.EEXIST
		},
	})
	// Simulate that two pages were previously removed by the balloon.
	h.removedAddresses[int64(faultingAddress)] = struct{}{}
	h.removedAddresses[int64(faultingAddress+pageSize)] = struct{}{}

	// Try to zero 2 pages.
	mapping := &GuestRegionUFFDMapping{
		BaseHostVirtAddr: faultingAddress,
		Size:             2 * pageSize,
	}

	err := h.copyZeroes(0 /*=uffd*/, faultingAddress, mapping)

	// If the EEXIST error was returned by the IOCTL, we should not return an error.
	require.NoError(t, err)
	// The first page should be removed from the map because EEXIST indicates that
	// it's already been handled.
	require.NotContains(t, h.removedAddresses, int64(faultingAddress))
	// The second page should still be in the map because it was not successfully zeroed.
	require.Contains(t, h.removedAddresses, int64(faultingAddress+pageSize))
}

func TestZero_DoesNotCrossMappingBoundary(t *testing.T) {
	pageSize := uintptr(os.Getpagesize())
	baseAddress := uintptr(0x100000)
	mappings := []*GuestRegionUFFDMapping{
		{BaseHostVirtAddr: baseAddress, Size: 2 * pageSize},
		{BaseHostVirtAddr: baseAddress + 2*pageSize, Size: 2 * pageSize},
	}

	zeroCalls := 0
	h := newTestHandler(&fakeResolver{
		onZeropage: func(uffd uintptr, z *uffdIoZeropage) syscall.Errno {
			require.Less(t, zeroCalls, len(mappings))
			require.Equal(t, uint64(mappings[zeroCalls].BaseHostVirtAddr), z.Range.Start)
			require.Equal(t, uint64(mappings[zeroCalls].Size), z.Range.Len)
			z.Zeropage = int64(z.Range.Len)
			zeroCalls++
			return 0
		},
	})
	for addr := baseAddress; addr < baseAddress+4*pageSize; addr += pageSize {
		h.removedAddresses[int64(addr)] = struct{}{}
	}

	// Zero pages in the first mapping. The 2 pages in that mapping should be zeroed
	// and removed from removedAddresses. The pages from the other mapping should still be in the map.
	err := h.copyZeroes(0 /*=uffd*/, mappings[0].BaseHostVirtAddr, mappings[0])
	require.NoError(t, err)
	require.NotContains(t, h.removedAddresses, int64(baseAddress))
	require.NotContains(t, h.removedAddresses, int64(baseAddress+pageSize))
	require.Contains(t, h.removedAddresses, int64(baseAddress+2*pageSize))
	require.Contains(t, h.removedAddresses, int64(baseAddress+3*pageSize))

	// Zero pages in the second mapping. All pages should be zeroed and removed from removedAddresses.
	require.NoError(t, h.copyZeroes(0 /*=uffd*/, mappings[1].BaseHostVirtAddr, mappings[1]))
	require.Empty(t, h.removedAddresses)
	require.Equal(t, len(mappings), zeroCalls)
}

func TestZero_RejectsInvalidProgress(t *testing.T) {
	pageSize := uintptr(os.Getpagesize())
	faultingAddress := uintptr(0x100000)
	h := newTestHandler(&fakeResolver{
		onZeropage: func(uffd uintptr, z *uffdIoZeropage) syscall.Errno {
			// Simulate zeroing an invalid number of bytes that is not page-aligned.
			z.Zeropage = int64(pageSize + 1)
			return 0
		},
	})
	h.removedAddresses[int64(faultingAddress)] = struct{}{}
	mapping := &GuestRegionUFFDMapping{
		BaseHostVirtAddr: faultingAddress,
		Size:             pageSize,
	}

	err := h.copyZeroes(0 /*=uffd*/, faultingAddress, mapping)
	require.Error(t, err)
	require.Contains(t, h.removedAddresses, int64(faultingAddress))
}

func TestNUMABinding(t *testing.T) {
	// This test requires userfaultfd and memory-policy syscalls, which remote
	// test sandboxes may disallow. Run the test binary directly on a NUMA host.
	var allowed [16]uint64
	_, _, errno := unix.Syscall6(unix.SYS_GET_MEMPOLICY, 0, uintptr(unsafe.Pointer(&allowed[0])), 1024, 0, unix.MPOL_F_MEMS_ALLOWED, 0)
	if errno == unix.EPERM || errno == unix.ENOSYS {
		t.Skipf("memory policy unavailable: %s", errno)
	}
	require.Zero(t, errno)
	var nodes []int32
	for n := range int32(1024) {
		if allowed[n/64]&(uint64(1)<<(n%64)) != 0 {
			nodes = append(nodes, n)
		}
	}
	if len(nodes) < 2 {
		t.Skipf("need at least 2 allowed NUMA nodes, have %d", len(nodes))
	}
	for nodeIndex, node := range nodes {
		t.Run(fmt.Sprintf("node%d", node), func(t *testing.T) {
			// MPOL_PREFERRED falls back to other nodes when this one is short on memory.
			if free := numaNodeFreeBytes(t, node); free < 256<<20 {
				t.Skipf("node %d has only %d bytes free", node, free)
			}
			fd, _, errno := unix.Syscall(unix.SYS_USERFAULTFD, unix.O_CLOEXEC, 0, 0)
			if errno == unix.EPERM || errno == unix.ENOSYS {
				t.Skipf("userfaultfd unavailable: %s", errno)
			}
			require.Zero(t, errno)
			defer unix.Close(int(fd))

			type result struct {
				placements []int32
				err        error
			}
			done := make(chan result, 1)
			go func() {
				placements, err := copyPagesOnNUMANode(fd, node, nodes[(nodeIndex+1)%len(nodes)])
				done <- result{placements, err}
			}()
			res := <-done
			require.NoError(t, res.err)
			for i, actual := range res.placements {
				require.Equal(t, node, actual, "destination page %d", i)
			}
		})
	}
}

// copyPagesOnNUMANode must run on its own goroutine because it leaves a memory
// policy on its locked OS thread. It returns the node of each destination page.
func copyPagesOnNUMANode(fd uintptr, node, otherNode int32) ([]int32, error) {
	// Start with a different policy so this checks that the preference is applied.
	if err := preferNUMANode(otherNode); err != nil {
		return nil, err
	}
	if err := preferNUMANode(node); err != nil {
		return nil, err
	}
	api := struct{ API, Features, Ioctls uint64 }{API: 0xAA}
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, fd, 0xc018aa3f, uintptr(unsafe.Pointer(&api))); errno != 0 { // UFFDIO_API
		return nil, fmt.Errorf("UFFDIO_API: %w", errno)
	}
	src, err := unix.Mmap(-1, 0, 32*os.Getpagesize(), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		return nil, err
	}
	defer unix.Munmap(src)
	for i := range src {
		src[i] = 42
	}
	dst, err := unix.Mmap(-1, 0, len(src), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		return nil, err
	}
	defer unix.Munmap(dst)
	addr := uintptr(unsafe.Pointer(&dst[0]))
	reg := struct{ Start, Len, Mode, Ioctls uint64 }{Start: uint64(addr), Len: uint64(len(dst)), Mode: 1}
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, fd, 0xc020aa00, uintptr(unsafe.Pointer(&reg))); errno != 0 { // UFFDIO_REGISTER
		return nil, fmt.Errorf("UFFDIO_REGISTER: %w", errno)
	}
	h, err := NewHandler(&node, false /*=transparentHugePages*/)
	if err != nil {
		return nil, err
	}
	copied, err := h.resolvePageFault(fd, uint64(addr), uint64(uintptr(unsafe.Pointer(&src[0]))), uint64(len(src)))
	if err != nil {
		return nil, err
	}
	if copied != int64(len(src)) || !bytes.Equal(src, dst) {
		return nil, fmt.Errorf("copied %d of %d bytes or contents differ", copied, len(src))
	}
	var placements []int32
	for offset := 0; offset < len(dst); offset += os.Getpagesize() {
		var actual int32
		if _, _, errno := unix.Syscall6(unix.SYS_GET_MEMPOLICY, uintptr(unsafe.Pointer(&actual)), 0, 0, addr+uintptr(offset), unix.MPOL_F_NODE|unix.MPOL_F_ADDR, 0); errno != 0 {
			return nil, fmt.Errorf("get_mempolicy: %w", errno)
		}
		placements = append(placements, actual)
	}
	return placements, nil
}

func numaNodeFreeBytes(t *testing.T, node int32) int64 {
	b, err := os.ReadFile(fmt.Sprintf("/sys/devices/system/node/node%d/meminfo", node))
	require.NoError(t, err)
	for line := range strings.SplitSeq(string(b), "\n") {
		fields := strings.Fields(line)
		// Lines look like "Node 0 MemFree:  123456 kB".
		if len(fields) == 5 && fields[2] == "MemFree:" {
			kb, err := strconv.ParseInt(fields[3], 10, 64)
			require.NoError(t, err)
			return kb << 10
		}
	}
	require.FailNow(t, "MemFree not found", "node %d", node)
	return 0
}

func TestNewHandler_InvalidNUMANode(t *testing.T) {
	node := int32(-1)
	_, err := NewHandler(&node, false /*=transparentHugePages*/)
	require.ErrorContains(t, err, "negative NUMA node")
}

type unregisterRecorder struct {
	fakeResolver
	ranges []uffdIoRange
}

func (r *unregisterRecorder) unregister(uffd uintptr, ioRange *uffdIoRange) syscall.Errno {
	r.ranges = append(r.ranges, *ioRange)
	return 0
}

func TestUnregisterRanges_ClipsToMappings(t *testing.T) {
	// Two regions separated by a gap in host memory, like guests with more
	// than 3 GiB of memory around the MMIO gap.
	mappings := []GuestRegionUFFDMapping{
		{BaseHostVirtAddr: 0x100000, Size: 0x4000, Offset: 0},
		{BaseHostVirtAddr: 0x900000, Size: 0x4000, Offset: 0x4000},
	}
	r := &unregisterRecorder{}
	h := newTestHandler(r)
	err := h.unregisterRanges(0 /*=uffd*/, [][2]int64{{0, 0x1000}, {0x3000, 0x6000}, {0x7000, 0x8000}}, mappings)
	require.NoError(t, err)
	require.Equal(t, []uffdIoRange{
		{Start: 0x100000, Len: 0x1000},
		{Start: 0x103000, Len: 0x1000},
		{Start: 0x900000, Len: 0x2000},
		{Start: 0x903000, Len: 0x1000},
	}, r.ranges)
}

func TestSeedNonHolePMDs(t *testing.T) {
	const pmd = 2 << 20
	pageSize := int64(os.Getpagesize())
	chunkSize := 1000 * pageSize // Not 2 MiB aligned, like snapshot chunks.
	store, err := copy_on_write.NewCOWStore(t.Context(), nil, "test", nil, copy_on_write.COWOptions{
		ChunkSizeBytes:   chunkSize,
		TotalSizeBytes:   4 * chunkSize,
		DataDir:          t.TempDir(),
		MaxMmappedChunks: 8,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	// Chunk 0 is a hole.
	for i := int64(1); i < 4; i++ {
		_, err := store.WriteAt([]byte{1}, i*chunkSize)
		require.NoError(t, err)
	}
	// Two regions around a gap, with the second starting mid-chunk.
	regionA, regionB := uintptr(0x40000000), uintptr(0x100000000)
	mappings := []GuestRegionUFFDMapping{
		{BaseHostVirtAddr: regionA, Size: 3 * pmd, Offset: 0},
		{BaseHostVirtAddr: regionB, Size: uintptr(4*chunkSize) - 3*pmd, Offset: 3 * pmd},
	}
	var got [][2]uintptr
	h := newTestHandler(&fakeResolver{
		onCopy: func(uffd uintptr, c *uffdioCopy) syscall.Errno {
			require.Equal(t, uint64(pageSize), c.Len)
			got = append(got, [2]uintptr{uintptr(c.Dst), uintptr(c.Src)})
			c.Copy = int64(c.Len)
			return 0
		},
	})
	require.NoError(t, h.seedNonHolePMDs(0 /*=uffd*/, store, mappings))

	src := func(storeOffset int64) uintptr {
		start := store.ChunkStartOffset(storeOffset)
		addr, _, release, err := store.AcquireUFFDChunk(uintptr(start))
		require.NoError(t, err)
		release()
		return addr + uintptr(storeOffset-start)
	}
	require.Equal(t, [][2]uintptr{
		// Region A's first PMD is all hole; its second straddles chunk 1.
		{regionA + uintptr(chunkSize), src(chunkSize)},
		{regionA + 2*pmd, src(2 * pmd)},
		{regionB, src(3 * pmd)},
		// Chunk 2 starts in region B's already seeded first PMD.
		{regionB + pmd, src(4 * pmd)},
		{regionB + 2*pmd, src(5 * pmd)},
		// Chunk 3 starts in region B's already seeded third PMD.
		{regionB + 3*pmd, src(6 * pmd)},
		{regionB + 4*pmd, src(7 * pmd)},
	}, got)
}

func TestWaitReady(t *testing.T) {
	t.Run("ready", func(t *testing.T) {
		h := &Handler{readyChan: make(chan struct{}), handleDoneChan: make(chan struct{})}
		close(h.readyChan)
		require.NoError(t, h.WaitReady(t.Context()))
	})
	t.Run("handler error", func(t *testing.T) {
		wantErr := errors.New("boom")
		h := &Handler{readyChan: make(chan struct{}), handleDoneChan: make(chan struct{}), handleErr: wantErr}
		close(h.handleDoneChan)
		require.ErrorIs(t, h.WaitReady(t.Context()), wantErr)
	})
	t.Run("handler stopped", func(t *testing.T) {
		h := &Handler{readyChan: make(chan struct{}), handleDoneChan: make(chan struct{})}
		close(h.handleDoneChan)
		require.ErrorContains(t, h.WaitReady(t.Context()), "stopped before becoming ready")
	})
	t.Run("context canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		h := &Handler{readyChan: make(chan struct{}), handleDoneChan: make(chan struct{})}
		require.ErrorIs(t, h.WaitReady(ctx), context.Canceled)
	})
}

func TestCopyDataFromMemorySnapshot_FaultPageFirst(t *testing.T) {
	pageSize := uintptr(os.Getpagesize())
	chunkSize := int64(copyWindowBytes)
	store, err := copy_on_write.NewCOWStore(t.Context(), nil, "test", nil, copy_on_write.COWOptions{
		ChunkSizeBytes:   chunkSize,
		TotalSizeBytes:   chunkSize,
		DataDir:          t.TempDir(),
		MaxMmappedChunks: 2,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	_, err = store.WriteAt([]byte{1}, 0)
	require.NoError(t, err)

	chunkAddr, _, release, err := store.AcquireUFFDChunk(0)
	require.NoError(t, err)
	release()

	baseAddr := uintptr(0x40000000)
	mapping := &GuestRegionUFFDMapping{BaseHostVirtAddr: baseAddr, Size: uintptr(chunkSize)}
	faultAddr := baseAddr + 10*pageSize

	type copyCall struct{ dst, srcOff, length uint64 }
	recordCalls := func(t *testing.T, m *GuestRegionUFFDMapping, addr uintptr) []copyCall {
		t.Helper()
		var calls []copyCall
		h := newTestHandler(&fakeResolver{
			onCopy: func(uffd uintptr, c *uffdioCopy) syscall.Errno {
				calls = append(calls, copyCall{c.Dst, c.Src - uint64(chunkAddr), c.Len})
				c.Copy = int64(c.Len)
				return 0
			},
		})
		require.NoError(t, h.copyDataFromMemorySnapshot(0 /*=uffd*/, store, m, addr))
		return calls
	}

	t.Run("copies fault page then suffix then prefix", func(t *testing.T) {
		require.Equal(t, []copyCall{
			{uint64(faultAddr), uint64(10 * pageSize), uint64(pageSize)},
			{uint64(faultAddr + pageSize), uint64(11 * pageSize), uint64(uintptr(chunkSize) - 11*pageSize)},
			{uint64(baseAddr), 0, uint64(10 * pageSize)},
		}, recordCalls(t, mapping, faultAddr))
	})

	t.Run("clamped to mapping start and end", func(t *testing.T) {
		clamped := &GuestRegionUFFDMapping{
			BaseHostVirtAddr: baseAddr,
			Size:             16 * pageSize,
			Offset:           4 * pageSize,
		}
		require.Equal(t, []copyCall{
			{uint64(baseAddr + 6*pageSize), uint64(10 * pageSize), uint64(pageSize)},
			{uint64(baseAddr + 7*pageSize), uint64(11 * pageSize), uint64(9 * pageSize)},
			{uint64(baseAddr), uint64(4 * pageSize), uint64(6 * pageSize)},
		}, recordCalls(t, clamped, baseAddr+6*pageSize))
	})

	t.Run("first and last page of window", func(t *testing.T) {
		require.Equal(t, []copyCall{
			{uint64(baseAddr), 0, uint64(pageSize)},
			{uint64(baseAddr + pageSize), uint64(pageSize), uint64(uintptr(chunkSize) - pageSize)},
		}, recordCalls(t, mapping, baseAddr))

		lastAddr := baseAddr + uintptr(chunkSize) - pageSize
		require.Equal(t, []copyCall{
			{uint64(lastAddr), uint64(uintptr(chunkSize) - pageSize), uint64(pageSize)},
			{uint64(baseAddr), 0, uint64(uintptr(chunkSize) - pageSize)},
		}, recordCalls(t, mapping, lastAddr))
	})

	t.Run("EEXIST on fault page skips rest of window", func(t *testing.T) {
		copyCalls := 0
		h := newTestHandler(&fakeResolver{
			onCopy: func(uffd uintptr, c *uffdioCopy) syscall.Errno {
				copyCalls++
				c.Copy = -int64(unix.EEXIST)
				return unix.EEXIST
			},
		})
		require.NoError(t, h.copyDataFromMemorySnapshot(0 /*=uffd*/, store, mapping, faultAddr))
		require.Equal(t, 1, copyCalls)
	})

	t.Run("EAGAIN on fault page returns EAGAIN", func(t *testing.T) {
		h := newTestHandler(&fakeResolver{
			onCopy: func(uffd uintptr, c *uffdioCopy) syscall.Errno {
				c.Copy = -int64(unix.EAGAIN)
				return unix.EAGAIN
			},
		})
		require.ErrorIs(t, h.copyDataFromMemorySnapshot(0 /*=uffd*/, store, mapping, faultAddr), unix.EAGAIN)
	})

	t.Run("EAGAIN on suffix stops prefetching without error", func(t *testing.T) {
		copyCalls := 0
		h := newTestHandler(&fakeResolver{
			onCopy: func(uffd uintptr, c *uffdioCopy) syscall.Errno {
				copyCalls++
				if copyCalls == 1 {
					c.Copy = int64(c.Len)
					return 0
				}
				c.Copy = -int64(unix.EAGAIN)
				return unix.EAGAIN
			},
		})
		require.NoError(t, h.copyDataFromMemorySnapshot(0 /*=uffd*/, store, mapping, faultAddr))
		require.Equal(t, 2, copyCalls)
	})
}

func TestReadEvents_Batched(t *testing.T) {
	var fds [2]int
	require.NoError(t, unix.Pipe2(fds[:], unix.O_NONBLOCK|unix.O_CLOEXEC))
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])

	makeMsg := func(ev uint8, addr uint64) UffdMsg {
		var m UffdMsg
		*(*uint8)(unsafe.Pointer(&m.event)) = ev
		if ev == 0x12 { // UFFD_EVENT_PAGEFAULT
			*(*Pagefault)(unsafe.Pointer(&m.arg[0])) = Pagefault{Address: addr}
		} else { // UFFD_EVENT_REMOVE (0x15)
			*(*Remove)(unsafe.Pointer(&m.arg[0])) = Remove{Start: addr, End: addr + 4096}
		}
		return m
	}

	msgs := []UffdMsg{
		makeMsg(0x12, 0x1000),
		makeMsg(0x15, 0x2000),
		makeMsg(0x12, 0x3000),
	}
	raw := unsafe.Slice((*byte)(unsafe.Pointer(&msgs[0])), len(msgs)*int(unsafe.Sizeof(UffdMsg{})))
	n, err := unix.Write(fds[1], raw)
	require.NoError(t, err)
	require.Equal(t, len(raw), n)

	// Buffer smaller than total messages exercises draining across multiple reads.
	var buf [2]UffdMsg
	events, err := readEvents(uintptr(fds[0]), buf[:], nil)
	require.NoError(t, err)
	require.Len(t, events, 3)
	require.NotNil(t, events[0].pagefault)
	require.Equal(t, uint64(0x1000), events[0].pagefault.Address)
	require.NotNil(t, events[1].remove)
	require.Equal(t, uint64(0x2000), events[1].remove.Start)
	require.NotNil(t, events[2].pagefault)
	require.Equal(t, uint64(0x3000), events[2].pagefault.Address)
}

func BenchmarkUFFDHandler(b *testing.B) {
	probeFD, _, errno := unix.Syscall(unix.SYS_USERFAULTFD, unix.O_CLOEXEC|unix.O_NONBLOCK, 0, 0)
	if errno == unix.EPERM || errno == unix.ENOSYS {
		b.Skipf("userfaultfd unavailable: %s", errno)
	}
	require.Zero(b, errno)
	unix.Close(int(probeFD))

	const regionSize = 64 << 20
	pageSize := os.Getpagesize()
	chunkSize := int64(1000 * pageSize)
	store, err := copy_on_write.NewCOWStore(b.Context(), nil, "bench", nil, copy_on_write.COWOptions{
		ChunkSizeBytes:   chunkSize,
		TotalSizeBytes:   regionSize,
		DataDir:          b.TempDir(),
		MaxMmappedChunks: 32,
	})
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, store.Close()) })
	for off := int64(0); off < regionSize; off += chunkSize {
		_, err := store.WriteAt([]byte{byte(off/chunkSize) + 1}, off)
		require.NoError(b, err)
	}

	busyWork := func(d time.Duration) {
		deadline := time.Now().Add(d)
		for time.Now().Before(deadline) {
		}
	}

	runBench := func(b *testing.B, thp bool, fn func(dst []byte, faultNanos *atomic.Int64, faultCount *atomic.Int64)) {
		var totalFaultNanos, totalFaults atomic.Int64
		sockDir, err := os.MkdirTemp("/tmp", "uffd-*")
		require.NoError(b, err)
		b.Cleanup(func() { os.RemoveAll(sockDir) })
		runOnce := func(measure bool) {
			b.StopTimer()
			dst, err := unix.Mmap(-1, 0, regionSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
			require.NoError(b, err)
			if thp {
				require.NoError(b, unix.Madvise(dst, unix.MADV_HUGEPAGE))
			}
			fd, _, errno := unix.Syscall(unix.SYS_USERFAULTFD, unix.O_CLOEXEC|unix.O_NONBLOCK, 0, 0)
			require.Zero(b, errno)
			api := struct{ API, Features, Ioctls uint64 }{API: 0xAA}
			_, _, errno = unix.Syscall(unix.SYS_IOCTL, fd, 0xc018aa3f, uintptr(unsafe.Pointer(&api)))
			require.Zero(b, errno)
			addr := uintptr(unsafe.Pointer(&dst[0]))
			reg := struct{ Start, Len, Mode, Ioctls uint64 }{Start: uint64(addr), Len: regionSize, Mode: 1}
			_, _, errno = unix.Syscall(unix.SYS_IOCTL, fd, 0xc020aa00, uintptr(unsafe.Pointer(&reg)))
			require.Zero(b, errno)

			h, err := NewHandler(nil, thp)
			require.NoError(b, err)
			sockPath := filepath.Join(sockDir, "uffd.sock")
			_ = os.Remove(sockPath)
			require.NoError(b, h.Start(b.Context(), sockPath, store))

			conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: sockPath, Net: "unix"})
			require.NoError(b, err)
			mappingsJSON, err := json.Marshal([]GuestRegionUFFDMapping{{BaseHostVirtAddr: addr, Size: regionSize, Offset: 0}})
			require.NoError(b, err)
			_, _, err = conn.WriteMsgUnix(mappingsJSON, syscall.UnixRights(int(fd)), nil)
			require.NoError(b, err)
			require.NoError(b, conn.Close())
			require.NoError(b, unix.Close(int(fd)))
			require.NoError(b, h.WaitReady(b.Context()))

			var iterNanos, iterCount atomic.Int64
			b.StartTimer()
			fn(dst, &iterNanos, &iterCount)
			b.StopTimer()
			if measure {
				totalFaultNanos.Add(iterNanos.Load())
				totalFaults.Add(iterCount.Load())
			}
			require.NoError(b, h.Stop())
			require.NoError(b, unix.Munmap(dst))
			b.StartTimer()
		}

		runOnce(false) // warmup
		for b.Loop() {
			runOnce(true)
		}
		if faults := totalFaults.Load(); faults > 0 {
			b.ReportMetric(float64(totalFaultNanos.Load())/float64(faults)/1e3, "fault-us/fault")
		}
	}

	numWindows := regionSize / copyWindowBytes
	var sink atomic.Uint32

	b.Run("sequential_64MiB", func(b *testing.B) {
		runBench(b, false, func(dst []byte, _, _ *atomic.Int64) {
			var sum byte
			for off := 0; off < regionSize; off += pageSize {
				sum += dst[off]
			}
			sink.Add(uint32(sum))
		})
	})

	b.Run("sparse_mid_window_30us_work", func(b *testing.B) {
		runBench(b, false, func(dst []byte, faultNanos, faultCount *atomic.Int64) {
			var sum byte
			midOff := copyWindowBytes / 2
			for w := range numWindows {
				off := w*copyWindowBytes + midOff
				t0 := time.Now()
				sum += dst[off]
				faultNanos.Add(time.Since(t0).Nanoseconds())
				faultCount.Add(1)
				busyWork(30 * time.Microsecond)
			}
			sink.Add(uint32(sum))
		})
	})

	b.Run("4threads_same_windows", func(b *testing.B) {
		if runtime.GOMAXPROCS(0) <= 4 {
			b.Skip("need >4 CPUs so faulting goroutines don't starve the UFFD handler")
		}
		runBench(b, false, func(dst []byte, faultNanos, faultCount *atomic.Int64) {
			var wg sync.WaitGroup
			for tid := range 4 {
				wg.Add(1)
				go func(tid int) {
					defer wg.Done()
					var sum byte
					inWindowOff := tid * (copyWindowBytes / 4)
					for w := range numWindows {
						off := w*copyWindowBytes + inWindowOff
						t0 := time.Now()
						sum += dst[off]
						faultNanos.Add(time.Since(t0).Nanoseconds())
						faultCount.Add(1)
					}
					sink.Add(uint32(sum))
				}(tid)
			}
			wg.Wait()
		})
	})

	b.Run("4threads_distinct_windows_30us_work", func(b *testing.B) {
		if runtime.GOMAXPROCS(0) <= 4 {
			b.Skip("need >4 CPUs so faulting goroutines don't starve the UFFD handler")
		}
		runBench(b, false, func(dst []byte, faultNanos, faultCount *atomic.Int64) {
			var wg sync.WaitGroup
			for tid := range 4 {
				wg.Add(1)
				go func(tid int) {
					defer wg.Done()
					var sum byte
					midOff := copyWindowBytes / 2
					for w := tid; w < numWindows; w += 4 {
						off := w*copyWindowBytes + midOff
						t0 := time.Now()
						sum += dst[off]
						faultNanos.Add(time.Since(t0).Nanoseconds())
						faultCount.Add(1)
						busyWork(30 * time.Microsecond)
					}
					sink.Add(uint32(sum))
				}(tid)
			}
			wg.Wait()
		})
	})

	// All threads fault on the same window at once, so several events queue
	// per handler wakeup and all but the first are cheap EEXISTs.
	barrierSameWindow := func(b *testing.B, threads int, samePage bool) {
		if runtime.GOMAXPROCS(0) <= threads {
			b.Skipf("need >%d CPUs so faulting goroutines don't starve the UFFD handler", threads)
		}
		runBench(b, false, func(dst []byte, faultNanos, faultCount *atomic.Int64) {
			var arrived atomic.Int64
			var wg sync.WaitGroup
			for tid := range threads {
				wg.Add(1)
				go func(tid int) {
					defer wg.Done()
					var sum byte
					inWindowOff := copyWindowBytes / 2
					if !samePage {
						inWindowOff = tid * (copyWindowBytes / threads)
					}
					for w := range numWindows {
						arrived.Add(1)
						for arrived.Load() < int64((w+1)*threads) {
						}
						off := w*copyWindowBytes + inWindowOff
						t0 := time.Now()
						sum += dst[off]
						faultNanos.Add(time.Since(t0).Nanoseconds())
						faultCount.Add(1)
					}
					sink.Add(uint32(sum))
				}(tid)
			}
			wg.Wait()
		})
	}

	b.Run("16threads_barrier_same_window", func(b *testing.B) {
		barrierSameWindow(b, 16, false)
	})

	b.Run("16threads_barrier_same_page", func(b *testing.B) {
		barrierSameWindow(b, 16, true)
	})

	b.Run("seeded_thp_mid_window_30us_work", func(b *testing.B) {
		runBench(b, true, func(dst []byte, faultNanos, faultCount *atomic.Int64) {
			midOff := copyWindowBytes / 2
			for w := range numWindows {
				off := w*copyWindowBytes + midOff
				t0 := time.Now()
				dst[off] = 1
				faultNanos.Add(time.Since(t0).Nanoseconds())
				faultCount.Add(1)
				busyWork(30 * time.Microsecond)
			}
		})
	})

	_ = sink.Load()
}
