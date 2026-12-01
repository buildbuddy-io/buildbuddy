//go:build linux && !android

// This file contains functions for laying out the blocks of an image.
//
// Blocks are 4 KiB, and an image is a whole number of block groups of 32768
// blocks (128 MiB). Every block of an image is one of the following, listed
// in the order that layout assigns them:
//
//   - A superblock copy. Block 0 holds the primary superblock at byte 1024,
//     and the first block of groups 1, 3^n, 5^n and 7^n holds a backup (the
//     sparse_super feature). The superblock records the block and inode
//     counts, the number of inodes per group, the feature flags and the free
//     counts.
//   - A group descriptor table block. The blocks after each superblock copy
//     hold a 32-byte descriptor per group, which records where the bitmaps
//     and the inode table of the group are and how many blocks and inodes of
//     the group are free.
//   - A block bitmap, one block per group, with a bit per block of the
//     group. The bits of the blocks in use are set.
//   - An inode bitmap, one block per group, with a bit per inode of the
//     group. The bits of the inodes in use are set, and so are the bits past
//     the last inode of the group.
//   - An inode table block, which holds 16 inodes of 256 bytes. The inode
//     table of a group is contiguous, and only the part with inodes in use
//     is written.
//   - A block of file data. A file takes as many blocks as its size needs,
//     in extents of at most 32768 blocks that do not span a superblock copy.
//   - A directory block, which holds an entry (inode number, type and name)
//     for ".", ".." and each child. An entry never crosses a block boundary.
//   - A symlink target block, for a target of 60 bytes or more. Shorter
//     targets are stored in the inode.
//   - An extent leaf block, for an inode with more than the 4 extents that
//     fit in the inode. It holds up to 340 extents, and an inode points at
//     up to 4 of them.
//   - A free block, which the guest allocates for the files that it creates.
//
// The bitmaps and inode tables of all groups are packed together at the start
// of the image (the flex_bg feature). The images have no journal and no
// metadata checksums.

package vext4

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
)

const (
	// minInodesPerGroup matches the mke2fs default of an inode per 16 KiB of
	// disk.
	minInodesPerGroup = blocksPerGroup / 4
	// The guest gets spare inodes for the files that it creates, a quarter of
	// the number of inodes in the tree and at least minSpareInodes.
	minSpareInodes = 1024
	// maxLayoutAttempts bounds how often layout grows the image.
	maxLayoutAttempts = 64
	wordsPerGroup     = blocksPerGroup / 64
)

// blockLayout holds the image-wide layout that writeImage needs to size the
// image file and write the superblock copies, group descriptor tables, bitmaps,
// and inode tables. It records the image size in blocks, the number of block
// groups, the number of inodes per group, and the size of the group descriptor
// table in blocks. It also records which blocks hold the block bitmap, inode
// bitmap, and inode table of each group, and which blocks are in use.
//
// It does not record which blocks belong to each inode. Instead, layout records
// the data blocks of each inode in inode.extents and the extent leaf blocks in
// inode.extentLeafBlocks.
type blockLayout struct {
	// groups is the number of block groups.
	groups         uint64
	inodesPerGroup uint64
	// gdtBlocks is the number of blocks that the group descriptor table takes.
	gdtBlocks uint64
	// totalBlocks is the size of the image in blocks.
	totalBlocks uint64
	// blockBitmap holds the block number of the block bitmap of each group.
	blockBitmap []uint64
	// inodeBitmap holds the block number of the inode bitmap of each group.
	inodeBitmap []uint64
	// inodeTable holds the first block number of the inode table of each
	// group.
	inodeTable []uint64
	// usedBlocks has a bit per block, which is set for every block that the
	// image uses.
	usedBlocks bitset
}

// layout computes the size of the image and assigns every block. It grows
// the image until the tree fits, with at least freeBytes left over and with
// spare inodes for the guest to use. It returns the layout of the image as a
// whole, and sets extents and extentLeafBlocks on each inode.
func layout(inodes inodeList, freeBytes int64) (*blockLayout, error) {
	usedInodes := uint64(len(inodes))
	neededInodes := usedInodes + max(usedInodes/4, minSpareInodes)
	freeBlocks := divCeil(uint64(freeBytes), blockSize)
	dataBlocks := uint64(0)
	for _, in := range inodes {
		if in != nil {
			dataBlocks += in.dataBlocks()
		}
	}
	// Start from the number of groups that the data alone needs. Each attempt
	// adds the metadata. Retry with more groups if the tree does not fit or
	// too little space is left free.
	groups := max(uint64(1), divCeil(dataBlocks+freeBlocks, blocksPerGroup))
	for range maxLayoutAttempts {
		// The images do not use the 64bit feature, so the block numbers of an
		// image are 32 bits, which limits an image to 16 TiB.
		if groups*blocksPerGroup > math.MaxUint32 {
			return nil, fmt.Errorf("image of %d block groups exceeds the 16 TiB limit", groups)
		}
		// An inode table is a whole number of blocks, so round the number
		// of inodes per group up to a multiple of the inodes per block.
		inodesPerGroup := max(minInodesPerGroup, divCeil(neededInodes, groups))
		inodesPerGroup = divCeil(inodesPerGroup, inodesPerBlock) * inodesPerBlock
		if inodesPerGroup > maxInodesPerGroup {
			groups = divCeil(neededInodes, maxInodesPerGroup)
			continue
		}
		// The kernel reserves 2% of the blocks of an image, up to 4096 blocks,
		// for the metadata that operations such as hole punching must be able
		// to allocate (see ext4_set_resv_clusters in the kernel). Files cannot
		// take those blocks, so leave them free in addition to freeBlocks.
		neededFreeBlocks := freeBlocks + min(groups*blocksPerGroup/50, 4096)
		l, err := layoutWith(inodes, groups, inodesPerGroup)
		var outOfSpace *outOfSpaceError
		switch {
		case errors.As(err, &outOfSpace):
			groups += max(uint64(1), divCeil(outOfSpace.shortBlocks, blocksPerGroup))
		case err != nil:
			return nil, err
		case l.freeBlocks() < neededFreeBlocks:
			groups += max(uint64(1), divCeil(neededFreeBlocks-l.freeBlocks(), blocksPerGroup))
		default:
			return l, nil
		}
	}
	return nil, errors.New("image size did not converge")
}

// layoutWith assigns every block of an image with the given number of
// groups and of inodes per group. It fails with an outOfSpaceError if the
// tree does not fit.
func layoutWith(inodes inodeList, groups, inodesPerGroup uint64) (*blockLayout, error) {
	l := &blockLayout{
		groups:         groups,
		inodesPerGroup: inodesPerGroup,
		gdtBlocks:      divCeil(groups*descSize, blockSize),
		totalBlocks:    groups * blocksPerGroup,
		blockBitmap:    make([]uint64, groups),
		inodeBitmap:    make([]uint64, groups),
		inodeTable:     make([]uint64, groups),
	}
	l.usedBlocks = make(bitset, l.totalBlocks/64)
	a := &allocator{layout: l}
	// Reserve the superblock and the group descriptor table in group 0, and
	// the backups of both, which must not hold anything else.
	for g := range groups {
		if hasSuperblock(g) {
			start := g * blocksPerGroup
			a.reserved = append(a.reserved, blockRange{start: start, end: start + 1 + l.gdtBlocks})
			l.usedBlocks.setRange(start, 1+l.gdtBlocks)
		}
	}
	var err error
	for g := range groups {
		if l.blockBitmap[g], err = a.contiguous(1); err != nil {
			return nil, err
		}
		if l.inodeBitmap[g], err = a.contiguous(1); err != nil {
			return nil, err
		}
	}
	for g := range groups {
		if l.inodeTable[g], err = a.contiguous(inodesPerGroup / inodesPerBlock); err != nil {
			return nil, err
		}
	}
	// File data goes next, so that it forms a contiguous range, then
	// directories and symlink targets, then the extent leaf blocks, whose
	// number depends on how the allocator split the data into extents.
	for _, in := range inodes {
		if in == nil || in.kind != kindFile {
			continue
		}
		if in.extents, err = a.extents(in.dataBlocks()); err != nil {
			return nil, err
		}
	}
	for _, in := range inodes {
		if in == nil || in.kind == kindFile {
			continue
		}
		if in.extents, err = a.extents(in.dataBlocks()); err != nil {
			return nil, err
		}
	}
	for _, in := range inodes {
		if in == nil {
			continue
		}
		// Drop the leaf blocks that an earlier attempt with fewer groups
		// assigned, since the data may now be in fewer extents and need
		// none.
		in.extentLeafBlocks = nil
		if len(in.extents) <= maxInodeExtents {
			continue
		}
		leafBlocks := divCeil(uint64(len(in.extents)), maxLeafExtents)
		if leafBlocks > maxInodeExtents {
			return nil, fmt.Errorf("%s: file of %d bytes needs more extents than an image can hold", in.hostPath, in.size)
		}
		for range leafBlocks {
			block, err := a.contiguous(1)
			if err != nil {
				return nil, err
			}
			in.extentLeafBlocks = append(in.extentLeafBlocks, block)
		}
	}
	return l, nil
}

func (l *blockLayout) sizeBytes() int64 {
	return int64(l.totalBlocks) * blockSize
}

func (l *blockLayout) freeBlocks() uint64 {
	return l.totalBlocks - l.usedBlocks.count()
}

// groupUsedBlocks returns the part of usedBlocks that covers the group.
func (l *blockLayout) groupUsedBlocks(g uint64) bitset {
	return l.usedBlocks[g*wordsPerGroup : (g+1)*wordsPerGroup]
}

// inodesUsedInGroup returns how many inodes of the group are in use.
// treeWalker numbers the inodes in the order that it visits them, so each
// group fills up before the next one starts.
func (l *blockLayout) inodesUsedInGroup(usedInodes, g uint64) uint64 {
	if usedInodes <= g*l.inodesPerGroup {
		return 0
	}
	return min(l.inodesPerGroup, usedInodes-g*l.inodesPerGroup)
}

// hasSuperblock returns whether the group holds a copy of the superblock and
// of the group descriptor table. With the sparse_super feature, those are
// groups 0 and 1 and the powers of 3, 5 and 7.
func hasSuperblock(group uint64) bool {
	if group <= 1 {
		return true
	}
	for _, base := range []uint64{3, 5, 7} {
		n := base
		for n < group {
			n *= base
		}
		if n == group {
			return true
		}
	}
	return false
}

// allocator hands out the blocks of an image in increasing order, skipping
// the ranges that are reserved for the superblock copies and the group
// descriptor tables.
type allocator struct {
	layout *blockLayout
	next   uint64
	// reserved holds the reserved ranges in increasing order.
	reserved []blockRange
	// nextReserved is the index of the first range in reserved that next has
	// not passed yet.
	nextReserved int
}

// contiguous allocates n adjacent blocks. It skips past the next reserved
// range if that range would split them.
func (a *allocator) contiguous(n uint64) (uint64, error) {
	for a.available() < n {
		if a.nextReserved >= len(a.reserved) || a.next >= a.layout.totalBlocks {
			return 0, &outOfSpaceError{shortBlocks: n}
		}
		a.next = a.reserved[a.nextReserved].end
		a.nextReserved++
	}
	return a.take(n), nil
}

// extents allocates n blocks as a list of extents. An extent has at most
// extInitMaxLen blocks and does not cross a reserved range.
func (a *allocator) extents(n uint64) ([]extent, error) {
	var extents []extent
	logical := uint64(0)
	for n > 0 {
		available := a.available()
		if available == 0 {
			return nil, &outOfSpaceError{shortBlocks: n}
		}
		length := min(n, available, extInitMaxLen)
		extents = append(extents, extent{logical: logical, physical: a.take(length), length: length})
		logical += length
		n -= length
	}
	return extents, nil
}

// available returns the number of blocks from next up to the next reserved
// range or the end of the image.
func (a *allocator) available() uint64 {
	a.skipReserved()
	end := a.layout.totalBlocks
	if a.nextReserved < len(a.reserved) {
		end = min(end, a.reserved[a.nextReserved].start)
	}
	if a.next >= end {
		return 0
	}
	return end - a.next
}

// skipReserved moves next past the reserved range that it is in, if any.
func (a *allocator) skipReserved() {
	for a.nextReserved < len(a.reserved) && a.reserved[a.nextReserved].end <= a.next {
		a.nextReserved++
	}
	if a.nextReserved < len(a.reserved) && a.reserved[a.nextReserved].start <= a.next {
		a.next = a.reserved[a.nextReserved].end
		a.nextReserved++
	}
}

func (a *allocator) take(n uint64) uint64 {
	start := a.next
	a.next += n
	a.layout.usedBlocks.setRange(start, n)
	return start
}

// blockRange is the range of blocks from start up to, but not including, end.
type blockRange struct {
	start uint64
	end   uint64
}

// extent is a run of logical blocks of an inode and the image blocks that
// hold them.
type extent struct {
	logical  uint64
	physical uint64
	length   uint64
}

// outOfSpaceError reports that a tree does not fit in an image of the size
// that layoutWith tried.
type outOfSpaceError struct {
	shortBlocks uint64
}

func (e *outOfSpaceError) Error() string {
	return fmt.Sprintf("image is %d blocks too small", e.shortBlocks)
}

// bitset is a set of block numbers, with a bit per block.
type bitset []uint64

func (b bitset) setRange(start, n uint64) {
	for i := start; i < start+n; i++ {
		b[i/64] |= 1 << (i % 64)
	}
}

// count returns the number of blocks in the set.
func (b bitset) count() uint64 {
	n := uint64(0)
	for _, word := range b {
		n += uint64(bits.OnesCount64(word))
	}
	return n
}

// divCeil returns n divided by d, rounded up.
func divCeil(n, d uint64) uint64 {
	return (n + d - 1) / d
}
