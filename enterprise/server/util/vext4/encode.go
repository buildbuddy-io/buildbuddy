//go:build linux && !android

// This file contains constants for the ext4 format, as well as functions for
// encoding ext4 structures into ext4 image bytes.

package vext4

import (
	"encoding/binary"
)

// Geometry constants (block sizes, fixed offsets, etc.).
const (
	blockSize         = 4096
	blocksPerGroup    = blockSize * 8
	maxInodesPerGroup = blockSize * 8
	inodeSize         = 256
	inodesPerBlock    = blockSize / inodeSize
	descSize          = 32
	// First KiB is reserved, then superblock comes next.
	superblockOffset = 1024
	superblockSize   = 1024
	rootIno          = 2
	// Inodes 1 to 10 are reserved.
	firstInode = 11
	// Size of i_block, an inode field that either points to an extent tree
	// root, or an inline symlink target (short symlink targets only).
	iBlockSize = 60
	// Inodes have 32 bytes of ext4 fields after the original 128-byte ext2
	// inode, such as the creation time.
	extraIsize = 32
	// Max number of links per inode.
	linkMax = 65000
)

// Superblock constants
const (
	superMagic     = 0xEF53
	validFS        = 1
	errorsContinue = 1
	dynamicRev     = 1

	defmXattrUser   = 0x4
	defmACL         = 0x8
	flagsSignedHash = 0x1
	dxHashHalfMD4   = 1
)

// Superblock field offsets (struct ext4_super_block).
const (
	sInodesCount       = 0x0
	sBlocksCountLo     = 0x4
	sFreeBlocksCountLo = 0xC
	sFreeInodesCount   = 0x10
	sLogBlockSize      = 0x18
	sLogClusterSize    = 0x1C
	sBlocksPerGroup    = 0x20
	sClustersPerGroup  = 0x24
	sInodesPerGroup    = 0x28
	sWtime             = 0x30
	sMaxMntCount       = 0x36
	sMagic             = 0x38
	sState             = 0x3A
	sErrors            = 0x3C
	sLastcheck         = 0x40
	sRevLevel          = 0x4C
	sFirstIno          = 0x54
	sInodeSize         = 0x58
	sBlockGroupNr      = 0x5A
	sFeatureCompat     = 0x5C
	sFeatureIncompat   = 0x60
	sFeatureRoCompat   = 0x64
	sUUID              = 0x68
	sHashSeed          = 0xEC
	sDefHashVersion    = 0xFC
	sDefaultMountOpts  = 0x100
	sMkfsTime          = 0x108
	sMinExtraIsize     = 0x15C
	sWantExtraIsize    = 0x15E
	sFlags             = 0x160
	sLogGroupsPerFlex  = 0x174
)

// Filesystem feature bits.
const (
	featureCompatExtAttr  = 0x8
	featureCompatDirIndex = 0x20

	featureIncompatFiletype = 0x2
	featureIncompatExtents  = 0x40
	featureIncompatFlexBG   = 0x200

	featureRoCompatSparseSuper = 0x1
	featureRoCompatLargeFile   = 0x2
	featureRoCompatHugeFile    = 0x8
	featureRoCompatDirNlink    = 0x20
	featureRoCompatExtraIsize  = 0x40
)

// Group descriptor field offsets (struct ext4_group_desc).
const (
	bgBlockBitmapLo     = 0x0
	bgInodeBitmapLo     = 0x4
	bgInodeTableLo      = 0x8
	bgFreeBlocksCountLo = 0xC
	bgFreeInodesCountLo = 0xE
	bgUsedDirsCountLo   = 0x10
)

// Inode field offsets (struct ext4_inode).
const (
	iMode       = 0x0
	iUid        = 0x2
	iSizeLo     = 0x4
	iAtime      = 0x8
	iCtime      = 0xC
	iMtime      = 0x10
	iGid        = 0x18
	iLinksCount = 0x1A
	iBlocksLo   = 0x1C
	iFlags      = 0x20
	iBlock      = 0x28
	iSizeHigh   = 0x6C
	iBlocksHigh = 0x74
	iUidHigh    = 0x78
	iGidHigh    = 0x7A
	iExtraIsize = 0x80
	iCrtime     = 0x90

	extentsFL = 0x80000
)

// Extent tree structures (struct ext4_extent_header, ext4_extent and
// ext4_extent_idx). Each node starts with a header, followed by either extents
// or index entries, which point to blocks of extents.
const (
	extMagic         = 0xF30A
	extentHeaderSize = 12
	extentSize       = 12
	extInitMaxLen    = 32768
	maxInodeExtents  = (iBlockSize - extentHeaderSize) / extentSize
	maxLeafExtents   = (blockSize - extentHeaderSize) / extentSize

	ehMagic   = 0
	ehEntries = 2
	ehMax     = 4
	ehDepth   = 6
	eeBlock   = 0
	eeLen     = 4
	eeStartHi = 6
	eeStartLo = 8
	eiBlock   = 0
	eiLeafLo  = 4
	eiLeafHi  = 8
)

// Directory entries (struct ext4_dir_entry_2), each a header followed by the
// name, padded to a multiple of 4 bytes.
const (
	deInode    = 0
	deRecLen   = 4
	deNameLen  = 6
	deFileType = 7
	deName     = 8

	// Size of the header that comes before the name.
	dirEntryHeaderLen = 8

	ftRegFile = 1
	ftDir     = 2
	ftSymlink = 7
)

var (
	// Convenience alias (LittleEndian encoding is used for all encoding).
	le = binary.LittleEndian
)

// superblock holds the superblock fields that vary between images or between
// the copies in an image. encodeSuperblock fills in the rest from constants.
type superblock struct {
	inodes, blocks, freeBlocks, freeInodes, inodesPerGroup uint32
	// logGroupsPerFlex is log2 of the number of groups that have their
	// bitmaps and inode tables packed together.
	logGroupsPerFlex uint8
	uuid, hashSeed   [16]byte
	now              uint32
	// group is the block group that holds this copy of the superblock.
	group uint16
}

func encodeSuperblock(s superblock) []byte {
	buf := make([]byte, superblockSize)
	le.PutUint32(buf[sInodesCount:], s.inodes)
	le.PutUint32(buf[sBlocksCountLo:], s.blocks)
	le.PutUint32(buf[sFreeBlocksCountLo:], s.freeBlocks)
	le.PutUint32(buf[sFreeInodesCount:], s.freeInodes)
	le.PutUint32(buf[sLogBlockSize:], 2)
	le.PutUint32(buf[sLogClusterSize:], 2)
	le.PutUint32(buf[sBlocksPerGroup:], blocksPerGroup)
	le.PutUint32(buf[sClustersPerGroup:], blocksPerGroup)
	le.PutUint32(buf[sInodesPerGroup:], s.inodesPerGroup)
	le.PutUint32(buf[sWtime:], s.now)
	le.PutUint16(buf[sMaxMntCount:], 0xFFFF)
	le.PutUint16(buf[sMagic:], superMagic)
	le.PutUint16(buf[sState:], validFS)
	le.PutUint16(buf[sErrors:], errorsContinue)
	le.PutUint32(buf[sLastcheck:], s.now)
	le.PutUint32(buf[sRevLevel:], dynamicRev)
	le.PutUint32(buf[sFirstIno:], firstInode)
	le.PutUint16(buf[sInodeSize:], inodeSize)
	le.PutUint16(buf[sBlockGroupNr:], s.group)
	le.PutUint32(buf[sFeatureCompat:], featureCompatExtAttr|featureCompatDirIndex)
	le.PutUint32(buf[sFeatureIncompat:], featureIncompatFiletype|featureIncompatExtents|featureIncompatFlexBG)
	le.PutUint32(buf[sFeatureRoCompat:], featureRoCompatSparseSuper|featureRoCompatLargeFile|featureRoCompatHugeFile|featureRoCompatDirNlink|featureRoCompatExtraIsize)
	copy(buf[sUUID:], s.uuid[:])
	copy(buf[sHashSeed:], s.hashSeed[:])
	buf[sDefHashVersion] = dxHashHalfMD4
	le.PutUint32(buf[sDefaultMountOpts:], defmXattrUser|defmACL)
	le.PutUint32(buf[sMkfsTime:], s.now)
	le.PutUint16(buf[sMinExtraIsize:], extraIsize)
	le.PutUint16(buf[sWantExtraIsize:], extraIsize)
	le.PutUint32(buf[sFlags:], flagsSignedHash)
	buf[sLogGroupsPerFlex] = s.logGroupsPerFlex
	return buf
}

// groupDesc holds the group descriptor fields that vary between groups.
//
// The flags and the checksum of the descriptor are always zero since the images
// use neither the uninit_bg nor the metadata_csum feature, so they are not
// included in this struct.
type groupDesc struct {
	blockBitmap, inodeBitmap, inodeTable uint64
	freeBlocks, freeInodes, usedDirs     uint16
}

func encodeGroupDesc(buf []byte, d groupDesc) {
	le.PutUint32(buf[bgBlockBitmapLo:], uint32(d.blockBitmap))
	le.PutUint32(buf[bgInodeBitmapLo:], uint32(d.inodeBitmap))
	le.PutUint32(buf[bgInodeTableLo:], uint32(d.inodeTable))
	le.PutUint16(buf[bgFreeBlocksCountLo:], d.freeBlocks)
	le.PutUint16(buf[bgFreeInodesCountLo:], d.freeInodes)
	le.PutUint16(buf[bgUsedDirsCountLo:], d.usedDirs)
}

// encodeBlockBitmap writes the given block bitmap into buf.
func encodeBlockBitmap(buf []byte, used bitset) {
	for i, word := range used {
		le.PutUint64(buf[i*8:], word)
	}
}

// encodeInodeBitmap writes a block group's inode bitmap into buf. Because
// inodes are allocated sequentially, bits [0, used) are set to 1 and the
// remaining free inodes up to inodesPerGroup are set to 0. The bitmap always
// spans a full block, even when inodesPerGroup is smaller than len(buf)*8. The
// trailing padding bits past inodesPerGroup are also set to 1 so that the kernel
// will not allocate nonexistent inodes and e2fsck will not flag cleared
// padding.
func encodeInodeBitmap(buf []byte, used, inodesPerGroup uint64) {
	for i := range buf {
		buf[i] = 0xFF
	}
	for i := used; i < inodesPerGroup; i++ {
		buf[i/8] &^= 1 << (i % 8)
	}
}

// encodeInode writes the on-disk inode into buf.
func encodeInode(buf []byte, in *inode, crtime uint32) {
	// i_blocks counts every block of the inode, including the extent leaf
	// blocks, in sectors of 512 bytes.
	sectors := (in.dataBlocks() + uint64(len(in.extentLeafBlocks))) * (blockSize / 512)
	size := in.sizeBytes()
	// ext4 keeps the link count of a directory only up to linkMax. Past
	// that, the count is 1, which tells the kernel and e2fsck that it is not
	// kept (the dir_nlink feature).
	links := in.links
	if in.kind == kindDir && links > linkMax {
		links = 1
	}
	le.PutUint16(buf[iMode:], uint16(in.mode))
	le.PutUint16(buf[iUid:], uint16(in.uid))
	le.PutUint32(buf[iSizeLo:], uint32(size))
	le.PutUint32(buf[iAtime:], in.atime)
	le.PutUint32(buf[iCtime:], in.ctime)
	le.PutUint32(buf[iMtime:], in.mtime)
	le.PutUint16(buf[iGid:], uint16(in.gid))
	le.PutUint16(buf[iLinksCount:], uint16(links))
	le.PutUint32(buf[iBlocksLo:], uint32(sectors))
	le.PutUint32(buf[iSizeHigh:], uint32(size>>32))
	le.PutUint16(buf[iBlocksHigh:], uint16(sectors>>32))
	le.PutUint16(buf[iUidHigh:], uint16(in.uid>>16))
	le.PutUint16(buf[iGidHigh:], uint16(in.gid>>16))
	le.PutUint16(buf[iExtraIsize:], extraIsize)
	le.PutUint32(buf[iCrtime:], crtime)
	tree := buf[iBlock : iBlock+iBlockSize]
	if in.isFastSymlink() {
		copy(tree, in.target)
		return
	}
	le.PutUint32(buf[iFlags:], extentsFL)
	if len(in.extentLeafBlocks) == 0 {
		encodeExtentHeader(tree, len(in.extents), maxInodeExtents, 0)
		for i, e := range in.extents {
			encodeExtent(tree[extentHeaderSize+i*extentSize:], e)
		}
		return
	}
	encodeExtentHeader(tree, len(in.extentLeafBlocks), maxInodeExtents, 1)
	for i, leaf := range in.extentLeafBlocks {
		index := tree[extentHeaderSize+i*extentSize:]
		le.PutUint32(index[eiBlock:], uint32(in.extents[i*maxLeafExtents].logical))
		le.PutUint32(index[eiLeafLo:], uint32(leaf))
		le.PutUint16(index[eiLeafHi:], uint16(leaf>>32))
	}
}

// encodeExtentLeaf writes an extent leaf block that holds the extents.
func encodeExtentLeaf(buf []byte, extents []extent) {
	encodeExtentHeader(buf, len(extents), maxLeafExtents, 0)
	for i, e := range extents {
		encodeExtent(buf[extentHeaderSize+i*extentSize:], e)
	}
}

func encodeExtentHeader(buf []byte, entries, maxEntries, depth int) {
	le.PutUint16(buf[ehMagic:], extMagic)
	le.PutUint16(buf[ehEntries:], uint16(entries))
	le.PutUint16(buf[ehMax:], uint16(maxEntries))
	le.PutUint16(buf[ehDepth:], uint16(depth))
}

func encodeExtent(buf []byte, e extent) {
	le.PutUint32(buf[eeBlock:], uint32(e.logical))
	le.PutUint16(buf[eeLen:], uint16(e.length))
	le.PutUint16(buf[eeStartHi:], uint16(e.physical>>32))
	le.PutUint32(buf[eeStartLo:], uint32(e.physical))
}

// encodeDirectory returns the blocks of the directory. An entry never
// crosses a block boundary, and the last entry in each block is padded to
// the end of the block.
func encodeDirectory(in *inode) []byte {
	data := make([]byte, in.dataBlocks()*blockSize)
	offset := 0
	last := -1
	put := func(num uint32, name string, fileType uint8) {
		size := dirEntrySize(len(name))
		if offset%blockSize+size > blockSize {
			// Pad the previous entry to the end of the block that it is in.
			blockEnd := (offset/blockSize + 1) * blockSize
			le.PutUint16(data[last+deRecLen:], uint16(blockEnd-last))
			offset = blockEnd
		}
		le.PutUint32(data[offset+deInode:], num)
		le.PutUint16(data[offset+deRecLen:], uint16(size))
		data[offset+deNameLen] = uint8(len(name))
		data[offset+deFileType] = fileType
		copy(data[offset+deName:], name)
		last = offset
		offset += size
	}
	put(in.num, ".", ftDir)
	put(in.parentNum, "..", ftDir)
	for _, c := range in.children {
		put(c.inode.num, c.name, c.inode.fileType())
	}
	le.PutUint16(data[last+deRecLen:], uint16(len(data)-last))
	return data
}

// dirBlockCount returns how many blocks a directory with the given children
// takes, including the "." and ".." entries.
func dirBlockCount(children []dirEntry) uint64 {
	blocks := uint64(1)
	used := dirEntrySize(len(".")) + dirEntrySize(len(".."))
	for _, c := range children {
		size := dirEntrySize(len(c.name))
		if used+size > blockSize {
			blocks++
			used = 0
		}
		used += size
	}
	return blocks
}

func dirEntrySize(nameLen int) int {
	return (dirEntryHeaderLen + nameLen + 3) &^ 3
}
