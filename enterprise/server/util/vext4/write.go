//go:build linux && !android

// This file contains functions for writing the image file, including the
// metadata that encode.go encodes and the contents of the files.

package vext4

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

const (
	copyBufferSize = 1 << 20
)

// writeImage writes the image that l lays out to f, which is a new, empty
// file.
func writeImage(ctx context.Context, f *os.File, l *blockLayout, inodes inodeList, now uint32) error {
	if err := f.Truncate(l.sizeBytes()); err != nil {
		return fmt.Errorf("size image: %w", err)
	}
	if err := writeSuperblocks(f, l, inodes, now); err != nil {
		return err
	}
	if err := writeBitmaps(f, l, inodes); err != nil {
		return err
	}
	if err := writeInodeTables(f, l, inodes, now); err != nil {
		return err
	}
	if err := writeInodeMetadataBlocks(f, inodes); err != nil {
		return err
	}
	return writeFileData(ctx, f, inodes)
}

// writeSuperblocks writes the superblock and the group descriptor table to
// group 0 and to every group that holds a backup.
func writeSuperblocks(f io.WriterAt, l *blockLayout, inodes inodeList, now uint32) error {
	var uuid, hashSeed [16]byte
	if _, err := rand.Read(uuid[:]); err != nil {
		return fmt.Errorf("generate UUID: %w", err)
	}
	if _, err := rand.Read(hashSeed[:]); err != nil {
		return fmt.Errorf("generate hash seed: %w", err)
	}
	usedInodes := uint64(len(inodes))
	totalInodes := l.groups * l.inodesPerGroup
	sb := superblock{
		inodes:         uint32(totalInodes),
		blocks:         uint32(l.totalBlocks),
		freeBlocks:     uint32(l.freeBlocks()),
		freeInodes:     uint32(totalInodes - usedInodes),
		inodesPerGroup: uint32(l.inodesPerGroup),
		// The bitmaps and inode tables of all groups are packed together,
		// so declare a single flex group that spans the whole image.
		logGroupsPerFlex: uint8(max(1, bits.Len64(l.groups-1))),
		uuid:             uuid,
		hashSeed:         hashSeed,
		now:              now,
	}
	usedDirs := make([]uint16, l.groups)
	for _, in := range inodes {
		if in != nil && in.kind == kindDir {
			usedDirs[(uint64(in.num)-1)/l.inodesPerGroup]++
		}
	}
	gdt := make([]byte, l.gdtBlocks*blockSize)
	for g := range l.groups {
		encodeGroupDesc(gdt[g*descSize:], groupDesc{
			blockBitmap: l.blockBitmap[g],
			inodeBitmap: l.inodeBitmap[g],
			inodeTable:  l.inodeTable[g],
			freeBlocks:  uint16(blocksPerGroup - l.groupUsedBlocks(g).count()),
			freeInodes:  uint16(l.inodesPerGroup - l.inodesUsedInGroup(usedInodes, g)),
			usedDirs:    usedDirs[g],
		})
	}
	for g := range l.groups {
		if !hasSuperblock(g) {
			continue
		}
		sb.group = uint16(g)
		offset := int64(g*blocksPerGroup) * blockSize
		if g == 0 {
			offset = superblockOffset
		}
		if _, err := f.WriteAt(encodeSuperblock(sb), offset); err != nil {
			return fmt.Errorf("write superblock: %w", err)
		}
		if _, err := f.WriteAt(gdt, int64(g*blocksPerGroup+1)*blockSize); err != nil {
			return fmt.Errorf("write group descriptors: %w", err)
		}
	}
	return nil
}

// writeBitmaps writes the block bitmap and the inode bitmap of each group.
func writeBitmaps(f io.WriterAt, l *blockLayout, inodes inodeList) error {
	usedInodes := uint64(len(inodes))
	buf := make([]byte, blockSize)
	for g := range l.groups {
		encodeBlockBitmap(buf, l.groupUsedBlocks(g))
		if _, err := f.WriteAt(buf, int64(l.blockBitmap[g])*blockSize); err != nil {
			return fmt.Errorf("write block bitmap: %w", err)
		}
		encodeInodeBitmap(buf, l.inodesUsedInGroup(usedInodes, g), l.inodesPerGroup)
		if _, err := f.WriteAt(buf, int64(l.inodeBitmap[g])*blockSize); err != nil {
			return fmt.Errorf("write inode bitmap: %w", err)
		}
	}
	return nil
}

// writeInodeTables writes the part of each inode table that holds inodes in
// use. The reserved inodes other than the root directory stay zero.
func writeInodeTables(f io.WriterAt, l *blockLayout, inodes inodeList, now uint32) error {
	usedInodes := uint64(len(inodes))
	for g := range l.groups {
		used := l.inodesUsedInGroup(usedInodes, g)
		if used == 0 {
			break
		}
		table := make([]byte, used*inodeSize)
		for i := range used {
			in := inodes[g*l.inodesPerGroup+i]
			if in == nil {
				continue
			}
			encodeInode(table[i*inodeSize:(i+1)*inodeSize], in, now)
		}
		if _, err := f.WriteAt(table, int64(l.inodeTable[g])*blockSize); err != nil {
			return fmt.Errorf("write inode table: %w", err)
		}
	}
	return nil
}

// writeInodeMetadataBlocks writes the blocks that belong to inodes and hold
// metadata instead of file contents. Those are the extent leaf blocks, the
// directory blocks and the blocks that hold long symlink targets.
func writeInodeMetadataBlocks(f io.WriterAt, inodes inodeList) error {
	for _, in := range inodes {
		if in == nil {
			continue
		}
		for i, leaf := range in.extentLeafBlocks {
			buf := make([]byte, blockSize)
			extents := in.extents[i*maxLeafExtents:]
			encodeExtentLeaf(buf, extents[:min(len(extents), maxLeafExtents)])
			if _, err := f.WriteAt(buf, int64(leaf)*blockSize); err != nil {
				return fmt.Errorf("write extent leaf block: %w", err)
			}
		}
		var data []byte
		switch {
		case in.kind == kindDir:
			data = encodeDirectory(in)
		case in.kind == kindSymlink && !in.isFastSymlink():
			data = make([]byte, blockSize)
			copy(data, in.target)
		default:
			continue
		}
		for _, e := range in.extents {
			chunk := data[e.logical*blockSize : (e.logical+e.length)*blockSize]
			if _, err := f.WriteAt(chunk, int64(e.physical)*blockSize); err != nil {
				return fmt.Errorf("write data of inode %d: %w", in.num, err)
			}
		}
	}
	return nil
}

// writeFileData copies the contents of every regular file into the blocks
// that layout gave the file.
func writeFileData(ctx context.Context, f io.WriterAt, inodes inodeList) error {
	// TODO: map these blocks to CAS sources instead of eagerly copying.
	//
	// Copying every input file into the image is the cost that VEXT4 exists
	// to remove. The image should hold only the metadata that the functions
	// above write, and the executor should serve reads of the blocks of each
	// file from the file itself, or from the CAS when the action first reads
	// them.
	buf := make([]byte, copyBufferSize)
	for _, in := range inodes {
		if in == nil || in.kind != kindFile || in.size == 0 {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := copyFileData(f, in, buf); err != nil {
			return err
		}
	}
	return nil
}

// copyFileData copies the contents of the host file of in into the blocks of
// in, using buf as the buffer.
func copyFileData(f io.WriterAt, in *inode, buf []byte) error {
	src, err := os.Open(in.hostPath)
	if err != nil {
		return fmt.Errorf("open file: %w", err)
	}
	defer src.Close()
	for _, e := range in.extents {
		// The last extent ends at the end of the file, which can be in the
		// middle of a block.
		start := int64(e.logical) * blockSize
		end := min(int64(e.logical+e.length)*blockSize, in.size)
		for offset := start; offset < end; {
			// Skip the holes of sparse files. The image file is new, so the
			// parts of it that are not written read as zeros, as holes do.
			// The seek fails with ENXIO if no data follows the offset.
			dataOffset, err := src.Seek(offset, unix.SEEK_DATA)
			if errors.Is(err, syscall.ENXIO) {
				break
			}
			if err != nil {
				return fmt.Errorf("find data: %w", err)
			}
			if dataOffset >= end {
				break
			}
			holeOffset, err := src.Seek(dataOffset, unix.SEEK_HOLE)
			if err != nil {
				return fmt.Errorf("find hole: %w", err)
			}
			chunk := buf[:min(int64(len(buf)), min(holeOffset, end)-dataOffset)]
			if _, err := src.ReadAt(chunk, dataOffset); err != nil {
				return fmt.Errorf("read %s at offset %d: %w", in.hostPath, dataOffset, err)
			}
			if _, err := f.WriteAt(chunk, int64(e.physical)*blockSize+dataOffset-start); err != nil {
				return fmt.Errorf("write file data: %w", err)
			}
			offset = dataOffset + int64(len(chunk))
		}
	}
	return nil
}
