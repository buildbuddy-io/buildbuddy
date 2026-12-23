//go:build linux && !android

// This file contains the Store type, which serves an image as a block device.

package vext4

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/errgroup"
)

// Store serves reads and writes for an image created by DirectoryToImage or
// InputTreeToImage. It implements vbd.BlockDevice, so that VBD can expose the
// image as a file.
//
// The image file contains only metadata, not the contents of the files. File
// data blocks are virtual, which means that Store reads them from host files
// instead of from the image file. The host files are the files in the
// directory tree, or the files that OpenInputFileFunc returns for an input
// tree.
//
// Writes never change the host files. Store writes to the image file instead,
// and reads the written blocks from the image file from then on.
type Store struct {
	image     *os.File
	sizeBytes int64
	// virtualBlockRanges records which image blocks are virtual, and where in
	// the host files the contents of those blocks are. The ranges are sorted
	// by image block, so that virtualBlockRangeAt can binary search them.
	virtualBlockRanges []virtualBlockRange

	// writeMu serializes writes. The guest normally writes whole blocks, but
	// with O_DIRECT it can write to different 512-byte sectors in the same
	// block at the same time. Without the lock, two such writes to a virtual
	// block could both copy the block from the host file, and the second copy
	// would overwrite the bytes from the first write.
	writeMu sync.Mutex
	// writtenBlocks are the blocks that WriteAt has written to the image
	// file. Any virtual blocks in this set are no longer read from host files.
	writtenBlocks atomicBitset
}

func newStore(image *os.File, l *blockLayout, inodes inodeList) *Store {
	s := &Store{
		image:         image,
		sizeBytes:     l.sizeBytes(),
		writtenBlocks: make(atomicBitset, l.totalBlocks/64),
	}
	// layout goes through the files in inode list order and gives each extent
	// higher block numbers than the extent before it. The ranges are therefore
	// sorted by image block, which the binary search in virtualBlockRangeAt
	// requires.
	for _, in := range inodes {
		if in == nil || in.kind != kindFile {
			continue
		}
		for _, e := range in.extents {
			s.virtualBlockRanges = append(s.virtualBlockRanges, virtualBlockRange{
				imageBlock: e.physical,
				length:     e.length,
				path:       in.path,
				open:       in.open,
				fileOffset: int64(e.logical) * blockSize,
				fileSize:   in.size,
			})
		}
	}
	return s
}

// SizeBytes returns the image size.
func (s *Store) SizeBytes() (int64, error) {
	return s.sizeBytes, nil
}

// ReadAt reads len(p) bytes from the image at offset off. Virtual blocks that
// have not been written are served from host files, and all other blocks are
// served from the image file.
func (s *Store) ReadAt(p []byte, off int64) (int, error) {
	// ReadAt does not need a lock, because WriteAt adds a virtual block to
	// writtenBlocks only after the image file has the contents of the whole
	// block. Until then, ReadAt reads the block from the host file, which
	// still has the contents from before the write.
	if err := s.validateRange(off, len(p)); err != nil {
		return 0, err
	}
	end := off + int64(len(p))
	var eg errgroup.Group
	eg.SetLimit(4)
	for n := 0; n < len(p); {
		// Read the following blocks along with this one for as long as they
		// come from the same place, which is either the same virtual block
		// range or the image file.
		chunkStart := off + int64(n)
		blockRange := s.virtualBlockRangeAt(uint64(chunkStart / blockSize))
		chunkEnd := min(end, (chunkStart/blockSize+1)*blockSize)
		for chunkEnd < end && s.virtualBlockRangeAt(uint64(chunkEnd/blockSize)) == blockRange {
			chunkEnd = min(end, chunkEnd+blockSize)
		}
		chunk := p[n : chunkEnd-off]
		eg.Go(func() error {
			if blockRange != nil {
				return blockRange.readAt(chunk, chunkStart)
			}
			if _, err := s.image.ReadAt(chunk, chunkStart); err != nil {
				return fmt.Errorf("read image: %w", err)
			}
			return nil
		})
		n += len(chunk)
	}
	if err := eg.Wait(); err != nil {
		return 0, err
	}
	return len(p), nil
}

// WriteAt writes p to the image at offset off. The bytes are written to the
// image file, even if the affected blocks are virtual. Those blocks are read
// from the image file from then on.
func (s *Store) WriteAt(p []byte, off int64) (int, error) {
	if err := s.validateRange(off, len(p)); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	end := off + int64(len(p))
	first := uint64(off / blockSize)
	last := uint64((end - 1) / blockSize)
	// writtenBlocks tracks whole blocks. If the write covers only part of the
	// first or the last block, and that block is still virtual, copy the whole
	// block from the host file to the image file first. Otherwise, the rest of
	// the block would read as zeros from then on.
	//
	// Read those blocks from the host files before taking writeMu. For an
	// input tree, opening a host file can mean fetching it first, and no other
	// write could proceed if this write held writeMu during the fetch.
	type hostBlock struct {
		block uint64
		data  []byte
	}
	var hostBlocks []hostBlock
	for _, block := range slices.Compact([]uint64{first, last}) {
		blockStart := int64(block) * blockSize
		if off <= blockStart && blockStart+blockSize <= end {
			continue
		}
		blockRange := s.virtualBlockRangeAt(block)
		if blockRange == nil {
			continue
		}
		data := make([]byte, blockSize)
		if err := blockRange.readAt(data, blockStart); err != nil {
			return 0, err
		}
		hostBlocks = append(hostBlocks, hostBlock{block: block, data: data})
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	for _, b := range hostBlocks {
		// Another write may have written to the block since the read above.
		// The image file then has the whole block already, and copying the
		// block from the host file would overwrite that write.
		if s.writtenBlocks.contains(b.block) {
			continue
		}
		if _, err := s.image.WriteAt(b.data, int64(b.block)*blockSize); err != nil {
			return 0, fmt.Errorf("copy block to image: %w", err)
		}
	}
	if _, err := s.image.WriteAt(p, off); err != nil {
		return 0, fmt.Errorf("write image: %w", err)
	}
	// ReadAt takes no lock, and reads a block from the image file as soon as
	// the block is in writtenBlocks. Add the blocks only now that the image
	// file has the contents of the whole blocks.
	s.writtenBlocks.setRange(first, last-first+1)
	return len(p), nil
}

// Close closes the image file. It does not remove it.
func (s *Store) Close() error {
	return s.image.Close()
}

func (s *Store) validateRange(off int64, length int) error {
	if off < 0 || off+int64(length) > s.sizeBytes {
		return fmt.Errorf("bytes %d to %d are outside of the image, which has %d bytes", off, off+int64(length), s.sizeBytes)
	}
	return nil
}

// virtualBlockRangeAt returns the virtual block range that the block is read
// from. It returns nil if the block is read from the image file, either
// because it is not virtual or because it has been written.
func (s *Store) virtualBlockRangeAt(block uint64) *virtualBlockRange {
	if s.writtenBlocks.contains(block) {
		return nil
	}
	i, found := slices.BinarySearchFunc(s.virtualBlockRanges, block, func(r virtualBlockRange, block uint64) int {
		switch {
		case r.imageBlock+r.length <= block:
			return -1
		case r.imageBlock > block:
			return 1
		default:
			return 0
		}
	})
	if !found {
		return nil
	}
	return &s.virtualBlockRanges[i]
}

// virtualBlockRange is a range of image blocks whose contents come from a
// range in a host file. Each extent in a regular file is a virtual block
// range.
type virtualBlockRange struct {
	// imageBlock is the first image block in the range.
	imageBlock uint64
	// length is the number of blocks in the range.
	length uint64
	// path is the path to the file, for error messages. See inode.path.
	path string
	// open opens the host file.
	open func() (*os.File, error)
	// fileOffset is the offset in the host file where the range starts.
	fileOffset int64
	// fileSize is the size that the host file had when DirectoryToImage read
	// the directory tree, or the size in the digest of an input tree file.
	fileSize int64
}

// readAt reads len(p) bytes from the host file. imageOffset is the image
// offset where the read starts.
func (r *virtualBlockRange) readAt(p []byte, imageOffset int64) error {
	fileOffset := r.fileOffset + imageOffset - int64(r.imageBlock)*blockSize
	// The last block in a file can extend past the end of the file. The rest
	// of that block reads as zeros.
	n := max(0, min(int64(len(p)), r.fileSize-fileOffset))
	clear(p[n:])
	if n == 0 {
		return nil
	}
	f, err := r.open()
	if err != nil {
		return fmt.Errorf("open %s: %w", r.path, err)
	}
	defer f.Close()
	if _, err := f.ReadAt(p[:n], fileOffset); err != nil {
		return fmt.Errorf("read %s at offset %d: %w", r.path, fileOffset, err)
	}
	return nil
}

// atomicBitset is a set of unsigned integers that goroutines can read and
// change at the same time without a lock.
type atomicBitset []atomic.Uint64

func (b atomicBitset) setRange(start, n uint64) {
	for i := start; i < start+n; i++ {
		b[i/64].Or(1 << (i % 64))
	}
}

func (b atomicBitset) contains(i uint64) bool {
	return b[i/64].Load()&(1<<(i%64)) != 0
}
