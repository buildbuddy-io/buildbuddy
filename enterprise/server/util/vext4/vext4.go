//go:build linux && !android

// Package vext4 allows creating ext4 images, like mke2fs, but with support for
// virtual file mapping and [TODO] lazy fetching of file data blocks.
//
// This file exposes the public API for creating images. Other files in this
// package are organized by stage:
//   - tree.go: read the directory tree into inodes
//   - layout.go: size the image and assign every block
//   - encode.go: encode the ext4 on-disk structures into bytes
//   - write.go: write the image metadata to a file on disk
//   - store.go: serve the image as a block device, with file data read from
//     the directory tree
package vext4

import (
	"context"
	"fmt"
	"os"
	"time"
)

// DirectoryToImage writes an ext4 image of the directory tree at dir to
// imagePath, which must not exist yet. The image has room for the tree and for
// at least freeBytes of files that the guest creates.
//
// The image file at imagePath contains only metadata. The returned Store
// serves the whole image as a block device, and reads file contents from dir
// when the guest reads them. The caller must close the Store, and is
// responsible for removing the image file.
//
// The directory tree must not be modified while DirectoryToImage runs or while
// the Store is in use. Otherwise, guest reads can fail or return incorrect
// file contents.
//
// The image holds the same tree that `mke2fs -d` writes. Like mke2fs,
// DirectoryToImage:
//   - records times in whole seconds, clamped to the signed 32-bit range;
//   - creates the root directory with mode 0755, owned by root, with the
//     current time;
//   - adds an empty lost+found directory, unless the tree has one.
//
// Unlike mke2fs, it fails if the tree holds special files such as named pipes.
//
// TODO: copy extended attributes and POSIX ACLs, as mke2fs does.
func DirectoryToImage(ctx context.Context, dir, imagePath string, freeBytes int64) (*Store, error) {
	if freeBytes < 0 {
		return nil, fmt.Errorf("negative freeBytes: %d", freeBytes)
	}
	// Use the current time for the directories that DirectoryToImage creates
	// (the root directory and lost+found), for the creation time of every
	// inode, and for the superblock times.
	now := timestamp(time.Now().Unix())
	// Read the directory tree into a list of inodes, indexed by inode number.
	// walkDir also adds the root directory and lost+found, as mke2fs does.
	inodes, err := walkDir(ctx, dir, now)
	if err != nil {
		return nil, fmt.Errorf("read tree: %w", err)
	}
	// Compute the size of the image and assign every block. l records the size
	// and where the bitmaps and the inode table of each group go, and layout
	// records the blocks of each inode on the inode, as extents.
	l, err := layout(inodes, freeBytes)
	if err != nil {
		return nil, fmt.Errorf("lay out image: %w", err)
	}
	f, err := os.OpenFile(imagePath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return nil, fmt.Errorf("create image: %w", err)
	}
	// Write the superblock copies and group descriptor tables, the bitmaps,
	// the inode tables, and the directory, symlink and extent leaf blocks. The
	// blocks that writeImage skips, such as file data blocks and free blocks,
	// are left as holes in the image file.
	if err := writeImage(f, l, inodes, now); err != nil {
		f.Close()
		os.Remove(imagePath)
		return nil, fmt.Errorf("write image: %w", err)
	}
	return newStore(f, l, inodes), nil
}
