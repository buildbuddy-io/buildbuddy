//go:build linux && !android

// Package vext4 allows creating ext4 images, like mke2fs, but with [TODO]
// support for virtual file mapping and [TODO] lazy fetching of file data
// blocks.
//
// This file exposes the public API for creating images. Other files in this
// package are organized by stage:
//   - tree.go: read the directory tree into inodes
//   - layout.go: size the image and assign every block
//   - encode.go: encode the ext4 on-disk structures into bytes
//   - write.go: write the image to a file on disk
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
// DirectoryToImage must not be called concurrently with modifications of the
// directory tree. Otherwise, the image can have wrong file contents, and
// DirectoryToImage does not detect that.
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
func DirectoryToImage(ctx context.Context, dir, imagePath string, freeBytes int64) error {
	if freeBytes < 0 {
		return fmt.Errorf("negative freeBytes: %d", freeBytes)
	}
	// Use the current time for the directories that DirectoryToImage creates
	// (the root directory and lost+found), for the creation time of every
	// inode, and for the superblock times.
	now := timestamp(time.Now().Unix())
	// Read the directory tree into a list of inodes, indexed by inode number.
	// walkDir also adds the root directory and lost+found, as mke2fs does.
	inodes, err := walkDir(ctx, dir, now)
	if err != nil {
		return fmt.Errorf("read tree: %w", err)
	}
	// Compute the size of the image and assign every block. l records the size
	// and where the bitmaps and the inode table of each group go, and layout
	// records the blocks of each inode on the inode, as extents.
	l, err := layout(inodes, freeBytes)
	if err != nil {
		return fmt.Errorf("lay out image: %w", err)
	}
	f, err := os.OpenFile(imagePath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return fmt.Errorf("create image: %w", err)
	}
	// Write the superblock copies and group descriptor tables, the bitmaps,
	// the inode tables, the directory, symlink and extent leaf blocks, and
	// then the contents of the files. The blocks that writeImage skips, such
	// as the free blocks, are left as holes in the image file.
	if err := writeImage(ctx, f, l, inodes, now); err != nil {
		f.Close()
		os.Remove(imagePath)
		return fmt.Errorf("write image: %w", err)
	}
	if err := f.Close(); err != nil {
		os.Remove(imagePath)
		return fmt.Errorf("close image: %w", err)
	}
	return nil
}
