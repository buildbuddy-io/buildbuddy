//go:build linux && !android

// Package vext4 allows creating ext4 images, like mke2fs, but with support for
// virtual file mapping and lazy fetching of file data blocks.
//
// This file exposes the public API for creating images. Other files in this
// package are organized by stage:
//   - tree.go: read the directory tree or the input tree into inodes
//   - layout.go: size the image and assign every block
//   - encode.go: encode the ext4 on-disk structures into bytes
//   - write.go: write the image metadata to a file on disk
//   - store.go: serve the image as a block device, with file data read from
//     host files
package vext4

import (
	"context"
	"fmt"
	"os"
	"time"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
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
	return inodesToImage(inodes, imagePath, freeBytes, now)
}

// OpenInputFileFunc opens the host file that has the contents of a file in an
// input tree. path is the path to the file, relative to the root of the input
// tree, and node has the digest of the contents. If several files share an
// inode (see InputTreeToImage), path and node are from the first of those
// files in the tree.
//
// The Store calls the function for every read from the file, possibly from
// several goroutines at the same time, and closes the returned file after each
// read.
type OpenInputFileFunc func(path string, node *repb.FileNode) (*os.File, error)

// InputTreeToImage is like DirectoryToImage, but creates the image from a
// repb.Tree instead of a directory, so the input files don't have to be on
// disk yet.
//
// The returned Store calls openFile when the guest reads the contents of a
// file. openFile can fetch the file at that point, so files that the guest
// never reads are never fetched. If openFile fails, the guest read fails.
//
// extraDirs are directories to create in the image if the input tree doesn't
// have them, such as the directories that the action writes outputs to. They
// are slash-separated paths relative to the root of the tree, and missing
// parent directories are created too. If a component of a path is a symlink in
// the tree, InputTreeToImage follows the symlink, and returns an error if the
// symlink points outside the tree.
//
// InputTreeToImage ignores node properties such as mtime and unix_mode, as the
// executor does when it downloads an input tree to a directory. In the image:
//   - root owns every file, directory and symlink;
//   - all times are the current time;
//   - files have mode 0755 if they are executable, and 0644 otherwise;
//   - the directories from the tree and from extraDirs have mode 0777, and
//     so does the root directory, so that actions that don't run as root can
//     create files in them.
//
// Like DirectoryToImage, it adds an empty lost+found directory, unless the
// tree has one.
//
// Files with the same digest and the same executable bit share an inode, as
// hard links do, except for empty files. The executor hard-links such files
// from the file cache when it downloads an input tree to a directory, so
// actions see the same link counts either way.
func InputTreeToImage(ctx context.Context, tree *repb.Tree, digestFunction repb.DigestFunction_Value, extraDirs []string, openFile OpenInputFileFunc, imagePath string, freeBytes int64) (*Store, error) {
	if freeBytes < 0 {
		return nil, fmt.Errorf("negative freeBytes: %d", freeBytes)
	}
	now := timestamp(time.Now().Unix())
	inodes, err := walkInputTree(ctx, tree, digestFunction, extraDirs, openFile, now)
	if err != nil {
		return nil, fmt.Errorf("read input tree: %w", err)
	}
	return inodesToImage(inodes, imagePath, freeBytes, now)
}

// inodesToImage writes an image of the inodes to imagePath, and returns a
// Store that serves the image.
func inodesToImage(inodes inodeList, imagePath string, freeBytes int64, now uint32) (*Store, error) {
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
