//go:build linux && !android

// This file contains the inode type, as well as functions for reading a host
// directory tree into a tree of inodes.

package vext4

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"syscall"
)

const (
	// The root dir is always created with 0755 perms, matching mke2fs.
	rootDirPerms      = 0755
	lostAndFoundName  = "lost+found"
	lostAndFoundPerms = 0700
)

type inodeKind uint8

const (
	kindFile inodeKind = iota
	kindDir
	kindSymlink
)

// inode is a file, directory or symlink of the tree. It holds the on-disk
// attributes, the entries of a directory or the target of a symlink, the
// host file that the contents of a regular file come from, and, once layout
// has run, the blocks that layout gave the inode.
type inode struct {
	kind inodeKind
	num  uint32
	// parentNum is the parent of a directory, for the ".." entry.
	parentNum uint32
	mode      uint32
	uid       uint32
	gid       uint32
	// size is the length of a file or of a symlink target. The size of a
	// directory follows from its entries. See sizeBytes.
	size int64
	// links is the number of directory entries that refer to the inode. For
	// a directory, that includes the "." entry and the ".." entry of each
	// subdirectory.
	links               uint32
	atime, mtime, ctime uint32
	// hostPath is the path of the host file that holds the contents of a
	// regular file.
	hostPath string
	// children are the entries of a directory, in the order that they are
	// written.
	children []dirEntry
	// target is the target of a symlink.
	target string

	// extents are the blocks that hold the data of the inode, which layout
	// assigns.
	extents []extent
	// extentLeafBlocks are the blocks that layout assigns to hold the
	// extents, when the inode has more extents than fit in the inode.
	extentLeafBlocks []uint64
}

// dataBlocks returns the number of blocks that the extents of the inode
// cover. For a file, that is the size in blocks. For a directory, it is the
// number of blocks that the entries take. For a symlink, it is a block if
// the target does not fit in the inode.
func (in *inode) dataBlocks() uint64 {
	switch in.kind {
	case kindFile:
		return divCeil(uint64(in.size), blockSize)
	case kindDir:
		return dirBlockCount(in.children)
	default:
		if in.isFastSymlink() {
			return 0
		}
		return 1
	}
}

// sizeBytes returns the i_size of the inode.
func (in *inode) sizeBytes() int64 {
	if in.kind == kindDir {
		return int64(in.dataBlocks()) * blockSize
	}
	return in.size
}

// isFastSymlink returns whether the inode is a symlink with a target that is
// stored in the inode instead of in a block.
func (in *inode) isFastSymlink() bool {
	return in.kind == kindSymlink && len(in.target) < iBlockSize
}

// fileType returns the type of the inode as a directory entry records it.
func (in *inode) fileType() uint8 {
	switch in.kind {
	case kindDir:
		return ftDir
	case kindSymlink:
		return ftSymlink
	default:
		return ftRegFile
	}
}

// child returns the inode of the entry with the given name in the directory,
// or nil.
func (in *inode) child(name string) *inode {
	for _, e := range in.children {
		if e.name == name {
			return e.inode
		}
	}
	return nil
}

type dirEntry struct {
	name  string
	inode *inode
}

// inodeList holds the inodes of a tree by inode number minus one. The
// entries of the reserved inodes other than the root directory are nil. ext4
// counts the reserved inodes as in use, so the length of the list is the
// number of inodes in use.
type inodeList []*inode

// hardLinkKey identifies a host file, so that the paths that are hard links
// of the same file share an inode.
type hardLinkKey struct {
	dev uint64
	ino uint64
}

// treeWalker collects the inodes of a directory tree, numbering them in the
// order that it visits them.
type treeWalker struct {
	inodes inodeList
	// now is the time of the directories that DirectoryToImage adds to the
	// tree.
	now uint32
	// hardLinks holds the inode of each host file that has several links.
	hardLinks map[hardLinkKey]*inode
}

// walkDir reads the directory tree at dir into inodes. now is the time that
// the image records for the directories that DirectoryToImage adds, which are
// the root directory and lost+found.
func walkDir(ctx context.Context, dir string, now uint32) (inodeList, error) {
	w := &treeWalker{
		inodes:    make(inodeList, firstInode-1),
		now:       now,
		hardLinks: map[hardLinkKey]*inode{},
	}
	root := w.newDir(rootDirPerms)
	root.num = rootIno
	root.parentNum = rootIno
	w.inodes[rootIno-1] = root
	if err := w.readDir(ctx, root, dir); err != nil {
		return nil, err
	}
	if err := w.addLostAndFound(root); err != nil {
		return nil, err
	}
	return w.inodes, nil
}

// newDir returns the inode of an empty directory that DirectoryToImage adds
// to the image. root owns the directory, and the times of the directory are
// the time that DirectoryToImage started.
func (w *treeWalker) newDir(perms uint32) *inode {
	return &inode{
		kind:  kindDir,
		mode:  syscall.S_IFDIR | perms,
		links: 2,
		atime: w.now,
		mtime: w.now,
		ctime: w.now,
	}
}

// readDir reads the entries of the host directory at path into in, and
// recurses into the subdirectories.
func (w *treeWalker) readDir(ctx context.Context, in *inode, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return fmt.Errorf("read directory: %w", err)
	}
	in.links = 2
	for _, e := range entries {
		childPath := filepath.Join(path, e.Name())
		info, err := e.Info()
		if err != nil {
			return fmt.Errorf("stat entry: %w", err)
		}
		st := info.Sys().(*syscall.Stat_t)
		var child *inode
		switch st.Mode & syscall.S_IFMT {
		case syscall.S_IFDIR:
			child = w.addInode(kindDir, st)
			child.parentNum = in.num
			in.links++
			if err := w.readDir(ctx, child, childPath); err != nil {
				return err
			}
		case syscall.S_IFREG:
			child = w.addFile(st, childPath)
		case syscall.S_IFLNK:
			// Linux limits a symlink target to 4095 bytes, so the target
			// always fits in a block.
			target, err := os.Readlink(childPath)
			if err != nil {
				return fmt.Errorf("read symlink: %w", err)
			}
			child = w.addInode(kindSymlink, st)
			child.size = int64(len(target))
			child.target = target
		default:
			return fmt.Errorf("%s: unsupported file type %#o", childPath, st.Mode&syscall.S_IFMT)
		}
		in.children = append(in.children, dirEntry{name: e.Name(), inode: child})
	}
	return nil
}

// addFile returns the inode for the regular file at path. Paths that are
// hard links of the same host file share an inode, as they do with mke2fs,
// until the inode has as many links as ext4 allows. The paths after that
// get another inode.
func (w *treeWalker) addFile(st *syscall.Stat_t, path string) *inode {
	key := hardLinkKey{dev: uint64(st.Dev), ino: st.Ino}
	if st.Nlink > 1 {
		if in := w.hardLinks[key]; in != nil && in.links < linkMax {
			in.links++
			return in
		}
	}
	in := w.addInode(kindFile, st)
	in.size = st.Size
	in.hostPath = path
	if st.Nlink > 1 {
		w.hardLinks[key] = in
	}
	return in
}

// addLostAndFound adds an empty lost+found directory to the root directory,
// as mke2fs does, unless the tree has that directory.
func (w *treeWalker) addLostAndFound(root *inode) error {
	if existing := root.child(lostAndFoundName); existing != nil {
		if existing.kind != kindDir {
			return fmt.Errorf("%s is not a directory", lostAndFoundName)
		}
		return nil
	}
	lostAndFound := w.newDir(lostAndFoundPerms)
	lostAndFound.num = uint32(len(w.inodes) + 1)
	lostAndFound.parentNum = root.num
	w.inodes = append(w.inodes, lostAndFound)
	root.links++
	root.children = append(root.children, dirEntry{name: lostAndFoundName, inode: lostAndFound})
	return nil
}

// addInode records a new inode with the next inode number and the attributes
// of the host file that st describes.
func (w *treeWalker) addInode(kind inodeKind, st *syscall.Stat_t) *inode {
	in := &inode{
		kind:  kind,
		num:   uint32(len(w.inodes) + 1),
		mode:  st.Mode,
		uid:   st.Uid,
		gid:   st.Gid,
		links: 1,
		atime: timestamp(st.Atim.Sec),
		mtime: timestamp(st.Mtim.Sec),
		ctime: timestamp(st.Ctim.Sec),
	}
	w.inodes = append(w.inodes, in)
	return in
}

// timestamp returns the on-disk form of a time in seconds since 1970. An
// inode holds each time as a signed 32-bit number of seconds, so times
// outside that range are clamped to it, as mke2fs -d does.
func timestamp(sec int64) uint32 {
	return uint32(int32(min(max(sec, math.MinInt32), math.MaxInt32)))
}
