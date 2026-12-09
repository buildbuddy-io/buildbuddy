//go:build linux && !android

// This file contains the inode type, as well as functions for reading a host
// directory tree or an input tree into a tree of inodes.

package vext4

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/buildbuddy-io/buildbuddy/server/cache/dirtools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
)

const (
	// DirectoryToImage always creates the root dir with 0755 perms, matching
	// mke2fs.
	rootDirPerms      = 0755
	lostAndFoundName  = "lost+found"
	lostAndFoundPerms = 0700
	// Matches the perms that the executor uses for workspace dirs on the host.
	inputTreeDirPerms = 0777
	// Directory entries store the name length in a single byte.
	maxNameLen = 255
	// Linux limits symlink targets to 4095 bytes (PATH_MAX minus the NUL).
	maxSymlinkTargetLen = 4095
	// Linux follows at most 40 symlinks when it resolves a path.
	maxSymlinksFollowed = 40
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
	// path is the path to a regular file, for error messages. It's a host
	// path for DirectoryToImage, and a path relative to the root of the input
	// tree for InputTreeToImage.
	path string
	// open opens the host file that holds the contents of a regular file.
	open func() (*os.File, error)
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

// treeBuilder collects the inodes of a tree, numbered in the order that they
// are added.
type treeBuilder struct {
	inodes inodeList
	// now is when image creation started. It's the atime, mtime and ctime of
	// the directories that DirectoryToImage adds, and of every inode in an
	// input tree.
	now uint32
	// root is the root directory.
	root *inode
}

// newTreeBuilder returns a treeBuilder for a tree that only has the root
// directory so far.
func newTreeBuilder(now, rootPerms uint32) *treeBuilder {
	b := &treeBuilder{
		inodes: make(inodeList, firstInode-1),
		now:    now,
	}
	b.root = b.newDir(rootPerms)
	b.root.num = rootIno
	b.root.parentNum = rootIno
	b.inodes[rootIno-1] = b.root
	return b
}

// newDir returns a new inode for an empty directory. root owns the directory,
// and the times are set to now.
func (b *treeBuilder) newDir(perms uint32) *inode {
	return &inode{
		kind:  kindDir,
		mode:  syscall.S_IFDIR | perms,
		links: 2, // "." and the entry in the parent directory
		atime: b.now,
		mtime: b.now,
		ctime: b.now,
	}
}

// appendInode gives the inode the next inode number and adds it to inodes.
func (b *treeBuilder) appendInode(in *inode) {
	in.num = uint32(len(b.inodes) + 1)
	b.inodes = append(b.inodes, in)
}

// addDir adds an empty directory with the given name to parent. See newDir
// for the owner and the times.
func (b *treeBuilder) addDir(parent *inode, name string, perms uint32) *inode {
	in := b.newDir(perms)
	in.parentNum = parent.num
	b.appendInode(in)
	parent.links++
	parent.children = append(parent.children, dirEntry{name: name, inode: in})
	return in
}

// ensureLostAndFound adds an empty lost+found directory to the root directory,
// as mke2fs does, unless the tree already has that directory.
func (b *treeBuilder) ensureLostAndFound() error {
	if existing := b.root.child(lostAndFoundName); existing != nil {
		if existing.kind != kindDir {
			return fmt.Errorf("%s is not a directory", lostAndFoundName)
		}
		return nil
	}
	b.addDir(b.root, lostAndFoundName, lostAndFoundPerms)
	return nil
}

// hardLinkKey identifies a host file, so that the paths that are hard links
// of the same file share an inode.
type hardLinkKey struct {
	dev uint64
	ino uint64
}

// dirWalker reads a host directory tree into inodes.
type dirWalker struct {
	*treeBuilder
	// hardLinks holds the inode of each host file that has several links.
	hardLinks map[hardLinkKey]*inode
}

// walkDir reads the directory tree at dir into inodes. now is the time that
// the image records for the directories that DirectoryToImage adds, which are
// the root directory and lost+found.
func walkDir(ctx context.Context, dir string, now uint32) (inodeList, error) {
	w := &dirWalker{
		treeBuilder: newTreeBuilder(now, rootDirPerms),
		hardLinks:   map[hardLinkKey]*inode{},
	}
	if err := w.readDir(ctx, w.root, dir); err != nil {
		return nil, err
	}
	if err := w.ensureLostAndFound(); err != nil {
		return nil, err
	}
	return w.inodes, nil
}

// readDir reads the entries of the host directory at path into in, and
// recurses into the subdirectories.
func (w *dirWalker) readDir(ctx context.Context, in *inode, path string) error {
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
func (w *dirWalker) addFile(st *syscall.Stat_t, path string) *inode {
	key := hardLinkKey{dev: uint64(st.Dev), ino: st.Ino}
	if st.Nlink > 1 {
		if in := w.hardLinks[key]; in != nil && in.links < linkMax {
			in.links++
			return in
		}
	}
	in := w.addInode(kindFile, st)
	in.size = st.Size
	in.path = path
	in.open = func() (*os.File, error) { return os.Open(path) }
	if st.Nlink > 1 {
		w.hardLinks[key] = in
	}
	return in
}

// addInode records a new inode with the next inode number and the attributes
// of the host file that st describes.
func (w *dirWalker) addInode(kind inodeKind, st *syscall.Stat_t) *inode {
	in := &inode{
		kind:  kind,
		mode:  st.Mode,
		uid:   st.Uid,
		gid:   st.Gid,
		links: 1,
		atime: timestamp(st.Atim.Sec),
		mtime: timestamp(st.Mtim.Sec),
		ctime: timestamp(st.Ctim.Sec),
	}
	w.appendInode(in)
	return in
}

// inputFileKey identifies the contents and the executable bit of a file in an
// input tree, so that the files that have both in common share an inode.
type inputFileKey struct {
	digestHash string
	executable bool
}

// inputTreeWalker converts an input tree to inodes.
type inputTreeWalker struct {
	*treeBuilder
	// dirs holds the directories in the input tree by digest.
	dirs map[digest.Key]*repb.Directory
	// digestFunction is the function that the client computed the digests in
	// the input tree with.
	digestFunction repb.DigestFunction_Value
	// openFile opens the host file for a file in the input tree.
	openFile OpenInputFileFunc
	// hardLinks holds the inode that the files with each key share.
	hardLinks map[inputFileKey]*inode
}

// walkInputTree converts the input tree to a list of inodes, and adds inodes
// for the directories in extraDirs that the tree doesn't have. now is the time
// that the image records for every inode.
func walkInputTree(ctx context.Context, tree *repb.Tree, digestFunction repb.DigestFunction_Value, extraDirs []string, openFile OpenInputFileFunc, now uint32) (inodeList, error) {
	// If the client didn't set a digest function, DirMapFromTree hashes the
	// directories with SHA-256. Validate the tree with SHA-256 too in that
	// case. Otherwise, validation would reject every file digest, and every
	// empty directory that the client left out of the tree.
	if digestFunction == repb.DigestFunction_UNKNOWN {
		digestFunction = repb.DigestFunction_SHA256
	}
	_, dirs, err := dirtools.DirMapFromTree(tree, digestFunction)
	if err != nil {
		return nil, fmt.Errorf("compute directory digests: %w", err)
	}
	if err := dirtools.ValidateTreeNames(tree.GetRoot(), dirs, digestFunction, false /*=caseInsensitive*/); err != nil {
		return nil, err
	}
	w := &inputTreeWalker{
		treeBuilder:    newTreeBuilder(now, inputTreeDirPerms),
		dirs:           dirs,
		digestFunction: digestFunction,
		openFile:       openFile,
		hardLinks:      map[inputFileKey]*inode{},
	}
	if err := w.readDir(ctx, w.root, "", tree.GetRoot()); err != nil {
		return nil, err
	}
	for _, dir := range extraDirs {
		if err := w.mkdirAll(dir); err != nil {
			return nil, err
		}
	}
	if err := w.ensureLostAndFound(); err != nil {
		return nil, err
	}
	return w.inodes, nil
}

// readDir adds an entry to in for each file, directory and symlink in dir,
// and calls itself for each of those directories to add what they contain.
// dirPath is the path to dir, relative to the root of the input tree.
func (w *inputTreeWalker) readDir(ctx context.Context, in *inode, dirPath string, dir *repb.Directory) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, f := range dir.GetFiles() {
		childPath := filepath.Join(dirPath, f.GetName())
		if err := validateName(f.GetName()); err != nil {
			return fmt.Errorf("%s: %w", childPath, err)
		}
		// Fail now if the digest is missing or malformed, instead of when the
		// guest reads the file.
		if err := digest.Validate(f.GetDigest(), w.digestFunction); err != nil {
			return fmt.Errorf("%s: %w", childPath, err)
		}
		child := w.addFile(childPath, f)
		in.children = append(in.children, dirEntry{name: f.GetName(), inode: child})
	}
	for _, d := range dir.GetDirectories() {
		childPath := filepath.Join(dirPath, d.GetName())
		if err := validateName(d.GetName()); err != nil {
			return fmt.Errorf("%s: %w", childPath, err)
		}
		child := w.addDir(in, d.GetName(), inputTreeDirPerms)
		// Clients can leave empty directories out of the tree. If the client
		// left this directory out, pass nil to readDir, which then adds
		// nothing to child. ValidateTreeNames already returned an error if
		// the client left out a directory that has entries.
		if err := w.readDir(ctx, child, childPath, w.dirs[digest.NewKey(d.GetDigest())]); err != nil {
			return err
		}
	}
	for _, s := range dir.GetSymlinks() {
		childPath := filepath.Join(dirPath, s.GetName())
		if err := validateName(s.GetName()); err != nil {
			return fmt.Errorf("%s: %w", childPath, err)
		}
		target := s.GetTarget()
		if target == "" {
			// Bazel can send the target "." as an empty string, which Linux
			// doesn't allow as a target. Use "." instead, like the executor
			// does when it creates the symlink in a workspace on the host.
			target = "."
		}
		if len(target) > maxSymlinkTargetLen {
			return fmt.Errorf("%s: symlink target is longer than %d bytes", childPath, maxSymlinkTargetLen)
		}
		if strings.ContainsRune(target, 0) {
			return fmt.Errorf("%s: symlink target contains a NUL byte", childPath)
		}
		child := w.addInode(kindSymlink, syscall.S_IFLNK|0777)
		child.size = int64(len(target))
		child.target = target
		in.children = append(in.children, dirEntry{name: s.GetName(), inode: child})
	}
	return nil
}

// addFile adds an inode for the file at path, which is relative to the root
// of the input tree. If an earlier file has the same digest and the same
// executable bit, addFile adds a link to the inode of that file instead.
// Either way, it returns the inode, and the caller adds the directory entry.
//
// When the executor downloads an input tree to a directory, it hard-links
// each non-empty file from the file cache, so files with the same digest and
// the same executable bit share an inode. It writes each empty file
// separately. addFile shares inodes in the same way, so that actions see the
// same link counts. Once an inode has as many links as ext4 allows, addFile
// adds another inode for the next file with that digest.
func (w *inputTreeWalker) addFile(path string, f *repb.FileNode) *inode {
	key := inputFileKey{digestHash: f.GetDigest().GetHash(), executable: f.GetIsExecutable()}
	size := f.GetDigest().GetSizeBytes()
	if size > 0 {
		if in := w.hardLinks[key]; in != nil && in.links < linkMax {
			in.links++
			return in
		}
	}
	mode := uint32(syscall.S_IFREG | 0644)
	if f.GetIsExecutable() {
		mode |= 0111
	}
	in := w.addInode(kindFile, mode)
	in.size = size
	in.path = path
	// The Store keeps open for as long as it serves the image. Copy openFile
	// to a local, so that open doesn't keep w in memory too. w has every
	// inode and directory of the tree.
	openFile := w.openFile
	in.open = func() (*os.File, error) { return openFile(path, f) }
	if size > 0 {
		w.hardLinks[key] = in
	}
	return in
}

// mkdirAll adds the directory at dirPath to the tree, along with any parent
// directories that the tree doesn't have yet. dirPath is a slash-separated
// path relative to the root directory.
//
// If a component of the path is a symlink in the tree, mkdirAll follows the
// symlink and adds the directories where the symlink points. The guest
// resolves the path in the same way, and so does the executor when it creates
// output directories in a workspace on the host. It's an error if a symlink
// points outside the tree, or if the path takes more than maxSymlinksFollowed
// symlinks to resolve, as a symlink loop does.
func (w *inputTreeWalker) mkdirAll(dirPath string) error {
	cleanPath := filepath.Clean(dirPath)
	if cleanPath == "." {
		return nil
	}
	if filepath.IsAbs(cleanPath) || cleanPath == ".." || strings.HasPrefix(cleanPath, "../") {
		return fmt.Errorf("directory %q is outside the tree", dirPath)
	}
	in := w.root
	// names holds the path components that are left to visit. Following a
	// symlink puts the components of the target at the front.
	names := strings.Split(cleanPath, "/")
	symlinksFollowed := 0
	for len(names) > 0 {
		name := names[0]
		names = names[1:]
		// cleanPath has none of these components, but a symlink target can.
		switch name {
		case "", ".":
			continue
		case "..":
			if in == w.root {
				return fmt.Errorf("directory %q: a symlink points outside the tree", dirPath)
			}
			in = w.inodes[in.parentNum-1]
			continue
		}
		child := in.child(name)
		if child == nil {
			if err := validateName(name); err != nil {
				return fmt.Errorf("directory %q: %w", dirPath, err)
			}
			in = w.addDir(in, name, inputTreeDirPerms)
			continue
		}
		switch child.kind {
		case kindDir:
			in = child
		case kindSymlink:
			if filepath.IsAbs(child.target) {
				return fmt.Errorf("directory %q: a symlink points outside the tree", dirPath)
			}
			symlinksFollowed++
			if symlinksFollowed > maxSymlinksFollowed {
				return fmt.Errorf("directory %q: too many levels of symbolic links", dirPath)
			}
			names = append(strings.Split(child.target, "/"), names...)
		default:
			return fmt.Errorf("directory %q: %s is not a directory", dirPath, name)
		}
	}
	return nil
}

// addInode records a new inode with the next inode number for a file or a
// symlink in the input tree. root owns the inode, and the times are set to
// now.
func (w *inputTreeWalker) addInode(kind inodeKind, mode uint32) *inode {
	in := &inode{
		kind:  kind,
		mode:  mode,
		links: 1,
		atime: w.now,
		mtime: w.now,
		ctime: w.now,
	}
	w.appendInode(in)
	return in
}

// timestamp returns the on-disk form of a time in seconds since 1970. An
// inode holds each time as a signed 32-bit number of seconds, so times
// outside that range are clamped to it, as mke2fs -d does.
func timestamp(sec int64) uint32 {
	return uint32(int32(min(max(sec, math.MinInt32), math.MaxInt32)))
}

// validateName returns an error if the name is too long for a directory entry
// or contains a NUL byte. Names from a host directory don't need this check,
// because host filesystems already disallow such names. The callers have
// already checked that the name is a single path component.
func validateName(name string) error {
	if len(name) > maxNameLen {
		return fmt.Errorf("name is longer than %d bytes", maxNameLen)
	}
	if strings.ContainsRune(name, 0) {
		return errors.New("name contains a NUL byte")
	}
	return nil
}
