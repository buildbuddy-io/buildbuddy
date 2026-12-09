//go:build linux && !android

package vext4_test

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/vbd"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ext4"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/vext4"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
)

const (
	blockSize = 4096
	// blockGroupBytes is the size of a block group. An image is a whole number
	// of block groups.
	blockGroupBytes = blockSize * 8 * blockSize
	// maxExtentBlocks is the largest number of blocks in an extent.
	maxExtentBlocks = 32768

	e2fsckPath   = "/sbin/e2fsck"
	debugfsPath  = "/sbin/debugfs"
	dumpe2fsPath = "/sbin/dumpe2fs"

	// Use mount tools to simplify loop device setup.
	mountPath  = "/bin/mount"
	umountPath = "/bin/umount"
)

// Regexes for parsing a subset of debugfs' inode description. Example lines:
//
//	Inode: 13   Type: regular    Mode:  04751   Flags: 0x80000
//	User:  1000   Group:  1000   Project:     0   Size: 5
//	Links: 2   Blockcount: 8
//	 ctime: 0x6b0520db:00000000 -- Tue Nov 24 05:30:03 2026
var (
	statInodeLine = regexp.MustCompile(`(?m)^Inode: (\d+)\s+Type: (\S+)\s+Mode:\s+(\d+)\s+Flags: (\S+)`)
	statOwnerLine = regexp.MustCompile(`(?m)^User:\s+(-?\d+)\s+Group:\s+(-?\d+)\s.*Size: (\d+)`)
	statLinksLine = regexp.MustCompile(`(?m)^Links: (\d+)`)
	statTimeLine  = regexp.MustCompile(`(?m)^\s*([acm])time: (\S+)`)
)

func TestDirectoryToImage_WriteRandomTree_OutputMatchesMke2fs(t *testing.T) {
	for _, tc := range []struct {
		name            string
		seed            uint64
		freeBytes       int64
		wantBlockGroups int64
	}{
		{name: "SingleBlockGroupSeed1", seed: 1, freeBytes: 1 << 20, wantBlockGroups: 1},
		{name: "SingleBlockGroupSeed2", seed: 2, freeBytes: 1 << 20, wantBlockGroups: 1},
		{name: "MultipleBlockGroupsSeed3", seed: 3, freeBytes: blockGroupBytes, wantBlockGroups: 2},
		{name: "MultipleBlockGroupsSeed4", seed: 4, freeBytes: blockGroupBytes, wantBlockGroups: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := tmpfsTempDir(t)
			src := testfs.MakeDirAll(t, root, "src")
			rng := rand.New(rand.NewPCG(tc.seed, 0))
			paths := writeRandomTree(t, rng, src)
			wantAccessTimes := accessTimes(t, src, paths)
			imagePath := filepath.Join(root, "image.ext4")

			store, err := vext4.DirectoryToImage(t.Context(), src, imagePath, tc.freeBytes)
			require.NoError(t, err)
			devicePath := mountVBD(t, store)
			info, err := os.Stat(imagePath)
			require.NoError(t, err)
			require.Equal(t, tc.wantBlockGroups*blockGroupBytes, info.Size())
			freeBlocks := dumpe2fsValue(t, devicePath, "Free blocks:")
			require.GreaterOrEqual(t, freeBlocks*blockSize, tc.freeBytes)
			image := requireMatchesMke2fs(t, src, devicePath)
			gotAccessTimes := map[string]string{}
			for _, e := range image {
				if _, ok := wantAccessTimes[e.path]; ok {
					gotAccessTimes[e.path] = e.atime
				}
			}
			require.Equal(t, wantAccessTimes, gotAccessTimes)
		})
	}
}

func TestDirectoryToImage_EdgeCases(t *testing.T) {
	for _, tc := range []struct {
		name      string
		treeSetup func(t *testing.T, src string)
		freeBytes int64
		wantErr   string
	}{
		{
			name:      "EmptyTree",
			treeSetup: func(t *testing.T, src string) {},
			freeBytes: 0,
			wantErr:   "",
		},
		{
			name: "PreExistingLostAndFound",
			treeSetup: func(t *testing.T, src string) {
				testfs.WriteAllFileContents(t, src, map[string]string{
					"lost+found/recovered": "data",
					"other":                "other data",
				})
				err := os.Chmod(filepath.Join(src, "lost+found"), 0711)
				require.NoError(t, err)
			},
			freeBytes: 0,
			wantErr:   "",
		},
		{
			name: "LostAndFoundIsFile",
			treeSetup: func(t *testing.T, src string) {
				testfs.WriteAllFileContents(t, src, map[string]string{"lost+found": "data"})
			},
			freeBytes: 0,
			wantErr:   "lost+found is not a directory",
		},
		{
			name: "NamedPipe",
			treeSetup: func(t *testing.T, src string) {
				err := syscall.Mkfifo(filepath.Join(src, "pipe"), 0644)
				require.NoError(t, err)
			},
			freeBytes: 0,
			wantErr:   "unsupported file type",
		},
		{
			name: "FileNeedsTooManyExtents",
			treeSetup: func(t *testing.T, src string) {
				// Inodes refer to at most 4 extent leaf blocks of 340 extents
				// each. The file is sparse, so that it takes no space on disk.
				const size = (4*340 + 1) * maxExtentBlocks * blockSize
				file, err := os.Create(filepath.Join(src, "huge"))
				require.NoError(t, err)
				defer file.Close()
				err = file.Truncate(size)
				require.NoError(t, err)
			},
			freeBytes: 0,
			wantErr:   "needs more extents than an image can hold",
		},
		{
			name:      "NegativeFreeBytes",
			treeSetup: func(t *testing.T, src string) {},
			freeBytes: -1,
			wantErr:   "negative freeBytes",
		},
		{
			name:      "ImageExceedsSizeLimit",
			treeSetup: func(t *testing.T, src string) {},
			// The block numbers of an image are 32 bits, so an image has
			// fewer than 2^32 blocks, which is 16 TiB.
			freeBytes: 1 << 44,
			wantErr:   "exceeds the 16 TiB limit",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := tmpfsTempDir(t)
			src := testfs.MakeDirAll(t, root, "src")
			tc.treeSetup(t, src)
			imagePath := filepath.Join(root, "image.ext4")

			store, err := vext4.DirectoryToImage(t.Context(), src, imagePath, tc.freeBytes)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.NoFileExists(t, imagePath)
				return
			}
			require.NoError(t, err)
			devicePath := mountVBD(t, store)
			requireMatchesMke2fs(t, src, devicePath)
		})
	}
}

func TestDirectoryToImage_ImageExists_Fails(t *testing.T) {
	root := tmpfsTempDir(t)
	src := testfs.MakeDirAll(t, root, "src")
	imagePath := testfs.WriteFile(t, root, "image.ext4", "existing image")

	_, err := vext4.DirectoryToImage(t.Context(), src, imagePath, 0)
	require.ErrorIs(t, err, fs.ErrExist)
	content := testfs.ReadFileAsString(t, root, "image.ext4")
	require.Equal(t, "existing image", content)
}

func TestDirectoryToImage_LargeFile_WritesExtentLeafBlocks(t *testing.T) {
	root := tmpfsTempDir(t)
	src := testfs.MakeDirAll(t, root, "src")
	// An inode holds 4 extents, and an extent leaf block holds 340. This
	// file needs more than 340 extents of the maximum length, so the inode
	// has to refer to 2 extent leaf blocks. The file is sparse, so that
	// neither the file nor the image takes much space on disk.
	const size = 345*maxExtentBlocks*blockSize + 100
	file, err := os.Create(filepath.Join(src, "large"))
	require.NoError(t, err)
	defer file.Close()
	err = file.Truncate(size)
	require.NoError(t, err)
	// Write to the first two blocks, to the last block, and to blocks spread
	// over the rest of the file.
	logicalBlocks := []int64{1, size / blockSize}
	for logical := int64(0); logical < size/blockSize; logical += 250_007 {
		logicalBlocks = append(logicalBlocks, logical)
	}
	for _, logical := range logicalBlocks {
		_, err := file.WriteAt(fmt.Appendf(nil, "block %d", logical), logical*blockSize)
		require.NoError(t, err)
	}
	imagePath := filepath.Join(root, "image.ext4")

	store, err := vext4.DirectoryToImage(t.Context(), src, imagePath, 0)
	require.NoError(t, err)
	devicePath := mountVBD(t, store)
	fsck(t, devicePath)
	// debugfs labels an extent leaf block as ETB, for "extent tree block".
	stat := debugfs(t, devicePath, "-R", "stat /large")
	leafBlocks := strings.Count(stat, "(ETB0)")
	require.Equal(t, 2, leafBlocks)
	// Have debugfs print the image block of each of the blocks written above,
	// with a script that holds a bmap request per block. debugfs repeats each
	// request in front of what it prints for the request.
	var script strings.Builder
	for _, logical := range logicalBlocks {
		fmt.Fprintf(&script, "bmap /large %d\n", logical)
	}
	scriptPath := testfs.WriteFile(t, root, "script", script.String())
	bmaps := strings.Split(debugfs(t, devicePath, "-f", scriptPath), "debugfs: bmap ")[1:]
	require.Len(t, bmaps, len(logicalBlocks))
	device, err := os.Open(devicePath)
	require.NoError(t, err)
	defer device.Close()
	for i, logical := range logicalBlocks {
		// The last block of the file is only partly filled. The rest of it
		// reads as zeros.
		want := make([]byte, blockSize)
		_, err := file.ReadAt(want[:min(blockSize, size-logical*blockSize)], logical*blockSize)
		require.NoError(t, err)
		_, physicalBlock, _ := strings.Cut(bmaps[i], "\n")
		physical, err := strconv.ParseInt(strings.TrimSpace(physicalBlock), 10, 64)
		require.NoError(t, err)
		got := make([]byte, blockSize)
		_, err = device.ReadAt(got, physical*blockSize)
		require.NoError(t, err)
		require.Equal(t, want, got, "logical block %d", logical)
	}
}

func TestDirectoryToImage_InodesExceedBlockGroup_AddsBlockGroup(t *testing.T) {
	root := tmpfsTempDir(t)
	src := testfs.MakeDirAll(t, root, "src")
	// A block group holds at most 32768 inodes, and DirectoryToImage adds a
	// quarter of the inodes of the tree as spare inodes, so the inodes of this
	// tree need two block groups.
	const files = 26_300
	for i := range files {
		err := os.WriteFile(filepath.Join(src, fmt.Sprintf("file-%05d", i)), nil, 0644)
		require.NoError(t, err)
	}
	imagePath := filepath.Join(root, "image.ext4")

	store, err := vext4.DirectoryToImage(t.Context(), src, imagePath, 0)
	require.NoError(t, err)
	devicePath := mountVBD(t, store)
	info, err := os.Stat(imagePath)
	require.NoError(t, err)
	require.Equal(t, int64(2*blockGroupBytes), info.Size())
	fsck(t, devicePath)
	inodes := dumpe2fsValue(t, devicePath, "Inode count:")
	require.Greater(t, inodes, int64(files))
	// debugfs prints an entry as /inode/mode/uid/gid/name/size/.
	listing := debugfs(t, devicePath, "-R", "ls -p /")
	gotFiles := strings.Count(listing, "/file-")
	require.Equal(t, files, gotFiles)
}

func TestDirectoryToImage_FreeBytesAlmostFillBlockGroup_AddsBlockGroupForKernelReserve(t *testing.T) {
	root := tmpfsTempDir(t)
	src := testfs.MakeDirAll(t, root, "src")
	imagePath := filepath.Join(root, "image.ext4")
	// With a single block group, the image of an empty tree has 32250 free
	// blocks. That covers freeBlocks, but not the blocks that the kernel
	// reserves as well, so the image needs a second block group.
	const freeBlocks = 32_000

	store, err := vext4.DirectoryToImage(t.Context(), src, imagePath, freeBlocks*blockSize)
	require.NoError(t, err)
	devicePath := mountVBD(t, store)
	info, err := os.Stat(imagePath)
	require.NoError(t, err)
	require.Equal(t, int64(2*blockGroupBytes), info.Size())
	fsck(t, devicePath)
	// The kernel reserves 2% of the blocks of an image, up to 4096 blocks,
	// and files cannot take them (see ext4_set_resv_clusters in the kernel).
	totalBlocks := dumpe2fsValue(t, devicePath, "Block count:")
	reservedBlocks := min(totalBlocks/50, 4096)
	usableBlocks := dumpe2fsValue(t, devicePath, "Free blocks:") - reservedBlocks
	require.GreaterOrEqual(t, usableBlocks, int64(freeBlocks))
}

func TestDirectoryToImage_HardLinksExceedLimit_CopiesFile(t *testing.T) {
	root := tmpfsTempDir(t)
	src := testfs.MakeDirAll(t, root, "src")
	first := testfs.WriteFile(t, src, "link-00000", "data")
	// ext4 allows at most 65000 hard links per inode.
	const links = 65_001
	for i := 1; i < links; i++ {
		err := os.Link(first, filepath.Join(src, fmt.Sprintf("link-%05d", i)))
		if errors.Is(err, syscall.EMLINK) {
			t.Skipf("the filesystem of the test directory allows only %d links to a file", i)
		}
		require.NoError(t, err)
	}
	imagePath := filepath.Join(root, "image.ext4")

	store, err := vext4.DirectoryToImage(t.Context(), src, imagePath, 0)
	require.NoError(t, err)
	devicePath := mountVBD(t, store)
	fsck(t, devicePath)
	firstStat := debugfs(t, devicePath, "-R", "stat /link-00000")
	require.Contains(t, firstStat, "Links: 65000 ")
	lastStat := debugfs(t, devicePath, "-R", "stat /link-65000")
	require.Contains(t, lastStat, "Links: 1 ")
	lastContent := debugfs(t, devicePath, "-R", "cat /link-65000")
	require.Equal(t, "data", lastContent)
}

func TestDirectoryToImage_TreeWithFileData_ImageFileHasOnlyMetadata(t *testing.T) {
	root := tmpfsTempDir(t)
	src := testfs.MakeDirAll(t, root, "src")
	content := randomBytes(rand.New(rand.NewPCG(5, 0)), 2<<20)
	testfs.WriteFile(t, src, "file", string(content))
	imagePath := filepath.Join(root, "image.ext4")

	store, err := vext4.DirectoryToImage(t.Context(), src, imagePath, 0)
	require.NoError(t, err)
	devicePath := mountVBD(t, store)
	// The metadata for this image should be significantly less than 1 MiB, and
	// we should only write metadata to disk. So, the total size on disk should
	// be less than 1 MiB. The 2 MiB of file data should not be materialized.
	st := &syscall.Stat_t{}
	err = syscall.Stat(imagePath, st)
	require.NoError(t, err)
	imageBytesOnDisk := st.Blocks * 512
	require.Less(t, imageBytesOnDisk, int64(1<<20))
	gotContent := debugfs(t, devicePath, "-R", "cat /file")
	require.True(t, string(content) == gotContent, "content of /file differs")
}

func TestInputTreeToImage_RandomTree_MountedImageMatchesTree(t *testing.T) {
	for _, tc := range []struct {
		name string
		seed uint64
	}{
		{name: "Seed1", seed: 1},
		{name: "Seed2", seed: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := tmpfsTempDir(t)
			fileCache := &fakeFileCache{t: t, dir: testfs.MakeDirAll(t, root, "filecache")}
			tree, want := randomInputTree(t, rand.New(rand.NewPCG(tc.seed, 0)), fileCache)
			imagePath := filepath.Join(root, "image.ext4")

			store, err := vext4.InputTreeToImage(t.Context(), tree, repb.DigestFunction_SHA256, nil /*=extraDirs*/, fileCache.open, imagePath, 1<<20)
			require.NoError(t, err)
			devicePath := mountVBD(t, store)
			fsck(t, devicePath)
			mountPoint, _ := mountExt4(t, devicePath)
			got := readTree(t, mountPoint)
			// InputTreeToImage adds lost+found.
			delete(got, "lost+found")
			require.Equal(t, want, got)
		})
	}
}

func TestInputTreeToImage_EdgeCases(t *testing.T) {
	emptyDigest := &repb.Digest{Hash: digest.EmptySha256}
	dir := treeEntry{mode: syscall.S_IFDIR | 0777}
	for _, tc := range []struct {
		name           string
		root           *repb.Directory
		digestFunction repb.DigestFunction_Value
		extraDirs      []string
		freeBytes      int64
		// want is what the mounted image should have at each path.
		want    map[string]treeEntry
		wantErr string
	}{
		{
			name:           "EmptyTree",
			root:           &repb.Directory{},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           map[string]treeEntry{},
			wantErr:        "",
		},
		{
			name: "EmptyDirectoryNotInTree",
			// The tree has no Directory message for this digest.
			root:           &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "empty", Digest: emptyDigest}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           map[string]treeEntry{"empty": dir},
			wantErr:        "",
		},
		{
			name:           "EmptySymlinkTarget",
			root:           &repb.Directory{Symlinks: []*repb.SymlinkNode{{Name: "link", Target: ""}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           map[string]treeEntry{"link": {mode: syscall.S_IFLNK | 0777, target: "."}},
			wantErr:        "",
		},
		{
			name:           "ExtraDirsNotInTree",
			root:           &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "in", Digest: emptyDigest}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      []string{"in", "in/out", "out/nested", "."},
			freeBytes:      0,
			want:           map[string]treeEntry{"in": dir, "in/out": dir, "out": dir, "out/nested": dir},
			wantErr:        "",
		},
		{
			name: "DigestFunctionNotSet",
			// The digests are SHA-256 digests.
			root:           &repb.Directory{Files: []*repb.FileNode{{Name: "file", Digest: emptyDigest}}, Directories: []*repb.DirectoryNode{{Name: "empty", Digest: emptyDigest}}},
			digestFunction: repb.DigestFunction_UNKNOWN,
			extraDirs:      nil,
			freeBytes:      0,
			want:           map[string]treeEntry{"file": {mode: syscall.S_IFREG | 0644, links: 1, size: 0, sha256: digest.EmptySha256}, "empty": dir},
			wantErr:        "",
		},
		{
			name:           "ExtraDirOutsideTree",
			root:           &repb.Directory{},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      []string{"../out"},
			freeBytes:      0,
			want:           nil,
			wantErr:        "is outside the tree",
		},
		{
			name:           "ExtraDirPathHasFile",
			root:           &repb.Directory{Files: []*repb.FileNode{{Name: "file", Digest: emptyDigest}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      []string{"file/out"},
			freeBytes:      0,
			want:           nil,
			wantErr:        "file is not a directory",
		},
		{
			name:           "ExtraDirUnderSymlink",
			root:           &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "real", Digest: emptyDigest}}, Symlinks: []*repb.SymlinkNode{{Name: "link", Target: "real"}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      []string{"link/out"},
			freeBytes:      0,
			want:           map[string]treeEntry{"real": dir, "real/out": dir, "link": {mode: syscall.S_IFLNK | 0777, target: "real"}},
			wantErr:        "",
		},
		{
			name: "ExtraDirUnderSymlinkChain",
			// link2 points to a directory that the tree doesn't have, through
			// the parent of a directory that the tree does have.
			root: &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "real", Digest: emptyDigest}}, Symlinks: []*repb.SymlinkNode{
				{Name: "link1", Target: "link2"},
				{Name: "link2", Target: "real/../other"},
			}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      []string{"link1/out"},
			freeBytes:      0,
			want: map[string]treeEntry{
				"real":      dir,
				"other":     dir,
				"other/out": dir,
				"link1":     {mode: syscall.S_IFLNK | 0777, target: "link2"},
				"link2":     {mode: syscall.S_IFLNK | 0777, target: "real/../other"},
			},
			wantErr: "",
		},
		{
			name:           "ExtraDirUnderSymlinkToParentOfRoot",
			root:           &repb.Directory{Symlinks: []*repb.SymlinkNode{{Name: "link", Target: "../outside"}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      []string{"link/out"},
			freeBytes:      0,
			want:           nil,
			wantErr:        "a symlink points outside the tree",
		},
		{
			name:           "ExtraDirUnderSymlinkWithAbsoluteTarget",
			root:           &repb.Directory{Symlinks: []*repb.SymlinkNode{{Name: "link", Target: "/tmp"}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      []string{"link/out"},
			freeBytes:      0,
			want:           nil,
			wantErr:        "symlink link points outside the tree",
		},
		{
			name:           "ExtraDirUnderSymlinkLoop",
			root:           &repb.Directory{Symlinks: []*repb.SymlinkNode{{Name: "link", Target: "link"}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      []string{"link/out"},
			freeBytes:      0,
			want:           nil,
			wantErr:        "too many levels of symbolic links",
		},
		{
			name:           "NameExceedsLimit",
			root:           &repb.Directory{Files: []*repb.FileNode{{Name: strings.Repeat("n", 256), Digest: emptyDigest}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           nil,
			wantErr:        "name is longer than 255 bytes",
		},
		{
			name:           "NameContainsNUL",
			root:           &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "a\x00b", Digest: emptyDigest}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           nil,
			wantErr:        "name contains a NUL byte",
		},
		{
			name:           "NegativeFileSize",
			root:           &repb.Directory{Files: []*repb.FileNode{{Name: "file", Digest: &repb.Digest{Hash: digest.EmptySha256, SizeBytes: -1}}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           nil,
			wantErr:        "Invalid (negative) digest size",
		},
		{
			name:           "FileDigestMissing",
			root:           &repb.Directory{Files: []*repb.FileNode{{Name: "file", Digest: nil}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           nil,
			wantErr:        "Invalid (nil) Digest",
		},
		{
			name:           "FileHashHasWrongLength",
			root:           &repb.Directory{Files: []*repb.FileNode{{Name: "file", Digest: &repb.Digest{Hash: "abc123", SizeBytes: 1}}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           nil,
			wantErr:        "Invalid length hash",
		},
		{
			name:           "FileHashIsNotHex",
			root:           &repb.Directory{Files: []*repb.FileNode{{Name: "file", Digest: &repb.Digest{Hash: "../" + strings.Repeat("a", 61), SizeBytes: 1}}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           nil,
			wantErr:        "Hash isn't all lower case hex characters",
		},
		{
			name:           "SymlinkTargetExceedsLimit",
			root:           &repb.Directory{Symlinks: []*repb.SymlinkNode{{Name: "link", Target: strings.Repeat("t", 4096)}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           nil,
			wantErr:        "symlink target is longer than 4095 bytes",
		},
		{
			name:           "SymlinkTargetContainsNUL",
			root:           &repb.Directory{Symlinks: []*repb.SymlinkNode{{Name: "link", Target: "a\x00b"}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           nil,
			wantErr:        "symlink target contains a NUL byte",
		},
		{
			name:           "DuplicateName",
			root:           &repb.Directory{Files: []*repb.FileNode{{Name: "a", Digest: emptyDigest}}, Symlinks: []*repb.SymlinkNode{{Name: "a", Target: "target"}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           nil,
			wantErr:        "more than one entry at path",
		},
		{
			name:           "DirectoryNotInTree",
			root:           &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "dir", Digest: &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 10}}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           nil,
			wantErr:        "not found",
		},
		{
			name:           "LostAndFoundIsFile",
			root:           &repb.Directory{Files: []*repb.FileNode{{Name: "lost+found", Digest: emptyDigest}}},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      0,
			want:           nil,
			wantErr:        "lost+found is not a directory",
		},
		{
			name:           "NegativeFreeBytes",
			root:           &repb.Directory{},
			digestFunction: repb.DigestFunction_SHA256,
			extraDirs:      nil,
			freeBytes:      -1,
			want:           nil,
			wantErr:        "negative freeBytes",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := tmpfsTempDir(t)
			tree := &repb.Tree{Root: tc.root}
			// None of the trees have file contents to read.
			openFile := func(path string, node *repb.FileNode) (*os.File, error) {
				return nil, fmt.Errorf("unexpected open of %s", path)
			}
			imagePath := filepath.Join(root, "image.ext4")

			store, err := vext4.InputTreeToImage(t.Context(), tree, tc.digestFunction, tc.extraDirs, openFile, imagePath, tc.freeBytes)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.NoFileExists(t, imagePath)
				return
			}
			require.NoError(t, err)
			devicePath := mountVBD(t, store)
			fsck(t, devicePath)
			mountPoint, _ := mountExt4(t, devicePath)
			got := readTree(t, mountPoint)
			// InputTreeToImage adds lost+found.
			delete(got, "lost+found")
			require.Equal(t, tc.want, got)
		})
	}
}

func TestInputTreeToImage_FilesHaveSameDigest_ShareInode(t *testing.T) {
	root := tmpfsTempDir(t)
	fileCache := &fakeFileCache{t: t, dir: testfs.MakeDirAll(t, root, "filecache")}
	data := []byte("data")
	a := fileCache.add("a", data, false)
	tree := &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
		a,
		fileCache.add("b", data, false),
		fileCache.add("executable", data, true),
		fileCache.add("empty-a", nil, false),
		fileCache.add("empty-b", nil, false),
	}}}
	// a and b share an inode. The executable bit is part of the inode, so
	// executable gets a separate one. Empty files never share an inode.
	dataHash := a.GetDigest().GetHash()
	want := map[string]treeEntry{
		"a":          {mode: syscall.S_IFREG | 0644, links: 2, size: 4, sha256: dataHash},
		"b":          {mode: syscall.S_IFREG | 0644, links: 2, size: 4, sha256: dataHash},
		"executable": {mode: syscall.S_IFREG | 0755, links: 1, size: 4, sha256: dataHash},
		"empty-a":    {mode: syscall.S_IFREG | 0644, links: 1, size: 0, sha256: digest.EmptySha256},
		"empty-b":    {mode: syscall.S_IFREG | 0644, links: 1, size: 0, sha256: digest.EmptySha256},
	}
	imagePath := filepath.Join(root, "image.ext4")

	store, err := vext4.InputTreeToImage(t.Context(), tree, repb.DigestFunction_SHA256, nil /*=extraDirs*/, fileCache.open, imagePath, 0)
	require.NoError(t, err)
	devicePath := mountVBD(t, store)
	fsck(t, devicePath)
	mountPoint, _ := mountExt4(t, devicePath)
	got := readTree(t, mountPoint)
	// InputTreeToImage adds lost+found.
	delete(got, "lost+found")
	require.Equal(t, want, got)
}

func TestInputTreeToImage_SameDigestFilesExceedLinkLimit_AddsInode(t *testing.T) {
	root := tmpfsTempDir(t)
	fileCache := &fakeFileCache{t: t, dir: testfs.MakeDirAll(t, root, "filecache")}
	first := fileCache.add("file-00000", []byte("data"), false)
	dir := &repb.Directory{Files: []*repb.FileNode{first}}
	// ext4 allows at most 65000 hard links per inode.
	const files = 65_001
	for i := 1; i < files; i++ {
		dir.Files = append(dir.Files, &repb.FileNode{Name: fmt.Sprintf("file-%05d", i), Digest: first.GetDigest()})
	}
	tree := &repb.Tree{Root: dir}
	imagePath := filepath.Join(root, "image.ext4")

	store, err := vext4.InputTreeToImage(t.Context(), tree, repb.DigestFunction_SHA256, nil /*=extraDirs*/, fileCache.open, imagePath, 0)
	require.NoError(t, err)
	devicePath := mountVBD(t, store)
	fsck(t, devicePath)
	firstStat := debugfs(t, devicePath, "-R", "stat /file-00000")
	require.Contains(t, firstStat, "Links: 65000 ")
	lastStat := debugfs(t, devicePath, "-R", "stat /file-65000")
	require.Contains(t, lastStat, "Links: 1 ")
	lastContent := debugfs(t, devicePath, "-R", "cat /file-65000")
	require.Equal(t, "data", lastContent)
}

func TestStore_RandomWrites_ReadsReturnExpectedContents(t *testing.T) {
	root := tmpfsTempDir(t)
	src := testfs.MakeDirAll(t, root, "src")
	rng := rand.New(rand.NewPCG(6, 0))
	writeRandomTree(t, rng, src)
	wantSrc := readTree(t, src)
	imagePath := filepath.Join(root, "image.ext4")
	store, err := vext4.DirectoryToImage(t.Context(), src, imagePath, 0)
	require.NoError(t, err)
	t.Cleanup(func() {
		err := store.Close()
		require.NoError(t, err)
	})
	// Read and write the part of the image that has the metadata and the file
	// data, and some of the free blocks after it. The rest of the image is
	// free blocks, which read as zeros.
	size, err := store.SizeBytes()
	require.NoError(t, err)
	want := make([]byte, size)
	_, err = store.ReadAt(want, 0)
	require.NoError(t, err)
	want = want[:len(bytes.TrimRight(want, "\x00"))+16*blockSize]

	for range 2000 {
		// Most reads and writes start and end in the middle of a block.
		offset := rng.IntN(len(want))
		length := min(rng.IntN(3*blockSize), len(want)-offset)
		if rng.IntN(2) == 0 {
			data := randomBytes(rng, length)
			_, err := store.WriteAt(data, int64(offset))
			require.NoError(t, err)
			copy(want[offset:], data)
			continue
		}
		got := make([]byte, length)
		_, err := store.ReadAt(got, int64(offset))
		require.NoError(t, err)
		require.True(t, bytes.Equal(want[offset:offset+length], got), "read of %d bytes at offset %d differs", length, offset)
	}

	got := make([]byte, len(want))
	_, err = store.ReadAt(got, 0)
	require.NoError(t, err)
	require.True(t, bytes.Equal(want, got), "image differs after the writes")
	gotSrc := readTree(t, src)
	require.Equal(t, wantSrc, gotSrc)
}

func TestStore_ConcurrentWritesToSameBlocks_NoWriteIsLost(t *testing.T) {
	root := tmpfsTempDir(t)
	src := testfs.MakeDirAll(t, root, "src")
	rng := rand.New(rand.NewPCG(8, 0))
	writeRandomTree(t, rng, src)
	imagePath := filepath.Join(root, "image.ext4")
	store, err := vext4.DirectoryToImage(t.Context(), src, imagePath, 0)
	require.NoError(t, err)
	t.Cleanup(func() {
		err := store.Close()
		require.NoError(t, err)
	})
	// Read and write the blocks that have the metadata and the file data, and
	// some of the free blocks after them.
	size, err := store.SizeBytes()
	require.NoError(t, err)
	before := make([]byte, size)
	_, err = store.ReadAt(before, 0)
	require.NoError(t, err)
	blocks := len(bytes.TrimRight(before, "\x00"))/blockSize + 16
	before = before[:blocks*blockSize]
	after := randomBytes(rng, len(before))

	// With O_DIRECT, a guest can write to different 512-byte sectors in the
	// same block at the same time. To send such writes, each writer writes a
	// different sector in every block, and all writers go through the blocks
	// in the same order. A write to part of a virtual block first copies the
	// block from the host file, and that copy must not overwrite what another
	// writer wrote to the block.
	const writers = 8
	const readers = 2
	errs := make([]error, writers+readers)
	var writersDone, readersDone sync.WaitGroup
	for w := range writers {
		writersDone.Go(func() {
			for block := range blocks {
				offset := block*blockSize + w*blockSize/writers
				_, err := store.WriteAt(after[offset:offset+blockSize/writers], int64(offset))
				if err != nil {
					errs[w] = err
					return
				}
			}
		})
	}
	// While the writers run, each byte that a reader gets must be either the
	// byte from before the writes or the byte that a writer wrote.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for r := range readers {
		readersDone.Go(func() {
			readerRNG := rand.New(rand.NewPCG(9, uint64(r)))
			for ctx.Err() == nil {
				offset := readerRNG.IntN(len(before))
				got := make([]byte, min(readerRNG.IntN(3*blockSize), len(before)-offset))
				if _, err := store.ReadAt(got, int64(offset)); err != nil {
					errs[writers+r] = err
					return
				}
				for i, b := range got {
					if b != before[offset+i] && b != after[offset+i] {
						errs[writers+r] = fmt.Errorf("byte at offset %d is neither the byte from before the writes nor the written byte", offset+i)
						return
					}
				}
			}
		})
	}
	writersDone.Wait()
	cancel()
	readersDone.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}
	got := make([]byte, len(after))
	_, err = store.ReadAt(got, 0)
	require.NoError(t, err)
	require.True(t, bytes.Equal(after, got), "image differs after the writes")
}

func TestStore_ModifyMountedImage_ImageMatchesModifiedTree(t *testing.T) {
	root := tmpfsTempDir(t)
	src := testfs.MakeDirAll(t, root, "src")
	writeRandomTree(t, rand.New(rand.NewPCG(7, 0)), src)
	wantSrc := readTree(t, src)
	// modified starts as the same tree as src, because writeRandomTree writes
	// the same tree for the same seed. It then gets the same changes as the
	// mounted image.
	modified := testfs.MakeDirAll(t, root, "modified")
	writeRandomTree(t, rand.New(rand.NewPCG(7, 0)), modified)
	modifyTree(t, rand.New(rand.NewPCG(8, 0)), modified)
	want := readTree(t, modified)
	imagePath := filepath.Join(root, "image.ext4")
	store, err := vext4.DirectoryToImage(t.Context(), src, imagePath, 64<<20)
	require.NoError(t, err)
	devicePath := mountVBD(t, store)

	mountPoint, unmount := mountExt4(t, devicePath)
	modifyTree(t, rand.New(rand.NewPCG(8, 0)), mountPoint)
	unmount()

	// Check the image again through VBD. The kernel does not keep the pages of
	// the VBD file cached across opens, so e2fsck and the second mount read
	// what the store serves.
	fsck(t, devicePath)
	remountPoint, _ := mountExt4(t, devicePath)
	got := readTree(t, remountPoint)
	// DirectoryToImage adds lost+found.
	delete(got, "lost+found")
	require.Equal(t, want, got)
	gotSrc := readTree(t, src)
	require.Equal(t, wantSrc, gotSrc)
}

func TestStore_ReadBlockInInputFile_OpensOnlyThatFile(t *testing.T) {
	root := tmpfsTempDir(t)
	fileCache := &fakeFileCache{t: t, dir: testfs.MakeDirAll(t, root, "filecache")}
	rng := rand.New(rand.NewPCG(10, 0))
	contentA := randomBytes(rng, 3*blockSize)
	contentB := randomBytes(rng, 3*blockSize)
	tree := &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
		fileCache.add("a", contentA, false),
		fileCache.add("b", contentB, false),
	}}}
	var openedPaths []string
	openFile := func(path string, node *repb.FileNode) (*os.File, error) {
		openedPaths = append(openedPaths, path)
		return fileCache.open(path, node)
	}
	imagePath := filepath.Join(root, "image.ext4")
	store, err := vext4.InputTreeToImage(t.Context(), tree, repb.DigestFunction_SHA256, nil /*=extraDirs*/, openFile, imagePath, 0)
	require.NoError(t, err)
	t.Cleanup(func() {
		err := store.Close()
		require.NoError(t, err)
	})
	require.Empty(t, openedPaths)
	// Find where the image has the contents of b by reading the whole image,
	// which opens both files.
	size, err := store.SizeBytes()
	require.NoError(t, err)
	image := make([]byte, size)
	_, err = store.ReadAt(image, 0)
	require.NoError(t, err)
	offsetB := bytes.Index(image, contentB)
	require.Positive(t, offsetB)
	openedPaths = nil

	got := make([]byte, blockSize)
	_, err = store.ReadAt(got, int64(offsetB)+blockSize)
	require.NoError(t, err)

	require.Equal(t, []string{"b"}, openedPaths)
	require.True(t, bytes.Equal(contentB[blockSize:2*blockSize], got), "second block of b differs")
}

func TestStore_OpenInputFileFails_ReadFails(t *testing.T) {
	root := tmpfsTempDir(t)
	tree := &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
		{Name: "file", Digest: &repb.Digest{Hash: strings.Repeat("a", 64), SizeBytes: 3 * blockSize}},
	}}}
	openErr := errors.New("fetch failed")
	openFile := func(path string, node *repb.FileNode) (*os.File, error) {
		return nil, openErr
	}
	imagePath := filepath.Join(root, "image.ext4")
	store, err := vext4.InputTreeToImage(t.Context(), tree, repb.DigestFunction_SHA256, nil /*=extraDirs*/, openFile, imagePath, 0)
	require.NoError(t, err)
	t.Cleanup(func() {
		err := store.Close()
		require.NoError(t, err)
	})
	size, err := store.SizeBytes()
	require.NoError(t, err)
	image := make([]byte, size)

	_, err = store.ReadAt(image, 0)

	require.ErrorIs(t, err, openErr)
}

func TestStore_WriteWaitsForOpenInputFile_OtherWritesProceed(t *testing.T) {
	root := tmpfsTempDir(t)
	fileCache := &fakeFileCache{t: t, dir: testfs.MakeDirAll(t, root, "filecache")}
	rng := rand.New(rand.NewPCG(11, 0))
	content := randomBytes(rng, 2*blockSize)
	tree := &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{
		fileCache.add("file", content, false),
	}}}
	// openFile reports each call on opening and then waits for release, like
	// an open that has to fetch the file first.
	opening := make(chan struct{})
	release := make(chan struct{})
	openFile := func(path string, node *repb.FileNode) (*os.File, error) {
		opening <- struct{}{}
		<-release
		return fileCache.open(path, node)
	}
	imagePath := filepath.Join(root, "image.ext4")
	store, err := vext4.InputTreeToImage(t.Context(), tree, repb.DigestFunction_SHA256, nil /*=extraDirs*/, openFile, imagePath, 0)
	require.NoError(t, err)
	t.Cleanup(func() {
		err := store.Close()
		require.NoError(t, err)
	})
	// Find the image block that has the first block of the file. debugfs reads
	// only the image file, so this doesn't call openFile.
	bmap := debugfs(t, imagePath, "-R", "bmap /file 0")
	firstBlock, err := strconv.ParseInt(strings.TrimSpace(bmap), 10, 64)
	require.NoError(t, err)
	offset := firstBlock * blockSize

	// Write to part of the first block of the file. The Store has to copy the
	// rest of that block from the host file, so the write waits in openFile.
	partialWrite := []byte("partial write")
	partialWriteDone := make(chan error, 1)
	go func() {
		_, err := store.WriteAt(partialWrite, offset)
		partialWriteDone <- err
	}()
	<-opening
	// Write the second block of the file while the first write waits. This
	// write never returns if the first write holds a lock while it waits.
	otherWrite := randomBytes(rng, blockSize)
	_, err = store.WriteAt(otherWrite, offset+blockSize)
	require.NoError(t, err)
	close(release)
	err = <-partialWriteDone
	require.NoError(t, err)

	want := slices.Concat(partialWrite, content[len(partialWrite):blockSize], otherWrite)
	got := make([]byte, 2*blockSize)
	_, err = store.ReadAt(got, offset)
	require.NoError(t, err)
	require.True(t, bytes.Equal(want, got), "blocks of the file differ after the writes")
}

// randomTreeWriter writes a random directory tree. The entries cover the
// types, names, sizes, owners, permissions and times that DirectoryToImage
// supports, with the values at the limits of the image format among them.
type randomTreeWriter struct {
	t   *testing.T
	rng *rand.Rand
	// paths are the paths of all entries written so far.
	paths []string
	// files are the regular files among paths, which later hard links refer
	// to.
	files []string
	// symlinks are the symlinks among paths, which later hard links refer to.
	symlinks []string
}

// writeRandomTree fills the directory src with a random tree and returns the
// paths of the entries.
func writeRandomTree(t *testing.T, rng *rand.Rand, src string) []string {
	w := &randomTreeWriter{t: t, rng: rng}
	w.fillDir(src, 0)
	// A directory with enough entries to take several blocks.
	wide := filepath.Join(src, "wide")
	err := os.Mkdir(wide, 0755)
	require.NoError(t, err)
	for i := range 300 {
		path := filepath.Join(wide, randomName(w.rng, i))
		w.paths = append(w.paths, path)
		w.writeFile(path)
	}
	w.paths = append(w.paths, wide)
	w.setAttributes(wide)
	// DirectoryToImage does not copy the attributes of the directory that it is
	// given.
	w.setAttributes(src)
	return w.paths
}

// fillDir writes random entries into the directory dir, which is depth
// levels below the top of the tree.
func (w *randomTreeWriter) fillDir(dir string, depth int) {
	for i := range 4 + w.rng.IntN(10) {
		path := filepath.Join(dir, randomName(w.rng, i))
		w.paths = append(w.paths, path)
		switch kind := w.rng.IntN(20); {
		case kind < 5 && depth < 3:
			err := os.Mkdir(path, 0755)
			require.NoError(w.t, err)
			w.fillDir(path, depth+1)
			// Set the attributes last, because writing the entries changes
			// the modification time of the directory.
			w.setAttributes(path)
		case kind < 9:
			w.writeSymlink(path)
		case kind < 11 && len(w.files) > 0:
			err := os.Link(w.files[w.rng.IntN(len(w.files))], path)
			require.NoError(w.t, err)
		case kind < 12 && len(w.symlinks) > 0:
			// A hard link to the symlink, not to the target of the symlink.
			err := unix.Linkat(unix.AT_FDCWD, w.symlinks[w.rng.IntN(len(w.symlinks))], unix.AT_FDCWD, path, 0)
			require.NoError(w.t, err)
		default:
			w.writeFile(path)
		}
	}
}

func (w *randomTreeWriter) writeFile(path string) {
	sizes := []int{0, 1, blockSize - 1, blockSize, blockSize + 1, 3 * blockSize, 100_000}
	content := randomBytes(w.rng, sizes[w.rng.IntN(len(sizes))])
	err := os.WriteFile(path, content, 0644)
	require.NoError(w.t, err)
	// Some files are sparse. They have a hole after the content above, and
	// more data after the hole.
	if w.rng.IntN(8) == 0 {
		file, err := os.OpenFile(path, os.O_WRONLY, 0)
		require.NoError(w.t, err)
		defer file.Close()
		_, err = file.WriteAt([]byte("data after the hole"), int64(len(content))+10*blockSize)
		require.NoError(w.t, err)
	}
	w.files = append(w.files, path)
	w.setAttributes(path)
}

func (w *randomTreeWriter) writeSymlink(path string) {
	// A target of fewer than 60 bytes is stored in the inode, and a longer
	// one in a block. Most filesystems allow targets of up to 4095 bytes, but
	// XFS, which the test directory can be on, allows 1023.
	targets := []string{
		"target",
		"../relative/target",
		"/does/not/exist",
		strings.Repeat("x", 59),
		strings.Repeat("y", 60),
		strings.Repeat("z", 1023),
	}
	err := os.Symlink(targets[w.rng.IntN(len(targets))], path)
	require.NoError(w.t, err)
	w.symlinks = append(w.symlinks, path)
	w.setAttributes(path)
}

// setAttributes gives the entry at path a random owner, random permissions
// and random times.
func (w *randomTreeWriter) setAttributes(path string) {
	info, err := os.Lstat(path)
	require.NoError(w.t, err)
	// Only root can give a file away, and can still read the files and
	// directories that the permissions below make inaccessible.
	isRoot := os.Geteuid() == 0
	if isRoot {
		// An inode holds the low and the high 16 bits of an ID in separate
		// fields.
		ids := []int{0, 1, 1000, 65534, 65535, 65536, 100_000, math.MaxUint32 - 1}
		err := os.Lchown(path, ids[w.rng.IntN(len(ids))], ids[w.rng.IntN(len(ids))])
		require.NoError(w.t, err)
	}
	// Linux does not keep permissions for symlinks.
	if info.Mode()&fs.ModeSymlink == 0 {
		perms := uint32(w.rng.IntN(0o10000))
		if !isRoot && info.IsDir() {
			perms |= 0o700
		}
		if !isRoot {
			perms |= 0o400
		}
		err := syscall.Chmod(path, perms)
		require.NoError(w.t, err)
	}
	// An inode holds a time as a signed 32-bit number of seconds, so include
	// the times at both ends of that range and outside it.
	seconds := []int64{math.MinInt32 - 10, math.MinInt32, -1, 0, 1, 1_000_000_000, 1_700_000_000, math.MaxInt32, math.MaxInt32 + 1, math.MaxUint32 + 10}
	times := make([]unix.Timespec, 2)
	for i := range times {
		times[i] = unix.Timespec{Sec: seconds[w.rng.IntN(len(seconds))], Nsec: int64(w.rng.IntN(1_000_000_000))}
	}
	err = unix.UtimesNanoAt(unix.AT_FDCWD, path, times, unix.AT_SYMLINK_NOFOLLOW)
	require.NoError(w.t, err)
}

// randomName returns a random name for entry i of a directory. A name can hold
// any byte except a slash and a NUL. Newlines are left out as well, because the
// debugfs scripts that readImage writes hold a path per line.
func randomName(rng *rand.Rand, i int) string {
	styles := []string{
		"plain",
		"with space",
		" surrounded by spaces ",
		`quote"d`,
		"'apostrophe'",
		"n-ünïcödé-名前",
		"b-not-utf8-\xff\xfe",
		"-dash",
		".hidden",
		`back\slash`,
		"tab\tbed",
		"<angle>",
		"#hash",
		strings.Repeat("n", 255),
	}
	// Put the index after the first byte, so that the name is unique in the
	// directory and still starts and ends as the style does. A name is at
	// most 255 bytes.
	style := styles[rng.IntN(len(styles))]
	name := style[:1] + strconv.Itoa(i) + style[1:]
	return name[:min(len(name), 255)]
}

func randomBytes(rng *rand.Rand, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(rng.Uint32())
	}
	return b
}

// modifyTree makes random changes to the regular files in the directory tree
// at root, and adds files to the tree. The changes depend only on rng and on
// the file paths, so that the same changes can be made to two copies of a
// tree.
func modifyTree(t *testing.T, rng *rand.Rand, root string) {
	var files []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		// Only the mounted image has lost+found, which DirectoryToImage adds.
		if path == filepath.Join(root, "lost+found") {
			return filepath.SkipDir
		}
		if d.Type().IsRegular() {
			files = append(files, path)
		}
		return nil
	})
	require.NoError(t, err)
	for _, path := range files {
		info, err := os.Lstat(path)
		require.NoError(t, err)
		// Change the file in one of five ways, or leave it as it is.
		switch rng.IntN(6) {
		case 0:
			// Overwrite bytes in the middle of the file, which changes part of
			// a block.
			writeFileAt(t, path, randomBytes(rng, 1+rng.IntN(2*blockSize)), info.Size()/2)
		case 1:
			// Append to the file.
			writeFileAt(t, path, randomBytes(rng, 1+rng.IntN(2*blockSize)), info.Size())
		case 2:
			err := os.Truncate(path, info.Size()/2)
			require.NoError(t, err)
		case 3:
			err := os.Remove(path)
			require.NoError(t, err)
		case 4:
			// Replace the file contents.
			err := os.WriteFile(path, randomBytes(rng, rng.IntN(3*blockSize)), 0)
			require.NoError(t, err)
		}
	}
	// A new directory inherits the group and the setgid bit from a parent
	// directory that has the setgid bit. writeRandomTree gives the top
	// directory in a tree a random group and random permissions, whereas
	// DirectoryToImage creates the image root directory with mode 0755, owned
	// by root. Set the owner and the permissions on the new directory, so that
	// they are the same in both trees.
	newDir := filepath.Join(root, "new directory")
	err = os.Mkdir(newDir, 0755)
	require.NoError(t, err)
	err = os.Chown(newDir, os.Geteuid(), os.Getegid())
	require.NoError(t, err)
	err = os.Chmod(newDir, 0755)
	require.NoError(t, err)
	for i, size := range []int{0, 1, blockSize, 3*blockSize + 1, 5 << 20} {
		err := os.WriteFile(filepath.Join(newDir, fmt.Sprintf("file-%d", i)), randomBytes(rng, size), 0644)
		require.NoError(t, err)
	}
}

func writeFileAt(t *testing.T, path string, data []byte, offset int64) {
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	require.NoError(t, err)
	defer file.Close()
	_, err = file.WriteAt(data, offset)
	require.NoError(t, err)
}

// fakeFileCache has the contents of input files, each in a file in dir that is
// named after the hash of the contents.
type fakeFileCache struct {
	t   *testing.T
	dir string
}

// add writes content to the cache and returns a file node that refers to it.
func (c *fakeFileCache) add(name string, content []byte, executable bool) *repb.FileNode {
	d, err := digest.Compute(bytes.NewReader(content), repb.DigestFunction_SHA256)
	require.NoError(c.t, err)
	err = os.WriteFile(filepath.Join(c.dir, d.GetHash()), content, 0644)
	require.NoError(c.t, err)
	return &repb.FileNode{Name: name, Digest: d, IsExecutable: executable}
}

// open is a vext4.OpenInputFileFunc that opens the file in the cache.
func (c *fakeFileCache) open(path string, node *repb.FileNode) (*os.File, error) {
	return os.Open(filepath.Join(c.dir, node.GetDigest().GetHash()))
}

// randomInputTree returns a random input tree, and what an image of that tree
// should have at each path, in the form that readTree returns. It adds the
// contents of the files to fileCache.
func randomInputTree(t *testing.T, rng *rand.Rand, fileCache *fakeFileCache) (*repb.Tree, map[string]treeEntry) {
	tree := &repb.Tree{}
	want := map[string]treeEntry{}
	var contents [][]byte
	// hardLinks has the paths of the files that share an inode, which are the
	// files with the same contents and the same executable bit. Empty files
	// don't share an inode.
	type fileKey struct {
		hash       string
		executable bool
	}
	hardLinks := map[fileKey][]string{}
	var fillDir func(dirPath string, depth int) *repb.Directory
	fillDir = func(dirPath string, depth int) *repb.Directory {
		dir := &repb.Directory{}
		for i := range 4 + rng.IntN(10) {
			// Names in an input tree are proto strings, which have to be valid
			// UTF-8.
			name := strings.ToValidUTF8(randomName(rng, i), "?")
			path := filepath.Join(dirPath, name)
			switch kind := rng.IntN(20); {
			case kind < 4 && depth < 3:
				child := fillDir(path, depth+1)
				tree.Children = append(tree.Children, child)
				dir.Directories = append(dir.Directories, dirNode(t, name, child))
				want[path] = treeEntry{mode: syscall.S_IFDIR | 0777}
			case kind < 6:
				// Trees can leave out empty directories, so only add some of
				// them to the tree.
				empty := &repb.Directory{}
				if rng.IntN(2) == 0 {
					tree.Children = append(tree.Children, empty)
				}
				dir.Directories = append(dir.Directories, dirNode(t, name, empty))
				want[path] = treeEntry{mode: syscall.S_IFDIR | 0777}
			case kind < 10:
				// A target of fewer than 60 bytes is stored in the inode, and a
				// longer one in a block. Linux allows targets of up to 4095
				// bytes. InputTreeToImage writes an empty target as ".".
				targets := []string{
					"",
					"target",
					"../relative/target",
					"/does/not/exist",
					strings.Repeat("x", 59),
					strings.Repeat("y", 60),
					strings.Repeat("z", 4095),
				}
				target := targets[rng.IntN(len(targets))]
				dir.Symlinks = append(dir.Symlinks, &repb.SymlinkNode{Name: name, Target: target})
				want[path] = treeEntry{mode: syscall.S_IFLNK | 0777, target: cmp.Or(target, ".")}
			default:
				sizes := []int{0, 1, blockSize - 1, blockSize, blockSize + 1, 3 * blockSize, 100_000}
				content := randomBytes(rng, sizes[rng.IntN(len(sizes))])
				// Some files have the same contents as an earlier file, so
				// that the tree has several files with the same digest, which
				// share an inode if they also have the same executable bit.
				if len(contents) > 0 && rng.IntN(5) == 0 {
					content = contents[rng.IntN(len(contents))]
				}
				contents = append(contents, content)
				executable := rng.IntN(2) == 0
				node := fileCache.add(name, content, executable)
				dir.Files = append(dir.Files, node)
				mode := uint32(syscall.S_IFREG | 0644)
				if executable {
					mode = syscall.S_IFREG | 0755
				}
				want[path] = treeEntry{mode: mode, links: 1, size: int64(len(content)), sha256: node.GetDigest().GetHash()}
				if len(content) > 0 {
					key := fileKey{hash: node.GetDigest().GetHash(), executable: executable}
					hardLinks[key] = append(hardLinks[key], path)
				}
			}
		}
		return dir
	}
	tree.Root = fillDir("", 0)
	for _, paths := range hardLinks {
		for _, path := range paths {
			entry := want[path]
			entry.links = uint64(len(paths))
			want[path] = entry
		}
	}
	return tree, want
}

// dirNode returns a directory node that refers to dir by digest.
func dirNode(t *testing.T, name string, dir *repb.Directory) *repb.DirectoryNode {
	d, err := digest.ComputeForMessage(dir, repb.DigestFunction_SHA256)
	require.NoError(t, err)
	return &repb.DirectoryNode{Name: name, Digest: d}
}

// treeEntry is what a directory tree has at a path.
type treeEntry struct {
	// mode is the type and the permissions.
	mode     uint32
	uid, gid uint32
	// links and size are only set for regular files. They are zero for
	// directories, where they depend on the filesystem, and for symlinks,
	// because DirectoryToImage gives each hard link to a symlink a separate
	// inode, as mke2fs does.
	links uint64
	size  int64
	// target is the target of a symlink.
	target string
	// sha256 is the hash of the contents of a regular file.
	sha256 string
}

// readTree returns the entries in the directory tree at root, by path relative
// to root. It leaves out root.
func readTree(t *testing.T, root string) map[string]treeEntry {
	entries := map[string]treeEntry{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == root {
			return nil
		}
		st := &syscall.Stat_t{}
		if err := syscall.Lstat(path, st); err != nil {
			return err
		}
		e := treeEntry{mode: st.Mode, uid: st.Uid, gid: st.Gid}
		switch st.Mode & syscall.S_IFMT {
		case syscall.S_IFREG:
			content, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(content)
			e.links, e.size, e.sha256 = uint64(st.Nlink), st.Size, hex.EncodeToString(sum[:])
		case syscall.S_IFLNK:
			e.target, err = os.Readlink(path)
			if err != nil {
				return err
			}
		}
		entries[strings.TrimPrefix(path, root+"/")] = e
		return nil
	})
	require.NoError(t, err)
	return entries
}

// accessTimes returns the access time of each of the paths in the tree at
// src, by path in the image and in the form that readImage returns.
func accessTimes(t *testing.T, src string, paths []string) map[string]string {
	times := map[string]string{}
	for _, path := range paths {
		st := &syscall.Stat_t{}
		err := syscall.Lstat(path, st)
		require.NoError(t, err)
		// Reading the target of a symlink changes the access time of every
		// path that is a hard link of the symlink, so an image writer finds
		// a later access time at all of those paths but the first.
		if st.Mode&syscall.S_IFMT == syscall.S_IFLNK && st.Nlink > 1 {
			continue
		}
		// An inode holds a time as a signed 32-bit number of seconds, and
		// the image writers clamp the times outside that range.
		seconds := int32(min(max(st.Atim.Sec, math.MinInt32), math.MaxInt32))
		times[strings.TrimPrefix(path, src)] = fmt.Sprintf("0x%08x:00000000", uint32(seconds))
	}
	return times
}

// imageEntry is what an image holds about a path, in the words of debugfs.
type imageEntry struct {
	path string
	// fileType, mode, flags, uid, gid, links and size are the fields of the
	// inode.
	fileType, mode, flags, uid, gid, links, size string
	atime, mtime, ctime                          string
	// target is the target of a symlink.
	target string
	// sha256 is the hash of the contents of a regular file.
	sha256 string
	// firstLink is the first path, in sorted order, that has the same inode
	// as this path.
	firstLink string
}

// requireMatchesMke2fs checks that the image at imagePath is consistent and
// that it holds the same tree as the image that mke2fs writes for the
// directory src. It returns the entries of the image at imagePath.
func requireMatchesMke2fs(t *testing.T, src, imagePath string) []imageEntry {
	fsck(t, imagePath)
	info, err := os.Stat(imagePath)
	require.NoError(t, err)
	referencePath := filepath.Join(tmpfsTempDir(t), "reference.ext4")
	err = ext4.DirectoryToImage(t.Context(), src, referencePath, info.Size())
	require.NoError(t, err)
	_, err = os.Lstat(filepath.Join(src, "lost+found"))
	lostAndFoundInTree := err == nil
	image := readImage(t, imagePath)
	reference := readImage(t, referencePath)
	got := comparableEntries(image, lostAndFoundInTree)
	want := comparableEntries(reference, lostAndFoundInTree)
	require.Equal(t, want, got)
	return image
}

// comparableEntries returns the entries without the fields that differ
// between two images of the same tree.
func comparableEntries(entries []imageEntry, lostAndFoundInTree bool) []imageEntry {
	entries = slices.Clone(entries)
	for i := range entries {
		e := &entries[i]
		// Reading a file, a directory or a symlink can change the access
		// time of it on the host, so the access times depend on when the
		// image writer looked at them.
		e.atime = ""
		// mke2fs adds the entries of a directory in another order, which can
		// take another number of blocks, and it gives lost+found 4 blocks.
		if e.fileType == "directory" {
			e.size = ""
		}
		// The times of the directories that the image writer adds are the
		// time at which it ran.
		if e.path == "/" || (e.path == "/lost+found" && !lostAndFoundInTree) {
			e.mtime, e.ctime = "", ""
		}
	}
	return entries
}

// readImage returns what the image at imagePath holds, sorted by path.
func readImage(t *testing.T, imagePath string) []imageEntry {
	// Have debugfs write the tree to a directory. That gives the paths, the
	// contents of the files and the targets of the symlinks. The files in
	// that directory do not have all the attributes that the inodes in the
	// image have. For example, they do not share inodes.
	dump := tmpfsTempDir(t)
	debugfs(t, imagePath, "-R", "rdump / "+dump)
	var entries []imageEntry
	err := filepath.WalkDir(dump, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		e := imageEntry{path: "/" + strings.TrimPrefix(strings.TrimPrefix(path, dump), "/")}
		switch {
		case d.Type().IsRegular():
			content, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(content)
			e.sha256 = hex.EncodeToString(sum[:])
		case d.Type()&fs.ModeSymlink != 0:
			e.target, err = os.Readlink(path)
			if err != nil {
				return err
			}
		}
		entries = append(entries, e)
		return nil
	})
	require.NoError(t, err)
	slices.SortFunc(entries, func(a, b imageEntry) int { return strings.Compare(a.path, b.path) })

	// Have debugfs print the inode of every path, with a script that holds a
	// stat request per path. debugfs repeats each request in front of what
	// it prints for the request.
	var script strings.Builder
	for _, e := range entries {
		fmt.Fprintf(&script, "stat \"%s\"\n", strings.ReplaceAll(e.path, `"`, `""`))
	}
	scriptPath := testfs.WriteFile(t, tmpfsTempDir(t), "script", script.String())
	stats := strings.Split(debugfs(t, imagePath, "-f", scriptPath), "debugfs: stat ")[1:]
	require.Len(t, stats, len(entries))
	firstLinks := map[string]string{}
	for i := range entries {
		e := &entries[i]
		inode := statInodeLine.FindStringSubmatch(stats[i])
		owner := statOwnerLine.FindStringSubmatch(stats[i])
		links := statLinksLine.FindStringSubmatch(stats[i])
		times := statTimeLine.FindAllStringSubmatch(stats[i], -1)
		require.NotNil(t, inode, stats[i])
		require.NotNil(t, owner, stats[i])
		require.NotNil(t, links, stats[i])
		require.Len(t, times, 3, stats[i])
		e.fileType, e.mode, e.flags = inode[2], inode[3], inode[4]
		e.uid, e.gid, e.size = owner[1], owner[2], owner[3]
		e.links = links[1]
		for _, match := range times {
			switch match[1] {
			case "a":
				e.atime = match[2]
			case "c":
				e.ctime = match[2]
			case "m":
				e.mtime = match[2]
			}
		}
		if _, ok := firstLinks[inode[1]]; !ok {
			firstLinks[inode[1]] = e.path
		}
		e.firstLink = firstLinks[inode[1]]
	}
	return entries
}

// fsck fails the test unless e2fsck finds the image at imagePath consistent.
func fsck(t *testing.T, imagePath string) {
	out, err := exec.Command(e2fsckPath, "-fn", imagePath).CombinedOutput()
	require.NoError(t, err, "e2fsck: %s", out)
	// e2fsck exits with 0 despite some of the problems that it finds, such
	// as a wrong count of free blocks. With -n, it asks whether to fix each
	// problem and answers no.
	require.NotContains(t, string(out), "? no", "e2fsck: %s", out)
}

// debugfs runs debugfs on the image at imagePath and returns what it
// prints.
func debugfs(t *testing.T, imagePath string, args ...string) string {
	out, err := exec.Command(debugfsPath, append(args, imagePath)...).Output()
	require.NoError(t, err)
	return string(out)
}

// dumpe2fsValue returns the number that dumpe2fs prints after the label for
// the image at imagePath.
func dumpe2fsValue(t *testing.T, imagePath, label string) int64 {
	out, err := exec.Command(dumpe2fsPath, "-h", imagePath).Output()
	require.NoError(t, err)
	for line := range strings.SplitSeq(string(out), "\n") {
		if value, ok := strings.CutPrefix(line, label); ok {
			n, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
			require.NoError(t, err)
			return n
		}
	}
	require.FailNow(t, "label not found in dumpe2fs output", "%s\n%s", label, out)
	return 0
}

// mountVBD mounts the store with VBD and returns the path to the VBD file.
// Reading that file gives the whole image, including the file data that is not
// in the image file. When the test ends, mountVBD unmounts VBD and closes the
// store.
func mountVBD(t *testing.T, store *vext4.Store) string {
	device, err := vbd.New(store)
	require.NoError(t, err)
	mountDir := filepath.Join(tmpfsTempDir(t), "vbd")
	err = device.Mount(t.Context(), mountDir)
	require.NoError(t, err)
	t.Cleanup(func() {
		// The test context is canceled by now.
		err := device.Unmount(context.Background())
		require.NoError(t, err)
		err = store.Close()
		require.NoError(t, err)
	})
	devicePath, err := device.FilePath()
	require.NoError(t, err)
	return devicePath
}

// mountExt4 mounts the image at imagePath through a loop device, so that the
// kernel reads and writes the image as a guest kernel does. It returns the
// mount point and a function that unmounts the image. That function has no
// effect after the first call, and it also runs when the test ends.
func mountExt4(t *testing.T, imagePath string) (mountPoint string, unmount func()) {
	mountPoint = tmpfsTempDir(t)
	out, err := exec.Command(mountPath, "-t", "ext4", "-o", "loop", imagePath, mountPoint).CombinedOutput()
	require.NoError(t, err, "mount: %s", out)
	unmount = sync.OnceFunc(func() {
		out, err := exec.Command(umountPath, mountPoint).CombinedOutput()
		require.NoError(t, err, "umount: %s", out)
	})
	t.Cleanup(unmount)
	return mountPoint, unmount
}

// tmpfsTempDir creates a directory for the files of a test in /dev/shm, which
// is tmpfs. The tests create and delete tens of thousands of files and run
// tools that call fsync, such as mke2fs. That takes over a minute on the disks
// of busy executors, and about 2 seconds on tmpfs.
func tmpfsTempDir(t *testing.T) string {
	dir, err := os.MkdirTemp("/dev/shm", "vext4-test-*")
	require.NoError(t, err)
	t.Cleanup(func() {
		err := os.RemoveAll(dir)
		require.NoError(t, err)
	})
	return dir
}
