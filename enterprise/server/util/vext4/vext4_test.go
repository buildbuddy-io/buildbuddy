//go:build linux && !android

package vext4_test

import (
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
	"syscall"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ext4"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/vext4"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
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

			err := vext4.DirectoryToImage(t.Context(), src, imagePath, tc.freeBytes)

			require.NoError(t, err)
			info, err := os.Stat(imagePath)
			require.NoError(t, err)
			require.Equal(t, tc.wantBlockGroups*blockGroupBytes, info.Size())
			freeBlocks := dumpe2fsValue(t, imagePath, "Free blocks:")
			require.GreaterOrEqual(t, freeBlocks*blockSize, tc.freeBytes)
			image := requireMatchesMke2fs(t, src, imagePath)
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

			err := vext4.DirectoryToImage(t.Context(), src, imagePath, tc.freeBytes)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.NoFileExists(t, imagePath)
				return
			}
			require.NoError(t, err)
			requireMatchesMke2fs(t, src, imagePath)
		})
	}
}

func TestDirectoryToImage_ImageExists_Fails(t *testing.T) {
	root := tmpfsTempDir(t)
	src := testfs.MakeDirAll(t, root, "src")
	imagePath := testfs.WriteFile(t, root, "image.ext4", "existing image")

	err := vext4.DirectoryToImage(t.Context(), src, imagePath, 0)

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

	err = vext4.DirectoryToImage(t.Context(), src, imagePath, 0)

	require.NoError(t, err)
	fsck(t, imagePath)
	// debugfs labels an extent leaf block as ETB, for "extent tree block".
	stat := debugfs(t, imagePath, "-R", "stat /large")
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
	bmaps := strings.Split(debugfs(t, imagePath, "-f", scriptPath), "debugfs: bmap ")[1:]
	require.Len(t, bmaps, len(logicalBlocks))
	image, err := os.Open(imagePath)
	require.NoError(t, err)
	defer image.Close()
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
		_, err = image.ReadAt(got, physical*blockSize)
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

	err := vext4.DirectoryToImage(t.Context(), src, imagePath, 0)

	require.NoError(t, err)
	info, err := os.Stat(imagePath)
	require.NoError(t, err)
	require.Equal(t, int64(2*blockGroupBytes), info.Size())
	fsck(t, imagePath)
	inodes := dumpe2fsValue(t, imagePath, "Inode count:")
	require.Greater(t, inodes, int64(files))
	// debugfs prints an entry as /inode/mode/uid/gid/name/size/.
	listing := debugfs(t, imagePath, "-R", "ls -p /")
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

	err := vext4.DirectoryToImage(t.Context(), src, imagePath, freeBlocks*blockSize)

	require.NoError(t, err)
	info, err := os.Stat(imagePath)
	require.NoError(t, err)
	require.Equal(t, int64(2*blockGroupBytes), info.Size())
	fsck(t, imagePath)
	// The kernel reserves 2% of the blocks of an image, up to 4096 blocks,
	// and files cannot take them (see ext4_set_resv_clusters in the kernel).
	totalBlocks := dumpe2fsValue(t, imagePath, "Block count:")
	reservedBlocks := min(totalBlocks/50, 4096)
	usableBlocks := dumpe2fsValue(t, imagePath, "Free blocks:") - reservedBlocks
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

	err := vext4.DirectoryToImage(t.Context(), src, imagePath, 0)

	require.NoError(t, err)
	fsck(t, imagePath)
	firstStat := debugfs(t, imagePath, "-R", "stat /link-00000")
	require.Contains(t, firstStat, "Links: 65000 ")
	lastStat := debugfs(t, imagePath, "-R", "stat /link-65000")
	require.Contains(t, lastStat, "Links: 1 ")
	lastContent := debugfs(t, imagePath, "-R", "cat /link-65000")
	require.Equal(t, "data", lastContent)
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
		path := filepath.Join(wide, w.name(i))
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
		path := filepath.Join(dir, w.name(i))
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

// name returns a random name for entry i of a directory. A name can hold any
// byte except a slash and a NUL. Newlines are left out as well, because the
// debugfs scripts that readImage writes hold a path per line.
func (w *randomTreeWriter) name(i int) string {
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
	style := styles[w.rng.IntN(len(styles))]
	name := style[:1] + strconv.Itoa(i) + style[1:]
	return name[:min(len(name), 255)]
}

func (w *randomTreeWriter) writeFile(path string) {
	sizes := []int{0, 1, blockSize - 1, blockSize, blockSize + 1, 3 * blockSize, 100_000}
	content := make([]byte, sizes[w.rng.IntN(len(sizes))])
	for i := range content {
		content[i] = byte(w.rng.Uint32())
	}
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
