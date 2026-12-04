//go:build linux && !android

package ext4

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/tracing"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sys/unix"
)

const (
	// MinDiskImageSizeBytes is the approximate minimum size needed for an ext4
	// image. The functions in this package which create disk images will fail
	// if the provided size is any smaller.
	//
	// `man mkfs.ext4` says the journal size must be at least 1024 file system
	// blocks, so use that as the min disk image size for now.
	MinDiskImageSizeBytes = 1024 * blockSize

	// The number of bytes in one IEC kilobyte (K).
	iecKilobyte = 1024

	// FS block size that we always use when creating ext4 images.
	blockSize = 4096

	mke2fsPath  = "/sbin/mke2fs"
	debugfsPath = "/sbin/debugfs"

	// Filesystem UUID and directory hash seed used for reproducible images.
	// mke2fs otherwise generates both randomly.
	reproducibleUUID     = "3b3f1e6a-2a0c-4d1e-9d7e-6f0a7c1b2d3e"
	reproducibleHashSeed = "9c8b7a6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d"

	// SOURCE_DATE_EPOCH for reproducible images: 2026-01-01T00:00:00Z. mke2fs
	// clamps every timestamp newer than this to it, so the value only needs
	// to be in the past and never needs updating.
	reproducibleImageEpoch = 1767225600
)

var (
	reproducibleImages = flag.Bool("executor.reproducible_ext4_images", false, "If true, fix the filesystem UUID and directory hash seed of ext4 images created from directories, skip copying extended attributes, and clamp all timestamps newer than 2026-01-01 to that date, so that a freshly extracted directory tree produces a byte-identical image on every run. Files newer than that date lose their mtime, which breaks pre-warmed Bazel install bases. Requires e2fsprogs 1.47.2 or later.", flag.Internal)
	debugfsJailEnabled = flag.Bool("executor.debugfs_jail_enabled", true, "If true, run debugfs in a separate mount namespace where only the output directory is writable when unpacking ext4 images. Requires CAP_SYS_ADMIN.", flag.Internal)
	useGoExt4Extractor = flag.Bool("executor.use_go_ext4_extractor", false, "If true, unpack ext4 images in-process in Go instead of running debugfs (does not verify metadata_csum checksums).", flag.Internal)
)

// EnsureDependencies verifies that all external binaries required for ext4
// image operations are present and executable.
func EnsureDependencies() error {
	requiredBinaries := []string{mke2fsPath, debugfsPath}

	for _, binary := range requiredBinaries {
		info, err := os.Stat(binary)
		if err != nil {
			return status.UnavailableErrorf("required binary %q is missing: %s", binary, err)
		}
		if info.Mode()&0o111 == 0 {
			return status.UnavailableErrorf("required binary %q is not executable", binary)
		}
	}
	return nil
}

// DirectoryToImage creates an ext4 image of the specified size from inputDir
// and writes it to outputFile.
func DirectoryToImage(ctx context.Context, inputDir, outputFile string, sizeBytes int64) error {
	if err := checkImageOutputPath(outputFile); err != nil {
		return err
	}

	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	args := []string{
		mke2fsPath,
		"-L", "''",
		"-N", "0",
		"-O", "^64bit",
		"-d", inputDir,
		"-m", "5",
		"-r", "1",
		"-b", fmt.Sprintf("%d", blockSize),
		"-t", "ext4",
	}
	var env []string
	if *reproducibleImages {
		// Remove all sources of non-determinism:
		// - Set filesystem UUID to a fixed value (-U)
		// - Set a fixed directory hash seed (-E hash_seed)
		// - Clamp all timestamps newer than a fixed date, which includes the
		//   extraction-time atimes and ctimes, to that date (SOURCE_DATE_EPOCH)
		// - Skip xattrs, which may contain host-assigned security.selinux
		//   labels on SELinux hosts (-E no_copy_xattrs)
		args = append(args, "-U", reproducibleUUID, "-E", "hash_seed="+reproducibleHashSeed+",no_copy_xattrs")
		env = append(os.Environ(), fmt.Sprintf("SOURCE_DATE_EPOCH=%d", reproducibleImageEpoch))
	}
	args = append(args, outputFile, fmt.Sprintf("%dK", sizeBytes/iecKilobyte))
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Env = env
	if out, err := cmd.CombinedOutput(); err != nil {
		log.Errorf("Error running %q: %s %s", cmd.String(), err, out)
		return status.InternalErrorf("%s: %s", err, out)
	}
	if cmd.ProcessState != nil {
		if span.IsRecording() {
			span.SetAttributes(
				attribute.Int64(
					"cpu_millis",
					(cmd.ProcessState.UserTime()+cmd.ProcessState.SystemTime()).Milliseconds()),
				attribute.Int64("directory_bytes", sizeBytes),
			)
		}
		if rusage, _ := cmd.ProcessState.SysUsage().(*syscall.Rusage); rusage != nil {
			metrics.FirecrackerWorkspaceDiskWriteOps.With(prometheus.Labels{
				metrics.CommandName: "mke2fs",
			}).Add(float64(rusage.Oublock))
		}
	}
	return nil
}

// MakeEmptyImage creates a new empty ext4 disk image of the specified size
// and writes it to outputFile. The image is sparse: its inode tables and
// journal aren't zeroed, since a new file already reads as zeros. Mount it
// with noinit_itable so that the kernel doesn't zero the inode tables either.
func MakeEmptyImage(ctx context.Context, outputFile string, sizeBytes int64, extraArgs ...string) error {
	if err := checkImageOutputPath(outputFile); err != nil {
		return err
	}

	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	args := []string{
		mke2fsPath,
		"-L", "",
		"-N", "0",
		"-O", "^64bit",
		"-m", "5",
		"-r", "1",
		"-b", fmt.Sprintf("%d", blockSize),
		"-t", "ext4",
		"-E", "lazy_itable_init=1,lazy_journal_init=1",
	}
	args = append(args, extraArgs...)
	args = append(args, outputFile, fmt.Sprintf("%dK", sizeBytes/iecKilobyte))
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	if out, err := cmd.CombinedOutput(); err != nil {
		log.Errorf("Error running %q: %s %s", cmd.String(), err, out)
		return status.InternalErrorf("%s: %s", err, out)
	}
	return nil
}

// Checks an image output path to make sure a non-empty file doesn't already
// exist at that path. Overwriting an existing image can cause corruption.
func checkImageOutputPath(path string) error {
	stat, err := os.Stat(path)
	if err != nil && !os.IsNotExist(err) {
		return status.InternalErrorf("failed to create disk image %s: failed to stat output path: %s", path, err)
	}
	if stat != nil && stat.Size() > 0 {
		return status.InternalErrorf("failed to create disk image %s: file already exists and is not empty", path)
	}
	return nil
}

// DiskSizeBytes returns the disk space required to create an ext4 image from
// the given directory.
func DiskSizeBytes(ctx context.Context, inputDir string) (int64, error) {
	// Some images like alpine include a lot of symbolic links which `du`
	// does not report. So we calculate the size ourselves here.
	var total int64
	err := filepath.WalkDir(inputDir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		// Use lstat to avoid following symlinks. This avoids double-counting
		// symlink target files, and also makes sure we don't return an error
		// for dangling symlinks.
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		// Estimate from the entry type and size rather than from the blocks
		// the host filesystem allocated, which vary with the filesystem type
		// and allocation state and would make the image size depend on the
		// host. Count a block per entry for its inode and metadata, plus the
		// data blocks a regular file needs and a data block for each
		// directory.
		total += blockSize
		switch {
		case info.Mode().IsRegular():
			// Round the file size up to whole blocks.
			blocks := (info.Size() + blockSize - 1) / blockSize
			total += blocks * blockSize
		case info.IsDir():
			total += blockSize
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return total, nil
}

// DirectoryToImageAutoSize is like DirectoryToImage, but it will attempt to
// automatically pick a file size that is "big enough".
func DirectoryToImageAutoSize(ctx context.Context, inputDir, outputFile string) error {
	dirSizeBytes, err := DiskSizeBytes(ctx, inputDir)
	if err != nil {
		return status.WrapError(err, "estimate disk usage")
	}

	imageSizeBytes := int64(float64(dirSizeBytes)*1.2) + MinDiskImageSizeBytes
	return DirectoryToImage(ctx, inputDir, outputFile, imageSizeBytes)
}

// isDirEmpty returns a bool indicating if a directory contains no files, or
// an error.
func isDirEmpty(dir string) (bool, error) {
	f, err := os.Open(dir)
	if err != nil {
		return false, err
	}
	defer f.Close()
	_, err = f.Readdir(1)
	if err == io.EOF {
		return true, nil
	}
	return false, err
}

// ImageToDirectory unpacks an ext4 image into outputDir, which must be empty.
// Only the given paths are unpacked. Paths are unpacked recursively, which
// means that they can reference either directories or files. Non-existent
// paths are silently ignored.
//
// If executor.use_go_ext4_extractor is set, images are unpacked in-process in
// Go; otherwise debugfs runs in a mount namespace (when debugfs_jail_enabled is
// set, requiring CAP_SYS_ADMIN).
func ImageToDirectory(ctx context.Context, inputFile, outputDir string, paths []string) error {
	empty, err := isDirEmpty(outputDir)
	if err != nil {
		return err
	}
	if !empty {
		return status.FailedPreconditionError("Unpacking image in non-empty directory is unsupported.")
	}
	if *useGoExt4Extractor {
		return extractImageGo(ctx, inputFile, outputDir, paths)
	}
	if !*debugfsJailEnabled {
		return rdump(ctx, inputFile, outputDir, paths)
	}
	newRoot, err := os.MkdirTemp("", "debugfs-root-*")
	if err != nil {
		return err
	}
	defer os.Remove(newRoot)

	errCh := make(chan error, 1)
	go func() {
		// Lock this goroutine to the OS thread for its lifetime since it
		// runs unpackImage in a new mount namespace.
		runtime.LockOSThread()
		errCh <- unpackImage(ctx, newRoot, inputFile, outputDir, paths)
	}()
	return <-errCh
}

// bindMount creates target and bind-mounts source on it.
func bindMount(source, target string, readOnly bool) error {
	info, err := os.Stat(source)
	if err != nil {
		return err
	}
	if info.IsDir() {
		if err := os.MkdirAll(target, 0755); err != nil {
			return err
		}
	} else {
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%q is not a regular file or directory", source)
		}
		if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
			return err
		}
		// Create the mount point with a read-only fd. This avoids EBUSY when
		// enterChrootJail remounts the tmpfs at newRoot read-only, in case the
		// executor forks while the fd is open and the child still holds a
		// copy of it.
		f, err := os.OpenFile(target, os.O_CREATE|os.O_RDONLY, 0644)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	if err := unix.Mount(source, target, "", unix.MS_BIND, ""); err != nil {
		return err
	}
	// Keep the flags of the source mount when remounting, because the kernel
	// rejects a remount that clears flags locked by a user namespace.
	var stat unix.Statfs_t
	if err := unix.Statfs(source, &stat); err != nil {
		return err
	}
	flags := uintptr(stat.Flags) & (unix.MS_RDONLY | unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC | unix.MS_NOATIME | unix.MS_NODIRATIME)
	flags |= unix.MS_BIND | unix.MS_REMOUNT | unix.MS_NODEV | unix.MS_NOSUID
	if readOnly {
		flags |= unix.MS_RDONLY
	}
	return unix.Mount("", target, "", flags, "")
}

// jailMount is a bind mount of source at target inside the jail.
type jailMount struct {
	source   string
	target   string
	readOnly bool
}

// enterChrootJail moves the calling thread into a new mount namespace whose
// root directory is a read-only tmpfs at newRoot, holding only the given
// mounts. The caller must run it on a locked thread that no other goroutine
// uses afterwards.
//
// TODO: run the entire action (including input/output handling) in a jail
// instead.
func enterChrootJail(newRoot string, mounts []jailMount) error {
	if err := unix.Unshare(unix.CLONE_NEWNS); err != nil {
		return fmt.Errorf("unshare mount namespace: %w", err)
	}
	// Stop mounts and unmounts in this namespace from propagating to the
	// executor's namespace.
	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		return fmt.Errorf("make mounts private: %w", err)
	}
	if err := unix.Mount("tmpfs", newRoot, "tmpfs", unix.MS_NODEV|unix.MS_NOSUID, "mode=0755"); err != nil {
		return fmt.Errorf("mount jail root: %w", err)
	}
	for _, m := range mounts {
		if err := bindMount(m.source, filepath.Join(newRoot, m.target), m.readOnly); err != nil {
			return fmt.Errorf("mount %q: %w", m.source, err)
		}
	}
	oldRoot := filepath.Join(newRoot, "oldroot")
	if err := os.Mkdir(oldRoot, 0700); err != nil {
		return err
	}
	if err := unix.Mount("", newRoot, "", unix.MS_REMOUNT|unix.MS_RDONLY|unix.MS_NODEV|unix.MS_NOSUID, ""); err != nil {
		return fmt.Errorf("remount jail root read-only: %w", err)
	}
	if err := unix.PivotRoot(newRoot, oldRoot); err != nil {
		return fmt.Errorf("pivot_root: %w", err)
	}
	if err := unix.Chdir("/"); err != nil {
		return err
	}
	// Detach the mounts copied from the executor's namespace. While this
	// namespace holds a copy of a FUSE mount, the kernel keeps the filesystem
	// running even after the executor unmounts it.
	if err := unix.Unmount("/oldroot", unix.MNT_DETACH); err != nil {
		return fmt.Errorf("unmount old root: %w", err)
	}
	return nil
}

// unpackImage runs debugfs in a chroot jail that holds debugfs and its
// libraries, the image at /image, and outputDir at /output, which is the only
// writable mount. The caller must run it on a locked thread that no other
// goroutine uses afterwards.
func unpackImage(ctx context.Context, newRoot, inputFile, outputDir string, paths []string) error {
	// Set up mounts individually instead of making the executor's mount tree
	// read-only, to avoid holding on to the executor's existing mounts while
	// debugfs runs, which adds too much overhead.
	var mounts []jailMount
	for _, dir := range []string{"/lib", "/lib64", "/usr/lib", "/usr/lib64"} {
		if _, err := os.Stat(dir); os.IsNotExist(err) {
			continue
		}
		mounts = append(mounts, jailMount{source: dir, target: dir, readOnly: true})
	}
	mounts = append(mounts,
		jailMount{source: debugfsPath, target: debugfsPath, readOnly: true},
		jailMount{source: inputFile, target: "/image", readOnly: true},
		jailMount{source: outputDir, target: "/output", readOnly: false},
	)
	if err := enterChrootJail(newRoot, mounts); err != nil {
		return err
	}
	return rdump(ctx, "/image", "/output", paths)
}

// rdump runs debugfs to unpack the given paths from inputFile into outputDir.
func rdump(ctx context.Context, inputFile, outputDir string, paths []string) error {
	requests := make([]string, 0, len(paths))
	for _, p := range paths {
		p = filepath.Clean("/" + p)
		parent := filepath.Dir(p)
		if err := os.MkdirAll(filepath.Join(outputDir, parent), 0755); err != nil {
			return status.InternalErrorf("make parent dir %q: %s", parent, err)
		}
		requests = append(requests, fmt.Sprintf("rdump %q %q", p, filepath.Join(outputDir, parent)))
	}
	cmd := exec.CommandContext(ctx, debugfsPath, inputFile)
	cmd.Stdin = strings.NewReader(strings.Join(requests, "\n"))
	if out, err := cmd.CombinedOutput(); err != nil {
		return status.InternalErrorf("%s: %s", err, out)
	}
	if cmd.ProcessState != nil {
		if rusage, _ := cmd.ProcessState.SysUsage().(*syscall.Rusage); rusage != nil {
			metrics.FirecrackerWorkspaceDiskWriteOps.With(prometheus.Labels{
				metrics.CommandName: "debugfs",
			}).Add(float64(rusage.Oublock))
		}
	}
	return nil
}

const (
	ext4SuperblockOffset = 1024
	ext4SuperblockSize   = 1024
	ext4Magic            = 0xEF53
	ext4RootInode        = 2

	ext4IncompatFileType  = 0x0002
	ext4IncompatRecover   = 0x0004
	ext4IncompatExtents   = 0x0040
	ext4Incompat64Bit     = 0x0080
	ext4IncompatFlexBG    = 0x0200
	ext4IncompatCsumSeed  = 0x2000
	ext4IncompatLargeDir  = 0x4000
	ext4SupportedIncompat = ext4IncompatFileType |
		ext4IncompatRecover |
		ext4IncompatExtents |
		ext4Incompat64Bit |
		ext4IncompatFlexBG |
		ext4IncompatCsumSeed |
		ext4IncompatLargeDir

	ext4ROCompatHugeFile = 0x0008
	ext4ROCompatBigAlloc = 0x0200

	ext4ModeMask    = 0xF000
	ext4ModeDir     = 0x4000
	ext4ModeReg     = 0x8000
	ext4ModeSymlink = 0xA000

	ext4FlagHugeFile   = 0x00040000
	ext4FlagExtents    = 0x00080000
	ext4FlagInlineData = 0x10000000

	ext4ExtentMagic        = 0xF30A
	ext4ExtentMaxDepth     = 5
	ext4ExtentMaxInit      = 32768
	ext4MaxSymlinkBytes    = 4096
	ext4MaxSymlinkFollow   = 40
	ext4MaxRootFDs         = 32
	ext4MaxDirDepth        = 1024
	ext4MaxDirCacheEntries = 1_000_000
	ext4MaxGDTBytes        = 16 << 20
)

var errDirEntryFound = errors.New("dir entry found")

var ext4CopyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 256*1024)
		return &b
	},
}

type ext4Reader struct {
	f              io.ReaderAt
	imgSize        uint64
	blockSize      uint64
	blocksCount    uint64
	inodesCount    uint32
	inodesPerGroup uint32
	inodeSize      uint64
	is64Bit        bool
	hugeFile       bool
	largeDir       bool
	needsRecovery  bool
	inodeTables    []uint64
	copyBufPtr     *[]byte
	copyBuf        []byte

	// Single-block cache for the inode table; adjacent inodes share a block.
	inodeCacheBlock uint64
	inodeCacheValid bool
	inodeCacheBuf   []byte

	// Lazily populated name->inode index per directory inode during multi-path lookup.
	dirCache        map[uint32]map[string]uint32
	dirCacheEntries int
	bytesWritten    uint64

	euid        uint32
	egid        uint32
	warnedChown bool
}

type ext4Inode struct {
	ino     uint32
	mode    uint16
	uid     uint32
	gid     uint32
	size    uint64
	blocks  uint64
	fileACL uint64
	flags   uint32
	mtime   time.Time
	iBlock  [60]byte
}

type ext4Extent struct {
	logicalBlock uint64
	physBlock    uint64
	length       uint64
	unwritten    bool
}

func openExt4Reader(f io.ReaderAt, size int64) (*ext4Reader, error) {
	if size < ext4SuperblockOffset+ext4SuperblockSize {
		return nil, fmt.Errorf("image too small (%d bytes)", size)
	}
	imgSize := uint64(size)

	var sb [ext4SuperblockSize]byte
	if _, err := f.ReadAt(sb[:], ext4SuperblockOffset); err != nil {
		return nil, fmt.Errorf("read superblock: %w", err)
	}
	le := binary.LittleEndian
	if magic := le.Uint16(sb[0x38:0x3A]); magic != ext4Magic {
		return nil, fmt.Errorf("invalid ext4 magic 0x%x", magic)
	}

	logBlockSize := le.Uint32(sb[0x18:0x1C])
	if logBlockSize > 5 {
		return nil, fmt.Errorf("unsupported log block size %d", logBlockSize)
	}
	bSize := uint64(1024) << logBlockSize

	inodesCount := le.Uint32(sb[0x00:0x04])
	blocksPerGroup := le.Uint32(sb[0x20:0x24])
	inodesPerGroup := le.Uint32(sb[0x28:0x2C])
	firstDataBlock := uint64(le.Uint32(sb[0x14:0x18]))
	if inodesCount == 0 {
		return nil, fmt.Errorf("invalid superblock inode count 0")
	}
	if blocksPerGroup == 0 || blocksPerGroup%8 != 0 || uint64(blocksPerGroup) > 8*bSize {
		return nil, fmt.Errorf("invalid blocks per group %d", blocksPerGroup)
	}
	if inodesPerGroup == 0 || uint64(inodesPerGroup) > 8*bSize {
		return nil, fmt.Errorf("invalid inodes per group %d", inodesPerGroup)
	}

	incompat := le.Uint32(sb[0x60:0x64])
	if unsupported := incompat &^ ext4SupportedIncompat; unsupported != 0 {
		return nil, fmt.Errorf("unsupported ext4 incompat features 0x%x", unsupported)
	}
	roCompat := le.Uint32(sb[0x64:0x68])
	if roCompat&ext4ROCompatBigAlloc != 0 {
		return nil, fmt.Errorf("unsupported ext4 ro_compat feature bigalloc")
	}
	blocksCount := uint64(le.Uint32(sb[0x04:0x08]))
	descSize := uint64(32)
	if incompat&ext4Incompat64Bit != 0 {
		blocksCount |= uint64(le.Uint32(sb[0x150:0x154])) << 32
		ds := uint64(le.Uint16(sb[0xFE:0x100]))
		if ds < 64 || ds > 1024 || ds&(ds-1) != 0 {
			return nil, fmt.Errorf("invalid group descriptor size %d", ds)
		}
		descSize = ds
	}
	if blocksCount <= firstDataBlock || blocksCount > imgSize/bSize {
		return nil, fmt.Errorf("invalid block count %d for image size %d", blocksCount, imgSize)
	}

	inodeSize := uint64(128)
	if le.Uint32(sb[0x4C:0x50]) >= 1 {
		inodeSize = uint64(le.Uint16(sb[0x58:0x5A]))
	}
	if inodeSize < 128 || inodeSize > bSize {
		return nil, fmt.Errorf("invalid inode size %d", inodeSize)
	}

	groupCount := (blocksCount - firstDataBlock + uint64(blocksPerGroup) - 1) / uint64(blocksPerGroup)
	gdtOffset := bSize
	if bSize == 1024 {
		gdtOffset = 2048
	}
	gdtBytes := groupCount * descSize
	if groupCount == 0 || gdtBytes/descSize != groupCount || gdtBytes > ext4MaxGDTBytes || gdtOffset+gdtBytes > imgSize {
		return nil, fmt.Errorf("invalid group descriptor table size %d", gdtBytes)
	}
	gdt := make([]byte, gdtBytes)
	if _, err := f.ReadAt(gdt, int64(gdtOffset)); err != nil {
		return nil, fmt.Errorf("read group descriptor table: %w", err)
	}

	inodeTables := make([]uint64, groupCount)
	for i := range groupCount {
		off := i * descSize
		tbl := uint64(le.Uint32(gdt[off+0x08 : off+0x0C]))
		if descSize >= 64 {
			tbl |= uint64(le.Uint32(gdt[off+0x28:off+0x2C])) << 32
		}
		if tbl >= blocksCount {
			return nil, fmt.Errorf("group %d inode table block %d out of range", i, tbl)
		}
		inodeTables[i] = tbl
	}

	return &ext4Reader{
		f:              f,
		imgSize:        imgSize,
		blockSize:      bSize,
		blocksCount:    blocksCount,
		inodesCount:    inodesCount,
		inodesPerGroup: inodesPerGroup,
		inodeSize:      inodeSize,
		is64Bit:        incompat&ext4Incompat64Bit != 0,
		hugeFile:       roCompat&ext4ROCompatHugeFile != 0,
		largeDir:       incompat&ext4IncompatLargeDir != 0,
		needsRecovery:  incompat&ext4IncompatRecover != 0,
		inodeTables:    inodeTables,
		inodeCacheBuf:  make([]byte, bSize),
		euid:           uint32(os.Geteuid()),
		egid:           uint32(os.Getegid()),
	}, nil
}

func (r *ext4Reader) close() {
	if r.copyBufPtr != nil {
		ext4CopyBufPool.Put(r.copyBufPtr)
		r.copyBufPtr = nil
		r.copyBuf = nil
	}
}

func (r *ext4Reader) getCopyBuf() []byte {
	if r.copyBuf == nil {
		r.copyBufPtr = ext4CopyBufPool.Get().(*[]byte)
		r.copyBuf = *r.copyBufPtr
	}
	return r.copyBuf
}

func (r *ext4Reader) readBlock(blockNum uint64, buf []byte) error {
	if blockNum >= r.blocksCount {
		return fmt.Errorf("block %d out of range (%d)", blockNum, r.blocksCount)
	}
	off := blockNum * r.blockSize
	if off+r.blockSize > r.imgSize {
		return fmt.Errorf("block %d exceeds image size", blockNum)
	}
	_, err := r.f.ReadAt(buf[:r.blockSize], int64(off))
	return err
}

func (r *ext4Reader) readInode(ino uint32) (ext4Inode, error) {
	if ino == 0 || ino > r.inodesCount {
		return ext4Inode{}, fmt.Errorf("inode %d out of range", ino)
	}
	bg := uint64((ino - 1) / r.inodesPerGroup)
	idx := uint64((ino - 1) % r.inodesPerGroup)
	if bg >= uint64(len(r.inodeTables)) {
		return ext4Inode{}, fmt.Errorf("block group %d out of range", bg)
	}
	off := r.inodeTables[bg]*r.blockSize + idx*r.inodeSize
	readLen := min(r.inodeSize, 160)
	if off+readLen > r.imgSize {
		return ext4Inode{}, fmt.Errorf("inode %d offset out of range", ino)
	}
	blkNum := off / r.blockSize
	inBlkOff := off % r.blockSize
	var raw []byte
	if inBlkOff+readLen <= r.blockSize {
		if !r.inodeCacheValid || r.inodeCacheBlock != blkNum {
			r.inodeCacheValid = false
			if err := r.readBlock(blkNum, r.inodeCacheBuf); err != nil {
				return ext4Inode{}, fmt.Errorf("read inode %d: %w", ino, err)
			}
			r.inodeCacheBlock = blkNum
			r.inodeCacheValid = true
		}
		raw = r.inodeCacheBuf[inBlkOff : inBlkOff+readLen]
	} else {
		var stackRaw [160]byte
		if _, err := r.f.ReadAt(stackRaw[:readLen], int64(off)); err != nil {
			return ext4Inode{}, fmt.Errorf("read inode %d: %w", ino, err)
		}
		raw = stackRaw[:readLen]
	}
	le := binary.LittleEndian
	mode := le.Uint16(raw[0x00:0x02])
	uid := uint32(le.Uint16(raw[0x02:0x04])) | (uint32(le.Uint16(raw[0x78:0x7A])) << 16)
	gid := uint32(le.Uint16(raw[0x18:0x1A])) | (uint32(le.Uint16(raw[0x7A:0x7C])) << 16)
	size := uint64(le.Uint32(raw[0x04:0x08]))
	if mode&ext4ModeMask == ext4ModeReg || (r.largeDir && mode&ext4ModeMask == ext4ModeDir) {
		size |= uint64(le.Uint32(raw[0x6C:0x70])) << 32
	}
	flags := le.Uint32(raw[0x20:0x24])
	blocks := uint64(le.Uint32(raw[0x1C:0x20]))
	if r.hugeFile {
		blocks |= uint64(le.Uint16(raw[0x74:0x76])) << 32
	}
	fileACL := uint64(le.Uint32(raw[0x68:0x6C]))
	if r.is64Bit {
		fileACL |= uint64(le.Uint16(raw[0x76:0x78])) << 32
	}
	mtimeSec := int64(int32(le.Uint32(raw[0x10:0x14])))
	var mtimeNsec int64
	if len(raw) >= 0x8C && 0x80+int(le.Uint16(raw[0x80:0x82])) >= 0x8C {
		extra := le.Uint32(raw[0x88:0x8C])
		mtimeSec += int64(extra&0x3) << 32
		mtimeNsec = int64(extra >> 2)
	}
	in := ext4Inode{
		ino:     ino,
		mode:    mode,
		uid:     uid,
		gid:     gid,
		size:    size,
		blocks:  blocks,
		fileACL: fileACL,
		flags:   flags,
		mtime:   time.Unix(mtimeSec, mtimeNsec),
	}
	copy(in.iBlock[:], raw[0x28:0x64])
	return in, nil
}

func (r *ext4Reader) inodeExtents(ctx context.Context, in *ext4Inode, dst []ext4Extent) ([]ext4Extent, error) {
	if in.flags&ext4FlagInlineData != 0 {
		return nil, fmt.Errorf("inode %d uses unsupported inline_data", in.ino)
	}
	if in.flags&ext4FlagExtents == 0 {
		return nil, fmt.Errorf("inode %d does not use extents", in.ino)
	}
	out := dst[:0]
	var visited map[uint64]bool
	if err := r.parseExtentNode(ctx, in.iBlock[:], -1, &visited, &out); err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx)
		}
		return nil, fmt.Errorf("inode %d extents: %w", in.ino, err)
	}
	return out, nil
}

func (r *ext4Reader) parseExtentNode(ctx context.Context, node []byte, expectedDepth int, visited *map[uint64]bool, out *[]ext4Extent) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx)
	}
	if len(node) < 12 {
		return fmt.Errorf("extent header truncated")
	}
	le := binary.LittleEndian
	if magic := le.Uint16(node[0:2]); magic != ext4ExtentMagic {
		return fmt.Errorf("invalid extent magic 0x%x", magic)
	}
	entries := int(le.Uint16(node[2:4]))
	depth := int(le.Uint16(node[6:8]))
	if depth > ext4ExtentMaxDepth {
		return fmt.Errorf("extent depth %d exceeds max %d", depth, ext4ExtentMaxDepth)
	}
	if expectedDepth >= 0 && depth != expectedDepth {
		return fmt.Errorf("unexpected extent depth %d (want %d)", depth, expectedDepth)
	}
	if 12+entries*12 > len(node) {
		return fmt.Errorf("extent entries %d exceed node size %d", entries, len(node))
	}

	if depth == 0 {
		for i := range entries {
			off := 12 + i*12
			logical := uint64(le.Uint32(node[off : off+4]))
			rawLen := le.Uint16(node[off+4 : off+6])
			unwritten := rawLen > ext4ExtentMaxInit
			length := uint64(rawLen)
			if unwritten {
				length = uint64(rawLen - ext4ExtentMaxInit)
			}
			phys := uint64(le.Uint32(node[off+8:off+12])) | (uint64(le.Uint16(node[off+6:off+8])) << 32)
			if length == 0 {
				continue
			}
			if n := len(*out); n > 0 && logical < (*out)[n-1].logicalBlock+(*out)[n-1].length {
				return fmt.Errorf("extents out of order or overlapping at logical block %d", logical)
			}
			if !unwritten && (phys >= r.blocksCount || length > r.blocksCount-phys) {
				return fmt.Errorf("extent phys block %d len %d out of range", phys, length)
			}
			if uint64(len(*out)) >= r.blocksCount {
				return fmt.Errorf("extent count exceeds filesystem block count %d", r.blocksCount)
			}
			*out = append(*out, ext4Extent{
				logicalBlock: logical,
				physBlock:    phys,
				length:       length,
				unwritten:    unwritten,
			})
		}
		return nil
	}

	if *visited == nil {
		*visited = make(map[uint64]bool)
	}
	blkBuf := make([]byte, r.blockSize)
	for i := range entries {
		if ctx.Err() != nil {
			return status.FromContextError(ctx)
		}
		off := 12 + i*12
		childBlock := uint64(le.Uint32(node[off+4:off+8])) | (uint64(le.Uint16(node[off+8:off+10])) << 32)
		if (*visited)[childBlock] {
			return fmt.Errorf("duplicate extent index block %d", childBlock)
		}
		(*visited)[childBlock] = true
		if err := r.readBlock(childBlock, blkBuf); err != nil {
			return err
		}
		if err := r.parseExtentNode(ctx, blkBuf, depth-1, visited, out); err != nil {
			return err
		}
	}
	return nil
}

func (r *ext4Reader) forEachDirEntry(ctx context.Context, in *ext4Inode, fn func(name string, ino uint32) error) error {
	var extBuf [4]ext4Extent
	exts, err := r.inodeExtents(ctx, in, extBuf[:0])
	if err != nil {
		return err
	}
	le := binary.LittleEndian
	blk := make([]byte, r.blockSize)
	var visitedBlocks map[uint64]bool
	if len(exts) > 1 || (len(exts) == 1 && exts[0].length > 1) {
		visitedBlocks = make(map[uint64]bool)
	}
	for _, ext := range exts {
		if ext.unwritten {
			continue
		}
		for b := range ext.length {
			if ctx.Err() != nil {
				return status.FromContextError(ctx)
			}
			fileOff := (ext.logicalBlock + b) * r.blockSize
			if fileOff >= in.size {
				break
			}
			physBlock := ext.physBlock + b
			if visitedBlocks != nil {
				if visitedBlocks[physBlock] {
					return fmt.Errorf("duplicate directory data block %d", physBlock)
				}
				visitedBlocks[physBlock] = true
			}
			if err := r.readBlock(physBlock, blk); err != nil {
				return err
			}
			blkLen := int(r.blockSize)
			if rem := in.size - fileOff; rem < r.blockSize {
				blkLen = int(rem)
			}
			for off := 0; off+8 <= blkLen; {
				entryIno := le.Uint32(blk[off : off+4])
				recLen := int(le.Uint16(blk[off+4 : off+6]))
				nameLen := int(blk[off+6])
				if recLen < 8 || recLen%4 != 0 || off+recLen > blkLen {
					return fmt.Errorf("invalid directory entry rec_len %d at offset %d", recLen, off)
				}
				if entryIno != 0 && nameLen > 0 && 8+nameLen <= recLen {
					name := string(blk[off+8 : off+8+nameLen])
					if isValidEntryName(name) {
						if err := fn(name, entryIno); err != nil {
							return err
						}
					}
				}
				off += recLen
			}
		}
	}
	return nil
}

func (r *ext4Reader) lookupChild(ctx context.Context, dir *ext4Inode, name string) (uint32, error) {
	if r.dirCache != nil {
		if children, ok := r.dirCache[dir.ino]; ok {
			return children[name], nil
		}
		children := make(map[string]uint32)
		cacheable := true
		var found uint32
		err := r.forEachDirEntry(ctx, dir, func(entryName string, ino uint32) error {
			if found == 0 && entryName == name {
				found = ino
			}
			if cacheable {
				if _, exists := children[entryName]; !exists {
					if r.dirCacheEntries+len(children) >= ext4MaxDirCacheEntries {
						cacheable = false
						children = nil
					} else {
						children[entryName] = ino
					}
				}
			}
			if !cacheable && found != 0 {
				return errDirEntryFound
			}
			return nil
		})
		if err != nil && !errors.Is(err, errDirEntryFound) {
			return 0, err
		}
		if cacheable {
			r.dirCache[dir.ino] = children
			r.dirCacheEntries += len(children)
		}
		return found, nil
	}
	var found uint32
	err := r.forEachDirEntry(ctx, dir, func(entryName string, ino uint32) error {
		if entryName == name {
			found = ino
			return errDirEntryFound
		}
		return nil
	})
	if err != nil && !errors.Is(err, errDirEntryFound) {
		return 0, err
	}
	return found, nil
}

func (r *ext4Reader) lookup(ctx context.Context, fsPath string) (ext4Inode, bool, error) {
	cur, err := r.readInode(ext4RootInode)
	if err != nil {
		return ext4Inode{}, false, err
	}
	if fsPath == "." {
		return cur, true, nil
	}
	dirInos := []uint32{ext4RootInode}
	pending := strings.Split(fsPath, "/")
	symlinkCount := 0
	for len(pending) > 0 {
		if ctx.Err() != nil {
			return ext4Inode{}, false, status.FromContextError(ctx)
		}
		part := pending[0]
		pending = pending[1:]
		if part == "" || part == "." {
			continue
		}
		if cur.mode&ext4ModeMask != ext4ModeDir {
			return ext4Inode{}, false, nil
		}
		if part == ".." {
			if len(dirInos) > 1 {
				dirInos = dirInos[:len(dirInos)-1]
				cur, err = r.readInode(dirInos[len(dirInos)-1])
				if err != nil {
					return ext4Inode{}, false, err
				}
			}
			continue
		}
		nextIno, err := r.lookupChild(ctx, &cur, part)
		if err != nil {
			return ext4Inode{}, false, err
		}
		if nextIno == 0 {
			return ext4Inode{}, false, nil
		}
		next, err := r.readInode(nextIno)
		if err != nil {
			return ext4Inode{}, false, err
		}
		// Follow intermediate symlinks (matching debugfs/ext2fs_namei), while
		// leaving a symlink at the final component unfollowed so it is extracted as a link.
		if len(pending) > 0 && next.mode&ext4ModeMask == ext4ModeSymlink {
			symlinkCount++
			if symlinkCount > ext4MaxSymlinkFollow {
				return ext4Inode{}, false, fmt.Errorf("too many symbolic links resolving %q", fsPath)
			}
			target, err := r.readSymlink(ctx, &next)
			if err != nil {
				return ext4Inode{}, false, err
			}
			if strings.HasPrefix(target, "/") {
				dirInos = dirInos[:1]
				cur, err = r.readInode(ext4RootInode)
				if err != nil {
					return ext4Inode{}, false, err
				}
				target = strings.TrimPrefix(target, "/")
			}
			if target != "" {
				pending = append(strings.Split(target, "/"), pending...)
			}
			continue
		}
		cur = next
		dirInos = append(dirInos, nextIno)
	}
	return cur, true, nil
}

func (r *ext4Reader) isFastSymlink(in *ext4Inode) bool {
	if in.size > uint64(len(in.iBlock)) || in.flags&ext4FlagExtents != 0 {
		return false
	}
	var eaBlocks uint64
	if in.fileACL != 0 {
		if in.flags&ext4FlagHugeFile != 0 {
			eaBlocks = 1
		} else {
			eaBlocks = r.blockSize >> 9
		}
	}
	return in.blocks == eaBlocks
}

func (r *ext4Reader) readSymlink(ctx context.Context, in *ext4Inode) (string, error) {
	if in.size > ext4MaxSymlinkBytes {
		return "", fmt.Errorf("symlink target too large (%d bytes)", in.size)
	}
	if r.isFastSymlink(in) {
		return string(in.iBlock[:in.size]), nil
	}
	var extBuf [4]ext4Extent
	exts, err := r.inodeExtents(ctx, in, extBuf[:0])
	if err != nil {
		return "", err
	}
	buf := make([]byte, in.size)
	for _, ext := range exts {
		if ext.unwritten {
			continue
		}
		start := ext.logicalBlock * r.blockSize
		if start >= in.size {
			break
		}
		n := min(ext.length*r.blockSize, in.size-start)
		if _, err := r.f.ReadAt(buf[start:start+n], int64(ext.physBlock*r.blockSize)); err != nil {
			return "", err
		}
	}
	return string(buf), nil
}

func (r *ext4Reader) copyFile(ctx context.Context, in *ext4Inode, dst *os.File) error {
	if in.size > math.MaxInt64 {
		return fmt.Errorf("file size %d exceeds max int64", in.size)
	}
	if in.size == 0 {
		return nil
	}
	var extBuf [4]ext4Extent
	exts, err := r.inodeExtents(ctx, in, extBuf[:0])
	if err != nil {
		return err
	}

	var dstSize uint64
	buf := r.getCopyBuf()
	for _, ext := range exts {
		if ext.unwritten {
			continue
		}
		extStart := ext.logicalBlock * r.blockSize
		if extStart >= in.size {
			break
		}
		extEnd := min(extStart+ext.length*r.blockSize, in.size)
		rem := extEnd - extStart
		physOff := int64(ext.physBlock * r.blockSize)
		dstOff := extStart

		for rem > 0 {
			if ctx.Err() != nil {
				return status.FromContextError(ctx)
			}
			chunk := min(rem, uint64(len(buf)))
			if _, err := r.f.ReadAt(buf[:chunk], physOff); err != nil {
				return err
			}
			if _, err := dst.WriteAt(buf[:chunk], int64(dstOff)); err != nil {
				return err
			}
			r.bytesWritten += chunk
			physOff += int64(chunk)
			dstOff += chunk
			rem -= chunk
		}
		if dstOff > dstSize {
			dstSize = dstOff
		}
	}
	if dstSize < in.size {
		return dst.Truncate(int64(in.size))
	}
	return nil
}

func isValidEntryName(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsRune(name, '/') && !strings.ContainsRune(name, 0)
}

func extractImageGo(ctx context.Context, inputFile, outputDir string, paths []string) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	imgFile, err := os.Open(inputFile)
	if err != nil {
		return status.InternalErrorf("open ext4 image %q: %s", inputFile, err)
	}
	defer imgFile.Close()

	info, err := imgFile.Stat()
	if err != nil {
		return err
	}
	ctx = log.EnrichContext(ctx, "ext4_image", inputFile)
	if err := ImageReaderToDirectory(ctx, imgFile, info.Size(), outputDir, paths); err != nil {
		return status.WrapErrorf(err, "ext4 image %q", inputFile)
	}
	return nil
}

// GoExtractorEnabled reports whether image extraction uses the in-process reader.
func GoExtractorEnabled() bool {
	return *useGoExt4Extractor
}

// ImageReaderToDirectory extracts paths directly from an ext4 image reader.
// The caller retains ownership of the reader.
func ImageReaderToDirectory(ctx context.Context, image io.ReaderAt, size int64, outputDir string, paths []string) error {
	ctx, span := tracing.StartSpan(ctx)
	defer span.End()

	empty, err := isDirEmpty(outputDir)
	if err != nil {
		return err
	}
	if !empty {
		return status.FailedPreconditionError("Unpacking image in non-empty directory is unsupported.")
	}
	reader, err := openExt4Reader(image, size)
	if err != nil {
		return status.InternalErrorf("read ext4 image: %s", err)
	}
	if reader.needsRecovery {
		log.CtxWarningf(ctx, "Extracting ext4 image with needs_recovery flag set; uncheckpointed journal data may be missing")
	}
	defer func() {
		if reader.bytesWritten > 0 {
			metrics.FirecrackerWorkspaceExtractedBytes.Add(float64(reader.bytesWritten))
		}
		reader.close()
	}()
	if len(paths) > 1 {
		reader.dirCache = make(map[uint32]map[string]uint32)
	}

	outRoot, err := os.OpenRoot(outputDir)
	if err != nil {
		return status.InternalErrorf("open output dir %q: %s", outputDir, err)
	}
	defer outRoot.Close()

	for _, p := range paths {
		if ctx.Err() != nil {
			return status.FromContextError(ctx)
		}
		cleaned := strings.TrimPrefix(path.Clean("/"+p), "/")
		fsPath := cleaned
		if fsPath == "" {
			fsPath = "."
		}
		in, found, err := reader.lookup(ctx, fsPath)
		if err != nil {
			if ctx.Err() != nil {
				return status.FromContextError(ctx)
			}
			return status.InternalErrorf("lookup %q in ext4 image: %s", fsPath, err)
		}
		// Skip nonexistent paths without creating empty parent directories.
		if !found {
			continue
		}
		visitedDirs := make(map[uint32]bool)
		if fsPath == "." {
			if err := extractInode(ctx, reader, outRoot, "", ".", &in, visitedDirs, 0); err != nil {
				return err
			}
			continue
		}
		targetRoot := outRoot
		name := fsPath
		if parent := path.Dir(fsPath); parent != "." {
			parentRoot, ok, err := ensureParentDir(outRoot, parent)
			if err != nil {
				return status.InternalErrorf("make parent dir %q: %s", parent, err)
			}
			if !ok {
				log.CtxWarningf(ctx, "Skipping ext4 output %q: parent %q exists as non-directory", fsPath, parent)
				continue
			}
			targetRoot = parentRoot
			name = path.Base(fsPath)
		}
		err = extractInode(ctx, reader, targetRoot, "", name, &in, visitedDirs, 0)
		if targetRoot != outRoot {
			targetRoot.Close()
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// ensureParentDir creates and opens parent inside outRoot without following
// symlinks. Returns ok=false if any existing path component is not a directory.
func ensureParentDir(outRoot *os.Root, parent string) (*os.Root, bool, error) {
	cur := outRoot
	for part := range strings.SplitSeq(parent, "/") {
		if err := cur.Mkdir(part, 0755); err != nil {
			if !errors.Is(err, fs.ErrExist) {
				if cur != outRoot {
					cur.Close()
				}
				return nil, false, err
			}
			info, lstatErr := cur.Lstat(part)
			if lstatErr != nil {
				if cur != outRoot {
					cur.Close()
				}
				return nil, false, lstatErr
			}
			if !info.IsDir() {
				if cur != outRoot {
					cur.Close()
				}
				return nil, false, nil
			}
		}
		next, err := cur.OpenRoot(part)
		if cur != outRoot {
			cur.Close()
		}
		if err != nil {
			return nil, false, err
		}
		cur = next
	}
	return cur, true, nil
}

func extractInode(ctx context.Context, r *ext4Reader, dirRoot *os.Root, relPrefix, name string, in *ext4Inode, visitedDirs map[uint32]bool, depth int) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx)
	}
	if depth > ext4MaxDirDepth {
		return status.InternalErrorf("directory depth exceeds maximum %d", ext4MaxDirDepth)
	}
	target := name
	if relPrefix != "" {
		target = relPrefix + "/" + name
	}

	switch in.mode & ext4ModeMask {
	case ext4ModeDir:
		if visitedDirs[in.ino] {
			return nil
		}
		visitedDirs[in.ino] = true
		subRoot := dirRoot
		subPrefix := relPrefix
		if name != "." {
			// Always use 0755 for directories; callers do not preserve guest directory modes or mtimes.
			if err := dirRoot.Mkdir(target, 0755); err != nil {
				if !errors.Is(err, fs.ErrExist) {
					return status.InternalErrorf("mkdir %q: %s", target, err)
				}
				existing, lstatErr := dirRoot.Lstat(target)
				if lstatErr != nil {
					return status.InternalErrorf("lstat %q: %s", target, lstatErr)
				}
				if !existing.IsDir() {
					return nil
				}
			} else if err := r.maybeChown(ctx, func(uid, gid int) error {
				return dirRoot.Lchown(target, uid, gid)
			}, target, in.uid, in.gid); err != nil {
				return status.InternalErrorf("chown %q: %s", target, err)
			}
			if depth < ext4MaxRootFDs {
				var err error
				subRoot, err = dirRoot.OpenRoot(target)
				if err != nil {
					return status.InternalErrorf("open dir %q: %s", target, err)
				}
				defer subRoot.Close()
				subPrefix = ""
			} else {
				subPrefix = target
			}
		}
		var cbErr error
		err := r.forEachDirEntry(ctx, in, func(entryName string, entryIno uint32) error {
			childInode, err := r.readInode(entryIno)
			if err != nil {
				cbErr = status.InternalErrorf("read inode %d (%q): %s", entryIno, entryName, err)
				return cbErr
			}
			if err := extractInode(ctx, r, subRoot, subPrefix, entryName, &childInode, visitedDirs, depth+1); err != nil {
				cbErr = err
				return cbErr
			}
			return nil
		})
		if cbErr != nil {
			return cbErr
		}
		if err != nil {
			if ctx.Err() != nil {
				return status.FromContextError(ctx)
			}
			return status.InternalErrorf("readdir %q in ext4 image: %s", target, err)
		}
		return nil

	case ext4ModeSymlink:
		linkTarget, err := r.readSymlink(ctx, in)
		if err != nil {
			if ctx.Err() != nil {
				return status.FromContextError(ctx)
			}
			return status.InternalErrorf("readlink %q in ext4 image: %s", target, err)
		}
		if linkTarget == "" || strings.ContainsRune(linkTarget, 0) {
			log.CtxWarningf(ctx, "Skipping ext4 symlink %q with invalid target", target)
			return nil
		}
		if err := dirRoot.Symlink(linkTarget, target); err != nil {
			if errors.Is(err, fs.ErrExist) {
				return nil
			}
			return status.InternalErrorf("symlink %q -> %q: %s", target, linkTarget, err)
		}
		if err := r.maybeChown(ctx, func(uid, gid int) error {
			return dirRoot.Lchown(target, uid, gid)
		}, target, in.uid, in.gid); err != nil {
			return status.InternalErrorf("chown %q: %s", target, err)
		}
		return nil

	case ext4ModeReg:
		// Mask off setuid/setgid/sticky bits for untrusted images.
		perm := os.FileMode(in.mode & 0o777)
		dst, err := dirRoot.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
		if err != nil {
			if errors.Is(err, fs.ErrExist) {
				return nil
			}
			return status.InternalErrorf("create %q: %s", target, err)
		}
		copyErr := r.copyFile(ctx, in, dst)
		chownErr := r.maybeChown(ctx, dst.Chown, target, in.uid, in.gid)
		chmodErr := dst.Chmod(perm)
		// Preserve mtime; guest workspace mounts use MS_NOATIME so atime is ignored.
		chtimesErr := setFileMtime(dst, in.mtime)
		closeErr := dst.Close()
		if copyErr != nil {
			if ctx.Err() != nil {
				return status.FromContextError(ctx)
			}
			return status.InternalErrorf("copy %q from ext4 image: %s", target, copyErr)
		}
		if chownErr != nil {
			return status.InternalErrorf("chown %q: %s", target, chownErr)
		}
		if chmodErr != nil {
			return status.InternalErrorf("chmod %q: %s", target, chmodErr)
		}
		if chtimesErr != nil {
			return status.InternalErrorf("chtimes %q: %s", target, chtimesErr)
		}
		if closeErr != nil {
			return status.InternalErrorf("close %q: %s", target, closeErr)
		}
		return nil

	default:
		// Skip special files (FIFOs, sockets, device nodes).
		return nil
	}
}

func (r *ext4Reader) maybeChown(ctx context.Context, chownFn func(int, int) error, target string, uid, gid uint32) error {
	if (uid == r.euid && gid == r.egid) || uid == 0xFFFFFFFF || gid == 0xFFFFFFFF {
		return nil
	}
	if r.euid != 0 {
		if !r.warnedChown {
			r.warnedChown = true
			log.CtxWarningf(ctx, "Cannot restore ext4 ownership (%d:%d on %q) when not running as root", uid, gid, target)
		}
		return nil
	}
	if err := chownFn(int(uid), int(gid)); err != nil {
		if errors.Is(err, unix.EPERM) || errors.Is(err, unix.EINVAL) {
			if !r.warnedChown {
				r.warnedChown = true
				log.CtxWarningf(ctx, "Failed to restore ext4 ownership (%d:%d on %q): %s", uid, gid, target, err)
			}
			return nil
		}
		return err
	}
	return nil
}

func setFileMtime(f *os.File, mtime time.Time) error {
	ts := unix.Timespec{Sec: mtime.Unix(), Nsec: int64(mtime.Nanosecond())}
	times := [2]unix.Timespec{ts, ts}
	fd := f.Fd()
	for {
		_, _, errno := unix.Syscall6(unix.SYS_UTIMENSAT, fd, 0, uintptr(unsafe.Pointer(&times[0])), 0, 0, 0)
		if errno == unix.EINTR {
			continue
		}
		runtime.KeepAlive(f)
		if errno != 0 {
			return errno
		}
		return nil
	}
}
