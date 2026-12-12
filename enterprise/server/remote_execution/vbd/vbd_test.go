package vbd_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/vbd"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testmount"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	testmount.RunWithLimitedMountPermissions(m)
}

func TestEmptyVBD(t *testing.T) {
	ctx := context.Background()
	dir := testfs.MakeTempDir(t)
	v, err := vbd.New(nil)
	require.NoError(t, err)
	require.NoError(t, v.Mount(ctx, dir))
	t.Cleanup(func() { require.NoError(t, v.Unmount(ctx)) })

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
	require.Equal(t, int64(0), v.LiveFiles())
	require.Nil(t, v.GetFile(vbd.FileName))
	require.Nil(t, v.File())
	_, err = v.FilePath()
	require.Error(t, err)

	for _, name := range []string{vbd.FileName, "scratchfs", "workspacefs"} {
		f, err := os.CreateTemp(testfs.MakeTempDir(t), "device")
		require.NoError(t, err)
		t.Cleanup(func() { f.Close() })
		require.NoError(t, f.Truncate(4096))

		dev := &FileBlockDevice{f}
		require.NoError(t, v.AddFile(ctx, name, dev))
		require.Equal(t, vbd.BlockDevice(dev), v.GetFile(name))
		if name == vbd.FileName {
			require.Equal(t, vbd.BlockDevice(dev), v.File())
			filePath, err := v.FilePath()
			require.NoError(t, err)
			require.Equal(t, filepath.Join(dir, vbd.FileName), filePath)
		}
		require.Error(t, v.AddFile(ctx, name, dev))

		device, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR, 0)
		require.NoError(t, err)
		_, err = device.WriteAt([]byte(name), 0)
		require.NoError(t, err)
		require.NoError(t, device.Close())

		data := make([]byte, len(name))
		_, err = f.ReadAt(data, 0)
		require.NoError(t, err)
		require.Equal(t, name, string(data))
	}
	require.Equal(t, int64(3), v.LiveFiles())

	v.RemoveFile("workspacefs")
	require.Nil(t, v.GetFile("workspacefs"))
	_, err = os.Stat(filepath.Join(dir, "workspacefs"))
	require.True(t, os.IsNotExist(err))
	require.Eventually(t, func() bool {
		return v.LiveFiles() == 2
	}, 5*time.Second, 10*time.Millisecond)
}

func TestEmptyVBDUnmountWithoutFiles(t *testing.T) {
	ctx := context.Background()
	dir := testfs.MakeTempDir(t)
	v, err := vbd.New(nil)
	require.NoError(t, err)
	require.NoError(t, v.Mount(ctx, dir))
	require.Equal(t, int64(0), v.LiveFiles())
	require.NoError(t, v.Unmount(ctx))
}

func TestVBD(t *testing.T) {
	ctx := context.Background()
	root := testfs.MakeTempDir(t)

	// Set up backing file
	f, err := os.CreateTemp(root, "vbd-*")
	require.NoError(t, err)
	t.Cleanup(func() { f.Close() })
	const fSize = 1024 * 512
	b := make([]byte, fSize)
	copy(b, []byte("Hello world!"))
	_, err = f.Write(b)
	require.NoError(t, err)

	// Mount as VBD
	v, err := vbd.New(&FileBlockDevice{f})
	require.NoError(t, err)
	dir, err := os.MkdirTemp(root, "mount-*")
	require.NoError(t, err)
	err = v.Mount(ctx, dir)
	require.NoError(t, err)
	t.Cleanup(func() {
		err := v.Unmount(ctx)
		require.NoError(t, err)
	})

	// Try stat() on the virtual file
	s, err := os.Stat(filepath.Join(dir, vbd.FileName))
	require.NoError(t, err)
	require.Equal(t, int64(fSize), s.Size())

	// Reusing a name must expose the new device, not a cached old inode.
	for _, content := range []string{"first", "replacement"} {
		backing, err := os.CreateTemp(root, "extra-*")
		require.NoError(t, err)
		_, err = backing.WriteString(content)
		require.NoError(t, err)
		require.NoError(t, backing.Truncate(4096))
		require.NoError(t, v.AddFile(ctx, "workspace", &FileBlockDevice{backing}))
		require.Error(t, v.AddFile(ctx, "workspace", &FileBlockDevice{backing}))
		got, err := os.ReadFile(filepath.Join(dir, "workspace"))
		require.NoError(t, err)
		require.Len(t, got, 4096)
		require.Equal(t, content, string(got[:len(content)]))
		v.RemoveFile("workspace")
		_, err = os.Stat(filepath.Join(dir, "workspace"))
		require.True(t, os.IsNotExist(err))
		require.NoError(t, backing.Close())
	}

	// Try cleaning up VBD mounts while the VBD is mounted; this should succeed,
	// and should not affect our currently mounted VBD.
	err = vbd.CleanStaleMounts()
	require.NoError(t, err)

	// Try random reads and writes to the virtual file
	{
		f, err := os.OpenFile(filepath.Join(dir, vbd.FileName), os.O_RDWR, 0)
		require.NoError(t, err)
		t.Cleanup(func() {
			err := f.Close()
			require.NoError(t, err)
		})

		for i := 1; i <= 100; i++ {
			offset, length := randSubslice(len(b))
			p := make([]byte, length)
			if shouldRead := rand.Intn(2) == 0; shouldRead {
				// Read, randomly choosing between using Seek+Read / ReadAt.
				if shouldSeek := rand.Intn(2) == 0; shouldSeek {
					_, err := f.Seek(int64(offset), 0)
					require.NoError(t, err)
					_, err = f.Read(p)
					require.NoError(t, err)
					require.True(t, bytes.Equal(p, b[offset:offset+length]))
				} else {
					_, err := f.ReadAt(p, int64(offset))
					require.NoError(t, err)
					require.True(t, bytes.Equal(p, b[offset:offset+length]))
				}
			} else {
				// Write
				_, err := rand.Read(p)
				require.NoError(t, err)
				_, err = f.WriteAt(p, int64(offset))
				require.NoError(t, err)
				// Update our expected buffer contents
				copy(b[offset:offset+length], p)
			}
		}
		// Try sync() on the virtual file (this is a NOP for now, but should at
		// least not fail)
		err = f.Sync()
		require.NoError(t, err)
	}
}

// Removed files must be forgotten by the kernel once they're closed, so a
// long-lived mount doesn't accumulate inodes and page cache.
func TestRemoveFileReleasesInode(t *testing.T) {
	ctx := context.Background()
	root := testfs.MakeTempDir(t)
	backing, err := os.Create(filepath.Join(root, "backing"))
	require.NoError(t, err)
	t.Cleanup(func() { backing.Close() })
	require.NoError(t, backing.Truncate(1024*1024))
	store := &FileBlockDevice{backing}

	v, err := vbd.New(store)
	require.NoError(t, err)
	dir := filepath.Join(root, "mount")
	require.NoError(t, v.Mount(ctx, dir))
	t.Cleanup(func() { require.NoError(t, v.Unmount(ctx)) })
	baseline := v.LiveFiles()

	const n = 20
	for i := range n {
		require.NoError(t, v.AddFile(ctx, "workspace", store))
		// Read through the page cache, like copying outputs from the image.
		_, err := os.ReadFile(filepath.Join(dir, "workspace"))
		require.NoError(t, err)

		// Hold the file open across removal, like Firecracker does until the
		// drive is swapped.
		f, err := os.Open(filepath.Join(dir, "workspace"))
		require.NoError(t, err)
		v.RemoveFile("workspace")
		require.Equal(t, baseline+1, v.LiveFiles(), "inode forgotten while still open")
		require.NoError(t, f.Close())

		require.Eventually(t, func() bool {
			return v.LiveFiles() == baseline
		}, 5*time.Second, 10*time.Millisecond, "removed inode %d was not forgotten", i)
	}
}

// Compare workspace attach/detach with an already-mounted scratch device.
// Use -test.cpu to vary the number of concurrent simulated VMs.
func BenchmarkWorkspaceVBD(b *testing.B) {
	for _, reuse := range []bool{false, true} {
		name := "separate_mount"
		if reuse {
			name = "reuse_scratch_mount"
		}
		b.Run(name, func(b *testing.B) {
			ctx := context.Background()
			root := b.TempDir()
			backing, err := os.Create(filepath.Join(root, "backing"))
			require.NoError(b, err)
			b.Cleanup(func() { require.NoError(b, backing.Close()) })
			require.NoError(b, backing.Truncate(4096))
			store := &FileBlockDevice{backing}
			mounts := make(chan *vbd.FS, runtime.GOMAXPROCS(0))
			for i := 0; i < cap(mounts); i++ {
				scratch, err := vbd.New(store)
				require.NoError(b, err)
				require.NoError(b, scratch.Mount(ctx, filepath.Join(root, fmt.Sprint(i))))
				b.Cleanup(func() { require.NoError(b, scratch.Unmount(ctx)) })
				mounts <- scratch
			}
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				scratch := <-mounts
				path, _ := scratch.FilePath() // Mounted during setup.
				mountPath := filepath.Dir(path) + "-workspace"
				path = filepath.Join(filepath.Dir(path), "workspace")
				for pb.Next() {
					var workspace *vbd.FS
					filePath := path
					if reuse {
						if err := scratch.AddFile(ctx, "workspace", store); err != nil {
							b.Error(err)
							return
						}
					} else {
						var err error
						workspace, err = vbd.New(store)
						if err == nil {
							err = workspace.Mount(ctx, mountPath)
						}
						if err != nil {
							b.Error(err)
							return
						}
						filePath = filepath.Join(mountPath, vbd.FileName)
					}
					// Exercise kernel lookup so both paths expose a usable device.
					_, statErr := os.Stat(filePath)
					var unmountErr error
					if reuse {
						scratch.RemoveFile("workspace")
					} else {
						unmountErr = workspace.Unmount(ctx)
					}
					if statErr != nil || unmountErr != nil {
						b.Errorf("lookup: %v; unmount: %v", statErr, unmountErr)
						return
					}
				}
			})
		})
	}
}

type FileBlockDevice struct{ *os.File }

func (f *FileBlockDevice) SizeBytes() (int64, error) {
	s, err := f.File.Stat()
	if err != nil {
		return 0, err
	}
	return s.Size(), nil
}

// Picks a uniform random subslice of a slice with a given length.
// Returns the offset and length of the subslice.
func randSubslice(sliceLength int) (offset, length int) {
	length = rand.Intn(sliceLength + 1)
	offset = rand.Intn(sliceLength - length + 1)
	return
}
