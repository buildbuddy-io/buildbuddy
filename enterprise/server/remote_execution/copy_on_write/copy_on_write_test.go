package copy_on_write_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/copy_on_write"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/copy_on_write/cow_cgo_testutil"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/filecache"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/snaputil"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/resources"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testmetrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
)

const (
	backingFileSizeBytes int64 = 32 * 1024
)

func init() {
	// Ensure some memory is allocated for the shared LRU.
	if err := resources.Configure(true /*=snapshotSharingEnabled*/); err != nil {
		log.Fatalf("Failed to configure resources: %s", err)
	}
}

func TestMmap(t *testing.T) {
	s, path := newMmap(t)
	testStore(t, s, path)
}

func TestMmap_Digest(t *testing.T) {
	s, _ := newMmap(t)
	actualDigest1, err := s.Digest()
	require.NoError(t, err)
	r, err := interfaces.StoreReader(s)
	require.NoError(t, err)
	expectedDigest, err := digest.Compute(r, repb.DigestFunction_BLAKE3)
	require.NoError(t, err)
	require.Equal(t, expectedDigest, actualDigest1)

	// Write random bytes and test digest again
	randomBuf := randBytes(t, 1024)
	n, err := s.WriteAt(randomBuf, 100)
	require.NoError(t, err)
	require.Equal(t, len(randomBuf), n)
	actualDigest2, err := s.Digest()
	require.NoError(t, err)
	r, err = interfaces.StoreReader(s)
	require.NoError(t, err)
	expectedDigest, err = digest.Compute(r, repb.DigestFunction_BLAKE3)
	require.NoError(t, err)
	require.Equal(t, expectedDigest, actualDigest2)
	require.NotEqual(t, actualDigest1, actualDigest2)

}

func TestMmap_Concurrency(t *testing.T) {
	s, _ := newMmap(t)

	eg := &errgroup.Group{}
	for range 100 {
		eg.Go(func() error {
			s.Source()
			return nil
		})
		eg.Go(func() error {
			buf := make([]byte, 100)
			_, err := rand.Read(buf)
			if err != nil {
				return err
			}
			_, err = s.WriteAt(buf, 0)
			return err
		})
		eg.Go(func() error {
			buf := make([]byte, 100)
			_, err := s.ReadAt(buf, 0)
			return err
		})
		eg.Go(func() error {
			return s.Sync()
		})
		eg.Go(func() error {
			_, err := s.SizeBytes()
			return err
		})
		eg.Go(func() error {
			_, err := s.StartAddress()
			return err
		})
		eg.Go(func() error {
			return s.Fetch()
		})
		eg.Go(func() error {
			// Should be safe to call Unmap at any time. ReadAt / WriteAt should
			// re-map if needed.
			return s.Unmap()
		})
	}
	err := eg.Wait()
	require.NoError(t, err)
	err = s.Close()
	require.NoError(t, err)
}

func TestCOW_Basic(t *testing.T) {
	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	path := makeEmptyTempFile(t, backingFileSizeBytes)
	dataDir := testfs.MakeTempDir(t)
	chunkSizeBytes := backingFileSizeBytes / 2
	s, err := copy_on_write.ConvertFileToCOW(ctx, env, path, chunkSizeBytes, dataDir, "", false, snaputil.ConvertToCOWConcurrency)
	require.NoError(t, err)
	// Don't validate against the backing file, since COWFromFile makes a copy
	// of the underlying file.
	testStore(t, s, "" /*=path*/)
}

func TestCOW_OnWriteHook(t *testing.T) {
	ctx := t.Context()
	env := testenv.GetTestEnv(t)
	dataDir := testfs.MakeTempDir(t)

	chunkSizeBytes := int64(4)
	cow, err := copy_on_write.NewCOWStore(ctx, env, "test", nil, copy_on_write.COWOptions{
		ChunkSizeBytes: chunkSizeBytes,
		TotalSizeBytes: chunkSizeBytes * 4,
		DataDir:        dataDir,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cow.Close()) })

	var events []copy_on_write.WriteEvent
	cow.SetWriteCallback(func(event copy_on_write.WriteEvent) {
		events = append(events, event)
	})

	// Write to the first, third, fourth chunks (skip chunk 2).
	n, err := cow.WriteAt([]byte{1}, 2)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	n, err = cow.WriteAt([]byte{1, 2, 3, 4, 5}, 10)
	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Equal(t, []copy_on_write.WriteEvent{
		{Offset: 2, Length: 1, ChunkIndex: 0},
		{Offset: 10, Length: 2, ChunkIndex: 2},
		{Offset: 12, Length: 3, ChunkIndex: 3},
	}, events)
}

func TestCOW_EagerFetchChunksOption(t *testing.T) {
	flags.Set(t, "executor.enable_remote_snapshot_sharing", false)

	ctx := t.Context()
	env := testenv.GetTestEnv(t)
	fc, err := filecache.NewFileCache(testfs.MakeTempDir(t), 1_000_000, false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, fc.Close()) })
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)

	const chunkSizeBytes = int64(4096)
	digests := make([]*repb.Digest, 3)
	for i := range digests {
		data := bytes.Repeat([]byte{byte(i + 1)}, int(chunkSizeBytes))
		d, err := digest.Compute(bytes.NewReader(data), repb.DigestFunction_BLAKE3)
		require.NoError(t, err)
		digests[i] = d
		path := filepath.Join(testfs.MakeTempDir(t), fmt.Sprintf("chunk-%d", i))
		require.NoError(t, os.WriteFile(path, data, 0644))
		require.NoError(t, fc.AddFile(ctx, &repb.FileNode{Digest: d}, path))
	}

	newStore := func(eagerFetchChunks int) (*copy_on_write.COWStore, []*copy_on_write.Mmap) {
		dataDir := testfs.MakeTempDir(t)
		lru, err := copy_on_write.GetSharedMmapLRU(dataDir)
		require.NoError(t, err)
		chunks := make([]*copy_on_write.Mmap, 0, len(digests))
		for i, d := range digests {
			chunk, err := copy_on_write.NewLazyMmap(ctx, env, dataDir, int64(i)*chunkSizeBytes, d, "", false, lru)
			require.NoError(t, err)
			chunks = append(chunks, chunk)
		}
		cow, err := copy_on_write.NewCOWStore(ctx, env, "test", chunks, copy_on_write.COWOptions{
			ChunkSizeBytes:   chunkSizeBytes,
			TotalSizeBytes:   int64(len(chunks)) * chunkSizeBytes,
			DataDir:          dataDir,
			EagerFetchChunks: eagerFetchChunks,
		})
		require.NoError(t, err)
		return cow, chunks
	}

	enabled, enabledChunks := newStore(1)
	t.Cleanup(func() { require.NoError(t, enabled.Close()) })
	_, err = enabled.ReadAt(make([]byte, 1), 0)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return enabledChunks[1].Source() == snaputil.ChunkSourceLocalFilecache
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, snaputil.ChunkSourceUnmapped, enabledChunks[2].Source())
}

func TestCOW_Concurrency(t *testing.T) {
	const chunkSizeBytes = 1024 * 512
	const fileSizeBytes = chunkSizeBytes * 20

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	path := makeEmptyTempFile(t, backingFileSizeBytes)
	dataDir := testfs.MakeTempDir(t)
	s, err := copy_on_write.ConvertFileToCOW(ctx, env, path, chunkSizeBytes, dataDir, "", false, snaputil.ConvertToCOWConcurrency)
	require.NoError(t, err)

	tester := NewStoreTester(t, s)

	eg := &errgroup.Group{}
	eg.SetLimit(1000)
	for range 10_000 {
		eg.Go(func() error {
			if rand.Float64() < 0.2 {
				tester.WriteRandomRange()
			} else {
				tester.ReadRandomRange()
			}
			return nil
		})
	}

	// Note: Sync will likely be called while the above operations are
	// still in progress, which should be OK.

	err = s.Sync()
	require.NoError(t, err)

	eg.Wait()

	tester.ReadAll()

	err = s.Close()
	require.NoError(t, err)
}

func TestCOW_SparseData(t *testing.T) {
	if runtime.GOOS == "darwin" {
		// Sparse files work a bit differently on macOS, just skip for now.
		t.SkipNow()
	}

	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	// Figure out the IO block size (number of bytes transferred to/from disk
	// for each IO operation). This is the minimum seek size when using seek()
	// with SEEK_DATA.
	tmp := testfs.MakeTempDir(t)
	ioBlockSize := ioBlockSize(t, tmp)
	// Use a chunk size that is a few times larger than the IO block size.
	const blocksPerChunk = 4
	chunkSize := ioBlockSize * blocksPerChunk
	// Write a file consisting of the following chunks:
	// - 0: completely empty
	// - 1: data block at the beginning of the chunk
	// - 2: data block somewhere in the middle of the chunk
	// - 3: data block at the end of the chunk
	chunks := make([][]byte, 4)
	for i := range chunks {
		chunks[i] = make([]byte, chunkSize)
	}
	// chunkData[0]: empty
	chunks[1][0] = 1
	chunks[2][ioBlockSize] = 1
	chunks[3][chunkSize-1] = 1
	data := concatBytes(chunks...)
	dataFilePath := filepath.Join(tmp, "data.bin")
	writeSparseFile(t, dataFilePath, data, ioBlockSize)
	outDir := testfs.MakeTempDir(t)

	// Now split the file.
	c, err := copy_on_write.ConvertFileToCOW(ctx, env, dataFilePath, chunkSize, outDir, "", false, snaputil.ConvertToCOWConcurrency)
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })

	// Inspect the chunk files and ensure they have the expected physical size.
	// Do this before reading through the store: reads go through a shared
	// mmap, and on tmpfs, faulting in a hole allocates a page, so a full read
	// makes every chunk dense.
	for i := range chunks {
		chunkPath := filepath.Join(outDir, strconv.Itoa(i*int(chunkSize)))
		// We wrote one data block per chunk except for the one chunk that was
		// all empty. The empty chunk should not have written a file.
		if i == 0 {
			exists, err := disk.FileExists(context.TODO(), chunkPath)
			require.NoError(t, err)
			require.False(t, exists, "chunk 0 should not exist on disk")
			continue
		}
		nb := numIOBlocks(t, chunkPath)
		require.Equal(t, int64(1), nb, "chunk %d IO block count", i)
	}

	// Make sure the full content matches our buffer.
	dataOut := make([]byte, len(data))
	n, err := c.ReadAt(dataOut, 0)
	require.NoError(t, err)
	require.Equal(t, len(dataOut), n)
	require.Equal(t, data, dataOut)

	// A writable shared mmap read allocates holes on some filesystems. When
	// the same read leaves a scratch sparse file unchanged, verify that reading
	// through the store also preserves the chunk files' sparseness.
	if !mmapReadPreservesHoles(t, outDir, ioBlockSize) {
		for i := 1; i < len(chunks); i++ {
			chunkPath := filepath.Join(outDir, strconv.Itoa(i*int(chunkSize)))
			require.Equal(t, int64(1), numIOBlocks(t, chunkPath), "chunk %d IO block count after read", i)
		}
	}

	// Now write a single data byte to the empty chunk (0), and sync it to disk.
	n, err = c.WriteAt([]byte{1}, 0)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	err = c.SortedChunks()[0].Sync()
	require.NoError(t, err)

	// Make sure we wrote a dirty chunk with the expected contents, and only a
	// single IO block on disk (since we only wrote 1 byte).
	dirtyPath := filepath.Join(outDir, "0.dirty")
	b, err := os.ReadFile(dirtyPath)
	require.NoError(t, err)
	expectedContent := make([]byte, len(chunks[0]))
	expectedContent[0] = 1
	require.Equal(t, expectedContent, b)

	// TODO(http://go/b/3918): figure out why mmap writes create 4 physical
	// blocks on baremetal executors, and assert that only 1 physical block is
	// written (if possible).
	ioBlocksInDirtyFile := numIOBlocks(t, dirtyPath)
	require.True(t, ioBlocksInDirtyFile == 1 || ioBlocksInDirtyFile == 4, "unexpected number of IO blocks (%d)", ioBlocksInDirtyFile)
}

func TestCOW_Resize(t *testing.T) {
	const chunkSize = 2 * 4096
	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	for _, test := range []struct {
		Name             string
		OldSize, NewSize int64
		ExpectError      bool
	}{
		{Name: "AddNewChunkOnly", OldSize: chunkSize, NewSize: chunkSize + 1},
		{Name: "RightPadLastChunk", OldSize: chunkSize + 1, NewSize: chunkSize + 2},
		{Name: "RightPadLastChunkAndAddNewChunk", OldSize: chunkSize + 1, NewSize: chunkSize * 3},
		{Name: "RightPadLastChunkAndAddMultipleNewChunks", OldSize: chunkSize + 1, NewSize: chunkSize * 4},
		{Name: "DecreaseSize", OldSize: chunkSize, NewSize: chunkSize - 1, ExpectError: true},
	} {
		t.Run(test.Name, func(t *testing.T) {
			for range 10 {
				// Start out with a file containing random data
				startBuf := randBytes(t, int(test.OldSize))
				src := makeTempFile(t, startBuf)
				dir := testfs.MakeTempDir(t)
				cow, err := copy_on_write.ConvertFileToCOW(ctx, env, src, chunkSize, dir, "", false, snaputil.ConvertToCOWConcurrency)
				require.NoError(t, err)

				// Resize the COW
				oldSize, err := cow.Resize(test.NewSize)
				if test.ExpectError {
					require.Error(t, err)
					continue
				}
				require.NoError(t, err)
				require.Equal(t, test.OldSize, oldSize)

				// Read random ranges; should match startBuf right-padded with
				// zeroes.
				startRightPad := append(startBuf, make([]byte, test.NewSize-test.OldSize)...)
				for range 10 {
					offset, length := randSubslice(int(test.NewSize))
					b := make([]byte, length)
					_, err := cow.ReadAt(b, int64(offset))
					require.NoError(t, err)
					for j, b := range b {
						require.Equal(t, startRightPad[offset+j], b)
					}
				}

				endBuf := make([]byte, test.NewSize)
				copy(endBuf, startBuf)
				// Fill a random data range in the resized file
				offset, length := randSubslice(int(test.NewSize))
				copy(endBuf[offset:offset+length], randBytes(t, length))
				_, err = cow.WriteAt(endBuf[offset:offset+length], int64(offset))
				require.NoError(t, err)
				// Now read back the whole COW and make sure it matches our
				// expected data.
				cowReader, err := interfaces.StoreReader(cow)
				require.NoError(t, err)
				b, err := io.ReadAll(cowReader)
				require.NoError(t, err)
				require.True(t, bytes.Equal(endBuf, b))

				// Read random ranges again; should match endBuf this time.
				for range 10 {
					offset, length := randSubslice(int(test.NewSize))
					b := make([]byte, length)
					_, err := cow.ReadAt(b, int64(offset))
					require.NoError(t, err)
					for j, b := range b {
						require.Equal(t, endBuf[offset+j], b)
					}
				}
			}
		})
	}
}

func TestCOW_HoleRanges(t *testing.T) {
	const chunkSize = 2 * 4096
	ctx := context.Background()
	env := testenv.GetTestEnv(t)
	src := filepath.Join(testfs.MakeTempDir(t), "sparse.bin")
	f, err := os.Create(src)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(6*chunkSize))
	require.NoError(t, f.Close())
	cow, err := copy_on_write.ConvertFileToCOW(ctx, env, src, chunkSize, testfs.MakeTempDir(t), "", false, snaputil.ConvertToCOWConcurrency)
	require.NoError(t, err)
	t.Cleanup(func() { cow.Close() })
	require.Equal(t, [][2]int64{{0, 6 * chunkSize}}, cow.HoleRanges())

	_, err = cow.WriteAt([]byte{1}, chunkSize+5)
	require.NoError(t, err)
	_, err = cow.WriteAt([]byte{1}, 4*chunkSize)
	require.NoError(t, err)
	require.Equal(t, [][2]int64{{0, chunkSize}, {2 * chunkSize, 4 * chunkSize}, {5 * chunkSize, 6 * chunkSize}}, cow.HoleRanges())

	// Growing the store extends the trailing hole to the new size.
	_, err = cow.Resize(7*chunkSize + 100)
	require.NoError(t, err)
	require.Equal(t, [][2]int64{{0, chunkSize}, {2 * chunkSize, 4 * chunkSize}, {5 * chunkSize, 7*chunkSize + 100}}, cow.HoleRanges())
}

func TestCOW_MmapLRUDoesNotDeadlock(t *testing.T) {
	// Set a relatively small LRU size limit to increase LRU contention.
	flags.Set(t, "executor.mmap_memory_bytes", 64*1024*1024)
	err := resources.Configure(true /*=enableSnapshotSharing*/)
	require.NoError(t, err)
	copy_on_write.ResetSharedLRUForTest()
	copy_on_write.ResetMmmapedBytesMetricForTest()

	ctx := context.Background()
	env := testenv.GetTestEnv(t)

	const fileSize = 200 * 1024 * 1024
	const chunkSize = 4000 * 1024

	f := testfs.CreateTemp(t)
	err = f.Truncate(fileSize)
	require.NoError(t, err)
	path := f.Name()
	err = f.Close()
	require.NoError(t, err)

	chunkDir := testfs.MakeTempDir(t)
	cow, err := copy_on_write.ConvertFileToCOW(ctx, env, path, chunkSize, chunkDir, "", false, snaputil.ConvertToCOWConcurrency)
	require.NoError(t, err)

	var eg errgroup.Group
	eg.SetLimit(100)
	for range 10_000 {
		eg.Go(func() error {
			p := make([]byte, 1)
			offset := rand.Int63n(fileSize - 1)
			r := rand.Float64()
			if r < 0.02 {
				return cow.UnmapChunk(offset)
			} else if r < 0.04 {
				_, err := cow.WriteAt(p, offset)
				return err
			} else {
				_, err := cow.ReadAt(p, offset)
				return err
			}
		})
	}
	err = eg.Wait()
	require.NoError(t, err)

	// Unmap everything again and assert that the LRU accounting is correct.
	err = cow.Close()
	require.NoError(t, err)

	n := testmetrics.GaugeValueForLabels(
		t, metrics.COWSnapshotMemoryMappedBytes,
		prometheus.Labels{metrics.FileName: filepath.Base(chunkDir)})
	require.Equal(t, float64(0), n)
}

func TestCOW_DisableLRUEviction_PreventsSharedLRUEviction(t *testing.T) {
	chunkSizeBytes := int64(32 * 1024 * 1024)
	lruSizeBytes := 2 * chunkSizeBytes

	// Set the size of the shared LRU.
	flags.Set(t, "executor.mmap_memory_bytes", lruSizeBytes)
	err := resources.Configure(true /*=enableSnapshotSharing*/)
	require.NoError(t, err)
	copy_on_write.ResetSharedLRUForTest()
	copy_on_write.ResetMmmapedBytesMetricForTest()

	ctx := t.Context()
	env := testenv.GetTestEnv(t)

	disabledDataDir := testfs.MakeTempDir(t)
	disabledCOW, err := copy_on_write.NewCOWStore(ctx, env, "disabled", nil, copy_on_write.COWOptions{
		ChunkSizeBytes: chunkSizeBytes,
		TotalSizeBytes: chunkSizeBytes,
		DataDir:        disabledDataDir,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, disabledCOW.Close()) })

	// Write to a chunk, which should add it to the shared LRU.
	n, err := disabledCOW.WriteAt([]byte{1}, 0)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	// Disable the shared LRU for the store. The chunk should be removed from the shared LRU.
	disabledCOW.DisableLRUEviction()

	// Initialize a new store, that puts pressure on the shared LRU to begin evicting chunks.
	pressureDataDir := testfs.MakeTempDir(t)
	pressureCOW, err := copy_on_write.NewCOWStore(ctx, env, "pressure", nil, copy_on_write.COWOptions{
		ChunkSizeBytes: chunkSizeBytes,
		TotalSizeBytes: 2 * chunkSizeBytes,
		DataDir:        pressureDataDir,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pressureCOW.Close()) })

	for off := int64(0); off < 2*chunkSizeBytes; off += chunkSizeBytes {
		n, err := pressureCOW.WriteAt([]byte{1}, off)
		require.NoError(t, err)
		require.Equal(t, 1, n)
	}

	// Closing the shared LRU waits for any queued eviction workers. If the
	// disabled store's chunk is still tracked by the LRU, the pressure store's
	// second chunk queues it for eviction and this call lets that eviction run.
	copy_on_write.ResetSharedLRUForTest()

	// The chunk from the first store should not have been evicted, despite
	// being mapped before the pressure store's chunks.
	disabledLabels := prometheus.Labels{metrics.FileName: filepath.Base(disabledDataDir)}
	mappedBytes := testmetrics.GaugeValueForLabels(t, metrics.COWSnapshotMemoryMappedBytes, disabledLabels)
	require.Equal(t, float64(chunkSizeBytes), mappedBytes)
}

func BenchmarkCOW_ReadWritePerformance(b *testing.B) {
	flags.Set(b, "app.log_level", "error")
	log.Configure()

	const chunkSize = 4000 * 1024 // 4MB
	// TODO: figure out a more realistic distribution of read/write size
	const ioSize = 4096
	// Use a relatively small disk size to avoid expensive test setup.
	const diskSize = 64 * 1024 * 1024
	// Read/write a total volume equal to the disk size so that sequential
	// read/write tests don't touch the same block twice.
	const ioCountPerBenchOp = diskSize / ioSize

	ctx := context.Background()
	env := testenv.GetTestEnv(b)

	for _, test := range []struct {
		name string

		// Value 0-1 indicating the approx fraction of data blocks in the
		// initial file (before chunking). Non-data blocks will be empty.
		initialDensity float64

		// Value 0-1 indicating what fraction of requests are reads.
		readFraction float64
		// Whether the requests are done sequentially. The offset will start
		// at 0 and wrap around if needed. Otherwise, requests are random but
		// will be page-aligned.
		sequential bool
	}{
		{
			name:           "SeqWrite_InitiallyEmpty",
			initialDensity: 0,
			readFraction:   0,
			sequential:     true,
		},
		{
			name:           "RandReadWrite_InitiallyEmpty",
			initialDensity: 0,
			readFraction:   0.9,
			sequential:     false,
		},
		{
			name:           "RandReadWrite_InitiallyHalfFull",
			initialDensity: 0.5,
			readFraction:   0.9,
			sequential:     false,
		},
	} {
		order := "Random"
		if test.sequential {
			order = "Sequential"
		}
		name := fmt.Sprintf("%s[D=%.1f,%s:N=%d:R=%.1f/W=%.1f]", test.name, test.initialDensity, order, ioCountPerBenchOp, test.readFraction, 1-test.readFraction)
		b.Run(name, func(b *testing.B) {
			b.StopTimer()
			tmp := testfs.MakeTempDir(b)
			for i := 0; i < b.N; i++ {
				// Set up the initial file and chunk it up into a COW
				f, err := os.CreateTemp(tmp, "")
				require.NoError(b, err)
				err = f.Truncate(diskSize)
				ioBlockSize := ioBlockSize(b, f.Name())

				buf := make([]byte, ioBlockSize*32)
				require.NoError(b, err)
				for off := int64(0); off < diskSize; off += int64(len(buf)) {
					if rand.Float64() >= test.initialDensity {
						continue
					}
					_, err := rand.Read(buf)
					require.NoError(b, err)
					_, err = f.WriteAt(buf, off)
					require.NoError(b, err)
				}
				chunkDir, err := os.MkdirTemp(tmp, "")
				require.NoError(b, err)
				cow, err := copy_on_write.ConvertFileToCOW(ctx, env, f.Name(), chunkSize, chunkDir, "", false, snaputil.ConvertToCOWConcurrency)
				require.NoError(b, err)
				err = os.Remove(f.Name())
				require.NoError(b, err)

				// Prepare read/write bufs
				randBuf := make([]byte, ioSize)
				_, err = rand.Read(randBuf)
				require.NoError(b, err)
				readBuf := make([]byte, ioSize)
				off := int64(0)

				b.StartTimer()
				for range ioCountPerBenchOp {
					if !test.sequential {
						off = rand.Int63n(ioBlockSize)
					}
					if rand.Float64() < test.readFraction {
						_, err := cow.ReadAt(readBuf, off)
						require.NoError(b, err)
					} else {
						_, err := cow.WriteAt(randBuf, off)
						require.NoError(b, err)
					}
					if test.sequential {
						off += ioSize
						off %= diskSize
					}
				}
				b.StopTimer()

				// Clean up so we don't run out of resources mid-bench
				err = cow.Close()
				require.NoError(b, err)
				err = os.RemoveAll(chunkDir)
				require.NoError(b, err)
			}
		})
	}
}

func BenchmarkConvertFileToCOW(b *testing.B) {
	flags.Set(b, "app.log_level", "error")
	log.Configure()

	parentDir := testfs.MakeTempDir(b)
	defer os.RemoveAll(parentDir)
	testfs.MakeDirAll(b, parentDir, b.Name())
	chunkSizeBytes := int64(os.Getpagesize() * 1000) // same as firecracker.cowChunkSizeBytes
	blockSize := ioBlockSize(b, parentDir)
	data := bytes.Repeat([]byte{1, 2, 3}, int(blockSize+117)) // Don't align writes to blocks

	for _, sparsenessRatio := range []float64{0, 0.1, 0.5, 0.9, 0.99, 1} {
		b.Run(fmt.Sprintf("%vSparse", sparsenessRatio), func(b *testing.B) {
			inputPath := filepath.Join(parentDir, b.Name())
			r := rand.New(rand.NewSource(1))
			buf := make([]byte, 100_000_000) // 100MB
			for i := 0; i < len(buf); i += len(data) {
				if r.Float64() >= sparsenessRatio {
					copy(buf[i:], data)
				}
			}
			writeSparseFile(b, inputPath, buf, blockSize)

			b.ResetTimer()
			for range b.N {
				b.StopTimer()
				outputDir, err := os.MkdirTemp(parentDir, "output")
				require.NoError(b, err)
				b.StartTimer()

				_, err = copy_on_write.ConvertFileToCOW(context.Background(), nil, inputPath, chunkSizeBytes, outputDir, "", false, snaputil.ConvertToCOWConcurrency)
				require.NoError(b, err)

				b.StopTimer()
				os.RemoveAll(outputDir)
				b.StartTimer()
			}
			b.StopTimer()
			require.NoError(b, os.Remove(inputPath))
		})
	}
}

func testStore(t *testing.T, s interfaces.Store, path string) {
	size, err := s.SizeBytes()
	require.NoError(t, err, "SizeBytes failed")
	require.Equal(t, backingFileSizeBytes, size, "unexpected SizeBytes")

	// Try writing out of bounds; these should all fail.
	for _, bounds := range []struct{ Offset, Length int64 }{
		{Offset: -1, Length: 0},
		{Offset: -1, Length: 1},
		{Offset: -1, Length: 2},
		{Offset: -1, Length: size + 1},
		{Offset: -1, Length: size + 2},
		{Offset: size, Length: 1},
		{Offset: size, Length: 2},
		{Offset: size - 1, Length: 2},
		{Offset: size - 1, Length: 3},
	} {
		msg := fmt.Sprintf("offset=%d length=%d, file_size=%d should fail and return n=0", bounds.Offset, bounds.Length, size)
		b := make([]byte, bounds.Length)
		n, err := s.ReadAt(b, bounds.Offset)
		require.Equal(t, 0, n, "%s", msg)
		require.Error(t, err, "%s", msg)
		n, err = s.WriteAt(b, bounds.Offset)
		require.Equal(t, 0, n, "%s", msg)
		require.Error(t, err, "%s", msg)
	}

	expectedContent := make([]byte, int(size))
	buf := make([]byte, int(size))
	n := 1 + rand.Intn(50)
	for range n {
		// With equal probability, either (a) read a random range and make sure
		// it matches expectedContent, or (b) write a random range and update
		// our expectedContent for subsequent reads.
		offset, length := randSubslice(len(expectedContent))
		if rand.Float64() > 0.5 {
			n, err := s.ReadAt(buf[:length], int64(offset))
			require.NoError(t, err)
			require.Equal(t, int64(length), int64(n))
			require.Equal(t, expectedContent[offset:offset+length], buf[:length])
		} else {
			_, err := rand.Read(buf[:length])
			require.NoError(t, err)

			n, err := s.WriteAt(buf[:length], int64(offset))
			require.NoError(t, err)
			require.Equal(t, int64(length), int64(n))

			copy(expectedContent[offset:offset+length], buf[:length])
		}
	}
	// Make sure we can sync and close without error.
	err = s.Sync()
	require.NoError(t, err, "Sync failed")

	// Read back the raw backing file using read(2); it should match our
	// expected contents. This is especially important for testing mmap, since
	// Sync() should guarantee that the contents are flushed from memory back
	// to disk.
	if path != "" {
		b, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, expectedContent, b)
	}

	err = s.Close()
	require.NoError(t, err, "Close failed")
}

// StoreTester allows testing IO operations on a store.
//
// It keeps an internal buffer that tracks the store's currently expected
// contents. If a Read ever returns different results than our expected buffer,
// the test fails.
//
// It ensures that any IO operations done on the store match what we would see
// in practice. For example, we may see concurrent writes to individual chunks,
// but not concurrent writes to overlapping byte ranges. VBD (for example)
// supports concurrent reads and writes, but the guest will not concurrently
// issue reads and writes for overlapping byte ranges, because unix
// read()/write() operations are not atomic. UFFD faults are handled in a single
// goroutine so those don't support concurrent reads/writes at all.
type StoreTester struct {
	t         *testing.T
	chunkSize int64

	rangeLock *RangeLock
	Store     interfaces.Store

	mu  sync.RWMutex
	buf []byte
}

// NewStoreTester returns a tester for the given store. The store is expected to
// be initially empty (i.e. all zeroes).
func NewStoreTester(t *testing.T, store interfaces.Store) *StoreTester {
	size, err := store.SizeBytes()
	require.NoError(t, err)
	chunkSize := size
	if cow, ok := store.(*copy_on_write.COWStore); ok {
		chunkSize = cow.ChunkSizeBytes()
	}
	return &StoreTester{
		t:         t,
		Store:     store,
		rangeLock: NewRangeLock(t, size),
		buf:       make([]byte, size),
		chunkSize: chunkSize,
	}
}

func (st *StoreTester) randSubslice() (p []byte, off int64) {
	offset, length := randSubslice(len(st.buf))
	// Limit the slice length to 10 chunks to reduce contention and exercise
	// non-overlapping concurrency more. Also, in practice we won't see read() /
	// write() calls spanning several chunks.
	length = min(length, 10*int(st.chunkSize))
	return make([]byte, length), int64(offset)
}

// ReadRandomRange reads a random byte range within the store and fails the test
// if it fails or if the returned bytes do not match the current expected buffer
// contents.
func (st *StoreTester) ReadRandomRange() {
	p, off := st.randSubslice()
	st.read(p, off)
}

// ReadAll reads all bytes and fails the test if the read fails or if the
// returned bytes do not match the current expected buffer contents.
func (st *StoreTester) ReadAll() {
	st.read(make([]byte, len(st.buf)), 0)
}

func (st *StoreTester) read(p []byte, off int64) {
	unlock := st.rangeLock.RLock(off, int64(len(p)))
	defer unlock()
	_, err := st.Store.ReadAt(p, off)
	require.NoError(st.t, err)
	st.mu.RLock()
	defer st.mu.RUnlock()
	if !bytes.Equal(p, st.buf[off:off+int64(len(p))]) {
		require.FailNowf(st.t, "read unexpected bytes", "offset 0x%x, length 0x%x", off, len(p))
	}
}

// WriteRandomRange writes a random byte range within the store and fails the
// test if it fails.
func (st *StoreTester) WriteRandomRange() {
	p, off := st.randSubslice()
	_, err := rand.Read(p)
	require.NoError(st.t, err)
	unlock := st.rangeLock.Lock(off, int64(len(p)))
	defer unlock()
	_, err = st.Store.WriteAt(p, off)
	require.NoError(st.t, err)

	st.mu.Lock()
	defer st.mu.Unlock()
	copy(st.buf[off:], p)
}

// RangeLock implements byte-range locking.
type RangeLock struct {
	t    *testing.T
	path string
}

func NewRangeLock(t *testing.T, size int64) *RangeLock {
	// fcntl flock implements byte range locking when using "open file
	// description" OFD locking, which are a Linux-specific feature. So we just
	// use that for now rather than implement byte-range locking ourselves in
	// Go. (There doesn't appear to be a library available at the time of
	// writing).
	if runtime.GOOS != "linux" {
		t.Skipf("RangeLock is not implemented on %q", runtime.GOOS)
	}
	require.NotEqual(t, 0, cow_cgo_testutil.F_OFD_SETLKW, "sanity check: F_OFD_SETLKW should be defined")
	path := testfs.MakeTempFile(t, testfs.MakeTempDir(t), "")
	err := os.Truncate(path, size)
	require.NoError(t, err)
	return &RangeLock{t: t, path: path}
}

func (rl *RangeLock) RLock(offset, length int64) (unlock func()) {
	return rl.flock(offset, length, syscall.F_RDLCK)
}

func (rl *RangeLock) Lock(offset, length int64) (unlock func()) {
	return rl.flock(offset, length, syscall.F_WRLCK)
}

func (rl *RangeLock) flock(offset, length int64, typ int16) (unlock func()) {
	f, err := os.OpenFile(rl.path, os.O_RDWR, 0)
	require.NoError(rl.t, err)
	const SEEK_SET = 0
	params := &syscall.Flock_t{
		Type:   typ,
		Start:  offset,
		Len:    length,
		Whence: SEEK_SET,
	}
	err = syscall.FcntlFlock(f.Fd(), cow_cgo_testutil.F_OFD_SETLKW, params)
	require.NoError(rl.t, err)
	return func() {
		err := f.Close()
		require.NoError(rl.t, err)
	}
}

func randBytes(t *testing.T, n int) []byte {
	b := make([]byte, n)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return b
}

// Picks a uniform random subslice of a slice with a given length.
// Returns the offset and length of the subslice.
func randSubslice(sliceLength int) (offset, length int) {
	length = rand.Intn(sliceLength + 1)
	offset = rand.Intn(sliceLength - length + 1)
	return
}

func newMmap(t *testing.T) (*copy_on_write.Mmap, string) {
	ctx := context.Background()
	env := testenv.GetTestEnv(t)

	root := testfs.MakeTempDir(t)
	const offset = 0
	path := filepath.Join(root, fmt.Sprintf("%d", offset))
	err := os.WriteFile(path, make([]byte, backingFileSizeBytes), 0644)
	require.NoError(t, err, "write empty file")

	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	defer f.Close()
	s, err := f.Stat()
	require.NoError(t, err)

	sharedLRU, err := copy_on_write.GetSharedMmapLRU(root)
	require.NoError(t, err)
	mmap, err := copy_on_write.NewMmapFd(ctx, env, root, false /*=dirty*/, int(f.Fd()), int(s.Size()), syscall.PROT_WRITE, offset, snaputil.ChunkSourceLocalFile, "", false, sharedLRU)
	require.NoError(t, err)
	return mmap, path
}

func makeTempFile(t *testing.T, content []byte) string {
	root := testfs.MakeTempDir(t)
	path := filepath.Join(root, "f")
	err := os.WriteFile(path, content, 0644)
	require.NoError(t, err, "write empty file")
	return path
}

func makeEmptyTempFile(t *testing.T, sizeBytes int64) string {
	return makeTempFile(t, make([]byte, sizeBytes))
}

// writeSparseFile writes only the data blocks from b to the given path, so
// that the physical size of the file is minimal while still representing the
// same underlying bytes.
// BenchmarkCOW_FirstWriteToChunk measures the first write to each chunk of a
// store, which copies the chunk before writing to it.
func BenchmarkCOW_FirstWriteToChunk(b *testing.B) {
	flags.Set(b, "app.log_level", "error")
	log.Configure()

	const chunkSize = 4000 * 1024 // same as firecracker.cowChunkSizeBytes
	const numChunks = 64
	ctx := context.Background()
	env := testenv.GetTestEnv(b)
	tmp := testfs.MakeTempDir(b)
	blockSize := ioBlockSize(b, tmp)

	for _, density := range []float64{0, 0.1, 0.5, 1} {
		b.Run(fmt.Sprintf("density=%.1f", density), func(b *testing.B) {
			// Fill the given fraction of the file's blocks with random data.
			buf := make([]byte, chunkSize*numChunks)
			for off := int64(0); off < int64(len(buf)); off += blockSize {
				if rand.Float64() < density {
					_, err := rand.Read(buf[off : off+blockSize])
					require.NoError(b, err)
				}
			}
			path := filepath.Join(tmp, "input")
			writeSparseFile(b, path, buf, blockSize)
			page := make([]byte, os.Getpagesize())

			var elapsed time.Duration
			for range b.N {
				chunkDir, err := os.MkdirTemp(tmp, "")
				require.NoError(b, err)
				cow, err := copy_on_write.ConvertFileToCOW(ctx, env, path, chunkSize, chunkDir, "", false, snaputil.ConvertToCOWConcurrency)
				require.NoError(b, err)

				start := time.Now()
				for i := range numChunks {
					_, err := cow.WriteAt(page, int64(i)*chunkSize)
					require.NoError(b, err)
				}
				elapsed += time.Since(start)

				require.NoError(b, cow.Close())
				require.NoError(b, os.RemoveAll(chunkDir))
			}
			b.ReportMetric(float64(elapsed.Microseconds())/float64(b.N*numChunks), "us/chunk")
		})
	}
}

func writeSparseFile(t testing.TB, path string, b []byte, ioBlockSize int64) {
	f, err := os.Create(path)
	require.NoError(t, err)
	defer f.Close()
	// Truncate to ensure the file has the correct size in case it ends with one
	// or more empty blocks.
	err = f.Truncate(int64(len(b)))
	require.NoError(t, err)
	for off := int64(0); off < int64(len(b)); off += ioBlockSize {
		data := b[off:]
		if int64(len(data)) > ioBlockSize {
			data = data[:ioBlockSize]
		}
		if copy_on_write.IsEmptyOrAllZero(data) {
			continue
		}
		_, err := f.WriteAt(data, off)
		require.NoError(t, err)
	}
}

func numIOBlocks(t *testing.T, path string) int64 {
	s := &syscall.Stat_t{}
	err := syscall.Stat(path, s)
	require.NoError(t, err)
	// stat() always uses 512 bytes for its block size, which may not match the
	// IO block size (block size used by the filesystem).
	// See https://askubuntu.com/a/1308745
	statBlocksPerIOBlock := int64(s.Blksize) / 512
	return s.Blocks / statBlocksPerIOBlock
}

// mmapReadPreservesHoles reports whether reading a writable shared mmap of a
// sparse file increases its allocated block count on this filesystem.
func mmapReadPreservesHoles(t *testing.T, dir string, ioBlockSize int64) bool {
	f, err := os.CreateTemp(dir, ".mmap-read-probe-*")
	require.NoError(t, err)
	defer f.Close()
	defer os.Remove(f.Name())

	size := int(4 * ioBlockSize)
	require.NoError(t, f.Truncate(int64(size)))
	_, err = f.WriteAt([]byte{1}, 0)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	before := numIOBlocks(t, f.Name())
	require.Equal(t, int64(1), before, "probe IO block count before read")

	mapped, err := syscall.Mmap(int(f.Fd()), 0, size, syscall.PROT_WRITE, syscall.MAP_SHARED)
	require.NoError(t, err)
	defer syscall.Munmap(mapped)
	buf := make([]byte, len(mapped))
	copy(buf, mapped)
	require.Equal(t, byte(1), buf[0])
	return numIOBlocks(t, f.Name()) > before
}

func ioBlockSize(t testing.TB, path string) int64 {
	st := &syscall.Stat_t{}
	err := syscall.Stat(path, st)
	require.NoError(t, err)
	return int64(st.Blksize)
}

func concatBytes(chunks ...[]byte) []byte {
	var out []byte
	for _, c := range chunks {
		out = append(out, c...)
	}
	return out
}

func TestAcquireUFFDChunk_KeepsChunksInLRU(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skipf("reading /proc/self/mem is not supported on %q", runtime.GOOS)
	}
	const chunkSize = 4096
	flags.Set(t, "executor.enable_remote_snapshot_sharing", false)
	flags.Set(t, "executor.mmap_memory_bytes", 64*1024*1024)
	flags.Set(t, "executor.uffd_mmap_lru_bytes", int64(2*chunkSize))
	require.NoError(t, resources.Configure(true /*=mmapLRUEnabled*/))
	copy_on_write.ResetUFFDLRUForTest()
	t.Cleanup(copy_on_write.ResetUFFDLRUForTest)
	copy_on_write.ResetMmmapedBytesMetricForTest()

	ctx := t.Context()
	env := testenv.GetTestEnv(t)
	fc, err := filecache.NewFileCache(testfs.MakeTempDir(t), 1_000_000, false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, fc.Close()) })
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)

	const numChunks = 3
	data := make([][]byte, numChunks)
	digests := make([]*repb.Digest, numChunks)
	for i := range numChunks {
		data[i] = bytes.Repeat([]byte{byte(i + 1)}, chunkSize)
		d, err := digest.Compute(bytes.NewReader(data[i]), repb.DigestFunction_BLAKE3)
		require.NoError(t, err)
		digests[i] = d
		path := filepath.Join(testfs.MakeTempDir(t), "chunk")
		require.NoError(t, os.WriteFile(path, data[i], 0644))
		require.NoError(t, fc.AddFile(ctx, &repb.FileNode{Digest: d}, path))
	}
	newStore := func() *copy_on_write.COWStore {
		dir := filepath.Join(testfs.MakeTempDir(t), snaputil.MemoryFileName)
		require.NoError(t, os.Mkdir(dir, 0755))
		lru, err := copy_on_write.GetSharedMmapLRU(dir)
		require.NoError(t, err)
		chunks := make([]*copy_on_write.Mmap, numChunks)
		for i, d := range digests {
			chunks[i], err = copy_on_write.NewLazyMmap(ctx, env, dir, int64(i*chunkSize), d, "", false, lru)
			require.NoError(t, err)
		}
		s, err := copy_on_write.NewCOWStore(ctx, env, "memory", chunks, copy_on_write.COWOptions{DataDir: dir, ChunkSizeBytes: chunkSize, TotalSizeBytes: numChunks * chunkSize})
		require.NoError(t, err)
		s.StopEagerFetch()
		return s
	}
	mappedBytes := func() float64 {
		return testmetrics.GaugeValueForLabels(t, metrics.COWSnapshotMemoryMappedBytes, prometheus.Labels{metrics.FileName: snaputil.MemoryFileName})
	}
	mem, err := os.Open("/proc/self/mem")
	require.NoError(t, err)
	defer mem.Close()
	read := func(addr uintptr) []byte {
		buf := make([]byte, chunkSize)
		_, err := mem.ReadAt(buf, int64(addr))
		require.NoError(t, err)
		return buf
	}
	acquire := func(s *copy_on_write.COWStore, i int) (uintptr, func()) {
		addr, size, release, err := s.AcquireUFFDChunk(uintptr(i * chunkSize))
		require.NoError(t, err)
		require.Equal(t, int64(chunkSize), size)
		require.Equal(t, data[i], read(addr))
		return addr, release
	}

	s := newStore()
	_, release := acquire(s, 0)
	release()
	require.Equal(t, float64(chunkSize), mappedBytes(), "released chunk should stay mapped")

	// Evicting a chunk mid-copy must not unmap it until it is released.
	addr0, release0 := acquire(s, 0)
	_, release = acquire(s, 1)
	release()
	_, release = acquire(s, 2)
	release()
	require.Equal(t, data[0], read(addr0))
	release0()
	require.Eventually(t, func() bool { return mappedBytes() == 2*chunkSize }, 10*time.Second, 10*time.Millisecond)

	require.NoError(t, s.Close())
	// Shared read-only mappings stay cached in the UFFD LRU across stores
	// until evicted or the LRU is closed.
	require.Equal(t, float64(2*chunkSize), mappedBytes())

	// A second store for the same digests reuses the existing shared mappings.
	s2 := newStore()
	addr1a, release1a := acquire(s2, 1)
	s3 := newStore()
	addr1b, release1b := acquire(s3, 1)
	require.Equal(t, addr1a, addr1b, "stores with identical digests should share the same read-only mapping")
	require.Equal(t, float64(2*chunkSize), mappedBytes())
	release1b()
	release1a()
	require.NoError(t, s2.Close())
	require.NoError(t, s3.Close())

	copy_on_write.ResetUFFDLRUForTest()
	require.Equal(t, float64(0), mappedBytes())

	// Without a budget, chunks are unmapped after every copy.
	flags.Set(t, "executor.mmap_memory_bytes", 64*1024*1024)
	flags.Set(t, "executor.uffd_mmap_lru_bytes", int64(0))
	require.NoError(t, resources.Configure(true /*=mmapLRUEnabled*/))
	s = newStore()
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	_, release = acquire(s, 0)
	release()
	require.Equal(t, float64(0), mappedBytes())
}

type sharedMmapTestHarness struct {
	t         *testing.T
	chunkSize int64
	ctx       context.Context
	env       *testenv.TestEnv
	fc        interfaces.FileCache
}

func newSharedMmapTestHarness(t *testing.T, chunkSize, uffdLRUBytes int64) *sharedMmapTestHarness {
	t.Helper()
	flags.Set(t, "executor.enable_remote_snapshot_sharing", false)
	flags.Set(t, "executor.mmap_memory_bytes", 64*1024*1024)
	flags.Set(t, "executor.uffd_mmap_lru_bytes", uffdLRUBytes)
	require.NoError(t, resources.Configure(true /*=mmapLRUEnabled*/))
	copy_on_write.ResetSharedLRUForTest()
	t.Cleanup(copy_on_write.ResetSharedLRUForTest)
	copy_on_write.ResetUFFDLRUForTest()
	t.Cleanup(copy_on_write.ResetUFFDLRUForTest)
	copy_on_write.ResetMmmapedBytesMetricForTest()

	env := testenv.GetTestEnv(t)
	fc, err := filecache.NewFileCache(testfs.MakeTempDir(t), 1_000_000, false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, fc.Close()) })
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)

	return &sharedMmapTestHarness{
		t:         t,
		chunkSize: chunkSize,
		ctx:       t.Context(),
		env:       env,
		fc:        fc,
	}
}

func (h *sharedMmapTestHarness) addChunk(ctx context.Context, fill byte) ([]byte, *repb.Digest, string) {
	h.t.Helper()
	data := bytes.Repeat([]byte{fill}, int(h.chunkSize))
	d, err := digest.Compute(bytes.NewReader(data), repb.DigestFunction_BLAKE3)
	require.NoError(h.t, err)
	srcPath := filepath.Join(testfs.MakeTempDir(h.t), "chunk")
	require.NoError(h.t, os.WriteFile(srcPath, data, 0644))
	require.NoError(h.t, h.fc.AddFile(ctx, &repb.FileNode{Digest: d}, srcPath))
	return data, d, srcPath
}

func (h *sharedMmapTestHarness) newStore(storeCtx context.Context, fileName string, digests []*repb.Digest, remoteEnabled bool) (*copy_on_write.COWStore, string) {
	h.t.Helper()
	dir := filepath.Join(testfs.MakeTempDir(h.t), fileName)
	require.NoError(h.t, os.Mkdir(dir, 0755))
	lru, err := copy_on_write.GetSharedMmapLRU(dir)
	require.NoError(h.t, err)
	chunks := make([]*copy_on_write.Mmap, len(digests))
	for i, d := range digests {
		chunks[i], err = copy_on_write.NewLazyMmap(storeCtx, h.env, dir, int64(i)*h.chunkSize, d, "", remoteEnabled, lru)
		require.NoError(h.t, err)
	}
	s, err := copy_on_write.NewCOWStore(storeCtx, h.env, fileName, chunks, copy_on_write.COWOptions{
		DataDir:        dir,
		ChunkSizeBytes: h.chunkSize,
		TotalSizeBytes: int64(len(digests)) * h.chunkSize,
		RemoteEnabled:  remoteEnabled,
	})
	require.NoError(h.t, err)
	s.StopEagerFetch()
	h.t.Cleanup(func() { require.NoError(h.t, s.Close()) })
	return s, dir
}

func (h *sharedMmapTestHarness) mappedBytes(fileName string) float64 {
	return testmetrics.GaugeValueForLabels(h.t, metrics.COWSnapshotMemoryMappedBytes, prometheus.Labels{metrics.FileName: fileName})
}

func TestCOW_SharedReadOnlyMmap_SharesAcrossStores(t *testing.T) {
	const chunkSize = 4096
	h := newSharedMmapTestHarness(t, chunkSize, chunkSize)
	nsA := h.fc.WithSharedDirectory(h.ctx, "ns_a")
	chunkData, d, _ := h.addChunk(nsA, 0xab)

	s1, dir1 := h.newStore(nsA, "rootfs.ext4", []*repb.Digest{d}, false)
	s2, dir2 := h.newStore(nsA, "rootfs.ext4", []*repb.Digest{d}, false)

	addr1, _, rel1, err := s1.AcquireUFFDChunk(0)
	require.NoError(t, err)
	addr2, _, rel2, err := s2.AcquireUFFDChunk(0)
	require.NoError(t, err)
	require.Equal(t, addr1, addr2)
	rel2()
	rel1()

	buf := make([]byte, chunkSize)
	_, err = s1.ReadAt(buf, 0)
	require.NoError(t, err)
	require.Equal(t, chunkData, buf)
	_, err = s2.ReadAt(buf, 0)
	require.NoError(t, err)
	require.Equal(t, chunkData, buf)

	// Only one shared mapping should exist, and neither store should hardlink
	// the read-only chunk into its dataDir.
	require.Equal(t, float64(chunkSize), h.mappedBytes("rootfs.ext4"))
	_, err = os.Stat(filepath.Join(dir1, copy_on_write.ChunkName(0, false)))
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(filepath.Join(dir2, copy_on_write.ChunkName(0, false)))
	require.True(t, os.IsNotExist(err))
}

func TestCOW_SharedReadOnlyMmap_NamespaceAccessCheck(t *testing.T) {
	const chunkSize = 4096
	h := newSharedMmapTestHarness(t, chunkSize, chunkSize)
	nsA := h.fc.WithSharedDirectory(h.ctx, "ns_a")
	nsB := h.fc.WithSharedDirectory(h.ctx, "ns_b")
	_, d, srcPath := h.addChunk(nsA, 0xab)

	sA, _ := h.newStore(nsA, "rootfs.ext4", []*repb.Digest{d}, false)
	addrA, _, relA, err := sA.AcquireUFFDChunk(0)
	require.NoError(t, err)
	relA()

	// nsB does not have d in filecache and must fail at fetch before reaching
	// the shared mapping; once added to nsB, nsB shares the read-only mapping.
	sB, _ := h.newStore(nsB, "rootfs.ext4", []*repb.Digest{d}, false)
	_, err = sB.ReadAt(make([]byte, chunkSize), 0)
	require.Error(t, err)

	require.NoError(t, h.fc.AddFile(nsB, &repb.FileNode{Digest: d}, srcPath))
	addrB, _, relB, err := sB.AcquireUFFDChunk(0)
	require.NoError(t, err)
	require.Equal(t, addrA, addrB)
	relB()
	require.Equal(t, float64(chunkSize), h.mappedBytes("rootfs.ext4"))
}

func TestCOW_SharedReadOnlyMmap_WriteCopiesToDirty(t *testing.T) {
	const chunkSize = 4096
	h := newSharedMmapTestHarness(t, chunkSize, chunkSize)
	nsA := h.fc.WithSharedDirectory(h.ctx, "ns_a")
	_, d, _ := h.addChunk(nsA, 0xab)

	s1, _ := h.newStore(nsA, "rootfs.ext4", []*repb.Digest{d}, false)
	s2, _ := h.newStore(nsA, "rootfs.ext4", []*repb.Digest{d}, false)

	_, err := s1.WriteAt([]byte{0xcd, 0xef}, 0)
	require.NoError(t, err)

	got1 := make([]byte, 4)
	_, err = s1.ReadAt(got1, 0)
	require.NoError(t, err)
	require.Equal(t, []byte{0xcd, 0xef, 0xab, 0xab}, got1)

	got2 := make([]byte, 4)
	_, err = s2.ReadAt(got2, 0)
	require.NoError(t, err)
	require.Equal(t, []byte{0xab, 0xab, 0xab, 0xab}, got2)
}

func TestCOW_SharedReadOnlyMmap_MixedDirtyAndSharedUFFD(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skipf("reading /proc/self/mem is not supported on %q", runtime.GOOS)
	}
	const chunkSize = 4096
	h := newSharedMmapTestHarness(t, chunkSize, 4*chunkSize)
	nsA := h.fc.WithSharedDirectory(h.ctx, "ns_a")
	_, d0, _ := h.addChunk(nsA, 0xaa)
	data1, d1, _ := h.addChunk(nsA, 0xbb)

	s1, _ := h.newStore(nsA, snaputil.MemoryFileName, []*repb.Digest{d0, d1}, false)
	s2, _ := h.newStore(nsA, snaputil.MemoryFileName, []*repb.Digest{d0, d1}, false)

	// Dirty chunk 0 in s1 while keeping chunk 1 clean and shared.
	_, err := s1.WriteAt([]byte{0x12, 0x34}, 0)
	require.NoError(t, err)

	mem, err := os.Open("/proc/self/mem")
	require.NoError(t, err)
	defer mem.Close()
	readMem := func(addr uintptr, n int) []byte {
		buf := make([]byte, n)
		_, err := mem.ReadAt(buf, int64(addr))
		require.NoError(t, err)
		return buf
	}

	// Chunk 0 (dirty/private in s1) must return s1's private mapping with the
	// written bytes and must not alias s2's shared chunk 0.
	addr1c0, size1c0, rel1c0, err := s1.AcquireUFFDChunk(0)
	require.NoError(t, err)
	defer rel1c0()
	require.Equal(t, int64(chunkSize), size1c0)
	require.Equal(t, []byte{0x12, 0x34, 0xaa, 0xaa}, readMem(addr1c0, 4))

	addr2c0, _, rel2c0, err := s2.AcquireUFFDChunk(0)
	require.NoError(t, err)
	defer rel2c0()
	require.NotEqual(t, addr1c0, addr2c0)
	require.Equal(t, []byte{0xaa, 0xaa, 0xaa, 0xaa}, readMem(addr2c0, 4))

	// Chunk 1 (clean in both stores) must share the same read-only mapping.
	addr1c1, size1c1, rel1c1, err := s1.AcquireUFFDChunk(chunkSize)
	require.NoError(t, err)
	defer rel1c1()
	require.Equal(t, int64(chunkSize), size1c1)
	require.Equal(t, data1, readMem(addr1c1, chunkSize))

	addr2c1, _, rel2c1, err := s2.AcquireUFFDChunk(chunkSize)
	require.NoError(t, err)
	defer rel2c1()
	require.Equal(t, addr1c1, addr2c1)
}

func TestCOW_SharedReadOnlyMmap_SurvivesEviction(t *testing.T) {
	const chunkSize = 4096
	h := newSharedMmapTestHarness(t, chunkSize, chunkSize)
	nsA := h.fc.WithSharedDirectory(h.ctx, "ns_a")
	_, d, _ := h.addChunk(nsA, 0xab)
	_, dEvict, _ := h.addChunk(nsA, 0xee)

	// Both a touched non-pooled store (mTouched) and a FetchAll store with
	// remoteEnabled=true (mPooled, nil ByteStreamClient) must survive eviction
	// from both filecache and the shared MmapLRU without hardlinks or remote
	// cache access, and unlink the evicted cache file once both stores close.
	var pinnedPath string
	t.Cleanup(func() {
		require.NotEmpty(t, pinnedPath)
		require.NoFileExists(t, pinnedPath)
	})
	flags.Set(t, "executor.enable_remote_snapshot_sharing", true)
	mTouched, dirT := h.newStore(nsA, snaputil.MemoryFileName, []*repb.Digest{d}, false)
	_, _, relT, err := mTouched.AcquireUFFDChunk(0)
	require.NoError(t, err)
	relT()

	mPooled, dirP := h.newStore(nsA, snaputil.MemoryFileName, []*repb.Digest{d}, true)
	require.NoError(t, mPooled.FetchAll())
	pinnedPath = mTouched.SortedChunks()[0].Path()
	require.NoFileExists(t, filepath.Join(dirT, copy_on_write.ChunkName(0, false)))
	require.NoFileExists(t, filepath.Join(dirP, copy_on_write.ChunkName(0, false)))

	require.True(t, h.fc.DeleteFile(nsA, &repb.FileNode{Digest: d}))

	// Acquire a second chunk in the 1-chunk UFFD LRU to force eviction of d.
	mEvict, _ := h.newStore(nsA, snaputil.MemoryFileName, []*repb.Digest{dEvict}, false)
	_, _, relE, err := mEvict.AcquireUFFDChunk(0)
	require.NoError(t, err)
	relE()
	require.Eventually(t, func() bool {
		return h.mappedBytes(snaputil.MemoryFileName) == float64(chunkSize)
	}, 5*time.Second, 10*time.Millisecond)

	gotT := make([]byte, 4)
	_, err = mTouched.ReadAt(gotT, 0)
	require.NoError(t, err)
	require.Equal(t, []byte{0xab, 0xab, 0xab, 0xab}, gotT)

	gotP := make([]byte, 4)
	_, err = mPooled.ReadAt(gotP, 0)
	require.NoError(t, err)
	require.Equal(t, []byte{0xab, 0xab, 0xab, 0xab}, gotP)
}

func TestCOW_SharedReadOnlyMmap_LRURecency(t *testing.T) {
	const chunkSize = 4096
	h := newSharedMmapTestHarness(t, chunkSize, 2*chunkSize)
	nsA := h.fc.WithSharedDirectory(h.ctx, "ns_a")
	_, d0, _ := h.addChunk(nsA, 0x01)
	_, d1, _ := h.addChunk(nsA, 0x02)
	_, d2, _ := h.addChunk(nsA, 0x03)

	s, _ := h.newStore(nsA, snaputil.MemoryFileName, []*repb.Digest{d0, d1, d2}, false)

	addr0, _, rel, err := s.AcquireUFFDChunk(0)
	require.NoError(t, err)
	rel()
	_, _, rel, err = s.AcquireUFFDChunk(chunkSize)
	require.NoError(t, err)
	rel()

	// Re-reading chunk 0 after chunk 1 was inserted promotes chunk 0 to MRU,
	// so inserting chunk 2 evicts chunk 1 rather than chunk 0.
	gotAddr0, _, rel, err := s.AcquireUFFDChunk(0)
	require.NoError(t, err)
	require.Equal(t, addr0, gotAddr0)
	rel()

	_, _, rel, err = s.AcquireUFFDChunk(2 * chunkSize)
	require.NoError(t, err)
	rel()
	require.Eventually(t, func() bool {
		return h.mappedBytes(snaputil.MemoryFileName) == float64(2*chunkSize)
	}, 5*time.Second, 10*time.Millisecond)

	gotAddr0After, _, rel, err := s.AcquireUFFDChunk(0)
	require.NoError(t, err)
	require.Equal(t, addr0, gotAddr0After, "recently read chunk 0 should remain mapped")
	rel()
}

func TestCOW_SharedReadOnlyMmap_LocalFileWithDigest(t *testing.T) {
	const chunkSize = 4096
	h := newSharedMmapTestHarness(t, chunkSize, chunkSize)
	nsA := h.fc.WithSharedDirectory(h.ctx, "ns_a")

	localSrc := filepath.Join(testfs.MakeTempDir(t), "local.img")
	localData := append(bytes.Repeat([]byte{0x11}, chunkSize), bytes.Repeat([]byte{0x22}, chunkSize)...)
	require.NoError(t, os.WriteFile(localSrc, localData, 0644))
	localStore, err := copy_on_write.ConvertFileToCOW(nsA, h.env, localSrc, chunkSize, testfs.MakeTempDir(t), "", false, 1)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, localStore.Close()) })
	for _, c := range localStore.SortedChunks() {
		_, err := c.Digest()
		require.NoError(t, err)
		require.NoError(t, c.Unmap())
	}
	gotLocal := make([]byte, len(localData))
	_, err = localStore.ReadAt(gotLocal, 0)
	require.NoError(t, err)
	require.Equal(t, localData, gotLocal)
}

func TestCOW_SharedZeroBuf(t *testing.T) {
	ctx := t.Context()
	newHoleStore := func(chunkSize int64) *copy_on_write.COWStore {
		s, err := copy_on_write.NewCOWStore(ctx, nil, "memory", nil, copy_on_write.COWOptions{
			ChunkSizeBytes:   chunkSize,
			TotalSizeBytes:   2 * chunkSize,
			DataDir:          testfs.MakeTempDir(t),
			MaxMmappedChunks: 4,
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, s.Close()) })
		return s
	}

	const smallChunk = 4096
	s1 := newHoleStore(smallChunk)
	s2 := newHoleStore(smallChunk)

	addr1, size1, rel1, err := s1.AcquireUFFDChunk(0)
	require.NoError(t, err)
	defer rel1()
	addr2, size2, rel2, err := s2.AcquireUFFDChunk(0)
	require.NoError(t, err)
	defer rel2()
	require.Equal(t, int64(smallChunk), size1)
	require.Equal(t, int64(smallChunk), size2)
	require.Equal(t, addr1, addr2)

	// ReadAt on a hole must zero out pre-populated caller buffer bytes.
	buf := bytes.Repeat([]byte{0xff}, smallChunk)
	n, err := s1.ReadAt(buf, 0)
	require.NoError(t, err)
	require.Equal(t, smallChunk, n)
	require.Equal(t, make([]byte, smallChunk), buf)

	// A larger chunk size gets its own shared zero buffer.
	const largeChunk = 4 * 1024 * 1024
	s3 := newHoleStore(largeChunk)
	s4 := newHoleStore(largeChunk)
	addr3, size3, rel3, err := s3.AcquireUFFDChunk(0)
	require.NoError(t, err)
	defer rel3()
	addr4, size4, rel4, err := s4.AcquireUFFDChunk(0)
	require.NoError(t, err)
	defer rel4()
	require.Equal(t, int64(largeChunk), size3)
	require.Equal(t, int64(largeChunk), size4)
	require.Equal(t, addr3, addr4)

	if runtime.GOOS == "linux" {
		mem, err := os.Open("/proc/self/mem")
		require.NoError(t, err)
		defer mem.Close()
		got := make([]byte, largeChunk)
		_, err = mem.ReadAt(got, int64(addr3))
		require.NoError(t, err)
		require.True(t, copy_on_write.IsEmptyOrAllZero(got))
	}
}

func TestCOW_SharedReadOnlyMmap_ConcurrentEviction(t *testing.T) {
	const (
		chunkSize = 4096
		numChunks = 6
	)
	flags.Set(t, "executor.enable_remote_snapshot_sharing", false)
	flags.Set(t, "executor.mmap_memory_bytes", 64*1024*1024)
	// Tight budget forces continuous eviction while concurrent stores acquire
	// and close chunks.
	flags.Set(t, "executor.uffd_mmap_lru_bytes", int64(2*chunkSize))
	require.NoError(t, resources.Configure(true /*=mmapLRUEnabled*/))
	copy_on_write.ResetUFFDLRUForTest()
	t.Cleanup(copy_on_write.ResetUFFDLRUForTest)
	copy_on_write.ResetMmmapedBytesMetricForTest()

	ctx := t.Context()
	env := testenv.GetTestEnv(t)
	fc, err := filecache.NewFileCache(testfs.MakeTempDir(t), 1_000_000, false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, fc.Close()) })
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)

	digests := make([]*repb.Digest, numChunks)
	expected := make([][]byte, numChunks)
	for i := range numChunks {
		expected[i] = bytes.Repeat([]byte{byte(i + 1)}, chunkSize)
		d, err := digest.Compute(bytes.NewReader(expected[i]), repb.DigestFunction_BLAKE3)
		require.NoError(t, err)
		digests[i] = d
		p := filepath.Join(testfs.MakeTempDir(t), "chunk")
		require.NoError(t, os.WriteFile(p, expected[i], 0644))
		require.NoError(t, fc.AddFile(ctx, &repb.FileNode{Digest: d}, p))
	}

	var eg errgroup.Group
	for range 16 {
		eg.Go(func() error {
			for range 20 {
				dir := filepath.Join(testfs.MakeTempDir(t), snaputil.MemoryFileName)
				if err := os.Mkdir(dir, 0755); err != nil {
					return err
				}
				lru, err := copy_on_write.GetSharedMmapLRU(dir)
				if err != nil {
					return err
				}
				chunks := make([]*copy_on_write.Mmap, numChunks)
				for i, d := range digests {
					chunks[i], err = copy_on_write.NewLazyMmap(ctx, env, dir, int64(i*chunkSize), d, "", false, lru)
					if err != nil {
						return err
					}
				}
				s, err := copy_on_write.NewCOWStore(ctx, env, "memory", chunks, copy_on_write.COWOptions{
					DataDir:        dir,
					ChunkSizeBytes: chunkSize,
					TotalSizeBytes: numChunks * chunkSize,
				})
				if err != nil {
					return err
				}
				buf := make([]byte, chunkSize)
				for i := range numChunks {
					_, _, release, err := s.AcquireUFFDChunk(uintptr(i * chunkSize))
					if err != nil {
						_ = s.Close()
						return err
					}
					release()
					if _, err := s.ReadAt(buf, int64(i*chunkSize)); err != nil {
						_ = s.Close()
						return err
					}
					if !bytes.Equal(buf, expected[i]) {
						_ = s.Close()
						return fmt.Errorf("chunk %d content mismatch", i)
					}
				}
				if err := s.Close(); err != nil {
					return err
				}
			}
			return nil
		})
	}
	require.NoError(t, eg.Wait())
	copy_on_write.ResetUFFDLRUForTest()
	require.Equal(t, float64(0), testmetrics.GaugeValueForLabels(t, metrics.COWSnapshotMemoryMappedBytes, prometheus.Labels{metrics.FileName: snaputil.MemoryFileName}))
}

func BenchmarkAcquireUFFDChunk(b *testing.B) {
	flags.Set(b, "app.log_level", "error")
	log.Configure()
	flags.Set(b, "executor.enable_remote_snapshot_sharing", false)

	const (
		chunkSizeBytes = 4000 * 1024 // same as firecracker.cowChunkSizeBytes
		numChunks      = 16
		windowBytes    = 256 * 1024
		numVMs         = 8
	)

	ctx := b.Context()
	env := testenv.GetTestEnv(b)
	fc, err := filecache.NewFileCache(testfs.MakeTempDir(b), 256*1024*1024, false)
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, fc.Close()) })
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)

	digests := make([]*repb.Digest, numChunks)
	tmpDir := testfs.MakeTempDir(b)
	for i := range numChunks {
		data := bytes.Repeat([]byte{byte(i + 1)}, chunkSizeBytes)
		d, err := digest.Compute(bytes.NewReader(data), repb.DigestFunction_BLAKE3)
		require.NoError(b, err)
		digests[i] = d
		p := filepath.Join(tmpDir, fmt.Sprintf("chunk-%d", i))
		require.NoError(b, os.WriteFile(p, data, 0644))
		require.NoError(b, fc.AddFile(ctx, &repb.FileNode{Digest: d}, p))
	}

	newStore := func(tb testing.TB) *copy_on_write.COWStore {
		dir := filepath.Join(testfs.MakeTempDir(tb), snaputil.MemoryFileName)
		require.NoError(tb, os.Mkdir(dir, 0755))
		lru, err := copy_on_write.GetSharedMmapLRU(dir)
		require.NoError(tb, err)
		chunks := make([]*copy_on_write.Mmap, numChunks)
		for i, d := range digests {
			m, err := copy_on_write.NewLazyMmap(ctx, env, dir, int64(i)*chunkSizeBytes, d, "", false, lru)
			require.NoError(tb, err)
			require.NoError(tb, m.Fetch())
			chunks[i] = m
		}
		s, err := copy_on_write.NewCOWStore(ctx, env, "memory", chunks, copy_on_write.COWOptions{
			DataDir:        dir,
			ChunkSizeBytes: chunkSizeBytes,
			TotalSizeBytes: numChunks * chunkSizeBytes,
		})
		require.NoError(tb, err)
		s.StopEagerFetch()
		tb.Cleanup(func() { require.NoError(tb, s.Close()) })
		return s
	}

	for _, tc := range []struct {
		name     string
		lruBytes int64
	}{
		{name: "LRUDisabled", lruBytes: 0},
		{name: "LRUEnabled", lruBytes: 128 * 1024 * 1024},
	} {
		b.Run(tc.name+"/SingleVM", func(b *testing.B) {
			flags.Set(b, "executor.mmap_memory_bytes", 64*1024*1024)
			flags.Set(b, "executor.uffd_mmap_lru_bytes", tc.lruBytes)
			require.NoError(b, resources.Configure(true /*=mmapLRUEnabled*/))
			copy_on_write.ResetUFFDLRUForTest()
			b.Cleanup(copy_on_write.ResetUFFDLRUForTest)

			store := newStore(b)
			b.ResetTimer()
			for i := range b.N {
				off := uintptr((i * windowBytes) % (numChunks * chunkSizeBytes))
				_, _, release, err := store.AcquireUFFDChunk(off)
				if err != nil {
					b.Fatal(err)
				}
				release()
			}
		})

		b.Run(tc.name+"/ConcurrentVMs", func(b *testing.B) {
			flags.Set(b, "executor.mmap_memory_bytes", 64*1024*1024)
			flags.Set(b, "executor.uffd_mmap_lru_bytes", tc.lruBytes)
			require.NoError(b, resources.Configure(true /*=mmapLRUEnabled*/))
			copy_on_write.ResetUFFDLRUForTest()
			b.Cleanup(copy_on_write.ResetUFFDLRUForTest)

			stores := make([]*copy_on_write.COWStore, numVMs)
			for i := range stores {
				stores[i] = newStore(b)
			}
			var vmIdx atomic.Uint64
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				id := int(vmIdx.Add(1)-1) % numVMs
				store := stores[id]
				step := 0
				for pb.Next() {
					off := uintptr((step * windowBytes) % (numChunks * chunkSizeBytes))
					step++
					_, _, release, err := store.AcquireUFFDChunk(off)
					if err != nil {
						b.Error(err)
						return
					}
					release()
				}
			})
		})

		b.Run(tc.name+"/StoreLifecycle", func(b *testing.B) {
			flags.Set(b, "executor.mmap_memory_bytes", 64*1024*1024)
			flags.Set(b, "executor.uffd_mmap_lru_bytes", tc.lruBytes)
			require.NoError(b, resources.Configure(true /*=mmapLRUEnabled*/))
			copy_on_write.ResetUFFDLRUForTest()
			b.Cleanup(copy_on_write.ResetUFFDLRUForTest)

			parentDir := testfs.MakeTempDir(b)
			var storeSeq atomic.Uint64
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					dir := filepath.Join(parentDir, fmt.Sprintf("vm-%d", storeSeq.Add(1)), snaputil.MemoryFileName)
					if err := os.MkdirAll(dir, 0755); err != nil {
						b.Error(err)
						return
					}
					lru, err := copy_on_write.GetSharedMmapLRU(dir)
					if err != nil {
						b.Error(err)
						return
					}
					chunks := make([]*copy_on_write.Mmap, numChunks)
					for i, d := range digests {
						m, err := copy_on_write.NewLazyMmap(ctx, env, dir, int64(i)*chunkSizeBytes, d, "", false, lru)
						if err != nil {
							b.Error(err)
							return
						}
						chunks[i] = m
					}
					s, err := copy_on_write.NewCOWStore(ctx, env, "memory", chunks, copy_on_write.COWOptions{
						DataDir:        dir,
						ChunkSizeBytes: chunkSizeBytes,
						TotalSizeBytes: numChunks * chunkSizeBytes,
					})
					if err != nil {
						b.Error(err)
						return
					}
					s.StopEagerFetch()
					for i := range numChunks {
						_, _, release, err := s.AcquireUFFDChunk(uintptr(i * chunkSizeBytes))
						if err != nil {
							_ = s.Close()
							b.Error(err)
							return
						}
						release()
					}
					if err := s.Close(); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}
