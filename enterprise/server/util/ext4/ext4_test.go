//go:build linux && !android

package ext4_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ext4"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testdigest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testmount"
	"github.com/buildbuddy-io/buildbuddy/server/util/disk"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
)

func TestMain(m *testing.M) {
	if os.Geteuid() != 0 {
		testmount.RunWithLimitedMountPermissions(m)
		return
	}
	os.Exit(m.Run())
}

func randomDir(subDirs []string) string {
	pathParts := []string{}
	i := 0
	for {
		j := rand.Intn(len(subDirs) - i)
		if i+j >= len(subDirs)-1 {
			break
		}
		pathParts = append(pathParts, subDirs[i+j])
		i = i + j
	}
	return filepath.Join(pathParts...)
}

func TestE2E(t *testing.T) {
	ctx := context.Background()
	rootDir := testfs.MakeTempDir(t)
	allowedPaths := []string{"a", "b", "c", "d", "e", "f"}

	// Create a "random" looking directory full of random digests.
	// Save a map of path -> digest hash.
	pathHashMap := make(map[string]string, 0)
	for range 100 {
		parentDir := filepath.Join(rootDir, randomDir(allowedPaths))
		disk.EnsureDirectoryExists(parentDir)
		r, buf := testdigest.RandomCASResourceBuf(t, 1000)
		dest := filepath.Join(parentDir, r.GetDigest().GetHash())
		if err := os.WriteFile(dest, buf, 0644); err != nil {
			t.Fatal(err)
		}
		pathHashMap[dest] = r.GetDigest().GetHash()
	}

	// Make the random directory into an ext4 image.
	imageFile := testfs.MakeTempFile(t, "", "*.img")
	if err := ext4.DirectoryToImageAutoSize(ctx, rootDir, imageFile); err != nil {
		t.Fatal(err)
	}

	// Create a new (empty) directory and unpack the image file to the new directory.
	newRoot := testfs.MakeTempDir(t)
	if err := ext4.ImageToDirectory(ctx, imageFile, newRoot, []string{"/"}); err != nil {
		t.Fatal(err)
	}

	// Ensure that everything in the image, plus the few random files we
	// added manually, is in the new directory.
	for path, hash := range pathHashMap {
		newPath := strings.Replace(path, rootDir, newRoot, 1)
		f, err := os.Open(newPath)
		if err != nil {
			t.Fatal(err)
		}
		d, err := digest.Compute(f, repb.DigestFunction_SHA256, -1)
		if err != nil {
			t.Fatal(err)
		}
		if d.GetHash() != hash {
			t.Fatalf("File content mismatch: %q != %q, %q", d.GetHash(), hash, newPath)
		}
	}
}

func TestDirectoryToImageAutoSize_NonExistentDir(t *testing.T) {
	ctx := context.Background()
	root := testfs.MakeTempDir(t)

	err := ext4.DirectoryToImageAutoSize(ctx, "/does/not/exist", filepath.Join(root, "/image.ext4"))

	require.Error(t, err)
}

func TestDirectoryToImageAutoSize_DanglingSymlink(t *testing.T) {
	ctx := context.Background()
	root := testfs.MakeTempDir(t)
	workspace := testfs.MakeDirAll(t, root, "workspace")
	err := os.Symlink("/does/not/exist", filepath.Join(workspace, "a"))
	require.NoError(t, err)

	err = ext4.DirectoryToImageAutoSize(ctx, workspace, filepath.Join(root, "workspace.ext4"))

	require.NoError(t, err)
}

func TestDirectoryToImageAutoSize_Reproducible(t *testing.T) {
	flags.Set(t, "executor.reproducible_ext4_images", true)
	ctx := t.Context()
	root := testfs.MakeTempDir(t)

	// Build a tree with a nested directory, a symlink, and files with
	// different mtimes, all of which end up in the image metadata. Like a
	// freshly extracted archive, the files keep their creation-time atimes.
	inputDir := testfs.MakeDirAll(t, root, "input")
	testfs.WriteAllFileContents(t, inputDir, map[string]string{
		"a.txt":     "hello",
		"dir/b.txt": "world",
	})
	err := os.Symlink("a.txt", filepath.Join(inputDir, "link"))
	require.NoError(t, err)
	err = os.Chtimes(filepath.Join(inputDir, "a.txt"), time.Now(), time.Unix(1_600_000_000, 0))
	require.NoError(t, err)

	firstImage := filepath.Join(root, "first.ext4")
	err = ext4.DirectoryToImageAutoSize(ctx, inputDir, firstImage)
	require.NoError(t, err)

	// Bump the atime of a file, which also updates its ctime, the way a fresh
	// extraction of the same content on another machine would. Converting the
	// tree again should still produce a byte-identical image, since these
	// timestamps carry no information about the content.
	b := filepath.Join(inputDir, "dir/b.txt")
	info, err := os.Stat(b)
	require.NoError(t, err)
	err = os.Chtimes(b, time.Now().Add(time.Hour), info.ModTime())
	require.NoError(t, err)

	secondImage := filepath.Join(root, "second.ext4")
	err = ext4.DirectoryToImageAutoSize(ctx, inputDir, secondImage)
	require.NoError(t, err)

	firstDigest := fileDigest(t, firstImage)
	secondDigest := fileDigest(t, secondImage)
	require.Equal(t, firstDigest, secondDigest)
}

func fileDigest(t *testing.T, path string) string {
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	d, err := digest.Compute(f, repb.DigestFunction_SHA256, -1)
	require.NoError(t, err)
	return d.GetHash()
}

func TestImageToDirectory(t *testing.T) {
	for _, test := range []struct {
		name     string
		image    map[string]string
		paths    []string
		expected map[string]string
	}{
		{
			name: "passing the root path extracts the whole image",
			image: map[string]string{
				"foo/bar/hello.txt": "hello",
				"world.txt":         "world",
			},
			paths: []string{"/"},
			expected: map[string]string{
				"foo/bar/hello.txt": "hello",
				"world.txt":         "world",
				// ext4 recovery dir
				"lost+found": testfs.EmptyDir,
			},
		},
		{
			name: "file paths are allowed",
			image: map[string]string{
				"ignore.txt":         "IGNORE_ME",
				"foo/hello.txt":      "hello",
				"foo/ignore.txt":     "hello",
				"foo/bar/ignore.txt": "IGNORE_ME",
			},
			paths: []string{"/foo/hello.txt"},
			expected: map[string]string{
				"foo/hello.txt": "hello",
			},
		},
		{
			name: "directory paths are allowed",
			image: map[string]string{
				"parent1/child1/hello.txt":  "hello",
				"parent1/child2/ignore.txt": "IGNORE_ME",
				"parent2/world.txt":         "world",
			},
			paths: []string{"/parent1/child1", "/parent2/"},
			expected: map[string]string{
				"parent1/child1/hello.txt": "hello",
				"parent2/world.txt":        "world",
			},
		},
		{
			name: "nonexistent paths are silently ignored",
			image: map[string]string{
				"parent1/child1/hello.txt": "hello",
				"world.txt":                "world",
			},
			paths: []string{
				"/does_not_exist",
				"/parent1/does_not_exist",
				"/parent1/child1/hello.txt",
			},
			expected: map[string]string{
				"parent1/child1/hello.txt": "hello",
			},
		},
		{
			name: "empty directories are copied",
			image: map[string]string{
				"parent1/emptydir1": testfs.EmptyDir,
				"parent2/emptydir2": testfs.EmptyDir,
				"emptydir3":         testfs.EmptyDir,
			},
			paths: []string{"/parent1/emptydir1", "/parent2", "/emptydir3"},
			expected: map[string]string{
				"parent1/emptydir1": testfs.EmptyDir,
				"parent2/emptydir2": testfs.EmptyDir,
				"emptydir3":         testfs.EmptyDir,
			},
		},
		{
			name: "duplicate paths are allowed",
			image: map[string]string{
				"parent1/hello.txt": "hello",
				"parent2/world.txt": "world",
			},
			paths: []string{"/parent1", "/parent1/hello.txt", "/parent2", "/parent2"},
			expected: map[string]string{
				"parent1/hello.txt": "hello",
				"parent2/world.txt": "world",
			},
		},
		{
			name: "paths not beginning with slash are allowed",
			image: map[string]string{
				"parent1/hello.txt": "hello",
				"parent2/world.txt": "world",
			},
			paths: []string{"parent1"},
			expected: map[string]string{
				"parent1/hello.txt": "hello",
			},
		},
		{
			name: "paths beginning with dotslash are allowed",
			image: map[string]string{
				"parent1/hello.txt": "hello",
				"parent2/world.txt": "world",
			},
			paths: []string{"./parent1"},
			expected: map[string]string{
				"parent1/hello.txt": "hello",
			},
		},
		{
			name: "empty path is the same as root path",
			image: map[string]string{
				"foo/bar/hello.txt": "hello",
				"world.txt":         "world",
			},
			paths: []string{""},
			expected: map[string]string{
				"foo/bar/hello.txt": "hello",
				"world.txt":         "world",
				// ext4 recovery dir
				"lost+found": testfs.EmptyDir,
			},
		},
		{
			name: "dot is the same as root path",
			image: map[string]string{
				"foo/bar/hello.txt": "hello",
				"world.txt":         "world",
			},
			paths: []string{"."},
			expected: map[string]string{
				"foo/bar/hello.txt": "hello",
				"world.txt":         "world",
				// ext4 recovery dir
				"lost+found": testfs.EmptyDir,
			},
		},
	} {
		for _, modeName := range []string{"debugfs", "go", "reader"} {
			t.Run(test.name+"/"+modeName, func(t *testing.T) {
				flags.Set(t, "executor.use_go_ext4_extractor", modeName != "debugfs")
				ctx := context.Background()
				inputDir := testfs.MakeTempDir(t)
				testfs.WriteAllFileContents(t, inputDir, test.image)
				tmp := testfs.MakeTempDir(t)
				imagePath := filepath.Join(tmp, "image.ext4")
				err := ext4.DirectoryToImageAutoSize(ctx, inputDir, imagePath)
				require.NoError(t, err)
				outputDir := testfs.MakeTempDir(t)

				if modeName == "reader" {
					data, readErr := os.ReadFile(imagePath)
					require.NoError(t, readErr)
					require.NoError(t, os.Remove(imagePath))
					err = ext4.ImageReaderToDirectory(ctx, bytes.NewReader(data), int64(len(data)), outputDir, test.paths)
				} else {
					err = ext4.ImageToDirectory(ctx, imagePath, outputDir, test.paths)
				}
				require.NoError(t, err)

				testfs.AssertExactFileContents(t, outputDir, test.expected)
			})
		}
	}
}

func TestImageToDirectory_EditedDirectoryEntries(t *testing.T) {
	// These test cases create an invalid file name by directly editing the
	// block contents of the EXT4 FS. ImageToDirectory must then leave
	// other.txt, which is next to outputDir, unchanged.
	for _, tc := range []struct {
		name       string
		fileName   string
		editedName string
	}{
		{
			name:       "InvalidDuplicateName",
			fileName:   "LINK",
			editedName: "link",
		},
		{
			name:       "InvalidNameContainingSlash",
			fileName:   "xxxother.txt",
			editedName: "../other.txt",
		},
	} {
		for _, useGo := range []bool{false, true} {
			modeName := "debugfs"
			if useGo {
				modeName = "go"
			}
			t.Run(tc.name+"/"+modeName, func(t *testing.T) {
				flags.Set(t, "executor.use_go_ext4_extractor", useGo)
				ctx := t.Context()
				root := testfs.MakeTempDir(t)
				outputDir := testfs.MakeDirAll(t, root, "output")
				testfs.WriteAllFileContents(t, root, map[string]string{
					"other.txt": "original",
					"data.txt":  "data",
				})
				imagePath := filepath.Join(root, "image.ext4")
				// Disable checksums for convenience (realistically, checksums would
				// also need to be computed in order for debugfs to accept the
				// invalid file name).
				cmd := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-O", "^metadata_csum", imagePath, "8M")
				out, err := cmd.CombinedOutput()
				require.NoError(t, err, "%s", out)
				requests := []string{
					"symlink /link ../other.txt",
					fmt.Sprintf("write %s /%s", filepath.Join(root, "data.txt"), tc.fileName),
				}
				cmd = exec.CommandContext(ctx, "/sbin/debugfs", "-w", imagePath)
				cmd.Stdin = strings.NewReader(strings.Join(requests, "\n"))
				out, err = cmd.CombinedOutput()
				require.NoError(t, err, "%s", out)
				image, err := os.ReadFile(imagePath)
				require.NoError(t, err)
				count := bytes.Count(image, []byte(tc.fileName))
				require.Equal(t, 1, count)
				image = bytes.Replace(image, []byte(tc.fileName), []byte(tc.editedName), 1)
				err = os.WriteFile(imagePath, image, 0644)
				require.NoError(t, err)

				err = ext4.ImageToDirectory(ctx, imagePath, outputDir, []string{"/"})
				require.NoError(t, err)

				other := testfs.ReadFileAsString(t, root, "other.txt")
				require.Equal(t, "original", other)
			})
		}
	}
}

func TestImageToDirectory_SymlinksModesAndLargeDir(t *testing.T) {
	ctx := t.Context()
	inputDir := testfs.MakeTempDir(t)
	require.NoError(t, os.WriteFile(filepath.Join(inputDir, "exec.sh"), []byte("#!/bin/sh\necho hi\n"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(inputDir, "readonly.txt"), []byte("ro"), 0444))
	require.NoError(t, os.WriteFile(filepath.Join(inputDir, "empty.txt"), nil, 0644))
	require.NoError(t, os.Symlink("exec.sh", filepath.Join(inputDir, "fast_link")))
	longTarget := strings.Repeat("a/", 40) + "target.txt" // > 60 bytes (slow symlink)
	require.NoError(t, os.Symlink(longTarget, filepath.Join(inputDir, "slow_link")))
	require.NoError(t, os.Symlink("../../outside", filepath.Join(inputDir, "escaping_link")))

	// Create enough files in a subdirectory to span multiple dir blocks / htree.
	manyDir := filepath.Join(inputDir, "many")
	require.NoError(t, os.MkdirAll(manyDir, 0755))
	for i := range 300 {
		name := fmt.Sprintf("file_%04d.txt", i)
		require.NoError(t, os.WriteFile(filepath.Join(manyDir, name), []byte(name), 0644))
	}

	tmp := testfs.MakeTempDir(t)
	imagePath := filepath.Join(tmp, "image.ext4")
	require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imagePath))

	for _, useGo := range []bool{false, true} {
		modeName := "debugfs"
		if useGo {
			modeName = "go"
		}
		t.Run(modeName, func(t *testing.T) {
			flags.Set(t, "executor.use_go_ext4_extractor", useGo)
			outputDir := testfs.MakeTempDir(t)
			require.NoError(t, ext4.ImageToDirectory(ctx, imagePath, outputDir, []string{"/"}))

			info, err := os.Lstat(filepath.Join(outputDir, "exec.sh"))
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0755), info.Mode().Perm())

			info, err = os.Lstat(filepath.Join(outputDir, "readonly.txt"))
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0444), info.Mode().Perm())

			emptyData, err := os.ReadFile(filepath.Join(outputDir, "empty.txt"))
			require.NoError(t, err)
			require.Empty(t, emptyData)

			gotFast, err := os.Readlink(filepath.Join(outputDir, "fast_link"))
			require.NoError(t, err)
			require.Equal(t, "exec.sh", gotFast)

			gotSlow, err := os.Readlink(filepath.Join(outputDir, "slow_link"))
			require.NoError(t, err)
			require.Equal(t, longTarget, gotSlow)

			gotEscaping, err := os.Readlink(filepath.Join(outputDir, "escaping_link"))
			require.NoError(t, err)
			require.Equal(t, "../../outside", gotEscaping)

			for i := range 300 {
				name := fmt.Sprintf("file_%04d.txt", i)
				data, err := os.ReadFile(filepath.Join(outputDir, "many", name))
				require.NoError(t, err)
				require.Equal(t, name, string(data))
			}
		})
	}
}

func TestImageToDirectory_SparseFile(t *testing.T) {
	ctx := t.Context()
	inputDir := testfs.MakeTempDir(t)
	sparsePath := filepath.Join(inputDir, "sparse.bin")
	f, err := os.Create(sparsePath)
	require.NoError(t, err)
	_, err = f.Write([]byte("HEAD"))
	require.NoError(t, err)
	_, err = f.Seek(1024*1024, 0)
	require.NoError(t, err)
	_, err = f.Write([]byte("TAIL"))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	// Also test a file ending in a trailing hole.
	trailingPath := filepath.Join(inputDir, "trailing.bin")
	tf, err := os.Create(trailingPath)
	require.NoError(t, err)
	_, err = tf.Write([]byte("HEAD"))
	require.NoError(t, err)
	require.NoError(t, tf.Truncate(64*1024))
	require.NoError(t, tf.Close())

	tmp := testfs.MakeTempDir(t)
	imagePath := filepath.Join(tmp, "sparse.ext4")
	require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imagePath))

	for _, useGo := range []bool{false, true} {
		modeName := "debugfs"
		if useGo {
			modeName = "go"
		}
		t.Run(modeName, func(t *testing.T) {
			flags.Set(t, "executor.use_go_ext4_extractor", useGo)
			outputDir := testfs.MakeTempDir(t)
			require.NoError(t, ext4.ImageToDirectory(ctx, imagePath, outputDir, []string{"/sparse.bin", "/trailing.bin"}))

			data, err := os.ReadFile(filepath.Join(outputDir, "sparse.bin"))
			require.NoError(t, err)
			require.Len(t, data, 1024*1024+4)
			require.Equal(t, "HEAD", string(data[:4]))
			require.Equal(t, "TAIL", string(data[1024*1024:]))
			for i := 4; i < 1024*1024; i++ {
				if data[i] != 0 {
					t.Fatalf("expected zero byte at offset %d, got %d", i, data[i])
				}
			}

			trailing, err := os.ReadFile(filepath.Join(outputDir, "trailing.bin"))
			require.NoError(t, err)
			require.Len(t, trailing, 64*1024)
			require.Equal(t, "HEAD", string(trailing[:4]))
			for i := 4; i < len(trailing); i++ {
				if trailing[i] != 0 {
					t.Fatalf("expected zero byte at offset %d, got %d", i, trailing[i])
				}
			}
		})
	}
}

func TestImageToDirectory_MalformedImages(t *testing.T) {
	flags.Set(t, "executor.use_go_ext4_extractor", true)
	ctx := t.Context()

	t.Run("CorruptMagic", func(t *testing.T) {
		tmp := testfs.MakeTempDir(t)
		img := filepath.Join(tmp, "bad.ext4")
		require.NoError(t, os.WriteFile(img, make([]byte, 8192), 0644))
		out := testfs.MakeTempDir(t)
		require.Error(t, ext4.ImageToDirectory(ctx, img, out, []string{"/"}))
	})

	t.Run("TooSmall", func(t *testing.T) {
		tmp := testfs.MakeTempDir(t)
		img := filepath.Join(tmp, "tiny.ext4")
		require.NoError(t, os.WriteFile(img, make([]byte, 1024), 0644))
		out := testfs.MakeTempDir(t)
		require.Error(t, ext4.ImageToDirectory(ctx, img, out, []string{"/"}))
	})

	t.Run("TruncatedBeforeGDT", func(t *testing.T) {
		inputDir := testfs.MakeTempDir(t)
		require.NoError(t, os.WriteFile(filepath.Join(inputDir, "a.txt"), []byte("a"), 0644))
		tmp := testfs.MakeTempDir(t)
		img := filepath.Join(tmp, "full.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, img))
		raw, err := os.ReadFile(img)
		require.NoError(t, err)
		trunc := filepath.Join(tmp, "trunc.ext4")
		require.NoError(t, os.WriteFile(trunc, raw[:2048], 0644))
		out := testfs.MakeTempDir(t)
		require.Error(t, ext4.ImageToDirectory(ctx, trunc, out, []string{"/"}))
	})

	t.Run("RandomGarbage", func(t *testing.T) {
		tmp := testfs.MakeTempDir(t)
		img := filepath.Join(tmp, "garbage.ext4")
		garbage := make([]byte, 64*1024)
		for i := range garbage {
			garbage[i] = byte(i % 251)
		}
		require.NoError(t, os.WriteFile(img, garbage, 0644))
		out := testfs.MakeTempDir(t)
		require.Error(t, ext4.ImageToDirectory(ctx, img, out, []string{"/"}))
	})

	t.Run("CorruptGDT", func(t *testing.T) {
		inputDir := testfs.MakeTempDir(t)
		require.NoError(t, os.WriteFile(filepath.Join(inputDir, "a.txt"), []byte("a"), 0644))
		tmp := testfs.MakeTempDir(t)
		img := filepath.Join(tmp, "corrupt_gdt.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, img))
		raw, err := os.ReadFile(img)
		require.NoError(t, err)
		// Block size is 4096, so GDT starts at offset 4096.
		for i := 4096; i < 4096+64; i++ {
			raw[i] = 0xFF
		}
		require.NoError(t, os.WriteFile(img, raw, 0644))
		out := testfs.MakeTempDir(t)
		require.Error(t, ext4.ImageToDirectory(ctx, img, out, []string{"/"}))
	})

	t.Run("ZeroRecLenDirEntry", func(t *testing.T) {
		inputDir := testfs.MakeTempDir(t)
		require.NoError(t, os.WriteFile(filepath.Join(inputDir, "UNIQUE_MARKER_FILE"), []byte("hi"), 0644))
		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "img.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		idx := bytes.Index(raw, []byte("UNIQUE_MARKER_FILE"))
		require.Greater(t, idx, 8)
		// Zero out rec_len (at entry+4..entry+6, which is 4 bytes before name).
		raw[idx-4] = 0
		raw[idx-3] = 0
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		out := testfs.MakeTempDir(t)
		err = ext4.ImageToDirectory(ctx, imgPath, out, []string{"/"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid directory entry rec_len")
	})

	t.Run("DirectoryInodeCycle", func(t *testing.T) {
		inputDir := testfs.MakeTempDir(t)
		require.NoError(t, os.MkdirAll(filepath.Join(inputDir, "CYCLE_DIR_MARKER"), 0755))
		require.NoError(t, os.WriteFile(filepath.Join(inputDir, "ok.txt"), []byte("ok"), 0644))
		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "cycle.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		idx := bytes.Index(raw, []byte("CYCLE_DIR_MARKER"))
		require.Greater(t, idx, 8)
		// Point CYCLE_DIR_MARKER's inode (at entry+0..entry+4, 8 bytes before name) to root inode 2.
		raw[idx-8] = 2
		raw[idx-7] = 0
		raw[idx-6] = 0
		raw[idx-5] = 0
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		out := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, out, []string{"/"}))
		require.Equal(t, "ok", testfs.ReadFileAsString(t, out, "ok.txt"))
	})
	t.Run("UnsupportedIncompatFeature", func(t *testing.T) {
		inputDir := testfs.MakeTempDir(t)
		require.NoError(t, os.WriteFile(filepath.Join(inputDir, "a.txt"), []byte("a"), 0644))
		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "meta_bg.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		// Set EXT4_FEATURE_INCOMPAT_META_BG (0x0010) at superblock offset 0x60 (file offset 1024+0x60).
		raw[1024+0x60] |= 0x10
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		out := testfs.MakeTempDir(t)
		err = ext4.ImageToDirectory(ctx, imgPath, out, []string{"/"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "unsupported ext4 incompat features")
	})

	t.Run("UnsupportedBigAllocFeature", func(t *testing.T) {
		inputDir := testfs.MakeTempDir(t)
		require.NoError(t, os.WriteFile(filepath.Join(inputDir, "a.txt"), []byte("a"), 0644))
		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "bigalloc.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		// Set EXT4_FEATURE_RO_COMPAT_BIGALLOC (0x0200) at superblock offset 0x64 (file offset 1024+0x64).
		raw[1024+0x65] |= 0x02
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		out := testfs.MakeTempDir(t)
		err = ext4.ImageToDirectory(ctx, imgPath, out, []string{"/"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "bigalloc")
	})

	t.Run("Unsupported64KiBBlockSize", func(t *testing.T) {
		inputDir := testfs.MakeTempDir(t)
		require.NoError(t, os.WriteFile(filepath.Join(inputDir, "a.txt"), []byte("a"), 0644))
		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "64k.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		// Set s_log_block_size = 6 (64 KiB) at superblock offset 0x18 (file offset 1024+0x18).
		raw[1024+0x18] = 6
		raw[1024+0x19] = 0
		raw[1024+0x1a] = 0
		raw[1024+0x1b] = 0
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		out := testfs.MakeTempDir(t)
		err = ext4.ImageToDirectory(ctx, imgPath, out, []string{"/"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "unsupported log block size")
	})

	t.Run("CanceledContext", func(t *testing.T) {
		inputDir := testfs.MakeTempDir(t)
		require.NoError(t, os.WriteFile(filepath.Join(inputDir, "a.txt"), []byte("a"), 0644))
		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "cancel.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		out := testfs.MakeTempDir(t)
		err := ext4.ImageToDirectory(canceledCtx, imgPath, out, []string{"/"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "Canceled")
	})

	t.Run("DuplicateExtentIndexBlock", func(t *testing.T) {
		inputDir := testfs.MakeTempDir(t)
		// Create a fragmented file with 10 extents (> 4 inline extents), forcing a depth-1 extent tree.
		f, err := os.Create(filepath.Join(inputDir, "frag.bin"))
		require.NoError(t, err)
		for i := range 10 {
			_, err = f.WriteAt(bytes.Repeat([]byte{byte('A' + i)}, 4096), int64(i*2*4096))
			require.NoError(t, err)
		}
		require.NoError(t, f.Close())

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "dup_idx.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "4096", "-O", "^metadata_csum", "-d", inputDir, imgPath, "8M").CombinedOutput()
		require.NoError(t, err, "%s", out)

		// Find the root depth-1 extent header (magic=0xF30A, entries=1, max=4, depth=1)
		// and duplicate its single index entry so entries=2 both pointing to the same child block.
		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		hdr := []byte{0x0A, 0xF3, 0x01, 0x00, 0x04, 0x00, 0x01, 0x00}
		idx := bytes.Index(raw, hdr)
		require.Greater(t, idx, 0)
		raw[idx+2] = 2 // eh_entries = 2
		copy(raw[idx+24:idx+36], raw[idx+12:idx+24])
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		outDir := testfs.MakeTempDir(t)
		err = ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/frag.bin"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "duplicate extent index block")
	})

	t.Run("OutOfOrderExtents", func(t *testing.T) {
		inputDir := testfs.MakeTempDir(t)
		// Create a 2-extent sparse file: logical block 0 ('A') and logical block 2 ('B').
		f, err := os.Create(filepath.Join(inputDir, "ooo.bin"))
		require.NoError(t, err)
		_, err = f.WriteAt(bytes.Repeat([]byte("A"), 4096), 0)
		require.NoError(t, err)
		_, err = f.WriteAt(bytes.Repeat([]byte("B"), 4096), 2*4096)
		require.NoError(t, err)
		require.NoError(t, f.Close())

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "ooo.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "4096", "-O", "^metadata_csum", "-d", inputDir, imgPath, "8M").CombinedOutput()
		require.NoError(t, err, "%s", out)

		// Find the leaf extent header (magic=0xF30A, entries=2, max=4, depth=0) followed by
		// logical block 0 (len=1) and logical block 2 (len=1), then swap the two 12-byte extents.
		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		hdr := []byte{0x0A, 0xF3, 0x02, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}
		swapped := 0
		for off := 0; ; {
			idx := bytes.Index(raw[off:], hdr)
			if idx < 0 {
				break
			}
			pos := off + idx
			e0 := raw[pos+12 : pos+24]
			e1 := raw[pos+24 : pos+36]
			if bytes.Equal(e0[:6], []byte{0, 0, 0, 0, 1, 0}) && bytes.Equal(e1[:6], []byte{2, 0, 0, 0, 1, 0}) {
				var tmpExt [12]byte
				copy(tmpExt[:], e0)
				copy(e0, e1)
				copy(e1, tmpExt[:])
				swapped++
			}
			off = pos + 1
		}
		require.Equal(t, 1, swapped)
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		outDir := testfs.MakeTempDir(t)
		err = ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/ooo.bin"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "out of order")
	})

	t.Run("ExceedsMaxDirDepth", func(t *testing.T) {
		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "toodeep.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "4096", imgPath, "16M").CombinedOutput()
		require.NoError(t, err, "%s", out)

		// Create 1030 nested directories (> ext4MaxDirDepth = 1024) via debugfs.
		var sb strings.Builder
		for range 1030 {
			sb.WriteString("mkdir a\ncd a\n")
		}
		cmd := exec.CommandContext(ctx, "/sbin/debugfs", "-w", imgPath)
		cmd.Stdin = strings.NewReader(sb.String())
		out, err = cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)

		outDir := testfs.MakeTempDir(t)
		err = ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "directory depth")
	})

	t.Run("DuplicateDirectoryDataBlock", func(t *testing.T) {
		inputDir := testfs.MakeTempDir(t)
		// Create enough files in a directory to span 2 blocks so we can duplicate block 0 onto block 1.
		for i := range 200 {
			name := fmt.Sprintf("entry_%04d_padding_name.txt", i)
			require.NoError(t, os.WriteFile(filepath.Join(inputDir, name), []byte("x"), 0644))
		}

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "dupdir.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "4096", "-O", "^metadata_csum", "-d", inputDir, imgPath, "8M").CombinedOutput()
		require.NoError(t, err, "%s", out)

		// Find root inode (inode 2) extent header with 1 extent of len >= 2 and replace it with
		// 2 extents pointing at the same physical block (logical 0 -> phys P, logical 1 -> phys P).
		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		// Read root inode (inode 2): GDT at block 1 (offset 4096), bg_inode_table_lo at +8.
		inodeTblBlock := uint32(raw[4096+8]) | uint32(raw[4096+9])<<8 | uint32(raw[4096+10])<<16 | uint32(raw[4096+11])<<24
		inodeSize := uint32(raw[1024+0x58]) | uint32(raw[1024+0x59])<<8
		rootInoOff := int(inodeTblBlock)*4096 + int(inodeSize) // inode 2 is index 1
		ib := raw[rootInoOff+0x28 : rootInoOff+0x64]
		require.Equal(t, []byte{0x0A, 0xF3}, ib[0:2]) // extent magic
		// Set eh_entries = 2, extent 0 = (logical 0, len 1, phys P), extent 1 = (logical 1, len 1, phys P).
		ib[2] = 2
		ib[3] = 0
		ib[12+4] = 1
		ib[12+5] = 0
		copy(ib[24:36], ib[12:24])
		ib[24] = 1 // logical block 1
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		outDir := testfs.MakeTempDir(t)
		err = ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "duplicate directory data block")
	})

	t.Run("FastSymlinkIgnoresFileACLHighOn32Bit", func(t *testing.T) {
		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "acl_hi.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "4096", "-O", "^64bit,^metadata_csum", imgPath, "8M").CombinedOutput()
		require.NoError(t, err, "%s", out)

		cmd := exec.CommandContext(ctx, "/sbin/debugfs", "-w", imgPath)
		cmd.Stdin = strings.NewReader("symlink /fastlink target.txt\n")
		out, err = cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)

		// Find fastlink's inode (it contains "target.txt" inline at i_block = inode+0x28) and set
		// l_i_file_acl_high (at inode+0x76) to non-zero on this ^64bit image.
		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		idx := bytes.Index(raw, []byte("target.txt"))
		require.Greater(t, idx, 0x28)
		inoOff := idx - 0x28
		raw[inoOff+0x76] = 1
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/fastlink"}))
		got, err := os.Readlink(filepath.Join(outDir, "fastlink"))
		require.NoError(t, err)
		require.Equal(t, "target.txt", got)
	})

	t.Run("InvalidSymlinkTargetSkipped", func(t *testing.T) {
		inputDir := testfs.MakeTempDir(t)
		require.NoError(t, os.WriteFile(filepath.Join(inputDir, "ok.txt"), []byte("ok"), 0644))
		require.NoError(t, os.Symlink("BAD_TARGET", filepath.Join(inputDir, "badlink")))

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "badlink.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "4096", "-O", "^metadata_csum", "-d", inputDir, imgPath, "8M").CombinedOutput()
		require.NoError(t, err, "%s", out)

		// Put a NUL byte inside BAD_TARGET so os.Symlink would fail with EINVAL if not skipped.
		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		idx := bytes.Index(raw, []byte("BAD_TARGET"))
		require.Greater(t, idx, 0)
		raw[idx+3] = 0
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/"}))
		require.Equal(t, "ok", testfs.ReadFileAsString(t, outDir, "ok.txt"))
		_, err = os.Lstat(filepath.Join(outDir, "badlink"))
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("InvalidDescSize", func(t *testing.T) {
		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "baddesc.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "4096", "-O", "64bit,^metadata_csum", imgPath, "8M").CombinedOutput()
		require.NoError(t, err, "%s", out)

		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		// Set s_desc_size (superblock offset 0xFE) to 2048 (> 1024 max).
		raw[1024+0xFE] = 0x00
		raw[1024+0xFF] = 0x08
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		outDir := testfs.MakeTempDir(t)
		err = ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid group descriptor size")
	})

	t.Run("InvalidBlocksPerGroup", func(t *testing.T) {
		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "badbpg.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "4096", "-O", "^metadata_csum", imgPath, "8M").CombinedOutput()
		require.NoError(t, err, "%s", out)

		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		// Set s_blocks_per_group (superblock offset 0x20) to 1 (not a multiple of 8).
		raw[1024+0x20] = 1
		raw[1024+0x21] = 0
		raw[1024+0x22] = 0
		raw[1024+0x23] = 0
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		outDir := testfs.MakeTempDir(t)
		err = ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid blocks per group")
	})

	t.Run("FileSizeExceedsMaxInt64", func(t *testing.T) {
		inputDir := testfs.MakeTempDir(t)
		require.NoError(t, os.WriteFile(filepath.Join(inputDir, "HUGE_FILE_MARKER"), []byte("x"), 0644))

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "huge.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "4096", "-O", "^metadata_csum", "-d", inputDir, imgPath, "8M").CombinedOutput()
		require.NoError(t, err, "%s", out)

		// Find HUGE_FILE_MARKER's inode number from its directory entry and set i_size_high = 0x80000000 (2^63).
		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		nameIdx := bytes.Index(raw, []byte("HUGE_FILE_MARKER"))
		require.Greater(t, nameIdx, 8)
		ino := uint32(raw[nameIdx-8]) | uint32(raw[nameIdx-7])<<8 | uint32(raw[nameIdx-6])<<16 | uint32(raw[nameIdx-5])<<24
		inodeTblBlock := uint32(raw[4096+8]) | uint32(raw[4096+9])<<8 | uint32(raw[4096+10])<<16 | uint32(raw[4096+11])<<24
		inodeSize := uint32(raw[1024+0x58]) | uint32(raw[1024+0x59])<<8
		inoOff := int(inodeTblBlock)*4096 + int(ino-1)*int(inodeSize)
		// i_size_high is at inode offset 0x6C..0x70.
		raw[inoOff+0x6F] = 0x80
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		outDir := testfs.MakeTempDir(t)
		err = ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/HUGE_FILE_MARKER"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "exceeds max int64")
	})
}

func TestImageToDirectory_Ext4LayoutsAndFeatures(t *testing.T) {
	ctx := t.Context()

	t.Run("BlockSizesAnd64Bit", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			args []string
		}{
			{name: "1KiB_32bit", args: []string{"-b", "1024", "-O", "^64bit"}},
			{name: "2KiB_32bit", args: []string{"-b", "2048", "-O", "^64bit"}},
			{name: "4KiB_64bit", args: []string{"-b", "4096", "-O", "64bit"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				flags.Set(t, "executor.use_go_ext4_extractor", true)
				inputDir := testfs.MakeTempDir(t)
				payload := bytes.Repeat([]byte("hello-ext4-"), 5000)
				require.NoError(t, os.WriteFile(filepath.Join(inputDir, "data.bin"), payload, 0644))
				require.NoError(t, os.Symlink("data.bin", filepath.Join(inputDir, "link.bin")))

				tmp := testfs.MakeTempDir(t)
				imgPath := filepath.Join(tmp, "img.ext4")
				args := append([]string{"-t", "ext4", "-d", inputDir}, tc.args...)
				args = append(args, imgPath, "8M")
				out, err := exec.CommandContext(ctx, "/sbin/mke2fs", args...).CombinedOutput()
				require.NoError(t, err, "%s", out)

				outDir := testfs.MakeTempDir(t)
				require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/"}))
				got, err := os.ReadFile(filepath.Join(outDir, "data.bin"))
				require.NoError(t, err)
				require.Equal(t, payload, got)
				gotLink, err := os.Readlink(filepath.Join(outDir, "link.bin"))
				require.NoError(t, err)
				require.Equal(t, "data.bin", gotLink)
			})
		}
	})

	t.Run("RejectsNonExtentInode", func(t *testing.T) {
		flags.Set(t, "executor.use_go_ext4_extractor", true)
		inputDir := testfs.MakeTempDir(t)
		require.NoError(t, os.WriteFile(filepath.Join(inputDir, "indirect.bin"), []byte("hello"), 0644))

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "indirect.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "1024", "-O", "^64bit,^extents", "-d", inputDir, imgPath, "8M").CombinedOutput()
		require.NoError(t, err, "%s", out)

		outDir := testfs.MakeTempDir(t)
		err = ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/indirect.bin"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "does not use extents")
	})

	t.Run("MultiLevelExtentTree", func(t *testing.T) {
		flags.Set(t, "executor.use_go_ext4_extractor", true)
		inputDir := testfs.MakeTempDir(t)
		// Alternating 4 KiB data and 4 KiB holes x 10 creates 10 extents (> 4 inline extents), forcing depth >= 1.
		f, err := os.Create(filepath.Join(inputDir, "fragmented.bin"))
		require.NoError(t, err)
		expected := make([]byte, 20*4096)
		for i := range 10 {
			chunk := bytes.Repeat([]byte{byte('A' + i)}, 4096)
			off := int64(i * 2 * 4096)
			_, err = f.WriteAt(chunk, off)
			require.NoError(t, err)
			copy(expected[off:], chunk)
		}
		require.NoError(t, f.Truncate(int64(len(expected))))
		require.NoError(t, f.Close())

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "frag.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/fragmented.bin"}))
		got, err := os.ReadFile(filepath.Join(outDir, "fragmented.bin"))
		require.NoError(t, err)
		require.Equal(t, expected, got)
	})

	t.Run("HardLinksAndSpecialFiles", func(t *testing.T) {
		flags.Set(t, "executor.use_go_ext4_extractor", true)
		inputDir := testfs.MakeTempDir(t)
		orig := filepath.Join(inputDir, "orig.txt")
		require.NoError(t, os.WriteFile(orig, []byte("shared"), 0644))
		require.NoError(t, os.Link(orig, filepath.Join(inputDir, "hardlink.txt")))

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "special.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))
		// Add a FIFO via debugfs mknod to ensure special files are safely skipped.
		cmd := exec.CommandContext(ctx, "/sbin/debugfs", "-w", imgPath)
		cmd.Stdin = strings.NewReader("mknod /testfifo p\n")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/"}))
		require.Equal(t, "shared", testfs.ReadFileAsString(t, outDir, "orig.txt"))
		require.Equal(t, "shared", testfs.ReadFileAsString(t, outDir, "hardlink.txt"))
		_, err = os.Lstat(filepath.Join(outDir, "testfifo"))
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("UnwrittenExtent", func(t *testing.T) {
		flags.Set(t, "executor.use_go_ext4_extractor", true)
		inputDir := testfs.MakeTempDir(t)
		// Non-zero bytes on disk that we will mark as an unwritten extent (ee_len |= 0x8000).
		marker := bytes.Repeat([]byte("UNWRITTEN_MARKER"), 256) // 4096 bytes (1 block)
		require.NoError(t, os.WriteFile(filepath.Join(inputDir, "unwritten.bin"), marker, 0644))

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "unwritten.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "4096", "-O", "^metadata_csum", "-d", inputDir, imgPath, "8M").CombinedOutput()
		require.NoError(t, err, "%s", out)

		// Find the extent header (0x0A, 0xF3, entries=1, max=4, depth=0) followed by logical=0, len=1.
		raw, err := os.ReadFile(imgPath)
		require.NoError(t, err)
		pattern := []byte{
			0x0A, 0xF3, 0x01, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
			0x00, 0x00, 0x00, 0x00, 0x01, 0x00,
		}
		// Mark all matching 1-block regular file extents whose data matches marker as unwritten.
		patched := 0
		for off := 0; ; {
			idx := bytes.Index(raw[off:], pattern)
			if idx < 0 {
				break
			}
			pos := off + idx
			physLo := uint32(raw[pos+20]) | uint32(raw[pos+21])<<8 | uint32(raw[pos+22])<<16 | uint32(raw[pos+23])<<24
			dataOff := int(physLo) * 4096
			if dataOff+4096 <= len(raw) && bytes.Equal(raw[dataOff:dataOff+4096], marker) {
				// Set unwritten bit (0x8000) on ee_len (at pos+16..pos+18).
				raw[pos+17] |= 0x80
				patched++
			}
			off = pos + 1
		}
		require.Equal(t, 1, patched)
		require.NoError(t, os.WriteFile(imgPath, raw, 0644))

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/unwritten.bin"}))
		got, err := os.ReadFile(filepath.Join(outDir, "unwritten.bin"))
		require.NoError(t, err)
		require.Len(t, got, 4096)
		require.Equal(t, make([]byte, 4096), got)
	})

	t.Run("FastSymlinkWithXattrBlock", func(t *testing.T) {
		flags.Set(t, "executor.use_go_ext4_extractor", true)
		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "xattr_link.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "4096", imgPath, "8M").CombinedOutput()
		require.NoError(t, err, "%s", out)
		// Add a fast symlink and attach a large xattr (> 256B inode space) so ext4 allocates an external xattr block (i_file_acl != 0, i_blocks != 0).
		bigVal := strings.Repeat("x", 300)
		cmd := exec.CommandContext(ctx, "/sbin/debugfs", "-w", imgPath)
		cmd.Stdin = strings.NewReader(fmt.Sprintf("symlink /fast_xattr_link target.txt\nea_set /fast_xattr_link user.big %s\n", bigVal))
		out, err = cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/fast_xattr_link"}))
		got, err := os.Readlink(filepath.Join(outDir, "fast_xattr_link"))
		require.NoError(t, err)
		require.Equal(t, "target.txt", got)
	})

	t.Run("IntermediateSymlinkInPath", func(t *testing.T) {
		flags.Set(t, "executor.use_go_ext4_extractor", true)
		inputDir := testfs.MakeTempDir(t)
		testfs.WriteAllFileContents(t, inputDir, map[string]string{
			"real_out/sub/foo.txt": "hello",
		})
		require.NoError(t, os.Symlink("real_out", filepath.Join(inputDir, "out")))
		require.NoError(t, os.Symlink("/real_out", filepath.Join(inputDir, "abs_out")))
		require.NoError(t, os.Symlink("loop_b", filepath.Join(inputDir, "loop_a")))
		require.NoError(t, os.Symlink("loop_a", filepath.Join(inputDir, "loop_b")))

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "inter_link.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/out/sub/foo.txt", "/abs_out/sub/foo.txt"}))
		require.Equal(t, "hello", testfs.ReadFileAsString(t, outDir, "out/sub/foo.txt"))
		require.Equal(t, "hello", testfs.ReadFileAsString(t, outDir, "abs_out/sub/foo.txt"))

		loopOut := testfs.MakeTempDir(t)
		err := ext4.ImageToDirectory(ctx, imgPath, loopOut, []string{"/loop_a/foo.txt"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "too many symbolic links")
	})

	t.Run("PreservesFileMtime", func(t *testing.T) {
		flags.Set(t, "executor.use_go_ext4_extractor", true)
		inputDir := testfs.MakeTempDir(t)
		p := filepath.Join(inputDir, "dated.txt")
		require.NoError(t, os.WriteFile(p, []byte("hello"), 0644))
		wantTime := time.Unix(1_600_000_123, 0)
		require.NoError(t, os.Chtimes(p, wantTime, wantTime))

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "mtime.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/dated.txt"}))
		info, err := os.Lstat(filepath.Join(outDir, "dated.txt"))
		require.NoError(t, err)
		require.Equal(t, wantTime.Unix(), info.ModTime().Unix())
	})

	t.Run("DeepDirectoryTree", func(t *testing.T) {
		flags.Set(t, "executor.use_go_ext4_extractor", true)
		inputDir := testfs.MakeTempDir(t)
		// 60 levels > ext4MaxRootFDs (32) to exercise the bounded-FD fallback path.
		parts := make([]string, 60)
		for i := range parts {
			parts[i] = fmt.Sprintf("d%02d", i)
		}
		deepDir := filepath.Join(append([]string{inputDir}, parts...)...)
		require.NoError(t, os.MkdirAll(deepDir, 0755))
		require.NoError(t, os.WriteFile(filepath.Join(deepDir, "leaf.txt"), []byte("deep"), 0644))

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "deep.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/"}))
		leafPath := filepath.Join(append(append([]string{outDir}, parts...), "leaf.txt")...)
		got, err := os.ReadFile(leafPath)
		require.NoError(t, err)
		require.Equal(t, "deep", string(got))
	})

	t.Run("AliasedPathsToSameDirectory", func(t *testing.T) {
		flags.Set(t, "executor.use_go_ext4_extractor", true)
		inputDir := testfs.MakeTempDir(t)
		testfs.WriteAllFileContents(t, inputDir, map[string]string{
			"d/sub/a.txt": "hello",
		})
		require.NoError(t, os.Symlink("d", filepath.Join(inputDir, "x")))

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "alias.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/d/sub", "/x/sub"}))
		require.Equal(t, "hello", testfs.ReadFileAsString(t, outDir, "d/sub/a.txt"))
		require.Equal(t, "hello", testfs.ReadFileAsString(t, outDir, "x/sub/a.txt"))
	})

	t.Run("SymlinkPrefixDoesNotAbortExtraction", func(t *testing.T) {
		flags.Set(t, "executor.use_go_ext4_extractor", true)
		inputDir := testfs.MakeTempDir(t)
		testfs.WriteAllFileContents(t, inputDir, map[string]string{
			"abs/dir/file.txt": "hello",
			"other.txt":        "ok",
		})
		require.NoError(t, os.MkdirAll(filepath.Join(inputDir, "out"), 0755))
		require.NoError(t, os.Symlink("/abs/dir", filepath.Join(inputDir, "out", "link")))

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "symprefix.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/out/link", "/out/link/file.txt", "/other.txt"}))
		gotLink, err := os.Readlink(filepath.Join(outDir, "out", "link"))
		require.NoError(t, err)
		require.Equal(t, "/abs/dir", gotLink)
		require.Equal(t, "ok", testfs.ReadFileAsString(t, outDir, "other.txt"))
	})

	t.Run("DotDotAfterNonDirectory", func(t *testing.T) {
		flags.Set(t, "executor.use_go_ext4_extractor", true)
		inputDir := testfs.MakeTempDir(t)
		testfs.WriteAllFileContents(t, inputDir, map[string]string{
			"file.txt":   "not a dir",
			"secret.txt": "secret",
		})
		require.NoError(t, os.Symlink("file.txt/..", filepath.Join(inputDir, "dirlink")))

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "dotdot.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/dirlink/secret.txt"}))
		_, err := os.Lstat(filepath.Join(outDir, "dirlink", "secret.txt"))
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("RecordsExtractedBytesMetric", func(t *testing.T) {
		flags.Set(t, "executor.use_go_ext4_extractor", true)
		inputDir := testfs.MakeTempDir(t)
		require.NoError(t, os.WriteFile(filepath.Join(inputDir, "payload.bin"), bytes.Repeat([]byte("a"), 8192), 0644))

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "metric.ext4")
		require.NoError(t, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))

		before := testutil.ToFloat64(metrics.FirecrackerWorkspaceExtractedBytes)

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/payload.bin"}))

		after := testutil.ToFloat64(metrics.FirecrackerWorkspaceExtractedBytes)
		require.Equal(t, float64(8192), after-before)
	})

	t.Run("SparseFileLargerThanImage", func(t *testing.T) {
		flags.Set(t, "executor.use_go_ext4_extractor", true)
		inputDir := testfs.MakeTempDir(t)
		p := filepath.Join(inputDir, "bigsparse.bin")
		f, err := os.Create(p)
		require.NoError(t, err)
		_, err = f.Write([]byte("HEAD"))
		require.NoError(t, err)
		// 32 MiB sparse file inside an 8 MiB ext4 image.
		const sparseSize = 32 * 1024 * 1024
		require.NoError(t, f.Truncate(sparseSize))
		require.NoError(t, f.Close())

		tmp := testfs.MakeTempDir(t)
		imgPath := filepath.Join(tmp, "bigsparse.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "4096", "-d", inputDir, imgPath, "8M").CombinedOutput()
		require.NoError(t, err, "%s", out)

		outDir := testfs.MakeTempDir(t)
		require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/bigsparse.bin"}))
		info, err := os.Lstat(filepath.Join(outDir, "bigsparse.bin"))
		require.NoError(t, err)
		require.Equal(t, int64(sparseSize), info.Size())
	})

	t.Run("PreservesOwnership", func(t *testing.T) {
		tmp := testfs.MakeTempDir(t)
		probe := filepath.Join(tmp, "chown_probe")
		require.NoError(t, os.WriteFile(probe, nil, 0644))
		const wantUID, wantGID = 1234, 5678
		canChown := os.Chown(probe, wantUID, wantGID) == nil

		imgPath := filepath.Join(tmp, "owned.ext4")
		out, err := exec.CommandContext(ctx, "/sbin/mke2fs", "-t", "ext4", "-b", "4096", imgPath, "8M").CombinedOutput()
		require.NoError(t, err, "%s", out)

		srcFile := filepath.Join(tmp, "src.txt")
		require.NoError(t, os.WriteFile(srcFile, []byte("hello"), 0644))
		requests := []string{
			"mkdir /owned_dir",
			fmt.Sprintf("write %s /owned_dir/owned.txt", srcFile),
			"symlink /owned_dir/owned_link owned.txt",
			fmt.Sprintf("set_inode_field /owned_dir uid %d", wantUID),
			fmt.Sprintf("set_inode_field /owned_dir gid %d", wantGID),
			fmt.Sprintf("set_inode_field /owned_dir/owned.txt uid %d", wantUID),
			fmt.Sprintf("set_inode_field /owned_dir/owned.txt gid %d", wantGID),
			fmt.Sprintf("set_inode_field /owned_dir/owned_link uid %d", wantUID),
			fmt.Sprintf("set_inode_field /owned_dir/owned_link gid %d", wantGID),
		}
		cmd := exec.CommandContext(ctx, "/sbin/debugfs", "-w", imgPath)
		cmd.Stdin = strings.NewReader(strings.Join(requests, "\n"))
		out, err = cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)

		for _, useGo := range []bool{false, true} {
			modeName := "debugfs"
			if useGo {
				modeName = "go"
			}
			t.Run(modeName, func(t *testing.T) {
				flags.Set(t, "executor.use_go_ext4_extractor", useGo)
				outDir := testfs.MakeTempDir(t)
				require.NoError(t, ext4.ImageToDirectory(ctx, imgPath, outDir, []string{"/owned_dir"}))
				if !canChown {
					return
				}
				pathsToCheck := []string{"owned_dir", "owned_dir/owned.txt"}
				if useGo {
					// debugfs rdump does not lchown symlinks, whereas the Go extractor preserves symlink ownership too.
					pathsToCheck = append(pathsToCheck, "owned_dir/owned_link")
				}
				for _, rel := range pathsToCheck {
					info, err := os.Lstat(filepath.Join(outDir, rel))
					require.NoError(t, err)
					st, ok := info.Sys().(*syscall.Stat_t)
					require.True(t, ok)
					require.Equal(t, uint32(wantUID), st.Uid, "uid mismatch for %s", rel)
					require.Equal(t, uint32(wantGID), st.Gid, "gid mismatch for %s", rel)
				}
			})
		}
	})
}

func BenchmarkImageToDirectory(b *testing.B) {
	ctx := b.Context()

	modes := []struct {
		name      string
		useGo     bool
		jailDebug bool
	}{
		{name: "debugfs_jailed", useGo: false, jailDebug: true},
		{name: "debugfs_unjailed", useGo: false, jailDebug: false},
		{name: "go_reader", useGo: true, jailDebug: false},
	}

	cases := []struct {
		name  string
		setup func(b *testing.B) (imagePath string, paths []string)
	}{
		{
			name: "SmallOutputs_5Files_2GiBImage",
			setup: func(b *testing.B) (string, []string) {
				inputDir := b.TempDir()
				paths := make([]string, 0, 5)
				for i := range 5 {
					rel := fmt.Sprintf("out/dir%d/file.txt", i)
					full := filepath.Join(inputDir, rel)
					require.NoError(b, os.MkdirAll(filepath.Dir(full), 0755))
					require.NoError(b, os.WriteFile(full, bytes.Repeat([]byte("a"), 4096), 0644))
					paths = append(paths, rel)
				}
				imgPath := filepath.Join(b.TempDir(), "ws.ext4")
				require.NoError(b, ext4.DirectoryToImage(ctx, inputDir, imgPath, 2*1024*1024*1024))
				return imgPath, paths
			},
		},
		{
			name: "ManySmallFiles_1000",
			setup: func(b *testing.B) (string, []string) {
				inputDir := b.TempDir()
				payload := bytes.Repeat([]byte("x"), 1024)
				for i := range 1000 {
					rel := fmt.Sprintf("out/d%02d/f%04d.txt", i%20, i)
					full := filepath.Join(inputDir, rel)
					require.NoError(b, os.MkdirAll(filepath.Dir(full), 0755))
					require.NoError(b, os.WriteFile(full, payload, 0644))
				}
				imgPath := filepath.Join(b.TempDir(), "many.ext4")
				require.NoError(b, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))
				return imgPath, []string{"/out"}
			},
		},
		{
			name: "ManyDeclaredOutputs_1000",
			setup: func(b *testing.B) (string, []string) {
				inputDir := b.TempDir()
				outSub := filepath.Join(inputDir, "out")
				require.NoError(b, os.MkdirAll(outSub, 0755))
				payload := bytes.Repeat([]byte("x"), 1024)
				paths := make([]string, 0, 1000)
				for i := range 1000 {
					name := fmt.Sprintf("f%04d.txt", i)
					require.NoError(b, os.WriteFile(filepath.Join(outSub, name), payload, 0644))
					paths = append(paths, "/out/"+name)
				}
				imgPath := filepath.Join(b.TempDir(), "declared.ext4")
				require.NoError(b, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))
				return imgPath, paths
			},
		},
		{
			name: "LargeFile_100MiB",
			setup: func(b *testing.B) (string, []string) {
				inputDir := b.TempDir()
				payload := bytes.Repeat([]byte("z"), 1024*1024)
				f, err := os.Create(filepath.Join(inputDir, "big.bin"))
				require.NoError(b, err)
				for range 100 {
					_, err := f.Write(payload)
					require.NoError(b, err)
				}
				require.NoError(b, f.Close())
				imgPath := filepath.Join(b.TempDir(), "big.ext4")
				require.NoError(b, ext4.DirectoryToImageAutoSize(ctx, inputDir, imgPath))
				return imgPath, []string{"/big.bin"}
			},
		},
	}

	for _, tc := range cases {
		imgPath, paths := tc.setup(b)
		for _, m := range modes {
			b.Run(tc.name+"/"+m.name, func(b *testing.B) {
				flags.Set(b, "executor.use_go_ext4_extractor", m.useGo)
				flags.Set(b, "executor.debugfs_jail_enabled", m.jailDebug)
				b.ResetTimer()
				for range b.N {
					b.StopTimer()
					outDir, err := os.MkdirTemp("", "ext4-bench-*")
					if err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
					err = ext4.ImageToDirectory(ctx, imgPath, outDir, paths)
					b.StopTimer()
					_ = os.RemoveAll(outDir)
					if err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
				}
			})
		}
	}
}
