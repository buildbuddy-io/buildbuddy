package dirtools_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/filecache"
	"github.com/buildbuddy-io/buildbuddy/server/cache/dirtools"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/byte_stream_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/content_addressable_storage_server"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testdigest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/util/fspath"
	"github.com/buildbuddy-io/buildbuddy/server/util/hash"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/prefix"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	bspb "github.com/buildbuddy-io/buildbuddy/proto/bytestream"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rspb "github.com/buildbuddy-io/buildbuddy/proto/resource"
)

func TestUploadTree(t *testing.T) {
	for _, tc := range []struct {
		name           string
		cmd            *repb.Command
		directoryPaths []string
		fileContents   map[string]string
		symlinkPaths   map[string]string

		expectedResult *repb.ActionResult
		expectedInfo   *dirtools.TransferInfo
	}{
		{
			name:           "NoFiles",
			cmd:            &repb.Command{},
			directoryPaths: []string{},
			fileContents:   map[string]string{},
			symlinkPaths:   map[string]string{},
			expectedResult: &repb.ActionResult{},
			expectedInfo: &dirtools.TransferInfo{
				// The empty root Directory proto has the empty digest,
				// which is never reported missing, so nothing is uploaded.
				FileCount:        0,
				BytesTransferred: 0,
			},
		},
		{
			name: "SomeFile",
			cmd: &repb.Command{
				OutputFiles: []string{"fileA.txt"},
			},
			directoryPaths: []string{},
			fileContents: map[string]string{
				"fileA.txt": "a",
			},
			symlinkPaths: map[string]string{},
			expectedResult: &repb.ActionResult{
				OutputFiles: []*repb.OutputFile{
					{
						Path: "fileA.txt",
						Digest: &repb.Digest{
							SizeBytes: 1,
							Hash:      hash.String("a"),
						},
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        2,
				BytesTransferred: 84,
			},
		},
		{
			name: "OutputDirectory",
			cmd: &repb.Command{
				OutputDirectories: []string{"a"},
			},
			directoryPaths: []string{
				"a",
			},
			fileContents: map[string]string{
				"a/fileA.txt": "a",
			},
			symlinkPaths: map[string]string{},
			expectedResult: &repb.ActionResult{
				OutputDirectories: []*repb.OutputDirectory{
					{
						Path: "a",
						TreeDigest: &repb.Digest{
							SizeBytes: 85,
							Hash:      "895545df6841b7efb2e9cc903a4eac7a60c645199be059f6056817ae6feb071d",
						},
					},
				},
				OutputFiles: []*repb.OutputFile{
					{
						Path: "a/fileA.txt",
						Digest: &repb.Digest{
							SizeBytes: 1,
							Hash:      hash.String("a"),
						},
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        4,
				BytesTransferred: 244,
			},
		},
		{
			name: "SymlinkToFile",
			cmd: &repb.Command{
				OutputFiles: []string{
					"fileA.txt",
					"linkA.txt",
				},
			},
			directoryPaths: []string{},
			fileContents: map[string]string{
				"fileA.txt": "a",
			},
			symlinkPaths: map[string]string{
				"linkA.txt": "fileA.txt",
			},
			expectedResult: &repb.ActionResult{
				OutputFiles: []*repb.OutputFile{
					{
						Path: "fileA.txt",
						Digest: &repb.Digest{
							SizeBytes: 1,
							Hash:      "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb",
						},
					},
				},
				OutputFileSymlinks: []*repb.OutputSymlink{
					{
						Path:   "linkA.txt",
						Target: "fileA.txt",
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        2,
				BytesTransferred: 108,
			},
		},
		{
			name: "SymlinkToFileInOutputPaths",
			cmd: &repb.Command{
				OutputPaths: []string{
					"fileA.txt",
					"linkA.txt",
				},
			},
			directoryPaths: []string{},
			fileContents: map[string]string{
				"fileA.txt": "a",
			},
			symlinkPaths: map[string]string{
				"linkA.txt": "fileA.txt",
			},
			expectedResult: &repb.ActionResult{
				OutputFiles: []*repb.OutputFile{
					{
						Path: "fileA.txt",
						Digest: &repb.Digest{
							SizeBytes: 1,
							Hash:      "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb",
						},
					},
				},
				OutputSymlinks: []*repb.OutputSymlink{
					{
						Path:   "linkA.txt",
						Target: "fileA.txt",
					},
				},
				OutputFileSymlinks: []*repb.OutputSymlink{
					{
						Path:   "linkA.txt",
						Target: "fileA.txt",
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        2,
				BytesTransferred: 108,
			},
		},
		{
			name: "SymlinkToFileInBothOutputPathsAndOutputFiles",
			cmd: &repb.Command{
				OutputFiles: []string{
					"fileA.txt",
					"linkA.txt",
				},
				OutputPaths: []string{
					"fileA.txt",
					"linkA.txt",
				},
			},
			directoryPaths: []string{},
			fileContents: map[string]string{
				"fileA.txt": "a",
			},
			symlinkPaths: map[string]string{
				"linkA.txt": "fileA.txt",
			},
			expectedResult: &repb.ActionResult{
				OutputFiles: []*repb.OutputFile{
					{
						Path: "fileA.txt",
						Digest: &repb.Digest{
							SizeBytes: 1,
							Hash:      "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb",
						},
					},
				},
				OutputFileSymlinks: []*repb.OutputSymlink{
					{
						Path:   "linkA.txt",
						Target: "fileA.txt",
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        2,
				BytesTransferred: 108,
			},
		},
		{
			name: "SymlinkToDirectory",
			cmd: &repb.Command{
				OutputDirectories: []string{
					"a",
					"linkA",
				},
			},
			directoryPaths: []string{
				"a",
			},
			fileContents: map[string]string{
				"a/fileA.txt": "a",
			},
			symlinkPaths: map[string]string{
				"linkA": "a",
			},
			expectedResult: &repb.ActionResult{
				OutputDirectories: []*repb.OutputDirectory{
					{
						Path: "a",
						TreeDigest: &repb.Digest{
							SizeBytes: 85,
							Hash:      "895545df6841b7efb2e9cc903a4eac7a60c645199be059f6056817ae6feb071d",
						},
					},
				},
				OutputFiles: []*repb.OutputFile{
					{
						Path: "a/fileA.txt",
						Digest: &repb.Digest{
							SizeBytes: 1,
							Hash:      hash.String("a"),
						},
					},
				},
				OutputDirectorySymlinks: []*repb.OutputSymlink{
					{
						Path:   "linkA",
						Target: "a",
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        4,
				BytesTransferred: 256,
			},
		},
		{
			name: "SymlinkToDirectoryInOutputPaths",
			cmd: &repb.Command{
				OutputPaths: []string{
					"a",
					"linkA",
				},
			},
			directoryPaths: []string{
				"a",
			},
			fileContents: map[string]string{
				"a/fileA.txt": "a",
			},
			symlinkPaths: map[string]string{
				"linkA": "a",
			},
			expectedResult: &repb.ActionResult{
				OutputDirectories: []*repb.OutputDirectory{
					{
						Path: "a",
						TreeDigest: &repb.Digest{
							SizeBytes: 85,
							Hash:      "895545df6841b7efb2e9cc903a4eac7a60c645199be059f6056817ae6feb071d",
						},
					},
				},
				OutputFiles: []*repb.OutputFile{
					{
						Path: "a/fileA.txt",
						Digest: &repb.Digest{
							SizeBytes: 1,
							Hash:      hash.String("a"),
						},
					},
				},
				OutputSymlinks: []*repb.OutputSymlink{
					{
						Path:   "linkA",
						Target: "a",
					},
				},
				OutputDirectorySymlinks: []*repb.OutputSymlink{
					{
						Path:   "linkA",
						Target: "a",
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        4,
				BytesTransferred: 256,
			},
		},
		{
			name: "SymlinkToDirectoryInBothOutputPathsAndOutputDirectories",
			cmd: &repb.Command{
				OutputDirectories: []string{
					"a",
					"linkA",
				},
				OutputPaths: []string{
					"a",
					"linkA",
				},
			},
			directoryPaths: []string{
				"a",
			},
			fileContents: map[string]string{
				"a/fileA.txt": "a",
			},
			symlinkPaths: map[string]string{
				"linkA": "a",
			},
			expectedResult: &repb.ActionResult{
				OutputDirectories: []*repb.OutputDirectory{
					{
						Path: "a",
						TreeDigest: &repb.Digest{
							SizeBytes: 85,
							Hash:      "895545df6841b7efb2e9cc903a4eac7a60c645199be059f6056817ae6feb071d",
						},
					},
				},
				OutputFiles: []*repb.OutputFile{
					{
						Path: "a/fileA.txt",
						Digest: &repb.Digest{
							SizeBytes: 1,
							Hash:      hash.String("a"),
						},
					},
				},
				OutputDirectorySymlinks: []*repb.OutputSymlink{
					{
						Path:   "linkA",
						Target: "a",
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        4,
				BytesTransferred: 256,
			},
		},
		{
			name: "SymlinkInOutputDir",
			cmd: &repb.Command{
				OutputDirectories: []string{
					"a",
				},
			},
			directoryPaths: []string{
				"a",
			},
			fileContents: map[string]string{
				"a/fileA.txt": "a",
			},
			symlinkPaths: map[string]string{
				"a/linkA": "fileA.txt",
			},
			expectedResult: &repb.ActionResult{
				OutputDirectories: []*repb.OutputDirectory{
					{
						Path: "a",
						TreeDigest: getDigestForMsg(t, &repb.Tree{
							Root: &repb.Directory{
								Files: []*repb.FileNode{
									{Name: "fileA.txt", Digest: &repb.Digest{Hash: hash.String("a"), SizeBytes: 1}},
								},
								Symlinks: []*repb.SymlinkNode{
									{Name: "linkA", Target: "fileA.txt"},
								},
							},
						}),
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        4,
				BytesTransferred: 284,
			},
		},
		{
			name: "SymlinkInOutputDirWithOutputPaths",
			cmd: &repb.Command{
				OutputPaths: []string{
					"a",
				},
			},
			directoryPaths: []string{
				"a",
			},
			fileContents: map[string]string{
				"a/fileA.txt": "a",
			},
			symlinkPaths: map[string]string{
				"a/linkA": "fileA.txt",
			},
			expectedResult: &repb.ActionResult{
				OutputDirectories: []*repb.OutputDirectory{
					{
						Path: "a",
						TreeDigest: getDigestForMsg(t, &repb.Tree{
							Root: &repb.Directory{
								Files: []*repb.FileNode{
									{Name: "fileA.txt", Digest: &repb.Digest{Hash: hash.String("a"), SizeBytes: 1}},
								},
								Symlinks: []*repb.SymlinkNode{
									{Name: "linkA", Target: "fileA.txt"},
								},
							},
						}),
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        4,
				BytesTransferred: 284,
			},
		},
		{
			name: "DanglingFileSymlink",
			cmd: &repb.Command{
				OutputFiles: []string{"a"},
			},
			symlinkPaths: map[string]string{
				"a": "b",
			},
			expectedResult: &repb.ActionResult{
				OutputFileSymlinks: []*repb.OutputSymlink{
					{
						Path:   "a",
						Target: "b",
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        1,
				BytesTransferred: 8,
			},
		},
		{
			name: "DanglingDirectorySymlink",
			cmd: &repb.Command{
				OutputDirectories: []string{"a"},
			},
			symlinkPaths: map[string]string{
				"a": "b",
			},
			expectedResult: &repb.ActionResult{
				OutputDirectorySymlinks: []*repb.OutputSymlink{
					{
						Path:   "a",
						Target: "b",
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        1,
				BytesTransferred: 8,
			},
		},
		{
			name: "SomeNestedFile",
			cmd: &repb.Command{
				OutputFiles: []string{"foo/bar/baz/fileA.txt"},
			},
			directoryPaths: []string{},
			fileContents: map[string]string{
				"foo/bar/baz/fileA.txt": "a",
			},
			symlinkPaths: map[string]string{},
			expectedResult: &repb.ActionResult{
				OutputFiles: []*repb.OutputFile{
					{
						Path: "foo/bar/baz/fileA.txt",
						Digest: &repb.Digest{
							SizeBytes: 1,
							Hash:      hash.String("a"),
						},
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				// The file and the "foo/bar/baz" Directory proto. The
				// ancestor Directory protos are empty and never uploaded.
				// TODO(jdhollen): This will go down to 1 when we stop
				// uploading directories that don't exist on an output path.
				FileCount:        2,
				BytesTransferred: 84,
			},
		},
		{
			name: "LotsOfNesting",
			cmd: &repb.Command{
				OutputDirectories: []string{"a/b"},
			},
			directoryPaths: []string{
				"a/f",
				"a/b/c",
				"a/b/c/d",
				"a/b/e/g",
			},
			fileContents: map[string]string{
				"a/b/c/fileA.txt": "a",
			},
			symlinkPaths: map[string]string{},
			expectedResult: &repb.ActionResult{
				OutputDirectories: []*repb.OutputDirectory{
					{
						Path: "a/b",
						TreeDigest: &repb.Digest{
							SizeBytes: 392,
							Hash:      "59620196c9761b313ff20ed0dfb06bf81b824afe2bf7046ce49949ab51605b6b",
						},
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				// This should include:
				//
				//   Dir:  a (contains b)
				//   Dir:  a/b (contains c and e)
				//   Dir:  a/b/c (contains fileA.txt and d)
				//   Dir:  a/b/e (contains g)
				//   File: a/b/c/fileA.txt
				//   And the output tree.
				// TODO(jdhollen): This will go down to 5 (dropping "a") when
				// we stop uploading directories that aren't on an output path.
				FileCount:        6,
				BytesTransferred: 849,
			},
		},
		{
			name: "NestedOutputDirectory",
			cmd: &repb.Command{
				OutputDirectories: []string{"a/b/c"},
			},
			directoryPaths: []string{
				"a/b/c",
			},
			fileContents: map[string]string{
				"a/b/c/fileA.txt": "a",
			},
			symlinkPaths: map[string]string{},
			expectedResult: &repb.ActionResult{
				OutputDirectories: []*repb.OutputDirectory{
					{
						Path: "a/b/c",
						TreeDigest: &repb.Digest{
							SizeBytes: 85,
							Hash:      "895545df6841b7efb2e9cc903a4eac7a60c645199be059f6056817ae6feb071d",
						},
					},
				},
				OutputFiles: []*repb.OutputFile{
					{
						Path: "a/b/c/fileA.txt",
						Digest: &repb.Digest{
							SizeBytes: 1,
							Hash:      hash.String("a"),
						},
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				// TODO(jdhollen): This will go down to 3 (dropping "a/b") when
				// we stop uploading directories that aren't on an output path.
				FileCount:        4,
				BytesTransferred: 244,
			},
		},
		{
			name: "DanglingSymlinkInOutputPaths",
			cmd: &repb.Command{
				OutputPaths: []string{"a"},
			},
			symlinkPaths: map[string]string{
				"a": "b",
			},
			expectedResult: &repb.ActionResult{
				OutputSymlinks: []*repb.OutputSymlink{
					{
						Path:   "a",
						Target: "b",
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        1,
				BytesTransferred: 8,
			},
		},
		{
			name: "SymlinkOutOfRootInOutputPaths",
			cmd: &repb.Command{
				OutputPaths: []string{"a"},
			},
			symlinkPaths: map[string]string{
				"a": "/",
			},
			// Output symlinks are normally returned in OutputSymlinks and also
			// in the deprecated OutputFileSymlinks or OutputDirectorySymlinks,
			// depending on the target type. This symlink is only returned in
			// OutputSymlinks, because checking whether its target is a
			// directory would require accessing a path outside of the working
			// directory.
			expectedResult: &repb.ActionResult{
				OutputSymlinks: []*repb.OutputSymlink{
					{
						Path:   "a",
						Target: "/",
					},
				},
			},
			expectedInfo: &dirtools.TransferInfo{
				FileCount:        1,
				BytesTransferred: 8,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, ctx := testEnv(t)
			rootDir := testfs.MakeTempDir(t)

			// Prepare inputs
			testfs.WriteAllFileContents(t, rootDir, tc.fileContents)
			for name, target := range tc.symlinkPaths {
				err := os.Symlink(target, filepath.Join(rootDir, name))
				require.NoError(t, err)
			}
			for _, path := range tc.directoryPaths {
				err := os.MkdirAll(filepath.Join(rootDir, path), fs.FileMode(0o755))
				require.NoError(t, err)
			}

			dirHelper := dirtools.NewDirHelper(rootDir, tc.cmd, fs.FileMode(0o755))

			actionResult := &repb.ActionResult{}
			txInfo, err := dirtools.UploadTree(ctx, env, dirHelper, "", repb.DigestFunction_SHA256, tc.cmd, actionResult, true /*=addToFileCache*/, nil /*=chunkingParams*/)
			require.NoError(t, err)

			assert.Equal(t, tc.expectedInfo.FileCount, txInfo.FileCount)
			assert.Equal(t, tc.expectedInfo.BytesTransferred, txInfo.BytesTransferred)

			for _, file := range tc.expectedResult.OutputFiles {
				has, err := env.GetCache().Contains(ctx, &rspb.ResourceName{
					InstanceName: "",
					CacheType:    rspb.CacheType_CAS,
					Digest:       file.Digest,
				})
				assert.NoError(t, err)
				assert.True(t, has)
			}
			for _, expectedDir := range tc.expectedResult.OutputDirectories {
				assert.True(
					t,
					slices.ContainsFunc(actionResult.OutputDirectories, func(dir *repb.OutputDirectory) bool {
						return expectedDir.Path == dir.Path && expectedDir.TreeDigest.SizeBytes == dir.TreeDigest.SizeBytes && expectedDir.TreeDigest.Hash == dir.TreeDigest.Hash
					}),
					fmt.Sprintf("expected dir %s to be in actionResult output directories %v", expectedDir, actionResult.OutputDirectories),
				)
			}
			assert.Equal(t, len(tc.expectedResult.OutputSymlinks), len(actionResult.OutputSymlinks))
			for _, expectedSymlink := range tc.expectedResult.OutputSymlinks {
				assert.True(
					t,
					slices.ContainsFunc(actionResult.OutputSymlinks, func(symlink *repb.OutputSymlink) bool {
						return symlink.Path == expectedSymlink.Path && symlink.Target == expectedSymlink.Target
					}),
					fmt.Sprintf("expected symlink %s to be in actionResult.OutputSymlinks %v", expectedSymlink, actionResult.OutputSymlinks),
				)
			}
			assert.Equal(t, len(tc.expectedResult.OutputFileSymlinks), len(actionResult.OutputFileSymlinks))
			for _, expectedSymlink := range tc.expectedResult.OutputFileSymlinks {
				assert.True(
					t,
					slices.ContainsFunc(actionResult.OutputFileSymlinks, func(symlink *repb.OutputSymlink) bool {
						return symlink.Path == expectedSymlink.Path && symlink.Target == expectedSymlink.Target
					}),
					fmt.Sprintf("expected symlink %s to be in actionResult.OutputFileSymlinks %v", expectedSymlink, actionResult.OutputFileSymlinks),
				)
			}
			assert.Equal(t, len(tc.expectedResult.OutputDirectorySymlinks), len(actionResult.OutputDirectorySymlinks))
			for _, expectedSymlink := range tc.expectedResult.OutputDirectorySymlinks {
				assert.True(
					t,
					slices.ContainsFunc(actionResult.OutputDirectorySymlinks, func(symlink *repb.OutputSymlink) bool {
						return symlink.Path == expectedSymlink.Path && symlink.Target == expectedSymlink.Target
					}),
					fmt.Sprintf("expected symlink %s to be in actionResult.OutputDirectorySymlinks %v", expectedSymlink, actionResult.OutputDirectorySymlinks),
				)
			}
		})
	}
}

func TestUploadTree_WorkingDirectorySymlinkOutOfRoot(t *testing.T) {
	env, ctx := testEnv(t)
	inputRoot := testfs.MakeTempDir(t)
	outsideDir := testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, outsideDir, map[string]string{"secret.txt": "secret"})
	require.NoError(t, os.Symlink(outsideDir, filepath.Join(inputRoot, "wd")))
	cmd := &repb.Command{WorkingDirectory: "wd", OutputPaths: []string{"secret.txt"}}
	dirHelper := dirtools.NewDirHelper(inputRoot, cmd, fs.FileMode(0o755))

	actionResult := &repb.ActionResult{}
	_, err := dirtools.UploadTree(ctx, env, dirHelper, "", repb.DigestFunction_SHA256, cmd, actionResult, true /*=addToFileCache*/, nil /*=chunkingParams*/)

	require.Error(t, err)
	assert.Empty(t, actionResult.GetOutputFiles())
	has, err := env.GetCache().Contains(ctx, &rspb.ResourceName{
		CacheType: rspb.CacheType_CAS,
		Digest:    &repb.Digest{Hash: hash.String("secret"), SizeBytes: int64(len("secret"))},
	})
	require.NoError(t, err)
	assert.False(t, has)
}

func getDigestForMsg(t *testing.T, in proto.Message) *repb.Digest {
	d, err := digest.ComputeForMessage(in, repb.DigestFunction_SHA256)
	require.NoError(t, err)
	return d
}

func TestCreateOutputDirs(t *testing.T) {
	for _, test := range []struct {
		name string
		// inputs sets up the inputs under rootDir, given a directory outside of
		// rootDir.
		inputs func(t *testing.T, rootDir, outsideDir string)
		cmd    *repb.Command
		// wantDirs are the paths under rootDir that should be directories.
		wantDirs []string
		// wantSymlinks are the paths under rootDir that should still be
		// symlinks.
		wantSymlinks []string
		wantErr      bool
	}{
		{
			name:     "CreatesMissingDirectories",
			cmd:      &repb.Command{OutputFiles: []string{"a/b/out.txt"}, OutputDirectories: []string{"c/d"}},
			wantDirs: []string{"a", "a/b", "c", "c/d"},
		},
		{
			name: "FailsOnSymlinkOutOfRoot",
			inputs: func(t *testing.T, rootDir, outsideDir string) {
				require.NoError(t, os.Symlink(outsideDir, filepath.Join(rootDir, "out")))
			},
			cmd:          &repb.Command{OutputDirectories: []string{"out/a/b"}},
			wantSymlinks: []string{"out"},
			wantErr:      true,
		},
		{
			name: "FailsOnDanglingSymlink",
			inputs: func(t *testing.T, rootDir, outsideDir string) {
				require.NoError(t, os.Symlink("missing", filepath.Join(rootDir, "gen")))
			},
			cmd:          &repb.Command{OutputFiles: []string{"gen/out.txt"}},
			wantSymlinks: []string{"gen"},
			wantErr:      true,
		},
		{
			name: "FailsOnWorkingDirectorySymlinkOutOfRoot",
			inputs: func(t *testing.T, rootDir, outsideDir string) {
				require.NoError(t, os.Symlink(outsideDir, filepath.Join(rootDir, "wd")))
			},
			cmd:          &repb.Command{WorkingDirectory: "wd", OutputFiles: []string{"a/out.txt"}},
			wantSymlinks: []string{"wd"},
			wantErr:      true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			rootDir := testfs.MakeTempDir(t)
			outsideDir := testfs.MakeTempDir(t)
			if test.inputs != nil {
				test.inputs(t, rootDir, outsideDir)
			}
			dirHelper := dirtools.NewDirHelper(rootDir, test.cmd, fs.FileMode(0o755))

			err := dirHelper.CreateOutputDirs()

			if test.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			for _, p := range test.wantDirs {
				info, err := os.Lstat(filepath.Join(rootDir, p))
				require.NoError(t, err)
				assert.True(t, info.IsDir(), p)
			}
			for _, p := range test.wantSymlinks {
				info, err := os.Lstat(filepath.Join(rootDir, p))
				require.NoError(t, err)
				assert.Equal(t, fs.ModeSymlink, info.Mode().Type(), p)
			}
			outside, err := os.ReadDir(outsideDir)
			require.NoError(t, err)
			assert.Empty(t, outside)
		})
	}
}

func TestDownloadTree(t *testing.T) {
	env, ctx := testEnv(t)
	tmpDir := testfs.MakeTempDir(t)
	instanceName := "foo"
	fileADigest := setFile(t, env, ctx, instanceName, "mytestdataA")
	fileBDigest := setFile(t, env, ctx, instanceName, "mytestdataB")

	childDir := &repb.Directory{
		Files: []*repb.FileNode{
			&repb.FileNode{
				Name:   "fileA.txt",
				Digest: fileADigest,
			},
		},
		Symlinks: []*repb.SymlinkNode{
			&repb.SymlinkNode{
				Name:   "fileA.symlink",
				Target: "./fileA.txt",
			},
		},
	}

	childDigest, err := digest.ComputeForMessage(childDir, repb.DigestFunction_SHA256)
	if err != nil {
		t.Fatal(err)
	}

	directory := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				&repb.FileNode{
					Name:   "fileB.txt",
					Digest: fileBDigest,
				},
			},
			Directories: []*repb.DirectoryNode{
				&repb.DirectoryNode{
					Name:   "my-directory",
					Digest: childDigest,
				},
			},
		},
		Children: []*repb.Directory{
			childDir,
		},
	}
	info, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, directory, &dirtools.DownloadTreeOpts{RootDir: tmpDir})
	if err != nil {
		t.Fatal(err)
	}
	assert.NotNil(t, info, "transfers are not nil")
	assert.Equal(t, int64(2), info.FileCount, "two files were transferred")
	assert.DirExists(t, filepath.Join(tmpDir, "my-directory"), "my-directory should exist")
	assert.FileExists(t, filepath.Join(tmpDir, "my-directory/fileA.txt"), "fileA.txt should exist")
	assert.FileExists(t, filepath.Join(tmpDir, "fileB.txt"), "fileB.txt should exist")
	target, err := os.Readlink(filepath.Join(tmpDir, "my-directory/fileA.symlink"))
	assert.NoError(t, err, "should be able to read symlink target")
	assert.Equal(t, "./fileA.txt", target)
	targetContents, err := os.ReadFile(filepath.Join(tmpDir, "my-directory/fileA.symlink"))
	assert.NoError(t, err)
	assert.Equal(t, "mytestdataA", string(targetContents), "symlinked file contents should match target file")
}

func TestDownloadTreeRejectsUnsafeNames(t *testing.T) {
	env, ctx := testEnv(t)
	blob := setFile(t, env, ctx, "", "contents")
	child := &repb.Directory{Files: []*repb.FileNode{{Name: "file.txt", Digest: blob}}}
	childDigest, err := digest.ComputeForMessage(child, repb.DigestFunction_SHA256)
	require.NoError(t, err)

	for _, test := range []struct {
		name string
		// tree builds the input tree, given a directory outside the root.
		tree            func(outside string) *repb.Tree
		caseInsensitive bool
		// wantErr is a substring of the expected error message.
		wantErr string
	}{
		{
			name: "ParentDirectory",
			tree: func(outside string) *repb.Tree {
				return &repb.Tree{
					Root:     &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "..", Digest: childDigest}}},
					Children: []*repb.Directory{child},
				}
			},
			wantErr: `input tree directory "." has entry name "..", which isn't a single path component`,
		},
		{
			name: "FileNameWithSlash",
			tree: func(outside string) *repb.Tree {
				return &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{{Name: "../file.txt", Digest: blob}}}}
			},
			wantErr: `input tree directory "." has entry name "../file.txt", which isn't a single path component`,
		},
		{
			name: "BadNameInChildDirectory",
			tree: func(outside string) *repb.Tree {
				badChild := &repb.Directory{Files: []*repb.FileNode{{Name: "../../file.txt", Digest: blob}}}
				badChildDigest, err := digest.ComputeForMessage(badChild, repb.DigestFunction_SHA256)
				require.NoError(t, err)
				return &repb.Tree{
					Root:     &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "sub", Digest: badChildDigest}}},
					Children: []*repb.Directory{badChild},
				}
			},
			wantErr: `input tree directory "sub" has entry name "../../file.txt", which isn't a single path component`,
		},
		{
			name: "FileAndSymlinkWithSameName",
			tree: func(outside string) *repb.Tree {
				return &repb.Tree{Root: &repb.Directory{
					Files:    []*repb.FileNode{{Name: "a", Digest: blob}},
					Symlinks: []*repb.SymlinkNode{{Name: "a", Target: filepath.Join(outside, "file.txt")}},
				}}
			},
			wantErr: `input tree has more than one entry at path "a"`,
		},
		{
			name: "FileAndSymlinkWithSameNameNotAdjacent",
			tree: func(outside string) *repb.Tree {
				return &repb.Tree{Root: &repb.Directory{
					Files:    []*repb.FileNode{{Name: "a", Digest: blob}, {Name: "c", Digest: blob}},
					Symlinks: []*repb.SymlinkNode{{Name: "a", Target: filepath.Join(outside, "file.txt")}},
				}}
			},
			wantErr: `input tree has more than one entry at path "a"`,
		},
		{
			name: "DirectoryAndSymlinkWithSameName",
			tree: func(outside string) *repb.Tree {
				return &repb.Tree{
					Root: &repb.Directory{
						Directories: []*repb.DirectoryNode{{Name: "d", Digest: childDigest}},
						Symlinks:    []*repb.SymlinkNode{{Name: "d", Target: outside}},
					},
					Children: []*repb.Directory{child},
				}
			},
			wantErr: `input tree has more than one entry at path "d"`,
		},
		{
			name: "NamesDifferingOnlyInCase",
			tree: func(outside string) *repb.Tree {
				return &repb.Tree{
					Root: &repb.Directory{
						Directories: []*repb.DirectoryNode{{Name: "D", Digest: childDigest}},
						Symlinks:    []*repb.SymlinkNode{{Name: "d", Target: outside}},
					},
					Children: []*repb.Directory{child},
				}
			},
			caseInsensitive: true,
			wantErr:         `input tree paths "d" and "D" refer to the same file, because the filesystem is case-insensitive`,
		},
		{
			name: "MergedDirectoriesWithFilesDifferingOnlyInCase",
			tree: func(outside string) *repb.Tree {
				upper := &repb.Directory{Files: []*repb.FileNode{{Name: "A.txt", Digest: blob}}}
				lower := &repb.Directory{Files: []*repb.FileNode{{Name: "a.txt", Digest: blob}}}
				return &repb.Tree{
					Root: &repb.Directory{Directories: []*repb.DirectoryNode{
						{Name: "Foo", Digest: getDigestForMsg(t, upper)},
						{Name: "foo", Digest: getDigestForMsg(t, lower)},
					}},
					Children: []*repb.Directory{upper, lower},
				}
			},
			caseInsensitive: true,
			wantErr:         `input tree paths "Foo/A.txt" and "foo/a.txt" refer to the same file, because the filesystem is case-insensitive`,
		},
		{
			name: "MergedDirectoriesWithFileAndDirectoryWithSameName",
			tree: func(outside string) *repb.Tree {
				withFile := &repb.Directory{Files: []*repb.FileNode{{Name: "x", Digest: blob}}}
				withDir := &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "x", Digest: childDigest}}}
				return &repb.Tree{
					Root: &repb.Directory{Directories: []*repb.DirectoryNode{
						{Name: "Foo", Digest: getDigestForMsg(t, withFile)},
						{Name: "foo", Digest: getDigestForMsg(t, withDir)},
					}},
					Children: []*repb.Directory{withFile, withDir, child},
				}
			},
			caseInsensitive: true,
			wantErr:         `input tree paths "Foo/x" and "foo/x" refer to the same file, because the filesystem is case-insensitive`,
		},
		{
			name: "MergedDirectoriesWithSymlinkAndFileWithSameName",
			tree: func(outside string) *repb.Tree {
				// a/B/link is a symlink pointing outside the root, and
				// a/b/link is a file that would be written through it.
				withSymlink := &repb.Directory{Symlinks: []*repb.SymlinkNode{{Name: "link", Target: filepath.Join(outside, "file.txt")}}}
				withFile := &repb.Directory{Files: []*repb.FileNode{{Name: "link", Digest: blob}}}
				a := &repb.Directory{Directories: []*repb.DirectoryNode{
					{Name: "B", Digest: getDigestForMsg(t, withSymlink)},
					{Name: "b", Digest: getDigestForMsg(t, withFile)},
				}}
				return &repb.Tree{
					Root:     &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "a", Digest: getDigestForMsg(t, a)}}},
					Children: []*repb.Directory{a, withSymlink, withFile},
				}
			},
			caseInsensitive: true,
			wantErr:         `input tree paths "a/B/link" and "a/b/link" refer to the same file, because the filesystem is case-insensitive`,
		},
		{
			name: "DeeplyMergedDirectoriesWithSymlinkAndFileWithSameName",
			tree: func(outside string) *repb.Tree {
				// a/B/c/link and a/b/C/link are the same path.
				withSymlink := &repb.Directory{Symlinks: []*repb.SymlinkNode{{Name: "link", Target: filepath.Join(outside, "file.txt")}}}
				withFile := &repb.Directory{Files: []*repb.FileNode{{Name: "link", Digest: blob}}}
				upper := &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "c", Digest: getDigestForMsg(t, withSymlink)}}}
				lower := &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "C", Digest: getDigestForMsg(t, withFile)}}}
				a := &repb.Directory{Directories: []*repb.DirectoryNode{
					{Name: "B", Digest: getDigestForMsg(t, upper)},
					{Name: "b", Digest: getDigestForMsg(t, lower)},
				}}
				return &repb.Tree{
					Root:     &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "a", Digest: getDigestForMsg(t, a)}}},
					Children: []*repb.Directory{a, upper, lower, withSymlink, withFile},
				}
			},
			caseInsensitive: true,
			wantErr:         `input tree paths "a/B/c/link" and "a/b/C/link" refer to the same file, because the filesystem is case-insensitive`,
		},
		{
			name: "NestedMergedDirectoriesWithSameFile",
			tree: func(outside string) *repb.Tree {
				// Foo/Bar/file.txt and foo/bar/file.txt are the same path.
				upper := &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "Bar", Digest: childDigest}}}
				lower := &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "bar", Digest: childDigest}}}
				return &repb.Tree{
					Root: &repb.Directory{Directories: []*repb.DirectoryNode{
						{Name: "Foo", Digest: getDigestForMsg(t, upper)},
						{Name: "foo", Digest: getDigestForMsg(t, lower)},
					}},
					Children: []*repb.Directory{upper, lower, child},
				}
			},
			caseInsensitive: true,
			wantErr:         `input tree paths "Foo/Bar/file.txt" and "foo/bar/file.txt" refer to the same file, because the filesystem is case-insensitive`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			outside := testfs.MakeTempDir(t)
			root := filepath.Join(outside, "root")
			require.NoError(t, os.Mkdir(root, 0755))

			_, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, test.tree(outside), &dirtools.DownloadTreeOpts{RootDir: root, CaseInsensitive: test.caseInsensitive})

			require.Error(t, err)
			assert.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got: %v", err)
			assert.Contains(t, err.Error(), test.wantErr)
			outsideEntries, err := os.ReadDir(outside)
			require.NoError(t, err)
			require.Len(t, outsideEntries, 1)
			assert.Equal(t, "root", outsideEntries[0].Name())
			rootEntries, err := os.ReadDir(root)
			require.NoError(t, err)
			assert.Empty(t, rootEntries)
		})
	}
}

func TestDownloadTree_DirsDifferingOnlyInCase(t *testing.T) {
	env, ctx := testEnv(t)
	blobA := setFile(t, env, ctx, "", "contentsA")
	blobB := setFile(t, env, ctx, "", "contentsB")
	// Foo/Bar and foo/bar differ only in case too.
	upperBar := &repb.Directory{Files: []*repb.FileNode{{Name: "a.txt", Digest: blobA}}}
	lowerBar := &repb.Directory{Files: []*repb.FileNode{{Name: "b.txt", Digest: blobB}}}
	upper := &repb.Directory{
		Files:       []*repb.FileNode{{Name: "a.txt", Digest: blobA}},
		Directories: []*repb.DirectoryNode{{Name: "Bar", Digest: getDigestForMsg(t, upperBar)}},
	}
	lower := &repb.Directory{
		Files:       []*repb.FileNode{{Name: "b.txt", Digest: blobB}},
		Directories: []*repb.DirectoryNode{{Name: "bar", Digest: getDigestForMsg(t, lowerBar)}},
	}
	tree := &repb.Tree{
		Root: &repb.Directory{Directories: []*repb.DirectoryNode{
			{Name: "Foo", Digest: getDigestForMsg(t, upper)},
			{Name: "foo", Digest: getDigestForMsg(t, lower)},
		}},
		Children: []*repb.Directory{upper, lower, upperBar, lowerBar},
	}

	for _, test := range []struct {
		name            string
		caseInsensitive bool
		// wantEntries maps directories under the root to the names of the
		// entries we expect them to have.
		wantEntries map[string][]string
	}{
		{
			name:            "CaseInsensitiveFS_MergesDirs",
			caseInsensitive: true,
			wantEntries: map[string][]string{
				".":       {"Foo"},
				"Foo":     {"Bar", "a.txt", "b.txt"},
				"Foo/Bar": {"a.txt", "b.txt"},
			},
		},
		{
			name:            "CaseSensitiveFS_DoesNotMergeDirs",
			caseInsensitive: false,
			wantEntries: map[string][]string{
				".":       {"Foo", "foo"},
				"Foo":     {"Bar", "a.txt"},
				"foo":     {"b.txt", "bar"},
				"Foo/Bar": {"a.txt"},
				"foo/bar": {"b.txt"},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := testfs.MakeTempDir(t)

			_, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{RootDir: root, CaseInsensitive: test.caseInsensitive})

			require.NoError(t, err)
			// These paths work whether or not the filesystem is case
			// insensitive.
			for path, contents := range map[string]string{
				"Foo/a.txt":     "contentsA",
				"foo/b.txt":     "contentsB",
				"Foo/Bar/a.txt": "contentsA",
				"foo/bar/b.txt": "contentsB",
			} {
				assert.Equal(t, contents, testfs.ReadFileAsString(t, root, path), "contents of %s", path)
			}
			// Whether the directories get merged depends on the filesystem
			// the test runs on, not on the option we pass.
			fsCaseInsensitive, err := fspath.IsCaseInsensitiveFS(root)
			require.NoError(t, err)
			if fsCaseInsensitive != test.caseInsensitive {
				t.Skipf("Checking the directory layout requires a filesystem where case insensitivity is %t", test.caseInsensitive)
			}
			for dir, want := range test.wantEntries {
				entries, err := os.ReadDir(filepath.Join(root, dir))
				require.NoError(t, err)
				var names []string
				for _, e := range entries {
					names = append(names, e.Name())
				}
				assert.Equal(t, want, names, "entries of %s", dir)
			}
		})
	}
}

func TestDownloadTreeEmptySymlinkTarget(t *testing.T) {
	env, ctx := testEnv(t)
	tmpDir := testfs.MakeTempDir(t)

	tree := &repb.Tree{
		Root: &repb.Directory{
			Symlinks: []*repb.SymlinkNode{
				// Bazel can encode target_path = "." by omitting the target field.
				{
					Name: "PROJ",
				},
			},
		},
	}

	_, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{RootDir: tmpDir})
	require.NoError(t, err)

	target, err := os.Readlink(filepath.Join(tmpDir, "PROJ"))
	require.NoError(t, err)
	assert.Equal(t, ".", target)
}

func TestDownloadTreeDedupeInflight(t *testing.T) {
	env, ctx := testEnv(t)

	rnA, bufA := testdigest.RandomCASResourceBuf(t, dirtools.BatchReadLimitBytes+1)
	env.GetCache().Set(ctx, rnA, bufA)
	fileADigest := rnA.GetDigest()

	childDir := &repb.Directory{
		Files: []*repb.FileNode{
			&repb.FileNode{
				Name:   "fileA.txt",
				Digest: fileADigest,
			},
		},
		Symlinks: []*repb.SymlinkNode{
			&repb.SymlinkNode{
				Name:   "fileA.symlink",
				Target: "./fileA.txt",
			},
		},
	}

	childDigest, err := digest.ComputeForMessage(childDir, repb.DigestFunction_SHA256)
	if err != nil {
		t.Fatal(err)
	}

	directory := &repb.Tree{
		Root: &repb.Directory{
			Directories: []*repb.DirectoryNode{
				&repb.DirectoryNode{
					Name:   "my-directory",
					Digest: childDigest,
				},
			},
		},
		Children: []*repb.Directory{
			childDir,
		},
	}

	mu := sync.Mutex{} // PROTECTS(totalTransferCount)
	totalTransferCount := int64(0)

	rootDirs := make([]string, 10)
	for i := range rootDirs {
		rootDirs[i] = testfs.MakeTempDir(t)
	}
	eg := errgroup.Group{}
	for _, rootDir := range rootDirs {
		eg.Go(func() error {
			info, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, directory, &dirtools.DownloadTreeOpts{RootDir: rootDir})
			if err != nil {
				return err
			}
			mu.Lock()
			totalTransferCount += info.FileCount
			mu.Unlock()
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		t.Fatal(err)
	}
	assert.Equal(t, int64(1), totalTransferCount, "two files were transferred")
	for _, rootDir := range rootDirs {
		assert.DirExists(t, filepath.Join(rootDir, "my-directory"), "my-directory should exist")
		assert.FileExists(t, filepath.Join(rootDir, "my-directory/fileA.txt"), "fileA.txt should exist")
		target, err := os.Readlink(filepath.Join(rootDir, "my-directory/fileA.symlink"))
		assert.NoError(t, err, "should be able to read symlink target")
		assert.Equal(t, "./fileA.txt", target)
		targetContents, err := os.ReadFile(filepath.Join(rootDir, "my-directory/fileA.symlink"))
		assert.NoError(t, err)
		assert.Equal(t, bufA, targetContents, "symlinked file contents should match target file")
	}
}

func TestDownloadTreeBatchDownloadNotDeduped(t *testing.T) {
	env, ctx := testEnv(t)
	tmpDirA := testfs.MakeTempDir(t)
	tmpDirB := testfs.MakeTempDir(t)

	instanceName := "foo"
	fileDigest := setFile(t, env, ctx, instanceName, "small-file")

	directory := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				{
					Name:   "file.txt",
					Digest: fileDigest,
				},
			},
		},
	}

	cc := env.GetCache().(*controlledCache)
	cc.mu.Lock()
	cc.getMultiCalls = make(chan struct{}, 4)
	cc.mu.Unlock()
	unblockGetMulti := cc.InjectGetMultiPause(digest.NewKey(fileDigest))

	var mu sync.Mutex
	totalTransferCount := int64(0)

	eg := errgroup.Group{}
	for _, rootDir := range []string{tmpDirA, tmpDirB} {
		eg.Go(func() error {
			info, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, directory, &dirtools.DownloadTreeOpts{RootDir: rootDir})
			if err != nil {
				return err
			}
			mu.Lock()
			totalTransferCount += info.FileCount
			mu.Unlock()
			return nil
		})
	}

	for range 2 {
		select {
		case <-cc.getMultiCalls:
		case <-time.After(2 * time.Second):
			unblockGetMulti()
			t.Fatal("timed out waiting for batch read requests")
		}
	}
	unblockGetMulti()

	require.NoError(t, eg.Wait())
	// TODO(sluongng): ideally we should flip this in the future
	require.Equal(t, int64(2), totalTransferCount, "batch downloads should not be deduplicated")
	assert.FileExists(t, filepath.Join(tmpDirA, "file.txt"))
	assert.FileExists(t, filepath.Join(tmpDirB, "file.txt"))
}

func TestDownloadTreeBytestreamDownloadDeduped(t *testing.T) {
	env, ctx := testEnv(t)
	tmpDirA := testfs.MakeTempDir(t)
	tmpDirB := testfs.MakeTempDir(t)

	largeRN, largeFileContent := testdigest.RandomCASResourceBuf(t, 5*1024*1024)
	err := env.GetCache().Set(ctx, largeRN, largeFileContent)
	require.NoError(t, err)

	directory := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				{
					Name:   "large-file.txt",
					Digest: largeRN.GetDigest(),
				},
			},
		},
	}

	cc := env.GetCache().(*controlledCache)
	cc.mu.Lock()
	cc.readerCalls = make(chan struct{}, 4)
	cc.mu.Unlock()
	unblockReader := cc.InjectReaderPause(digest.NewKey(largeRN.GetDigest()))

	var mu sync.Mutex
	totalTransferCount := int64(0)

	start := make(chan struct{})
	eg := errgroup.Group{}
	for _, rootDir := range []string{tmpDirA, tmpDirB} {
		eg.Go(func() error {
			<-start
			info, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, directory, &dirtools.DownloadTreeOpts{RootDir: rootDir})
			if err != nil {
				return err
			}
			mu.Lock()
			totalTransferCount += info.FileCount
			mu.Unlock()
			return nil
		})
	}
	close(start)

	select {
	case <-cc.readerCalls:
	case <-time.After(2 * time.Second):
		unblockReader()
		t.Fatal("timed out waiting for bytestream read")
	}

	select {
	case <-cc.readerCalls:
		unblockReader()
		t.Fatal("expected bytestream downloads to be deduplicated")
	case <-time.After(250 * time.Millisecond):
	}

	unblockReader()
	require.NoError(t, eg.Wait())

	require.Equal(t, int64(1), totalTransferCount, "bytestream downloads should be deduplicated")
	select {
	case <-cc.readerCalls:
		t.Fatal("expected only one bytestream read")
	default:
	}
	assert.FileExists(t, filepath.Join(tmpDirA, "large-file.txt"))
	assert.FileExists(t, filepath.Join(tmpDirB, "large-file.txt"))
}

func TestDownloadTreeWithFileCache(t *testing.T) {
	env, ctx := testEnv(t)
	tmpDir := testfs.MakeTempDir(t)
	instanceName := "foo"
	fileAContents := "mytestdataA"
	fileBContents := "mytestdataB-withDifferentLength"
	fileADigest := setFile(t, env, ctx, instanceName, fileAContents)
	fileBDigest := setFile(t, env, ctx, instanceName, fileBContents)
	tmp := testfs.MakeTempDir(t)
	addToFileCache(t, ctx, env, tmp, fileAContents)

	childDir := &repb.Directory{
		Files: []*repb.FileNode{
			&repb.FileNode{
				Name:   "fileA.txt",
				Digest: fileADigest,
			},
		},
	}

	childDigest, err := digest.ComputeForMessage(childDir, repb.DigestFunction_SHA256)
	if err != nil {
		t.Fatal(err)
	}

	directory := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				&repb.FileNode{
					Name:   "fileB.txt",
					Digest: fileBDigest,
				},
				&repb.FileNode{
					Name:   "fileB-copy.txt",
					Digest: fileBDigest,
				},
			},
			Directories: []*repb.DirectoryNode{
				&repb.DirectoryNode{
					Name:   "my-directory",
					Digest: childDigest,
				},
			},
		},
		Children: []*repb.Directory{
			childDir,
		},
	}
	hits := metrics.FileCacheRequests.With(prometheus.Labels{metrics.FileCacheRequestStatusLabel: "hit"})
	misses := metrics.FileCacheRequests.With(prometheus.Labels{metrics.FileCacheRequestStatusLabel: "miss"})
	hitsBefore := testutil.ToFloat64(hits)
	missesBefore := testutil.ToFloat64(misses)
	info, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, directory, &dirtools.DownloadTreeOpts{RootDir: tmpDir})
	if err != nil {
		t.Fatal(err)
	}
	assert.NotNil(t, info, "transfers are not nil")
	assert.Equal(t, int64(1), info.FileCount, "one file should be transferred, one linked from filecache")
	assert.Equal(t, int64(len(fileBContents)), info.BytesTransferred, "only file B should be downloaded; file A should be linked from filecache")
	hitCount := testutil.ToFloat64(hits) - hitsBefore
	missCount := testutil.ToFloat64(misses) - missesBefore
	assert.Equal(t, float64(1), hitCount, "file A should count as a filecache hit")
	assert.Equal(t, float64(2), missCount, "both paths of file B should count as filecache misses")
	assert.DirExists(t, filepath.Join(tmpDir, "my-directory"), "my-directory should exist")
	assert.FileExists(t, filepath.Join(tmpDir, "my-directory/fileA.txt"), "fileA.txt should exist")
	assert.FileExists(t, filepath.Join(tmpDir, "fileB.txt"), "fileB.txt should exist")
	assert.FileExists(t, filepath.Join(tmpDir, "fileB-copy.txt"), "fileB-copy.txt should exist")
}

func TestDownloadTree_InputFetchMetadataUsesDeterministicLeafOrder(t *testing.T) {
	env, ctx := testEnv(t)
	tmpDir := testfs.MakeTempDir(t)
	fileCacheTmpDir := testfs.MakeTempDir(t)
	instanceName := "foo"

	linkedAContents := "linked-a"
	downloadedCContents := "downloaded-c"
	downloadedDContents := "downloaded-d"
	linkedBContents := "linked-b"
	downloadedMContents := "downloaded-m"
	linkedZContents := "linked-z"

	linkedADigest := setFile(t, env, ctx, instanceName, linkedAContents)
	downloadedCDigest := setFile(t, env, ctx, instanceName, downloadedCContents)
	downloadedDDigest := setFile(t, env, ctx, instanceName, downloadedDContents)
	linkedBDigest := setFile(t, env, ctx, instanceName, linkedBContents)
	downloadedMDigest := setFile(t, env, ctx, instanceName, downloadedMContents)
	linkedZDigest := setFile(t, env, ctx, instanceName, linkedZContents)
	emptyDigest := &repb.Digest{Hash: digest.EmptySha256, SizeBytes: 0}

	addToFileCache(t, ctx, env, fileCacheTmpDir, linkedAContents)
	addToFileCache(t, ctx, env, fileCacheTmpDir, linkedBContents)
	addToFileCache(t, ctx, env, fileCacheTmpDir, linkedZContents)

	subDir := &repb.Directory{
		Files: []*repb.FileNode{
			{Name: "d.txt", Digest: downloadedDDigest},
		},
	}
	subDigest, err := digest.ComputeForMessage(subDir, repb.DigestFunction_SHA256)
	require.NoError(t, err)

	aDir := &repb.Directory{
		Files: []*repb.FileNode{
			{Name: "a.txt", Digest: linkedADigest},
			{Name: "c.txt", Digest: downloadedCDigest},
		},
		Directories: []*repb.DirectoryNode{
			{Name: "sub", Digest: subDigest},
		},
	}
	aDigest, err := digest.ComputeForMessage(aDir, repb.DigestFunction_SHA256)
	require.NoError(t, err)

	zDir := &repb.Directory{
		Files: []*repb.FileNode{
			{Name: "z.txt", Digest: linkedZDigest},
		},
	}
	zDigest, err := digest.ComputeForMessage(zDir, repb.DigestFunction_SHA256)
	require.NoError(t, err)

	tree := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				{Name: "b.txt", Digest: linkedBDigest},
				{Name: "empty.txt", Digest: emptyDigest},
				{Name: "m.txt", Digest: downloadedMDigest},
			},
			Directories: []*repb.DirectoryNode{
				{Name: "a-dir", Digest: aDigest},
				{Name: "z-dir", Digest: zDigest},
			},
		},
		Children: []*repb.Directory{
			zDir,
			aDir,
			subDir,
		},
	}
	info, err := dirtools.DownloadTree(ctx, env, instanceName, repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{
		RootDir:                  tmpDir,
		RecordInputFetchMetadata: true,
	})
	require.NoError(t, err)
	require.NotNil(t, info)
	require.NotNil(t, info.InputFetchMetadata)

	bitmap := roaring.New()
	err = bitmap.UnmarshalBinary(info.InputFetchMetadata.GetDownloadedFileIndicesBitmap())
	require.NoError(t, err)

	// Deterministic depth-first leaf order with files visited before
	// subdirectories at each level:
	// 0: b.txt
	// 1: empty.txt
	// 2: m.txt
	// 3: a-dir/a.txt
	// 4: a-dir/c.txt
	// 5: a-dir/sub/d.txt
	// 6: z-dir/z.txt
	require.Equal(t, []uint32{2, 4, 5}, bitmap.ToArray())
}

func TestDownloadTree_InputFetchMetadataTracksBytestreamDownloads(t *testing.T) {
	env, ctx := testEnv(t)
	tmpDir := testfs.MakeTempDir(t)

	largeRN, largeFileContent := testdigest.RandomCASResourceBuf(t, dirtools.BatchReadLimitBytes+1)
	err := env.GetCache().Set(ctx, largeRN, largeFileContent)
	require.NoError(t, err)

	tree := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				{
					Name:   "large-file.txt",
					Digest: largeRN.GetDigest(),
				},
			},
		},
	}
	info, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{
		RootDir:                  tmpDir,
		RecordInputFetchMetadata: true,
	})
	require.NoError(t, err)
	require.NotNil(t, info)
	require.NotNil(t, info.InputFetchMetadata)

	bitmap := roaring.New()
	err = bitmap.UnmarshalBinary(info.InputFetchMetadata.GetDownloadedFileIndicesBitmap())
	require.NoError(t, err)

	require.Equal(t, []uint32{0}, bitmap.ToArray())
}

func TestDownloadTree_InputFetchMetadataPreservesUnsetLeafIndices(t *testing.T) {
	env, ctx := testEnv(t)
	tmpDir := testfs.MakeTempDir(t)
	fileCacheTmpDir := testfs.MakeTempDir(t)
	instanceName := "foo"

	cachedContents := "cached"
	preservedContents := "preserved"
	downloadedRootContents := "downloaded-root"
	downloadedChildContents := "downloaded-child"

	cachedDigest := setFile(t, env, ctx, instanceName, cachedContents)
	preservedDigest := setFile(t, env, ctx, instanceName, preservedContents)
	downloadedRootDigest := setFile(t, env, ctx, instanceName, downloadedRootContents)
	downloadedChildDigest := setFile(t, env, ctx, instanceName, downloadedChildContents)
	emptyDigest := &repb.Digest{Hash: digest.EmptySha256, SizeBytes: 0}

	addToFileCache(t, ctx, env, fileCacheTmpDir, cachedContents)
	require.NoError(t, os.WriteFile(filepath.Join(tmpDir, "preserved.txt"), []byte(preservedContents), 0644))

	childDir := &repb.Directory{
		Files: []*repb.FileNode{
			{Name: "downloaded-child.txt", Digest: downloadedChildDigest},
		},
	}
	childDigest, err := digest.ComputeForMessage(childDir, repb.DigestFunction_SHA256)
	require.NoError(t, err)

	preservedNode := &repb.FileNode{Name: "preserved.txt", Digest: preservedDigest}
	tree := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				{Name: "cached.txt", Digest: cachedDigest},
				{Name: "empty.txt", Digest: emptyDigest},
				preservedNode,
				{Name: "downloaded-root.txt", Digest: downloadedRootDigest},
			},
			Directories: []*repb.DirectoryNode{
				{Name: "subdir", Digest: childDigest},
			},
		},
		Children: []*repb.Directory{
			childDir,
		},
	}
	info, err := dirtools.DownloadTree(ctx, env, instanceName, repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{
		RootDir:                  tmpDir,
		RecordInputFetchMetadata: true,
		KnownInputs: map[fspath.Key]*repb.FileNode{
			fspath.NewKey("preserved.txt", false): preservedNode,
		},
	})
	require.NoError(t, err)
	require.NotNil(t, info)
	require.NotNil(t, info.InputFetchMetadata)

	bitmap := roaring.New()
	err = bitmap.UnmarshalBinary(info.InputFetchMetadata.GetDownloadedFileIndicesBitmap())
	require.NoError(t, err)

	// Deterministic depth-first leaf order with files visited before
	// subdirectories at each level:
	// 0: cached.txt
	// 1: empty.txt
	// 2: preserved.txt
	// 3: downloaded-root.txt
	// 4: subdir/downloaded-child.txt
	require.Equal(t, []uint32{3, 4}, bitmap.ToArray())
}

func TestDownloadTreeReturnsEmptyFileWriteError(t *testing.T) {
	env, ctx := testEnv(t)
	tmpDir := testfs.MakeTempDir(t)
	emptyDigest, err := digest.Compute(strings.NewReader(""), repb.DigestFunction_SHA256)
	require.NoError(t, err)
	// Make writing the empty file fail by giving it a name longer than the
	// filesystem allows (255 bytes or characters on common filesystems). Put
	// the file in a new directory, otherwise DownloadTree fails earlier, when
	// it tries to remove any existing entry with that name.
	dir := &repb.Directory{Files: []*repb.FileNode{{Name: strings.Repeat("x", 300), Digest: emptyDigest}}}
	dirDigest, err := digest.ComputeForMessage(dir, repb.DigestFunction_SHA256)
	require.NoError(t, err)
	tree := &repb.Tree{
		Root:     &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "dir", Digest: dirDigest}}},
		Children: []*repb.Directory{dir},
	}

	// The download should fail rather than succeed with the file missing.
	_, err = dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{RootDir: tmpDir})
	require.Error(t, err)
}

func TestDownloadTreeEmptyDigest(t *testing.T) {
	env, ctx := testEnv(t)
	tmpDir := testfs.MakeTempDir(t)
	instanceName := "foo"

	fileContents := "mytestdata"
	fileDigest := setFile(t, env, ctx, instanceName, fileContents)
	emptyDigest := &repb.Digest{
		Hash:      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		SizeBytes: 0,
	}

	childDir := &repb.Directory{
		Files: []*repb.FileNode{
			&repb.FileNode{
				Name:   "fileA.txt",
				Digest: fileDigest,
			},
		},
	}

	childDigest, err := digest.ComputeForMessage(childDir, repb.DigestFunction_SHA256)
	if err != nil {
		t.Fatal(err)
	}

	directory := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				&repb.FileNode{
					Name:   "file_empty.txt",
					Digest: emptyDigest,
				},
				&repb.FileNode{
					Name:   "file_notempty.txt",
					Digest: fileDigest,
				},
			},
			Directories: []*repb.DirectoryNode{
				&repb.DirectoryNode{
					Name:   "my-empty-directory",
					Digest: emptyDigest,
				},
				&repb.DirectoryNode{
					Name:   "my-notempty-directory",
					Digest: childDigest,
				},
			},
		},
		Children: []*repb.Directory{
			childDir,
		},
	}
	info, err := dirtools.DownloadTree(ctx, env, "foo", repb.DigestFunction_SHA256, directory, &dirtools.DownloadTreeOpts{RootDir: tmpDir})
	if err != nil {
		t.Fatal(err)
	}
	assert.NotNil(t, info, "transfers are not nil")
	assert.Equal(t, int64(1), info.FileCount, "only one unique file should be transferred")
	assert.Equal(t, int64(len(fileContents)), info.BytesTransferred)
	assert.DirExists(t, filepath.Join(tmpDir, "my-empty-directory"), "my-empty-directory should exist")
	assert.DirExists(t, filepath.Join(tmpDir, "my-notempty-directory"), "my-notempty-directory should exist")
	assert.FileExists(t, filepath.Join(tmpDir, "my-notempty-directory/fileA.txt"), "fileA.txt should exist")
	assert.FileExists(t, filepath.Join(tmpDir, "file_empty.txt"), "file_empty.txt should exist")
	assert.FileExists(t, filepath.Join(tmpDir, "file_notempty.txt"), "file_notempty.txt should exist")
}

func TestDownloadTreeExistingCorrectSymlink(t *testing.T) {
	env, ctx := testEnv(t)
	tmpDir := testfs.MakeTempDir(t)
	instanceName := "foo"
	fileADigest := setFile(t, env, ctx, instanceName, "mytestdataA")
	fileBDigest := setFile(t, env, ctx, instanceName, "mytestdataB")

	directory := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				&repb.FileNode{
					Name:   "fileA.txt",
					Digest: fileADigest,
				},
			},
			Symlinks: []*repb.SymlinkNode{
				&repb.SymlinkNode{
					Name:   "fileA.symlink",
					Target: "./fileA.txt",
				},
			},
		},
	}

	_, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, directory, &dirtools.DownloadTreeOpts{RootDir: tmpDir})
	if err != nil {
		t.Fatal(err)
	}

	target, err := os.Readlink(filepath.Join(tmpDir, "fileA.symlink"))
	assert.NoError(t, err, "should be able to read symlink target")
	assert.Equal(t, "./fileA.txt", target)
	targetContents, err := os.ReadFile(filepath.Join(tmpDir, "fileA.symlink"))
	assert.NoError(t, err)
	assert.Equal(t, "mytestdataA", string(targetContents), "symlinked file contents should match target file")

	directory = &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				&repb.FileNode{
					Name:   "fileB.txt",
					Digest: fileBDigest,
				},
			},
			Symlinks: []*repb.SymlinkNode{
				&repb.SymlinkNode{
					Name:   "fileA.symlink",
					Target: "./fileA.txt",
				},
			},
		},
	}

	_, err = dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, directory, &dirtools.DownloadTreeOpts{RootDir: tmpDir})
	if err != nil {
		t.Fatal(err)
	}
	target, err = os.Readlink(filepath.Join(tmpDir, "fileA.symlink"))
	assert.NoError(t, err, "should be able to read symlink target")
	assert.Equal(t, "./fileA.txt", target)
	targetContents, err = os.ReadFile(filepath.Join(tmpDir, "fileA.symlink"))
	assert.NoError(t, err)
	assert.Equal(t, "mytestdataA", string(targetContents), "symlinked file contents should match target file")
}

func TestDownloadTreeExistingIncorrectSymlink(t *testing.T) {
	env, ctx := testEnv(t)
	tmpDir := testfs.MakeTempDir(t)
	instanceName := "foo"
	fileADigest := setFile(t, env, ctx, instanceName, "mytestdataA")
	fileBDigest := setFile(t, env, ctx, instanceName, "mytestdataB")

	directory := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				&repb.FileNode{
					Name:   "fileA.txt",
					Digest: fileADigest,
				},
			},
			Symlinks: []*repb.SymlinkNode{
				&repb.SymlinkNode{
					Name:   "fileA.symlink",
					Target: "./fileA.txt",
				},
			},
		},
	}

	_, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, directory, &dirtools.DownloadTreeOpts{RootDir: tmpDir})
	if err != nil {
		t.Fatal(err)
	}

	target, err := os.Readlink(filepath.Join(tmpDir, "fileA.symlink"))
	assert.NoError(t, err, "should be able to read symlink target")
	assert.Equal(t, "./fileA.txt", target)
	targetContents, err := os.ReadFile(filepath.Join(tmpDir, "fileA.symlink"))
	assert.NoError(t, err)
	assert.Equal(t, "mytestdataA", string(targetContents), "symlinked file contents should match target file")

	directory = &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				&repb.FileNode{
					Name:   "fileB.txt",
					Digest: fileBDigest,
				},
			},
			Symlinks: []*repb.SymlinkNode{
				&repb.SymlinkNode{
					Name:   "fileA.symlink",
					Target: "./fileB.txt",
				},
			},
		},
	}

	_, err = dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, directory, &dirtools.DownloadTreeOpts{RootDir: tmpDir})
	if err != nil {
		t.Fatal(err)
	}
	target, err = os.Readlink(filepath.Join(tmpDir, "fileA.symlink"))
	assert.NoError(t, err, "should be able to read symlink target")
	assert.Equal(t, "./fileB.txt", target)
	targetContents, err = os.ReadFile(filepath.Join(tmpDir, "fileA.symlink"))
	assert.NoError(t, err)
	assert.Equal(t, "mytestdataB", string(targetContents), "symlinked file contents should match target file")
}

func TestDownloadTree_ReplacesExistingSymlinks(t *testing.T) {
	for _, tc := range []struct {
		name     string
		contents string
		// If set, add the contents to the file cache and not to the CAS,
		// so that the files can only be linked from the file cache.
		fileCacheOnly bool
		// If set, remove the CAS client, so that files are always downloaded
		// with ByteStream.Read and never with BatchReadBlobs.
		byteStreamOnly bool
	}{
		{name: "FilesLinkedFromFileCache", contents: "abc", fileCacheOnly: true},
		{name: "FilesDownloadedWithBatchReadBlobs", contents: "abc"},
		{name: "FilesDownloadedWithByteStream", contents: "abc", byteStreamOnly: true},
		{name: "EmptyFilesWrittenWithoutDownload", contents: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, ctx := testEnv(t)
			if tc.fileCacheOnly {
				addToFileCache(t, ctx, env, testfs.MakeTempDir(t), tc.contents)
			} else {
				setFile(t, env, ctx, "", tc.contents)
			}
			if tc.byteStreamOnly {
				env.SetContentAddressableStorageClient(nil)
			}
			d, err := digest.Compute(strings.NewReader(tc.contents), repb.DigestFunction_SHA256)
			require.NoError(t, err)
			dir := &repb.Directory{
				Files:    []*repb.FileNode{{Name: "b.txt", Digest: d}},
				Symlinks: []*repb.SymlinkNode{{Name: "link", Target: "b.txt"}},
			}
			dirDigest, err := digest.ComputeForMessage(dir, repb.DigestFunction_SHA256)
			require.NoError(t, err)
			tree := &repb.Tree{
				Root: &repb.Directory{
					// Include multiple files with the same digest to test
					// copying. The fetcher downloads a digest once and copies
					// the file to the other paths.
					Files:       []*repb.FileNode{{Name: "a.txt", Digest: d}, {Name: "c.txt", Digest: d}},
					Directories: []*repb.DirectoryNode{{Name: "dir", Digest: dirDigest}},
				},
				Children: []*repb.Directory{dir},
			}
			otherDir := testfs.MakeTempDir(t)
			testfs.WriteAllFileContents(t, otherDir, map[string]string{"a.txt": "other", "c.txt": "other"})
			testfs.MakeDirAll(t, otherDir, "dir")
			rootDir := testfs.MakeTempDir(t)
			for _, name := range []string{"a.txt", "c.txt", "dir"} {
				err := os.Symlink(filepath.Join(otherDir, name), filepath.Join(rootDir, name))
				require.NoError(t, err)
			}

			_, err = dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{RootDir: rootDir})
			require.NoError(t, err)

			testfs.AssertExactFileContents(t, otherDir, map[string]string{"a.txt": "other", "c.txt": "other", "dir": testfs.EmptyDir})
			testfs.AssertExactFileContents(t, rootDir, map[string]string{"a.txt": tc.contents, "c.txt": tc.contents, "dir/b.txt": tc.contents})
			target, err := os.Readlink(filepath.Join(rootDir, "dir/link"))
			require.NoError(t, err)
			assert.Equal(t, "b.txt", target)
		})
	}
}

func TestDownloadTree_NonEmptyDirectoryAtFilePath(t *testing.T) {
	env, ctx := testEnv(t)
	d := setFile(t, env, ctx, "", "abc")
	tree := &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{{Name: "a.txt", Digest: d}}}}
	rootDir := testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, rootDir, map[string]string{"a.txt/b.txt": "local"})

	_, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{RootDir: rootDir})
	require.Error(t, err)

	testfs.AssertExactFileContents(t, rootDir, map[string]string{"a.txt/b.txt": "local"})
}

func TestDownloadTree_KnownInputInReplacedDirectory(t *testing.T) {
	env, ctx := testEnv(t)
	d := setFile(t, env, ctx, "", "abc")
	dir := &repb.Directory{Files: []*repb.FileNode{{Name: "b.txt", Digest: d}}}
	dirDigest, err := digest.ComputeForMessage(dir, repb.DigestFunction_SHA256)
	require.NoError(t, err)
	tree := &repb.Tree{
		Root:     &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "dir", Digest: dirDigest}}},
		Children: []*repb.Directory{dir},
	}
	rootDir := testfs.MakeTempDir(t)
	_, err = dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{RootDir: rootDir})
	require.NoError(t, err)
	err = os.RemoveAll(filepath.Join(rootDir, "dir"))
	require.NoError(t, err)
	err = os.Symlink(testfs.MakeTempDir(t), filepath.Join(rootDir, "dir"))
	require.NoError(t, err)

	knownInputs := map[fspath.Key]*repb.FileNode{fspath.NewKey("dir/b.txt", false /*=caseInsensitive*/): dir.GetFiles()[0]}
	_, err = dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{RootDir: rootDir, KnownInputs: knownInputs})
	require.NoError(t, err)

	testfs.AssertExactFileContents(t, rootDir, map[string]string{"dir/b.txt": "abc"})
}

func TestDownloadTree_FileAtDirectoryPath(t *testing.T) {
	env, ctx := testEnv(t)
	d := setFile(t, env, ctx, "", "abc")
	dir := &repb.Directory{Files: []*repb.FileNode{{Name: "b.txt", Digest: d}}}
	dirDigest, err := digest.ComputeForMessage(dir, repb.DigestFunction_SHA256)
	require.NoError(t, err)
	tree := &repb.Tree{
		Root:     &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "dir", Digest: dirDigest}}},
		Children: []*repb.Directory{dir},
	}
	rootDir := testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, rootDir, map[string]string{"dir": "local"})

	_, err = dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{RootDir: rootDir})
	require.Error(t, err)

	testfs.AssertExactFileContents(t, rootDir, map[string]string{"dir": "local"})
}

type controlledCache struct {
	interfaces.Cache

	mu            sync.Mutex
	readerDelay   map[digest.Key]chan struct{}
	readerCalls   chan struct{}
	getMultiDelay map[digest.Key]chan struct{}
	getMultiCalls chan struct{}
}

func (cc *controlledCache) Reader(ctx context.Context, r *rspb.ResourceName, uncompressedOffset, limit int64) (io.ReadCloser, error) {
	dk := digest.NewKey(r.GetDigest())
	cc.mu.Lock()
	delay, ok := cc.readerDelay[dk]
	calls := cc.readerCalls
	cc.mu.Unlock()

	if calls != nil {
		calls <- struct{}{}
	}
	if ok {
		log.CtxInfof(ctx, "Injecting artificial reader delay for %s", digest.String(r.GetDigest()))
		<-delay
	}

	return cc.Cache.Reader(ctx, r, uncompressedOffset, limit)
}

func (cc *controlledCache) GetMulti(ctx context.Context, resources []*rspb.ResourceName) (map[*repb.Digest][]byte, error) {
	var calls chan struct{}
	delays := make([]chan struct{}, 0)
	cc.mu.Lock()
	calls = cc.getMultiCalls
	for _, r := range resources {
		if delay, ok := cc.getMultiDelay[digest.NewKey(r.GetDigest())]; ok {
			delays = append(delays, delay)
		}
	}
	cc.mu.Unlock()

	if calls != nil {
		calls <- struct{}{}
	}
	for _, delay := range delays {
		<-delay
	}

	return cc.Cache.GetMulti(ctx, resources)
}

func (cc *controlledCache) InjectReaderPause(dk digest.Key) func() {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	done := make(chan struct{})
	cc.readerDelay[dk] = done
	return func() {
		close(done)
		cc.mu.Lock()
		delete(cc.readerDelay, dk)
		cc.mu.Unlock()
	}
}

func (cc *controlledCache) InjectGetMultiPause(dk digest.Key) func() {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if cc.getMultiDelay == nil {
		cc.getMultiDelay = make(map[digest.Key]chan struct{})
	}
	done := make(chan struct{})
	cc.getMultiDelay[dk] = done
	return func() {
		close(done)
		cc.mu.Lock()
		delete(cc.getMultiDelay, dk)
		cc.mu.Unlock()
	}
}

func TestTreeFetcher_PrefetchPaths_FetchesOnlyListedFiles(t *testing.T) {
	env, ctx := testEnv(t)
	a := &repb.FileNode{Name: "a", Digest: setFile(t, env, ctx, "", "a")}
	b := &repb.FileNode{Name: "b", Digest: setFile(t, env, ctx, "", "b")}
	tree := &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{a, b}}}
	tf, err := dirtools.NewTreeFetcher(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{
		PrefetchPaths:            map[fspath.Key]struct{}{fspath.NewKey("b", false): {}},
		TrackTransfers:           true,
		RecordInputFetchMetadata: true,
	})
	require.NoError(t, err)
	state, err := tf.Start()
	require.NoError(t, err)
	info, err := tf.Wait()
	require.NoError(t, err)

	require.Equal(t, map[string]*repb.FileNode{"a": a, "b": b}, state.NeedFetching)
	require.False(t, env.GetFileCache().ContainsFile(ctx, a))
	require.True(t, env.GetFileCache().ContainsFile(ctx, b))

	bitmap := roaring.New()
	require.NoError(t, bitmap.UnmarshalBinary(info.InputFetchMetadata.GetDownloadedFileIndicesBitmap()))
	// b should be recorded at index 1 even though a was skipped, because
	// bitmap indexes count every file in the tree.
	require.Equal(t, []uint32{1}, bitmap.ToArray())
}

func TestNewTreeFetcher_PrefetchPathsWithRootDir_ReturnsInvalidArgument(t *testing.T) {
	env, ctx := testEnv(t)
	_, err := dirtools.NewTreeFetcher(ctx, env, "", repb.DigestFunction_SHA256, &repb.Tree{}, &dirtools.DownloadTreeOpts{
		RootDir:       testfs.MakeTempDir(t),
		PrefetchPaths: map[fspath.Key]struct{}{},
	})
	require.True(t, status.IsInvalidArgumentError(err))
}

func TestTreeFetcher_PinFiles_KeepsEvictedFilesUntilUnpinned(t *testing.T) {
	env, ctx := testEnv(t)
	fc := env.GetFileCache()
	addToFileCache(t, ctx, env, testfs.MakeTempDir(t), "cached")
	cachedDigest := setFile(t, env, ctx, "", "cached")
	largeRN, largeContents := testdigest.RandomCASResourceBuf(t, rpcutil.GRPCMaxSizeBytes+1)
	err := env.GetCache().Set(ctx, largeRN, largeContents)
	require.NoError(t, err)
	files := []*repb.FileNode{
		{Name: "cached", Digest: cachedDigest},
		// The file cache only has the non-executable file. Downloading the
		// executable one adds both of them, but each should be pinned once.
		{Name: "cached_executable", Digest: cachedDigest, IsExecutable: true},
		{Name: "large", Digest: largeRN.GetDigest()},
		{Name: "small", Digest: setFile(t, env, ctx, "", "small")},
	}
	tree := &repb.Tree{Root: &repb.Directory{Files: files}}
	tf, err := dirtools.NewTreeFetcher(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{PinFiles: true})
	require.NoError(t, err)
	_, err = tf.Start()
	require.NoError(t, err)
	_, err = tf.Wait()
	require.NoError(t, err)

	// Every file should stay on disk after it is evicted.
	var paths []string
	for _, node := range files {
		path, ok := tf.PinnedPath(node)
		require.True(t, ok, node.GetName())
		evicted := fc.DeleteFile(ctx, node)
		require.True(t, evicted, node.GetName())
		require.FileExists(t, path, node.GetName())
		paths = append(paths, path)
	}

	tf.UnpinFiles()

	// The evicted files should be deleted now that nothing pins them.
	for i, node := range files {
		require.NoFileExists(t, paths[i], node.GetName())
		_, ok := tf.PinnedPath(node)
		require.False(t, ok, node.GetName())
	}
}

// evictBeforePinFileCache evicts files right before the first PinFile calls that
// would find them.
type evictBeforePinFileCache struct {
	interfaces.FileCache
	evictions int
}

func (fc *evictBeforePinFileCache) PinFile(ctx context.Context, node *repb.FileNode) (string, func(), error) {
	if fc.evictions > 0 && fc.DeleteFile(ctx, node) {
		fc.evictions--
	}
	return fc.FileCache.PinFile(ctx, node)
}

func TestTreeFetcher_PinFiles_EvictedBeforePin_AddsFileAgain(t *testing.T) {
	for _, tc := range []struct {
		name       string
		sizeBytes  int64
		evictions  int
		wantPinned bool
	}{
		{name: "Batch", sizeBytes: 10, evictions: 1, wantPinned: true},
		{name: "ByteStream", sizeBytes: rpcutil.GRPCMaxSizeBytes + 1, evictions: 1, wantPinned: true},
		// The fetch should still succeed, since the file can be downloaded
		// again when it is opened.
		{name: "AlwaysEvicted", sizeBytes: 10, evictions: 100, wantPinned: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, ctx := testEnv(t)
			env.SetFileCache(&evictBeforePinFileCache{FileCache: env.GetFileCache(), evictions: tc.evictions})
			rn, contents := testdigest.RandomCASResourceBuf(t, tc.sizeBytes)
			err := env.GetCache().Set(ctx, rn, contents)
			require.NoError(t, err)
			node := &repb.FileNode{Name: "input", Digest: rn.GetDigest()}
			tree := &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{node}}}
			tf, err := dirtools.NewTreeFetcher(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{PinFiles: true})
			require.NoError(t, err)
			_, err = tf.Start()
			require.NoError(t, err)
			defer tf.UnpinFiles()

			_, err = tf.Wait()

			require.NoError(t, err)
			path, ok := tf.PinnedPath(node)
			require.Equal(t, tc.wantPinned, ok)
			if tc.wantPinned {
				b, err := os.ReadFile(path)
				require.NoError(t, err)
				require.True(t, bytes.Equal(contents, b))
			}
		})
	}
}

func TestTreeFetcher_UnpinFilesDuringFetch_LeavesNoFilesPinned(t *testing.T) {
	env, ctx := testEnv(t)
	fc := env.GetFileCache()
	rn, contents := testdigest.RandomCASResourceBuf(t, rpcutil.GRPCMaxSizeBytes+1)
	err := env.GetCache().Set(ctx, rn, contents)
	require.NoError(t, err)
	node := &repb.FileNode{Name: "input", Digest: rn.GetDigest()}
	tree := &repb.Tree{Root: &repb.Directory{Files: []*repb.FileNode{node}}}
	unblockRead := env.GetCache().(*controlledCache).InjectReaderPause(digest.NewKey(rn.GetDigest()))
	tf, err := dirtools.NewTreeFetcher(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{PinFiles: true})
	require.NoError(t, err)
	_, err = tf.Start()
	require.NoError(t, err)

	tf.UnpinFiles()
	unblockRead()
	_, err = tf.Wait()
	require.NoError(t, err)

	// Get the path of the file, then evict it. The file should be deleted right
	// away, because the fetcher should not have pinned it.
	path, unpin, err := fc.PinFile(ctx, node)
	require.NoError(t, err)
	unpin()
	evicted := fc.DeleteFile(ctx, node)
	require.True(t, evicted)
	require.NoFileExists(t, path)
}

func TestDownloadTreeDirectlyToFileCache(t *testing.T) {
	env, ctx := testEnv(t)

	instanceName := "foo"
	file1Contents := "mytestdataA"
	file2Contents := "mytestdataB-withDifferentLength"
	file1Digest := setFile(t, env, ctx, instanceName, file1Contents)
	file2Digest := setFile(t, env, ctx, instanceName, file2Contents)
	tmp := testfs.MakeTempDir(t)
	addToFileCache(t, ctx, env, tmp, file1Contents)

	largeRN, largeFileContent := testdigest.RandomCASResourceBuf(t, rpcutil.GRPCMaxSizeBytes+1)
	err := env.GetCache().Set(ctx, largeRN, largeFileContent)
	require.NoError(t, err)

	fileNode1 := &repb.FileNode{
		Name:   "fileA.txt",
		Digest: file1Digest,
	}
	childDir := &repb.Directory{
		Files: []*repb.FileNode{
			fileNode1,
		},
	}

	childDigest, err := digest.ComputeForMessage(childDir, repb.DigestFunction_SHA256)
	require.NoError(t, err)

	fileNode2 := &repb.FileNode{
		Name:   "fileB.txt",
		Digest: file2Digest,
	}
	largeFileNode := &repb.FileNode{
		Name:   "largeFile.txt",
		Digest: largeRN.GetDigest(),
	}
	directory := &repb.Tree{
		Root: &repb.Directory{
			Files: []*repb.FileNode{
				fileNode2,
				largeFileNode,
			},
			Directories: []*repb.DirectoryNode{
				{
					Name:   "my-directory",
					Digest: childDigest,
				},
			},
		},
		Children: []*repb.Directory{
			childDir,
		},
	}

	cc := env.GetCache().(*controlledCache)
	unblockLargeRead := cc.InjectReaderPause(digest.NewKey(largeRN.GetDigest()))

	// Not specifying a download directory so the inputs should be downloaded directly into the file cache.
	tf, err := dirtools.NewTreeFetcher(ctx, env, "", repb.DigestFunction_SHA256, directory, &dirtools.DownloadTreeOpts{})
	require.NoError(t, err)
	_, err = tf.Start()
	require.NoError(t, err)

	err = tf.Fetch(ctx, fileNode1)
	require.NoError(t, err)
	err = tf.Fetch(ctx, fileNode2)
	require.NoError(t, err)

	{
		// Try fetching a digest for which there is already a fetch in progress.
		// As the cache reader is intentionally blocked, the fetch should timeout.
		timeoutCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		err = tf.Fetch(timeoutCtx, largeFileNode)
		cancel()
		require.ErrorIs(t, err, context.DeadlineExceeded)

		// Now unblock the reader after a short delay. The fetch should be
		// unblocked when the cache read succeeds.
		go func() {
			time.Sleep(100 * time.Millisecond)
			unblockLargeRead()
		}()
		err = tf.Fetch(ctx, largeFileNode)
		require.NoError(t, err)
	}

	info, err := tf.Wait()
	require.NoError(t, err)

	require.Equal(t, int64(2), info.FileCount, "two files should be transferred, one linked from filecache")
	require.Equal(t, int64(len(file2Contents)+len(largeFileContent)), info.BytesTransferred, "two files should be transferred. file 1 should be linked from filecache")

	fc := env.GetFileCache()
	require.True(t, fc.ContainsFile(ctx, fileNode1), "file 1 should be in the file cache")
	require.True(t, fc.ContainsFile(ctx, fileNode2), "file 2 should be in the file cache")
	require.True(t, fc.ContainsFile(ctx, largeFileNode), "large file should be in the file cache")
}

func TestDownloadTree_ChunkedInputFiles_ReusesCachedChunksAndUpdatesLocations(t *testing.T) {
	flags.Set(t, "cache.client.enable_download_compression", false)

	env, ctx := testEnv(t)
	fileCache := &countingFileCache{
		FileCache: env.GetFileCache(),
		adds:      make(map[string]int),
		opens:     make(map[string]int),
	}
	env.SetFileCache(fileCache)

	byteStream := &countingByteStreamClient{
		ByteStreamClient: env.GetByteStreamClient(),
		reads:            make(map[string]int),
	}
	env.SetByteStreamClient(byteStream)

	makeChunk := func(label byte) []byte {
		chunk := bytes.Repeat([]byte{label}, 2*1024*1024)
		copy(chunk, []byte(fmt.Sprintf("%s-%c", t.Name(), label)))
		return chunk
	}
	chunkA := makeChunk('A')
	chunkB := makeChunk('B')
	chunkC := makeChunk('C')
	chunkD := makeChunk('D')
	chunkE := makeChunk('E')

	putChunk := func(data []byte) *repb.Digest {
		d, err := digest.Compute(bytes.NewReader(data), repb.DigestFunction_SHA256)
		require.NoError(t, err)
		rn := digest.NewCASResourceName(d, "", repb.DigestFunction_SHA256)
		require.NoError(t, env.GetCache().Set(ctx, rn.ToProto(), data))
		return d
	}
	chunkADigest := putChunk(chunkA)
	chunkBDigest := putChunk(chunkB)
	chunkCDigest := putChunk(chunkC)
	chunkDDigest := putChunk(chunkD)
	chunkEDigest := putChunk(chunkE)

	makeBlob := func(name string, chunks [][]byte, chunkDigests []*repb.Digest) (*repb.FileNode, []byte) {
		blob := make([]byte, 0, len(chunks)*len(chunks[0]))
		for _, chunk := range chunks {
			blob = append(blob, chunk...)
		}
		blobDigest, err := digest.Compute(bytes.NewReader(blob), repb.DigestFunction_SHA256)
		require.NoError(t, err)
		_, err = env.GetContentAddressableStorageClient().SpliceBlob(ctx, &repb.SpliceBlobRequest{
			BlobDigest:     blobDigest,
			ChunkDigests:   chunkDigests,
			DigestFunction: repb.DigestFunction_SHA256,
		})
		require.NoError(t, err)
		return &repb.FileNode{Name: name, Digest: blobDigest}, blob
	}
	fileNode1, blob1 := makeBlob("large-1.bin", [][]byte{chunkA, chunkB, chunkC}, []*repb.Digest{chunkADigest, chunkBDigest, chunkCDigest})
	fileNode2, blob2 := makeBlob("large-2.bin", [][]byte{chunkA, chunkB, chunkD}, []*repb.Digest{chunkADigest, chunkBDigest, chunkDDigest})
	fileNode3, blob3 := makeBlob("large-3.bin", [][]byte{chunkE, chunkB, chunkD}, []*repb.Digest{chunkEDigest, chunkBDigest, chunkDDigest})

	download := func(node *repb.FileNode, want []byte) {
		rootDir := testfs.MakeTempDir(t)
		info, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, &repb.Tree{
			Root: &repb.Directory{
				Files: []*repb.FileNode{node},
			},
		}, &dirtools.DownloadTreeOpts{
			RootDir:           rootDir,
			ChunkedInputFiles: true,
		})
		require.NoError(t, err)
		require.Equal(t, int64(1), info.FileCount)
		require.Equal(t, int64(len(want)), info.BytesTransferred)

		got, err := os.ReadFile(filepath.Join(rootDir, node.GetName()))
		require.NoError(t, err)
		require.Equal(t, want, got)
	}

	chunkReadCount := func(d *repb.Digest) int {
		// cachetools.GetBlob upgrades large reads to ZSTD regardless of the
		// enable_download_compression flag, so look up the compressed name.
		rn := digest.NewCASResourceName(d, "", repb.DigestFunction_SHA256)
		rn.SetCompressor(repb.Compressor_ZSTD)
		return byteStream.readCount(rn.DownloadString())
	}

	download(fileNode1, blob1)
	require.True(t, env.GetFileCache().ContainsFile(ctx, fileNode1))
	require.Equal(t, 1, fileCache.addCount(fileNode1))
	require.Equal(t, 1, chunkReadCount(chunkADigest))
	require.Equal(t, 1, chunkReadCount(chunkBDigest))
	require.Equal(t, 1, chunkReadCount(chunkCDigest))

	download(fileNode2, blob2)
	require.True(t, env.GetFileCache().ContainsFile(ctx, fileNode2))
	require.Equal(t, 1, fileCache.addCount(fileNode2))
	require.Equal(t, 1, chunkReadCount(chunkADigest))
	require.Equal(t, 1, chunkReadCount(chunkBDigest))
	require.Equal(t, 1, chunkReadCount(chunkCDigest))
	require.Equal(t, 1, chunkReadCount(chunkDDigest))
	require.GreaterOrEqual(t, fileCache.openCount(fileNode1), 2)

	require.True(t, env.GetFileCache().DeleteFile(ctx, fileNode1))
	require.False(t, env.GetFileCache().ContainsFile(ctx, fileNode1))

	download(fileNode3, blob3)
	require.True(t, env.GetFileCache().ContainsFile(ctx, fileNode3))
	require.Equal(t, 1, fileCache.addCount(fileNode3))
	require.Equal(t, 1, chunkReadCount(chunkADigest))
	require.Equal(t, 1, chunkReadCount(chunkBDigest))
	require.Equal(t, 1, chunkReadCount(chunkCDigest))
	require.Equal(t, 1, chunkReadCount(chunkDDigest))
	require.Equal(t, 1, chunkReadCount(chunkEDigest))
	require.GreaterOrEqual(t, fileCache.openCount(fileNode2), 2)
}

func TestDownloadTree_InputDownloadConcurrency(t *testing.T) {
	for _, limit := range []int{1, 4} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			flags.Set(t, "cache.client.input_download_concurrency", limit)
			dirtools.ResetInputDownloadLimiterForTest()
			env, ctx := testEnv(t)
			client := &trackingClient{
				ContentAddressableStorageClient: env.GetContentAddressableStorageClient(),
				ByteStreamClient:                env.GetByteStreamClient(),
			}
			env.SetContentAddressableStorageClient(client)
			env.SetByteStreamClient(client)

			// Download several trees at once, each with a mix of small
			// files, which are batched, and large files, which are streamed.
			eg := &errgroup.Group{}
			for range 3 {
				root := &repb.Directory{}
				for i := range 10 {
					size := int64(100)
					if i%5 == 0 {
						size = 3 * 1024 * 1024
					}
					rn, content := testdigest.RandomCASResourceBuf(t, size)
					err := env.GetCache().Set(ctx, rn, content)
					require.NoError(t, err)
					root.Files = append(root.Files, &repb.FileNode{Name: fmt.Sprintf("file-%d", i), Digest: rn.GetDigest()})
				}
				rootDir := testfs.MakeTempDir(t)
				eg.Go(func() error {
					_, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, &repb.Tree{Root: root}, &dirtools.DownloadTreeOpts{RootDir: rootDir})
					return err
				})
			}
			err := eg.Wait()
			require.NoError(t, err)

			// Both kinds of reads should have happened, with no more files
			// being read at once than the limit.
			batchReads, streamReads, maxInFlight := client.batchReads, client.streamReads, client.maxInFlight
			require.Positive(t, batchReads)
			require.Positive(t, streamReads)
			require.LessOrEqual(t, maxInFlight, limit)
		})
	}
}

func TestUploadTree_OutputUploadConcurrency(t *testing.T) {
	for _, limit := range []int{1, 4} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			flags.Set(t, "cache.client.output_upload_concurrency", limit)
			cachetools.ResetOutputUploadLimiterForTest()
			env, ctx := testEnv(t)
			client := &trackingClient{
				ContentAddressableStorageClient: env.GetContentAddressableStorageClient(),
				ByteStreamClient:                env.GetByteStreamClient(),
			}
			env.SetContentAddressableStorageClient(client)
			env.SetByteStreamClient(client)

			// Upload several trees at once, each with a mix of small files,
			// which are batched, and large files, which are streamed.
			eg := &errgroup.Group{}
			for range 3 {
				rootDir := testfs.MakeTempDir(t)
				contents := map[string]string{}
				for i := range 10 {
					size := int64(100)
					if i%5 == 0 {
						size = 3 * 1024 * 1024
					}
					_, content := testdigest.RandomCASResourceBuf(t, size)
					contents[fmt.Sprintf("out/file-%d", i)] = string(content)
				}
				testfs.WriteAllFileContents(t, rootDir, contents)
				cmd := &repb.Command{OutputPaths: []string{"out"}}
				dirHelper := dirtools.NewDirHelper(rootDir, cmd, fs.FileMode(0o755))
				eg.Go(func() error {
					_, err := dirtools.UploadTree(ctx, env, dirHelper, "", repb.DigestFunction_SHA256, cmd, &repb.ActionResult{}, false /*=addToFileCache*/, nil /*=chunkingParams*/)
					return err
				})
			}
			err := eg.Wait()
			require.NoError(t, err)

			// Both kinds of writes should have happened, with no more write
			// RPCs in flight at once than the limit.
			batchWrites, streamWrites, maxInFlight := client.batchWrites, client.streamWrites, client.maxInFlight
			require.Positive(t, batchWrites)
			require.Positive(t, streamWrites)
			require.LessOrEqual(t, maxInFlight, limit)
		})
	}
}

func BenchmarkUploadTree(b *testing.B) {
	for _, numFiles := range []int{10_000, 100_000} {
		b.Run(fmt.Sprintf("files=%d", numFiles), func(b *testing.B) {
			env, ctx := testEnv(b)
			rootDir := testfs.MakeTempDir(b)
			outputDir := "bazel-out/k8-fastbuild/bin/pkg/out"
			testfs.WriteRandomTree(b, filepath.Join(rootDir, outputDir), numFiles, int64(numFiles)*2048 /*=totalBytes*/)
			cmd := &repb.Command{OutputPaths: []string{outputDir}}
			dirHelper := dirtools.NewDirHelper(rootDir, cmd, fs.FileMode(0o755))
			// Warm remote cache outside the loop since we're not measuring
			// remote cache performance here.
			_, err := dirtools.UploadTree(ctx, env, dirHelper, "", repb.DigestFunction_SHA256, cmd, &repb.ActionResult{}, false /*=addToFileCache*/, nil /*=chunkingParams*/)
			require.NoError(b, err)
			for b.Loop() {
				_, err := dirtools.UploadTree(ctx, env, dirHelper, "", repb.DigestFunction_SHA256, cmd, &repb.ActionResult{}, false /*=addToFileCache*/, nil /*=chunkingParams*/)
				require.NoError(b, err)
			}
		})
	}
}

func BenchmarkDownloadTree(b *testing.B) {
	for _, numFiles := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("files=%d", numFiles), func(b *testing.B) {
			env, ctx := testEnv(b)
			srcDir := testfs.MakeTempDir(b)
			testfs.WriteRandomTree(b, filepath.Join(srcDir, "out"), numFiles, int64(numFiles)*2048 /*=totalBytes*/)
			cmd := &repb.Command{OutputPaths: []string{"out"}}
			dirHelper := dirtools.NewDirHelper(srcDir, cmd, fs.FileMode(0o755))
			// Upload the files and add them to the file cache, since most
			// inputs are linked from the file cache.
			actionResult := &repb.ActionResult{}
			_, err := dirtools.UploadTree(ctx, env, dirHelper, "", repb.DigestFunction_SHA256, cmd, actionResult, true /*=addToFileCache*/, nil /*=chunkingParams*/)
			require.NoError(b, err)
			tree := &repb.Tree{}
			treeRN := digest.NewCASResourceName(actionResult.GetOutputDirectories()[0].GetTreeDigest(), "", repb.DigestFunction_SHA256)
			err = cachetools.GetBlobAsProto(ctx, env.GetByteStreamClient(), treeRN, tree)
			require.NoError(b, err)

			b.Run("workspace=new", func(b *testing.B) {
				rootDir := filepath.Join(testfs.MakeTempDir(b), "root")
				for b.Loop() {
					b.StopTimer()
					err := os.RemoveAll(rootDir)
					require.NoError(b, err)
					err = os.Mkdir(rootDir, 0o755)
					require.NoError(b, err)
					b.StartTimer()
					info, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{RootDir: rootDir})
					require.NoError(b, err)
					require.Zero(b, info.FileCount, "files downloaded")
				}
			})
			for _, tc := range []struct {
				name string
				// halfChanged is whether half of the inputs differ from the
				// ones that the previous task left in the workspace.
				halfChanged bool
			}{
				{name: "workspace=reused", halfChanged: false},
				{name: "workspace=reused_half_changed", halfChanged: true},
			} {
				b.Run(tc.name, func(b *testing.B) {
					rootDir := testfs.MakeTempDir(b)
					tf, err := dirtools.NewTreeFetcher(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{RootDir: rootDir, TrackTransfers: true})
					require.NoError(b, err)
					inputs, err := tf.Start()
					require.NoError(b, err)
					_, err = tf.Wait()
					require.NoError(b, err)
					knownInputs := make(map[fspath.Key]*repb.FileNode, len(inputs.NeedFetching))
					wantLinkCount := int64(0)
					for i, relPath := range slices.Sorted(maps.Keys(inputs.NeedFetching)) {
						node := inputs.NeedFetching[relPath]
						if tc.halfChanged && i%2 == 0 {
							// Give the known input a different digest, so that
							// DownloadTree replaces the file. It links files
							// from the file cache, but writes empty files.
							if node.GetDigest().GetSizeBytes() > 0 {
								wantLinkCount++
							}
							node = &repb.FileNode{Name: node.GetName(), Digest: &repb.Digest{Hash: strings.Repeat("0", 64), SizeBytes: node.GetDigest().GetSizeBytes()}}
						}
						knownInputs[fspath.NewKey(relPath, false /*=caseInsensitive*/)] = node
					}
					for b.Loop() {
						info, err := dirtools.DownloadTree(ctx, env, "", repb.DigestFunction_SHA256, tree, &dirtools.DownloadTreeOpts{RootDir: rootDir, KnownInputs: knownInputs})
						require.NoError(b, err)
						require.Zero(b, info.FileCount, "files downloaded")
						require.Equal(b, wantLinkCount, info.LinkCount, "files linked from the file cache")
					}
				})
			}
		})
	}
}

// uploadOutTree writes a small output tree with a nested directory to a fresh
// root and uploads it with "out" as the only output path. Uploading it to an
// empty cache transfers six blobs: two files, three Directory protos (the
// root, "out", and "out/sub"), and one Tree.
func uploadOutTree(t *testing.T, ctx context.Context, env *testenv.TestEnv, addToFileCache bool) (*dirtools.TransferInfo, *repb.ActionResult) {
	rootDir := testfs.MakeTempDir(t)
	testfs.WriteAllFileContents(t, rootDir, map[string]string{
		"out/fileA.txt":     "a",
		"out/sub/fileB.txt": "b",
	})
	cmd := &repb.Command{OutputPaths: []string{"out"}}
	dirHelper := dirtools.NewDirHelper(rootDir, cmd, fs.FileMode(0o755))
	actionResult := &repb.ActionResult{}
	info, err := dirtools.UploadTree(ctx, env, dirHelper, "", repb.DigestFunction_SHA256, cmd, actionResult, addToFileCache, nil /*=chunkingParams*/)
	require.NoError(t, err)
	require.Len(t, actionResult.OutputDirectories, 1)
	return info, actionResult
}

// treeDirectories fetches the Tree uploaded for the "out" output directory
// and returns its Directory protos, root first, along with their digests.
func treeDirectories(t *testing.T, ctx context.Context, env *testenv.TestEnv, actionResult *repb.ActionResult) ([]*repb.Directory, []*repb.Digest) {
	treeDigest := actionResult.OutputDirectories[0].GetTreeDigest()
	tree := &repb.Tree{}
	err := cachetools.GetBlobAsProto(ctx, env.GetByteStreamClient(), digest.NewCASResourceName(treeDigest, "", repb.DigestFunction_SHA256), tree)
	require.NoError(t, err)
	require.Len(t, tree.GetChildren(), 1)
	dirs := append([]*repb.Directory{tree.GetRoot()}, tree.GetChildren()...)
	digests := make([]*repb.Digest, 0, len(dirs))
	for _, dir := range dirs {
		require.NotEmpty(t, dir.GetFiles())
		d, err := digest.ComputeForMessage(dir, repb.DigestFunction_SHA256)
		require.NoError(t, err)
		digests = append(digests, d)
	}
	return dirs, digests
}

func TestUploadTree_SkipsPresentBlobs(t *testing.T) {
	env, ctx := testEnv(t)
	client := &trackingClient{
		ContentAddressableStorageClient: env.GetContentAddressableStorageClient(),
		ByteStreamClient:                env.GetByteStreamClient(),
	}
	env.SetContentAddressableStorageClient(client)
	env.SetByteStreamClient(client)

	// The first upload should transfer everything.
	info, actionResult := uploadOutTree(t, ctx, env, false /*=addToFileCache*/)
	require.Equal(t, int64(6), info.FileCount)
	treeDigest := actionResult.OutputDirectories[0].GetTreeDigest()

	// The Directory protos should have been checked with FindMissingBlobs
	// along with the files.
	dirs, dirDigests := treeDirectories(t, ctx, env, actionResult)
	for i, dir := range dirs {
		require.True(t, client.checkedForMissing(dirDigests[i]), "Directory proto %s should have been checked with FindMissingBlobs", dirDigests[i].GetHash())
		for _, file := range dir.GetFiles() {
			require.True(t, client.checkedForMissing(file.GetDigest()), "file %s should have been checked with FindMissingBlobs", file.GetName())
		}
	}

	// Uploading the same outputs again should find the files and Directory
	// protos already present, so only the Tree should be transferred.
	info, _ = uploadOutTree(t, ctx, env, false /*=addToFileCache*/)
	require.Equal(t, int64(1), info.FileCount)
	require.Equal(t, treeDigest.GetSizeBytes(), info.BytesTransferred)
}

func TestUploadTree_UploadsEverythingWhenFindMissingBlobsFails(t *testing.T) {
	env, ctx := testEnv(t)
	client := &trackingClient{
		ContentAddressableStorageClient: env.GetContentAddressableStorageClient(),
		ByteStreamClient:                env.GetByteStreamClient(),
	}
	env.SetContentAddressableStorageClient(client)
	env.SetByteStreamClient(client)

	// Populate the cache with everything first.
	first, _ := uploadOutTree(t, ctx, env, false /*=addToFileCache*/)
	require.Equal(t, int64(6), first.FileCount)

	// If FindMissingBlobs fails, the files and Directory protos should all be
	// uploaded again even though they are already present, rather than being
	// skipped. If the Directory protos were skipped, only the two files and
	// the Tree would be transferred.
	client.setFindMissingErr(status.UnavailableError("find missing blobs unavailable"))
	second, _ := uploadOutTree(t, ctx, env, false /*=addToFileCache*/)
	require.Equal(t, first.FileCount, second.FileCount)
	require.Equal(t, first.BytesTransferred, second.BytesTransferred)
}

func TestUploadTree_AddsOnlyFilesToFileCache(t *testing.T) {
	env, ctx := testEnv(t)
	fileCache := &countingFileCache{
		FileCache: env.GetFileCache(),
		adds:      make(map[string]int),
		opens:     make(map[string]int),
	}
	env.SetFileCache(fileCache)

	_, actionResult := uploadOutTree(t, ctx, env, true /*=addToFileCache*/)

	// Each output file should be added to the filecache exactly once, and
	// nothing else should be: in particular not the Directory protos, which
	// are uploaded alongside the files.
	dirs, _ := treeDirectories(t, ctx, env, actionResult)
	fileCount := 0
	for _, dir := range dirs {
		for _, file := range dir.GetFiles() {
			require.Equal(t, 1, fileCache.addCount(file), "file %s should have been added to the filecache once", file.GetName())
			fileCount++
		}
	}
	require.Equal(t, 2, fileCount)
	require.Equal(t, fileCount, fileCache.totalAddCount())
}

func testEnv(t testing.TB) (*testenv.TestEnv, context.Context) {
	env := testenv.GetTestEnv(t)

	// wrap the cache so we can add artificial delays to operations
	cc := &controlledCache{
		Cache:       env.GetCache(),
		readerDelay: make(map[digest.Key]chan struct{}),
	}
	env.SetCache(cc)

	ctx := context.Background()
	ctx, err := prefix.AttachUserPrefixToContext(ctx, env.GetAuthenticator())
	if err != nil {
		t.Errorf("error attaching user prefix: %v", err)
	}
	casServer, err := content_addressable_storage_server.NewContentAddressableStorageServer(env)
	if err != nil {
		t.Error(err)
	}
	byteStreamServer, err := byte_stream_server.NewByteStreamServer(env)
	if err != nil {
		t.Error(err)
	}
	grpcServer, runFunc, lis := testenv.RegisterLocalGRPCServer(t, env)
	repb.RegisterContentAddressableStorageServer(grpcServer, casServer)
	bspb.RegisterByteStreamServer(grpcServer, byteStreamServer)
	go runFunc()

	conn, err := testenv.LocalGRPCConn(t, ctx, lis)
	if err != nil {
		t.Error(err)
	}
	env.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))
	env.SetByteStreamClient(bspb.NewByteStreamClient(conn))
	filecacheRootDir := testfs.MakeTempDir(t)
	fileCacheMaxSizeBytes := int64(10e9)
	fc, err := filecache.NewFileCache(filecacheRootDir, fileCacheMaxSizeBytes, false)
	if err != nil {
		t.Fatal(err)
	}
	fc.WaitForDirectoryScanToComplete()
	env.SetFileCache(fc)
	return env, ctx
}

func setFile(t *testing.T, env *testenv.TestEnv, ctx context.Context, instanceName, data string) *repb.Digest {
	dataBytes := []byte(data)
	hashString := hash.String(data)
	d := &repb.Digest{
		Hash:      hashString,
		SizeBytes: int64(len(dataBytes)),
	}
	r := &rspb.ResourceName{
		Digest:       d,
		CacheType:    rspb.CacheType_CAS,
		InstanceName: instanceName,
	}
	err := env.GetCache().Set(ctx, r, dataBytes)
	require.NoError(t, err)
	t.Logf("Added digest %s/%d to cache (content: %q)", d.GetHash(), d.GetSizeBytes(), data)
	return d
}

func addToFileCache(t *testing.T, ctx context.Context, env *testenv.TestEnv, tempDir, data string) {
	path := testfs.MakeTempFile(t, tempDir, "filecache-tmp-*")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write([]byte(data)); err != nil {
		t.Fatal(err)
	}
	d, err := digest.Compute(strings.NewReader(data), repb.DigestFunction_SHA256)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Added digest %s/%d to filecache (content: %q)", d.GetHash(), d.GetSizeBytes(), data)
	err = env.GetFileCache().AddFile(ctx, &repb.FileNode{Name: filepath.Base(path), Digest: d}, path)
	require.NoError(t, err)
}

type countingFileCache struct {
	interfaces.FileCache

	mu    sync.Mutex
	adds  map[string]int
	opens map[string]int
}

func (c *countingFileCache) AddFile(ctx context.Context, node *repb.FileNode, existingFilePath string) error {
	c.mu.Lock()
	c.adds[fileNodeKey(node)]++
	c.mu.Unlock()
	return c.FileCache.AddFile(ctx, node, existingFilePath)
}

func (c *countingFileCache) Open(ctx context.Context, node *repb.FileNode) (*os.File, error) {
	c.mu.Lock()
	c.opens[fileNodeKey(node)]++
	c.mu.Unlock()
	return c.FileCache.Open(ctx, node)
}

func (c *countingFileCache) addCount(node *repb.FileNode) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.adds[fileNodeKey(node)]
}

func (c *countingFileCache) totalAddCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	total := 0
	for _, n := range c.adds {
		total += n
	}
	return total
}

func (c *countingFileCache) openCount(node *repb.FileNode) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opens[fileNodeKey(node)]
}

type countingByteStreamClient struct {
	bspb.ByteStreamClient

	mu    sync.Mutex
	reads map[string]int
}

func (c *countingByteStreamClient) Read(ctx context.Context, req *bspb.ReadRequest, opts ...grpc.CallOption) (bspb.ByteStream_ReadClient, error) {
	c.mu.Lock()
	c.reads[req.GetResourceName()]++
	c.mu.Unlock()
	return c.ByteStreamClient.Read(ctx, req, opts...)
}

func (c *countingByteStreamClient) readCount(resourceName string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reads[resourceName]
}

func fileNodeKey(node *repb.FileNode) string {
	return fmt.Sprintf("%s/%d/%t", node.GetDigest().GetHash(), node.GetDigest().GetSizeBytes(), node.GetIsExecutable())
}

type trackingClient struct {
	repb.ContentAddressableStorageClient
	bspb.ByteStreamClient

	mu           sync.Mutex
	batchReads   int
	streamReads  int
	batchWrites  int
	streamWrites int
	inFlight     int
	maxInFlight  int
	// Hashes of all digests passed to FindMissingBlobs.
	findMissingHashes map[string]struct{}
	// If set, FindMissingBlobs returns this error instead of being forwarded.
	findMissingErr error
}

func (c *trackingClient) setFindMissingErr(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.findMissingErr = err
}

func (c *trackingClient) FindMissingBlobs(ctx context.Context, req *repb.FindMissingBlobsRequest, opts ...grpc.CallOption) (*repb.FindMissingBlobsResponse, error) {
	c.mu.Lock()
	if c.findMissingHashes == nil {
		c.findMissingHashes = make(map[string]struct{})
	}
	for _, d := range req.GetBlobDigests() {
		c.findMissingHashes[d.GetHash()] = struct{}{}
	}
	err := c.findMissingErr
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return c.ContentAddressableStorageClient.FindMissingBlobs(ctx, req, opts...)
}

func (c *trackingClient) checkedForMissing(d *repb.Digest) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.findMissingHashes[d.GetHash()]
	return ok
}

func (c *trackingClient) track(n int, calls *int) (done func()) {
	c.mu.Lock()
	*calls++
	c.inFlight += n
	c.maxInFlight = max(c.maxInFlight, c.inFlight)
	c.mu.Unlock()
	time.Sleep(10 * time.Millisecond)
	return func() {
		c.mu.Lock()
		c.inFlight -= n
		c.mu.Unlock()
	}
}

func (c *trackingClient) BatchReadBlobs(ctx context.Context, req *repb.BatchReadBlobsRequest, opts ...grpc.CallOption) (*repb.BatchReadBlobsResponse, error) {
	defer c.track(len(req.GetDigests()), &c.batchReads)()
	return c.ContentAddressableStorageClient.BatchReadBlobs(ctx, req, opts...)
}

func (c *trackingClient) Read(ctx context.Context, req *bspb.ReadRequest, opts ...grpc.CallOption) (bspb.ByteStream_ReadClient, error) {
	done := c.track(1, &c.streamReads)
	stream, err := c.ByteStreamClient.Read(ctx, req, opts...)
	if err != nil {
		done()
		return nil, err
	}
	return &trackedReadStream{ByteStream_ReadClient: stream, done: sync.OnceFunc(done)}, nil
}

func (c *trackingClient) BatchUpdateBlobs(ctx context.Context, req *repb.BatchUpdateBlobsRequest, opts ...grpc.CallOption) (*repb.BatchUpdateBlobsResponse, error) {
	defer c.track(1, &c.batchWrites)()
	return c.ContentAddressableStorageClient.BatchUpdateBlobs(ctx, req, opts...)
}

func (c *trackingClient) Write(ctx context.Context, opts ...grpc.CallOption) (bspb.ByteStream_WriteClient, error) {
	done := c.track(1, &c.streamWrites)
	stream, err := c.ByteStreamClient.Write(ctx, opts...)
	if err != nil {
		done()
		return nil, err
	}
	return &trackedWriteStream{ByteStream_WriteClient: stream, done: sync.OnceFunc(done)}, nil
}

// trackedReadStream keeps a read in flight until the stream ends, which
// happens when Recv returns EOF or an error.
type trackedReadStream struct {
	bspb.ByteStream_ReadClient
	done func()
}

func (s *trackedReadStream) Recv() (*bspb.ReadResponse, error) {
	rsp, err := s.ByteStream_ReadClient.Recv()
	if err != nil {
		s.done()
	}
	return rsp, err
}

// trackedWriteStream keeps a write in flight until the client finishes it
// with CloseAndRecv.
type trackedWriteStream struct {
	bspb.ByteStream_WriteClient
	done func()
}

func (s *trackedWriteStream) CloseAndRecv() (*bspb.WriteResponse, error) {
	defer s.done()
	return s.ByteStream_WriteClient.CloseAndRecv()
}
