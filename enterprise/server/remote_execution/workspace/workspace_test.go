package workspace_test

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/container"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/filecache"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/workspace"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testcache"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/util/fspath"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	bspb "github.com/buildbuddy-io/buildbuddy/proto/bytestream"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
)

type failingUploadCASClient struct {
	repb.ContentAddressableStorageClient
	onFailure func()
	err       error
}

func (c *failingUploadCASClient) BatchUpdateBlobs(context.Context, *repb.BatchUpdateBlobsRequest, ...grpc.CallOption) (*repb.BatchUpdateBlobsResponse, error) {
	c.onFailure()
	return nil, c.err
}

type interceptingByteStreamClient struct {
	bspb.ByteStreamClient
	onSend func(context.Context, *bspb.WriteRequest) error
}

func (c *interceptingByteStreamClient) Write(ctx context.Context, opts ...grpc.CallOption) (bspb.ByteStream_WriteClient, error) {
	stream, err := c.ByteStreamClient.Write(ctx, opts...)
	if err != nil {
		return nil, err
	}
	return &interceptingWriteClient{ByteStream_WriteClient: stream, onSend: c.onSend}, nil
}

type interceptingWriteClient struct {
	bspb.ByteStream_WriteClient
	onSend func(context.Context, *bspb.WriteRequest) error
}

func (c *interceptingWriteClient) Send(req *bspb.WriteRequest) error {
	if err := c.onSend(c.Context(), req); err != nil {
		return err
	}
	return c.ByteStream_WriteClient.Send(req)
}

func TestUploadOutputs_PreservesLogsOnFailure(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures []string
	}{
		{name: "output tree", failures: []string{"output tree"}},
		{name: "stderr", failures: []string{"stderr"}},
		{name: "auxiliary", failures: []string{"auxiliary"}},
		{name: "multiple", failures: []string{"output tree", "stdout", "stderr", "auxiliary", "other auxiliary"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			te := testenv.GetTestEnv(t)
			_, runServer, lis := testenv.RegisterLocalGRPCServer(t, te)
			testcache.Setup(t, te, lis)
			go runServer()
			bsClient := te.GetByteStreamClient()
			failed := make(chan struct{})
			signalFailure := sync.OnceFunc(func() { close(failed) })
			failures := make(map[string]error, len(tc.failures))
			failedDigests := make(map[string]error, len(tc.failures))
			for _, name := range tc.failures {
				failures[name] = status.InvalidArgumentError("injected " + name + " upload failure")
				d, err := digest.Compute(strings.NewReader(name), repb.DigestFunction_SHA256)
				require.NoError(t, err)
				failedDigests["/"+d.GetHash()+"/"] = failures[name]
			}
			if err := failures["output tree"]; err != nil {
				te.SetContentAddressableStorageClient(&failingUploadCASClient{ContentAddressableStorageClient: te.GetContentAddressableStorageClient(), onFailure: signalFailure, err: err})
			}
			te.SetByteStreamClient(&interceptingByteStreamClient{ByteStreamClient: bsClient, onSend: func(ctx context.Context, req *bspb.WriteRequest) error {
				for hash, err := range failedDigests {
					if strings.Contains(req.GetResourceName(), hash) {
						signalFailure()
						return err
					}
				}
				// Hold log uploads until another upload reaches the injected failure.
				select {
				case <-failed:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}})
			ws, err := workspace.New(te, testfs.MakeTempDir(t), &workspace.Opts{})
			require.NoError(t, err)
			cmd := &repb.Command{OutputPaths: []string{"output"}}
			ws.SetTask(ctx, &repb.ExecutionTask{
				Command:        cmd,
				ExecuteRequest: &repb.ExecuteRequest{DigestFunction: repb.DigestFunction_SHA256},
			})
			require.NoError(t, os.WriteFile(filepath.Join(ws.Path(), "output"), []byte("output"), 0600))
			response := &repb.ExecuteResponse{Result: &repb.ActionResult{}}
			_, err = ws.UploadOutputs(ctx, cmd, response, &interfaces.CommandResult{
				Stdout: []byte("stdout"),
				Stderr: []byte("stderr"),
				AuxiliaryLogs: map[string][]byte{
					"auxiliary":       []byte("auxiliary"),
					"other auxiliary": []byte("other auxiliary"),
					"successful":      []byte("successful"),
				},
			})
			for name, failure := range failures {
				require.ErrorIs(t, err, failure, name)
			}
			logs := map[string]*repb.Digest{
				"stdout":          response.GetResult().GetStdoutDigest(),
				"stderr":          response.GetResult().GetStderrDigest(),
				"auxiliary":       response.GetServerLogs()["auxiliary"].GetDigest(),
				"other auxiliary": response.GetServerLogs()["other auxiliary"].GetDigest(),
				"successful":      response.GetServerLogs()["successful"].GetDigest(),
			}
			for want, d := range logs {
				if failures[want] != nil {
					require.Nil(t, d, want)
					continue
				}
				require.NotNil(t, d, want)
				var got strings.Builder
				require.NoError(t, cachetools.GetBlob(ctx, bsClient, digest.NewCASResourceName(d, "", repb.DigestFunction_SHA256), &got))
				require.Equal(t, want, got.String())
			}
		})
	}
}

func newWorkspace(t *testing.T, opts *workspace.Opts) *workspace.Workspace {
	te := testenv.GetTestEnv(t)
	root := testfs.MakeTempDir(t)
	caseInsensitive, err := fspath.IsCaseInsensitiveFS(root)
	require.NoError(t, err)
	opts.CaseInsensitive = caseInsensitive
	ws, err := workspace.New(te, root, opts)
	if err != nil {
		t.Fatal(err)
	}
	return ws
}

func writeEmptyFiles(t *testing.T, ws *workspace.Workspace, paths []string) {
	for _, path := range paths {
		fullPath := filepath.Join(ws.Path(), path)
		if err := os.MkdirAll(filepath.Dir(fullPath), 0777); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(fullPath, []byte{}, 0777); err != nil {
			t.Fatal(err)
		}
	}
}

func keepmePaths(paths []string) map[string]struct{} {
	expected := map[string]struct{}{}
	for _, path := range paths {
		if strings.Contains(path, "KEEPME") {
			expected[filepath.FromSlash(path)] = struct{}{}
		}
	}
	return expected
}

func actualFilePaths(t *testing.T, ws *workspace.Workspace) map[string]struct{} {
	paths := map[string]struct{}{}
	err := filepath.WalkDir(ws.Path(), func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			t.Fatal(err)
		}
		if !d.IsDir() {
			relPath := strings.TrimPrefix(path, ws.Path()+string(os.PathSeparator))
			paths[relPath] = struct{}{}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return paths
}

func TestWorkspaceRemove_ReadOnlyTree_DeletesEntireTree(t *testing.T) {
	ctx := context.Background()
	ws := newWorkspace(t, &workspace.Opts{})
	writeEmptyFiles(t, ws, []string{
		"READONLY",
		"dir/READONLY",
	})
	err := os.Chmod(filepath.Join(ws.Path(), "READONLY"), 0400)
	require.NoError(t, err)
	err = os.Chmod(filepath.Join(ws.Path(), "dir/READONLY"), 0400)
	require.NoError(t, err)
	err = os.Chmod(filepath.Join(ws.Path(), "dir"), 0400)
	require.NoError(t, err)

	err = ws.Remove(ctx)
	require.NoError(t, err)
}

func TestWorkspaceCleanup_NoPreserveWorkspace_DeletesAllFiles(t *testing.T) {
	ctx := context.Background()
	filePaths := []string{
		"some_output_directory/DELETEME",
		"some/nested/output/directory/DELETEME",
		"some_output_file_DELETEME",
		"some/nested/output/file/DELETEME",
		"DELETEME",
		"foo/DELETEME",
		"foo/bar/DELETEME",
	}

	ws := newWorkspace(t, &workspace.Opts{Preserve: false})
	ws.SetTask(ctx, &repb.ExecutionTask{
		Command: &repb.Command{
			OutputDirectories: []string{
				"some_output_directory",
				"some/nested/output/directory",
			},
			OutputFiles: []string{
				"some_output_file_DELETEME",
				"some/nested/output/file/DELETEME",
			},
		},
	})
	writeEmptyFiles(t, ws, filePaths)

	err := ws.Clean()

	require.NoError(t, err)
	assert.Empty(t, actualFilePaths(t, ws))
}

func TestWorkspaceCleanup_PreserveWorkspace_CaseInsensitiveFilesystem_Files(t *testing.T) {
	root := testfs.MakeTempDir(t)
	caseInsensitive, err := fspath.IsCaseInsensitiveFS(testfs.MakeTempDir(t))
	require.NoError(t, err)
	if !caseInsensitive {
		t.Skip("test must be run on a case-insensitive filesystem")
	}

	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	_, runServer, lis := testenv.RegisterLocalGRPCServer(t, te)
	testcache.Setup(t, te, lis)
	go runServer()
	ws, err := workspace.New(te, root, &workspace.Opts{
		Preserve:        true,
		CleanInputs:     "**",
		CaseInsensitive: caseInsensitive,
	})
	require.NoError(t, err)
	ws.SetTask(ctx, &repb.ExecutionTask{})

	digestA, err := cachetools.UploadBlob(ctx, te.GetByteStreamClient(), "", repb.DigestFunction_SHA256, strings.NewReader("A"))
	require.NoError(t, err)
	dirA := &repb.Directory{
		Files: []*repb.FileNode{
			{
				Name:   "A.txt",
				Digest: digestA,
			},
		},
	}
	dirDigestA, err := cachetools.UploadProto(ctx, te.GetByteStreamClient(), "", repb.DigestFunction_SHA256, dirA)
	require.NoError(t, err)
	err = ws.DownloadInputs(ctx, &container.FileSystemLayout{
		RemoteInstanceName: "",
		DigestFunction:     repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{
			Root: &repb.Directory{
				Files: []*repb.FileNode{
					{
						Name:   "A.txt",
						Digest: digestA,
					},
				},
				Directories: []*repb.DirectoryNode{
					{
						Name:   "CHILD",
						Digest: dirDigestA,
					},
				},
			},
			Children: []*repb.Directory{
				dirA,
			},
		},
	})
	require.NoError(t, err)

	// Clean
	err = ws.Clean()
	require.NoError(t, err)

	// Check inputs still present.
	testfs.AssertExactFileContents(t, ws.Path(), map[string]string{
		"A.txt":       "A",
		"CHILD/A.txt": "A",
	})

	// Now run another task in this workspace, with the same input paths, except
	// the case of the filename is different, and the file has different
	// contents.
	digestB, err := cachetools.UploadBlob(ctx, te.GetByteStreamClient(), "", repb.DigestFunction_SHA256, strings.NewReader("B"))
	require.NoError(t, err)
	dirB := &repb.Directory{
		Files: []*repb.FileNode{
			{
				Name:   "a.txt",
				Digest: digestB,
			},
		},
	}
	dirDigestB, err := cachetools.UploadProto(ctx, te.GetByteStreamClient(), "", repb.DigestFunction_SHA256, dirB)
	require.NoError(t, err)
	err = ws.DownloadInputs(ctx, &container.FileSystemLayout{
		RemoteInstanceName: "",
		DigestFunction:     repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{
			Root: &repb.Directory{
				Files: []*repb.FileNode{
					{
						Name:   "a.txt",
						Digest: digestB,
					},
				},
				Directories: []*repb.DirectoryNode{
					{
						Name:   "child",
						Digest: dirDigestB,
					},
				},
			},
			Children: []*repb.Directory{
				dirB,
			},
		},
	})
	require.NoError(t, err)

	// Check inputs still present.
	testfs.AssertExactFileContents(t, ws.Path(), map[string]string{
		// A.txt should be deleted and overwritten with the new file name and
		// contents, since the filesystem is case-insensitive and the file
		// contents are different.
		"a.txt": "B",
		// CHILD/A.txt should be deleted and overwritten as well, since the
		// new file is "child/a.txt".
		// TODO: for directories, we are case-insensitive but not
		// case-preserving. Ideally, "CHILD" should be renamed to "child".
		"CHILD/a.txt": "B",
	})
}

func TestWorkspaceCleanup_PreserveWorkspace_PreservesAllFilesExceptOutputs(t *testing.T) {
	ctx := context.Background()
	filePaths := []string{
		"some_output_directory/DELETEME",
		"some/nested/output/directory/DELETEME",
		"some_output_file_DELETEME",
		"some/nested/output/file/DELETEME",
		"KEEPME",
		"foo/KEEPME",
		"foo/bar/KEEPME",
	}
	ws := newWorkspace(t, &workspace.Opts{Preserve: true})
	ws.SetTask(ctx, &repb.ExecutionTask{
		Command: &repb.Command{
			OutputDirectories: []string{
				"some_output_directory",
				"some/nested/output/directory",
			},
			OutputFiles: []string{
				"some_output_file_DELETEME",
				"some/nested/output/file/DELETEME",
			},
		},
	})
	writeEmptyFiles(t, ws, filePaths)

	err := ws.Clean()

	require.NoError(t, err)
	assert.Equal(
		t, keepmePaths(filePaths), actualFilePaths(t, ws),
		"expected all KEEPME filePaths (and no others) in the workspace after cleanup",
	)
}

func TestWorkspaceCleanup_PreserveWorkspace_OutputSymlinkCannotEscapeWorkspace(t *testing.T) {
	ctx := context.Background()
	ws := newWorkspace(t, &workspace.Opts{Preserve: true})
	ws.SetTask(ctx, &repb.ExecutionTask{
		Command: &repb.Command{OutputPaths: []string{"wd/canary.txt"}},
	})

	outsideDir := testfs.MakeTempDir(t)
	canaryPath := filepath.Join(outsideDir, "canary.txt")
	require.NoError(t, os.WriteFile(canaryPath, []byte("canary"), 0644))
	require.NoError(t, os.Symlink(outsideDir, filepath.Join(ws.Path(), "wd")))

	err := ws.Clean()
	require.Error(t, err)
	assert.FileExists(t, canaryPath)
}

func TestCleanInputsIfNecessary_CleanNone(t *testing.T) {
	filePaths := []string{
		"some_input_directory/foo.framework/KEEPME",
		"some/nested/input/directory/KEEPME.h",
		"some_input_file_KEEPME",
		"some/nested/input/file/KEEPME",
		"KEEPME",
		"foo/KEEPME",
		"foo/bar/KEEPME",
	}
	ws := newWorkspace(t, &workspace.Opts{
		Preserve: true,
	})
	writeEmptyFiles(t, ws, filePaths)

	for _, file := range filePaths {
		ws.Inputs[fspath.NewKey(file, ws.Opts.CaseInsensitive)] = &repb.FileNode{}
	}

	keep := map[fspath.Key]*repb.FileNode{
		fspath.NewKey("KEEPME", ws.Opts.CaseInsensitive):         &repb.FileNode{},
		fspath.NewKey("foo/KEEPME", ws.Opts.CaseInsensitive):     &repb.FileNode{},
		fspath.NewKey("foo/bar/KEEPME", ws.Opts.CaseInsensitive): &repb.FileNode{}}

	err := ws.CleanInputsIfNecessary(keep)
	require.NoError(t, err)

	assert.Equal(
		t, keepmePaths(filePaths), actualFilePaths(t, ws),
		"expected all KEEPME filePaths (and no others) in the workspace after cleanup",
	)
}

func TestCleanInputsIfNecessary_CleanAll(t *testing.T) {
	filePaths := []string{
		"some_input_directory/foo.framework/DELETEME",
		"some/nested/input/directory/DELETEME.h",
		"some_input_file_DELETEME",
		"some/nested/input/file/DELETEME",
		"KEEPME",
		"foo/KEEPME",
		"foo/bar/KEEPME",
	}
	ws := newWorkspace(t, &workspace.Opts{Preserve: true, CleanInputs: "*"})
	writeEmptyFiles(t, ws, filePaths)

	for _, file := range filePaths {
		ws.Inputs[fspath.NewKey(file, ws.Opts.CaseInsensitive)] = &repb.FileNode{}
	}

	keep := map[fspath.Key]*repb.FileNode{
		fspath.NewKey("KEEPME", ws.Opts.CaseInsensitive):         &repb.FileNode{},
		fspath.NewKey("foo/KEEPME", ws.Opts.CaseInsensitive):     &repb.FileNode{},
		fspath.NewKey("foo/bar/KEEPME", ws.Opts.CaseInsensitive): &repb.FileNode{}}

	ws.CleanInputsIfNecessary(keep)

	assert.Equal(
		t, keepmePaths(filePaths), actualFilePaths(t, ws),
		"expected all KEEPME filePaths (and no others) in the workspace after cleanup",
	)
}

func TestCleanInputsIfNecessary_CleanMatching(t *testing.T) {
	filePaths := []string{
		"some_input_directory/foo.framework/DELETEME",
		"some/nested/input/directory/DELETEME.h",
		"some_input_file_KEEPME",
		"some/nested/input/file/KEEPME",
		"KEEPME",
		"foo/KEEPME",
		"foo/bar/KEEPME",
	}
	ws := newWorkspace(t, &workspace.Opts{Preserve: true, CleanInputs: "**.h,**.framework/**"})
	writeEmptyFiles(t, ws, filePaths)

	for _, file := range filePaths {
		ws.Inputs[fspath.NewKey(file, ws.Opts.CaseInsensitive)] = &repb.FileNode{}
	}

	keep := map[fspath.Key]*repb.FileNode{
		fspath.NewKey("KEEPME", ws.Opts.CaseInsensitive):         &repb.FileNode{},
		fspath.NewKey("foo/KEEPME", ws.Opts.CaseInsensitive):     &repb.FileNode{},
		fspath.NewKey("foo/bar/KEEPME", ws.Opts.CaseInsensitive): &repb.FileNode{}}

	err := ws.CleanInputsIfNecessary(keep)
	require.NoError(t, err)

	assert.Equal(
		t, keepmePaths(filePaths), actualFilePaths(t, ws),
		"expected all KEEPME filePaths (and no others) in the workspace after cleanup",
	)
}

func TestCleanInputsIfNecessary_SymlinkCannotEscapeWorkspace(t *testing.T) {
	ws := newWorkspace(t, &workspace.Opts{Preserve: true, CleanInputs: "**"})
	inputPath := fspath.NewKey("wd/canary.txt", ws.Opts.CaseInsensitive)
	ws.Inputs[inputPath] = &repb.FileNode{}

	outsideDir := testfs.MakeTempDir(t)
	canaryPath := filepath.Join(outsideDir, "canary.txt")
	require.NoError(t, os.WriteFile(canaryPath, []byte("canary"), 0644))
	require.NoError(t, os.Symlink(outsideDir, filepath.Join(ws.Path(), "wd")))

	err := ws.CleanInputsIfNecessary(map[fspath.Key]*repb.FileNode{})
	require.Error(t, err)
	assert.FileExists(t, canaryPath)
	assert.Contains(t, ws.Inputs, inputPath)
}

func TestManyNewWorkspaces(t *testing.T) {
	te := testenv.GetTestEnv(t)
	root := testfs.MakeTempDir(t)
	// https://github.com/bazelbuild/bazel/blob/819aa9688229e244dc90dda1278d7444d910b48a/src/main/java/com/google/devtools/build/lib/rules/cpp/ShowIncludesFilter.java#L101
	expectedPath := regexp.MustCompile(`.*execroot\\(?P<headerPath>.*)`)
	allPaths := make(map[string]struct{})
	for range 1000 {
		ws, err := workspace.New(te, root, &workspace.Opts{})
		require.NoError(t, err)
		if runtime.GOOS == "windows" {
			matches := expectedPath.FindStringSubmatch(ws.Path())
			assert.NotNil(t, matches)
			idx := expectedPath.SubexpIndex("headerPath")
			assert.Equal(t, "_main", matches[idx])
		}
		allPaths[ws.Path()] = struct{}{}
	}
	// Check that all paths are unique.
	assert.Len(t, allPaths, 1000)
}

func TestPreserveWorkspace_DoesNotPreserveOutputPaths(t *testing.T) {
	ctx := context.Background()
	ws := newWorkspace(t, &workspace.Opts{Preserve: true})
	ws.SetTask(ctx, &repb.ExecutionTask{
		Command: &repb.Command{
			OutputPaths: []string{"foo.out"},
		},
	})
	testfs.WriteAllFileContents(t, ws.Path(), map[string]string{
		"foo.out": "foo",
	})

	err := ws.Clean()
	require.NoError(t, err)
	assert.Empty(t, actualFilePaths(t, ws))
}

func TestPreserveWorkspace_WorkingDirectory_OutputPathsRelativeToWorkDir(t *testing.T) {
	ctx := context.Background()
	ws := newWorkspace(t, &workspace.Opts{Preserve: true})
	ws.SetTask(ctx, &repb.ExecutionTask{
		Command: &repb.Command{
			WorkingDirectory: "subdir",
			OutputPaths:      []string{"foo.out"},
		},
	})
	testfs.WriteAllFileContents(t, ws.Path(), map[string]string{
		"subdir/foo.out":  "output",
		"subdir/input.in": "input",
		"other.txt":       "other",
	})

	err := ws.Clean()
	require.NoError(t, err)

	remaining := actualFilePaths(t, ws)
	assert.Contains(t, remaining, filepath.Join("subdir", "input.in"))
	assert.Contains(t, remaining, "other.txt")
	assert.NotContains(t, remaining, filepath.Join("subdir", "foo.out"))
}

func TestPreserveWorkspace_WorkingDirectory_CleansInputIndex(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	_, runServer, lis := testenv.RegisterLocalGRPCServer(t, te)
	testcache.Setup(t, te, lis)
	go runServer()
	root := testfs.MakeTempDir(t)
	ws, err := workspace.New(te, root, &workspace.Opts{Preserve: true})
	require.NoError(t, err)

	// Upload file contents to CAS.
	inputDigest, err := cachetools.UploadBlob(ctx, te.GetByteStreamClient(), "", repb.DigestFunction_SHA256, strings.NewReader("input"))
	require.NoError(t, err)
	outputDigest, err := cachetools.UploadBlob(ctx, te.GetByteStreamClient(), "", repb.DigestFunction_SHA256, strings.NewReader("output"))
	require.NoError(t, err)

	// Build an input tree: subdir/ contains both input.txt and out.txt.
	subdir := &repb.Directory{
		Files: []*repb.FileNode{
			{Name: "input.txt", Digest: inputDigest},
			{Name: "out.txt", Digest: outputDigest},
		},
	}
	subdirDigest, err := cachetools.UploadProto(ctx, te.GetByteStreamClient(), "", repb.DigestFunction_SHA256, subdir)
	require.NoError(t, err)

	ws.SetTask(ctx, &repb.ExecutionTask{
		Command: &repb.Command{
			WorkingDirectory: "subdir",
			OutputPaths:      []string{"out.txt"},
		},
	})
	err = ws.DownloadInputs(ctx, &container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{
			Root: &repb.Directory{
				Directories: []*repb.DirectoryNode{
					{Name: "subdir", Digest: subdirDigest},
				},
			},
			Children: []*repb.Directory{subdir},
		},
	})
	require.NoError(t, err)

	// Both files should be tracked in the inputs index.
	inputKey := fspath.NewKey(filepath.Join("subdir", "input.txt"), false)
	outputKey := fspath.NewKey(filepath.Join("subdir", "out.txt"), false)
	assert.Contains(t, ws.Inputs, inputKey)
	assert.Contains(t, ws.Inputs, outputKey)

	err = ws.Clean()
	require.NoError(t, err)

	// After cleanup, the output file should be removed from both the
	// filesystem and the inputs index, while the input file remains.
	remaining := actualFilePaths(t, ws)
	assert.Contains(t, remaining, filepath.Join("subdir", "input.txt"))
	assert.NotContains(t, remaining, filepath.Join("subdir", "out.txt"))

	assert.Contains(t, ws.Inputs, inputKey,
		"non-output input should remain in inputs index")
	assert.NotContains(t, ws.Inputs, outputKey,
		"output file should be removed from inputs index")
}

func TestDownloadInputs_WorkingDirectoryMissing(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	_, runServer, lis := testenv.RegisterLocalGRPCServer(t, te)
	testcache.Setup(t, te, lis)
	go runServer()
	root := testfs.MakeTempDir(t)
	ws, err := workspace.New(te, root, &workspace.Opts{})
	require.NoError(t, err)
	ws.SetTask(ctx, &repb.ExecutionTask{
		Command: &repb.Command{
			WorkingDirectory: "nonexistent",
		},
	})

	err = ws.DownloadInputs(ctx, &container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{
			Root: &repb.Directory{},
		},
	})

	require.Error(t, err)
	assert.True(t, status.IsFailedPreconditionError(err), "expected FailedPrecondition, got: %v", err)
	assert.Contains(t, err.Error(), "nonexistent")
}

func TestDownloadInputs_RejectsEntryNamesThatAreNotSinglePathComponents(t *testing.T) {
	emptyFile := &repb.Digest{Hash: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}
	for _, test := range []struct {
		name string
		root *repb.Directory
	}{
		{
			name: "ParentDirectory",
			root: &repb.Directory{Directories: []*repb.DirectoryNode{{Name: "..", Digest: emptyFile}}},
		},
		{
			name: "FileWithSlash",
			root: &repb.Directory{Files: []*repb.FileNode{{Name: "../escape.txt", Digest: emptyFile}}},
		},
		{
			name: "CurrentDirectory",
			root: &repb.Directory{Files: []*repb.FileNode{{Name: ".", Digest: emptyFile}}},
		},
		{
			name: "EmptySymlinkName",
			root: &repb.Directory{Symlinks: []*repb.SymlinkNode{{Name: "", Target: "x"}}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			te := testenv.GetTestEnv(t)
			_, runServer, lis := testenv.RegisterLocalGRPCServer(t, te)
			testcache.Setup(t, te, lis)
			go runServer()
			root := testfs.MakeTempDir(t)
			ws, err := workspace.New(te, root, &workspace.Opts{})
			require.NoError(t, err)
			ws.SetTask(ctx, &repb.ExecutionTask{Command: &repb.Command{}})

			err = ws.DownloadInputs(ctx, &container.FileSystemLayout{
				DigestFunction: repb.DigestFunction_SHA256,
				Inputs:         &repb.Tree{Root: test.root, Children: []*repb.Directory{{}}},
			})

			require.Error(t, err)
			assert.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got: %v", err)
			entries, err := os.ReadDir(root)
			require.NoError(t, err)
			assert.Len(t, entries, 1, "only the workspace directory should be under the build root")
		})
	}
}

func TestDownloadInputs_WorkingDirectoryExists(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	_, runServer, lis := testenv.RegisterLocalGRPCServer(t, te)
	testcache.Setup(t, te, lis)
	go runServer()
	root := testfs.MakeTempDir(t)
	ws, err := workspace.New(te, root, &workspace.Opts{})
	require.NoError(t, err)

	// Build an input tree with "subdir" as a directory.
	subdir := &repb.Directory{}
	subdirDigest, err := cachetools.UploadProto(ctx, te.GetByteStreamClient(), "", repb.DigestFunction_SHA256, subdir)
	require.NoError(t, err)
	ws.SetTask(ctx, &repb.ExecutionTask{
		Command: &repb.Command{
			WorkingDirectory: "subdir",
		},
	})

	err = ws.DownloadInputs(ctx, &container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{
			Root: &repb.Directory{
				Directories: []*repb.DirectoryNode{
					{Name: "subdir", Digest: subdirDigest},
				},
			},
			Children: []*repb.Directory{subdir},
		},
	})

	require.NoError(t, err)
}

func TestDownloadInputs_WorkingDirectoryNestedMissing(t *testing.T) {
	ctx := context.Background()
	te := testenv.GetTestEnv(t)
	_, runServer, lis := testenv.RegisterLocalGRPCServer(t, te)
	testcache.Setup(t, te, lis)
	go runServer()
	root := testfs.MakeTempDir(t)
	ws, err := workspace.New(te, root, &workspace.Opts{})
	require.NoError(t, err)

	// Build an input tree with "a" but not "a/b".
	dirA := &repb.Directory{}
	dirADigest, err := cachetools.UploadProto(ctx, te.GetByteStreamClient(), "", repb.DigestFunction_SHA256, dirA)
	require.NoError(t, err)
	ws.SetTask(ctx, &repb.ExecutionTask{
		Command: &repb.Command{
			WorkingDirectory: "a/b",
		},
	})

	err = ws.DownloadInputs(ctx, &container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{
			Root: &repb.Directory{
				Directories: []*repb.DirectoryNode{
					{Name: "a", Digest: dirADigest},
				},
			},
			Children: []*repb.Directory{dirA},
		},
	})

	require.Error(t, err)
	assert.True(t, status.IsFailedPreconditionError(err), "expected FailedPrecondition, got: %v", err)
	assert.Contains(t, err.Error(), "a/b")
}

func TestDownloadInputs_InputPrefetchModeAll_PreserveWorkspace(t *testing.T) {
	ctx := t.Context()
	te := testenv.GetTestEnv(t)
	_, runServer, lis := testenv.RegisterLocalGRPCServer(t, te)
	testcache.Setup(t, te, lis)
	go runServer()
	fc, err := filecache.NewFileCache(testfs.MakeTempDir(t), 1e9, false)
	require.NoError(t, err)
	fc.WaitForDirectoryScanToComplete()
	te.SetFileCache(fc)
	inputDigest, err := cachetools.UploadBlob(ctx, te.GetByteStreamClient(), "", repb.DigestFunction_SHA256, strings.NewReader("input"))
	require.NoError(t, err)
	inputNode := &repb.FileNode{Name: "input.txt", Digest: inputDigest}
	layout := &container.FileSystemLayout{
		DigestFunction: repb.DigestFunction_SHA256,
		Inputs: &repb.Tree{Root: &repb.Directory{
			Files: []*repb.FileNode{inputNode},
		}},
	}
	ws, err := workspace.New(te, testfs.MakeTempDir(t), &workspace.Opts{
		Preserve:          true,
		CleanInputs:       "*",
		InputPrefetchMode: workspace.InputPrefetchModeAll,
	})
	require.NoError(t, err)

	// The first task prefetches the input into the file cache. The workspace
	// remembers the entry for cleanup bookkeeping across tasks.
	ws.SetTask(ctx, &repb.ExecutionTask{})
	require.NoError(t, ws.DownloadInputs(ctx, layout))
	info, err := ws.TaskFinished()
	require.NoError(t, err)
	require.EqualValues(t, 1, info.FileCount)
	require.True(t, fc.ContainsFile(ctx, inputNode))
	require.Contains(t, ws.Inputs, fspath.NewKey(inputNode.GetName(), false))
	require.NoError(t, ws.Clean())

	// If the cached contents are evicted between tasks, the preserved entry
	// must not prevent the next task from prefetching them again.
	require.True(t, fc.DeleteFile(ctx, inputNode))
	ws.SetTask(ctx, &repb.ExecutionTask{})
	require.NoError(t, ws.DownloadInputs(ctx, layout))
	info, err = ws.TaskFinished()
	require.NoError(t, err)
	require.EqualValues(t, 1, info.FileCount)
	require.True(t, fc.ContainsFile(ctx, inputNode))
	require.NoError(t, ws.Clean())

	// When the input is already cached, another task reuses its contents
	// without downloading them again.
	ws.SetTask(ctx, &repb.ExecutionTask{})
	require.NoError(t, ws.DownloadInputs(ctx, layout))
	info, err = ws.TaskFinished()
	require.NoError(t, err)
	require.Zero(t, info.FileCount)
	require.EqualValues(t, 1, info.LinkCount)
	require.NoError(t, ws.Clean())
}

func TestDownloadInputs_InputPrefetchMode(t *testing.T) {
	for _, testCase := range []struct {
		name             string
		mode             workspace.InputPrefetchMode
		wantInputFetcher bool
		wantCached       bool
		wantMaterialized bool
	}{
		{
			name:             "materialized_without_vfs",
			wantCached:       true,
			wantMaterialized: true,
		},
		{
			name:             "all",
			mode:             workspace.InputPrefetchModeAll,
			wantInputFetcher: true,
			wantCached:       true,
		},
		{
			name: "none",
			mode: workspace.InputPrefetchModeNone,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()
			te := testenv.GetTestEnv(t)
			_, runServer, lis := testenv.RegisterLocalGRPCServer(t, te)
			testcache.Setup(t, te, lis)
			go runServer()

			fc, err := filecache.NewFileCache(testfs.MakeTempDir(t), 1e9, false)
			require.NoError(t, err)
			fc.WaitForDirectoryScanToComplete()
			te.SetFileCache(fc)

			inputDigest, err := cachetools.UploadBlob(ctx, te.GetByteStreamClient(), "", repb.DigestFunction_SHA256, strings.NewReader("input"))
			require.NoError(t, err)
			inputNode := &repb.FileNode{Name: "input.txt", Digest: inputDigest}
			layout := &container.FileSystemLayout{
				DigestFunction: repb.DigestFunction_SHA256,
				Inputs: &repb.Tree{Root: &repb.Directory{
					Files: []*repb.FileNode{inputNode},
				}},
			}

			ws, err := workspace.New(te, testfs.MakeTempDir(t), &workspace.Opts{Preserve: true, InputPrefetchMode: testCase.mode})
			require.NoError(t, err)
			ws.SetTask(ctx, &repb.ExecutionTask{})
			require.NoError(t, ws.DownloadInputs(ctx, layout))
			_, err = ws.TaskFinished()
			require.NoError(t, err)

			require.Equal(t, testCase.wantInputFetcher, layout.InputFetcher != nil)
			require.Equal(t, testCase.wantCached, fc.ContainsFile(ctx, inputNode))
			if testCase.mode != workspace.InputPrefetchModeNone {
				require.Contains(t, ws.Inputs, fspath.NewKey(inputNode.GetName(), false))
			}
			contents, err := os.ReadFile(filepath.Join(ws.Path(), inputNode.GetName()))
			if testCase.wantMaterialized {
				require.NoError(t, err)
				require.Equal(t, "input", string(contents))
			} else {
				require.ErrorIs(t, err, os.ErrNotExist)
			}
		})
	}
}

func TestDownloadInputs_LazyInputs_PinsInputsUntilRemoveOrNextTask(t *testing.T) {
	for _, tc := range []struct {
		name string
		// inputMissing adds an input that isn't in the CAS, so that
		// DownloadInputs fails after it pinned the other input.
		inputMissing bool
		nextTask     bool
	}{
		{name: "Remove"},
		{name: "RemoveAfterFailedDownload", inputMissing: true},
		{name: "NextTask", nextTask: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			te := testenv.GetTestEnv(t)
			_, runServer, lis := testenv.RegisterLocalGRPCServer(t, te)
			testcache.Setup(t, te, lis)
			go runServer()
			fc, err := filecache.NewFileCache(testfs.MakeTempDir(t), 1e9, false)
			require.NoError(t, err)
			fc.WaitForDirectoryScanToComplete()
			te.SetFileCache(fc)
			inputDigest, err := digest.Compute(strings.NewReader("input"), repb.DigestFunction_SHA256)
			require.NoError(t, err)
			inputNode := &repb.FileNode{Name: "input.txt", Digest: inputDigest}
			_, err = fc.Write(ctx, inputNode, []byte("input"))
			require.NoError(t, err)
			files := []*repb.FileNode{inputNode}
			if tc.inputMissing {
				missingDigest, err := digest.Compute(strings.NewReader("missing"), repb.DigestFunction_SHA256)
				require.NoError(t, err)
				files = append(files, &repb.FileNode{Name: "missing.txt", Digest: missingDigest})
			}
			layout := &container.FileSystemLayout{
				DigestFunction: repb.DigestFunction_SHA256,
				Inputs:         &repb.Tree{Root: &repb.Directory{Files: files}},
			}
			ws, err := workspace.New(te, testfs.MakeTempDir(t), &workspace.Opts{
				InputPrefetchMode:     workspace.InputPrefetchModeAll,
				InputPrefetchBlocking: true,
			})
			require.NoError(t, err)
			ws.SetTask(ctx, &repb.ExecutionTask{})
			err = ws.DownloadInputs(ctx, layout)
			require.Equal(t, tc.inputMissing, err != nil, "%v", err)

			// The input should stay on disk after it is evicted, even though the
			// task's downloads are finished.
			_, _ = ws.TaskFinished()
			path, ok := layout.InputFetcher.PinnedPath(inputNode)
			require.True(t, ok)
			evicted := fc.DeleteFile(ctx, inputNode)
			require.True(t, evicted)
			require.FileExists(t, path)

			if tc.nextTask {
				ws.SetTask(ctx, &repb.ExecutionTask{})
				err = ws.DownloadInputs(ctx, &container.FileSystemLayout{
					DigestFunction: repb.DigestFunction_SHA256,
					Inputs:         &repb.Tree{Root: &repb.Directory{}},
				})
			} else {
				err = ws.Remove(ctx)
			}

			require.NoError(t, err)
			require.NoFileExists(t, path)
		})
	}
}

func TestDownloadInputs_InputMissingFromCAS_FailsOnlyIfPrefetchIsBlocking(t *testing.T) {
	for _, tc := range []struct {
		name     string
		blocking bool
		wantErr  bool
	}{
		{name: "Blocking", blocking: true, wantErr: true},
		{name: "NotBlocking", blocking: false, wantErr: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			te := testenv.GetTestEnv(t)
			_, runServer, lis := testenv.RegisterLocalGRPCServer(t, te)
			testcache.Setup(t, te, lis)
			go runServer()
			fc, err := filecache.NewFileCache(testfs.MakeTempDir(t), 1e9, false)
			require.NoError(t, err)
			fc.WaitForDirectoryScanToComplete()
			te.SetFileCache(fc)
			// Add an input to the tree without uploading it to the CAS.
			inputDigest, err := digest.Compute(strings.NewReader("input"), repb.DigestFunction_SHA256)
			require.NoError(t, err)
			layout := &container.FileSystemLayout{
				DigestFunction: repb.DigestFunction_SHA256,
				Inputs: &repb.Tree{Root: &repb.Directory{
					Files: []*repb.FileNode{{Name: "input.txt", Digest: inputDigest}},
				}},
			}
			ws, err := workspace.New(te, testfs.MakeTempDir(t), &workspace.Opts{
				InputPrefetchMode:     workspace.InputPrefetchModeAll,
				InputPrefetchBlocking: tc.blocking,
			})
			require.NoError(t, err)
			ws.SetTask(ctx, &repb.ExecutionTask{})

			err = ws.DownloadInputs(ctx, layout)

			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
