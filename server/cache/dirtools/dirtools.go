package dirtools

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/RoaringBitmap/roaring"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/chunking"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/fastcopy"
	"github.com/buildbuddy-io/buildbuddy/server/util/fspath"
	"github.com/buildbuddy-io/buildbuddy/server/util/ioutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/third_party/singleflight"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"

	bspb "github.com/buildbuddy-io/buildbuddy/proto/bytestream"
	espb "github.com/buildbuddy-io/buildbuddy/proto/execution_stats"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	gstatus "google.golang.org/grpc/status"
)

var (
	enableDownloadCompression = flag.Bool("cache.client.enable_download_compression", true, "If true, enable compression of downloads from remote caches")
	linkParallelism           = flag.Int("cache.client.filecache_link_parallelism", 0, "Number of goroutines to use when linking inputs from filecache. If 0 uses the value of GOMAXPROCS.")
	inputTreeSetupParallelism = flag.Int("cache.client.input_tree_setup_parallelism", 1000, "Maximum number of concurrent filesystem operations to perform across all tasks when setting up the input tree structure. -1 means no limit.")
	inputDownloadConcurrency  = flag.Int("cache.client.input_download_concurrency", 0, "Maximum number of input files being downloaded from the CAS or linked from the local file cache at once across all tasks. Each file holds its slot until it has been written to disk. 0 means no limit.")
	inputDownloadBatchFiles   = flag.Int("cache.client.input_download_max_batch_files", 0, "Maximum number of files to read in a single BatchReadBlobs request when downloading inputs, capped at cache.client.input_download_concurrency when that is set. If 0, batches are limited to max(cache.client.input_download_concurrency/8, 1) when that is set, and only by size otherwise.")

	initInputTreeWrangler     sync.Once
	inputTreeWranglerInstance *inputTreeWrangler

	inputDownloadLimit = &inputDownloadLimiter{}

	// casFetchDeduper lets tasks in a group share a download when their
	// casFetchers fetch the same file at the same time.
	casFetchDeduper = singleflight.Group[string, struct{}]{}
)

const (
	// Size of the queue for input tree structure manipulation ops.
	// Should be big enough to feed the workers when they free up.
	// Operations will block when the queue is full.
	inputTreeOpsQueueSize = 4000
	// BatchReadLimitBytes controls how big an object or batch can be to use
	// the BatchReadBlobs RPC. In experiments, 2MiB blobs are 5-10% faster to
	// read using the bytestream.Read api.
	BatchReadLimitBytes = min(2*1024*1024, rpcutil.GRPCMaxSizeBytes)
	// MaxTreeDepth is the deepest directory nesting allowed in a tree.
	MaxTreeDepth = 500
)

func groupIDStringFromContext(ctx context.Context) string {
	if c, err := claims.ClaimsFromContext(ctx); err == nil {
		return c.GroupID
	}
	return interfaces.AuthAnonymousUser
}

// downloadDedupeKey controls the granularity at which we dedupe fetches.
// The granularity is driven by file cache properties.
// File cache contents is isolated by group, digest and executable attribute.
type downloadDedupeKey struct {
	groupID  string
	fetchKey fetchKey
}

var DownloadDeduper = singleflight.Group[downloadDedupeKey, *FilePointer]{}

type TransferInfo struct {
	FileCount        int64
	BytesTransferred int64
	TransferDuration time.Duration

	LinkCount    int64
	LinkDuration time.Duration

	// InputFetchMetadata describes which input files were fetched from
	// remote CAS while materializing the input tree.
	InputFetchMetadata *espb.InputFetchMetadata
}

// DirHelper is a poor mans trie that helps us check if a partial path like
// /foo/bar matches one of a set of paths like /foo/bar/baz/bap and /a/b/c/d.
// Really should use a trie but this will do for now.
type DirHelper struct {
	// The input root, which the executor creates. We only access outputs
	// through an os.Root at the input root, so that we never follow a symlink
	// created by the action to a path outside of it.
	inputRoot string

	// The working directory relative to inputRoot.
	workingDirectory string

	// The working directory joined to inputRoot. All output paths should
	// descend from it.
	rootDir string

	// Prefixes of any output path -- used to truncate tree traversal if we're
	// uploading non-requested files.
	prefixes map[string]struct{}

	// The full output paths themselves -- used when creating the ActionResult
	// OutputFiles, OutputDirectories, OutputPaths, etc.
	fullPaths map[string]struct{}

	// The directories that should be created before running any commands.
	// (OutputDirectories and parent directories of OutputFiles and OutputPaths)
	dirsToCreate []string

	// The output paths that the client requested. Stored as a map for fast
	// lookup.
	outputPaths map[string]struct{}

	// dirPerms are the permissions used when creating output directories.
	dirPerms fs.FileMode
}

func NewDirHelper(inputRoot string, cmd *repb.Command, dirPerms fs.FileMode) *DirHelper {
	// Convert the older output_directories and output_files fields to
	// output_paths, if applicable.
	outputPaths := cmd.GetOutputPaths()
	if len(outputPaths) == 0 {
		outputPaths = append(cmd.GetOutputFiles(), cmd.GetOutputDirectories()...)
	}

	c := &DirHelper{
		inputRoot:        inputRoot,
		workingDirectory: filepath.Join(".", cmd.GetWorkingDirectory()),
		rootDir:          filepath.Join(inputRoot, cmd.GetWorkingDirectory()),
		prefixes:         make(map[string]struct{}, 0),
		fullPaths:        make(map[string]struct{}, 0),
		dirsToCreate:     make([]string, 0),
		outputPaths:      make(map[string]struct{}, 0),
		dirPerms:         dirPerms,
	}

	// Per the API documentation, create the parent dir of each output path. We
	// are not responsible for creating the output path itself, since we don't
	// know yet whether it's a file or a directory. Instead, the action is
	// responsible for creating these paths.
	for _, outputPath := range outputPaths {
		fullPath := filepath.Join(c.rootDir, outputPath)
		c.fullPaths[fullPath] = struct{}{}
		c.dirsToCreate = append(c.dirsToCreate, filepath.Dir(fullPath))
		c.outputPaths[fullPath] = struct{}{}
		c.prefixes[fullPath] = struct{}{}
	}

	// This is a hack to workaround some misbehaving Bazel rules. The API says
	// that clients shouldn't rely on the executor to create each of the output
	// paths, but it will create their parents. Some clients use the older
	// output_files and output_directories and expect the executor to create all
	// of the output_directories, so go ahead and do that. The directories are
	// also present in output_paths, so they're forgotten after creation here
	// and then selected for upload through the output_paths.
	//
	// As of Bazel 6.0.0, the output directories are included as part of the
	// InputRoot, so this hack is only needed for older clients.
	// See: https://github.com/bazelbuild/bazel/pull/15366 for more info.
	for _, outputDirectory := range cmd.GetOutputDirectories() {
		fullPath := filepath.Join(c.rootDir, outputDirectory)
		c.dirsToCreate = append(c.dirsToCreate, fullPath)
	}

	for _, dir := range c.dirsToCreate {
		for p := dir; p != filepath.Dir(p); p = filepath.Dir(p) {
			c.prefixes[p] = struct{}{}
		}
	}

	return c
}

// CreateOutputDirs creates the output directories and the parent directory of
// each output path. The input tree is already in place when this runs, so we
// create them through an os.Root, which fails rather than follow a symlink out
// of rootDir, since an input symlink could otherwise make us create
// directories outside the workspace.
func (c *DirHelper) CreateOutputDirs() error {
	inputRoot, err := os.OpenRoot(c.inputRoot)
	if err != nil {
		return err
	}
	defer inputRoot.Close()
	if err := inputRoot.MkdirAll(c.workingDirectory, c.dirPerms); err != nil {
		return err
	}
	root, err := inputRoot.OpenRoot(c.workingDirectory)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, dir := range c.dirsToCreate {
		rel, err := filepath.Rel(c.rootDir, dir)
		if err != nil {
			return err
		}
		if err := root.MkdirAll(rel, c.dirPerms); err != nil {
			return err
		}
	}
	return nil
}

func (c *DirHelper) IsOutputPath(path string) bool {
	_, ok := c.outputPaths[path]
	return ok
}

// If the provided path is a descendant of any of the output_paths, this
// function returns which output_path it is a descendent of and true, otherwise
// it returns an unspecified string and false.
func (c *DirHelper) FindParentOutputPath(path string) (string, bool) {
	for p := filepath.Dir(path); p != filepath.Dir(p); p = filepath.Dir(p) {
		if c.IsOutputPath(p) {
			return p, true
		}
	}
	return "", false
}

func (c *DirHelper) ShouldUploadAnythingInDir(path string) bool {
	// Upload something in this directory if:
	// 1. it is in output_paths
	// 2. any of its children are in output_paths
	// 3. it is a child of anything in output_paths
	if c.IsOutputPath(path) {
		return true
	}
	_, ok := c.prefixes[path]
	if ok {
		return true
	}
	return c.ShouldUploadFile(path)
}

func (c *DirHelper) ShouldUploadFile(path string) bool {
	// Upload the file if it is a child of anything in output_paths
	for p := path; p != filepath.Dir(p); p = filepath.Dir(p) {
		if c.IsOutputPath(p) {
			return true
		}
	}
	return false
}

func trimPathPrefix(fullPath, prefix string) string {
	r := strings.TrimPrefix(fullPath, prefix)
	if len(r) > 0 && r[0] == os.PathSeparator {
		r = r[1:]
	}
	return r
}

// uploadable is an output blob (a regular file or a Directory proto) which
// may need to be uploaded to the CAS.
type uploadable interface {
	Digest() *repb.Digest
	// Open returns a reader over the blob contents. The caller is responsible
	// for closing it.
	Open() (io.ReadSeekCloser, error)
}

// dirToUpload represents a directory to be uploaded to cache.
type dirToUpload struct {
	info     os.FileInfo
	fullPath string

	directory       *repb.Directory
	directoryBytes  []byte
	directoryDigest *repb.Digest
}

func newDirToUpload(digestFunction repb.DigestFunction_Value, fullPath string, info os.FileInfo, dir *repb.Directory) (*dirToUpload, error) {
	data, err := proto.Marshal(dir)
	if err != nil {
		return nil, err
	}
	reader := bytes.NewReader(data)

	d, err := digest.Compute(reader, digestFunction)
	if err != nil {
		return nil, err
	}
	return &dirToUpload{
		info:            info,
		fullPath:        fullPath,
		directory:       dir,
		directoryBytes:  data,
		directoryDigest: d,
	}, nil
}

func (d *dirToUpload) DirectoryNode() *repb.DirectoryNode {
	return &repb.DirectoryNode{
		Name:   d.info.Name(),
		Digest: d.directoryDigest,
	}
}

func (d *dirToUpload) Digest() *repb.Digest {
	return d.directoryDigest
}

func (d *dirToUpload) Open() (io.ReadSeekCloser, error) {
	return cachetools.NewBytesReadSeekCloser(d.directoryBytes), nil
}

// fileToUpload represents a regular file to be uploaded to cache.
type fileToUpload struct {
	// root is the working directory, and relPath is the file's path relative
	// to it.
	root     *os.Root
	relPath  string
	fullPath string
	digest   *repb.Digest
	info     os.FileInfo
}

// newFileToUpload computes the digest of the file at relPath in root. We open
// the file through dir, its parent directory, since opening it through root
// would resolve every component of relPath again.
func newFileToUpload(digestFunction repb.DigestFunction_Value, root, dir *os.Root, relPath, fullPath string, info os.FileInfo) (*fileToUpload, error) {
	file, err := dir.Open(info.Name())
	if err != nil {
		return nil, err
	}
	defer file.Close()
	d, err := digest.Compute(file, digestFunction)
	if err != nil {
		return nil, err
	}
	return &fileToUpload{
		root:     root,
		relPath:  relPath,
		digest:   d,
		fullPath: fullPath,
		info:     info,
	}, nil
}

func (f *fileToUpload) OutputFile(rootDir string) *repb.OutputFile {
	return &repb.OutputFile{
		Path:         filepath.ToSlash(trimPathPrefix(f.fullPath, rootDir)),
		Digest:       f.digest,
		IsExecutable: f.info.Mode()&0111 != 0,
	}
}

func (f *fileToUpload) FileNode() *repb.FileNode {
	return &repb.FileNode{
		Name:         f.info.Name(),
		Digest:       f.digest,
		IsExecutable: f.info.Mode()&0111 != 0,
	}
}

func (f *fileToUpload) Digest() *repb.Digest {
	return f.digest
}

func (f *fileToUpload) Open() (io.ReadSeekCloser, error) {
	file, err := f.root.Open(f.relPath)
	if err != nil {
		return nil, status.UnavailableErrorf("open output file: %s", err)
	}
	return file, nil
}

func uploadMissingBlobs(ctx context.Context, uploader *cachetools.BatchCASUploader, env environment.Env, blobsToUpload []uploadable, instanceName string, digestFunction repb.DigestFunction_Value, addToFileCache bool) (int64, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type batchResult struct {
		blobs        []uploadable
		presentBytes int64
	}
	batches := make(chan batchResult, 1)
	var wg sync.WaitGroup
	cas := env.GetContentAddressableStorageClient()

	for batch := range slices.Chunk(blobsToUpload, 1000) {
		wg.Go(func() {
			req := &repb.FindMissingBlobsRequest{
				DigestFunction: digestFunction,
				InstanceName:   instanceName,
				Purpose:        repb.FindMissingBlobsRequest_EXECUTOR_OUTPUT_UPLOAD,
			}
			for _, b := range batch {
				req.BlobDigests = append(req.BlobDigests, b.Digest())
			}
			var presentBytes int64
			resp, err := cachetools.FindMissingBlobs(ctx, cas, req)
			if err != nil {
				log.CtxWarningf(ctx, "Failed to find missing output blobs: %s", err)
			} else {
				missing := make(map[string]struct{}, len(resp.GetMissingBlobDigests()))
				for _, d := range resp.GetMissingBlobDigests() {
					missing[d.GetHash()] = struct{}{}
				}
				missingLen := 0
				for _, b := range batch {
					if _, ok := missing[b.Digest().GetHash()]; ok {
						batch[missingLen] = b
						missingLen++
					} else {
						presentBytes += b.Digest().GetSizeBytes()
					}
				}
				batch = batch[:missingLen]
			}
			select {
			case <-ctx.Done():
				// If the reader errored and returned, don't block forever
			case batches <- batchResult{blobs: batch, presentBytes: presentBytes}:
			}
		})
	}

	go func() {
		wg.Wait()
		close(batches)
	}()

	fc := env.GetFileCache()
	alreadyPresentBytes := int64(0)
	for batch := range batches {
		alreadyPresentBytes += batch.presentBytes
		if err := uploadBlobs(ctx, uploader, fc, batch.blobs, addToFileCache); err != nil {
			return 0, err
		}
	}
	// Batches are silently dropped above once the context is cancelled, so
	// don't report success in that case: the uploader may have nothing left
	// to send and would otherwise never surface the cancellation. The local
	// cancel has not fired yet, so this only reflects the parent context.
	if ctx.Err() != nil {
		return 0, status.FromContextError(ctx)
	}
	return alreadyPresentBytes, nil
}

func uploadBlobs(ctx context.Context, uploader *cachetools.BatchCASUploader, fc interfaces.FileCache, blobsToUpload []uploadable, addToFileCache bool) error {
	for _, b := range blobsToUpload {
		// Add output files to the filecache.
		if f, ok := b.(*fileToUpload); ok && fc != nil && addToFileCache {
			if err := fc.AddFile(ctx, f.FileNode(), f.fullPath); err != nil {
				log.Warningf("Error adding file to filecache: %s", err)
			}
		}
		rsc, err := b.Open()
		if err != nil {
			return err
		}
		// Note: uploader.Upload will close the reader for us.
		if err := uploader.Upload(b.Digest(), rsc); err != nil {
			return err
		}
	}
	return nil
}

// handleSymlink adds the symlink to the directory and actionResult proto so that
// they could be recreated on the Bazel client side if needed.
func handleSymlink(dirHelper *DirHelper, root *os.Root, cmd *repb.Command, actionResult *repb.ActionResult, directory *repb.Directory, relPath, fqfn string) error {
	target, err := root.Readlink(relPath)
	if err != nil {
		return err
	}
	symlink := &repb.OutputSymlink{
		Path:   filepath.ToSlash(relPath),
		Target: filepath.ToSlash(target),
	}
	if !dirHelper.ShouldUploadFile(fqfn) {
		return nil
	}
	directory.Symlinks = append(directory.Symlinks, &repb.SymlinkNode{
		Name:   filepath.ToSlash(filepath.Base(symlink.Path)),
		Target: filepath.ToSlash(symlink.Target),
	})

	// REAPI specification:
	//   `output_symlinks` will only be populated if the command `output_paths` field
	//   was used, and not the pre v2.1 `output_files` or `output_directories` fields.
	//
	// Check whether the current client is using REAPI version before or after v2.1.
	if len(cmd.OutputPaths) > 0 && len(cmd.OutputFiles) == 0 && len(cmd.OutputDirectories) == 0 {
		// REAPI >= v2.1
		if !dirHelper.IsOutputPath(fqfn) {
			return nil
		}
		actionResult.OutputSymlinks = append(actionResult.OutputSymlinks, symlink)
		// REAPI specification:
		//   Servers that wish to be compatible with v2.0 API should still
		//   populate `output_file_symlinks` and `output_directory_symlinks`
		//   in addition to `output_symlinks`.
		//
		// TODO(sluongng): Since v6.0.0, all the output directories are included in
		// Action.input_root_digest. So we should be able to save a `stat()` call by
		// checking wherether the symlink target was included as a directory inside
		// input root or not.
		//
		// Reference:
		//   https://github.com/bazelbuild/bazel/commit/4310aeb36c134e5fc61ed5cdfdf683f3e95f19b7
		symlinkInfo, err := root.Stat(relPath)
		if err != nil {
			// When encounter a dangling symlink, skip setting it to legacy fields.
			// This includes symlinks that resolve outside of the working
			// directory, since we don't look up paths outside of it.
			// TODO(sluongng): do we care to log this?
			log.Warningf("Could not find symlink %q's target: %s, skip legacy fields", fqfn, err)
			return nil
		}
		if symlinkInfo.IsDir() {
			actionResult.OutputDirectorySymlinks = append(actionResult.OutputDirectorySymlinks, symlink)
		} else {
			actionResult.OutputFileSymlinks = append(actionResult.OutputFileSymlinks, symlink)
		}
		return nil
	}

	// REAPI < v2.1
	if slices.Contains(cmd.OutputFiles, symlink.Path) {
		actionResult.OutputFileSymlinks = append(actionResult.OutputFileSymlinks, symlink)
	}
	if slices.Contains(cmd.OutputDirectories, symlink.Path) {
		actionResult.OutputDirectorySymlinks = append(actionResult.OutputDirectorySymlinks, symlink)
	}
	return nil
}

func UploadTree(ctx context.Context, env environment.Env, dirHelper *DirHelper, instanceName string, digestFunction repb.DigestFunction_Value, cmd *repb.Command, actionResult *repb.ActionResult, addToFileCache bool, chunkingParams *repb.FastCdc2020Params) (*TransferInfo, error) {
	startTime := time.Now()
	rootDir := dirHelper.rootDir
	inputRoot, err := os.OpenRoot(dirHelper.inputRoot)
	if err != nil {
		return nil, err
	}
	defer inputRoot.Close()
	root, err := inputRoot.OpenRoot(dirHelper.workingDirectory)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	outputDirectoryPaths := make([]string, 0)
	// Output files and Directory protos, in the order they were visited.
	blobsToUpload := make([]uploadable, 0)
	visitedDirectories := make([]*dirToUpload, 0)

	visitFile := func(dir *os.Root, relPath, fullPath string, info os.FileInfo) (*repb.FileNode, error) {
		uploadableFile, err := newFileToUpload(digestFunction, root, dir, relPath, fullPath, info)
		if err != nil {
			return nil, err
		}
		blobsToUpload = append(blobsToUpload, uploadableFile)
		if _, ok := dirHelper.FindParentOutputPath(fullPath); !ok {
			// If this file is *not* a descendant of any output_path but wasn't
			// skipped before the call to uploadFileFn, then it must be
			// appended to OutputFiles.
			actionResult.OutputFiles = append(actionResult.OutputFiles, uploadableFile.OutputFile(rootDir))
		}

		return uploadableFile.FileNode(), nil
	}

	// walkDir visits dir, which is the directory at relPath in root.
	var walkDir func(dir *os.Root, relPath string, dirInfo os.FileInfo) (*repb.DirectoryNode, error)
	walkDir = func(dir *os.Root, relPath string, dirInfo os.FileInfo) (*repb.DirectoryNode, error) {
		directory := &repb.Directory{}
		dirFullPath := filepath.Join(rootDir, relPath)
		entries, err := fs.ReadDir(dir.FS(), ".")
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			info, err := entry.Info()
			if err != nil {
				return nil, err
			}
			childRelPath := filepath.Join(relPath, info.Name())
			childFullPath := filepath.Join(dirFullPath, info.Name())
			if info.IsDir() {
				// Don't recurse on non-uploadable directories.
				if !dirHelper.ShouldUploadAnythingInDir(childFullPath) {
					continue
				}
				// If this is a dir and it's an output path, then we need to
				// return it as an output_directory.
				isOutputDirectory := dirHelper.IsOutputPath(childFullPath)
				if isOutputDirectory {
					outputDirectoryPaths = append(outputDirectoryPaths, childFullPath)
				}
				child, err := dir.OpenRoot(info.Name())
				if err != nil {
					return nil, err
				}
				dirNode, err := walkDir(child, childRelPath, info)
				child.Close()
				if err != nil {
					return nil, err
				}
				if _, ok := dirHelper.FindParentOutputPath(childFullPath); !ok && !isOutputDirectory {
					continue
				}
				directory.Directories = append(directory.Directories, dirNode)
			} else if info.Mode().IsRegular() {
				if !dirHelper.ShouldUploadFile(childFullPath) {
					continue
				}
				fileNode, err := visitFile(dir, childRelPath, childFullPath, info)
				if err != nil {
					return nil, err
				}
				directory.Files = append(directory.Files, fileNode)
			} else if info.Mode()&os.ModeSymlink == os.ModeSymlink {
				if err := handleSymlink(dirHelper, root, cmd, actionResult, directory, childRelPath, childFullPath); err != nil {
					return nil, err
				}
			}
		}

		d, err := newDirToUpload(digestFunction, dirFullPath, dirInfo, directory)
		if err != nil {
			return nil, err
		}
		visitedDirectories = append(visitedDirectories, d)
		// TODO: skip uploading Directory protos which are not part of any tree?
		blobsToUpload = append(blobsToUpload, d)
		return d.DirectoryNode(), nil
	}
	rootInfo, err := root.Stat(".")
	if err != nil {
		return nil, err
	}
	if _, err := walkDir(root, ".", rootInfo); err != nil {
		return nil, err
	}

	uploader := cachetools.NewBatchCASUploader(ctx, env, instanceName, digestFunction, chunkingParams)

	// Upload output files and Directory protos which are not already present
	// in the remote cache. Output files are also added to the local cache
	// since they are likely to be used as inputs to subsequent actions.
	alreadyPresentBytes, err := uploadMissingBlobs(ctx, uploader, env, blobsToUpload, instanceName, digestFunction, addToFileCache)
	if err != nil {
		return nil, err
	}

	// Make Trees for all of the paths specified in output_paths which were
	// directories (which we noted in the filesystem walk above).
	outputDirectoryTrees := make(map[string]*repb.Tree, 0)
	for _, outputDirectoryPath := range outputDirectoryPaths {
		outputDirectoryTrees[outputDirectoryPath] = &repb.Tree{}
	}

	// For each Directory encountered, determine which Tree (if any) it is a
	// part of, and add it.
	for _, d := range visitedDirectories {
		if tree, ok := outputDirectoryTrees[d.fullPath]; ok {
			tree.Root = d.directory
		} else if parentOutputPath, ok := dirHelper.FindParentOutputPath(d.fullPath); ok {
			tree = outputDirectoryTrees[parentOutputPath]
			if tree == nil {
				// Format outputDirectoryPaths with %q so we can see the exact
				// string contents.
				formattedOutputDirectoryPaths := make([]string, 0, len(outputDirectoryPaths))
				for _, p := range outputDirectoryPaths {
					formattedOutputDirectoryPaths = append(formattedOutputDirectoryPaths, fmt.Sprintf("%q", p))
				}
				alert.UnexpectedEvent(
					"malformed_parent_output_path",
					"Tree was not initialized for output at %q "+
						"with parent output path %q. "+
						"Output directory trees were only initialized for output paths [%s], "+
						"which do not contain the parent output path.",
					d.fullPath, parentOutputPath, strings.Join(formattedOutputDirectoryPaths, ", "))
				return nil, status.InternalErrorf("malformed parent output path")
			}
			tree.Children = append(tree.Children, d.directory)
		}
	}

	// Upload Tree protos for each output directory.
	for fullFilePath, tree := range outputDirectoryTrees {
		td, err := uploader.UploadProto(tree)
		if err != nil {
			return nil, err
		}
		actionResult.OutputDirectories = append(actionResult.OutputDirectories, &repb.OutputDirectory{
			Path:       filepath.ToSlash(trimPathPrefix(fullFilePath, rootDir)),
			TreeDigest: td,
		})
	}

	if err := uploader.Wait(); err != nil {
		return nil, err
	}
	uploadStats := uploader.Stats()
	metrics.SkippedOutputBytes.Add(float64(alreadyPresentBytes + uploadStats.DuplicateBytes))
	return &TransferInfo{
		TransferDuration: time.Since(startTime),
		FileCount:        uploadStats.UploadedObjects,
		BytesTransferred: uploadStats.UploadedBytes,
	}, nil
}

type FilePointer struct {
	// FullPath is the absolute path to the file, starting with "/" which refers
	// to the root directory of the local file system.
	// ex: /tmp/remote_execution/abc123/some/package/some_input.go
	FullPath string
	// RelativePath is the workspace-relative path to the file.
	// ex: some/package/some_input.go
	RelativePath string
	FileNode     *repb.FileNode
	// BitsetIndex is the index of this file in a deterministic leaf-file order:
	// files first, in the order they are listed in each Directory message, then
	// leaf files from each child directory, recursively, in the order the child
	// directories are listed in each Directory message.
	BitsetIndex uint32
}

// removeExisting removes any existing file pointed to by the FilePointer if
// it exists in the opts.KnownInputs map. This is needed so that
// we overwrite existing files without silently dropping errors when linking
// the file. (Note, it is not needed when writing a fresh copy of the file.)
func removeExisting(fp *FilePointer, opts *DownloadTreeOpts) error {
	pathKey := fspath.NewKey(fp.RelativePath, opts.CaseInsensitive)
	if _, ok := opts.KnownInputs[pathKey]; ok {
		if err := os.Remove(fp.FullPath); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

func writeFile(fp *FilePointer, data []byte, opts *DownloadTreeOpts) error {
	if err := removeExisting(fp, opts); err != nil {
		return err
	}
	var mode os.FileMode = 0644
	if fp.FileNode.IsExecutable {
		mode = 0755
	}
	f, err := os.OpenFile(fp.FullPath, os.O_RDWR|os.O_CREATE, mode)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	//	defer log.Printf("Wrote %d bytes to file %q", len(data), filePath)
	return f.Close()
}

func (ff *BatchFileFetcher) writeToFileCache(fileNode *repb.FileNode, data []byte) error {
	w, err := ff.env.GetFileCache().Writer(ff.ctx, fileNode, ff.digestFunction)
	if err != nil {
		return err
	}
	defer w.Close()
	if _, err := w.Write(data); err != nil {
		return err
	}
	if err := w.Commit(); err != nil {
		return err
	}
	return nil
}

func copyFile(src *FilePointer, dest *FilePointer, opts *DownloadTreeOpts) error {
	if err := removeExisting(dest, opts); err != nil {
		return err
	}
	return fastcopy.FastCopy(src.FullPath, dest.FullPath)
}

// linkFileFromFileCache attempts to link the given file path from the local
// file cache, and returns whether the linking was successful.
func linkFileFromFileCache(ctx context.Context, fp *FilePointer, fc interfaces.FileCache, opts *DownloadTreeOpts) (bool, error) {
	if err := removeExisting(fp, opts); err != nil {
		return false, err
	}
	return fc.FastLinkFile(ctx, fp.FileNode, fp.FullPath), nil
}

// fetchKey identifies an artifact to be fetched from a remote cache.
type fetchKey struct {
	digest.Key

	// The file cache treats executable and non-executable files as separate
	// entries since the attributes are shared when hardlinking.
	// By differentiating executable and non-executable artifacts, we don't
	// need to worry about attribute differences when interacting with the
	// file cache.
	executable bool
}

func newFetchKey(d *repb.Digest, executable bool) fetchKey {
	return fetchKey{digest.NewKey(d), executable}
}

// FileMap is a map of digests to file pointers containing the contents
// addressed by the digest.
type FileMap map[fetchKey][]*FilePointer

// inputDownloadLimiter limits how many input files are materialized at once
// across all tasks.
//
// Each of these operations consumes 1 slot until the file is written:
//   - A ByteStream download
//   - A single download within a larger BatchReadBlobs request
//   - A hard link from the local file cache
//   - Creating an empty file
type inputDownloadLimiter struct {
	init sync.Once
	sem  *semaphore.Weighted
}

// acquire waits for n slots, capped at the limit, and returns a func that
// releases them.
func (l *inputDownloadLimiter) acquire(ctx context.Context, n int64) (release func(), err error) {
	limit := int64(*inputDownloadConcurrency)
	if limit <= 0 {
		return func() {}, nil
	}
	l.init.Do(func() { l.sem = semaphore.NewWeighted(limit) })
	n = min(n, limit)
	if err := l.sem.Acquire(ctx, n); err != nil {
		return nil, err
	}
	return func() { l.sem.Release(n) }, nil
}

func ResetInputDownloadLimiterForTest() {
	inputDownloadLimit = &inputDownloadLimiter{}
}

type BatchFileFetcher struct {
	ctx                     context.Context
	env                     environment.Env
	instanceName            string
	digestFunction          repb.DigestFunction_Value
	treeWrangler            *inputTreeWrangler
	filesToFetch            FileMap
	opts                    *DownloadTreeOpts
	onlyDownloadToFileCache bool
	failed                  chan struct{}
	fetchErr                error // Set before failed is closed.

	mu               sync.Mutex
	remainingFetches map[fetchKey]struct{}
	fetchWaiters     map[fetchKey][]chan struct{}

	bitmapMu        sync.Mutex
	downloadsBitmap *roaring.Bitmap

	statsMu sync.Mutex
	stats   repb.IOStats
}

// newBatchFileFetcher creates a CAS fetcher that can automatically batch small requests and stream large files.
// `fileCache` is optional. If present, it's used to cache a copy of the data for use by future reads.
// `casClient` is optional. If not specified, all requests will use the ByteStream API.
func newBatchFileFetcher(ctx context.Context, env environment.Env, instanceName string, digestFunction repb.DigestFunction_Value, filesToFetch FileMap, opts *DownloadTreeOpts) (*BatchFileFetcher, error) {
	if env.GetByteStreamClient() == nil {
		return nil, status.FailedPreconditionError("ByteStreamClient not available")
	}

	remainingFetches := make(map[fetchKey]struct{})
	for k := range filesToFetch {
		remainingFetches[k] = struct{}{}
	}
	var downloadsBitmap *roaring.Bitmap
	if opts.RecordInputFetchMetadata {
		downloadsBitmap = roaring.New()
	}

	return &BatchFileFetcher{
		ctx:                     ctx,
		env:                     env,
		treeWrangler:            getInputTreeWrangler(env),
		instanceName:            instanceName,
		digestFunction:          digestFunction,
		filesToFetch:            filesToFetch,
		opts:                    opts,
		onlyDownloadToFileCache: opts.RootDir == "",
		failed:                  make(chan struct{}),
		remainingFetches:        remainingFetches,
		fetchWaiters:            make(map[fetchKey][]chan struct{}),
		downloadsBitmap:         downloadsBitmap,
	}, nil
}

func (ff *BatchFileFetcher) notifyFetchCompleted(fk fetchKey) {
	ff.mu.Lock()
	defer ff.mu.Unlock()
	delete(ff.remainingFetches, fk)
	for _, w := range ff.fetchWaiters[fk] {
		w <- struct{}{}
	}
	delete(ff.fetchWaiters, fk)
}

// completeRemoteFetch records a successful remote CAS download and notifies any
// waiters blocked on the fetch key.
func (ff *BatchFileFetcher) completeRemoteFetch(fk fetchKey, filePointers []*FilePointer) {
	ff.markFilesDownloaded(filePointers)
	ff.notifyFetchCompleted(fk)
}

// markFilesDownloaded records leaf-file indices for files that were fetched
// from remote CAS. Files linked from the local file cache are not marked.
func (ff *BatchFileFetcher) markFilesDownloaded(filePointers []*FilePointer) {
	if len(filePointers) == 0 || ff.downloadsBitmap == nil {
		return
	}
	indices := make([]uint32, 0, len(filePointers))
	for _, fp := range filePointers {
		indices = append(indices, fp.BitsetIndex)
	}
	ff.bitmapMu.Lock()
	defer ff.bitmapMu.Unlock()
	ff.downloadsBitmap.AddMany(indices)
}

// downloadedFileIndicesBitmap serializes the set of remotely downloaded leaf
// file indices for inclusion in execution auxiliary metadata.
func (ff *BatchFileFetcher) downloadedFileIndicesBitmap() ([]byte, error) {
	if ff.downloadsBitmap == nil {
		return nil, nil
	}
	ff.bitmapMu.Lock()
	defer ff.bitmapMu.Unlock()
	return ff.downloadsBitmap.MarshalBinary()
}

func (ff *BatchFileFetcher) batchDownloadFiles(ctx context.Context, req *repb.BatchReadBlobsRequest, opts *DownloadTreeOpts) error {
	// Files are written after the whole batch is read, so hold a slot for
	// each file until then.
	release, err := inputDownloadLimit.acquire(ctx, int64(len(req.GetDigests())))
	if err != nil {
		return err
	}
	defer release()

	casClient := ff.env.GetContentAddressableStorageClient()
	if casClient == nil {
		return status.FailedPreconditionErrorf("cannot batch download files when casClient is not set")
	}
	responses, err := cachetools.BatchReadBlobs(ctx, ff.env.GetContentAddressableStorageClient(), req)
	if err != nil {
		return err
	}

	ff.statsMu.Lock()
	for _, res := range responses {
		if res.Err != nil {
			continue
		}
		// TODO: measure compressed size
		ff.stats.FileDownloadSizeBytes += res.Digest.GetSizeBytes()
		ff.stats.FileDownloadCount += 1
	}
	ff.statsMu.Unlock()

	for _, res := range responses {
		if res.Err != nil {
			log.CtxInfof(ctx, "Failed to download %s: %s", digest.String(res.Digest), res.Err)
			return digest.MissingDigestError(res.Digest)
		}
		d := res.Digest
		for _, executable := range []bool{false, true} {
			fetchKey := newFetchKey(d, executable)
			ptrs, ok := ff.filesToFetch[fetchKey]
			if !ok || len(ptrs) == 0 {
				continue
			}
			ptr := ptrs[0]
			if ff.onlyDownloadToFileCache {
				if err := ff.writeToFileCache(ptr.FileNode, res.Data); err != nil {
					return err
				}
			} else {
				if err := writeFile(ptr, res.Data, opts); err != nil {
					return err
				}
				if err := ff.publishDownloadedFile(ctx, ptr); err != nil {
					return err
				}
				// Only need to write the first file explicitly; the rest of the files can
				// be fast-copied from the first.
				for _, dest := range ptrs[1:] {
					if err := copyFile(ptr, dest, opts); err != nil {
						return err
					}
				}
			}
			ff.completeRemoteFetch(fetchKey, ptrs)
		}
	}
	return nil
}

func (ff *BatchFileFetcher) checkAndMaybeLinkFromFileCache(ctx context.Context, filePointers []*FilePointer, opts *DownloadTreeOpts) error {
	if ff.onlyDownloadToFileCache {
		if len(filePointers) == 0 {
			return status.FailedPreconditionErrorf("file pointers list is empty")
		}
		// All the file pointers refer to the same artifact so we only need to
		// check once.
		fp := filePointers[0]
		if !ff.env.GetFileCache().ContainsFile(ctx, fp.FileNode) {
			return status.NotFoundErrorf("File %s not found in cache", fp.FileNode.Digest.Hash)
		}
	} else {
		fc := ff.env.GetFileCache()
		if fc == nil || len(filePointers) == 0 {
			return status.NotFoundError("not in file cache")
		}
		// Check the index before taking a slot, so that a miss only waits
		// for a slot once, to download the file.
		if !fc.ContainsFile(ctx, filePointers[0].FileNode) {
			// The file cache counts hits and misses in FastLinkFile, which we
			// call once per path and skip entirely on a miss, so we count a
			// miss for each path here.
			metrics.FileCacheRequests.With(prometheus.Labels{metrics.FileCacheRequestStatusLabel: "miss"}).Add(float64(len(filePointers)))
			return status.NotFoundError("not in file cache")
		}
		release, err := inputDownloadLimit.acquire(ctx, 1)
		if err != nil {
			return err
		}
		defer release()
		if err := ff.treeWrangler.LinkFromFileCache(ctx, filePointers, opts); err != nil {
			return err
		}
	}
	ff.statsMu.Lock()
	ff.stats.LocalCacheHits += int64(len(filePointers))
	ff.statsMu.Unlock()
	return nil
}

type digestToFetch struct {
	key fetchKey
	fps []*FilePointer
}

func (ff *BatchFileFetcher) FetchFiles(opts *DownloadTreeOpts) (retErr error) {
	defer func() {
		if retErr != nil {
			// Wake every waiting VFS reader, including future reads, so they
			// can retry directly from CAS instead of waiting indefinitely.
			ff.fetchErr = status.WrapError(gstatus.Convert(retErr).Err(), "fetcher failed")
			close(ff.failed)
		}
	}()

	newRequest := func() *repb.BatchReadBlobsRequest {
		r := &repb.BatchReadBlobsRequest{
			InstanceName:   ff.instanceName,
			DigestFunction: ff.digestFunction,
		}
		if *enableDownloadCompression {
			r.AcceptableCompressors = append(r.AcceptableCompressors, repb.Compressor_ZSTD)
		}
		return r
	}

	linkEG, _ := errgroup.WithContext(ff.ctx)
	if runtime.GOOS == "darwin" {
		// Macs don't appear to like too much parallelism, with overall
		// performance dropping with high parallelism.
		linkEG.SetLimit(5)
	} else {
		limit := *linkParallelism
		if limit == 0 {
			limit = runtime.GOMAXPROCS(0)
		}
		linkEG.SetLimit(limit)
	}

	fetchQueue := make(chan digestToFetch, 100)

	// Link goroutines also use eg's context, so they stop waiting for slots
	// once a download fails.
	eg, ctx := errgroup.WithContext(ff.ctx)

	linkStart := time.Now()
	linkEG.Go(func() error {
		// Note: filesToFetch is keyed by digest, so all files in `filePointers` have
		// the digest represented by dk.
		//
		// Attempt to link digests from the file cache. Digests that are not
		// present in the filecache will be added to the fetchQueue channel.
		for dk, filePointers := range ff.filesToFetch {

			// Write empty files directly (skip checking cache and downloading).
			if digest.IsEmptyHash(dk.ToDigest(), ff.digestFunction) && !ff.onlyDownloadToFileCache {
				release, err := inputDownloadLimit.acquire(ctx, 1)
				if err != nil {
					return err
				}
				for _, fp := range filePointers {
					if err := writeFile(fp, []byte(""), opts); err != nil {
						release()
						return err
					}
				}
				release()
				continue
			}

			linkEG.Go(func() error {
				// If the digest is in the file cache, there's nothing
				// more to do.
				if err := ff.checkAndMaybeLinkFromFileCache(ctx, filePointers, opts); err == nil {
					ff.notifyFetchCompleted(dk)
					return nil
				}

				// Otherwise, queue the digest to be fetched.
				fetchQueue <- digestToFetch{key: dk, fps: filePointers}
				return nil
			})
		}
		return nil
	})

	// Read work off the fetchQueue channel and generate batch read requests
	// to download data.
	eg.Go(func() error {
		// A batch takes a slot per file, and slots are granted in order, so
		// a batch needing most of the slots would stall all other downloads.
		maxBatchFiles := *inputDownloadBatchFiles
		if limit := *inputDownloadConcurrency; limit > 0 {
			if maxBatchFiles <= 0 {
				maxBatchFiles = max(1, limit/8)
			}
			maxBatchFiles = min(maxBatchFiles, limit)
		}
		req := newRequest()
		currentBatchRequestSize := int64(0)
		for f := range fetchQueue {
			// If the file exceeds our gRPC max size, it'll never
			// fit in the batch call, so we'll have to bytestream
			// it.
			size := f.key.SizeBytes
			if size > BatchReadLimitBytes || ff.env.GetContentAddressableStorageClient() == nil {
				eg.Go(func() error {
					if len(f.fps) == 0 {
						return status.FailedPreconditionError("empty file pointer list for key")
					}
					dedupeKey := downloadDedupeKey{groupID: groupIDStringFromContext(ctx), fetchKey: f.key}
					if ff.onlyDownloadToFileCache {
						return ff.bytestreamReadToFilecache(ctx, ff.env.GetByteStreamClient(), dedupeKey, f.fps)
					} else {
						return ff.bytestreamReadToFilesystem(ctx, ff.env.GetByteStreamClient(), dedupeKey, f.fps, opts)
					}
				})
				continue
			}

			// If the digest would push our current batch request
			// size over the gRPC max, dispatch the request and
			// start a new one.
			if currentBatchRequestSize+size > BatchReadLimitBytes || (maxBatchFiles > 0 && len(req.Digests) >= maxBatchFiles) {
				reqCopy := req
				eg.Go(func() error {
					return ff.batchDownloadFiles(ctx, reqCopy, opts)
				})
				req = newRequest()
				currentBatchRequestSize = 0
			}

			// Add the file to our current batch request and
			// increment our size.
			req.Digests = append(req.Digests, f.key.ToDigest())
			currentBatchRequestSize += size
		}

		// Make sure we fire the last request if there is one.
		if len(req.Digests) > 0 {
			reqCopy := req
			eg.Go(func() error {
				return ff.batchDownloadFiles(ctx, reqCopy, opts)
			})
		}
		return nil
	})

	// Close the fetchQueue channel after we are done linking so that the
	// fetch queue can terminate once all the digests are fetched.
	linkErr := linkEG.Wait()
	close(fetchQueue)

	ff.statsMu.Lock()
	ff.stats.LocalCacheLinkDuration = durationpb.New(time.Since(linkStart))
	ff.statsMu.Unlock()

	if err := eg.Wait(); err != nil {
		return err
	}
	return status.WrapError(linkErr, "link inputs")
}

func (ff *BatchFileFetcher) GetStats() *repb.IOStats {
	ff.statsMu.Lock()
	defer ff.statsMu.Unlock()
	return ff.stats.CloneVT()
}

func (ff *BatchFileFetcher) shouldDownloadChunked(fileNode *repb.FileNode) bool {
	return ff.opts != nil &&
		ff.opts.ChunkedInputFiles &&
		ff.env.GetContentAddressableStorageClient() != nil &&
		fileNode.GetDigest().GetSizeBytes() > chunking.MaxSupportedChunkSizeBytes()
}

// downloadBlobToFile writes fileNode into path, creating or truncating it.
// For large blobs it tries the SplitBlob-based parallel chunked path first
// when enabled, falling back to a plain ByteStream.Read on any error.
func (ff *BatchFileFetcher) downloadBlobToFile(ctx context.Context, bsClient bspb.ByteStreamClient, fileNode *repb.FileNode, path string, mode os.FileMode) error {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if ff.shouldDownloadChunked(fileNode) {
		cas := ff.env.GetContentAddressableStorageClient()
		rn := digest.NewCASResourceName(fileNode.GetDigest(), ff.instanceName, ff.digestFunction)
		if *enableDownloadCompression {
			rn.SetCompressor(repb.Compressor_ZSTD)
		}
		openLocal := func(ctx context.Context, node *repb.FileNode) (*os.File, error) {
			if fc := ff.env.GetFileCache(); fc != nil {
				return fc.Open(ctx, node)
			}
			return nil, os.ErrNotExist
		}
		err = cachetools.GetBlobChunked(ctx, bsClient, cas, rn, fileNode, f, openLocal)
		if err == nil {
			if err := f.Close(); err != nil {
				return err
			}
			ff.statsMu.Lock()
			ff.stats.FileDownloadSizeBytes += fileNode.GetDigest().GetSizeBytes()
			ff.stats.FileDownloadCount += 1
			ff.statsMu.Unlock()
			return nil
		}
		if err := f.Truncate(0); err != nil {
			_ = f.Close()
			return err
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			_ = f.Close()
			return err
		}
	}
	return ff.bytestreamReadToWriter(ctx, bsClient, fileNode, ioutil.NewCustomCommitWriteCloser(f))
}

func (ff *BatchFileFetcher) bytestreamReadToWriter(ctx context.Context, bsClient bspb.ByteStreamClient, fileNode *repb.FileNode, w interfaces.CommittedWriteCloser) error {
	resourceName := digest.NewCASResourceName(fileNode.Digest, ff.instanceName, ff.digestFunction)
	if *enableDownloadCompression {
		resourceName.SetCompressor(repb.Compressor_ZSTD)
	}

	if err := cachetools.GetBlob(ctx, bsClient, resourceName, w); err != nil {
		_ = w.Close()
		return err
	}

	if err := w.Commit(); err != nil {
		return status.WrapError(err, "could not commit byte stream writer")
	}

	if err := w.Close(); err != nil {
		return status.WrapError(err, "could not close byte stream writer")
	}

	ff.statsMu.Lock()
	ff.stats.FileDownloadSizeBytes += fileNode.GetDigest().SizeBytes
	ff.stats.FileDownloadCount += 1
	ff.statsMu.Unlock()

	return nil
}

// publishDownloadedFile adds a completed filesystem download to the file
// cache. If the file is executable, it first waits for writers to close (see
// waitForExecutableReady). Callers must only expose fp to consumers after this
// succeeds.
func (ff *BatchFileFetcher) publishDownloadedFile(ctx context.Context, fp *FilePointer) error {
	if fp.FileNode.GetIsExecutable() {
		if err := waitForExecutableReady(ctx, fp.FullPath); err != nil {
			return err
		}
	}

	fileCache := ff.env.GetFileCache()
	if fileCache != nil {
		if err := fileCache.AddFile(ff.ctx, fp.FileNode, fp.FullPath); err != nil {
			log.Warningf("Error adding file to filecache: %s", err)
		}
	}
	return nil
}

// bytestreamReadToFilesystem streams a blob to the filesystem locations
// listed in fps. The blob is fetched once and linked into the remaining
// locations.
// The blob is optionally added to the file cache, if the file cache
// is enabled.
func (ff *BatchFileFetcher) bytestreamReadToFilesystem(ctx context.Context, bsClient bspb.ByteStreamClient, dedupeKey downloadDedupeKey, fps []*FilePointer, opts *DownloadTreeOpts) error {
	fp, _, err := DownloadDeduper.Do(ctx, dedupeKey, func(ctx context.Context) (*FilePointer, error) {
		// Only the deduped call takes a slot, since waiting tasks do no I/O.
		release, err := inputDownloadLimit.acquire(ctx, 1)
		if err != nil {
			return nil, err
		}
		defer release()
		fp0 := fps[0]

		var mode os.FileMode = 0644
		if fp0.FileNode.IsExecutable {
			mode = 0755
		}
		if err := ff.downloadBlobToFile(ctx, bsClient, fp0.FileNode, fp0.FullPath, mode); err != nil {
			return nil, err
		}
		if err := ff.publishDownloadedFile(ctx, fp0); err != nil {
			return nil, err
		}

		return fp0, nil
	})
	if err != nil {
		return err
	}

	// Depending on whether or not this bytestream request was deduped, fp
	// will either be == fps[0], or a different fp from a concurrent request
	// made by the same user.
	// Check for that case, to avoid copying a file over itself, and copy fp
	// to all of the destination fps.
	for _, dest := range fps {
		if fp == dest {
			continue
		}
		if err := copyFile(fp, dest, opts); err != nil {
			return err
		}
	}

	ff.completeRemoteFetch(dedupeKey.fetchKey, fps)

	return nil
}

// bytestreamReadToFilecache streams a blob directly into the filecache.
func (ff *BatchFileFetcher) bytestreamReadToFilecache(ctx context.Context, bsClient bspb.ByteStreamClient, dedupeKey downloadDedupeKey, fps []*FilePointer) error {
	_, _, err := DownloadDeduper.Do(ctx, dedupeKey, func(ctx context.Context) (*FilePointer, error) {
		release, err := inputDownloadLimit.acquire(ctx, 1)
		if err != nil {
			return nil, err
		}
		defer release()
		fp0 := fps[0]

		w, err := ff.env.GetFileCache().Writer(ctx, fp0.FileNode, ff.digestFunction)
		if err != nil {
			return nil, status.WrapError(err, "could not create filecache writer")
		}

		if err := ff.bytestreamReadToWriter(ctx, bsClient, fp0.FileNode, w); err != nil {
			return nil, err
		}

		return fp0, nil
	})
	if err != nil {
		return err
	}

	ff.completeRemoteFetch(dedupeKey.fetchKey, fps)

	return nil
}

// Fetch blocks until the specified input has been fetched.
// TODO(vadim): prioritize fetches referenced through this call since this is
// a signal that this input is immediately needed.
func (ff *BatchFileFetcher) Fetch(ctx context.Context, node *repb.FileNode) error {
	key := newFetchKey(node.GetDigest(), node.GetIsExecutable())

	ff.mu.Lock()
	// Check if the fetch has already completed.
	if _, ok := ff.remainingFetches[key]; !ok {
		ff.mu.Unlock()
		return nil
	}

	done := make(chan struct{}, 1)
	ff.fetchWaiters[key] = append(ff.fetchWaiters[key], done)
	ff.mu.Unlock()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ff.failed:
		return ff.fetchErr
	case <-done:
		return nil
	}
}

func IsValidName(name string) bool {
	// filepath.Separator is checked too because it differs from '/' on
	// Windows.
	return name != "" && name != "." && name != ".." && !strings.ContainsRune(name, '/') && (filepath.Separator == '/' || !strings.ContainsRune(name, filepath.Separator))
}

// ValidateTreeNames checks that every entry name in the tree under root is a
// single path component, and that each directory's names are unique, as the
// REAPI spec requires. The tree fetcher builds paths from these names, so a
// name like ".." or two entries with the same name could otherwise make it
// write outside its root directory. dirMap holds the tree's directories, as
// returned by DirMapFromTree.
//
// If caseInsensitive is true, paths that differ only in case are the same path
// on disk. Directories at such paths are allowed, since creating them just
// merges their contents into one directory. But a file or symlink can't share
// its path with any other entry.
func ValidateTreeNames(root *repb.Directory, dirMap map[digest.Key]*repb.Directory, digestFunction repb.DigestFunction_Value, caseInsensitive bool) error {
	type treePath struct {
		// path is the entry's path as the tree spells it.
		path  string
		isDir bool
	}
	// Entries by path, as the filesystem compares paths.
	paths := map[string]treePath{}
	// add records the entry with the given name in the directory at
	// parentPath, and returns the entry's path and key in paths. parentKey is
	// the directory's own key in paths, or "" for the root directory. We build
	// each key by appending "/" and the entry's name to its parent's key,
	// lowercasing the name if the filesystem is case-insensitive.
	add := func(parentPath, parentKey, name string, isDir bool) (string, string, error) {
		if !IsValidName(name) {
			return "", "", status.InvalidArgumentErrorf("input tree directory %q has entry name %q, which isn't a single path component", parentPath, name)
		}
		p := path.Join(parentPath, name)
		key := parentKey + "/" + fspath.NewKey(name, caseInsensitive).NormalizedString()
		prev, ok := paths[key]
		if !ok {
			paths[key] = treePath{path: p, isDir: isDir}
		} else if prev.path == p {
			return "", "", status.InvalidArgumentErrorf("input tree has more than one entry at path %q", p)
		} else if !prev.isDir || !isDir {
			return "", "", status.InvalidArgumentErrorf("input tree paths %q and %q refer to the same file, because the filesystem is case-insensitive", prev.path, p)
		}
		return p, key, nil
	}
	var walk func(dir *repb.Directory, dirPath, dirKey string) error
	walk = func(dir *repb.Directory, dirPath, dirKey string) error {
		for _, f := range dir.GetFiles() {
			if _, _, err := add(dirPath, dirKey, f.GetName(), false); err != nil {
				return err
			}
		}
		for _, s := range dir.GetSymlinks() {
			if _, _, err := add(dirPath, dirKey, s.GetName(), false); err != nil {
				return err
			}
		}
		for _, d := range dir.GetDirectories() {
			childPath, childKey, err := add(dirPath, dirKey, d.GetName(), true)
			if err != nil {
				return err
			}
			if digest.IsEmptyHash(d.GetDigest(), digestFunction) && d.GetDigest().GetSizeBytes() == 0 {
				continue
			}
			child, ok := dirMap[digest.NewKey(d.GetDigest())]
			if !ok {
				return digest.MissingDigestError(d.GetDigest())
			}
			if err := walk(child, childPath, childKey); err != nil {
				return err
			}
		}
		return nil
	}
	return walk(root, ".", "")
}

func DirMapFromTree(tree *repb.Tree, digestFunction repb.DigestFunction_Value) (rootDigest *repb.Digest, dirMap map[digest.Key]*repb.Directory, err error) {
	dirMap = make(map[digest.Key]*repb.Directory, 1+len(tree.Children))

	rootDigest, err = digest.ComputeForMessage(tree.Root, digestFunction)
	if err != nil {
		return nil, nil, err
	}
	dirMap[digest.NewKey(rootDigest)] = tree.Root

	for _, child := range tree.Children {
		d, err := digest.ComputeForMessage(child, digestFunction)
		if err != nil {
			return nil, nil, err
		}
		dirMap[digest.NewKey(d)] = child
	}

	return rootDigest, dirMap, nil
}

// To be used when a symlink exists and an Exists error has been returned, but
// the caller wants to ensure the *correct* file has been linked.
func checkSymlink(oldName, newName string) bool {
	pointee, err := os.Readlink(newName)
	if err != nil {
		return false
	}
	return pointee == oldName
}

type DownloadTreeOpts struct {
	// CaseInsensitive specifies whether the filesystem is case-insensitive.
	// If true, the paths will be normalized to lowercase.
	CaseInsensitive bool
	// KnownInputs maps workspace-relative input paths to file nodes retained
	// from previous tasks. When TrackTransfers is enabled, paths also present
	// in the current tree are returned in InputsState.Exist so cleanup can
	// preserve them.
	//
	// When RootDir is set, unchanged known inputs are reused without downloading.
	// When RootDir is empty, cache availability is checked independently since
	// evicting cached contents does not remove the corresponding VFS entry.
	KnownInputs map[fspath.Key]*repb.FileNode
	// RootDir specifies the destination directory for the downloaded tree.
	// The directory must already exist.
	// If not specified, tree digests will be downloaded directly into the filecache.
	RootDir string
	// TrackTransfers specifies whether to record the full set of files downloaded
	// and return them in TransferInfo.Transfers.
	TrackTransfers bool
	// ChunkedInputFiles enables SplitBlob-based input downloads for large files.
	ChunkedInputFiles bool
	// RecordInputFetchMetadata controls whether to record which inputs were
	// fetched from remote CAS while materializing the tree.
	RecordInputFetchMetadata bool
}

type inputTreeRequest interface {
	Do() error
}

type mkdirRequest struct {
	path string
	perm os.FileMode
	// created is set by Do if it created the directory, which means that the
	// directory is empty.
	created bool
}

func (mr *mkdirRequest) Do() error {
	// Directories are created in tree traversal order, so the parent directory
	// should always exist.
	err := os.Mkdir(mr.path, mr.perm)
	if err == nil {
		mr.created = true
		return nil
	}
	if !os.IsExist(err) {
		return err
	}
	info, err := os.Lstat(mr.path)
	if err != nil {
		return err
	}
	if info.IsDir() {
		return nil
	}
	// For regular files existing at the directory path, return an error and
	// let the caller handle it, since the caller may need to update its
	// KnownInputs.
	if info.Mode().IsRegular() {
		return &os.PathError{Op: "mkdir", Path: mr.path, Err: syscall.ENOTDIR}
	}
	// Replace any other entry type (such as a symlink left over from a
	// previous action) with a new directory.
	if err := os.Remove(mr.path); err != nil {
		return err
	}
	if err := os.Mkdir(mr.path, mr.perm); err != nil {
		return err
	}
	mr.created = true
	return nil
}

type symlinkRequest struct {
	oldname string
	newname string
}

func (slr *symlinkRequest) Do() error {
	oldname := slr.oldname
	if oldname == "" {
		// Bazel can encode target_path = "." as an empty REAPI SymlinkNode
		// target. Linux rejects empty symlink targets.
		oldname = "."
	}
	err := os.Symlink(oldname, slr.newname)
	if err == nil {
		return nil
	}
	if !os.IsExist(err) {
		return err
	}
	if checkSymlink(oldname, slr.newname) {
		return nil
	}
	// Attempt to blow away the existing
	// file(s) at that location and re-link.
	if err := os.RemoveAll(slr.newname); err != nil {
		return err
	}
	// Now that the symlink has been removed
	// try one more time to link it.
	if err := os.Symlink(oldname, slr.newname); err != nil {
		return err
	}
	return nil
}

type linkFromFileCacheRequest struct {
	ctx          context.Context
	fileCache    interfaces.FileCache
	filePointers []*FilePointer
	opts         *DownloadTreeOpts
}

func (lffcr *linkFromFileCacheRequest) Do() error {
	numFilesLinked := 0
	for _, fp := range lffcr.filePointers {
		if lffcr.fileCache != nil {
			linked, err := linkFileFromFileCache(lffcr.ctx, fp, lffcr.fileCache, lffcr.opts)
			if err != nil {
				return err
			}
			if !linked {
				break
			}
			numFilesLinked++
		}
	}
	// If we successfully linked all files from the file cache, no need to
	// download this digest. Note: We may not successfully link all files
	// if the digest expires from the cache while the above loop is in progress.
	if numFilesLinked == len(lffcr.filePointers) {
		return nil
	}
	return status.NotFoundErrorf("could not link all file pointers")
}

type taskRequest struct {
	ctx    context.Context
	req    inputTreeRequest
	respCh chan error
}

func (tr *taskRequest) Do() {
	select {
	case <-tr.ctx.Done():
		tr.respCh <- tr.ctx.Err()
	default:
		select {
		case tr.respCh <- tr.req.Do():
		case <-tr.ctx.Done():
			tr.respCh <- tr.ctx.Err()
		}
	}
}

// inputTreeWrangler is a shared worker pool for performing input tree structure
// operations (mkdir, symlink, filecache link, etc) with the ability to apply
// a total limit on concurrent operations across all active actions to prevent
// performing too many operations on filesystems that don't do well beyond
// a certain level of concurrency.
type inputTreeWrangler struct {
	env     environment.Env
	limiter *semaphore.Weighted

	mkdirAllLatencyUsec          prometheus.Observer
	symlinkLatencyUsec           prometheus.Observer
	linkFromFileCacheLatencyUsec prometheus.Observer
}

func newInputTreeWrangler(env environment.Env) *inputTreeWrangler {
	w := &inputTreeWrangler{
		env:                          env,
		mkdirAllLatencyUsec:          metrics.InputTreeSetupOpLatencyUsec.With(prometheus.Labels{metrics.OpLabel: "mkdirall"}),
		symlinkLatencyUsec:           metrics.InputTreeSetupOpLatencyUsec.With(prometheus.Labels{metrics.OpLabel: "symlink"}),
		linkFromFileCacheLatencyUsec: metrics.InputTreeSetupOpLatencyUsec.With(prometheus.Labels{metrics.OpLabel: "link_from_file_cache"}),
	}
	if *inputTreeSetupParallelism > 0 {
		w.limiter = semaphore.NewWeighted(int64(*inputTreeSetupParallelism))
	}
	return w
}

func (w *inputTreeWrangler) scheduleRequest(ctx context.Context, req inputTreeRequest) error {
	if w.limiter != nil {
		if err := w.limiter.Acquire(ctx, 1); err != nil {
			return err
		}
		defer w.limiter.Release(1)
	}
	return req.Do()
}

// Mkdir makes sure that there is a directory at path, and returns whether
// it created the directory. Mkdir replaces any existing entry at path (such
// as a symlink left over from a previous action), unless the entry is a
// regular file. For a regular file, Mkdir returns an error and lets the
// caller handle it, since the caller may need to update its KnownInputs.
func (w *inputTreeWrangler) Mkdir(ctx context.Context, path string, perm os.FileMode) (created bool, err error) {
	start := time.Now()
	req := &mkdirRequest{path: path, perm: perm}
	if err := w.scheduleRequest(ctx, req); err != nil {
		return false, err
	}
	w.mkdirAllLatencyUsec.Observe(float64(time.Since(start).Microseconds()))
	return req.created, nil
}

func (w *inputTreeWrangler) Symlink(ctx context.Context, oldname string, newname string) error {
	start := time.Now()
	err := w.scheduleRequest(ctx, &symlinkRequest{oldname: oldname, newname: newname})
	if err != nil {
		return err
	}
	w.symlinkLatencyUsec.Observe(float64(time.Since(start).Microseconds()))
	return nil
}

func (w *inputTreeWrangler) LinkFromFileCache(ctx context.Context, filePointers []*FilePointer, opts *DownloadTreeOpts) error {
	start := time.Now()
	err := w.scheduleRequest(ctx, &linkFromFileCacheRequest{ctx: ctx, fileCache: w.env.GetFileCache(), filePointers: filePointers, opts: opts})
	if err != nil {
		return err
	}
	w.linkFromFileCacheLatencyUsec.Observe(float64(time.Since(start).Microseconds()))
	return nil
}

func getInputTreeWrangler(env environment.Env) *inputTreeWrangler {
	initInputTreeWrangler.Do(func() {
		inputTreeWranglerInstance = newInputTreeWrangler(env)
	})
	w := *inputTreeWranglerInstance
	w.env = env
	return &w
}

type TreeFetcher struct {
	ctx            context.Context
	env            environment.Env
	tree           *repb.Tree
	instanceName   string
	digestFunction repb.DigestFunction_Value
	opts           *DownloadTreeOpts

	filesToFetch map[fetchKey][]*FilePointer

	ff             *BatchFileFetcher
	txInfo         *TransferInfo
	fetchStartTime time.Time
	done           chan error
}

func DownloadTree(ctx context.Context, env environment.Env, instanceName string, digestFunction repb.DigestFunction_Value, tree *repb.Tree, opts *DownloadTreeOpts) (*TransferInfo, error) {
	tf, err := NewTreeFetcher(ctx, env, instanceName, digestFunction, tree, opts)
	if err != nil {
		return nil, err
	}
	if _, err := tf.Start(); err != nil {
		return nil, err
	}
	return tf.Wait()
}

type InputsState struct {
	// NeedFetching tracks the input files that need to be fetched, keyed by
	// their workspace-relative paths.
	NeedFetching map[string]*repb.FileNode
	// Exist tracks the files that already exist, keyed by their
	// workspace-relative paths.
	Exist map[fspath.Key]*repb.FileNode
}

func NewTreeFetcher(ctx context.Context, env environment.Env, instanceName string, digestFunction repb.DigestFunction_Value, tree *repb.Tree, opts *DownloadTreeOpts) (*TreeFetcher, error) {
	return &TreeFetcher{
		ctx:            ctx,
		env:            env,
		tree:           tree,
		instanceName:   instanceName,
		digestFunction: digestFunction,
		opts:           opts,

		txInfo: &TransferInfo{},

		done: make(chan error, 1),
	}, nil
}

// Starts begins fetching the tree asynchronously.
func (f *TreeFetcher) Start() (*InputsState, error) {
	ctx := f.ctx
	treeWrangler := getInputTreeWrangler(f.env)

	f.fetchStartTime = time.Now()

	rootDirectoryDigest, dirMap, err := DirMapFromTree(f.tree, f.digestFunction)
	if err != nil {
		return nil, err
	}
	if err := ValidateTreeNames(f.tree.GetRoot(), dirMap, f.digestFunction, f.opts.CaseInsensitive); err != nil {
		return nil, err
	}

	var needFetching map[string]*repb.FileNode
	var exist map[fspath.Key]*repb.FileNode
	trackTransfersFn := func(relPath string, node *repb.FileNode) {}
	trackExistsFn := func(relPath string, node *repb.FileNode) {}
	if f.opts.TrackTransfers {
		needFetching = map[string]*repb.FileNode{}
		exist = map[fspath.Key]*repb.FileNode{}
		trackTransfersFn = func(relPath string, node *repb.FileNode) {
			needFetching[relPath] = node
		}
		trackExistsFn = func(relPath string, node *repb.FileNode) {
			exist[fspath.NewKey(relPath, f.opts.CaseInsensitive)] = node
		}
	}

	onlyDownloadToFileCache := f.opts.RootDir == ""
	dirPerms := fs.FileMode(0777)
	f.filesToFetch = make(map[fetchKey][]*FilePointer, 0)
	nextBitsetIndex := uint32(0)
	// fetchDirFn sets up the entries of dir in parentDir. parentCreated is
	// true if Start just created parentDir, which means that parentDir is
	// still empty. In that case, every file in dir has to be fetched,
	// including known inputs, and there are no existing entries to remove
	// first.
	var fetchDirFn func(dir *repb.Directory, parentDir string, parentCreated bool) error
	fetchDirFn = func(dir *repb.Directory, parentDir string, parentCreated bool) error {
		// NOTE: the traversal order here is load-bearing. We assign bitmap
		// indexes in a deterministic way - files first, then directories
		// recursively. Note that files and directories are required by the spec
		// to be sorted lexicographically.
		for _, fileNode := range dir.GetFiles() {
			err := func(node *repb.FileNode, location string) error {
				d := node.GetDigest()
				fullPath := filepath.Join(location, node.Name)
				relPath := trimPathPrefix(fullPath, f.opts.RootDir)
				bitsetIndex := uint32(0)
				if f.opts.RecordInputFetchMetadata {
					bitsetIndex = nextBitsetIndex
					nextBitsetIndex++
				}

				pathKey := fspath.NewKey(relPath, f.opts.CaseInsensitive)
				knownNode, ok := f.opts.KnownInputs[pathKey]
				if ok {
					trackExistsFn(relPath, node)
				}
				// To avoid downloading inputs again when reusing a workspace,
				// the caller supplies KnownInputs, a map of input paths and
				// file metadata retained from previous tasks. If the file
				// exists from a previous task and its contents haven't changed,
				// we can skip downloading it.
				//
				// Edge case: for VFS prefetch, the file contents live in the
				// file cache, which can evict them without removing the VFS
				// entry. An unchanged known input therefore does not guarantee
				// that the contents are available. Let prefetch check the file
				// cache to decide whether another download is needed.
				//
				// Another edge case: if parentCreated is true, a previous task
				// deleted the directory or replaced it with a symlink, so known
				// inputs in it are gone.
				if ok && nodesEqual(node, knownNode) && !onlyDownloadToFileCache && !parentCreated {
					return nil
				}
				// The fetcher replaces existing files only at known input paths,
				// so first remove the entry at the path, such as a file or
				// symlink that a previous task left behind. For a directory
				// that isn't empty, return an error and let the caller handle
				// it, since the caller may need to update its KnownInputs.
				//
				// TODO: nonempty directories should instead be removed, and all
				// of the caller's KnownInputs should be updated.
				if !onlyDownloadToFileCache && !parentCreated {
					if err := os.Remove(fullPath); err != nil && !os.IsNotExist(err) {
						return err
					}
				}
				dk := newFetchKey(d, node.IsExecutable)
				f.filesToFetch[dk] = append(f.filesToFetch[dk], &FilePointer{
					FileNode:     node,
					FullPath:     fullPath,
					RelativePath: relPath,
					BitsetIndex:  bitsetIndex,
				})
				trackTransfersFn(relPath, node)
				return nil
			}(fileNode, parentDir)
			if err != nil {
				return err
			}
		}
		for _, child := range dir.GetDirectories() {
			newRoot := filepath.Join(parentDir, child.GetName())
			childCreated := false
			if !onlyDownloadToFileCache {
				var err error
				childCreated, err = treeWrangler.Mkdir(ctx, newRoot, dirPerms)
				if err != nil {
					return err
				}
			}
			if digest.IsEmptyHash(child.GetDigest(), f.digestFunction) && child.GetDigest().GetSizeBytes() == 0 {
				continue
			}
			childDir, ok := dirMap[digest.NewKey(child.GetDigest())]
			if !ok {
				if child.GetDigest() == nil {
					log.CtxInfof(ctx, "Directory child digest is nil (parentDir=%q, childName=%q)", parentDir, child.GetName())
				}
				return digest.MissingDigestError(child.GetDigest())
			}
			if err := fetchDirFn(childDir, newRoot, childCreated); err != nil {
				return err
			}
		}
		if !onlyDownloadToFileCache {
			for _, symlinkNode := range dir.GetSymlinks() {
				nodeAbsPath := filepath.Join(parentDir, symlinkNode.GetName())
				if err := treeWrangler.Symlink(ctx, symlinkNode.GetTarget(), nodeAbsPath); err != nil {
					return err
				}
			}
		}
		return nil
	}
	// Create the directory structure and track files to download.
	if err := fetchDirFn(dirMap[digest.NewKey(rootDirectoryDigest)], f.opts.RootDir, false /*=parentCreated*/); err != nil {
		return nil, err
	}

	ff, err := newBatchFileFetcher(ctx, f.env, f.instanceName, f.digestFunction, f.filesToFetch, f.opts)
	if err != nil {
		return nil, err
	}
	f.ff = ff

	go func() {
		// Download any files into the directory structure.
		f.done <- f.ff.FetchFiles(f.opts)
		close(f.done)
	}()

	return &InputsState{NeedFetching: needFetching, Exist: exist}, nil
}

// Wait blocks until all transfers are complete.
// TODO(vadim): add method to cancel pending fetches
func (f *TreeFetcher) Wait() (*TransferInfo, error) {
	var err error
	select {
	case err = <-f.done:
	case <-f.ctx.Done():
		err = f.ctx.Err()
	}

	// Update the stats even if an error is returned.
	stats := f.ff.GetStats()
	f.txInfo.BytesTransferred = stats.GetFileDownloadSizeBytes()
	f.txInfo.FileCount = stats.GetFileDownloadCount()
	f.txInfo.LinkCount = stats.GetLocalCacheHits()
	f.txInfo.LinkDuration = stats.GetLocalCacheLinkDuration().AsDuration()
	f.txInfo.TransferDuration = time.Since(f.fetchStartTime)
	if f.opts.RecordInputFetchMetadata {
		bitmap, bitmapErr := f.ff.downloadedFileIndicesBitmap()
		if bitmapErr != nil && err == nil {
			err = status.WrapError(bitmapErr, "marshal input download bitmap")
		}
		f.txInfo.InputFetchMetadata = &espb.InputFetchMetadata{
			DownloadedFileIndicesBitmap: bitmap,
		}
	}
	return f.txInfo, err
}

// Fetch blocks until the specified node has been fetched.
func (f *TreeFetcher) Fetch(ctx context.Context, node *repb.FileNode) error {
	return f.ff.Fetch(ctx, node)
}

func nodesEqual(a *repb.FileNode, b *repb.FileNode) bool {
	return a.GetName() == b.GetName() &&
		a.GetDigest().GetHash() == b.GetDigest().GetHash() &&
		a.GetDigest().GetSizeBytes() == b.GetDigest().GetSizeBytes() &&
		a.GetIsExecutable() == b.GetIsExecutable()
}

// InputFetcher ensures that an input file is available in the local file cache.
type InputFetcher interface {
	Fetch(ctx context.Context, node *repb.FileNode) error
}

// casFetcher is an InputFetcher that downloads each file from the CAS when
// Fetch is called for it, unless the file cache already has the file.
type casFetcher struct {
	env                environment.Env
	remoteInstanceName string
	digestFunction     repb.DigestFunction_Value

	mu                sync.Mutex
	fetchStart        time.Time
	fetchesInProgress int

	downloadCount     int
	downloadDuration  time.Duration
	downloadSizeBytes int64
}

func newCASFetcher(env environment.Env, remoteInstanceName string, digestFunction repb.DigestFunction_Value) *casFetcher {
	return &casFetcher{
		env:                env,
		remoteInstanceName: remoteInstanceName,
		digestFunction:     digestFunction,
	}
}

func (cf *casFetcher) downloadToFileCache(ctx context.Context, node *repb.FileNode) error {
	bsClient := cf.env.GetByteStreamClient()
	rn := digest.NewCASResourceName(node.GetDigest(), cf.remoteInstanceName, cf.digestFunction)
	rn.SetCompressor(repb.Compressor_ZSTD)
	w, err := cf.env.GetFileCache().Writer(ctx, node, cf.digestFunction)
	if err != nil {
		return err
	}
	defer w.Close()

	if err := cachetools.GetBlob(ctx, bsClient, rn, w); err != nil {
		return err
	}

	if err := w.Commit(); err != nil {
		return err
	}

	return nil
}

func (cf *casFetcher) dedupeDownloadToFileCache(ctx context.Context, node *repb.FileNode) error {
	cf.mu.Lock()
	cf.fetchesInProgress++
	// Don't include concurrent downloads in total fetch time.
	// The final download duration will reflect the amount of wall time the
	// action was blocked on CAS fetches.
	if cf.fetchesInProgress == 1 {
		cf.fetchStart = time.Now()
	}
	cf.mu.Unlock()

	defer func() {
		cf.mu.Lock()
		cf.fetchesInProgress--
		if cf.fetchesInProgress == 0 {
			cf.downloadDuration += time.Since(cf.fetchStart)
		}
		cf.mu.Unlock()
	}()

	dedupeKey := groupIDStringFromContext(ctx) + "-" + node.GetDigest().GetHash()
	_, _, err := casFetchDeduper.Do(ctx, dedupeKey, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, cf.downloadToFileCache(ctx, node)
	})
	return err
}

func (cf *casFetcher) Fetch(ctx context.Context, node *repb.FileNode) error {
	if cf.env.GetFileCache().ContainsFile(ctx, node) {
		return nil
	}

	if err := cf.dedupeDownloadToFileCache(ctx, node); err != nil {
		return err
	}

	cf.mu.Lock()
	// N.B. in case of deduping, the download will be counted in the stats of
	// all deduped actions.
	cf.downloadCount++
	cf.downloadSizeBytes += node.GetDigest().GetSizeBytes()
	cf.mu.Unlock()
	return nil
}

func (cf *casFetcher) UpdateIOStats(stats *repb.VfsStats) {
	cf.mu.Lock()
	defer cf.mu.Unlock()
	stats.FileDownloadSizeBytes += cf.downloadSizeBytes
	stats.FileDownloadCount += int64(cf.downloadCount)
	stats.FileDownloadDurationUsec += cf.downloadDuration.Microseconds()
}

// InputFileOpener opens the input files of a task from the file cache, and
// downloads each file first if the file cache doesn't have it yet. Workspaces
// that don't download every input before the task starts use it to serve the
// files that the task reads.
type InputFileOpener struct {
	env environment.Env
	// prefetcher downloads the inputs in the background if the workspace
	// prefetches them. Otherwise it's the same as casFetcher.
	prefetcher InputFetcher
	casFetcher *casFetcher

	mu        sync.Mutex
	taskError error
}

// NewInputFileOpener returns an InputFileOpener for the inputs of a task.
// prefetcher is the fetcher that downloads the inputs in the background, or
// nil if the workspace doesn't prefetch them.
func NewInputFileOpener(env environment.Env, instanceName string, digestFunction repb.DigestFunction_Value, prefetcher InputFetcher) *InputFileOpener {
	casFetcher := newCASFetcher(env, instanceName, digestFunction)
	if prefetcher == nil {
		prefetcher = casFetcher
	}
	return &InputFileOpener{
		env:        env,
		prefetcher: prefetcher,
		casFetcher: casFetcher,
	}
}

// Open opens the input file node, and downloads it first if the file cache
// doesn't have it.
func (o *InputFileOpener) Open(ctx context.Context, node *repb.FileNode) (*os.File, error) {
	if err := o.prefetcher.Fetch(ctx, node); err != nil {
		// The CAS downloader already handles retryable failures.
		if o.prefetcher == o.casFetcher {
			return nil, err
		}
	} else {
		f, err := o.env.GetFileCache().Open(ctx, node)
		if err == nil {
			return f, nil
		}
	}
	// A failed prefetcher cannot restart its downloads. Fetch directly from
	// CAS if prefetch failed or the file was evicted before it could be opened.
	if err := o.casFetcher.Fetch(ctx, node); err != nil {
		return nil, err
	}
	return o.env.GetFileCache().Open(ctx, node)
}

// OpenForTask is like Open, but for reads that the task makes. node is at
// path in the input tree. If the download fails, OpenForTask also keeps the
// error for TaskError, because the task only sees an I/O error and may still
// succeed with a wrong result.
func (o *InputFileOpener) OpenForTask(ctx context.Context, path string, node *repb.FileNode) (*os.File, error) {
	f, err := o.Open(ctx, node)
	if err == nil {
		return f, nil
	}
	if s := gstatus.FromContextError(err); s.Code() != codes.Unknown {
		err = s.Err()
	}
	err = status.WrapErrorf(gstatus.Convert(err).Err(), "download input %q", path)
	o.mu.Lock()
	if o.taskError == nil {
		o.taskError = err
	}
	o.mu.Unlock()
	// TODO: Cancel action execution here to avoid work whose result will
	// be discarded because of this error. Keep the original download error
	// as the action failure so cancellation does not hide its cause.
	log.CtxWarningf(ctx, "Could not fetch input %q from CAS: %s", path, err)
	return nil, err
}

// TaskError returns the first download error from OpenForTask, or nil if no
// download failed after retries.
func (o *InputFileOpener) TaskError() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.taskError
}

// UpdateIOStats adds the downloads made for the task to stats.
func (o *InputFileOpener) UpdateIOStats(stats *repb.VfsStats) {
	if statsProvider, ok := o.prefetcher.(interface{ UpdateIOStats(*repb.VfsStats) }); ok {
		statsProvider.UpdateIOStats(stats)
	}
	if o.prefetcher != o.casFetcher {
		o.casFetcher.UpdateIOStats(stats)
	}
}
