package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ci_runner_env"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/workflow/config"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testgit"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testshell"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsBazelCommandToken(t *testing.T) {
	for _, baseName := range []string{
		bazelBinaryName,
		bazeliskBinaryName,
		bbBinaryName,
	} {
		require.True(t, isBazelCommandToken(baseName))
		require.True(t, isBazelCommandToken(baseName+platform.ExecutableSuffix))
	}
	require.Equal(t, platform.ExecutableSuffix == ".exe", isBazelCommandToken("bazel.exe"))
	require.False(t, isBazelCommandToken("bazelisk-custom"))
}

func TestStartsWithBazelCommand(t *testing.T) {
	for _, cmd := range []string{
		"bazel build //...",
		"bazelisk-custom build //...",
		"bb.exe test //...",
	} {
		require.True(t, startsWithBazelCommand(cmd))
	}
	require.False(t, startsWithBazelCommand("build //..."))
}

func TestBazelChildProcessResult_StartError(t *testing.T) {
	err := bazelChildProcessResult(errors.New("executable not found"))
	require.ErrorContains(t, err, "failed to start Bazel")
	var result *actionResult
	require.False(t, errors.As(err, &result))
}

func TestParseRunScript_TrailingNewline(t *testing.T) {
	wsRoot := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(wsRoot, "MODULE.bazel"), nil, 0644))
	bin := filepath.Join(wsRoot, "bin/tool")
	script := "#!/bin/bash\ncd " + bin + ".runfiles/_main && \\\n  exec env \\\n  " + bin + ` "$@"`

	for _, suffix := range []string{"", "\n"} {
		scriptPath := filepath.Join(t.TempDir(), "run.sh")
		require.NoError(t, os.WriteFile(scriptPath, []byte(script+suffix), 0755))
		parsed, err := parseRunScript(scriptPath)
		require.NoError(t, err)
		assert.Equal(t, bin, parsed.bin)
	}
}

func TestCollectRunfiles_RelativeDirectorySymlink(t *testing.T) {
	rootDir := t.TempDir()
	targetDir := filepath.Join(rootDir, "target")
	assert.NoError(t, os.Mkdir(targetDir, 0755))

	runfilesDir := filepath.Join(rootDir, "binary.runfiles")
	assert.NoError(t, os.Mkdir(runfilesDir, 0755))
	linkPath := filepath.Join(runfilesDir, "relative-directory")
	linkTarget, err := filepath.Rel(filepath.Dir(linkPath), targetDir)
	assert.NoError(t, err)
	assert.NoError(t, os.Symlink(linkTarget, linkPath))

	files, dirs, err := collectRunfiles(runfilesDir)
	assert.NoError(t, err)
	assert.Empty(t, files)
	resolvedTargetDir, err := filepath.EvalSymlinks(targetDir)
	assert.NoError(t, err)
	assert.Equal(t, map[string]string{linkPath: resolvedTargetDir}, dirs)
}

func TestCollectRunfiles_ExecutableMetadata(t *testing.T) {
	runfilesDir := t.TempDir()
	executablePath := filepath.Join(runfilesDir, "executable")
	require.NoError(t, os.WriteFile(executablePath, []byte("executable"), 0644))
	require.NoError(t, os.Chmod(executablePath, 0755))
	nonExecutablePath := filepath.Join(runfilesDir, "non-executable")
	require.NoError(t, os.WriteFile(nonExecutablePath, []byte("non-executable"), 0644))

	files, _, err := collectRunfiles(runfilesDir)
	require.NoError(t, err)

	executableByPath := make(map[string]bool, len(files))
	for _, runfile := range files {
		executableByPath[runfile.logicalPath] = runfile.isExecutable
	}
	assert.Equal(t, map[string]bool{
		executablePath:    true,
		nonExecutablePath: false,
	}, executableByPath)
}

func TestCollectRunfiles_ResolvesFileSymlinks(t *testing.T) {
	rootDir := t.TempDir()
	targetPath := filepath.Join(rootDir, "target")
	require.NoError(t, os.WriteFile(targetPath, []byte("contents"), 0755))

	runfilesDir := filepath.Join(rootDir, "binary.runfiles")
	require.NoError(t, os.Mkdir(runfilesDir, 0755))
	firstLink := filepath.Join(runfilesDir, "first")
	secondLink := filepath.Join(runfilesDir, "second")
	require.NoError(t, os.Symlink(targetPath, firstLink))
	require.NoError(t, os.Symlink(targetPath, secondLink))

	files, dirs, err := collectRunfiles(runfilesDir)
	require.NoError(t, err)
	require.Empty(t, dirs)
	// Output should still contain two entries, one for each symlink,
	// even though the physical path is the same.
	require.Len(t, files, 2)

	filesByPath := make(map[string]*runfile, len(files))
	for _, f := range files {
		filesByPath[f.logicalPath] = f
	}
	resolvedTargetPath, err := filepath.EvalSymlinks(targetPath)
	require.NoError(t, err)
	for _, logicalPath := range []string{firstLink, secondLink} {
		f := filesByPath[logicalPath]
		require.NotNil(t, f)
		require.Equal(t, resolvedTargetPath, f.physicalPath)
		require.True(t, f.isExecutable)
		require.NotNil(t, f.digest)
	}
	require.Equal(t, filesByPath[firstLink].digest, filesByPath[secondLink].digest)
}

type stallingReadCloser struct {
	ctx context.Context
	io.ReadCloser
	started bool
}

func (r *stallingReadCloser) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if !r.started {
		r.started = true
		return r.ReadCloser.Read(p[:1])
	}
	<-r.ctx.Done()
	return 0, r.ctx.Err()
}

func newGitMaintenanceTestWorkspace(t *testing.T) (*workspace, string) {
	t.Helper()
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("HOME", t.TempDir()) // Older Git does not honor GIT_CONFIG_GLOBAL.
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	rootDir := t.TempDir()
	repoDir := filepath.Join(rootDir, repoDirName)
	require.NoError(t, os.Mkdir(repoDir, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("first"), 0644))
	testgit.Init(t, repoDir)
	t.Chdir(repoDir)

	// Two reachable packs exceed the test's auto-GC pack-count threshold.
	testshell.Run(t, repoDir, "git config gc.auto 0 && git config gc.autoPackLimit 1 && git repack -d")
	testgit.CommitFiles(t, repoDir, map[string]string{"README.md": "second"})
	testshell.Run(t, repoDir, "git repack -d && git config gc.autoDetach false")
	requireGitPackCount(t, repoDir, 2)

	invocationLog := newInvocationLog(nil)
	invocationLog.writer = io.Discard
	return &workspace{rootDir: rootDir, log: &buildEventReporter{log: invocationLog}}, repoDir
}

func requireGitPackCount(t *testing.T, repoDir string, want int) {
	t.Helper()
	packs, err := filepath.Glob(filepath.Join(repoDir, ".git", "objects", "pack", "*.pack"))
	require.NoError(t, err)
	require.Len(t, packs, want)
}

func TestPrepareRunnerForNextInvocationRejectsInvalidBazelStartupOptions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Bazel lock probe fixture uses an executable shell script")
	}
	rootDir := t.TempDir()
	repoDir := filepath.Join(rootDir, repoDirName)
	require.NoError(t, os.Mkdir(repoDir, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "MODULE.bazel"), nil, 0644))
	require.NoError(t, os.Mkdir(filepath.Join(rootDir, outputBaseDirName), 0755))
	t.Chdir(repoDir)

	flags.Set(t, "serialized_action", base64.StdEncoding.EncodeToString([]byte("name: test")))
	flags.Set(t, "skip_auto_checkout", false)
	bazelPath := filepath.Join(rootDir, "bazel")
	probe := "#!/bin/sh\n[ \"$*\" = '--noblock_for_lock info workspace' ]\n"
	require.NoError(t, os.WriteFile(bazelPath, []byte(probe), 0755))
	flags.Set(t, "bazel_command", bazelPath)
	var output bytes.Buffer
	invocationLog := newInvocationLog(nil)
	invocationLog.writer = &output
	ws := &workspace{rootDir: rootDir, log: &buildEventReporter{log: invocationLog}}

	// The probe can succeed, but it must not fall back to probing without
	// startup options when the saved options are unreadable.
	require.NoError(t, ws.checkBazelWorkspaceLock(t.Context()))
	startupOptions := filepath.Join(rootDir, lastStartupOptionsFile)
	require.NoError(t, os.WriteFile(startupOptions, []byte("[\"--bazelrc\""), 0644))

	ws.prepareRunnerForNextInvocation(t.Context(), rootDir)
	require.Contains(t, output.String(), "read Bazel startup options")
	require.FileExists(t, filepath.Join(rootDir, ".BUILDBUDDY_DO_NOT_RECYCLE"))
}

func TestGitMaintenanceRestoresAutoGC(t *testing.T) {
	ws, repoDir := newGitMaintenanceTestWorkspace(t)
	testshell.Run(t, repoDir, "git gc --auto && git config gc.autoDetach true")
	requireGitPackCount(t, repoDir, 2)

	require.NoError(t, ws.runGitMaintenance(t.Context()))
	requireGitPackCount(t, repoDir, 1)
	require.Equal(t, "0", strings.TrimSpace(testshell.Run(t, repoDir, "git config --local gc.auto")))
	require.Equal(t, "true", strings.TrimSpace(testshell.Run(t, repoDir, "git config --local gc.autoDetach")))
}

func TestCleanRepoForNextInvocation_SkipsCleanOnNextSync(t *testing.T) {
	ws, repoDir := newGitMaintenanceTestWorkspace(t)
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, ".gitignore"), []byte("ignored.txt\n"), 0644))
	testshell.Run(t, repoDir, "git add .gitignore && git commit -m 'add gitignore'")
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "untracked.txt"), []byte("x"), 0644))
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "ignored.txt"), []byte("x"), 0644))

	require.NoError(t, ws.cleanRepoForNextInvocation(t.Context()))
	require.NoFileExists(t, filepath.Join(repoDir, "untracked.txt"))
	require.NoFileExists(t, filepath.Join(repoDir, "ignored.txt"))
	require.FileExists(t, filepath.Join(repoDir, cleanRepoMarkerPath()))

	// First sync consumes the marker and skips git clean; a subsequent sync
	// without another cleanup sees no marker and must clean.
	require.True(t, ws.consumeCleanRepoMarker())
	require.NoFileExists(t, filepath.Join(repoDir, cleanRepoMarkerPath()))
	require.False(t, ws.consumeCleanRepoMarker())
}

func TestCleanRepoForNextInvocation_ExcludeMismatchForcesClean(t *testing.T) {
	ws, repoDir := newGitMaintenanceTestWorkspace(t)
	require.NoError(t, os.MkdirAll(filepath.Join(repoDir, "keep"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "keep", "file.txt"), []byte("x"), 0644))
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "drop.txt"), []byte("x"), 0644))

	flags.Set(t, "git_clean_exclude", []string{"keep/", "other/"})
	require.NoError(t, ws.cleanRepoForNextInvocation(t.Context()))
	require.FileExists(t, filepath.Join(repoDir, "keep", "file.txt"))
	require.NoFileExists(t, filepath.Join(repoDir, "drop.txt"))

	// Same exclusions in a different order still match.
	flags.Set(t, "git_clean_exclude", []string{"other/", "keep/"})
	require.True(t, ws.consumeCleanRepoMarker())

	// Different exclusions force a fresh git clean on startup.
	flags.Set(t, "git_clean_exclude", []string{"keep/"})
	require.NoError(t, ws.cleanRepoForNextInvocation(t.Context()))
	flags.Set(t, "git_clean_exclude", []string{})
	require.False(t, ws.consumeCleanRepoMarker())
	require.NoFileExists(t, filepath.Join(repoDir, cleanRepoMarkerPath()))
	require.NoError(t, ws.gitClean(t.Context()))
	require.NoFileExists(t, filepath.Join(repoDir, "keep", "file.txt"))
}

func TestReclaimDiskSpace_SkipsCleanWhenNotRecycling(t *testing.T) {
	ws, repoDir := newGitMaintenanceTestWorkspace(t)
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "untracked.txt"), []byte("x"), 0644))

	require.NoError(t, ws.reclaimDiskSpace(t.Context(), false))
	require.FileExists(t, filepath.Join(repoDir, "untracked.txt"))
	require.NoFileExists(t, filepath.Join(repoDir, cleanRepoMarkerPath()))
}

func TestGitFetchRetriesSlowTransfer(t *testing.T) {
	flags.Set(t, "git_fetch_low_speed_retries", 1)
	flags.Set(t, "git_fetch_low_speed_limit", 1)
	// Git and libcurl configure the low-speed window in whole seconds, so one
	// second is the shortest interval and gives the fastest possible check.
	flags.Set(t, "git_fetch_low_speed_time", time.Second)
	for _, envVar := range []string{"GIT_HTTP_LOW_SPEED_LIMIT", "GIT_HTTP_LOW_SPEED_TIME"} {
		originalValue, wasSet := os.LookupEnv(envVar)
		require.NoError(t, os.Unsetenv(envVar))
		t.Cleanup(func() {
			if wasSet {
				require.NoError(t, os.Setenv(envVar, originalValue))
				return
			}
			require.NoError(t, os.Unsetenv(envVar))
		})
	}
	// Fetch from the proxy URL as-is. Otherwise fetch() embeds the REPO_USER
	// and REPO_TOKEN credentials in the URL if they are set, which they are
	// when this test itself runs in a BuildBuddy workflow.
	t.Setenv("USE_SYSTEM_GIT_CREDENTIALS", "1")

	// Serve a real repository over HTTP.
	remote := testgit.StartServer(t, testgit.ServerOptions{LogWriter: io.Discard})
	remote.CreateProject("test-org", "test-repo", &testgit.ProjectSettings{Public: true})
	sourceDir, wantCommitSHA := testgit.MakeTempRepo(t, map[string]string{"README.md": "test repo"})
	remote.Push("test-org", "test-repo", remote.AccessToken(), sourceDir)

	// Proxy the Git server and leave the first upload-pack response hanging
	// after its first byte until Git aborts it. Later responses pass through.
	upstreamURL, err := url.Parse(remote.RepoURL("test-org", "test-repo", ""))
	require.NoError(t, err)
	var stalledFirstFetch atomic.Bool
	proxy := httputil.NewSingleHostReverseProxy(upstreamURL)
	proxy.ModifyResponse = func(response *http.Response) error {
		if response.Request.Method == http.MethodPost && strings.HasSuffix(response.Request.URL.Path, "/git-upload-pack") && stalledFirstFetch.CompareAndSwap(false, true) {
			response.Body = &stallingReadCloser{ctx: response.Request.Context(), ReadCloser: response.Body}
		}
		return nil
	}
	proxyServer := httptest.NewServer(proxy)
	t.Cleanup(proxyServer.Close)

	checkoutDir := t.TempDir()
	originalWorkingDir, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(checkoutDir))
	t.Cleanup(func() {
		require.NoError(t, os.Chdir(originalWorkingDir))
	})
	invocationLog := newInvocationLog(nil)
	invocationLog.writer = io.Discard
	ws := &workspace{
		rootDir: checkoutDir,
		log:     &buildEventReporter{log: invocationLog},
	}
	require.NoError(t, ws.init(t.Context()))

	// The initial fetch should be aborted by Git's low-speed check. Verify the
	// runner retries it and the second real fetch retrieves the expected ref.
	err = ws.fetch(t.Context(), proxyServer.URL, []string{"refs/heads/master"}, 1)
	require.NoError(t, err)
	require.Equal(t, int64(1), ws.gitFetchRetryCount)
	fetchedCommitSHA, gitErr := git(t.Context(), io.Discard, "rev-parse", "FETCH_HEAD")
	require.Nil(t, gitErr)
	require.Equal(t, wantCommitSHA, strings.TrimSpace(fetchedCommitSHA))
}

func TestGitCheckoutRetriesSlowLazyFetch(t *testing.T) {
	flags.Set(t, "git_fetch_low_speed_retries", 1)
	flags.Set(t, "git_fetch_low_speed_limit", 1)
	// Git and libcurl configure the low-speed window in whole seconds, so one
	// second is the shortest interval and gives the fastest possible check.
	flags.Set(t, "git_fetch_low_speed_time", time.Second)
	// Fetch with blob:none so that the checkout has to lazily fetch the blobs
	// it needs from the remote.
	flags.Set(t, "git_fetch_filters", []string{"blob:none"})
	flags.Set(t, "pushed_branch", "master")
	for _, envVar := range []string{"GIT_HTTP_LOW_SPEED_LIMIT", "GIT_HTTP_LOW_SPEED_TIME"} {
		originalValue, wasSet := os.LookupEnv(envVar)
		require.NoError(t, os.Unsetenv(envVar))
		t.Cleanup(func() {
			if wasSet {
				require.NoError(t, os.Setenv(envVar, originalValue))
				return
			}
			require.NoError(t, os.Unsetenv(envVar))
		})
	}
	// Fetch from the proxy URL as-is. Otherwise fetch() embeds the REPO_USER
	// and REPO_TOKEN credentials in the URL if they are set, which they are
	// when this test itself runs in a BuildBuddy workflow.
	t.Setenv("USE_SYSTEM_GIT_CREDENTIALS", "1")

	// Serve a real repository over HTTP.
	remote := testgit.StartServer(t, testgit.ServerOptions{LogWriter: io.Discard})
	remote.CreateProject("test-org", "test-repo", &testgit.ProjectSettings{Public: true})
	sourceDir, wantCommitSHA := testgit.MakeTempRepo(t, map[string]string{"README.md": "test repo"})
	remote.Push("test-org", "test-repo", remote.AccessToken(), sourceDir)

	// Proxy the Git server. Once armed, the proxy leaves the next upload-pack
	// response hanging after its first byte until Git aborts it; all other
	// responses pass through.
	upstreamURL, err := url.Parse(remote.RepoURL("test-org", "test-repo", ""))
	require.NoError(t, err)
	var stallNextFetch atomic.Bool
	proxy := httputil.NewSingleHostReverseProxy(upstreamURL)
	proxy.ModifyResponse = func(response *http.Response) error {
		if response.Request.Method == http.MethodPost && strings.HasSuffix(response.Request.URL.Path, "/git-upload-pack") && stallNextFetch.CompareAndSwap(true, false) {
			response.Body = &stallingReadCloser{ctx: response.Request.Context(), ReadCloser: response.Body}
		}
		return nil
	}
	proxyServer := httptest.NewServer(proxy)
	t.Cleanup(proxyServer.Close)

	checkoutDir := t.TempDir()
	originalWorkingDir, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(checkoutDir))
	t.Cleanup(func() {
		require.NoError(t, os.Chdir(originalWorkingDir))
	})
	invocationLog := newInvocationLog(nil)
	invocationLog.writer = io.Discard
	ws := &workspace{
		rootDir: checkoutDir,
		log:     &buildEventReporter{log: invocationLog},
	}
	require.NoError(t, ws.init(t.Context()))
	// Filtered fetches require the partialClone extension, which the runner
	// normally enables while configuring the repository.
	_, gitErr := git(t.Context(), io.Discard, "config", "extensions.partialClone", "origin")
	require.Nil(t, gitErr)

	// Fetch the pushed branch without blobs. This fetch is not stalled, so
	// expect no retries. Fetched byte counts are not asserted in this test,
	// since the git version on the test executors is too old to log the
	// trace2 progress events that byte counting is parsed from.
	require.NoError(t, ws.fetch(t.Context(), proxyServer.URL, []string{"refs/heads/master"}, 1))
	require.Equal(t, int64(0), ws.gitFetchRetryCount)

	// Check out the fetched branch, stalling the lazy blob fetch that the
	// checkout triggers. Expect the checkout to be aborted by Git's low-speed
	// check and retried.
	stallNextFetch.Store(true)
	require.NoError(t, ws.checkoutRef(t.Context()))
	require.Equal(t, int64(1), ws.gitFetchRetryCount)

	// The checked-out working tree should contain the lazily fetched README
	// at the pushed commit.
	readme, err := os.ReadFile("README.md")
	require.NoError(t, err)
	require.Equal(t, "test repo", string(readme))
	headCommitSHA, gitErr := git(t.Context(), io.Discard, "rev-parse", "HEAD")
	require.Nil(t, gitErr)
	require.Equal(t, wantCommitSHA, strings.TrimSpace(headCommitSHA))
}

func TestGitMergeRetriesSlowLazyFetch(t *testing.T) {
	flags.Set(t, "git_fetch_low_speed_retries", 1)
	flags.Set(t, "git_fetch_low_speed_limit", 1)
	// Git and libcurl configure the low-speed window in whole seconds, so one
	// second is the shortest interval and gives the fastest possible check.
	flags.Set(t, "git_fetch_low_speed_time", time.Second)
	// Fetch with blob:none so that the merge has to lazily fetch the blobs it
	// needs from the remote.
	flags.Set(t, "git_fetch_filters", []string{"blob:none"})
	flags.Set(t, "pushed_branch", "feature")
	flags.Set(t, "target_branch", "master")
	for _, envVar := range []string{"GIT_HTTP_LOW_SPEED_LIMIT", "GIT_HTTP_LOW_SPEED_TIME"} {
		originalValue, wasSet := os.LookupEnv(envVar)
		require.NoError(t, os.Unsetenv(envVar))
		t.Cleanup(func() {
			if wasSet {
				require.NoError(t, os.Setenv(envVar, originalValue))
				return
			}
			require.NoError(t, os.Unsetenv(envVar))
		})
	}
	// Fetch from the proxy URL as-is. Otherwise fetch() embeds the REPO_USER
	// and REPO_TOKEN credentials in the URL if they are set, which they are
	// when this test itself runs in a BuildBuddy workflow.
	t.Setenv("USE_SYSTEM_GIT_CREDENTIALS", "1")

	// Serve a repository over HTTP in which a feature branch and master have
	// diverged, so that merging master into the feature branch needs master's
	// updated README blob.
	remote := testgit.StartServer(t, testgit.ServerOptions{LogWriter: io.Discard})
	remote.CreateProject("test-org", "test-repo", &testgit.ProjectSettings{Public: true})
	sourceDir, _ := testgit.MakeTempRepo(t, map[string]string{"README.md": "base readme"})
	testshell.Run(t, sourceDir, `
		git checkout -q -b feature
		echo -n "feature change" > feature.txt
		git add . && git commit -qm "feature change"
		git checkout -q master
		echo -n "updated readme" > README.md
		git add . && git commit -qm "master change"
	`)
	remote.Push("test-org", "test-repo", remote.AccessToken(), sourceDir)
	// Push the feature branch with the same credential settings that
	// remote.Push uses. In particular the credential helper list must be
	// reset, because on macOS the system gitconfig enables the osxkeychain
	// helper, which hangs forever on unattended hosts waiting for keychain
	// access.
	testshell.Run(t, sourceDir, `
		export GIT_ASKPASS=/usr/bin/true
		git -c credential.helper= push -q origin feature
	`)
	masterReadmeOID := strings.TrimSpace(testshell.Run(t, sourceDir, `git rev-parse master:README.md`))

	// Proxy the Git server. The merge's lazy fetch is identified by its
	// request body wanting master's README blob; once armed, the proxy leaves
	// the response to that fetch hanging after its first byte until Git
	// aborts it. All other responses pass through, including those of the
	// target branch fetch that precedes the merge.
	upstreamURL, err := url.Parse(remote.RepoURL("test-org", "test-repo", ""))
	require.NoError(t, err)
	var stallNextLazyFetch atomic.Bool
	type stallMarker struct{}
	proxy := httputil.NewSingleHostReverseProxy(upstreamURL)
	proxy.ModifyResponse = func(response *http.Response) error {
		if response.Request.Context().Value(stallMarker{}) != nil {
			response.Body = &stallingReadCloser{ctx: response.Request.Context(), ReadCloser: response.Body}
		}
		return nil
	}
	proxyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/git-upload-pack") {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			if strings.Contains(string(body), masterReadmeOID) && stallNextLazyFetch.CompareAndSwap(true, false) {
				r = r.WithContext(context.WithValue(r.Context(), stallMarker{}, true))
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(proxyServer.Close)
	flags.Set(t, "pushed_repo_url", proxyServer.URL)
	flags.Set(t, "target_repo_url", proxyServer.URL)

	checkoutDir := t.TempDir()
	originalWorkingDir, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(checkoutDir))
	t.Cleanup(func() {
		require.NoError(t, os.Chdir(originalWorkingDir))
	})
	invocationLog := newInvocationLog(nil)
	invocationLog.writer = io.Discard
	ws := &workspace{
		rootDir: checkoutDir,
		log:     &buildEventReporter{log: invocationLog},
	}
	require.NoError(t, ws.init(t.Context()))
	// Filtered fetches require the partialClone extension, and the merge
	// commit needs a committer identity. The runner normally sets both while
	// configuring the repository.
	for _, kv := range [][2]string{
		{"extensions.partialClone", "origin"},
		{"user.email", "ci-runner@buildbuddy.io"},
		{"user.name", "BuildBuddy"},
	} {
		_, gitErr := git(t.Context(), io.Discard, "config", kv[0], kv[1])
		require.Nil(t, gitErr)
	}

	// Fetch and check out the feature branch. Neither is stalled, so expect
	// no retries.
	require.NoError(t, ws.fetch(t.Context(), proxyServer.URL, []string{"refs/heads/feature"}, 1))
	require.NoError(t, ws.checkoutRef(t.Context()))
	require.Equal(t, int64(0), ws.gitFetchRetryCount)

	// Merge with the base branch, stalling the lazy fetch of master's README
	// blob that the merge triggers. Expect the merge to be aborted by Git's
	// low-speed check and retried. MergeWithBase is enabled by default for
	// pull request triggers.
	stallNextLazyFetch.Store(true)
	triggers := &config.Triggers{PullRequest: &config.PullRequestTrigger{}}
	require.NoError(t, ws.mergeWithBaseIfRequested(t.Context(), triggers))
	require.Nil(t, ws.setupError, "setup error: %v", ws.setupError)
	require.False(t, stallNextLazyFetch.Load(), "expected the proxy to have stalled the merge's lazy fetch")
	require.Equal(t, int64(1), ws.gitFetchRetryCount)

	// The merge commit should combine both branches, with the lazily fetched
	// README at master's version and the feature branch's file intact.
	readme, err := os.ReadFile("README.md")
	require.NoError(t, err)
	require.Equal(t, "updated readme", string(readme))
	featureFile, err := os.ReadFile("feature.txt")
	require.NoError(t, err)
	require.Equal(t, "feature change", string(featureFile))
	_, gitErr := git(t.Context(), io.Discard, "rev-parse", "--verify", "HEAD^2")
	require.Nil(t, gitErr, "expected HEAD to be a merge commit")
}

func TestWorkspaceConfigPartialCloneRemote(t *testing.T) {
	for _, remoteName := range []string{"origin", "fork"} {
		t.Run(remoteName, func(t *testing.T) {
			ctx := t.Context()
			runGit := func(repoDir string, args ...string) string {
				args = append([]string{"-C", repoDir}, args...)
				output, gitErr := git(ctx, io.Discard, args...)
				if gitErr != nil {
					t.Fatalf("git %v failed: %s", args, gitErr.Output)
				}
				return strings.TrimSpace(output)
			}

			sourceDir, _ := testgit.MakeTempRepo(t, map[string]string{
				"lazy.txt": "lazy contents\n",
			})
			blobOID := runGit(sourceDir, "rev-parse", "HEAD:lazy.txt")
			remote := testgit.StartServer(t, testgit.ServerOptions{LogWriter: io.Discard})
			remote.CreateProject("test-org", "test-repo", &testgit.ProjectSettings{Public: true})
			// Disable path-walk packing because it does not support object filters.
			remote.SetProjectConfig("test-org", "test-repo", "pack.usePathWalk", "false")
			remote.Push("test-org", "test-repo", remote.AccessToken(), sourceDir)
			remoteURL := remote.RepoURL("test-org", "test-repo", "")

			flags.Set(t, "pushed_repo_url", remoteURL)
			if remoteName == "fork" {
				flags.Set(t, "target_repo_url", remote.RepoURL("test-org", "upstream", ""))
			} else {
				flags.Set(t, "target_repo_url", remoteURL)
			}
			flags.Set(t, "git_fetch_filters", []string{"blob:none"})
			t.Setenv("USE_SYSTEM_GIT_CREDENTIALS", "1")
			checkoutDir := t.TempDir()
			t.Chdir(checkoutDir)
			invocationLog := newInvocationLog(nil)
			invocationLog.writer = io.Discard
			ws := &workspace{
				rootDir: checkoutDir,
				log:     &buildEventReporter{log: invocationLog},
			}
			require.NoError(t, ws.init(ctx))
			require.NoError(t, ws.config(ctx))
			// The extension must name the remote used for the pushed repository,
			// including when the pushed branch belongs to a fork.
			require.Equal(t, remoteName, runGit(checkoutDir, "config", "--get", "extensions.partialClone"))
			require.NoError(t, ws.fetch(ctx, remoteURL, []string{"refs/heads/master"}, 1))

			missingObjects := runGit(checkoutDir, "rev-list", "--objects", "--all", "--missing=print")
			require.Contains(t, missingObjects, "?"+blobOID, "expected blob to be omitted from the filtered fetch")
			// Reading the missing blob must lazily retrieve it from the real remote.
			require.Contains(t, runGit(checkoutDir, "cat-file", "blob", blobOID), "lazy contents")
			require.NotContains(t, strings.Fields(runGit(checkoutDir, "remote")), "true")
		})
	}
}

func TestIsTransferTooSlow(t *testing.T) {
	// Serve a git HTTP endpoint that starts a ref advertisement and then
	// stalls, so that git's low-speed check aborts the transfer.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
		io.WriteString(w, "001e# service=git-upload-pack\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)

	// List the stalled remote with the low-speed check configured to trip
	// after one second (the shortest window git supports). Expect
	// isTransferTooSlow to match the error that git reports.
	_, err := gitWithEnv(t.Context(), io.Discard, map[string]string{
		"GIT_HTTP_LOW_SPEED_LIMIT": "1024",
		"GIT_HTTP_LOW_SPEED_TIME":  "1",
	}, "ls-remote", server.URL)
	require.NotNil(t, err)
	assert.True(t, isTransferTooSlow(err), "expected a low-speed abort, got: %s", err.Output)

	// A git error unrelated to transfer speed should not match.
	_, err = git(t.Context(), io.Discard, "ls-remote", filepath.Join(t.TempDir(), "nonexistent"))
	require.NotNil(t, err)
	assert.False(t, isTransferTooSlow(err), "unexpected low-speed abort: %s", err.Output)
}

func TestParseGitFetchedBytes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		trace2Log string
		want      int64
	}{
		{
			name:      "empty log",
			trace2Log: "",
			want:      0,
		},
		{
			// A fetch with no new objects starts no progress meters, so the
			// log contains only process lifecycle and transfer events.
			name: "fetch with no new objects",
			trace2Log: `{"event":"version","sid":"sid1","thread":"main","time":"2026-07-14T15:23:39.915Z","file":"common-main.c","line":50,"evt":"3","exe":"2.43.0"}
{"event":"start","sid":"sid1","thread":"main","time":"2026-07-14T15:23:39.915Z","file":"common-main.c","line":51,"t_abs":0.001,"argv":["git","fetch","--force","origin","master"]}
{"event":"data","sid":"sid1","thread":"main","time":"2026-07-14T15:23:39.917Z","file":"connect.c","line":175,"t_abs":0.002,"t_rel":0.001,"nesting":2,"category":"transfer","key":"negotiated-version","value":"2"}
{"event":"exit","sid":"sid1","thread":"main","time":"2026-07-14T15:23:40.100Z","file":"git.c","line":712,"t_abs":0.185,"code":0}
`,
			want: 0,
		},
		{
			// Receiving a pack logs a "total_bytes" data event under the
			// "Receiving objects" progress region when the meter completes.
			// Sibling data events such as "total_objects" are not byte
			// counts and are expected to be ignored.
			name: "received pack",
			trace2Log: `{"event":"region_enter","sid":"sid1/sid2","thread":"main","time":"2026-07-14T15:23:59.947Z","file":"progress.c","line":270,"repo":1,"nesting":1,"category":"progress","label":"Receiving objects"}
{"event":"data","sid":"sid1/sid2","thread":"main","time":"2026-07-14T15:24:00.100Z","file":"progress.c","line":341,"repo":1,"t_abs":0.153,"t_rel":0.153,"nesting":2,"category":"progress","key":"total_objects","value":"155"}
{"event":"data","sid":"sid1/sid2","thread":"main","time":"2026-07-14T15:24:00.100Z","file":"progress.c","line":345,"repo":1,"t_abs":0.153,"t_rel":0.153,"nesting":2,"category":"progress","key":"total_bytes","value":"12985331"}
{"event":"region_leave","sid":"sid1/sid2","thread":"main","time":"2026-07-14T15:24:00.100Z","file":"progress.c","line":348,"repo":1,"t_rel":0.153,"nesting":1,"category":"progress","label":"Receiving objects"}
`,
			want: 12985331,
		},
		{
			// Small fetches unpack objects directly rather than indexing a
			// pack; the "Unpacking objects" progress meter also logs a
			// "total_bytes" data event.
			name: "unpacked objects",
			trace2Log: `{"event":"data","sid":"sid1/sid2","thread":"main","time":"2026-07-14T15:24:00.100Z","file":"progress.c","line":345,"repo":1,"t_abs":0.010,"t_rel":0.010,"nesting":2,"category":"progress","key":"total_bytes","value":"1034"}
`,
			want: 1034,
		},
		{
			// A fetch may receive multiple packs (e.g. submodule fetches
			// append events from their own processes to the same log).
			// Expect the byte counts to be summed.
			name: "multiple packs",
			trace2Log: `{"event":"data","sid":"sid1/sid2","thread":"main","time":"2026-07-14T15:24:00.100Z","file":"progress.c","line":345,"repo":1,"nesting":2,"category":"progress","key":"total_bytes","value":"1000"}
{"event":"data","sid":"sid1/sid3","thread":"main","time":"2026-07-14T15:24:01.100Z","file":"progress.c","line":345,"repo":1,"nesting":2,"category":"progress","key":"total_bytes","value":"234"}
`,
			want: 1234,
		},
		{
			// Progress meters without throughput (such as "Resolving
			// deltas") log only object counts. A "total_bytes" key under a
			// different category should not be counted as fetched bytes.
			name: "non-progress categories ignored",
			trace2Log: `{"event":"data","sid":"sid1","thread":"main","time":"2026-07-14T15:24:00.100Z","file":"progress.c","line":341,"repo":1,"nesting":2,"category":"progress","key":"total_objects","value":"155"}
{"event":"data","sid":"sid1","thread":"main","time":"2026-07-14T15:24:00.100Z","file":"index-pack.c","line":100,"repo":1,"nesting":2,"category":"pack","key":"total_bytes","value":"999"}
`,
			want: 0,
		},
		{
			// Concurrent processes appending to the log can in rare cases
			// interleave partial lines. Expect malformed lines to be skipped
			// without affecting other events.
			name: "malformed lines skipped",
			trace2Log: `{"event":"data","sid":"sid1","thread":"main","cat
{"event":"data","sid":"sid1/sid2","thread":"main","time":"2026-07-14T15:24:00.100Z","file":"progress.c","line":345,"repo":1,"nesting":2,"category":"progress","key":"total_bytes","value":"4096"}
not json at all
{"event":"data","sid":"sid1/sid2","thread":"main","time":"2026-07-14T15:24:00.100Z","file":"progress.c","line":345,"repo":1,"nesting":2,"category":"progress","key":"total_bytes","value":"not-a-number"}
`,
			want: 4096,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, parseGitFetchedBytes(strings.NewReader(tc.trace2Log)))
		})
	}
}

// credentialHelperTest is a workspace set up to fetch a private repo with the
// workflow's access token.
type credentialHelperTest struct {
	remote        *testgit.Server
	remoteURL     string
	wantCommitSHA string
	home          string
	checkoutDir   string
	ws            *workspace
}

func setupCredentialHelperTest(t *testing.T) *credentialHelperTest {
	remote := testgit.StartServer(t, testgit.ServerOptions{LogWriter: io.Discard})
	remote.CreateProject("test-org", "test-repo", &testgit.ProjectSettings{Public: false})
	sourceDir, wantCommitSHA := testgit.MakeTempRepo(t, map[string]string{"README.md": "test repo"})
	remote.Push("test-org", "test-repo", remote.AccessToken(), sourceDir)
	remoteURL := remote.RepoURL("test-org", "test-repo", "")

	// config() writes the global git config, so keep it out of the real HOME.
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", "")
	t.Setenv("USE_SYSTEM_GIT_CREDENTIALS", "")
	t.Setenv("REPO_USER", "x-access-token")
	t.Setenv("REPO_TOKEN", remote.AccessToken())

	// Stand in for the CI runner binary in credential helper mode. Put it in a
	// directory with a space to make sure the path is quoted.
	credentialHelperDir := filepath.Join(t.TempDir(), "ci runner")
	require.NoError(t, os.Mkdir(credentialHelperDir, 0755))
	credentialHelper := filepath.Join(credentialHelperDir, "ci_runner.sh")
	require.NoError(t, os.WriteFile(credentialHelper, []byte("#!/bin/sh\nprintf 'username=%s\\npassword=%s\\n' \"$REPO_USER\" \"$REPO_TOKEN\"\n"), 0755))
	t.Setenv("BUILDBUDDY_CI_RUNNER_ABSPATH", credentialHelper)
	flags.Set(t, "pushed_repo_url", remoteURL)
	flags.Set(t, "target_repo_url", remoteURL)

	checkoutDir := t.TempDir()
	t.Chdir(checkoutDir)
	invocationLog := newInvocationLog(nil)
	invocationLog.writer = io.Discard
	ws := &workspace{
		rootDir: checkoutDir,
		log:     &buildEventReporter{log: invocationLog},
	}
	require.NoError(t, ws.init(t.Context()))

	return &credentialHelperTest{
		remote:        remote,
		remoteURL:     remoteURL,
		wantCommitSHA: wantCommitSHA,
		home:          home,
		checkoutDir:   checkoutDir,
		ws:            ws,
	}
}

// addUserCredentialHelper stands in for a credential helper that the user
// configured for the repo host, e.g. in the workflow image.
func (c *credentialHelperTest) addUserCredentialHelper(t *testing.T) {
	_, gitErr := git(t.Context(), io.Discard, "config", "--global", "--add", "credential.helper", "!f() { echo username=user; echo password=user-password; }; f")
	require.Nil(t, gitErr)
}

// fetchAndCheck fetches the repo into the workspace and checks that the
// expected commit was fetched.
func (c *credentialHelperTest) fetchAndCheck(t *testing.T) {
	ctx := t.Context()
	require.NoError(t, c.ws.fetch(ctx, c.remoteURL, []string{"refs/heads/master"}, 1))
	fetchedCommitSHA, gitErr := git(ctx, io.Discard, "rev-parse", "FETCH_HEAD")
	require.Nil(t, gitErr)
	require.Equal(t, c.wantCommitSHA, strings.TrimSpace(fetchedCommitSHA))
}

// credentialFillOutsideWorkspace returns the password git would use for the
// repo host outside the workspace (e.g. for git deps fetched by bazel).
func (c *credentialHelperTest) credentialFillOutsideWorkspace(t *testing.T) string {
	u, err := url.Parse(c.remoteURL)
	require.NoError(t, err)
	// Use exec directly rather than git(), which runs git in a pty.
	fill := exec.CommandContext(t.Context(), "git", "credential", "fill")
	fill.Dir = t.TempDir()
	fill.Stdin = strings.NewReader(fmt.Sprintf("protocol=%s\nhost=%s\n\n", u.Scheme, u.Host))
	out, err := fill.Output()
	require.NoError(t, err)
	for line := range strings.SplitSeq(string(out), "\n") {
		if password, ok := strings.CutPrefix(line, "password="); ok {
			return password
		}
	}
	require.FailNow(t, "no password returned", "output: %s", out)
	return ""
}

func TestCredentialHelper_FetchesPrivateRepo(t *testing.T) {
	c := setupCredentialHelperTest(t)
	require.NoError(t, c.ws.config(t.Context()))
	c.fetchAndCheck(t)
}

func TestCredentialHelper_KeepsAccessTokenOutOfRepoConfig(t *testing.T) {
	c := setupCredentialHelperTest(t)
	require.NoError(t, c.ws.config(t.Context()))
	c.fetchAndCheck(t)
	repoConfig, err := os.ReadFile(filepath.Join(c.checkoutDir, ".git", "config"))
	require.NoError(t, err)
	require.NotContains(t, string(repoConfig), c.remote.AccessToken())
}

func TestCredentialHelper_WorkspaceIgnoresUserHelper(t *testing.T) {
	c := setupCredentialHelperTest(t)
	c.addUserCredentialHelper(t)
	require.NoError(t, c.ws.config(t.Context()))
	// The user's helper returns invalid credentials, so the fetch only
	// succeeds if the workspace uses the workflow's access token.
	c.fetchAndCheck(t)
}

func TestCredentialHelper_OutsideWorkspacePrefersUserHelper(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("The global credential helper is only configured on Linux.")
	}
	c := setupCredentialHelperTest(t)
	c.addUserCredentialHelper(t)
	require.NoError(t, c.ws.config(t.Context()))
	require.Equal(t, "user-password", c.credentialFillOutsideWorkspace(t))
}

func TestCredentialHelper_OutsideWorkspaceFallsBackToAccessToken(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("The global credential helper is only configured on Linux.")
	}
	c := setupCredentialHelperTest(t)
	require.NoError(t, c.ws.config(t.Context()))
	require.Equal(t, c.remote.AccessToken(), c.credentialFillOutsideWorkspace(t))
}

func TestCredentialHelper_NoGlobalHelperOnMac(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("Mac-only test.")
	}
	c := setupCredentialHelperTest(t)
	require.NoError(t, c.ws.config(t.Context()))
	// Mac workflows aren't isolated, so the access token shouldn't be
	// available outside the workspace.
	key, _ := repoCredentialHelperConfig()
	err := exec.CommandContext(t.Context(), "git", "config", "--global", "--get-all", key).Run()
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, 1, exitErr.ExitCode(), "key should not be set")
}

func TestCredentialHelper_ConfigIsIdempotent(t *testing.T) {
	c := setupCredentialHelperTest(t)
	// config() runs again each time a workspace is reused.
	require.NoError(t, c.ws.config(t.Context()))
	require.NoError(t, c.ws.config(t.Context()))
	c.fetchAndCheck(t)
	key, _ := repoCredentialHelperConfig()
	scopes := []string{"--local"}
	if runtime.GOOS == "linux" {
		scopes = append(scopes, "--global")
	}
	for _, scope := range scopes {
		out, err := exec.CommandContext(t.Context(), "git", "config", scope, "--get-all", key).Output()
		require.NoError(t, err)

		// Make sure we've only configured the credential helper once.
		// Reruns shouldn't add duplicate entries.
		require.Len(t, strings.Split(strings.TrimSpace(string(out)), "\n"), 1, "%s config: %s", scope, out)
	}
}

func TestCredentialHelper_OldSnapshot(t *testing.T) {
	ctx := t.Context()
	c := setupCredentialHelperTest(t)
	// Stand in for a workspace restored from a snapshot taken by an older
	// runner, which saved the access token in the remote URL.
	_, gitErr := git(ctx, io.Discard, "remote", "add", "origin", c.remote.RepoURL("test-org", "test-repo", c.remote.AccessToken()))
	require.Nil(t, gitErr)

	require.NoError(t, c.ws.config(ctx))
	c.fetchAndCheck(t)
	repoConfig, err := os.ReadFile(filepath.Join(c.checkoutDir, ".git", "config"))
	require.NoError(t, err)
	require.NotContains(t, string(repoConfig), c.remote.AccessToken())
}

func TestCredentialHelper_SchemelessRepoURL(t *testing.T) {
	c := setupCredentialHelperTest(t)
	// Workflows started through the API may pass repo URLs without a scheme,
	// e.g. "github.com/org/repo".
	schemelessURL, ok := strings.CutPrefix(c.remoteURL, "http://")
	require.True(t, ok, "unexpected test server URL %q", c.remoteURL)
	c.remoteURL = schemelessURL
	flags.Set(t, "pushed_repo_url", schemelessURL)
	flags.Set(t, "target_repo_url", schemelessURL)

	require.NoError(t, c.ws.config(t.Context()))
	c.fetchAndCheck(t)
}

func TestCredentialHelper_EmbedRepoTokenInRemoteURLFallback(t *testing.T) {
	c := setupCredentialHelperTest(t)
	t.Setenv(ci_runner_env.EmbedRepoTokenInRemoteURLEnvVarName, "1")
	require.NoError(t, c.ws.config(t.Context()))
	c.fetchAndCheck(t)

	// The token should be in the remote URL, so that steps that reuse it
	// keep working.
	remoteURL, err := exec.CommandContext(t.Context(), "git", "remote", "get-url", gitRemoteName(c.remoteURL)).Output()
	require.NoError(t, err)
	require.Contains(t, string(remoteURL), c.remote.AccessToken())
}

func TestLineTimestamper(t *testing.T) {
	for _, tc := range []struct {
		name   string
		writes []string
		want   string
	}{
		{
			name:   "lines split across writes",
			writes: []string{"first line\r\nsecond ", "line\r\n", "last"},
			want:   "<T>first line\r\n<T>second line\r\n<T>last",
		},
		{
			name:   "tag goes after leading escape sequences",
			writes: []string{"\x1b[31mred\x1b[0m\r\n"},
			want:   "\x1b[31m<T>red\x1b[0m\r\n",
		},
		{
			name:   "blank lines are not tagged",
			writes: []string{"a\n\n\nb"},
			want:   "<T>a\n\n\n<T>b",
		},
		{
			name:   "carriage return redraws are retagged",
			writes: []string{"Receiving objects:  10%\r", "Receiving objects: 100%\n"},
			want:   "<T>Receiving objects:  10%\r<T>Receiving objects: 100%\n",
		},
		{
			name:   "tag goes after cursor-up-and-clear",
			writes: []string{"(10 actions running)\n", "\r\x1b[1A\x1b[K(20 actions running)\n"},
			want:   "<T>(10 actions running)\n\r\x1b[1A\x1b[K<T>(20 actions running)\n",
		},
		{
			name:   "escape sequences split across writes are not split",
			writes: []string{"a\n\x1b[", "1A\x1b", "[Kb"},
			want:   "<T>a\n\x1b[1A\x1b[K<T>b",
		},
		{
			name:   "string sequences are not split",
			writes: []string{"\x1b]8;;https://example.com\x1b\\link\x1b]8;;\x07\n"},
			want:   "\x1b]8;;https://example.com\x1b\\<T>link\x1b]8;;\x07\n",
		},
		{
			name:   "charset designation is not split",
			writes: []string{"\x1b(Bplain"},
			want:   "\x1b(B<T>plain",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			lt := &lineTimestamper{w: &buf}
			for _, write := range tc.writes {
				n, err := lt.Write([]byte(write))
				require.NoError(t, err)
				require.Equal(t, len(write), n)
			}
			got := regexp.MustCompile("\x1b_bk;t=[0-9]+\x07").ReplaceAllString(buf.String(), "<T>")
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestInvocationLogTimestamps(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			if enabled {
				t.Setenv(logTimestampsEnvVarName, "1")
			}
			invLog := newInvocationLog(nil)
			invLog.Printf("hello")
			assert.Equal(t, enabled, strings.Contains(invLog.String(), "\x1b_bk;t="))
			assert.Contains(t, invLog.String(), "hello\n")
			// The runner's own timestamps are dropped to avoid duplicates.
			assert.Equal(t, enabled, timestampPrefix() == "")
		})
	}
}
