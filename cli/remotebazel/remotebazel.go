package remotebazel

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/AlecAivazis/survey/v2"
	"github.com/buildbuddy-io/buildbuddy/cli/arg"
	"github.com/buildbuddy-io/buildbuddy/cli/log"
	"github.com/buildbuddy-io/buildbuddy/cli/login"
	"github.com/buildbuddy-io/buildbuddy/cli/parser"
	"github.com/buildbuddy-io/buildbuddy/cli/parser/bazel_command"
	"github.com/buildbuddy-io/buildbuddy/cli/storage"
	"github.com/buildbuddy-io/buildbuddy/cli/terminal"
	"github.com/buildbuddy-io/buildbuddy/server/cache/dirtools"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/cachetools"
	"github.com/buildbuddy-io/buildbuddy/server/remote_cache/digest"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel"
	"github.com/buildbuddy-io/buildbuddy/server/util/error_util"
	"github.com/buildbuddy-io/buildbuddy/server/util/git"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_client"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/redact"
	"github.com/buildbuddy-io/buildbuddy/server/util/retry"
	"github.com/buildbuddy-io/buildbuddy/server/util/rexec"
	"github.com/buildbuddy-io/buildbuddy/server/util/shlex"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/metadata"

	cmnpb "github.com/buildbuddy-io/buildbuddy/proto/api/v1/common"
	bespb "github.com/buildbuddy-io/buildbuddy/proto/build_event_stream"
	bbspb "github.com/buildbuddy-io/buildbuddy/proto/buildbuddy_service"
	bspb "github.com/buildbuddy-io/buildbuddy/proto/bytestream"
	elpb "github.com/buildbuddy-io/buildbuddy/proto/eventlog"
	espb "github.com/buildbuddy-io/buildbuddy/proto/execution_stats"
	gitpb "github.com/buildbuddy-io/buildbuddy/proto/git"
	inpb "github.com/buildbuddy-io/buildbuddy/proto/invocation"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	rnpb "github.com/buildbuddy-io/buildbuddy/proto/runner"
	trpb "github.com/buildbuddy-io/buildbuddy/proto/target"
	bbflag "github.com/buildbuddy-io/buildbuddy/server/util/flag"
)

const (
	BuildBuddyArtifactDir = "bb-out"

	escapeSeq                         = "\u001B["
	gitConfigSection                  = "buildbuddy"
	gitConfigRemoteBazelRemote        = "remote-bazel-remote-name"
	gitConfigRemoteBazelDefaultBranch = "remote-bazel-default-branch"

	// Name of the dir where the remote runner should write bazel run scripts
	// (used to facilitate building a target remotely and running it locally).
	runScriptDirName  = "bazel-run-scripts"
	runScriptPathFlag = "--script_path=$BUILDBUDDY_CI_RUNNER_ROOT_DIR/" +
		runScriptDirName + "/run.sh"

	// `git remote` output is expected to look like:
	// `origin	git@github.com:buildbuddy-io/buildbuddy.git (fetch)`
	gitRemoteRegex = `(.+)\s+(.+)\s+\((push|fetch)\)`

	maxRetries = 5
)

var (
	RemoteFlagset = flag.NewFlagSet("remote", flag.ContinueOnError)

	execOs                  = RemoteFlagset.String("os", "", "If set, requests execution on a specific OS.")
	execArch                = RemoteFlagset.String("arch", "", "If set, requests execution on a specific CPU architecture.")
	containerImage          = RemoteFlagset.String("container_image", "", "If set, requests execution on a specific runner image. Otherwise uses the default hosted runner version. A `docker://` prefix is required.")
	envInput                = bbflag.New(RemoteFlagset, "env", []string{}, "Environment variables to set in the runner environment. Key-value pairs can either be separated by '=' (Ex. --env=k1=val1), or if only a key is specified, the value will be taken from the invocation environment (Ex. --env=k2). To apply multiple env vars, pass the env flag multiple times (Ex. --env=k1=v1 --env=k2). If the same key is given twice, the latest will apply.")
	remoteRunner            = RemoteFlagset.String("remote_runner", login.DefaultApiTarget, "The Buildbuddy grpc target the remote runner should run on.")
	timeout                 = RemoteFlagset.Duration("timeout", 0, "If set, requests that have exceeded this timeout will be canceled automatically. (Ex. --timeout=15m; --timeout=2h)")
	execPropsFlag           = bbflag.New(RemoteFlagset, "runner_exec_properties", []string{}, "Exec properties that will apply to the *ci runner execution*. Key-value pairs should be separated by '=' (Ex. --runner_exec_properties=NAME=VALUE). Can be specified more than once. NOTE: If you want to apply an exec property to the bazel command that's run on the runner, just pass at the end of the command (Ex. bb remote build //... --remote_default_exec_properties=OSFamily=linux).")
	remoteHeaders           = bbflag.New(RemoteFlagset, "remote_run_header", []string{}, "Remote headers to be applied to the execution request for the remote run. Can be used to set platform properties containing secrets (Ex. --remote_run_header=x-buildbuddy-platform.SECRET_NAME=SECRET_VALUE). Can be specified more than once.")
	runRemotely             = RemoteFlagset.Bool("run_remotely", true, "For `run` commands, whether the target should be run remotely. If false, the target will be built remotely, and then fetched and run locally.")
	useSystemGitCredentials = RemoteFlagset.Bool("use_system_git_credentials", false, "Whether to use github auth pre-configured on the remote runner. If false, require https and an access token for git access.")
	forwardLocalCredentials = RemoteFlagset.Bool("forward_local_credentials", false, "Whether to look up git credentials for the repo's host in the local netrc file ($NETRC or ~/.netrc) and send them to the remote runner to fetch the repo. Cannot be combined with --use_system_git_credentials.")
	runFromBranch           = RemoteFlagset.String("run_from_branch", "", "A GitHub branch to base the remote run off. If unset, the remote workspace will mirror your local workspace.")
	runFromCommit           = RemoteFlagset.String("run_from_commit", "", "A GitHub commit SHA to base the remote run off. If unset, the remote workspace will mirror your local workspace.")
	gitFetchURL             = RemoteFlagset.String("git_fetch_url", "", "The URL the remote runner should fetch the git repo from. Defaults to the fetch URL of the git remote. Useful for non-interactive runs if there are multiple fetch URLs configured.")
	gitFetchDepth           = RemoteFlagset.Int("git_fetch_depth", -1, "Git fetch depth. Defaults to 'smart' behavior chosen by the remote runner. Can be set to 0 to fetch the full history, or N >= 1 to fetch the last N commits.")
	gitFetchFilters         = bbflag.New(RemoteFlagset, "git_fetch_filters", []string{}, "Git fetch filters for the remote runner's git fetch (Ex. --git_fetch_filters=blob:none). Can be specified more than once.")
	// From a shell, pass the JSON in single quotes.
	// Ex. --run_from_snapshot='{"snapshotId":"XXX","instanceName":""}'
	runFromSnapshot = RemoteFlagset.String("run_from_snapshot", "", "JSON for a snapshot key that the remote runner should be resumed from. If unset, the snapshot key is determined programatically.")
	script          = RemoteFlagset.String("script", "", "Shell code to run remotely instead of a Bazel command.")
	disableRetry    = RemoteFlagset.Bool("disable_retry", false, "By default, transient errors are automatically retried. This behavior can be disabled, if a command is non-idempotent for example.")
	// TODO(Maggie): If skipping automatic checkout, remove requirements that clients
	// pass github-related fields.
	skipAutomaticCheckout = RemoteFlagset.Bool("skip_auto_checkout", false, "Whether to skip the automatic GitHub checkout steps on the remote runner.")
	invocationIDFile      = RemoteFlagset.String("invocation_id_file", "", "If set, write the remote invocation ID to the file specified here.")
)

func consoleCursorMoveUp(y int) {
	fmt.Print(escapeSeq + strconv.Itoa(y) + "A")
}

func consoleCursorMoveBeginningLine() {
	fmt.Print(escapeSeq + "1G")
}

func consoleDeleteLines(n int) {
	fmt.Print(escapeSeq + strconv.Itoa(n) + "M")
}

func resetTerminalStyles() {
	// Streamed remote logs can include ANSI style sequences. Ensure styles are
	// reset before returning so subsequent local CLI output and the shell prompt
	// do not inherit stale formatting.
	if terminal.IsTTY(os.Stderr) {
		fmt.Fprint(os.Stderr, escapeSeq+"0m")
		return
	}
	if terminal.IsTTY(os.Stdout) {
		fmt.Fprint(os.Stdout, escapeSeq+"0m")
	}
}

type RunOpts struct {
	Server string
	APIKey string
	// Name of the remote run.
	Name string
	// Command to run remotely.
	Command string
	// Whether the remotely built outputs should be fetched locally.
	FetchOutputs bool
	// Whether the remotely built target should be fetched and run locally.
	RunOutputLocally bool
	// If RunOutputLocally=true, execution arguments for running the target locally.
	ExecArgs []string
	// Whether the remote bazel command runs with --curses=no.
	CursesDisabled bool

	// RelativeWorkspaceDir is the Bazel workspace directory relative to the Git repository root (applies to both the remote runner and the local machine).
	// This is a relative path so that the remote runner can navigate to it, despite having a different absolute filesystem path.
	RelativeWorkspaceDir string
	// AbsLocalWorkspaceDir is the absolute path to the Bazel workspace on the local machine.
	AbsLocalWorkspaceDir string
	// AbsLocalWorkingDirectory is the absolute path from which the user invoked the CLI on the local machine.
	// This can be different from AbsWorkspaceDir if the CLI was invoked from a subdirectory.
	AbsLocalWorkingDirectory string
}

// bazelArgOptions are settings that parseArgs reads from the user's bazel
// args.
type bazelArgOptions struct {
	// Whether the bazel command runs with --curses=no.
	CursesDisabled bool
}

type gitRemote struct {
	name string
	url  string
	// What the remote is used for, like 'fetch' or 'pull'
	urlType string
}

type RepoConfig struct {
	URL           string
	Ref           string
	CommitSHA     string
	Patches       [][]byte
	DefaultBranch string
}

// determineRemote returns the git remote that will be used by the remote runner
// to fetch the git repo.
// Uses the `git remote -v` command to fetch remote info.
func determineRemote() (*gitRemote, error) {
	remotesStr, err := runGit("remote", "-v")
	if err != nil {
		return nil, status.WrapError(err, "git remote -v")
	} else if remotesStr == "" {
		return nil, status.FailedPreconditionError("the git repository must have a remote configured to use remote Bazel")
	}

	remotes := make([]*gitRemote, 0)
	for s := range strings.SplitSeq(remotesStr, "\n") {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}

		remote, err := parseRemote(s)
		if err != nil {
			return nil, status.WrapError(err, "parse remote")
		}
		if remote.name == "" || remote.url == "" {
			log.Warnf("malformed `git remote -v` output: %s", s)
			continue
		}
		if remote.urlType == "fetch" {
			remotes = append(remotes, remote)
		}
	}

	if len(remotes) == 0 {
		return nil, status.InvalidArgumentErrorf("invalid .git/config - no remote URLs")
	}
	if len(remotes) == 1 {
		return remotes[0], nil
	}

	// If multiple remotes are configured, check if a remote was previously
	// used and cached in the buildbuddy config.
	cachedRemote, _ := storage.ReadRepoConfig(gitConfigRemoteBazelRemote)
	if cachedRemote != "" {
		for _, r := range remotes {
			if r.name == cachedRemote {
				return r, nil
			}
		}
		log.Debugf("Could not find remote %q saved in config, ignoring", cachedRemote)
	}

	// Prompt user to select a remote if there are multiple.
	var remoteNames []string
	for _, r := range remotes {
		remoteNames = append(remoteNames, fmt.Sprintf("%s (%s)", r.name, r.url))
	}

	selectedRemoteAndURL := ""
	prompt := &survey.Select{
		Message: "Select the git remote that will be used by the remote Bazel instance to fetch your repo:",
		Options: remoteNames,
	}
	if err := survey.AskOne(prompt, &selectedRemoteAndURL); err != nil {
		return nil, fmt.Errorf("select git remote: %w", err)
	}

	selectedRemote, _, _ := strings.Cut(selectedRemoteAndURL, " (")
	for _, r := range remotes {
		if r.name == selectedRemote {
			err = storage.WriteRepoConfig(gitConfigRemoteBazelRemote, r.name)
			if err != nil {
				log.Warnf("failed to cache selected remote in .git/config: %s", err)
			}
			return r, nil
		}
	}

	return nil, status.InternalError("selected remote is not configured")
}

// parseRemote parses the string output of a `git remote` command into a `gitRemote` struct.
func parseRemote(s string) (*gitRemote, error) {
	match := regexp.MustCompile(gitRemoteRegex).FindStringSubmatch(s)
	if match == nil {
		return nil, status.InvalidArgumentErrorf("invalid remote %s", s)
	}
	name := strings.TrimSpace(match[1])
	urlStr := strings.TrimSpace(match[2])
	urlType := strings.TrimSpace(match[3])

	r := &gitRemote{
		name:    name,
		url:     urlStr,
		urlType: urlType,
	}
	return r, nil

}

// determineDefaultBranch returns the HEAD branch for the repo (often `main` or `master`).
//
// Checks local state first and only falls back to `git ls-remote` when needed.
func determineDefaultBranch(remoteName string) (string, error) {
	defaultBranch := os.Getenv("GIT_REPO_DEFAULT_BRANCH")
	if defaultBranch != "" {
		return defaultBranch, nil
	}

	cachedDefaultBranch, _ := storage.ReadRepoConfig(gitConfigRemoteBazelDefaultBranch)
	if cachedDefaultBranch != "" {
		return cachedDefaultBranch, nil
	}

	// Fast path: try to read refs/remotes/<remote>/HEAD from local refs.
	defaultBranchRef, err := runGit("symbolic-ref", "--short", fmt.Sprintf("refs/remotes/%s/HEAD", remoteName))
	if err == nil {
		defaultBranchRef = strings.TrimSpace(defaultBranchRef)
		parts := strings.SplitN(defaultBranchRef, "/", 2)
		if len(parts) == 2 {
			defaultBranch = parts[1]
			if err := storage.WriteRepoConfig(gitConfigRemoteBazelDefaultBranch, defaultBranch); err != nil {
				log.Warnf("Failed to cache default branch %q in .git/config: %s", defaultBranch, err)
			}
			return defaultBranch, nil
		}
		log.Debugf("Unexpected remote HEAD ref %q", defaultBranchRef)
	}
	if err != nil {
		log.Debugf("Failed to parse local remote HEAD ref: %s", err)
	}

	// Secondary local fallback: check common default branch names in remote-tracking refs.
	for _, candidate := range []string{"main", "master"} {
		exists, _ := branchTrackedRemotely(remoteName, candidate)
		if exists {
			if err := storage.WriteRepoConfig(gitConfigRemoteBazelDefaultBranch, candidate); err != nil {
				log.Warnf("Failed to cache default branch %q in .git/config: %s", candidate, err)
			}
			return candidate, nil
		}
	}

	// Last resort: query the remote. This is slow and should only be used as a fallback.
	remoteData, err := runGit("ls-remote", "--symref", remoteName, "HEAD")
	if err != nil {
		return "", status.WrapErrorf(err, "git ls-remote --symref %s HEAD", remoteName)
	}
	re := regexp.MustCompile(`ref: refs/heads/(\S+)\s+HEAD`)
	match := re.FindStringSubmatch(remoteData)
	if len(match) < 2 {
		return "", fmt.Errorf("failed to parse default branch from:\n%s", remoteData)
	}
	defaultBranch = match[1]
	if err := storage.WriteRepoConfig(gitConfigRemoteBazelDefaultBranch, defaultBranch); err != nil {
		log.Warnf("Failed to cache default branch %q in .git/config: %s", defaultBranch, err)
	}
	return defaultBranch, nil
}

func runGit(args ...string) (string, error) {
	startTime := time.Now()
	defer func() {
		log.Debugf("git %s took %v", strings.Join(args, " "), time.Since(startTime).String())
	}()
	return runCommand("git", args...)
}

func runCommand(name string, args ...string) (string, error) {
	stdout := bytes.Buffer{}
	stderr := bytes.Buffer{}
	cmd := exec.Command(name, args...)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), status.UnknownErrorf("error running %s %s: %s\n%s", name, strings.Join(args, " "), err, stderr.String())
	}
	return stdout.String(), nil
}

func diffUntrackedFile(path string) (string, error) {
	patch, err := runGit("diff", "--no-index", "--binary", "/dev/null", path)
	if err != nil {
		// `git diff` returns exit code 1 if there is (valid) diff. Explicitly
		// check for this case.
		if !strings.Contains(patch, "diff --git") {
			return "", fmt.Errorf("diff untracked file %q: %w", path, err)
		}
	}

	return patch, nil
}

func Config() (*RepoConfig, error) {
	remote, err := determineRemote()
	if err != nil {
		return nil, status.WrapError(err, "determine remote")
	}
	fetchURL := remote.url
	if *gitFetchURL != "" {
		fetchURL = *gitFetchURL
	}
	log.Debugf("Using fetch URL: %s", redactedRepoURL(fetchURL))

	defaultBranch, err := determineDefaultBranch(remote.name)
	if err != nil {
		return nil, status.WrapError(err, "get default branch")
	}

	branch, commit, err := getBaseBranchAndCommit(remote.name, defaultBranch)
	if err != nil {
		return nil, status.WrapError(err, "get base branch and commit")
	}

	repoConfig := &RepoConfig{
		URL:           fetchURL,
		CommitSHA:     commit,
		Ref:           branch,
		DefaultBranch: defaultBranch,
	}

	if *runFromBranch == "" && *runFromCommit == "" {
		patches, err := generatePatches(commit)
		if err != nil {
			return nil, status.WrapError(err, "generate patches")
		}
		repoConfig.Patches = patches
	}

	return repoConfig, nil
}

// getBaseBranchAndCommit returns the git branch and commit that should be fetched on the remote runner.
func getBaseBranchAndCommit(remoteName string, defaultBranch string) (branch string, commit string, err error) {
	branch = *runFromBranch
	commit = *runFromCommit
	if branch != "" || commit != "" {
		return branch, commit, nil
	}

	currentBranch, err := getCurrentRef()
	if err != nil {
		return "", "", fmt.Errorf("get current ref: %w", err)
	}

	currentBranchExistsRemotely, err := branchTrackedRemotely(remoteName, currentBranch)
	if err != nil {
		log.Warnf("Failed to check if branch %s exists remotely. Falling back to running on default branch: %s", currentBranch, err)
	}
	if currentBranchExistsRemotely {
		currentCommitExistsRemotely := commitTrackedInRemoteBranch(remoteName, currentBranch, "HEAD")
		if currentCommitExistsRemotely {
			currentCommitHash, err := getHeadCommitForLocalBranch("HEAD")
			if err != nil {
				return "", "", status.WrapError(err, "get current commit hash")
			}
			branch = currentBranch
			commit = currentCommitHash
		}
	}

	// If the current branch or commit does not exist remotely, the remote runner will
	// not be able to fetch it. In this case, use the default branch for the repo.
	// Your local changes will be applied as a patchset to the remote runner.
	if branch == "" || commit == "" {
		branch = defaultBranch

		defaultBranchCommitHash, err := getHeadCommitForLocalBranch(branch + "@{upstream}")
		if err != nil {
			defaultBranchCommitHash, err = getHeadCommitForLocalBranch(branch)
			if err != nil {
				return "", "", fmt.Errorf("get head commit for local branch %q: %w", branch, err)
			}
		}
		commit = defaultBranchCommitHash
	}

	log.Debugf("Using base branch: %s", branch)
	log.Debugf("Using base commit hash: %s", commit)

	return branch, commit, nil
}

// getCurrentRef returns the current branch, or the current commit if in a detached
// HEAD state
func getCurrentRef() (string, error) {
	currentBranch, err := runGit("symbolic-ref", "--short", "HEAD")
	if err == nil {
		return strings.TrimSpace(currentBranch), nil
	} else if !strings.Contains(err.Error(), "ref HEAD is not a symbolic ref") {
		return "", status.WrapError(err, "get current branch")
	}

	// Handle detached head state
	detachedHeadOutput, _ := runGit("branch")
	regex := regexp.MustCompile(".*detached (at|from) ([^)]+).*")
	matches := regex.FindStringSubmatch(detachedHeadOutput)
	if len(matches) == 3 {
		return strings.TrimSpace(matches[2]), nil
	}

	// Handle detached head state with no checkout entry in the reflog, e.g. `git worktree add --detach`
	headCommit, err := runGit("rev-parse", "--verify", "HEAD^{commit}")
	if err != nil {
		return "", status.WrapErrorf(err, "resolve detached HEAD (git branch output: %s)", detachedHeadOutput)
	}
	return strings.TrimSpace(headCommit), nil
}

// branchTrackedRemotely returns whether the given branch exists remotely, as reflected in
// the local git state.
//
// This will return false if there is a shallow clone and data for the requested branch
// was not fetched.
// This can be incorrect if the branch has been deleted remotely and the local
// git state hasn't been updated, though this case should be rare.
func branchTrackedRemotely(remoteName string, branch string) (bool, error) {
	ref := fmt.Sprintf("refs/remotes/%s/%s", remoteName, branch)
	_, err := runGit("show-ref", "--verify", ref)
	if err != nil {
		if strings.Contains(err.Error(), "not a valid ref") {
			return false, nil
		}
		return false, status.WrapErrorf(err, "git show-ref --verify %s", ref)
	}
	return true, nil
}

// commitTrackedInRemoteBranch returns whether the given commit is tracked in the remote branch.
// It is used as a proxy for whether the commit exists remotely, and can be fetched on the remote runner.
//
// This will return false if there is a shallow clone and data for the requested branch
// was not fetched.
// This can be incorrect if the branch has been deleted remotely and the local git state hasn't been updated, though this case should be rare.
func commitTrackedInRemoteBranch(remoteName, branch, commit string) bool {
	remoteTrackingRef := fmt.Sprintf("refs/remotes/%s/%s", remoteName, branch)
	_, err := runGit("merge-base", "--is-ancestor", commit, remoteTrackingRef)
	return err == nil
}

// getHeadCommitForLocalBranch returns the commit at HEAD for the local branch.
func getHeadCommitForLocalBranch(branch string) (string, error) {
	headCommit, err := runGit("rev-parse", branch)
	if err != nil {
		return "", status.WrapErrorf(err, "get head commit for local branch %s", branch)
	}
	headCommit = strings.Trim(headCommit, "\n")
	return headCommit, nil
}

// generates diffs between the current state of the repo and `baseCommit`
func generatePatches(baseCommit string) ([][]byte, error) {
	startTime := time.Now()
	patches := make([][]byte, 0)
	done := make(chan struct{})
	defer close(done)

	go func() {
		select {
		case <-time.After(500 * time.Millisecond):
			log.Warnf("Mirroring your local git state is taking a long time." +
				" See https://www.buildbuddy.io/docs/remote-bazel/#automatic-git-state-mirroring" +
				" for more details and suggestions.")
		case <-done:
		}
	}()

	defer func() {
		duration := time.Since(startTime)
		totalSizeBytes := 0
		for _, p := range patches {
			totalSizeBytes += len(p)
		}
		totalSizeMB := float64(totalSizeBytes) / float64(1e6)
		log.Debugf("Mirroring your local git state took %s and generated a %.2fMB patchset.",
			duration.String(), totalSizeMB)
	}()

	// `--binary` is inert for a text diff and the only applyable form for a binary one.
	patch, err := runGit("diff", "--binary", baseCommit)
	if err != nil {
		return nil, status.WrapError(err, "git diff")
	}
	if patch != "" {
		patches = append(patches, []byte(patch))
	}

	// Generate patches for non-tracked files
	untrackedFiles, err := runGit("ls-files", "--others", "--exclude-standard")
	if err != nil {
		return nil, status.WrapError(err, "get untracked files")
	}
	untrackedFiles = strings.Trim(untrackedFiles, "\n")
	if untrackedFiles != "" {
		for uf := range strings.SplitSeq(untrackedFiles, "\n") {
			if strings.HasPrefix(uf, BuildBuddyArtifactDir+"/") {
				continue
			}
			patch, err := diffUntrackedFile(uf)
			if err != nil {
				return nil, status.WrapError(err, "diff untracked file")
			}
			patches = append(patches, []byte(patch))
		}
	}

	return patches, nil
}

func getTermWidth() int {
	size, err := unix.IoctlGetWinsize(int(os.Stdout.Fd()), unix.TIOCGWINSZ)
	if err != nil || size.Col == 0 {
		return 80
	}
	return int(size.Col)
}

// splitLogBuffer converts a byte buffer from the log API into terminal rows.
func splitLogBuffer(buf []byte) []string {
	var lines []string

	termWidth := getTermWidth()
	for line := range strings.SplitSeq(string(buf), "\n") {
		for len(line) > termWidth {
			lines = append(lines, line[0:termWidth])
			line = line[termWidth:]
		}
		lines = append(lines, line)
	}
	return lines
}

func commonPrefixLineCount(a, b []string) int {
	n := min(len(a), len(b))
	for i := range n {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

// liveLogUpdate returns the number of previously printed terminal rows to
// remove, and the index in the current log buffer to start printing from.
func liveLogUpdate(previous, current []string) (deleteCount int, printFrom int) {
	commonPrefixLines := commonPrefixLineCount(previous, current)
	return len(previous) - commonPrefixLines, commonPrefixLines
}

type logChunk struct {
	id       string
	response *elpb.GetEventLogChunkResponse
}

func logChunkID(requestedChunkID string, response *elpb.GetEventLogChunkResponse) string {
	if response.GetLive() {
		return response.GetNextChunkId()
	}
	return requestedChunkID
}

// logStream tails an invocation's log via the streaming GetEventLog API,
// transparently reconnecting when the stream is dropped by a transient error
// (e.g. the app restarting during a deploy).
type logStream struct {
	ctx          context.Context
	client       bbspb.BuildBuddyServiceClient
	invocationID string

	stream bbspb.BuildBuddyService_GetEventLogClient
	// ID of the chunk the next received response corresponds to, mirroring
	// the server's read cursor. Responses do not identify their chunk, and
	// reconnects resume reading from this chunk.
	// TODO: this could be simplified if the server returned a chunk ID
	// with each response.
	chunkID string
}

func openLogStream(ctx context.Context, client bbspb.BuildBuddyServiceClient, invocationID string) (*logStream, error) {
	s := &logStream{ctx: ctx, client: client, invocationID: invocationID}
	if err := s.connect(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *logStream) connect() error {
	stream, err := s.client.GetEventLog(s.ctx, &elpb.GetEventLogChunkRequest{
		InvocationId: s.invocationID,
		ChunkId:      s.chunkID,
		MinLines:     100,
	})
	if err != nil {
		return err
	}
	s.stream = stream
	return nil
}

// Recv returns the next log chunk response along with the ID of the chunk it
// corresponds to. It returns io.EOF once the end of the log is reached.
func (s *logStream) Recv() (string, *elpb.GetEventLogChunkResponse, error) {
	l, err := retry.Do(s.ctx, &retry.Options{
		InitialBackoff:        500 * time.Millisecond,
		MaxBackoff:            10 * time.Second,
		Multiplier:            2,
		MaxRetries:            10,
		DontLogFailedAttempts: true,
	}, func(ctx context.Context) (*elpb.GetEventLogChunkResponse, error) {
		l, err := s.stream.Recv()
		if err == nil {
			return l, nil
		}
		if !isRetryableLogStreamError(ctx, err) {
			return nil, retry.NonRetryableError(err)
		}
		log.Warnf("Log stream interrupted, reconnecting: %s", err)
		// Reconnect so the next attempt reads from the new stream. If
		// reconnecting fails, stay on the broken stream: its next Recv
		// returns the same error, consuming another retry attempt.
		if err := s.connect(); err != nil {
			log.Debugf("Log stream reconnect failed: %s", err)
		}
		return nil, err
	})
	if err != nil {
		return "", nil, err
	}
	chunkID := s.chunkID
	if l.GetNextChunkId() != "" {
		s.chunkID = l.GetNextChunkId()
	}
	return chunkID, l, nil
}

// isRetryableLogStreamError reports whether the log stream should be
// reconnected after err instead of failing the run. Reconnecting is safe:
// the stream is read-only and resumes from the current chunk.
func isRetryableLogStreamError(ctx context.Context, err error) bool {
	if err == io.EOF || ctx.Err() != nil {
		return false
	}
	return !(status.IsNotFoundError(err) ||
		status.IsPermissionDeniedError(err) ||
		status.IsUnauthenticatedError(err) ||
		status.IsInvalidArgumentError(err) ||
		status.IsFailedPreconditionError(err) ||
		status.IsUnimplementedError(err) ||
		status.IsAlreadyExistsError(err) ||
		status.IsOutOfRangeError(err) ||
		status.IsDataLossError(err) ||
		// GetEventLog returns ResourceExhausted once a log hits its chunk
		// limit, which retrying cannot fix.
		status.IsResourceExhaustedError(err))
}

// streamLogs streams the logs with real-time progress updates. It uses ANSI
// escape sequences to delete and rewrite outdated progress messages
func streamLogs(ctx context.Context, bbClient bbspb.BuildBuddyServiceClient, invocationID string) error {
	// Disable printing input to the terminal, which could corrupt the log stream and break log de-duplication.
	defer resetTerminalStyles()
	restoreTerminalEcho, err := terminal.DisableEcho(os.Stdin)
	if err != nil {
		log.Warnf("Failed to disable terminal echo; typed input may interfere with remote log streaming: %s", err)
	} else {
		defer func() {
			if err := restoreTerminalEcho(); err != nil {
				log.Warnf("Failed to restore terminal echo: %s", err)
			}
		}()
	}

	// ID of the live chunk currently drawn on the terminal.
	liveChunkID := ""
	// Buffer of lines currently printed to the terminal, kept so redraws do
	// not reprint log lines that are already on screen.
	var liveLines []string

	drawChunk := func(chunk logChunk) {
		// Skip empty responses, which the server sends while waiting for log
		// chunks to be written. Drawing one would print a spurious blank row,
		// since splitLogBuffer returns one empty row for an empty buffer.
		if len(chunk.response.GetBuffer()) == 0 {
			return
		}
		logLines := splitLogBuffer(chunk.response.GetBuffer())
		// Index of the log to start printing from. If earlier lines are
		// already on screen, do not print them again.
		printFrom := 0

		// Are we redrawing the current live chunk?
		if liveChunkID == chunk.id {
			deleteCount := 0
			deleteCount, printFrom = liveLogUpdate(liveLines, logLines)
			if deleteCount > 0 {
				consoleCursorMoveUp(deleteCount)
				consoleCursorMoveBeginningLine()
				consoleDeleteLines(deleteCount)
			}
		} else if len(liveLines) > 0 {
			// If we're printing logs from a new chunk, delete volatile log lines
			// from the previous chunk.
			consoleCursorMoveUp(len(liveLines))
			consoleCursorMoveBeginningLine()
			consoleDeleteLines(len(liveLines))
		}

		if !chunk.response.GetLive() {
			liveChunkID = ""
			liveLines = nil
		} else {
			liveChunkID = chunk.id
			liveLines = logLines
		}

		for _, l := range logLines[printFrom:] {
			_, _ = os.Stdout.Write([]byte(l))
			_, _ = os.Stdout.Write([]byte("\n"))
		}
	}

	stream, err := openLogStream(ctx, bbClient, invocationID)
	if err != nil {
		return status.WrapError(err, "get event log")
	}

	// Chunks received but not yet drawn (see comment below re. flicker)
	var chunks []logChunk
	wasLive := false
	for {
		requestedChunkID, l, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return status.WrapError(err, "read log stream")
		}

		chunks = append(chunks, logChunk{id: logChunkID(requestedChunkID, l), response: l})
		// If the current chunk was live but is no longer then delay redraw
		// until the next chunk is retrieved. The "volatile" part of the
		// chunk moves to the next chunk when a chunk is finalized. Without
		// the delay, we would print the chunk without the volatile portion
		// which will look like a "flicker" once the volatile portion is
		// printed again.
		delayRedraw := wasLive && !l.GetLive()
		if !delayRedraw {
			for _, chunk := range chunks {
				drawChunk(chunk)
			}
			chunks = nil
		}
		wasLive = l.GetLive()
	}

	// The final chunk's redraw may have been delayed (see above) if it
	// finalized a previously live chunk. Flush anything still pending so the
	// last lines of the log are not dropped when the stream ends.
	for _, chunk := range chunks {
		drawChunk(chunk)
	}
	return nil
}

// printLogs prints logs for non-interactive mode, where we can't redraw the
// live chunk. Each chunk is printed only when it is finalized.
func printLogs(ctx context.Context, bbClient bbspb.BuildBuddyServiceClient, invocationID string) error {
	defer resetTerminalStyles()

	stream, err := openLogStream(ctx, bbClient, invocationID)
	if err != nil {
		return status.WrapError(err, "get event log")
	}

	for {
		_, l, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return status.WrapError(err, "read log stream")
		}
		// Live chunks are still subject to change; only print each chunk once
		// the server finalizes it, so lines are printed exactly once.
		if l.GetLive() {
			continue
		}
		os.Stdout.Write(l.GetBuffer())
	}
}

func downloadFile(ctx context.Context, bsClient bspb.ByteStreamClient, resourceName *digest.CASResourceName, outFile string, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(outFile), 0755); err != nil {
		return fmt.Errorf("create output dir for %q: %w", outFile, err)
	}
	out, err := os.Create(outFile)
	if err != nil {
		return fmt.Errorf("create output file %q: %w", outFile, err)
	}
	defer out.Close()
	if err := cachetools.GetBlob(ctx, bsClient, resourceName, out); err != nil {
		return status.WrapError(err, "download blob")
	}
	if err := out.Chmod(mode); err != nil {
		return fmt.Errorf("set permissions on output file %q: %w", outFile, err)
	}
	return nil
}

func lookupBazelInvocationOutputs(ctx context.Context, bbClient bbspb.BuildBuddyServiceClient, invocationID string) ([]*bespb.File, error) {
	var outputs []*bespb.File
	pageToken := ""
	for {
		rsp, err := bbClient.GetTarget(ctx, &trpb.GetTargetRequest{
			InvocationId: invocationID,
			// STATUS_UNSPECIFIED selects the artifact listing, the only group
			// with files. An unset status returns every group's metadata instead.
			Status:    cmnpb.Status_STATUS_UNSPECIFIED.Enum(),
			PageToken: pageToken,
		})
		if err != nil {
			return nil, status.WrapErrorf(err, "get targets for invocation %q", invocationID)
		}
		if len(rsp.GetTargetGroups()) != 1 {
			return nil, fmt.Errorf("expected one target group for invocation %q, got %d", invocationID, len(rsp.GetTargetGroups()))
		}
		g := rsp.GetTargetGroups()[0]
		for _, t := range g.GetTargets() {
			outputs = append(outputs, t.GetFiles()...)
		}
		// An invocation still being finalized can return an empty page with a
		// token pointing back at the same offset.
		unfinalized := g.GetNextPageToken() != "" && len(g.GetTargets()) == 0
		if unfinalized {
			log.Warnf("Invocation %q is still being finalized; downloaded outputs may be incomplete.", invocationID)
		}
		if g.GetNextPageToken() == "" || unfinalized {
			return outputs, nil
		}
		pageToken = g.GetNextPageToken()
	}
}

func bytestreamURIToResourceName(uri string) (*digest.CASResourceName, error) {
	u, err := url.Parse(uri)
	if err != nil {
		return nil, fmt.Errorf("parse bytestream uri %q: %w", uri, err)
	}
	r := strings.TrimPrefix(u.RequestURI(), "/")
	rn, err := digest.ParseDownloadResourceName(r)
	if err != nil {
		return nil, fmt.Errorf("parse bytestream resource name %q: %w", r, err)
	}
	return rn, nil
}

// TODO(vadim): add interactive progress bar for downloads
// TODO(vadim): parallelize downloads
func downloadOutputs(ctx context.Context, env environment.Env, mainOutputs []*bespb.File, runfiles []*bespb.Runfile, supportingDirs []*bespb.Tree, outputBaseDir string) (map[string]struct{}, error) {
	bsClient := env.GetByteStreamClient()

	var mainLocalArtifacts []string
	downloadedFiles := make(map[string]struct{})
	download := func(f *bespb.File, mode os.FileMode) (string, error) {
		r, err := bytestreamURIToResourceName(f.GetUri())
		if err != nil {
			return "", fmt.Errorf("resolve output uri for %q: %w", f.GetName(), err)
		}
		outFile := filepath.Join(outputBaseDir, BuildBuddyArtifactDir)
		for _, p := range f.GetPathPrefix() {
			outFile = filepath.Join(outFile, p)
		}
		outFile = filepath.Join(outFile, f.GetName())
		log.Debugf("Downloading output %q to %q with mode %s", f.GetName(), outFile, mode)
		if err := downloadFile(ctx, bsClient, r, outFile, mode); err != nil {
			return "", fmt.Errorf("download output %q: %w", f.GetName(), err)
		}
		downloadedFiles[filepath.Clean(outFile)] = struct{}{}
		return outFile, nil
	}
	for _, f := range mainOutputs {
		outFile, err := download(f, 0644)
		if err != nil {
			return nil, fmt.Errorf("download main output %q: %w", f.GetName(), err)
		}
		mainLocalArtifacts = append(mainLocalArtifacts, outFile)
	}
	// Runfiles are downloaded but not displayed to the user.
	for _, rf := range runfiles {
		mode := os.FileMode(0644)
		if rf.GetIsExecutable() {
			mode = 0755
		}
		if _, err := download(rf.GetFile(), mode); err != nil {
			return nil, fmt.Errorf("download runfile %q: %w", rf.GetFile().GetName(), err)
		}
	}
	for _, d := range supportingDirs {
		rn, err := bytestreamURIToResourceName(d.GetUri())
		if err != nil {
			return nil, fmt.Errorf("resolve supporting output dir uri %q: %w", d.GetName(), err)
		}
		tree := &repb.Tree{}
		if err := cachetools.GetBlobAsProto(ctx, bsClient, rn, tree); err != nil {
			return nil, fmt.Errorf("download supporting output dir metadata %q: %w", d.GetName(), err)
		}
		outDir := filepath.Join(outputBaseDir, BuildBuddyArtifactDir, d.GetName())
		if err := os.MkdirAll(outDir, 0755); err != nil {
			return nil, fmt.Errorf("create supporting output dir %q: %w", outDir, err)
		}
		if _, err := dirtools.DownloadTree(ctx, env, rn.GetInstanceName(), rn.GetDigestFunction(), tree, &dirtools.DownloadTreeOpts{RootDir: outDir}); err != nil {
			return nil, fmt.Errorf("download supporting output dir %q: %w", d.GetName(), err)
		}
	}

	// Format as relative paths with indentation for human consumption.
	var relArtifacts []string
	for _, a := range mainLocalArtifacts {
		rp, err := filepath.Rel(outputBaseDir, a)
		if err != nil {
			return nil, fmt.Errorf("compute relative artifact path for %q: %w", a, err)
		}
		relArtifacts = append(relArtifacts, "  "+rp)
	}
	if len(relArtifacts) > 0 {
		fmt.Printf("Downloaded artifacts:\n%s\n", strings.Join(relArtifacts, "\n"))
	}
	return downloadedFiles, nil
}

func downloadedExecutablePath(downloadedFiles map[string]struct{}, outputBaseDir, executablePath string) (string, error) {
	if executablePath == "" {
		return "", fmt.Errorf("run executable path is empty")
	}
	binPath := filepath.Join(outputBaseDir, BuildBuddyArtifactDir, executablePath)
	if _, ok := downloadedFiles[filepath.Clean(binPath)]; !ok {
		return "", fmt.Errorf("run executable %q was not downloaded", executablePath)
	}
	info, err := os.Lstat(binPath)
	if err != nil {
		return "", fmt.Errorf("locate downloaded executable %q: %w", binPath, err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("downloaded executable %q is not a regular file", binPath)
	}
	return binPath, nil
}

func hasSupportingRunfiles(runfiles []*bespb.Runfile, runfileDirectories []*bespb.Tree, executablePath string) bool {
	if len(runfileDirectories) > 0 {
		return true
	}
	executablePath = filepath.Clean(executablePath)
	for _, runfile := range runfiles {
		if filepath.Clean(runfile.GetFile().GetName()) != executablePath {
			return true
		}
	}
	return false
}

// envForLocalRun ensures a locally-run target (build-remotely-run-locally)
// resolves runfiles from the downloaded runfiles directory and sees the local
// Bazel workspace. The runfiles manifest contains absolute paths from the
// remote runner, and inherited runfiles and workspace variables may refer to
// the bb binary's own environment, so replace them with local values.
func envForLocalRun(env []string, runfilesDir, workspaceDir, workingDir string) []string {
	filteredEnv := make([]string, 0, len(env)+3)
	for _, entry := range env {
		name, _, _ := strings.Cut(entry, "=")
		switch name {
		case "RUNFILES_DIR", "RUNFILES_MANIFEST_FILE", "RUNFILES_MANIFEST_ONLY", "PYTHON_RUNFILES", "JAVA_RUNFILES", "BUILD_WORKSPACE_DIRECTORY", "BUILD_WORKING_DIRECTORY":
			continue
		}
		filteredEnv = append(filteredEnv, entry)
	}
	if runfilesDir != "" {
		filteredEnv = append(filteredEnv, "RUNFILES_DIR="+runfilesDir)
	}
	return append(filteredEnv,
		"BUILD_WORKSPACE_DIRECTORY="+workspaceDir,
		"BUILD_WORKING_DIRECTORY="+workingDir,
	)
}

// removeRunfilesManifests removes runfile manifests whose absolute paths refer to the
// remote runner. These manifests exist because we download the complete runfiles directory.
// Removing them ensures the executable will use the downloaded local runfiles directory instead.
func removeRunfilesManifests(binPath, runfilesDir string) error {
	manifestPaths := []string{
		filepath.Join(runfilesDir, "MANIFEST"),
		binPath + ".runfiles_manifest",
		binPath + ".exe.runfiles_manifest",
	}
	for _, path := range manifestPaths {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove runfiles manifest %q: %w", path, err)
		}
	}
	return nil
}

func getWorkingDirectory(workspaceFilePath string) (string, error) {
	repoRootPath, err := storage.RepoRootPath()
	if err != nil {
		return "", status.WrapError(err, "locate git repo root")
	}
	return workingDirectory(repoRootPath, workspaceFilePath)
}

func workingDirectory(repoRootPath, workspaceFilePath string) (string, error) {
	repoRootPath, err := filepath.Abs(repoRootPath)
	if err != nil {
		return "", status.WrapError(err, "compute repo root absolute path")
	}
	workspaceFilePath, err = filepath.Abs(workspaceFilePath)
	if err != nil {
		return "", status.WrapError(err, "compute bazel workspace absolute path")
	}
	workspaceDirPath := filepath.Dir(workspaceFilePath)
	relPath, err := filepath.Rel(repoRootPath, workspaceDirPath)
	if err != nil {
		return "", status.WrapError(err, "compute bazel workspace path relative to repo root")
	}
	relPath = filepath.Clean(relPath)
	if relPath == "." {
		return "", nil
	}
	if strings.Contains(relPath, "..") {
		return "", status.InvalidArgumentErrorf("bazel workspace %q is outside repo root %q", workspaceDirPath, repoRootPath)
	}
	return relPath, nil
}

func redactedRepoURL(repoURL string) string {
	// Tokens don't appear in SSH URLs, as they authenticate via SSH keys.
	// `StripRepoURLCredentials` can trigger false positives on the `git@` username prefix.
	if strings.HasPrefix(repoURL, "https://") || strings.HasPrefix(repoURL, "http://") {
		repoURL = git.StripRepoURLCredentials(repoURL)
	}
	return redact.RedactText(repoURL)
}

func redactedRunRequest(req *rnpb.RunRequest) (string, error) {
	redacted := req.CloneVT()
	if redacted.GetGitRepo() != nil {
		redacted.GitRepo.RepoUrl = redactedRepoURL(redacted.GetGitRepo().GetRepoUrl())
	}
	for i, header := range redacted.GetRemoteHeaders() {
		name, _, _ := strings.Cut(header, "=")
		redacted.RemoteHeaders[i] = name + "=REDACTED"
	}
	encoded, err := json.Marshal(redacted)
	if err != nil {
		return "", err
	}
	// Also redact sensitive values from the local environment, since they may be expanded into the command
	// via another flag, not just being passed as an env var.
	sensitiveValues := append(sensitiveEnvValues(req.GetEnv()), redact.CollectSensitiveEnvValues(os.Environ())...)
	return redact.RedactTextWithValues(string(encoded), sensitiveValues), nil
}

func sensitiveEnvValues(envVars map[string]string) []string {
	environ := make([]string, 0, len(envVars))
	for name, value := range envVars {
		environ = append(environ, name+"="+value)
	}
	return redact.CollectSensitiveEnvValues(environ)
}

// localRepoCredentials returns the git username and access token for repoURL's
// host from the local netrc file. It returns empty credentials if the repo
// credentials are already set with --env, or if the netrc file has no entry for
// the host.
func localRepoCredentials(repoURL string, envVars map[string]string) (user, token string, err error) {
	if envVars["REPO_TOKEN"] != "" {
		log.Debugf("REPO_TOKEN is set with --env; not reading credentials from netrc")
		return "", "", nil
	}
	u, err := git.NormalizeRepoURL(repoURL)
	if err != nil {
		return "", "", status.InvalidArgumentErrorf("parse repo URL %q: %s", redactedRepoURL(repoURL), err)
	}
	host := u.Hostname()
	creds, err := lookupNetrc(host)
	if err != nil {
		return "", "", status.UnavailableErrorf("read netrc: %s", err)
	}
	if creds == nil || creds.password == "" {
		log.Warnf("--forward_local_credentials is set, but no netrc credentials were found for %q", host)
		return "", "", nil
	}
	log.Debugf("Forwarding netrc credentials for %q to the remote runner", host)
	return creds.login, creds.password, nil
}

// secretEnvOverridesHeader returns a remote header that sets the given env vars
// on the remote runner as secrets, so that their values are redacted from logs.
// Values are base64-encoded so they may contain commas. Empty values are
// skipped.
func secretEnvOverridesHeader(envVars map[string]string) string {
	var encoded []string
	for _, name := range slices.Sorted(maps.Keys(envVars)) {
		if envVars[name] == "" {
			continue
		}
		encoded = append(encoded, base64.StdEncoding.EncodeToString([]byte(name+"="+envVars[name])))
	}
	return platform.OverrideHeaderPrefix + platform.SecretEnvOverridesBase64PropertyName + "=" + strings.Join(encoded, ",")
}

func Run(ctx context.Context, opts RunOpts, repoConfig *RepoConfig) (int, error) {
	env := real_environment.NewBatchEnv()

	// Handle interrupts to cancel the remote run.
	ctx, cancel := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer cancel()

	conn, err := grpc_client.DialSimple(opts.Server)
	if err != nil {
		return 1, status.UnavailableErrorf("could not connect to BuildBuddy remote bazel service %q: %s", opts.Server, err)
	}
	bbClient := bbspb.NewBuildBuddyServiceClient(conn)
	execClient := repb.NewExecutionClient(conn)

	envVars := make(map[string]string, 0)
	for _, envVar := range *envInput {
		// If a value was explicitly passed in, use that
		keyValArr := strings.SplitN(envVar, "=", 2)
		if len(keyValArr) == 2 {
			key := keyValArr[0]
			val := keyValArr[1]
			envVars[key] = val
			continue
		}

		// Otherwise pull the value from the local environment
		val := os.Getenv(envVar)
		envVars[envVar] = val
	}

	// If not explicitly set, try to set the default and base branch env vars,
	// because it will allow us to fallback to snapshots for those branches
	// if there is no snapshot for the current branch
	if !contains(envVars, "GIT_REPO_DEFAULT_BRANCH") {
		defaultBranch := strings.TrimPrefix(repoConfig.DefaultBranch, "refs/heads/")
		envVars["GIT_REPO_DEFAULT_BRANCH"] = defaultBranch
	}
	if !contains(envVars, "GIT_BASE_BRANCH") {
		// $GITHUB_BASE_REF is set on GitHub Action runners automatically.
		// It represents the name of the base ref for a pull request.
		envVars["GIT_BASE_BRANCH"] = os.Getenv("GITHUB_BASE_REF")
	}

	if *useSystemGitCredentials {
		envVars["USE_SYSTEM_GIT_CREDENTIALS"] = "1"
	}

	headers := slices.Clone(*remoteHeaders)
	if *forwardLocalCredentials {
		if *useSystemGitCredentials {
			return 1, status.InvalidArgumentError("--forward_local_credentials cannot be combined with --use_system_git_credentials")
		}
		repoUser, repoToken, err := localRepoCredentials(repoConfig.URL, envVars)
		if err != nil {
			return 1, err
		}
		if repoToken != "" {
			headers = append(headers, secretEnvOverridesHeader(map[string]string{
				"REPO_USER":  repoUser,
				"REPO_TOKEN": repoToken,
			}))
		}
	}

	platform, err := rexec.MakePlatform(*execPropsFlag...)
	if err != nil {
		return 1, status.InvalidArgumentErrorf("invalid exec properties - key value pairs must be separated by '=': %s", err)
	}

	reqOS := runtime.GOOS
	if *execOs != "" {
		reqOS = *execOs
	}
	reqArch := runtime.GOARCH
	if *execArch != "" {
		reqArch = *execArch
	}
	platform.Properties = append(platform.Properties, &repb.Platform_Property{
		Name:  "OSFamily",
		Value: reqOS,
	})
	platform.Properties = append(platform.Properties, &repb.Platform_Property{
		Name:  "Arch",
		Value: reqArch,
	})

	if *runFromSnapshot != "" {
		platform.Properties = append(platform.Properties, &repb.Platform_Property{
			Name:  "snapshot-key-override",
			Value: *runFromSnapshot,
		})
	}

	req := &rnpb.RunRequest{
		Name:             opts.Name,
		WorkingDirectory: opts.RelativeWorkspaceDir,
		GitRepo: &gitpb.GitRepo{
			RepoUrl:                 repoConfig.URL,
			UseSystemGitCredentials: *useSystemGitCredentials,
		},
		RepoState: &gitpb.RepoState{
			CommitSha: repoConfig.CommitSHA,
			Branch:    repoConfig.Ref,
		},
		ContainerImage: *containerImage,
		Env:            envVars,
		ExecProperties: platform.Properties,
		RemoteHeaders:  headers,
		RunRemotely:    *runRemotely,
		// In order to detect and notify on retry, this client will implement
		// retry behavior itself. Direct the server to not retry.
		DisableRetry: true,
		Steps: []*rnpb.Step{
			{
				Run: opts.Command,
			},
		},
		RunnerFlags: []string{fmt.Sprintf("--skip_auto_checkout=%v", *skipAutomaticCheckout)},
	}

	if *gitFetchDepth >= 0 {
		req.RunnerFlags = append(req.RunnerFlags, fmt.Sprintf("--git_fetch_depth=%d", *gitFetchDepth))
	}
	for _, filter := range *gitFetchFilters {
		req.RunnerFlags = append(req.RunnerFlags, "--git_fetch_filters="+filter)
	}
	if opts.CursesDisabled {
		// The bazel command won't redraw its output, so tell the server that
		// the runner's logs are append-only. The server then finalizes each
		// runner log line as soon as it ends, matching the inner build.
		req.RunnerFlags = append(req.RunnerFlags, "--append_only_output")
	}

	req.GetRepoState().Patch = append(req.GetRepoState().Patch, repoConfig.Patches...)

	if *timeout != 0 {
		req.Timeout = timeout.String()
	}

	if log.DebugEnabled() {
		if encodedReq, err := redactedRunRequest(req); err != nil {
			log.Debugf("Failed to marshall req: %s", err)
		} else {
			log.Debugf("Run request: %s", encodedReq)
		}
	}
	log.Printf("\nWaiting for available remote runner...\n")

	retry := !*disableRetry
	retryCount := 0

	var inRsp *inpb.GetInvocationResponse
	var executeResponse *repb.ExecuteResponse
	var latestErr error
	for {
		inRsp, executeResponse, latestErr = attemptRun(ctx, bbClient, execClient, req)

		// Handle known error conditions.
		if latestErr != nil {
			if error_util.IsSnapshotNotFoundError(latestErr) {
				log.Warnf("The requested snapshot was not found. It may have expired from the cache. Aborting...")
				return 1, nil
			} else if error_util.IsRequestedExecutorNotFoundError(latestErr) {
				log.Warnf("The requested executor ID was not found. The executor may have been killed. Aborting...")
				return 1, nil
			}
		}

		if latestErr == nil ||
			!rexec.Retryable(latestErr) ||
			status.IsPermissionDeniedError(latestErr) ||
			status.IsDeadlineExceededError(latestErr) ||
			ctx.Err() != nil {
			retry = false
		}

		if !retry || retryCount >= maxRetries {
			break
		}

		log.Warnf("Remote run failed due to a transient error. Retrying: %s", latestErr)
		retryCount++
	}
	if *invocationIDFile != "" && len(inRsp.GetInvocation()) > 0 && inRsp.GetInvocation()[0].GetInvocationId() != "" {
		if err := os.WriteFile(*invocationIDFile, []byte(inRsp.GetInvocation()[0].GetInvocationId()), 0644); err != nil {
			log.Warnf("Failed to write invocation_id_file: %s", err)
		} else {
			log.Debugf("Wrote invocation ID to %q", *invocationIDFile)
		}
	}

	if latestErr != nil {
		return 1, latestErr
	}

	childIID := ""
	runfilesRoot := ""
	var runfiles []*bespb.Runfile
	var runfileDirectories []*bespb.Tree
	var defaultRunArgs []string
	executablePath := ""
	for _, e := range inRsp.GetInvocation()[0].GetEvent() {
		if _, ok := e.GetBuildEvent().GetPayload().(*bespb.BuildEvent_ChildInvocationCompleted); ok {
			childIID = e.GetBuildEvent().GetId().GetChildInvocationCompleted().GetInvocationId()
		}
		if opts.RunOutputLocally {
			if rta, ok := e.GetBuildEvent().GetPayload().(*bespb.BuildEvent_RunTargetAnalyzed); ok {
				runfilesRoot = rta.RunTargetAnalyzed.GetRunfilesRoot()
				runfiles = rta.RunTargetAnalyzed.GetRunfileEntries()
				runfileDirectories = rta.RunTargetAnalyzed.GetRunfileDirectories()
				defaultRunArgs = rta.RunTargetAnalyzed.GetArguments()
				executablePath = rta.RunTargetAnalyzed.GetExecutablePath()
			}
		}
	}

	exitCode := int(executeResponse.GetResult().GetExitCode())
	if opts.FetchOutputs && exitCode == 0 {
		if childIID != "" {
			conn, err := grpc_client.DialSimple(opts.Server)
			if err != nil {
				return 1, fmt.Errorf("dial sidecar: %w", err)
			}
			env.SetByteStreamClient(bspb.NewByteStreamClient(conn))
			env.SetContentAddressableStorageClient(repb.NewContentAddressableStorageClient(conn))

			// For build-remotely run-locally, the main output is the executable and will be included
			// by the ci_runner in the runfiles entries, so doesn't need to be explicitly downloaded as a
			// `mainOutput`. (Even though the executable's path is not
			// within the runfiles directory, we do this to ensure it is always uploaded to the cache).
			var mainOutputs []*bespb.File
			if !opts.RunOutputLocally {
				mainOutputs, err = lookupBazelInvocationOutputs(ctx, bbClient, childIID)
				if err != nil {
					return 1, fmt.Errorf("lookup invocation outputs for %q: %w", childIID, err)
				}
			}
			outputsBaseDir := opts.AbsLocalWorkspaceDir
			downloadedFiles, err := downloadOutputs(ctx, env, mainOutputs, runfiles, runfileDirectories, outputsBaseDir)
			if err != nil {
				return 1, fmt.Errorf("download invocation outputs for %q: %w", childIID, err)
			}
			if opts.RunOutputLocally {
				binPath, err := downloadedExecutablePath(downloadedFiles, outputsBaseDir, executablePath)
				if err != nil {
					return 1, err
				}
				absBinPath, err := filepath.Abs(binPath)
				if err != nil {
					return 1, fmt.Errorf("compute absolute path for %q: %w", binPath, err)
				}
				if err := os.Chmod(absBinPath, 0755); err != nil {
					return 1, fmt.Errorf("prepare binary %q for execution: %w", absBinPath, err)
				}

				// Targets without runfiles, such as executable genrules, should run from
				// the directory where remote Bazel was invoked. For targets with
				// runfiles, use the working directory from Bazel's run script, mapped
				// into the downloaded runfiles tree.
				runfilesWorkDir := opts.AbsLocalWorkingDirectory
				runfilesDir := ""
				if runfilesRoot != "" && hasSupportingRunfiles(runfiles, runfileDirectories, executablePath) {
					runfilesWorkDir, err = filepath.Abs(filepath.Join(outputsBaseDir, BuildBuddyArtifactDir, runfilesRoot))
					if err != nil {
						return 1, fmt.Errorf("compute absolute runfiles working directory: %w", err)
					}
					// runfilesDir is the absolute path to the downloaded runfiles directory.
					// This is one level up from the working directory `runfilesWorkDir`.
					runfilesDir = filepath.Dir(runfilesWorkDir)
					info, err := os.Stat(runfilesDir)
					if err != nil {
						return 1, fmt.Errorf("locate downloaded runfiles directory %q: %w", runfilesDir, err)
					}
					if !info.IsDir() {
						return 1, fmt.Errorf("downloaded runfiles path %q is not a directory", runfilesDir)
					}
					if err := removeRunfilesManifests(absBinPath, runfilesDir); err != nil {
						return 1, err
					}
				}

				execArgs := defaultRunArgs
				// Pass through extra arguments (-- --foo=bar) from the command line.
				execArgs = append(execArgs, opts.ExecArgs...)
				log.Printf("Running downloaded executable %q locally (working directory %q)", absBinPath, runfilesWorkDir)
				cmd := exec.CommandContext(ctx, absBinPath, execArgs...)
				cmd.Dir = runfilesWorkDir
				cmd.Env = envForLocalRun(os.Environ(), runfilesDir, opts.AbsLocalWorkspaceDir, opts.AbsLocalWorkingDirectory)
				cmd.Stdout = os.Stdout
				cmd.Stderr = os.Stderr
				err = cmd.Run()
				if e, ok := err.(*exec.ExitError); ok {
					return e.ExitCode(), nil
				} else if err != nil {
					return 1, fmt.Errorf("run local output %q: %w", binPath, err)
				}
				return 0, nil
			}
		} else {
			log.Warnf("Cannot download outputs - no child invocations found")
		}
	}

	return exitCode, nil
}

func attemptRun(ctx context.Context, bbClient bbspb.BuildBuddyServiceClient, execClient repb.ExecutionClient, req *rnpb.RunRequest) (*inpb.GetInvocationResponse, *repb.ExecuteResponse, error) {
	var inRsp *inpb.GetInvocationResponse
	var execRsp *repb.ExecuteResponse

	rsp, err := bbClient.Run(ctx, req)
	if err != nil {
		return nil, nil, status.WrapError(err, "start remote run")
	}
	iid := rsp.GetInvocationId()

	// If the remote bazel process is canceled or killed, cancel the remote run
	isInvocationRunning := true
	defer func() {
		if !isInvocationRunning {
			return
		}

		// Use a non-cancelled context to ensure the remote executions are
		// canceled
		_, err = bbClient.CancelExecutions(context.WithoutCancel(ctx), &inpb.CancelExecutionsRequest{
			InvocationId: iid,
		})
		if err != nil {
			log.Warnf("Failed to cancel remote run: %s", err)
		}
	}()

	interactive := terminal.IsTTY(os.Stdin) && terminal.IsTTY(os.Stderr)
	if interactive {
		if err := streamLogs(ctx, bbClient, iid); err != nil {
			return nil, nil, status.WrapError(err, "streaming logs")
		}
	} else {
		if err := printLogs(ctx, bbClient, iid); err != nil {
			return nil, nil, status.WrapError(err, "streaming logs")
		}
	}
	isInvocationRunning = false

	eg := errgroup.Group{}
	eg.Go(func() error {
		var err error
		inRsp, err = bbClient.GetInvocation(ctx, &inpb.GetInvocationRequest{Lookup: &inpb.InvocationLookup{InvocationId: iid}})
		if err != nil {
			return status.WrapErrorf(err, "get invocation %q", iid)
		}
		if len(inRsp.GetInvocation()) == 0 {
			return fmt.Errorf("invocation not found")
		}
		return nil
	})
	eg.Go(func() error {
		execution, err := retry.Do(ctx, &retry.Options{
			InitialBackoff: 500 * time.Millisecond,
			MaxBackoff:     5 * time.Second,
			Multiplier:     2,
			// Failed attempts are expected here since we're polling for
			// existence.
			DontLogFailedAttempts: true,
		}, func(ctx context.Context) (*espb.GetExecutionResponse, error) {
			execution, err := bbClient.GetExecution(ctx, &espb.GetExecutionRequest{ExecutionLookup: &espb.ExecutionLookup{
				InvocationId: iid,
			}})
			if err != nil {
				log.Debugf("ci_runner execution not found, retrying...: %s", err)
				return nil, fmt.Errorf("could not retrieve ci_runner execution: %w", err)
			}
			if len(execution.GetExecution()) == 0 {
				log.Debugf("ci_runner execution not found, retrying...: %s", err)
				return nil, fmt.Errorf("ci_runner execution not found")
			}
			return execution, nil
		})
		if err != nil {
			return err
		}
		executionID := execution.GetExecution()[0].GetExecutionId()
		waitExecutionStream, err := execClient.WaitExecution(ctx, &repb.WaitExecutionRequest{
			Name: executionID,
		})
		if err != nil {
			return fmt.Errorf("wait execution: %w", err)
		}
		rsp, err := rexec.Wait(rexec.NewRetryingStream(ctx, execClient, waitExecutionStream, executionID))
		if err != nil {
			return fmt.Errorf("wait execution: %w", err)
		} else if rsp.Err != nil {
			return fmt.Errorf("wait execution: %w", rsp.Err)
		} else if rsp.ExecuteResponse.GetResult() == nil {
			return fmt.Errorf("empty execute response from WaitExecution: %v", rsp.ExecuteResponse.GetStatus())
		}
		execRsp = rsp.ExecuteResponse
		return nil
	})

	err = eg.Wait()
	if err != nil {
		return nil, nil, fmt.Errorf("wait for run result: %w", err)
	}

	return inRsp, execRsp, nil
}

func normalizeGRPCTarget(target string) string {
	if strings.HasPrefix(target, "grpc://") || strings.HasPrefix(target, "grpcs://") {
		return target
	}
	return "grpcs://" + target
}

// getRemoteRunnerTarget returns the remote runner target to use.
// If --remote_runner was passed on the command line, that value is used.
// Otherwise, BUILDBUDDY_REMOTE_RUNNER is checked. If neither is set, the
// default target is used.
func getRemoteRunnerTarget(commandLineArgs []string) string {
	if runner := arg.Get(commandLineArgs, "remote_runner"); runner != "" {
		return runner
	}
	if env := os.Getenv("BUILDBUDDY_REMOTE_RUNNER"); env != "" {
		return env
	}
	return *remoteRunner
}

func HandleRemoteBazel(commandLineArgs []string) (int, error) {
	runner := normalizeGRPCTarget(getRemoteRunnerTarget(commandLineArgs))

	commandLineArgs, err := parseRemoteCliFlags(commandLineArgs)
	if err != nil {
		return 1, status.WrapError(err, "parse cli flags")
	}

	tempDir, err := os.MkdirTemp("", "buildbuddy-cli-*")
	if err != nil {
		return 1, fmt.Errorf("create temp dir: %w", err)
	}
	defer func() {
		os.RemoveAll(tempDir)
	}()

	ctx := context.Background()
	repoConfig, err := Config()
	if err != nil {
		return 1, status.WrapError(err, "remote config")
	}

	wsFilePath, err := bazel.FindWorkspaceFile(".")
	if err != nil {
		return 1, status.WrapError(err, "finding workspace")
	}
	workingDirectory, err := getWorkingDirectory(wsFilePath)
	if err != nil {
		return 1, status.WrapError(err, "determine working directory")
	}
	localWorkingDirectory, err := os.Getwd()
	if err != nil {
		return 1, status.WrapError(err, "determine local working directory")
	}

	cmd := ""
	remoteRunName := "remote run"
	apiKey := ""
	fetchOutputs := false
	runOutputLocally := false
	var localExecArgs []string
	cursesDisabled := false
	if *script != "" {
		cmd = *script

		// Read API key from command line if it is set.
		apiKey = arg.Get(commandLineArgs, "remote_header=x-buildbuddy-api-key")
	} else {
		// If no script passed in, parse the bazel command to run from the command line.
		bazelArgs, execArgs, bazelOpts, err := parseArgs(commandLineArgs)
		if err != nil {
			return 1, status.WrapError(err, "parse args")
		}
		cursesDisabled = bazelOpts.CursesDisabled

		// Read API key from command line if it is set.
		apiKey = arg.Get(bazelArgs, "remote_header=x-buildbuddy-api-key")

		bazelCmd, _ := bazel_command.GetCommandAndIndex(bazelArgs)
		if bazelCmd == "build" || (bazelCmd == "run" && !*runRemotely) {
			fetchOutputs = true
			if bazelCmd == "run" {
				runOutputLocally = true
			}
		}

		remoteRunName = fmt.Sprintf("remote %s %s", bazelCmd, parser.GetFirstTargetPattern(bazelArgs))

		// If we are running the target locally, remove the exec arguments for now,
		// and append them when we actually run it
		if runOutputLocally {
			cmd = fmt.Sprintf("bazel %s", quoteRemoteBazelArgs(bazelArgs))
			localExecArgs = execArgs
		} else {
			cmd = fmt.Sprintf("bazel %s", shlex.Quote(arg.JoinExecutableArgs(bazelArgs, execArgs)...))
		}
	}

	// If an API key was not set in the command line, attempt to read from config.
	if apiKey == "" {
		apiKey, err = login.GetAPIKey()
		if err != nil {
			log.Warnf("Failed to enter login flow. Manually trigger with `bb login` or add an API key to your remote bazel run with `--remote_header=x-buildbuddy-api-key=XXX`.")
			return 1, fmt.Errorf("get api key: %w", err)
		}
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "x-buildbuddy-api-key", apiKey)

	exitCode, err := Run(ctx, RunOpts{
		Server:                   runner,
		Name:                     remoteRunName,
		Command:                  cmd,
		RunOutputLocally:         runOutputLocally,
		ExecArgs:                 localExecArgs,
		CursesDisabled:           cursesDisabled,
		RelativeWorkspaceDir:     workingDirectory,
		FetchOutputs:             fetchOutputs,
		AbsLocalWorkspaceDir:     filepath.Dir(wsFilePath),
		AbsLocalWorkingDirectory: localWorkingDirectory,
	}, repoConfig)
	if err != nil && strings.Contains(err.Error(), "context canceled") {
		return exitCode, nil
	}
	return exitCode, err
}

// parseArgs returns the bazel and executable args to run on the remote runner,
// and settings read from the user's bazel args.
func parseArgs(commandLineArgs []string) ([]string, []string, bazelArgOptions, error) {
	bazelArgs, execArgs := arg.SplitExecutableArgs(commandLineArgs)

	var err error
	bazelArgs, err = parser.CanonicalizeArgs(bazelArgs)
	if err != nil {
		return nil, nil, bazelArgOptions{}, fmt.Errorf("canonicalize bazel args: %w", err)
	}
	// Read the user's args before adding configs that are only defined on the
	// remote runner, which would fail to expand locally.
	opts := bazelArgOptions{
		CursesDisabled: bazelCursesDisabled(bazelArgs),
	}

	// Because Remote Bazel just forwards the command to a remote runner, it
	// doesn't need to expand --config and --bazelrc flags for an internal view of resolved flags.
	// (Attempting to use the parser would actually fail, because we add --config flags that
	// are only defined on the remote runners.)
	bazelArgsStruct, err := arg.NewBazelArgsNoResolve(bazelArgs)
	if err != nil {
		return nil, nil, bazelArgOptions{}, fmt.Errorf("parse bazel args: %w", err)
	}
	// Ensure all bazel remote runs use the remote cache.
	// The goal is to keep remote workloads close to our servers, so use the same
	// app backend as the remote runner.
	if _, err := bazelArgsStruct.Pop("bes_backend"); err != nil {
		return nil, nil, bazelArgOptions{}, fmt.Errorf("remove BES backend: %w", err)
	}
	if _, err := bazelArgsStruct.Pop("remote_cache"); err != nil {
		return nil, nil, bazelArgOptions{}, fmt.Errorf("remove remote cache: %w", err)
	}
	extraArgs := []string{
		"--config=buildbuddy_bes_backend",
		"--config=buildbuddy_bes_results_url",
		"--config=buildbuddy_remote_cache",
	}
	var requiredArgs []string

	// If the CLI needs to fetch build outputs, make sure the remote runner uploads them.
	bazelCmd := bazelArgsStruct.GetCommand()
	if (!*runRemotely && bazelCmd == "run") || bazelCmd == "build" {
		requiredArgs = append(requiredArgs,
			"--remote_upload_local_results",
		)
	}
	// To support building the target on the remote runner and running it locally,
	// have Bazel write out a run script using the --script_path flag so we can
	// extract run options (i.e. args, runfile information) from the generated run script.
	if !*runRemotely && bazelCmd == "run" {
		requiredArgs = append(requiredArgs, runScriptPathFlag)
	}
	// --curses=no may come from local rc files that the remote runner doesn't
	// have (e.g. a git-ignored user.bazelrc), so pass it explicitly. This keeps
	// the remote bazel output consistent with --append_only_output.
	if opts.CursesDisabled {
		requiredArgs = append(requiredArgs, "--curses=no")
	}
	for _, extraArg := range extraArgs {
		if err := bazelArgsStruct.Prepend(extraArg); err != nil {
			return nil, nil, bazelArgOptions{}, fmt.Errorf("add remote bazel arg: %w", err)
		}
	}
	// These flags are required for fetching or locally running outputs, so append
	// them after user flags and config expansions to ensure they take precedence.
	for _, requiredArg := range requiredArgs {
		if err := bazelArgsStruct.Append(requiredArg); err != nil {
			return nil, nil, bazelArgOptions{}, fmt.Errorf("add required remote bazel arg: %w", err)
		}
	}

	return bazelArgsStruct.Forwarded(), execArgs, opts, nil
}

// bazelCursesDisabled returns whether bazel runs the command in args with
// --curses=no, after applying the local rc files.
func bazelCursesDisabled(args []string) bool {
	parsedArgs, err := parser.ParseArgs(args)
	if err != nil {
		log.Debugf("Could not parse args to read --curses: %s", err)
		return false
	}
	resolvedArgs, err := parser.ResolveArgs(parsedArgs)
	if err != nil {
		log.Debugf("Could not read rc files to read --curses: %s", err)
		return false
	}
	curses, err := parser.GetBazelCommandOptionVal(resolvedArgs, "curses")
	if err != nil {
		log.Debugf("Could not read --curses: %s", err)
		return false
	}
	return curses == "no"
}

// quoteRemoteBazelArgs quotes Bazel args for the remote shell so that the command will be correctly parsed by the shell
// command line.
func quoteRemoteBazelArgs(args []string) string {
	quoted := make([]string, 0, len(args))
	for _, arg := range args {
		// The run script path flag contains an env var that we *want* expanded on the remote runner.
		// We do not want to use shlex.Quote, which explicitly prevents env var expansion.
		if path, ok := strings.CutPrefix(arg, "--script_path="); ok {
			runnerRoot := "$BUILDBUDDY_CI_RUNNER_ROOT_DIR"
			if relativePath, ok := strings.CutPrefix(path, runnerRoot+"/"); ok {
				quoted = append(quoted, `--script_path="`+runnerRoot+`"`+shlex.Quote("/"+relativePath))
				continue
			}
		}
		quoted = append(quoted, shlex.Quote(arg))
	}
	return strings.Join(quoted, " ")
}

// parseRemoteCliFlags parses flags that affect configuration of remote bazel.
// These flags are defined in `RemoteFlagset`.
//
// These flags are expected to be set between the `remote` command and the bazel
// command. Ex. bb remote <--remote_cli_flag> build //...
//
// If there are bazel startup flags set (also set before the bazel command),
// the remote cli flags and startup flags can be mixed in any order and will still
// be parsed correctly.
// Ex. bb remote <--remote_cli_flag> <--startup_flag> <--remote_cli_flag> build //...
//
// Return the list of original args with all remote cli flags removed.
func parseRemoteCliFlags(args []string) ([]string, error) {
	// Discard flag parse error logging because it's very verbose if you parse
	// a flag not in RemoteFlagset, but we might expect that if bazel startup flags
	// are set
	RemoteFlagset.SetOutput(io.Discard)

	runBashScript := false
	for _, a := range args {
		if strings.HasPrefix(a, "--script") {
			runBashScript = true
			break
		}
	}

	endParsingIndex := len(args)
	if !runBashScript {
		// Stop parsing flags when we reach the bazel command
		_, bazelCmdIdx := bazel_command.GetCommandAndIndex(args)
		if bazelCmdIdx == -1 {
			return nil, status.InvalidArgumentErrorf("no bazel command passed to run remotely")
		}
		endParsingIndex = bazelCmdIdx
	}

	unparsedArgs := args[:endParsingIndex]
	for len(unparsedArgs) > 0 {
		err := RemoteFlagset.Parse(unparsedArgs)
		if err == nil {
			// flagset.Args() contains the list of any unparsed arguments
			// Keep parsing them in a loop until we process all the args
			remainingArgs := RemoteFlagset.Args()

			// If the flag parser didn't consume any arguments (which can happen if there's an unexpected syntax error),
			// return an error so there's not an infinite loop.
			if len(remainingArgs) == len(unparsedArgs) {
				return nil, status.InvalidArgumentErrorf("unexpected argument %q before bazel command; use `bb remote <bazel command> ...` (for example, `bb remote build //...`)", remainingArgs[0])
			}
			unparsedArgs = remainingArgs
		} else {
			// Parsing undefined flags could happen if there are bazel startup flags set
			// Remove them from the list of unparsed arguments and keep parsing
			// remaining args.
			if strings.Contains(err.Error(), "flag provided but not defined") {
				// Remove the unrecognized flag and keep trying to parse
				unparsedArgs = unparsedArgs[1:]

				// Startup flags could be set in the format `--flag value`.
				// flagset.Parse() won't process arg lists not starting with a flag,
				// so remove any floating value arguments.
				if len(unparsedArgs) > 0 && !strings.HasPrefix(unparsedArgs[0], "-") {
					unparsedArgs = unparsedArgs[1:]
				}
			} else {
				return nil, fmt.Errorf("parse remote flags: %w", err)
			}
		}
	}

	// Remove all cli flags from the arg list
	argsRemoteFlagsRemoved := args[:endParsingIndex]
	RemoteFlagset.VisitAll(func(f *flag.Flag) {
		// Certain flags with slice values can be passed multiple times.
		// Remove all instances.
		flagVal := "start"
		for flagVal != "" {
			flagVal, argsRemoteFlagsRemoved = arg.Pop(argsRemoteFlagsRemoved, f.Name)
		}
	})

	// Add back in the bazel command and any subsequent flags
	argsRemoteFlagsRemoved = append(argsRemoteFlagsRemoved, args[endParsingIndex:]...)
	return argsRemoteFlagsRemoved, nil
}

func contains(m map[string]string, elem string) bool {
	_, ok := m[elem]
	return ok
}
