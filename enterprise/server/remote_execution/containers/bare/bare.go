package bare

import (
	"bytes"
	"context"
	"flag"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/commandutil"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/container"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oci"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/procstats"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/util/rexec"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
)

var (
	enableStats    = flag.Bool("executor.bare.enable_stats", true, "Whether to enable stats for bare command execution.")
	enableLogFiles = flag.Bool("executor.bare.enable_log_files", false, "Whether to send bare runner output to log files for debugging. These files are stored adjacent to the task directory and are deleted when the task is complete.")
	enableTmpdir   = flag.Bool("executor.bare.enable_tmpdir", true, "If provided, set a default TMPDIR in each command's environment variables to a temporary directory provisioned for each task.")
)

type Opts struct {
	// EnableStats specifies whether to collect stats while the command is
	// in progress.
	EnableStats bool

	// EnableTmpdir specifies whether to set TMPDIR in each command's
	// environment variables to a temporary directory provisioned for each
	// task. The directory will be removed when the task is complete.
	EnableTmpdir bool
}

type Provider struct {
}

func (p *Provider) New(ctx context.Context, _ *container.Init) (container.CommandContainer, error) {
	opts := &Opts{
		EnableStats:  *enableStats,
		EnableTmpdir: *enableTmpdir,
	}
	return NewBareCommandContainer(opts), nil
}

// bareCommandContainer executes commands directly, without any isolation
// between containers.
type bareCommandContainer struct {
	opts    *Opts
	signal  chan syscall.Signal
	workDir string
	tmpDir  string
}

func NewBareCommandContainer(opts *Opts) container.CommandContainer {
	return &bareCommandContainer{
		opts:   opts,
		signal: make(chan syscall.Signal, 1),
	}
}

func (c *bareCommandContainer) IsolationType() string {
	return "bare"
}

func (c *bareCommandContainer) ExecutionWritesHostWorkspace() bool {
	return true
}

func (c *bareCommandContainer) Run(ctx context.Context, command *repb.Command, workDir string, creds oci.Credentials) *interfaces.CommandResult {
	if err := c.Create(ctx, workDir); err != nil {
		return commandutil.ErrorResult(err)
	}
	return c.exec(ctx, command, workDir, nil /*=stdio*/)
}

func (c *bareCommandContainer) Create(ctx context.Context, workDir string) error {
	c.workDir = workDir
	if c.opts.EnableTmpdir {
		// Create a temp dir as a sibling of the workdir.
		c.tmpDir = workDir + ".tmp"
		if err := os.MkdirAll(c.tmpDir, 0755); err != nil {
			return status.UnavailableErrorf("failed to create tempdir: %s", err)
		}
	}
	return nil
}

func (c *bareCommandContainer) Exec(ctx context.Context, cmd *repb.Command, stdio *interfaces.Stdio) *interfaces.CommandResult {
	return c.exec(ctx, cmd, c.workDir, stdio)
}

func (c *bareCommandContainer) Signal(ctx context.Context, sig syscall.Signal) error {
	select {
	case c.signal <- sig:
		return nil
	default:
		return status.UnavailableErrorf("failed to send signal %q: channel buffer is full", sig)
	}
}

func (c *bareCommandContainer) exec(ctx context.Context, cmd *repb.Command, workDir string, stdio *interfaces.Stdio) (result *interfaces.CommandResult) {
	var statsListener procstats.Listener
	var statsTracker *container.UsageStats
	if c.opts.EnableStats {
		statsTracker = container.NewUsageStats()
		statsListener = statsTracker.Update
	}

	if *enableLogFiles {
		stdoutPath := workDir + ".stdout"
		stdoutFile, err := os.Create(stdoutPath)
		if err != nil {
			return commandutil.ErrorResult(status.UnavailableErrorf("create stdout log file: %s", err))
		}
		defer stdoutFile.Close()
		defer os.Remove(stdoutPath)

		stderrPath := workDir + ".stderr"
		stderrFile, err := os.Create(stderrPath)
		if err != nil {
			return commandutil.ErrorResult(status.UnavailableErrorf("create stderr log file: %s", err))
		}
		defer stderrFile.Close()
		defer os.Remove(stderrPath)

		if stdio == nil {
			stdio = &interfaces.Stdio{}
		}
		// We want to set stdio.{Stdout,Stderr} in order to write to log files.
		// But setting stdout/stderr disables the default buffering behavior
		// (into the CommandResult Stdout/Stderr fields). So we need to manually
		// buffer stdout/stderr here.
		if stdio.Stdout == nil {
			stdoutBuf := &bytes.Buffer{}
			stdio.Stdout = stdoutBuf
			defer func() { result.Stdout = stdoutBuf.Bytes() }()
		}
		if stdio.Stderr == nil {
			stderrBuf := &bytes.Buffer{}
			stdio.Stderr = stderrBuf
			defer func() { result.Stderr = stderrBuf.Bytes() }()
		}
		stdio.Stdout = io.MultiWriter(stdio.Stdout, stdoutFile)
		stdio.Stderr = io.MultiWriter(stdio.Stderr, stderrFile)
	}

	// Set TMPDIR if not already set.
	if c.tmpDir != "" {
		// Make sure TMPDIR path is absolute.
		tmpDirAbsPath, err := filepath.Abs(c.tmpDir)
		if err != nil {
			return commandutil.ErrorResult(status.UnavailableErrorf("make TMPDIR absolute: %s", err))
		}
		if _, ok := rexec.LookupEnv(cmd.EnvironmentVariables, tmpdirEnvironmentVariableName); !ok {
			cmd = cmd.CloneVT()
			cmd.EnvironmentVariables = append(cmd.EnvironmentVariables, &repb.Command_EnvironmentVariable{
				Name:  tmpdirEnvironmentVariableName,
				Value: tmpDirAbsPath,
			})
		}
	}

	result = commandutil.RunWithOpts(ctx, cmd, &commandutil.RunOpts{
		Dir:           filepath.Join(workDir, cmd.GetWorkingDirectory()),
		StatsListener: statsListener,
		Stdio:         stdio,
		Signal:        c.signal,
	})
	if statsTracker != nil {
		// commandutil may augment the final CPU and memory values using
		// platform-specific process accounting after the last listener update.
		// Record that reading even if the command finished before the first poll.
		if result.UsageStats != nil {
			statsTracker.Update(result.UsageStats)
		}
		trackedStats := statsTracker.TaskStats()
		trackedStats.CpuNanos = max(trackedStats.GetCpuNanos(), result.UsageStats.GetCpuNanos())
		trackedStats.PeakMemoryBytes = max(trackedStats.GetPeakMemoryBytes(), result.UsageStats.GetPeakMemoryBytes())
		trackedStats.MemoryBytes = result.UsageStats.GetMemoryBytes()
		result.UsageStats = trackedStats
	}
	return result
}

func (c *bareCommandContainer) IsImageCached(ctx context.Context) (bool, error) { return false, nil }
func (c *bareCommandContainer) PullImage(ctx context.Context, creds oci.Credentials) error {
	return nil
}
func (c *bareCommandContainer) Start(ctx context.Context) error { return nil }

func (c *bareCommandContainer) Remove(ctx context.Context) error {
	if c.tmpDir != "" {
		if err := os.RemoveAll(c.tmpDir); err != nil {
			return status.UnavailableErrorf("failed to remove tempdir: %s", err)
		}
		c.tmpDir = ""
	}
	return nil
}

func (c *bareCommandContainer) Pause(ctx context.Context) error   { return nil }
func (c *bareCommandContainer) Unpause(ctx context.Context) error { return nil }

func (c *bareCommandContainer) UnreclaimableHostMemoryBytes(ctx context.Context) (*int64, error) {
	return nil, nil
}
