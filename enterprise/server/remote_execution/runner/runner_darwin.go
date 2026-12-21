//go:build darwin && !ios

package runner

import (
	"context"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/container"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/containers/bare"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/containers/sandbox"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/executorplatform"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
)

func genericVMShapeCPUs(*scpb.TaskSize) int64 {
	return 0
}

func (p *pool) registerContainerProviders(ctx context.Context, providers map[platform.ContainerType]container.Provider, executor *executorplatform.ExecutorProperties) error {
	if executor.SupportsIsolation(platform.SandboxContainerType) {
		providers[platform.SandboxContainerType] = &sandbox.Provider{}
	}

	if executor.SupportsIsolation(platform.BareContainerType) {
		providers[platform.BareContainerType] = &bare.Provider{}
	}

	return nil
}

func (r *taskRunner) startVFS() error {
	return nil
}

func (r *taskRunner) removeVFS() error {
	return nil
}

func (r *taskRunner) hasMaxResourceUtilization(ctx context.Context, usageStats *repb.UsageStats) bool {
	return false
}
