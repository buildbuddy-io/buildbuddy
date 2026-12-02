package quota

import (
	"context"

	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/usage/sku"
	"github.com/buildbuddy-io/buildbuddy/server/util/clientip"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
)

// RemoteExecutionCPUUsecNamespace is the quota namespace for CPU microseconds
// consumed by remote execution actions.
//
// While the usage table stores nanoseconds, this is represented in microseconds because
// time.Duration can only represent whole nanoseconds. If quota calculates
// a value that is less than 1 nanosecond, it will be truncated to 0, which
// can cause quota bugs.
const RemoteExecutionCPUUsecNamespace = "remote_execution.execute.worker_cpu_usec"

// RemoteRunnerComputeNamespace is the quota namespace for compute-unit
// microseconds consumed by workflow and Remote Bazel runners.
const RemoteRunnerComputeNamespace = "remote_runners.execute.fixed_compute_usec"

func getGroupID(ctx context.Context, env environment.Env) string {
	if a := env.GetAuthenticator(); a != nil {
		user, err := a.AuthenticatedUser(ctx)
		if err != nil {
			return ""
		}
		return user.GetGroupID()
	}
	return ""
}

// GetKey gets the key for quota accounting from the context.
// If available, group_id is used, otherwise the key falls back to the ip address.
func GetKey(ctx context.Context, env environment.Env) (string, error) {
	if groupID := getGroupID(ctx, env); groupID != "" {
		return groupID, nil
	}
	if ip := clientip.Get(ctx); ip != "" {
		return ip, nil
	}
	return "", status.InternalErrorf("quota key is empty")

}

func GetSKUKey(sku sku.SKU) string {
	return "sku:" + string(sku)
}
