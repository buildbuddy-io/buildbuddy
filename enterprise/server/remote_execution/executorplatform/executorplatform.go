// Package executorplatform contains executor-specific logic relating to
// platform properties. The app should *not* depend on this package.
package executorplatform

import (
	"context"
	"encoding/json"
	"os"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/execution_experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ci_runner_env"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/shlex"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/usageutil"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
)

var (
	dockerSocket               = flag.String("executor.docker_socket", "", "If set, run execution commands in docker using the provided socket.")
	defaultXcodeVersion        = flag.String("executor.default_xcode_version", "", "Sets the default Xcode version number to use if an action doesn't specify one. If not set, /Applications/Xcode.app/ is used.")
	defaultIsolationType       = flag.String("executor.default_isolation_type", "", "The default workload isolation type when no type is specified in an action. If not set, we use the first of the following that is set: docker, podman, firecracker, or none (bare).")
	enableBareRunner           = flag.Bool("executor.enable_bare_runner", false, "Enables running execution commands directly on the host without isolation.")
	enablePodman               = flag.Bool("executor.enable_podman", false, "Enables running execution commands inside podman containers.")
	OCIOffline                 = flag.Bool("executor.oci.offline", false, "Require OCI as the only isolation type, run actions with private loopback only, and reject requests for external networking.")
	enableOCI                  = flag.Bool("executor.enable_oci", false, "Enables running execution commands using an OCI runtime directly.")
	enableSandbox              = flag.Bool("executor.enable_sandbox", false, "Enables running execution commands inside of sandbox-exec.")
	EnableFirecracker          = flag.Bool("executor.enable_firecracker", false, "Enables running execution commands inside of firecracker VMs")
	containerRegistryRegion    = flag.String("executor.container_registry_region", "", "All occurrences of '{{region}}' in container image names will be replaced with this string, if specified.")
	forcedNetworkIsolationType = flag.String("executor.forced_network_isolation_type", "", "If set, run all commands that require networking with this isolation")
	defaultImage               = flag.String("executor.default_image", platform.Ubuntu16_04Image, "The default docker image to use to warm up executors or if no platform property is set. Ex: gcr.io/flame-public/executor-docker-default:enterprise-v1.5.4")
	enableVFS                  = flag.Bool("executor.enable_vfs", false, "Whether FUSE based filesystem is enabled.")
	extraEnvVars               = flag.Slice("executor.extra_env_vars", []string{}, "Additional environment variables to pass to remotely executed actions: can be specified either as a `NAME=VALUE` assignment, or just `NAME` to inherit the environment variable from the executor process.")

	imageRewriteRules = flag.Slice("executor.container_image_name_rewrites", []ImageRewrite{}, "Configures rules to rewrite matching container image names.")
)

const (
	// The app will mint a signed client identity token to workflows.
	workflowClientIdentityTokenLifetime = 12 * time.Hour

	// Placeholder string in container-image names that will be substituted with
	// the value of the [containerRegistryRegion] flag.
	registryRegionPlaceholder = "{{region}}"
)

type ImageRewrite struct {
	Prefix      string `yaml:"prefix" json:"prefix"`
	Replacement string `yaml:"replacement" json:"replacement"`
}

func DockerSocket() string {
	return *dockerSocket
}

func DefaultImage() string {
	return *defaultImage
}

// ExecutorProperties provides the bits of executor configuration that are
// needed to properly interpret the platform properties.
type ExecutorProperties struct {
	SupportedIsolationTypes []platform.ContainerType
	DefaultXcodeVersion     string
}

func (p *ExecutorProperties) SupportsIsolation(c platform.ContainerType) bool {
	return slices.Contains(p.SupportedIsolationTypes, c)
}

// GetExecutorProperties returns a struct of properties that the configured
// executor supports. These are matched against the properties sent by the
// client.
func GetExecutorProperties() *ExecutorProperties {
	p := &ExecutorProperties{
		SupportedIsolationTypes: make([]platform.ContainerType, 0),
		DefaultXcodeVersion:     *defaultXcodeVersion,
	}

	// NB: order matters! this list will be used in order to determine the which
	// isolation method to use if none was set.

	if *enableOCI {
		if runtime.GOOS == "darwin" {
			log.Warningf("OCI runtime was enabled, but is unsupported on darwin. Ignoring.")
		} else {
			p.SupportedIsolationTypes = append(p.SupportedIsolationTypes, platform.OCIContainerType)
		}
	}

	if *dockerSocket != "" {
		if runtime.GOOS == "darwin" {
			log.Warning("Docker was enabled, but is unsupported on darwin. Ignoring.")
		} else {
			p.SupportedIsolationTypes = append(p.SupportedIsolationTypes, platform.DockerContainerType)
		}
	}

	if *enablePodman {
		if runtime.GOOS == "darwin" {
			log.Warning("Podman was enabled, but is unsupported on darwin. Ignoring.")
		} else {
			p.SupportedIsolationTypes = append(p.SupportedIsolationTypes, platform.PodmanContainerType)
		}
	}

	if *EnableFirecracker {
		if runtime.GOOS != "linux" {
			log.Warningf("Firecracker was enabled, but is unsupported on %s/%s. Ignoring.", runtime.GOOS, runtime.GOARCH)
		} else {
			p.SupportedIsolationTypes = append(p.SupportedIsolationTypes, platform.FirecrackerContainerType)
		}
	}

	if *enableSandbox {
		if runtime.GOOS == "darwin" {
			p.SupportedIsolationTypes = append(p.SupportedIsolationTypes, platform.SandboxContainerType)
		} else {
			log.Warning("Sandbox was enabled, but is unsupported outside of darwin. Ignoring.")
		}
	}

	// Special case: for backwards compatibility, support bare-runners when docker
	// is not enabled. Typically, this happens for macs.
	if *enableBareRunner || len(p.SupportedIsolationTypes) == 0 {
		p.SupportedIsolationTypes = append(p.SupportedIsolationTypes, platform.BareContainerType)
	}

	return p
}

func containerImageName(input string) string {
	withoutDockerPrefix := strings.TrimPrefix(input, platform.DockerPrefix)

	for _, rr := range *imageRewriteRules {
		if after, ok := strings.CutPrefix(withoutDockerPrefix, rr.Prefix); ok {
			withoutDockerPrefix = rr.Replacement + after
			break
		}
	}

	if *containerRegistryRegion == "" {
		return withoutDockerPrefix
	}
	return strings.ReplaceAll(withoutDockerPrefix, registryRegionPlaceholder, *containerRegistryRegion)
}

// OCINetworkMode resolves action network properties and enforces the executor
// policy. An offline executor must not treat a request for connectivity as a
// request for a different default.
func OCINetworkMode(props *platform.Properties) (string, error) {
	mode, err := platform.GetEffectiveDockerNetwork(props.Network, props.DockerNetwork)
	if err != nil || !*OCIOffline {
		return mode, err
	}
	switch mode {
	case "", "none", "off":
		return "off", nil
	default:
		return "", status.InvalidArgumentErrorf("network mode %q is unavailable on an offline OCI executor", mode)
	}
}

func ValidateIsolationTypes() error {
	// Runner keys use the original platform, not the effective isolation
	// after header overrides. A mixed pool could otherwise reuse a connected
	// runner from another provider for an offline OCI action.
	if *OCIOffline {
		props := GetExecutorProperties()
		if len(props.SupportedIsolationTypes) != 1 || !props.SupportsIsolation(platform.OCIContainerType) {
			return status.InvalidArgumentError("executor.oci.offline requires OCI as the only enabled isolation type")
		}
	}
	if *defaultIsolationType == "" {
		return nil
	}
	if !slices.Contains(platform.KnownContainerTypes, platform.ContainerType(*defaultIsolationType)) {
		return status.InvalidArgumentErrorf("the configured 'default_isolation_type' %q is invalid. Valid values: %v", *defaultIsolationType, platform.KnownContainerTypes)
	}
	executorProps := GetExecutorProperties()
	if !executorProps.SupportsIsolation(platform.ContainerType(*defaultIsolationType)) {
		return status.InvalidArgumentErrorf("the configured 'default_isolation_type' %q is not enabled for this executor. Enabled isolation types: %v", *defaultIsolationType, executorProps.SupportedIsolationTypes)
	}
	return nil
}

// secretEnvVarNames extracts the variable names from a list of "NAME=VALUE"
// secret-env-override entries.
func secretEnvVarNames(overrides []string) []string {
	names := make([]string, 0, len(overrides))
	for _, e := range overrides {
		name, _, _ := strings.Cut(e, "=")
		names = append(names, name)
	}
	return names
}

// registerSecretEnvVarNames merges the variable names from secretOverrides into
// the BUILDBUDDY_SECRET_ENV_VAR_NAMES env var on the command so the CI runner
// can scrub their values from workflow logs.
func registerSecretEnvVarNames(command *repb.Command, secretOverrides []string) error {
	if len(secretOverrides) == 0 {
		return nil
	}
	newNames := secretEnvVarNames(secretOverrides)

	// Parse any existing names already set (e.g. from include-secrets).
	var existing []string
	for _, ev := range command.EnvironmentVariables {
		if ev.GetName() == ci_runner_env.BuildBuddySecretEnvVarNamesForRedaction {
			if err := json.Unmarshal([]byte(ev.GetValue()), &existing); err != nil {
				return status.InternalErrorf("unmarshal existing %s: %s", ci_runner_env.BuildBuddySecretEnvVarNamesForRedaction, err)
			}
			break
		}
	}

	merged := append(existing, newNames...)
	serialized, err := json.Marshal(merged)
	if err != nil {
		return status.InternalErrorf("marshal %s: %s", ci_runner_env.BuildBuddySecretEnvVarNamesForRedaction, err)
	}

	for _, ev := range command.EnvironmentVariables {
		if ev.GetName() == ci_runner_env.BuildBuddySecretEnvVarNamesForRedaction {
			ev.Value = string(serialized)
			return nil
		}
	}
	command.EnvironmentVariables = append(command.EnvironmentVariables, &repb.Command_EnvironmentVariable{
		Name:  ci_runner_env.BuildBuddySecretEnvVarNamesForRedaction,
		Value: string(serialized),
	})
	return nil
}

// resolveXcode uses the effective selectors after environment overrides.
func resolveXcode(ctx context.Context, command *repb.Command, locator interfaces.XcodeLocator, overrideStart int) error {
	var version, sdk string
	var hasVersion, hasSDK, hasDeveloperDir, hasSDKRootOverride, secretSelector bool
	for i, v := range command.EnvironmentVariables {
		switch v.Name {
		case "APPLE_SDK_PLATFORM":
			sdk = v.Value
			hasSDK = true
		case "DEVELOPER_DIR":
			hasDeveloperDir = true
		case "SDKROOT":
			hasSDKRootOverride = hasSDKRootOverride || i >= overrideStart
		case "XCODE_VERSION_OVERRIDE":
			version = v.Value
			hasVersion = true
		case ci_runner_env.BuildBuddySecretEnvVarNamesForRedaction:
			var names []string
			// The execution server always appends valid metadata. A malformed
			// client entry does not hide a later declaration.
			if json.Unmarshal([]byte(v.Value), &names) == nil &&
				(slices.Contains(names, "XCODE_VERSION_OVERRIDE") || slices.Contains(names, "APPLE_SDK_PLATFORM")) {
				secretSelector = true
			}
		}
	}

	if !hasVersion || secretSelector {
		return nil
	}
	if hasSDK {
		if sdk == "" {
			return status.FailedPreconditionError("APPLE_SDK_PLATFORM must not be empty when XCODE_VERSION_OVERRIDE is set")
		}
		developerDir, sdkRoot, err := locator.PathsForVersionAndSDK(ctx, version, sdk, hasSDKRootOverride)
		if err != nil {
			return err
		}
		// Keep overrides of the derived paths ahead of them in precedence,
		// even though we use the effective selectors to derive the paths.
		derived := []*repb.Command_EnvironmentVariable{{Name: "DEVELOPER_DIR", Value: developerDir}}
		if !hasSDKRootOverride {
			derived = append(derived, &repb.Command_EnvironmentVariable{Name: "SDKROOT", Value: sdkRoot})
		}
		command.EnvironmentVariables = slices.Insert(command.EnvironmentVariables, overrideStart, derived...)
		return nil
	}
	if version == "" || hasDeveloperDir {
		return nil
	}
	// Like Bazel's local provider, use an absolute selector directly when
	// there is no SDK path to derive.
	developerDir := version
	if !strings.HasPrefix(version, "/") {
		var err error
		developerDir, _, err = locator.PathsForVersionAndSDK(ctx, version, "", false)
		if err != nil {
			if status.IsFailedPreconditionError(err) {
				// Without an SDK, a lookup miss preserves the worker's default.
				metrics.RemoteExecutionXcodeVersionFallbacks.Inc()
				return nil
			}
			return err
		}
	}
	command.EnvironmentVariables = append(command.EnvironmentVariables, &repb.Command_EnvironmentVariable{
		Name: "DEVELOPER_DIR", Value: developerDir,
	})
	return nil
}

// ApplyOverrides modifies the platformProps and task (its command and
// possibly the platform's container-image) as needed to match the locally
// configured executor properties.
func ApplyOverrides(ctx context.Context, env environment.Env, executorProps *ExecutorProperties, platformProps *platform.Properties, task *repb.ExecutionTask) error {
	command := task.GetCommand()
	isCIRunnerCommand := platform.IsCIRunnerCommand(task.GetCommand()) // before we modify the command
	if len(executorProps.SupportedIsolationTypes) == 0 {
		return status.FailedPreconditionError("No workload isolation types configured.")
	}

	// The persistent volumes experiment takes precedence over the
	// persistent-volumes platform property.
	if value := execution_experiments.PersistentVolumes.Get(ctx); value != "" {
		var values []string
		for v := range strings.SplitSeq(value, ",") {
			if v := strings.TrimSpace(v); v != "" {
				values = append(values, v)
			}
		}
		volumes, err := platform.ParsePersistentVolumes(values...)
		if err != nil {
			return status.WrapErrorf(err, "parse %s experiment", execution_experiments.PersistentVolumes.Name())
		}
		platformProps.PersistentVolumes = volumes
	}

	// If VFS is not enabled then coerce the platform prop to false.
	if !*enableVFS {
		platformProps.EnableVFS = false
	}
	if platformProps.InputPrefetchMode == "" {
		mode := execution_experiments.DefaultInputPrefetchMode.Get(ctx)
		switch mode {
		case platform.InputPrefetchModeAll, platform.InputPrefetchModeNone:
			platformProps.InputPrefetchMode = mode
		default:
			log.CtxWarningf(ctx, "Invalid default input prefetch mode %q, falling back to all", mode)
			platformProps.InputPrefetchMode = platform.InputPrefetchModeAll
		}
	}
	if platformProps.InputPrefetchBlocking == nil {
		platformProps.InputPrefetchBlocking = new(execution_experiments.DefaultInputPrefetchBlocking.Get(ctx))
	}

	// If forcedNetworkIsolationType is set, force isolation (usually to
	// firecracker) for this command.
	if *forcedNetworkIsolationType != "" && platformProps.DockerNetwork != "none" {
		platformProps.WorkloadIsolationType = *forcedNetworkIsolationType
	}

	if platformProps.WorkloadIsolationType == "" {
		if *defaultIsolationType == "" {
			// Backward-compatibility: if no default isolation type was specified; use the first configured one.
			platformProps.WorkloadIsolationType = string(executorProps.SupportedIsolationTypes[0])
		} else {
			platformProps.WorkloadIsolationType = string(*defaultIsolationType)
		}
	}

	// Check that the selected isolation type is supported by this executor.
	if !executorProps.SupportsIsolation(platform.ContainerType(platformProps.WorkloadIsolationType)) {
		return status.InvalidArgumentErrorf("The requested workload isolation type %q is unsupported by this executor. Supported types: %s)", platformProps.WorkloadIsolationType, executorProps.SupportedIsolationTypes)
	}

	// A recycled runner need not call the provider's New method again.
	if *OCIOffline && platformProps.WorkloadIsolationType == string(platform.OCIContainerType) {
		if _, err := OCINetworkMode(platformProps); err != nil {
			return err
		}
	}

	if platformProps.WorkloadIsolationType == string(platform.FirecrackerContainerType) && platformProps.RecycleRunner {
		if salt := execution_experiments.SnapshotSalt.Get(ctx); salt != "" {
			// Include the salt in the platform hash used for snapshot and runner keys.
			platform.SetValueForTask(task, platform.SnapshotSaltPropertyName, salt)
		}
	}

	// Normalize the container image string
	if platformProps.WorkloadIsolationType == string(platform.BareContainerType) {
		// BareRunner strings become ""
		if strings.EqualFold(platformProps.ContainerImage, "none") || platformProps.ContainerImage == "" {
			platformProps.ContainerImage = ""
		} else {
			// Return an error if a client specified a container
			// image but bare runner is configured.
			return status.InvalidArgumentError("Container images are not supported by this executor.")
		}
	} else {
		// OCI container references lose the "docker://" prefix. If no
		// container was set then we set our default.
		experiment := execution_experiments.DefaultImageInPlatform.Get(ctx)
		if strings.EqualFold(platformProps.ContainerImage, "none") || platformProps.ContainerImage == "" {
			if experiment && *defaultImage != "" {
				platformProps.ContainerImage = platform.DockerPrefix + strings.TrimPrefix(*defaultImage, platform.DockerPrefix)
			} else {
				platformProps.ContainerImage = containerImageName(*defaultImage)
			}
		} else if !strings.HasPrefix(platformProps.ContainerImage, platform.DockerPrefix) {
			// Return an error if a client specified an unparseable
			// container reference.
			return status.InvalidArgumentErrorf("malformed container image string - should be prefixed with '%s'", platform.DockerPrefix)
		}
		if experiment && platformProps.ContainerImage != "" {
			platform.SetValueForTask(task, platform.ContainerImagePropertyName, platformProps.ContainerImage)
		}
		// Trim the docker prefix from ContainerImage -- we no longer need it.
		platformProps.ContainerImage = containerImageName(platformProps.ContainerImage)
	}

	command.Arguments = append(command.Arguments, platformProps.ExtraArgs...)

	if platformProps.RunUnder != "" {
		tokens, err := shlex.Split(platformProps.RunUnder)
		if err != nil {
			return status.InvalidArgumentErrorf("run-under: failed to parse %q: %s", platformProps.RunUnder, err)
		}
		command.Arguments = append(tokens, command.Arguments...)
	}

	overrideStart := len(command.EnvironmentVariables)
	additionalEnvVars := append(*extraEnvVars, platformProps.EnvOverrides...)
	additionalEnvVars = append(additionalEnvVars, platformProps.SecretEnvOverrides...)
	for _, e := range additionalEnvVars {
		name, value, hasValue := strings.Cut(e, "=")
		if !hasValue {
			// No '=' found; inherit host environment variable value.
			value = os.Getenv(name)
		}
		command.EnvironmentVariables = append(command.EnvironmentVariables, &repb.Command_EnvironmentVariable{
			Name:  name,
			Value: value,
		})
	}

	if err := registerSecretEnvVarNames(command, platformProps.SecretEnvOverrides); err != nil {
		return err
	}
	if strings.EqualFold(platformProps.OS, platform.DarwinOperatingSystemName) {
		if err := resolveXcode(ctx, command, env.GetXcodeLocator(), overrideStart); err != nil {
			return err
		}
	}

	// TODO: find a cleaner way to set the origin header, other than by
	// forwarding an env var to the runner.
	if isCIRunnerCommand {
		command.EnvironmentVariables = append(command.EnvironmentVariables, &repb.Command_EnvironmentVariable{
			Name:  ci_runner_env.BBGrpcClientOriginEnvVarName,
			Value: usageutil.ClientOrigin(),
		})

		if cis := env.GetClientIdentityService(); cis != nil {
			h, err := cis.NewIdentityHeader(&interfaces.ClientIdentity{
				Origin: interfaces.ClientIdentityInternalOrigin,
				Client: interfaces.ClientIdentityWorkflow,
			}, workflowClientIdentityTokenLifetime)
			if err != nil {
				return err
			}
			command.EnvironmentVariables = append(command.EnvironmentVariables, &repb.Command_EnvironmentVariable{
				Name:  ci_runner_env.BBGrpcClientIdentityEnvVarName,
				Value: h,
			})
		}
	}

	return nil
}
