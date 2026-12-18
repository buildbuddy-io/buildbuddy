package executorplatform

import (
	"context"
	"encoding/base64"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/clientidentity"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remote_execution/execution_experiments"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/ci_runner_env"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testmetrics"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/platform"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/google/go-cmp/cmp"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/testing/protocmp"

	expb "github.com/buildbuddy-io/buildbuddy/proto/experiments"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
)

var (
	bare                 = &ExecutorProperties{SupportedIsolationTypes: []platform.ContainerType{platform.BareContainerType}}
	docker               = &ExecutorProperties{SupportedIsolationTypes: []platform.ContainerType{platform.DockerContainerType}}
	podmanAndFirecracker = &ExecutorProperties{SupportedIsolationTypes: []platform.ContainerType{platform.PodmanContainerType, platform.FirecrackerContainerType}}
)

func TestParse_ContainerImage_Success(t *testing.T) {
	flags.Set(t, "executor.container_registry_region", "us-test1")
	for _, testCase := range []struct {
		execProps         *ExecutorProperties
		imageProp         string
		containerImageKey string
		expected          string
	}{
		{bare, "", "container-image", ""},
		{bare, "", "Container-Image", ""},
		{bare, "none", "container-image", ""},
		{bare, "none", "Container-Image", ""},
		{bare, "None", "container-image", ""},
		{bare, "None", "Container-Image", ""},
		{docker, "", "container-image", *defaultImage},
		{docker, "", "Container-Image", *defaultImage},
		{docker, "none", "container-image", *defaultImage},
		{docker, "none", "Container-Image", *defaultImage},
		{docker, "None", "container-image", *defaultImage},
		{docker, "None", "Container-Image", *defaultImage},
		{docker, "docker://alpine", "container-image", "alpine"},
		{docker, "docker://alpine", "Container-Image", "alpine"},
		{docker, "docker://caseSensitiveUrl", "container-image", "caseSensitiveUrl"},
		{docker, "docker://{{region}}.gcr.io/{{region}}-ubuntu:latest", "container-image", "us-test1.gcr.io/us-test1-ubuntu:latest"},
		{docker, "docker://{{region}}.gcr.io/{{region}}-ubuntu:latest", "Container-image", "us-test1.gcr.io/us-test1-ubuntu:latest"},
	} {
		plat := &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: testCase.containerImageKey, Value: testCase.imageProp},
		}}

		platformProps, err := platform.ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.NoError(t, err)
		env := testenv.GetTestEnv(t)
		env.SetXcodeLocator(&xcodeLocator{})
		err = ApplyOverrides(t.Context(), env, testCase.execProps, platformProps, &repb.ExecutionTask{Command: &repb.Command{}})
		require.NoError(t, err)
		assert.Equal(t, testCase.expected, platformProps.ContainerImage, testCase)
	}
}

func TestParse_ContainerImage_Error(t *testing.T) {
	for _, testCase := range []struct {
		execProps *ExecutorProperties
		imageProp string
	}{
		{bare, "docker://alpine"},
		{bare, "invalid"},
		{bare, "invalid://alpine"},
		{docker, "invalid"},
		{docker, "invalid://alpine"},
	} {
		plat := &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "container-image", Value: testCase.imageProp},
		}}

		platformProps, err := platform.ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.NoError(t, err)
		env := testenv.GetTestEnv(t)
		env.SetXcodeLocator(&xcodeLocator{})
		err = ApplyOverrides(t.Context(), env, testCase.execProps, platformProps, &repb.ExecutionTask{Command: &repb.Command{}})
		assert.Error(t, err)
	}
}

func TestParse_ApplyOverrides(t *testing.T) {
	for _, testCase := range []struct {
		platformProps       []*repb.Platform_Property
		startingEnvVars     []*repb.Command_EnvironmentVariable
		expectedEnvVars     []*repb.Command_EnvironmentVariable
		errorExpected       bool
		defaultXcodeVersion string
	}{
		// Darwin with xcode override but no sdk platform
		{[]*repb.Platform_Property{
			{Name: "osfamily", Value: "darwin"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "XCODE_VERSION_OVERRIDE", Value: "12.4.123"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "DEVELOPER_DIR", Value: "/Applications/Xcode_12.4.app/Contents/Developer"},
		},
			false,
			"12.2",
		},
		// Case insensitive darwin with xcode override but no sdk platform
		{[]*repb.Platform_Property{
			{Name: "OSFAMILY", Value: "dArWiN"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "XCODE_VERSION_OVERRIDE", Value: "12.4.123"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "DEVELOPER_DIR", Value: "/Applications/Xcode_12.4.app/Contents/Developer"},
		},
			false,
			"12.2",
		},
		// Darwin with no overrides
		{[]*repb.Platform_Property{
			{Name: "OSFamily", Value: "Darwin"},
		}, []*repb.Command_EnvironmentVariable{}, []*repb.Command_EnvironmentVariable{},
			false,
			"12.2",
		},
		// Darwin with sdk platform but no xcode override
		{[]*repb.Platform_Property{
			{Name: "OSFamily", Value: "Darwin"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "APPLE_SDK_PLATFORM", Value: "iPhone"},
		}, []*repb.Command_EnvironmentVariable{},
			false,
			"12.2",
		},
		// Darwin with invalid sdk platform
		{[]*repb.Platform_Property{
			{Name: "OSFamily", Value: "Darwin"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "APPLE_SDK_PLATFORM", Value: "iPhoneSimulator"},
			{Name: "XCODE_VERSION_OVERRIDE", Value: "12.4.123"},
		}, []*repb.Command_EnvironmentVariable{},
			true,
			"12.2",
		},
		// Darwin with valid sdk platform
		{[]*repb.Platform_Property{
			{Name: "OSFamily", Value: "Darwin"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "APPLE_SDK_PLATFORM", Value: "iPhone"},
			{Name: "XCODE_VERSION_OVERRIDE", Value: "12.4.123"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "SDKROOT", Value: "/Applications/Xcode_12.4.app/Contents/Developer/Platforms/iPhone.platform/Developer/SDKs/iPhone.sdk"},
			{Name: "DEVELOPER_DIR", Value: "/Applications/Xcode_12.4.app/Contents/Developer"},
		},
			false,
			"12.2",
		},
		// Darwin with xcode override but no sdk version
		{[]*repb.Platform_Property{
			{Name: "OSFamily", Value: "Darwin"},
			{Name: "enablexcodeoverride", Value: "true"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "APPLE_SDK_PLATFORM", Value: "iPhone"},
			{Name: "XCODE_VERSION_OVERRIDE", Value: "12.4.123"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "SDKROOT", Value: "/Applications/Xcode_12.4.app/Contents/Developer/Platforms/iPhone.platform/Developer/SDKs/iPhone.sdk"},
			{Name: "DEVELOPER_DIR", Value: "/Applications/Xcode_12.4.app/Contents/Developer"},
		},
			false,
			"12.2",
		},
		// Darwin ignores sdk version override
		{[]*repb.Platform_Property{
			{Name: "OSFamily", Value: "Darwin"},
			{Name: "enablexcodeoverride", Value: "true"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "APPLE_SDK_VERSION_OVERRIDE", Value: "14.2"},
			{Name: "APPLE_SDK_PLATFORM", Value: "iPhone"},
			{Name: "XCODE_VERSION_OVERRIDE", Value: "12.4.123"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "SDKROOT", Value: "/Applications/Xcode_12.4.app/Contents/Developer/Platforms/iPhone.platform/Developer/SDKs/iPhone.sdk"},
			{Name: "DEVELOPER_DIR", Value: "/Applications/Xcode_12.4.app/Contents/Developer"},
		},
			false,
			"12.2",
		},
		// Case insensitive darwin with xcode override
		{[]*repb.Platform_Property{
			{Name: "OSFAMILY", Value: "dArWiN"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "APPLE_SDK_PLATFORM", Value: "iPhone"},
			{Name: "XCODE_VERSION_OVERRIDE", Value: "12.4.123"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "SDKROOT", Value: "/Applications/Xcode_12.4.app/Contents/Developer/Platforms/iPhone.platform/Developer/SDKs/iPhone.sdk"},
			{Name: "DEVELOPER_DIR", Value: "/Applications/Xcode_12.4.app/Contents/Developer"},
		},
			false,
			"12.2",
		},
		// Case insensitive darwin with no default xcode version
		{[]*repb.Platform_Property{
			{Name: "OSFAMILY", Value: "dArWiN"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "APPLE_SDK_PLATFORM", Value: "iPhone"},
			{Name: "XCODE_VERSION_OVERRIDE", Value: "12.5.123"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "SDKROOT", Value: "/Applications/Xcode.app/Contents/Developer/Platforms/iPhone.platform/Developer/SDKs/iPhone.sdk"},
			{Name: "DEVELOPER_DIR", Value: "/Applications/Xcode.app/Contents/Developer"},
		},
			false,
			"",
		},
		// Case insensitive darwin with no default xcode version and ignored sdk version override
		{[]*repb.Platform_Property{
			{Name: "OSFAMILY", Value: "dArWiN"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "APPLE_SDK_VERSION_OVERRIDE", Value: "14.3"},
			{Name: "APPLE_SDK_PLATFORM", Value: "iPhone"},
			{Name: "XCODE_VERSION_OVERRIDE", Value: "12.4.123"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "SDKROOT", Value: "/Applications/Xcode_12.4.app/Contents/Developer/Platforms/iPhone.platform/Developer/SDKs/iPhone.sdk"},
			{Name: "DEVELOPER_DIR", Value: "/Applications/Xcode_12.4.app/Contents/Developer"},
		},
			false,
			"",
		},
		// Default linux
		{[]*repb.Platform_Property{
			{Name: "osfamily", Value: "linux"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "APPLE_SDK_VERSION_OVERRIDE", Value: "11.1"},
			{Name: "APPLE_SDK_PLATFORM", Value: "iPhone"},
			{Name: "XCODE_VERSION_OVERRIDE", Value: "12.4.123"},
		}, []*repb.Command_EnvironmentVariable{},
			false,
			"12.2",
		},
		// Default case-insensitive linux
		{[]*repb.Platform_Property{
			{Name: "oSfAmIlY", Value: "LINUX"},
		}, []*repb.Command_EnvironmentVariable{
			{Name: "APPLE_SDK_VERSION_OVERRIDE", Value: "11.1"},
			{Name: "APPLE_SDK_PLATFORM", Value: "iPhone"},
			{Name: "XCODE_VERSION_OVERRIDE", Value: "12.4.123"},
		}, []*repb.Command_EnvironmentVariable{},
			false,
			"12.2",
		},
	} {
		plat := &repb.Platform{Properties: testCase.platformProps}
		platformProps, err := platform.ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.NoError(t, err)
		execProps := bare
		execProps.DefaultXcodeVersion = testCase.defaultXcodeVersion
		command := &repb.Command{EnvironmentVariables: testCase.startingEnvVars}
		env := testenv.GetTestEnv(t)
		env.SetXcodeLocator(&xcodeLocator{
			sdks12_2: map[string]string{
				"iPhone":     "Platforms/iPhone.platform/Developer/SDKs/iPhone.sdk",
				"iPhone14.2": "Platforms/iPhone.platform/Developer/SDKs/iPhone14.2.sdk",
				"MacOSX":     "Platforms/MacOSX.platform/Developer/SDKs/MacOSX.sdk",
				"MacOSX11.0": "Platforms/MacOSX.platform/Developer/SDKs/MacOSX11.0.sdk",
			},
			sdks12_4: map[string]string{
				"iPhone":     "Platforms/iPhone.platform/Developer/SDKs/iPhone.sdk",
				"iPhone14.3": "Platforms/iPhone.platform/Developer/SDKs/iPhone14.3.sdk",
				"MacOSX":     "Platforms/MacOSX.platform/Developer/SDKs/MacOSX.sdk",
				"MacOSX11.1": "Platforms/MacOSX.platform/Developer/SDKs/MacOSX11.1.sdk",
			},
			sdksDefault: map[string]string{
				"iPhone":     "Platforms/iPhone.platform/Developer/SDKs/iPhone.sdk",
				"iPhone14.4": "Platforms/iPhone.platform/Developer/SDKs/iPhone14.4.sdk",
				"MacOSX":     "Platforms/MacOSX.platform/Developer/SDKs/MacOSX.sdk",
				"MacOSX11.3": "Platforms/MacOSX.platform/Developer/SDKs/MacOSX11.3.sdk",
			},
		})
		err = ApplyOverrides(t.Context(), env, execProps, platformProps, &repb.ExecutionTask{Command: command})
		if testCase.errorExpected {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
		assert.ElementsMatch(t, command.EnvironmentVariables, append(testCase.startingEnvVars, testCase.expectedEnvVars...))
	}
}

func TestApplyOverrides_RejectsEmptyAppleSDKPlatform(t *testing.T) {
	command := &repb.Command{EnvironmentVariables: []*repb.Command_EnvironmentVariable{
		{Name: "APPLE_SDK_PLATFORM", Value: ""},
		{Name: "XCODE_VERSION_OVERRIDE", Value: "12.4"},
	}}
	env := testenv.GetTestEnv(t)
	env.SetXcodeLocator(&xcodeLocator{})

	err := ApplyOverrides(t.Context(), env, bare, &platform.Properties{OS: "Darwin"}, &repb.ExecutionTask{Command: command})
	require.True(t, status.IsFailedPreconditionError(err), "%v", err)
	require.ErrorContains(t, err, "APPLE_SDK_PLATFORM must not be empty")
	require.Len(t, command.EnvironmentVariables, 2)
}

func TestApplyOverrides_XcodeSelectors(t *testing.T) {
	const (
		path         = "/Applications/Xcode 26.1.app/Contents/Developer"
		installedDir = "/Applications/Xcode_12.4.app/Contents/Developer"
		macSDK       = "Platforms/MacOSX.platform/Developer/SDKs/MacOSX.sdk"
	)
	for _, tc := range []struct {
		name            string
		version         string
		additionalEnv   []*repb.Command_EnvironmentVariable
		overrides       []*repb.Platform_Property
		wantDeveloper   *repb.Command_EnvironmentVariable
		wantSDKPlatform string
		wantSDKRoot     *repb.Command_EnvironmentVariable
		wantFallbacks   float64
	}{
		{
			name:          "absolute Xcode selector",
			version:       path,
			wantDeveloper: &repb.Command_EnvironmentVariable{Name: "DEVELOPER_DIR", Value: path},
		},
		{
			name:          "installed Xcode overrides the worker default",
			version:       "12.4",
			wantDeveloper: &repb.Command_EnvironmentVariable{Name: "DEVELOPER_DIR", Value: installedDir},
		},
		{
			name:          "missing Xcode leaves the worker default unchanged",
			version:       "26.1",
			wantFallbacks: 1,
		},
		{
			name:          "action explicitly keeps the system default",
			version:       "26.1",
			additionalEnv: []*repb.Command_EnvironmentVariable{{Name: "DEVELOPER_DIR", Value: ""}},
			wantDeveloper: &repb.Command_EnvironmentVariable{Name: "DEVELOPER_DIR", Value: ""},
		},
		{
			name:    "platform selects an explicit developer directory",
			version: "26.1",
			overrides: []*repb.Platform_Property{
				{Name: platform.EnvOverridesPropertyName, Value: "DEVELOPER_DIR=" + path},
			},
			wantDeveloper: &repb.Command_EnvironmentVariable{Name: "DEVELOPER_DIR", Value: path},
		},
		{
			name:    "an SDK override pairs with the command Xcode version",
			version: "12.4",
			overrides: []*repb.Platform_Property{
				{Name: platform.EnvOverridesPropertyName, Value: "APPLE_SDK_PLATFORM=MacOSX"},
			},
			wantSDKPlatform: "MacOSX",
			wantDeveloper:   &repb.Command_EnvironmentVariable{Name: "DEVELOPER_DIR", Value: installedDir},
			wantSDKRoot:     &repb.Command_EnvironmentVariable{Name: "SDKROOT", Value: installedDir + "/" + macSDK},
		},
		{
			name:    "an SDK override replaces the command SDK selector",
			version: "12.4",
			additionalEnv: []*repb.Command_EnvironmentVariable{
				{Name: "APPLE_SDK_PLATFORM", Value: "iPhone"},
				{Name: "SDKROOT", Value: "/command/sdk"},
			},
			overrides: []*repb.Platform_Property{
				{Name: platform.EnvOverridesPropertyName, Value: "APPLE_SDK_PLATFORM=MacOSX"},
			},
			wantSDKPlatform: "MacOSX",
			wantDeveloper:   &repb.Command_EnvironmentVariable{Name: "DEVELOPER_DIR", Value: installedDir},
			wantSDKRoot:     &repb.Command_EnvironmentVariable{Name: "SDKROOT", Value: installedDir + "/" + macSDK},
		},
		{
			name:    "explicit environment overrides win over derived paths",
			version: "12.4",
			overrides: []*repb.Platform_Property{
				{Name: platform.EnvOverridesPropertyName, Value: "APPLE_SDK_PLATFORM=MacOSX,DEVELOPER_DIR=" + path + ",SDKROOT=/explicit/sdk"},
			},
			wantSDKPlatform: "MacOSX",
			wantDeveloper:   &repb.Command_EnvironmentVariable{Name: "DEVELOPER_DIR", Value: path},
			wantSDKRoot:     &repb.Command_EnvironmentVariable{Name: "SDKROOT", Value: "/explicit/sdk"},
		},
		{
			name:    "secret SDK override is not sent to the locator",
			version: "12.4",
			overrides: []*repb.Platform_Property{
				{Name: platform.SecretEnvOverridesPropertyName, Value: "APPLE_SDK_PLATFORM=MacOSX"},
			},
			wantSDKPlatform: "MacOSX",
		},
		{
			name:    "secret version is not sent to the locator",
			version: "12.4",
			additionalEnv: []*repb.Command_EnvironmentVariable{
				{Name: ci_runner_env.BuildBuddySecretEnvVarNamesForRedaction, Value: `["XCODE_VERSION_OVERRIDE"]`},
			},
		},
		{
			name:    "secret platform override is not sent to the locator",
			version: "12.4",
			overrides: []*repb.Platform_Property{
				{Name: platform.SecretEnvOverridesPropertyName, Value: "XCODE_VERSION_OVERRIDE=12.2"},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &repb.ExecutionTask{Command: &repb.Command{
				Platform: &repb.Platform{Properties: append([]*repb.Platform_Property{
					{Name: "OSFamily", Value: "Darwin"},
				}, tc.overrides...)},
				EnvironmentVariables: append([]*repb.Command_EnvironmentVariable{
					{Name: "XCODE_VERSION_OVERRIDE", Value: tc.version},
				}, tc.additionalEnv...),
			}}
			props, err := platform.ParseProperties(task)
			require.NoError(t, err)
			env := testenv.GetTestEnv(t)
			env.SetXcodeLocator(&xcodeLocator{sdks12_4: map[string]string{"MacOSX": macSDK}})

			fallbacksBefore := testmetrics.CounterValue(t, metrics.RemoteExecutionXcodeVersionFallbacks)
			err = ApplyOverrides(t.Context(), env, bare, props, task)
			require.NoError(t, err)
			fallbacksAfter := testmetrics.CounterValue(t, metrics.RemoteExecutionXcodeVersionFallbacks)
			require.Equal(t, tc.wantFallbacks, fallbacksAfter-fallbacksBefore)
			effectiveEnv := make(map[string]*repb.Command_EnvironmentVariable)
			for _, v := range task.Command.EnvironmentVariables {
				effectiveEnv[v.Name] = v
			}
			require.Equal(t, tc.wantDeveloper, effectiveEnv["DEVELOPER_DIR"])
			require.Equal(t, tc.wantSDKPlatform, effectiveEnv["APPLE_SDK_PLATFORM"].GetValue())
			require.Equal(t, tc.wantSDKRoot, effectiveEnv["SDKROOT"])
		})
	}
}

func TestApplyOverrides_DefaultInputPrefetchMode(t *testing.T) {
	env := testenv.GetTestEnv(t)
	for _, tc := range []struct {
		name, defaultMode, property, override, want string
	}{
		{name: "default", want: "all"},
		{name: "experiment", defaultMode: "none", want: "none"},
		{name: "explicit all", defaultMode: "none", property: "all", want: "all"},
		{name: "header override", defaultMode: "none", property: "none", override: "all", want: "all"},
		{name: "invalid default", defaultMode: "invalid", want: "all"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.defaultMode != "" {
				flags.Set(t, execution_experiments.DefaultInputPrefetchMode.Name(), tc.defaultMode)
			}
			task := &repb.ExecutionTask{Command: &repb.Command{}}
			if tc.property != "" {
				platform.SetValueForTask(task, platform.InputPrefetchModePropertyName, tc.property)
			}
			if tc.override != "" {
				task.PlatformOverrides = &repb.Platform{}
				platform.SetValue(task.PlatformOverrides, platform.InputPrefetchModePropertyName, tc.override)
			}
			props, err := platform.ParseProperties(task)
			require.NoError(t, err)
			require.NoError(t, ApplyOverrides(t.Context(), env, bare, props, task))
			require.Equal(t, tc.want, props.InputPrefetchMode)
		})
	}
}

func TestApplyOverrides_DefaultInputPrefetchBlocking(t *testing.T) {
	env := testenv.GetTestEnv(t)
	for _, tc := range []struct {
		name            string
		defaultBlocking string
		property        string
		override        string
		want            bool
	}{
		{name: "Default", want: true},
		{name: "ExperimentFalse", defaultBlocking: "false", want: false},
		{name: "ExplicitFalse", property: "false", want: false},
		{name: "ExplicitTrue", defaultBlocking: "false", property: "true", want: true},
		{name: "HeaderOverride", property: "true", override: "false", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.defaultBlocking != "" {
				flags.Set(t, execution_experiments.DefaultInputPrefetchBlocking.Name(), tc.defaultBlocking == "true")
			}
			task := &repb.ExecutionTask{Command: &repb.Command{}}
			if tc.property != "" {
				platform.SetValueForTask(task, platform.InputPrefetchBlockingPropertyName, tc.property)
			}
			if tc.override != "" {
				task.PlatformOverrides = &repb.Platform{}
				platform.SetValue(task.PlatformOverrides, platform.InputPrefetchBlockingPropertyName, tc.override)
			}
			props, err := platform.ParseProperties(task)
			require.NoError(t, err)

			err = ApplyOverrides(t.Context(), env, bare, props, task)
			require.NoError(t, err)

			blocking := *props.InputPrefetchBlocking
			require.Equal(t, tc.want, blocking)
		})
	}
}

func TestApplyOverrides_PersistentVolumesExperiment(t *testing.T) {
	expflag.SetFlagProvider(expflag.NewContextProvider())
	t.Cleanup(func() { expflag.SetFlagProvider(nil) })

	// The task requests a persistent volume through its platform properties,
	// while the scheduler sends a different list of volumes for the persistent
	// volumes experiment.
	plat := &repb.Platform{Properties: []*repb.Platform_Property{
		{Name: platform.PersistentVolumesPropertyName, Value: "task:/task"},
	}}
	platformProps, err := platform.ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
	require.NoError(t, err)
	ctx := expflag.ContextWithEvaluatedFlags(t.Context(), []*expb.EvaluatedFlag{
		{Name: execution_experiments.PersistentVolumes.Name(), Variant: "treatment", Value: &expb.EvaluatedFlag_StringValue{StringValue: "cache:/tmp/.cache, other:/other"}},
	})

	// The experiment's volumes should take precedence over the platform
	// property.
	err = ApplyOverrides(ctx, testenv.GetTestEnv(t), bare, platformProps, &repb.ExecutionTask{Command: &repb.Command{}})
	require.NoError(t, err)
	want, err := platform.ParsePersistentVolumes("cache:/tmp/.cache", "other:/other")
	require.NoError(t, err)
	require.Equal(t, want, platformProps.PersistentVolumes)
}

func TestEnvAndArgOverrides(t *testing.T) {
	plat := &repb.Platform{Properties: []*repb.Platform_Property{
		{Name: "env-overrides", Value: "A=1,B=2,A=3"},
		{Name: "env-overrides-base64", Value: base64.StdEncoding.EncodeToString([]byte(`C={"some":1,"value":2}`))},
		{Name: "secret-env-overrides", Value: "SECRET_A=s1"},
		{Name: "secret-env-overrides-base64", Value: base64.StdEncoding.EncodeToString([]byte(`SECRET_B={"key":"val"}`))},
		{Name: "extra-args", Value: "--foo,--bar=baz"},
	}}
	platformProps, err := platform.ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
	require.NoError(t, err)
	execProps := bare
	command := &repb.Command{
		Arguments: []string{"./some_cmd"},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			{Name: "A", Value: "0"},
		},
	}
	env := testenv.GetTestEnv(t)
	err = ApplyOverrides(t.Context(), env, execProps, platformProps, &repb.ExecutionTask{Command: command})
	require.NoError(t, err)

	expectedCmd := &repb.Command{
		Arguments: []string{"./some_cmd", "--foo", "--bar=baz"},
		EnvironmentVariables: []*repb.Command_EnvironmentVariable{
			// Should just tack on env vars as-is. Runner implementations will ensure
			// that if there are multiple with the same name, the last one wins.
			{Name: "A", Value: "0"},
			{Name: "A", Value: "1"},
			{Name: "B", Value: "2"},
			{Name: "A", Value: "3"},
			{Name: "C", Value: `{"some":1,"value":2}`},
			// Secret env overrides are appended after regular env overrides.
			{Name: "SECRET_A", Value: "s1"},
			{Name: "SECRET_B", Value: `{"key":"val"}`},
			// Secret env override names are registered for CI runner log redaction.
			{Name: ci_runner_env.BuildBuddySecretEnvVarNamesForRedaction, Value: `["SECRET_A","SECRET_B"]`},
		},
	}

	expectedCmdText, err := prototext.Marshal(expectedCmd)
	require.NoError(t, err)
	commandText, err := prototext.Marshal(command)
	require.NoError(t, err)
	require.Equal(t, expectedCmdText, commandText)
}

func TestRunUnder(t *testing.T) {
	for _, tc := range []struct {
		name         string
		runUnder     string
		initialArgs  []string
		expectedArgs []string
	}{
		{
			name:         "single token",
			runUnder:     "tools/wrapper.sh",
			initialArgs:  []string{"./some_test", "--test-arg"},
			expectedArgs: []string{"tools/wrapper.sh", "./some_test", "--test-arg"},
		},
		{
			name:         "multiple tokens",
			runUnder:     "tools/wrapper.sh --flag",
			initialArgs:  []string{"./some_test"},
			expectedArgs: []string{"tools/wrapper.sh", "--flag", "./some_test"},
		},
		{
			name:         "quoted argument with spaces",
			runUnder:     "tools/wrapper.sh 'with spaces'",
			initialArgs:  []string{"./some_test"},
			expectedArgs: []string{"tools/wrapper.sh", "with spaces", "./some_test"},
		},
		{
			name:         "leading and trailing whitespace stripped",
			runUnder:     "  tools/wrapper.sh  ",
			initialArgs:  []string{"./some_test"},
			expectedArgs: []string{"tools/wrapper.sh", "./some_test"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plat := &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "run-under", Value: tc.runUnder},
			}}
			platformProps, err := platform.ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
			require.NoError(t, err)
			command := &repb.Command{Arguments: tc.initialArgs}
			env := testenv.GetTestEnv(t)
			err = ApplyOverrides(t.Context(), env, bare, platformProps, &repb.ExecutionTask{Command: command})
			require.NoError(t, err)
			require.Equal(t, tc.expectedArgs, command.Arguments)
		})
	}
}

func TestApplyOverrides_CIRunnerEnvVars(t *testing.T) {
	flags.Set(t, "grpc_client_origin_header", "internal")
	flags.Set(t, "app.client_identity.key", "test-client-identity-signing-key")
	cis, err := clientidentity.New(clockwork.NewRealClock())
	require.NoError(t, err)

	ciRunnerArgs := []string{"./buildbuddy_ci_runner", "--bazel_command=test //..."}
	for _, tc := range []struct {
		name            string
		args            []string
		platformProps   []*repb.Platform_Property
		identityService bool
		expectArgs      []string
		expectOrigin    bool
		expectIdentity  bool
	}{
		{
			name:            "ci runner",
			args:            ciRunnerArgs,
			identityService: true,
			expectOrigin:    true,
			expectIdentity:  true,
		},
		{
			// run-under is prepended to the arguments before the env vars are
			// added, so the CI runner check must not look at the wrapped
			// argument list.
			name: "ci runner with run-under",
			args: ciRunnerArgs,
			platformProps: []*repb.Platform_Property{
				{Name: "run-under", Value: "tools/wrapper.sh --flag"},
			},
			identityService: true,
			expectArgs:      append([]string{"tools/wrapper.sh", "--flag"}, ciRunnerArgs...),
			expectOrigin:    true,
			expectIdentity:  true,
		},
		{
			name:         "ci runner without identity service",
			args:         ciRunnerArgs,
			expectOrigin: true,
		},
		{
			// The command decides, not the workflow-id property.
			name: "regular action with workflow-id",
			args: []string{"./some_test", "--test-arg"},
			platformProps: []*repb.Platform_Property{
				{Name: "workflow-id", Value: "WF123"},
			},
			identityService: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &repb.ExecutionTask{Command: &repb.Command{
				Arguments: tc.args,
				Platform:  &repb.Platform{Properties: tc.platformProps},
			}}
			platformProps, err := platform.ParseProperties(task)
			require.NoError(t, err)
			env := testenv.GetTestEnv(t)
			if tc.identityService {
				env.SetClientIdentityService(cis)
			}
			err = ApplyOverrides(t.Context(), env, bare, platformProps, task)
			require.NoError(t, err)

			if tc.expectArgs != nil {
				require.Equal(t, tc.expectArgs, task.GetCommand().GetArguments())
			}
			envVars := map[string]string{}
			for _, e := range task.GetCommand().GetEnvironmentVariables() {
				envVars[e.GetName()] = e.GetValue()
			}

			origin, ok := envVars[ci_runner_env.BBGrpcClientOriginEnvVarName]
			require.Equal(t, tc.expectOrigin, ok, "%s present", ci_runner_env.BBGrpcClientOriginEnvVarName)
			if ok {
				require.Equal(t, "internal", origin)
			}

			identity, ok := envVars[ci_runner_env.BBGrpcClientIdentityEnvVarName]
			require.Equal(t, tc.expectIdentity, ok, "%s present", ci_runner_env.BBGrpcClientIdentityEnvVarName)
			if ok {
				ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(authutil.ClientIdentityHeaderName, identity))
				ctx, err = cis.ValidateIncomingIdentity(ctx)
				require.NoError(t, err)
				id, err := cis.IdentityFromContext(ctx)
				require.NoError(t, err)
				require.Equal(t, &interfaces.ClientIdentity{
					Origin: interfaces.ClientIdentityInternalOrigin,
					Client: interfaces.ClientIdentityWorkflow,
				}, id)
			}
		})
	}
}

func TestExtraEnvVars(t *testing.T) {
	for _, tc := range []struct {
		name            string
		extraEnvVars    []string
		expectedEnvVars []*repb.Command_EnvironmentVariable
	}{
		{
			name:         "set env var to value",
			extraEnvVars: []string{"FOO=bar"},
			expectedEnvVars: []*repb.Command_EnvironmentVariable{
				{Name: "FOO", Value: "bar"},
			},
		},
		{
			name:         "set env var to value containing =",
			extraEnvVars: []string{"FOO=bar=baz"},
			expectedEnvVars: []*repb.Command_EnvironmentVariable{
				{Name: "FOO", Value: "bar=baz"},
			},
		},
		{
			name:         "inherit process env var",
			extraEnvVars: []string{"FOO"},
			expectedEnvVars: []*repb.Command_EnvironmentVariable{
				{Name: "FOO", Value: "process-foo-value"},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("FOO", "process-foo-value")
			flags.Set(t, "executor.extra_env_vars", tc.extraEnvVars)

			env := testenv.GetTestEnv(t)
			cmd := &repb.Command{}
			platformProps := &platform.Properties{}
			ApplyOverrides(t.Context(), env, podmanAndFirecracker, platformProps, &repb.ExecutionTask{Command: cmd})
			require.Empty(t, cmp.Diff(
				tc.expectedEnvVars,
				cmd.EnvironmentVariables,
				protocmp.Transform(),
			))
		})
	}
}

func TestContainerImageNameRewrite(t *testing.T) {
	for _, tc := range []struct {
		name         string
		rewriteRules []ImageRewrite
		input        string
		expected     string
	}{
		{
			name:     "no rules",
			input:    "docker://gcr.io/my-project/my-image:latest",
			expected: "gcr.io/my-project/my-image:latest",
		},
		{
			name: "matching prefix is rewritten",
			rewriteRules: []ImageRewrite{
				{Prefix: "gcr.io/old-project/", Replacement: "gcr.io/new-project/"},
			},
			input:    "docker://gcr.io/old-project/my-image:latest",
			expected: "gcr.io/new-project/my-image:latest",
		},
		{
			name: "non-matching prefix is not rewritten",
			rewriteRules: []ImageRewrite{
				{Prefix: "gcr.io/other-project/", Replacement: "gcr.io/new-project/"},
			},
			input:    "docker://gcr.io/my-project/my-image:latest",
			expected: "gcr.io/my-project/my-image:latest",
		},
		{
			name: "only first matching rule is applied",
			rewriteRules: []ImageRewrite{
				{Prefix: "gcr.io/", Replacement: "mirror.example.com/"},
				{Prefix: "gcr.io/", Replacement: "other-mirror.example.com/"},
			},
			input:    "docker://gcr.io/my-project/my-image:latest",
			expected: "mirror.example.com/my-project/my-image:latest",
		},
		{
			name: "rewrite without docker prefix",
			rewriteRules: []ImageRewrite{
				{Prefix: "gcr.io/", Replacement: "mirror.example.com/"},
			},
			input:    "gcr.io/my-project/my-image:latest",
			expected: "mirror.example.com/my-project/my-image:latest",
		},
		{
			name: "rewrite combined with region replacement",
			rewriteRules: []ImageRewrite{
				{Prefix: "gcr.io/", Replacement: "{{region}}.mirror.example.com/"},
			},
			input:    "docker://gcr.io/my-project/my-image:latest",
			expected: "us-west1.mirror.example.com/my-project/my-image:latest",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "executor.container_image_name_rewrites", tc.rewriteRules)
			flags.Set(t, "executor.container_registry_region", "us-west1")
			result := containerImageName(tc.input)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func TestDefaultImageInPlatform(t *testing.T) {
	flags.Set(t, "executor.default_image", "gcr.io/default:v1")
	flags.Set(t, "executor.container_image_name_rewrites", []ImageRewrite{{Prefix: "gcr.io/", Replacement: "gcr.io/mirror/"}})
	expflag.SetFlagProvider(expflag.NewContextProvider())
	t.Cleanup(func() { expflag.SetFlagProvider(nil) })
	apply := func(t *testing.T, ctx context.Context, task *repb.ExecutionTask) string {
		platformProps, err := platform.ParseProperties(task)
		require.NoError(t, err)
		require.NoError(t, ApplyOverrides(ctx, testenv.GetTestEnv(t), docker, platformProps, task))
		return platformProps.ContainerImage
	}
	// Each call returns fresh properties, since ApplyOverrides mutates them in
	// place.
	plat := func(props ...*repb.Platform_Property) *repb.Platform {
		return &repb.Platform{Properties: props}
	}
	osFamily := func() *repb.Platform_Property { return &repb.Platform_Property{Name: "OSFamily", Value: "linux"} }
	recycle := func() *repb.Platform_Property { return &repb.Platform_Property{Name: "recycle-runner", Value: "true"} }
	image := func(v string) *repb.Platform_Property {
		return &repb.Platform_Property{Name: "container-image", Value: v}
	}

	// The image an explicit request for the default resolves to.
	const explicitImage = "gcr.io/mirror/default:v1"
	require.Equal(t, explicitImage, apply(t, t.Context(), &repb.ExecutionTask{Command: &repb.Command{Platform: plat(image("docker://gcr.io/default:v1"))}}))

	for _, tc := range []struct {
		name      string
		enabled   bool
		task      *repb.ExecutionTask
		wantImage string
		wantTask  *repb.ExecutionTask
	}{
		{
			// The platform is unchanged and the default is rewritten twice, as
			// before.
			name:      "off",
			task:      &repb.ExecutionTask{Command: &repb.Command{Platform: plat(osFamily(), recycle())}},
			wantImage: "gcr.io/mirror/mirror/default:v1",
			wantTask:  &repb.ExecutionTask{Command: &repb.Command{Platform: plat(osFamily(), recycle())}},
		},
		{
			// The default is inserted in sorted position and handled like an
			// explicit request for it.
			name:      "on, no image",
			enabled:   true,
			task:      &repb.ExecutionTask{Command: &repb.Command{Platform: plat(osFamily(), recycle())}},
			wantImage: explicitImage,
			wantTask:  &repb.ExecutionTask{Command: &repb.Command{Platform: plat(osFamily(), image("docker://gcr.io/default:v1"), recycle())}},
		},
		{
			name:      "on, none replaced",
			enabled:   true,
			task:      &repb.ExecutionTask{Command: &repb.Command{Platform: plat(image("none"))}},
			wantImage: explicitImage,
			wantTask:  &repb.ExecutionTask{Command: &repb.Command{Platform: plat(image("docker://gcr.io/default:v1"))}},
		},
		{
			// Both the Action and Command platforms are updated.
			name:    "on, Action.Platform present",
			enabled: true,
			task: &repb.ExecutionTask{
				Action:  &repb.Action{Platform: plat(recycle())},
				Command: &repb.Command{Platform: plat(recycle())},
			},
			wantImage: explicitImage,
			wantTask: &repb.ExecutionTask{
				Action:  &repb.Action{Platform: plat(image("docker://gcr.io/default:v1"), recycle())},
				Command: &repb.Command{Platform: plat(image("docker://gcr.io/default:v1"), recycle())},
			},
		},
		{
			// The overriding image is recorded in the platform.
			name:    "on, header override",
			enabled: true,
			task: &repb.ExecutionTask{
				Command:           &repb.Command{Platform: plat(image("docker://gcr.io/default:v1"))},
				PlatformOverrides: plat(image("docker://gcr.io/other:v1")),
			},
			wantImage: "gcr.io/mirror/other:v1",
			wantTask: &repb.ExecutionTask{
				Command:           &repb.Command{Platform: plat(image("docker://gcr.io/other:v1"))},
				PlatformOverrides: plat(image("docker://gcr.io/other:v1")),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			if tc.enabled {
				ctx = expflag.ContextWithEvaluatedFlags(ctx, []*expb.EvaluatedFlag{{
					Name:  execution_experiments.DefaultImageInPlatform.Name(),
					Value: &expb.EvaluatedFlag_BoolValue{BoolValue: true},
				}})
			}
			require.Equal(t, tc.wantImage, apply(t, ctx, tc.task))
			require.Empty(t, cmp.Diff(tc.wantTask, tc.task, protocmp.Transform()))
		})
	}
}

func TestSnapshotSalt(t *testing.T) {
	expflag.SetFlagProvider(expflag.NewContextProvider())
	t.Cleanup(func() { expflag.SetFlagProvider(nil) })
	for _, tc := range []struct {
		name            string
		isolation       string
		forcedIsolation string
		recycle         bool
		providedSalt    string
		salt            string
		wantSalt        string
	}{
		{name: "recyclable Firecracker", isolation: "firecracker", recycle: true, salt: "salt", wantSalt: "salt"},
		{name: "forced Firecracker", isolation: "podman", forcedIsolation: "firecracker", recycle: true, salt: "salt", wantSalt: "salt"},
		{name: "empty salt", isolation: "firecracker", recycle: true},
		{name: "non-recyclable Firecracker", isolation: "firecracker", salt: "salt"},
		{name: "recyclable Podman", isolation: "podman", recycle: true, salt: "salt"},
		{name: "recyclable bare", isolation: "none", recycle: true, salt: "salt"},
		{name: "overrides provided salt", isolation: "firecracker", recycle: true, providedSalt: "original", salt: "salt", wantSalt: "salt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "executor.forced_network_isolation_type", tc.forcedIsolation)
			ctx := expflag.ContextWithEvaluatedFlags(t.Context(), []*expb.EvaluatedFlag{{
				Name:  execution_experiments.SnapshotSalt.Name(),
				Value: &expb.EvaluatedFlag_StringValue{StringValue: tc.salt},
			}})
			plat := &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "recycle-runner", Value: fmt.Sprint(tc.recycle)},
				{Name: platform.WorkloadIsolationPropertyName, Value: tc.isolation},
			}}
			if tc.providedSalt != "" {
				plat.Properties = append(plat.Properties, &repb.Platform_Property{Name: platform.SnapshotSaltPropertyName, Value: tc.providedSalt})
			}
			task := &repb.ExecutionTask{
				Action:  &repb.Action{Platform: plat},
				Command: &repb.Command{Platform: plat.CloneVT()},
			}
			original := task.CloneVT()
			props, err := platform.ParseProperties(task)
			require.NoError(t, err)
			execProps := &ExecutorProperties{SupportedIsolationTypes: []platform.ContainerType{
				platform.BareContainerType, platform.PodmanContainerType, platform.FirecrackerContainerType,
			}}
			require.NoError(t, ApplyOverrides(ctx, testenv.GetTestEnv(t), execProps, props, task))

			assert.Equal(t, tc.wantSalt, platform.FindValue(platform.GetProto(task.Action, task.Command), platform.SnapshotSaltPropertyName))
			assert.Equal(t, tc.wantSalt, platform.FindValue(task.Command.Platform, platform.SnapshotSaltPropertyName))
			if tc.wantSalt == "" {
				require.Empty(t, cmp.Diff(original, task, protocmp.Transform()))
			}
		})
	}
}

func TestOfflineOCIRequiresDedicatedExecutor(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("OCI is only supported on Linux")
	}
	flags.Set(t, "executor.enable_oci", true)
	flags.Set(t, "executor.enable_bare_runner", true)
	require.NoError(t, ValidateIsolationTypes())

	flags.Set(t, "executor.oci.offline", true)
	require.ErrorContains(t, ValidateIsolationTypes(), "only enabled isolation type")
	flags.Set(t, "executor.enable_bare_runner", false)
	require.NoError(t, ValidateIsolationTypes())
	flags.Set(t, "executor.enable_oci", false)
	require.ErrorContains(t, ValidateIsolationTypes(), "only enabled isolation type")
}

func TestOfflineOCINetworkPolicy(t *testing.T) {
	flags.Set(t, "executor.oci.offline", true)
	env := testenv.GetTestEnv(t)
	execProps := &ExecutorProperties{SupportedIsolationTypes: []platform.ContainerType{platform.OCIContainerType}}
	for _, tc := range []struct {
		name, network, dockerNetwork string
		rejected                     bool
	}{
		{name: "default OCI"},
		{name: "legacy none", dockerNetwork: "none"},
		{name: "legacy off", dockerNetwork: "off"},
		{
			name:          "network overrides bridge",
			network:       "off",
			dockerNetwork: "bridge",
		},
		{
			name:          "network overrides none",
			network:       "external",
			dockerNetwork: "none",
			rejected:      true,
		},
		{name: "legacy host", dockerNetwork: "host", rejected: true},
		{name: "legacy bridge", dockerNetwork: "bridge", rejected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &repb.ExecutionTask{
				Command: &repb.Command{Platform: &repb.Platform{Properties: []*repb.Platform_Property{
					{Name: "container-image", Value: "docker://alpine"},
					{Name: "dockerNetwork", Value: tc.dockerNetwork},
					{Name: "recycle-runner", Value: "true"},
				}}},
				PlatformOverrides: &repb.Platform{Properties: []*repb.Platform_Property{
					{Name: "network", Value: tc.network},
				}},
			}
			props, err := platform.ParseProperties(task)
			require.NoError(t, err)
			err = ApplyOverrides(t.Context(), env, execProps, props, task)
			if tc.rejected {
				require.True(t, status.IsInvalidArgumentError(err), "%v", err)
				require.ErrorContains(t, err, "offline OCI executor")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestForceNetworkIsolationType(t *testing.T) {
	for _, testCase := range []struct {
		dockerNetworkValue         string
		workloadIsolationType      string
		forcedNetworkIsolationType string
		expectedIsolationType      string
	}{
		// No override set -- behavior unchanged.
		{"", "podman", "", "podman"},
		{"host", "podman", "", "podman"},
		{"none", "podman", "", "podman"},

		// Override set: everything except "none" should
		// trigger an override.
		{"", "podman", "firecracker", "firecracker"},
		{"host", "podman", "firecracker", "firecracker"},
		{"none", "podman", "firecracker", "podman"},
	} {
		plat := &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "container-image", Value: "docker://alpine"},
			{Name: "dockerNetwork", Value: testCase.dockerNetworkValue},
			{Name: "workload-isolation-type", Value: testCase.workloadIsolationType},
		}}

		flags.Set(t, "executor.forced_network_isolation_type", testCase.forcedNetworkIsolationType)

		platformProps, err := platform.ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.NoError(t, err)
		env := testenv.GetTestEnv(t)
		env.SetXcodeLocator(&xcodeLocator{})
		err = ApplyOverrides(t.Context(), env, podmanAndFirecracker, platformProps, &repb.ExecutionTask{Command: &repb.Command{}})
		assert.NoError(t, err)
		assert.Equal(t, testCase.expectedIsolationType, platformProps.WorkloadIsolationType, testCase)
	}
}

type xcodeLocator struct {
	sdks12_2    map[string]string
	sdks12_4    map[string]string
	sdksDefault map[string]string
}

func (x *xcodeLocator) PathsForVersionAndSDK(ctx context.Context, xcodeVersion, sdk string, sdkRootOverridden bool) (string, string, error) {
	var developerDir string
	var sdkPath string
	if strings.HasPrefix(xcodeVersion, "12.2") {
		developerDir = "/Applications/Xcode_12.2.app/Contents/Developer"
		sdkPath = x.sdks12_2[sdk]
	} else if strings.HasPrefix(xcodeVersion, "12.4") {
		developerDir = "/Applications/Xcode_12.4.app/Contents/Developer"
		sdkPath = x.sdks12_4[sdk]
	} else {
		if sdk == "" && xcodeVersion != "" {
			return "", "", status.FailedPreconditionErrorf("Xcode version %s not installed on remote executor", xcodeVersion)
		}
		developerDir = "/Applications/Xcode.app/Contents/Developer"
		sdkPath = x.sdksDefault[sdk]
	}
	if sdk == "" {
		return developerDir, "", nil
	}
	if sdkPath == "" {
		return "", "", fmt.Errorf("Invalid SDK '%s' for Xcode '%s'", sdk, xcodeVersion)
	}
	if sdkRootOverridden {
		return developerDir, "", nil
	}
	sdkRoot := fmt.Sprintf("%s/%s", developerDir, sdkPath)
	return developerDir, sdkRoot, nil
}

func (x *xcodeLocator) Versions() []string {
	return []string{}
}
