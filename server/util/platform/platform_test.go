package platform

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/testing/protocmp"

	fcpb "github.com/buildbuddy-io/buildbuddy/proto/firecracker"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
	gstatus "google.golang.org/grpc/status"
)

func TestIsCIRunnerCommand(t *testing.T) {
	for _, executable := range []string{
		"./buildbuddy_ci_runner",
		"./buildbuddy_ci_runner.exe",
		`.\buildbuddy_ci_runner`,
		`.\buildbuddy_ci_runner.exe`,
	} {
		cmd := &repb.Command{Arguments: []string{executable}}
		require.True(t, IsCIRunnerCommand(cmd))
	}

	require.False(t, IsCIRunnerCommand(&repb.Command{Arguments: []string{"./something_else"}}))
}

func TestParse_OS(t *testing.T) {
	for _, testCase := range []struct {
		rawValue      string
		expectedValue string
	}{
		{"", "linux"},
		{"linux", "linux"},
		{"darwin", "darwin"},
	} {
		plat := &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "OSFamily", Value: testCase.rawValue},
		}}
		platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.NoError(t, err)
		assert.Equal(t, testCase.expectedValue, platformProps.OS)
	}

	// Empty case
	plat := &repb.Platform{Properties: []*repb.Platform_Property{}}
	platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
	require.NoError(t, err)
	assert.Equal(t, "linux", platformProps.OS)
}

func TestParse_Arch(t *testing.T) {
	for _, testCase := range []struct {
		rawValue      string
		expectedValue string
	}{
		{"", "amd64"},
		{"amd64", "amd64"},
		{"arm64", "arm64"},
	} {
		plat := &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "Arch", Value: testCase.rawValue},
		}}
		platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.NoError(t, err)
		assert.Equal(t, testCase.expectedValue, platformProps.Arch)
	}

	// Empty case
	plat := &repb.Platform{Properties: []*repb.Platform_Property{}}
	platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
	require.NoError(t, err)
	assert.Equal(t, "amd64", platformProps.Arch)
}

func TestParse_InputPrefetchMode(t *testing.T) {
	for _, testCase := range []struct {
		name          string
		value         string
		expectedValue string
		wantError     bool
	}{
		{
			name:          "unset",
			expectedValue: "",
		},
		{
			name:      "prefetch",
			value:     "prefetch",
			wantError: true,
		},
		{
			name:          "all",
			value:         InputPrefetchModeAll,
			expectedValue: InputPrefetchModeAll,
		},
		{
			name:          "none",
			value:         InputPrefetchModeNone,
			expectedValue: InputPrefetchModeNone,
		},
		{
			name:          "used-only",
			value:         "used-only",
			expectedValue: InputPrefetchModeUsedOnly,
		},
		{
			name:      "invalid",
			value:     "invalid",
			wantError: true,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			platformProto := &repb.Platform{}
			if testCase.value != "" {
				platformProto.Properties = append(platformProto.Properties, &repb.Platform_Property{
					Name:  InputPrefetchModePropertyName,
					Value: testCase.value,
				})
			}
			properties, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: platformProto}})
			if testCase.wantError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, testCase.expectedValue, properties.InputPrefetchMode)
		})
	}
}

func TestParseProperties_InputPrefetchBlocking_NilUnlessTaskSetsProperty(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string
		want  *bool
	}{
		{name: "Unset", value: "", want: nil},
		{name: "True", value: "true", want: new(true)},
		{name: "False", value: "false", want: new(false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &repb.ExecutionTask{Command: &repb.Command{}}
			if tc.value != "" {
				SetValueForTask(task, InputPrefetchBlockingPropertyName, tc.value)
			}

			properties, err := ParseProperties(task)
			require.NoError(t, err)

			blocking := properties.InputPrefetchBlocking
			require.Equal(t, tc.want, blocking)
		})
	}
}

func TestParse_FirecrackerVFS(t *testing.T) {
	platformProto := &repb.Platform{Properties: []*repb.Platform_Property{
		{Name: enableVFSPropertyName, Value: "true"},
		{Name: WorkloadIsolationPropertyName, Value: string(FirecrackerContainerType)},
	}}
	properties, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: platformProto}})
	require.NoError(t, err)
	require.True(t, properties.EnableVFS)
}

func TestParse_Pool(t *testing.T) {
	for _, testCase := range []struct {
		rawValue      string
		expectedValue string
	}{
		{"", ""},
		{"default", ""},
		{"my-pool", "my-pool"},
	} {
		plat := &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "Pool", Value: testCase.rawValue},
		}}
		platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.NoError(t, err)
		assert.Equal(t, testCase.expectedValue, platformProps.Pool)
	}

	// Empty case
	plat := &repb.Platform{Properties: []*repb.Platform_Property{}}
	platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
	require.NoError(t, err)
	assert.Equal(t, "", platformProps.Pool)
}

func TestParse_EstimatedBCU(t *testing.T) {
	for _, testCase := range []struct {
		name          string
		rawValue      string
		expectedValue float64
	}{
		{"EstimatedComputeUnits", "", 0},
		{"EstimatedComputeUnits", "NOT_A_VALID_NUMBER", 0},
		{"EstimatedComputeUnits", "0", 0},
		{"EstimatedComputeUnits", "1", 1},
		{"EstimatedComputeUnits", " 1 ", 1},
		{"estimatedcomputeunits", "1", 1},
		{"EstimatedComputeUnits", "0.5", 0.5},
	} {
		plat := &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: testCase.name, Value: testCase.rawValue},
		}}
		platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.NoError(t, err)
		assert.Equal(t, testCase.expectedValue, platformProps.EstimatedComputeUnits)
	}
}

func TestParse_EstimatedFreeDisk(t *testing.T) {
	for _, testCase := range []struct {
		name          string
		rawValue      string
		expectedValue int64
	}{
		{"EstimatedFreeDiskBytes", "", 0},
		{"EstimatedFreeDiskBytes", "NOT_AN_INT", 0},
		{"EstimatedFreeDiskBytes", "0", 0},
		{"EstimatedFreeDiskBytes", "1", 1},
		{"EstimatedFreeDiskBytes", " 1 ", 1},
		{"estimatedfreediskbytes", "1", 1},
		{"EstimatedFreeDiskBytes", "1000B", 1000},
		{"EstimatedFreeDiskBytes", "1e3", 1000},
		{"EstimatedFreeDiskBytes", "1M", 1024 * 1024},
		{"EstimatedFreeDiskBytes", "1GB", 1024 * 1024 * 1024},
		{"EstimatedFreeDiskBytes", "2.0GB", 2 * 1024 * 1024 * 1024},
	} {
		plat := &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: testCase.name, Value: testCase.rawValue},
		}}
		platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.NoError(t, err)
		assert.Equal(t, testCase.expectedValue, platformProps.EstimatedFreeDiskBytes)
	}
}

func TestParse_EstimatedCPU(t *testing.T) {
	for _, testCase := range []struct {
		name          string
		rawValue      string
		expectedValue int64
	}{
		{"EstimatedCPU", "", 0},
		{"EstimatedCPU", "0.5", 500},
		{"EstimatedCPU", "1", 1000},
		{"EstimatedCPU", "+0.1e+1", 1000},
		{"EstimatedCPU", "4000m", 4000},
		{"EstimatedCPU", "4e3m", 4000},
	} {
		plat := &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: testCase.name, Value: testCase.rawValue},
		}}
		platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.NoError(t, err)
		assert.Equal(t, testCase.expectedValue, platformProps.EstimatedMilliCPU)
	}
}

func TestParse_EstimatedMemory(t *testing.T) {
	for _, testCase := range []struct {
		name          string
		rawValue      string
		expectedValue int64
	}{
		{"EstimatedMemory", "", 0},
		{"EstimatedMemory", "1000B", 1000},
		{"EstimatedMemory", "1e3", 1000},
		{"EstimatedMemory", "1M", 1024 * 1024},
		{"EstimatedMemory", "1GB", 1024 * 1024 * 1024},
		{"EstimatedMemory", "2.0GB", 2 * 1024 * 1024 * 1024},
	} {
		plat := &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: testCase.name, Value: testCase.rawValue},
		}}
		platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.NoError(t, err)
		assert.Equal(t, testCase.expectedValue, platformProps.EstimatedMemoryBytes)
	}
}

func TestParse_ShmSize(t *testing.T) {
	platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: &repb.Platform{}}})
	require.NoError(t, err)
	assert.Nil(t, platformProps.ShmSizeBytes)

	// shm-size is parsed using the same IEC byte-size parser as the other
	// byte-size platform properties.
	for _, testCase := range []struct {
		rawValue      string
		expectedValue *int64
		errPredicate  func(err error) bool
	}{
		{"", nil, nil},
		{"0", new(int64(0)), nil},
		{"1b", new(int64(1)), nil},
		{"1k", new(int64(1024)), nil},
		{"1m", new(int64(1024 * 1024)), nil},
		{"1g", new(int64(1024 * 1024 * 1024)), nil},
		{"1GB", new(int64(1024 * 1024 * 1024)), nil},
		{"1.5m", new(int64(3 * 1024 * 1024 / 2)), nil},
		{"-1", nil, status.IsInvalidArgumentError},
		{"-0.5", nil, status.IsInvalidArgumentError},
		// Intentionally disallowing percentages so actions to reduce action
		// dependencies on the physical host machine shape.
		{"50%", nil, status.IsInvalidArgumentError},
	} {
		t.Run(fmt.Sprintf("value=%q", testCase.rawValue), func(t *testing.T) {
			plat := &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: ShmSizePropertyName, Value: testCase.rawValue},
			}}
			platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
			if testCase.errPredicate != nil {
				require.True(t, testCase.errPredicate(err), "expected %v, got %v", testCase.errPredicate, err)
				require.Nil(t, platformProps)
			} else {
				require.NoError(t, err)
				require.Equal(t, testCase.expectedValue, platformProps.ShmSizeBytes)
			}
		})
	}
}

func TestParse_Duration(t *testing.T) {
	const durationProperty = "runner-recycling-max-wait"

	// Invalid values:
	for _, rawValue := range []string{
		"100",
		"blah",
	} {
		plat := &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: durationProperty, Value: rawValue},
		}}
		_, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.Error(t, err, "parse %q", rawValue)
	}

	// Valid values:
	for _, testCase := range []struct {
		rawValue      string
		expectedValue time.Duration
	}{
		{"", 0},
		{"10ms", 10 * time.Millisecond},
		{"-20ms", -20 * time.Millisecond},
		{"2s", 2 * time.Second},
		{"4m", 4 * time.Minute},
		{"-7m", -7 * time.Minute},
	} {
		plat := &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: durationProperty, Value: testCase.rawValue},
		}}
		platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.NoError(t, err)
		assert.Equal(t, testCase.expectedValue, platformProps.RunnerRecyclingMaxWait)
	}
}

func TestParse_CustomResources_Valid(t *testing.T) {
	props := []*repb.Platform_Property{
		{Name: "resources:FooBar", Value: "3.14"},
	}
	task := &repb.ExecutionTask{Command: &repb.Command{Platform: &repb.Platform{Properties: props}}}
	p, err := ParseProperties(task)
	require.NoError(t, err)
	require.Empty(t, cmp.Diff([]*scpb.CustomResource{{
		Name: "foobar", Value: 3.14,
	}}, p.CustomResources, protocmp.Transform()))
}

func TestParse_CustomResources_Invalid(t *testing.T) {
	props := []*repb.Platform_Property{
		{Name: "resources:foo", Value: "blah"},
	}
	task := &repb.ExecutionTask{Command: &repb.Command{Platform: &repb.Platform{Properties: props}}}
	_, err := ParseProperties(task)
	require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %s", gstatus.Code(err))
}

func TestParse_BazelResourceProperties(t *testing.T) {
	props := []*repb.Platform_Property{
		{Name: "resources:cpu", Value: "2.5"},
		{Name: "resources:memory", Value: "512"},
		{Name: "resources:gpu", Value: "1"},
	}
	task := &repb.ExecutionTask{Command: &repb.Command{Platform: &repb.Platform{Properties: props}}}
	p, err := ParseProperties(task)
	require.NoError(t, err)

	assert.Equal(t, int64(2500), p.EstimatedMilliCPU)
	assert.Equal(t, int64(512*1024*1024), p.EstimatedMemoryBytes)
	// Resource names Bazel doesn't define stay custom resources.
	require.Empty(t, cmp.Diff([]*scpb.CustomResource{{
		Name: "gpu", Value: 1,
	}}, p.CustomResources, protocmp.Transform()))
}

func TestParse_BazelResourceProperties_UnusableValuesIgnored(t *testing.T) {
	props := []*repb.Platform_Property{
		{Name: "resources:cpu", Value: "-1"},
		{Name: "resources:memory", Value: "0"},
		{Name: "resources:gpu", Value: "NaN"},
	}
	task := &repb.ExecutionTask{Command: &repb.Command{Platform: &repb.Platform{Properties: props}}}
	p, err := ParseProperties(task)
	require.NoError(t, err)

	// Values that can't produce a usable estimate are treated as unset rather
	// than yielding a negative, zero or NaN task size, and a NaN custom
	// resource is dropped instead of being sent to the scheduler.
	assert.Equal(t, int64(0), p.EstimatedMilliCPU)
	assert.Equal(t, int64(0), p.EstimatedMemoryBytes)
	assert.Empty(t, p.CustomResources)
}

func TestParse_BazelResourceProperties_ExplicitEstimatesWin(t *testing.T) {
	props := []*repb.Platform_Property{
		{Name: "resources:cpu", Value: "4"},
		{Name: "resources:memory", Value: "512"},
		{Name: "EstimatedCPU", Value: "1"},
		{Name: "EstimatedMemory", Value: "1GB"},
	}
	task := &repb.ExecutionTask{Command: &repb.Command{Platform: &repb.Platform{Properties: props}}}
	p, err := ParseProperties(task)
	require.NoError(t, err)

	assert.Equal(t, int64(1000), p.EstimatedMilliCPU)
	assert.Equal(t, int64(1024*1024*1024), p.EstimatedMemoryBytes)
	assert.Empty(t, p.CustomResources)
}

func TestParse_BazelResourceProperties_InvalidValue(t *testing.T) {
	props := []*repb.Platform_Property{
		{Name: "resources:cpu", Value: "blah"},
	}
	task := &repb.ExecutionTask{Command: &repb.Command{Platform: &repb.Platform{Properties: props}}}
	_, err := ParseProperties(task)
	require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %s", gstatus.Code(err))
}

func TestParse_OverrideSnapshotKey(t *testing.T) {
	key := &fcpb.SnapshotKey{
		SnapshotId:        "snapshot-id",
		InstanceName:      "instance-name",
		PlatformHash:      "platform-hash",
		ConfigurationHash: "config-hash",
		RunnerId:          "runner-id",
		Ref:               "ref",
		VersionId:         "version-id",
	}
	keyBytes, err := json.Marshal(key)
	require.NoError(t, err)
	props := []*repb.Platform_Property{
		{Name: SnapshotKeyOverridePropertyName, Value: string(keyBytes)},
	}
	task := &repb.ExecutionTask{Command: &repb.Command{Platform: &repb.Platform{Properties: props}}}
	p, err := ParseProperties(task)
	require.NoError(t, err)
	require.Empty(t, cmp.Diff(key, p.OverrideSnapshotKey, protocmp.Transform()))
}

func TestEnvOverridesError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		property string
		value    string
	}{
		{"missing equals", "env-overrides", "FOO"},
		{"base64 missing equals", "env-overrides-base64", base64.StdEncoding.EncodeToString([]byte("FOO"))},
		{"not_base64_encode", "env-overrides-base64", "D=123"},
		{"mixed_base64", "env-overrides-base64", base64.StdEncoding.EncodeToString([]byte(`C={"some":1,"value":2}`)) + "D=123"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plat := &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: tc.property, Value: tc.value},
			}}
			props, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
			require.Error(t, err)
			require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %s", gstatus.Code(err))
			require.Nil(t, props)
		})
	}
}

func TestSecretEnvOverridesError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		property string
		value    string
	}{
		{"missing equals", "secret-env-overrides", "FOO"},
		{"base64 missing equals", "secret-env-overrides-base64", base64.StdEncoding.EncodeToString([]byte("FOO"))},
		{"not_base64_encode", "secret-env-overrides-base64", "D=123"},
		{"mixed_base64", "secret-env-overrides-base64", base64.StdEncoding.EncodeToString([]byte(`C={"some":1,"value":2}`)) + "D=123"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plat := &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: tc.property, Value: tc.value},
			}}
			props, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
			require.Error(t, err)
			require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %s", gstatus.Code(err))
			require.Nil(t, props)
		})
	}
}

func TestPersistentVolumes(t *testing.T) {
	for _, tc := range []struct {
		name          string
		prop          string
		expected      []PersistentVolume
		expectedError error
	}{
		{
			name: "one volume",
			prop: "cache:/tmp/.cache",
			expected: []PersistentVolume{
				{name: "cache", containerPath: "/tmp/.cache"},
			},
			expectedError: nil,
		},
		{
			name: "multiple volumes",
			prop: "tmp_cache:/tmp/.cache,user_cache:/root/.cache",
			expected: []PersistentVolume{
				{name: "tmp_cache", containerPath: "/tmp/.cache"},
				{name: "user_cache", containerPath: "/root/.cache"},
			},
			expectedError: nil,
		},
		{
			name: "invalid volume name",
			prop: "..:/tmp/.cache",
			expected: []PersistentVolume{
				{name: "cache", containerPath: "/tmp/.cache"},
			},
			expectedError: status.InvalidArgumentError(`invalid persistent volume "..:/tmp/.cache": name can only contain alphanumeric characters, hyphens, and underscores`),
		},
		{
			name:          "empty volume name",
			prop:          ":/tmp/.cache",
			expected:      nil,
			expectedError: status.InvalidArgumentError(`invalid persistent volume ":/tmp/.cache": expected "<name>:<container_path>"`),
		},
		{
			name:          "empty mount path",
			prop:          "cache:",
			expected:      nil,
			expectedError: status.InvalidArgumentError(`invalid persistent volume "cache:": expected "<name>:<container_path>"`),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plat := &repb.Platform{Properties: []*repb.Platform_Property{
				{Name: "persistent-volumes", Value: tc.prop},
			}}
			platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
			if tc.expectedError == nil {
				require.Equal(t, tc.expected, platformProps.PersistentVolumes)
				require.NoError(t, err)
			} else {
				require.Nil(t, platformProps)
				require.Equal(t, tc.expectedError, err)
			}
		})
	}
}

func TestParse_ExecrootPath(t *testing.T) {
	for _, testCase := range []struct {
		rawValue      string
		expectedValue string
	}{
		{"", ""},
		{"/", "/"},
		{"/custom-execroot", "/custom-execroot"},
	} {
		plat := &repb.Platform{Properties: []*repb.Platform_Property{
			{Name: "execroot-path", Value: testCase.rawValue},
		}}
		platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
		require.NoError(t, err)
		assert.Equal(t, testCase.expectedValue, platformProps.ExecrootPath)
	}

	// Empty case
	plat := &repb.Platform{Properties: []*repb.Platform_Property{}}
	platformProps, err := ParseProperties(&repb.ExecutionTask{Command: &repb.Command{Platform: plat}})
	require.NoError(t, err)
	assert.Equal(t, "", platformProps.ExecrootPath)
}

func TestSetValue(t *testing.T) {
	prop := func(name, value string) *repb.Platform_Property {
		return &repb.Platform_Property{Name: name, Value: value}
	}
	for _, tc := range []struct {
		name  string
		props []*repb.Platform_Property
		want  []*repb.Platform_Property
	}{
		{
			name:  "empty",
			props: nil,
			want:  []*repb.Platform_Property{prop("container-image", "new")},
		},
		{
			name:  "replaces existing values including case variants",
			props: []*repb.Platform_Property{prop("Container-Image", "a"), prop("container-image", "b"), prop("OSFamily", "linux")},
			want:  []*repb.Platform_Property{prop("Container-Image", "new"), prop("container-image", "new"), prop("OSFamily", "linux")},
		},
		{
			name:  "inserts in sorted position",
			props: []*repb.Platform_Property{prop("arch", "amd64"), prop("recycle-runner", "true")},
			want:  []*repb.Platform_Property{prop("arch", "amd64"), prop("container-image", "new"), prop("recycle-runner", "true")},
		},
		{
			name:  "appends at end",
			props: []*repb.Platform_Property{prop("OSFamily", "linux"), prop("arch", "amd64")},
			want:  []*repb.Platform_Property{prop("OSFamily", "linux"), prop("arch", "amd64"), prop("container-image", "new")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &repb.Platform{Properties: tc.props}
			SetValue(p, "container-image", "new")
			require.Empty(t, cmp.Diff(&repb.Platform{Properties: tc.want}, p, protocmp.Transform()))
		})
	}
}

func TestSetValueForTask(t *testing.T) {
	plat := func(props ...*repb.Platform_Property) *repb.Platform {
		return &repb.Platform{Properties: props}
	}
	recycle := func() *repb.Platform_Property {
		return &repb.Platform_Property{Name: "recycle-runner", Value: "true"}
	}
	image := func() *repb.Platform_Property {
		return &repb.Platform_Property{Name: ContainerImagePropertyName, Value: "docker://img"}
	}
	for _, tc := range []struct {
		name string
		task *repb.ExecutionTask
		want *repb.ExecutionTask
		// Whether the Action and Command platforms are created by
		// SetValueForTask and so must be distinct objects.
		createsPlatforms bool
	}{
		{
			name: "only Command.Platform",
			task: &repb.ExecutionTask{Action: &repb.Action{}, Command: &repb.Command{Platform: plat(recycle())}},
			want: &repb.ExecutionTask{Action: &repb.Action{}, Command: &repb.Command{Platform: plat(image(), recycle())}},
		},
		{
			name: "only Action.Platform",
			task: &repb.ExecutionTask{Action: &repb.Action{Platform: plat(recycle())}, Command: &repb.Command{}},
			want: &repb.ExecutionTask{Action: &repb.Action{Platform: plat(image(), recycle())}, Command: &repb.Command{}},
		},
		{
			name: "both platforms",
			task: &repb.ExecutionTask{Action: &repb.Action{Platform: plat(recycle())}, Command: &repb.Command{Platform: plat()}},
			want: &repb.ExecutionTask{Action: &repb.Action{Platform: plat(image(), recycle())}, Command: &repb.Command{Platform: plat(image())}},
		},
		{
			name:             "neither platform",
			task:             &repb.ExecutionTask{Command: &repb.Command{}},
			want:             &repb.ExecutionTask{Action: &repb.Action{Platform: plat(image())}, Command: &repb.Command{Platform: plat(image())}},
			createsPlatforms: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			SetValueForTask(tc.task, ContainerImagePropertyName, "docker://img")
			require.Empty(t, cmp.Diff(tc.want, tc.task, protocmp.Transform()))
			if tc.createsPlatforms {
				require.NotSame(t, tc.task.GetAction().GetPlatform(), tc.task.GetCommand().GetPlatform())
			}
		})
	}
}

func TestRemoteHeaderOverrides(t *testing.T) {
	for _, tc := range []struct {
		name      string
		md        metadata.MD
		wantProps []*repb.Platform_Property
	}{
		{
			name:      "prefixed header",
			md:        metadata.Pairs("x-buildbuddy-platform.pool", "foo"),
			wantProps: []*repb.Platform_Property{{Name: "pool", Value: "foo"}},
		},
		{
			name: "value format",
			md: metadata.Pairs(
				"x-buildbuddy-platform", "resources:foo=1",
				"x-buildbuddy-platform", "secret-env-overrides=A=1,B=2",
			),
			wantProps: []*repb.Platform_Property{
				{Name: "resources:foo", Value: "1"},
				{Name: "secret-env-overrides", Value: "A=1,B=2"},
			},
		},
		{
			name: "both formats",
			md: metadata.Pairs(
				"x-buildbuddy-platform.pool", "prefixed",
				"x-buildbuddy-platform", "pool=value-format",
			),
			wantProps: []*repb.Platform_Property{{Name: "pool", Value: "value-format"}},
		},
		{
			name: "repeated property",
			md: metadata.Pairs(
				"x-buildbuddy-platform", "pool=first",
				"x-buildbuddy-platform", "pool=last",
			),
			wantProps: []*repb.Platform_Property{{Name: "pool", Value: "last"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			props, err := RemoteHeaderOverrides(metadata.NewIncomingContext(t.Context(), tc.md))
			require.NoError(t, err)
			require.Empty(t, cmp.Diff(tc.wantProps, props, protocmp.Transform()))
		})
	}
}

func TestRemoteHeaderOverrides_MalformedValue(t *testing.T) {
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("x-buildbuddy-platform", "pool"))
	_, err := RemoteHeaderOverrides(ctx)
	require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %s", gstatus.Code(err))
}
