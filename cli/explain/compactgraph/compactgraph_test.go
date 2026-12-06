package compactgraph_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"os"
	"path"
	"slices"
	"testing"
	"time"

	"github.com/bazelbuild/rules_go/go/runfiles"
	"github.com/buildbuddy-io/buildbuddy/cli/explain/compactgraph"
	"github.com/buildbuddy-io/buildbuddy/proto/spawn"
	"github.com/buildbuddy-io/buildbuddy/proto/spawn_diff"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestJavaNoopImplChange_7_3_1(t *testing.T) {
	spawnDiffs := diffLogs(t, "java_noop_impl_change", "7.3.1")
	require.Len(t, spawnDiffs, 3)

	{
		sd := spawnDiffs[0]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/main/java/com/example/lib/liblib.jar$", sd.PrimaryOutput)
		assert.Equal(t, "//src/main/java/com/example/lib:lib", sd.TargetLabel)
		assert.Equal(t, "Javac", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Equal(t, "src/main/java/com/example/lib/Lib.java", fd.GetOldFile().GetPath())
		assert.NotNil(t, fd.GetOldFile().GetDigest())
		assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
	}

	{
		sd := spawnDiffs[1]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/main/java/com/example/lib/liblib-hjar.jar$", sd.PrimaryOutput)
		assert.Equal(t, "//src/main/java/com/example/lib:lib", sd.TargetLabel)
		assert.Equal(t, "Turbine", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Equal(t, "src/main/java/com/example/lib/Lib.java", fd.GetOldFile().GetPath())
		assert.NotNil(t, fd.GetOldFile().GetDigest())
		assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
	}

	{
		sd := spawnDiffs[2]
		assert.Regexp(t, "^bazel-out/[^/]+/testlogs/src/test/java/com/example/lib/lib_test/test.log$", sd.PrimaryOutput)
		assert.Equal(t, "//src/test/java/com/example/lib:lib_test", sd.TargetLabel)
		assert.Equal(t, "TestRunner", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		assert.True(t, sd.GetModified().GetExpected())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_OutputContents{}, d.Diff)
		require.Len(t, d.GetOutputContents().GetFileDiffs(), 1)
		fd := d.GetOutputContents().GetFileDiffs()[0]
		assert.Regexp(t, "^bazel-out/[^/]+/testlogs/src/test/java/com/example/lib/lib_test/test.xml$", fd.GetOldFile().GetPath())
	}
}

func TestJavaNoopImplChange_8_0_0(t *testing.T) {
	spawnDiffs := diffLogs(t, "java_noop_impl_change", "8.0.0")
	require.Len(t, spawnDiffs, 3)

	{
		sd := spawnDiffs[0]
		assert.Regexp(t, "^bazel-out/[^/]+/testlogs/src/test/java/com/example/lib/lib_test/test.log$", sd.PrimaryOutput)
		assert.Equal(t, "//src/test/java/com/example/lib:lib_test", sd.TargetLabel)
		assert.Equal(t, "TestRunner", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		assert.True(t, sd.GetModified().GetExpected())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_OutputContents{}, d.Diff)
		require.Len(t, d.GetOutputContents().GetFileDiffs(), 1)
		fd := d.GetOutputContents().GetFileDiffs()[0]
		assert.Regexp(t, "^bazel-out/[^/]+/testlogs/src/test/java/com/example/lib/lib_test/test.xml$", fd.GetOldFile().GetPath())
	}

	{
		sd := spawnDiffs[1]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/main/java/com/example/lib/liblib-hjar.jar$", sd.PrimaryOutput)
		assert.Equal(t, "//src/main/java/com/example/lib:lib", sd.TargetLabel)
		assert.Equal(t, "Turbine", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Equal(t, "src/main/java/com/example/lib/Lib.java", fd.GetOldFile().GetPath())
		assert.NotNil(t, fd.GetOldFile().GetDigest())
		assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
	}

	{
		sd := spawnDiffs[2]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/main/java/com/example/lib/liblib.jar$", sd.PrimaryOutput)
		assert.Equal(t, "//src/main/java/com/example/lib:lib", sd.TargetLabel)
		assert.Equal(t, "Javac", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Equal(t, "src/main/java/com/example/lib/Lib.java", fd.GetOldFile().GetPath())
		assert.NotNil(t, fd.GetOldFile().GetDigest())
		assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
	}
}

func TestJavaImplChange_7_3_1(t *testing.T) {
	spawnDiffs := diffLogs(t, "java_impl_change", "7.3.1")
	require.Len(t, spawnDiffs, 3)

	{
		sd := spawnDiffs[0]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/main/java/com/example/lib/liblib.jar$", sd.PrimaryOutput)
		assert.Equal(t, "//src/main/java/com/example/lib:lib", sd.TargetLabel)
		assert.Equal(t, "Javac", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Equal(t, "src/main/java/com/example/lib/Lib.java", fd.GetOldFile().GetPath())
		assert.NotNil(t, fd.GetOldFile().GetDigest())
		assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
	}

	{
		sd := spawnDiffs[1]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/main/java/com/example/lib/liblib-hjar.jar$", sd.PrimaryOutput)
		assert.Equal(t, "//src/main/java/com/example/lib:lib", sd.TargetLabel)
		assert.Equal(t, "Turbine", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Equal(t, "src/main/java/com/example/lib/Lib.java", fd.GetOldFile().GetPath())
		assert.NotNil(t, fd.GetOldFile().GetDigest())
		assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
	}

	{
		sd := spawnDiffs[2]
		assert.Regexp(t, "^bazel-out/[^/]+/testlogs/src/test/java/com/example/lib/lib_test/test.log$", sd.PrimaryOutput)
		assert.Equal(t, "//src/test/java/com/example/lib:lib_test", sd.TargetLabel)
		assert.Equal(t, "TestRunner", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		assert.False(t, sd.GetModified().GetExpected())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/test/java/com/example/lib/lib_test.runfiles$", fd.GetOldDirectory().GetPath())
	}
}
func TestJavaImplChange_8_0_0(t *testing.T) {
	spawnDiffs := diffLogs(t, "java_impl_change", "8.0.0")
	require.Len(t, spawnDiffs, 2)

	{
		sd := spawnDiffs[0]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/main/java/com/example/lib/liblib-hjar.jar$", sd.PrimaryOutput)
		assert.Equal(t, "//src/main/java/com/example/lib:lib", sd.TargetLabel)
		assert.Equal(t, "Turbine", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Equal(t, "src/main/java/com/example/lib/Lib.java", fd.GetOldFile().GetPath())
		assert.NotNil(t, fd.GetOldFile().GetDigest())
		assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
	}

	{
		sd := spawnDiffs[1]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/main/java/com/example/lib/liblib.jar$", sd.PrimaryOutput)
		assert.Equal(t, "//src/main/java/com/example/lib:lib", sd.TargetLabel)
		assert.Equal(t, "Javac", sd.Mnemonic)
		assert.Equal(t, map[string]uint32{
			"Runfiles directory": 1,
			"TestRunner":         1,
		}, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Equal(t, "src/main/java/com/example/lib/Lib.java", fd.GetOldFile().GetPath())
		assert.NotNil(t, fd.GetOldFile().GetDigest())
		assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
	}
}

func TestJavaHeaderChange_7_3_1(t *testing.T) {
	spawnDiffs := diffLogs(t, "java_header_change", "7.3.1")
	require.Len(t, spawnDiffs, 3)

	{
		sd := spawnDiffs[0]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/main/java/com/example/lib/liblib.jar$", sd.PrimaryOutput)
		assert.Equal(t, "//src/main/java/com/example/lib:lib", sd.TargetLabel)
		assert.Equal(t, "Javac", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Equal(t, "src/main/java/com/example/lib/Lib.java", fd.GetOldFile().GetPath())
		assert.NotNil(t, fd.GetOldFile().GetDigest())
		assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
	}

	{
		sd := spawnDiffs[1]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/main/java/com/example/lib/liblib-hjar.jar$", sd.PrimaryOutput)
		assert.Equal(t, "//src/main/java/com/example/lib:lib", sd.TargetLabel)
		assert.Equal(t, "Turbine", sd.Mnemonic)
		assert.Equal(t, map[string]uint32{"Javac": 2}, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Equal(t, "src/main/java/com/example/lib/Lib.java", fd.GetOldFile().GetPath())
		assert.NotNil(t, fd.GetOldFile().GetDigest())
		assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
	}

	{
		sd := spawnDiffs[2]
		assert.Regexp(t, "^bazel-out/[^/]+/testlogs/src/test/java/com/example/lib/lib_test/test.log$", sd.PrimaryOutput)
		assert.Equal(t, "//src/test/java/com/example/lib:lib_test", sd.TargetLabel)
		assert.Equal(t, "TestRunner", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		assert.False(t, sd.GetModified().GetExpected())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/test/java/com/example/lib/lib_test.runfiles$", fd.GetOldDirectory().GetPath())
	}
}

func TestJavaHeaderChange_8_0_0(t *testing.T) {
	spawnDiffs := diffLogs(t, "java_header_change", "8.0.0")
	require.Len(t, spawnDiffs, 2)

	{
		sd := spawnDiffs[0]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/main/java/com/example/lib/liblib-hjar.jar$", sd.PrimaryOutput)
		assert.Equal(t, "//src/main/java/com/example/lib:lib", sd.TargetLabel)
		assert.Equal(t, "Turbine", sd.Mnemonic)
		assert.Equal(t, map[string]uint32{"Javac": 2}, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Equal(t, "src/main/java/com/example/lib/Lib.java", fd.GetOldFile().GetPath())
		assert.NotNil(t, fd.GetOldFile().GetDigest())
		assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
	}

	{
		sd := spawnDiffs[1]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/src/main/java/com/example/lib/liblib.jar$", sd.PrimaryOutput)
		assert.Equal(t, "//src/main/java/com/example/lib:lib", sd.TargetLabel)
		assert.Equal(t, "Javac", sd.Mnemonic)
		assert.Equal(t, map[string]uint32{
			"Runfiles directory": 1,
			"TestRunner":         1,
		}, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().Diffs[0]
		require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
		require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Equal(t, "src/main/java/com/example/lib/Lib.java", fd.GetOldFile().GetPath())
		assert.NotNil(t, fd.GetOldFile().GetDigest())
		assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
	}
}

func TestEnvChange(t *testing.T) {
	for _, bazelVersion := range []string{"7.3.1", "8.0.0"} {
		t.Run(bazelVersion, func(t *testing.T) {
			spawnDiffs := diffLogs(t, "env_change", "7.3.1")
			require.Len(t, spawnDiffs, 1)

			sd := spawnDiffs[0]
			assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out$", sd.PrimaryOutput)
			assert.Equal(t, "//pkg:gen", sd.TargetLabel)
			assert.Equal(t, "Genrule", sd.Mnemonic)
			assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
			require.Len(t, sd.GetModified().GetDiffs(), 1)
			d := sd.GetModified().Diffs[0]
			assert.Equal(t, map[string]string{
				"OLD_AND_NEW": "old",
				"OLD_ONLY":    "old_only",
			}, d.GetEnv().GetOldChanged())
			assert.Equal(t, map[string]string{
				"OLD_AND_NEW": "new",
				"NEW_ONLY":    "new_only",
			}, d.GetEnv().GetNewChanged())
		})
	}
}

func TestExecPropertiesChange(t *testing.T) {
	spawnDiffs := diffLogs(t, "exec_properties_change", "8.1.0")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out$", sd.PrimaryOutput)
	assert.Equal(t, "//pkg:gen", sd.TargetLabel)
	assert.Equal(t, "Genrule", sd.Mnemonic)
	assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	assert.Equal(t, map[string]string{
		"old_and_new": "old",
		"old_only":    "old_only",
	}, d.GetExecProperties().GetOldChanged())
	assert.Equal(t, map[string]string{
		"old_and_new": "new",
		"new_only":    "new_only",
	}, d.GetExecProperties().GetNewChanged())
}

func TestScrubbedInputs(t *testing.T) {
	spawnDiffs := diffLogs(t, "scrubbed_inputs", "8.1.0")
	// //pkg:ignores_input isn't reported since its changed input is omitted from its action digest and its output
	// didn't change.
	require.Len(t, spawnDiffs, 1)

	// //pkg:uses_input was executed again and its output changed, which is explained by the change to its scrubbed
	// input rather than by the spawn being non-hermetic.
	sd := spawnDiffs[0]
	assert.Equal(t, "//pkg:uses_input", sd.TargetLabel)
	assert.Equal(t, "Genrule", sd.Mnemonic)
	assert.False(t, sd.GetModified().GetExpected())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	fileDiffs := sd.GetModified().GetDiffs()[0].GetInputContents().GetFileDiffs()
	require.Len(t, fileDiffs, 1)
	assert.Equal(t, "pkg/used.txt", fileDiffs[0].GetLogicalPath())
}

func TestActionDigest(t *testing.T) {
	spawnDiffs := diffLogs(t, "action_digest", "8.1.0")
	diffs := make(map[string]*spawn_diff.SpawnDiff)
	for _, sd := range spawnDiffs {
		diffs[sd.TargetLabel+" "+sd.Mnemonic] = sd
	}
	// //pkg:scrubbed isn't reported since its args only changed in a way that doesn't affect its action digest.
	// //pkg:downstream has the same action digest since //pkg:salted produced the same output.
	require.ElementsMatch(t, []string{
		"//pkg:salted Genrule",
		"//pkg:remotable Genrule",
		"//pkg:cacheable Genrule",
		"//pkg:timeout_test TestRunner",
	}, slices.Collect(maps.Keys(diffs)))

	{
		sd := diffs["//pkg:salted Genrule"]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/salted.out$", sd.PrimaryOutput)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().GetDiffs()[0].GetActionDigest()
		require.NotNil(t, d)
		assert.NotEmpty(t, d.GetOld().GetHash())
		assert.NotEmpty(t, d.GetNew().GetHash())
		assert.NotEqual(t, d.GetOld().GetHash(), d.GetNew().GetHash())
	}
	{
		// The timeout is part of the action digest and thus reported rather than an unexplained digest change. The
		// TEST_TIMEOUT env var of both the test and the XML generation spawn is implied by it.
		sd := diffs["//pkg:timeout_test TestRunner"]
		assert.Equal(t, map[string]uint32{"TestRunner (XML generation)": 1}, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		timeout := sd.GetModified().GetDiffs()[0].GetTimeout()
		require.NotNil(t, timeout)
		assert.Equal(t, time.Minute, timeout.GetOld().AsDuration())
		assert.Equal(t, 2*time.Minute, timeout.GetNew().AsDuration())
	}
	{
		sd := diffs["//pkg:remotable Genrule"]
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().GetDiffs()[0].GetRemotable()
		require.NotNil(t, d)
		assert.True(t, d.GetOld())
		assert.False(t, d.GetNew())
	}
	{
		// The spawn also stopped being remote cacheable, which isn't reported separately since it's implied.
		sd := diffs["//pkg:cacheable Genrule"]
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		d := sd.GetModified().GetDiffs()[0].GetCacheable()
		require.NotNil(t, d)
		assert.True(t, d.GetOld())
		assert.False(t, d.GetNew())
	}
}

func TestSortByImpact(t *testing.T) {
	modified := func(label string, uncachedExecutionTime time.Duration, transitivelyInvalidated map[string]uint32) *spawn_diff.SpawnDiff {
		m := &spawn_diff.Modified{TransitivelyInvalidated: transitivelyInvalidated}
		if uncachedExecutionTime > 0 {
			m.UncachedExecutionTime = durationpb.New(uncachedExecutionTime)
		}
		return &spawn_diff.SpawnDiff{TargetLabel: label, Diff: &spawn_diff.SpawnDiff_Modified{Modified: m}}
	}
	spawnDiffs := []*spawn_diff.SpawnDiff{
		modified("//:fast", time.Second, map[string]uint32{"Genrule": 10}),
		{TargetLabel: "//:old_only", Diff: &spawn_diff.SpawnDiff_OldOnly{OldOnly: &spawn_diff.OldOnly{}}},
		modified("//:no_time_few", 0, map[string]uint32{"Genrule": 4}),
		{TargetLabel: "//:new_only", Diff: &spawn_diff.SpawnDiff_NewOnly{NewOnly: &spawn_diff.NewOnly{}}},
		modified("//:slow", time.Minute, nil),
		modified("//:no_time_many", 0, map[string]uint32{"Genrule": 2, "CppCompile": 3}),
		modified("//:fast_same", time.Second, map[string]uint32{"Genrule": 10}),
	}

	compactgraph.SortByImpact(spawnDiffs)

	var labels []string
	for _, sd := range spawnDiffs {
		labels = append(labels, sd.TargetLabel)
	}
	assert.Equal(t, []string{
		"//:old_only",
		"//:new_only",
		"//:slow",
		"//:fast",
		"//:fast_same",
		"//:no_time_many",
		"//:no_time_few",
	}, labels)
}

func TestTransitiveInvalidation(t *testing.T) {
	spawnDiffs := diffLogs(t, "transitive_invalidation", "8.0.0")
	require.Len(t, spawnDiffs, 2)

	{
		sd := spawnDiffs[0]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out_direct1$", sd.PrimaryOutput)
		assert.Equal(t, "//pkg:direct1", sd.TargetLabel)
		assert.Equal(t, "Genrule", sd.Mnemonic)
		assert.Equal(t, map[string]uint32{"Genrule": 3}, sd.GetModified().GetTransitivelyInvalidated())
		assert.Positive(t, sd.GetModified().GetUncachedExecutionTime().AsDuration())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		assert.Len(t, sd.GetModified().GetDiffs()[0].GetInputContents().GetFileDiffs(), 1)
	}
	{
		sd := spawnDiffs[1]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out_direct2$", sd.PrimaryOutput)
		assert.Equal(t, "//pkg:direct2", sd.TargetLabel)
		assert.Equal(t, "Genrule", sd.Mnemonic)
		assert.Equal(t, map[string]uint32{"Genrule": 3}, sd.GetModified().GetTransitivelyInvalidated())
		assert.Positive(t, sd.GetModified().GetUncachedExecutionTime().AsDuration())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		assert.Len(t, sd.GetModified().GetDiffs()[0].GetInputContents().GetFileDiffs(), 1)
	}
}

func TestTransitiveInvalidationForTool(t *testing.T) {
	spawnDiffs := diffLogs(t, "transitive_invalidation_for_tool", "8.0.0")
	require.Len(t, spawnDiffs, 2)

	{
		sd := spawnDiffs[0]
		assert.Regexp(t, "^bazel-out/[^/]+-fastbuild/bin/pkg/lib.out$", sd.PrimaryOutput)
		assert.Equal(t, "//pkg:library", sd.TargetLabel)
		assert.Equal(t, "Genrule", sd.Mnemonic)
		assert.Equal(t, map[string]uint32{"Genrule": 1}, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		assert.Len(t, sd.GetModified().GetDiffs()[0].GetInputContents().GetFileDiffs(), 1)
	}
	{
		sd := spawnDiffs[1]
		assert.Regexp(t, "^bazel-out/[^/]+-exec-[^/]+/bin/pkg/lib.out$", sd.PrimaryOutput)
		assert.Equal(t, "//pkg:library", sd.TargetLabel)
		assert.Equal(t, "Genrule", sd.Mnemonic)
		assert.Equal(t, map[string]uint32{
			"Genrule":           1,
			"Genrule (as tool)": 3,
		}, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		assert.Len(t, sd.GetModified().GetDiffs()[0].GetInputContents().GetFileDiffs(), 1)
	}
}

func TestNonHermetic(t *testing.T) {
	spawnDiffs := diffLogs(t, "non_hermetic", "7.3.1")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out$", sd.PrimaryOutput)
	assert.Equal(t, "//pkg:gen", sd.TargetLabel)
	assert.Equal(t, "Genrule", sd.Mnemonic)
	assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_OutputContents{}, d.Diff)
	require.Len(t, d.GetOutputContents().GetFileDiffs(), 1)
	fd := d.GetOutputContents().GetFileDiffs()[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out$", fd.GetOldFile().GetPath())
	assert.NotNil(t, fd.GetOldFile().GetDigest())
	assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
}

func TestSymlinks(t *testing.T) {
	spawnDiffs := diffLogs(t, "symlinks", "8.0.0")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out$", sd.PrimaryOutput)
	assert.Equal(t, "//pkg:copy", sd.TargetLabel)
	assert.Equal(t, "CopyFile", sd.Mnemonic)
	assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
	require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
	fd := d.GetInputContents().GetFileDiffs()[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/symlink2$", fd.GetLogicalPath())
	assert.Equal(t, "pkg/file", fd.GetOldFile().GetPath())
	assert.Equal(t, "pkg/file", fd.GetNewFile().GetPath())
	assert.Equal(t, digest("foo\n"), fd.GetOldFile().GetDigest())
	assert.Equal(t, digest("not_foo\n"), fd.GetNewFile().GetDigest())
}

func TestTargetRenamed(t *testing.T) {
	spawnDiffs := diffLogs(t, "target_renamed", "7.3.1")
	require.Len(t, spawnDiffs, 4)

	{
		sd := spawnDiffs[0]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out1$", sd.PrimaryOutput)
		assert.Equal(t, "//pkg:gen1", sd.TargetLabel)
		assert.Equal(t, "Genrule", sd.Mnemonic)
		assert.NotNil(t, sd.GetOldOnly())
		assert.Equal(t, false, sd.GetOldOnly().GetTopLevel())
	}

	{
		sd := spawnDiffs[1]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out2$", sd.PrimaryOutput)
		assert.Equal(t, "//pkg:gen2", sd.TargetLabel)
		assert.Equal(t, "Genrule", sd.Mnemonic)
		assert.NotNil(t, sd.GetOldOnly())
		assert.Equal(t, true, sd.GetOldOnly().GetTopLevel())
	}

	{
		sd := spawnDiffs[2]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out3$", sd.PrimaryOutput)
		assert.Equal(t, "//pkg:gen3", sd.TargetLabel)
		assert.Equal(t, "Genrule", sd.Mnemonic)
		assert.NotNil(t, sd.GetNewOnly())
		assert.Equal(t, false, sd.GetNewOnly().GetTopLevel())
	}

	{
		sd := spawnDiffs[3]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out4$", sd.PrimaryOutput)
		assert.Equal(t, "//pkg:gen4", sd.TargetLabel)
		assert.Equal(t, "Genrule", sd.Mnemonic)
		assert.NotNil(t, sd.GetNewOnly())
		assert.Equal(t, true, sd.GetNewOnly().GetTopLevel())
	}
}

func TestFlakyTest(t *testing.T) {
	spawnDiffs := diffLogs(t, "flaky_test", "7.3.1")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/testlogs/pkg/flaky_test/test.log$", sd.PrimaryOutput)
	assert.Equal(t, "//pkg:flaky_test", sd.TargetLabel)
	assert.Equal(t, "TestRunner", sd.Mnemonic)
	assert.Equal(t, map[string]uint32{
		"TestRunner (XML generation)": 1,
	}, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_ExitCode{}, d.Diff)
	assert.Equal(t, int32(0), d.GetExitCode().Old)
	assert.Equal(t, int32(1), d.GetExitCode().New)
}

func TestMultipleOutputs(t *testing.T) {
	spawnDiffs := diffLogs(t, "multiple_outputs", "7.3.1")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/outa$", sd.PrimaryOutput)
	assert.Equal(t, "//pkg:gen1", sd.TargetLabel)
	assert.Equal(t, "Genrule", sd.Mnemonic)
	assert.Equal(t, map[string]uint32{"Genrule": 1}, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
	require.Len(t, d.GetInputContents().GetFileDiffs(), 2)
	fd0 := d.GetInputContents().GetFileDiffs()[0]
	assert.Equal(t, "pkg/inb", fd0.GetLogicalPath())
	assert.Equal(t, "pkg/inb", fd0.GetOldFile().GetPath())
	assert.Equal(t, "pkg/inb", fd0.GetNewFile().GetPath())
	assert.Equal(t, digest("b\n"), fd0.GetOldFile().GetDigest())
	assert.Equal(t, digest("b2\n"), fd0.GetNewFile().GetDigest())
	fd1 := d.GetInputContents().GetFileDiffs()[1]
	assert.Equal(t, "pkg/inc", fd1.GetLogicalPath())
	assert.Equal(t, "pkg/inc", fd1.GetOldFile().GetPath())
	assert.Equal(t, "pkg/inc", fd1.GetNewFile().GetPath())
	assert.Equal(t, digest("c\n"), fd1.GetOldFile().GetDigest())
	assert.Equal(t, digest("c2\n"), fd1.GetNewFile().GetDigest())
}

func TestSourceDirectory(t *testing.T) {
	spawnDiffs := diffLogs(t, "source_directory", "7.3.1")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out$", sd.PrimaryOutput)
	assert.Equal(t, "//pkg:gen", sd.TargetLabel)
	assert.Equal(t, "Genrule", sd.Mnemonic)
	assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
	require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
	fd := d.GetInputContents().GetFileDiffs()[0]
	assert.Equal(t, "pkg/src_dir", fd.GetLogicalPath())
	assert.Equal(t, "pkg/src_dir", fd.GetOldDirectory().GetPath())
	assert.Equal(t, "pkg/src_dir", fd.GetNewDirectory().GetPath())

	require.Len(t, fd.GetOldDirectory().GetFiles(), 2)
	assert.Equal(t, "file1.txt", fd.GetOldDirectory().GetFiles()[0].GetPath())
	assert.Equal(t, digest("old\n"), fd.GetOldDirectory().GetFiles()[0].GetDigest())
	assert.Equal(t, "file2.txt", fd.GetOldDirectory().GetFiles()[1].GetPath())
	assert.Equal(t, digest("unchanged\n"), fd.GetOldDirectory().GetFiles()[1].GetDigest())

	require.Len(t, fd.GetNewDirectory().GetFiles(), 3)
	assert.Equal(t, "file1.txt", fd.GetNewDirectory().GetFiles()[0].GetPath())
	assert.Equal(t, digest("new\n"), fd.GetNewDirectory().GetFiles()[0].GetDigest())
	assert.Equal(t, "file2.txt", fd.GetNewDirectory().GetFiles()[1].GetPath())
	assert.Equal(t, digest("unchanged\n"), fd.GetNewDirectory().GetFiles()[1].GetDigest())
	assert.Equal(t, "file3.txt", fd.GetNewDirectory().GetFiles()[2].GetPath())
	assert.Equal(t, digest("new\n"), fd.GetNewDirectory().GetFiles()[2].GetDigest())
}

func TestTreeArtifactPaths(t *testing.T) {
	spawnDiffs := diffLogs(t, "tree_artifact_paths", "7.3.1")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/out/tree_artifact$", sd.PrimaryOutput)
	assert.Equal(t, "//out:tree_artifact", sd.TargetLabel)
	assert.Equal(t, "Action", sd.Mnemonic)
	assert.Equal(t, map[string]uint32{"Action": 1}, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_Args{}, d.Diff)
	assertArgsDiff(t, d.GetArgs(), "file1.txt", "file3.txt", 2, 2)
}

func TestTreeArtifactContents(t *testing.T) {
	spawnDiffs := diffLogs(t, "tree_artifact_contents", "7.3.1")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/out/tree_artifact$", sd.PrimaryOutput)
	assert.Equal(t, "//out:tree_artifact", sd.TargetLabel)
	assert.Equal(t, "Action", sd.Mnemonic)
	assert.Equal(t, map[string]uint32{"Action": 1}, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_Args{}, d.Diff)
	assertArgsDiff(t, d.GetArgs(), "\nold\n", "\nnew\n", 2, 2)
}

func TestToolRunfilesPaths(t *testing.T) {
	spawnDiffs := diffLogs(t, "tool_runfiles_paths", "8.0.0")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/tool.runfiles", sd.PrimaryOutput)
	assert.Equal(t, "//tools:tool_sh", sd.TargetLabel)
	assert.Equal(t, "Runfiles directory", sd.Mnemonic)
	assert.Equal(t, map[string]uint32{"Genrule (as tool)": 2}, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_InputPaths{}, d.Diff)
	assert.Equal(t, []string{"_main/pkg/file3.txt"}, d.GetInputPaths().GetNewOnly())
	assert.Empty(t, d.GetInputPaths().GetOldOnly())
}

func TestToolRunfilesContents(t *testing.T) {
	spawnDiffs := diffLogs(t, "tool_runfiles_contents", "8.0.0")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/tool.runfiles", sd.PrimaryOutput)
	assert.Equal(t, "//tools:tool_sh", sd.TargetLabel)
	assert.Equal(t, "Runfiles directory", sd.Mnemonic)
	assert.Equal(t, map[string]uint32{"Genrule (as tool)": 2}, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
	require.Len(t, d.GetInputContents().GetFileDiffs(), 1)
	fd := d.GetInputContents().GetFileDiffs()[0]
	assert.Equal(t, "_main/pkg/file1.txt", fd.GetLogicalPath())
	assert.Equal(t, "pkg/file1.txt", fd.GetOldFile().GetPath())
	assert.Equal(t, "pkg/file1.txt", fd.GetNewFile().GetPath())
	assert.Equal(t, digest("old\n"), fd.GetOldFile().GetDigest())
	assert.Equal(t, digest("new\n"), fd.GetNewFile().GetDigest())
}

func TestToolRunfilesContentsTransitive(t *testing.T) {
	spawnDiffs := diffLogs(t, "tool_runfiles_contents_transitive", "8.0.0")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/tools/tool.sh", sd.PrimaryOutput)
	assert.Equal(t, "//tools:tool_sh", sd.TargetLabel)
	assert.Equal(t, "Genrule", sd.Mnemonic)
	assert.Equal(t, map[string]uint32{"Genrule (as tool)": 2, "Runfiles directory": 1}, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_Args{}, d.Diff)
	assertArgsDiff(t, d.GetArgs(), `echo "Tool"`, `echo "Different Tool"`, 2, 0)
}

func TestToolRunfilesSetStructure(t *testing.T) {
	spawnDiffs := diffLogs(t, "tool_runfiles_set_structure", "8.0.0")
	// The structure of the nested sets in the runfiles tree changed, but the
	// flattened tree is the same, so there should be no diffs.
	assert.Empty(t, spawnDiffs)
}

func TestToolRunfilesSymlinksPaths(t *testing.T) {
	spawnDiffs := diffLogs(t, "tool_runfiles_symlinks_paths", "8.0.0")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/tools/tool.runfiles$", sd.PrimaryOutput)
	assert.Empty(t, sd.TargetLabel)
	assert.Equal(t, "Runfiles directory", sd.Mnemonic)
	assert.Equal(t, map[string]uint32{"Genrule (as tool)": 1}, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_InputPaths{}, d.Diff)
	assert.Equal(t, []string{"_main/old_only", "old_only"}, d.GetInputPaths().GetOldOnly())
	assert.Equal(t, []string{"_main/new_only", "new_only"}, d.GetInputPaths().GetNewOnly())
	// Changed file contents are not reported if file paths changed.
}

func TestToolRunfilesSymlinksContents(t *testing.T) {
	spawnDiffs := diffLogs(t, "tool_runfiles_symlinks_contents", "8.0.0")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/tools/tool.runfiles$", sd.PrimaryOutput)
	assert.Empty(t, sd.TargetLabel)
	assert.Equal(t, "Runfiles directory", sd.Mnemonic)
	assert.Equal(t, map[string]uint32{"Genrule (as tool)": 1}, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
	require.Len(t, d.GetInputContents().GetFileDiffs(), 2)
	{
		fd := d.GetInputContents().GetFileDiffs()[0]
		assert.Equal(t, "_main/other/pkg/common", fd.GetLogicalPath())
		assert.Equal(t, "tools/file1.txt", fd.GetOldFile().GetPath())
		assert.Equal(t, digest("old\n"), fd.GetOldFile().GetDigest())
		assert.Equal(t, "tools/file1.txt", fd.GetNewFile().GetPath())
		assert.Equal(t, digest("new\n"), fd.GetNewFile().GetDigest())
	}
	{
		fd := d.GetInputContents().GetFileDiffs()[1]
		assert.Equal(t, "other/pkg/common", fd.GetLogicalPath())
		assert.Equal(t, "tools/file4.txt", fd.GetOldFile().GetPath())
		assert.Equal(t, digest("old\n"), fd.GetOldFile().GetDigest())
		assert.Equal(t, "tools/file4.txt", fd.GetNewFile().GetPath())
		assert.Equal(t, digest("new\n"), fd.GetNewFile().GetDigest())
	}
}

func TestToolRunfilesSymlinksContentsTransitive(t *testing.T) {
	spawnDiffs := diffLogs(t, "tool_runfiles_symlinks_contents_transitive", "8.0.0")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/gen/file$", sd.PrimaryOutput)
	assert.Equal(t, "//gen:gen", sd.TargetLabel)
	assert.Equal(t, "Genrule", sd.Mnemonic)
	assert.Equal(t, map[string]uint32{
		"Genrule (as tool)":  1,
		"Runfiles directory": 1,
	}, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_Args{}, d.Diff)
	assertArgsDiff(t, d.GetArgs(), `echo 'Generated' `, `echo 'Generated (but different)' `, 2, 0)
}

func TestToolRunfilesSymlinksSetStructure(t *testing.T) {
	spawnDiffs := diffLogs(t, "tool_runfiles_symlinks_set_structure", "8.0.0")
	// The structure of the nested sets in the runfiles tree changed, but the
	// flattened tree is the same, so there should be no diffs.
	assert.Empty(t, spawnDiffs)
}

func TestToolRunfilesSymlinksEmptyFilesIdentical(t *testing.T) {
	spawnDiffs := diffLogs(t, "tool_runfiles_empty_files_identical", "8.0.0")
	// One of the implicitly created empty files in the old runfiles tree is
	// created explicitly in the new runfiles tree, so there should be no diffs.
	assert.Empty(t, spawnDiffs)
}

func TestToolRunfilesEmptyFilesDiffer(t *testing.T) {
	spawnDiffs := diffLogs(t, "tool_runfiles_empty_files_differ", "8.0.0")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/bin.runfiles$", sd.PrimaryOutput)
	assert.Empty(t, sd.TargetLabel)
	assert.Equal(t, "Runfiles directory", sd.Mnemonic)
	assert.Equal(t, map[string]uint32{"Genrule (as tool)": 1}, sd.GetModified().GetTransitivelyInvalidated())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_InputPaths{}, d.Diff)
	assert.Subset(t, d.GetInputPaths().GetOldOnly(), []string{"__init__.py", "_main/pkg/lib/__init__.py"})
	assert.NotContains(t, d.GetInputPaths().GetOldOnly(), "_main/pkg/__init__.py")
	assert.Empty(t, d.GetInputPaths().GetNewOnly())
}

func TestSettings(t *testing.T) {
	_, err := diffLogsAllowingError(t, "settings", "8.0.0")
	require.ErrorContains(t, err, "--enable_bzlmod")
	require.ErrorContains(t, err, "--legacy_external_runfiles")
}

func TestEmptyVsNonempty(t *testing.T) {
	for _, bazelVersion := range []string{"7.3.1", "8.0.0", "8.1.0"} {
		t.Run(bazelVersion, func(t *testing.T) {
			spawnDiffs := diffLogs(t, "empty_vs_nonempty", bazelVersion)
			require.Len(t, spawnDiffs, 2)

			{
				sd := spawnDiffs[0]
				assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out$", sd.PrimaryOutput)
				assert.Equal(t, "//pkg:gen", sd.TargetLabel)
				assert.Equal(t, "Genrule", sd.Mnemonic)
				assert.NotNil(t, sd.GetNewOnly())
				assert.Equal(t, sd.GetNewOnly().GetTopLevel(), true)
			}
			{
				sd := spawnDiffs[1]
				assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/tool$", sd.PrimaryOutput)
				assert.Equal(t, "//pkg:gen_tool", sd.TargetLabel)
				assert.Equal(t, "Genrule", sd.Mnemonic)
				assert.NotNil(t, sd.GetNewOnly())
				assert.Equal(t, sd.GetNewOnly().GetTopLevel(), false)
			}
		})
	}
}

func TestChainOfLocalChanges(t *testing.T) {
	spawnDiffs := diffLogs(t, "chain_of_local_changes", "8.1.0")
	require.Len(t, spawnDiffs, 3)

	{
		sd := spawnDiffs[0]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out3$", sd.PrimaryOutput)
		assert.Equal(t, "//pkg:gen3", sd.TargetLabel)
		assert.Equal(t, "Genrule", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 2)
		{
			d := sd.GetModified().Diffs[0]
			require.IsType(t, &spawn_diff.Diff_Env{}, d.Diff)
			assert.Equal(t, d.GetEnv().GetOldChanged(), map[string]string{"FOO": "old"})
			assert.Equal(t, d.GetEnv().GetNewChanged(), map[string]string{"FOO": "new"})
		}
		{
			d := sd.GetModified().Diffs[1]
			require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
			assert.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		}
	}
	{
		sd := spawnDiffs[1]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out2$", sd.PrimaryOutput)
		assert.Equal(t, "//pkg:gen2", sd.TargetLabel)
		assert.Equal(t, "Genrule", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 2)
		{
			d := sd.GetModified().Diffs[0]
			require.IsType(t, &spawn_diff.Diff_Env{}, d.Diff)
			assert.Equal(t, d.GetEnv().GetOldChanged(), map[string]string{"FOO": "old"})
			assert.Equal(t, d.GetEnv().GetNewChanged(), map[string]string{"FOO": "new"})
		}
		{
			d := sd.GetModified().Diffs[1]
			require.IsType(t, &spawn_diff.Diff_InputContents{}, d.Diff)
			assert.Len(t, d.GetInputContents().GetFileDiffs(), 1)
		}
	}
	{
		sd := spawnDiffs[2]
		assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/out1$", sd.PrimaryOutput)
		assert.Equal(t, "//pkg:gen1", sd.TargetLabel)
		assert.Equal(t, "Genrule", sd.Mnemonic)
		assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
		require.Len(t, sd.GetModified().GetDiffs(), 1)
		{
			d := sd.GetModified().Diffs[0]
			require.IsType(t, &spawn_diff.Diff_Env{}, d.Diff)
			assert.Equal(t, d.GetEnv().GetOldChanged(), map[string]string{"FOO": "old"})
			assert.Equal(t, d.GetEnv().GetNewChanged(), map[string]string{"FOO": "new"})
		}
	}
}

func TestParamFileContents(t *testing.T) {
	spawnDiffs := diffLogs(t, "param_file_contents", "8.1.0")
	require.Len(t, spawnDiffs, 1)

	sd := spawnDiffs[0]
	assert.Regexp(t, "^bazel-out/[^/]+/bin/pkg/gen$", sd.PrimaryOutput)
	assert.Equal(t, "//pkg:gen", sd.TargetLabel)
	assert.Equal(t, "ParamFileGen", sd.Mnemonic)
	assert.Empty(t, sd.GetModified().GetTransitivelyInvalidated())
	assert.False(t, sd.GetModified().GetExpected())
	require.Len(t, sd.GetModified().GetDiffs(), 1)
	d := sd.GetModified().Diffs[0]
	require.IsType(t, &spawn_diff.Diff_ParamFileContents{}, d.Diff)
	require.Len(t, d.GetParamFileContents().GetFileDiffs(), 1)
	fd := d.GetParamFileContents().GetFileDiffs()[0]
	assert.Regexp(t, `-[0-9]+\.params$`, fd.GetLogicalPath())
	assert.NotNil(t, fd.GetOldFile().GetDigest())
	assert.NotNil(t, fd.GetNewFile().GetDigest())
	assert.NotEqual(t, fd.GetOldFile().GetDigest().GetHash(), fd.GetNewFile().GetDigest().GetHash())
}

func TestReadCompactLogUnsupportedDoesNotHang(t *testing.T) {
	// An unsupported log makes the consumer goroutine return early. This is a
	// regression test for a deadlock in which the producer goroutine would block
	// forever once the internal entry channel filled up, so that ReadCompactLog
	// never returned the error.
	var buf bytes.Buffer
	w, err := zstd.NewWriter(&buf)
	require.NoError(t, err)
	var marshalOpts protodelim.MarshalOptions
	// The invocation entry triggers the early return.
	_, err = marshalOpts.MarshalTo(w, &spawn.ExecLogEntry{
		Type: &spawn.ExecLogEntry_Invocation_{Invocation: &spawn.ExecLogEntry_Invocation{
			SiblingRepositoryLayout: true,
			HashFunctionName:        "SHA-256",
		}},
	})
	require.NoError(t, err)
	// Add far more entries than the internal channel buffer (size 100) holds so
	// that the producer is guaranteed to block on a send.
	for i := 1; i <= 500; i++ {
		_, err = marshalOpts.MarshalTo(w, &spawn.ExecLogEntry{
			Id:   uint32(i),
			Type: &spawn.ExecLogEntry_File_{File: &spawn.ExecLogEntry_File{Path: "file"}},
		})
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())

	done := make(chan error, 1)
	go func() {
		_, err := compactgraph.ReadCompactLog(bytes.NewReader(buf.Bytes()))
		done <- err
	}()
	select {
	case err := <-done:
		require.ErrorContains(t, err, "sibling_repository_layout")
	case <-time.After(30 * time.Second):
		t.Fatal("ReadCompactLog did not return; the producer goroutine likely deadlocked")
	}
}

func diffLogsAllowingError(t *testing.T, name, bazelVersion string) ([]*spawn_diff.SpawnDiff, error) {
	dir := "com_github_buildbuddy_io_buildbuddy/cli/explain/compactgraph/testdata"
	oldPath, err := runfiles.Rlocation(path.Join(dir, bazelVersion, name+"_old.pb.zstd"))
	require.NoError(t, err)
	newPath, err := runfiles.Rlocation(path.Join(dir, bazelVersion, name+"_new.pb.zstd"))
	require.NoError(t, err)
	oldLogFile, err := os.Open(oldPath)
	require.NoError(t, err)
	defer oldLogFile.Close()
	newLogFile, err := os.Open(newPath)
	require.NoError(t, err)
	defer newLogFile.Close()
	oldLog, err := compactgraph.ReadCompactLog(oldLogFile)
	require.NoError(t, err)
	newLog, err := compactgraph.ReadCompactLog(newLogFile)
	require.NoError(t, err)
	result, err := compactgraph.Diff(oldLog, newLog)
	if err != nil {
		return nil, err
	}
	return result.SpawnDiffs, nil
}

func diffLogs(t *testing.T, name, bazelVersion string) []*spawn_diff.SpawnDiff {
	spawnDiffs, err := diffLogsAllowingError(t, name, bazelVersion)
	require.NoError(t, err)
	return spawnDiffs
}

func digest(content string) *spawn.Digest {
	h := sha256.New()
	h.Write([]byte(content))
	return &spawn.Digest{
		Hash:             hex.EncodeToString(h.Sum(nil)),
		SizeBytes:        int64(len(content)),
		HashFunctionName: "SHA-256",
	}
}

// assertArgsDiff asserts that exactly one argument differs, that it contains the given substrings and the lengths of
// the common prefix and suffix.
func assertArgsDiff(t *testing.T, d *spawn_diff.ListDiff, oldSubstring, newSubstring string, commonPrefixLength, commonSuffixLength int) {
	t.Helper()
	assert.Equal(t, uint32(commonPrefixLength), d.GetCommonPrefixLength())
	assert.Equal(t, uint32(commonSuffixLength), d.GetCommonSuffixLength())
	require.Len(t, d.GetOld(), commonPrefixLength+1+commonSuffixLength)
	require.Len(t, d.GetNew(), commonPrefixLength+1+commonSuffixLength)
	assert.Equal(t, d.GetOld()[:commonPrefixLength], d.GetNew()[:commonPrefixLength])
	assert.Equal(t, d.GetOld()[commonPrefixLength+1:], d.GetNew()[commonPrefixLength+1:])
	assert.Contains(t, d.GetOld()[commonPrefixLength], oldSubstring)
	assert.Contains(t, d.GetNew()[commonPrefixLength], newSubstring)
}
