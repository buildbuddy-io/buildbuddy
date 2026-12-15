package login

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/cli/arg"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/stretchr/testify/require"
)

func TestGetCredentials(t *testing.T) {
	for _, tc := range []struct {
		name      string
		uri       string
		apiTarget string
		noAPIKey  bool
		expected  string
	}{
		{
			name:     "remote cache",
			uri:      "https://remote.buildbuddy.io/build.bazel.remote.execution.v2.ContentAddressableStorage",
			expected: `{"headers":{"x-buildbuddy-api-key":["test-api-key"]}}`,
		},
		{
			name:     "org subdomain with port",
			uri:      "https://my-org.buildbuddy.io:443/google.devtools.build.v1.PublishBuildEvent",
			expected: `{"headers":{"x-buildbuddy-api-key":["test-api-key"]}}`,
		},
		{
			name:     "other host",
			uri:      "https://github.com/bazelbuild/bazel/releases/download/9.0.0/bazel-9.0.0-linux-x86_64",
			expected: `{}`,
		},
		{
			name:     "other host without API key",
			uri:      "https://github.com/bazelbuild/bazel/releases/download/9.0.0/bazel-9.0.0-linux-x86_64",
			noAPIKey: true,
			expected: `{}`,
		},
		{
			name:     "lookalike host",
			uri:      "https://buildbuddy.io.example.com/foo",
			expected: `{}`,
		},
		{
			name:     "lookalike suffix",
			uri:      "https://notbuildbuddy.io/foo",
			expected: `{}`,
		},
		{
			name:     "lookalike host with a character that lowercases to ASCII",
			uri:      "https://buİldbuddy.io/foo",
			expected: `{}`,
		},
		{
			name:     "IPv6 address with lookalike zone",
			uri:      "https://[2001:db8::1%25x.buildbuddy.io]/foo",
			expected: `{}`,
		},
		{
			name:     "plaintext HTTP",
			uri:      "http://remote.buildbuddy.io/foo",
			expected: `{}`,
		},
		{
			name:      "API target host",
			uri:       "https://buildbuddy.example.com/build.bazel.remote.execution.v2.ActionCache",
			apiTarget: "grpcs://buildbuddy.example.com:1986",
			expected:  `{"headers":{"x-buildbuddy-api-key":["test-api-key"]}}`,
		},
		{
			name:     "host of a different API target",
			uri:      "https://buildbuddy.example.com/build.bazel.remote.execution.v2.ActionCache",
			expected: `{}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.apiTarget != "" {
				previous := DefaultApiTarget
				DefaultApiTarget = tc.apiTarget
				t.Cleanup(func() { DefaultApiTarget = previous })
			}
			apiKeyFn := func() (string, error) {
				if tc.noAPIKey {
					return "", status.NotFoundError("API key not set")
				}
				return "test-api-key", nil
			}

			var stdout bytes.Buffer
			err := getCredentials(strings.NewReader(`{"uri":"`+tc.uri+`"}`), &stdout, apiKeyFn)

			require.NoError(t, err)
			require.JSONEq(t, tc.expected, stdout.String())
		})
	}
}

func TestGetCredentials_NoAPIKey(t *testing.T) {
	var stdout bytes.Buffer
	err := getCredentials(strings.NewReader(`{"uri":"https://remote.buildbuddy.io/foo"}`), &stdout, func() (string, error) {
		return "", status.NotFoundError("API key not set")
	})

	require.ErrorContains(t, err, "API key not set, run 'bb login'")
	require.Empty(t, stdout.String())
}

func TestGetCredentials_InvalidRequest(t *testing.T) {
	var stdout bytes.Buffer
	err := getCredentials(strings.NewReader(`not json`), &stdout, func() (string, error) {
		return "test-api-key", nil
	})

	require.Error(t, err)
	require.Empty(t, stdout.String())
}

func TestRemoveRedundantAPIKeyHeaders(t *testing.T) {
	const (
		remoteHeader = "--remote_header=x-buildbuddy-api-key=KEY"
		besHeader    = "--bes_header=x-buildbuddy-api-key=KEY"
		cloudCache   = "--remote_cache=grpcs://remote.buildbuddy.io"
		cloudBES     = "--bes_backend=grpcs://remote.buildbuddy.io"
	)
	for _, tc := range []struct {
		name                            string
		flags                           []string
		keepRemoteHeader, keepBESHeader bool
	}{
		{
			name:  "bb for all BuildBuddy hosts",
			flags: []string{cloudCache, cloudBES, "--credential_helper=*.buildbuddy.io=bb"},
		},
		{
			name:  "bb.exe by path for the exact host",
			flags: []string{cloudCache, cloudBES, "--credential_helper=remote.buildbuddy.io=%workspace%/tools/bb.exe"},
		},
		{
			name:  "bb for all hosts",
			flags: []string{cloudCache, cloudBES, "--credential_helper=bb"},
		},
		{
			name:  "bb is more specific than another helper",
			flags: []string{cloudCache, cloudBES, "--credential_helper=*.buildbuddy.io=bb", "--credential_helper=*.io=other", "--credential_helper=other"},
		},
		{
			name:  "bb replaces another helper with the same scope",
			flags: []string{cloudCache, cloudBES, "--credential_helper=*.buildbuddy.io=other", "--credential_helper=*.buildbuddy.io=bb"},
		},
		{
			name:             "another helper is more specific than bb",
			flags:            []string{cloudCache, cloudBES, "--credential_helper=remote.buildbuddy.io=other", "--credential_helper=*.buildbuddy.io=bb"},
			keepRemoteHeader: true,
			keepBESHeader:    true,
		},
		{
			name:             "another helper",
			flags:            []string{cloudCache, cloudBES, "--credential_helper=*.buildbuddy.io=other"},
			keepRemoteHeader: true,
			keepBESHeader:    true,
		},
		{
			name:             "bb for a different host",
			flags:            []string{cloudCache, cloudBES, "--credential_helper=cache.buildbuddy.io=bb"},
			keepRemoteHeader: true,
			keepBESHeader:    true,
		},
		{
			name:             "no helper",
			flags:            []string{cloudCache, cloudBES},
			keepRemoteHeader: true,
			keepBESHeader:    true,
		},
		{
			name:          "BES through the sidecar",
			flags:         []string{cloudCache, "--bes_backend=unix:///tmp/sidecar.sock", "--credential_helper=*.buildbuddy.io=bb"},
			keepBESHeader: true,
		},
		{
			name:             "on-prem executor and plaintext BES",
			flags:            []string{cloudCache, "--remote_executor=grpcs://bb.example.com", "--bes_backend=grpc://remote.buildbuddy.io", "--credential_helper=bb"},
			keepRemoteHeader: true,
			keepBESHeader:    true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			homeDir := t.TempDir()
			t.Setenv("HOME", homeDir)
			t.Setenv("USERPROFILE", homeDir)
			t.Setenv("BUILDBUDDY_API_KEY", "KEY")

			const otherHeader = "--remote_header=x-buildbuddy-platform.foo=bar"
			args, err := arg.NewBazelArgs(append([]string{"build", "//foo:bar", remoteHeader, besHeader, otherHeader}, tc.flags...))
			require.NoError(t, err)
			require.NoError(t, RemoveRedundantAPIKeyHeaders(args))

			forwarded := args.Forwarded()
			require.Equal(t, tc.keepRemoteHeader, slices.Contains(forwarded, remoteHeader))
			require.Equal(t, tc.keepBESHeader, slices.Contains(forwarded, besHeader))
			require.Subset(t, forwarded, append(tc.flags, otherHeader))
		})
	}
}
