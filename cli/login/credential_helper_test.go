package login

import (
	"bytes"
	"cmp"
	"strings"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/cli/arg"
	"github.com/buildbuddy-io/buildbuddy/cli/storage"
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

func TestConfigureCredentialHelper(t *testing.T) {
	const cloudHelper = "remote.buildbuddy.io=/bin/bb"
	for _, tc := range []struct {
		name         string
		command      string
		bazelVersion string
		apiKey       string
		apiTarget    string
		flags        []string
		// Expected values of the given flags after ConfigureCredentialHelper.
		remoteHeaders, besHeaders, credentialHelpers []string
	}{
		{
			name:              "Cloud cache and BES",
			flags:             []string{"--remote_cache=grpcs://remote.buildbuddy.io", "--bes_backend=grpcs://remote.buildbuddy.io", "--remote_header=x-buildbuddy-api-key=KEY", "--bes_header=x-buildbuddy-api-key=KEY"},
			credentialHelpers: []string{cloudHelper},
		},
		{
			name:              "Cloud executor, cache and BES on different hosts",
			flags:             []string{"--remote_executor=remote.buildbuddy.io", "--remote_cache=cache.buildbuddy.io", "--bes_backend=grpcs://bes.buildbuddy.io,grpcs://remote.buildbuddy.io", "--remote_header=x-buildbuddy-api-key=KEY", "--bes_header=x-buildbuddy-api-key=KEY"},
			credentialHelpers: []string{"cache.buildbuddy.io=/bin/bb", cloudHelper, "bes.buildbuddy.io=/bin/bb"},
		},
		{
			name:              "BES through the sidecar",
			flags:             []string{"--remote_cache=grpcs://remote.buildbuddy.io", "--bes_backend=unix:///tmp/sidecar.sock", "--remote_header=x-buildbuddy-api-key=KEY", "--bes_header=x-buildbuddy-api-key=KEY"},
			besHeaders:        []string{"x-buildbuddy-api-key=KEY"},
			credentialHelpers: []string{cloudHelper},
		},
		{
			name:          "cache through the sidecar",
			flags:         []string{"--remote_cache=unix:///tmp/sidecar.sock", "--remote_header=x-buildbuddy-api-key=KEY"},
			remoteHeaders: []string{"x-buildbuddy-api-key=KEY"},
		},
		{
			name:              "on-prem cache and Cloud BES",
			flags:             []string{"--remote_cache=grpcs://bb.example.com", "--bes_backend=grpcs://remote.buildbuddy.io", "--remote_header=x-buildbuddy-api-key=KEY", "--bes_header=x-buildbuddy-api-key=KEY"},
			remoteHeaders:     []string{"x-buildbuddy-api-key=KEY"},
			credentialHelpers: []string{cloudHelper},
		},
		{
			name:              "on-prem API target",
			apiTarget:         "grpcs://bb.example.com:1986",
			flags:             []string{"--remote_cache=grpcs://bb.example.com", "--remote_header=x-buildbuddy-api-key=KEY"},
			credentialHelpers: []string{"bb.example.com=/bin/bb"},
		},
		{
			name:          "plaintext Cloud cache",
			flags:         []string{"--remote_cache=grpc://remote.buildbuddy.io", "--remote_header=x-buildbuddy-api-key=KEY"},
			remoteHeaders: []string{"x-buildbuddy-api-key=KEY"},
		},
		{
			name:          "non-BuildBuddy remote downloader",
			flags:         []string{"--remote_cache=grpcs://remote.buildbuddy.io", "--experimental_remote_downloader=grpcs://downloader.example.com", "--remote_header=x-buildbuddy-api-key=KEY"},
			remoteHeaders: []string{"x-buildbuddy-api-key=KEY"},
		},
		{
			name:          "no remote targets",
			flags:         []string{"--remote_header=x-buildbuddy-api-key=KEY"},
			remoteHeaders: []string{"x-buildbuddy-api-key=KEY"},
		},
		{
			name:              "user credential helper for BuildBuddy",
			flags:             []string{"--remote_cache=grpcs://remote.buildbuddy.io", "--credential_helper=*.buildbuddy.io=/bin/other", "--remote_header=x-buildbuddy-api-key=KEY"},
			remoteHeaders:     []string{"x-buildbuddy-api-key=KEY"},
			credentialHelpers: []string{"*.buildbuddy.io=/bin/other"},
		},
		{
			name:              "unscoped user credential helper",
			flags:             []string{"--remote_cache=grpcs://remote.buildbuddy.io", "--credential_helper=/bin/other", "--remote_header=x-buildbuddy-api-key=KEY"},
			credentialHelpers: []string{"/bin/other", cloudHelper},
		},
		{
			name:          "header with another API key",
			flags:         []string{"--remote_cache=grpcs://remote.buildbuddy.io", "--remote_header=x-buildbuddy-api-key=OTHER"},
			remoteHeaders: []string{"x-buildbuddy-api-key=OTHER"},
		},
		{
			name:          "additional header with differently cased name",
			flags:         []string{"--remote_cache=grpcs://remote.buildbuddy.io", "--remote_header=x-buildbuddy-api-key=KEY", "--remote_header=X-BuildBuddy-API-Key=KEY"},
			remoteHeaders: []string{"x-buildbuddy-api-key=KEY", "X-BuildBuddy-API-Key=KEY"},
		},
		{
			name:          "no API key",
			apiKey:        "-",
			flags:         []string{"--remote_cache=grpcs://remote.buildbuddy.io", "--remote_header=x-buildbuddy-api-key=KEY"},
			remoteHeaders: []string{"x-buildbuddy-api-key=KEY"},
		},
		{
			name:    "unsupported command",
			command: "version",
		},
		{
			name:          "Bazel version without --credential_helper",
			bazelVersion:  "6.2.1",
			flags:         []string{"--remote_cache=grpcs://remote.buildbuddy.io", "--remote_header=x-buildbuddy-api-key=KEY"},
			remoteHeaders: []string{"x-buildbuddy-api-key=KEY"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			homeDir := t.TempDir()
			t.Setenv("HOME", homeDir)
			t.Setenv("USERPROFILE", homeDir)
			switch tc.apiKey {
			case "":
				t.Setenv("BUILDBUDDY_API_KEY", "KEY")
			case "-":
				t.Setenv("BUILDBUDDY_API_KEY", "")
				previousRepoRootPath := storage.RepoRootPath
				storage.RepoRootPath = func() (string, error) { return "", status.NotFoundError("no repo") }
				t.Cleanup(func() { storage.RepoRootPath = previousRepoRootPath })
			}
			if tc.apiTarget != "" {
				previous := DefaultApiTarget
				DefaultApiTarget = tc.apiTarget
				t.Cleanup(func() { DefaultApiTarget = previous })
			}
			previousExecutable := executable
			executable = func() (string, error) { return "/bin/bb", nil }
			t.Cleanup(func() { executable = previousExecutable })

			command := cmp.Or(tc.command, "build")
			args, err := arg.NewBazelArgs(append([]string{command, "//foo:bar"}, tc.flags...))
			require.NoError(t, err)
			require.NoError(t, ConfigureCredentialHelper(args, cmp.Or(tc.bazelVersion, "9.3.0")))

			require.Equal(t, tc.remoteHeaders, args.GetAllFlagsWithName("remote_header"))
			require.Equal(t, tc.besHeaders, args.GetAllFlagsWithName("bes_header"))
			require.Equal(t, tc.credentialHelpers, args.GetAllFlagsWithName("credential_helper"))
		})
	}
}

func TestSupportsCredentialHelper(t *testing.T) {
	for version, want := range map[string]bool{
		"5.4.1":                false,
		"6.2.1":                false,
		"6.3.0":                true,
		"6.3.0rc1":             true,
		"7.0.0-pre.20230530.3": true,
		"9.3.0":                true,
		"10.0.0rc4":            true,
		"/path/to/bazel":       false,
		"last_green":           false,
		"":                     false,
	} {
		t.Run(version, func(t *testing.T) {
			require.Equal(t, want, supportsCredentialHelper(version))
		})
	}
}
