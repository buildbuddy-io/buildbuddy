package login

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/cli/arg"
	"github.com/buildbuddy-io/buildbuddy/cli/workspace"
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

func TestFindCredentialHelper(t *testing.T) {
	for _, tc := range []struct {
		name     string
		helpers  []string
		host     string
		expected string
	}{
		{"exact host", []string{"remote.buildbuddy.io=a"}, "remote.buildbuddy.io", "a"},
		{"wildcard matches the domain", []string{"*.buildbuddy.io=a"}, "buildbuddy.io", "a"},
		{"wildcard matches a subdomain", []string{"*.buildbuddy.io=a"}, "remote.buildbuddy.io", "a"},
		{"wildcard matches a nested subdomain", []string{"*.buildbuddy.io=a"}, "my.org.buildbuddy.io", "a"},
		{"exact host beats wildcard", []string{"remote.buildbuddy.io=a", "*.buildbuddy.io=b"}, "remote.buildbuddy.io", "a"},
		{"more specific wildcard wins", []string{"*.remote.buildbuddy.io=a", "*.buildbuddy.io=b"}, "x.remote.buildbuddy.io", "a"},
		{"later flag with the same scope wins", []string{"*.buildbuddy.io=a", "*.buildbuddy.io=b"}, "remote.buildbuddy.io", "b"},
		{"other host", []string{"remote.buildbuddy.io=a"}, "cache.buildbuddy.io", ""},
		{"lookalike suffix", []string{"*.buildbuddy.io=a"}, "notbuildbuddy.io", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expected, findCredentialHelper(tc.helpers, tc.host))
		})
	}
}

func TestConfigureAPIKey_CredentialHelpers(t *testing.T) {
	const (
		remoteHeader = "--remote_header=x-buildbuddy-api-key=KEY"
		besHeader    = "--bes_header=x-buildbuddy-api-key=KEY"
		cloudCache   = "--remote_cache=grpcs://remote.buildbuddy.io"
		cloudBES     = "--bes_backend=grpcs://remote.buildbuddy.io"
	)
	for _, tc := range []struct {
		name                            string
		flags                           []string
		wantRemoteHeader, wantBESHeader bool
	}{
		{
			name:  "helper for all BuildBuddy hosts",
			flags: []string{cloudCache, cloudBES, "--credential_helper=*.buildbuddy.io=bb"},
		},
		{
			name:  "other helper for all BuildBuddy hosts",
			flags: []string{cloudCache, cloudBES, "--credential_helper=*.buildbuddy.io=/bin/other"},
		},
		{
			name:  "helpers for each host",
			flags: []string{"--remote_executor=grpcs://remote.buildbuddy.io", "--remote_cache=grpcs://cache.buildbuddy.io", cloudBES, "--credential_helper=remote.buildbuddy.io=a", "--credential_helper=cache.buildbuddy.io=b"},
		},
		{
			name:             "helper only for the remote cache",
			flags:            []string{cloudCache, "--bes_backend=grpcs://bes.example.com", "--credential_helper=remote.buildbuddy.io=bb"},
			wantRemoteHeader: true,
		},
		{
			name:             "helper only for BES",
			flags:            []string{"--remote_cache=grpcs://cache.example.com", cloudBES, "--credential_helper=remote.buildbuddy.io=bb"},
			wantRemoteHeader: true,
		},
		{
			name:             "helper without scope",
			flags:            []string{cloudCache, cloudBES, "--credential_helper=bb"},
			wantRemoteHeader: true,
			wantBESHeader:    true,
		},
		{
			name:             "no helper",
			flags:            []string{cloudCache, cloudBES},
			wantRemoteHeader: true,
			wantBESHeader:    true,
		},
		{
			name:             "BES through a unix socket",
			flags:            []string{cloudCache, "--bes_backend=unix:///tmp/bes.sock", "--credential_helper=*.buildbuddy.io=bb"},
			wantRemoteHeader: true,
		},
		{
			name:             "no remote services",
			flags:            []string{"--credential_helper=*.buildbuddy.io=bb"},
			wantRemoteHeader: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			homeDir := t.TempDir()
			t.Setenv("HOME", homeDir)
			t.Setenv("USERPROFILE", homeDir)
			t.Setenv("BUILDBUDDY_API_KEY", "KEY")

			args, err := arg.NewBazelArgs(append([]string{"build", "//foo:bar"}, tc.flags...))
			require.NoError(t, err)
			require.NoError(t, ConfigureAPIKey(args))
			require.NoError(t, ConfigureBESAPIKey(args))

			resolved := args.Resolved()
			require.Equal(t, tc.wantRemoteHeader, slices.Contains(resolved, remoteHeader))
			require.Equal(t, tc.wantBESHeader, slices.Contains(resolved, besHeader))
		})
	}
}

func TestCredentialHelperAPIKey(t *testing.T) {
	ws := t.TempDir()
	workspace.SetForTest(t, ws)
	binDir := t.TempDir()
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	writeHelper := func(t *testing.T, path, script string) {
		t.Helper()
		require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\n"+script), 0755))
	}
	// Records the request and the working directory, and returns an API key
	// that depends on the URI.
	writeHelper(t, filepath.Join(ws, "helper"), `test "$1" = get || exit 2
read -r req
printf '%s' "$req" > request.json
case "$req" in
  *bes.buildbuddy.io*) key=BES ;;
  *) key=KEY ;;
esac
printf '{"headers":{"X-BuildBuddy-API-Key":["%s"]}}' "$key"
`)
	writeHelper(t, filepath.Join(binDir, "path-helper"), `echo '{"headers":{"x-buildbuddy-api-key":["PATH-KEY"]}}'`)
	writeHelper(t, filepath.Join(ws, "failing-helper"), `echo "no credentials for you" >&2; exit 1`)
	writeHelper(t, filepath.Join(ws, "empty-helper"), `echo '{}'`)

	for _, tc := range []struct {
		name        string
		helpers     []string
		targets     []string
		wantKey     string
		wantOK      bool
		wantErr     string
		wantRequest string
	}{
		{
			name:        "workspace-relative helper",
			helpers:     []string{"*.buildbuddy.io=%workspace%/helper"},
			targets:     []string{"remote.buildbuddy.io"},
			wantKey:     "KEY",
			wantOK:      true,
			wantRequest: `{"uri":"https://remote.buildbuddy.io"}`,
		},
		{
			name:        "absolute helper and port",
			helpers:     []string{"remote.buildbuddy.io=" + filepath.Join(ws, "helper")},
			targets:     []string{"grpcs://remote.buildbuddy.io:1986"},
			wantKey:     "KEY",
			wantOK:      true,
			wantRequest: `{"uri":"https://remote.buildbuddy.io:1986"}`,
		},
		{
			name:    "helper on PATH",
			helpers: []string{"*.buildbuddy.io=path-helper"},
			targets: []string{"grpcs://remote.buildbuddy.io"},
			wantKey: "PATH-KEY",
			wantOK:  true,
		},
		{
			name:    "several targets with the same API key",
			helpers: []string{"*.buildbuddy.io=%workspace%/helper"},
			targets: []string{"remote.buildbuddy.io", "cache.buildbuddy.io"},
			wantKey: "KEY",
			wantOK:  true,
		},
		{
			name:    "several targets with different API keys",
			helpers: []string{"*.buildbuddy.io=%workspace%/helper"},
			targets: []string{"remote.buildbuddy.io", "bes.buildbuddy.io"},
			wantOK:  true,
			wantErr: "different API keys",
		},
		{
			name:    "helper without API key",
			helpers: []string{"*.buildbuddy.io=%workspace%/empty-helper"},
			targets: []string{"remote.buildbuddy.io"},
			wantOK:  true,
		},
		{
			name:    "failing helper",
			helpers: []string{"*.buildbuddy.io=%workspace%/failing-helper"},
			targets: []string{"remote.buildbuddy.io"},
			wantOK:  true,
			wantErr: "no credentials for you",
		},
		{
			name:    "relative helper with separators",
			helpers: []string{"*.buildbuddy.io=tools/helper"},
			targets: []string{"remote.buildbuddy.io"},
			wantOK:  true,
			wantErr: "must either be absolute or not contain any path separators",
		},
		{
			name:    "uplevel reference",
			helpers: []string{"*.buildbuddy.io=%workspace%/../helper"},
			targets: []string{"remote.buildbuddy.io"},
			wantOK:  true,
			wantErr: "must not contain '..'",
		},
		{
			name:    "target without helper",
			helpers: []string{"remote.buildbuddy.io=%workspace%/helper"},
			targets: []string{"remote.buildbuddy.io", "cache.buildbuddy.io"},
		},
		{
			name:    "helper without scope",
			helpers: []string{"%workspace%/helper"},
			targets: []string{"remote.buildbuddy.io"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, os.RemoveAll(filepath.Join(ws, "request.json")))
			var bazelArgs []string
			for _, helper := range tc.helpers {
				bazelArgs = append(bazelArgs, "--credential_helper="+helper)
			}

			key, ok, err := CredentialHelperAPIKey(bazelArgs, tc.targets)

			require.Equal(t, tc.wantOK, ok)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantKey, key)
			if tc.wantRequest != "" {
				request, err := os.ReadFile(filepath.Join(ws, "request.json"))
				require.NoError(t, err)
				require.Equal(t, tc.wantRequest, string(request))
			}
		})
	}
}
