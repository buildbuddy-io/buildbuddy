package login

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/buildbuddy-io/buildbuddy/cli/arg"
	"github.com/buildbuddy-io/buildbuddy/cli/log"
	"github.com/buildbuddy-io/buildbuddy/cli/terminal"
	"github.com/buildbuddy-io/buildbuddy/cli/workspace"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
)

const getUsage = `
usage: bb get < request.json

Runs bb as a Bazel credential helper, which lets Bazel fetch your BuildBuddy
API key from bb instead of reading it from a flag:

  common --credential_helper=*.buildbuddy.io=bb

For details on the flag, see
https://bazel.build/reference/command-line-reference#param-credential-helper

The API key is read from the BUILDBUDDY_API_KEY environment variable or, if
that is not set, from the key 'bb login' saved in .git/config. It is only
returned for HTTPS URIs on buildbuddy.io or the host of BUILDBUDDY_API_TARGET.
`

type getCredentialsRequest struct {
	URI string `json:"uri"`
}

type getCredentialsResponse struct {
	Headers map[string][]string `json:"headers,omitempty"`
}

// HandleGet runs bb as a Bazel credential helper. Bazel invokes it as
// `bb get` with a JSON request on stdin and expects a JSON response on stdout.
func HandleGet(args []string) (int, error) {
	if len(args) != 0 {
		return -1, status.InvalidArgumentErrorf("unexpected arguments: %s", strings.Join(args, " "))
	}
	if terminal.IsTTY(os.Stdin) {
		log.Print(getUsage)
		return 1, nil
	}
	if err := getCredentials(os.Stdin, os.Stdout, func() (string, error) {
		return getAPIKey(false /*=interactive*/)
	}); err != nil {
		return -1, err
	}
	return 0, nil
}

func getCredentials(stdin io.Reader, stdout io.Writer, apiKeyFn func() (string, error)) error {
	var req getCredentialsRequest
	if err := json.NewDecoder(stdin).Decode(&req); err != nil {
		return status.InvalidArgumentErrorf("parse credential helper request: %s", err)
	}
	u, err := url.Parse(req.URI)
	if err != nil {
		return status.InvalidArgumentErrorf("parse URI %q: %s", req.URI, err)
	}
	var resp getCredentialsResponse
	if u.Scheme == "https" && isBuildBuddyHost(u.Hostname()) {
		// Fail rather than let Bazel connect anonymously. Bazel caches
		// responses but not failures, so a later 'bb login' takes effect right
		// away.
		apiKey, err := apiKeyFn()
		if err != nil {
			return status.NotFoundErrorf("%s, run 'bb login' or set BUILDBUDDY_API_KEY", status.Message(err))
		}
		resp.Headers = map[string][]string{apiKeyHeaderName: {apiKey}}
	} else {
		log.Debugf("Not returning an API key for %s", req.URI)
	}
	return json.NewEncoder(stdout).Encode(resp)
}

// isBuildBuddyHost returns whether the API key may be sent to the given host:
// buildbuddy.io and its subdomains, or the host of the API target, which
// BUILDBUDDY_API_TARGET can point at an on-prem installation or a proxy.
func isBuildBuddyHost(host string) bool {
	// The zone of an IPv6 address can end in any domain.
	if host == "buildbuddy.io" || (strings.HasSuffix(host, ".buildbuddy.io") && !strings.Contains(host, ":")) {
		return true
	}
	apiTarget := parseGRPCTarget(DefaultApiTarget)
	return apiTarget != (grpcTarget{}) && apiTarget.host == host
}

// credentialHelperTimeout is the default of Bazel's --credential_helper_timeout.
const credentialHelperTimeout = 10 * time.Second

// apiKeyTargets returns the gRPC targets that Bazel sends --remote_header and
// --bes_header to.
func apiKeyTargets(bazelArgs []string) (remote, bes []string) {
	for _, flag := range []string{"remote_cache", "remote_executor", "remote_downloader", "experimental_remote_downloader"} {
		if target := arg.Get(bazelArgs, flag); target != "" {
			remote = append(remote, target)
		}
	}
	for target := range strings.SplitSeq(arg.Get(bazelArgs, "bes_backend"), ",") {
		if target != "" {
			bes = append(bes, target)
		}
	}
	return remote, bes
}

// credentialHelpersCover returns whether Bazel gets the credentials for each of
// the given gRPC targets from a credential helper scoped to its host. Credential
// helpers without a scope don't count, since they may not know about BuildBuddy.
func credentialHelpersCover(bazelArgs, targets []string) bool {
	helpers := scopedCredentialHelpers(bazelArgs)
	return len(targets) > 0 && !slices.ContainsFunc(targets, func(target string) bool {
		t := parseGRPCTarget(target)
		return t == (grpcTarget{}) || findCredentialHelper(helpers, t.host) == ""
	})
}

// scopedCredentialHelpers returns the --credential_helper values with a scope,
// which have the form scope=path.
func scopedCredentialHelpers(bazelArgs []string) []string {
	return slices.DeleteFunc(arg.GetMulti(bazelArgs, "credential_helper"), func(helper string) bool {
		return !strings.Contains(helper, "=")
	})
}

// findCredentialHelper returns the path of the credential helper that Bazel uses
// for the given host among the given scoped credential helpers, or an empty
// string if there is none. Like in Bazel, an exact host takes precedence over a
// wildcard, a more specific wildcard over a less specific one, and a later flag
// over an earlier one with the same scope.
func findCredentialHelper(scopedHelpers []string, host string) string {
	pathByScope := make(map[string]string, len(scopedHelpers))
	for _, helper := range scopedHelpers {
		scope, path, _ := strings.Cut(helper, "=")
		pathByScope[scope] = path
	}
	if path, ok := pathByScope[host]; ok {
		return path
	}
	for domain, found := host, true; found; _, domain, found = strings.Cut(domain, ".") {
		if path, ok := pathByScope["*."+domain]; ok {
			return path
		}
	}
	return ""
}

// CredentialHelperAPIKey runs the credential helpers that Bazel uses for the
// given gRPC targets, like Bazel would, and returns the API key they return. ok
// is false if a target isn't covered by a credential helper scoped to its host.
func CredentialHelperAPIKey(bazelArgs, targets []string) (apiKey string, ok bool, err error) {
	if !credentialHelpersCover(bazelArgs, targets) {
		return "", false, nil
	}
	helpers := scopedCredentialHelpers(bazelArgs)
	for i, target := range targets {
		t := parseGRPCTarget(target)
		// gRPC passes this URI to Bazel's credential helpers.
		uri := "https://" + t.host
		if t.port != "443" {
			uri += ":" + t.port
		}
		headers, err := runCredentialHelper(findCredentialHelper(helpers, t.host), uri)
		if err != nil {
			return "", true, err
		}
		var key string
		for name, values := range headers {
			if strings.EqualFold(name, apiKeyHeaderName) && len(values) > 0 {
				key = values[0]
			}
		}
		if i > 0 && key != apiKey {
			return "", true, status.FailedPreconditionErrorf("credential helpers returned different API keys for %s", strings.Join(targets, ", "))
		}
		apiKey = key
	}
	return apiKey, true, nil
}

// runCredentialHelper runs a credential helper for the given URI in the
// workspace and returns the headers it returns.
func runCredentialHelper(helper, uri string) (map[string][]string, error) {
	ws, err := workspace.Path()
	if err != nil {
		return nil, err
	}
	path, err := resolveCredentialHelperPath(helper, ws)
	if err != nil {
		return nil, err
	}
	req, err := json.Marshal(getCredentialsRequest{URI: uri})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), credentialHelperTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, "get")
	cmd.Dir = ws
	cmd.Stdin = bytes.NewReader(req)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, status.UnavailableErrorf("credential helper %s failed for %s: %s: %s", helper, uri, err, strings.TrimSpace(stderr.String()))
	}
	var resp getCredentialsResponse
	if err := json.Unmarshal(stdout.Bytes(), &resp); err != nil {
		return nil, status.UnavailableErrorf("parse response of credential helper %s for %s: %s", helper, uri, err)
	}
	return resp.Headers, nil
}

// resolveCredentialHelperPath resolves the path of a credential helper like
// Bazel does: relative to the workspace if it starts with %workspace%/, as is if
// it is absolute, and on PATH if it has no separators.
func resolveCredentialHelperPath(helper, ws string) (string, error) {
	if slices.Contains(strings.Split(filepath.ToSlash(helper), "/"), "..") {
		return "", status.InvalidArgumentErrorf("credential helper path %q must not contain '..'", helper)
	}
	if rest, ok := strings.CutPrefix(helper, "%workspace%/"); ok {
		return filepath.Join(ws, rest), nil
	}
	if filepath.IsAbs(helper) {
		return helper, nil
	}
	if strings.ContainsRune(helper, filepath.Separator) || strings.Contains(helper, "/") {
		return "", status.InvalidArgumentErrorf("credential helper path %q must either be absolute or not contain any path separators", helper)
	}
	for _, dir := range filepath.SplitList(os.Getenv("PATH")) {
		// Like Bazel, ignore relative entries.
		if !filepath.IsAbs(dir) {
			continue
		}
		path := filepath.Join(dir, helper)
		if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() && info.Mode()&0111 != 0 {
			return path, nil
		}
	}
	return "", status.NotFoundErrorf("credential helper %q not found on PATH", helper)
}
