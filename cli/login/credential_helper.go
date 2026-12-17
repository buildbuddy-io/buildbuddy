package login

import (
	"encoding/json"
	"io"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/buildbuddy-io/buildbuddy/cli/arg"
	"github.com/buildbuddy-io/buildbuddy/cli/log"
	"github.com/buildbuddy-io/buildbuddy/cli/storage"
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

// executable returns the path of the running bb binary, which Bazel runs as
// the credential helper.
var executable = os.Executable

// ConfigureCredentialHelper replaces the API key headers that ConfigureAPIKey
// and ConfigureBESAPIKey added with a credential helper that runs this bb
// binary, which keeps the API key off Bazel's command line. A header is only
// replaced if Bazel sends it directly to BuildBuddy hosts over TLS, since
// `bb get` doesn't return the API key for other hosts, including the sidecar.
func ConfigureCredentialHelper(args *arg.BazelArgs, bazelVersion string) error {
	if !isSupportedCommand(args.GetCommand()) || !supportsCredentialHelper(bazelVersion) {
		return nil
	}
	apiKey, err := getAPIKey(false /*=interactive*/)
	if err != nil || apiKey == "" || !helperFindsSameAPIKey() {
		return nil
	}
	helperPath, err := executable()
	if err != nil {
		log.Debugf("Not using bb as a credential helper: %s", err)
		return nil
	}

	bazelArgs := arg.GetBazelArgs(args.Resolved())
	var userScopes []string
	for _, helper := range arg.GetMulti(bazelArgs, "credential_helper") {
		if scope, _, ok := strings.Cut(helper, "="); ok {
			userScopes = append(userScopes, scope)
		}
	}
	original := args.Unresolved()
	remaining := original
	var replaced, hosts []string
	for _, h := range []struct {
		flag       string
		targets    []string
		allowUnset bool
	}{
		// Bazel sends --remote_header to all of these.
		{"remote_header", []string{
			arg.Get(bazelArgs, "remote_cache"),
			arg.Get(bazelArgs, "remote_executor"),
			arg.Get(bazelArgs, "remote_downloader"),
			arg.Get(bazelArgs, "experimental_remote_downloader"),
		}, true},
		{"bes_header", strings.Split(arg.Get(bazelArgs, "bes_backend"), ","), false},
	} {
		targetHosts, ok := helperHosts(h.targets, h.allowUnset, userScopes)
		if !ok {
			continue
		}
		header := "--" + h.flag + "=" + apiKeyHeaderName + "=" + apiKey
		remaining = slices.DeleteFunc(slices.Clone(remaining), func(a string) bool { return a == header })
		replaced = append(replaced, h.flag)
		for _, host := range targetHosts {
			if !slices.Contains(hosts, host) {
				hosts = append(hosts, host)
			}
		}
	}
	if len(replaced) == 0 {
		return nil
	}

	if err := args.Set(remaining); err != nil {
		return err
	}
	for _, host := range hosts {
		if err := args.Append("--credential_helper=" + host + "=" + helperPath); err != nil {
			log.Debugf("Not using bb as a credential helper: %s", err)
			return args.Set(original)
		}
	}
	// Keep the headers if any of them couldn't be removed, e.g. because they
	// come from a bazelrc file or carry a different API key.
	bazelArgs = arg.GetBazelArgs(args.Resolved())
	for _, flag := range replaced {
		for _, h := range arg.GetMulti(bazelArgs, flag) {
			if name, _, _ := strings.Cut(h, "="); strings.EqualFold(name, apiKeyHeaderName) {
				return args.Set(original)
			}
		}
	}
	return nil
}

// bazelVersionRegexp matches the major and minor version of release, release
// candidate and rolling release versions of Bazel.
var bazelVersionRegexp = regexp.MustCompile(`^([0-9]+)\.([0-9]+)\.`)

// supportsCredentialHelper returns whether the given version of Bazel has the
// --credential_helper flag, which Bazel 6.3 added.
func supportsCredentialHelper(version string) bool {
	m := bazelVersionRegexp.FindStringSubmatch(version)
	if m == nil {
		return false
	}
	major, _ := strconv.Atoi(m[1])
	minor, _ := strconv.Atoi(m[2])
	return major > 6 || (major == 6 && minor >= 3)
}

// helperHosts returns the hosts of the given gRPC targets if they are all
// BuildBuddy hosts that Bazel connects to over TLS and that no user-specified
// credential helper scope covers. If allowUnset is true, empty targets are
// skipped, but at least one target must be set.
func helperHosts(targets []string, allowUnset bool, userScopes []string) ([]string, bool) {
	var hosts []string
	for _, target := range targets {
		if target == "" && allowUnset {
			continue
		}
		t := parseGRPCTarget(target)
		if t.scheme != "grpcs" || !isBuildBuddyHost(t.host) {
			return nil, false
		}
		for _, scope := range userScopes {
			if scope == t.host || (strings.HasPrefix(scope, "*.") && (t.host == scope[2:] || strings.HasSuffix(t.host, scope[1:]))) {
				return nil, false
			}
		}
		hosts = append(hosts, t.host)
	}
	return hosts, len(hosts) > 0
}

// helperFindsSameAPIKey returns whether `bb get`, which Bazel runs in the
// workspace root, reads the API key from the same place as this process.
func helperFindsSameAPIKey() bool {
	if strings.TrimSpace(os.Getenv("BUILDBUDDY_API_KEY")) != "" {
		return true
	}
	ws, err := workspace.Path()
	if err != nil {
		return false
	}
	repoRoot, err := storage.RepoRootPath()
	if err != nil {
		return false
	}
	out, err := exec.Command("git", "-C", ws, "rev-parse", "--show-toplevel").Output()
	return err == nil && strings.TrimSpace(string(out)) == repoRoot
}
