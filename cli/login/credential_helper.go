package login

import (
	"encoding/json"
	"io"
	"net/url"
	"os"
	"strings"

	"github.com/buildbuddy-io/buildbuddy/cli/log"
	"github.com/buildbuddy-io/buildbuddy/cli/terminal"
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
