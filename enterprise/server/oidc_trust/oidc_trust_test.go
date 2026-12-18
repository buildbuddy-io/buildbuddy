package oidc_trust

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/enterprise_testauth"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/enterprise_testenv"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oidcissuers"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testkeys"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/go-jose/go-jose/v4"
	"github.com/golang-jwt/jwt/v4"
	"github.com/google/go-cmp/cmp"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"

	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	opb "github.com/buildbuddy-io/buildbuddy/proto/oidc"
	gstatus "google.golang.org/grpc/status"
)

// githubActionsClaims mimics the claims of a GitHub Actions OIDC token for a
// push to main, run on a GitHub-hosted runner. GitHub encodes IDs, counters
// and booleans as strings.
const githubActionsClaims = `{
	"jti": "6f3b0b1e-8c1a-4f2e-9d3c-2a7e5b4c1d09",
	"sub": "repo:octo-org/octo-repo:ref:refs/heads/main",
	"aud": "https://github.com/octo-org",
	"ref": "refs/heads/main",
	"ref_type": "branch",
	"ref_protected": "true",
	"sha": "d6cd1e2bd19e03a81132a23b2025920577f84e37",
	"repository": "octo-org/octo-repo",
	"repository_id": "74",
	"repository_owner": "octo-org",
	"repository_owner_id": "65",
	"repository_visibility": "private",
	"run_id": "9876543210",
	"run_number": "10",
	"run_attempt": "1",
	"runner_environment": "github-hosted",
	"actor": "octocat",
	"actor_id": "12",
	"workflow": "CI",
	"workflow_ref": "octo-org/octo-repo/.github/workflows/ci.yml@refs/heads/main",
	"workflow_sha": "d6cd1e2bd19e03a81132a23b2025920577f84e37",
	"job_workflow_ref": "octo-org/octo-repo/.github/workflows/ci.yml@refs/heads/main",
	"job_workflow_sha": "d6cd1e2bd19e03a81132a23b2025920577f84e37",
	"check_run_id": "24681357924",
	"head_ref": "",
	"base_ref": "",
	"event_name": "push",
	"iss": "https://token.actions.githubusercontent.com",
	"nbf": 1765800000,
	"exp": 1765800900,
	"iat": 1765800300
}`

func TestCreateListUpdateDelete(t *testing.T) {
	svc, env := setup(t)
	ctx, _ := authenticatedAdmin(t, env, "org1.invalid")

	require.Empty(t, listRules(t, ctx, svc))

	prRule := &opb.TrustRule{
		Label:     "PR builds",
		IssuerUrl: GitHubActionsIssuer,
		JwksUrl:   "https://example.com/jwks.json",
		Conditions: []*opb.Condition{
			{Claim: []string{"repository_owner_id"}, Operator: opb.ConditionOperator_IN, Values: []string{"12345"}},
			{Claim: []string{"ref"}, Operator: opb.ConditionOperator_NOT_IN, Values: []string{"refs/heads/main"}},
		},
		Capabilities: []cappb.Capability{cappb.Capability_CAS_WRITE},
	}
	createdByID := map[string]*opb.TrustRule{}
	for _, r := range []*opb.TrustRule{prRule, mainBranchRule()} {
		rsp, err := svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: r})
		require.NoError(t, err)
		createdByID[rsp.GetTrustRule().GetTrustRuleId()] = rsp.GetTrustRule()
	}

	rules := listRules(t, ctx, svc)
	require.Len(t, rules, 2)
	for _, r := range rules {
		require.NotEmpty(t, r.GetTrustRuleId())
		require.Empty(t, cmp.Diff(r, createdByID[r.GetTrustRuleId()], protocmp.Transform()))
	}
	ignoreID := protocmp.IgnoreFields(&opb.TrustRule{}, "trust_rule_id")
	require.Empty(t, cmp.Diff(mainBranchRule(), rules[0], protocmp.Transform(), ignoreID))
	require.Empty(t, cmp.Diff(prRule, rules[1], protocmp.Transform(), ignoreID))

	// Update the main branch rule.
	updated := mainBranchRule()
	updated.TrustRuleId = rules[0].GetTrustRuleId()
	updated.Label = "Main and release branches"
	updated.Conditions[1] = &opb.Condition{
		Claim:    []string{"ref"},
		Operator: opb.ConditionOperator_MATCHES_ANY,
		Values:   []string{"refs/heads/main", "refs/heads/release-*"},
	}
	updated.Capabilities = []cappb.Capability{cappb.Capability_CACHE_WRITE, cappb.Capability_CAS_WRITE}
	updateRsp, err := svc.UpdateTrustRule(ctx, &opb.UpdateTrustRuleRequest{TrustRule: updated})
	require.NoError(t, err)
	require.Empty(t, cmp.Diff(updated, updateRsp.GetTrustRule(), protocmp.Transform()))

	rules = listRules(t, ctx, svc)
	require.Len(t, rules, 2)
	require.Empty(t, cmp.Diff(updated, rules[0], protocmp.Transform()))

	// Delete it.
	_, err = svc.DeleteTrustRule(ctx, &opb.DeleteTrustRuleRequest{TrustRuleId: updated.GetTrustRuleId()})
	require.NoError(t, err)

	rules = listRules(t, ctx, svc)
	require.Len(t, rules, 1)
	require.Equal(t, "PR builds", rules[0].GetLabel())
}

func setup(t *testing.T) (*Service, environment.Env) {
	env := enterprise_testenv.New(t)
	// Start at the current time, which tokens are issued at.
	env.SetClock(clockwork.NewFakeClockAt(time.Now()))
	enterprise_testauth.Configure(t, env)
	u, err := url.Parse(testAudience)
	require.NoError(t, err)
	flags.Set(t, "app.build_buddy_url", *u)
	// Credentials are signed with ES256.
	flags.Set(t, "auth.jwt_es256_private_key", testkeys.GenerateES256KeyPair(t).PrivateKeyPEM)
	require.NoError(t, claims.Init())
	return newService(t, env), env
}

// newService returns a service using env, as if on its own app instance: it
// has its own caches.
func newService(t *testing.T, env environment.Env) *Service {
	issuers, err := oidcissuers.New(env.GetClock(), oidcissuers.Options{Name: "oidc_trust", HTTPClient: newFakeIssuerClient(t)})
	require.NoError(t, err)
	svc, err := New(env, issuers)
	require.NoError(t, err)
	return svc
}

// missingIssuerHost is a host that the fake issuer serves no documents for.
const missingIssuerHost = "missing.example.com"

// trailingSlashIssuerHost is a host whose issuer URL ends in a slash. Discovery
// requests drop the slash, so the fake issuer can't tell from the request.
const trailingSlashIssuerHost = "trailing-slash.example.com"

// Keys that the fake issuer signs tokens with: issuerKey is served at most
// paths, including the jwks_uri in discovery documents, and otherIssuerKey at
// /other-jwks.
var (
	issuerKey      = mustGenerateKey()
	otherIssuerKey = mustGenerateKey()
)

func mustGenerateKey() *ecdsa.PrivateKey {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		panic(err)
	}
	return key
}

// newFakeIssuerClient returns an HTTP client that sends every request to a
// local server, which acts as an OIDC issuer at any URL: it serves a discovery
// document whose issuer matches the requested URL, and a valid key set at
// most other paths.
func newFakeIssuerClient(t *testing.T) *http.Client {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host == missingIssuerHost {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if prefix, ok := strings.CutSuffix(r.URL.Path, "/.well-known/openid-configuration"); ok {
			issuer := "https://" + r.Host + prefix
			if r.Host == trailingSlashIssuerHost {
				issuer += "/"
			}
			json.NewEncoder(w).Encode(map[string]string{
				"issuer":   issuer,
				"jwks_uri": "https://" + r.Host + "/jwks",
			})
			return
		}
		switch r.URL.Path {
		case "/no-keys":
			io.WriteString(w, `{"keys": []}`)
		case "/not-json":
			io.WriteString(w, "not json")
		case "/other-jwks":
			json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{
				{Key: &otherIssuerKey.PublicKey, KeyID: "other-key", Algorithm: "ES256", Use: "sig"},
			}})
		default:
			json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{
				{Key: &issuerKey.PublicKey, KeyID: "key1", Algorithm: "ES256", Use: "sig"},
			}})
		}
	}))
	t.Cleanup(server.Close)
	return &http.Client{Transport: &routeToServer{
		addr:  server.Listener.Addr().String(),
		inner: server.Client().Transport,
	}}
}

// routeToServer sends requests to addr, while keeping the original host in
// the Host header.
type routeToServer struct {
	addr  string
	inner http.RoundTripper
}

func (t *routeToServer) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.URL.Host = t.addr
	return t.inner.RoundTrip(req)
}

// authenticatedAdmin creates a user who is an admin of a new group, and
// returns a context authenticated as that user along with the group ID.
func authenticatedAdmin(t *testing.T, env environment.Env, domain string) (context.Context, string) {
	u := enterprise_testauth.CreateRandomUser(t, env, domain)
	return authenticate(t, env, u.UserID), u.Groups[0].Group.GroupID
}

func authenticate(t *testing.T, env environment.Env, userID string) context.Context {
	ctx, err := env.GetAuthenticator().(*testauth.TestAuthenticator).WithAuthenticatedUser(context.Background(), userID)
	require.NoError(t, err)
	return ctx
}

func listRules(t *testing.T, ctx context.Context, svc *Service) []*opb.TrustRule {
	rsp, err := svc.ListTrustRules(ctx, &opb.ListTrustRulesRequest{})
	require.NoError(t, err)
	return rsp.GetTrustRules()
}

func mainBranchRule() *opb.TrustRule {
	return &opb.TrustRule{
		Label:     "Main branch CI",
		IssuerUrl: GitHubActionsIssuer,
		Conditions: []*opb.Condition{
			{Claim: []string{"repository_owner_id"}, Operator: opb.ConditionOperator_IN, Values: []string{"12345"}},
			{Claim: []string{"ref"}, Operator: opb.ConditionOperator_IN, Values: []string{"refs/heads/main"}},
		},
		Capabilities: []cappb.Capability{cappb.Capability_CACHE_WRITE},
	}
}

func TestUpdateAndDeleteMissingRule(t *testing.T) {
	svc, env := setup(t)
	ctx, _ := authenticatedAdmin(t, env, "org1.invalid")

	missing := mainBranchRule()
	missing.TrustRuleId = "OT123"
	_, err := svc.UpdateTrustRule(ctx, &opb.UpdateTrustRuleRequest{TrustRule: missing})
	require.True(t, status.IsNotFoundError(err), "got %v", err)

	_, err = svc.DeleteTrustRule(ctx, &opb.DeleteTrustRuleRequest{TrustRuleId: "OT123"})
	require.True(t, status.IsNotFoundError(err), "got %v", err)

	_, err = svc.UpdateTrustRule(ctx, &opb.UpdateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.True(t, status.IsInvalidArgumentError(err), "got %v", err)

	_, err = svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{})
	require.True(t, status.IsInvalidArgumentError(err), "got %v", err)
}

func TestNonAdminCannotAccessRules(t *testing.T) {
	svc, env := setup(t)
	adminCtx, groupID := authenticatedAdmin(t, env, "org1.invalid")
	_, err := svc.CreateTrustRule(adminCtx, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.NoError(t, err)
	rule := listRules(t, adminCtx, svc)[0]

	// Users with the group's email domain join it as non-admin members.
	_, err = env.GetUserDB().UpdateGroup(adminCtx, &tables.Group{
		GroupID:       groupID,
		URLIdentifier: "org1",
		OwnedDomain:   "org1.invalid",
	})
	require.NoError(t, err)
	member := enterprise_testauth.CreateRandomUser(t, env, "org1.invalid")
	require.Equal(t, groupID, member.Groups[0].Group.GroupID)
	ctx := authenticate(t, env, member.UserID)

	_, err = svc.ListTrustRules(ctx, &opb.ListTrustRulesRequest{})
	require.True(t, status.IsPermissionDeniedError(err), "got %v", err)
	_, err = svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.True(t, status.IsPermissionDeniedError(err), "got %v", err)
	_, err = svc.UpdateTrustRule(ctx, &opb.UpdateTrustRuleRequest{TrustRule: rule})
	require.True(t, status.IsPermissionDeniedError(err), "got %v", err)
	_, err = svc.DeleteTrustRule(ctx, &opb.DeleteTrustRuleRequest{TrustRuleId: rule.GetTrustRuleId()})
	require.True(t, status.IsPermissionDeniedError(err), "got %v", err)

	require.Len(t, listRules(t, adminCtx, svc), 1)
}

func TestOtherGroupCannotAccessRules(t *testing.T) {
	svc, env := setup(t)
	ctx1, _ := authenticatedAdmin(t, env, "org1.invalid")
	ctx2, _ := authenticatedAdmin(t, env, "org2.invalid")

	_, err := svc.CreateTrustRule(ctx1, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.NoError(t, err)
	rule := listRules(t, ctx1, svc)[0]

	// An admin of another group can't see, update or delete the rule.
	require.Empty(t, listRules(t, ctx2, svc))
	_, err = svc.UpdateTrustRule(ctx2, &opb.UpdateTrustRuleRequest{TrustRule: rule})
	require.True(t, status.IsNotFoundError(err), "got %v", err)
	_, err = svc.DeleteTrustRule(ctx2, &opb.DeleteTrustRuleRequest{TrustRuleId: rule.GetTrustRuleId()})
	require.True(t, status.IsNotFoundError(err), "got %v", err)

	// Rules they create go in their own group.
	_, err = svc.CreateTrustRule(ctx2, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.NoError(t, err)
	require.Len(t, listRules(t, ctx2, svc), 1)

	// The first group's rule is unchanged.
	rules := listRules(t, ctx1, svc)
	require.Len(t, rules, 1)
	require.Empty(t, cmp.Diff(rule, rules[0], protocmp.Transform()))
}

func TestValidation_IssuerServesKeys(t *testing.T) {
	svc, env := setup(t)
	ctx, _ := authenticatedAdmin(t, env, "org1.invalid")
	created, err := svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.NoError(t, err)

	for _, tc := range []struct {
		name      string
		issuerURL string
		jwksURL   string
		// wantCode is OK if the rule is valid. Invalid key sets are
		// InvalidArgument, and failed requests are Unavailable.
		wantCode codes.Code
	}{
		{name: "keys found through discovery", issuerURL: GitHubActionsIssuer, wantCode: codes.OK},
		{name: "keys at jwks_url", issuerURL: GitHubActionsIssuer, jwksURL: "https://keys.example.com/jwks", wantCode: codes.OK},
		{name: "issuer has no discovery document", issuerURL: "https://" + missingIssuerHost, wantCode: codes.Unavailable},
		{name: "jwks_url not found", issuerURL: GitHubActionsIssuer, jwksURL: "https://" + missingIssuerHost + "/jwks", wantCode: codes.Unavailable},
		{name: "jwks_url serves no keys", issuerURL: GitHubActionsIssuer, jwksURL: "https://keys.example.com/no-keys", wantCode: codes.InvalidArgument},
		{name: "jwks_url serves invalid JSON", issuerURL: GitHubActionsIssuer, jwksURL: "https://keys.example.com/not-json", wantCode: codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule := mainBranchRule()
			rule.IssuerUrl = tc.issuerURL
			rule.JwksUrl = tc.jwksURL
			createRsp, err := svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: rule})
			require.Equal(t, tc.wantCode, gstatus.Code(err), "got %v", err)
			if tc.wantCode == codes.OK {
				// Updates to a rule with this issuer pass validation too.
				rule.TrustRuleId = createRsp.GetTrustRule().GetTrustRuleId()
				_, err = svc.UpdateTrustRule(ctx, &opb.UpdateTrustRuleRequest{TrustRule: rule})
				require.NoError(t, err)

				_, err = svc.DeleteTrustRule(ctx, &opb.DeleteTrustRuleRequest{TrustRuleId: rule.GetTrustRuleId()})
				require.NoError(t, err)
				return
			}

			rule.TrustRuleId = created.GetTrustRule().GetTrustRuleId()
			_, err = svc.UpdateTrustRule(ctx, &opb.UpdateTrustRuleRequest{TrustRule: rule})
			require.Equal(t, tc.wantCode, gstatus.Code(err), "got %v", err)

			// Neither request changed the stored rules.
			rules := listRules(t, ctx, svc)
			require.Len(t, rules, 1)
			require.Empty(t, cmp.Diff(created.GetTrustRule(), rules[0], protocmp.Transform()))
		})
	}
}

func TestValidation_IssuerURL(t *testing.T) {
	svc, env := setup(t)
	ctx, _ := authenticatedAdmin(t, env, "org1.invalid")

	for _, tc := range []struct {
		name      string
		issuerURL string
		// want is the stored issuer URL, or empty if the URL is invalid.
		want string
	}{
		{name: "unchanged", issuerURL: GitHubActionsIssuer, want: GitHubActionsIssuer},
		{name: "trims whitespace", issuerURL: " https://issuer.example.com\n", want: "https://issuer.example.com"},
		{name: "lowercases scheme and host", issuerURL: "HTTPS://Issuer.Example.COM/Tenant", want: "https://issuer.example.com/Tenant"},
		{name: "keeps trailing slash", issuerURL: "https://" + trailingSlashIssuerHost + "/", want: "https://" + trailingSlashIssuerHost + "/"},
		{name: "keeps path and port", issuerURL: "https://issuer.example.com:8443/a/b", want: "https://issuer.example.com:8443/a/b"},
		{name: "empty", issuerURL: "  "},
		{name: "http", issuerURL: "http://issuer.example.com"},
		{name: "no scheme", issuerURL: "issuer.example.com"},
		{name: "no host", issuerURL: "https:///path"},
		{name: "query", issuerURL: "https://issuer.example.com?tenant=1"},
		{name: "empty query", issuerURL: "https://issuer.example.com?"},
		{name: "fragment", issuerURL: "https://issuer.example.com#frag"},
		{name: "empty fragment", issuerURL: "https://issuer.example.com#"},
		{name: "user info", issuerURL: "https://user:pass@issuer.example.com"},
		{name: "unparseable", issuerURL: "https://issuer.example.com/%zz"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule := mainBranchRule()
			rule.IssuerUrl = tc.issuerURL
			rsp, err := svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: rule})
			if tc.want == "" {
				require.True(t, status.IsInvalidArgumentError(err), "got %v", err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, rsp.GetTrustRule().GetIssuerUrl())

			// Updates are normalized the same way. Create normalized rule in
			// place, so send a fresh one.
			rule = mainBranchRule()
			rule.IssuerUrl = tc.issuerURL
			rule.TrustRuleId = rsp.GetTrustRule().GetTrustRuleId()
			updateRsp, err := svc.UpdateTrustRule(ctx, &opb.UpdateTrustRuleRequest{TrustRule: rule})
			require.NoError(t, err)
			require.Equal(t, tc.want, updateRsp.GetTrustRule().GetIssuerUrl())
		})
	}
}

func TestValidation_JWKSURL(t *testing.T) {
	svc, env := setup(t)
	ctx, _ := authenticatedAdmin(t, env, "org1.invalid")

	for _, tc := range []struct {
		name    string
		jwksURL string
		valid   bool
		// want is the stored JWKS URL, if the URL is valid.
		want string
	}{
		{name: "unset", jwksURL: "", valid: true, want: ""},
		{name: "whitespace only", jwksURL: "  ", valid: true, want: ""},
		{name: "unchanged", jwksURL: "https://keys.example.com/jwks", valid: true, want: "https://keys.example.com/jwks"},
		{name: "trims whitespace", jwksURL: " https://keys.example.com/jwks\n", valid: true, want: "https://keys.example.com/jwks"},
		{name: "lowercases scheme and host", jwksURL: "HTTPS://Keys.Example.COM/JWKS", valid: true, want: "https://keys.example.com/JWKS"},
		{name: "keeps query", jwksURL: "https://keys.example.com/jwks?tenant=1", valid: true, want: "https://keys.example.com/jwks?tenant=1"},
		{name: "http", jwksURL: "http://keys.example.com/jwks"},
		{name: "no host", jwksURL: "https:///jwks"},
		{name: "user info", jwksURL: "https://user:pass@keys.example.com/jwks"},
		{name: "unparseable", jwksURL: "https://keys.example.com/%zz"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule := mainBranchRule()
			rule.JwksUrl = tc.jwksURL
			rsp, err := svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: rule})
			if !tc.valid {
				require.True(t, status.IsInvalidArgumentError(err), "got %v", err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, rsp.GetTrustRule().GetJwksUrl())

			// Updates are normalized the same way. Create normalized rule in
			// place, so send a fresh one.
			rule = mainBranchRule()
			rule.JwksUrl = tc.jwksURL
			rule.TrustRuleId = rsp.GetTrustRule().GetTrustRuleId()
			updateRsp, err := svc.UpdateTrustRule(ctx, &opb.UpdateTrustRuleRequest{TrustRule: rule})
			require.NoError(t, err)
			require.Equal(t, tc.want, updateRsp.GetTrustRule().GetJwksUrl())
		})
	}
}

func TestValidation_Conditions(t *testing.T) {
	svc, env := setup(t)
	ctx, _ := authenticatedAdmin(t, env, "org1.invalid")

	for _, tc := range []struct {
		name       string
		conditions []*opb.Condition
		valid      bool
	}{
		{
			name: "nested claim",
			conditions: []*opb.Condition{
				{Claim: []string{"kubernetes.io", "namespace"}, Operator: opb.ConditionOperator_IN, Values: []string{"ci"}},
			},
			valid: true,
		},
		{
			name: "every operator",
			conditions: []*opb.Condition{
				{Claim: []string{"repository_owner_id"}, Operator: opb.ConditionOperator_IN, Values: []string{"12345"}},
				{Claim: []string{"ref"}, Operator: opb.ConditionOperator_NOT_IN, Values: []string{"refs/heads/main", "refs/heads/dev"}},
				{Claim: []string{"workflow_ref"}, Operator: opb.ConditionOperator_MATCHES_ANY, Values: []string{"org/repo/*"}},
			},
			valid: true,
		},
		{name: "no conditions"},
		{
			name:       "no claim",
			conditions: []*opb.Condition{{Operator: opb.ConditionOperator_IN, Values: []string{"12345"}}},
		},
		{
			name:       "empty claim key",
			conditions: []*opb.Condition{{Claim: []string{"kubernetes.io", ""}, Operator: opb.ConditionOperator_IN, Values: []string{"ci"}}},
		},
		{
			name:       "unset operator",
			conditions: []*opb.Condition{{Claim: []string{"sub"}, Values: []string{"12345"}}},
		},
		{
			name:       "unrecognized operator",
			conditions: []*opb.Condition{{Claim: []string{"sub"}, Operator: opb.ConditionOperator(99), Values: []string{"12345"}}},
		},
		{
			name:       "no values",
			conditions: []*opb.Condition{{Claim: []string{"sub"}, Operator: opb.ConditionOperator_IN}},
		},
		{
			name: "one bad condition among good ones",
			conditions: []*opb.Condition{
				{Claim: []string{"repository_owner_id"}, Operator: opb.ConditionOperator_IN, Values: []string{"12345"}},
				{Claim: []string{"ref"}, Operator: opb.ConditionOperator_NOT_IN},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule := mainBranchRule()
			// Use an issuer without the shared issuer checks.
			rule.IssuerUrl = "https://issuer.example.com"
			rule.Conditions = tc.conditions
			_, err := svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: rule})
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.True(t, status.IsInvalidArgumentError(err), "got %v", err)
			}
		})
	}
}

func TestValidation_SharedIssuers(t *testing.T) {
	svc, env := setup(t)
	ctx, _ := authenticatedAdmin(t, env, "org1.invalid")
	in := func(claim string, values ...string) *opb.Condition {
		return &opb.Condition{Claim: []string{claim}, Operator: opb.ConditionOperator_IN, Values: values}
	}
	notIn := func(claim string, values ...string) *opb.Condition {
		return &opb.Condition{Claim: []string{claim}, Operator: opb.ConditionOperator_NOT_IN, Values: values}
	}
	matches := func(claim string, values ...string) *opb.Condition {
		return &opb.Condition{Claim: []string{claim}, Operator: opb.ConditionOperator_MATCHES_ANY, Values: values}
	}

	for _, tc := range []struct {
		name       string
		issuer     string
		conditions []*opb.Condition
		// wantErr is part of the expected error, or empty if the rule is
		// valid.
		wantErr string
	}{
		// GitHub Actions
		{
			name:       "GitHub: owner ID and full ref",
			issuer:     GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_owner_id", "12345"), in("ref", "refs/heads/main")},
		},
		{
			name:       "GitHub: repository ID and ref glob",
			issuer:     GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_id", "74"), matches("ref", "refs/tags/v*", "refs/pull/*")},
		},
		{
			name:       "GitHub: names alongside an ID",
			issuer:     GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_owner_id", "12345"), in("repository", "octo-org/octo-repo"), in("ref", "refs/heads/main")},
		},
		{
			name:       "GitHub: only names",
			issuer:     GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_owner", "octo-org"), in("repository", "octo-org/octo-repo"), in("ref", "refs/heads/main")},
			wantErr:    "need an IN condition on repository_owner_id",
		},
		{
			name:       "GitHub: only a ref",
			issuer:     GitHubActionsIssuer,
			conditions: []*opb.Condition{in("ref", "refs/heads/main")},
			wantErr:    "need an IN condition on repository_owner_id",
		},
		{
			name:       "GitHub: owner in NOT_IN",
			issuer:     GitHubActionsIssuer,
			conditions: []*opb.Condition{notIn("repository_owner_id", "12345"), in("ref", "refs/heads/main")},
			wantErr:    "need an IN condition",
		},
		{
			name:       "GitHub: nested claim with a scope claim's name",
			issuer:     GitHubActionsIssuer,
			conditions: []*opb.Condition{{Claim: []string{"other", "repository_id"}, Operator: opb.ConditionOperator_IN, Values: []string{"74"}}},
			wantErr:    "need an IN condition",
		},
		{
			name:       "GitHub: short branch name",
			issuer:     GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_id", "74"), in("ref", "main")},
			wantErr:    `got "main"`,
		},
		{
			name:       "GitHub: short tag name in NOT_IN",
			issuer:     GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_id", "74"), notIn("ref", "refs/heads/dev", "tag-v1")},
			wantErr:    `got "tag-v1"`,
		},
		{
			name:       "GitHub: ref glob without a prefix",
			issuer:     GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_id", "74"), matches("ref", "*")},
			wantErr:    `got "*"`,
		},

		// GitLab
		{
			name:       "GitLab: project ID, short ref and ref type",
			issuer:     GitLabIssuer,
			conditions: []*opb.Condition{in("project_id", "42"), in("ref", "main"), in("ref_type", "branch")},
		},
		{
			name:       "GitLab: namespace ID and ref_path",
			issuer:     GitLabIssuer,
			conditions: []*opb.Condition{in("namespace_id", "7"), in("ref_path", "refs/heads/main", "refs/tags/v1")},
		},
		{
			name:       "GitLab: only paths",
			issuer:     GitLabIssuer,
			conditions: []*opb.Condition{in("namespace_path", "my-group"), in("project_path", "my-group/my-project")},
			wantErr:    "need an IN condition on namespace_id",
		},
		{
			name:       "GitLab: only a ref_path",
			issuer:     GitLabIssuer,
			conditions: []*opb.Condition{in("ref_path", "refs/heads/main")},
			wantErr:    "need an IN condition on namespace_id",
		},
		{
			name:       "GitLab: full ref in ref",
			issuer:     GitLabIssuer,
			conditions: []*opb.Condition{in("project_id", "42"), in("ref", "refs/heads/main"), in("ref_type", "branch")},
			wantErr:    `got "refs/heads/main"`,
		},
		{
			name:       "GitLab: short name in ref_path",
			issuer:     GitLabIssuer,
			conditions: []*opb.Condition{in("project_id", "42"), in("ref_path", "main")},
			wantErr:    `got "main"`,
		},
		{
			name:       "GitLab: pull ref in ref_path",
			issuer:     GitLabIssuer,
			conditions: []*opb.Condition{in("project_id", "42"), in("ref_path", "refs/pull/1")},
			wantErr:    `got "refs/pull/1"`,
		},
		{
			name:       "GitLab: ref without ref_type",
			issuer:     GitLabIssuer,
			conditions: []*opb.Condition{in("project_id", "42"), in("ref", "main")},
			wantErr:    "also need one on ref_type",
		},

		// Buildkite
		{
			name:       "Buildkite: organization ID and branch",
			issuer:     BuildkiteIssuer,
			conditions: []*opb.Condition{in("organization_id", "org-uuid"), in("build_branch", "main")},
		},
		{
			name:       "Buildkite: only a branch",
			issuer:     BuildkiteIssuer,
			conditions: []*opb.Condition{in("build_branch", "main")},
			wantErr:    "need an IN condition on organization_id, pipeline_id",
		},
		{
			name:       "Buildkite: full ref in build_branch",
			issuer:     BuildkiteIssuer,
			conditions: []*opb.Condition{in("pipeline_id", "pipeline-uuid"), in("build_branch", "refs/heads/main")},
			wantErr:    `got "refs/heads/main"`,
		},

		// Google
		{
			name:       "Google: service account ID",
			issuer:     GoogleIssuer,
			conditions: []*opb.Condition{in("sub", "113475438248934895348")},
		},
		{
			name:       "Google: only an instance name",
			issuer:     GoogleIssuer,
			conditions: []*opb.Condition{{Claim: []string{"google", "compute_engine", "instance_name"}, Operator: opb.ConditionOperator_IN, Values: []string{"flame-build"}}},
			wantErr:    "need an IN condition on sub",
		},

		// Other issuers have no extra checks.
		{
			name:       "other issuer: only a ref",
			issuer:     "https://gitlab.example.com",
			conditions: []*opb.Condition{in("ref", "main")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule := mainBranchRule()
			rule.IssuerUrl = tc.issuer
			rule.Conditions = tc.conditions
			_, err := svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: rule})
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.True(t, status.IsInvalidArgumentError(err), "got %v", err)
				require.ErrorContains(t, err, tc.wantErr)
			}
		})
	}
}

func TestValidation_Capabilities(t *testing.T) {
	svc, env := setup(t)
	ctx, _ := authenticatedAdmin(t, env, "org1.invalid")

	for _, tc := range []struct {
		name  string
		caps  []cappb.Capability
		valid bool
	}{
		{name: "no capabilities", valid: true},
		{name: "known capabilities", caps: []cappb.Capability{cappb.Capability_CACHE_WRITE, cappb.Capability_CAS_WRITE}, valid: true},
		{name: "unknown capability", caps: []cappb.Capability{cappb.Capability_UNKNOWN_CAPABILITY}},
		{name: "all bits set", caps: []cappb.Capability{cappb.Capability(-1)}},
		{name: "several bits set", caps: []cappb.Capability{cappb.Capability(255)}},
		{name: "unassigned bit", caps: []cappb.Capability{cappb.Capability(1 << 20)}},
		{name: "one bad capability among good ones", caps: []cappb.Capability{cappb.Capability_CACHE_WRITE, cappb.Capability(-1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule := mainBranchRule()
			rule.Capabilities = tc.caps
			_, err := svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: rule})
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.True(t, status.IsInvalidArgumentError(err), "got %v", err)
			}
		})
	}
}

const testAudience = "https://app.buildbuddy.io"

// validTokenClaims returns the claims of a token from GitHub Actions that
// verifySignature accepts.
func validTokenClaims() jwt.MapClaims {
	now := time.Now()
	return jwt.MapClaims{
		"iss":           GitHubActionsIssuer,
		"aud":           testAudience,
		"sub":           "repo:octo-org/octo-repo:ref:refs/heads/main",
		"repository_id": "74",
		// Larger than float64 can hold exactly.
		"large_id": uint64(12345678901234567890),
		"iat":      now.Unix(),
		"nbf":      now.Unix(),
		"exp":      now.Add(5 * time.Minute).Unix(),
	}
}

func signToken(t *testing.T, method jwt.SigningMethod, key any, claims jwt.MapClaims) string {
	token, err := jwt.NewWithClaims(method, claims).SignedString(key)
	require.NoError(t, err)
	return token
}

func TestUnverifiedIssuer(t *testing.T) {
	key := mustGenerateKey()

	issuer, err := unverifiedIssuer(signToken(t, jwt.SigningMethodES256, key, validTokenClaims()))
	require.NoError(t, err)
	require.Equal(t, GitHubActionsIssuer, issuer)

	noIssuer := validTokenClaims()
	delete(noIssuer, "iss")
	_, err = unverifiedIssuer(signToken(t, jwt.SigningMethodES256, key, noIssuer))
	require.True(t, status.IsUnauthenticatedError(err), "got %v", err)

	nonStringIssuer := validTokenClaims()
	nonStringIssuer["iss"] = 123
	_, err = unverifiedIssuer(signToken(t, jwt.SigningMethodES256, key, nonStringIssuer))
	require.True(t, status.IsUnauthenticatedError(err), "got %v", err)

	// Symmetric algorithms aren't accepted.
	_, err = unverifiedIssuer(signToken(t, jwt.SigningMethodHS256, []byte("secret"), validTokenClaims()))
	require.True(t, status.IsUnauthenticatedError(err), "got %v", err)

	_, err = unverifiedIssuer("not a token")
	require.True(t, status.IsUnauthenticatedError(err), "got %v", err)
}

func TestRulesForIssuer_CachesRules(t *testing.T) {
	svc, env := setup(t)
	clock := env.GetClock().(*clockwork.FakeClock)
	ctx, groupID := authenticatedAdmin(t, env, "org1.invalid")
	// other is another app instance, so its writes don't reach svc's cache.
	other := newService(t, env)

	// A group without rules is cached too.
	require.Empty(t, ruleIDsForIssuer(t, svc, groupID, GitHubActionsIssuer))
	rsp, err := other.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.NoError(t, err)
	id := rsp.GetTrustRule().GetTrustRuleId()
	require.Empty(t, ruleIDsForIssuer(t, svc, groupID, GitHubActionsIssuer))

	clock.Advance(ruleCacheTTL)
	require.Equal(t, []string{id}, ruleIDsForIssuer(t, svc, groupID, GitHubActionsIssuer))
	require.Empty(t, ruleIDsForIssuer(t, svc, groupID, "https://other-issuer.example.com"))

	_, err = other.DeleteTrustRule(ctx, &opb.DeleteTrustRuleRequest{TrustRuleId: id})
	require.NoError(t, err)
	require.Equal(t, []string{id}, ruleIDsForIssuer(t, svc, groupID, GitHubActionsIssuer))

	clock.Advance(ruleCacheTTL)
	require.Empty(t, ruleIDsForIssuer(t, svc, groupID, GitHubActionsIssuer))
}

// ruleIDsForIssuer returns the IDs of the group's rules for issuerURL.
func ruleIDsForIssuer(t *testing.T, svc *Service, groupID, issuerURL string) []string {
	rules, err := svc.rulesForIssuer(context.Background(), groupID, issuerURL)
	require.NoError(t, err)
	var ids []string
	for _, r := range rules {
		ids = append(ids, r.GetTrustRuleId())
	}
	return ids
}

func TestRulesForIssuer_WritesInvalidateCache(t *testing.T) {
	svc, env := setup(t)
	ctx, groupID := authenticatedAdmin(t, env, "org1.invalid")
	require.Empty(t, ruleIDsForIssuer(t, svc, groupID, GitHubActionsIssuer))

	rsp, err := svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.NoError(t, err)
	rule := rsp.GetTrustRule()
	require.Equal(t, []string{rule.GetTrustRuleId()}, ruleIDsForIssuer(t, svc, groupID, GitHubActionsIssuer))

	rule.Label = "Renamed"
	_, err = svc.UpdateTrustRule(ctx, &opb.UpdateTrustRuleRequest{TrustRule: rule})
	require.NoError(t, err)
	rules, err := svc.rulesForIssuer(ctx, groupID, GitHubActionsIssuer)
	require.NoError(t, err)
	require.Len(t, rules, 1)
	require.Equal(t, "Renamed", rules[0].GetLabel())

	_, err = svc.DeleteTrustRule(ctx, &opb.DeleteTrustRuleRequest{TrustRuleId: rule.GetTrustRuleId()})
	require.NoError(t, err)
	require.Empty(t, ruleIDsForIssuer(t, svc, groupID, GitHubActionsIssuer))
}

func TestVerifySignature(t *testing.T) {
	svc, env := setup(t)
	ctx, groupID := authenticatedAdmin(t, env, "org1.invalid")
	_, err := svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.NoError(t, err)
	rules, err := svc.rulesForIssuer(ctx, groupID, GitHubActionsIssuer)
	require.NoError(t, err)
	now := env.GetClock().Now()

	for _, tc := range []struct {
		name   string
		claims func(jwt.MapClaims)
		key    *ecdsa.PrivateKey
		valid  bool
	}{
		{name: "valid", valid: true},
		{
			name:   "audience list including this instance",
			claims: func(c jwt.MapClaims) { c["aud"] = []string{"https://other.example.com", testAudience} },
			valid:  true,
		},
		{name: "signed with another key", key: mustGenerateKey()},
		{
			name:   "issued for another audience",
			claims: func(c jwt.MapClaims) { c["aud"] = "https://other.example.com" },
		},
		{
			name:   "issued by another issuer",
			claims: func(c jwt.MapClaims) { c["iss"] = "https://other-issuer.example.com" },
		},
		{
			name:   "expired",
			claims: func(c jwt.MapClaims) { c["exp"] = now.Add(-time.Minute).Unix() },
		},
		{
			name:   "no expiration",
			claims: func(c jwt.MapClaims) { delete(c, "exp") },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claims := validTokenClaims()
			if tc.claims != nil {
				tc.claims(claims)
			}
			key := issuerKey
			if tc.key != nil {
				key = tc.key
			}
			_, _, err := svc.verifySignature(ctx, signToken(t, jwt.SigningMethodES256, key, claims), GitHubActionsIssuer, rules)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

// Rules for the same issuer can use different keys, so a token is only
// verified for the rules whose keys signed it.
func TestVerifySignature_UsesEachRulesKeys(t *testing.T) {
	svc, env := setup(t)
	ctx, groupID := authenticatedAdmin(t, env, "org1.invalid")
	// discovered has no jwks_url, so it uses the keys from the issuer's
	// discovery document: issuerKey.
	discovered := mainBranchRule()
	// override sets jwks_url to keys at another URL: otherIssuerKey.
	override := mainBranchRule()
	override.Label = "Other keys"
	override.JwksUrl = GitHubActionsIssuer + "/other-jwks"
	// ids holds the IDs of discovered and override, in that order.
	var ids []string
	for _, r := range []*opb.TrustRule{discovered, override} {
		rsp, err := svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: r})
		require.NoError(t, err)
		ids = append(ids, rsp.GetTrustRule().GetTrustRuleId())
	}
	rules, err := svc.rulesForIssuer(ctx, groupID, GitHubActionsIssuer)
	require.NoError(t, err)
	// verifiedIDs returns the IDs of the rules that verify a token signed
	// with key.
	verifiedIDs := func(key *ecdsa.PrivateKey) []string {
		_, verified, err := svc.verifySignature(ctx, signToken(t, jwt.SigningMethodES256, key, validTokenClaims()), GitHubActionsIssuer, rules)
		require.NoError(t, err)
		var ids []string
		for _, r := range verified {
			ids = append(ids, r.GetTrustRuleId())
		}
		return ids
	}

	// Each key verifies the token for its own rule only.
	require.Equal(t, []string{ids[0]}, verifiedIDs(issuerKey))
	require.Equal(t, []string{ids[1]}, verifiedIDs(otherIssuerKey))

	// A token signed with neither key verifies for no rule.
	_, _, err = svc.verifySignature(ctx, signToken(t, jwt.SigningMethodES256, mustGenerateKey(), validTokenClaims()), GitHubActionsIssuer, rules)
	require.True(t, status.IsUnauthenticatedError(err), "got %v", err)
}

func TestVerifySignature_ReturnsClaims(t *testing.T) {
	svc, env := setup(t)
	ctx, groupID := authenticatedAdmin(t, env, "org1.invalid")
	_, err := svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.NoError(t, err)
	rules, err := svc.rulesForIssuer(ctx, groupID, GitHubActionsIssuer)
	require.NoError(t, err)

	claims, _, err := svc.verifySignature(ctx, signToken(t, jwt.SigningMethodES256, issuerKey, validTokenClaims()), GitHubActionsIssuer, rules)
	require.NoError(t, err)
	require.Equal(t, "repo:octo-org/octo-repo:ref:refs/heads/main", claims["sub"])
	require.Equal(t, "74", claims["repository_id"])
	require.Equal(t, json.Number("12345678901234567890"), claims["large_id"])
}

func TestExchangeToken_IssuerKeysUnavailable(t *testing.T) {
	svc, env := setup(t)
	ctx, groupID := authenticatedAdmin(t, env, "org1.invalid")
	// A rule whose keys can't be fetched, as if the issuer went down after
	// the rule was created. It's written to the database directly, since
	// creating a rule checks its keys.
	issuerURL := "https://" + missingIssuerHost
	conditions, err := marshalConditions(mainBranchRule().GetConditions())
	require.NoError(t, err)
	err = env.GetDBHandle().NewQuery(ctx, "create_rule").Create(&tables.OIDCTrustRule{
		TrustRuleID: "OT1",
		GroupID:     groupID,
		IssuerURL:   issuerURL,
		JWKSURL:     issuerURL + "/jwks",
		Conditions:  conditions,
	})
	require.NoError(t, err)
	exchange := func(claims jwt.MapClaims) error {
		_, err := svc.ExchangeToken(context.Background(), &opb.ExchangeTokenRequest{
			OidcToken: signToken(t, jwt.SigningMethodES256, issuerKey, claims),
			GroupId:   groupID,
		})
		return err
	}

	// Keys that can't be fetched get the same error as any other rejected
	// token, so callers can't tell that the group trusts the issuer.
	claims := validTokenClaims()
	claims["iss"] = issuerURL
	err = exchange(claims)
	require.Equal(t, errTokenNotAccepted.Error(), err.Error())

	// Checks that don't depend on the keys still say what's wrong, even
	// though the keys are unavailable.
	claims["exp"] = env.GetClock().Now().Add(-time.Minute).Unix()
	err = exchange(claims)
	require.True(t, status.IsUnauthenticatedError(err), "got %v", err)
	require.ErrorContains(t, err, "expired")
}

// Callers shouldn't be able to tell which issuers a group trusts.
func TestExchangeToken_SameErrorWhetherOrNotIssuerIsTrusted(t *testing.T) {
	svc, env := setup(t)
	adminCtx, groupID := authenticatedAdmin(t, env, "org1.invalid")
	_, err := svc.CreateTrustRule(adminCtx, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.NoError(t, err)
	exchange := func(claims jwt.MapClaims) error {
		// Signed with a key that no issuer uses, as by an attacker.
		_, err := svc.ExchangeToken(context.Background(), &opb.ExchangeTokenRequest{
			OidcToken: signToken(t, jwt.SigningMethodES256, mustGenerateKey(), claims),
			GroupId:   groupID,
		})
		return err
	}

	trusted := validTokenClaims()
	untrusted := validTokenClaims()
	untrusted["iss"] = "https://untrusted-issuer.example.com"
	trustedErr, untrustedErr := exchange(trusted), exchange(untrusted)
	require.True(t, status.IsUnauthenticatedError(trustedErr), "got %v", trustedErr)
	require.Equal(t, trustedErr.Error(), untrustedErr.Error())

	// Errors from checks that don't depend on the rules can say what's wrong.
	trusted["exp"] = env.GetClock().Now().Add(-time.Minute).Unix()
	untrusted["exp"] = trusted["exp"]
	trustedErr, untrustedErr = exchange(trusted), exchange(untrusted)
	require.ErrorContains(t, trustedErr, "expired")
	require.ErrorContains(t, untrustedErr, "expired")
}

func TestVerifySignature_NoRules(t *testing.T) {
	svc, _ := setup(t)
	_, _, err := svc.verifySignature(context.Background(), signToken(t, jwt.SigningMethodES256, issuerKey, validTokenClaims()), GitHubActionsIssuer, nil /*=rules*/)
	require.True(t, status.IsUnauthenticatedError(err), "got %v", err)
}

func cond(claim []string, op opb.ConditionOperator, values ...string) *opb.Condition {
	return &opb.Condition{Claim: claim, Operator: op, Values: values}
}

func path(keys ...string) []string { return keys }

func TestMatchesConditions_GitHubActions(t *testing.T) {
	for _, tc := range []struct {
		name       string
		conditions []*opb.Condition
		want       bool
	}{
		{
			name: "no conditions",
			want: false,
		},
		{
			name:       "IN matches one value",
			conditions: []*opb.Condition{cond(path("repository_owner_id"), opb.ConditionOperator_IN, "99", "65")},
			want:       true,
		},
		{
			name:       "IN no match",
			conditions: []*opb.Condition{cond(path("repository_owner_id"), opb.ConditionOperator_IN, "99")},
			want:       false,
		},
		{
			name:       "IN is case sensitive",
			conditions: []*opb.Condition{cond(path("repository"), opb.ConditionOperator_IN, "Octo-Org/Octo-Repo")},
			want:       false,
		},
		{
			name:       "IN on missing claim",
			conditions: []*opb.Condition{cond(path("environment"), opb.ConditionOperator_IN, "prod")},
			want:       false,
		},
		{
			name:       "IN on empty string",
			conditions: []*opb.Condition{cond(path("head_ref"), opb.ConditionOperator_IN, "")},
			want:       true,
		},
		{
			name:       "NOT_IN matches",
			conditions: []*opb.Condition{cond(path("runner_environment"), opb.ConditionOperator_NOT_IN, "self-hosted")},
			want:       true,
		},
		{
			name:       "NOT_IN with value present",
			conditions: []*opb.Condition{cond(path("event_name"), opb.ConditionOperator_NOT_IN, "pull_request_target", "push")},
			want:       false,
		},
		{
			name:       "NOT_IN on missing claim",
			conditions: []*opb.Condition{cond(path("environment"), opb.ConditionOperator_NOT_IN, "prod")},
			want:       false,
		},
		{
			name:       "MATCHES_ANY matches a pattern",
			conditions: []*opb.Condition{cond(path("ref"), opb.ConditionOperator_MATCHES_ANY, "refs/heads/release-*", "refs/heads/main")},
			want:       true,
		},
		{
			name:       "MATCHES_ANY no match",
			conditions: []*opb.Condition{cond(path("ref"), opb.ConditionOperator_MATCHES_ANY, "refs/tags/*")},
			want:       false,
		},
		{
			name:       "MATCHES_ANY on sub",
			conditions: []*opb.Condition{cond(path("sub"), opb.ConditionOperator_MATCHES_ANY, "repo:octo-org/*:ref:refs/heads/main")},
			want:       true,
		},
		{
			name:       "MATCHES_ANY on missing claim",
			conditions: []*opb.Condition{cond(path("environment"), opb.ConditionOperator_MATCHES_ANY, "*")},
			want:       false,
		},
		{
			name:       "unknown operator",
			conditions: []*opb.Condition{cond(path("repository"), opb.ConditionOperator_UNKNOWN_CONDITION_OPERATOR, "octo-org/octo-repo")},
			want:       false,
		},
		{
			name:       "empty claim path",
			conditions: []*opb.Condition{cond(nil, opb.ConditionOperator_NOT_IN, "x")},
			want:       false,
		},
		{
			name: "main branch rule",
			conditions: []*opb.Condition{
				cond(path("repository_owner_id"), opb.ConditionOperator_IN, "65"),
				cond(path("repository_id"), opb.ConditionOperator_IN, "74"),
				cond(path("ref"), opb.ConditionOperator_IN, "refs/heads/main"),
				cond(path("ref_protected"), opb.ConditionOperator_IN, "true"),
				cond(path("runner_environment"), opb.ConditionOperator_IN, "github-hosted"),
			},
			want: true,
		},
		{
			name: "release branch rule on main",
			conditions: []*opb.Condition{
				cond(path("repository_owner_id"), opb.ConditionOperator_IN, "65"),
				cond(path("ref"), opb.ConditionOperator_MATCHES_ANY, "refs/heads/release-*"),
			},
			want: false,
		},
		{
			name: "rule for another org's repo with the same name",
			conditions: []*opb.Condition{
				cond(path("repository_owner_id"), opb.ConditionOperator_IN, "99"),
				cond(path("repository"), opb.ConditionOperator_IN, "octo-org/octo-repo"),
			},
			want: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claims := decodeClaims(t, githubActionsClaims)
			require.Equal(t, tc.want, matchesConditions(claims, tc.conditions))
		})
	}
}

// claimTypesFixture covers claim types and nesting that GitHub Actions tokens
// don't use.
const claimTypesFixture = `{
	"repository_id": 123456789,
	"fork": false,
	"large_id": 12345678901234567890,
	"ratio": 1.5,
	"null_claim": null,
	"groups": ["admins"],
	"kubernetes.io": {"namespace": "ci", "pod": {"name": "builder"}}
}`

func TestMatchesConditions_ClaimTypes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		condition *opb.Condition
		want      bool
	}{
		{
			name:      "integer claim",
			condition: cond(path("repository_id"), opb.ConditionOperator_IN, "123456789"),
			want:      true,
		},
		{
			name:      "bool claim",
			condition: cond(path("fork"), opb.ConditionOperator_IN, "false"),
			want:      true,
		},
		{
			name:      "null claim",
			condition: cond(path("null_claim"), opb.ConditionOperator_NOT_IN, "x"),
			want:      false,
		},
		{
			name:      "list claim",
			condition: cond(path("groups"), opb.ConditionOperator_NOT_IN, "x"),
			want:      false,
		},
		{
			name:      "object claim",
			condition: cond(path("kubernetes.io"), opb.ConditionOperator_NOT_IN, "x"),
			want:      false,
		},
		{
			name:      "nested claim",
			condition: cond(path("kubernetes.io", "namespace"), opb.ConditionOperator_IN, "ci"),
			want:      true,
		},
		{
			name:      "deeply nested claim",
			condition: cond(path("kubernetes.io", "pod", "name"), opb.ConditionOperator_IN, "builder"),
			want:      true,
		},
		{
			name:      "nested key is not split on dots",
			condition: cond(path("kubernetes", "io", "namespace"), opb.ConditionOperator_IN, "ci"),
			want:      false,
		},
		{
			name:      "path through a non-object",
			condition: cond(path("repository_id", "name"), opb.ConditionOperator_NOT_IN, "x"),
			want:      false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claims := decodeClaims(t, claimTypesFixture)
			require.Equal(t, tc.want, matchesConditions(claims, []*opb.Condition{tc.condition}))
		})
	}
}

func TestMatchesConditions_Numbers(t *testing.T) {
	claims := decodeClaims(t, claimTypesFixture)
	// Numbers are compared by their exact text, so large IDs aren't rounded.
	require.True(t, matchesConditions(claims, []*opb.Condition{cond(path("large_id"), opb.ConditionOperator_IN, "12345678901234567890")}))
	require.False(t, matchesConditions(claims, []*opb.Condition{cond(path("large_id"), opb.ConditionOperator_IN, "12345678901234567000")}))
	require.True(t, matchesConditions(claims, []*opb.Condition{cond(path("ratio"), opb.ConditionOperator_IN, "1.5")}))

	// float64 claims aren't compared, since they can be rounded.
	require.False(t, matchesConditions(map[string]any{"id": float64(74)}, []*opb.Condition{cond(path("id"), opb.ConditionOperator_IN, "74")}))
}

// decodeClaims decodes claims like verifyWithKeys does.
func decodeClaims(t *testing.T, s string) map[string]any {
	d := json.NewDecoder(strings.NewReader(s))
	d.UseNumber()
	var claims map[string]any
	require.NoError(t, d.Decode(&claims))
	return claims
}

func TestMatchesGlob(t *testing.T) {
	for _, tc := range []struct {
		pattern string
		s       string
		want    bool
	}{
		{"refs/heads/main", "refs/heads/main", true},
		{"refs/heads/main", "refs/heads/main2", false},
		{"refs/heads/main", "refs/heads/mai", false},
		{"", "", true},
		{"", "a", false},
		{"*", "", true},
		{"*", "anything/at/all", true},
		{"refs/heads/*", "refs/heads/main", true},
		{"refs/heads/*", "refs/heads/feature/nested", true},
		{"refs/heads/*", "refs/tags/v1", false},
		{"*/main", "refs/heads/main", true},
		{"*/main", "refs/heads/main2", false},
		{"refs/*/main", "refs/heads/main", true},
		{"refs/*/main", "refs/main", false},
		{"a*a", "a", false},
		{"a*a", "aa", true},
		{"a*b*c", "abc", true},
		{"a*b*c", "aXbYbZc", true},
		{"a*b*c", "acb", false},
		{"a**b", "ab", true},
		{"*b*b*", "abab", true},
		{"*b*b*", "ab", false},
		{"repo:octo-org/*:ref:refs/heads/main", "repo:octo-org/octo-repo:ref:refs/heads/main", true},
		{"repo:octo-org/*:ref:refs/heads/main", "repo:octo-org/octo-repo:ref:refs/heads/dev", false},
		// Only "*" is special.
		{"release-?", "release-1", false},
		{"release-?", "release-?", true},
		{"[ab]", "a", false},
		{"[ab]", "[ab]", true},
		{`\*`, "x", false},
	} {
		require.Equal(t, tc.want, matchesGlob(tc.pattern, tc.s), "matchesGlob(%q, %q)", tc.pattern, tc.s)
	}
}

func TestExchangeToken_ChecksConditions(t *testing.T) {
	svc, env := setup(t)
	adminCtx, groupID := authenticatedAdmin(t, env, "org1.invalid")
	_, err := svc.CreateTrustRule(adminCtx, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.NoError(t, err)
	exchange := func(ref string) error {
		claims := validTokenClaims()
		claims["repository_owner_id"] = "12345"
		claims["ref"] = ref
		_, err := svc.ExchangeToken(context.Background(), &opb.ExchangeTokenRequest{
			OidcToken: signToken(t, jwt.SigningMethodES256, issuerKey, claims),
			GroupId:   groupID,
		})
		return err
	}

	require.NoError(t, exchange("refs/heads/main"))

	// A verified token that doesn't satisfy them is rejected like any other.
	err = exchange("refs/heads/dev")
	require.Equal(t, errTokenNotAccepted.Error(), err.Error())
}

func TestGrantedCapabilities(t *testing.T) {
	rule := func(caps ...cappb.Capability) *opb.TrustRule {
		return &opb.TrustRule{Capabilities: caps}
	}
	for _, tc := range []struct {
		name  string
		rules []*opb.TrustRule
		want  []cappb.Capability
	}{
		{name: "no rules"},
		{name: "rule without capabilities", rules: []*opb.TrustRule{rule()}},
		{
			name:  "one rule",
			rules: []*opb.TrustRule{rule(cappb.Capability_CAS_WRITE, cappb.Capability_CACHE_WRITE)},
			want:  []cappb.Capability{cappb.Capability_CACHE_WRITE, cappb.Capability_CAS_WRITE},
		},
		{
			name: "union of rules",
			rules: []*opb.TrustRule{
				rule(cappb.Capability_SEND_NOTIFICATION),
				rule(cappb.Capability_CACHE_WRITE, cappb.Capability_SEND_NOTIFICATION),
				rule(cappb.Capability_CAS_WRITE),
			},
			want: []cappb.Capability{cappb.Capability_CAS_WRITE, cappb.Capability_CACHE_WRITE, cappb.Capability_SEND_NOTIFICATION},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := grantedCapabilities(tc.rules)
			require.ElementsMatch(t, tc.want, got)
			require.True(t, slices.IsSorted(got), "got %v", got)
		})
	}
}

func TestExchangeToken_MintsCredential(t *testing.T) {
	svc, env := setup(t)
	adminCtx, groupID := authenticatedAdmin(t, env, "org1.invalid")
	// Two rules that the token matches, with different capabilities.
	mainBranch := mainBranchRule()
	notifications := mainBranchRule()
	notifications.Label = "Notifications"
	notifications.Capabilities = []cappb.Capability{cappb.Capability_SEND_NOTIFICATION}
	for _, r := range []*opb.TrustRule{mainBranch, notifications} {
		_, err := svc.CreateTrustRule(adminCtx, &opb.CreateTrustRuleRequest{TrustRule: r})
		require.NoError(t, err)
	}
	tokenClaims := validTokenClaims()
	tokenClaims["repository_owner_id"] = "12345"
	tokenClaims["ref"] = "refs/heads/main"

	rsp, err := svc.ExchangeToken(context.Background(), &opb.ExchangeTokenRequest{
		OidcToken: signToken(t, jwt.SigningMethodES256, issuerKey, tokenClaims),
		GroupId:   groupID,
	})
	require.NoError(t, err)
	wantCaps := []cappb.Capability{cappb.Capability_CACHE_WRITE, cappb.Capability_SEND_NOTIFICATION}
	require.Equal(t, wantCaps, rsp.GetCapabilities())
	// Without a TTL in the request, the credential lasts for the default.
	wantExpiration := env.GetClock().Now().Add(defaultCredentialTTL)
	require.Equal(t, wantExpiration.Unix(), rsp.GetExpirationTimestamp().AsTime().Unix())

	// The credential authenticates as the group, with the granted
	// capabilities.
	parser, err := claims.NewClaimsParser(claims.DefaultKeyProvider)
	require.NoError(t, err)
	c, err := parser.Parse(context.Background(), rsp.GetCredential())
	require.NoError(t, err)
	require.Equal(t, groupID, c.GetGroupID())
	require.Equal(t, []string{groupID}, c.GetAllowedGroups())
	require.ElementsMatch(t, wantCaps, c.GetCapabilities())
	require.Equal(t, wantExpiration.Unix(), c.ExpiresAt)
}

func TestExchangeToken_TTL(t *testing.T) {
	svc, env := setup(t)
	adminCtx, groupID := authenticatedAdmin(t, env, "org1.invalid")
	_, err := svc.CreateTrustRule(adminCtx, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.NoError(t, err)
	tokenClaims := validTokenClaims()
	tokenClaims["repository_owner_id"] = "12345"
	tokenClaims["ref"] = "refs/heads/main"
	exchange := func(ttl *durationpb.Duration) (*opb.ExchangeTokenResponse, error) {
		return svc.ExchangeToken(context.Background(), &opb.ExchangeTokenRequest{
			OidcToken: signToken(t, jwt.SigningMethodES256, issuerKey, tokenClaims),
			GroupId:   groupID,
			Ttl:       ttl,
		})
	}

	for _, ttl := range []time.Duration{10 * time.Minute, maxCredentialTTL} {
		rsp, err := exchange(durationpb.New(ttl))
		require.NoError(t, err)
		require.Equal(t, env.GetClock().Now().Add(ttl).Unix(), rsp.GetExpirationTimestamp().AsTime().Unix())
	}

	for _, ttl := range []*durationpb.Duration{
		durationpb.New(0),
		durationpb.New(-time.Minute),
		// Seconds and nanos with different signs.
		{Seconds: 1, Nanos: -1},
		durationpb.New(maxCredentialTTL + time.Second),
	} {
		_, err := exchange(ttl)
		require.True(t, status.IsInvalidArgumentError(err), "ttl %v: got %v", ttl, err)
	}
}
