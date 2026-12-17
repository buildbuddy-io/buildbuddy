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
	"strings"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/enterprise_testauth"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/enterprise_testenv"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oidcissuers"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/go-jose/go-jose/v4"
	"github.com/golang-jwt/jwt/v4"
	"github.com/google/go-cmp/cmp"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"

	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	opb "github.com/buildbuddy-io/buildbuddy/proto/oidc"
	gstatus "google.golang.org/grpc/status"
)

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
	env.SetClock(clockwork.NewFakeClock())
	enterprise_testauth.Configure(t, env)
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

// newFakeIssuerClient returns an HTTP client that sends every request to a
// local server, which acts as an OIDC issuer at any URL: it serves a discovery
// document whose issuer matches the requested URL, and a valid key set at
// most other paths.
func newFakeIssuerClient(t *testing.T) *http.Client {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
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
		default:
			json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{
				{Key: &key.PublicKey, KeyID: "key1", Algorithm: "ES256", Use: "sig"},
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
			issuer:     oidc_trust.GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_owner_id", "12345"), in("ref", "refs/heads/main")},
		},
		{
			name:       "GitHub: repository ID and ref glob",
			issuer:     oidc_trust.GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_id", "74"), matches("ref", "refs/tags/v*", "refs/pull/*")},
		},
		{
			name:       "GitHub: names alongside an ID",
			issuer:     oidc_trust.GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_owner_id", "12345"), in("repository", "octo-org/octo-repo"), in("ref", "refs/heads/main")},
		},
		{
			name:       "GitHub: only names",
			issuer:     oidc_trust.GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_owner", "octo-org"), in("repository", "octo-org/octo-repo"), in("ref", "refs/heads/main")},
			wantErr:    "need an IN condition on repository_owner_id",
		},
		{
			name:       "GitHub: only a ref",
			issuer:     oidc_trust.GitHubActionsIssuer,
			conditions: []*opb.Condition{in("ref", "refs/heads/main")},
			wantErr:    "need an IN condition on repository_owner_id",
		},
		{
			name:       "GitHub: owner in NOT_IN",
			issuer:     oidc_trust.GitHubActionsIssuer,
			conditions: []*opb.Condition{notIn("repository_owner_id", "12345"), in("ref", "refs/heads/main")},
			wantErr:    "need an IN condition",
		},
		{
			name:       "GitHub: nested claim with a scope claim's name",
			issuer:     oidc_trust.GitHubActionsIssuer,
			conditions: []*opb.Condition{{Claim: []string{"other", "repository_id"}, Operator: opb.ConditionOperator_IN, Values: []string{"74"}}},
			wantErr:    "need an IN condition",
		},
		{
			name:       "GitHub: short branch name",
			issuer:     oidc_trust.GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_id", "74"), in("ref", "main")},
			wantErr:    `got "main"`,
		},
		{
			name:       "GitHub: short tag name in NOT_IN",
			issuer:     oidc_trust.GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_id", "74"), notIn("ref", "refs/heads/dev", "tag-v1")},
			wantErr:    `got "tag-v1"`,
		},
		{
			name:       "GitHub: ref glob without a prefix",
			issuer:     oidc_trust.GitHubActionsIssuer,
			conditions: []*opb.Condition{in("repository_id", "74"), matches("ref", "*")},
			wantErr:    `got "*"`,
		},

		// GitLab
		{
			name:       "GitLab: project ID, short ref and ref type",
			issuer:     oidc_trust.GitLabIssuer,
			conditions: []*opb.Condition{in("project_id", "42"), in("ref", "main"), in("ref_type", "branch")},
		},
		{
			name:       "GitLab: namespace ID and ref_path",
			issuer:     oidc_trust.GitLabIssuer,
			conditions: []*opb.Condition{in("namespace_id", "7"), in("ref_path", "refs/heads/main", "refs/tags/v1")},
		},
		{
			name:       "GitLab: only paths",
			issuer:     oidc_trust.GitLabIssuer,
			conditions: []*opb.Condition{in("namespace_path", "my-group"), in("project_path", "my-group/my-project")},
			wantErr:    "need an IN condition on namespace_id",
		},
		{
			name:       "GitLab: only a ref_path",
			issuer:     oidc_trust.GitLabIssuer,
			conditions: []*opb.Condition{in("ref_path", "refs/heads/main")},
			wantErr:    "need an IN condition on namespace_id",
		},
		{
			name:       "GitLab: full ref in ref",
			issuer:     oidc_trust.GitLabIssuer,
			conditions: []*opb.Condition{in("project_id", "42"), in("ref", "refs/heads/main"), in("ref_type", "branch")},
			wantErr:    `got "refs/heads/main"`,
		},
		{
			name:       "GitLab: short name in ref_path",
			issuer:     oidc_trust.GitLabIssuer,
			conditions: []*opb.Condition{in("project_id", "42"), in("ref_path", "main")},
			wantErr:    `got "main"`,
		},
		{
			name:       "GitLab: pull ref in ref_path",
			issuer:     oidc_trust.GitLabIssuer,
			conditions: []*opb.Condition{in("project_id", "42"), in("ref_path", "refs/pull/1")},
			wantErr:    `got "refs/pull/1"`,
		},
		{
			name:       "GitLab: ref without ref_type",
			issuer:     oidc_trust.GitLabIssuer,
			conditions: []*opb.Condition{in("project_id", "42"), in("ref", "main")},
			wantErr:    "also need one on ref_type",
		},

		// Buildkite
		{
			name:       "Buildkite: organization ID and branch",
			issuer:     oidc_trust.BuildkiteIssuer,
			conditions: []*opb.Condition{in("organization_id", "org-uuid"), in("build_branch", "main")},
		},
		{
			name:       "Buildkite: only a branch",
			issuer:     oidc_trust.BuildkiteIssuer,
			conditions: []*opb.Condition{in("build_branch", "main")},
			wantErr:    "need an IN condition on organization_id, pipeline_id",
		},
		{
			name:       "Buildkite: full ref in build_branch",
			issuer:     oidc_trust.BuildkiteIssuer,
			conditions: []*opb.Condition{in("pipeline_id", "pipeline-uuid"), in("build_branch", "refs/heads/main")},
			wantErr:    `got "refs/heads/main"`,
		},

		// Google
		{
			name:       "Google: service account ID",
			issuer:     oidc_trust.GoogleIssuer,
			conditions: []*opb.Condition{in("sub", "113475438248934895348")},
		},
		{
			name:       "Google: only an instance name",
			issuer:     oidc_trust.GoogleIssuer,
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
// verifyToken accepts.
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

func TestParseToken(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	issuer, claims, err := parseToken(signToken(t, jwt.SigningMethodES256, key, validTokenClaims()))
	require.NoError(t, err)
	require.Equal(t, GitHubActionsIssuer, issuer)
	require.Equal(t, "repo:octo-org/octo-repo:ref:refs/heads/main", claims["sub"])
	require.Equal(t, "74", claims["repository_id"])
	require.Equal(t, json.Number("12345678901234567890"), claims["large_id"])

	noIssuer := validTokenClaims()
	delete(noIssuer, "iss")
	_, _, err = parseToken(signToken(t, jwt.SigningMethodES256, key, noIssuer))
	require.True(t, status.IsUnauthenticatedError(err), "got %v", err)

	nonStringIssuer := validTokenClaims()
	nonStringIssuer["iss"] = 123
	_, _, err = parseToken(signToken(t, jwt.SigningMethodES256, key, nonStringIssuer))
	require.True(t, status.IsUnauthenticatedError(err), "got %v", err)

	// Symmetric algorithms aren't accepted.
	_, _, err = parseToken(signToken(t, jwt.SigningMethodHS256, []byte("secret"), validTokenClaims()))
	require.True(t, status.IsUnauthenticatedError(err), "got %v", err)

	_, _, err = parseToken("not a token")
	require.True(t, status.IsUnauthenticatedError(err), "got %v", err)
}

func TestFindMatchingRules_CachesRules(t *testing.T) {
	svc, env := setup(t)
	clock := env.GetClock().(*clockwork.FakeClock)
	ctx, groupID := authenticatedAdmin(t, env, "org1.invalid")
	// other is another app instance, so its writes don't reach svc's cache.
	other := newService(t, env)

	// A group without rules is cached too.
	require.Empty(t, matchingRuleIDs(t, svc, groupID, GitHubActionsIssuer))
	rsp, err := other.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.NoError(t, err)
	id := rsp.GetTrustRule().GetTrustRuleId()
	require.Empty(t, matchingRuleIDs(t, svc, groupID, GitHubActionsIssuer))

	clock.Advance(ruleCacheTTL)
	require.Equal(t, []string{id}, matchingRuleIDs(t, svc, groupID, GitHubActionsIssuer))
	require.Empty(t, matchingRuleIDs(t, svc, groupID, "https://other-issuer.example.com"))

	_, err = other.DeleteTrustRule(ctx, &opb.DeleteTrustRuleRequest{TrustRuleId: id})
	require.NoError(t, err)
	require.Equal(t, []string{id}, matchingRuleIDs(t, svc, groupID, GitHubActionsIssuer))

	clock.Advance(ruleCacheTTL)
	require.Empty(t, matchingRuleIDs(t, svc, groupID, GitHubActionsIssuer))
}

// matchingRuleIDs returns the IDs of the group's rules that match a token
// from issuerURL.
func matchingRuleIDs(t *testing.T, svc *Service, groupID, issuerURL string) []string {
	rules, err := svc.findMatchingRules(context.Background(), groupID, issuerURL, nil /*=claims*/)
	require.NoError(t, err)
	var ids []string
	for _, r := range rules {
		ids = append(ids, r.GetTrustRuleId())
	}
	return ids
}

func TestFindMatchingRules_WritesInvalidateCache(t *testing.T) {
	svc, env := setup(t)
	ctx, groupID := authenticatedAdmin(t, env, "org1.invalid")
	require.Empty(t, matchingRuleIDs(t, svc, groupID, GitHubActionsIssuer))

	rsp, err := svc.CreateTrustRule(ctx, &opb.CreateTrustRuleRequest{TrustRule: mainBranchRule()})
	require.NoError(t, err)
	rule := rsp.GetTrustRule()
	require.Equal(t, []string{rule.GetTrustRuleId()}, matchingRuleIDs(t, svc, groupID, GitHubActionsIssuer))

	rule.Label = "Renamed"
	_, err = svc.UpdateTrustRule(ctx, &opb.UpdateTrustRuleRequest{TrustRule: rule})
	require.NoError(t, err)
	rules, err := svc.findMatchingRules(ctx, groupID, GitHubActionsIssuer, nil /*=claims*/)
	require.NoError(t, err)
	require.Len(t, rules, 1)
	require.Equal(t, "Renamed", rules[0].GetLabel())

	_, err = svc.DeleteTrustRule(ctx, &opb.DeleteTrustRuleRequest{TrustRuleId: rule.GetTrustRuleId()})
	require.NoError(t, err)
	require.Empty(t, matchingRuleIDs(t, svc, groupID, GitHubActionsIssuer))
}
