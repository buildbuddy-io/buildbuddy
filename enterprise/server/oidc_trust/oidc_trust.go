// Package oidc_trust decides which OIDC tokens from external issuers (such as
// GitHub Actions) BuildBuddy accepts. It manages each group's OIDC trust
// rules, which let matching tokens be exchanged for short-lived BuildBuddy
// credentials.
package oidc_trust

import (
	"bytes"
	"context"
	"encoding/json"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oidcissuers"
	"github.com/buildbuddy-io/buildbuddy/server/endpoint_urls/build_buddy_url"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/capabilities"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/db"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/third_party/singleflight"
	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/go-jose/go-jose/v4"
	"github.com/golang-jwt/jwt/v4"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	opb "github.com/buildbuddy-io/buildbuddy/proto/oidc"
)

// Common OIDC issuers.
const (
	// GitHubActionsIssuer issues the tokens GitHub Actions gives to workflow
	// runs.
	GitHubActionsIssuer = "https://token.actions.githubusercontent.com"
	// GitLabIssuer issues the tokens gitlab.com gives to CI jobs.
	GitLabIssuer = "https://gitlab.com"
	// BuildkiteIssuer issues the tokens Buildkite gives to jobs.
	BuildkiteIssuer = "https://agent.buildkite.com"
	// GoogleIssuer issues the tokens Google Cloud gives to service accounts.
	GoogleIssuer = "https://accounts.google.com"
)

var enabled = flag.Bool("auth.oidc_federation.enabled", false, "If true, enables OIDC trust, which let OIDC tokens from external issuers be exchanged for short-lived BuildBuddy credentials.")

// errTokenNotAccepted is a generic error that is returned when a token is not accepted.
// We don't include specific details, because it could leak information about the group's trust rules.
var errTokenNotAccepted = status.UnauthenticatedError("the OIDC token was not accepted")

const (
	// How long each app instance caches a group's trust rules for token
	// exchanges. If a group updates their trust rules, the cached rules are removed
	// from the instance that handled the request, but cached rules on other instances
	// can be used until this TTL expires.
	ruleCacheTTL = 5 * time.Minute

	// The max number of groups whose trust rules are cached by each app instance.
	maxCachedRuleGroups = 10_000

	// How long credentials from token exchanges last, if the request doesn't
	// set a TTL. It's short because credentials can't be revoked: clients are
	// expected to exchange again before their credential expires.
	defaultCredentialTTL = 15 * time.Minute

	// The longest a credential from a token exchange can last. Credentials
	// can't be revoked, so this bounds how long one stays usable after its
	// trust rule is deleted or it leaks. It matches the default of
	// auth.jwt_duration.
	maxCredentialTTL = 6 * time.Hour
)

type Service struct {
	env     environment.Env
	issuers *oidcissuers.Cache

	// rules caches each group's trust rules, keyed by group ID. Cached rules
	// are shared, so callers must not modify them.
	rules     lru.LRU[[]*opb.TrustRule]
	ruleLoads singleflight.Group[string, []*opb.TrustRule]
}

func New(env environment.Env, issuers *oidcissuers.Cache) (*Service, error) {
	rules, err := lru.New(&lru.Config[[]*opb.TrustRule]{
		Name:       "oidc_trust_rules",
		MaxSize:    maxCachedRuleGroups,
		SizeFn:     func([]*opb.TrustRule) int64 { return 1 },
		TTL:        ruleCacheTTL,
		Clock:      env.GetClock(),
		ThreadSafe: true,
	})
	if err != nil {
		return nil, err
	}
	return &Service{env: env, issuers: issuers, rules: rules}, nil
}

func Register(env *real_environment.RealEnv) error {
	if !*enabled {
		return nil
	}
	issuers, err := oidcissuers.New(env.GetClock(), oidcissuers.Options{Name: "oidc_trust"})
	if err != nil {
		return err
	}
	s, err := New(env, issuers)
	if err != nil {
		return err
	}
	env.SetOIDCTrustService(s)
	return nil
}

func (s *Service) ListTrustRules(ctx context.Context, req *opb.ListTrustRulesRequest) (*opb.ListTrustRulesResponse, error) {
	u, err := s.checkAccess(ctx)
	if err != nil {
		return nil, err
	}
	rq := s.env.GetDBHandle().NewQuery(ctx, "oidc_trust_rules_list").Raw(
		`SELECT * FROM "OIDCTrustRules" WHERE group_id = ? ORDER BY label`, u.GetGroupID())
	rows, err := db.ScanAll(rq, &tables.OIDCTrustRule{})
	if err != nil {
		return nil, err
	}
	rsp := &opb.ListTrustRulesResponse{}
	for _, r := range rows {
		rule, err := toProto(r)
		if err != nil {
			return nil, err
		}
		rsp.TrustRules = append(rsp.TrustRules, rule)
	}
	return rsp, nil
}

// checkAccess returns the authenticated user if they are an admin of their
// selected group. Rules are always read and written in that group (from
// u.GetGroupID()), which the authenticator only sets to a group the caller can
// access.
func (s *Service) checkAccess(ctx context.Context) (interfaces.UserInfo, error) {
	u, err := s.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}
	if err := authutil.AuthorizeOrgAdmin(u, u.GetGroupID()); err != nil {
		return nil, err
	}
	return u, nil
}

func toProto(r *tables.OIDCTrustRule) (*opb.TrustRule, error) {
	conditions, err := unmarshalConditions(r.Conditions)
	if err != nil {
		return nil, err
	}
	// FromInt returns capabilities in random order; sort them so responses
	// are stable.
	caps := capabilities.FromInt(r.Capabilities)
	slices.Sort(caps)
	return &opb.TrustRule{
		TrustRuleId:  r.TrustRuleID,
		Label:        r.Label,
		IssuerUrl:    r.IssuerURL,
		JwksUrl:      r.JWKSURL,
		Conditions:   conditions,
		Capabilities: caps,
	}, nil
}

func unmarshalConditions(s string) ([]*opb.Condition, error) {
	if s == "" {
		return nil, nil
	}
	var raw []json.RawMessage
	if err := json.Unmarshal([]byte(s), &raw); err != nil {
		return nil, status.InternalErrorf("unmarshal conditions: %s", err)
	}
	conditions := make([]*opb.Condition, 0, len(raw))
	for _, r := range raw {
		c := &opb.Condition{}
		if err := protojson.Unmarshal(r, c); err != nil {
			return nil, status.InternalErrorf("unmarshal condition: %s", err)
		}
		conditions = append(conditions, c)
	}
	return conditions, nil
}

func (s *Service) CreateTrustRule(ctx context.Context, req *opb.CreateTrustRuleRequest) (*opb.CreateTrustRuleResponse, error) {
	u, err := s.checkAccess(ctx)
	if err != nil {
		return nil, err
	}
	rule := req.GetTrustRule()
	if err := s.validateTrustRule(ctx, rule); err != nil {
		return nil, err
	}
	conditions, err := marshalConditions(rule.GetConditions())
	if err != nil {
		return nil, err
	}
	id, err := tables.PrimaryKeyForTable("OIDCTrustRules")
	if err != nil {
		return nil, err
	}
	row := &tables.OIDCTrustRule{
		TrustRuleID:     id,
		Label:           rule.GetLabel(),
		GroupID:         u.GetGroupID(),
		IssuerURL:       rule.GetIssuerUrl(),
		JWKSURL:         rule.GetJwksUrl(),
		Conditions:      conditions,
		Capabilities:    capabilities.ToInt(rule.GetCapabilities()),
		CreatedByUserID: u.GetUserID(),
	}
	if err := s.env.GetDBHandle().NewQuery(ctx, "oidc_trust_rules_create").Create(row); err != nil {
		return nil, err
	}
	s.invalidateRules(row.GroupID)
	created, err := toProto(row)
	if err != nil {
		return nil, err
	}
	return &opb.CreateTrustRuleResponse{TrustRule: created}, nil
}

// validateTrustRule checks that a rule is safe to store, and normalizes its
// fields in place.
func (s *Service) validateTrustRule(ctx context.Context, rule *opb.TrustRule) error {
	if rule == nil {
		return status.InvalidArgumentError("trust_rule is required")
	}
	issuerURL, err := normalizeIssuerURL(rule.GetIssuerUrl())
	if err != nil {
		return err
	}
	rule.IssuerUrl = issuerURL
	jwksURL, err := normalizeJWKSURL(rule.GetJwksUrl())
	if err != nil {
		return err
	}
	rule.JwksUrl = jwksURL
	if err := validateConditions(rule.GetConditions()); err != nil {
		return err
	}
	if err := validateCapabilities(rule.GetCapabilities()); err != nil {
		return err
	}
	if err := validateSharedIssuerConditions(rule.GetIssuerUrl(), rule.GetConditions()); err != nil {
		return err
	}

	// Contacting the issuer is the slowest check, so it runs last.
	return s.issuers.CheckIssuer(ctx, rule.GetIssuerUrl(), rule.GetJwksUrl())
}

// normalizeIssuerURL checks that an issuer URL has the form OIDC requires:
// HTTPS, with a host, and no query, fragment or user info. Tokens are matched
// on an exact comparison with their iss claim, so it only trims whitespace and
// lowercases the scheme and host. Everything else, including any trailing
// slash, is kept as given, since some issuers include one in iss.
func normalizeIssuerURL(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", status.InvalidArgumentError("issuer_url is required")
	}
	u, err := parseHTTPSURL("issuer_url", raw)
	if err != nil {
		return "", err
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(raw, "#") {
		return "", status.InvalidArgumentErrorf("issuer_url %q must not include a query or a fragment", raw)
	}
	return u.String(), nil
}

// parseHTTPSURL parses a URL that BuildBuddy will fetch, checking that it uses
// HTTPS, has a host, and has no user info, and lowercases its host. field
// names the URL in errors.
func parseHTTPSURL(field, raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, status.InvalidArgumentErrorf("invalid %s %q: %s", field, raw, err)
	}
	if u.Scheme != "https" {
		return nil, status.InvalidArgumentErrorf("%s %q must use https", field, raw)
	}
	if u.Host == "" {
		return nil, status.InvalidArgumentErrorf("%s %q must include a host", field, raw)
	}
	if u.User != nil {
		return nil, status.InvalidArgumentErrorf("%s %q must not include user info", field, raw)
	}
	u.Host = strings.ToLower(u.Host)
	return u, nil
}

// normalizeJWKSURL checks that a JWKS URL, if set, is an HTTPS URL with a host
// and no user info, and trims whitespace and lowercases its host. Unlike an
// issuer URL, it may have a query, since it is only fetched and never compared
// to a token.
func normalizeJWKSURL(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", nil
	}
	u, err := parseHTTPSURL("jwks_url", raw)
	if err != nil {
		return "", err
	}
	return u.String(), nil
}

func validateConditions(conditions []*opb.Condition) error {
	// Require at least one condition, so that a rule never accepts every token
	// from its issuer.
	if len(conditions) == 0 {
		return status.InvalidArgumentError("at least one condition is required")
	}
	for i, c := range conditions {
		if len(c.GetClaim()) == 0 || slices.Contains(c.GetClaim(), "") {
			return status.InvalidArgumentErrorf("condition %d: claim must be a non-empty path with no empty keys", i)
		}
		switch c.GetOperator() {
		case opb.ConditionOperator_IN, opb.ConditionOperator_NOT_IN, opb.ConditionOperator_MATCHES_ANY:
		default:
			return status.InvalidArgumentErrorf("condition %d: unknown operator %d", i, c.GetOperator())
		}
		if len(c.GetValues()) == 0 {
			return status.InvalidArgumentErrorf("condition %d: at least one value is required", i)
		}
	}
	return nil
}

// validateCapabilities rejects values that aren't known capabilities.
// Capabilities are stored as a bitmask, so an unknown value like -1 or 255
// would set the bits of every capability.
func validateCapabilities(caps []cappb.Capability) error {
	for _, c := range caps {
		if _, ok := cappb.Capability_name[int32(c)]; !ok || c == cappb.Capability_UNKNOWN_CAPABILITY {
			return status.InvalidArgumentErrorf("unknown capability %d", c)
		}
	}
	return nil
}

// sharedIssuer is an issuer that all of a platform's customers share: their
// issuer URL has nothing specific to a customer, unlike issuers such as
// CircleCI's (https://oidc.circleci.com/org/<org-id>). So a rule's issuer URL
// alone doesn't keep it from accepting other customers' tokens, and rules on
// these issuers need extra checks on their conditions.
type sharedIssuer struct {
	// name is the platform's name.
	name string
	// requiredClaims are claims that trust rules must have an IN condition on at least
	// one of. Otherwise a rule such as "ref is
	// refs/heads/main" would accept main-branch runs from every repo.
	// They are IDs, not names: a name is freed when its org or repo is renamed
	// or deleted, and whoever registers it next would match the rule.
	requiredClaims []string
	// fullRefPrefixes are how the platform prefixes full Git refs.
	// For example, GitHub Actions represents refs as "refs/heads/main" and
	// "refs/tags/v1.0.0", while GitLab represents them as "main" and "v1.0.0".
	// These ensure that users don't accidentally specify ref names in the wrong format.
	fullRefPrefixes map[string][]string
	// shortRefClaims are claims that represent short branch or tag names: their values must not
	// start with "refs/".
	shortRefClaims []string
	// requiredWith lists claims that a rule can only have a condition on if
	// it also has a condition on another claim.
	requiredWith []requiredClaim
}

type requiredClaim struct {
	// If a rule has a condition on claim, it also needs one on required.
	claim, required string
	// hint is added to the error.
	hint string
}

var sharedIssuers = map[string]*sharedIssuer{
	GitHubActionsIssuer: {
		name:           "GitHub Actions",
		requiredClaims: []string{"repository_owner_id", "repository_id"},
		fullRefPrefixes: map[string][]string{
			"ref": {"refs/heads/", "refs/tags/", "refs/pull/"},
		},
	},
	GitLabIssuer: {
		name:           "GitLab",
		requiredClaims: []string{"namespace_id", "project_id"},
		fullRefPrefixes: map[string][]string{
			"ref_path": {"refs/heads/", "refs/tags/"},
		},
		shortRefClaims: []string{"ref"},
		// A branch and a tag can have the same name.
		requiredWith: []requiredClaim{
			{claim: "ref", required: "ref_type", hint: "or use ref_path, which includes it"},
		},
	},
	BuildkiteIssuer: {
		name:           "Buildkite",
		requiredClaims: []string{"organization_id", "pipeline_id"},
		shortRefClaims: []string{"build_branch"},
	},
	GoogleIssuer: {
		name: "Google",
		// sub is a service account's unique ID. Other claims, such as an
		// instance name, can be the same in multiple accounts.
		requiredClaims: []string{"sub"},
	},
}

// validateSharedIssuerConditions checks a rule's conditions against the checks
// for its issuer, for a set of common shared issuers.
func validateSharedIssuerConditions(issuerURL string, conditions []*opb.Condition) error {
	issuer, ok := sharedIssuers[issuerURL]
	if !ok {
		return nil
	}
	// Only top-level claims are checked: these issuers don't nest the claims.
	claims := map[string]bool{}
	scoped := false
	for i, c := range conditions {
		if len(c.GetClaim()) != 1 {
			continue
		}
		claim := c.GetClaim()[0]
		claims[claim] = true
		if slices.Contains(issuer.requiredClaims, claim) && c.GetOperator() == opb.ConditionOperator_IN {
			scoped = true
		}
		for _, v := range c.GetValues() {
			if prefixes, ok := issuer.fullRefPrefixes[claim]; ok && !hasAnyPrefix(v, prefixes) {
				return status.InvalidArgumentErrorf("condition %d: %s %s values are full refs, which start with %s; got %q", i, issuer.name, claim, strings.Join(prefixes, " or "), v)
			}
			if slices.Contains(issuer.shortRefClaims, claim) && strings.HasPrefix(v, "refs/") {
				return status.InvalidArgumentErrorf("condition %d: %s %s values are short names, without \"refs/\"; got %q", i, issuer.name, claim, v)
			}
		}
	}
	if !scoped {
		return status.InvalidArgumentErrorf("rules for %s tokens need an IN condition on %s, so that they only accept your own tokens", issuer.name, strings.Join(issuer.requiredClaims, ", "))
	}
	for _, r := range issuer.requiredWith {
		if claims[r.claim] && !claims[r.required] {
			return status.InvalidArgumentErrorf("rules for %s tokens with a condition on %s also need one on %s (%s)", issuer.name, r.claim, r.required, r.hint)
		}
	}
	return nil
}

func hasAnyPrefix(s string, prefixes []string) bool {
	return slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(s, p) })
}

// marshalConditions encodes conditions as a JSON list of oidc.Condition protos.
func marshalConditions(conditions []*opb.Condition) (string, error) {
	raw := make([]json.RawMessage, 0, len(conditions))
	for _, c := range conditions {
		b, err := protojson.Marshal(c)
		if err != nil {
			return "", status.InternalErrorf("marshal condition: %s", err)
		}
		raw = append(raw, b)
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return "", status.InternalErrorf("marshal conditions: %s", err)
	}
	return string(b), nil
}

func (s *Service) UpdateTrustRule(ctx context.Context, req *opb.UpdateTrustRuleRequest) (*opb.UpdateTrustRuleResponse, error) {
	u, err := s.checkAccess(ctx)
	if err != nil {
		return nil, err
	}
	rule := req.GetTrustRule()
	if rule.GetTrustRuleId() == "" {
		return nil, status.InvalidArgumentError("trust_rule_id is required")
	}
	if err := s.validateTrustRule(ctx, rule); err != nil {
		return nil, err
	}
	conditions, err := marshalConditions(rule.GetConditions())
	if err != nil {
		return nil, err
	}
	row := &tables.OIDCTrustRule{
		TrustRuleID:  rule.GetTrustRuleId(),
		Label:        rule.GetLabel(),
		GroupID:      u.GetGroupID(),
		IssuerURL:    rule.GetIssuerUrl(),
		JWKSURL:      rule.GetJwksUrl(),
		Conditions:   conditions,
		Capabilities: capabilities.ToInt(rule.GetCapabilities()),
	}
	q := `UPDATE "OIDCTrustRules"
		SET label = ?, issuer_url = ?, jwks_url = ?, conditions = ?, capabilities = ?, updated_at_usec = ?
		WHERE group_id = ? AND trust_rule_id = ?`
	res := s.env.GetDBHandle().NewQuery(ctx, "oidc_trust_rules_update").Raw(q,
		row.Label, row.IssuerURL, row.JWKSURL, row.Conditions, row.Capabilities,
		s.env.GetClock().Now().UnixMicro(), row.GroupID, row.TrustRuleID,
	).Exec()
	if res.Error != nil {
		return nil, res.Error
	}
	s.invalidateRules(row.GroupID)
	if res.RowsAffected == 0 {
		return nil, status.NotFoundErrorf("trust rule %q not found", rule.GetTrustRuleId())
	}
	updated, err := toProto(row)
	if err != nil {
		return nil, err
	}
	return &opb.UpdateTrustRuleResponse{TrustRule: updated}, nil
}

func (s *Service) DeleteTrustRule(ctx context.Context, req *opb.DeleteTrustRuleRequest) (*opb.DeleteTrustRuleResponse, error) {
	u, err := s.checkAccess(ctx)
	if err != nil {
		return nil, err
	}
	res := s.env.GetDBHandle().NewQuery(ctx, "oidc_trust_rules_delete").Raw(
		`DELETE FROM "OIDCTrustRules" WHERE group_id = ? AND trust_rule_id = ?`,
		u.GetGroupID(), req.GetTrustRuleId(),
	).Exec()
	if res.Error != nil {
		return nil, res.Error
	}
	s.invalidateRules(u.GetGroupID())
	if res.RowsAffected == 0 {
		return nil, status.NotFoundErrorf("trust rule %q not found", req.GetTrustRuleId())
	}
	return &opb.DeleteTrustRuleResponse{}, nil
}

// ExchangeToken exchanges an OIDC token from an external issuer for a
// short-lived BuildBuddy credential. The caller has no BuildBuddy credential,
// so the OIDC token is the only thing that authorizes the request.
func (s *Service) ExchangeToken(ctx context.Context, req *opb.ExchangeTokenRequest) (*opb.ExchangeTokenResponse, error) {
	if req.GetOidcToken() == "" {
		return nil, status.InvalidArgumentError("oidc_token is required")
	}
	if req.GetGroupId() == "" {
		return nil, status.InvalidArgumentError("group_id is required")
	}
	ttl, err := credentialTTL(req)
	if err != nil {
		return nil, err
	}
	// The token's issuer can't be trusted yet. It only picks which of the
	// group's rules to verify the token with, so that we only fetch keys from
	// issuers that the group trusts.
	issuerURL, err := unverifiedIssuer(req.GetOidcToken())
	if err != nil {
		return nil, err
	}
	// Errors up to here don't depend on the group's rules, so they can say
	// what's wrong with the token. After this, we should use the generic
	// errTokenNotAccepted error to avoid leaking information about the group's trust rules.
	if err := s.checkClaims(ctx, req.GetOidcToken(), issuerURL); err != nil {
		return nil, err
	}
	candidates, err := s.rulesForIssuer(ctx, req.GetGroupId(), issuerURL)
	if err != nil {
		return nil, err
	}
	if len(candidates) == 0 {
		return nil, errTokenNotAccepted
	}
	claims, verifiedRules, err := s.verifySignature(ctx, req.GetOidcToken(), issuerURL, candidates)
	if err != nil {
		log.CtxWarningf(ctx, "The signature on an OIDC token from %q was not accepted: %s", issuerURL, err)
		return nil, errTokenNotAccepted
	}
	matchedRules := matchingRules(claims, verifiedRules)
	if len(matchedRules) == 0 {
		return nil, errTokenNotAccepted
	}
	granted := grantedCapabilities(matchedRules)

	expiresAt := s.env.GetClock().Now().Add(ttl)
	credential, err := mintCredential(req.GetGroupId(), granted, expiresAt)
	if err != nil {
		return nil, err
	}
	return &opb.ExchangeTokenResponse{
		Credential:          credential,
		ExpirationTimestamp: timestamppb.New(expiresAt),
		Capabilities:        granted,
	}, nil
}

// credentialTTL returns how long the requested credential should last.
func credentialTTL(req *opb.ExchangeTokenRequest) (time.Duration, error) {
	if req.GetTtl() == nil {
		return defaultCredentialTTL, nil
	}
	if err := req.GetTtl().CheckValid(); err != nil {
		return 0, status.InvalidArgumentErrorf("invalid ttl: %s", err)
	}
	ttl := req.GetTtl().AsDuration()
	if ttl <= 0 {
		return 0, status.InvalidArgumentErrorf("ttl must be positive, got %s", ttl)
	}
	if ttl > maxCredentialTTL {
		return 0, status.InvalidArgumentErrorf("ttl must be at most %s, got %s", maxCredentialTTL, ttl)
	}
	return ttl, nil
}

// unverifiedIssuer returns a token's issuer, without verifying the token.
func unverifiedIssuer(token string) (string, error) {
	jws, err := jose.ParseSignedCompact(token, joseSigningAlgorithms)
	if err != nil {
		return "", status.UnauthenticatedErrorf("invalid OIDC token: %s", err)
	}
	var claims struct {
		Issuer any `json:"iss"`
	}
	if err := json.Unmarshal(jws.UnsafePayloadWithoutVerification(), &claims); err != nil {
		return "", status.UnauthenticatedErrorf("invalid OIDC token claims: %s", err)
	}
	issuer, ok := claims.Issuer.(string)
	if !ok || issuer == "" {
		return "", status.UnauthenticatedError("OIDC token has no issuer")
	}
	return issuer, nil
}

// joseSigningAlgorithms are oidcissuers.SigningAlgorithms, in the type go-jose
// takes.
var joseSigningAlgorithms = func() []jose.SignatureAlgorithm {
	algs := make([]jose.SignatureAlgorithm, 0, len(oidcissuers.SigningAlgorithms))
	for _, alg := range oidcissuers.SigningAlgorithms {
		algs = append(algs, jose.SignatureAlgorithm(alg))
	}
	return algs
}()

// rulesForIssuer returns the group's trust rules for issuerURL.
func (s *Service) rulesForIssuer(ctx context.Context, groupID, issuerURL string) ([]*opb.TrustRule, error) {
	rules, err := s.groupRules(ctx, groupID)
	if err != nil {
		return nil, err
	}
	var matches []*opb.TrustRule
	for _, rule := range rules {
		if rule.GetIssuerUrl() == issuerURL {
			matches = append(matches, rule)
		}
	}
	return matches, nil
}

// groupRules returns all of a group's trust rules. They are cached for
// ruleCacheTTL, including when the group has none.
func (s *Service) groupRules(ctx context.Context, groupID string) ([]*opb.TrustRule, error) {
	if rules, ok := s.rules.Get(groupID); ok {
		return rules, nil
	}
	rules, _, err := s.ruleLoads.Do(ctx, groupID, func(ctx context.Context) ([]*opb.TrustRule, error) {
		rules, err := s.loadGroupRules(ctx, groupID)
		if err != nil {
			return nil, err
		}
		// If the rules change during the load, this can cache the old ones,
		// which then expire with ruleCacheTTL like any other stale rules.
		s.rules.Add(groupID, rules)
		return rules, nil
	})
	return rules, err
}

func (s *Service) loadGroupRules(ctx context.Context, groupID string) ([]*opb.TrustRule, error) {
	// Read from a replica, like API key lookups: the rules are cached anyway,
	// so slightly stale rules are fine.
	opts := db.Opts().WithStaleReads()
	rq := s.env.GetDBHandle().NewQueryWithOpts(ctx, "oidc_trust_rules_list_for_exchange", opts).Raw(
		`SELECT * FROM "OIDCTrustRules" WHERE group_id = ? ORDER BY trust_rule_id`, groupID)
	rows, err := db.ScanAll(rq, &tables.OIDCTrustRule{})
	if err != nil {
		return nil, err
	}
	rules := make([]*opb.TrustRule, 0, len(rows))
	for _, r := range rows {
		rule, err := toProto(r)
		if err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	return rules, nil
}

// invalidateRules removes a group's cached rules after they change, so this
// app instance uses the new rules right away. Other app instances use the old
// rules until their cache expires.
//
// TODO: Also invalidate the rules on other app instances, using the
// best-effort env.GetServerNotificationService().
func (s *Service) invalidateRules(groupID string) {
	s.rules.Remove(groupID)
}

// verifySignature verifies the signature on a token from issuerURL. It returns the claims from the token.
//
// Rules for the same issuer can specify different JWKS URLs, so we verify the token
// against every JWKS URL, to return the list of matching rules.
func (s *Service) verifySignature(ctx context.Context, token, issuerURL string, rules []*opb.TrustRule) (map[string]any, []*opb.TrustRule, error) {
	if len(rules) == 0 {
		return nil, nil, status.UnauthenticatedError("no trust rules to verify the OIDC token with")
	}
	var claims map[string]any
	var verified []*opb.TrustRule
	// Errors by jwks_url
	errs := map[string]error{}
	for _, rule := range rules {
		jwksURL := rule.GetJwksUrl()
		err, tried := errs[jwksURL]
		if !tried {
			var c map[string]any
			c, err = s.verifyWithKeys(ctx, token, issuerURL, jwksURL)
			errs[jwksURL] = err
			if err == nil {
				// Every key set verifies the same claims.
				claims = c
			}
		}
		if err == nil {
			verified = append(verified, rule)
		}
	}
	if len(verified) > 0 {
		return claims, verified, nil
	}
	// The claims passed checkClaims, so each key set either couldn't be
	// fetched or rejected the signature. Keys that couldn't be fetched might
	// have verified the token, so the caller should retry.
	var err error
	for _, e := range errs {
		if status.IsUnavailableError(e) {
			return nil, nil, e
		}
		err = e
	}
	return nil, nil, err
}

// verifyWithKeys verifies a token with an issuer's keys, from jwksURL or, if
// it's empty, the issuer's discovery document. It returns the token's claims.
func (s *Service) verifyWithKeys(ctx context.Context, token, issuerURL, jwksURL string) (map[string]any, error) {
	issuer, err := s.issuers.Get(ctx, issuerURL, jwksURL)
	if err != nil {
		// The error can include the rule's jwks_url, which the caller
		// shouldn't learn.
		log.CtxWarningf(ctx, "Failed to get keys for OIDC issuer %q: %s", issuerURL, err)
		return nil, status.UnavailableError("could not fetch the OIDC issuer's keys")
	}
	idToken, err := issuer.Verifier(s.verifierConfig()).Verify(ctx, token)
	if err != nil {
		return nil, status.UnauthenticatedErrorf("invalid OIDC token: %s", err)
	}
	var raw json.RawMessage
	if err := idToken.Claims(&raw); err != nil {
		return nil, status.UnauthenticatedErrorf("invalid OIDC token claims: %s", err)
	}
	// Keep numbers as json.Number, so large numeric IDs aren't rounded.
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var claims map[string]any
	if err := d.Decode(&claims); err != nil {
		return nil, status.UnauthenticatedErrorf("invalid OIDC token claims: %s", err)
	}
	return claims, nil
}

// checkClaims checks a token's issuer, audience and expiration, without
// checking its signature.
func (s *Service) checkClaims(ctx context.Context, token, issuerURL string) error {
	config := s.verifierConfig()
	// Skip verifying the signature at this point, because it can generate network traffic.
	// We'll verify the signature later, with the keys of the matching rules.
	config.InsecureSkipSignatureCheck = true
	// Checks that iss is issuerURL, aud equals this BuildBuddy
	// instance's URL, and exp is set and in the future.
	if _, err := oidc.NewVerifier(issuerURL, nil /*=keySet*/, config).Verify(ctx, token); err != nil {
		return status.UnauthenticatedErrorf("invalid OIDC token: %s", err)
	}
	return nil
}

func (s *Service) verifierConfig() *oidc.Config {
	return &oidc.Config{
		// Tokens must be issued for this BuildBuddy instance, so that a
		// token issued for another service can't be used here.
		ClientID: build_buddy_url.String(),
		Now:      s.env.GetClock().Now,
	}
}

// matchingRules returns the rules whose conditions a token's verified claims
// satisfy.
func matchingRules(claims map[string]any, rules []*opb.TrustRule) []*opb.TrustRule {
	var matched []*opb.TrustRule
	for _, rule := range rules {
		if matchesConditions(claims, rule.GetConditions()) {
			matched = append(matched, rule)
		}
	}
	return matched
}

// grantedCapabilities returns the capabilities that any of the rules grant,
// sorted. A token that matches several rules gets all of their capabilities:
// for example, one rule may grant a capability to every branch of a repo, and
// another rule a different capability to its main branch only.
func grantedCapabilities(rules []*opb.TrustRule) []cappb.Capability {
	var mask int32
	for _, rule := range rules {
		mask |= capabilities.ToInt(rule.GetCapabilities())
	}
	caps := capabilities.FromInt(mask)
	slices.Sort(caps)
	return caps
}

// mintCredential returns a JWT that authenticates as groupID with caps until
// expiresAt. It is signed with ES256, like the JWTs that executors get from
// AuthService.Authenticate, so that services with the app's public keys can
// verify it.
func mintCredential(groupID string, caps []cappb.Capability, expiresAt time.Time) (string, error) {
	c := &claims.Claims{
		GroupID:       groupID,
		AllowedGroups: []string{groupID},
		GroupMemberships: []*interfaces.GroupMembership{{
			GroupID:      groupID,
			Capabilities: caps,
		}},
		Capabilities: caps,
		// TODO: Set the group's settings, as claims.APIKeyGroupClaims does
		// for API keys: UseGroupOwnedExecutors, CacheEncryptionEnabled,
		// EnforceIPRules and GroupStatus. Until then, credentials skip IP
		// rules and cache encryption.
	}
	c.ExpiresAt = expiresAt.Unix()
	credential, err := claims.AssembleJWT(c, jwt.SigningMethodES256)
	if err != nil {
		return "", status.InternalErrorf("mint credential: %s", err)
	}
	return credential, nil
}

// matchesConditions reports whether a token's claims satisfy every condition.
// It fails closed: no conditions, an unknown operator, or a claim that's
// missing or isn't a string, number or bool never match.
func matchesConditions(claims map[string]any, conditions []*opb.Condition) bool {
	// Trust rules must always specify at least one condition, to avoid accidentally
	// granting access to all tokens from an issuer.
	if len(conditions) == 0 {
		return false
	}
	for _, c := range conditions {
		if !matchesCondition(claims, c) {
			return false
		}
	}
	return true
}

func matchesCondition(claims map[string]any, c *opb.Condition) bool {
	value, ok := lookupClaim(claims, c.GetClaim())
	if !ok {
		return false
	}
	switch c.GetOperator() {
	case opb.ConditionOperator_IN:
		return slices.Contains(c.GetValues(), value)
	case opb.ConditionOperator_NOT_IN:
		return !slices.Contains(c.GetValues(), value)
	case opb.ConditionOperator_MATCHES_ANY:
		return slices.ContainsFunc(c.GetValues(), func(pattern string) bool {
			return matchesGlob(pattern, value)
		})
	default:
		return false
	}
}

// lookupClaim follows path through nested claim objects and returns the claim
// as a string. Lists, objects and null aren't supported, so they're reported
// as missing.
func lookupClaim(claims map[string]any, path []string) (string, bool) {
	if len(path) == 0 {
		return "", false
	}
	var v any = claims
	for _, key := range path {
		obj, ok := v.(map[string]any)
		if !ok {
			return "", false
		}
		v, ok = obj[key]
		if !ok {
			return "", false
		}
	}
	return claimString(v)
}

// claimString returns a claim as text, so it can be compared with condition
// values. Numbers must be json.Number, from decoding with UseNumber: float64
// would round large IDs.
func claimString(v any) (string, bool) {
	switch v := v.(type) {
	case string:
		return v, true
	case bool:
		return strconv.FormatBool(v), true
	case json.Number:
		return v.String(), true
	default:
		return "", false
	}
}

// matchesGlob reports whether s matches pattern, where "*" matches any
// sequence of characters and every other character matches only itself.
func matchesGlob(pattern, s string) bool {
	parts := strings.Split(pattern, "*")
	if len(parts) == 1 {
		return pattern == s
	}
	first, last := parts[0], parts[len(parts)-1]
	if len(s) < len(first)+len(last) || !strings.HasPrefix(s, first) || !strings.HasSuffix(s, last) {
		return false
	}
	// Match the middle parts in order, each as early as possible. Taking the
	// earliest match leaves the most room for the parts after it, so this
	// never misses a match.
	s = s[len(first) : len(s)-len(last)]
	for _, part := range parts[1 : len(parts)-1] {
		i := strings.Index(s, part)
		if i < 0 {
			return false
		}
		s = s[i+len(part):]
	}
	return true
}
