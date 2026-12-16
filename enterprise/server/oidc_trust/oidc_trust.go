// Package oidc_trust decides which OIDC tokens from external issuers (such as
// GitHub Actions) BuildBuddy accepts. It manages each group's OIDC trust
// rules, which let matching tokens be exchanged for short-lived BuildBuddy
// credentials.
package oidc_trust

import (
	"context"
	"encoding/json"
	"net/url"
	"slices"
	"strings"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/util/oidcissuers"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/capabilities"
	"github.com/buildbuddy-io/buildbuddy/server/util/db"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"google.golang.org/protobuf/encoding/protojson"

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

type Service struct {
	env     environment.Env
	issuers *oidcissuers.Cache
}

func New(env environment.Env, issuers *oidcissuers.Cache) *Service {
	return &Service{env: env, issuers: issuers}
}

func Register(env *real_environment.RealEnv) error {
	if !*enabled {
		return nil
	}
	issuers, err := oidcissuers.New(env.GetClock(), oidcissuers.Options{Name: "oidc_trust"})
	if err != nil {
		return err
	}
	env.SetOIDCTrustService(New(env, issuers))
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
	if res.RowsAffected == 0 {
		return nil, status.NotFoundErrorf("trust rule %q not found", req.GetTrustRuleId())
	}
	return &opb.DeleteTrustRuleResponse{}, nil
}
