package claims_test

import (
	"context"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testkeys"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/capabilities"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/golang-jwt/jwt/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	ctxpb "github.com/buildbuddy-io/buildbuddy/proto/context"
	grpb "github.com/buildbuddy-io/buildbuddy/proto/group"
	uidpb "github.com/buildbuddy-io/buildbuddy/proto/user_id"
	requestcontext "github.com/buildbuddy-io/buildbuddy/server/util/request_context"
)

func contextWithUnverifiedJWT(c *claims.Claims) context.Context {
	authCtx := claims.AuthContextWithJWT(context.Background(), c, nil)
	jwt := authCtx.Value(authutil.ContextTokenStringKey).(string)
	return context.WithValue(context.Background(), authutil.ContextTokenStringKey, jwt)
}

func requireClaimsEqual(t *testing.T, expected *claims.Claims, actual *claims.Claims) {
	expected.StandardClaims.ExpiresAt = 0
	actual.StandardClaims.ExpiresAt = 0
	require.Equal(t, expected, actual)
}

func TestJWT(t *testing.T) {
	c := &claims.Claims{UserID: "US123"}
	testContext := contextWithUnverifiedJWT(c)

	parsedClaims, err := claims.ClaimsFromContext(testContext)
	require.NoError(t, err)
	requireClaimsEqual(t, c, parsedClaims)
}

func TestInvalidJWTKey(t *testing.T) {
	c := &claims.Claims{UserID: "US123"}
	testContext := contextWithUnverifiedJWT(c)

	// Validation should fail since the JWT above was signed using a different
	// key.
	flags.Set(t, "auth.jwt_key", "foo")
	_, err := claims.ClaimsFromContext(testContext)
	require.ErrorContains(t, err, "signature is invalid")
}

func TestIsJWTKeySet(t *testing.T) {
	for _, test := range []struct {
		name string
		key  string
		set  bool
	}{
		{name: "default", key: "set_the_jwt_in_config", set: false},
		{name: "empty", key: "", set: false},
		{name: "configured", key: "secret", set: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			flags.Set(t, "auth.jwt_key", test.key)
			require.Equal(t, test.set, claims.IsJWTKeySet())
		})
	}
}

func TestJWTKeyRotation(t *testing.T) {
	c := &claims.Claims{UserID: "US123"}

	// Get JWT signed using old key.
	testContext := contextWithUnverifiedJWT(c)

	// Validate with both keys in place.
	flags.Set(t, "auth.new_jwt_key", "new_jwt_key")
	parsedClaims, err := claims.ClaimsFromContext(testContext)
	require.NoError(t, err)
	requireClaimsEqual(t, c, parsedClaims)

	// Get JWT signed using new key.
	testContext = contextWithUnverifiedJWT(c)
	// Validate with both keys in place.
	flags.Set(t, "auth.new_jwt_key", "new_jwt_key")
	parsedClaims, err = claims.ClaimsFromContext(testContext)
	require.NoError(t, err)
	requireClaimsEqual(t, c, parsedClaims)
}

type fakeAPIKeyGroup struct {
	capabilities           int32
	apiKeyID               string
	userID                 string
	groupID                string
	childGroupIDs          []string
	useGroupOwnedExecutors bool
	cacheEncryptionEnabled bool
	enforceIPRules         bool
	userAccountType        uidpb.AccountType
	impersonation          bool
	groupStatus            grpb.Group_GroupStatus
}

func (f *fakeAPIKeyGroup) GetCapabilities() int32 {
	return f.capabilities
}

func (f *fakeAPIKeyGroup) GetAPIKeyID() string {
	return f.apiKeyID
}

func (f *fakeAPIKeyGroup) GetUserID() string {
	return f.userID
}

func (f *fakeAPIKeyGroup) GetGroupID() string {
	return f.groupID
}

func (f *fakeAPIKeyGroup) GetChildGroupIDs() []string {
	return f.childGroupIDs
}

func (f *fakeAPIKeyGroup) GetUseGroupOwnedExecutors() bool {
	return f.useGroupOwnedExecutors
}

func (f *fakeAPIKeyGroup) GetCacheEncryptionEnabled() bool {
	return f.cacheEncryptionEnabled
}

func (f *fakeAPIKeyGroup) GetEnforceIPRules() bool {
	return f.enforceIPRules
}

func (f *fakeAPIKeyGroup) GetUserAccountType() uidpb.AccountType {
	return f.userAccountType
}

func (f *fakeAPIKeyGroup) IsImpersonating() bool {
	return f.impersonation
}

func (f *fakeAPIKeyGroup) GetGroupStatus() grpb.Group_GroupStatus {
	return f.groupStatus
}

func TestAPIKeyGroupClaimsWithRequestContext(t *testing.T) {
	require.NoError(t, claims.Init())
	ctx := context.Background()
	baseGroupID := "GR9000"
	caps := capabilities.AnonymousUserCapabilities
	akg := &fakeAPIKeyGroup{
		groupID:         baseGroupID,
		capabilities:    capabilities.ToInt(caps),
		userAccountType: uidpb.AccountType_SAML,
		groupStatus:     grpb.Group_ENTERPRISE_GROUP_STATUS,
	}
	c, err := claims.APIKeyGroupClaims(ctx, akg)
	require.NoError(t, err)
	expectedBaseMembership := &interfaces.GroupMembership{
		GroupID:      baseGroupID,
		Capabilities: caps,
	}
	require.Equal(t, baseGroupID, c.GetGroupID())
	require.Equal(t, []string{baseGroupID}, c.GetAllowedGroups())
	require.Equal(t, []*interfaces.GroupMembership{expectedBaseMembership}, c.GetGroupMemberships())
	require.Equal(t, grpb.Group_ENTERPRISE_GROUP_STATUS, c.GetGroupStatus())
	require.True(t, c.IsSAML())
	require.True(t, c.IsCustomerSSO())

	// Should be able to set group ID to the base group ID via request context which should yield same results
	// as before.
	rctx := requestcontext.ContextWithProtoRequestContext(ctx, &ctxpb.RequestContext{GroupId: baseGroupID})
	c, err = claims.APIKeyGroupClaims(rctx, akg)
	require.NoError(t, err)
	require.Equal(t, baseGroupID, c.GetGroupID())
	require.Equal(t, baseGroupID, c.GetAPIKeyInfo().OwnerGroupID)
	require.Equal(t, []string{baseGroupID}, c.GetAllowedGroups())
	require.Equal(t, []*interfaces.GroupMembership{expectedBaseMembership}, c.GetGroupMemberships())

	// Trying to set any other group ID should yield an error.
	rctx = requestcontext.ContextWithProtoRequestContext(ctx, &ctxpb.RequestContext{GroupId: "BADGROUP"})
	_, err = claims.APIKeyGroupClaims(rctx, akg)
	require.Error(t, err)
	require.True(t, status.IsPermissionDeniedError(err))

	// Now update the API key information to have a child group.
	childGroupID := "GR9999"
	akg = &fakeAPIKeyGroup{
		groupID:       baseGroupID,
		childGroupIDs: []string{childGroupID},
		capabilities:  capabilities.ToInt(caps),
		groupStatus:   grpb.Group_FREE_TIER_GROUP_STATUS,
	}

	// Regular call should return the parent group as the effective group.
	c, err = claims.APIKeyGroupClaims(ctx, akg)
	require.NoError(t, err)
	expectedChildMembership := &interfaces.GroupMembership{
		GroupID:      childGroupID,
		Capabilities: caps,
	}
	require.Equal(t, baseGroupID, c.GetGroupID())
	require.Equal(t, baseGroupID, c.GetAPIKeyInfo().OwnerGroupID)
	require.Equal(t, []string{baseGroupID, childGroupID}, c.GetAllowedGroups())
	require.Equal(t, []*interfaces.GroupMembership{expectedBaseMembership, expectedChildMembership}, c.GetGroupMemberships())
	require.Equal(t, grpb.Group_FREE_TIER_GROUP_STATUS, c.GetGroupStatus())

	// Should be able to change the effective group ID to the child group using the request context.
	rctx = requestcontext.ContextWithProtoRequestContext(ctx, &ctxpb.RequestContext{GroupId: childGroupID})
	c, err = claims.APIKeyGroupClaims(rctx, akg)
	require.NoError(t, err)
	require.Equal(t, childGroupID, c.GetGroupID())
	require.Equal(t, baseGroupID, c.GetAPIKeyInfo().OwnerGroupID) // onwer group should still be parent
	require.Equal(t, []string{baseGroupID, childGroupID}, c.GetAllowedGroups())
	require.Equal(t, []*interfaces.GroupMembership{expectedBaseMembership, expectedChildMembership}, c.GetGroupMemberships())

	// Trying to set any other group ID should still yield an error.
	rctx = requestcontext.ContextWithProtoRequestContext(ctx, &ctxpb.RequestContext{GroupId: "BADGROUP"})
	_, err = claims.APIKeyGroupClaims(rctx, akg)
	require.Error(t, err)
	require.True(t, status.IsPermissionDeniedError(err))
}

func TestExperimentTargetingGroupID(t *testing.T) {
	const (
		adminGroupID    = "GR1"
		nonAdminGroupID = "GR2"
	)

	for _, tc := range []struct {
		name                           string
		grpcMetadata                   metadata.MD
		apiKeyGroupID                  string
		apiKeyCapabilities             []cappb.Capability
		wantExperimentTargetingGroupID string
		wantPermissionDenied           bool
	}{
		{
			name:                           "header not set",
			grpcMetadata:                   nil,
			apiKeyGroupID:                  nonAdminGroupID,
			apiKeyCapabilities:             nil,
			wantExperimentTargetingGroupID: nonAdminGroupID,
			wantPermissionDenied:           false,
		},
		{
			name:                 "header set, but not a server admin",
			grpcMetadata:         metadata.Pairs("x-buildbuddy-experiment.group_id", nonAdminGroupID),
			apiKeyGroupID:        nonAdminGroupID,
			apiKeyCapabilities:   nil,
			wantPermissionDenied: true,
		},
		{
			name:                 "header set, and in the server admin group, but not with admin role",
			grpcMetadata:         metadata.Pairs("x-buildbuddy-experiment.group_id", nonAdminGroupID),
			apiKeyGroupID:        adminGroupID,
			apiKeyCapabilities:   nil,
			wantPermissionDenied: true,
		},
		{
			name:                           "header set, and in the server admin group, with admin role",
			grpcMetadata:                   metadata.Pairs("x-buildbuddy-experiment.group_id", nonAdminGroupID),
			apiKeyGroupID:                  adminGroupID,
			apiKeyCapabilities:             []cappb.Capability{cappb.Capability_ORG_ADMIN},
			wantPermissionDenied:           false,
			wantExperimentTargetingGroupID: nonAdminGroupID,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "auth.admin_group_id", adminGroupID)
			require.NoError(t, claims.Init())

			ctx := t.Context()
			ctx = metadata.NewIncomingContext(ctx, tc.grpcMetadata)
			env := testenv.GetTestEnv(t)
			auth := testauth.NewTestAuthenticator(t, testauth.TestUsers(
				"US1", adminGroupID,
				"US2", nonAdminGroupID,
			))
			env.SetAuthenticator(auth)
			akg := &fakeAPIKeyGroup{
				groupID:      tc.apiKeyGroupID,
				capabilities: capabilities.ToInt(tc.apiKeyCapabilities),
			}

			c, err := claims.APIKeyGroupClaims(ctx, akg)
			if tc.wantPermissionDenied {
				assert.Error(t, err)
				assert.True(t, status.IsPermissionDeniedError(err), "error: %+#v", err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tc.wantExperimentTargetingGroupID, c.GetExperimentTargetingGroupID())
			}
		})
	}
}

func TestGroupStatusPropagation(t *testing.T) {
	require.NoError(t, claims.Init())
	statuses := []grpb.Group_GroupStatus{
		grpb.Group_UNKNOWN_GROUP_STATUS,
		grpb.Group_FREE_TIER_GROUP_STATUS,
		grpb.Group_ENTERPRISE_GROUP_STATUS,
		grpb.Group_ENTERPRISE_TRIAL_GROUP_STATUS,
		grpb.Group_BLOCKED_GROUP_STATUS,
	}

	for _, status := range statuses {
		t.Run(grpb.Group_GroupStatus_name[int32(status)], func(t *testing.T) {
			ctx := context.Background()
			akg := &fakeAPIKeyGroup{
				groupID:      "GR1234",
				capabilities: capabilities.ToInt(capabilities.AnonymousUserCapabilities),
				groupStatus:  status,
			}

			c, err := claims.APIKeyGroupClaims(ctx, akg)
			require.NoError(t, err)
			require.Equal(t, status, c.GetGroupStatus())
		})
	}
}

func TestAssembleJWT_ZeroExpiration(t *testing.T) {
	const jwtKey = "test-jwt-key"
	const jwtDuration = time.Hour
	flags.Set(t, "auth.jwt_key", jwtKey)
	flags.Set(t, "auth.jwt_duration", jwtDuration)

	c := &claims.Claims{UserID: "US123"}
	minExpiration := time.Now().Add(jwtDuration).Truncate(time.Minute).Unix()
	tokenString, err := claims.AssembleJWT(c, jwt.SigningMethodHS256)
	maxExpiration := time.Now().Add(jwtDuration).Truncate(time.Minute).Unix()
	require.NoError(t, err)

	parsedClaims := &claims.Claims{}
	_, err = jwt.ParseWithClaims(tokenString, parsedClaims, func(token *jwt.Token) (any, error) {
		return []byte(jwtKey), nil
	})
	require.NoError(t, err)
	require.GreaterOrEqual(t, parsedClaims.ExpiresAt, minExpiration)
	require.LessOrEqual(t, parsedClaims.ExpiresAt, maxExpiration)
	require.Zero(t, parsedClaims.ExpiresAt%60)
}

func TestAssembleJWT_ExpiredClaimsRemainExpired(t *testing.T) {
	const jwtKey = "test-jwt-key"
	flags.Set(t, "auth.jwt_key", jwtKey)

	expiration := time.Now().Add(-time.Hour).Unix()
	c := &claims.Claims{
		ExpiresAt: expiration,
		UserID:    "US123",
	}
	tokenString, err := claims.AssembleJWT(c, jwt.SigningMethodHS256)
	require.NoError(t, err)

	parsedClaims := &claims.Claims{}
	_, err = jwt.ParseWithClaims(tokenString, parsedClaims, func(token *jwt.Token) (any, error) {
		return []byte(jwtKey), nil
	})
	require.ErrorIs(t, err, jwt.ErrTokenExpired)
	require.Equal(t, expiration, parsedClaims.ExpiresAt)
}

func TestAssembleJWT_ES256(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())

	c := &claims.Claims{UserID: "US123", GroupID: "GR456"}
	tokenString, err := claims.AssembleJWT(c, jwt.SigningMethodES256)
	require.NoError(t, err)
	require.NotEmpty(t, tokenString)

	// Verify it's actually an ES256 token by parsing the header
	token, _, err := new(jwt.Parser).ParseUnverified(tokenString, &claims.Claims{})
	require.NoError(t, err)
	require.Equal(t, "ES256", token.Method.Alg())
}

func TestAssembleJWT_ES256_UsesNewKeyWhenSet(t *testing.T) {
	keyPair1 := testkeys.GenerateES256KeyPair(t)
	keyPair2 := testkeys.GenerateES256KeyPair(t)

	flags.Set(t, "auth.jwt_es256_private_key", keyPair1.PrivateKeyPEM)
	flags.Set(t, "auth.new_jwt_es256_private_key", keyPair2.PrivateKeyPEM)
	flags.Set(t, "auth.sign_using_new_jwt_key", true)
	require.NoError(t, claims.Init())

	c := &claims.Claims{UserID: "US123", GroupID: "GR456"}
	tokenString, err := claims.AssembleJWT(c, jwt.SigningMethodES256)
	require.NoError(t, err)
	require.NotEmpty(t, tokenString)

	// Verify the JWT was indeed signed with keyPair2
	pubKey, err := jwt.ParseECPublicKeyFromPEM([]byte(keyPair2.PublicKeyPEM))
	require.NoError(t, err)

	parsedClaims := &claims.Claims{}
	_, err = jwt.ParseWithClaims(tokenString, parsedClaims, func(token *jwt.Token) (any, error) {
		return pubKey, nil
	})
	require.NoError(t, err)
	require.Equal(t, "US123", parsedClaims.UserID)
}

func TestAssembleJWT_ES256_NoPrivateKey(t *testing.T) {
	flags.Set(t, "auth.jwt_es256_private_key", "")
	flags.Set(t, "auth.new_jwt_es256_private_key", "")
	require.NoError(t, claims.Init())

	c := &claims.Claims{UserID: "US123"}
	_, err := claims.AssembleJWT(c, jwt.SigningMethodES256)
	require.Error(t, err)
}

func TestES256Resigner(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())
	original := &claims.Claims{UserID: "US1", GroupID: "GR1"}
	hs256JWT, err := claims.AssembleJWT(original, jwt.SigningMethodHS256)
	require.NoError(t, err)
	r, err := claims.NewES256Resigner()
	require.NoError(t, err)

	es256JWT, err := r.Resign(t.Context(), hs256JWT)

	require.NoError(t, err)
	parsed := &claims.Claims{}
	parser := &jwt.Parser{ValidMethods: []string{jwt.SigningMethodES256.Alg()}}
	_, err = parser.ParseWithClaims(es256JWT, parsed, func(*jwt.Token) (any, error) {
		return jwt.ParseECPublicKeyFromPEM([]byte(keyPair.PublicKeyPEM))
	})
	require.NoError(t, err)
	require.Equal(t, original.ExpiresAt, parsed.ExpiresAt)
	requireClaimsEqual(t, original, parsed)

	// ES256 signatures are randomized, so this checks that the copy is cached.
	again, err := r.Resign(t.Context(), hs256JWT)
	require.NoError(t, err)
	require.Equal(t, es256JWT, again)
}

func TestES256Resigner_Errors(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	for _, test := range []struct {
		name          string
		es256Key      string
		hs256Key      string
		expiresAt     time.Time
		wantErrStatus func(error) bool
	}{
		{
			name:      "JWT signed with another key",
			es256Key:  keyPair.PrivateKeyPEM,
			hs256Key:  "other-key",
			expiresAt: time.Now().Add(time.Hour),
		},
		{
			name:      "expired JWT",
			es256Key:  keyPair.PrivateKeyPEM,
			expiresAt: time.Now().Add(-time.Hour),
		},
		{
			name:          "no ES256 private key",
			expiresAt:     time.Now().Add(time.Hour),
			wantErrStatus: status.IsUnimplementedError,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			flags.Set(t, "auth.jwt_es256_private_key", test.es256Key)
			require.NoError(t, claims.Init())
			c := &claims.Claims{UserID: "US1", ExpiresAt: test.expiresAt.Unix()}
			var tokenString string
			var err error
			if test.hs256Key != "" {
				tokenString, err = jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString([]byte(test.hs256Key))
			} else {
				tokenString, err = claims.AssembleJWT(c, jwt.SigningMethodHS256)
			}
			require.NoError(t, err)
			r, err := claims.NewES256Resigner()
			require.NoError(t, err)

			_, err = r.Resign(t.Context(), tokenString)

			require.Error(t, err)
			if test.wantErrStatus != nil {
				require.True(t, test.wantErrStatus(err), "unexpected error: %v", err)
			}
		})
	}
}

func TestAssembleJWT_UnsupportedSigningMethod(t *testing.T) {
	c := &claims.Claims{UserID: "US123"}
	_, err := claims.AssembleJWT(c, jwt.SigningMethodRS256)
	require.Error(t, err)
	require.Contains(t, err.Error(), "Unsupported JWT signing method")
}

func TestGetES256PublicKeys_NoKeys(t *testing.T) {
	flags.Set(t, "auth.jwt_es256_private_key", "")
	flags.Set(t, "auth.new_jwt_es256_private_key", "")
	require.NoError(t, claims.Init())

	keys := claims.GetES256PublicKeys()
	require.Empty(t, keys)
}

func TestGetES256PublicKeys_OnlyOldKey(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	flags.Set(t, "auth.new_jwt_es256_private_key", "")
	require.NoError(t, claims.Init())

	keys := claims.GetES256PublicKeys()
	require.Len(t, keys, 1)
}

func TestGetES256PublicKeys_OnlyNewKey(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", "")
	flags.Set(t, "auth.new_jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())

	keys := claims.GetES256PublicKeys()
	require.Len(t, keys, 1)
}

func TestGetES256PublicKeys_BothKeys(t *testing.T) {
	keyPair1 := testkeys.GenerateES256KeyPair(t)
	keyPair2 := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair1.PrivateKeyPEM)
	flags.Set(t, "auth.new_jwt_es256_private_key", keyPair2.PrivateKeyPEM)
	require.NoError(t, claims.Init())

	keys := claims.GetES256PublicKeys()
	require.Len(t, keys, 2)
}

func TestParseClaims_ES256(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())

	c := &claims.Claims{UserID: "US123", GroupID: "GR456"}
	tokenString, err := claims.AssembleJWT(c, jwt.SigningMethodES256)
	require.NoError(t, err)
	require.NotEmpty(t, tokenString)

	keyProvider := func(ctx context.Context) ([]claims.VerificationKey, error) {
		return []claims.VerificationKey{{Key: keyPair.PublicKeyPEM, SigningMethod: jwt.SigningMethodES256}}, nil
	}
	parser, err := claims.NewClaimsParser(keyProvider)
	require.NoError(t, err)

	parsedClaims, err := parser.Parse(t.Context(), tokenString)
	require.NoError(t, err)
	require.Equal(t, "US123", parsedClaims.UserID)
	require.Equal(t, "GR456", parsedClaims.GroupID)
}

func TestParseClaims_ES256_InvalidJWT(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	keyProvider := func(ctx context.Context) ([]claims.VerificationKey, error) {
		return []claims.VerificationKey{{Key: keyPair.PublicKeyPEM, SigningMethod: jwt.SigningMethodES256}}, nil
	}
	parser, err := claims.NewClaimsParser(keyProvider)
	require.NoError(t, err)

	_, err = parser.Parse(t.Context(), "not-a-valid-jwt")
	require.Error(t, err)

	_, err = parser.Parse(t.Context(), "header.payload")
	require.Error(t, err)
}

func TestClaimsFromContext_ReparseDisabled(t *testing.T) {
	for _, tc := range []struct {
		name        string
		authErr     error
		expectedErr error
	}{
		{
			name:        "UnauthenticatedError_PassedThrough",
			authErr:     status.UnauthenticatedError("bad token"),
			expectedErr: status.UnauthenticatedError("bad token"),
		},
		{
			name:        "PermissionDeniedError_PassedThrough",
			authErr:     status.PermissionDeniedError("no access"),
			expectedErr: status.PermissionDeniedError("no access"),
		},
		{
			name:        "OtherError_WrappedAsUnauthenticated",
			authErr:     status.InternalError("internal error"),
			expectedErr: status.UnauthenticatedErrorf("%s: %s", authutil.UserNotFoundMsg, status.InternalError("internal error").Error()),
		},
		{
			name:        "NoAuthError_ReturnsInternalError",
			authErr:     status.UnauthenticatedError("bad token"),
			expectedErr: status.UnauthenticatedError("bad token"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "auth.reparse_jwts", false)

			// Build a context with a JWT token string and an auth error.
			ctx := context.WithValue(context.Background(), authutil.ContextTokenStringKey, "some.jwt.token")
			if tc.authErr != nil {
				ctx = authutil.AuthContextWithError(ctx, tc.authErr)
			}

			_, err := claims.ClaimsFromContext(ctx)
			require.Error(t, err)
			require.Equal(t, tc.expectedErr, err)
		})
	}
}

func TestClaimsFromContext_ReparseError(t *testing.T) {
	flags.Set(t, "auth.reparse_jwts", true)

	// Build a context with a valid JWT token string and an auth error.
	c := &claims.Claims{UserID: "US123"}
	ctx := contextWithUnverifiedJWT(c)
	ctx = authutil.AuthContextWithError(ctx, status.UnauthenticatedError("bad token"))

	// Even though there's a valid JWT and reparseJWTs is true,
	// ClaimsFromContext should skip re-parsing because an auth error is
	// already set, and should return the original auth error.
	_, err := claims.ClaimsFromContext(ctx)
	require.Error(t, err)
	require.True(t, status.IsUnauthenticatedError(err))
	require.Contains(t, err.Error(), "bad token")
}

func TestClaimsFromContext_ReparseNoError(t *testing.T) {
	flags.Set(t, "auth.reparse_jwts", true)

	// Build a context with a valid JWT but no auth error.
	c := &claims.Claims{UserID: "US123"}
	ctx := contextWithUnverifiedJWT(c)

	// With no auth error set, re-parsing should proceed and succeed.
	parsedClaims, err := claims.ClaimsFromContext(ctx)
	require.NoError(t, err)
	requireClaimsEqual(t, c, parsedClaims)
}

func TestParseClaims_ES256_RejectsHS256(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	keyProvider := func(ctx context.Context) ([]claims.VerificationKey, error) {
		return []claims.VerificationKey{{Key: keyPair.PublicKeyPEM, SigningMethod: jwt.SigningMethodES256}}, nil
	}
	parser, err := claims.NewClaimsParser(keyProvider)
	require.NoError(t, err)

	// Create an HS256-signed JWT
	c := &claims.Claims{UserID: "US123", GroupID: "GR456"}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, c)
	hs256Token, err := token.SignedString([]byte("some-secret-key"))
	require.NoError(t, err)

	// Parsing should fail because the parser is configured with ES256 public keys
	_, err = parser.Parse(t.Context(), hs256Token)
	require.Error(t, err)
}

func TestAuthContextWithJWT_ErrorClearsExistingClaims(t *testing.T) {
	authedCtx := claims.AuthContextWithJWT(t.Context(), &claims.Claims{UserID: "US123", GroupID: "GR456"}, nil)
	parsed, err := claims.ClaimsFromContext(authedCtx)
	require.NoError(t, err)
	require.Equal(t, "US123", parsed.UserID)
	require.NotEmpty(t, authedCtx.Value(authutil.ContextTokenStringKey))

	errCtx := claims.AuthContextWithJWT(authedCtx, nil, status.UnauthenticatedError("bad key"))
	parsed, err = claims.ClaimsFromContext(errCtx)
	require.Nil(t, parsed)
	require.True(t, status.IsUnauthenticatedError(err), "expected UnauthenticatedError, got %v", err)
	require.Nil(t, errCtx.Value(authutil.ContextTokenStringKey))
}

func TestWithCapability(t *testing.T) {
	orig := &claims.Claims{
		UserID:       "US123",
		GroupID:      "GR456",
		Capabilities: []cappb.Capability{cappb.Capability_CAS_WRITE, cappb.Capability_RBE_CACHE_WRITE},
	}
	authedCtx := claims.AuthContextWithJWT(t.Context(), orig, nil)

	upgradedCtx := claims.WithCapability(authedCtx, cappb.Capability_CACHE_WRITE)
	upgraded, err := claims.ClaimsFromContext(upgradedCtx)
	require.NoError(t, err)
	require.True(t, upgraded.HasCapability(cappb.Capability_CACHE_WRITE))
	require.False(t, orig.HasCapability(cappb.Capability_CACHE_WRITE))
	require.NotEqual(t, authedCtx.Value(authutil.ContextTokenStringKey), upgradedCtx.Value(authutil.ContextTokenStringKey))

	// Unauthenticated context is returned unchanged.
	unauthedCtx := claims.WithCapability(t.Context(), cappb.Capability_CACHE_WRITE)
	_, err = claims.ClaimsFromContext(unauthedCtx)
	require.Error(t, err)
}
