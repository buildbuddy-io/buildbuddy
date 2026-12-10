package remoteauth

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testgrpc"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testkeys"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/subdomain"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"

	"github.com/golang-jwt/jwt/v4"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	authpb "github.com/buildbuddy-io/buildbuddy/proto/auth"
)

type fakeAuthService struct {
	lastAuthRequest  *authpb.AuthenticateRequest
	lastAuthMetadata metadata.MD

	nextHS256Jwt map[string]string
	nextES256Jwt map[string]string
	nextErr      map[string]error

	authenticateCalls int

	publicKeys      []string
	publicKeysErr   error
	publicKeysCalls int

	mu sync.Mutex
}

func (a *fakeAuthService) Reset() *fakeAuthService {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.lastAuthRequest = nil
	a.lastAuthMetadata = nil
	a.nextHS256Jwt = map[string]string{}
	a.nextES256Jwt = map[string]string{}
	a.nextErr = map[string]error{}
	a.authenticateCalls = 0
	a.publicKeys = nil
	a.publicKeysErr = nil
	a.publicKeysCalls = 0
	return a
}

func (a *fakeAuthService) setNextJwt(t *testing.T, sub, tokenString string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	require.NoError(t, a.nextErr[sub])
	parser := jwt.Parser{}
	parsed, _, err := parser.ParseUnverified(tokenString, jwt.MapClaims{})
	require.NoError(t, err)
	switch parsed.Method.Alg() {
	case jwt.SigningMethodES256.Alg():
		a.nextES256Jwt[sub] = tokenString
	case jwt.SigningMethodHS256.Alg():
		a.nextHS256Jwt[sub] = tokenString
	default:
		t.Fatalf("setNextJwt: unsupported signing method %q", parsed.Method.Alg())
	}
}

func (a *fakeAuthService) setNextErr(t *testing.T, sub string, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	require.Equal(t, "", a.nextHS256Jwt[sub])
	require.Equal(t, "", a.nextES256Jwt[sub])
	a.nextErr[sub] = err
}

func (a *fakeAuthService) getAuthenticateCalls() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.authenticateCalls
}

func (a *fakeAuthService) Authenticate(ctx context.Context, req *authpb.AuthenticateRequest) (*authpb.AuthenticateResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.authenticateCalls++
	a.lastAuthRequest = req
	a.lastAuthMetadata, _ = metadata.FromIncomingContext(ctx)
	sub := req.GetSubdomain()
	if a.nextErr[sub] != nil {
		err := a.nextErr[sub]
		a.nextErr[sub] = nil
		return nil, err
	}
	var jwt string
	if req.GetJwtSigningMethod() == authpb.JWTSigningMethod_ES256 {
		jwt = a.nextES256Jwt[sub]
		a.nextES256Jwt[sub] = ""
	} else {
		jwt = a.nextHS256Jwt[sub]
		a.nextHS256Jwt[sub] = ""
	}
	return &authpb.AuthenticateResponse{Jwt: &jwt}, nil
}

func (a *fakeAuthService) setPublicKeys(keys []string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.publicKeys = keys
	a.publicKeysErr = nil
}

func (a *fakeAuthService) setPublicKeysErr(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.publicKeys = nil
	a.publicKeysErr = err
}

func (a *fakeAuthService) getLastAuthRequest() *authpb.AuthenticateRequest {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.lastAuthRequest
}

func (a *fakeAuthService) getLastAuthMetadata() metadata.MD {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.lastAuthMetadata.Copy()
}

func (a *fakeAuthService) GetPublicKeys(ctx context.Context, req *authpb.GetPublicKeysRequest) (*authpb.GetPublicKeysResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.publicKeysCalls++
	if a.publicKeysErr != nil {
		return nil, a.publicKeysErr
	}
	resp := &authpb.GetPublicKeysResponse{}
	for _, key := range a.publicKeys {
		resp.PublicKeys = append(resp.PublicKeys, &authpb.PublicKey{Key: &key})
	}
	return resp, nil
}

func (a *fakeAuthService) getPublicKeysCalls() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.publicKeysCalls
}

func setup(t *testing.T) (interfaces.Authenticator, *fakeAuthService) {
	return setupWithEnv(t, testenv.GetTestEnv(t))
}

func setupWithEnv(t *testing.T, te *real_environment.RealEnv) (interfaces.Authenticator, *fakeAuthService) {
	fakeAuthService := fakeAuthService{
		nextErr:      map[string]error{},
		nextHS256Jwt: map[string]string{},
		nextES256Jwt: map[string]string{},
	}
	fakeAuthService.setPublicKeys(claims.GetES256PublicKeys())
	grpcServer, runServer, lis := testenv.RegisterLocalGRPCServer(t, te)
	authpb.RegisterAuthServiceServer(grpcServer, &fakeAuthService)
	go runServer()
	conn, err := testenv.LocalGRPCConn(t, t.Context(), lis)
	require.NoError(t, err)
	authenticator, err := NewWithTarget(te, conn)
	require.NoError(t, err)
	t.Cleanup(authenticator.Stop)
	return authenticator, &fakeAuthService
}

func setupES256(t *testing.T) (interfaces.Authenticator, *fakeAuthService) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())
	return setup(t)
}

func contextWithApiKey(t *testing.T, key string) context.Context {
	return contextWith(t, authutil.APIKeyHeader, key)
}

func contextWithJwt(t *testing.T, jwt string) context.Context {
	return contextWith(t, authutil.ContextTokenStringKey, jwt)
}

func contextWith(t *testing.T, key string, value string) context.Context {
	ctx := metadata.AppendToOutgoingContext(t.Context(), key, value)
	return testgrpc.OutgoingToIncomingContext(t, ctx)
}

func validJwt(t *testing.T, uid string) string {
	authctx := claims.AuthContextWithJWT(t.Context(), &claims.Claims{UserID: uid}, nil)
	jwt, ok := authctx.Value(authutil.ContextTokenStringKey).(string)
	require.True(t, ok)
	require.NotEqual(t, "", jwt)
	return jwt
}

func validES256Jwt(t *testing.T, uid string) string {
	c := &claims.Claims{UserID: uid}
	tokenString, err := claims.AssembleJWT(c, jwt.SigningMethodES256)
	require.NoError(t, err)
	require.NotEqual(t, "", tokenString)
	return tokenString
}

func TestAuthenticatedJWTContext(t *testing.T) {
	authenticator, _ := setupES256(t)
	jwtAuthenticator, ok := authenticator.(interfaces.JWTAuthenticator)
	require.True(t, ok)
	tokenString := validES256Jwt(t, "foo")

	// The context JWT takes precedence over existing claims, and gRPC metadata
	// is deliberately ignored by this entry point.
	ctx := claims.AuthContext(t.Context(), &claims.Claims{UserID: "previous-user"})
	ctx = context.WithValue(ctx, authutil.ContextTokenStringKey, tokenString)
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(
		authutil.ContextTokenStringKey, "invalid",
		authutil.APIKeyHeader, "also-ignored",
	))
	authCtx := jwtAuthenticator.AuthenticatedJWTContext(ctx)
	user, err := authenticator.AuthenticatedUser(authCtx)
	require.NoError(t, err)
	require.Equal(t, "foo", user.GetUserID())
	require.Equal(t, tokenString, authenticator.TrustedJWTFromAuthContext(authCtx))

	// A JWT that exists only in gRPC metadata is not accepted.
	ctx = metadata.NewIncomingContext(t.Context(), metadata.Pairs(authutil.ContextTokenStringKey, tokenString))
	authCtx = jwtAuthenticator.AuthenticatedJWTContext(ctx)
	user, err = authenticator.AuthenticatedUser(authCtx)
	require.True(t, authutil.IsAnonymousUserError(err))
	require.Nil(t, user)
}

func TestAuthenticatedJWTContext_HS256IgnoresMetadata(t *testing.T) {
	authenticator, fakeAuth := setupES256(t)
	tokenString := validJwt(t, "foo")
	remoteJWT := validES256Jwt(t, "foo")
	fakeAuth.setNextJwt(t, "", remoteJWT)

	ctx := claims.AuthContext(t.Context(), &claims.Claims{UserID: "previous-user"})
	ctx = context.WithValue(ctx, authutil.ContextTokenStringKey, tokenString)
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(
		authutil.ContextTokenStringKey, "incoming-jwt",
		authutil.APIKeyHeader, "incoming-api-key",
	))
	outgoingMD := metadata.Pairs(
		authutil.ContextTokenStringKey, "outgoing-jwt",
		authutil.APIKeyHeader, "outgoing-api-key",
		"x-test-header", "preserved",
	)
	ctx = metadata.NewOutgoingContext(ctx, outgoingMD)
	jwtAuthenticator := authenticator.(interfaces.JWTAuthenticator)
	authCtx := jwtAuthenticator.AuthenticatedJWTContext(ctx)
	user, err := authenticator.AuthenticatedUser(authCtx)
	require.NoError(t, err)
	require.Equal(t, "foo", user.GetUserID())
	require.Equal(t, remoteJWT, authenticator.TrustedJWTFromAuthContext(authCtx))

	// Only the context JWT should reach the remote auth service.
	md := fakeAuth.getLastAuthMetadata()
	require.Empty(t, md.Get(authutil.APIKeyHeader))
	require.Equal(t, []string{tokenString}, md.Get(authutil.ContextTokenStringKey))

	// Isolating credentials for the auth RPC must preserve the caller's metadata.
	md, ok := metadata.FromOutgoingContext(authCtx)
	require.True(t, ok)
	require.Equal(t, outgoingMD, md)

	// Cached exchanges return the same validated token and identity.
	authCtx = jwtAuthenticator.AuthenticatedJWTContext(ctx)
	user, err = authenticator.AuthenticatedUser(authCtx)
	require.NoError(t, err)
	require.Equal(t, remoteJWT, authenticator.TrustedJWTFromAuthContext(authCtx))
	require.Equal(t, "foo", user.GetUserID())
	require.Equal(t, 1, fakeAuth.getAuthenticateCalls())
}

func TestAuthenticatedJWTContext_HS256WhenES256Disabled(t *testing.T) {
	flags.Set(t, "auth.remote.use_es256_jwts", false)
	authenticator, fakeAuth := setup(t)
	tokenString := validJwt(t, "foo")

	ctx := context.WithValue(t.Context(), authutil.ContextTokenStringKey, tokenString)
	authCtx := authenticator.(interfaces.JWTAuthenticator).AuthenticatedJWTContext(ctx)
	user, err := authenticator.AuthenticatedUser(authCtx)
	require.NoError(t, err)
	require.Equal(t, tokenString, authenticator.TrustedJWTFromAuthContext(authCtx))
	require.Equal(t, "foo", user.GetUserID())
	require.Zero(t, fakeAuth.getAuthenticateCalls())
}

func TestAuthenticatedJWTContext_FailureClearsPreviousClaims(t *testing.T) {
	authenticator, fakeAuth := setupES256(t)
	expiredJWT, err := claims.AssembleJWT(&claims.Claims{
		UserID:    "foo",
		ExpiresAt: time.Now().Add(-time.Hour).Unix(),
	}, jwt.SigningMethodES256)
	require.NoError(t, err)

	for _, tc := range []struct {
		name      string
		token     string
		remoteErr error
	}{
		{name: "missing"},
		{name: "invalid", token: "invalid"},
		{name: "expired", token: expiredJWT},
		{name: "remote rejection", token: validJwt(t, "foo"), remoteErr: status.UnauthenticatedError("JWT rejected")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.remoteErr != nil {
				fakeAuth.setNextErr(t, "", tc.remoteErr)
			}
			ctx := claims.AuthContext(t.Context(), &claims.Claims{UserID: "previous-user"})
			ctx = context.WithValue(ctx, authutil.ContextTokenStringKey, tc.token)
			authCtx := authenticator.(interfaces.JWTAuthenticator).AuthenticatedJWTContext(ctx)
			user, err := authenticator.AuthenticatedUser(authCtx)
			require.Error(t, err)
			require.Nil(t, user)
		})
	}
}

func TestAuthenticatedGRPCContext(t *testing.T) {
	authenticator, fakeAuth := setupES256(t)

	fooJwt := validES256Jwt(t, "foo")
	barJwt := validES256Jwt(t, "bar")
	bazJwt := validES256Jwt(t, "baz")
	require.NotEqual(t, fooJwt, barJwt)
	require.NotEqual(t, fooJwt, bazJwt)
	require.NotEqual(t, barJwt, bazJwt)

	// Fail if there are no auth headers.
	fakeAuth.setNextJwt(t, "", validES256Jwt(t, "nothing"))
	ctx := authenticator.AuthenticatedGRPCContext(t.Context())
	require.Equal(t, nil, ctx.Value(authutil.ContextTokenStringKey))

	// Don't cache responses for missing auth headers.
	fakeAuth.Reset().setNextJwt(t, "", validES256Jwt(t, "nothing"))
	ctx = authenticator.AuthenticatedGRPCContext(t.Context())
	require.Equal(t, nil, ctx.Value(authutil.ContextTokenStringKey))

	// Error case.
	fakeAuth.Reset().setNextErr(t, "", status.InternalError("error"))
	ctx = authenticator.AuthenticatedGRPCContext(t.Context())
	require.Nil(t, ctx.Value(authutil.ContextTokenStringKey))

	// Error case with API Key.
	fakeAuth.Reset().setNextErr(t, "", status.InternalError("error"))
	ctx = authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "foo"))
	require.Nil(t, ctx.Value(authutil.ContextTokenStringKey))
	err, _ := authutil.AuthErrorFromContext(ctx)
	require.True(t, status.IsInternalError(err))

	// Don't cache errors.
	fakeAuth.Reset().setNextJwt(t, "", fooJwt)
	ctx = authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "foo"))
	require.Equal(t, fooJwt, ctx.Value(authutil.ContextTokenStringKey))

	// The next auth attempt should be cached.
	fakeAuth.Reset().setNextJwt(t, "", barJwt)
	ctx = authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "foo"))
	require.Equal(t, fooJwt, ctx.Value(authutil.ContextTokenStringKey))

	// But a different API Key should re-remotely-auth
	fakeAuth.Reset().setNextJwt(t, "", barJwt)
	ctx = authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "bar"))
	require.Equal(t, barJwt, ctx.Value(authutil.ContextTokenStringKey))

	// Valid JWTs should be passed through
	fakeAuth.Reset().setNextJwt(t, "", bazJwt)
	ctx = authenticator.AuthenticatedGRPCContext(contextWithJwt(t, bazJwt))
	require.Equal(t, bazJwt, ctx.Value(authutil.ContextTokenStringKey))

	// Invalid JWTs should return an error
	fakeAuth.Reset()
	ctx = authenticator.AuthenticatedGRPCContext(contextWithJwt(t, "baz"))
	require.Nil(t, ctx.Value(authutil.ContextTokenStringKey))
	err, _ = authutil.AuthErrorFromContext(ctx)
	require.NotNil(t, err)
}

func TestAuthContextFromTrustedJWT(t *testing.T) {
	// Reparsing is disabled in the cache proxy, so AuthenticatedUser only
	// works if the claims are stored in the context.
	flags.Set(t, "auth.reparse_jwts", false)
	authenticator, _ := setupES256(t)

	tokenString, err := claims.AssembleJWT(&claims.Claims{UserID: "US1", GroupID: "GR1"}, jwt.SigningMethodES256)
	require.NoError(t, err)
	ctx := authenticator.AuthContextFromTrustedJWT(t.Context(), tokenString)
	require.Equal(t, tokenString, authenticator.TrustedJWTFromAuthContext(ctx))
	user, err := authenticator.AuthenticatedUser(ctx)
	require.NoError(t, err)
	require.Equal(t, "US1", user.GetUserID())
	require.Equal(t, "GR1", user.GetGroupID())

	// JWTs whose claims can't be parsed are still stored in the context.
	ctx = authenticator.AuthContextFromTrustedJWT(t.Context(), "invalid")
	require.Equal(t, "invalid", authenticator.TrustedJWTFromAuthContext(ctx))
	_, err = authenticator.AuthenticatedUser(ctx)
	require.Error(t, err)
}

func TestJwtExpiry(t *testing.T) {
	flags.Set(t, "auth.jwt_duration", 50*time.Second)
	authenticator, fakeAuth := setupES256(t)

	fooJwt := validES256Jwt(t, "foo")
	barJwt := validES256Jwt(t, "bar")
	require.NotEqual(t, fooJwt, barJwt)

	// The JWT minted by the backend should be considered to expire too soon
	// and should not be used.
	fakeAuth.Reset().setNextJwt(t, "", fooJwt)
	ctx := authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "foo"))
	require.Nil(t, ctx.Value(authutil.ContextTokenStringKey))
}

func TestSubdomains(t *testing.T) {
	authenticator, fakeAuth := setupES256(t)

	fooJwt := validES256Jwt(t, "foo")
	barJwt := validES256Jwt(t, "bar")
	bazJwt := validES256Jwt(t, "baz")
	require.NotEqual(t, fooJwt, barJwt)
	require.NotEqual(t, fooJwt, bazJwt)
	require.NotEqual(t, barJwt, bazJwt)

	// Authenticate at foosub.buildbuddy.io with API key foo
	fakeAuth.Reset().setNextJwt(t, "foosub", fooJwt)
	ctx := subdomain.Context(contextWithApiKey(t, "foo"), "foosub")
	ctx = authenticator.AuthenticatedGRPCContext(ctx)
	require.Equal(t, fooJwt, ctx.Value(authutil.ContextTokenStringKey))

	// Ensure that JWT is not cached for a different subdomain
	fakeAuth.Reset().setNextJwt(t, "barsub", barJwt)
	ctx = subdomain.Context(contextWithApiKey(t, "foo"), "barsub")
	ctx = authenticator.AuthenticatedGRPCContext(ctx)
	require.Equal(t, barJwt, ctx.Value(authutil.ContextTokenStringKey))

	// Also ensure API key bar doesn't work for foosub.buildbuddy.io
	fakeAuth.Reset().setNextJwt(t, "foosub", bazJwt)
	ctx = subdomain.Context(contextWithApiKey(t, "bar"), "foosub")
	ctx = authenticator.AuthenticatedGRPCContext(ctx)
	require.Equal(t, bazJwt, ctx.Value(authutil.ContextTokenStringKey))
}

func TestAuthenticateRequestsES256WhenEnabled(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())

	flags.Set(t, "auth.remote.use_es256_jwts", true)
	authenticator, fakeAuth := setup(t)

	fooJwt := validES256Jwt(t, "foo")
	fakeAuth.setPublicKeys([]string{keyPair.PublicKeyPEM})
	fakeAuth.setNextJwt(t, "", fooJwt)
	ctx := contextWithApiKey(t, "foo")
	ctx = authenticator.AuthenticatedGRPCContext(ctx)
	user, err := authenticator.AuthenticatedUser(ctx)
	require.NoError(t, err)
	require.Equal(t, "foo", user.GetUserID())

	req := fakeAuth.getLastAuthRequest()
	require.NotNil(t, req)
	require.Equal(t, authpb.JWTSigningMethod_ES256, req.GetJwtSigningMethod())
}

func TestAuthenticateDoesNotRequestES256WhenDisabled(t *testing.T) {
	// Disable ES256 flag
	flags.Set(t, "auth.remote.use_es256_jwts", false)
	authenticator, fakeAuth := setup(t)

	fooJwt := validJwt(t, "foo")
	fakeAuth.Reset().setNextJwt(t, "", fooJwt)
	ctx := contextWithApiKey(t, "foo")
	authenticator.AuthenticatedGRPCContext(ctx)

	// Verify the request did not include ES256 signing method
	req := fakeAuth.getLastAuthRequest()
	require.NotNil(t, req)
	require.Equal(t, authpb.JWTSigningMethod_UNKNOWN, req.GetJwtSigningMethod())
}

func TestAuthenticatedGRPCContext_HS256(t *testing.T) {
	flags.Set(t, "auth.remote.use_es256_jwts", false)
	authenticator, fakeAuth := setup(t)

	fooJwt := validJwt(t, "foo")
	fakeAuth.setNextJwt(t, "", fooJwt)
	ctx := authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "foo"))
	require.Equal(t, fooJwt, ctx.Value(authutil.ContextTokenStringKey))

	req := fakeAuth.getLastAuthRequest()
	require.NotNil(t, req)
	require.Equal(t, authpb.JWTSigningMethod_UNKNOWN, req.GetJwtSigningMethod())
}

func TestAuthenticatedGRPCContext_ReauthenticatesHS256JWTWhenES256Enabled(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())

	flags.Set(t, "auth.remote.use_es256_jwts", true)
	authenticator, fakeAuth := setup(t)
	fakeAuth.setPublicKeys([]string{keyPair.PublicKeyPEM})

	incomingHS256JWT := validJwt(t, "executor")
	remoteES256JWT := validES256Jwt(t, "foo")
	fakeAuth.setNextJwt(t, "", remoteES256JWT)

	ctx := authenticator.AuthenticatedGRPCContext(contextWithJwt(t, incomingHS256JWT))
	require.Equal(t, remoteES256JWT, ctx.Value(authutil.ContextTokenStringKey))
	user, err := authenticator.AuthenticatedUser(ctx)
	require.NoError(t, err)
	require.Equal(t, "foo", user.GetUserID())

	req := fakeAuth.getLastAuthRequest()
	require.NotNil(t, req)
	require.Equal(t, authpb.JWTSigningMethod_ES256, req.GetJwtSigningMethod())
}

func TestES256KeysCached(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())

	flags.Set(t, "auth.remote.use_es256_jwts", true)
	flags.Set(t, "auth.remote.key_refresh_interval", time.Hour)
	authenticator, fakeAuth := setup(t)

	fakeAuth.setPublicKeys([]string{keyPair.PublicKeyPEM})

	// Perform the first authentication; keys must be available.
	fakeAuth.setNextJwt(t, "", validES256Jwt(t, "foo"))
	ctx := authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "foo"))
	user, err := authenticator.AuthenticatedUser(ctx)
	require.NoError(t, err)
	require.Equal(t, "foo", user.GetUserID())
	publicKeysCallsAfterFirstAuth := fakeAuth.getPublicKeysCalls()

	// Second authentication with a different API key should use cached keys.
	fakeAuth.setNextJwt(t, "", validES256Jwt(t, "bar"))
	ctx = authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "bar"))
	user, err = authenticator.AuthenticatedUser(ctx)
	require.NoError(t, err)
	require.Equal(t, "bar", user.GetUserID())
	require.Equal(t, publicKeysCallsAfterFirstAuth, fakeAuth.getPublicKeysCalls())
}

func TestES256KeysBackgroundRefresh(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())

	flags.Set(t, "auth.remote.use_es256_jwts", true)
	flags.Set(t, "auth.remote.key_refresh_interval", 10*time.Millisecond)
	_, fakeAuth := setup(t)
	initial := fakeAuth.getPublicKeysCalls()
	require.Greater(t, initial, 0)

	// Creation should've triggered a key fetch
	fakeAuth.setPublicKeys([]string{keyPair.PublicKeyPEM})

	// Ensure a background refresh occurs.
	require.Eventually(t, func() bool {
		return fakeAuth.getPublicKeysCalls() > initial
	}, time.Second, 5*time.Millisecond)
}

func TestES256KeysBackgroundRefreshError(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())

	flags.Set(t, "auth.remote.use_es256_jwts", true)
	flags.Set(t, "auth.remote.key_refresh_interval", 10*time.Millisecond)
	authenticator, fakeAuth := setup(t)

	fakeAuth.setPublicKeys([]string{keyPair.PublicKeyPEM})

	// First authentication fetches keys synchronously.
	fakeAuth.setNextJwt(t, "", validES256Jwt(t, "foo"))
	ctx := authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "foo"))
	user, err := authenticator.AuthenticatedUser(ctx)
	require.NoError(t, err)
	require.Equal(t, "foo", user.GetUserID())
	initialCalls := fakeAuth.getPublicKeysCalls()

	// Make background refreshes fail.
	fakeAuth.setPublicKeysErr(status.InternalError("server error"))
	require.Eventually(t, func() bool {
		return fakeAuth.getPublicKeysCalls() > initialCalls
	}, time.Second, 5*time.Millisecond)

	// Restore working keys so the fake service doesn't interfere further.
	fakeAuth.setPublicKeys([]string{keyPair.PublicKeyPEM})

	// Authentication should still work because the old cached keys are
	// preserved on background refresh failure.
	fakeAuth.setNextJwt(t, "", validES256Jwt(t, "bar"))
	ctx = authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "bar"))
	user, err = authenticator.AuthenticatedUser(ctx)
	require.NoError(t, err)
	require.Equal(t, "bar", user.GetUserID())
}

func TestHS256ReauthResultIsCached(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())

	flags.Set(t, "auth.remote.use_es256_jwts", true)
	authenticator, fakeAuth := setup(t)
	fakeAuth.setPublicKeys([]string{keyPair.PublicKeyPEM})

	incomingHS256JWT := validJwt(t, "executor")
	remoteES256JWT := validES256Jwt(t, "foo")
	fakeAuth.setNextJwt(t, "", remoteES256JWT)

	// First request with HS256 JWT should trigger a remote Authenticate RPC.
	ctx := authenticator.AuthenticatedGRPCContext(contextWithJwt(t, incomingHS256JWT))
	require.Equal(t, remoteES256JWT, ctx.Value(authutil.ContextTokenStringKey))
	require.Equal(t, 1, fakeAuth.getAuthenticateCalls())

	// Second request with the same HS256 JWT should use the cached result.
	ctx = authenticator.AuthenticatedGRPCContext(contextWithJwt(t, incomingHS256JWT))
	require.Equal(t, remoteES256JWT, ctx.Value(authutil.ContextTokenStringKey))
	require.Equal(t, 1, fakeAuth.getAuthenticateCalls())
}

func TestAuthFailureCacheIsPerSubdomain(t *testing.T) {
	flags.Set(t, "auth.remote.cache_auth_failures", true)
	authenticator, fakeAuth := setupES256(t)

	fakeAuth.setNextErr(t, "foosub", status.UnauthenticatedError("bad key"))
	ctx := subdomain.Context(contextWithApiKey(t, "foo"), "foosub")
	ctx = authenticator.AuthenticatedGRPCContext(ctx)
	err, _ := authutil.AuthErrorFromContext(ctx)
	require.True(t, status.IsUnauthenticatedError(err), "got %v", err)
	require.Equal(t, 1, fakeAuth.getAuthenticateCalls())

	// The same key on another subdomain is authenticated separately.
	fooJwt := validES256Jwt(t, "foo")
	fakeAuth.setNextJwt(t, "barsub", fooJwt)
	ctx = subdomain.Context(contextWithApiKey(t, "foo"), "barsub")
	ctx = authenticator.AuthenticatedGRPCContext(ctx)
	require.Equal(t, fooJwt, ctx.Value(authutil.ContextTokenStringKey))
	require.Equal(t, 2, fakeAuth.getAuthenticateCalls())

	// The failure for the first subdomain is still cached.
	ctx = subdomain.Context(contextWithApiKey(t, "foo"), "foosub")
	ctx = authenticator.AuthenticatedGRPCContext(ctx)
	err, _ = authutil.AuthErrorFromContext(ctx)
	require.True(t, status.IsUnauthenticatedError(err), "got %v", err)
	require.Equal(t, 2, fakeAuth.getAuthenticateCalls())
}

func TestAuthFailureCache(t *testing.T) {
	for _, test := range []struct {
		name        string
		enabled     bool
		err         error
		wantCached  bool
		wantIsError func(error) bool
	}{
		{name: "unauthenticated cached", enabled: true, err: status.UnauthenticatedError("bad key"), wantCached: true, wantIsError: status.IsUnauthenticatedError},
		{name: "permission denied cached", enabled: true, err: status.PermissionDeniedError("denied"), wantCached: true, wantIsError: status.IsPermissionDeniedError},
		{name: "unavailable not cached", enabled: true, err: status.UnavailableError("down"), wantIsError: status.IsUnavailableError},
		{name: "deadline exceeded not cached", enabled: true, err: status.DeadlineExceededError("slow"), wantIsError: status.IsDeadlineExceededError},
		{name: "unauthenticated not cached when disabled", enabled: false, err: status.UnauthenticatedError("bad key"), wantIsError: status.IsUnauthenticatedError},
	} {
		t.Run(test.name, func(t *testing.T) {
			flags.Set(t, "auth.remote.cache_auth_failures", test.enabled)
			authenticator, fakeAuth := setupES256(t)

			fakeAuth.setNextErr(t, "", test.err)
			ctx := authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "foo"))
			err, _ := authutil.AuthErrorFromContext(ctx)
			require.True(t, test.wantIsError(err), "got %v", err)
			require.Equal(t, 1, fakeAuth.getAuthenticateCalls())

			// A later request is served from the failure cache if the error
			// was cacheable; otherwise it reaches the auth service again.
			fooJwt := validES256Jwt(t, "foo")
			fakeAuth.setNextJwt(t, "", fooJwt)
			ctx = authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "foo"))
			if test.wantCached {
				require.Nil(t, ctx.Value(authutil.ContextTokenStringKey))
				err, _ = authutil.AuthErrorFromContext(ctx)
				require.True(t, test.wantIsError(err), "got %v", err)
				require.Equal(t, 1, fakeAuth.getAuthenticateCalls())
			} else {
				require.Equal(t, fooJwt, ctx.Value(authutil.ContextTokenStringKey))
				require.Equal(t, 2, fakeAuth.getAuthenticateCalls())
			}
		})
	}
}

func TestAuthFailureCacheExpiresAndIsPerKey(t *testing.T) {
	flags.Set(t, "auth.remote.cache_auth_failures", true)
	clock := clockwork.NewFakeClock()
	te := testenv.GetTestEnv(t)
	te.SetClock(clock)
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())
	authenticator, fakeAuth := setupWithEnv(t, te)

	fakeAuth.setNextErr(t, "", status.UnauthenticatedError("bad key"))
	ctx := authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "bad"))
	require.Nil(t, ctx.Value(authutil.ContextTokenStringKey))
	require.Equal(t, 1, fakeAuth.getAuthenticateCalls())

	// A different key is not affected by the cached failure.
	goodJwt := validES256Jwt(t, "good")
	fakeAuth.setNextJwt(t, "", goodJwt)
	ctx = authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "good"))
	require.Equal(t, goodJwt, ctx.Value(authutil.ContextTokenStringKey))
	require.Equal(t, 2, fakeAuth.getAuthenticateCalls())

	// The failure is cached until the TTL passes.
	clock.Advance(authFailureCacheTTL - time.Second)
	ctx = authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "bad"))
	require.Nil(t, ctx.Value(authutil.ContextTokenStringKey))
	require.Equal(t, 2, fakeAuth.getAuthenticateCalls())

	clock.Advance(2 * time.Second)
	fakeAuth.setNextJwt(t, "", goodJwt)
	ctx = authenticator.AuthenticatedGRPCContext(contextWithApiKey(t, "bad"))
	require.Equal(t, goodJwt, ctx.Value(authutil.ContextTokenStringKey))
	require.Equal(t, 3, fakeAuth.getAuthenticateCalls())
}
