package auth_service

import (
	"context"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testgrpc"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testkeys"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/golang-jwt/jwt/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	authpb "github.com/buildbuddy-io/buildbuddy/proto/auth"
)

func newTestService(t *testing.T, users map[string]interfaces.UserInfo) AuthService {
	t.Helper()
	env := real_environment.NewBatchEnv()
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, users))
	return New(env)
}

func contextWithApiKey(t *testing.T, key string) context.Context {
	ctx := metadata.AppendToOutgoingContext(t.Context(), authutil.APIKeyHeader, key)
	return testgrpc.OutgoingToIncomingContext(t, ctx)
}

func TestAuthenticateNoCreds(t *testing.T) {
	service := newTestService(t, testauth.TestUsers("foo", "bar"))
	_, err := service.Authenticate(t.Context(), &authpb.AuthenticateRequest{})
	assert.True(t, status.IsUnauthenticatedError(err))
}

func TestAuthenticate(t *testing.T) {
	service := newTestService(t, testauth.TestUsers("foo", "bar"))
	resp, err := service.Authenticate(contextWithApiKey(t, "foo"), &authpb.AuthenticateRequest{})
	assert.NoError(t, err)
	assert.NotEqual(t, 0, len(*resp.Jwt))
}

func TestAuthenticate_HS256SigningMethod(t *testing.T) {
	service := newTestService(t, testauth.TestUsers("foo", "bar"))
	resp, err := service.Authenticate(contextWithApiKey(t, "foo"),
		&authpb.AuthenticateRequest{})
	assert.NoError(t, err)
	assert.NotEqual(t, 0, len(*resp.Jwt))
	expectedJwt := resp.Jwt

	resp, err = service.Authenticate(contextWithApiKey(t, "foo"),
		&authpb.AuthenticateRequest{
			JwtSigningMethod: authpb.JWTSigningMethod_HS256.Enum(),
		})
	assert.NoError(t, err)
	assert.NotEqual(t, 0, len(*resp.Jwt))
	assert.Equal(t, expectedJwt, resp.Jwt)
}

func TestAuthenticate_ES256SigningMethod(t *testing.T) {
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())

	service := newTestService(t, testauth.TestUsers("foo", "bar"))

	authResp, err := service.Authenticate(contextWithApiKey(t, "foo"),
		&authpb.AuthenticateRequest{
			JwtSigningMethod: authpb.JWTSigningMethod_ES256.Enum(),
		})
	require.NoError(t, err)
	require.NotEmpty(t, authResp.GetJwt())

	// Get the public key and confirm the JWT can be verified with it
	keysResp, err := service.GetPublicKeys(t.Context(), &authpb.GetPublicKeysRequest{})
	require.NoError(t, err)
	require.Len(t, keysResp.PublicKeys, 1)
	es256PublicKey, err := jwt.ParseECPublicKeyFromPEM([]byte(keysResp.PublicKeys[0].GetKey()))
	require.NoError(t, err)
	token, err := jwt.Parse(authResp.GetJwt(), func(token *jwt.Token) (any, error) {
		if _, ok := token.Method.(*jwt.SigningMethodECDSA); !ok {
			t.Fatalf("unexpected signing method: %v", token.Header["alg"])
		}
		return es256PublicKey, nil
	})
	require.NoError(t, err)
	assert.True(t, token.Valid)
}

func TestAuthenticate_JWTExpirationIsNotExtended(t *testing.T) {
	const jwtKey = "test-jwt-key"
	flags.Set(t, "auth.jwt_key", jwtKey)
	keyPair := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keyPair.PrivateKeyPEM)
	require.NoError(t, claims.Init())

	testUsers := testauth.TestUsers("foo", "GR1")
	service := newTestService(t, testUsers)
	originalClaims := testUsers["foo"].(*claims.Claims)
	originalExpiration := time.Now().Add(time.Hour).Unix()
	originalClaims.ExpiresAt = originalExpiration
	originalJWT, err := jwt.NewWithClaims(jwt.SigningMethodHS256, originalClaims).SignedString([]byte(jwtKey))
	require.NoError(t, err)

	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(authutil.ContextTokenStringKey, originalJWT))
	resp, err := service.Authenticate(ctx, &authpb.AuthenticateRequest{
		JwtSigningMethod: authpb.JWTSigningMethod_ES256.Enum(),
	})
	require.NoError(t, err)

	refreshedClaims := &claims.Claims{}
	_, _, err = new(jwt.Parser).ParseUnverified(resp.GetJwt(), refreshedClaims)
	require.NoError(t, err)
	require.Equal(t, originalExpiration, refreshedClaims.ExpiresAt)
}

func TestAuthenticateWrongCreds(t *testing.T) {
	service := newTestService(t, testauth.TestUsers("foo", "bar"))
	_, err := service.Authenticate(contextWithApiKey(t, "baz"), &authpb.AuthenticateRequest{})
	assert.True(t, status.IsUnauthenticatedError(err))
}

type fakeClientIdentityService struct {
	interfaces.ClientIdentityService
	keys []*authpb.PublicKey
}

func (s *fakeClientIdentityService) PublicKeys() []*authpb.PublicKey {
	return s.keys
}

func TestGetPublicKeys_ClientIdentity(t *testing.T) {
	env := real_environment.NewBatchEnv()
	key := testkeys.GenerateES384KeyPair(t)
	keys := []*authpb.PublicKey{{Key: &key.PublicKeyPEM}}
	env.SetClientIdentityService(&fakeClientIdentityService{keys: keys})

	resp, err := New(env).GetPublicKeys(t.Context(), &authpb.GetPublicKeysRequest{})
	require.NoError(t, err)
	require.Equal(t, keys, resp.GetClientIdentityPublicKeys())
}

func TestGetPublicKeys_NoKeys(t *testing.T) {
	require.NoError(t, claims.Init())
	service := New(real_environment.NewBatchEnv())
	resp, err := service.GetPublicKeys(t.Context(), &authpb.GetPublicKeysRequest{})
	require.NoError(t, err)
	assert.Empty(t, resp.PublicKeys)
}

func TestGetPublicKeys_OnlyOldKey(t *testing.T) {
	keys := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", keys.PrivateKeyPEM)
	require.NoError(t, claims.Init())
	service := New(real_environment.NewBatchEnv())
	resp, err := service.GetPublicKeys(t.Context(), &authpb.GetPublicKeysRequest{})
	require.NoError(t, err)
	require.Len(t, resp.PublicKeys, 1)
	assert.Equal(t, keys.PublicKeyPEM, resp.PublicKeys[0].GetKey())
}

func TestGetPublicKeys_OnlyNewKey(t *testing.T) {
	keys := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.new_jwt_es256_private_key", keys.PrivateKeyPEM)
	require.NoError(t, claims.Init())
	service := New(real_environment.NewBatchEnv())
	resp, err := service.GetPublicKeys(t.Context(), &authpb.GetPublicKeysRequest{})
	require.NoError(t, err)
	require.Len(t, resp.PublicKeys, 1)
	assert.Equal(t, keys.PublicKeyPEM, resp.PublicKeys[0].GetKey())
}

func TestGetPublicKeys_BothKeys(t *testing.T) {
	newKeys := testkeys.GenerateES256KeyPair(t)
	oldKeys := testkeys.GenerateES256KeyPair(t)
	flags.Set(t, "auth.jwt_es256_private_key", oldKeys.PrivateKeyPEM)
	flags.Set(t, "auth.new_jwt_es256_private_key", newKeys.PrivateKeyPEM)
	require.NoError(t, claims.Init())
	service := New(real_environment.NewBatchEnv())
	resp, err := service.GetPublicKeys(t.Context(), &authpb.GetPublicKeysRequest{})
	require.NoError(t, err)
	require.Len(t, resp.PublicKeys, 2)

	// New key should come first
	assert.Equal(t, newKeys.PublicKeyPEM, resp.PublicKeys[0].GetKey())
	assert.Equal(t, oldKeys.PublicKeyPEM, resp.PublicKeys[1].GetKey())
}
