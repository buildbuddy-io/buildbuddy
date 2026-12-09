package jwtauth

import (
	"context"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/auth"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/auth_service"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remoteauth/publickeys"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testkeys"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/golang-jwt/jwt/v4"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	authpb "github.com/buildbuddy-io/buildbuddy/proto/auth"
	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
)

const (
	appHS256Key   = "app-hs256-key"
	otherHS256Key = "other-hs256-key"
)

func testClaims(expiresAt time.Time) *claims.Claims {
	return &claims.Claims{
		ExpiresAt: expiresAt.Unix(),
		GroupID:   "GR1",
	}
}

func hs256JWT(t *testing.T, key string, expiresAt time.Time) string {
	tokenString, err := jwt.NewWithClaims(jwt.SigningMethodHS256, testClaims(expiresAt)).SignedString([]byte(key))
	require.NoError(t, err)
	return tokenString
}

func es256JWT(t *testing.T, keyPair *testkeys.ES256KeyPair) string {
	privateKey, err := jwt.ParseECPrivateKeyFromPEM([]byte(keyPair.PrivateKeyPEM))
	require.NoError(t, err)
	tokenString, err := jwt.NewWithClaims(jwt.SigningMethodES256, testClaims(time.Now().Add(time.Hour))).SignedString(privateKey)
	require.NoError(t, err)
	return tokenString
}

// newTestAuthenticator returns an authenticator that has the given ES256 public
// keys.
func newTestAuthenticator(t *testing.T, publicKeys ...string) *Authenticator {
	a, err := newAuthenticator(func() []claims.VerificationKey {
		keys := make([]claims.VerificationKey, 0, len(publicKeys))
		for _, key := range publicKeys {
			keys = append(keys, claims.VerificationKey{Key: key, SigningMethod: jwt.SigningMethodES256})
		}
		return keys
	})
	require.NoError(t, err)
	return a
}

func TestAuthContextFromJWT(t *testing.T) {
	appKeyPair := testkeys.GenerateES256KeyPair(t)
	otherKeyPair := testkeys.GenerateES256KeyPair(t)
	inAnHour := time.Now().Add(time.Hour)
	anHourAgo := time.Now().Add(-time.Hour)

	for _, test := range []struct {
		name string
		// executorJWTKey is the executor's auth.jwt_key. Empty means unset.
		executorJWTKey string
		// appPublicKeys are the ES256 public keys served by the app.
		appPublicKeys   []string
		requireVerified bool
		tokenString     string
		wantErr         bool
		// wantVerified is whether the JWT should be verified, rather than
		// trusted as-is.
		wantVerified bool
	}{
		{
			name:        "HS256 without a key is trusted",
			tokenString: hs256JWT(t, appHS256Key, inAnHour),
		},
		{
			name:            "HS256 without a key is rejected if verification is required",
			requireVerified: true,
			tokenString:     hs256JWT(t, appHS256Key, inAnHour),
			wantErr:         true,
		},
		{
			name:            "HS256 signed with the executor's key is verified",
			executorJWTKey:  appHS256Key,
			requireVerified: true,
			tokenString:     hs256JWT(t, appHS256Key, inAnHour),
			wantVerified:    true,
		},
		{
			name:           "HS256 signed with another key is rejected",
			executorJWTKey: otherHS256Key,
			tokenString:    hs256JWT(t, appHS256Key, inAnHour),
			wantErr:        true,
		},
		{
			name:           "expired JWT is rejected if it can be verified",
			executorJWTKey: appHS256Key,
			tokenString:    hs256JWT(t, appHS256Key, anHourAgo),
			wantErr:        true,
		},
		{
			name:        "expired JWT is trusted if it can't be verified",
			tokenString: hs256JWT(t, appHS256Key, anHourAgo),
		},
		{
			name:        "ES256 without a key is trusted",
			tokenString: es256JWT(t, appKeyPair),
		},
		{
			name:            "ES256 without a key is rejected if verification is required",
			requireVerified: true,
			tokenString:     es256JWT(t, appKeyPair),
			wantErr:         true,
		},
		{
			name:            "ES256 signed with one of the app's keys is verified",
			appPublicKeys:   []string{otherKeyPair.PublicKeyPEM, appKeyPair.PublicKeyPEM},
			requireVerified: true,
			tokenString:     es256JWT(t, appKeyPair),
			wantVerified:    true,
		},
		{
			name:          "ES256 signed with another key is rejected",
			appPublicKeys: []string{otherKeyPair.PublicKeyPEM},
			tokenString:   es256JWT(t, appKeyPair),
			wantErr:       true,
		},
		{
			// A key for one signing method can't verify JWTs signed with the
			// other, so these are trusted like any JWT without a key.
			name:           "HS256 key does not make ES256 verifiable",
			executorJWTKey: appHS256Key,
			tokenString:    es256JWT(t, appKeyPair),
		},
		{
			name:          "ES256 keys do not make HS256 verifiable",
			appPublicKeys: []string{appKeyPair.PublicKeyPEM},
			tokenString:   hs256JWT(t, appHS256Key, inAnHour),
		},
		{
			name:        "malformed JWT is rejected",
			tokenString: "not-a-jwt",
			wantErr:     true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.executorJWTKey != "" {
				flags.Set(t, "auth.jwt_key", test.executorJWTKey)
			}
			flags.Set(t, "executor.require_verified_jwts", test.requireVerified)
			a := newTestAuthenticator(t, test.appPublicKeys...)

			ctx, err := a.AuthContextFromJWT(t.Context(), test.tokenString)

			if test.wantErr {
				isUnauthenticated := status.IsUnauthenticatedError(err)
				require.True(t, isUnauthenticated, "expected Unauthenticated error, got %v", err)
				return
			}
			require.NoError(t, err)
			user, err := auth.UserFromTrustedJWT(ctx)
			require.NoError(t, err)
			groupID := user.GetGroupID()
			require.Equal(t, "GR1", groupID)
			outgoingJWT := ctx.Value(authutil.ContextTokenStringKey)
			require.Equal(t, test.tokenString, outgoingJWT)

			// Only verified claims should be stored in the context. For a
			// trusted JWT, ClaimsFromContext verifies the JWT itself, which
			// fails here since it has no key for the JWT either.
			c, err := claims.ClaimsFromContext(ctx)
			if !test.wantVerified {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			groupID = c.GetGroupID()
			require.Equal(t, "GR1", groupID)
		})
	}
}

// fakeAuthServiceClient serves the given ES256 public keys, or err.
type fakeAuthServiceClient struct {
	authpb.AuthServiceClient
	publicKeys []string
	err        error
}

func (c *fakeAuthServiceClient) GetPublicKeys(ctx context.Context, req *authpb.GetPublicKeysRequest, opts ...grpc.CallOption) (*authpb.GetPublicKeysResponse, error) {
	if c.err != nil {
		return nil, c.err
	}
	rsp := &authpb.GetPublicKeysResponse{}
	for _, key := range c.publicKeys {
		rsp.PublicKeys = append(rsp.PublicKeys, &authpb.PublicKey{Key: new(key)})
	}
	return rsp, nil
}

func TestRegister(t *testing.T) {
	appKeyPair := testkeys.GenerateES256KeyPair(t)
	for _, test := range []struct {
		name            string
		requireVerified bool
		getKeysErr      error
		wantErr         bool
	}{
		{
			name:            "verifies with the app's keys",
			requireVerified: true,
		},
		{
			name:       "starts without the app's keys if verification is not required",
			getKeysErr: status.UnavailableError("app is down"),
		},
		{
			name:            "fails without the app's keys if verification is required",
			requireVerified: true,
			getKeysErr:      status.UnavailableError("app is down"),
			wantErr:         true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			flags.Set(t, "executor.require_verified_jwts", test.requireVerified)
			env := testenv.GetTestEnv(t)
			client := &fakeAuthServiceClient{publicKeys: []string{appKeyPair.PublicKeyPEM}, err: test.getKeysErr}

			err := Register(env, client)

			if test.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			// With the app's keys, the JWT is verified. Without them, it is
			// trusted, since verification isn't required.
			_, err = env.GetJWTAuthenticator().AuthContextFromJWT(t.Context(), es256JWT(t, appKeyPair))
			require.NoError(t, err)
		})
	}
}

func TestTaskJWT_ValidCredentialsReturnOneClaimsValue(t *testing.T) {
	e := setupTaskJWT(t)

	t.Run("valid token yields exactly one Claims value", func(t *testing.T) {
		want := groupClaims("GR1", e.inAnHour)

		ctx, err := e.a.AuthContextFromJWT(t.Context(), appJWT(t, want))

		require.NoError(t, err)
		requireClaims(t, ctx, want)
	})
}

func TestTaskJWT_InvalidCredentialsRejected(t *testing.T) {
	e := setupTaskJWT(t)

	t.Run("token signed by an unknown key is rejected", func(t *testing.T) {
		ctx, err := e.a.AuthContextFromJWT(t.Context(), es256JWT(t, testkeys.GenerateES256KeyPair(t)))

		requireRejected(t, ctx, err)
	})

	t.Run("HS256 token signed with the app's public key is rejected", func(t *testing.T) {
		flags.Set(t, "auth.jwt_key", appHS256Key)

		ctx, err := e.a.AuthContextFromJWT(t.Context(), hs256JWT(t, e.appPublicKey, e.inAnHour))

		requireRejected(t, ctx, err)
		require.ErrorContains(t, err, "incorrect key signing method: HS256")
	})

	t.Run("unsigned token is rejected", func(t *testing.T) {
		tokenString, err := jwt.NewWithClaims(jwt.SigningMethodNone, testClaims(e.inAnHour)).SignedString(jwt.UnsafeAllowNoneSignatureType)
		require.NoError(t, err)

		ctx, err := e.a.AuthContextFromJWT(t.Context(), tokenString)

		requireRejected(t, ctx, err)
	})

	t.Run("expired token is rejected", func(t *testing.T) {
		ctx, err := e.a.AuthContextFromJWT(t.Context(), appJWT(t, testClaims(time.Now().Add(-time.Minute))))

		requireRejected(t, ctx, err)
	})

	t.Run("token accepted once is rejected after it expires", func(t *testing.T) {
		c := testClaims(time.Now().Add(-time.Minute))
		tokenString := appJWT(t, c)
		savedTimeFunc := jwt.TimeFunc
		t.Cleanup(func() { jwt.TimeFunc = savedTimeFunc })
		jwt.TimeFunc = func() time.Time { return time.Now().Add(-time.Hour) }
		// Request 1: valid JWT
		ctx, err := e.a.AuthContextFromJWT(t.Context(), tokenString)
		require.NoError(t, err)
		requireClaims(t, ctx, c)

		// Request 2 (sent to same server): same JWT but expired - should fail auth.
		// This is worth testing because the server carries some
		// state between the requests, such as the claims cache.
		jwt.TimeFunc = savedTimeFunc
		ctx, err = e.a.AuthContextFromJWT(t.Context(), tokenString)
		requireRejected(t, ctx, err)
	})

	t.Run("token is rejected when the app's keys are malformed", func(t *testing.T) {
		a, err := newAppKeysAuthenticator(t, &fakeAuthServiceClient{publicKeys: []string{"not a public key"}})
		require.NoError(t, err)

		ctx, err := a.AuthContextFromJWT(t.Context(), appJWT(t, testClaims(e.inAnHour)))

		requireRejected(t, ctx, err)
		require.ErrorContains(t, err, "verify JWT:")
		require.ErrorContains(t, err, jwt.ErrKeyMustBePEMEncoded.Error())
	})
}

func TestTaskJWT_MissingCredentialsReturnsAnonymousUserError(t *testing.T) {
	setupTaskJWT(t)

	ctx, err := newTestAuthenticator(t).AuthContextFromJWT(t.Context(), "")

	require.NoError(t, err)
	_, err = claims.ClaimsFromContext(ctx)
	require.True(t, authutil.IsAnonymousUserError(err), "expected anonymous user error, got %v", err)
}

type taskJWTEnv struct {
	a            *Authenticator
	appPublicKey string
	inAnHour     time.Time
}

func setupTaskJWT(t *testing.T) *taskJWTEnv {
	flags.Set(t, "executor.require_verified_jwts", true)
	t.Cleanup(func() { require.NoError(t, claims.Init()) })
	flags.Set(t, "auth.jwt_es256_private_key", testkeys.GenerateES256KeyPair(t).PrivateKeyPEM)
	require.NoError(t, claims.Init())
	a, err := newAppKeysAuthenticator(t, appAuthServiceClient{})
	require.NoError(t, err)
	return &taskJWTEnv{
		a:            a,
		appPublicKey: claims.GetES256PublicKeys()[0],
		inAnHour:     time.Now().Add(time.Hour),
	}
}

// appAuthServiceClient serves the keys that the app's AuthService serves.
type appAuthServiceClient struct {
	authpb.AuthServiceClient
}

func (appAuthServiceClient) GetPublicKeys(ctx context.Context, req *authpb.GetPublicKeysRequest, opts ...grpc.CallOption) (*authpb.GetPublicKeysResponse, error) {
	return auth_service.New(nil).GetPublicKeys(ctx, req)
}

func appJWT(t *testing.T, c *claims.Claims) string {
	tokenString, err := claims.AssembleJWT(c, jwt.SigningMethodES256)
	require.NoError(t, err)
	return tokenString
}

func groupClaims(groupID string, expiresAt time.Time) *claims.Claims {
	caps := []cappb.Capability{cappb.Capability_CACHE_WRITE, cappb.Capability_CAS_WRITE}
	c := &claims.Claims{
		APIKeyID:           "AK-" + groupID,
		GroupID:            groupID,
		APIKeyOwnerGroupID: groupID,
		AllowedGroups:      []string{groupID},
		GroupMemberships:   []*interfaces.GroupMembership{{GroupID: groupID, Capabilities: caps}},
		Capabilities:       caps,
	}
	c.ExpiresAt = expiresAt.Unix()
	return c
}

// newAppKeysAuthenticator returns an authenticator that, like Register's, gets
// its ES256 keys from the app through client, and the error from fetching
// them.
func newAppKeysAuthenticator(t *testing.T, client authpb.AuthServiceClient) (*Authenticator, error) {
	provider := publickeys.NewProvider(t.Context(), client, clockwork.NewRealClock())
	refreshErr := provider.Refresh()
	a, err := newAuthenticator(provider.Keys)
	require.NoError(t, err)
	return a, refreshErr
}

func requireClaims(t *testing.T, ctx context.Context, want *claims.Claims) {
	flags.Set(t, "auth.reparse_jwts", false)
	verified, err := claims.ClaimsFromContext(ctx)
	require.NoError(t, err)
	require.Equal(t, want, verified)
	user, err := auth.UserFromTrustedJWT(ctx)
	require.NoError(t, err)
	require.Equal(t, want, user)
}

func requireRejected(t *testing.T, ctx context.Context, err error) {
	require.True(t, status.IsUnauthenticatedError(err), "expected Unauthenticated error, got %v", err)
	require.Nil(t, ctx)
}
