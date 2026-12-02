// Package jwtauth authenticates JWTs issued by the app.
package jwtauth

import (
	"context"
	"slices"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/auth"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remoteauth/publickeys"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/golang-jwt/jwt/v4"

	authpb "github.com/buildbuddy-io/buildbuddy/proto/auth"
)

var requireVerifiedJWTs = flag.Bool("executor.require_verified_jwts", false, "If true, only accept JWTs that this executor has verified, and fail at startup if the app's JWT public keys can't be fetched. If false, a JWT is trusted as-is when this executor has no key for its signing method.")

// Authenticator authenticates JWTs. It verifies a JWT's signature when it has
// a key for the JWT's signing method: auth.jwt_key for HS256, if that is set,
// and the app's public keys for ES256.
type Authenticator struct {
	es256Keys func() []claims.VerificationKey
	parser    *claims.ClaimsParser
}

// newAuthenticator returns an Authenticator that verifies ES256-signed JWTs
// with the keys that es256Keys returns at the time.
func newAuthenticator(es256Keys func() []claims.VerificationKey) (*Authenticator, error) {
	a := &Authenticator{es256Keys: es256Keys}
	parser, err := claims.NewClaimsParser(a.keys)
	if err != nil {
		return nil, err
	}
	a.parser = parser
	return a, nil
}

// Register registers a JWTAuthenticator that verifies ES256-signed JWTs with
// the public keys that the app serves.
func Register(env *real_environment.RealEnv, client authpb.AuthServiceClient) error {
	appPublicKeys := publickeys.NewProvider(env.GetServerContext(), client, env.GetClock())
	// If this fails, the refresh loop keeps trying. But if verification is
	// required, every ES256-signed JWT would be rejected until then, so don't
	// start.
	// Once fetched, the keys are kept even if later refreshes fail.
	if err := appPublicKeys.Refresh(); err != nil && *requireVerifiedJWTs {
		return status.WrapError(err, "fetch the app's JWT public keys")
	}
	if err := appPublicKeys.Start(); err != nil {
		return err
	}
	env.GetHealthChecker().RegisterShutdownFunction(func(ctx context.Context) error {
		appPublicKeys.Stop()
		return nil
	})
	a, err := newAuthenticator(appPublicKeys.Keys)
	if err != nil {
		return err
	}
	env.SetJWTAuthenticator(a)
	return nil
}

func (a *Authenticator) keys(ctx context.Context) ([]claims.VerificationKey, error) {
	var keys []claims.VerificationKey
	// auth.jwt_key has a default value, which can't verify JWTs signed by an
	// app that has a real key, so only use it if it was set.
	if claims.IsJWTKeySet() {
		defaultKeys, err := claims.DefaultKeyProvider(ctx)
		if err != nil {
			return nil, err
		}
		keys = defaultKeys
	}
	return append(keys, a.es256Keys()...), nil
}

// AuthContextFromJWT returns a context authenticated as the user that the
// given JWT was issued to. An empty JWT means the user is anonymous.
//
// It returns an error if the JWT fails verification. If there is no key to
// verify the JWT with, the JWT is trusted as-is, unless
// executor.require_verified_jwts is set, in which case that is an error
// too. Only verified claims are stored for claims.ClaimsFromContext. For a
// trusted JWT, ClaimsFromContext still verifies it with the keys it has.
func (a *Authenticator) AuthContextFromJWT(ctx context.Context, tokenString string) (context.Context, error) {
	if tokenString == "" {
		return auth.ContextWithTrustedJWT(ctx, tokenString), nil
	}
	token, _, err := new(jwt.Parser).ParseUnverified(tokenString, &claims.Claims{})
	if err != nil {
		return nil, status.UnauthenticatedErrorf("parse JWT: %s", err)
	}
	keys, err := a.keys(ctx)
	if err != nil {
		return nil, err
	}
	canVerify := slices.ContainsFunc(keys, func(k claims.VerificationKey) bool {
		return k.SigningMethod == token.Method
	})
	if !canVerify {
		if *requireVerifiedJWTs {
			return nil, status.UnauthenticatedErrorf("no key to verify %s-signed JWT", token.Method.Alg())
		}
		return auth.ContextWithTrustedJWT(ctx, tokenString), nil
	}
	c, err := a.parser.Parse(ctx, tokenString)
	if err != nil {
		return nil, status.UnauthenticatedErrorf("verify JWT: %s", err)
	}
	// Store the verified claims so that claims.ClaimsFromContext doesn't
	// verify the JWT again, which it can't do for ES256.
	return claims.AuthContext(auth.ContextWithTrustedJWT(ctx, tokenString), c), nil
}
