package clientidentity

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/random"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/golang-jwt/jwt/v4"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

func newService(t testing.TB, clock clockwork.Clock) *Service {
	key, err := random.RandomString(16)
	require.NoError(t, err)
	flags.Set(t, "app.client_identity.key", string(key))
	si, err := New(clock)
	require.NoError(t, err)
	return si
}

func TestIdentity(t *testing.T) {
	clock := clockwork.NewFakeClock()
	sis := newService(t, clock)

	origin := "space"
	client := "aliens"
	headerValue, err := sis.NewIdentityHeader(&interfaces.ClientIdentity{
		Origin: origin,
		Client: client,
	}, DefaultExpiration)
	require.NoError(t, err)

	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(authutil.ClientIdentityHeaderName, headerValue))
	ctx, err = sis.ValidateIncomingIdentity(ctx)
	require.NoError(t, err)

	si, err := sis.IdentityFromContext(ctx)
	require.NoError(t, err)
	require.Equal(t, origin, si.Origin)
	require.Equal(t, client, si.Client)
}

func TestDuplicateHeaders(t *testing.T) {
	clock := clockwork.NewFakeClock()
	sis := newService(t, clock)

	origin := "space"
	client := "aliens"
	headerValue, err := sis.NewIdentityHeader(&interfaces.ClientIdentity{
		Origin: origin,
		Client: client,
	}, DefaultExpiration)
	require.NoError(t, err)

	headers := metadata.Pairs(
		authutil.ClientIdentityHeaderName, headerValue,
		authutil.ClientIdentityHeaderName, headerValue)
	ctx := metadata.NewIncomingContext(t.Context(), headers)
	ctx, err = sis.ValidateIncomingIdentity(ctx)
	require.NoError(t, err)

	si, err := sis.IdentityFromContext(ctx)
	require.NoError(t, err)
	require.Equal(t, origin, si.Origin)
	require.Equal(t, client, si.Client)
}

func TestMultipleHeaders(t *testing.T) {
	clock := clockwork.NewFakeClock()
	sis := newService(t, clock)

	headers := metadata.Pairs(
		authutil.ClientIdentityHeaderName, "value1",
		authutil.ClientIdentityHeaderName, "value2")
	ctx := metadata.NewIncomingContext(t.Context(), headers)
	_, err := sis.ValidateIncomingIdentity(ctx)
	require.Error(t, err)
	require.True(t, status.IsPermissionDeniedError(err))
}

func TestStaleIdentity(t *testing.T) {
	clock := clockwork.NewFakeClock()
	sis := newService(t, clock)
	jwt.TimeFunc = func() time.Time {
		return clock.Now()
	}
	t.Cleanup(func() {
		jwt.TimeFunc = time.Now
	})

	origin := "space"
	client := "aliens"
	headerValue, err := sis.NewIdentityHeader(&interfaces.ClientIdentity{
		Origin: origin,
		Client: client,
	}, DefaultExpiration)
	require.NoError(t, err)

	clock.Advance(DefaultExpiration + time.Second)

	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(authutil.ClientIdentityHeaderName, headerValue))
	_, err = sis.ValidateIncomingIdentity(ctx)
	require.Error(t, err)
}

func TestRequired(t *testing.T) {
	flags.Set(t, "app.client_identity.required", true)

	clock := clockwork.NewFakeClock()
	sis := newService(t, clock)

	origin := "space"
	client := "aliens"
	headerValue, err := sis.NewIdentityHeader(&interfaces.ClientIdentity{
		Origin: origin,
		Client: client,
	}, DefaultExpiration)
	require.NoError(t, err)

	headers := metadata.Pairs(
		authutil.ClientIdentityHeaderName, headerValue)
	ctx := metadata.NewIncomingContext(t.Context(), headers)
	_, err = sis.ValidateIncomingIdentity(ctx)
	require.NoError(t, err)

	ctx = metadata.NewIncomingContext(t.Context(), nil)
	_, err = sis.ValidateIncomingIdentity(ctx)
	require.Error(t, err)
}

func newServiceWithKeys(t testing.TB, clock clockwork.Clock, signingKey, additionalVerificationKey string) *Service {
	flags.Set(t, "app.client_identity.key", signingKey)
	flags.Set(t, "app.client_identity.additional_verification_key", additionalVerificationKey)
	si, err := New(clock)
	require.NoError(t, err)
	return si
}

func TestAdditionalVerificationKey(t *testing.T) {
	clock := clockwork.NewFakeClock()
	// Commas are preserved in both key flags.
	oldKey := "old,key"
	newKey := "new,key"

	oldSigner := newServiceWithKeys(t, clock, oldKey, "")
	newSigner := newServiceWithKeys(t, clock, newKey, "")
	// Rotation phase 1: still signing with the old key, new key trusted.
	oldSignerTrustingNew := newServiceWithKeys(t, clock, oldKey, newKey)
	// Rotation phase 2: signing with the new key, old key still trusted.
	newSignerTrustingOld := newServiceWithKeys(t, clock, newKey, oldKey)

	identity := &interfaces.ClientIdentity{Origin: "internal", Client: "app"}
	oldSignedHeader, err := oldSigner.NewIdentityHeader(identity, DefaultExpiration)
	require.NoError(t, err)
	newSignedHeader, err := newSigner.NewIdentityHeader(identity, DefaultExpiration)
	require.NoError(t, err)

	for _, tc := range []struct {
		name        string
		verifier    *Service
		header      string
		expectValid bool
	}{
		{name: "phase1_accepts_old_signed", verifier: oldSignerTrustingNew, header: oldSignedHeader, expectValid: true},
		{name: "phase1_accepts_new_signed", verifier: oldSignerTrustingNew, header: newSignedHeader, expectValid: true},
		{name: "phase2_accepts_old_signed", verifier: newSignerTrustingOld, header: oldSignedHeader, expectValid: true},
		{name: "phase2_accepts_new_signed", verifier: newSignerTrustingOld, header: newSignedHeader, expectValid: true},
		{name: "old_only_rejects_new_signed", verifier: oldSigner, header: newSignedHeader, expectValid: false},
		{name: "new_only_rejects_old_signed", verifier: newSigner, header: oldSignedHeader, expectValid: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(authutil.ClientIdentityHeaderName, tc.header))
			ctx, err := tc.verifier.ValidateIncomingIdentity(ctx)
			if !tc.expectValid {
				require.Error(t, err)
				require.True(t, status.IsPermissionDeniedError(err))
				return
			}
			require.NoError(t, err)
			si, err := tc.verifier.IdentityFromContext(ctx)
			require.NoError(t, err)
			require.Equal(t, identity.Origin, si.Origin)
			require.Equal(t, identity.Client, si.Client)
		})
	}
}

func TestAdditionalVerificationKey_RejectsUnknownKey(t *testing.T) {
	clock := clockwork.NewFakeClock()
	keys := make([]string, 3)
	for i := range keys {
		k, err := random.RandomString(16)
		require.NoError(t, err)
		keys[i] = string(k)
	}

	unknownSigner := newServiceWithKeys(t, clock, keys[2], "")
	header, err := unknownSigner.NewIdentityHeader(&interfaces.ClientIdentity{Origin: "internal", Client: "app"}, DefaultExpiration)
	require.NoError(t, err)

	verifier := newServiceWithKeys(t, clock, keys[0], keys[1])
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(authutil.ClientIdentityHeaderName, header))
	_, err = verifier.ValidateIncomingIdentity(ctx)
	require.Error(t, err)
	require.True(t, status.IsPermissionDeniedError(err))
}

func TestAdditionalVerificationKey_ExpiredTokenReportsExpiry(t *testing.T) {
	clock := clockwork.NewFakeClock()
	jwt.TimeFunc = func() time.Time {
		return clock.Now()
	}
	t.Cleanup(func() {
		jwt.TimeFunc = time.Now
	})

	oldKey, err := random.RandomString(16)
	require.NoError(t, err)
	newKey, err := random.RandomString(16)
	require.NoError(t, err)

	oldSigner := newServiceWithKeys(t, clock, string(oldKey), "")
	header, err := oldSigner.NewIdentityHeader(&interfaces.ClientIdentity{Origin: "internal", Client: "app"}, DefaultExpiration)
	require.NoError(t, err)

	clock.Advance(DefaultExpiration + time.Second)

	// The expired token was signed with a trusted (additional) key; the error
	// should surface the expiry rather than a signature mismatch from the
	// other keys that were tried.
	verifier := newServiceWithKeys(t, clock, string(newKey), string(oldKey))
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(authutil.ClientIdentityHeaderName, header))
	_, err = verifier.ValidateIncomingIdentity(ctx)
	require.Error(t, err)
	require.Contains(t, err.Error(), "expired")
}

func TestClearIdentity(t *testing.T) {
	clock := clockwork.NewFakeClock()
	sis := newService(t, clock)

	headerValue, err := sis.NewIdentityHeader(&interfaces.ClientIdentity{
		Origin: "origin",
		Client: "client",
	}, DefaultExpiration)
	require.NoError(t, err)

	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(authutil.ClientIdentityHeaderName, headerValue))
	ctx, err = sis.ValidateIncomingIdentity(ctx)
	require.NoError(t, err)
	_, err = sis.IdentityFromContext(ctx)
	require.NoError(t, err)

	ctx = ClearIdentity(ctx)
	_, err = sis.IdentityFromContext(ctx)
	require.Error(t, err)
}

func TestAddIdentityToContext_PreservesExisting(t *testing.T) {
	clock := clockwork.NewFakeClock()
	sis := newService(t, clock)

	existingHeader, err := sis.NewIdentityHeader(&interfaces.ClientIdentity{
		Origin: "upstream-origin",
		Client: "upstream",
	}, DefaultExpiration)
	require.NoError(t, err)

	ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs(authutil.ClientIdentityHeaderName, existingHeader))
	ctx, err = sis.AddIdentityToContext(ctx)
	require.NoError(t, err)

	md, ok := metadata.FromOutgoingContext(ctx)
	require.True(t, ok)
	vals := md.Get(authutil.ClientIdentityHeaderName)
	require.Equal(t, 1, len(vals), "expected only the original header")
	require.Equal(t, existingHeader, vals[0])
}

func TestAddIdentityToContext_AddsWhenMissing(t *testing.T) {
	clock := clockwork.NewFakeClock()
	sis := newService(t, clock)
	flags.Set(t, "app.client_identity.client", "local")
	flags.Set(t, "app.client_identity.origin", "local-origin")

	ctx := t.Context()
	ctx, err := sis.AddIdentityToContext(ctx)
	require.NoError(t, err)

	md, ok := metadata.FromOutgoingContext(ctx)
	require.True(t, ok)
	vals := md.Get(authutil.ClientIdentityHeaderName)
	require.Equal(t, 1, len(vals), "expected a new header to be added")
}

func TestCachedIdentityHeader(t *testing.T) {
	clock := clockwork.NewFakeClock()
	sis := newService(t, clock)

	si := &interfaces.ClientIdentity{Origin: "internal", Client: "grpc-proxy"}

	h1, err := sis.CachedIdentityHeader(si)
	require.NoError(t, err)

	// Within the cache TTL, the same header is returned without re-signing
	// (a re-sign at a later time would change the JWT's expiration claim).
	clock.Advance(30 * time.Second)
	h2, err := sis.CachedIdentityHeader(si)
	require.NoError(t, err)
	require.Equal(t, h1, h2)

	// A different identity is cached independently.
	other, err := sis.CachedIdentityHeader(&interfaces.ClientIdentity{Origin: "internal", Client: "app"})
	require.NoError(t, err)
	require.NotEqual(t, h1, other)

	// Past the cache TTL, the header is re-signed.
	clock.Advance(2 * time.Minute)
	h3, err := sis.CachedIdentityHeader(si)
	require.NoError(t, err)
	require.NotEqual(t, h1, h3)

	// The cached header is a valid identity for the requested client.
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(authutil.ClientIdentityHeaderName, h3))
	ctx, err = sis.ValidateIncomingIdentity(ctx)
	require.NoError(t, err)
	got, err := sis.IdentityFromContext(ctx)
	require.NoError(t, err)
	require.Equal(t, "grpc-proxy", got.Client)
	require.Equal(t, "internal", got.Origin)
}

func TestNew_RejectsExpirationBelowCacheWindow(t *testing.T) {
	key, err := random.RandomString(16)
	require.NoError(t, err)
	flags.Set(t, "app.client_identity.key", string(key))

	// A JWT lifetime shorter than the header cache window would let the cache
	// serve an already-expired token, so New must reject it.
	flags.Set(t, "app.client_identity.expiration", 30*time.Second)
	_, err = New(clockwork.NewFakeClock())
	require.Error(t, err)
	require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %v", err)
}

func BenchmarkAddIdentityToContext(b *testing.B) {
	sis := newService(b, clockwork.NewRealClock())

	ctx := b.Context()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := sis.AddIdentityToContext(ctx)
			require.NoError(b, err)
		}
	})
}

func ecKey(t *testing.T, curve elliptic.Curve) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(curve, rand.Reader)
	require.NoError(t, err)
	return k
}

func app(t *testing.T, clock clockwork.Clock) *Service {
	t.Helper()
	der, err := x509.MarshalECPrivateKey(ecKey(t, elliptic.P384()))
	require.NoError(t, err)
	flags.Set(t, "app.client_identity.environment", "dev")
	flags.Set(t, "app.client_identity.private_key", string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der})))
	flags.Set(t, "app.client_identity.client", interfaces.ClientIdentityApp)
	flags.Set(t, "app.client_identity.origin", interfaces.ClientIdentityInternalOrigin)
	s, err := New(clock)
	require.NoError(t, err)
	return s
}

func incoming(t *testing.T, raw string) context.Context {
	return metadata.NewIncomingContext(t.Context(), metadata.Pairs(authutil.ClientIdentityHeaderName, raw))
}

func TestEnvironmentName(t *testing.T) {
	der, err := x509.MarshalECPrivateKey(ecKey(t, elliptic.P384()))
	require.NoError(t, err)
	flags.Set(t, "app.client_identity.private_key", string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der})))
	flags.Set(t, "app.client_identity.client", interfaces.ClientIdentityApp)
	flags.Set(t, "app.client_identity.origin", interfaces.ClientIdentityInternalOrigin)
	for _, env := range []string{"dev", "prod", "us-west1"} {
		flags.Set(t, "app.client_identity.environment", env)
		_, err = New(clockwork.NewFakeClock())
		require.NoError(t, err, env)
	}
	for _, env := range []string{"", "Dev", "1dev", "dev:app", "dev\x00", "dev env"} {
		flags.Set(t, "app.client_identity.environment", env)
		_, err = New(clockwork.NewFakeClock())
		require.True(t, status.IsInvalidArgumentError(err), "%q: %v", env, err)
	}
}

func TestPrivateKeyRequiresClientAndOrigin(t *testing.T) {
	app(t, clockwork.NewFakeClock())
	for _, flag := range []string{"app.client_identity.client", "app.client_identity.origin"} {
		t.Run(flag, func(t *testing.T) {
			flags.Set(t, flag, "")
			_, err := New(clockwork.NewFakeClock())
			require.True(t, status.IsInvalidArgumentError(err), err)
		})
	}
}

func TestP256KeysRejected(t *testing.T) {
	flags.Set(t, "app.client_identity.environment", "dev")
	flags.Set(t, "app.client_identity.client", interfaces.ClientIdentityApp)
	flags.Set(t, "app.client_identity.origin", interfaces.ClientIdentityInternalOrigin)
	k := ecKey(t, elliptic.P256())
	der, err := x509.MarshalECPrivateKey(k)
	require.NoError(t, err)
	flags.Set(t, "app.client_identity.private_key", string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der})))
	_, err = New(clockwork.NewFakeClock())
	require.True(t, status.IsInvalidArgumentError(err), err)
	der, err = x509.MarshalPKIXPublicKey(&k.PublicKey)
	require.NoError(t, err)
	flags.Set(t, "app.client_identity.private_key", "")
	flags.Set(t, "app.client_identity.public_keys", []string{string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))})
	_, err = New(clockwork.NewFakeClock())
	require.True(t, status.IsInvalidArgumentError(err), err)
}

func TestVerifiedTokens(t *testing.T) {
	for _, tc := range []struct{ name, sharedKey string }{
		{"es384-only", ""},
		{"mixed", "shared"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := clockwork.NewFakeClock()
			flags.Set(t, "app.client_identity.key", tc.sharedKey)
			s := app(t, clock)
			raw, err := s.authority.sign(interfaces.ClientIdentity{Client: "executor", Origin: "internal"}, "local:executor", time.Minute)
			require.NoError(t, err)
			for range 2 {
				_, err = s.ValidateIncomingIdentity(incoming(t, raw))
				require.NoError(t, err)
			}
			require.Equal(t, 1, s.verifiedTokens.entries.Len())
			// A cached token still needs its key and still expires.
			_, err = s.verifiedTokens.verify(verificationKeys{}, raw, s.trustDomain, clock.Now())
			require.Error(t, err)
			clock.Advance(time.Minute)
			_, err = s.ValidateIncomingIdentity(incoming(t, raw))
			require.Error(t, err)
		})
	}
}

func TestVerifiedTokensEvictOldest(t *testing.T) {
	clock := clockwork.NewFakeClock()
	s := app(t, clock)
	verified, err := newVerifiedTokens(1)
	require.NoError(t, err)
	var raws []string
	for _, client := range []string{"executor", "app"} {
		raw, err := s.NewIdentityHeader(&interfaces.ClientIdentity{Client: client, Origin: "internal"}, time.Minute)
		require.NoError(t, err)
		_, err = verified.verify(s.publicKeySet, raw, s.trustDomain, clock.Now())
		require.NoError(t, err)
		raws = append(raws, raw)
	}
	// A full cache makes room for the newest token.
	require.False(t, verified.entries.Contains(raws[0]))
	require.True(t, verified.entries.Contains(raws[1]))
}

func TestSigningExperiment(t *testing.T) {
	clock := clockwork.NewFakeClock()
	executor := interfaces.ClientIdentity{Client: "executor", Origin: "internal"}
	alg := func(s *Service) string {
		raw, err := s.NewIdentityHeader(&executor, time.Minute)
		require.NoError(t, err)
		token, _, err := new(jwt.Parser).ParseUnverified(raw, &jwt.RegisteredClaims{})
		require.NoError(t, err)
		return token.Method.Alg()
	}
	// Without the shared key, the private key signs regardless of the experiment.
	require.Equal(t, "ES384", alg(app(t, clock)))
	flags.Set(t, "app.client_identity.key", "legacy")
	s := app(t, clock)
	require.Equal(t, "HS256", alg(s))
	flags.Set(t, "app.client_identity.sign_with_private_key", true)
	require.Equal(t, "ES384", alg(s))
}

func TestKeySeparationAndMigration(t *testing.T) {
	clock := clockwork.NewFakeClock()
	flags.Set(t, "app.client_identity.key", "legacy")
	old, err := New(clock)
	require.NoError(t, err)
	id := &interfaces.ClientIdentity{Client: "executor", Origin: "internal"}
	legacy, err := old.NewIdentityHeader(id, time.Minute)
	require.NoError(t, err)
	flags.Set(t, "app.client_identity.sign_with_private_key", true)
	s := app(t, clock)
	current, err := s.NewIdentityHeader(id, time.Minute)
	require.NoError(t, err)
	for _, raw := range []string{legacy, current} {
		_, err = s.ValidateIncomingIdentity(incoming(t, raw))
		require.NoError(t, err)
	}
	flags.Set(t, "app.client_identity.key", "")
	flags.Set(t, "app.client_identity.private_key", "")
	flags.Set(t, "app.client_identity.public_keys", []string{s.PublicKeys()[0].GetKey()})
	verify, err := New(clock)
	require.NoError(t, err)
	_, err = verify.ValidateIncomingIdentity(incoming(t, current))
	require.NoError(t, err)
	_, err = verify.ValidateIncomingIdentity(incoming(t, legacy))
	require.Error(t, err)
	_, err = verify.NewIdentityHeader(id, time.Minute)
	require.Error(t, err)
	c, err := s.publicKeySet.verify(current, s.trustDomain, clock.Now())
	require.NoError(t, err)
	// A receiver whose clock is slightly behind the app accepts a new token.
	_, err = s.publicKeySet.verify(current, s.trustDomain, clock.Now().Add(-2*time.Second))
	require.NoError(t, err)
	_, err = s.publicKeySet.verify(current, s.trustDomain, clock.Now().Add(-2*clockSkew))
	require.Error(t, err)
	for _, bad := range []string{"aud", "iss", "typ", "key", "alg", "es256", "exp"} {
		copy := *c
		token := jwt.NewWithClaims(jwt.SigningMethodES384, &copy)
		token.Header["kid"], token.Header["typ"] = s.authority.kid, identityType
		var key any = s.authority.key
		switch bad {
		case "aud":
			copy.Audience = jwt.ClaimStrings{"bb:dev:exchange"}
		case "iss":
			copy.Issuer = "bb:prod:app"
		case "typ":
			token.Header["typ"] = "JWT"
		case "key":
			key = ecKey(t, elliptic.P384())
		case "alg":
			token.Method = jwt.SigningMethodHS256
			key = []byte(s.PublicKeys()[0].GetKey())
		case "es256":
			token.Method, key = jwt.SigningMethodES256, ecKey(t, elliptic.P256())
		case "exp":
			copy.ExpiresAt = nil
		}
		token.Header["alg"] = token.Method.Alg()
		raw, err := token.SignedString(key)
		require.NoError(t, err)
		_, err = verify.ValidateIncomingIdentity(incoming(t, raw))
		require.Error(t, err, bad)
	}
}
