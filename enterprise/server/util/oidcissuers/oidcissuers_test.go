package oidcissuers

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/golang-jwt/jwt/v4"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
)

func TestCache_ConcurrentRequestsShareOneLookup(t *testing.T) {
	issuer := newFakeIssuer(t)
	cache, _ := newTestCache(t, issuer)

	// Hold the first lookup open while other requests arrive.
	release := make(chan struct{})
	issuer.beforeDiscovery = func() { <-release }
	const n = 20
	issuers := make([]*Issuer, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			issuers[i], errs[i] = cache.Get(context.Background(), issuer.URL, "")
		})
	}
	require.Eventually(t, func() bool { return issuer.discoveries.Load() > 0 }, 10*time.Second, time.Millisecond)
	close(release)
	wg.Wait()

	for i := range n {
		require.NoError(t, errs[i])
		require.Same(t, issuers[0], issuers[i])
	}
	require.EqualValues(t, 1, issuer.discoveries.Load())
}

// fakeIssuer is an HTTPS server that serves a discovery document and keys.
type fakeIssuer struct {
	*httptest.Server
	key *ecdsa.PrivateKey

	// discoveryStatus and jwksURI override the discovery response.
	discoveryStatus int
	jwksURI         string
	beforeDiscovery func()
	// jwksStatus overrides the status of the key set response.
	jwksStatus atomic.Int32
	// extraKeys are served before key in the key set.
	extraKeys []map[string]string

	discoveries atomic.Int32
	jwksFetches atomic.Int32
}

func newFakeIssuer(t *testing.T) *fakeIssuer {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	f := &fakeIssuer{key: key, discoveryStatus: http.StatusOK}
	f.jwksStatus.Store(http.StatusOK)
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		f.discoveries.Add(1)
		if f.beforeDiscovery != nil {
			f.beforeDiscovery()
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(f.discoveryStatus)
		json.NewEncoder(w).Encode(map[string]any{
			"issuer":                                f.URL,
			"jwks_uri":                              f.jwksURI,
			"id_token_signing_alg_values_supported": []string{"ES256"},
		})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, r *http.Request) {
		f.jwksFetches.Add(1)
		if s := int(f.jwksStatus.Load()); s != http.StatusOK {
			w.WriteHeader(s)
			return
		}
		coord := func(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }
		w.Header().Set("Content-Type", "application/json")
		keys := append(slices.Clone(f.extraKeys), map[string]string{
			"kty": "EC", "crv": "P-256", "alg": "ES256", "use": "sig", "kid": "key1",
			"x": coord(f.key.X.FillBytes(make([]byte, 32))),
			"y": coord(f.key.Y.FillBytes(make([]byte, 32))),
		})
		json.NewEncoder(w).Encode(map[string]any{"keys": keys})
	})
	f.Server = httptest.NewTLSServer(mux)
	t.Cleanup(f.Close)
	f.jwksURI = f.URL + "/jwks"
	return f
}

// newTestCache returns a cache that trusts the issuer's TLS certificate,
// which all httptest servers share.
func newTestCache(t *testing.T, issuer *fakeIssuer) (*Cache, *clockwork.FakeClock) {
	clock := clockwork.NewFakeClock()
	cache, err := New(clock, Options{Name: "test", HTTPClient: issuer.Client()})
	require.NoError(t, err)
	return cache, clock
}

func TestCache_RequiresName(t *testing.T) {
	_, err := New(clockwork.NewFakeClock(), Options{})
	require.True(t, status.IsInvalidArgumentError(err), "got %v", err)
}

func TestCache_RefreshesKeysInBackground(t *testing.T) {
	issuer := newFakeIssuer(t)
	cache, clock := newTestCache(t, issuer)
	ctx := context.Background()

	iss1, err := cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)

	clock.Advance(keyRefreshInterval - time.Minute)
	iss2, err := cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	require.Same(t, iss1, iss2)
	require.EqualValues(t, 1, issuer.discoveries.Load())
	require.EqualValues(t, 1, issuer.jwksFetches.Load())

	// The issuer replaces its key.
	oldKey := issuer.key
	newKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	issuer.key = newKey

	// Once the keys are due, callers keep getting the current keys while new
	// ones are fetched in the background.
	clock.Advance(time.Minute)
	iss2, err = cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	require.Same(t, iss1, iss2)
	var refreshed *Issuer
	require.Eventually(t, func() bool {
		refreshed, err = cache.Get(ctx, issuer.URL, "")
		return err == nil && refreshed != iss1
	}, 10*time.Second, time.Millisecond)
	require.EqualValues(t, 2, issuer.discoveries.Load())
	require.EqualValues(t, 2, issuer.jwksFetches.Load())

	require.NoError(t, verify(refreshed, issuer.URL, newKey))
	require.Error(t, verify(refreshed, issuer.URL, oldKey))

	// The refresh restarted maxKeyAge. Make further refreshes fail, so only
	// that refresh keeps the keys cached.
	issuer.jwksStatus.Store(http.StatusInternalServerError)

	// The first keys would have expired by now, maxKeyAge after the first
	// fetch.
	clock.Advance(maxKeyAge - keyRefreshInterval)
	iss2, err = cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	require.Same(t, refreshed, iss2)
	// Wait for the failed refresh that the Get started.
	require.Eventually(t, func() bool { return issuer.jwksFetches.Load() == 3 }, 10*time.Second, time.Millisecond)

	// The refreshed keys expire maxKeyAge after the refresh.
	clock.Advance(keyRefreshInterval)
	_, err = cache.Get(ctx, issuer.URL, "")
	require.True(t, status.IsUnavailableError(err), "got %v", err)
}

func TestCache_KeepsKeysWhileRefreshFails(t *testing.T) {
	issuer := newFakeIssuer(t)
	cache, clock := newTestCache(t, issuer)
	ctx := context.Background()

	iss1, err := cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	issuer.jwksStatus.Store(http.StatusInternalServerError)

	clock.Advance(keyRefreshInterval)
	iss2, err := cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	require.Same(t, iss1, iss2)
	require.Eventually(t, func() bool { return issuer.jwksFetches.Load() == 2 }, 10*time.Second, time.Millisecond)

	// A failed refresh is retried after a short wait.
	clock.Advance(keyRefreshRetryInterval)
	iss2, err = cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	require.Same(t, iss1, iss2)
	require.Eventually(t, func() bool { return issuer.jwksFetches.Load() == 3 }, 10*time.Second, time.Millisecond)
	require.NoError(t, verify(iss2, issuer.URL, issuer.key))

	// Keys that haven't been fetched successfully for maxKeyAge are dropped.
	clock.Advance(maxKeyAge - keyRefreshInterval - keyRefreshRetryInterval - time.Second)
	iss2, err = cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	require.Same(t, iss1, iss2)
	clock.Advance(time.Second)
	_, err = cache.Get(ctx, issuer.URL, "")
	require.True(t, status.IsUnavailableError(err), "got %v", err)

	issuer.jwksStatus.Store(http.StatusOK)
	iss2, err = cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	require.NotSame(t, iss1, iss2)
}

func TestCache_RefetchesKeysForUnverifiedToken(t *testing.T) {
	issuer := newFakeIssuer(t)
	cache, clock := newTestCache(t, issuer)
	ctx := context.Background()

	iss, err := cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)

	// The issuer starts signing with a new key before the hourly refresh.
	oldKey := issuer.key
	issuer.key = mustGenerateKey(t)

	// Tokens that don't verify can't make us fetch the keys again until
	// minKeyRefetchInterval after they were fetched.
	clock.Advance(minKeyRefetchInterval - time.Second)
	for range 10 {
		require.Error(t, verify(iss, issuer.URL, issuer.key))
	}
	require.EqualValues(t, 1, issuer.jwksFetches.Load())

	// After that, the keys are fetched again and the token verifies.
	clock.Advance(time.Second)
	require.NoError(t, verify(iss, issuer.URL, issuer.key))
	require.EqualValues(t, 2, issuer.jwksFetches.Load())

	// The fetched keys replace the cached ones.
	refetched, err := cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	require.NotSame(t, iss, refetched)
	require.NoError(t, verify(refetched, issuer.URL, issuer.key))
	require.Error(t, verify(refetched, issuer.URL, oldKey))
	require.EqualValues(t, 2, issuer.jwksFetches.Load())
}

func TestCache_FailedRefetchCountsTowardLimit(t *testing.T) {
	issuer := newFakeIssuer(t)
	cache, clock := newTestCache(t, issuer)
	ctx := context.Background()

	iss, err := cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	issuer.key = mustGenerateKey(t)
	issuer.jwksStatus.Store(http.StatusInternalServerError)

	clock.Advance(minKeyRefetchInterval)
	for range 10 {
		require.Error(t, verify(iss, issuer.URL, issuer.key))
	}
	require.EqualValues(t, 2, issuer.jwksFetches.Load())

	// The failed fetch left the cached keys in place.
	cached, err := cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	require.Same(t, iss, cached)

	issuer.jwksStatus.Store(http.StatusOK)
	clock.Advance(minKeyRefetchInterval)
	require.NoError(t, verify(iss, issuer.URL, issuer.key))
	require.EqualValues(t, 3, issuer.jwksFetches.Load())
}

func mustGenerateKey(t *testing.T) *ecdsa.PrivateKey {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	return key
}

func TestCache_FailuresAreNotCached(t *testing.T) {
	issuer := newFakeIssuer(t)
	cache, _ := newTestCache(t, issuer)
	ctx := context.Background()

	issuer.discoveryStatus = http.StatusInternalServerError
	_, err := cache.Get(ctx, issuer.URL, "")
	require.True(t, status.IsUnavailableError(err), "got %v", err)

	issuer.discoveryStatus = http.StatusOK
	_, err = cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
}

func TestCache_KeysAreFetchedBeforeReturning(t *testing.T) {
	issuer := newFakeIssuer(t)
	cache, _ := newTestCache(t, issuer)

	ctx, cancel := context.WithCancel(context.Background())
	iss, err := cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	cancel()
	require.EqualValues(t, 1, issuer.jwksFetches.Load())

	// Verifying uses the cached keys, without contacting the issuer.
	require.NoError(t, verify(iss, issuer.URL, issuer.key))
	require.EqualValues(t, 1, issuer.jwksFetches.Load())
}

func TestCache_SkipsUnsupportedKeys(t *testing.T) {
	issuer := newFakeIssuer(t)
	issuer.extraKeys = []map[string]string{
		{"kty": "unknown", "kid": "unknown-type"},
		{"kty": "EC", "crv": "secp256k1", "kid": "unsupported-curve", "x": "AA", "y": "AA"},
		{"kty": "OKP", "crv": "X448", "kid": "unsupported-okp-curve", "x": "AA"},
	}
	cache, _ := newTestCache(t, issuer)

	iss, err := cache.Get(context.Background(), issuer.URL, "")
	require.NoError(t, err)
	require.NoError(t, verify(iss, issuer.URL, issuer.key))
}

func TestCache_RejectsKeySetWithoutUsableKeys(t *testing.T) {
	issuer := newFakeIssuer(t)
	// A key set at jwks_url with only an unsupported key.
	keys := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"keys": [{"kty": "unknown", "kid": "unknown-type"}]}`)
	}))
	t.Cleanup(keys.Close)
	cache, _ := newTestCache(t, issuer)

	_, err := cache.Get(context.Background(), issuer.URL, keys.URL)
	require.True(t, status.IsInvalidArgumentError(err), "got %v", err)
}

// verify checks a token from issuerURL, signed with key, using the issuer's
// cached keys.
func verify(iss *Issuer, issuerURL string, key *ecdsa.PrivateKey) error {
	token := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{
		"iss": issuerURL,
		"aud": "buildbuddy",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	token.Header["kid"] = "key1"
	signed, err := token.SignedString(key)
	if err != nil {
		return err
	}
	_, err = iss.Verifier(&oidc.Config{ClientID: "buildbuddy"}).Verify(context.Background(), signed)
	return err
}

func TestCache_JWKSURLIsPartOfKey(t *testing.T) {
	issuer := newFakeIssuer(t)
	// other serves different keys, as if another group's trust rule named the
	// same issuer but pointed jwks_url at a server they control.
	other := newFakeIssuer(t)
	cache, _ := newTestCache(t, issuer)
	ctx := context.Background()

	override, err := cache.Get(ctx, issuer.URL, other.jwksURI)
	require.NoError(t, err)
	require.Zero(t, issuer.discoveries.Load(), "jwks_url should skip discovery")
	discovered, err := cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)

	require.NoError(t, verify(override, issuer.URL, other.key))
	require.Error(t, verify(override, issuer.URL, issuer.key))
	require.NoError(t, verify(discovered, issuer.URL, issuer.key))
	require.Error(t, verify(discovered, issuer.URL, other.key))
}

func TestCache_RestrictsRequests(t *testing.T) {
	ctx := context.Background()
	var httpRequests atomic.Int32
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpRequests.Add(1)
	}))
	defer httpServer.Close()

	t.Run("redirect to http", func(t *testing.T) {
		issuer := newFakeIssuer(t)
		cache, _ := newTestCache(t, issuer)
		redirector := httptest.NewTLSServer(http.RedirectHandler(httpServer.URL, http.StatusFound))
		defer redirector.Close()
		_, err := cache.Get(ctx, redirector.URL, "")
		require.ErrorContains(t, err, "must use https")
	})
	t.Run("http jwks_uri in discovery document", func(t *testing.T) {
		issuer := newFakeIssuer(t)
		issuer.jwksURI = httpServer.URL
		cache, _ := newTestCache(t, issuer)
		_, err := cache.Get(ctx, issuer.URL, "")
		require.ErrorContains(t, err, "must use https")
	})
	t.Run("large response", func(t *testing.T) {
		issuer := newFakeIssuer(t)
		issuer.jwksURI = strings.Repeat("a", 1024*1024)
		cache, _ := newTestCache(t, issuer)
		_, err := cache.Get(ctx, issuer.URL, "")
		require.ErrorContains(t, err, "too large")
	})
	t.Run("long error is truncated", func(t *testing.T) {
		issuer := newFakeIssuer(t)
		issuer.discoveryStatus = http.StatusNotFound
		issuer.jwksURI = strings.Repeat("a", 100*1024)
		cache, _ := newTestCache(t, issuer)
		_, err := cache.Get(ctx, issuer.URL, "")
		require.ErrorContains(t, err, "404")
		require.Less(t, len(err.Error()), 1024)
	})
	t.Run("private IP", func(t *testing.T) {
		// The test environment allows localhost by default.
		flags.Set(t, "http.client.allow_localhost", false)
		issuer := newFakeIssuer(t)
		cache, err := New(clockwork.NewFakeClock(), Options{Name: "test"})
		require.NoError(t, err)
		_, err = cache.Get(ctx, issuer.URL, "")
		require.ErrorContains(t, err, "IP address not allowed")
		require.Zero(t, issuer.discoveries.Load())
	})
	require.Zero(t, httpRequests.Load())
}
