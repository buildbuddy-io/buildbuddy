package oidc_trust

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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

func TestProviderCache_ConcurrentRequestsShareOneLookup(t *testing.T) {
	issuer := newFakeIssuer(t)
	cache, _ := newTestProviderCache(t, issuer)

	// Hold the first lookup open while other requests arrive.
	release := make(chan struct{})
	issuer.beforeDiscovery = func() { <-release }
	const n = 20
	providers := make([]*oidc.Provider, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			providers[i], errs[i] = cache.Get(context.Background(), issuer.URL, "")
		})
	}
	require.Eventually(t, func() bool { return issuer.discoveries.Load() > 0 }, 10*time.Second, time.Millisecond)
	close(release)
	wg.Wait()

	for i := range n {
		require.NoError(t, errs[i])
		require.Same(t, providers[0], providers[i])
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

	discoveries atomic.Int32
}

func newFakeIssuer(t *testing.T) *fakeIssuer {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	f := &fakeIssuer{key: key, discoveryStatus: http.StatusOK}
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
		coord := func(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]string{{
				"kty": "EC", "crv": "P-256", "alg": "ES256", "use": "sig", "kid": "key1",
				"x": coord(f.key.X.FillBytes(make([]byte, 32))),
				"y": coord(f.key.Y.FillBytes(make([]byte, 32))),
			}},
		})
	})
	f.Server = httptest.NewTLSServer(mux)
	t.Cleanup(f.Close)
	f.jwksURI = f.URL + "/jwks"
	return f
}

// newProviderCache returns a cache that trusts the issuer's TLS certificate,
// which all httptest servers share.
func newTestProviderCache(t *testing.T, issuer *fakeIssuer) (*ProviderCache, *clockwork.FakeClock) {
	clock := clockwork.NewFakeClock()
	cache, err := newProviderCache(issuer.Client(), clock)
	require.NoError(t, err)
	return cache, clock
}

func TestProviderCache_CachesUntilTTL(t *testing.T) {
	issuer := newFakeIssuer(t)
	cache, clock := newTestProviderCache(t, issuer)
	ctx := context.Background()

	p1, err := cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	// URLs that normalize to the same issuer share an entry.
	p2, err := cache.Get(ctx, " "+strings.Replace(issuer.URL, "https", "HTTPS", 1), "")
	require.NoError(t, err)
	require.Same(t, p1, p2)
	require.EqualValues(t, 1, issuer.discoveries.Load())

	// Reading the provider doesn't extend its TTL, so it expires an hour after
	// it was fetched even though it's used throughout.
	for range 5 {
		clock.Advance(10 * time.Minute)
		p, err := cache.Get(ctx, issuer.URL, "")
		require.NoError(t, err)
		require.Same(t, p1, p)
	}
	require.EqualValues(t, 1, issuer.discoveries.Load())

	clock.Advance(10 * time.Minute)
	p3, err := cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	require.NotSame(t, p1, p3)
	require.EqualValues(t, 2, issuer.discoveries.Load())
}

func TestProviderCache_FailuresAreNotCached(t *testing.T) {
	issuer := newFakeIssuer(t)
	cache, _ := newTestProviderCache(t, issuer)
	ctx := context.Background()

	issuer.discoveryStatus = http.StatusInternalServerError
	_, err := cache.Get(ctx, issuer.URL, "")
	require.True(t, status.IsUnavailableError(err), "got %v", err)

	issuer.discoveryStatus = http.StatusOK
	_, err = cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
}

func TestProviderCache_ProviderOutlivesRequest(t *testing.T) {
	issuer := newFakeIssuer(t)
	cache, _ := newTestProviderCache(t, issuer)

	ctx, cancel := context.WithCancel(context.Background())
	p, err := cache.Get(ctx, issuer.URL, "")
	require.NoError(t, err)
	cancel()

	// Keys are first fetched here, after the request that created the provider
	// is done.
	require.NoError(t, verify(p, issuer.URL, issuer.key))
}

// verify checks a token from issuerURL, signed with key, using the provider.
func verify(p *oidc.Provider, issuerURL string, key *ecdsa.PrivateKey) error {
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
	_, err = p.Verifier(&oidc.Config{ClientID: "buildbuddy"}).Verify(context.Background(), signed)
	return err
}

func TestProviderCache_JWKSURLIsPartOfKey(t *testing.T) {
	issuer := newFakeIssuer(t)
	// other serves different keys, as if another group's trust rule named the
	// same issuer but pointed jwks_url at a server they control.
	other := newFakeIssuer(t)
	cache, _ := newTestProviderCache(t, issuer)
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

func TestProviderCache_RestrictsRequests(t *testing.T) {
	ctx := context.Background()
	var httpRequests atomic.Int32
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpRequests.Add(1)
	}))
	defer httpServer.Close()

	t.Run("redirect to http", func(t *testing.T) {
		issuer := newFakeIssuer(t)
		cache, _ := newTestProviderCache(t, issuer)
		redirector := httptest.NewTLSServer(http.RedirectHandler(httpServer.URL, http.StatusFound))
		defer redirector.Close()
		_, err := cache.Get(ctx, redirector.URL, "")
		require.ErrorContains(t, err, "must use https")
	})
	t.Run("http jwks_uri in discovery document", func(t *testing.T) {
		issuer := newFakeIssuer(t)
		issuer.jwksURI = httpServer.URL
		cache, _ := newTestProviderCache(t, issuer)
		p, err := cache.Get(ctx, issuer.URL, "")
		require.NoError(t, err)
		require.ErrorContains(t, verify(p, issuer.URL, issuer.key), "must use https")
	})
	t.Run("large response", func(t *testing.T) {
		issuer := newFakeIssuer(t)
		issuer.jwksURI = strings.Repeat("a", 1024*1024)
		cache, _ := newTestProviderCache(t, issuer)
		_, err := cache.Get(ctx, issuer.URL, "")
		require.ErrorContains(t, err, "too large")
	})
	t.Run("long error is truncated", func(t *testing.T) {
		issuer := newFakeIssuer(t)
		issuer.discoveryStatus = http.StatusNotFound
		issuer.jwksURI = strings.Repeat("a", 100*1024)
		cache, _ := newTestProviderCache(t, issuer)
		_, err := cache.Get(ctx, issuer.URL, "")
		require.ErrorContains(t, err, "404")
		require.Less(t, len(err.Error()), 1024)
	})
	t.Run("private IP", func(t *testing.T) {
		// The test environment allows localhost by default.
		flags.Set(t, "http.client.allow_localhost", false)
		issuer := newFakeIssuer(t)
		cache, err := NewProviderCache(clockwork.NewFakeClock())
		require.NoError(t, err)
		_, err = cache.Get(ctx, issuer.URL, "")
		require.ErrorContains(t, err, "IP address not allowed")
		require.Zero(t, issuer.discoveries.Load())
	})
	require.Zero(t, httpRequests.Load())
}
