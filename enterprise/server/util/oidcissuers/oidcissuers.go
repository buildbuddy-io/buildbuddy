// Package oidcissuers fetches and caches the public keys that OIDC issuers
// publish, for verifying their tokens.
package oidcissuers

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/http/httpclient"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/third_party/singleflight"
	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/go-jose/go-jose/v4"
	"github.com/jonboulle/clockwork"
)

const (
	// Callers are expected to use a few well-known issuers and some self-hosted
	// ones (such as GitLab).
	maxCachedIssuers = 100

	// How often an issuer's keys are refreshed in the background.
	keyRefreshInterval = 1 * time.Hour

	// How long to wait before retrying a failed refresh.
	keyRefreshRetryInterval = 1 * time.Minute

	// How often a token that none of an issuer's cached keys verify can make us
	// fetch the issuer's keys again, in case the issuer started signing with a
	// new key. Anyone can send tokens that fail to verify, so this limits how
	// many requests they can make us send to the issuer.
	minKeyRefetchInterval = 5 * time.Minute

	// The longest keys can be used without a successful refresh. Past this, tokens
	// from the issuer are rejected until its keys can be fetched again.
	maxKeyAge = 24 * time.Hour

	// keyRefreshTimeout limits a key refresh, which can make
	// two requests: discovery, then keys.
	keyRefreshTimeout = 10 * time.Second

	issuerRequestTimeout   = 10 * time.Second
	maxIssuerResponseBytes = 256 * 1024

	// Failed requests can include the whole response body in the error.
	maxIssuerErrorLength = 512
)

// SigningAlgorithms are the algorithms that issuers can sign tokens with: the
// asymmetric algorithms that go-oidc supports.
var SigningAlgorithms = []string{
	oidc.RS256, oidc.RS384, oidc.RS512,
	oidc.ES256, oidc.ES384, oidc.ES512,
	oidc.PS256, oidc.PS384, oidc.PS512,
	oidc.EdDSA,
}

// Cache caches the public keys used to verify each issuer's tokens. It is safe
// for concurrent use. Concurrent requests for the same issuer share one lookup.
//
// TODO: Cache key lookup failures too.
type Cache struct {
	httpClient *http.Client
	clock      clockwork.Clock
	issuers    lru.LRU[*Issuer]
	lookups    singleflight.Group[string, *Issuer]
	// refetches is separate from lookups because a refetch can return no
	// issuer without an error, which a Get must never return.
	refetches singleflight.Group[string, *Issuer]
}

// Issuer holds the public keys fetched for an OIDC issuer.
type Issuer struct {
	url     string
	jwksURL string
	keys    *oidc.StaticKeySet

	issuerCache *Cache

	// refreshAt is when to refresh the keys, in Unix microseconds.
	refreshAt atomic.Int64

	// refetchAllowedAt is when a token that these keys don't verify may next
	// make us fetch the keys again, in Unix microseconds.
	refetchAllowedAt atomic.Int64
}

// Verifier returns a verifier for tokens from the issuer. If none of the
// cached keys verify a token's signature, the verifier fetches the issuer's
// keys again, at most once every minKeyRefetchInterval, and retries.
func (i *Issuer) Verifier(config *oidc.Config) *oidc.IDTokenVerifier {
	if len(config.SupportedSigningAlgs) == 0 {
		// Without this, go-oidc only accepts RS256.
		cp := *config
		cp.SupportedSigningAlgs = SigningAlgorithms
		config = &cp
	}
	return oidc.NewVerifier(i.url, &refetchingKeySet{issuer: i}, config)
}

// refetchingKeySet verifies signatures with an issuer's cached keys, and
// fetches the keys again if they don't verify a token.
type refetchingKeySet struct {
	issuer *Issuer
}

func (k *refetchingKeySet) VerifySignature(ctx context.Context, jwt string) ([]byte, error) {
	payload, err := k.issuer.keys.VerifySignature(ctx, jwt)
	if err == nil {
		return payload, nil
	}
	// If the issuer's cached keys don't verify the token, refetch the keys from the issuer.
	// This may be necessary if an issuer started signing with a new key.
	refetched, ok := k.issuer.issuerCache.refetch(ctx, k.issuer)
	if !ok {
		return nil, err
	}
	return refetched.keys.VerifySignature(ctx, jwt)
}

type Options struct {
	// Name labels the cache's metrics. Required, so caches don't share series.
	Name string

	// HTTPClient contacts issuers. By default it blocks private IPs, so tests
	// pass a client that reaches their local issuer. Requests are limited to
	// HTTPS either way.
	HTTPClient *http.Client
}

// New returns an empty cache.
func New(clock clockwork.Clock, opts Options) (*Cache, error) {
	if opts.Name == "" {
		return nil, status.InvalidArgumentError("OIDC issuer cache needs a name")
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = httpclient.New(nil /*=allowedPrivateIPNets*/, opts.Name)
	}
	issuers, err := lru.New(&lru.Config[*Issuer]{
		Name:    opts.Name + "_issuers",
		MaxSize: maxCachedIssuers,
		SizeFn:  func(*Issuer) int64 { return 1 },
		// The TTL counts from when the keys were last fetched successfully,
		// because each refresh bumps up the issuer's TTL.
		TTL:        maxKeyAge,
		Clock:      clock,
		ThreadSafe: true,
	})
	if err != nil {
		return nil, err
	}
	return &Cache{
		httpClient: restrictClient(httpClient),
		clock:      clock,
		issuers:    issuers,
	}, nil
}

// restrictClient returns a copy of client that only makes HTTPS requests, and
// limits how long requests take and how much they can return.
func restrictClient(client *http.Client) *http.Client {
	c := *client
	c.Timeout = issuerRequestTimeout
	inner := c.Transport
	if inner == nil {
		inner = http.DefaultTransport
	}
	c.Transport = &issuerTransport{inner: inner}
	return &c
}

// issuerTransport enforces HTTPS in the transport so that it also covers
// redirects and the jwks_uri from an issuer's discovery document.
type issuerTransport struct {
	inner http.RoundTripper
}

func (t *issuerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" {
		return nil, status.InvalidArgumentErrorf("%q must use https", req.URL.Redacted())
	}
	rsp, err := t.inner.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	rsp.Body = http.MaxBytesReader(nil, rsp.Body, maxIssuerResponseBytes)
	return rsp, nil
}

// Get returns the keys for an issuer. Keys are fetched if they aren't cached,
// and refreshed in the background if they're due.
func (c *Cache) Get(ctx context.Context, issuerURL, jwksURL string) (*Issuer, error) {
	key := issuerKey(issuerURL, jwksURL)
	if iss, ok := c.issuers.Get(key); ok {
		c.maybeRefresh(key, iss)
		return iss, nil
	}
	iss, _, err := c.lookups.Do(ctx, key, func(ctx context.Context) (*Issuer, error) {
		// Another lookup may have finished since the check above.
		if iss, ok := c.issuers.Get(key); ok {
			return iss, nil
		}
		return c.fetch(ctx, key, issuerURL, jwksURL)
	})
	return iss, err
}

// CheckIssuer checks that we'll be able to verify tokens from an issuer.
// It verifies that the issuer publishes at least one public key.
func (c *Cache) CheckIssuer(ctx context.Context, issuerURL, jwksURL string) error {
	_, err := c.Get(ctx, issuerURL, jwksURL)
	return err
}

// maybeRefresh fetches an issuer's keys again in the background if they're
// due. If the fetch fails, the current keys stay cached until they reach
// maxKeyAge.
func (c *Cache) maybeRefresh(key string, iss *Issuer) {
	now := c.clock.Now()
	refreshAt := iss.refreshAt.Load()
	if now.UnixMicro() < refreshAt {
		return
	}
	// Only one caller starts the refresh. Pushing back refreshAt also sets
	// when to retry if this refresh fails.
	if !iss.refreshAt.CompareAndSwap(refreshAt, now.Add(keyRefreshRetryInterval).UnixMicro()) {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), keyRefreshTimeout)
		defer cancel()
		if _, err := c.fetch(ctx, key, iss.url, iss.jwksURL); err != nil {
			log.Warningf("Failed to refresh keys for OIDC issuer %q: %s", iss.url, err)
		}
	}()
}

// refetch fetches an issuer's keys again, for a token that none of them verify. It
// returns false without fetching if the keys were fetched within
// minKeyRefetchInterval, or if the fetch fails. Concurrent refetches share one
// fetch.
func (c *Cache) refetch(ctx context.Context, iss *Issuer) (*Issuer, bool) {
	key := issuerKey(iss.url, iss.jwksURL)
	refetched, _, err := c.refetches.Do(ctx, key, func(ctx context.Context) (*Issuer, error) {
		// The keys may have been fetched again since the caller got iss.
		if latest, ok := c.issuers.Get(key); ok && latest != iss {
			return latest, nil
		}
		now := c.clock.Now()
		if now.UnixMicro() < iss.refetchAllowedAt.Load() {
			return nil, nil
		}
		// Failed fetches count toward the limit too, so an unreachable issuer
		// isn't contacted for every token.
		iss.refetchAllowedAt.Store(now.Add(minKeyRefetchInterval).UnixMicro())
		return c.fetch(ctx, key, iss.url, iss.jwksURL)
	})
	if err != nil {
		log.Warningf("Failed to fetch keys again for OIDC issuer %q: %s", iss.url, err)
		return nil, false
	}
	return refetched, refetched != nil
}

// fetch fetches an issuer's keys and caches them.
func (c *Cache) fetch(ctx context.Context, key, issuerURL, jwksURL string) (*Issuer, error) {
	keys, err := c.fetchKeys(ctx, issuerURL, jwksURL)
	if err != nil {
		return nil, err
	}
	iss := &Issuer{issuerCache: c, url: issuerURL, jwksURL: jwksURL, keys: keys}
	now := c.clock.Now()
	iss.refreshAt.Store(now.Add(keyRefreshInterval).UnixMicro())
	iss.refetchAllowedAt.Store(now.Add(minKeyRefetchInterval).UnixMicro())
	c.issuers.Add(key, iss)
	return iss, nil
}

// fetchKeys fetches the public keys that an issuer publishes. If jwksURL is
// empty, it is found using the issuer's discovery document.
func (c *Cache) fetchKeys(ctx context.Context, issuerURL, jwksURL string) (*oidc.StaticKeySet, error) {
	if jwksURL == "" {
		var err error
		jwksURL, err = c.discoverJWKSURL(ctx, issuerURL)
		if err != nil {
			return nil, err
		}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, jwksURL, nil)
	if err != nil {
		return nil, status.InvalidArgumentErrorf("invalid JWKS URL %q: %s", jwksURL, err)
	}
	rsp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, status.UnavailableErrorf("fetch keys from %q: %s", jwksURL, err)
	}
	defer rsp.Body.Close()
	if rsp.StatusCode != http.StatusOK {
		return nil, status.UnavailableErrorf("fetch keys from %q: %s", jwksURL, rsp.Status)
	}
	// Decode each key separately: decoding a jose.JSONWebKeySet fails if any
	// key has a type or curve that go-jose doesn't support.
	var jwks struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := json.NewDecoder(rsp.Body).Decode(&jwks); err != nil {
		return nil, status.InvalidArgumentErrorf("%q does not serve a valid JSON Web Key Set: %s", jwksURL, err)
	}
	keys := &oidc.StaticKeySet{}
	for _, raw := range jwks.Keys {
		var k jose.JSONWebKey
		if err := k.UnmarshalJSON(raw); err != nil {
			// Skip keys we can't use, and use the rest.
			continue
		}
		// Keys marked "enc" are for encrypting messages to the issuer, not
		// for verifying its signatures. Keys without a use can be either.
		if k.Use == "enc" {
			continue
		}
		// StaticKeySet fails on any other key type, such as a symmetric key.
		switch pub := k.Public().Key.(type) {
		case *rsa.PublicKey, *ecdsa.PublicKey, ed25519.PublicKey:
			keys.PublicKeys = append(keys.PublicKeys, pub)
		}
	}
	if len(keys.PublicKeys) == 0 {
		return nil, status.InvalidArgumentErrorf("%q does not serve any signing keys", jwksURL)
	}
	return keys, nil
}

// issuerKey includes jwksURL because it is chosen by the group that wrote the
// trust rule. Otherwise, one group could replace the keys that other groups use
// to verify the same issuer's tokens.
//
// Trust rules are validated when they're written, and a valid issuer URL can't
// contain a newline, so keys are unambiguous.
func issuerKey(issuerURL, jwksURL string) string {
	return issuerURL + "\n" + jwksURL
}

// discoverJWKSURL returns the URL of an issuer's keys from its discovery
// document, which issuers publish at
// <issuer URL>/.well-known/openid-configuration.
func (c *Cache) discoverJWKSURL(ctx context.Context, issuerURL string) (string, error) {
	p, err := oidc.NewProvider(oidc.ClientContext(ctx, c.httpClient), issuerURL)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		msg := err.Error()
		if len(msg) > maxIssuerErrorLength {
			msg = msg[:maxIssuerErrorLength] + "..."
		}
		return "", status.UnavailableErrorf("discover OIDC issuer %q: %s", issuerURL, msg)
	}
	var discovery struct {
		JWKSURL string `json:"jwks_uri"`
	}
	if err := p.Claims(&discovery); err != nil {
		return "", status.InvalidArgumentErrorf("read discovery document for OIDC issuer %q: %s", issuerURL, err)
	}
	if discovery.JWKSURL == "" {
		return "", status.InvalidArgumentErrorf("discovery document for OIDC issuer %q has no jwks_uri", issuerURL)
	}
	return discovery.JWKSURL, nil
}
