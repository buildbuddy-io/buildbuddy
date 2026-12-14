package oidc_trust

import (
	"context"
	"net/http"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/http/httpclient"
	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/third_party/singleflight"
	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/jonboulle/clockwork"
)

const (
	// Most groups are expected to use a few well-known issuers, with some using
	// their own (such as a self-hosted GitLab).
	maxCachedProviders = 100

	// The longest a cached provider, and the keys it has fetched, is used
	// before being looked up again.
	providerTTL = 1 * time.Hour

	issuerRequestTimeout   = 10 * time.Second
	maxIssuerResponseBytes = 256 * 1024

	// Failed requests can include the whole response body in the error.
	maxIssuerErrorLength = 512
)

// ProviderCache caches OIDC providers, which hold the public keys used to
// verify an issuer's tokens. It is shared by all groups and is safe for
// concurrent use. Concurrent requests for the same provider share one lookup.
//
// TODO: Cache key lookup failures too.
type ProviderCache struct {
	httpClient *http.Client
	providers  lru.LRU[*oidc.Provider]
	lookups    singleflight.Group[string, *oidc.Provider]
}

// NewProviderCache returns a cache that contacts issuers using a client that
// blocks private IPs.
func NewProviderCache(clock clockwork.Clock) (*ProviderCache, error) {
	return newProviderCache(httpclient.New(nil /*=allowedPrivateIPNets*/, "oidc_trust"), clock)
}

func newProviderCache(httpClient *http.Client, clock clockwork.Clock) (*ProviderCache, error) {
	providers, err := lru.New(&lru.Config[*oidc.Provider]{
		Name:       "oidc_trust_providers",
		MaxSize:    maxCachedProviders,
		SizeFn:     func(*oidc.Provider) int64 { return 1 },
		TTL:        providerTTL,
		Clock:      clock,
		ThreadSafe: true,
	})
	if err != nil {
		return nil, err
	}
	return &ProviderCache{
		httpClient: restrictClient(httpClient),
		providers:  providers,
	}, nil
}

// restrictClient returns a copy of client that only makes HTTPS requests, and
// limits how long requests take and how much they can return.
func restrictClient(client *http.Client) *http.Client {
	c := *client
	c.Timeout = issuerRequestTimeout
	c.Transport = &issuerTransport{inner: c.Transport}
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

// Get returns the provider for an issuer.
func (c *ProviderCache) Get(ctx context.Context, issuerURL, jwksURL string) (*oidc.Provider, error) {
	issuerURL, err := normalizeIssuerURL(issuerURL)
	if err != nil {
		return nil, err
	}
	key := providerKey(issuerURL, jwksURL)
	if p, ok := c.providers.Get(key); ok {
		return p, nil
	}
	p, _, err := c.lookups.Do(ctx, key, func(ctx context.Context) (*oidc.Provider, error) {
		// Another lookup may have finished since the check above.
		if p, ok := c.providers.Get(key); ok {
			return p, nil
		}
		p, err := c.newProvider(ctx, issuerURL, jwksURL)
		if err != nil {
			return nil, err
		}
		c.providers.Add(key, p)
		return p, nil
	})
	return p, err
}

// providerKey includes jwksURL because it is chosen by the group that wrote the
// trust rule. Otherwise, one group could replace the keys that other groups use
// to verify the same issuer's tokens.
//
// A normalized issuer URL can't contain a newline, so keys are unambiguous.
func providerKey(normalizedIssuerURL, jwksURL string) string {
	return normalizedIssuerURL + "\n" + jwksURL
}

// newProvider fetches and returns the public keys for an issuer.
func (c *ProviderCache) newProvider(ctx context.Context, issuerURL, jwksURL string) (*oidc.Provider, error) {
	// The provider keeps the HTTP client but not ctx, so it can still fetch
	// keys after ctx is done.
	ctx = oidc.ClientContext(ctx, c.httpClient)

	// If jwksURL is set, keys are read from there and discovery is skipped.
	if jwksURL != "" {
		cfg := &oidc.ProviderConfig{
			IssuerURL: issuerURL,
			JWKSURL:   jwksURL,
			// Without a discovery document to list the issuer's algorithms,
			// allow all that go-oidc supports. The default is only RS256.
			Algorithms: []string{
				oidc.RS256, oidc.RS384, oidc.RS512,
				oidc.ES256, oidc.ES384, oidc.ES512,
				oidc.PS256, oidc.PS384, oidc.PS512,
				oidc.EdDSA,
			},
		}
		return cfg.NewProvider(ctx), nil
	}

	// By default, keys are located using the issuer's discovery document.
	p, err := oidc.NewProvider(ctx, issuerURL)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		msg := err.Error()
		if len(msg) > maxIssuerErrorLength {
			msg = msg[:maxIssuerErrorLength] + "..."
		}
		return nil, status.UnavailableErrorf("discover OIDC issuer %q: %s", issuerURL, msg)
	}
	return p, nil
}
