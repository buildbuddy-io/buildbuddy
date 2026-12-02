// Package publickeys fetches the public keys that a remote auth service serves
// for verifying the ES256-signed JWTs it mints.
package publickeys

import (
	"context"
	"flag"
	"sync"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/golang-jwt/jwt/v4"
	"github.com/jonboulle/clockwork"

	authpb "github.com/buildbuddy-io/buildbuddy/proto/auth"
)

var (
	refreshInterval = flag.Duration("auth.remote.key_refresh_interval", time.Minute, "How long to wait between asynchronous refreshes of cached ES256 public keys.")
	getKeysTimeout  = flag.Duration("auth.remote.get_keys_timeout", 10*time.Second, "Timeout for GetPublicKeys RPCs.")
)

// Provider holds the ES256 public keys served by a remote auth service.
type Provider struct {
	ctx    context.Context
	client authpb.AuthServiceClient
	clock  clockwork.Clock
	mu     sync.RWMutex
	keys   []string
	quit   chan struct{}
}

// NewProvider returns a Provider with no keys. Call Refresh to fetch them, and
// Start to keep them up to date. ctx is used for the RPCs that fetch the keys.
func NewProvider(ctx context.Context, client authpb.AuthServiceClient, clock clockwork.Clock) *Provider {
	return &Provider{
		ctx:    ctx,
		client: client,
		clock:  clock,
		quit:   make(chan struct{}),
	}
}

// Keys returns the most recently fetched keys.
func (p *Provider) Keys() []claims.VerificationKey {
	p.mu.RLock()
	defer p.mu.RUnlock()
	keys := make([]claims.VerificationKey, len(p.keys))
	for i, k := range p.keys {
		keys[i] = claims.VerificationKey{Key: k, SigningMethod: jwt.SigningMethodES256}
	}
	return keys
}

// Start refreshes the keys in the background, every
// auth.remote.key_refresh_interval, until Stop is called.
func (p *Provider) Start() error {
	if *refreshInterval <= 0 {
		return status.InvalidArgumentError("auth.remote.key_refresh_interval must be positive")
	}
	go p.refreshLoop(*refreshInterval)
	return nil
}

func (p *Provider) Stop() {
	close(p.quit)
}

func (p *Provider) refreshLoop(refreshInterval time.Duration) {
	ticker := p.clock.NewTicker(refreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-p.quit:
			return
		case <-ticker.Chan():
			if err := p.Refresh(); err != nil {
				log.Warningf("Error asynchronously refreshing ES256 public keys: %v", err)
			}
		}
	}
}

// Refresh fetches the keys from the auth service. If that fails, the keys
// fetched earlier are kept.
func (p *Provider) Refresh() error {
	keys, err := p.fetch()
	if err == nil {
		p.mu.Lock()
		previousKeyCount := len(p.keys)
		p.keys = keys
		p.mu.Unlock()
		if len(keys) == 0 && previousKeyCount > 0 {
			log.Warningf("GetPublicKeys returned OK with no keys, replacing the %d keys fetched earlier", previousKeyCount)
		}
	}
	return err
}

func (p *Provider) fetch() ([]string, error) {
	ctx, cancel := context.WithTimeout(p.ctx, *getKeysTimeout)
	defer cancel()
	req := authpb.GetPublicKeysRequest{}
	resp, err := p.client.GetPublicKeys(ctx, &req)
	if err != nil {
		log.Warningf("Error fetching ES256 public keys: %v", err)
		return []string{}, err
	}
	keys := make([]string, len(resp.GetPublicKeys()))
	for i, key := range resp.GetPublicKeys() {
		keys[i] = key.GetKey()
	}
	return keys, nil
}
