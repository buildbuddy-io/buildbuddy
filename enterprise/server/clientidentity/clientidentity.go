package clientidentity

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"regexp"
	"sync"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/proto"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/golang-jwt/jwt/v4"
	"github.com/jonboulle/clockwork"
	"google.golang.org/grpc/metadata"

	authpb "github.com/buildbuddy-io/buildbuddy/proto/auth"
)

const (
	DefaultExpiration = 5 * time.Minute

	cachedHeaderExpiration      = 1 * time.Minute
	validatedIdentityContextKey = "validatedClientIdentity"
)

var (
	signingKey                = flag.String("app.client_identity.key", "", "The key used to sign and verify identity JWTs.", flag.Secret)
	additionalVerificationKey = flag.String("app.client_identity.additional_verification_key", "", "An additional key accepted when verifying identity JWTs. Used to keep old and new keys trusted simultaneously during key rotation.", flag.Secret)
	client                    = flag.String("app.client_identity.client", "", "The client identifier to place in the identity header.")
	origin                    = flag.String("app.client_identity.origin", "", "The origin identifier to place in the identity header.")
	expiration                = flag.Duration("app.client_identity.expiration", DefaultExpiration, "The expiration time for the identity header.")
	required                  = flag.Bool("app.client_identity.required", false, "If set, a client identity is required.")

	environmentName = flag.String("app.client_identity.environment", "", "Trust domain for federated identities, such as prod or dev. Lowercase letters, digits and hyphens, starting with a letter.")
	privateKey      = flag.String("app.client_identity.private_key", "", "App-only P-384 PEM signing key dedicated to client identity.", flag.Secret)
	publicKeys      = flag.Slice("app.client_identity.public_keys", []string{}, "Additional trusted P-384 PEM client identity keys for rollout and rotation.")

	signWithPrivateKey = expflag.Bool("app.client_identity.sign_with_private_key", false, "Sign this app's identities and workflow identities with private_key instead of key. Only matters while both are set.")
)

type cachedHeader struct {
	header   string
	cachedAt time.Time
}

// headerCache caches a signed identity header per client identity, re-signing
// each at most once per cachedHeaderExpiration.
type headerCache struct {
	clock clockwork.Clock
	sign  func(si *interfaces.ClientIdentity) (string, error)

	mu      sync.RWMutex
	entries map[interfaces.ClientIdentity]cachedHeader
}

func newHeaderCache(clock clockwork.Clock, expiration time.Duration, sign func(*interfaces.ClientIdentity) (string, error)) (*headerCache, error) {
	// A cached header is reused for up to cachedHeaderExpiration, so if the
	// signed JWT's own lifetime doesn't exceed that window we could hand out a
	// token that has already expired. Require expiration > cachedHeaderExpiration
	// rather than silently serving stale identities.
	if expiration <= cachedHeaderExpiration {
		return nil, status.InvalidArgumentErrorf("app.client_identity.expiration (%s) must be greater than the header cache expiration (%s)", expiration, cachedHeaderExpiration)
	}
	return &headerCache{
		clock:   clock,
		sign:    sign,
		entries: make(map[interfaces.ClientIdentity]cachedHeader),
	}, nil
}

// Get returns the cached header for si, signing and caching a fresh one when the
// cached value is missing or older than cachedHeaderExpiration.
func (c *headerCache) Get(si *interfaces.ClientIdentity) (string, error) {
	key := *si
	c.mu.RLock()
	e, ok := c.entries[key]
	c.mu.RUnlock()
	if ok && c.clock.Since(e.cachedAt) < cachedHeaderExpiration {
		return e.header, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	// Check again in case it was updated while we were waiting for the lock.
	if e, ok := c.entries[key]; ok && c.clock.Since(e.cachedAt) < cachedHeaderExpiration {
		return e.header, nil
	}
	header, err := c.sign(si)
	if err != nil {
		return "", err
	}
	c.entries[key] = cachedHeader{header: header, cachedAt: c.clock.Now()}
	return header, nil
}

type Service struct {
	// authority is set only on servers that can sign claims (i.e. apps).
	authority      *authority
	publicKeySet   verificationKeys
	verifiedTokens *verifiedTokens
	trustDomain    string

	hmacSigningKey []byte
	// hmacVerificationKeys holds the signing key followed by the optional additional
	// verification key; incoming JWTs are accepted if either key verifies them.
	hmacVerificationKeys [][]byte

	clock clockwork.Clock

	headerCache *headerCache
}

func New(clock clockwork.Clock) (*Service, error) {
	if !configured() {
		return nil, status.InvalidArgumentError("ClientIdentityService requires a signing key or federation configuration")
	}
	var hmacVerificationKeys [][]byte
	if *signingKey != "" {
		hmacVerificationKeys = append(hmacVerificationKeys, []byte(*signingKey))
	}
	if *additionalVerificationKey != "" {
		hmacVerificationKeys = append(hmacVerificationKeys, []byte(*additionalVerificationKey))
	}
	s := &Service{
		hmacSigningKey:       []byte(*signingKey),
		hmacVerificationKeys: hmacVerificationKeys,
		clock:                clock,
	}
	if err := s.configureFederation(); err != nil {
		return nil, err
	}
	headerCache, err := newHeaderCache(clock, *expiration, func(si *interfaces.ClientIdentity) (string, error) {
		return s.NewIdentityHeader(si, *expiration)
	})
	if err != nil {
		return nil, err
	}
	s.headerCache = headerCache
	return s, nil
}

func Register(env *real_environment.RealEnv) error {
	if !configured() {
		return nil
	}
	s, err := New(env.GetClock())
	if err != nil {
		return err
	}
	env.SetClientIdentityService(s)
	return nil
}

type claims struct {
	jwt.StandardClaims
	interfaces.ClientIdentity
}

// Clears the client-identity from the outgoing gRPC context.
func ClearIdentity(ctx context.Context) context.Context {
	ctx = context.WithValue(ctx, validatedIdentityContextKey, nil)
	md, ok := metadata.FromOutgoingContext(ctx)
	if ok {
		md = md.Copy()
		delete(md, authutil.ClientIdentityHeaderName)
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	return ctx
}

// signsWithPrivateKey reports whether the app signs with its private key.
// While the shared key is also set, the experiment decides.
func (s *Service) signsWithPrivateKey(ctx context.Context, opts ...any) bool {
	return s.authority != nil && (len(s.hmacSigningKey) == 0 || signWithPrivateKey.Get(ctx, opts...))
}

func (s *Service) NewIdentityHeader(si *interfaces.ClientIdentity, expiration time.Duration) (string, error) {
	// The context is only used for experiment targeting and in this case
	// the experiment can't be applied on a per-request basis.
	if s.signsWithPrivateKey(context.Background()) {
		// This is the app signing a token for its own use which doesn't require
		// any trust verification.
		return s.authority.sign(*si, "local:"+si.Client, expiration)
	}
	if len(s.hmacSigningKey) == 0 {
		return "", status.PermissionDeniedError("this process cannot sign client identities")
	}
	expirationTime := s.clock.Now().Add(expiration)
	t := jwt.NewWithClaims(jwt.SigningMethodHS256, &claims{
		ExpiresAt:      expirationTime.Unix(),
		ClientIdentity: *si,
	})
	return t.SignedString(s.hmacSigningKey)
}

// CachedIdentityHeader returns a signed identity header for the given identity,
// re-signing it at most once per cachedHeaderExpiration.
func (s *Service) CachedIdentityHeader(si *interfaces.ClientIdentity) (string, error) {
	return s.headerCache.Get(si)
}

func (s *Service) AddIdentityToContext(ctx context.Context) (context.Context, error) {
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		if vals := md.Get(authutil.ClientIdentityHeaderName); len(vals) > 0 {
			return ctx, nil
		}
	}
	header, err := s.CachedIdentityHeader(&interfaces.ClientIdentity{
		Origin: *origin,
		Client: *client,
	})
	if err != nil {
		return ctx, err
	}
	return metadata.AppendToOutgoingContext(ctx, authutil.ClientIdentityHeaderName, header), nil
}

func (s *Service) ValidateIncomingIdentity(ctx context.Context) (context.Context, error) {
	vals := metadata.ValueFromIncomingContext(ctx, authutil.ClientIdentityHeaderName)
	if len(vals) == 0 {
		if !*required {
			return ctx, nil
		}
		return nil, status.NotFoundError("identity not presented")
	}
	if len(vals) > 1 {
		// When --experimental_remote_downloader is enabled in Bazel, it seems
		// to send the header twice. To workaround this, we accept the header
		// as long as it has the same value.
		if len(vals) != 2 || vals[0] != vals[1] {
			return ctx, status.PermissionDeniedError("multiple identity headers present")
		}
	}
	headerValue := vals[0]
	// If asymmetric signing is/was enabled we need to check for/validate
	// asymmetrically signed claims.
	if s.trustDomain != "" {
		// Decode the token to pick its format only while HMAC is enabled and
		// the token has not already passed ES384 verification.
		asymmetric := len(s.hmacVerificationKeys) == 0 || s.verifiedTokens.entries.Contains(headerValue)
		if !asymmetric {
			t, _, err := new(jwt.Parser).ParseUnverified(headerValue, &jwt.RegisteredClaims{})
			if err != nil {
				return ctx, status.PermissionDeniedError("malformed client identity")
			}
			asymmetric = t.Method == jwt.SigningMethodES384
		}
		if asymmetric {
			id, err := s.verifiedTokens.verify(s.publicKeySet, headerValue, s.trustDomain, s.clock.Now())
			if err != nil {
				return ctx, err
			}
			return context.WithValue(ctx, validatedIdentityContextKey, id), nil
		}
	}
	var verifyErr error = errors.New("legacy client identity disabled")
	for _, key := range s.hmacVerificationKeys {
		c := &claims{}
		_, err := jwt.ParseWithClaims(headerValue, c, func(token *jwt.Token) (any, error) {
			return key, nil
		}, jwt.WithValidMethods([]string{"HS256"}))
		if err == nil {
			return context.WithValue(ctx, validatedIdentityContextKey, &c.ClientIdentity), nil
		}
		verifyErr = err
		// Only a signature mismatch can be resolved by trying another key.
		if !errors.Is(err, jwt.ErrTokenSignatureInvalid) {
			break
		}
	}
	return ctx, status.PermissionDeniedErrorf("invalid identity header: %s", verifyErr)
}

func (s *Service) IdentityFromContext(ctx context.Context) (*interfaces.ClientIdentity, error) {
	v, ok := ctx.Value(validatedIdentityContextKey).(*interfaces.ClientIdentity)
	if !ok {
		return nil, status.NotFoundError("identity not presented")
	}
	return v, nil
}

func configured() bool {
	return *signingKey != "" || federationConfigured()
}

func federationConfigured() bool {
	return *privateKey != "" || len(*publicKeys) > 0
}

type authority struct {
	key         *ecdsa.PrivateKey
	kid         string
	trustDomain string
	clock       clockwork.Clock
}

// verificationKey keeps the PEM that PublicKeys publishes.
type verificationKey struct {
	key *ecdsa.PublicKey
	pem string
}

type verificationKeys map[string]*verificationKey

func (v verificationKeys) add(pub *ecdsa.PublicKey) (string, error) {
	if pub.Curve != elliptic.P384() {
		return "", status.InvalidArgumentError("expected a P-384 public key")
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(der)
	kid := hex.EncodeToString(hash[:])
	v[kid] = &verificationKey{key: pub, pem: string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))}
	return kid, nil
}

func (v verificationKeys) addPEM(key string) error {
	pub, err := jwt.ParseECPublicKeyFromPEM([]byte(key))
	if err != nil {
		return status.InvalidArgumentError("invalid client identity public key")
	}
	_, err = v.add(pub)
	return err
}

func (s *Service) PublicKeys() []*authpb.PublicKey {
	var result []*authpb.PublicKey
	for _, k := range s.publicKeySet {
		result = append(result, &authpb.PublicKey{Key: proto.String(k.pem)})
	}
	return result
}

// Environment names become part of issuer and audience names.
var environmentPattern = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)

func (s *Service) configureFederation() error {
	if !federationConfigured() {
		return nil // legacy HMAC
	}
	if !environmentPattern.MatchString(*environmentName) {
		return status.InvalidArgumentErrorf("app.client_identity.environment must match %s, such as dev or prod (got %q)", environmentPattern, *environmentName)
	}
	s.trustDomain = "bb:" + *environmentName
	s.publicKeySet = make(verificationKeys)
	verified, err := newVerifiedTokens(verifiedTokensCacheSize)
	if err != nil {
		return err
	}
	s.verifiedTokens = verified
	for _, key := range *publicKeys {
		if err := s.publicKeySet.addPEM(key); err != nil {
			return err
		}
	}
	if *privateKey == "" {
		return nil // predeploy verification keys before changing senders
	}
	// Without these, every outgoing RPC would fail to sign the app's identity.
	if *client == "" || *origin == "" {
		return status.InvalidArgumentError("app.client_identity.private_key requires app.client_identity.client and app.client_identity.origin")
	}
	if *required {
		return status.InvalidArgumentError("client_identity.required prevents client identity bootstrap")
	}
	key, err := jwt.ParseECPrivateKeyFromPEM([]byte(*privateKey))
	if err != nil {
		return status.InvalidArgumentError("invalid client identity signing key")
	}
	kid, err := s.publicKeySet.add(&key.PublicKey)
	if err != nil {
		return err
	}
	s.authority = &authority{key: key, kid: kid, trustDomain: s.trustDomain, clock: s.clock}
	return nil
}

const identityType = "bb-client-identity+jwt"

// Tolerated lead of an issuer's clock over the verifier's. Expiry gets none.
const clockSkew = time.Minute

type identityClaims struct {
	jwt.RegisteredClaims
	interfaces.ClientIdentity
	kid string // set by verify
}

func (a *authority) sign(id interfaces.ClientIdentity, subject string, ttl time.Duration) (string, error) {
	if id.Origin == "" || id.Client == "" || subject == "" || ttl <= 0 ||
		id.Client == interfaces.ClientIdentityWorkflow {
		return "", status.InvalidArgumentError("incomplete client identity")
	}
	now := a.clock.Now()
	t := jwt.NewWithClaims(jwt.SigningMethodES384, &identityClaims{
		Issuer:         a.trustDomain + ":app",
		Subject:        subject,
		Audience:       jwt.ClaimStrings{a.trustDomain + ":client-identity"},
		IssuedAt:       jwt.NewNumericDate(now),
		ExpiresAt:      jwt.NewNumericDate(now.Add(ttl)),
		ClientIdentity: id,
	})
	t.Header["typ"] = identityType
	t.Header["kid"] = a.kid
	return t.SignedString(a.key)
}

// Use the service clock for both signing and verification. V0 intentionally
// accepts one shared audience so asynchronous proxy calls can still forward it.
func (v verificationKeys) verify(raw, trustDomain string, now time.Time) (*identityClaims, error) {
	c := &identityClaims{}
	_, err := jwt.ParseWithClaims(raw, c, func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		if t.Header["typ"] != identityType || v[kid] == nil {
			return nil, status.PermissionDeniedError("unknown client identity key or type")
		}
		c.kid = kid
		return v[kid].key, nil
	}, jwt.WithValidMethods([]string{"ES384"}), jwt.WithoutClaimsValidation())
	if err != nil || c.invalid(trustDomain, now) {
		return nil, status.PermissionDeniedError("invalid client identity token")
	}
	return c, nil
}

// invalid checks everything but the signature.
func (c *identityClaims) invalid(trustDomain string, now time.Time) bool {
	return !validClaims(c.RegisteredClaims, trustDomain+":app", trustDomain+":client-identity", now) ||
		c.Client == "" || c.Origin == "" ||
		c.Client == interfaces.ClientIdentityWorkflow
}

const verifiedTokensCacheSize = 20_000

// verifiedTokens caches tokens whose signature verified: every RPC verifies
// its header, and senders reuse each token for a minute or longer.
type verifiedTokens struct {
	entries lru.LRU[*identityClaims]
}

func newVerifiedTokens(size int64) (*verifiedTokens, error) {
	entries, err := lru.New(&lru.Config[*identityClaims]{
		MaxSize:    size,
		SizeFn:     func(*identityClaims) int64 { return 1 },
		ThreadSafe: true,
	})
	if err != nil {
		return nil, err
	}
	return &verifiedTokens{entries: entries}, nil
}

// verify rechecks a cached token's claims but not its signature. Key IDs hash
// the public key, so a hit also requires that exact key to be trusted.
func (v *verifiedTokens) verify(keys verificationKeys, raw, trustDomain string, now time.Time) (*interfaces.ClientIdentity, error) {
	c, ok := v.entries.Get(raw)
	if ok && keys[c.kid] != nil {
		if c.invalid(trustDomain, now) {
			return nil, status.PermissionDeniedError("invalid client identity token")
		}
	} else {
		var err error
		if c, err = keys.verify(raw, trustDomain, now); err != nil {
			return nil, err
		}
		v.entries.Add(raw, c)
	}
	id := c.ClientIdentity
	return &id, nil
}

func validClaims(c jwt.RegisteredClaims, issuer, audience string, now time.Time) bool {
	ahead := now.Add(clockSkew)
	return c.Subject != "" && c.VerifyIssuer(issuer, true) && len(c.Audience) == 1 && c.VerifyAudience(audience, true) &&
		c.VerifyExpiresAt(now, true) && c.VerifyIssuedAt(ahead, true) && c.VerifyNotBefore(ahead, false)
}
