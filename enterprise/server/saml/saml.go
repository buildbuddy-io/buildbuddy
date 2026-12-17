package saml

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/endpoint_urls/build_buddy_url"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/http/httpclient"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/cookie"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/crewjam/saml"
	"github.com/crewjam/saml/samlsp"
	"github.com/golang-jwt/jwt/v4"
	"github.com/jonboulle/clockwork"
)

const (
	samlProviderCacheSize = 10_000
	samlProviderCacheTTL  = 2 * time.Minute
)

var (
	certFile = flag.String("auth.saml.cert_file", "", "Path to a PEM encoded certificate file used for SAML auth.")
	cert     = flag.String("auth.saml.cert", "", "PEM encoded certificate used for SAML auth.", flag.Secret)
	keyFile  = flag.String("auth.saml.key_file", "", "Path to a PEM encoded certificate key file used for SAML auth.")
	key      = flag.String("auth.saml.key", "", "PEM encoded certificate key used for SAML auth.", flag.Secret)
	newCert  = flag.String("auth.saml.new_cert", "", "PEM encoded certificate used for SAML auth instead of auth.saml.cert when auth.saml.use_new_key is true.", flag.Secret)
	newKey   = flag.String("auth.saml.new_key", "", "PEM encoded certificate key for auth.saml.new_cert.", flag.Secret)

	trustedIDPCertFiles = flag.Slice("auth.saml.trusted_idp_cert_files", []string{}, "List of PEM-encoded trusted IDP certificates. Intended for testing and development only.")

	perOrgSessionAudience = expflag.Bool("auth.saml.per_org_session_audience", true, "If true, the SAML audience includes the organization slug.")
	useNewKey             = expflag.Bool("auth.saml.use_new_key", false, "If true, SAML auth uses auth.saml.new_cert and auth.saml.new_key instead of auth.saml.cert and auth.saml.key. Has no effect unless both are set. Changing it logs out SAML sessions signed with the other key.")
)

const (
	authRedirectParam      = "redirect_url"
	slugParam              = "slug"
	slugCookie             = "Slug"
	cookieDuration         = 365 * 24 * time.Hour
	sessionDuration        = 12 * time.Hour
	sessionCookieName      = "token"
	contextSamlSessionKey  = "saml.session"
	contextSamlEntityIDKey = "saml.entityID"
	contextSamlSlugKey     = "saml.slug"
)

var (
	samlFirstNameAttributes = []string{"FirstName", "givenName", "givenname", "given_name"}
	samlLastNameAttributes  = []string{"LastName", "surname", "sn"}
	samlEmailAttributes     = []string{"email", "mail", "emailAddress", "Email", "emailaddress", "email_address"}
	samlSubjectAttributes   = append([]string{"urn:oasis:names:tc:SAML:attribute:subject-id", "urn:oasis:names:tc:SAML:2.0:nameid-format:persistent", "user_id", "username"}, samlEmailAttributes...)
)

func SubIDPrefixForGroup(slug string) string {
	return build_buddy_url.WithPath("saml/metadata").String() + "?slug=" + slug + "/"
}

func SubIDForUserName(userName string, g *tables.Group) string {
	return SubIDPrefixForGroup(g.URLIdentifier) + userName
}

// CookieRequestTracker tracks requests by setting a uniquely named
// cookie for each request.
//
// This is a modified version of samlsp.CookieRequestTracker that also sets
// the domain field on the cookies.
type CookieRequestTracker struct {
	ServiceProvider *saml.ServiceProvider
	NamePrefix      string
	Codec           samlsp.TrackedRequestCodec
	MaxAge          time.Duration
	RelayStateFunc  func(w http.ResponseWriter, r *http.Request) string
	SameSite        http.SameSite
}

// TrackRequest starts tracking the SAML request with the given ID. It returns
// an `index` that should be used as the RelayState in the SAMl request flow.
func (t CookieRequestTracker) TrackRequest(w http.ResponseWriter, r *http.Request, samlRequestID string) (string, error) {
	randomBytes := make([]byte, 42)
	if _, err := rand.Read(randomBytes); err != nil {
		return "", err
	}

	trackedRequest := samlsp.TrackedRequest{
		Index:         base64.RawURLEncoding.EncodeToString(randomBytes),
		SAMLRequestID: samlRequestID,
		URI:           r.URL.String(),
	}

	if t.RelayStateFunc != nil {
		relayState := t.RelayStateFunc(w, r)
		if relayState != "" {
			trackedRequest.Index = relayState
		}
	}

	signedTrackedRequest, err := t.Codec.Encode(trackedRequest)
	if err != nil {
		return "", err
	}

	http.SetCookie(w, &http.Cookie{
		Name:     t.NamePrefix + trackedRequest.Index,
		Value:    signedTrackedRequest,
		Domain:   cookie.Domain(),
		MaxAge:   int(t.MaxAge.Seconds()),
		HttpOnly: true,
		SameSite: t.SameSite,
		Secure:   t.ServiceProvider.AcsURL.Scheme == "https",
		Path:     t.ServiceProvider.AcsURL.Path,
	})

	return trackedRequest.Index, nil
}

// StopTrackingRequest stops tracking the SAML request given by index, which is
// a string previously returned from TrackRequest
func (t CookieRequestTracker) StopTrackingRequest(w http.ResponseWriter, r *http.Request, index string) error {
	c, err := r.Cookie(t.NamePrefix + index)
	if err != nil {
		return err
	}
	c.Value = ""
	c.Domain = cookie.Domain()
	// past time as close to epoch as possible, but not zero time.Time{}
	c.Expires = time.Unix(1, 0)
	http.SetCookie(w, c)
	return nil
}

// GetTrackedRequests returns all the pending tracked requests
func (t CookieRequestTracker) GetTrackedRequests(r *http.Request) []samlsp.TrackedRequest {
	rv := []samlsp.TrackedRequest{}
	for _, cookie := range r.Cookies() {
		if !strings.HasPrefix(cookie.Name, t.NamePrefix) {
			continue
		}

		trackedRequest, err := t.Codec.Decode(cookie.Value)
		if err != nil {
			continue
		}
		index := strings.TrimPrefix(cookie.Name, t.NamePrefix)
		if index != trackedRequest.Index {
			continue
		}

		rv = append(rv, *trackedRequest)
	}
	return rv
}

// GetTrackedRequest returns a pending tracked request.
func (t CookieRequestTracker) GetTrackedRequest(r *http.Request, index string) (*samlsp.TrackedRequest, error) {
	cookie, err := r.Cookie(t.NamePrefix + index)
	if err != nil {
		return nil, err
	}

	trackedRequest, err := t.Codec.Decode(cookie.Value)
	if err != nil {
		return nil, err
	}
	if trackedRequest.Index != index {
		return nil, fmt.Errorf("expected index %q, got %q", index, trackedRequest.Index)
	}
	return trackedRequest, nil
}

// wrapper around samlsp.CookieSessionProvider that allows a seamless migration
// of cookies to a different domain value, and that selects the session codec
// per request based on the auth.saml.per_org_session_audience flag.
type cookieSessionProvider struct {
	oldDomain string
	// call provider() to retrieve the appropriate provider instead of
	// accessing d directly.
	d           samlsp.CookieSessionProvider
	globalCodec samlsp.SessionCodec
	perOrgCodec samlsp.SessionCodec
}

// provider returns the underlying provider configured with the codec selected
// for this request.
func (p cookieSessionProvider) provider(r *http.Request) samlsp.CookieSessionProvider {
	d := p.d
	if perOrgSessionAudience.Get(r.Context()) {
		d.Codec = p.perOrgCodec
	} else {
		d.Codec = p.globalCodec
	}
	return d
}

func (p cookieSessionProvider) CreateSession(w http.ResponseWriter, r *http.Request, assertion *saml.Assertion) error {
	if p.oldDomain != "" {
		clone := p.d
		clone.Domain = p.oldDomain
		if err := clone.DeleteSession(w, r); err != nil {
			return err
		}
	}
	return p.provider(r).CreateSession(w, r, assertion)
}

func (p cookieSessionProvider) DeleteSession(w http.ResponseWriter, r *http.Request) error {
	if p.oldDomain != "" {
		clone := p.d
		clone.Domain = p.oldDomain
		if err := clone.DeleteSession(w, r); err != nil {
			return err
		}
	}
	return p.d.DeleteSession(w, r)
}

func (p cookieSessionProvider) GetSession(r *http.Request) (samlsp.Session, error) {
	return p.provider(r).GetSession(r)
}

type SAMLAuthenticator struct {
	env                environment.Env
	samlProviders      lru.LRU[*samlsp.Middleware]
	metadataHTTPClient *http.Client
	// newKeyPair is auth.saml.new_cert/new_key, or nil if they are unset.
	newKeyPair *tls.Certificate
}

func IsEnabled(env environment.Env) bool {
	if *certFile == "" && *cert == "" {
		return false
	}
	return true
}

func NewSAMLAuthenticator(env environment.Env) (*SAMLAuthenticator, error) {
	if *cert != "" && *certFile != "" {
		return nil, status.FailedPreconditionError("only one of SAML 'cert' and 'cert_file' may be set")
	}
	if *key != "" && *keyFile != "" {
		return nil, status.FailedPreconditionError("only one of SAML 'key' and 'key_file' may be set")
	}
	newKeyPair, err := loadNewKeyPair()
	if err != nil {
		return nil, err
	}
	cache, err := newSAMLProviderCache(env.GetClock())
	if err != nil {
		return nil, err
	}
	return &SAMLAuthenticator{
		env:                env,
		samlProviders:      cache,
		metadataHTTPClient: httpclient.New(nil /*=allowedPrivateIPNets*/, "saml_metadata"),
		newKeyPair:         newKeyPair,
	}, nil
}

// loadNewKeyPair parses the new key pair at startup, so that a bad pair
// fails the deploy instead of every SAML login after the switch.
func loadNewKeyPair() (*tls.Certificate, error) {
	if *newCert == "" && *newKey == "" {
		return nil, nil
	}
	if *newCert == "" || *newKey == "" {
		return nil, status.FailedPreconditionError("SAML 'new_cert' and 'new_key' must be set together")
	}
	keyPair, err := parseKeyPair([]byte(*newCert), []byte(*newKey))
	if err != nil {
		return nil, status.FailedPreconditionErrorf("invalid SAML new key pair: %s", err)
	}
	return keyPair, nil
}

// loadCurrentKeyPair reads auth.saml.cert/key, or the files they point to.
func loadCurrentKeyPair() (*tls.Certificate, error) {
	if (*certFile == "" && *cert == "") || (*keyFile == "" && *key == "") {
		return nil, status.UnauthenticatedError("No SAML Configured")
	}
	if *certFile != "" && *cert != "" {
		return nil, status.FailedPreconditionError("SAML cert should be specified as a file or directly, but not both")
	}
	if *keyFile != "" && *key != "" {
		return nil, status.FailedPreconditionError("SAML key should be specified as a file or directly, but not both")
	}
	var certData []byte
	if *cert != "" {
		certData = []byte(*cert)
	} else {
		data, err := os.ReadFile(*certFile)
		if err != nil {
			return nil, err
		}
		certData = data
	}
	var keyData []byte
	if *key != "" {
		keyData = []byte(*key)
	} else {
		data, err := os.ReadFile(*keyFile)
		if err != nil {
			return nil, err
		}
		keyData = data
	}
	return parseKeyPair(certData, keyData)
}

// parseKeyPair parses a PEM certificate and key. The key must be RSA, since
// samlsp signs requests and sessions with an *rsa.PrivateKey.
func parseKeyPair(certData, keyData []byte) (*tls.Certificate, error) {
	keyPair, err := tls.X509KeyPair(certData, keyData)
	if err != nil {
		return nil, err
	}
	keyPair.Leaf, err = x509.ParseCertificate(keyPair.Certificate[0])
	if err != nil {
		return nil, err
	}
	if _, ok := keyPair.PrivateKey.(*rsa.PrivateKey); !ok {
		return nil, status.InvalidArgumentErrorf("SAML key must be an RSA key, got %T", keyPair.PrivateKey)
	}
	return &keyPair, nil
}

func newSAMLProviderCache(clock clockwork.Clock) (lru.LRU[*samlsp.Middleware], error) {
	cache, err := lru.New[*samlsp.Middleware](&lru.Config[*samlsp.Middleware]{
		MaxSize:    samlProviderCacheSize,
		SizeFn:     func(*samlsp.Middleware) int64 { return 1 },
		TTL:        samlProviderCacheTTL,
		ThreadSafe: true,
		Clock:      clock,
	})
	if err != nil {
		return nil, status.InternalErrorf("error initializing SAML provider cache: %s", err)
	}
	return cache, nil
}

func (a *SAMLAuthenticator) SSOEnabled() bool {
	return true
}

func (a *SAMLAuthenticator) Login(w http.ResponseWriter, r *http.Request) error {
	slug := a.getSlugFromRequest(r)
	if slug == "" {
		return status.FailedPreconditionError("SAML Login attempted without a slug")
	}
	sp, err := a.serviceProviderFromRequest(r)
	if err != nil {
		return err
	}
	cookie.SetCookie(w, slugCookie, slug, time.Now().Add(cookieDuration), true /* httpOnly= */)
	session, err := sp.Session.GetSession(r)
	if err != nil && err != samlsp.ErrNoSession {
		log.Warningf("SAML error getting session: %s", err)
		return err
	}
	if session != nil {
		redirectURL := r.URL.Query().Get(authRedirectParam)
		if redirectURL == "" {
			redirectURL = "/" // default to redirecting home.
		}
		http.Redirect(w, r, redirectURL, http.StatusTemporaryRedirect)
		return nil
	}
	sp.HandleStartAuthFlow(w, r)
	return nil
}

func (a *SAMLAuthenticator) AuthenticatedHTTPContext(w http.ResponseWriter, r *http.Request) context.Context {
	ctx := r.Context()
	if sp, err := a.serviceProviderFromRequest(r); err == nil {
		session, err := sp.Session.GetSession(r)
		if err != nil {
			return authutil.AuthContextWithError(ctx, status.PermissionDeniedErrorf("%s: %s", authutil.ExpiredSessionMsg, err.Error()))
		}
		sa, ok := session.(samlsp.SessionWithAttributes)
		if ok {
			ctx = context.WithValue(ctx, contextSamlSessionKey, sa)
			ctx = context.WithValue(ctx, contextSamlEntityIDKey, sp.ServiceProvider.EntityID)
			ctx = context.WithValue(ctx, contextSamlSlugKey, a.getSlugFromRequest(r))

			s, _, err := a.subjectIDAndSessionFromContext(ctx)
			if err != nil {
				return authutil.AuthContextWithError(ctx, err)
			}
			c, err := claims.ClaimsFromSubID(ctx, a.env, s)
			if err != nil {
				return authutil.AuthContextWithError(ctx, status.PermissionDeniedErrorf("error getting SAML claims: %s", err.Error()))
			}
			c.SAML = true

			return claims.AuthContextWithJWT(ctx, c, err)
		}
	} else if slug := cookie.GetCookie(r, slugCookie); slug != "" {
		return authutil.AuthContextWithError(ctx, status.PermissionDeniedErrorf("Error getting service provider for slug %s: %s", slug, err.Error()))
	}
	return ctx
}

func (a *SAMLAuthenticator) FillUser(ctx context.Context, user *tables.User) error {
	pk, err := tables.PrimaryKeyForTable("Users")
	if err != nil {
		return err
	}
	subjectID, session, err := a.subjectIDAndSessionFromContext(ctx)
	if err != nil {
		return err
	}
	attributes := session.GetAttributes()
	user.UserID = pk
	user.SubID = subjectID
	user.FirstName = firstSet(attributes, samlFirstNameAttributes)
	user.LastName = firstSet(attributes, samlLastNameAttributes)
	user.Email = firstSet(attributes, samlEmailAttributes)
	if slug, ok := ctx.Value(contextSamlSlugKey).(string); ok && slug != "" {
		user.Groups = []*tables.GroupRole{
			{URLIdentifier: slug},
		}
	}
	return nil
}

func (a *SAMLAuthenticator) Logout(w http.ResponseWriter, r *http.Request) error {
	cookie.ClearCookie(w, slugCookie)
	if sp, err := a.serviceProviderFromRequest(r); err == nil {
		sp.Session.DeleteSession(w, r)
	}
	return nil
}

func (a *SAMLAuthenticator) AuthenticatedUser(ctx context.Context) (interfaces.UserInfo, error) {
	s, _, err := a.subjectIDAndSessionFromContext(ctx)
	if err != nil {
		return nil, err
	}
	c, err := claims.ClaimsFromSubID(ctx, a.env, s)
	if err != nil {
		return nil, status.UnauthenticatedErrorf(authutil.UserNotFoundMsg)
	}
	c.SAML = true
	c.CustomerSSO = true
	return c, nil
}

func (a *SAMLAuthenticator) Auth(w http.ResponseWriter, r *http.Request) error {
	if !strings.HasPrefix(r.URL.Path, "/auth/saml/") {
		return status.NotFoundErrorf("Auth path does not have SAML prefix %s:", r.URL.Path)
	}
	sp, err := a.serviceProviderFromRequest(r)
	if err != nil {
		cookie.ClearCookie(w, slugCookie)
		return status.NotFoundErrorf("SAML Auth Failed: %s", err)
	}
	// Store slug as a cookie to enable logins directly from the /acs page.
	slug := r.URL.Query().Get(slugParam)
	cookie.SetCookie(w, slugCookie, slug, time.Now().Add(cookieDuration), true /* httpOnly= */)

	if r.URL.Path == sp.ServiceProvider.AcsURL.Path {
		a.serveACS(w, r, sp)
		return nil
	}
	sp.ServeHTTP(w, r)
	return nil
}

// serveACS is samlsp.Middleware.ServeACS, except that a response that fails
// to parse is retried with the other configured key pair. IdPs that encrypt
// assertions have our cert configured by hand, so they keep using the old one
// after the switch until an admin uploads the new one. Only decryption uses
// the key; the IdP signature checks are the same either way.
func (a *SAMLAuthenticator) serveACS(w http.ResponseWriter, r *http.Request, sp *samlsp.Middleware) {
	if err := r.ParseForm(); err != nil {
		sp.OnError(w, r, err)
		return
	}
	possibleRequestIDs := []string{}
	if sp.ServiceProvider.AllowIDPInitiated {
		possibleRequestIDs = append(possibleRequestIDs, "")
	}
	for _, tr := range sp.RequestTracker.GetTrackedRequests(r) {
		possibleRequestIDs = append(possibleRequestIDs, tr.SAMLRequestID)
	}
	assertion, err := sp.ServiceProvider.ParseResponse(r, possibleRequestIDs)
	if err != nil {
		assertion, err = a.parseResponseWithOtherKey(r, sp, possibleRequestIDs, err)
	}
	if err != nil {
		sp.OnError(w, r, err)
		return
	}
	sp.CreateSessionFromAssertion(w, r, assertion, sp.ServiceProvider.DefaultRedirectURI)
}

// parseResponseWithOtherKey retries ParseResponse with the configured key
// pair that sp isn't using. It returns parseErr if there is no other key pair
// or the retry also fails, which is the usual outcome when the response is bad
// for a reason unrelated to the key.
func (a *SAMLAuthenticator) parseResponseWithOtherKey(r *http.Request, sp *samlsp.Middleware, possibleRequestIDs []string, parseErr error) (*saml.Assertion, error) {
	// Artifacts are fetched from the IdP and can only be resolved once.
	if r.Form.Get("SAMLart") != "" {
		return nil, parseErr
	}
	other, err := a.otherKeyPair(sp.ServiceProvider.Key)
	if err != nil {
		log.CtxWarningf(r.Context(), "Could not load the other SAML key pair: %s", err)
		return nil, parseErr
	}
	if other == nil {
		return nil, parseErr
	}
	otherSP := sp.ServiceProvider
	otherSP.Key = other.PrivateKey.(*rsa.PrivateKey)
	otherSP.Certificate = other.Leaf
	assertion, err := otherSP.ParseResponse(r, possibleRequestIDs)
	if err != nil {
		return nil, parseErr
	}
	log.CtxInfof(r.Context(), "SAML response for org %q was encrypted to the inactive SAML cert", a.getSlugFromRequest(r))
	return assertion, nil
}

// otherKeyPair returns the configured key pair that doesn't hold active, or
// nil if auth.saml.new_cert/new_key are unset.
func (a *SAMLAuthenticator) otherKeyPair(active *rsa.PrivateKey) (*tls.Certificate, error) {
	if a.newKeyPair == nil {
		return nil, nil
	}
	if !active.Equal(a.newKeyPair.PrivateKey) {
		return a.newKeyPair, nil
	}
	return loadCurrentKeyPair()
}

func (a *SAMLAuthenticator) serviceProviderFromRequest(r *http.Request) (*samlsp.Middleware, error) {
	slug := a.getSlugFromRequest(r)
	if slug == "" {
		return nil, status.FailedPreconditionError("Organization slug not set")
	}
	// The key pair signs session cookies, so every pod has to switch at once.
	// Choosing it per request lets the experiment do that without a restart.
	// Separate cache entries make the switch take effect immediately.
	useNew := a.newKeyPair != nil && useNewKey.Get(r.Context())
	cacheKey := slug
	if useNew {
		cacheKey = slug + "\x00new"
	}
	provider, ok := a.samlProviders.Get(cacheKey)
	if ok {
		return provider, nil
	}
	keyPair := a.newKeyPair
	if !useNew {
		var err error
		keyPair, err = loadCurrentKeyPair()
		if err != nil {
			return nil, err
		}
	}
	idpMetadataURL, err := a.getSAMLMetadataUrlForSlug(r.Context(), slug)
	if err != nil {
		return nil, err
	}
	idpMetadata, err := samlsp.FetchMetadata(r.Context(), a.metadataHTTPClient,
		*idpMetadataURL)
	if err != nil {
		return nil, err
	}
	entityURL := build_buddy_url.WithPath("saml/metadata")
	query := fmt.Sprintf("%s=%s", slugParam, slug)
	entityURL.RawQuery = query
	opts := samlsp.Options{
		EntityID:          entityURL.String(),
		URL:               *build_buddy_url.WithPath("/auth/"),
		Key:               keyPair.PrivateKey.(*rsa.PrivateKey),
		Certificate:       keyPair.Leaf,
		HTTPClient:        a.metadataHTTPClient,
		IDPMetadata:       idpMetadata,
		AllowIDPInitiated: true,
	}
	samlSP, _ := samlsp.New(opts)
	samlSP.ServiceProvider.MetadataURL.RawQuery = query
	samlSP.ServiceProvider.AcsURL.RawQuery = query
	samlSP.ServiceProvider.SloURL.RawQuery = query
	if len(*trustedIDPCertFiles) > 0 {
		certPool := x509.NewCertPool()
		for i, path := range *trustedIDPCertFiles {
			b, err := os.ReadFile(path)
			if err != nil {
				return nil, status.InvalidArgumentErrorf("read cert file %s: %s", path, err)
			}
			if ok := certPool.AppendCertsFromPEM(b); !ok {
				return nil, status.InvalidArgumentErrorf("trusted_idp_cert_files[%d] does not contain a valid PEM-encoded certificate", i)
			}
		}
		tlsConfig := &tls.Config{RootCAs: certPool}
		transport := &http.Transport{TLSClientConfig: tlsConfig}
		client := &http.Client{Transport: transport}
		samlSP.ServiceProvider.HTTPClient = client
	}
	samlSP.RequestTracker = &CookieRequestTracker{
		ServiceProvider: &samlSP.ServiceProvider,
		NamePrefix:      "saml_",
		Codec:           samlsp.DefaultTrackedRequestCodec(opts),
		MaxAge:          saml.MaxIssueDelay,
		RelayStateFunc:  opts.RelayStateFunc,
		SameSite:        opts.CookieSameSite,
	}
	newSessionCodec := func(audience string) samlsp.SessionCodec {
		return samlsp.JWTSessionCodec{
			SigningMethod: jwt.SigningMethodRS256,
			Audience:      audience,
			Issuer:        opts.URL.String(),
			MaxAge:        sessionDuration,
			Key:           opts.Key,
		}
	}
	sessionDomain := opts.URL.Host
	if cookie.Domain() != "" {
		sessionDomain = cookie.Domain()
	}
	csp := &cookieSessionProvider{
		d: samlsp.CookieSessionProvider{
			Name:     sessionCookieName,
			Domain:   sessionDomain,
			MaxAge:   sessionDuration,
			HTTPOnly: true,
			Secure:   opts.URL.Scheme == "https",
			SameSite: opts.CookieSameSite,
		},
		globalCodec: newSessionCodec(opts.URL.String()),
		perOrgCodec: newSessionCodec(entityURL.String()),
	}
	if cookie.Domain() != "" {
		csp.oldDomain = opts.URL.Host
	}
	samlSP.Session = csp
	a.samlProviders.Add(cacheKey, samlSP)
	return samlSP, nil
}

func (a *SAMLAuthenticator) getSlugFromRequest(r *http.Request) string {
	slug := r.URL.Query().Get(slugParam)
	if slug == "" {
		slug = cookie.GetCookie(r, slugCookie)
	}
	return slug
}

func (a *SAMLAuthenticator) getSAMLMetadataUrlForSlug(ctx context.Context, slug string) (*url.URL, error) {
	group, err := a.groupForSlug(ctx, slug)
	if err != nil {
		return nil, err
	}
	if group.SamlIdpMetadataUrl == "" {
		return nil, status.UnauthenticatedErrorf("Group %s does not have SAML configured", slug)
	}
	metadataUrl, err := url.Parse(group.SamlIdpMetadataUrl)
	if err != nil {
		return nil, err
	}
	return metadataUrl, nil
}

func (a *SAMLAuthenticator) groupForSlug(ctx context.Context, slug string) (*tables.Group, error) {
	userDB := a.env.GetUserDB()
	if userDB == nil {
		return nil, status.UnauthenticatedErrorf("Not Implemented")
	}
	if slug == "" {
		return nil, status.UnauthenticatedErrorf("Slug is required.")
	}
	return userDB.GetGroupByURLIdentifier(ctx, slug)
}

func (a *SAMLAuthenticator) subjectIDAndSessionFromContext(ctx context.Context) (string, samlsp.SessionWithAttributes, error) {
	entityID, ok := ctx.Value(contextSamlEntityIDKey).(string)
	if !ok || entityID == "" {
		return "", nil, status.UnauthenticatedError("No SAML User found")
	}
	sa, ok := ctx.Value(contextSamlSessionKey).(samlsp.SessionWithAttributes)
	if !ok {
		return "", nil, status.UnauthenticatedError("No SAML User found")
	}
	subject := firstSet(sa.GetAttributes(), samlSubjectAttributes)
	if subject == "" {
		return "", sa, status.PermissionDeniedError(
			"SAML assertion does not contain a subject identifier. " +
				"Configure your identity provider to include a SAML AttributeStatement " +
				"with one of: 'email', 'username', 'user_id', or " +
				"'urn:oasis:names:tc:SAML:attribute:subject-id'.")
	}
	return fmt.Sprintf("%s/%s", entityID, subject), sa, nil
}

func firstSet(attributes samlsp.Attributes, keys []string) string {
	for _, key := range keys {
		value := attributes.Get(key)
		if value == "" {
			continue
		}
		return value
	}
	return ""
}
