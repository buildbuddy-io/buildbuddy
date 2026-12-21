package main

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/auth"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/backends/configsecrets"
	"github.com/buildbuddy-io/buildbuddy/server/config"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/ssl"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_server"
	"github.com/buildbuddy-io/buildbuddy/server/util/healthcheck"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/monitoring"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/tracing"
	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/crypto/ssh"

	cgpb "github.com/buildbuddy-io/buildbuddy/proto/certgenerator"
)

var (
	serverType     = flag.String("server_type", "certgenerator-server", "The server type to match on health checks")
	listen         = flag.String("listen", "0.0.0.0", "The interface to listen on (default: 0.0.0.0)")
	port           = flag.Int("port", 8080, "The port to listen for HTTP traffic on")
	monitoringPort = flag.Int("monitoring_port", 9090, "The port to listen for monitoring traffic on")

	tokenIssuer     = flag.String("certgenerator.token.issuer", "", "Issuer of the OIDC token against which it will be validated.")
	tokenClientID   = flag.String("certgenerator.token.client_id", "", "When verifying the OIDC token, only tokens for this client ID will be accepted.")
	domain          = flag.String("certgenerator.token.domain", "", "When verifying the OIDC token, only tokens for this domain will be accepted.")
	serviceAccounts = flag.Slice("certgenerator.token.service_accounts", []string{}, "List of allowed service accounts.")

	sshCertDuration   = flag.Duration("certgenerator.ssh.validity", 12*time.Hour, "How long the generated certificate will be valid.")
	sshCertPrincipals = flag.String("certgenerator.ssh.principals", "", "Comma separated list of principals to include in the generated certificate.")

	caKeyFile = flag.String("certgenerator.ca_key_file", "", "Path to a PEM encoded certificate authority key file used to issue temporary user certificates.")
	caKey     = flag.String("certgenerator.ca_key", "", "PEM encoded certificate authority key used to issue temporary user certificates.", flag.Secret)

	kubernetesClusters     = flag.Slice("certgenerator.kubernetes.clusters", []KubernetesCluster{}, "List of clusters for which certificates will be generated.")
	kubernetesCertDuration = flag.Duration("certgenerator.kubernetes.validity", 12*time.Hour, "How long the generated certificate will be valid.")

	tunnelCAFile     = flag.String("certgenerator.tunnel.ca_file", "", "Path to a PEM encoded CA certificate used to issue WireGuard gateway client certificates.")
	tunnelCA         = flag.String("certgenerator.tunnel.ca", "", "PEM encoded CA certificate used to issue WireGuard gateway client certificates.")
	tunnelCAKeyFile  = flag.String("certgenerator.tunnel.ca_key_file", "", "Path to a PEM encoded CA key file used to issue WireGuard gateway client certificates.")
	tunnelCAKey      = flag.String("certgenerator.tunnel.ca_key", "", "PEM encoded CA key used to issue WireGuard gateway client certificates.", flag.Secret)
	tunnelCertExpiry = flag.Duration("certgenerator.tunnel.validity", 12*time.Hour, "How long the generated gateway client certificate will be valid.")
	tunnelGateways   = flag.Slice("certgenerator.tunnel.gateways", []TunnelGateway{}, "Relay gateways and the DNS zones each serves, sent to the tunnel client with its tunnel certificate. Every zone suffix must be under "+tunnelZoneParent+".")
)

const (
	// Allow user to get an interactive prompt when using SSH.
	allowPty            = "permit-pty"
	allowPortForwarding = "permit-port-forwarding"
)

type KubernetesCluster struct {
	Name        string `yaml:"name"`
	Server      string `yaml:"server"`
	ServerCA    string `yaml:"server_ca"`
	ClientCA    string `yaml:"client_ca"`
	ClientCAKey string `yaml:"client_ca_key"`
}

// tunnelZoneParent is the one DNS suffix the tunnel client routes to its own
// resolver when it is installed. Every zone lives under it, so zones added
// here later need no change on the workstation.
const tunnelZoneParent = "bb.internal"

// TunnelGateway is a relay gateway and the DNS zones it serves. See
// TunnelGateway in certgenerator.proto.
type TunnelGateway struct {
	Target string       `yaml:"target"`
	Zones  []TunnelZone `yaml:"zones"`
}

// TunnelZone is a DNS suffix the tunnel client claims. See TunnelZone in
// certgenerator.proto.
type TunnelZone struct {
	Suffix    string `yaml:"suffix"`
	RewriteTo string `yaml:"rewrite_to"`
}

type parsedKubernetesCluster struct {
	*KubernetesCluster
	parsedClientCA    *x509.Certificate
	parsedClientCAKey *ecdsa.PrivateKey
}

func parseCertificate(data []byte) (*x509.Certificate, error) {
	cd, _ := pem.Decode(data)
	if cd == nil {
		return nil, status.InvalidArgumentError("certificate did not contain valid PEM data")
	}
	cert, err := x509.ParseCertificate(cd.Bytes)
	if err != nil {
		return nil, status.UnknownErrorf("could not parse certificate: %s", err)
	}
	return cert, nil
}

func parseCertificateKey(data []byte) (*ecdsa.PrivateKey, error) {
	kd, _ := pem.Decode(data)
	if kd == nil {
		return nil, status.InvalidArgumentErrorf("certificate key did not contain valid PEM data")
	}
	key, err := x509.ParseECPrivateKey(kd.Bytes)
	if err != nil {
		return nil, status.UnknownErrorf("could not parse certificate key: %s", err)
	}
	return key, nil
}

func parseKubernetesClusterConfig(c *KubernetesCluster) (*parsedKubernetesCluster, error) {
	_, err := parseCertificate([]byte(c.ServerCA))
	if err != nil {
		return nil, status.InvalidArgumentErrorf("could not load server CA for cluster %q: %s", c.Name, err)
	}
	pca, err := parseCertificate([]byte(c.ClientCA))
	if err != nil {
		return nil, status.InvalidArgumentErrorf("could not load client CA for cluster %q: %s", c.Name, err)
	}
	pk, err := parseCertificateKey([]byte(c.ClientCAKey))
	if err != nil {
		return nil, status.InvalidArgumentErrorf("could not load client CA key for cluster %q: %s", c.Name, err)
	}
	return &parsedKubernetesCluster{
		KubernetesCluster: c,
		parsedClientCA:    pca,
		parsedClientCAKey: pk,
	}, nil
}

type generator struct {
	verifier *oidc.IDTokenVerifier

	sshSigner          ssh.Signer
	kubernetesClusters []*parsedKubernetesCluster

	// tunnelCA issues WireGuard gateway client certificates. Nil when no
	// tunnel CA is configured, in which case no such certificate is returned.
	tunnelCA *ssl.CACert
	// tunnelGateways is sent with each tunnel certificate: the relay gateways
	// and the DNS zones each serves, so workstations need no zone config.
	tunnelGateways []*cgpb.TunnelGateway
}

type claims struct {
	Subject             string `json:"sub"`
	Domain              string `json:"hd"`
	Email               string `json:"email"`
	EmailVerified       bool   `json:"email_verified"`
	AuthorizedPresenter string `json:"azp"`
}

func validateUser(c *claims) error {
	// Google sets azp to the service account's email on tokens minted from a
	// key, and to its numeric ID (the subject) on tokens minted through the IAM
	// Credentials API, e.g. via workload identity federation.
	if c.Domain == "" && slices.Contains(*serviceAccounts, c.Email) && (c.AuthorizedPresenter == c.Email || (c.Subject != "" && c.AuthorizedPresenter == c.Subject)) {
		return nil
	}
	if c.Domain != *domain {
		return status.PermissionDeniedErrorf("invalid domain %q", c.Domain)
	}
	return nil
}

func (g *generator) generateSSHCerts(c *claims, req *cgpb.GenerateRequest, rsp *cgpb.GenerateResponse) error {
	pk, _, _, _, err := ssh.ParseAuthorizedKey([]byte(req.GetSshPublicKey()))
	if err != nil {
		return status.InvalidArgumentErrorf("could not parse public key: %s", err)
	}
	cert := ssh.Certificate{
		Key:             pk,
		CertType:        ssh.UserCert,
		KeyId:           c.Email,
		ValidPrincipals: strings.Split(*sshCertPrincipals, ","),
		ValidAfter:      uint64(time.Now().Unix()),
		ValidBefore:     uint64(time.Now().Add(*sshCertDuration).Unix()),
	}
	cert.Permissions.Extensions = map[string]string{allowPty: "", allowPortForwarding: ""}
	if err := cert.SignCert(rand.Reader, g.sshSigner); err != nil {
		return err
	}
	rsp.SshCert = string(ssh.MarshalAuthorizedKey(&cert))
	return nil
}

func (g *generator) generateKubernetesCerts(c *claims, req *cgpb.GenerateRequest, rsp *cgpb.GenerateResponse) error {
	for _, kc := range g.kubernetesClusters {
		caCert := &ssl.CACert{
			Cert: kc.parsedClientCA,
			Key:  kc.parsedClientCAKey,
		}
		// The apiserver takes the common name as the username, so audit logs
		// name the caller. Access comes from the system:masters group.
		subject := pkix.Name{
			Organization: []string{"system:masters"},
			CommonName:   c.Email,
		}
		cert, key, err := ssl.GenerateCert(subject, caCert, *kubernetesCertDuration)
		if err != nil {
			return err
		}
		rsp.KubernetesCredentials = append(rsp.KubernetesCredentials, &cgpb.KubernetesClusterCredentials{
			Name:          kc.Name,
			Server:        kc.Server,
			ServerCa:      kc.ServerCA,
			ClientCa:      kc.ClientCA,
			ClientCert:    cert,
			ClientCertKey: key,
		})
	}
	return nil
}

// tunnelNotBeforeSkew is how far a tunnel certificate's validity is backdated,
// so a gateway whose clock trails ours does not reject a certificate that was
// issued seconds ago.
const tunnelNotBeforeSkew = 5 * time.Minute

// generateTunnelCert issues the client certificate used to authenticate against
// WireGuard gateways, for the public key the client sent. The common name of
// the cert identifies the user.
func (g *generator) generateTunnelCert(c *claims, req *cgpb.GenerateRequest, rsp *cgpb.GenerateResponse) error {
	if g.tunnelCA == nil || req.GetTunnelPublicKey() == "" {
		return nil
	}
	// Don't allow for service accounts at this time.
	if c.Domain == "" {
		return nil
	}

	pub, err := parseTunnelPublicKey(req.GetTunnelPublicKey())
	if err != nil {
		return err
	}
	serialLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return status.InternalErrorf("could not generate serial number: %s", err)
	}
	now := time.Now()
	template := x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   c.Email,
			Organization: []string{"BuildBuddy Tunnel"},
		},
		EmailAddresses:        []string{c.Email},
		NotBefore:             now.Add(-tunnelNotBeforeSkew),
		NotAfter:              now.Add(*tunnelCertExpiry),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, g.tunnelCA.Cert, pub, g.tunnelCA.Key)
	if err != nil {
		return status.InternalErrorf("could not sign tunnel certificate: %s", err)
	}

	rsp.TunnelCredentials = &cgpb.TunnelCredentials{
		ClientCert: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})),
		Ca:         string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: g.tunnelCA.Cert.Raw})),
		Gateways:   g.tunnelGateways,
	}
	return nil
}

// parseTunnelGateways validates the configured gateways and zones.
func parseTunnelGateways(gateways []TunnelGateway) ([]*cgpb.TunnelGateway, error) {
	var out []*cgpb.TunnelGateway
	seen := make(map[string]string) // zone suffix -> gateway target
	targets := make(map[string]bool)
	for _, gw := range gateways {
		target := strings.TrimSpace(gw.Target)
		u, err := url.Parse(target)
		if err != nil || (u.Scheme != "grpc" && u.Scheme != "grpcs") || u.Host == "" {
			return nil, status.FailedPreconditionErrorf("tunnel gateway %q: target must be a grpc:// or grpcs:// target", gw.Target)
		}
		if targets[target] {
			return nil, status.FailedPreconditionErrorf("tunnel gateway %q: listed twice", target)
		}
		targets[target] = true
		if len(gw.Zones) == 0 {
			return nil, status.FailedPreconditionErrorf("tunnel gateway %q: no zones", target)
		}
		pgw := &cgpb.TunnelGateway{Target: target}
		for _, z := range gw.Zones {
			suffix := strings.ToLower(strings.Trim(strings.TrimSpace(z.Suffix), "."))
			if suffix == "" {
				return nil, status.FailedPreconditionErrorf("tunnel gateway %q: zone suffix is required", target)
			}
			if suffix != tunnelZoneParent && !strings.HasSuffix(suffix, "."+tunnelZoneParent) {
				return nil, status.FailedPreconditionErrorf("tunnel zone %q: suffix must be under %s, which is what the client routes to the tunnel", suffix, tunnelZoneParent)
			}
			for other, otherTarget := range seen {
				if suffix == other || strings.HasSuffix(suffix, "."+other) || strings.HasSuffix(other, "."+suffix) {
					return nil, status.FailedPreconditionErrorf("tunnel zone %q (%s) overlaps zone %q (%s)", suffix, target, other, otherTarget)
				}
			}
			seen[suffix] = target
			pgw.Zones = append(pgw.Zones, &cgpb.TunnelZone{
				Suffix:    suffix,
				RewriteTo: strings.Trim(strings.TrimSpace(z.RewriteTo), "."),
			})
		}
		out = append(out, pgw)
	}
	return out, nil
}

func (g *generator) loadTunnelConfig() error {
	if *tunnelCAFile == "" && *tunnelCA == "" && *tunnelCAKeyFile == "" && *tunnelCAKey == "" {
		if len(*tunnelGateways) > 0 {
			return status.FailedPreconditionError("certgenerator.tunnel.gateways needs a tunnel CA")
		}
		return nil
	}
	ca, err := loadTunnelCA(*tunnelCAFile, *tunnelCA, *tunnelCAKeyFile, *tunnelCAKey)
	if err != nil {
		return err
	}
	gateways, err := parseTunnelGateways(*tunnelGateways)
	if err != nil {
		return err
	}
	g.tunnelCA = ca
	g.tunnelGateways = gateways
	log.Infof("Tunnel CA loaded; issuing gateway client certificates valid for %s, for %d gateways.", *tunnelCertExpiry, len(gateways))
	return nil
}

// parseTunnelPublicKey accepts only ECDSA P-256 keys.
func parseTunnelPublicKey(pemKey string) (crypto.PublicKey, error) {
	block, _ := pem.Decode([]byte(pemKey))
	if block == nil || block.Type != "PUBLIC KEY" {
		return nil, status.InvalidArgumentError("tunnel_public_key is not a PEM encoded PUBLIC KEY block")
	}
	pub, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, status.InvalidArgumentErrorf("could not parse tunnel_public_key: %s", err)
	}
	k, ok := pub.(*ecdsa.PublicKey)
	if !ok {
		return nil, status.InvalidArgumentErrorf("tunnel_public_key must be an ECDSA P-256 key, got %T", pub)
	}
	if k.Curve != elliptic.P256() {
		return nil, status.InvalidArgumentErrorf("tunnel_public_key must be an ECDSA P-256 key, got curve %s", k.Curve.Params().Name)
	}
	return k, nil
}

// loadTunnelCA loads and sanity-checks the tunnel CA so a misconfiguration
// fails at startup rather than on every certificate request.
func loadTunnelCA(certFile, certPEM, keyFile, keyPEM string) (*ssl.CACert, error) {
	caCert, err := ssl.LoadCertificate(certFile, certPEM)
	if err != nil {
		return nil, status.FailedPreconditionErrorf("could not load tunnel CA certificate: %s", err)
	}
	caKey, err := ssl.LoadCertificateKey(keyFile, keyPEM)
	if err != nil {
		return nil, status.FailedPreconditionErrorf("could not load tunnel CA key: %s", err)
	}
	if !caCert.IsCA {
		return nil, status.FailedPreconditionError("tunnel CA certificate is not a CA (basicConstraints CA:TRUE is missing)")
	}
	// The gateway's x509.Verify holds the CA to these when it checks any leaf
	// we issue: keyCertSign if keyUsage is set at all, and clientAuth if the
	// CA restricts extended key usage.
	if caCert.KeyUsage != 0 && caCert.KeyUsage&x509.KeyUsageCertSign == 0 {
		return nil, status.FailedPreconditionError("tunnel CA certificate cannot sign certificates (keyUsage lacks keyCertSign)")
	}
	restrictsEKU := len(caCert.ExtKeyUsage) > 0 || len(caCert.UnknownExtKeyUsage) > 0
	if restrictsEKU && !slices.Contains(caCert.ExtKeyUsage, x509.ExtKeyUsageClientAuth) && !slices.Contains(caCert.ExtKeyUsage, x509.ExtKeyUsageAny) {
		return nil, status.FailedPreconditionError("tunnel CA certificate cannot issue client certificates (extendedKeyUsage lacks clientAuth)")
	}
	pub, ok := caKey.Public().(interface{ Equal(crypto.PublicKey) bool })
	if !ok || !pub.Equal(caCert.PublicKey) {
		return nil, status.FailedPreconditionError("tunnel CA key does not match the tunnel CA certificate")
	}
	return &ssl.CACert{Cert: caCert, Key: caKey}, nil
}

func (g *generator) Generate(ctx context.Context, req *cgpb.GenerateRequest) (*cgpb.GenerateResponse, error) {
	idToken, err := g.verifier.Verify(ctx, req.GetToken())
	if err != nil {
		return nil, status.PermissionDeniedErrorf("invalid token: %s", err)
	}
	c := &claims{}
	if err := idToken.Claims(c); err != nil {
		return nil, status.PermissionDeniedErrorf("could not parse claims: %s", err)
	}

	log.Infof("Certificate request for: %+v", c)

	if !c.EmailVerified {
		return nil, status.PermissionDeniedError("email not verified")
	}
	if err := validateUser(c); err != nil {
		return nil, status.PermissionDeniedErrorf("invalid domain %q for user %q", c.Domain, c.Email)
	}

	log.Infof("Generating certificates for: %+v", c)

	rsp := &cgpb.GenerateResponse{}

	if req.GetSshPublicKey() != "" {
		if err := g.generateSSHCerts(c, req, rsp); err != nil {
			return nil, err
		}
	}

	if err := g.generateKubernetesCerts(c, req, rsp); err != nil {
		return nil, err
	}

	if err := g.generateTunnelCert(c, req, rsp); err != nil {
		return nil, err
	}

	return rsp, nil
}

func newGenerator(ctx context.Context) (*generator, error) {
	provider, err := oidc.NewProvider(ctx, *tokenIssuer)
	if err != nil {
		return nil, status.UnavailableErrorf("could not create OIDC provider: %s", err)
	}
	key, err := ssl.LoadCertificateKey(*caKeyFile, *caKey)
	if err != nil {
		return nil, status.FailedPreconditionErrorf("could not load CA certificate: %s", err)
	}
	s, err := ssh.NewSignerFromKey(key)
	if err != nil {
		return nil, err
	}

	var kcs []*parsedKubernetesCluster
	for _, kc := range *kubernetesClusters {
		pkc, err := parseKubernetesClusterConfig(&kc)
		if err != nil {
			return nil, err
		}
		kcs = append(kcs, pkc)
	}

	g := &generator{
		verifier:           provider.Verifier(&oidc.Config{ClientID: *tokenClientID}),
		sshSigner:          s,
		kubernetesClusters: kcs,
	}

	if err := g.loadTunnelConfig(); err != nil {
		return nil, err
	}
	return g, nil
}

func main() {
	flag.Parse()
	if err := configsecrets.Configure(); err != nil {
		log.Fatalf("Could not prepare config secrets provider: %s", err)
	}
	if err := config.Load(); err != nil {
		log.Fatalf("Error loading config from file: %s", err)
	}
	if err := log.Configure(); err != nil {
		fmt.Printf("Error configuring logging: %s", err)
		os.Exit(1)
	}
	healthChecker := healthcheck.NewHealthChecker(*serverType)
	env := real_environment.NewRealEnv(healthChecker)
	env.SetMux(tracing.NewHttpServeMux(http.NewServeMux()))
	if err := auth.RegisterNullAuth(env); err != nil {
		log.Fatalf("Could not configure auth: %s", err)
	}

	if err := ssl.Register(env); err != nil {
		log.Fatalf("Could not enable SSL: %s", err)
	}

	ctx := context.Background()
	gen, err := newGenerator(ctx)
	if err != nil {
		log.Fatalf("Could not create generator: %s", err)
	}

	s, err := grpc_server.New(env, grpc_server.GRPCPort(), false /*=ssl*/, grpc_server.GRPCServerConfig{})
	if err != nil {
		log.Fatalf("Could not create gRPC server: %s", err)
	}
	cgpb.RegisterCertGeneratorServer(s.GetServer(), gen)
	if err := s.Start(); err != nil {
		log.Fatalf("Could not start gRPC server: %s", err)
	}

	if env.GetSSLService().IsEnabled() {
		s, err := grpc_server.New(env, grpc_server.GRPCSPort(), true /*=ssl*/, grpc_server.GRPCServerConfig{})
		if err != nil {
			log.Fatalf("Could not create gRPC server: %s", err)
		}
		cgpb.RegisterCertGeneratorServer(s.GetServer(), gen)
		if err := s.Start(); err != nil {
			log.Fatalf("Could not start gRPC server: %s", err)
		}
	}

	env.GetMux().Handle("/healthz", env.GetHealthChecker().LivenessHandler())
	env.GetMux().Handle("/readyz", env.GetHealthChecker().ReadinessHandler())

	server := &http.Server{
		Addr:    fmt.Sprintf("%s:%d", *listen, *port),
		Handler: env.GetMux(),
	}

	go func() {
		server.ListenAndServe()
	}()

	monitoring.StartMonitoringHandler(env, fmt.Sprintf("%s:%d", *listen, *monitoringPort))

	healthChecker.WaitForGracefulShutdown()
}
