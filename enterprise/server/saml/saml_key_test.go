package saml

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/stretchr/testify/require"
)

func selfSignedPEM(t *testing.T, key any, pub any) (certPEM, keyPEM string) {
	t.Helper()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "saml-key-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	certPEM = string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	keyPEM = string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	return certPEM, keyPEM
}

func TestLoadNewKeyPair(t *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	rsaCert, rsaKeyPEM := selfSignedPEM(t, rsaKey, &rsaKey.PublicKey)
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	ecCert, ecKeyPEM := selfSignedPEM(t, ecKey, &ecKey.PublicKey)

	for _, tc := range []struct {
		name      string
		cert, key string
		wantNil   bool
		wantErr   bool
	}{
		{name: "unset", wantNil: true},
		{name: "cert only", cert: rsaCert, wantErr: true},
		{name: "key only", key: rsaKeyPEM, wantErr: true},
		{name: "mismatched pair", cert: rsaCert, key: ecKeyPEM, wantErr: true},
		{name: "not RSA", cert: ecCert, key: ecKeyPEM, wantErr: true},
		{name: "valid", cert: rsaCert, key: rsaKeyPEM},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "auth.saml.new_cert", tc.cert)
			flags.Set(t, "auth.saml.new_key", tc.key)
			kp, err := loadNewKeyPair()
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			if tc.wantNil {
				require.Nil(t, kp)
				return
			}
			require.NotNil(t, kp)
			require.NotNil(t, kp.Leaf)
			require.True(t, rsaKey.Equal(kp.PrivateKey))
		})
	}
}
