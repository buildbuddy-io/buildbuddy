package auth_service_test

import (
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/buildbuddy_enterprise"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testkeys"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_client"
	"github.com/stretchr/testify/require"

	authpb "github.com/buildbuddy-io/buildbuddy/proto/auth"
)

func TestGetPublicKeysAfterStartup(t *testing.T) {
	user := testkeys.GenerateES256KeyPair(t)
	identity := testkeys.GenerateES384KeyPair(t)
	app := buildbuddy_enterprise.Run(t,
		"--auth.jwt_es256_private_key="+user.PrivateKeyPEM,
		"--app.client_identity.environment=dev",
		"--app.client_identity.private_key="+identity.PrivateKeyPEM,
		"--app.client_identity.client=app",
		"--app.client_identity.origin=internal",
	)
	conn, err := grpc_client.DialSimple(app.GRPCAddress())
	require.NoError(t, err)
	defer conn.Close()

	keys, err := authpb.NewAuthServiceClient(conn).GetPublicKeys(t.Context(), &authpb.GetPublicKeysRequest{})
	require.NoError(t, err)
	require.Len(t, keys.GetPublicKeys(), 1)
	require.Equal(t, user.PublicKeyPEM, keys.GetPublicKeys()[0].GetKey())
	require.Len(t, keys.GetClientIdentityPublicKeys(), 1)
	require.Equal(t, identity.PublicKeyPEM, keys.GetClientIdentityPublicKeys()[0].GetKey())
}
