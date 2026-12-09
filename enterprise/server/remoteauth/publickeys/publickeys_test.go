package publickeys_test

import (
	"context"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/remoteauth/publickeys"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/golang-jwt/jwt/v4"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	authpb "github.com/buildbuddy-io/buildbuddy/proto/auth"
)

type fakeAuthClient struct {
	authpb.AuthServiceClient
	keys []string
	err  error
}

func (c *fakeAuthClient) GetPublicKeys(ctx context.Context, req *authpb.GetPublicKeysRequest, opts ...grpc.CallOption) (*authpb.GetPublicKeysResponse, error) {
	if c.err != nil {
		return nil, c.err
	}
	rsp := &authpb.GetPublicKeysResponse{}
	for _, key := range c.keys {
		rsp.PublicKeys = append(rsp.PublicKeys, &authpb.PublicKey{Key: &key})
	}
	return rsp, nil
}

func es256Keys(keys ...string) []claims.VerificationKey {
	verificationKeys := make([]claims.VerificationKey, 0, len(keys))
	for _, key := range keys {
		verificationKeys = append(verificationKeys, claims.VerificationKey{Key: key, SigningMethod: jwt.SigningMethodES256})
	}
	return verificationKeys
}

func TestRefresh(t *testing.T) {
	client := &fakeAuthClient{keys: []string{"key1"}}
	provider := publickeys.NewProvider(t.Context(), client, clockwork.NewFakeClock())

	// There should be no keys until the first refresh.
	require.Empty(t, provider.Keys())
	err := provider.Refresh()
	require.NoError(t, err)
	require.Equal(t, es256Keys("key1"), provider.Keys())

	// If a refresh fails, the keys fetched earlier should be kept.
	client.err = status.UnavailableError("auth service is unavailable")
	err = provider.Refresh()
	require.Error(t, err)
	require.Equal(t, es256Keys("key1"), provider.Keys())

	// The next successful refresh should replace the keys.
	client.err = nil
	client.keys = []string{"key2", "key1"}
	err = provider.Refresh()
	require.NoError(t, err)
	require.Equal(t, es256Keys("key2", "key1"), provider.Keys())
}
