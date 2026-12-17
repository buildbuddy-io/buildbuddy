package githubauth

import (
	"context"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/experiments"
	"github.com/buildbuddy-io/buildbuddy/server/backends/github"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/golang-jwt/jwt/v4"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/memprovider"
	"github.com/stretchr/testify/require"

	openfeatureTesting "github.com/open-feature/go-sdk/openfeature/testing"
)

const (
	oldKey = "old-key"
	newKey = "new-key"
)

func newToken() *token {
	return &token{
		GithubUser: &github.GithubUserResponse{Login: "octocat"},
		Expiry:     time.Now().Add(time.Hour).Unix(),
	}
}

func signWith(t *testing.T, key string, tok *token) string {
	s, err := jwt.NewWithClaims(jwt.SigningMethodHS256, tok).SignedString([]byte(key))
	require.NoError(t, err)
	return s
}

func setExperiments(t *testing.T, env *testenv.TestEnv, signWithNew, rejectOld bool) {
	tp := openfeatureTesting.NewTestProvider()
	boolFlag := func(v bool) memprovider.InMemoryFlag {
		return memprovider.InMemoryFlag{
			State:          memprovider.Enabled,
			DefaultVariant: "v",
			Variants:       map[string]any{"v": v},
		}
	}
	tp.UsingFlags(t, map[string]memprovider.InMemoryFlag{
		signWithNewKeyExperiment: boolFlag(signWithNew),
		rejectOldKeyExperiment:   boolFlag(rejectOld),
	})
	require.NoError(t, openfeature.SetProviderAndWait(tp))
	t.Cleanup(tp.Cleanup)
	fp, err := experiments.NewFlagProvider("test")
	require.NoError(t, err)
	env.SetExperimentFlagProvider(fp)
}

func TestKeyRotation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		newKeySet   bool
		signWithNew bool
		rejectOld   bool
		wantSignKey string
		wantOldOK   bool
		wantNewOK   bool
	}{
		{name: "defaults without new key", wantSignKey: oldKey, wantOldOK: true},
		{name: "defaults with new key", newKeySet: true, wantSignKey: oldKey, wantOldOK: true, wantNewOK: true},
		{name: "sign with new", newKeySet: true, signWithNew: true, wantSignKey: newKey, wantOldOK: true, wantNewOK: true},
		{name: "reject old without new key is a no-op", rejectOld: true, wantSignKey: oldKey, wantOldOK: true},
		{name: "reject old", newKeySet: true, rejectOld: true, wantSignKey: oldKey, wantNewOK: true},
		{name: "sign with new and reject old", newKeySet: true, signWithNew: true, rejectOld: true, wantSignKey: newKey, wantNewOK: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "github.jwt_key", oldKey)
			if tc.newKeySet {
				flags.Set(t, "github.new_jwt_key", newKey)
			}
			env := testenv.GetTestEnv(t)
			setExperiments(t, env, tc.signWithNew, tc.rejectOld)
			ctx := context.Background()

			signed, err := assembleJWT(ctx, env, newToken())
			require.NoError(t, err)
			_, err = jwt.Parse(signed, func(*jwt.Token) (any, error) { return []byte(tc.wantSignKey), nil })
			require.NoError(t, err)

			u, err := verifyTokenAndExtractUser(ctx, env, signWith(t, oldKey, newToken()), true)
			if tc.wantOldOK {
				require.NoError(t, err)
				require.Equal(t, "octocat", u.Login)
			} else {
				require.Error(t, err)
			}
			u, err = verifyTokenAndExtractUser(ctx, env, signWith(t, newKey, newToken()), true)
			if tc.wantNewOK {
				require.NoError(t, err)
				require.Equal(t, "octocat", u.Login)
			} else {
				require.Error(t, err)
			}
			_, err = verifyTokenAndExtractUser(ctx, env, signWith(t, "other-key", newToken()), true)
			require.Error(t, err)
		})
	}
}

func TestNilExperimentProviderUsesDefaults(t *testing.T) {
	flags.Set(t, "github.jwt_key", oldKey)
	flags.Set(t, "github.new_jwt_key", newKey)
	env := testenv.GetTestEnv(t)
	require.Nil(t, env.GetExperimentFlagProvider())
	ctx := context.Background()

	signed, err := assembleJWT(ctx, env, newToken())
	require.NoError(t, err)
	_, err = jwt.Parse(signed, func(*jwt.Token) (any, error) { return []byte(oldKey), nil })
	require.NoError(t, err)
	_, err = verifyTokenAndExtractUser(ctx, env, signed, true)
	require.NoError(t, err)
}

func TestSignWithNewKeyFallsBackToOldKeyWithoutNewKey(t *testing.T) {
	flags.Set(t, "github.jwt_key", oldKey)
	env := testenv.GetTestEnv(t)
	setExperiments(t, env, true, false)

	s, err := assembleJWT(context.Background(), env, newToken())
	require.NoError(t, err)
	_, err = verifyTokenAndExtractUser(context.Background(), env, s, true)
	require.NoError(t, err)
	_, err = jwt.Parse(s, func(*jwt.Token) (any, error) { return []byte(oldKey), nil })
	require.NoError(t, err)
}

func TestExpiredTokenRejectedOnlyWhenCheckingExpiry(t *testing.T) {
	flags.Set(t, "github.jwt_key", oldKey)
	flags.Set(t, "github.new_jwt_key", newKey)
	env := testenv.GetTestEnv(t)
	tok := newToken()
	tok.Expiry = time.Now().Add(-time.Hour).Unix()
	for name, key := range map[string]string{"old key": oldKey, "new key": newKey} {
		t.Run(name, func(t *testing.T) {
			s := signWith(t, key, tok)
			_, err := verifyTokenAndExtractUser(context.Background(), env, s, true)
			require.Error(t, err)
			_, err = verifyTokenAndExtractUser(context.Background(), env, s, false)
			require.NoError(t, err)
		})
	}
}
