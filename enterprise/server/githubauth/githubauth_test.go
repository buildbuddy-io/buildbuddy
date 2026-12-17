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

func setStage(t *testing.T, env *testenv.TestEnv, stage string) {
	tp := openfeatureTesting.NewTestProvider()
	tp.UsingFlags(t, map[string]memprovider.InMemoryFlag{
		rotationExperiment: {
			State:          memprovider.Enabled,
			DefaultVariant: "v",
			Variants:       map[string]any{"v": stage},
		},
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
		stage       string
		wantSignKey string
		wantOldOK   bool
		wantNewOK   bool
	}{
		{name: "no new key, unset stage", wantSignKey: oldKey, wantOldOK: true},
		{name: "no new key, sign-new", stage: "sign-new", wantSignKey: oldKey, wantOldOK: true},
		{name: "no new key, reject-old", stage: "reject-old", wantSignKey: oldKey, wantOldOK: true},
		{name: "new key, unset stage", newKeySet: true, wantSignKey: oldKey, wantOldOK: true, wantNewOK: true},
		{name: "new key, unknown stage", newKeySet: true, stage: "bogus", wantSignKey: oldKey, wantOldOK: true, wantNewOK: true},
		{name: "new key, sign-new", newKeySet: true, stage: "sign-new", wantSignKey: newKey, wantOldOK: true, wantNewOK: true},
		{name: "new key, reject-old", newKeySet: true, stage: "reject-old", wantSignKey: newKey, wantNewOK: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "github.jwt_key", oldKey)
			if tc.newKeySet {
				flags.Set(t, "github.new_jwt_key", newKey)
			}
			env := testenv.GetTestEnv(t)
			setStage(t, env, tc.stage)
			stage := (&githubAuthenticator{env: env}).rotationStage(context.Background())

			signed, err := assembleJWT(stage, newToken())
			require.NoError(t, err)
			_, err = jwt.Parse(signed, func(*jwt.Token) (any, error) { return []byte(tc.wantSignKey), nil })
			require.NoError(t, err)

			u, err := verifyTokenAndExtractUser(stage, signWith(t, oldKey, newToken()), true)
			if tc.wantOldOK {
				require.NoError(t, err)
				require.Equal(t, "octocat", u.Login)
			} else {
				require.Error(t, err)
			}
			u, err = verifyTokenAndExtractUser(stage, signWith(t, newKey, newToken()), true)
			if tc.wantNewOK {
				require.NoError(t, err)
				require.Equal(t, "octocat", u.Login)
			} else {
				require.Error(t, err)
			}
			_, err = verifyTokenAndExtractUser(stage, signWith(t, "other-key", newToken()), true)
			require.Error(t, err)

			// A cookie we sign must always verify under the same stage.
			_, err = verifyTokenAndExtractUser(stage, signed, true)
			require.NoError(t, err)
		})
	}
}

func TestNilExperimentProviderUsesDefaults(t *testing.T) {
	flags.Set(t, "github.jwt_key", oldKey)
	flags.Set(t, "github.new_jwt_key", newKey)
	env := testenv.GetTestEnv(t)
	require.Nil(t, env.GetExperimentFlagProvider())

	stage := (&githubAuthenticator{env: env}).rotationStage(context.Background())
	signed, err := assembleJWT(stage, newToken())
	require.NoError(t, err)
	_, err = jwt.Parse(signed, func(*jwt.Token) (any, error) { return []byte(oldKey), nil })
	require.NoError(t, err)
	_, err = verifyTokenAndExtractUser(stage, signed, true)
	require.NoError(t, err)
}

func TestExpiredTokenRejectedOnlyWhenCheckingExpiry(t *testing.T) {
	flags.Set(t, "github.jwt_key", oldKey)
	flags.Set(t, "github.new_jwt_key", newKey)
	tok := newToken()
	tok.Expiry = time.Now().Add(-time.Hour).Unix()
	for name, key := range map[string]string{"old key": oldKey, "new key": newKey} {
		t.Run(name, func(t *testing.T) {
			s := signWith(t, key, tok)
			_, err := verifyTokenAndExtractUser("", s, true)
			require.Error(t, err)
			_, err = verifyTokenAndExtractUser("", s, false)
			require.NoError(t, err)
		})
	}
}
