package authdb_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"math/rand"
	"net/url"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/backends/authdb"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/enterprise_testauth"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/enterprise_testenv"
	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauditlog"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/util/capabilities"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/db"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/subdomain"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"

	crand "crypto/rand"

	akpb "github.com/buildbuddy-io/buildbuddy/proto/api_key"
	alpb "github.com/buildbuddy-io/buildbuddy/proto/auditlog"
	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	ctxpb "github.com/buildbuddy-io/buildbuddy/proto/context"
	uidpb "github.com/buildbuddy-io/buildbuddy/proto/user_id"
)

func TestSessionInsertUpdateDeleteRead(t *testing.T) {
	ctx := context.Background()
	env := setupEnv(t)
	adb := env.GetAuthDB()

	// Insert many sessions; should all succeed
	const nSessions = 10
	for i := range nSessions {
		sid := strconv.Itoa(i)
		s := &tables.Session{
			SubID:        "SubID-" + sid,
			AccessToken:  "AccessToken-" + sid,
			RefreshToken: "RefreshToken-" + sid,
		}
		err := adb.InsertOrUpdateUserSession(ctx, sid, s)
		require.NoError(t, err)
	}

	// Try updating a random session; should succeed.
	sidToUpdate := strconv.Itoa(rand.Intn(nSessions))
	s := &tables.Session{AccessToken: "UPDATED-AccessToken-" + sidToUpdate}
	err := adb.InsertOrUpdateUserSession(ctx, sidToUpdate, s)
	require.NoError(t, err)

	// Try deleting a different random session; should succeed.
	sidToDelete := strconv.Itoa(rand.Intn(nSessions))
	for sidToDelete == sidToUpdate {
		sidToDelete = strconv.Itoa(rand.Intn(nSessions))
	}
	err = adb.ClearSession(ctx, sidToDelete)
	require.NoError(t, err)

	// Read back all the sessions, including the updated and deleted ones.
	for i := range nSessions {
		sid := strconv.Itoa(i)
		s, err := adb.ReadSession(ctx, sid)
		if sid == sidToDelete {
			require.Truef(
				t, db.IsRecordNotFound(err),
				"expected RecordNotFound, got: %v", err)
			continue
		}

		require.NoError(t, err)
		expected := &tables.Session{
			Model:        s.Model,
			SessionID:    sid,
			SubID:        "SubID-" + sid,
			AccessToken:  "AccessToken-" + sid,
			RefreshToken: "RefreshToken-" + sid,
		}
		if sid == sidToUpdate {
			expected.AccessToken = "UPDATED-AccessToken-" + sid
		}
		require.Equal(t, expected, s)
	}
}

func TestImpersonationKeys(t *testing.T) {
	flags.Set(t, "auth.api_key_group_cache_ttl", 0)
	ctx := context.Background()
	env := setupEnv(t)
	flags.Set(t, "app.create_group_per_user", true)
	flags.Set(t, "app.no_default_user_group", true)
	fakeClock := clockwork.NewFakeClock()
	env.SetClock(fakeClock)
	adb, err := authdb.NewAuthDB(env, env.GetDBHandle())
	require.NoError(t, err)

	users := enterprise_testauth.CreateRandomGroups(t, env)
	// Get a random admin user.
	var admin *tables.User
	for _, u := range users {
		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			admin = u
			break
		}
	}

	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	serverAdminCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)

	// Should not be able to create an impersonation key if you're not a server
	// admin.
	for _, u := range users {
		req := &akpb.CreateImpersonationApiKeyRequest{
			RequestContext: &ctxpb.RequestContext{GroupId: u.Groups[0].Group.GroupID},
		}
		_, err := env.GetBuildBuddyServer().CreateImpersonationApiKey(serverAdminCtx, req)
		require.Error(t, err)
		require.True(t, status.IsPermissionDeniedError(err))
	}

	// Now treat the random group we picked as the server admin group.
	// Same user should now be able to create an impersonation key for any
	// group.
	flags.Set(t, "auth.admin_group_id", admin.Groups[0].Group.GroupID)
	u := users[0]
	targetGroupID := u.Groups[0].Group.GroupID
	targetGroupAdminCtx, err := auth.WithAuthenticatedUser(ctx, u.UserID)
	require.NoError(t, err)
	_, err = adb.GetAPIKeys(targetGroupAdminCtx, targetGroupID, false /*=includeExpired*/)
	require.NoError(t, err)

	req := &akpb.CreateImpersonationApiKeyRequest{
		RequestContext: &ctxpb.RequestContext{GroupId: targetGroupID},
	}
	rsp, err := env.GetBuildBuddyServer().CreateImpersonationApiKey(serverAdminCtx, req)
	require.NoError(t, err)

	// Verify the new API key is usable and marked as impersonating.
	akg, err := adb.GetAPIKeyGroupFromAPIKey(ctx, rsp.GetApiKey().GetValue())
	require.NoError(t, err)
	require.True(t, akg.IsImpersonating(), "impersonation key should have IsImpersonating() == true")

	// Verify a regular (non-impersonation) API key is not marked as impersonating.
	adminGroupID := admin.Groups[0].Group.GroupID
	regularKeys, err := adb.GetAPIKeys(serverAdminCtx, adminGroupID, false /*=includeExpired*/)
	require.NoError(t, err)
	require.NotEmpty(t, regularKeys)
	regularAKG, err := adb.GetAPIKeyGroupFromAPIKey(ctx, regularKeys[0].Value)
	require.NoError(t, err)
	require.False(t, regularAKG.IsImpersonating(), "regular key should have IsImpersonating() == false")

	fakeClock.Advance(2 * time.Hour)

	_, err = adb.GetAPIKeyGroupFromAPIKey(ctx, rsp.GetApiKey().GetValue())
	require.Error(t, err)
	require.True(t, status.IsUnauthenticatedError(err))
}

func TestGroupKeyExpiration(t *testing.T) {
	flags.Set(t, "auth.api_key_group_cache_ttl", 0)
	ctx := context.Background()
	env := setupEnv(t)
	flags.Set(t, "app.create_group_per_user", true)
	flags.Set(t, "app.no_default_user_group", true)
	fakeClock := clockwork.NewFakeClock()
	env.SetClock(fakeClock)
	adb, err := authdb.NewAuthDB(env, env.GetDBHandle())
	require.NoError(t, err)
	// Use the same clock for keys accessed through the BuildBuddy server.
	env.SetAuthDB(adb)

	users := enterprise_testauth.CreateRandomGroups(t, env)
	// Get a random admin user.
	var admin *tables.User
	for _, u := range users {
		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			admin = u
			break
		}
	}
	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	authCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)

	req := &akpb.CreateApiKeyRequest{
		RequestContext: &ctxpb.RequestContext{GroupId: admin.Groups[0].Group.GroupID},
		ExpiresIn:      durationpb.New(1 * time.Hour),
	}
	rsp, err := env.GetBuildBuddyServer().CreateApiKey(authCtx, req)
	require.NoError(t, err)

	// Verify the new API key is usable and retrievable.
	_, err = adb.GetAPIKeyGroupFromAPIKey(ctx, rsp.GetApiKey().GetValue())
	require.NoError(t, err)
	key, err := adb.GetAPIKey(authCtx, rsp.GetApiKey().GetId())
	require.NoError(t, err)
	require.Equal(t, rsp.GetApiKey().GetValue(), key.Value)
	keys, err := adb.GetAPIKeys(authCtx, admin.Groups[0].Group.GroupID, false /*=includeExpired*/)
	require.NoError(t, err)
	require.Contains(t, apiKeyIDs(keys), rsp.GetApiKey().GetId())

	// Expire the key; should no longer be usable, and its value should no
	// longer be retrievable.
	fakeClock.Advance(2 * time.Hour)

	_, err = adb.GetAPIKeyGroupFromAPIKey(ctx, rsp.GetApiKey().GetValue())
	require.Error(t, err)
	require.True(t, status.IsUnauthenticatedError(err))
	key, err = adb.GetAPIKey(authCtx, rsp.GetApiKey().GetId())
	require.NoError(t, err)
	require.Empty(t, key.Value)
	keys, err = adb.GetAPIKeys(authCtx, admin.Groups[0].Group.GroupID, false /*=includeExpired*/)
	require.NoError(t, err)
	require.NotContains(t, apiKeyIDs(keys), rsp.GetApiKey().GetId())

	// Expired keys are listed without their values if requested.
	keys, err = adb.GetAPIKeys(authCtx, admin.Groups[0].Group.GroupID, true /*=includeExpired*/)
	require.NoError(t, err)
	i := slices.IndexFunc(keys, func(k *tables.APIKey) bool { return k.APIKeyID == rsp.GetApiKey().GetId() })
	require.NotEqual(t, -1, i)
	require.Empty(t, keys[i].Value)
	require.Equal(t, rsp.GetApiKey().GetExpiryUsec(), keys[i].ExpiryUsec)
	getRsp, err := env.GetBuildBuddyServer().GetApiKey(authCtx, &akpb.GetApiKeyRequest{
		ApiKeyId:           rsp.GetApiKey().GetId(),
		IncludeCertificate: true,
	})
	require.NoError(t, err)
	require.Empty(t, getRsp.GetApiKey().GetValue())
	require.Nil(t, getRsp.GetApiKey().GetCertificate())
	require.Equal(t, rsp.GetApiKey().GetExpiryUsec(), getRsp.GetApiKey().GetExpiryUsec())

	// Expired keys can still be deleted.
	_, err = env.GetBuildBuddyServer().DeleteApiKey(authCtx, &akpb.DeleteApiKeyRequest{Id: rsp.GetApiKey().GetId()})
	require.NoError(t, err)
}

func TestUserKeyExpiration(t *testing.T) {
	flags.Set(t, "auth.api_key_group_cache_ttl", 0)
	ctx := context.Background()
	env := setupEnv(t)
	flags.Set(t, "app.create_group_per_user", true)
	flags.Set(t, "app.no_default_user_group", true)
	fakeClock := clockwork.NewFakeClock()
	env.SetClock(fakeClock)
	adb, err := authdb.NewAuthDB(env, env.GetDBHandle())
	require.NoError(t, err)

	users := enterprise_testauth.CreateRandomGroups(t, env)
	// Get a random admin user.
	var admin *tables.User
	for _, u := range users {
		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			admin = u
			break
		}
	}
	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	authCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)

	// Enable user-owned keys.
	g, err := env.GetUserDB().GetGroupByID(authCtx, admin.Groups[0].Group.GroupID)
	require.NoError(t, err)
	g.UserOwnedKeysEnabled = true
	_, err = env.GetUserDB().UpdateGroup(authCtx, g)
	require.NoError(t, err)

	req := &akpb.CreateApiKeyRequest{
		RequestContext: &ctxpb.RequestContext{
			UserId:  &uidpb.UserId{Id: admin.UserID},
			GroupId: admin.Groups[0].Group.GroupID,
		},
		ExpiresIn: durationpb.New(1 * time.Hour),
	}
	rsp, err := env.GetBuildBuddyServer().CreateUserApiKey(authCtx, req)
	require.NoError(t, err)

	// Verify the new API key is usable and retrievable.
	_, err = adb.GetAPIKeyGroupFromAPIKey(ctx, rsp.GetApiKey().GetValue())
	require.NoError(t, err)
	key, err := adb.GetAPIKey(authCtx, rsp.GetApiKey().GetId())
	require.NoError(t, err)
	require.Equal(t, rsp.GetApiKey().GetValue(), key.Value)
	keys, err := adb.GetUserAPIKeys(authCtx, admin.UserID, admin.Groups[0].Group.GroupID, false /*=includeExpired*/)
	require.NoError(t, err)
	require.Contains(t, apiKeyIDs(keys), rsp.GetApiKey().GetId())

	// Expire the key; should no longer be usable, and its value should no
	// longer be retrievable.
	fakeClock.Advance(2 * time.Hour)

	_, err = adb.GetAPIKeyGroupFromAPIKey(ctx, rsp.GetApiKey().GetValue())
	require.Error(t, err)
	require.True(t, status.IsUnauthenticatedError(err))
	key, err = adb.GetAPIKey(authCtx, rsp.GetApiKey().GetId())
	require.NoError(t, err)
	require.Empty(t, key.Value)
	keys, err = adb.GetUserAPIKeys(authCtx, admin.UserID, admin.Groups[0].Group.GroupID, false /*=includeExpired*/)
	require.NoError(t, err)
	require.NotContains(t, apiKeyIDs(keys), rsp.GetApiKey().GetId())

	// Expired keys are listed without their values if requested.
	keys, err = adb.GetUserAPIKeys(authCtx, admin.UserID, admin.Groups[0].Group.GroupID, true /*=includeExpired*/)
	require.NoError(t, err)
	i := slices.IndexFunc(keys, func(k *tables.APIKey) bool { return k.APIKeyID == rsp.GetApiKey().GetId() })
	require.NotEqual(t, -1, i)
	require.Empty(t, keys[i].Value)
	require.Equal(t, rsp.GetApiKey().GetExpiryUsec(), keys[i].ExpiryUsec)
}

func TestAPIKeyValueReadbackDisabled(t *testing.T) {
	flags.Set(t, "app.api_key_value_readback_enabled", false)

	ctx := context.Background()
	env := setupEnv(t)

	users := enterprise_testauth.CreateRandomGroups(t, env)
	// Get a random admin user.
	var admin *tables.User
	for _, u := range users {
		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			admin = u
			break
		}
	}
	require.NotNil(t, admin)

	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	adminCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)

	groupID := admin.Groups[0].Group.GroupID

	orgKeyRsp, err := env.GetBuildBuddyServer().CreateApiKey(adminCtx, &akpb.CreateApiKeyRequest{
		RequestContext: &ctxpb.RequestContext{GroupId: groupID},
		Label:          "org-key",
	})
	require.NoError(t, err)
	require.NotEmpty(t, orgKeyRsp.GetApiKey().GetValue())
	// Key remains usable for authentication even when API key value readback is disabled.
	_, err = env.GetAuthDB().GetAPIKeyGroupFromAPIKey(ctx, orgKeyRsp.GetApiKey().GetValue())
	require.NoError(t, err)

	orgKeyGetRsp, err := env.GetBuildBuddyServer().GetApiKey(adminCtx, &akpb.GetApiKeyRequest{
		ApiKeyId: orgKeyRsp.GetApiKey().GetId(),
	})
	require.NoError(t, err)
	// Read APIs should still return metadata, but the key value should be omitted.
	require.Empty(t, orgKeyGetRsp.GetApiKey().GetValue())
	orgKey, err := env.GetAuthDB().GetAPIKey(adminCtx, orgKeyRsp.GetApiKey().GetId())
	require.NoError(t, err)
	// authdb should also omit values when readback is disabled, even for legacy
	// unencrypted keys.
	require.Empty(t, orgKey.Value)
	orgKeys, err := env.GetAuthDB().GetAPIKeys(adminCtx, groupID, false /*=includeExpired*/)
	require.NoError(t, err)
	for _, k := range orgKeys {
		require.Empty(t, k.Value)
	}

	// Enable user-owned keys.
	g, err := env.GetUserDB().GetGroupByID(adminCtx, groupID)
	require.NoError(t, err)
	g.UserOwnedKeysEnabled = true
	_, err = env.GetUserDB().UpdateGroup(adminCtx, g)
	require.NoError(t, err)

	userKeyRsp, err := env.GetBuildBuddyServer().CreateUserApiKey(adminCtx, &akpb.CreateApiKeyRequest{
		RequestContext: &ctxpb.RequestContext{GroupId: groupID},
		Label:          "user-key",
	})
	require.NoError(t, err)
	require.NotEmpty(t, userKeyRsp.GetApiKey().GetValue())
	// User-owned key remains usable for authentication even when API key value readback is disabled.
	_, err = env.GetAuthDB().GetAPIKeyGroupFromAPIKey(ctx, userKeyRsp.GetApiKey().GetValue())
	require.NoError(t, err)

	userKeyGetRsp, err := env.GetBuildBuddyServer().GetUserApiKey(adminCtx, &akpb.GetApiKeyRequest{
		ApiKeyId: userKeyRsp.GetApiKey().GetId(),
	})
	require.NoError(t, err)
	// Same behavior for user-owned keys: metadata is returned, value is omitted.
	require.Empty(t, userKeyGetRsp.GetApiKey().GetValue())
	userKey, err := env.GetAuthDB().GetAPIKey(adminCtx, userKeyRsp.GetApiKey().GetId())
	require.NoError(t, err)
	// Same expectation for direct authdb access to user-owned keys.
	require.Empty(t, userKey.Value)
	userKeys, err := env.GetAuthDB().GetUserAPIKeys(adminCtx, admin.UserID, groupID, false /*=includeExpired*/)
	require.NoError(t, err)
	for _, k := range userKeys {
		require.Empty(t, k.Value)
	}
}

func TestGetAPIKeyGroupFromAPIKey(t *testing.T) {
	for _, encrypt := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypt_%t", encrypt), func(t *testing.T) {
			if encrypt {
				key := make([]byte, 32)
				crand.Read(key)
				flags.Set(t, "auth.api_key_encryption.key", base64.StdEncoding.EncodeToString(key))
				flags.Set(t, "auth.api_key_encryption.encrypt_new_keys", true)
			}
			ctx := context.Background()
			env := setupEnv(t)
			adb := env.GetAuthDB()

			keys := createRandomAPIKeys(t, ctx, env)
			randKey := keys[rand.Intn(len(keys))]

			akg, err := adb.GetAPIKeyGroupFromAPIKey(ctx, randKey.Value)
			require.NoError(t, err)

			assert.Equal(t, "", akg.GetUserID())
			assert.Equal(t, randKey.GroupID, akg.GetGroupID())
			assert.Equal(t, randKey.Capabilities, akg.GetCapabilities())
			assert.Equal(t, false, akg.GetUseGroupOwnedExecutors())

			// Converting to Claims should produce the expected value
			c, err := claims.APIKeyGroupClaims(ctx, akg)
			require.NoError(t, err)
			assert.Equal(t, randKey.GroupID, c.GetGroupID())
			assert.Equal(t, capabilities.FromInt(randKey.Capabilities), c.GetCapabilities())
			require.Len(t, c.GetGroupMemberships(), 1)
			assert.Equal(t, []*interfaces.GroupMembership{
				{
					GroupID:      randKey.GroupID,
					Capabilities: capabilities.FromInt(randKey.Capabilities),
				},
			}, c.GetGroupMemberships())

			// Using an invalid or empty value should produce an error
			akg, err = adb.GetAPIKeyGroupFromAPIKey(ctx, "")
			require.Nil(t, akg)
			require.Truef(
				t, status.IsUnauthenticatedError(err),
				"expected Unauthenticated error; got: %v", err)
			akg, err = adb.GetAPIKeyGroupFromAPIKey(ctx, "INVALID")
			require.Nil(t, akg)
			require.Truef(
				t, status.IsUnauthenticatedError(err),
				"expected Unauthenticated error; got: %v", err)
		})
	}
}

func TestInvalidAPIKeyCache(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled bool
	}{
		{name: "enabled", enabled: true},
		{name: "disabled", enabled: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := setupEnv(t)
			fakeClock := clockwork.NewFakeClock()
			env.SetClock(fakeClock)
			flags.Set(t, "auth.cache_invalid_api_keys", tc.enabled)
			adb, err := authdb.NewAuthDB(env, env.GetDBHandle())
			require.NoError(t, err)

			existing := createRandomAPIKeys(t, ctx, env)[0]
			// Same length as a real key, but not in the database yet.
			const newValue = "ABCDEFGHIJKLMNOPQRST"
			requireInvalid := func() {
				akg, err := adb.GetAPIKeyGroupFromAPIKey(ctx, newValue)
				require.Nil(t, akg)
				require.True(t, status.IsUnauthenticatedError(err), "expected Unauthenticated error; got: %v", err)
			}
			requireInvalid()

			// Give the key the looked-up value.
			err = env.GetDBHandle().NewQuery(ctx, "test_set_api_key_value").Raw(
				`UPDATE "APIKeys" SET value = ? WHERE api_key_id = ?`, newValue, existing.APIKeyID).Exec().Error
			require.NoError(t, err)

			if tc.enabled {
				// Still rejected within the TTL.
				fakeClock.Advance(9 * time.Second)
				requireInvalid()
				// Accepted once the negative entry expires.
				fakeClock.Advance(2 * time.Second)
			}
			akg, err := adb.GetAPIKeyGroupFromAPIKey(ctx, newValue)
			require.NoError(t, err)
			require.Equal(t, existing.GroupID, akg.GetGroupID())
		})
	}
}

func TestInvalidAPIKeyCache_DoesNotCacheErrors(t *testing.T) {
	ctx := context.Background()
	env := setupEnv(t)
	flags.Set(t, "auth.cache_invalid_api_keys", true)
	adb, err := authdb.NewAuthDB(env, env.GetDBHandle())
	require.NoError(t, err)
	existing := createRandomAPIKeys(t, ctx, env)[0]

	// Make the lookup fail with a non-"not found" error. The key is not in the
	// positive cache, so the lookup reaches the database.
	dbh := env.GetDBHandle()
	require.NoError(t, dbh.NewQuery(ctx, "test_rename_api_keys").Raw(
		`ALTER TABLE "APIKeys" RENAME TO "APIKeysTmp"`).Exec().Error)
	_, err = adb.GetAPIKeyGroupFromAPIKey(ctx, existing.Value)
	require.Error(t, err)
	require.False(t, status.IsUnauthenticatedError(err), "got: %v", err)

	require.NoError(t, dbh.NewQuery(ctx, "test_restore_api_keys").Raw(
		`ALTER TABLE "APIKeysTmp" RENAME TO "APIKeys"`).Exec().Error)
	akg, err := adb.GetAPIKeyGroupFromAPIKey(ctx, existing.Value)
	require.NoError(t, err)
	require.Equal(t, existing.GroupID, akg.GetGroupID())
}

func TestBackfillUnencryptedKeys(t *testing.T) {
	ctx := context.Background()
	env := setupEnv(t)

	keys := createRandomAPIKeys(t, ctx, env)

	// Create a new AuthDB instance with encryption backfill enabled. This
	// should encrypt all the keys created above.
	key := make([]byte, 32)
	crand.Read(key)
	flags.Set(t, "auth.api_key_encryption.key", base64.StdEncoding.EncodeToString(key))
	flags.Set(t, "auth.api_key_encryption.encrypt_new_keys", true)
	flags.Set(t, "auth.api_key_encryption.encrypt_old_keys", true)
	adb, err := authdb.NewAuthDB(env, env.GetDBHandle())
	require.NoError(t, err)

	// Verify that we can still find the keys after backfill.
	for _, k := range keys {
		akg, err := adb.GetAPIKeyGroupFromAPIKey(ctx, k.Value)
		require.NoError(t, err)

		assert.Equal(t, "", akg.GetUserID())
		assert.Equal(t, k.GroupID, akg.GetGroupID())
		assert.Equal(t, k.Capabilities, akg.GetCapabilities())
		assert.Equal(t, false, akg.GetUseGroupOwnedExecutors())
	}
}

func TestGetAPIKeyGroupFromAPIKeyID(t *testing.T) {
	ctx := context.Background()
	env := setupEnv(t)
	adb := env.GetAuthDB()

	keys := createRandomAPIKeys(t, ctx, env)
	randKey := keys[rand.Intn(len(keys))]

	akg, err := adb.GetAPIKeyGroupFromAPIKeyID(ctx, randKey.APIKeyID)
	require.NoError(t, err)

	assert.Equal(t, "", akg.GetUserID())
	assert.Equal(t, randKey.GroupID, akg.GetGroupID())
	assert.Equal(t, randKey.Capabilities, akg.GetCapabilities())
	assert.Equal(t, false, akg.GetUseGroupOwnedExecutors())

	// Using an invalid or empty value should produce an error
	akg, err = adb.GetAPIKeyGroupFromAPIKeyID(ctx, "")
	require.Nil(t, akg)
	require.Truef(
		t, status.IsUnauthenticatedError(err),
		"expected Unauthenticated error; got: %v", err)
	akg, err = adb.GetAPIKeyGroupFromAPIKeyID(ctx, "INVALID")
	require.Nil(t, akg)
	require.Truef(
		t, status.IsUnauthenticatedError(err),
		"expected Unauthenticated error; got: %v", err)
}

func TestGetApiKeyPermissions(t *testing.T) {
	ctx := t.Context()
	env := setupEnv(t)
	adb := env.GetAuthDB()

	users := enterprise_testauth.CreateRandomGroups(t, env)
	var admin *tables.User
	for _, u := range users {
		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			admin = u
			break
		}
	}
	require.NotNil(t, admin)
	groupID := admin.Groups[0].Group.GroupID
	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	adminCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)
	g, err := env.GetUserDB().GetGroupByID(adminCtx, groupID)
	require.NoError(t, err)
	g.UserOwnedKeysEnabled = true
	_, err = env.GetUserDB().UpdateGroup(adminCtx, g)
	require.NoError(t, err)

	createGroupKey := func(caps ...cappb.Capability) *tables.APIKey {
		k, err := adb.CreateAPIKey(adminCtx, groupID, "", caps, 0 /*=expiresIn*/, true /*=visibleToDevelopers*/)
		require.NoError(t, err)
		return k
	}
	createUserKey := func(caps ...cappb.Capability) *tables.APIKey {
		k, err := adb.CreateUserAPIKey(adminCtx, groupID, admin.UserID, "", caps, 0 /*=expiresIn*/)
		require.NoError(t, err)
		return k
	}
	readOnlyKey := createGroupKey()
	casKey := createGroupKey(cappb.Capability_CAS_WRITE)
	writeKey := createGroupKey(cappb.Capability_CACHE_WRITE)
	orgAdminKey := createGroupKey(cappb.Capability_ORG_ADMIN)
	userReadOnlyKey := createUserKey()
	userWriteKey := createUserKey(cappb.Capability_CACHE_WRITE)

	for _, tc := range []struct {
		name    string
		caller  *tables.APIKey
		target  *tables.APIKey
		allowed bool
	}{
		{"read-only key gets itself", readOnlyKey, readOnlyKey, true},
		{"read-only key gets write key", readOnlyKey, writeKey, false},
		{"read-only key gets org admin key", readOnlyKey, orgAdminKey, false},
		{"write key gets itself", writeKey, writeKey, true},
		{"write key gets read-only key", writeKey, readOnlyKey, false},
		{"write key gets CAS key", writeKey, casKey, false},
		{"write key gets org admin key", writeKey, orgAdminKey, false},
		{"org admin key gets write key", orgAdminKey, writeKey, true},
		{"org admin key gets user key", orgAdminKey, userWriteKey, true},
		{"user write key gets itself", userWriteKey, userWriteKey, true},
		{"user read-only key gets user write key", userReadOnlyKey, userWriteKey, false},
		{"user write key gets user read-only key", userWriteKey, userReadOnlyKey, false},
		{"user write key gets group key", userWriteKey, readOnlyKey, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			callerCtx := auth.AuthContextFromAPIKey(ctx, tc.caller.Value)
			req := &akpb.GetApiKeyRequest{ApiKeyId: tc.target.APIKeyID}
			var rsp *akpb.GetApiKeyResponse
			var err error
			if tc.target.UserID != "" {
				rsp, err = env.GetBuildBuddyServer().GetUserApiKey(callerCtx, req)
			} else {
				rsp, err = env.GetBuildBuddyServer().GetApiKey(callerCtx, req)
			}
			if !tc.allowed {
				require.True(t, status.IsPermissionDeniedError(err), "expected PermissionDenied, got %v", err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.target.Value, rsp.GetApiKey().GetValue())
		})
	}

	// Users authenticated without an API key are unaffected.
	rsp, err := env.GetBuildBuddyServer().GetApiKey(adminCtx, &akpb.GetApiKeyRequest{ApiKeyId: writeKey.APIKeyID})
	require.NoError(t, err)
	require.Equal(t, writeKey.Value, rsp.GetApiKey().GetValue())
}

func TestGetApiKeyVisibility(t *testing.T) {
	ctx := context.Background()
	env := setupEnv(t)
	adb := env.GetAuthDB()

	users := enterprise_testauth.CreateRandomGroups(t, env)
	var admin *tables.User
	for _, u := range users {
		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			admin = u
			break
		}
	}
	require.NotNil(t, admin)
	groupID := admin.Groups[0].Group.GroupID
	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	adminCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)

	// Users with the group's domain are added to it as non-admins.
	dev := enterprise_testauth.CreateRandomUser(t, env, admin.Groups[0].Group.OwnedDomain)
	devCtx, err := auth.WithAuthenticatedUser(ctx, dev.UserID)
	require.NoError(t, err)
	dev, err = env.GetUserDB().GetUser(devCtx)
	require.NoError(t, err)
	require.Len(t, dev.Groups, 1)
	require.Equal(t, groupID, dev.Groups[0].Group.GroupID)
	require.False(t, dev.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN))

	adminOnlyKey, err := adb.CreateAPIKey(adminCtx, groupID, "admin-only", []cappb.Capability{cappb.Capability_ORG_ADMIN}, 0 /*=expiresIn*/, false /*=visibleToDevelopers*/)
	require.NoError(t, err)
	developerKey, err := adb.CreateAPIKey(adminCtx, groupID, "developer", []cappb.Capability{cappb.Capability_CACHE_WRITE}, 0 /*=expiresIn*/, true /*=visibleToDevelopers*/)
	require.NoError(t, err)

	getKey := func(ctx context.Context, key *tables.APIKey) error {
		rsp, err := env.GetBuildBuddyServer().GetApiKey(ctx, &akpb.GetApiKeyRequest{ApiKeyId: key.APIKeyID})
		if err == nil {
			require.Equal(t, key.Value, rsp.GetApiKey().GetValue())
		}
		return err
	}

	// Non-admins can only retrieve keys that are visible to them.
	require.NoError(t, getKey(devCtx, developerKey))
	err = getKey(devCtx, adminOnlyKey)
	require.True(t, status.IsPermissionDeniedError(err), "expected PermissionDenied, got %v", err)

	// Admins can retrieve both.
	require.NoError(t, getKey(adminCtx, developerKey))
	require.NoError(t, getKey(adminCtx, adminOnlyKey))
}

func TestGetApiKeyImpersonation(t *testing.T) {
	ctx := context.Background()
	env := setupEnv(t)
	flags.Set(t, "app.create_group_per_user", true)
	flags.Set(t, "app.no_default_user_group", true)
	adb := env.GetAuthDB()

	users := enterprise_testauth.CreateRandomGroups(t, env)
	var admins []*tables.User
	for _, u := range users {
		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			admins = append(admins, u)
		}
	}
	require.GreaterOrEqual(t, len(admins), 2)
	serverAdmin, customerAdmin := admins[0], admins[1]
	require.NotEqual(t, serverAdmin.Groups[0].Group.GroupID, customerAdmin.Groups[0].Group.GroupID)
	flags.Set(t, "auth.admin_group_id", serverAdmin.Groups[0].Group.GroupID)

	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	serverAdminCtx, err := auth.WithAuthenticatedUser(ctx, serverAdmin.UserID)
	require.NoError(t, err)
	customerAdminCtx, err := auth.WithAuthenticatedUser(ctx, customerAdmin.UserID)
	require.NoError(t, err)

	impersonationKey, err := adb.CreateImpersonationAPIKey(serverAdminCtx, customerAdmin.Groups[0].Group.GroupID)
	require.NoError(t, err)
	impersonationCtx := auth.AuthContextFromAPIKey(ctx, impersonationKey.Value)
	adminOnlyKey, err := adb.CreateAPIKey(customerAdminCtx, customerAdmin.Groups[0].Group.GroupID, "", nil, 0 /*=expiresIn*/, false /*=visibleToDevelopers*/)
	require.NoError(t, err)

	for _, tc := range []struct {
		name    string
		ctx     context.Context
		key     *tables.APIKey
		allowed bool
	}{
		{"impersonation key gets itself", impersonationCtx, impersonationKey, true},
		{"impersonation key gets admin-only key", impersonationCtx, adminOnlyKey, true},
		{"org admin gets impersonation key", customerAdminCtx, impersonationKey, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := tc.key
			rsp, err := env.GetBuildBuddyServer().GetApiKey(tc.ctx, &akpb.GetApiKeyRequest{ApiKeyId: key.APIKeyID})
			if !tc.allowed {
				require.True(t, status.IsPermissionDeniedError(err), "expected PermissionDenied, got %v", err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, key.Value, rsp.GetApiKey().GetValue())
		})
	}
}

func TestApiKeyWritePermissions(t *testing.T) {
	ctx := t.Context()
	env := setupEnv(t)
	adb := env.GetAuthDB()

	users := enterprise_testauth.CreateRandomGroups(t, env)
	var admin *tables.User
	for _, u := range users {
		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			admin = u
			break
		}
	}
	require.NotNil(t, admin)
	groupID := admin.Groups[0].Group.GroupID
	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	adminCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)
	g, err := env.GetUserDB().GetGroupByID(adminCtx, groupID)
	require.NoError(t, err)
	g.UserOwnedKeysEnabled = true
	_, err = env.GetUserDB().UpdateGroup(adminCtx, g)
	require.NoError(t, err)

	createGroupKey := func(caps ...cappb.Capability) *tables.APIKey {
		k, err := adb.CreateAPIKey(adminCtx, groupID, "", caps, 0 /*=expiresIn*/, true /*=visibleToDevelopers*/)
		require.NoError(t, err)
		return k
	}
	createUserKey := func(caps ...cappb.Capability) *tables.APIKey {
		k, err := adb.CreateUserAPIKey(adminCtx, groupID, admin.UserID, "", caps, 0 /*=expiresIn*/)
		require.NoError(t, err)
		return k
	}
	orgAdminKey := createGroupKey(cappb.Capability_ORG_ADMIN)
	userReadOnlyKey := createUserKey()
	userWriteKey := createUserKey(cappb.Capability_CACHE_WRITE)

	t.Run("create", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			caller  *tables.APIKey
			allowed bool
		}{
			{"user read-only key", userReadOnlyKey, false},
			{"user write key", userWriteKey, false},
			{"org admin key", orgAdminKey, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				callerCtx := auth.AuthContextFromAPIKey(ctx, tc.caller.Value)
				_, err := env.GetBuildBuddyServer().CreateUserApiKey(callerCtx, &akpb.CreateApiKeyRequest{
					RequestContext: &ctxpb.RequestContext{GroupId: groupID},
					UserId:         admin.UserID,
				})
				if !tc.allowed {
					require.True(t, status.IsPermissionDeniedError(err), "expected PermissionDenied, got %v", err)
					return
				}
				require.NoError(t, err)
			})
		}
	})

	for _, tc := range []struct {
		name    string
		caller  *tables.APIKey
		self    bool
		allowed bool
	}{
		{"user write key modifies itself", userWriteKey, true, true},
		{"user read-only key modifies user write key", userReadOnlyKey, false, false},
		{"user write key modifies user write key", userWriteKey, false, false},
		{"org admin key modifies user write key", orgAdminKey, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caller := tc.caller
			target := createUserKey(cappb.Capability_CACHE_WRITE)
			if tc.self {
				caller = target
			}
			callerCtx := auth.AuthContextFromAPIKey(ctx, caller.Value)
			checkErr := func(err error) {
				if !tc.allowed {
					require.True(t, status.IsPermissionDeniedError(err), "expected PermissionDenied, got %v", err)
					return
				}
				require.NoError(t, err)
			}

			_, err := env.GetBuildBuddyServer().UpdateUserApiKey(callerCtx, &akpb.UpdateApiKeyRequest{
				Id:         target.APIKeyID,
				Label:      "updated",
				Capability: []cappb.Capability{cappb.Capability_CACHE_WRITE},
			})
			checkErr(err)

			_, err = env.GetBuildBuddyServer().DeleteUserApiKey(callerCtx, &akpb.DeleteApiKeyRequest{Id: target.APIKeyID})
			checkErr(err)
		})
	}

	// Users authenticated without an API key are unaffected.
	target := createUserKey(cappb.Capability_CACHE_WRITE)
	_, err = env.GetBuildBuddyServer().UpdateUserApiKey(adminCtx, &akpb.UpdateApiKeyRequest{Id: target.APIKeyID, Label: "updated"})
	require.NoError(t, err)
	_, err = env.GetBuildBuddyServer().DeleteUserApiKey(adminCtx, &akpb.DeleteApiKeyRequest{Id: target.APIKeyID})
	require.NoError(t, err)
}

func TestGetAPIKeys(t *testing.T) {
	for _, encrypt := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypt_%t", encrypt), func(t *testing.T) {
			if encrypt {
				key := make([]byte, 32)
				crand.Read(key)
				flags.Set(t, "auth.api_key_encryption.key", base64.StdEncoding.EncodeToString(key))
				flags.Set(t, "auth.api_key_encryption.encrypt_new_keys", true)
			}
			ctx := context.Background()
			env := setupEnv(t)
			adb := env.GetAuthDB()

			users := enterprise_testauth.CreateRandomGroups(t, env)
			// Get a random admin user.
			var admin *tables.User
			for _, u := range users {
				if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
					admin = u
					break
				}
			}
			require.NotNil(t, admin)
			groupID := admin.Groups[0].Group.GroupID
			auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
			adminCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
			require.NoError(t, err)
			keys, err := adb.GetAPIKeys(adminCtx, groupID, false /*=includeExpired*/)
			require.NoError(t, err)

			// Verify that we can auth using all of the returned keys.
			for _, k := range keys {
				_, err := adb.GetAPIKeyGroupFromAPIKey(ctx, k.Value)
				require.NoError(t, err)
				// Verify that we can correctly retrieve the API key using
				// GetAPIKey.
				ak, err := adb.GetAPIKey(adminCtx, k.APIKeyID)
				require.NoError(t, err)
				_, err = adb.GetAPIKeyGroupFromAPIKey(ctx, ak.Value)
				require.NoError(t, err)
			}
		})
	}
}

func TestGetAPIKeyGroup_UserOwnedKeys(t *testing.T) {
	ctx := context.Background()
	env := setupEnv(t)
	adb := env.GetAuthDB()

	users := enterprise_testauth.CreateRandomGroups(t, env)
	// Get a random admin user.
	var admin *tables.User
	for _, u := range users {
		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			admin = u
			break
		}
	}
	require.NotNil(t, admin)
	// Look up one of their keys and convert it to a user-owned key.
	// TODO(bduffany): Once user-level keys are implemented in UserDB, use that
	// instead of directly updating the key in the DB.
	groupID := admin.Groups[0].Group.GroupID
	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	adminCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)
	keys, err := adb.GetAPIKeys(adminCtx, groupID, false /*=includeExpired*/)
	require.NoError(t, err)
	key := keys[0]
	key.UserID = admin.UserID
	err = env.GetDBHandle().NewQuery(ctx, "update_key").Update(key)
	require.NoError(t, err)
	g, err := env.GetUserDB().GetGroupByID(adminCtx, key.GroupID)
	require.NoError(t, err)

	// Should not be able to use this user-level key, since groups have the
	// setting disabled.
	akg, err := adb.GetAPIKeyGroupFromAPIKey(ctx, key.Value)
	require.Nil(t, akg)
	require.Truef(
		t, status.IsUnauthenticatedError(err),
		"expected Unauthenticated error; got: %v", err)

	akg, err = adb.GetAPIKeyGroupFromAPIKeyID(ctx, key.APIKeyID)
	require.Nil(t, akg)
	require.Truef(
		t, status.IsUnauthenticatedError(err),
		"expected Unauthenticated error; got: %v", err)

	// Now enable user-owned keys for the group.
	g.UserOwnedKeysEnabled = true
	_, err = env.GetUserDB().UpdateGroup(adminCtx, g)
	require.NoError(t, err)

	// Should now be able to use the user-owned key.
	akg, err = adb.GetAPIKeyGroupFromAPIKey(ctx, key.Value)
	require.NoError(t, err)
	assert.Equal(t, key.UserID, akg.GetUserID())
	assert.Equal(t, key.GroupID, akg.GetGroupID())
	assert.Equal(t, key.Capabilities, akg.GetCapabilities())
	assert.Equal(t, false, akg.GetUseGroupOwnedExecutors())

	akg, err = adb.GetAPIKeyGroupFromAPIKeyID(ctx, key.APIKeyID)
	require.NoError(t, err)
	assert.Equal(t, key.UserID, akg.GetUserID())
	assert.Equal(t, key.GroupID, akg.GetGroupID())
	assert.Equal(t, key.Capabilities, akg.GetCapabilities())
	assert.Equal(t, false, akg.GetUseGroupOwnedExecutors())
}

func newFakeUser(userID, domain string) *tables.User {
	return &tables.User{
		UserID:    userID,
		SubID:     userID + "-SubID",
		FirstName: userID + "-FirstName",
		LastName:  userID + "-LastName",
		Email:     userID + "@" + domain,
	}
}

func createUser(t *testing.T, ctx context.Context, env environment.Env, userID, domain string) *tables.User {
	user := newFakeUser(userID, domain)
	err := env.GetUserDB().InsertUser(ctx, user)
	require.NoError(t, err)
	return user
}

func TestAPIKeyAuditLogs(t *testing.T) {
	ctx := context.Background()
	env := setupEnv(t)
	flags.Set(t, "app.create_group_per_user", true)
	flags.Set(t, "app.no_default_user_group", true)
	al := testauditlog.New(t)
	env.SetAuditLogger(al)
	udb := env.GetUserDB()

	// Create a user
	userID := "US1"
	userDomain := "org1.io"
	admin := createUser(t, ctx, env, userID, userDomain)
	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	adminCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)

	// Create a new group as US1
	groupID, err := udb.CreateGroup(adminCtx, &tables.Group{
		UserOwnedKeysEnabled: true,
	})
	require.NoError(t, err)

	// Re-authenticate to pick up the new group membership
	adminCtx, err = auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)

	// Create Org API key.
	var key *akpb.ApiKey
	{
		al.Reset()
		req := &akpb.CreateApiKeyRequest{
			RequestContext:      &ctxpb.RequestContext{GroupId: groupID},
			Label:               "my key",
			Capability:          []cappb.Capability{cappb.Capability_CAS_WRITE},
			VisibleToDevelopers: true,
		}
		resp, err := env.GetBuildBuddyServer().CreateApiKey(adminCtx, req)
		require.NoError(t, err)
		require.Len(t, al.GetAllEntries(), 1)
		e := al.GetAllEntries()[0]
		require.Equal(t, alpb.ResourceType_GROUP_API_KEY, e.Resource.GetType())
		require.Equal(t, resp.ApiKey.Id, e.Resource.GetId())
		require.Equal(t, alpb.Action_CREATE, e.Action)
		require.Equal(t, req, e.Request)
		key = resp.ApiKey
	}

	// List Org API keys.
	{
		al.Reset()
		req := &akpb.GetApiKeysRequest{
			RequestContext: &ctxpb.RequestContext{GroupId: groupID},
		}
		_, err = env.GetBuildBuddyServer().GetApiKeys(adminCtx, req)
		require.NoError(t, err)
		require.Empty(t, al.GetAllEntries())
	}

	// Update Org API key.
	{
		al.Reset()
		req := &akpb.UpdateApiKeyRequest{
			Id:                  key.Id,
			Label:               "new label",
			Capability:          []cappb.Capability{cappb.Capability_REGISTER_EXECUTOR},
			VisibleToDevelopers: false,
		}
		_, err = env.GetBuildBuddyServer().UpdateApiKey(adminCtx, req)
		require.NoError(t, err)
		require.Len(t, al.GetAllEntries(), 1)
		e := al.GetAllEntries()[0]
		require.Equal(t, alpb.ResourceType_GROUP_API_KEY, e.Resource.GetType())
		require.Equal(t, key.Id, e.Resource.GetId())
		require.Equal(t, alpb.Action_UPDATE, e.Action)
		require.Equal(t, req, e.Request)
	}

	// Delete Org API key.
	{
		al.Reset()
		req := &akpb.DeleteApiKeyRequest{
			Id: key.Id,
		}
		_, err = env.GetBuildBuddyServer().DeleteApiKey(adminCtx, req)
		require.NoError(t, err)
		require.Len(t, al.GetAllEntries(), 1)
		e := al.GetAllEntries()[0]
		require.Equal(t, alpb.ResourceType_GROUP_API_KEY, e.Resource.GetType())
		require.Equal(t, key.Id, e.Resource.GetId())
		require.Equal(t, alpb.Action_DELETE, e.Action)
		require.Equal(t, req, e.Request)
	}

	// Create User API key.
	{
		al.Reset()
		req := &akpb.CreateApiKeyRequest{
			RequestContext: &ctxpb.RequestContext{GroupId: groupID},
			Label:          "my key",
			Capability:     []cappb.Capability{cappb.Capability_CACHE_WRITE},
		}
		resp, err := env.GetBuildBuddyServer().CreateUserApiKey(adminCtx, req)
		require.NoError(t, err)
		require.Len(t, al.GetAllEntries(), 1)
		e := al.GetAllEntries()[0]
		require.Equal(t, alpb.ResourceType_USER_API_KEY, e.Resource.GetType())
		require.Equal(t, resp.ApiKey.Id, e.Resource.GetId())
		require.Equal(t, alpb.Action_CREATE, e.Action)
		require.Equal(t, req, e.Request)
		key = resp.ApiKey
	}

	// List User API keys (no audit log entries).
	{
		al.Reset()
		req := &akpb.GetApiKeysRequest{
			RequestContext: &ctxpb.RequestContext{GroupId: groupID},
		}
		_, err = env.GetBuildBuddyServer().GetUserApiKeys(adminCtx, req)
		require.NoError(t, err)
		require.Empty(t, al.GetAllEntries())
	}

	// Update User API key.
	{
		al.Reset()
		req := &akpb.UpdateApiKeyRequest{
			Id:         key.Id,
			Label:      "new label",
			Capability: []cappb.Capability{cappb.Capability_CAS_WRITE},
		}
		_, err = env.GetBuildBuddyServer().UpdateUserApiKey(adminCtx, req)
		require.NoError(t, err)
		require.Len(t, al.GetAllEntries(), 1)
		e := al.GetAllEntries()[0]
		require.Equal(t, alpb.ResourceType_USER_API_KEY, e.Resource.GetType())
		require.Equal(t, key.Id, e.Resource.GetId())
		require.Equal(t, alpb.Action_UPDATE, e.Action)
		require.Equal(t, req, e.Request)
	}

	{
		al.Reset()
		req := &akpb.DeleteApiKeyRequest{
			Id: key.Id,
		}
		_, err = env.GetBuildBuddyServer().DeleteUserApiKey(adminCtx, req)
		require.NoError(t, err)
		require.Len(t, al.GetAllEntries(), 1)
		e := al.GetAllEntries()[0]
		require.Equal(t, alpb.ResourceType_USER_API_KEY, e.Resource.GetType())
		require.Equal(t, key.Id, e.Resource.GetId())
		require.Equal(t, alpb.Action_DELETE, e.Action)
		require.Equal(t, req, e.Request)
	}
}

func TestSubdomainRestrictions(t *testing.T) {
	flags.Set(t, "app.enable_subdomain_matching", true)
	u, err := url.Parse("https://app.buildbuddy.dev")
	require.NoError(t, err)
	flags.Set(t, "app.build_buddy_url", *u)

	ctx := context.Background()
	env := setupEnv(t)
	adb := env.GetAuthDB()

	users := enterprise_testauth.CreateRandomGroups(t, env)
	// Get a random admin user.
	var admin *tables.User
	for _, u := range users {
		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			admin = u
			break
		}
	}
	require.NotNil(t, admin)
	groupID := admin.Groups[0].Group.GroupID
	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	adminCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)
	keys, err := adb.GetAPIKeys(adminCtx, groupID, false /*=includeExpired*/)
	require.NoError(t, err)

	for _, k := range keys {
		_, err := adb.GetAPIKeyGroupFromAPIKey(ctx, k.Value)
		require.NoError(t, err)

		// Set subdomain that won't match the group.
		ctx = subdomain.SetHost(ctx, "some-random-host.buildbuddy.dev")
		_, err = adb.GetAPIKeyGroupFromAPIKey(ctx, k.Value)
		require.Truef(t, status.IsUnauthenticatedError(err), "expected unauthenticated error but got %v", err)

		// Use a subdomain that matches the group.
		ctx = subdomain.SetHost(ctx, admin.Groups[0].Group.URLIdentifier+".buildbuddy.dev")
		_, err = adb.GetAPIKeyGroupFromAPIKey(ctx, k.Value)
		require.NoError(t, err)
	}
}

func TestImpersonationAPIKeys(t *testing.T) {
	ctx := context.Background()
	env := setupEnv(t)
	flags.Set(t, "app.create_group_per_user", true)
	flags.Set(t, "app.no_default_user_group", true)
	al := testauditlog.New(t)
	env.SetAuditLogger(al)
	adb := env.GetAuthDB()

	users := enterprise_testauth.CreateRandomGroups(t, env)
	// Get a random admin user.
	var admin *tables.User
	for _, u := range users {
		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			admin = u
			break
		}
	}

	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	serverAdminCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)

	// Should not be able to create an impersonation key if you're not a server
	// admin.
	for _, u := range users {
		req := &akpb.CreateImpersonationApiKeyRequest{
			RequestContext: &ctxpb.RequestContext{GroupId: u.Groups[0].Group.GroupID},
		}
		_, err := env.GetBuildBuddyServer().CreateImpersonationApiKey(serverAdminCtx, req)
		require.Error(t, err)
		require.True(t, status.IsPermissionDeniedError(err))
	}

	// Now treat the random group we picked as the server admin group.
	// Same user should now be able to create an impersonation key for any
	// group.
	flags.Set(t, "auth.admin_group_id", admin.Groups[0].Group.GroupID)
	for _, u := range users {
		al.Reset()
		targetGroupID := u.Groups[0].Group.GroupID
		targetGroupAdminCtx, err := auth.WithAuthenticatedUser(ctx, u.UserID)
		require.NoError(t, err)
		prevKeys, err := adb.GetAPIKeys(targetGroupAdminCtx, targetGroupID, false /*=includeExpired*/)
		require.NoError(t, err)

		req := &akpb.CreateImpersonationApiKeyRequest{
			RequestContext: &ctxpb.RequestContext{GroupId: targetGroupID},
		}
		rsp, err := env.GetBuildBuddyServer().CreateImpersonationApiKey(serverAdminCtx, req)
		require.NoError(t, err)

		// Verify audit log entry.
		require.Len(t, al.GetAllEntries(), 1)
		e := al.GetAllEntries()[0]
		require.Equal(t, alpb.ResourceType_GROUP, e.Resource.GetType())
		require.Equal(t, targetGroupID, e.Resource.GetId())
		require.Equal(t, alpb.Action_CREATE_IMPERSONATION_API_KEY, e.Action)
		require.Equal(t, req, e.Request)

		// Verify the new API key is usable.
		_, err = adb.GetAPIKeyGroupFromAPIKey(ctx, rsp.GetApiKey().GetValue())
		require.NoError(t, err)

		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			// Verify correct key attributes.
			key, err := adb.GetAPIKey(targetGroupAdminCtx, rsp.GetApiKey().GetId())
			require.NoError(t, err)
			require.True(t, key.Impersonation)
			require.NotEqualValues(t, 0, key.ExpiryUsec)
			require.Equal(t, []cappb.Capability{cappb.Capability_CAS_WRITE}, capabilities.FromInt(key.Capabilities))

			// Verify "list" operation does not include the impersonation key.
			keys, err := adb.GetAPIKeys(targetGroupAdminCtx, targetGroupID, false /*=includeExpired*/)
			require.NoError(t, err)
			require.Equal(t, prevKeys, keys)
		}
	}
}

func createRandomAPIKeys(t *testing.T, ctx context.Context, env environment.Env) []*tables.APIKey {
	users := enterprise_testauth.CreateRandomGroups(t, env)
	var allKeys []*tables.APIKey
	// List the org API keys accessible to any admins we created
	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	for _, u := range users {
		authCtx, err := auth.WithAuthenticatedUser(ctx, u.UserID)
		require.NoError(t, err)
		if !u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			continue
		}
		keys, err := env.GetAuthDB().GetAPIKeys(authCtx, u.Groups[0].Group.GroupID, false /*=includeExpired*/)
		require.NoError(t, err)
		allKeys = append(allKeys, keys...)
	}
	require.NotEmpty(t, allKeys, "sanity check: should have created some random API keys")
	return allKeys
}

func TestAPIKeyCreationMetadata(t *testing.T) {
	ctx := context.Background()
	env := setupEnv(t)
	flags.Set(t, "app.create_group_per_user", true)
	flags.Set(t, "app.no_default_user_group", true)
	fakeClock := clockwork.NewFakeClock()
	env.SetClock(fakeClock)
	adb, err := authdb.NewAuthDB(env, env.GetDBHandle())
	require.NoError(t, err)

	users := enterprise_testauth.CreateRandomGroups(t, env)
	// Get a random admin user.
	var admin *tables.User
	for _, u := range users {
		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			admin = u
			break
		}
	}
	require.NotNil(t, admin, "expected at least one admin user")
	groupID := admin.Groups[0].Group.GroupID
	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	adminCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)

	created, err := adb.CreateAPIKey(adminCtx, groupID, "test key", nil, 0, false /*=visibleToDevelopers*/)
	require.NoError(t, err)
	require.Equal(t, admin.UserID, created.CreatedByUserID)
	require.Equal(t, fakeClock.Now().UnixMicro(), created.CreatedAtUsec)

	// The metadata should have been persisted, not just set on the returned
	// key.
	keys, err := adb.GetAPIKeys(adminCtx, groupID, false /*=includeExpired*/)
	require.NoError(t, err)
	var fetched *tables.APIKey
	for _, k := range keys {
		if k.APIKeyID == created.APIKeyID {
			fetched = k
			break
		}
	}
	require.NotNil(t, fetched, "created key not returned by GetAPIKeys")
	require.Equal(t, admin.UserID, fetched.CreatedByUserID)
	require.Equal(t, fakeClock.Now().UnixMicro(), fetched.CreatedAtUsec)
}

func TestAPIKeyVisibility(t *testing.T) {
	ctx := t.Context()
	env := setupEnv(t)
	flags.Set(t, "app.create_group_per_user", true)
	flags.Set(t, "app.no_default_user_group", true)
	adb, err := authdb.NewAuthDB(env, env.GetDBHandle())
	require.NoError(t, err)

	users := enterprise_testauth.CreateRandomGroups(t, env)
	var admin *tables.User
	for _, u := range users {
		if u.Groups[0].HasCapability(cappb.Capability_ORG_ADMIN) {
			admin = u
			break
		}
	}
	require.NotNil(t, admin, "expected at least one admin user")
	groupID := admin.Groups[0].Group.GroupID
	auth := env.GetAuthenticator().(*testauth.TestAuthenticator)
	adminCtx, err := auth.WithAuthenticatedUser(ctx, admin.UserID)
	require.NoError(t, err)

	// Enable user-owned keys and treat the admin's group as the server admin
	// group so we can create every kind of key.
	g, err := env.GetUserDB().GetGroupByID(adminCtx, groupID)
	require.NoError(t, err)
	g.UserOwnedKeysEnabled = true
	_, err = env.GetUserDB().UpdateGroup(adminCtx, g)
	require.NoError(t, err)
	flags.Set(t, "auth.admin_group_id", groupID)

	adminsOnly := int32(akpb.Visibility_VISIBLE_TO_GROUP_ADMINS)
	adminsAndDevelopers := int32(akpb.Visibility_VISIBLE_TO_GROUP_ADMINS | akpb.Visibility_VISIBLE_TO_DEVELOPERS)

	readVisibility := func(apiKeyID string) int32 {
		row := &tables.APIKey{}
		err := env.GetDBHandle().NewQuery(ctx, "read_visibility").Raw(
			`SELECT visibility FROM "APIKeys" WHERE api_key_id = ?`, apiKeyID).Take(row)
		require.NoError(t, err)
		return row.Visibility
	}

	groupKey, err := adb.CreateAPIKey(adminCtx, groupID, "group key", nil, 0, false /*=visibleToDevelopers*/)
	require.NoError(t, err)
	require.Equal(t, adminsOnly, readVisibility(groupKey.APIKeyID))

	developerKey, err := adb.CreateAPIKey(adminCtx, groupID, "developer key", nil, 0, true /*=visibleToDevelopers*/)
	require.NoError(t, err)
	require.Equal(t, adminsAndDevelopers, readVisibility(developerKey.APIKeyID))

	noAuthKey, err := adb.CreateAPIKeyWithoutAuthCheck(adminCtx, env.GetDBHandle(), groupID, "no auth key", nil, true /*=visibleToDevelopers*/)
	require.NoError(t, err)
	require.Equal(t, adminsAndDevelopers, readVisibility(noAuthKey.APIKeyID))

	userKey, err := adb.CreateUserAPIKey(adminCtx, groupID, admin.UserID, "user key", nil, 0)
	require.NoError(t, err)
	require.Equal(t, adminsOnly, readVisibility(userKey.APIKeyID))

	impersonationKey, err := adb.CreateImpersonationAPIKey(adminCtx, groupID)
	require.NoError(t, err)
	require.Equal(t, int32(akpb.Visibility_UNKNOWN_VISIBILITY), readVisibility(impersonationKey.APIKeyID))

	// Updates keep the two columns in sync in both directions.
	groupKey.VisibleToDevelopers = true
	require.NoError(t, adb.UpdateAPIKey(adminCtx, groupKey))
	require.Equal(t, adminsAndDevelopers, readVisibility(groupKey.APIKeyID))

	developerKey.VisibleToDevelopers = false
	require.NoError(t, adb.UpdateAPIKey(adminCtx, developerKey))
	require.Equal(t, adminsOnly, readVisibility(developerKey.APIKeyID))

	// The post-migration step backfills rows whose visibility was never
	// written, and leaves explicitly-written visibilities and impersonation
	// keys alone.
	setVisibility := func(apiKeyID string, visibility int32) {
		err := env.GetDBHandle().NewQuery(ctx, "set_visibility").Raw(
			`UPDATE "APIKeys" SET visibility = ? WHERE api_key_id = ?`, visibility, apiKeyID).Exec().Error
		require.NoError(t, err)
	}
	setVisibility(groupKey.APIKeyID, 0)                  // visible to developers, never written
	setVisibility(developerKey.APIKeyID, 0)              // admins only, never written
	setVisibility(noAuthKey.APIKeyID, adminsOnly)        // visible to developers, explicitly written
	setVisibility(userKey.APIKeyID, adminsAndDevelopers) // admins only, explicitly written
	require.NoError(t, tables.PostAutoMigrate(env.GetDBHandle().GORM(ctx, "post_auto_migrate")))
	require.Equal(t, adminsAndDevelopers, readVisibility(groupKey.APIKeyID))
	require.Equal(t, adminsOnly, readVisibility(developerKey.APIKeyID))
	require.Equal(t, adminsOnly, readVisibility(noAuthKey.APIKeyID))
	require.Equal(t, adminsAndDevelopers, readVisibility(userKey.APIKeyID))
	require.Equal(t, int32(akpb.Visibility_UNKNOWN_VISIBILITY), readVisibility(impersonationKey.APIKeyID))
}

func setupEnv(t *testing.T) *testenv.TestEnv {
	flags.Set(t, "app.user_owned_keys_enabled", true)
	env := enterprise_testenv.New(t)
	enterprise_testauth.Configure(t, env) // provisions AuthDB and UserDB
	return env
}

func apiKeyIDs(keys []*tables.APIKey) []string {
	ids := make([]string, len(keys))
	for i, k := range keys {
		ids[i] = k.APIKeyID
	}
	return ids
}
