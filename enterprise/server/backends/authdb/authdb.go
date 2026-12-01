package authdb

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/metrics"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/capabilities"
	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/db"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/lru"
	"github.com/buildbuddy-io/buildbuddy/server/util/perms"
	"github.com/buildbuddy-io/buildbuddy/server/util/query_builder"
	"github.com/buildbuddy-io/buildbuddy/server/util/random"
	"github.com/buildbuddy-io/buildbuddy/server/util/role"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/subdomain"
	"github.com/buildbuddy-io/buildbuddy/third_party/singleflight"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/crypto/chacha20"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	akpb "github.com/buildbuddy-io/buildbuddy/proto/api_key"
	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	grpb "github.com/buildbuddy-io/buildbuddy/proto/group"
	uidpb "github.com/buildbuddy-io/buildbuddy/proto/user_id"
)

const (
	apiKeyLength = 20

	// For encrypted keys, the first N characters serve as the nonce.
	// This cannot be changed without a migration.
	apiKeyNonceLength = 6

	apiKeyEncryptionBackfillBatchSize = 100

	impersonationAPIKeyDuration = 1 * time.Hour
)

const (
	// Maximum number of entries in API Key -> Group cache.
	apiKeyGroupCacheSize = 10_000

	// If the auth.cache_invalid_api_keys experiment is enabled, API keys that
	// were not found are cached as invalid so that clients repeatedly sending
	// an invalid key don't query the database. The TTL bounds how long a newly
	// created key can be rejected if its first lookup hit a read replica that
	// didn't have it yet. Misses aren't re-checked on the primary, so that
	// invalid keys never add load there.
	invalidAPIKeyCacheSize = 10_000
	invalidAPIKeyCacheTTL  = 10 * time.Second
)

var (
	userOwnedKeysEnabled      = flag.Bool("app.user_owned_keys_enabled", false, "If true, enable user-owned API keys.")
	apiKeyValueReadbackConfig = flag.Bool("app.api_key_value_readback_enabled", true, "If true, API key values can be retrieved after creation via API key read methods.")
	apiKeyGroupCacheTTL       = flag.Duration("auth.api_key_group_cache_ttl", 5*time.Minute, "TTL for API Key to Group caching. Set to '0' to disable cache.")
	apiKeyEncryptionKey       = flag.String("auth.api_key_encryption.key", "", "Base64-encoded 256-bit encryption key for API keys.", flag.Secret)
	encryptNewKeys            = flag.Bool("auth.api_key_encryption.encrypt_new_keys", false, "If enabled, all new API keys will be written in an encrypted format.")
	encryptOldKeys            = flag.Bool("auth.api_key_encryption.encrypt_old_keys", false, "If enabled, all existing unencrypted keys will be encrypted on startup. The unencrypted keys will remain in the database and will need to be cleared manually after verifying the success of the migration.")

	cacheInvalidAPIKeys = expflag.Bool("auth.cache_invalid_api_keys", false, "If true, briefly cache API keys that were not found so that repeated requests with an invalid key don't query the database. Only takes effect if auth.api_key_group_cache_ttl > 0.")
)

// newAPIKeyGroupCache creates a cache for API Key -> Group lookups. A single
// Bazel invocation can generate large bursts of RPCs, each of which needs to
// be authed. There's no need to go to the database for every single request as
// this data rarely changes.
func newAPIKeyGroupCache(clock clockwork.Clock) (lru.LRU[interfaces.APIKeyGroup], error) {
	cache, err := lru.New[interfaces.APIKeyGroup](&lru.Config[interfaces.APIKeyGroup]{
		MaxSize:    apiKeyGroupCacheSize,
		SizeFn:     func(v interfaces.APIKeyGroup) int64 { return 1 },
		TTL:        *apiKeyGroupCacheTTL,
		ThreadSafe: true,
		Clock:      clock,
	})
	if err != nil {
		return nil, status.InternalErrorf("error initializing API Key -> Group cache: %v", err)
	}
	return cache, nil
}

func newInvalidAPIKeyCache(clock clockwork.Clock) (lru.LRU[struct{}], error) {
	cache, err := lru.New[struct{}](&lru.Config[struct{}]{
		MaxSize:    invalidAPIKeyCacheSize,
		SizeFn:     func(struct{}) int64 { return 1 },
		TTL:        invalidAPIKeyCacheTTL,
		ThreadSafe: true,
		Clock:      clock,
	})
	if err != nil {
		return nil, status.InternalErrorf("error initializing invalid API key cache: %v", err)
	}
	return cache, nil
}

type AuthDB struct {
	env   environment.Env
	h     interfaces.DBHandle
	clock clockwork.Clock

	apiKeyGroupCache   lru.LRU[interfaces.APIKeyGroup]
	apiKeyFetchGroup   singleflight.Group[string, *apiKeyGroup]
	invalidAPIKeyCache lru.LRU[struct{}]

	// Nil if API key encryption is not enabled.
	apiKeyEncryptionKey []byte
}

func NewAuthDB(env environment.Env, h interfaces.DBHandle) (interfaces.AuthDB, error) {
	adb := &AuthDB{
		env:   env,
		h:     h,
		clock: env.GetClock(),
	}
	if *apiKeyGroupCacheTTL > 0 {
		akgCache, err := newAPIKeyGroupCache(adb.clock)
		if err != nil {
			return nil, err
		}
		adb.apiKeyGroupCache = akgCache
		invalidCache, err := newInvalidAPIKeyCache(adb.clock)
		if err != nil {
			return nil, err
		}
		adb.invalidAPIKeyCache = invalidCache
	}
	if *apiKeyEncryptionKey != "" {
		key, err := base64.StdEncoding.DecodeString(*apiKeyEncryptionKey)
		if err != nil {
			return nil, status.InvalidArgumentErrorf("could not decode API Key encryption key: %s", err)
		}
		if len(key) != chacha20.KeySize {
			return nil, status.InvalidArgumentError("API Key encryption key does not have expected length")
		}
		adb.apiKeyEncryptionKey = key
		if err := adb.backfillUnencryptedKeys(); err != nil {
			return nil, err
		}
	}
	return adb, nil
}

func (d *AuthDB) backfillUnencryptedKeys() error {
	if d.apiKeyEncryptionKey == nil {
		return nil
	}
	if !*encryptOldKeys {
		return nil
	}

	ctx := d.env.GetServerContext()
	dbh := d.env.GetDBHandle()

	for {
		query := fmt.Sprintf(`SELECT * FROM "APIKeys" WHERE encrypted_value = '' LIMIT %d`, apiKeyEncryptionBackfillBatchSize)
		rq := dbh.NewQuery(ctx, "authdb_select_keys_to_backfill").Raw(query)
		keysToUpdate, err := db.ScanAll(rq, &tables.APIKey{})
		if err != nil {
			return err
		}

		if len(keysToUpdate) == 0 {
			break
		}

		rowsUpdated := 0
		for _, apk := range keysToUpdate {
			encrypted, err := d.encryptAPIKey(apk.Value)
			if err != nil {
				return err
			}
			if err := dbh.NewQuery(ctx, "authdb_backfill_encrypted_value").Raw(`
				UPDATE "APIKeys"
				SET encrypted_value = ?
				WHERE api_key_id = ?`,
				encrypted, apk.APIKeyID,
			).Exec().Error; err != nil {
				return err
			}
			rowsUpdated++
		}
		if rowsUpdated == 0 {
			break
		}
	}

	return nil
}

// apiKeyGroup is a compact representation of a valid API key and selected
// group metadata, suitable for caching.
type apiKeyGroup struct {
	APIKeyID string
	UserID   string
	GroupID  string
	// The ChildGroupIDs below is only populated if a group is marked as a
	// 'parent' group.
	IsParent bool
	// If an API key from a parent group is allowed to manage child groups,
	// those child groups will appear in this list. This is currently only used
	// for external user management via SCIM/API where an admin API key from the
	// parent group is used to manage all the related groups and their users.
	ChildGroupIDs          []string `gorm:"-"`
	Capabilities           int32
	UseGroupOwnedExecutors bool
	CacheEncryptionEnabled bool
	EnforceIPRules         bool
	UserAccountType        uidpb.AccountType
	Impersonation          bool
	Status                 int32
}

func (g *apiKeyGroup) GetAPIKeyID() string {
	return g.APIKeyID
}

func (g *apiKeyGroup) GetUserID() string {
	return g.UserID
}

func (g *apiKeyGroup) GetGroupID() string {
	return g.GroupID
}

func (g *apiKeyGroup) GetChildGroupIDs() []string {
	return g.ChildGroupIDs
}

func (g *apiKeyGroup) GetCapabilities() int32 {
	return g.Capabilities
}

func (g *apiKeyGroup) HasCapability(cap cappb.Capability) bool {
	return g.Capabilities&int32(cap) != 0
}

func (g *apiKeyGroup) GetUseGroupOwnedExecutors() bool {
	return g.UseGroupOwnedExecutors
}

func (g *apiKeyGroup) GetCacheEncryptionEnabled() bool {
	return g.CacheEncryptionEnabled
}

func (g *apiKeyGroup) GetEnforceIPRules() bool {
	return g.EnforceIPRules
}

func (g *apiKeyGroup) GetUserAccountType() uidpb.AccountType {
	return g.UserAccountType
}

func (g *apiKeyGroup) IsImpersonating() bool {
	return g.Impersonation
}

func (g *apiKeyGroup) GetGroupStatus() grpb.Group_GroupStatus {
	return grpb.Group_GroupStatus(g.Status)
}

// apiKeyGroupRow contains a single row from a DB lookup for an API key.
// The data contains columns from both the APIKey and Group tables.
// toAPIKeyGroup converts the data to the more compact apiKeyGroup
// representation containing only data relevant to auth decisions.
// toAPIKey converts the data to the tables.APIKey type used in the API
// layer.
type apiKeyGroupRow struct {
	tables.APIKey

	UseGroupOwnedExecutors bool
	CacheEncryptionEnabled bool
	EnforceIPRules         bool
	IsParent               bool
	GroupStatus            int32  `gorm:"column:group_status"`
	UserSubID              string `gorm:"column:user_sub_id"`
	// Role from direct group membership for user-owned keys.
	DirectMembershipRole *uint32 `gorm:"column:direct_membership_role"`
	// Role from indirect membership via user lists for user-owned keys.
	UserListMembershipRole *uint32 `gorm:"column:user_list_membership_role"`
}

func (r *apiKeyGroupRow) toAPIKeyGroup() *apiKeyGroup {
	accountType := uidpb.AccountType_UNKNOWN_USER_TYPE
	if r.UserID != "" {
		accountType = tables.AccountTypeFromSubID(r.UserSubID)
	}
	return &apiKeyGroup{
		APIKeyID:               r.APIKeyID,
		UserID:                 r.UserID,
		GroupID:                r.GroupID,
		IsParent:               r.IsParent,
		Capabilities:           r.Capabilities,
		UseGroupOwnedExecutors: r.UseGroupOwnedExecutors,
		CacheEncryptionEnabled: r.CacheEncryptionEnabled,
		EnforceIPRules:         r.EnforceIPRules,
		UserAccountType:        accountType,
		Impersonation:          r.Impersonation,
		Status:                 r.GroupStatus,
	}
}

func (r *apiKeyGroupRow) toAPIKey() *tables.APIKey {
	key := r.APIKey
	return &key
}

func (d *AuthDB) InsertOrUpdateUserSession(ctx context.Context, sessionID string, session *tables.Session) error {
	session.SessionID = sessionID
	// Note: this could be one query, but it's likely too complicated to be worth
	// the slightly lower QPS.
	if result := d.h.GORM(ctx, "authdb_create_session").Clauses(clause.OnConflict{DoNothing: true}).Create(session); result.Error != nil {
		return result.Error
	} else if result.RowsAffected != 0 {
		return nil
	}
	return d.h.NewQuery(ctx, "authdb_update_session").Update(session)
}

func (d *AuthDB) ReadSession(ctx context.Context, sessionID string) (*tables.Session, error) {
	s := &tables.Session{}
	rq := d.h.NewQuery(ctx, "authdb_get_session").Raw(
		`SELECT * FROM "Sessions" WHERE session_id = ?`, sessionID)
	if err := rq.Take(s); err != nil {
		return nil, err
	}
	return s, nil
}

func (d *AuthDB) ClearSession(ctx context.Context, sessionID string) error {
	return d.h.NewQuery(ctx, "authdb_delete_session").Raw(
		`DELETE FROM "Sessions" WHERE session_id = ?`, sessionID).Exec().Error
}

// encryptAPIkey encrypts apiKey using chacha20 using the following process:
//
// We take the first apiKeyNonceLength bytes of the key, pad it with zeroes to
// chacha20 nonce size and use it as the nonce input. This part of the key
// remains non-secret inside the database.
//
// The remainder of the key is encrypted and kept secret.
//
// The final result includes both the nonce and the encrypted portion of the
// key, encoded into a hex string. The result is prefixed with
// apiKeyEncryptedValuePrefix to make it possible to differentiate encrypted
// and non-encrypted values in the database.
func (d *AuthDB) encryptAPIKey(apiKey string) (string, error) {
	if len(apiKey) != apiKeyLength {
		return "", status.FailedPreconditionErrorf("Invalid API key %q", redactInvalidAPIKey(apiKey))
	}
	if d.apiKeyEncryptionKey == nil {
		return "", status.FailedPreconditionError("API key encryption is not enabled")
	}

	nonce := apiKey[:apiKeyNonceLength]
	paddedNonce := make([]byte, chacha20.NonceSize)
	copy(paddedNonce, nonce)
	ciph, err := chacha20.NewUnauthenticatedCipher(d.apiKeyEncryptionKey, paddedNonce)
	if err != nil {
		return "", status.InternalErrorf("could not create API key cipher: %s", err)
	}

	data := []byte(apiKey[apiKeyNonceLength:])
	ciph.XORKeyStream(data, data)
	data = append([]byte(apiKey[:apiKeyNonceLength]), data...)
	return hex.EncodeToString(data), nil
}

// decryptAPIKey retrieves the plaintext representation of the API key. It is
// intended to be used when it is necessary to display the API key to the user,
// but not in the authentication process.
//
// After hex-decoding the key, we take the first apiKeyNonceLength bytes to be
// used as the nonce into the decryption function. The rest of key is fed into
// the cipher to retrieve the plaintext. The nonce and the decrypted value are
// combined to form the decrypted API key.
func (d *AuthDB) decryptAPIKey(encryptedAPIKey string) (string, error) {
	if d.apiKeyEncryptionKey == nil {
		return "", status.FailedPreconditionError("API key encryption is not enabled")
	}
	decoded, err := hex.DecodeString(encryptedAPIKey)
	if err != nil {
		return "", err
	}
	if len(decoded) < apiKeyNonceLength {
		return "", status.FailedPreconditionError("Encrypted API key too short")
	}
	nonce := make([]byte, chacha20.NonceSize)
	copy(nonce, decoded[:apiKeyNonceLength])
	data := decoded[apiKeyNonceLength:]
	ciph, err := chacha20.NewUnauthenticatedCipher(d.apiKeyEncryptionKey, nonce)
	if err != nil {
		return "", status.InternalErrorf("could not create API key cipher: %s", err)
	}
	ciph.XORKeyStream(data, data)
	return string(decoded[:apiKeyNonceLength]) + string(data), nil
}

func (d *AuthDB) fillDecryptedAPIKey(ak *tables.APIKey) error {
	if d.apiKeyEncryptionKey == nil || ak.EncryptedValue == "" {
		return nil
	}
	key, err := d.decryptAPIKey(ak.EncryptedValue)
	if err != nil {
		return err
	}
	ak.Value = key
	return nil
}

func (d *AuthDB) populateAPIKeyValueForReadback(ak *tables.APIKey) error {
	if ak.ExpiryUsec != 0 && ak.ExpiryUsec <= d.clock.Now().UnixMicro() {
		ak.Value = ""
		return nil
	}
	if !apiKeyValueReadbackEnabled() {
		// If readback is disabled and decryption happens to be disabled, then
		// [ak.Value] will already be set here - clear it.
		//
		// TODO: avoid querying `value` from the DB in the non-encrypted case
		// here. Right now, that change would be a bit burdensome because we
		// have "SELECT *" in the query (for simplicity reasons).
		ak.Value = ""
		return nil
	}
	return d.fillDecryptedAPIKey(ak)
}

func apiKeyValueReadbackEnabled() bool {
	return *apiKeyValueReadbackConfig
}

func hasWriteCapability(caps []cappb.Capability) bool {
	return slices.Contains(caps, cappb.Capability_CACHE_WRITE) ||
		slices.Contains(caps, cappb.Capability_CAS_WRITE)
}

func (d *AuthDB) fillChildGroupIDs(ctx context.Context, akg *apiKeyGroup) error {
	// If the group is not designated as a parent then don't bother doing a
	// query.
	if !akg.IsParent {
		return nil
	}
	if !akg.HasCapability(cappb.Capability_ORG_ADMIN) && !akg.HasCapability(cappb.Capability_AUDIT_LOG_READ) {
		return nil
	}
	rq := d.h.NewQuery(ctx, "authdb_get_child_group_ids").Raw(`
		SELECT child.group_id 
		FROM "Groups" parent
		JOIN "Groups" child on parent.saml_idp_metadata_url = child.saml_idp_metadata_url
		WHERE parent.group_id = ?
		  AND child.group_id != ?
	`, akg.GetGroupID(), akg.GetGroupID())
	groupIDs, err := db.ScanAll(rq, &struct{ GroupID string }{})
	if err != nil {
		return err
	}
	for _, groupID := range groupIDs {
		akg.ChildGroupIDs = append(akg.ChildGroupIDs, groupID.GroupID)
	}
	return nil
}

func (d *AuthDB) GetAPIKeyGroupFromAPIKey(ctx context.Context, apiKey string) (interfaces.APIKeyGroup, error) {
	apiKey = strings.TrimSpace(apiKey)
	if strings.Contains(apiKey, " ") || len(apiKey) != apiKeyLength {
		return nil, status.UnauthenticatedErrorf("Invalid API key %q", redactInvalidAPIKey(apiKey))
	}

	cacheKey := apiKey
	sd := subdomain.Get(ctx)
	if sd != "" {
		cacheKey = sd + "," + apiKey
	}

	if d.apiKeyGroupCache != nil {
		if akg, ok := d.apiKeyGroupCache.Get(cacheKey); ok {
			metrics.APIKeyLookupCount.With(prometheus.Labels{metrics.APIKeyLookupStatus: "cache_hit"}).Inc()
			return akg, nil
		}
		if d.invalidAPIKeyCache.Contains(cacheKey) {
			metrics.APIKeyLookupCount.With(prometheus.Labels{metrics.APIKeyLookupStatus: "invalid_key_cache_hit"}).Inc()
			return nil, status.UnauthenticatedErrorf("Invalid API key %q", redactInvalidAPIKey(apiKey))
		}
	}

	akg, _, err := d.apiKeyFetchGroup.Do(ctx, cacheKey, func(ctx context.Context) (*apiKeyGroup, error) {
		akg, err := d.lookupAPIKeyGroupByValue(ctx, sd, apiKey)
		if err != nil {
			if db.IsRecordNotFound(err) {
				if d.apiKeyGroupCache != nil {
					metrics.APIKeyLookupCount.With(prometheus.Labels{metrics.APIKeyLookupStatus: "invalid_key"}).Inc()
					if cacheInvalidAPIKeys.Get(ctx) {
						d.invalidAPIKeyCache.Add(cacheKey, struct{}{})
					}
				}
				return nil, status.UnauthenticatedErrorf("Invalid API key %q", redactInvalidAPIKey(apiKey))
			}
			return nil, err
		}
		if d.apiKeyGroupCache != nil {
			metrics.APIKeyLookupCount.With(prometheus.Labels{metrics.APIKeyLookupStatus: "cache_miss"}).Inc()
			d.apiKeyGroupCache.Add(cacheKey, akg)
		}
		return akg, nil
	})
	return akg, err
}

func (d *AuthDB) GetAPIKeyGroupFromAPIKeyID(ctx context.Context, apiKeyID string) (interfaces.APIKeyGroup, error) {
	cacheKey := apiKeyID
	sd := subdomain.Get(ctx)
	if sd != "" {
		cacheKey = sd + "," + apiKeyID
	}
	if d.apiKeyGroupCache != nil {
		d, ok := d.apiKeyGroupCache.Get(cacheKey)
		if ok {
			return d, nil
		}
	}
	akg, err := d.lookupAPIKeyGroupByID(ctx, sd, apiKeyID)
	if err != nil {
		if db.IsRecordNotFound(err) {
			return nil, status.UnauthenticatedErrorf("Invalid API key ID %q", redactInvalidAPIKey(apiKeyID))
		}
		return nil, err
	}
	if d.apiKeyGroupCache != nil {
		d.apiKeyGroupCache.Add(cacheKey, akg)
	}
	return akg, nil
}

func (d *AuthDB) lookupAPIKeyGroup(ctx context.Context, queryName, subDomain string, addConds func(*query_builder.Query) error) (*apiKeyGroup, error) {
	row, err := d.fetchAPIKey(ctx, queryName, subDomain, db.Opts().WithStaleReads(), false /*=includeExpired*/, addConds)
	if err != nil {
		return nil, err
	}
	akg := row.toAPIKeyGroup()
	if err := d.fillChildGroupIDs(ctx, akg); err != nil {
		return nil, err
	}
	return akg, nil
}

func (d *AuthDB) lookupAPIKeyGroupByValue(ctx context.Context, subDomain string, apiKey string) (*apiKeyGroup, error) {
	return d.lookupAPIKeyGroup(ctx, "authdb_get_api_key_group_by_key", subDomain, func(qb *query_builder.Query) error {
		keyClauses := query_builder.OrClauses{}
		if !*encryptOldKeys {
			keyClauses.AddOr("ak.value = ?", apiKey)
		}
		if d.apiKeyEncryptionKey != nil {
			encryptedAPIKey, err := d.encryptAPIKey(apiKey)
			if err != nil {
				return err
			}
			keyClauses.AddOr("ak.encrypted_value = ?", encryptedAPIKey)
		}
		keyQuery, keyArgs := keyClauses.Build()
		qb.AddWhereClause(keyQuery, keyArgs...)
		return nil
	})
}

func (d *AuthDB) lookupAPIKeyGroupByID(ctx context.Context, subDomain string, apiKeyID string) (*apiKeyGroup, error) {
	return d.lookupAPIKeyGroup(ctx, "authdb_get_api_key_group_by_id", subDomain, func(qb *query_builder.Query) error {
		qb.AddWhereClause(`ak.api_key_id = ?`, apiKeyID)
		return nil
	})
}

// fetchAPIKey retrieves complete data for a single valid API key.
// The returned data contains both APIKey fields and Group fields for the
// owning group.
// The caller must use the addConds func to add restrictions to limit the
// matching API keys to a single API key (i.e. by API key value or ID).
func (d *AuthDB) fetchAPIKey(ctx context.Context, queryName, subDomain string, dbOpts interfaces.DBOptions, includeExpired bool, addConds func(*query_builder.Query) error) (*apiKeyGroupRow, error) {
	rows, err := d.fetchAPIKeys(ctx, queryName, subDomain, dbOpts, includeExpired, addConds)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, gorm.ErrRecordNotFound
	}
	if len(rows) > 1 {
		return nil, status.InternalErrorf("multiple rows found for query %q", queryName)
	}
	return rows[0], nil
}

// fetchAPIKeys retrieves complete data for valid API keys.
// The returned data contains both APIKey fields and Group fields for the
// owning group.
// The caller must use the addConds func to add restrictions to limit the
// matching API keys to a single group or to a single API key.
func (d *AuthDB) fetchAPIKeys(ctx context.Context, queryName, subDomain string, dbOpts interfaces.DBOptions, includeExpired bool, addConds func(*query_builder.Query) error) ([]*apiKeyGroupRow, error) {
	qb := d.newAPIKeyLookupQuery(subDomain, includeExpired)
	if err := addConds(qb); err != nil {
		return nil, err
	}
	q, args := qb.Build()
	rq := d.h.NewQueryWithOpts(ctx, queryName, dbOpts).Raw(q, args...)
	rows, err := db.ScanAll(rq, &apiKeyGroupRow{})
	if err != nil {
		return nil, err
	}

	// For user API keys, the above data may contain multiple rows per API key
	// due to user-list membership joins. We need to go through the full data
	// set and generate one row per API key. The membership role information is
	// used to enforce maximum capabilities on user API keys such that the API
	// key capabilities never exceed the capabilities of the owning user.
	type apiKeyWithRoles struct {
		row *apiKeyGroupRow
		// User membership information for user API keys.
		userMembershipRoles []role.Role
	}

	// Aggregate the user memberships for each API key.
	consolidated := make(map[string]*apiKeyWithRoles, len(rows))
	for _, row := range rows {
		apiKeyID := row.APIKeyID
		entry, ok := consolidated[apiKeyID]
		if !ok {
			c := *row
			c.DirectMembershipRole = nil
			c.UserListMembershipRole = nil
			entry = &apiKeyWithRoles{row: &c}
			consolidated[apiKeyID] = entry
		}
		if row.DirectMembershipRole != nil {
			entry.userMembershipRoles = append(entry.userMembershipRoles, role.Role(*row.DirectMembershipRole))
		}
		if row.UserListMembershipRole != nil {
			entry.userMembershipRoles = append(entry.userMembershipRoles, role.Role(*row.UserListMembershipRole))
		}
	}

	// Apply capabilities mask for user API keys based on user membership
	// information. User API key capabilities cannot exceed user
	// membership capabilities.
	out := make([]*apiKeyGroupRow, 0, len(consolidated))
	for apiKeyID, entry := range consolidated {
		row := entry.row
		if row.UserID != "" {
			// User-owned keys without memberships should be treated as non-existent.
			// (This should already be enforced by SQL predicates.)
			if len(entry.userMembershipRoles) == 0 {
				continue
			}
			mask := int32(0)
			for _, membershipRole := range entry.userMembershipRoles {
				roleCaps, err := role.ToCapabilities(membershipRole)
				if err != nil {
					return nil, status.InternalErrorf("invalid membership role %d for API key %q: %s", membershipRole, apiKeyID, err)
				}
				mask |= capabilities.ToInt(roleCaps)
			}
			// CACHE_WRITE implies CAS_WRITE, so grant CAS_WRITE if CACHE_WRITE is present.
			// This makes sure that CAS_WRITE is preserved after the masking below even if
			// CACHE_WRITE is removed.
			if row.Capabilities&int32(cappb.Capability_CACHE_WRITE) != 0 {
				row.Capabilities |= int32(cappb.Capability_CAS_WRITE)
			}
			row.Capabilities &= mask
			if row.Capabilities&int32(cappb.Capability_CACHE_WRITE) != 0 {
				row.Capabilities ^= int32(cappb.Capability_CAS_WRITE)
			}
		}
		out = append(out, row)
	}
	slices.SortFunc(out, func(a, b *apiKeyGroupRow) int {
		return strings.Compare(a.Label, b.Label)
	})
	return out, nil
}

func (d *AuthDB) newAPIKeyLookupQuery(subDomain string, includeExpired bool) *query_builder.Query {
	memberStatus := int32(grpb.GroupMembershipStatus_MEMBER)
	// This query may return multiple rows per API key for user API keys
	// when a user has multiple indirect memberships through user lists.

	userListMembershipVal := "NULL"
	if authutil.UserListsEnabled() {
		userListMembershipVal = "ulg.role"
	}
	baseQuery := fmt.Sprintf(`
		SELECT
			ak.*,
			COALESCE(u.sub_id, '') AS user_sub_id,
			ug.role AS direct_membership_role,
			%s AS user_list_membership_role,
			g.use_group_owned_executors,
			g.cache_encryption_enabled,
			g.enforce_ip_rules,
			g.is_parent,
			g.status AS group_status
		FROM "APIKeys" AS ak
		JOIN "Groups" AS g ON ak.group_id = g.group_id
		LEFT JOIN "Users" AS u ON ak.user_id != '' AND u.user_id = ak.user_id
		LEFT JOIN "UserGroups" AS ug
			ON ug.user_user_id = ak.user_id
			AND ug.group_group_id = ak.group_id
			AND ug.membership_status = %d
	`, userListMembershipVal, memberStatus)
	if authutil.UserListsEnabled() {
		baseQuery += `
			LEFT JOIN "UserUserLists" AS uu
				ON uu.user_user_id = ak.user_id
			LEFT JOIN "UserListGroups" AS ulg
				ON ulg.user_list_user_list_id = uu.user_list_user_list_id
				AND ulg.group_group_id = ak.group_id
		`
	}

	qb := query_builder.NewQuery(baseQuery)
	if !includeExpired {
		qb.AddWhereClause(`expiry_usec = 0 OR expiry_usec > ?`, d.clock.Now().UnixMicro())
	}

	if subDomain != "" {
		qb.AddWhereClause("url_identifier = ?", subDomain)
	}
	if *userOwnedKeysEnabled {
		// Note: the org can disable user-owned keys at any time, and the
		// predicate here ensures that existing keys are effectively deactivated
		// (but not deleted).
		qb.AddWhereClause(`(
			g.user_owned_keys_enabled
			OR ak.user_id = ''
			OR ak.user_id IS NULL
		)`)

		// User-owned keys should only be considered if the owning user still has a
		// valid direct or indirect membership in the key's group.
		if authutil.UserListsEnabled() {
			qb.AddWhereClause(`(
				ak.user_id = ''
				OR ak.user_id IS NULL
				OR ug.user_user_id IS NOT NULL
				OR ulg.group_group_id IS NOT NULL
			)`)
		} else {
			qb.AddWhereClause(`(
				ak.user_id = ''
				OR ak.user_id IS NULL
				OR ug.user_user_id IS NOT NULL
			)`)
		}
	} else {
		qb.AddWhereClause(`(
			ak.user_id = ''
			OR ak.user_id IS NULL
		)`)
	}
	return qb
}

func redactInvalidAPIKey(key string) string {
	if len(key) < 8 {
		return "***"
	}
	return key[:1] + "***" + key[len(key)-1:]
}

func (d *AuthDB) createAPIKey(ctx context.Context, db interfaces.DB, ak tables.APIKey) (*tables.APIKey, error) {
	key, err := newAPIKeyToken()
	if err != nil {
		return nil, err
	}
	nonce := key[:apiKeyNonceLength]

	pk, err := tables.PrimaryKeyForTable("APIKeys")
	if err != nil {
		return nil, err
	}
	keyPerms := int32(0)
	if ak.UserID == "" {
		keyPerms = perms.GROUP_READ | perms.GROUP_WRITE
	} else {
		keyPerms = perms.OWNER_READ | perms.OWNER_WRITE
	}
	ak.Perms = keyPerms

	value := key
	var encryptedValue string
	if d.apiKeyEncryptionKey != nil && *encryptNewKeys {
		ek, err := d.encryptAPIKey(key)
		if err != nil {
			return nil, err
		}
		encryptedValue = ek
		value = ""
	}

	// Because this insert invokes Exec() directly, it bypasses gorm's
	// BeforeCreate hook, so we need to set the timestamps explicitly.
	nowUsec := d.clock.Now().UnixMicro()
	ak.CreatedAtUsec = nowUsec
	ak.UpdatedAtUsec = nowUsec
	if u, err := d.env.GetAuthenticator().AuthenticatedUser(ctx); err == nil {
		ak.CreatedByUserID = u.GetUserID()
	}
	ak.Visibility = apiKeyVisibility(ak.VisibleToDevelopers, ak.Impersonation)

	err = db.NewQuery(ctx, "authdb_create_api_key").Raw(`
		INSERT INTO "APIKeys" (
			api_key_id,
			user_id,
			group_id,
			perms,
			capabilities,
			value,
			encrypted_value,
			nonce,
			label,
			visible_to_developers,
			visibility,
			impersonation,
			expiry_usec,
			created_at_usec,
			updated_at_usec,
			created_by_user_id
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		pk,
		ak.UserID,
		ak.GroupID,
		keyPerms,
		ak.Capabilities,
		value,
		encryptedValue,
		nonce,
		ak.Label,
		ak.VisibleToDevelopers,
		ak.Visibility,
		ak.Impersonation,
		ak.ExpiryUsec,
		ak.CreatedAtUsec,
		ak.UpdatedAtUsec,
		ak.CreatedByUserID,
	).Exec().Error
	if err != nil {
		return nil, err
	}
	ak.APIKeyID = pk
	ak.Value = key
	return &ak, nil
}

func apiKeyVisibility(visibleToDevelopers, impersonation bool) int32 {
	if impersonation {
		return int32(akpb.Visibility_UNKNOWN_VISIBILITY)
	}
	if visibleToDevelopers {
		return int32(akpb.Visibility_VISIBLE_TO_GROUP_ADMINS | akpb.Visibility_VISIBLE_TO_DEVELOPERS)
	}
	return int32(akpb.Visibility_VISIBLE_TO_GROUP_ADMINS)
}

func newAPIKeyToken() (string, error) {
	return random.RandomString(apiKeyLength)
}

func (d *AuthDB) authorizeGroupAdminRole(ctx context.Context, groupID string) error {
	u, err := d.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return err
	}
	return authutil.AuthorizeOrgAdmin(u, groupID)
}

func (d *AuthDB) CreateAPIKey(ctx context.Context, groupID string, label string, caps []cappb.Capability, expiresIn time.Duration, visibleToDevelopers bool) (*tables.APIKey, error) {
	if groupID == "" {
		return nil, status.InvalidArgumentError("Group ID cannot be nil.")
	}

	// Authorize org-level key creation (authenticated user must be a
	// group admin).
	if err := d.authorizeGroupAdminRole(ctx, groupID); err != nil {
		return nil, err
	}

	ak := tables.APIKey{
		GroupID:             groupID,
		Label:               label,
		Capabilities:        capabilities.ToInt(caps),
		VisibleToDevelopers: visibleToDevelopers,
	}
	if expiresIn > 0 {
		ak.ExpiryUsec = d.clock.Now().Add(expiresIn).UnixMicro()
	}
	return d.createAPIKey(ctx, d.h, ak)
}

func (d *AuthDB) CreateImpersonationAPIKey(ctx context.Context, groupID string) (*tables.APIKey, error) {
	if groupID == "" {
		return nil, status.InvalidArgumentError("Group ID cannot be nil.")
	}

	u, err := d.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}
	// If impersonation is in effect, it implies the user is an admin.
	// Can't check group membership because impersonation modifies
	// group information.
	if !u.IsImpersonating() {
		if err := claims.AuthorizeServerAdmin(ctx); err != nil {
			return nil, err
		}
	}
	ak := tables.APIKey{
		GroupID: groupID,
		Label:   fmt.Sprintf("Impersonation key generated by %s", u.GetUserID()),
		// Allow CAS writes to enable use of support tools like "bb execute" which
		// may need to upload actions.
		Capabilities:  capabilities.ToInt([]cappb.Capability{cappb.Capability_CAS_WRITE}),
		Impersonation: true,
		ExpiryUsec:    d.clock.Now().Add(impersonationAPIKeyDuration).UnixMicro(),
	}
	return d.createAPIKey(ctx, d.h, ak)
}

func (d *AuthDB) CreateAPIKeyWithoutAuthCheck(ctx context.Context, tx interfaces.DB, groupID string, label string, caps []cappb.Capability, visibleToDevelopers bool) (*tables.APIKey, error) {
	if groupID == "" {
		return nil, status.InvalidArgumentError("Group ID cannot be nil.")
	}
	ak := tables.APIKey{
		GroupID:             groupID,
		Label:               label,
		Capabilities:        capabilities.ToInt(caps),
		VisibleToDevelopers: visibleToDevelopers,
	}
	return d.createAPIKey(ctx, tx, ak)
}

func (d *AuthDB) authorizeNewAPIKeyCapabilities(ctx context.Context, userID, groupID string, caps []cappb.Capability) error {
	userCapabilities, err := capabilities.ForAuthenticatedUserGroup(ctx, d.env.GetAuthenticator(), groupID)
	if err != nil {
		return err
	}

	if userID != "" {
		// Capabilities assigned to the user-level key should not exceed the
		// capabilities of the currently authenticated user.
		//
		// As a special case, we bypass this check for ORG_ADMIN keys, to allow
		// user provisioning agents to assign cache capabilities, without having
		// to grant those capabilities to the agent.
		requestedCapabilities := capabilities.ToInt(caps)
		if requestedCapabilities&capabilities.ToInt(userCapabilities) != requestedCapabilities && !slices.Contains(userCapabilities, cappb.Capability_ORG_ADMIN) {
			return status.PermissionDeniedError("user does not have permission to assign these API key capabilities")
		}

		// Additionally, respect our list of capabilities that can be assigned
		// to user-level keys.
		if requestedCapabilities&capabilities.UserAPIKeyCapabilitiesMask != requestedCapabilities {
			return status.PermissionDeniedError("the requested API key capabilities are not allowed for user-level keys")
		}

		return nil
	}
	return d.authorizeGroupAdminRole(ctx, groupID)
}

func (d *AuthDB) CreateUserAPIKey(ctx context.Context, groupID, userID, label string, caps []cappb.Capability, expiresIn time.Duration) (*tables.APIKey, error) {
	if !*userOwnedKeysEnabled {
		return nil, status.UnimplementedError("not implemented")
	}
	if groupID == "" {
		return nil, status.InvalidArgumentError("missing group ID")
	}
	if userID == "" {
		return nil, status.InvalidArgumentError("missing user ID")
	}

	if err := authutil.AuthorizeGroupAccess(ctx, d.env, groupID); err != nil {
		return nil, err
	}

	u, err := d.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}
	if err := d.restrictNonAdminAPIKeyCallersToSelf(ctx, u, groupID, "" /*=targetKeyID*/); err != nil {
		return nil, err
	}

	if userID != u.GetUserID() {
		// ORG_ADMIN is required to create keys for a user other than the
		// authenticated user.
		caps, err := capabilities.ForAuthenticatedUserGroup(ctx, d.env.GetAuthenticator(), groupID)
		if err != nil {
			return nil, status.WrapError(err, "get capabilities")
		}
		if !slices.Contains(caps, cappb.Capability_ORG_ADMIN) {
			return nil, status.PermissionDeniedError("org admin permission is required to create an API key for the requested user")
		}

		// When creating a key for the non-authenticated user, validate that
		// they are a member of the requested group.
		ok, err := d.isGroupMember(ctx, groupID, userID)
		if err != nil {
			log.CtxWarningf(ctx, "Failed to query group memberships: %s", err)
			return nil, status.InternalError("failed to query group memberships")
		}
		if !ok {
			return nil, status.PermissionDeniedError("user is not a member of the requested group")
		}
	}

	if err := d.authorizeNewAPIKeyCapabilities(ctx, userID, groupID, caps); err != nil {
		return nil, err
	}

	// Check that the group has user-owned keys enabled.
	g := &tables.Group{}
	err = d.h.NewQuery(ctx, "authdb_check_user_owned_keys_enabled").Raw(
		`SELECT user_owned_keys_enabled FROM "Groups" WHERE group_id = ?`,
		groupID,
	).Take(g)
	if err != nil {
		return nil, status.InternalErrorf("group lookup failed: %s", err)
	}
	if !g.UserOwnedKeysEnabled {
		return nil, status.PermissionDeniedErrorf("group %q does not have user-owned keys enabled", groupID)
	}

	ak := tables.APIKey{
		UserID:       userID,
		GroupID:      groupID,
		Label:        label,
		Capabilities: capabilities.ToInt(caps),
	}
	if expiresIn > 0 {
		ak.ExpiryUsec = d.clock.Now().Add(expiresIn).UnixMicro()
	}
	return d.createAPIKey(ctx, d.h, ak)
}

func (d *AuthDB) isGroupMember(ctx context.Context, groupID, userID string) (bool, error) {
	u, err := d.env.GetUserDB().GetUserByIDWithoutAuthCheck(ctx, userID, &interfaces.GetUserOpts{})
	if err != nil {
		return false, err
	}
	for _, g := range u.Groups {
		if g.GroupID == groupID {
			return true, nil
		}
	}
	return false, nil
}

func (d *AuthDB) getAPIKey(ctx context.Context, apiKeyID string, includeExpired bool) (*tables.APIKey, error) {
	if apiKeyID == "" {
		return nil, status.InvalidArgumentError("API key ID cannot be empty.")
	}
	row, err := d.fetchAPIKey(ctx, "authdb_get_api_key_by_id", "", db.Opts(), includeExpired, func(qb *query_builder.Query) error {
		qb.AddWhereClause(`ak.api_key_id = ?`, apiKeyID)
		return nil
	})
	if err != nil {
		if db.IsRecordNotFound(err) {
			return nil, status.NotFoundError("The requested API key was not found.")
		}
		return nil, err
	}
	return row.toAPIKey(), nil
}

func (d *AuthDB) GetAPIKey(ctx context.Context, apiKeyID string) (*tables.APIKey, error) {
	user, err := d.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}

	key, err := d.getAPIKey(ctx, apiKeyID, true /*=includeExpired*/)
	if err != nil {
		return nil, err
	}

	// ORG_ADMIN capability grants special permissions to retrieve any key
	// within the authenticated group.
	// If the authenticated user doesn't have this capability within the group
	// associated with the key, then perform the usual ACL check on the key.
	caps, err := capabilities.ForAuthenticatedUserGroup(ctx, d.env.GetAuthenticator(), key.GroupID)
	if err != nil {
		return nil, status.WrapError(err, "get capabilities")
	}
	isAdmin := slices.Contains(caps, cappb.Capability_ORG_ADMIN) || user.IsImpersonating()
	isGroupOwnedKey := key.UserID == ""
	isOwnKey := user.GetAPIKeyInfo().ID == key.APIKeyID
	canUseGroupKey := key.VisibleToDevelopers && hasWriteCapability(caps)
	if !isAdmin && isGroupOwnedKey && !isOwnKey && !canUseGroupKey {
		return nil, status.PermissionDeniedError("You do not have permission to access this API key.")
	}
	if !isAdmin {
		acl := perms.ToACLProto(&uidpb.UserId{Id: key.UserID}, key.GroupID, key.Perms)
		if err := perms.AuthorizeRead(user, acl); err != nil {
			return nil, err
		}
	}

	if err := d.populateAPIKeyValueForReadback(key); err != nil {
		return nil, err
	}
	return key, nil
}

// GetAPIKeyForInternalUseOnly returns an API key for the group.
//
// If the caller authenticated with an API key, it returns that key, so that
// work done on the caller's behalf is limited to that key's capabilities and
// is attributed to its owner. If that key is owned by a different group, it
// returns PermissionDenied.
//
// Callers authenticated with a web UI session or an impersonation key, and
// unauthenticated callers, instead get the group-level API key with the
// greatest cache capabilities, regardless of the caller's own permissions.
// Impersonation keys are never returned, because callers pass the returned key
// to runners that execute the group's code, and the server treats
// impersonation keys as server admin credentials.
//
// It is only to be used in situations where the user has a pre-authorized
// grant to access resources on behalf of the org. The returned API key must
// only be used to access internal resources and must not be returned to the
// caller.
func (d *AuthDB) GetAPIKeyForInternalUseOnly(ctx context.Context, groupID string) (*tables.APIKey, error) {
	if groupID == "" {
		return nil, status.InvalidArgumentError("Group ID cannot be empty.")
	}
	u, err := d.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		if !authutil.IsAnonymousUserError(err) {
			return nil, err
		}
	} else if apiKeyInfo := u.GetAPIKeyInfo(); apiKeyInfo.ID != "" && !u.IsImpersonating() {
		// A parent org's API key can act on its child groups. We return an
		// error instead of falling back to a key owned by the child group,
		// because that key may have capabilities that the caller's key does
		// not.
		if apiKeyInfo.OwnerGroupID != groupID {
			return nil, status.PermissionDeniedErrorf("API key is not owned by group %q", groupID)
		}
		// We look up the key by the ID in the auth claims instead of reading
		// the x-buildbuddy-api-key header, because HTTP API requests, client
		// certificates, and keys embedded in the gRPC authority authenticate
		// without putting that header in the ctx. In those cases, the claims
		// are the only record of which key was used.
		key, err := d.getAPIKey(ctx, apiKeyInfo.ID, false /*=includeExpired*/)
		if err != nil {
			return nil, err
		}
		if err := d.fillDecryptedAPIKey(key); err != nil {
			return nil, err
		}
		return key, nil
	}
	key := &tables.APIKey{}
	rbeOnlyCapabilities := int32(cappb.Capability_CAS_WRITE | cappb.Capability_RBE_CACHE_WRITE)
	rq := d.h.NewQuery(ctx, "authdb_get_api_key_for_group").Raw(`
		SELECT
			*,
			CASE
				WHEN capabilities & ? > 0 THEN 3
				WHEN (capabilities & ?) = ? THEN 2
				WHEN capabilities & ? > 0 THEN 1
				ELSE 0
			END AS cache_capabilities_rank
		FROM "APIKeys"
		WHERE group_id = ?
		AND (user_id IS NULL OR user_id = '')
		AND impersonation = false
		AND expiry_usec = 0
		ORDER BY
			cache_capabilities_rank DESC,
			label ASC
		LIMIT 1
	`, int32(cappb.Capability_CACHE_WRITE), rbeOnlyCapabilities, rbeOnlyCapabilities, int32(cappb.Capability_CAS_WRITE), groupID)
	if err := rq.Take(key); err != nil {
		if db.IsRecordNotFound(err) {
			return nil, status.NotFoundError("no API keys were found for the requested group")
		}
		return nil, err
	}
	if err := d.fillDecryptedAPIKey(key); err != nil {
		return nil, err
	}
	return key, nil
}

// GetAPIKeys returns group-level API keys that the user is authorized to
// access.
func (d *AuthDB) GetAPIKeys(ctx context.Context, groupID string, includeExpired bool) ([]*tables.APIKey, error) {
	if groupID == "" {
		return nil, status.InvalidArgumentError("Group ID cannot be empty.")
	}
	caps, err := capabilities.ForAuthenticatedUserGroup(ctx, d.env.GetAuthenticator(), groupID)
	if err != nil {
		return nil, status.WrapError(err, "get capabilities")
	}
	isAdmin := slices.Contains(caps, cappb.Capability_ORG_ADMIN)
	if !isAdmin && !hasWriteCapability(caps) {
		return nil, nil
	}
	rows, err := d.fetchAPIKeys(ctx, "authdb_get_api_keys", "", db.Opts(), includeExpired, func(qb *query_builder.Query) error {
		// Select group-owned keys only.
		qb.AddWhereClause(`ak.user_id IS NULL OR ak.user_id = ''`)
		qb.AddWhereClause(`ak.group_id = ?`, groupID)
		if !isAdmin {
			// If we're not an admin, restrict to keys that have been made visible
			// to non-admin group members with write access.
			qb.AddWhereClause("ak.visible_to_developers = ?", true)
		}
		qb.AddWhereClause(`ak.impersonation = false`)
		qb.SetOrderBy("ak.label", true /*ascending*/)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return d.toListedAPIKeys(rows)
}

func (d *AuthDB) toListedAPIKeys(rows []*apiKeyGroupRow) ([]*tables.APIKey, error) {
	keys := make([]*tables.APIKey, 0, len(rows))
	for _, row := range rows {
		k := row.toAPIKey()
		if err := d.populateAPIKeyValueForReadback(k); err != nil {
			return nil, err
		}
		keys = append(keys, k)
	}
	return keys, nil
}

// restrictNonAdminAPIKeyCallersToSelf prevents callers authenticated with an
// API key lacking ORG_ADMIN from modifying API keys other than the one they
// authenticated with.
func (d *AuthDB) restrictNonAdminAPIKeyCallersToSelf(ctx context.Context, u interfaces.UserInfo, groupID, targetKeyID string) error {
	callerKeyID := u.GetAPIKeyInfo().ID
	if callerKeyID == "" || callerKeyID == targetKeyID {
		return nil
	}
	caps, err := capabilities.ForAuthenticatedUserGroup(ctx, d.env.GetAuthenticator(), groupID)
	if err != nil {
		return status.WrapError(err, "get capabilities")
	}
	if slices.Contains(caps, cappb.Capability_ORG_ADMIN) {
		return nil
	}
	return status.PermissionDeniedError("API keys without the ORG_ADMIN capability may only modify themselves")
}

func (d *AuthDB) authorizeAPIKeyWrite(ctx context.Context, h interfaces.DB, apiKeyID string, includeExpired bool) (*tables.APIKey, error) {
	if apiKeyID == "" {
		return nil, status.InvalidArgumentError("API key ID is required")
	}
	user, err := d.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}
	key, err := d.getAPIKey(ctx, apiKeyID, includeExpired)
	if err != nil {
		return nil, err
	}
	// ORG_ADMIN capability grants special permissions to retrieve any key
	// within the authenticated group.
	// If the authenticated user doesn't have this capability within the group
	// associated with the key, then perform the usual ACL check on the key.
	caps, err := capabilities.ForAuthenticatedUserGroup(ctx, d.env.GetAuthenticator(), key.GroupID)
	if err != nil {
		return nil, status.WrapError(err, "get capabilities")
	}
	if !slices.Contains(caps, cappb.Capability_ORG_ADMIN) {
		acl := perms.ToACLProto(&uidpb.UserId{Id: key.UserID}, key.GroupID, key.Perms)
		if err := perms.AuthorizeWrite(&user, acl); err != nil {
			return nil, err
		}
	}
	if err := d.restrictNonAdminAPIKeyCallersToSelf(ctx, user, key.GroupID, key.APIKeyID); err != nil {
		return nil, err
	}
	// Only group admins can write to group-level API keys.
	if key.UserID == "" {
		if err := d.authorizeGroupAdminRole(ctx, key.GroupID); err != nil {
			return nil, err
		}
	}
	return key, nil
}

func (d *AuthDB) UpdateAPIKey(ctx context.Context, key *tables.APIKey) error {
	// TODO (zoey): could make this one query
	if key == nil {
		return status.InvalidArgumentError("API key cannot be nil.")
	}
	existingKey, err := d.authorizeAPIKeyWrite(ctx, d.h, key.APIKeyID, false /*=includeExpired*/)
	if err != nil {
		return err
	}
	if existingKey.UserID != "" && key.VisibleToDevelopers {
		return status.InvalidArgumentError(`"visible_to_developers" field should not be set for user-owned keys`)
	}
	// When updating capabilities, make sure the user has the appropriate
	// permissions to set them.
	if err := d.authorizeNewAPIKeyCapabilities(ctx, existingKey.UserID, existingKey.GroupID, capabilities.FromInt(key.Capabilities)); err != nil {
		return err
	}
	return d.h.NewQuery(ctx, "authdb_update_api_key").Raw(`
		UPDATE "APIKeys"
		SET
			label = ?,
			capabilities = ?,
			visible_to_developers = ?,
			visibility = ?
		WHERE
			api_key_id = ?`,
		key.Label,
		key.Capabilities,
		key.VisibleToDevelopers,
		apiKeyVisibility(key.VisibleToDevelopers, existingKey.Impersonation),
		key.APIKeyID,
	).Exec().Error
}

func (d *AuthDB) DeleteAPIKey(ctx context.Context, apiKeyID string) error {
	// TODO (zoey): could make this one query
	if _, err := d.authorizeAPIKeyWrite(ctx, d.h, apiKeyID, true /*=includeExpired*/); err != nil {
		return err
	}
	return d.h.NewQuery(ctx, "authdb_delete_api_key").Raw(
		`DELETE FROM "APIKeys" WHERE api_key_id = ?`, apiKeyID).Exec().Error
}

func (d *AuthDB) GetUserAPIKeys(ctx context.Context, userID, groupID string, includeExpired bool) ([]*tables.APIKey, error) {
	if !*userOwnedKeysEnabled {
		return nil, status.UnimplementedError("not implemented")
	}
	if userID == "" {
		return nil, status.InvalidArgumentError("User ID cannot be empty.")
	}
	if groupID == "" {
		return nil, status.InvalidArgumentError("Group ID cannot be empty.")
	}
	u, err := d.env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return nil, err
	}
	if err := authutil.AuthorizeGroupAccess(ctx, d.env, groupID); err != nil {
		return nil, err
	}

	// If trying to access keys for another user, ORG_ADMIN capability is
	// required, and the user must be a member of the org.
	if userID != u.GetUserID() {
		caps, err := capabilities.ForAuthenticatedUserGroup(ctx, d.env.GetAuthenticator(), groupID)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(caps, cappb.Capability_ORG_ADMIN) {
			return nil, status.PermissionDeniedError("missing required capability")
		}
		ok, err := d.isGroupMember(ctx, groupID, userID)
		if err != nil {
			log.CtxWarningf(ctx, "Failed to query group memberships: %s", err)
			return nil, status.InternalError("failed to query group memberships")
		}
		if !ok {
			return nil, status.PermissionDeniedError("user is not a member of the requested group")
		}
	}

	// Validate that user-level keys are enabled
	g := &tables.Group{}
	err = d.h.NewQuery(ctx, "authdb_check_user_api_keys_enabled").Raw(
		`SELECT user_owned_keys_enabled FROM "Groups" WHERE group_id = ?`,
		groupID,
	).Take(g)
	if err != nil {
		return nil, status.InternalErrorf("failed to look up user-owned keys setting: %s", err)
	}
	if !g.UserOwnedKeysEnabled {
		return nil, status.PermissionDeniedError("user-owned keys are not enabled for this group")
	}

	rows, err := d.fetchAPIKeys(ctx, "authdb_get_user_api_keys", "" /*=subDomain*/, db.Opts(), includeExpired, func(qb *query_builder.Query) error {
		qb.AddWhereClause(`ak.user_id = ?`, userID)
		qb.AddWhereClause(`ak.group_id = ?`, groupID)
		qb.AddWhereClause(`ak.impersonation = false`)
		qb.SetOrderBy("ak.label", true /*=ascending*/)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return d.toListedAPIKeys(rows)
}

func (d *AuthDB) GetUserOwnedKeysEnabled() bool {
	return *userOwnedKeysEnabled
}

// GetAPIKeyValueReadbackEnabled returns whether API key values can be fetched
// via API key read methods after creation.
func (d *AuthDB) GetAPIKeyValueReadbackEnabled() bool {
	return apiKeyValueReadbackEnabled()
}
