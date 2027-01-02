package authutil

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/blocklist"
	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	gstatus "google.golang.org/grpc/status"
)

const (
	// missingCredentialsErrorReason is the error reason constant used to
	// identify errors that are due to missing credentials.
	missingCredentialsErrorReason = "MISSING_CREDENTIALS"

	// The key any error is stored under if the user could not be
	// authenticated.
	contextUserErrorKey = "auth.error"

	APIKeyHeader = "x-buildbuddy-api-key"

	// ExecutorAPIKeyHeader carries an executor's REGISTER_EXECUTOR API key
	// alongside the task JWT on PublishOperation so the server can verify the
	// caller is an authenticated executor without overriding the task's
	// primary user identity.
	ExecutorAPIKeyHeader = "x-buildbuddy-executor-api-key"

	// The key the JWT token string is stored under.
	// NB: This value must match the value in
	// bb/server/rpc/interceptors/interceptors.go which copies/reads this value
	// to/from the outgoing/incoming request contexts.
	ContextTokenStringKey = "x-buildbuddy-jwt"

	// The context key under which client-identity information is stored.
	ClientIdentityHeaderName = "x-buildbuddy-client-identity"

	// InternalHeaderPrefix marks gRPC metadata headers that carry internal
	// trust signals (e.g. the resolved client IP) which only trusted internal
	// clients may set. The gRPC server strips any incoming header with this
	// prefix from callers that don't present a trusted client identity, so
	// external callers can't spoof them. Headers signed/verified on their own
	// (like the client identity header) don't use this prefix.
	InternalHeaderPrefix = "x-buildbuddy-internal-"

	// The context key under which auth headers are stored.
	authHeadersKey = "auth-headers"

	// WARNING: app/auth/auth_service.ts depends on these messages matching.
	UserNotFoundMsg   = "User not found"
	LoggedOutMsg      = "User logged out"
	ExpiredSessionMsg = "User session expired"

	// AdminDisplayName is the name of a "server administrator" shown to users
	AdminDisplayName = "Buildbuddy Admin"
	adminEmailSuffix = "@buildbuddy.io"
)

var (
	apiKeyRegex = regexp.MustCompile(APIKeyHeader + "=([a-zA-Z0-9]*)")

	enableUserLists = flag.Bool("auth.enable_user_lists", false, "If enabled, check indirect group membership via user lists.", flag.Internal)

	allowLocalCacheEncryption = flag.Bool("crypter.allow_local_cache_encryption", true, "If true, encrypting the contents of the local cache using a customer-managed encryption key is allowed. This flag is not sufficient to encrypt all cache contents -- encryption must still be enabled group-by-group. However, if this flag is false, all data in the local cache is stored in plaintext (unencrypted) regardless of the group settings. This is intended for use in customer-run proxies which can not access the derived encryption key.")
)

func UserListsEnabled() bool {
	return *enableUserLists
}

func IsAdminEmail(email string) bool {
	return strings.HasSuffix(email, adminEmailSuffix)
}

// AuthorizeOrgAdmin checks whether the given user has ORG_ADMIN capability
// within the given group ID. This is required for any org-level administrative
// operations such as changing org details or viewing and updating users.
func AuthorizeOrgAdmin(u interfaces.UserInfo, groupID string) error {
	for _, m := range u.GetGroupMemberships() {
		if m.GroupID != groupID {
			continue
		}
		if slices.Contains(m.Capabilities, cappb.Capability_ORG_ADMIN) {
			return nil
		} else {
			return status.PermissionDeniedError("missing required capabilities")
		}
	}
	return status.PermissionDeniedError("you are not a member of the requested organization")
}

// AuthorizeGroupAccess checks whether the user is a member of the given group.
// Where applicable, make sure to check the user's capabilities within the group
// as well.
func AuthorizeGroupAccess(ctx context.Context, env environment.Env, groupID string) error {
	if groupID == "" {
		return status.InvalidArgumentError("group ID is required")
	}
	user, err := env.GetAuthenticator().AuthenticatedUser(ctx)
	if err != nil {
		return err
	}
	for _, gm := range user.GetGroupMemberships() {
		if gm.GroupID == groupID {
			return nil
		}
	}
	return status.PermissionDeniedError("You do not have access to the requested group")
}

func AuthorizeGroupAccessForStats(ctx context.Context, env environment.Env, groupID string) error {
	if err := AuthorizeGroupAccess(ctx, env, groupID); err != nil {
		return err
	}
	if blocklist.IsBlockedForStatsQuery(groupID) {
		return status.ResourceExhaustedError("Too many rows.")
	}
	return nil
}

// AnonymousUserError returns an error indicating that the user is not
// authenticated due to credentials being missing from the request.
func AnonymousUserError(msg string) error {
	info := &errdetails.ErrorInfo{Reason: missingCredentialsErrorReason}
	status := gstatus.New(codes.Unauthenticated, msg)
	if d, err := status.WithDetails(info); err != nil {
		alert.UnexpectedEvent("failed_to_set_status_details", "Failed to set gRPC status details for AnonymousUserError")
		return status.Err()
	} else {
		return d.Err()
	}
}

// AnonymousUserError returns an error indicating that the user is not
// authenticated due to credentials being missing from the request.
func AnonymousUserErrorf(format string, args ...any) error {
	return AnonymousUserError(fmt.Sprintf(format, args...))
}

// IsAnonymousUserError can be used to check whether an error returned by
// functions which return the authenticated user (such as AuthenticatedUser) is
// due to an anonymous user accessing the service. This is useful for allowing
// anonymous users to proceed, in cases where anonymous usage is explicitly
// enabled in the app config, and we support anonymous usage for the part of the
// service where this is used.
func IsAnonymousUserError(err error) bool {
	for _, detail := range gstatus.Convert(err).Proto().GetDetails() {
		info := &errdetails.ErrorInfo{}
		if err := detail.UnmarshalTo(info); err != nil {
			// not an ErrorInfo detail; ignore.
			continue
		}
		if info.GetReason() == missingCredentialsErrorReason {
			return true
		}
	}
	return false
}

// IsAnonymousRequest reports whether anonymous usage is enabled and the
// request did not provide authentication credentials.
func IsAnonymousRequest(ctx context.Context, authenticator interfaces.Authenticator) bool {
	if !authenticator.AnonymousUsageEnabled(ctx) {
		return false
	}
	_, err := authenticator.AuthenticatedUser(ctx)
	return IsAnonymousUserError(err)
}

// Parses and returns a BuildBuddy API key from the given string.
func ParseAPIKeyFromString(input string) (string, error) {
	matches := apiKeyRegex.FindAllStringSubmatch(input, -1)
	l := len(matches)
	if l == 0 {
		// The api key header is not present
		return "", nil
	}
	lastMatch := matches[l-1]
	if len(lastMatch) != 2 {
		return "", status.UnauthenticatedError("failed to parse API key: invalid input")
	}
	if apiKey := lastMatch[1]; apiKey != "" {
		return apiKey, nil
	}
	return "", status.UnauthenticatedError("failed to parse API key: missing API Key")
}

func AuthContextWithError(ctx context.Context, err error) context.Context {
	return context.WithValue(ctx, contextUserErrorKey, err)
}

func AuthErrorFromContext(ctx context.Context) (error, bool) {
	err, ok := ctx.Value(contextUserErrorKey).(error)
	return err, ok
}

type restrictedACAccessKey struct{}

// ContextWithRestrictedACAccess marks ctx as coming from a trusted in-process
// caller, which ValidateRestrictedACAccess allows without a client identity.
// Never apply it to a context on behalf of a remote client.
func ContextWithRestrictedACAccess(ctx context.Context) context.Context {
	return context.WithValue(ctx, restrictedACAccessKey{}, true)
}

// ValidateRestrictedACAccess returns an error if instanceName has a restricted
// prefix and the caller identity stored in ctx is not a trusted internal service.
// This MUST be checked in action cache server implementations.
func ValidateRestrictedACAccess(ctx context.Context, env environment.Env, instanceName string) error {
	if !strings.HasPrefix(instanceName, interfaces.OCIImageInstanceNamePrefix) {
		return nil
	}
	if trusted, _ := ctx.Value(restrictedACAccessKey{}).(bool); trusted {
		return nil
	}
	cis := env.GetClientIdentityService()
	if cis == nil {
		return status.UnauthenticatedError("No client ID service available to check restricted instance name prefix")
	}
	identity, err := cis.IdentityFromContext(ctx)
	if err != nil {
		return status.UnauthenticatedErrorf("Could not check identity for restricted instance name prefix: %s", err)
	}
	if slices.Contains([]string{
		interfaces.ClientIdentityApp,
		interfaces.ClientIdentityExecutor,
		interfaces.ClientIdentityCacheProxy,
	}, identity.Client) {
		return nil
	}
	return status.UnauthenticatedError("Cannot access restricted ActionResult from untrusted client")
}

func AllowLocalCacheEncryption() bool {
	return *allowLocalCacheEncryption
}

func EncryptionEnabled(ctx context.Context, authenticator interfaces.Authenticator) bool {
	if !*allowLocalCacheEncryption {
		return false
	}
	u, err := authenticator.AuthenticatedUser(ctx)
	if err != nil {
		return false
	}
	return u.GetCacheEncryptionEnabled()
}

// Returns a context derived from the provided context that has the
// client-supplied parsed and cached for retrieval using GetAuthHeaders.
func ContextWithCachedAuthHeaders(ctx context.Context, authenticator interfaces.Authenticator) context.Context {
	headers := map[string][]string{}

	keys := metadata.ValueFromIncomingContext(ctx, ClientIdentityHeaderName)
	if len(keys) > 0 {
		if len(keys) > 1 {
			log.Warningf("Expected at most 1 client-identity header (found %d)", len(keys))
		}
		headers[ClientIdentityHeaderName] = keys
	}

	if jwt := authenticator.TrustedJWTFromAuthContext(ctx); jwt != "" {
		headers[ContextTokenStringKey] = []string{jwt}
	}

	return context.WithValue(ctx, authHeadersKey, headers)
}

// Retrieves a multi-map of the auth headers cached in the provided context.
func GetAuthHeaders(ctx context.Context) map[string][]string {
	rawHeaders := ctx.Value(authHeadersKey)
	if rawHeaders == nil {
		// The cache proxy directly calls internal grpc servers, instead of going
		// through a grpc client. Values from the outgoing context are therefore never
		// translated to the incoming context, where this function expects to find
		// them.
		rawHeaders = getAuthHeadersFromOutgoingContext(ctx)
	}
	if rawHeaders == nil {
		alert.UnexpectedEvent("No auth headers found in context, did you remember to call authutil.StoreAuthHeadersInContext?")
		return map[string][]string{}
	}

	headers, ok := rawHeaders.(map[string][]string)
	if !ok {
		alert.UnexpectedEvent("Auth headers in context have the wrong type")
		return map[string][]string{}
	}
	return headers
}

func getAuthHeadersFromOutgoingContext(ctx context.Context) map[string][]string {
	outgoing, _ := metadata.FromOutgoingContext(ctx)
	if outgoing == nil {
		return nil
	}
	headers := map[string][]string{}
	if h, ok := outgoing[ClientIdentityHeaderName]; ok {
		headers[ClientIdentityHeaderName] = h
	}
	if h, ok := outgoing[ContextTokenStringKey]; ok {
		headers[ContextTokenStringKey] = h
	}
	if len(headers) == 0 {
		return nil
	}
	return headers
}

// Adds the provided auth headers into the provided context and returns a new
// context containing them. This function is intended for use along with
// GetAuthHeaders when auth headers must be copied between contexts.
func AddAuthHeadersToContext(ctx context.Context, headers map[string][]string, authenticator interfaces.Authenticator) context.Context {
	for key, values := range headers {
		for _, value := range values {
			if key == ClientIdentityHeaderName {
				ctx = metadata.AppendToOutgoingContext(ctx, ClientIdentityHeaderName, value)
			} else if key == ContextTokenStringKey {
				ctx = authenticator.AuthContextFromTrustedJWT(ctx, value)
			} else {
				log.Warningf("Ignoring unrecognized auth header: %s", key)
			}
		}
	}

	// Cache the headers so that GetAuthHeaders can retrieve them from this
	// context. Without this, GetAuthHeaders falls back to reading outgoing
	// gRPC metadata, which does not contain the JWT (it's stored as a
	// context value by AuthContextFromTrustedJWT, not as gRPC metadata).
	ctx = context.WithValue(ctx, authHeadersKey, headers)
	return ctx
}
