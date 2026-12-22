// Package rpcaudit logs one line per call to RPCs that start remote work,
// delete data, or change access, with the caller's IP and credentials.
package rpcaudit

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/clientip"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/useragent"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	gstatus "google.golang.org/grpc/status"
)

type service struct {
	grpcName   string
	httpPrefix string
	methods    []string
}

// audited lists the audited RPCs. httpPrefix is the protolet prefix the
// service is served under in libmain.
var audited = []service{
	{
		grpcName:   "buildbuddy.service.BuildBuddyService",
		httpPrefix: "/rpc/BuildBuddyService/",
		methods: []string{
			"Run", "ExecuteWorkflow", "DeleteWorkflow", "InvalidateSnapshot", "InvalidateAllSnapshotsForRepo",
			"DeleteInvocation", "UpdateInvocation", "CancelExecutions",
			"CreateUser", "CreateGroup", "UpdateGroup", "JoinGroup", "UpdateGroupUsers", "SetGroupStatus", "SetSSOConfig",
			"CreateUserList", "UpdateUserList", "DeleteUserList", "UpdateUserListMembership",
			"GetApiKey", "CreateApiKey", "UpdateApiKey", "DeleteApiKey", "CreateImpersonationApiKey",
			"GetUserApiKey", "CreateUserApiKey", "UpdateUserApiKey", "DeleteUserApiKey",
			"UpdateSecret", "DeleteSecret", "SetEncryptionConfig",
			"AddIPRule", "UpdateIPRule", "DeleteIPRule", "SetIPRulesConfig",
			"CreateOidcTrustRule", "UpdateOidcTrustRule", "DeleteOidcTrustRule", "ExchangeOidcToken",
			"LinkGitHubAppInstallation", "UpdateGitHubAppInstallation", "UnlinkGitHubAppInstallation",
			"LinkGitHubRepo", "UpdateGitHubRepoSettings", "UnlinkGitHubRepo",
			"UnlinkGitHubAccount", "UnlinkUserGitHubAccount",
			"CreateRepo", "CreateGithubTree", "CreateGithubBlob", "CreateGithubCommit", "CreateGithubRef", "UpdateGithubRef",
			"CreateGithubPull", "MergeGithubPull", "CreateGithubFork", "CreateGithubPullRequestComment",
			"UpdateGithubPullRequestComment", "DeleteGithubPullRequestComment", "SendGithubPullRequestReview",
			"SaveWorkspace", "CreateUsageAlertingRule", "DeleteUsageAlertingRule",
			"RemoveNamespace", "ModifyNamespace", "ApplyBucket",
		},
	},
	{
		grpcName:   "api.v1.ApiService",
		httpPrefix: "/api/v1/",
		methods:    []string{"Run", "ExecuteWorkflow", "DeleteFile", "CreateUserApiKey"},
	},
}

// auditedNames maps gRPC full method names and protolet paths to the gRPC
// full method name.
var auditedNames = func() map[string]string {
	m := make(map[string]string)
	for _, s := range audited {
		for _, method := range s.methods {
			full := "/" + s.grpcName + "/" + method
			m[full] = full
			m[s.httpPrefix+method] = full
		}
	}
	return m
}()

// unauthenticatedLines limits lines for calls without valid credentials, so
// that floods of them can't fill the logs.
var unauthenticatedLines = rate.NewLimiter(10, 100)

type invocationIDKey struct{}

type invocationIDGetter interface{ GetInvocationId() string }
type apiKeyIDGetter interface{ GetApiKeyId() string }
type workflowIDGetter interface{ GetWorkflowId() string }
type idGetter interface{ GetId() string }

// IsAudited reports whether method, a gRPC full method name or a protolet
// request path, is audited.
func IsAudited(method string) bool {
	_, ok := auditedNames[method]
	return ok
}

// Call runs handler and logs the call if method is audited, also when handler
// panics.
func Call(ctx context.Context, method string, req any, handler func(context.Context) (any, error)) (rsp any, err error) {
	if !IsAudited(method) {
		return handler(ctx)
	}
	ctx = context.WithValue(ctx, invocationIDKey{}, &atomic.Pointer[string]{})
	returned := false
	defer func() {
		logErr := err
		if !returned {
			logErr = gstatus.Error(codes.Internal, "handler panicked")
		}
		logCall(ctx, method, req, rsp, logErr)
	}()
	rsp, err = handler(ctx)
	returned = true
	return rsp, err
}

// SetInvocationID records the invocation an audited call created, so that it
// is logged even if the call fails afterwards.
func SetInvocationID(ctx context.Context, id string) {
	if p, ok := ctx.Value(invocationIDKey{}).(*atomic.Pointer[string]); ok {
		p.Store(&id)
	}
}

func logCall(ctx context.Context, method string, req, rsp any, err error) {
	full, ok := auditedNames[method]
	if !ok {
		return
	}
	c, cerr := claims.ClaimsFromContext(ctx)
	if cerr != nil && !unauthenticatedLines.Allow() {
		return
	}
	add := func(key, value string) {
		if value != "" {
			ctx = log.EnrichContext(ctx, key, value)
		}
	}
	add("audit_method", full)
	add("audit_client_ip", clientip.Get(ctx))
	add("audit_user_agent", useragent.Get(ctx))
	if cerr == nil {
		add("audit_group_id", c.GetGroupID())
		add("audit_user_id", c.GetUserID())
		add("audit_api_key_id", c.APIKeyID)
		if c.APIKeyOwnerGroupID != c.GetGroupID() {
			add("audit_api_key_owner_group_id", c.APIKeyOwnerGroupID)
		}
		if c.Impersonating {
			add("audit_impersonating", "true")
		}
	}
	add("audit_invocation_id", invocationIDs(ctx, req, rsp))
	if g, ok := req.(apiKeyIDGetter); ok {
		add("audit_target_id", g.GetApiKeyId())
	} else if g, ok := req.(workflowIDGetter); ok {
		add("audit_target_id", g.GetWorkflowId())
	} else if g, ok := req.(idGetter); ok {
		add("audit_target_id", g.GetId())
	}
	code := gstatus.Code(err).String()
	add("audit_code", code)
	log.CtxInfof(ctx, "RPC audit: %s %s", strings.TrimPrefix(full, "/"), code)
}

// invocationIDs returns the request's invocation ID, else the one the handler
// set, else the response's, including action_statuses[].invocation_id from
// ExecuteWorkflow.
func invocationIDs(ctx context.Context, req, rsp any) string {
	if g, ok := req.(invocationIDGetter); ok && g.GetInvocationId() != "" {
		return g.GetInvocationId()
	}
	if p, ok := ctx.Value(invocationIDKey{}).(*atomic.Pointer[string]); ok && p.Load() != nil {
		return *p.Load()
	}
	m, ok := rsp.(proto.Message)
	if !ok || !m.ProtoReflect().IsValid() {
		return ""
	}
	var ids []string
	if g, ok := rsp.(invocationIDGetter); ok {
		ids = append(ids, g.GetInvocationId())
	}
	if fd := m.ProtoReflect().Descriptor().Fields().ByName("action_statuses"); fd != nil && fd.IsList() && fd.Kind() == protoreflect.MessageKind {
		statuses := m.ProtoReflect().Get(fd).List()
		for i := range statuses.Len() {
			if g, ok := statuses.Get(i).Message().Interface().(invocationIDGetter); ok {
				ids = append(ids, g.GetInvocationId())
			}
		}
	}
	return strings.Join(slices.DeleteFunc(ids, func(s string) bool { return s == "" }), ",")
}
