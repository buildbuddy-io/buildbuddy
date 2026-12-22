package rpcaudit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/server/util/claims"
	"github.com/buildbuddy-io/buildbuddy/server/util/clientip"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/useragent"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"

	apipb "github.com/buildbuddy-io/buildbuddy/proto/api/v1"
	akpb "github.com/buildbuddy-io/buildbuddy/proto/api_key"
	bbspb "github.com/buildbuddy-io/buildbuddy/proto/buildbuddy_service"
	inpb "github.com/buildbuddy-io/buildbuddy/proto/invocation"
	rnpb "github.com/buildbuddy-io/buildbuddy/proto/runner"
	wfpb "github.com/buildbuddy-io/buildbuddy/proto/workflow"
	zerologlog "github.com/rs/zerolog/log"
)

func TestAuditedMethodsExistAndAreUnary(t *testing.T) {
	descs := map[string]grpc.ServiceDesc{
		bbspb.BuildBuddyService_ServiceDesc.ServiceName: bbspb.BuildBuddyService_ServiceDesc,
		apipb.ApiService_ServiceDesc.ServiceName:        apipb.ApiService_ServiceDesc,
	}
	for _, s := range audited {
		desc, ok := descs[s.grpcName]
		require.True(t, ok, "unknown service %q", s.grpcName)
		unary := map[string]bool{}
		for _, m := range desc.Methods {
			unary[m.MethodName] = true
		}
		for _, m := range s.methods {
			// Only the unary interceptor and protolet's unary path log.
			require.True(t, unary[m], "%s/%s is not a unary method of the service", s.grpcName, m)
		}
	}
}

func TestAuditedNames(t *testing.T) {
	for _, name := range []string{
		"/buildbuddy.service.BuildBuddyService/DeleteInvocation",
		"/rpc/BuildBuddyService/DeleteInvocation",
	} {
		require.Equal(t, "/buildbuddy.service.BuildBuddyService/DeleteInvocation", auditedNames[name])
	}
	require.Equal(t, "/api.v1.ApiService/Run", auditedNames["/api/v1/Run"])
	require.False(t, IsAudited("/buildbuddy.service.BuildBuddyService/GetInvocation"))
}

func captureLogs(t *testing.T) *bytes.Buffer {
	buf := &bytes.Buffer{}
	previous := zerologlog.Logger
	zerologlog.Logger = zerolog.New(buf)
	t.Cleanup(func() { zerologlog.Logger = previous })
	return buf
}

func logLines(t *testing.T, buf *bytes.Buffer) []map[string]string {
	var lines []map[string]string
	for l := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
		if l == "" {
			continue
		}
		var m map[string]string
		require.NoError(t, json.Unmarshal([]byte(l), &m))
		lines = append(lines, m)
	}
	return lines
}

func requireFields(t *testing.T, got, want map[string]string) {
	t.Helper()
	for k, v := range want {
		require.Equal(t, v, got[k], k)
	}
}

func authedContext(c *claims.Claims) context.Context {
	ctx := claims.AuthContext(context.Background(), c)
	ctx = context.WithValue(ctx, clientip.ContextKey, "203.0.113.7")
	return useragent.SetFromHeader(ctx, "curl/8.0")
}

func TestLogFields(t *testing.T) {
	for _, tc := range []struct {
		name, method string
		claims       *claims.Claims
		req, rsp     any
		err          error
		want         map[string]string
	}{
		{
			name:   "grpc run",
			method: "/buildbuddy.service.BuildBuddyService/Run",
			req:    &rnpb.RunRequest{},
			rsp:    &rnpb.RunResponse{InvocationId: "inv-run"},
			want: map[string]string{
				"audit_method":        "/buildbuddy.service.BuildBuddyService/Run",
				"audit_invocation_id": "inv-run",
				"audit_code":          "OK",
				"message":             "RPC audit: buildbuddy.service.BuildBuddyService/Run OK",
			},
		},
		{
			name:   "protolet delete invocation",
			method: "/rpc/BuildBuddyService/DeleteInvocation",
			req:    &inpb.DeleteInvocationRequest{InvocationId: "inv-del"},
			rsp:    (*inpb.DeleteInvocationResponse)(nil),
			err:    status.PermissionDeniedError("nope"),
			want: map[string]string{
				"audit_method":        "/buildbuddy.service.BuildBuddyService/DeleteInvocation",
				"audit_invocation_id": "inv-del",
				"audit_code":          "PermissionDenied",
			},
		},
		{
			name:   "delete api key",
			method: "/rpc/BuildBuddyService/DeleteApiKey",
			req:    &akpb.DeleteApiKeyRequest{Id: "AK2"},
			want:   map[string]string{"audit_target_id": "AK2"},
		},
		{
			name:   "execute workflow",
			method: "/buildbuddy.service.BuildBuddyService/ExecuteWorkflow",
			req:    &wfpb.ExecuteWorkflowRequest{WorkflowId: "WF1"},
			rsp: &wfpb.ExecuteWorkflowResponse{ActionStatuses: []*wfpb.ExecuteWorkflowResponse_ActionStatus{
				{InvocationId: "inv-a"}, {InvocationId: "inv-b"},
			}},
			want: map[string]string{
				"audit_target_id":     "WF1",
				"audit_invocation_id": "inv-a,inv-b",
			},
		},
		{
			name:   "impersonating parent org key",
			method: "/rpc/BuildBuddyService/CreateApiKey",
			claims: &claims.Claims{GroupID: "GR1", UserID: "US1", APIKeyID: "AK1", APIKeyOwnerGroupID: "GR0", Impersonating: true},
			req:    &akpb.CreateApiKeyRequest{},
			want: map[string]string{
				"audit_api_key_owner_group_id": "GR0",
				"audit_impersonating":          "true",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := captureLogs(t)
			c := tc.claims
			if c == nil {
				c = &claims.Claims{GroupID: "GR1", UserID: "US1", APIKeyID: "AK1", APIKeyOwnerGroupID: "GR1"}
			}
			logCall(authedContext(c), tc.method, tc.req, tc.rsp, tc.err)

			lines := logLines(t, buf)
			require.Len(t, lines, 1)
			want := map[string]string{
				"audit_client_ip":  "203.0.113.7",
				"audit_user_agent": "curl/8.0",
				"audit_group_id":   "GR1",
				"audit_user_id":    "US1",
				"audit_api_key_id": "AK1",
			}
			maps.Copy(want, tc.want)
			requireFields(t, lines[0], want)
			if tc.claims == nil {
				require.NotContains(t, lines[0], "audit_api_key_owner_group_id")
				require.NotContains(t, lines[0], "audit_impersonating")
			}
		})
	}
}

func TestCallRecordsInvocationIDOnFailure(t *testing.T) {
	buf := captureLogs(t)
	ctx := authedContext(&claims.Claims{GroupID: "GR1"})
	_, err := Call(ctx, "/rpc/BuildBuddyService/Run", &rnpb.RunRequest{}, func(ctx context.Context) (any, error) {
		SetInvocationID(ctx, "inv-queued")
		return (*rnpb.RunResponse)(nil), status.CanceledError("client went away")
	})
	require.Error(t, err)
	lines := logLines(t, buf)
	require.Len(t, lines, 1)
	requireFields(t, lines[0], map[string]string{"audit_invocation_id": "inv-queued", "audit_code": "Canceled"})
}

func TestCallLogsPanics(t *testing.T) {
	buf := captureLogs(t)
	ctx := authedContext(&claims.Claims{GroupID: "GR1"})
	require.Panics(t, func() {
		_, err := Call(ctx, "/rpc/BuildBuddyService/DeleteInvocation", &inpb.DeleteInvocationRequest{InvocationId: "inv-1"}, func(ctx context.Context) (any, error) {
			panic("boom")
		})
		require.NoError(t, err)
	})
	lines := logLines(t, buf)
	require.Len(t, lines, 1)
	requireFields(t, lines[0], map[string]string{"audit_invocation_id": "inv-1", "audit_code": "Internal"})
}

func TestCallSkipsUnauditedMethods(t *testing.T) {
	buf := captureLogs(t)
	rsp, err := Call(context.Background(), "/not/audited", nil, func(ctx context.Context) (any, error) {
		return "rsp", nil
	})
	require.NoError(t, err)
	require.Equal(t, "rsp", rsp)
	require.Empty(t, buf.String())
}

func TestUnauthenticatedLinesAreRateLimited(t *testing.T) {
	previous := unauthenticatedLines
	unauthenticatedLines = rate.NewLimiter(0, 1)
	t.Cleanup(func() { unauthenticatedLines = previous })
	buf := captureLogs(t)

	for range 3 {
		logCall(context.Background(), "/rpc/BuildBuddyService/Run", nil, nil, errors.New("boom"))
	}
	lines := logLines(t, buf)
	require.Len(t, lines, 1)
	requireFields(t, lines[0], map[string]string{"audit_code": "Unknown"})
	require.NotContains(t, lines[0], "audit_group_id")

	// Authenticated calls aren't limited.
	for range 3 {
		logCall(authedContext(&claims.Claims{GroupID: "GR1"}), "/rpc/BuildBuddyService/Run", nil, nil, nil)
	}
	require.Len(t, logLines(t, buf), 4)
}
