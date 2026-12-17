package sidecar

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel_request"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/sidecar"
)

const (
	cacheMethod = "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs"
	besMethod   = "/google.devtools.build.v1.PublishBuildEvent/PublishBuildToolEventStream"
)

func incomingContext(t *testing.T, invocationID string, kv ...string) context.Context {
	t.Helper()
	rmd, err := proto.Marshal(&repb.RequestMetadata{ToolInvocationId: invocationID})
	require.NoError(t, err)
	md := metadata.Pairs(append([]string{bazel_request.RequestMetadataKey, string(rmd)}, kv...)...)
	return metadata.NewIncomingContext(context.Background(), md)
}

func apiKeys(ctx context.Context) []string {
	md, _ := metadata.FromIncomingContext(ctx)
	return md.Get(authutil.APIKeyHeader)
}

func TestWithCredentials(t *testing.T) {
	svc := &sidecarService{credentials: make(map[string]invocationCredentials)}
	ctx := context.Background()
	_, err := svc.SetCredentials(ctx, &scpb.SetCredentialsRequest{InvocationId: "iid", CacheApiKey: "CACHE", BesApiKey: "BES"})
	require.NoError(t, err)
	_, err = svc.SetCredentials(ctx, &scpb.SetCredentialsRequest{InvocationId: "bes-only", BesApiKey: "BES"})
	require.NoError(t, err)

	require.Equal(t, []string{"CACHE"}, apiKeys(svc.withCredentials(incomingContext(t, "iid"), cacheMethod)))
	require.Equal(t, []string{"BES"}, apiKeys(svc.withCredentials(incomingContext(t, "iid"), besMethod)))
	require.Empty(t, apiKeys(svc.withCredentials(incomingContext(t, "bes-only"), cacheMethod)))
	require.Empty(t, apiKeys(svc.withCredentials(incomingContext(t, "other"), cacheMethod)))
	require.Empty(t, apiKeys(svc.withCredentials(incomingContext(t, ""), cacheMethod)))
	// An API key sent by Bazel takes precedence.
	require.Equal(t, []string{"BAZEL"}, apiKeys(svc.withCredentials(incomingContext(t, "iid", authutil.APIKeyHeader, "BAZEL"), cacheMethod)))

	svc.credentials["iid"] = invocationCredentials{cacheAPIKey: "CACHE", expires: time.Now().Add(-time.Second)}
	require.Empty(t, apiKeys(svc.withCredentials(incomingContext(t, "iid"), cacheMethod)))
}

func TestSetCredentials_Errors(t *testing.T) {
	svc := &sidecarService{credentials: make(map[string]invocationCredentials)}
	_, err := svc.SetCredentials(context.Background(), &scpb.SetCredentialsRequest{CacheApiKey: "CACHE"})
	require.True(t, status.IsInvalidArgumentError(err), "%v", err)

	// The sidecar doesn't accept credentials if it doesn't listen on a unix
	// socket.
	svc = &sidecarService{}
	_, err = svc.SetCredentials(context.Background(), &scpb.SetCredentialsRequest{InvocationId: "iid", CacheApiKey: "CACHE"})
	require.True(t, status.IsFailedPreconditionError(err), "%v", err)
}

func TestSameUserListener(t *testing.T) {
	// Keep the socket path short enough for macOS.
	dir, err := os.MkdirTemp("", "sidecar")
	require.NoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	lis, err := net.Listen("unix", filepath.Join(dir, "s.sock"))
	require.NoError(t, err)
	lis = sameUserListener{lis}
	t.Cleanup(func() { lis.Close() })

	client, err := net.Dial("unix", filepath.Join(dir, "s.sock"))
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	conn, err := lis.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	uid, err := peerUID(conn)
	require.NoError(t, err)
	require.Equal(t, os.Getuid(), uid)
}
