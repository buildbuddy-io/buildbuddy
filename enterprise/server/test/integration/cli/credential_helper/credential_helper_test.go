package credential_helper_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/cli/testutil/testcli"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/buildbuddy_enterprise"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testfs"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_client"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	akpb "github.com/buildbuddy-io/buildbuddy/proto/api_key"
	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	inpb "github.com/buildbuddy-io/buildbuddy/proto/invocation"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
)

func TestBuildWithCredentialHelper(t *testing.T) {
	// Without anonymous usage, the build's BES and remote cache uploads only
	// succeed if the sidecar uses the API key from the credential helper.
	app := buildbuddy_enterprise.Run(t, "--auth.enable_anonymous_usage=false")
	webClient := buildbuddy_enterprise.LoginAsDefaultSelfAuthUser(t, app)
	apiKeyRsp := &akpb.CreateApiKeyResponse{}
	err := webClient.RPC("CreateApiKey", &akpb.CreateApiKeyRequest{
		RequestContext: webClient.RequestContext,
		Capability:     []cappb.Capability{cappb.Capability_CACHE_WRITE},
	}, apiKeyRsp)
	require.NoError(t, err)

	ws := testcli.NewWorkspace(t)
	testfs.WriteAllFileContents(t, ws, map[string]string{
		"BUILD": `genrule(name = "gen", outs = ["out"], cmd = "echo hello > $@")`,
		"credential_helper.sh": fmt.Sprintf(`#!/bin/sh
cat > /dev/null
echo '{"headers":{"x-buildbuddy-api-key":["%s"]}}'
`, apiKeyRsp.GetApiKey().GetValue()),
	})
	testfs.MakeExecutable(t, ws, "credential_helper.sh")

	// Bazel connects to the sidecar with localhost as the authority, so use a
	// host that its credential helpers aren't asked about.
	target := fmt.Sprintf("grpc://127.0.0.1:%d", app.GRPCPort)
	iid := uuid.NewString()
	cmd := testcli.BazelCommand(t, ws,
		"build", ":gen",
		"--bes_backend="+target,
		"--remote_cache="+target,
		"--credential_helper=127.0.0.1=%workspace%/credential_helper.sh",
		"--bes_upload_mode=wait_for_upload_complete",
		"--invocation_id="+iid,
	)
	// bb must not pass this API key to Bazel, since the credential helper
	// covers all remote services.
	cmd.Env = append(os.Environ(), "BUILDBUDDY_API_KEY=invalid")
	out, err := testcli.CombinedOutput(cmd)
	require.NoError(t, err, "output: %s", out)

	invRsp := &inpb.GetInvocationResponse{}
	err = webClient.RPC("GetInvocation", &inpb.GetInvocationRequest{
		RequestContext: webClient.RequestContext,
		Lookup:         &inpb.InvocationLookup{InvocationId: iid},
	}, invRsp)
	require.NoError(t, err)
	require.Len(t, invRsp.GetInvocation(), 1)
	require.Equal(t, webClient.RequestContext.GetGroupId(), invRsp.GetInvocation()[0].GetAcl().GetGroupId())

	// The sidecar uploads the output to the remote cache in the background.
	conn, err := grpc_client.DialSimple(app.GRPCAddress())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	cas := repb.NewContentAddressableStorageClient(conn)
	ctx := metadata.AppendToOutgoingContext(context.Background(), "x-buildbuddy-api-key", apiKeyRsp.GetApiKey().GetValue())
	sum := sha256.Sum256([]byte("hello\n"))
	output := &repb.Digest{Hash: hex.EncodeToString(sum[:]), SizeBytes: 6}
	require.Eventually(t, func() bool {
		rsp, err := cas.FindMissingBlobs(ctx, &repb.FindMissingBlobsRequest{
			BlobDigests:    []*repb.Digest{output},
			DigestFunction: repb.DigestFunction_SHA256,
		})
		return err == nil && len(rsp.GetMissingBlobDigests()) == 0
	}, 30*time.Second, 100*time.Millisecond)
}
