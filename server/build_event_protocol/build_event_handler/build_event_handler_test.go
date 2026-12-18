package build_event_handler_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/backends/chunkstore"
	"github.com/buildbuddy-io/buildbuddy/server/backends/github"
	"github.com/buildbuddy-io/buildbuddy/server/build_event_protocol/build_event_handler"
	"github.com/buildbuddy-io/buildbuddy/server/eventlog"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/nullauth"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testolapdb"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testusage"
	"github.com/buildbuddy-io/buildbuddy/server/usage/sku"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/protofile"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/google/go-cmp/cmp"
	"github.com/google/uuid"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"

	bspb "github.com/buildbuddy-io/buildbuddy/proto/build_event_stream"
	bepb "github.com/buildbuddy-io/buildbuddy/proto/build_events"
	clpb "github.com/buildbuddy-io/buildbuddy/proto/command_line"
	elpb "github.com/buildbuddy-io/buildbuddy/proto/eventlog"
	inpb "github.com/buildbuddy-io/buildbuddy/proto/invocation"
	inspb "github.com/buildbuddy-io/buildbuddy/proto/invocation_status"
	pepb "github.com/buildbuddy-io/buildbuddy/proto/publish_build_event"
)

func streamRequest(anyEvent *anypb.Any, iid string, sequenceNumer int64) *pepb.PublishBuildToolEventStreamRequest {
	return &pepb.PublishBuildToolEventStreamRequest{
		OrderedBuildEvent: &pepb.OrderedBuildEvent{
			SequenceNumber: sequenceNumer,
			StreamId:       &bepb.StreamId{InvocationId: iid},
			Event: &bepb.BuildEvent{
				Event: &bepb.BuildEvent_BazelEvent{
					BazelEvent: anyEvent,
				},
			},
		},
	}
}

// Helper for building an OrderedBuildEvent sequence comprised of a BazelEvent
// stream.
type besSequence struct {
	t *testing.T
	n int64

	InvocationID string
}

func NewBESSequence(t *testing.T) *besSequence {
	iid, err := uuid.NewRandom()
	require.NoError(t, err)
	return &besSequence{
		t:            t,
		InvocationID: iid.String(),
	}
}

func (s *besSequence) NextRequest(event *bspb.BuildEvent) *pepb.PublishBuildToolEventStreamRequest {
	s.n++
	eventAny := &anypb.Any{}
	err := eventAny.MarshalFrom(event)
	require.NoError(s.t, err)
	return &pepb.PublishBuildToolEventStreamRequest{
		OrderedBuildEvent: &pepb.OrderedBuildEvent{
			StreamId:       &bepb.StreamId{InvocationId: s.InvocationID},
			SequenceNumber: s.n,
			Event: &bepb.BuildEvent{Event: &bepb.BuildEvent_BazelEvent{
				BazelEvent: eventAny,
			}},
		},
	}
}

type FakeGitHubStatusService struct {
	Clients                []*FakeGitHubStatusClient
	StatusReportingEnabled bool
}

func (s *FakeGitHubStatusService) GetStatusClient() interfaces.GitHubStatusClient {
	client := &FakeGitHubStatusClient{StatusReportingEnabled: s.StatusReportingEnabled}
	s.Clients = append(s.Clients, client)
	return client
}

func (s *FakeGitHubStatusService) GetCreatedClient(t *testing.T) *FakeGitHubStatusClient {
	require.Equal(t, 1, len(s.Clients))
	return s.Clients[0]
}

func (c *FakeGitHubStatusService) HasNoStatuses() bool {
	if len(c.Clients) == 0 {
		return true
	}
	for _, c := range c.Clients {
		if len(c.Statuses) > 0 {
			return false
		}
	}
	return true
}

type FakeGitHubStatusClient struct {
	AccessToken            string
	Statuses               []*FakeGitHubStatus
	StatusReportingEnabled bool
}

type FakeGitHubStatus struct {
	OwnerRepo  string
	CommitSHA  string
	RepoStatus *github.GithubStatusPayload
}

func (c *FakeGitHubStatusClient) CreateStatus(ctx context.Context, groupID, ownerRepo, commitSHA string, p *github.GithubStatusPayload) error {
	s := &FakeGitHubStatus{
		OwnerRepo:  ownerRepo,
		CommitSHA:  commitSHA,
		RepoStatus: p,
	}
	c.Statuses = append(c.Statuses, s)
	return nil
}

func (c *FakeGitHubStatusClient) IsStatusReportingEnabled(ctx context.Context, groupID, repoURL string) (bool, error) {
	return c.StatusReportingEnabled, nil
}

func (c *FakeGitHubStatusClient) ConsumeStatuses() []*FakeGitHubStatus {
	s := c.Statuses
	c.Statuses = nil
	return s
}

func progressEvent() *anypb.Any {
	progressAny := &anypb.Any{}
	progressAny.MarshalFrom(&bspb.BuildEvent{
		Payload: &bspb.BuildEvent_Progress{
			Progress: &bspb.Progress{
				Stderr: "stderr",
				Stdout: "stdout",
			},
		},
		Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_Progress{}},
	})
	return progressAny
}

func progressEventWithOutput(stdout, stderr string) *anypb.Any {
	progressAny := &anypb.Any{}
	progressAny.MarshalFrom(&bspb.BuildEvent{
		Payload: &bspb.BuildEvent_Progress{
			Progress: &bspb.Progress{
				Stderr: stderr,
				Stdout: stdout,
			},
		},
		Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_Progress{}},
	})
	return progressAny
}

func workspaceStatusEvent(key, value string) *anypb.Any {
	workspaceStatusAny := &anypb.Any{}
	workspaceStatusAny.MarshalFrom(&bspb.BuildEvent{
		Payload: &bspb.BuildEvent_WorkspaceStatus{
			WorkspaceStatus: &bspb.WorkspaceStatus{
				Item: []*bspb.WorkspaceStatus_Item{
					{Key: key, Value: value},
				},
			},
		},
		Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_WorkspaceStatus{}},
	})
	return workspaceStatusAny
}

func toType[T any](v any, t T) T {
	return v.(T)
}

func startedEvent(options string, children ...any) *anypb.Any {
	startedAny := &anypb.Any{}
	childIds := []*bspb.BuildEventId{}
	for _, c := range children {
		childIds = append(childIds, &bspb.BuildEventId{Id: toType(c, bspb.BuildEventId{}.Id)})
	}
	startedAny.MarshalFrom(&bspb.BuildEvent{
		Payload: &bspb.BuildEvent_Started{
			Started: &bspb.BuildStarted{
				OptionsDescription: options,
			},
		},
		Children: childIds,
		Id:       &bspb.BuildEventId{Id: &bspb.BuildEventId_Started{}},
	})
	return startedAny
}

func optionsParsedEvent(options string) *anypb.Any {
	optionsParsedAny := &anypb.Any{}
	optionsParsedAny.MarshalFrom(&bspb.BuildEvent{
		Payload: &bspb.BuildEvent_OptionsParsed{
			OptionsParsed: &bspb.OptionsParsed{
				CmdLine: strings.Split(options, " "),
			},
		},
		Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_OptionsParsed{}},
	})
	return optionsParsedAny
}

func buildMetadataEvent(metadata map[string]string) *anypb.Any {
	metadataAny := &anypb.Any{}
	metadataAny.MarshalFrom(&bspb.BuildEvent{
		Payload: &bspb.BuildEvent_BuildMetadata{
			BuildMetadata: &bspb.BuildMetadata{Metadata: metadata},
		},
		Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_BuildMetadata{}},
	})
	return metadataAny
}

func structuredCommandLineEvent(env map[string]string) *anypb.Any {
	options := []*clpb.Option{}
	for k, v := range env {
		options = append(options, &clpb.Option{
			CombinedForm: fmt.Sprintf("--client_env=%s=%s", k, v),
			OptionName:   "client_env",
			OptionValue:  fmt.Sprintf("%s=%s", k, v),
		})
	}
	commandLine := &clpb.CommandLine{
		CommandLineLabel: "original command line",
		Sections: []*clpb.CommandLineSection{
			{
				SectionLabel: "command options",
				SectionType: &clpb.CommandLineSection_OptionList{
					OptionList: &clpb.OptionList{Option: options},
				},
			},
		},
	}
	commandLineAny := &anypb.Any{}
	commandLineAny.MarshalFrom(&bspb.BuildEvent{
		Payload: &bspb.BuildEvent_StructuredCommandLine{
			StructuredCommandLine: commandLine,
		},
		Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_StructuredCommandLine{StructuredCommandLine: &bspb.BuildEventId_StructuredCommandLineId{CommandLineLabel: "original command line"}}},
	})
	return commandLineAny
}

func finishedEvent() *anypb.Any {
	finishedAny := &anypb.Any{}
	finishedAny.MarshalFrom(&bspb.BuildEvent{
		Payload: &bspb.BuildEvent_Finished{
			Finished: &bspb.BuildFinished{
				ExitCode: &bspb.BuildFinished_ExitCode{},
			},
		},
		Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_BuildFinished{}},
	})
	return finishedAny
}

func gitFetchCompletedEvent(totalBytes int64, duration time.Duration, retryCount int64) *anypb.Any {
	gitFetchAny := &anypb.Any{}
	gitFetchAny.MarshalFrom(&bspb.BuildEvent{
		Payload: &bspb.BuildEvent_GitFetchCompleted{
			GitFetchCompleted: &bspb.GitFetchCompleted{
				TotalBytes: totalBytes,
				Duration:   durationpb.New(duration),
				RetryCount: retryCount,
			},
		},
		Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_GitFetchCompleted{}},
	})
	return gitFetchAny
}

func assertAPIKeyRedacted(t *testing.T, invocation *inpb.Invocation, apiKey string) {
	txt, err := prototext.Marshal(invocation)
	require.NoError(t, err)
	assert.NotContains(t, string(txt), apiKey, "API key %q should not appear in invocation", apiKey)
	assert.NotContains(t, string(txt), "x-buildbuddy-api-key", "All remote headers should be redacted")
}

type failingInvocationDB struct {
	interfaces.InvocationDB
}

func (d *failingInvocationDB) CreateInvocation(ctx context.Context, in *tables.Invocation) (bool, error) {
	return false, status.InternalError("failed to create invocation")
}

func TestUnauthenticatedHandleEventWithStartedFirst(t *testing.T) {
	flags.Set(t, "auth.blackhole_anonymous_build_event_streams", false)

	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	require.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send unauthenticated started event without an api key
	request := streamRequest(startedEvent("--remote_upload_local_results"), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Look up the invocation and make sure it's public
	invocation, err := build_event_handler.LookupInvocation(te, ctx, testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_PUBLIC, invocation.ReadPermission)
	assert.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, invocation.GetInvocationStatus())
}

func TestAnonymousBuildBlackhole(t *testing.T) {
	flags.Set(t, "auth.blackhole_anonymous_build_event_streams", true)

	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(nullauth.NewNullAuthenticator(true /*anonymousUsageEnabled*/))
	testInvocationID := uuid.New().String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(t.Context(), testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	request := streamRequest(startedEvent("--remote_upload_local_results"), testInvocationID, 1)
	require.NoError(t, channel.HandleEvent(request))
	require.NoError(t, channel.HandleEvent(streamRequest(finishedEvent(), testInvocationID, 2)))
	require.NoError(t, channel.FinalizeInvocation(testInvocationID))

	rsp, err := te.GetBuildBuddyServer().GetInvocation(t.Context(), &inpb.GetInvocationRequest{
		Lookup: &inpb.InvocationLookup{InvocationId: testInvocationID},
	})
	require.NoError(t, err)
	require.Len(t, rsp.GetInvocation(), 1)
	inv := rsp.GetInvocation()[0]
	require.Equal(t, inspb.InvocationStatus_MISSING_API_KEY_INVOCATION_STATUS, inv.GetInvocationStatus())
	require.Empty(t, inv.GetEvent())
}

func TestAnonymousBuildBlackhole_AnonymousUsageDisabled(t *testing.T) {
	flags.Set(t, "auth.blackhole_anonymous_build_event_streams", true)

	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(nullauth.NewNullAuthenticator(false /*anonymousUsageEnabled*/))
	testInvocationID := uuid.New().String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(context.Background(), testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	request := streamRequest(startedEvent("--remote_upload_local_results"), testInvocationID, 1)
	err = channel.HandleEvent(request)
	require.True(t, status.IsPermissionDeniedError(err), "expected anonymous build to fail, got %v", err)
}

func TestAnonymousBuildBlackhole_InvalidAPIKeyStillFails(t *testing.T) {
	flags.Set(t, "auth.blackhole_anonymous_build_event_streams", true)

	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	auth.NullAuthenticator = nullauth.NewNullAuthenticator(true /*anonymousUsageEnabled*/)
	te.SetAuthenticator(auth)
	testInvocationID := uuid.New().String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(context.Background(), testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=INVALID'"), testInvocationID, 1)
	err = channel.HandleEvent(request)
	require.True(t, status.IsUnauthenticatedError(err), "expected invalid API key to fail, got %v", err)
}

func TestAnonymousBuildBlackhole_DoesNotOverwriteExistingInvocation(t *testing.T) {
	flags.Set(t, "auth.blackhole_anonymous_build_event_streams", true)

	te := testenv.GetTestEnv(t)
	testUsers := testauth.TestUsers("USER1", "GROUP1")
	testUsers["APIKEY1"] = testUsers["USER1"]
	auth := testauth.NewTestAuthenticator(t, testUsers)
	auth.NullAuthenticator = nullauth.NewNullAuthenticator(true /*anonymousUsageEnabled*/)
	te.SetAuthenticator(auth)
	testInvocationID := uuid.New().String()
	handler := build_event_handler.NewBuildEventHandler(te)

	authCtx := auth.AuthContextFromAPIKey(t.Context(), "APIKEY1")
	created, err := te.GetInvocationDB().CreateInvocation(authCtx, &tables.Invocation{
		InvocationID:     testInvocationID,
		InvocationStatus: int64(inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS),
	})
	require.NoError(t, err)
	require.True(t, created)

	anonymousChannel, err := handler.OpenChannel(t.Context(), testInvocationID)
	require.NoError(t, err)
	defer anonymousChannel.Close()
	require.NoError(t, anonymousChannel.HandleEvent(
		streamRequest(startedEvent("--remote_upload_local_results"), testInvocationID, 1)))

	inv, err := build_event_handler.LookupInvocation(te, authCtx, testInvocationID)
	require.NoError(t, err)
	require.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, inv.GetInvocationStatus())
	require.Equal(t, "USER1", inv.GetAcl().GetUserId().GetId())
	require.Equal(t, inpb.InvocationPermission_GROUP, inv.GetReadPermission())
	require.Equal(t, uint64(1), inv.GetAttempt())
}

func TestAnonymousBuildBlackhole_ReturnsInvocationWriteError(t *testing.T) {
	flags.Set(t, "auth.blackhole_anonymous_build_event_streams", true)

	te := testenv.GetTestEnv(t)
	te.SetAuthenticator(nullauth.NewNullAuthenticator(true /*anonymousUsageEnabled*/))
	te.SetInvocationDB(&failingInvocationDB{InvocationDB: te.GetInvocationDB()})
	testInvocationID := uuid.New().String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(t.Context(), testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	err = channel.HandleEvent(streamRequest(startedEvent("--remote_upload_local_results"), testInvocationID, 1))
	require.True(t, status.IsInternalError(err), "expected invocation write to fail, got %v", err)
}

func TestAuthenticatedHandleEventWithStartedFirst(t *testing.T) {
	te := testenv.GetTestEnv(t)
	testUsers := testauth.TestUsers("USER1", "GROUP1")
	// Map "APIKEY1" to User1.
	testUsers["APIKEY1"] = testUsers["USER1"]
	auth := testauth.NewTestAuthenticator(t, testUsers)
	te.SetAuthenticator(auth)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send authenticated started event with api key
	request := streamRequest(startedEvent("--remote_upload_local_results --remote_header='"+authutil.APIKeyHeader+"=APIKEY1' --remote_instance_name=foo --should_be_redacted=APIKEY1", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Look up the invocation and make sure it's only visible to group
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "APIKEY1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "USER1", invocation.GetAcl().GetUserId().GetId())
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)

	// Now write the workspace status event to ensure all events are written,
	// then make sure the API key is not visible in the returned invocation.
	request = streamRequest(workspaceStatusEvent("", ""), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "APIKEY1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "USER1", invocation.GetAcl().GetUserId().GetId())
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "", invocation.RepoUrl)

	assertAPIKeyRedacted(t, invocation, "APIKEY1")
}

func TestFinalizeInvocationPreservesPublicShare(t *testing.T) {
	te := testenv.GetTestEnv(t)
	testUsers := testauth.TestUsers("USER1", "GROUP1")
	testUsers["APIKEY1"] = testUsers["USER1"]
	auth := testauth.NewTestAuthenticator(t, testUsers)
	te.SetAuthenticator(auth)
	te.GetDBHandle().NewQuery(context.Background(), "create_group").Create(&tables.Group{
		GroupID:        "GROUP1",
		SharingEnabled: true,
	})
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	require.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=APIKEY1'"), testInvocationID, 1)
	err = channel.HandleEvent(request)
	require.NoError(t, err)

	authCtx := auth.AuthContextFromAPIKey(ctx, "APIKEY1")
	invocation, err := build_event_handler.LookupInvocation(te, authCtx, testInvocationID)
	require.NoError(t, err)

	invocation.Acl.OthersPermissions.Read = true
	user, err := auth.AuthenticatedUser(authCtx)
	require.NoError(t, err)
	err = te.GetInvocationDB().UpdateInvocationACL(authCtx, &user, testInvocationID, invocation.Acl)
	require.NoError(t, err)

	err = channel.FinalizeInvocation(testInvocationID)
	require.NoError(t, err)

	invocation, err = build_event_handler.LookupInvocation(te, ctx, testInvocationID)
	require.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_PUBLIC, invocation.ReadPermission)
}

func TestWriteBuildMetadataPreservesPublicShare(t *testing.T) {
	te := testenv.GetTestEnv(t)
	testUsers := testauth.TestUsers("USER1", "GROUP1")
	testUsers["APIKEY1"] = testUsers["USER1"]
	auth := testauth.NewTestAuthenticator(t, testUsers)
	te.SetAuthenticator(auth)
	te.GetDBHandle().NewQuery(context.Background(), "create_group").Create(&tables.Group{
		GroupID:        "GROUP1",
		SharingEnabled: true,
	})
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	require.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	request := streamRequest(
		startedEvent(
			"--remote_header='"+authutil.APIKeyHeader+"=APIKEY1'",
			&bspb.BuildEventId_BuildMetadata{},
			&bspb.BuildEventId_WorkspaceStatus{},
		),
		testInvocationID,
		1,
	)
	err = channel.HandleEvent(request)
	require.NoError(t, err)

	authCtx := auth.AuthContextFromAPIKey(ctx, "APIKEY1")
	invocation, err := build_event_handler.LookupInvocation(te, authCtx, testInvocationID)
	require.NoError(t, err)
	invocation.Acl.OthersPermissions.Read = true
	user, err := auth.AuthenticatedUser(authCtx)
	require.NoError(t, err)
	err = te.GetInvocationDB().UpdateInvocationACL(authCtx, &user, testInvocationID, invocation.Acl)
	require.NoError(t, err)

	request = streamRequest(buildMetadataEvent(map[string]string{"ROLE": "CI"}), testInvocationID, 2)
	err = channel.HandleEvent(request)
	require.NoError(t, err)
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "abc123"), testInvocationID, 3)
	err = channel.HandleEvent(request)
	require.NoError(t, err)

	invocation, err = build_event_handler.LookupInvocation(te, authCtx, testInvocationID)
	require.NoError(t, err)
	assert.Equal(t, "abc123", invocation.CommitSha)

	invocation, err = build_event_handler.LookupInvocation(te, ctx, testInvocationID)
	require.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_PUBLIC, invocation.ReadPermission)
}

func TestAuthenticatedHandleEventWithOptionlessStartedEvent(t *testing.T) {
	te := testenv.GetTestEnv(t)
	testUsers := testauth.TestUsers("USER1", "GROUP1")
	// Map "APIKEY1" to User1.
	testUsers["APIKEY1"] = testUsers["USER1"]
	auth := testauth.NewTestAuthenticator(t, testUsers)
	te.SetAuthenticator(auth)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	request := streamRequest(startedEvent("", &bspb.BuildEventId_WorkspaceStatus{}, &bspb.BuildEventId_OptionsParsed{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	request = streamRequest(optionsParsedEvent("--remote_upload_local_results --remote_header='"+authutil.APIKeyHeader+"=APIKEY1' --remote_instance_name=foo --should_be_redacted=APIKEY1"), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Look up the invocation and make sure it's only visible to group
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "APIKEY1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "USER1", invocation.GetAcl().GetUserId().GetId())
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)

	// Now write the workspace status event to ensure all events are written,
	// then make sure the API key is not visible in the returned invocation.
	request = streamRequest(workspaceStatusEvent("", ""), testInvocationID, 3)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "APIKEY1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "", invocation.RepoUrl)

	assertAPIKeyRedacted(t, invocation, "APIKEY1")
}

func TestAuthenticatedHandleEventWithRedactedStartedEvent(t *testing.T) {
	te := testenv.GetTestEnv(t)
	testUsers := testauth.TestUsers("USER1", "GROUP1")
	// Map "APIKEY1" to User1.
	testUsers["APIKEY1"] = testUsers["USER1"]
	auth := testauth.NewTestAuthenticator(t, testUsers)
	te.SetAuthenticator(auth)
	ctx := testauth.WithAuthenticatedUserInfo(context.Background(), testUsers["USER1"])
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	request := streamRequest(startedEvent("", &bspb.BuildEventId_WorkspaceStatus{}, &bspb.BuildEventId_OptionsParsed{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	request = streamRequest(optionsParsedEvent("--remote_upload_local_results --remote_header='"+authutil.APIKeyHeader+"=' --remote_instance_name=foo"), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Look up the invocation and make sure it's only visible to group
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "APIKEY1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "USER1", invocation.GetAcl().GetUserId().GetId())
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)

	// Now write the workspace status event to ensure all events are written,
	// then make sure the API key is not visible in the returned invocation.
	request = streamRequest(workspaceStatusEvent("", ""), testInvocationID, 3)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "APIKEY1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "", invocation.RepoUrl)

	assertAPIKeyRedacted(t, invocation, "APIKEY1")
}

func TestAuthenticatedHandleEventWithProgressFirst(t *testing.T) {
	te := testenv.GetTestEnv(t)
	testUsers := testauth.TestUsers("USER1", "GROUP1")
	// Map "APIKEY1" to User1.
	testUsers["APIKEY1"] = testUsers["USER1"]
	auth := testauth.NewTestAuthenticator(t, testUsers)
	te.SetAuthenticator(auth)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send progress event
	request := streamRequest(progressEvent(), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation isn't written yet
	_, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "APIKEY1"), testInvocationID)
	assert.Error(t, err)

	// Send started event with api key
	request = streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=APIKEY1' --should_be_redacted=APIKEY1", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Look up the invocation and make sure it's only visible to group
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "APIKEY1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "USER1", invocation.GetAcl().GetUserId().GetId())
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)

	// Now write the workspace status event to ensure all events are written,
	// then make sure the API key is not visible in the returned invocation.
	request = streamRequest(workspaceStatusEvent("", ""), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "APIKEY1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "USER1", invocation.GetAcl().GetUserId().GetId())
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "", invocation.RepoUrl)

	assertAPIKeyRedacted(t, invocation, "APIKEY1")
}

func TestUnAuthenticatedHandleEventWithProgressFirst(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send progress event
	request := streamRequest(progressEvent(), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation isn't written yet
	_, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.Error(t, err)

	// Send started event with no api key
	request = streamRequest(startedEvent("--remote_upload_local_results"), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Look up the invocation and make sure it's publicly visible
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_PUBLIC, invocation.ReadPermission)
}

func TestHandleEventOver100ProgressEventsBeforeStarted(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send 104 progress events
	for i := 1; i < 105; i++ {
		request := streamRequest(progressEvent(), testInvocationID, int64(i))
		err := channel.HandleEvent(request)
		assert.NoError(t, err)
	}

	// Make sure invocation isn't written
	_, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.Error(t, err)

	// Send started event with api key
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'"), testInvocationID, 105)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation is only readable by group
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
}

func TestHandleEventWithWorkspaceStatusBeforeStarted(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send progress event
	request := streamRequest(progressEvent(), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send workspace status event with commit sha (which causes a flush)
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "abc123"), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make invocation sure isn't written yet
	_, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.Error(t, err)

	// Send started event with api key
	request = streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 3)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send finished event
	request = streamRequest(finishedEvent(), testInvocationID, 4)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation is only readable by group and has commit sha
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, invocation.InvocationStatus)

	// Finalize the invocation
	err = channel.FinalizeInvocation(testInvocationID)
	assert.NoError(t, err)

	// Make sure it gets finalized properly
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_COMPLETE_INVOCATION_STATUS, invocation.InvocationStatus)
}

func TestHandleEventWithEnvAndMetadataRedaction(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)

	testInvocationID := testUUID.String()
	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send unauthenticated started event without an api key
	request := streamRequest(startedEvent(
		"--remote_upload_local_results "+
			"--build_metadata='ALLOW_ENV=FOO_ALLOWED' "+
			"--build_metadata='REPO_URL=https://username:githubToken@github.com/acme-inc/acme'",
		&bspb.BuildEventId_StructuredCommandLine{StructuredCommandLine: &bspb.BuildEventId_StructuredCommandLineId{CommandLineLabel: "original command line"}},
		&bspb.BuildEventId_BuildMetadata{},
		&bspb.BuildEventId_WorkspaceStatus{},
	), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send env and metadata with info that should be redacted
	request = streamRequest(structuredCommandLineEvent(map[string]string{
		"FOO_ALLOWED": "public_env_value",
		"FOO_SECRET":  "secret_env_value",
	}), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	request = streamRequest(buildMetadataEvent(map[string]string{
		// Note: ALLOW_ENV is also present in the build metadata event (not just the
		// started event). The build metadata event may come after the structured
		// command line event, which contains the env vars, but we should still
		// redact properly in this case.
		"ALLOW_ENV": "FOO_ALLOWED",
		"REPO_URL":  "https://username:githubToken@github.com/acme-inc/acme",
	}), testInvocationID, 3)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send workspace status so events get flushed. Include a secret here as well.
	request = streamRequest(workspaceStatusEvent(
		"REPO_URL", "https://username:githubToken@github.com/acme-inc/acme",
	), testInvocationID, 4)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Look up the invocation and make sure we redacted correctly
	invocation, err := build_event_handler.LookupInvocation(te, ctx, testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "https://github.com/acme-inc/acme", invocation.RepoUrl)
	txt, err := prototext.Marshal(invocation)
	require.NoError(t, err)
	assert.NotContains(t, string(txt), "secret_env_value", "Env secrets should not appear in invocation")
	assert.NotContains(t, string(txt), "githubToken", "URL secrets should not appear in invocation")
	assert.Contains(t, string(txt), "--client_env=FOO_ALLOWED=public_env_value", "Values of allowed env vars should not be redacted")
	assert.Contains(t, string(txt), "--client_env=FOO_SECRET=<REDACTED>", "Values of non-allowed env vars should be redacted")
}

func TestHandleEventRedactsMultilineEnvVar(t *testing.T) {
	te := testenv.GetTestEnv(t)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	request := streamRequest(startedEvent("", &bspb.BuildEventId_OptionsParsed{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	const multiLineValue = `this value has spaces
and multiple
lines,
oddly.
it even has a
-----BEGIN OPENSSH PRIVATE KEY-----
PRIVATEKEYDATA
-----END OPENSSH PRIVATE KEY-----`
	flagValue := "--action_env=MULTILINE_VAR=" + multiLineValue
	optionsParsed := &bspb.OptionsParsed{
		CmdLine: []string{
			"bazel",
			"build",
			flagValue,
		},
		ExplicitCmdLine: []string{
			"bazel",
			"build",
			flagValue,
		},
	}
	optionsParsedAny := &anypb.Any{}
	err = optionsParsedAny.MarshalFrom(&bspb.BuildEvent{
		Payload: &bspb.BuildEvent_OptionsParsed{OptionsParsed: optionsParsed},
		Id:      &bspb.BuildEventId{Id: &bspb.BuildEventId_OptionsParsed{}},
	})
	require.NoError(t, err)

	request = &pepb.PublishBuildToolEventStreamRequest{
		OrderedBuildEvent: &pepb.OrderedBuildEvent{
			StreamId:       &bepb.StreamId{InvocationId: testInvocationID},
			SequenceNumber: 2,
			Event: &bepb.BuildEvent{
				Event: &bepb.BuildEvent_BazelEvent{BazelEvent: optionsParsedAny},
			},
		},
	}
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	err = channel.FinalizeInvocation(testInvocationID)
	assert.NoError(t, err)

	invocation, err := build_event_handler.LookupInvocation(te, ctx, testInvocationID)
	assert.NoError(t, err)

	const expected = "--action_env=MULTILINE_VAR=<REDACTED>"
	var actual *bspb.OptionsParsed
	for _, event := range invocation.Event {
		if optionsParsed := event.GetBuildEvent().GetOptionsParsed(); optionsParsed != nil {
			actual = optionsParsed
			break
		}
	}
	require.NotNil(t, actual, "expected an OptionsParsed event in invocation")

	require.Len(t, actual.CmdLine, 3)
	require.Len(t, actual.ExplicitCmdLine, 3)

	expectedOptions := &bspb.OptionsParsed{
		CmdLine: []string{"bazel", "build", expected},
		ExplicitCmdLine: []string{
			"bazel",
			"build",
			expected,
		},
	}
	require.Empty(t, cmp.Diff(expectedOptions, actual, protocmp.Transform()))

	txt, err := prototext.Marshal(invocation)
	require.NoError(t, err)
	assert.NotContains(t, string(txt), "OPENSSH PRIVATE KEY")
	assert.Contains(t, string(txt), expected)
}

func TestHandleEventWithUsageTracking(t *testing.T) {
	te := testenv.GetTestEnv(t)
	ut := testusage.NewTracker()
	te.SetUsageTracker(ut)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send started event with api key
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1' --should_be_redacted=USER1"), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	assert.ElementsMatch(t, []testusage.Total{
		{
			GroupID: "GROUP1",
			Labels:  tables.UsageLabels{},
			Counts: tables.UsageCounts{
				Invocations: 1,
			},
		},
	}, ut.Totals())
	assert.ElementsMatch(t, []testusage.OLAPTotal{
		{
			GroupID: "GROUP1",
			Labels:  sku.Labels{},
			Counts: map[sku.SKU]int64{
				sku.BuildEventsBESCount: 1,
			},
		},
	}, ut.OLAPTotals())

	// Send another started event for good measure; we should still only count 1
	// invocation since it's the same stream.
	request = streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1' --should_be_redacted=USER1"), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Totals should remain the same (1 invocation total)
	assert.ElementsMatch(t, []testusage.Total{
		{
			GroupID: "GROUP1",
			Labels:  tables.UsageLabels{},
			Counts: tables.UsageCounts{
				Invocations: 1,
			},
		},
	}, ut.Totals())
	assert.ElementsMatch(t, []testusage.OLAPTotal{
		{
			GroupID: "GROUP1",
			Labels:  sku.Labels{},
			Counts: map[sku.SKU]int64{
				sku.BuildEventsBESCount: 1,
			},
		},
	}, ut.OLAPTotals())
}

func TestFinishedFinalizeWithCanceledContext(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx, cancel := context.WithCancel(context.Background())
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send started event with api key
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send workspace status event with commit sha (which causes a flush)
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "abc123"), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send finished event
	request = streamRequest(finishedEvent(), testInvocationID, 3)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation is only readable by group and has commit sha
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, invocation.InvocationStatus)

	// Cancel the context
	cancel()

	// Finalize the invocation
	err = channel.FinalizeInvocation(testInvocationID)
	assert.NoError(t, err)

	// Make sure it gets finalized properly
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(context.Background(), "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_COMPLETE_INVOCATION_STATUS, invocation.InvocationStatus)
}

func TestFinishedFinalize(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx, cancel := context.WithCancel(context.Background())
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send started event with api key
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send workspace status event with commit sha (which causes a flush)
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "abc123"), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send finished event
	request = streamRequest(finishedEvent(), testInvocationID, 3)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation is only readable by group and has commit sha
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, invocation.InvocationStatus)

	// Finalize the invocation
	err = channel.FinalizeInvocation(testInvocationID)
	assert.NoError(t, err)
	cancel()

	// Make sure it gets finalized properly
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(context.Background(), "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_COMPLETE_INVOCATION_STATUS, invocation.InvocationStatus)
}

func TestGitFetchStatsFlushedToOLAPDB(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	olapDB := testolapdb.NewHandle()
	te.SetOLAPDBHandle(olapDB)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	require.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send a started event announcing a workspace status event.
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	require.NoError(t, err)

	// Send the workspace status event to complete the metadata.
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "abc123"), testInvocationID, 2)
	err = channel.HandleEvent(request)
	require.NoError(t, err)

	// Send a GitFetchCompleted event reporting git fetch stats, as published
	// by the remote runner after setting up the git repo.
	request = streamRequest(gitFetchCompletedEvent(9_000_000, 3*time.Second, 2), testInvocationID, 3)
	err = channel.HandleEvent(request)
	require.NoError(t, err)

	// Complete and finalize the invocation, which triggers the flush to the
	// OLAP DB.
	request = streamRequest(finishedEvent(), testInvocationID, 4)
	err = channel.HandleEvent(request)
	require.NoError(t, err)
	err = channel.FinalizeInvocation(testInvocationID)
	require.NoError(t, err)

	// The stats recorder flushes asynchronously; wait for the invocation to
	// show up in the OLAP DB and expect the git fetch stats to be set on it.
	var inv *tables.Invocation
	require.Eventually(t, func() bool {
		inv = olapDB.GetFlushedInvocation(testInvocationID)
		return inv != nil
	}, 30*time.Second, 50*time.Millisecond)
	assert.Equal(t, int64(9_000_000), inv.GitFetchTotalBytes)
	assert.Equal(t, (3 * time.Second).Microseconds(), inv.GitFetchDurationUsec)
	assert.Equal(t, int64(2), inv.GitFetchRetryCount)
}

func TestUnfinishedFinalizeWithCanceledContext(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx, cancel := context.WithCancel(context.Background())
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send started event with api key
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send workspace status event with commit sha (which causes a flush)
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "abc123"), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation is only readable by group and has commit sha
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, invocation.InvocationStatus)

	// Cancel the context
	cancel()

	// Finalize the invocation
	err = channel.FinalizeInvocation(testInvocationID)
	assert.NoError(t, err)

	// Make sure it gets finalized properly
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(context.Background(), "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_DISCONNECTED_INVOCATION_STATUS, invocation.InvocationStatus)
}

// failingBlobstore wraps a Blobstore and fails all blob writes when
// failWrites is set.
type failingBlobstore struct {
	interfaces.Blobstore
	failWrites atomic.Bool
}

func (b *failingBlobstore) WriteBlob(ctx context.Context, blobName string, data []byte) (int, error) {
	if b.failWrites.Load() {
		return 0, fmt.Errorf("blobstore write failed")
	}
	return b.Blobstore.WriteBlob(ctx, blobName, data)
}

func TestUnfinishedFinalizeWithBlobstoreWriteFailure(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	bs := &failingBlobstore{Blobstore: te.GetBlobstore()}
	te.SetBlobstore(bs)
	ctx := t.Context()
	testUUID, err := uuid.NewRandom()
	require.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send started event with api key. The event is buffered in the
	// invocation event stream and not yet flushed to blobstore.
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make blobstore writes fail, then finalize the invocation without a
	// finished event, as happens when the client disconnects. Flushing the
	// buffered events fails, but there is no connected client left to receive
	// an error and retry, so finalization should proceed anyway.
	bs.failWrites.Store(true)
	err = channel.FinalizeInvocation(testInvocationID)
	require.NoError(t, err)

	// Make sure the invocation was marked disconnected in the DB so that
	// bazel may retry it.
	authCtx := auth.AuthContextFromAPIKey(t.Context(), "USER1")
	ti, err := te.GetInvocationDB().LookupInvocation(authCtx, testInvocationID)
	require.NoError(t, err)
	assert.Equal(t, int64(inspb.InvocationStatus_DISCONNECTED_INVOCATION_STATUS), ti.InvocationStatus)
}

func TestFinishedFinalizeWithBlobstoreWriteFailure(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	bs := &failingBlobstore{Blobstore: te.GetBlobstore()}
	te.SetBlobstore(bs)
	ctx := t.Context()
	testUUID, err := uuid.NewRandom()
	require.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send started event with api key. The event is buffered in the
	// invocation event stream and not yet flushed to blobstore.
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send finished event, so that the invocation finalizes as complete
	// rather than disconnected.
	request = streamRequest(finishedEvent(), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make blobstore writes fail, then finalize the invocation. The client is
	// still connected, so the error from flushing the buffered events should
	// be returned, which lets the client retry sending the events.
	bs.failWrites.Store(true)
	err = channel.FinalizeInvocation(testInvocationID)
	require.Error(t, err)

	// Make sure the invocation was not finalized in the DB.
	authCtx := auth.AuthContextFromAPIKey(t.Context(), "USER1")
	ti, err := te.GetInvocationDB().LookupInvocation(authCtx, testInvocationID)
	require.NoError(t, err)
	assert.Equal(t, int64(inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS), ti.InvocationStatus)
}

func TestUnfinishedFinalize(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx, cancel := context.WithCancel(context.Background())
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send started event with api key
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send workspace status event with commit sha (which causes a flush)
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "abc123"), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation is only readable by group and has commit sha
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, invocation.InvocationStatus)

	// Finalize the invocation
	err = channel.FinalizeInvocation(testInvocationID)
	assert.NoError(t, err)
	cancel()

	// Make sure it gets finalized properly
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(context.Background(), "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_DISCONNECTED_INVOCATION_STATUS, invocation.InvocationStatus)
}

func TestPeriodicInvocationRowUpdateWhileStreaming(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	clock := clockwork.NewFakeClock()
	te.SetClock(clock)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	require.NoError(t, err)
	testInvocationID := testUUID.String()

	// Make DB writes stamp a fixed time so that we can tell when the
	// invocation row gets written.
	t0 := time.Unix(1000, 0)
	te.GetInvocationDB().SetNowFunc(func() time.Time { return t0 })

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send started event with api key, which creates the invocation row.
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	require.NoError(t, err)

	authCtx := auth.AuthContextFromAPIKey(context.Background(), "USER1")
	ti, err := te.GetInvocationDB().LookupInvocation(authCtx, testInvocationID)
	require.NoError(t, err)
	require.Equal(t, t0.UnixMicro(), ti.UpdatedAtUsec)

	// Advance the DB clock. An event that arrives before the periodic update
	// period has elapsed should not update the invocation row.
	t1 := time.Unix(2000, 0)
	te.GetInvocationDB().SetNowFunc(func() time.Time { return t1 })
	request = streamRequest(progressEventWithOutput("hello", ""), testInvocationID, 2)
	err = channel.HandleEvent(request)
	require.NoError(t, err)

	ti, err = te.GetInvocationDB().LookupInvocation(authCtx, testInvocationID)
	require.NoError(t, err)
	assert.Equal(t, t0.UnixMicro(), ti.UpdatedAtUsec)

	// Advance the stream's clock past half the reconnect window. The next
	// event should update the invocation row, keeping the invocation
	// retryable in case it gets disconnected later.
	clock.Advance(te.GetInvocationDB().GetInvocationReconnectWindow()/2 + time.Second)
	request = streamRequest(progressEventWithOutput("world", ""), testInvocationID, 3)
	err = channel.HandleEvent(request)
	require.NoError(t, err)

	ti, err = te.GetInvocationDB().LookupInvocation(authCtx, testInvocationID)
	require.NoError(t, err)
	assert.Equal(t, t1.UnixMicro(), ti.UpdatedAtUsec)
}

// fakeExecutionCollector records the invocation IDs passed to
// RefreshExecutions.
type fakeExecutionCollector struct {
	interfaces.ExecutionCollector
	refreshes chan string
}

func (c *fakeExecutionCollector) RefreshExecutions(ctx context.Context, iid string) error {
	c.refreshes <- iid
	return nil
}

func TestRefreshBufferedExecutionsWhileStreaming(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	clock := clockwork.NewFakeClock()
	te.SetClock(clock)
	collector := &fakeExecutionCollector{refreshes: make(chan string, 10)}
	te.SetExecutionCollector(collector)
	testUUID, err := uuid.NewRandom()
	require.NoError(t, err)
	testInvocationID := testUUID.String()

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(t.Context(), testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	require.NoError(t, err)

	refreshedIID := <-collector.refreshes
	require.Equal(t, testInvocationID, refreshedIID)

	clock.Advance(15 * time.Minute)
	refreshedIID = <-collector.refreshes
	require.Equal(t, testInvocationID, refreshedIID)

	err = channel.FinalizeInvocation(testInvocationID)
	require.NoError(t, err)

	clock.Advance(15 * time.Minute)
	require.Empty(t, collector.refreshes)
}

func TestRetryOnComplete(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()
	chunkSize := 128
	flags.Set(t, "storage.chunk_file_size_bytes", chunkSize)

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send started event with api key
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Write some stuff to disk so we can verify it gets removed on retry
	request = streamRequest(progressEventWithOutput(strings.Repeat("a", chunkSize/2+1), ""), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send workspace status event with commit sha (which causes a flush)
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "abc123"), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send finished event
	request = streamRequest(finishedEvent(), testInvocationID, 3)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation is only readable by group and has commit sha
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, invocation.InvocationStatus)

	// Finalize the invocation
	err = channel.FinalizeInvocation(testInvocationID)
	assert.NoError(t, err)

	// Make sure it gets finalized properly
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_COMPLETE_INVOCATION_STATUS, invocation.InvocationStatus)

	exists, err := te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 1), 0))
	assert.NoError(t, err)
	assert.True(t, exists)
	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 1))
	assert.NoError(t, err)
	assert.True(t, exists)

	// Attempt to start a new invocation with the same id
	channel, err = handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()
	request = streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'"), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure old files were not deleted
	exists, err = te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 1), 0))
	assert.NoError(t, err)
	assert.True(t, exists)
	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 1))
	assert.NoError(t, err)
	assert.True(t, exists)

}

func TestAppendOnlyOutput(t *testing.T) {
	for _, tc := range []struct {
		name     string
		metadata map[string]string
		want     string
	}{
		{
			name: "default window lets lines be redrawn",
			want: "c\nb",
		},
		{
			name:     "append-only output finalizes each line when it ends",
			metadata: map[string]string{"APPEND_ONLY_OUTPUT": "true"},
			want:     "a\nb\nc\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			te := testenv.GetTestEnv(t)
			auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
			te.SetAuthenticator(auth)
			ctx := t.Context()
			testUUID, err := uuid.NewRandom()
			require.NoError(t, err)
			testInvocationID := testUUID.String()

			handler := build_event_handler.NewBuildEventHandler(te)
			channel, err := handler.OpenChannel(ctx, testInvocationID)
			require.NoError(t, err)
			defer channel.Close()

			events := []*anypb.Any{
				// Like the ci_runner, declare the BuildMetadata event so that
				// it arrives before the log writer is created.
				startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_BuildMetadata{}),
				buildMetadataEvent(tc.metadata),
				progressEventWithOutput("a\nb\n", ""),
				// Move the cursor up two lines and rewrite the first line,
				// if it is still on the screen.
				progressEventWithOutput("\x1b[2A\rc\n", ""),
				finishedEvent(),
			}
			for i, event := range events {
				err := channel.HandleEvent(streamRequest(event, testInvocationID, int64(i+1)))
				require.NoError(t, err)
			}
			err = channel.FinalizeInvocation(testInvocationID)
			require.NoError(t, err)

			rsp, err := eventlog.GetEventLogChunk(auth.AuthContextFromAPIKey(ctx, "USER1"), te, &elpb.GetEventLogChunkRequest{
				InvocationId: testInvocationID,
				ChunkId:      chunkstore.ChunkIndexAsStringId(0),
				MinLines:     100,
			})
			require.NoError(t, err)
			require.Equal(t, tc.want, string(rsp.GetBuffer()))
		})
	}
}

func TestRetryOnDisconnect(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()
	chunkSize := 128
	flags.Set(t, "storage.chunk_file_size_bytes", chunkSize)

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send started event with api key
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Write some stuff to disk so we can verify it gets removed on retry
	request = streamRequest(progressEventWithOutput(strings.Repeat("a", chunkSize/2+1), ""), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send workspace status event with commit sha (which causes a flush)
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "abc123"), testInvocationID, 3)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation is only readable by group and has commit sha
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, invocation.InvocationStatus)

	// Finalize the invocation
	err = channel.FinalizeInvocation(testInvocationID)
	assert.NoError(t, err)

	// Make sure it gets finalized properly
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_DISCONNECTED_INVOCATION_STATUS, invocation.InvocationStatus)

	exists, err := te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 1), 0))
	assert.NoError(t, err)
	assert.True(t, exists)
	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 1))
	assert.NoError(t, err)
	assert.True(t, exists)

	// Attempt to start a new invocation with the same id
	channel, err = handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()
	request = streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure the old protofile was not removed
	exists, err = te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 1), 0))
	assert.NoError(t, err)
	assert.True(t, exists)

	// Make sure old event log was not deleted
	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 1))
	assert.NoError(t, err)
	assert.True(t, exists)

	// Send workspace status event with commit sha (which causes a flush)
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "def456"), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send finished event
	request = streamRequest(finishedEvent(), testInvocationID, 3)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation is only readable by group and has commit sha
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "def456", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, invocation.InvocationStatus)

	// Finalize the invocation
	err = channel.FinalizeInvocation(testInvocationID)
	assert.NoError(t, err)

	// Make sure it gets finalized properly
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "def456", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_COMPLETE_INVOCATION_STATUS, invocation.InvocationStatus)

	// Make sure the new protofile exists
	exists, err = te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 2), 0))
	assert.NoError(t, err)
	assert.True(t, exists)

	// Make sure the new event log exists
	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 2))
	assert.NoError(t, err)
	assert.True(t, exists)
}

func TestRetryTwiceOnDisconnect(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()
	chunkSize := 128
	flags.Set(t, "storage.chunk_file_size_bytes", chunkSize)

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Send started event with api key
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Write some stuff to disk so we can verify it doesn't get removed on retry
	request = streamRequest(progressEventWithOutput(strings.Repeat("a", chunkSize/2+1), ""), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send workspace status event with commit sha (which causes a flush)
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "abc123"), testInvocationID, 3)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation is only readable by group and has commit sha
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, invocation.InvocationStatus)

	// Finalize the invocation
	err = channel.FinalizeInvocation(testInvocationID)
	assert.NoError(t, err)

	// Make sure it gets finalized properly
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_DISCONNECTED_INVOCATION_STATUS, invocation.InvocationStatus)

	exists, err := te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 1), 0))
	assert.NoError(t, err)
	assert.True(t, exists)
	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 1))
	assert.NoError(t, err)
	assert.True(t, exists)

	// Attempt to start a new invocation with the same id
	channel, err = handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()
	request = streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Write some stuff to disk so we can verify it doesn't get removed on retry
	request = streamRequest(progressEventWithOutput(strings.Repeat("b", chunkSize/2+1), ""), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure the old protofile was not removed
	exists, err = te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 1), 0))
	assert.NoError(t, err)
	assert.True(t, exists)

	// Make sure old event log was not deleted
	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 1))
	assert.NoError(t, err)
	assert.True(t, exists)

	// Send workspace status event with commit sha (which causes a flush)
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "def456"), testInvocationID, 3)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation is only readable by group and has commit sha
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "def456", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, invocation.InvocationStatus)

	// Finalize the invocation
	err = channel.FinalizeInvocation(testInvocationID)
	assert.NoError(t, err)

	// Make sure it gets finalized properly
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "def456", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_DISCONNECTED_INVOCATION_STATUS, invocation.InvocationStatus)

	exists, err = te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 2), 0))
	assert.NoError(t, err)
	assert.True(t, exists)
	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 2))
	assert.NoError(t, err)
	assert.True(t, exists)

	// Attempt to start a new invocation with the same id
	channel, err = handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()
	request = streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Write some stuff to disk so we can verify it doesn't get removed on retry
	request = streamRequest(progressEventWithOutput(strings.Repeat("c", chunkSize/2+1), ""), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure the old protofile was not removed
	exists, err = te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 2), 0))
	assert.NoError(t, err)
	assert.True(t, exists)

	// Make sure old event log was not deleted
	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 2))
	assert.NoError(t, err)
	assert.True(t, exists)

	// Send workspace status event with commit sha (which causes a flush)
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "000789"), testInvocationID, 3)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send finished event
	request = streamRequest(finishedEvent(), testInvocationID, 3)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation is only readable by group and has commit sha
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "000789", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, invocation.InvocationStatus)

	// Finalize the invocation
	err = channel.FinalizeInvocation(testInvocationID)
	assert.NoError(t, err)

	// Make sure it gets finalized properly
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "000789", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_COMPLETE_INVOCATION_STATUS, invocation.InvocationStatus)

	// Make sure all protofiles exist
	exists, err = te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 1), 0))
	assert.NoError(t, err)
	assert.True(t, exists)

	exists, err = te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 2), 0))
	assert.NoError(t, err)
	assert.True(t, exists)

	exists, err = te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 3), 0))
	assert.NoError(t, err)
	assert.True(t, exists)

	// Make sure all event logs exist
	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 1))
	assert.NoError(t, err)
	assert.True(t, exists)

	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 2))
	assert.NoError(t, err)
	assert.True(t, exists)

	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 3))
	assert.NoError(t, err)
	assert.True(t, exists)
}

func TestRetryOnOldDisconnect(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
	te.SetAuthenticator(auth)
	ctx := context.Background()
	testUUID, err := uuid.NewRandom()
	assert.NoError(t, err)
	testInvocationID := testUUID.String()
	chunkSize := 128
	flags.Set(t, "storage.chunk_file_size_bytes", chunkSize)

	handler := build_event_handler.NewBuildEventHandler(te)
	channel, err := handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()

	// Say that it occurred 5 hours ago
	te.GetInvocationDB().SetNowFunc(func() time.Time {
		return time.Now().Add(-5 * time.Hour)
	})

	// Send started event with api key
	request := streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Write some stuff to disk so we can verify it gets removed on retry
	request = streamRequest(progressEventWithOutput(strings.Repeat("a", chunkSize/2+1), ""), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Send workspace status event with commit sha (which causes a flush)
	request = streamRequest(workspaceStatusEvent("COMMIT_SHA", "abc123"), testInvocationID, 2)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure invocation is only readable by group and has commit sha
	invocation, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, inpb.InvocationPermission_GROUP, invocation.ReadPermission)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_PARTIAL_INVOCATION_STATUS, invocation.InvocationStatus)

	// Finalize the invocation
	err = channel.FinalizeInvocation(testInvocationID)
	assert.NoError(t, err)

	// Make sure it gets finalized properly
	invocation, err = build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), testInvocationID)
	assert.NoError(t, err)
	assert.Equal(t, "abc123", invocation.CommitSha)
	assert.Equal(t, inspb.InvocationStatus_DISCONNECTED_INVOCATION_STATUS, invocation.InvocationStatus)

	exists, err := te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 1), 0))
	assert.NoError(t, err)
	assert.True(t, exists)
	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 1))
	assert.NoError(t, err)
	assert.True(t, exists)

	// Reset the time for the database
	te.GetInvocationDB().SetNowFunc(time.Now)

	// Attempt to start a new invocation with the same id
	channel, err = handler.OpenChannel(ctx, testInvocationID)
	require.NoError(t, err)
	defer channel.Close()
	request = streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_WorkspaceStatus{}), testInvocationID, 1)
	err = channel.HandleEvent(request)
	assert.NoError(t, err)

	// Make sure old files were not deleted
	exists, err = te.GetBlobstore().BlobExists(ctx, protofile.ChunkName(build_event_handler.GetStreamIdFromInvocationIdAndAttempt(testInvocationID, 1), 0))
	assert.NoError(t, err)
	assert.True(t, exists)
	exists, err = chunkstore.New(te.GetBlobstore(), &chunkstore.ChunkstoreOptions{}).BlobExists(ctx, eventlog.GetEventLogPathFromInvocationIdAndAttempt(testInvocationID, 1))
	assert.NoError(t, err)
	assert.True(t, exists)
}

func TestBuildStatusReporting(t *testing.T) {
	for _, test := range []struct {
		name           string
		metadataEvents []*bspb.BuildEvent
		statusContext  string
	}{
		{
			name:          "BuildMetadataThenWorkspaceStatus",
			statusContext: "bazel build //...",
			metadataEvents: []*bspb.BuildEvent{
				&bspb.BuildEvent{
					Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_Pattern{Pattern: &bspb.BuildEventId_PatternExpandedId{
						Pattern: []string{"//..."},
					}}},
				},
				&bspb.BuildEvent{
					Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_BuildMetadata{}},
					Payload: &bspb.BuildEvent_BuildMetadata{BuildMetadata: &bspb.BuildMetadata{
						// Status reporting is only enabled for CI builds.
						Metadata: map[string]string{"ROLE": "CI"},
					}},
				},
				&bspb.BuildEvent{
					Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_WorkspaceStatus{}},
					Payload: &bspb.BuildEvent_WorkspaceStatus{WorkspaceStatus: &bspb.WorkspaceStatus{
						Item: []*bspb.WorkspaceStatus_Item{
							{Key: "REPO_URL", Value: "https://github.com/testowner/testrepo.git"},
							{Key: "COMMIT_SHA", Value: "0c894fe31c2e91d59cb1a59bb25aaa78089919c2"},
						},
					}},
				},
			},
		},
		{
			name:          "WorkspaceStatusThenBuildMetadataWithCommitStatusLabel",
			statusContext: "Build and test",
			metadataEvents: []*bspb.BuildEvent{
				&bspb.BuildEvent{
					Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_Pattern{Pattern: &bspb.BuildEventId_PatternExpandedId{
						Pattern: []string{"//..."},
					}}},
				},
				&bspb.BuildEvent{
					Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_WorkspaceStatus{}},
					Payload: &bspb.BuildEvent_WorkspaceStatus{WorkspaceStatus: &bspb.WorkspaceStatus{
						Item: []*bspb.WorkspaceStatus_Item{
							{Key: "REPO_URL", Value: "https://github.com/testowner/testrepo.git"},
							{Key: "COMMIT_SHA", Value: "0c894fe31c2e91d59cb1a59bb25aaa78089919c2"},
						},
					}},
				},
				&bspb.BuildEvent{
					Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_BuildMetadata{}},
					Payload: &bspb.BuildEvent_BuildMetadata{BuildMetadata: &bspb.BuildMetadata{
						// Status reporting is only enabled for CI builds.
						Metadata: map[string]string{
							"ROLE":                "CI",
							"COMMIT_STATUS_LABEL": "Build and test",
						},
					}},
				},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			te := testenv.GetTestEnv(t)
			fakeGH := &FakeGitHubStatusService{StatusReportingEnabled: true}
			te.SetGitHubStatusService(fakeGH)
			auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
			te.SetAuthenticator(auth)
			ctx, err := auth.WithAuthenticatedUser(context.Background(), "USER1")
			require.NoError(t, err)
			handler := build_event_handler.NewBuildEventHandler(te)

			// Initialize a github app installation to report statuses for.
			dbh := te.GetDBHandle()
			require.NotNil(t, dbh)
			gh := &tables.GitHubAppInstallation{
				GroupID:                         "GROUP1",
				Owner:                           "testowner",
				ReportCommitStatusesForCIBuilds: true,
			}
			err = dbh.NewQuery(context.Background(), "create_github_app_installation_for_test").Create(gh)
			require.NoError(t, err)

			// Start an invocation
			seq := NewBESSequence(t)
			channel, err := handler.OpenChannel(ctx, seq.InvocationID)
			require.NoError(t, err)
			defer channel.Close()

			// Handle Started event referencing the metadata events as children.
			var metadataEventIDs []*bspb.BuildEventId
			for _, e := range test.metadataEvents {
				metadataEventIDs = append(metadataEventIDs, e.GetId())
			}
			started := &bspb.BuildEvent{
				Id:       &bspb.BuildEventId{Id: &bspb.BuildEventId_Started{}},
				Children: metadataEventIDs,
				Payload: &bspb.BuildEvent_Started{Started: &bspb.BuildStarted{
					Command: "build",
					// TODO: the test fails unless OptionsDescription is set,
					// which seems error-prone.
					OptionsDescription: "--some_build_options",
				}},
			}
			err = channel.HandleEvent(seq.NextRequest(started))
			require.NoError(t, err)

			// Should not have reported any statuses yet, since we haven't
			// handled any metadata events.
			require.True(t, fakeGH.HasNoStatuses())

			// Handle *all but the last* metadata event - no statuses should be
			// reported yet. We should only report a status once *all* of the
			// metadata events declared in the Started event have been handled.
			md := test.metadataEvents
			for len(md) > 1 {
				event := md[0]
				md = md[1:]
				err := channel.HandleEvent(seq.NextRequest(event))
				require.NoError(t, err)
				require.True(t, fakeGH.HasNoStatuses())
			}

			// Now handle the last metadata event - should report a status,
			// since all metadata events have been handled.
			err = channel.HandleEvent(seq.NextRequest(md[0]))
			require.NoError(t, err)
			require.Equal(t, 1, len(fakeGH.Clients))
			client := fakeGH.GetCreatedClient(t)
			require.Equal(t, []*FakeGitHubStatus{
				{
					OwnerRepo: "testowner/testrepo",
					CommitSHA: "0c894fe31c2e91d59cb1a59bb25aaa78089919c2",
					RepoStatus: &github.GithubStatusPayload{
						TargetURL:   new("http://localhost:8080/invocation/" + seq.InvocationID),
						State:       new("pending"),
						Description: new("Running..."),
						Context:     new(test.statusContext),
					},
				},
			}, client.ConsumeStatuses())

			// Handle the Finished event - should report another status.
			fin := &bspb.BuildEvent{
				Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_BuildFinished{}},
				Payload: &bspb.BuildEvent_Finished{Finished: &bspb.BuildFinished{
					ExitCode: &bspb.BuildFinished_ExitCode{
						Name: "SUCCESS",
						Code: 0,
					},
				}},
			}
			err = channel.HandleEvent(seq.NextRequest(fin))
			require.NoError(t, err)
			require.Equal(t, []*FakeGitHubStatus{
				{
					OwnerRepo: "testowner/testrepo",
					CommitSHA: "0c894fe31c2e91d59cb1a59bb25aaa78089919c2",
					RepoStatus: &github.GithubStatusPayload{
						TargetURL:   new("http://localhost:8080/invocation/" + seq.InvocationID),
						State:       new("success"),
						Description: new("Success"),
						Context:     new(test.statusContext),
					},
				},
			}, client.ConsumeStatuses())
		})
	}
}

func TestBuildStatusReportingDisabled(t *testing.T) {
	for _, test := range []struct {
		name                     string
		enableReportingForRepo   bool
		role                     string
		disableReportingForBuild string
	}{
		{
			name:                     "status reporting disabled for the repo",
			enableReportingForRepo:   false,
			role:                     "CI",
			disableReportingForBuild: "false",
		},
		{
			name:                     "status reporting disabled for the build",
			enableReportingForRepo:   true,
			role:                     "CI",
			disableReportingForBuild: "true",
		},
		{
			name:                     "not CI build",
			enableReportingForRepo:   true,
			role:                     "default",
			disableReportingForBuild: "false",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			te := testenv.GetTestEnv(t)
			fakeGH := &FakeGitHubStatusService{StatusReportingEnabled: test.enableReportingForRepo}
			te.SetGitHubStatusService(fakeGH)
			auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
			te.SetAuthenticator(auth)
			ctx, err := auth.WithAuthenticatedUser(context.Background(), "USER1")
			require.NoError(t, err)
			handler := build_event_handler.NewBuildEventHandler(te)

			// Initialize a git repo to report statuses for.
			dbh := te.GetDBHandle()
			require.NotNil(t, dbh)
			gh := &tables.GitHubAppInstallation{
				GroupID: "GROUP1",
				Owner:   "testowner",
			}
			err = dbh.NewQuery(context.Background(), "create_github_app_installation_for_test").Create(gh)
			require.NoError(t, err)
			// Gorm `Create` will ignore the value of `report_commit_statuses_for_ci_builds`
			// if it is set to false in the struct. To override its default value of true,
			// you have to explicitly update the value of the field.
			rsp := dbh.NewQuery(context.Background(), "create_github_app_installation_for_test").Raw(`UPDATE "GitHubAppInstallations" SET report_commit_statuses_for_ci_builds = ?`, test.enableReportingForRepo).Exec()
			require.NoError(t, rsp.Error)

			buildEvents := []*bspb.BuildEvent{
				{
					Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_Pattern{Pattern: &bspb.BuildEventId_PatternExpandedId{
						Pattern: []string{"//..."},
					}}},
				},
				{
					Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_BuildMetadata{}},
					Payload: &bspb.BuildEvent_BuildMetadata{BuildMetadata: &bspb.BuildMetadata{
						Metadata: map[string]string{
							"ROLE":                            test.role,
							"DISABLE_COMMIT_STATUS_REPORTING": test.disableReportingForBuild,
						},
					}},
				},
				{
					Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_WorkspaceStatus{}},
					Payload: &bspb.BuildEvent_WorkspaceStatus{WorkspaceStatus: &bspb.WorkspaceStatus{
						Item: []*bspb.WorkspaceStatus_Item{
							{Key: "REPO_URL", Value: "https://github.com/testowner/testrepo.git"},
							{Key: "COMMIT_SHA", Value: "0c894fe31c2e91d59cb1a59bb25aaa78089919c2"},
						},
					}},
				},
			}

			// Start an invocation
			seq := NewBESSequence(t)
			channel, err := handler.OpenChannel(ctx, seq.InvocationID)
			require.NoError(t, err)
			defer channel.Close()

			// Handle Started event referencing the metadata events as children.
			var metadataEventIDs []*bspb.BuildEventId
			for _, e := range buildEvents {
				metadataEventIDs = append(metadataEventIDs, e.GetId())
			}
			started := &bspb.BuildEvent{
				Id:       &bspb.BuildEventId{Id: &bspb.BuildEventId_Started{}},
				Children: metadataEventIDs,
				Payload: &bspb.BuildEvent_Started{Started: &bspb.BuildStarted{
					Command: "build",
					// TODO: the test fails unless OptionsDescription is set,
					// which seems error-prone.
					OptionsDescription: "--some_build_options",
				}},
			}
			err = channel.HandleEvent(seq.NextRequest(started))
			require.NoError(t, err)

			// Handle metadata events.
			for _, event := range buildEvents {
				err := channel.HandleEvent(seq.NextRequest(event))
				require.NoError(t, err)
				require.True(t, fakeGH.HasNoStatuses())
			}
			// No statuses should've been reported.
			require.True(t, fakeGH.HasNoStatuses())

			// Handle the Finished event - should not report a status.
			fin := &bspb.BuildEvent{
				Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_BuildFinished{}},
				Payload: &bspb.BuildEvent_Finished{Finished: &bspb.BuildFinished{
					ExitCode: &bspb.BuildFinished_ExitCode{
						Name: "SUCCESS",
						Code: 0,
					},
				}},
			}
			err = channel.HandleEvent(seq.NextRequest(fin))
			require.NoError(t, err)
			require.True(t, fakeGH.HasNoStatuses())
		})
	}
}

func TestBuildStatusReporting_LegacyMethods(t *testing.T) {
	for _, test := range []struct {
		name                       string
		legacyWorkflow             bool
		legacyGroupLevelOauthToken bool
	}{
		{
			name:                       "Legacy workflow",
			legacyWorkflow:             true,
			legacyGroupLevelOauthToken: false,
		},
		{
			name:                       "Legacy group level oauth token",
			legacyWorkflow:             false,
			legacyGroupLevelOauthToken: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			te := testenv.GetTestEnv(t)
			fakeGH := &FakeGitHubStatusService{StatusReportingEnabled: true}
			te.SetGitHubStatusService(fakeGH)
			auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
			te.SetAuthenticator(auth)
			ctx, err := auth.WithAuthenticatedUser(context.Background(), "USER1")
			require.NoError(t, err)
			handler := build_event_handler.NewBuildEventHandler(te)

			dbh := te.GetDBHandle()
			require.NotNil(t, dbh)
			if test.legacyWorkflow {
				wf := &tables.Workflow{
					RepoURL: "https://github.com/testowner/testrepo",
				}
				err := dbh.NewQuery(context.Background(), "create_workflow_for_test").Create(wf)
				require.NoError(t, err)
			}
			if test.legacyGroupLevelOauthToken {
				token := "token"
				g := &tables.Group{
					GroupID:     "GROUP1",
					GithubToken: &token,
				}
				err := dbh.NewQuery(context.Background(), "create_group_for_test").Create(g)
				require.NoError(t, err)
			}

			buildEvents := []*bspb.BuildEvent{
				{
					Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_Pattern{Pattern: &bspb.BuildEventId_PatternExpandedId{
						Pattern: []string{"//..."},
					}}},
				},
				{
					Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_BuildMetadata{}},
					Payload: &bspb.BuildEvent_BuildMetadata{BuildMetadata: &bspb.BuildMetadata{
						Metadata: map[string]string{"ROLE": "CI"},
					}},
				},
				{
					Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_WorkspaceStatus{}},
					Payload: &bspb.BuildEvent_WorkspaceStatus{WorkspaceStatus: &bspb.WorkspaceStatus{
						Item: []*bspb.WorkspaceStatus_Item{
							{Key: "REPO_URL", Value: "https://github.com/testowner/testrepo.git"},
							{Key: "COMMIT_SHA", Value: "0c894fe31c2e91d59cb1a59bb25aaa78089919c2"},
						},
					}},
				},
			}

			// Start an invocation
			seq := NewBESSequence(t)
			channel, err := handler.OpenChannel(ctx, seq.InvocationID)
			require.NoError(t, err)
			defer channel.Close()

			// Handle Started event referencing the metadata events as children.
			var metadataEventIDs []*bspb.BuildEventId
			for _, e := range buildEvents {
				metadataEventIDs = append(metadataEventIDs, e.GetId())
			}
			started := &bspb.BuildEvent{
				Id:       &bspb.BuildEventId{Id: &bspb.BuildEventId_Started{}},
				Children: metadataEventIDs,
				Payload: &bspb.BuildEvent_Started{Started: &bspb.BuildStarted{
					Command: "build",
					// TODO: the test fails unless OptionsDescription is set,
					// which seems error-prone.
					OptionsDescription: "--some_build_options",
				}},
			}
			err = channel.HandleEvent(seq.NextRequest(started))
			require.NoError(t, err)

			// Should not have reported any statuses yet, since we haven't
			// handled any metadata events.
			require.True(t, fakeGH.HasNoStatuses())

			// Handle *all but the last* metadata event - no statuses should be
			// reported yet. We should only report a status once *all* of the
			// metadata events declared in the Started event have been handled.
			md := buildEvents
			for len(md) > 1 {
				event := md[0]
				md = md[1:]
				err := channel.HandleEvent(seq.NextRequest(event))
				require.NoError(t, err)
				require.True(t, fakeGH.HasNoStatuses())
			}

			// Now handle the last metadata event - should report a status,
			// since all metadata events have been handled.
			err = channel.HandleEvent(seq.NextRequest(md[0]))
			require.NoError(t, err)
			client := fakeGH.GetCreatedClient(t)
			require.Equal(t, []*FakeGitHubStatus{
				{
					OwnerRepo: "testowner/testrepo",
					CommitSHA: "0c894fe31c2e91d59cb1a59bb25aaa78089919c2",
					RepoStatus: &github.GithubStatusPayload{
						TargetURL:   new("http://localhost:8080/invocation/" + seq.InvocationID),
						State:       new("pending"),
						Description: new("Running..."),
						Context:     new("bazel build //..."),
					},
				},
			}, client.ConsumeStatuses())

			// Handle the Finished event - should report another status.
			fin := &bspb.BuildEvent{
				Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_BuildFinished{}},
				Payload: &bspb.BuildEvent_Finished{Finished: &bspb.BuildFinished{
					ExitCode: &bspb.BuildFinished_ExitCode{
						Name: "SUCCESS",
						Code: 0,
					},
				}},
			}
			err = channel.HandleEvent(seq.NextRequest(fin))
			require.NoError(t, err)
			require.Equal(t, []*FakeGitHubStatus{
				{
					OwnerRepo: "testowner/testrepo",
					CommitSHA: "0c894fe31c2e91d59cb1a59bb25aaa78089919c2",
					RepoStatus: &github.GithubStatusPayload{
						TargetURL:   new("http://localhost:8080/invocation/" + seq.InvocationID),
						State:       new("success"),
						Description: new("Success"),
						Context:     new("bazel build //..."),
					},
				},
			}, client.ConsumeStatuses())
		})
	}
}

func TestTruncateStringSlice(t *testing.T) {
	for _, test := range []struct {
		Strings   []string
		Limit     int
		Expected  []string
		Truncated bool
	}{
		{
			Strings:   nil,
			Limit:     0,
			Expected:  nil,
			Truncated: false,
		},
		{
			Strings:   []string{""},
			Limit:     0,
			Expected:  []string{""},
			Truncated: false,
		},
		{
			Strings:   []string{"a"},
			Limit:     0,
			Expected:  nil,
			Truncated: true,
		},
		{
			Strings:   []string{"ツ"}, // note: len("ツ") is 3
			Limit:     1,
			Expected:  nil,
			Truncated: true,
		},
		{
			Strings:   []string{"a"},
			Limit:     1,
			Expected:  []string{"a"},
			Truncated: false,
		},
		{
			Strings:   []string{"ab"},
			Limit:     1,
			Expected:  nil,
			Truncated: true,
		},
		{
			Strings:   []string{"a", "b"},
			Limit:     1,
			Expected:  []string{"a"},
			Truncated: true,
		},
		{
			Strings:   []string{"a", "b"},
			Limit:     2,
			Expected:  []string{"a"},
			Truncated: true,
		},
		{
			Strings:   []string{"a", "b"},
			Limit:     3,
			Expected:  []string{"a", "b"},
			Truncated: false,
		},
		{
			Strings:   []string{"a", "bc"},
			Limit:     3,
			Expected:  []string{"a"},
			Truncated: true,
		},
	} {
		t.Run(fmt.Sprintf("%s/%d", test.Strings, test.Limit), func(t *testing.T) {
			out, truncated := build_event_handler.TruncateStringSlice(test.Strings, test.Limit)

			if len(out) == 0 {
				out = nil
			}

			assert.Equal(t, test.Expected, out)
			assert.Equal(t, test.Truncated, truncated, "truncated should be %t", test.Truncated)
		})
	}
}

func TestReconnectFromDifferentOwnerDoesNotChangeInvocation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options string
	}{
		{"different group", "--remote_header='" + authutil.APIKeyHeader + "=USER2'"},
		{"anonymous", "--remote_upload_local_results"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			te := testenv.GetTestEnv(t)
			auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1", "USER2", "GROUP2"))
			auth.NullAuthenticator = nullauth.NewNullAuthenticator(true /*anonymousUsageEnabled*/)
			te.SetAuthenticator(auth)
			iid := uuid.New().String()
			handler := build_event_handler.NewBuildEventHandler(te)

			channel, err := handler.OpenChannel(t.Context(), iid)
			require.NoError(t, err)
			defer channel.Close()
			err = channel.HandleEvent(streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'"), iid, 1))
			require.NoError(t, err)
			before := &tables.Invocation{}
			err = te.GetDBHandle().NewQuery(t.Context(), "test_get_invocation").Raw(`SELECT * FROM "Invocations" WHERE invocation_id = ?`, iid).Take(before)
			require.NoError(t, err)

			second, err := handler.OpenChannel(t.Context(), iid)
			require.NoError(t, err)
			defer second.Close()
			err = second.HandleEvent(streamRequest(startedEvent(tc.options), iid, 1))
			require.True(t, status.IsPermissionDeniedError(err), "expected PermissionDenied, got %v", err)
			_ = second.FinalizeInvocation(iid)

			after := &tables.Invocation{}
			err = te.GetDBHandle().NewQuery(t.Context(), "test_get_invocation").Raw(`SELECT * FROM "Invocations" WHERE invocation_id = ?`, iid).Take(after)
			require.NoError(t, err)
			assert.Equal(t, "GROUP1", after.GroupID)
			assert.Equal(t, "USER1", after.UserID)
			assert.Equal(t, before.Perms, after.Perms)
			assert.Equal(t, before.UpdatedAtUsec, after.UpdatedAtUsec)
		})
	}
}

func TestEventForOtherInvocationIsRejected(t *testing.T) {
	anonymousStarted := func() *anypb.Any { return startedEvent("--remote_upload_local_results") }
	for _, tc := range []struct {
		name string
		// The stream is opened for the first event's invocation ID, and the
		// last event, for the other invocation ID, must be rejected.
		events func(ownerIID, otherIID string) []*pepb.PublishBuildToolEventStreamRequest
	}{
		{"before registration", func(ownerIID, otherIID string) []*pepb.PublishBuildToolEventStreamRequest {
			return []*pepb.PublishBuildToolEventStreamRequest{
				streamRequest(progressEvent(), ownerIID, 1),
				streamRequest(anonymousStarted(), otherIID, 2),
			}
		}},
		{"after registration", func(ownerIID, otherIID string) []*pepb.PublishBuildToolEventStreamRequest {
			return []*pepb.PublishBuildToolEventStreamRequest{
				streamRequest(anonymousStarted(), otherIID, 1),
				streamRequest(progressEvent(), ownerIID, 2),
			}
		}},
		{"voided channel", func(ownerIID, otherIID string) []*pepb.PublishBuildToolEventStreamRequest {
			return []*pepb.PublishBuildToolEventStreamRequest{
				streamRequest(progressEvent(), ownerIID, 2),
				streamRequest(anonymousStarted(), otherIID, 3),
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			te := testenv.GetTestEnv(t)
			auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
			auth.NullAuthenticator = nullauth.NewNullAuthenticator(true /*anonymousUsageEnabled*/)
			te.SetAuthenticator(auth)
			clock := clockwork.NewFakeClock()
			te.SetClock(clock)
			handler := build_event_handler.NewBuildEventHandler(te)
			getRow := func(iid string) *tables.Invocation {
				ti := &tables.Invocation{}
				err := te.GetDBHandle().NewQuery(t.Context(), "test_get_invocation").Raw(`SELECT * FROM "Invocations" WHERE invocation_id = ?`, iid).Take(ti)
				require.NoError(t, err)
				return ti
			}

			ownerIID := uuid.New().String()
			owner, err := handler.OpenChannel(t.Context(), ownerIID)
			require.NoError(t, err)
			defer owner.Close()
			err = owner.HandleEvent(streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'"), ownerIID, 1))
			require.NoError(t, err)
			before := getRow(ownerIID)

			events := tc.events(ownerIID, uuid.New().String())
			streamIID := events[0].GetOrderedBuildEvent().GetStreamId().GetInvocationId()
			channel, err := handler.OpenChannel(t.Context(), streamIID)
			require.NoError(t, err)
			defer channel.Close()
			for _, event := range events[:len(events)-1] {
				require.NoError(t, channel.HandleEvent(event))
			}
			// Past the period at which a streaming invocation's row is updated.
			clock.Advance(te.GetInvocationDB().GetInvocationReconnectWindow())
			err = channel.HandleEvent(events[len(events)-1])
			require.True(t, status.IsInvalidArgumentError(err), "expected InvalidArgument, got %v", err)
			_ = channel.FinalizeInvocation(streamIID)

			after := getRow(ownerIID)
			assert.Equal(t, "GROUP1", after.GroupID)
			assert.Equal(t, "USER1", after.UserID)
			assert.Equal(t, before.Perms, after.Perms)
			assert.Equal(t, before.UpdatedAtUsec, after.UpdatedAtUsec)
		})
	}
}

type fakeRemoteExecutionService struct {
	interfaces.RemoteExecutionService
	cancelCount atomic.Int32
}

func (s *fakeRemoteExecutionService) Cancel(ctx context.Context, invocationID string) error {
	s.cancelCount.Add(1)
	return nil
}

func TestOnlyRegisteredAttemptCancelsOtherStreams(t *testing.T) {
	te := testenv.GetTestEnv(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1", "USER2", "GROUP2"))
	te.SetAuthenticator(auth)
	res := &fakeRemoteExecutionService{}
	te.SetRemoteExecutionService(res)
	iid := uuid.New().String()
	handler := build_event_handler.NewBuildEventHandler(te)
	openAndStart := func(apiKey string) (interfaces.BuildEventChannel, error) {
		channel, err := handler.OpenChannel(t.Context(), iid)
		require.NoError(t, err)
		t.Cleanup(channel.Close)
		return channel, channel.HandleEvent(streamRequest(startedEvent("--remote_header='"+authutil.APIKeyHeader+"="+apiKey+"'"), iid, 1))
	}

	original, err := openAndStart("USER1")
	require.NoError(t, err)

	other, err := handler.OpenChannel(t.Context(), iid)
	require.NoError(t, err)
	defer other.Close()
	interrupted := &anypb.Any{}
	interrupted.MarshalFrom(&bspb.BuildEvent{
		Payload: &bspb.BuildEvent_Finished{Finished: &bspb.BuildFinished{
			ExitCode: &bspb.BuildFinished_ExitCode{Code: build_event_handler.InterruptedExitCode},
		}},
		Id: &bspb.BuildEventId{Id: &bspb.BuildEventId_BuildFinished{}},
	})
	require.NoError(t, other.HandleEvent(streamRequest(interrupted, iid, 1)))
	_, err = openAndStart("USER2")
	require.True(t, status.IsPermissionDeniedError(err), "expected PermissionDenied, got %v", err)
	require.NoError(t, original.Context().Err())
	require.Equal(t, int32(0), res.cancelCount.Load())

	_, err = openAndStart("USER1")
	require.NoError(t, err)
	require.Error(t, original.Context().Err())
}

func TestInvocationVisibilityOverride(t *testing.T) {
	for _, tc := range []struct {
		name           string
		override       string
		metadata       map[string]string
		expectedPerm   inpb.InvocationPermission
		allowAnonymous bool
	}{
		{
			name:           "no override respects VISIBILITY=PUBLIC",
			override:       "",
			metadata:       map[string]string{"VISIBILITY": "PUBLIC"},
			expectedPerm:   inpb.InvocationPermission_PUBLIC,
			allowAnonymous: true,
		},
		{
			name:           "PRIVATE override blocks VISIBILITY=PUBLIC",
			override:       "PRIVATE",
			metadata:       map[string]string{"VISIBILITY": "PUBLIC"},
			expectedPerm:   inpb.InvocationPermission_GROUP,
			allowAnonymous: false,
		},
		{
			name:           "PUBLIC override forces public without VISIBILITY metadata",
			override:       "PUBLIC",
			metadata:       map[string]string{},
			expectedPerm:   inpb.InvocationPermission_PUBLIC,
			allowAnonymous: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "app.invocation_visibility_override", tc.override)

			te := testenv.GetTestEnv(t)
			auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("USER1", "GROUP1"))
			te.SetAuthenticator(auth)
			ctx := context.Background()
			iid := uuid.New().String()

			handler := build_event_handler.NewBuildEventHandler(te)
			channel, err := handler.OpenChannel(ctx, iid)
			require.NoError(t, err)
			defer channel.Close()

			require.NoError(t, channel.HandleEvent(streamRequest(
				startedEvent("--remote_header='"+authutil.APIKeyHeader+"=USER1'", &bspb.BuildEventId_BuildMetadata{}),
				iid, 1,
			)))
			require.NoError(t, channel.HandleEvent(streamRequest(buildMetadataEvent(tc.metadata), iid, 2)))

			checkPerms := func() {
				inv, err := build_event_handler.LookupInvocation(te, auth.AuthContextFromAPIKey(ctx, "USER1"), iid)
				require.NoError(t, err)
				assert.Equal(t, tc.expectedPerm, inv.GetReadPermission())

				_, anonErr := build_event_handler.LookupInvocation(te, ctx, iid)
				if tc.allowAnonymous {
					assert.NoError(t, anonErr)
				} else {
					assert.True(t, status.IsUnauthenticatedError(anonErr), "expected Unauthenticated, got %v", anonErr)
				}
			}

			// Verify after writeBuildMetadata (in-progress) and after FinalizeInvocation.
			checkPerms()

			require.NoError(t, channel.HandleEvent(streamRequest(finishedEvent(), iid, 3)))
			require.NoError(t, channel.FinalizeInvocation(iid))
			checkPerms()
		})
	}
}
