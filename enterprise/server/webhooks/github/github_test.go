package github_test

import (
	"bytes"
	"net/http"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/webhooks/github"
	"github.com/buildbuddy-io/buildbuddy/enterprise/server/webhooks/github/test_data"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/stretchr/testify/assert"

	gh "github.com/google/go-github/v59/github"
)

func webhookRequest(t *testing.T, eventType string, payload []byte) *http.Request {
	req, err := http.NewRequest("POST", "https://buildbuddy.io/webhooks/foo", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Add("X-Github-Event", eventType)
	req.Header.Add("Content-Type", "application/json")
	return req
}

func TestParseRequest_ValidPushEvent_Success(t *testing.T) {
	env := testenv.GetTestEnv(t)
	req := webhookRequest(t, "push", test_data.PushEvent)

	data, err := github.NewProvider(env).ParseWebhookData(req)

	assert.NoError(t, err)
	assert.Equal(t, &interfaces.WebhookData{
		EventName:               "push",
		PushedRepoURL:           "https://github.com/test/hello_bb_ci.git",
		PushedBranch:            "main",
		SHA:                     "258044d28288d5f6f1c5928b0e22580296fec666",
		TargetRepoURL:           "https://github.com/test/hello_bb_ci.git",
		TargetRepoDefaultBranch: "main",
		TargetBranch:            "main",
		ChangedFiles:            []string{"BUILD"},
	}, data)
}

func TestParseRequest_ValidTagPushEvent_Success(t *testing.T) {
	env := testenv.GetTestEnv(t)
	req := webhookRequest(t, "push", test_data.PushTagEvent)

	data, err := github.NewProvider(env).ParseWebhookData(req)

	assert.NoError(t, err)
	assert.Equal(t, &interfaces.WebhookData{
		EventName:               "push",
		PushedRepoURL:           "https://github.com/test/hello_bb_ci.git",
		PushedTag:               "v1.0.0",
		SHA:                     "258044d28288d5f6f1c5928b0e22580296fec666",
		TargetRepoURL:           "https://github.com/test/hello_bb_ci.git",
		TargetRepoDefaultBranch: "main",
	}, data)
}

func TestParseRequest_ValidAnnotatedTagPushEvent_UsesDereferencedCommitSHA(t *testing.T) {
	env := testenv.GetTestEnv(t)
	req := webhookRequest(t, "push", test_data.PushAnnotatedTagEvent)

	data, err := github.NewProvider(env).ParseWebhookData(req)

	assert.NoError(t, err)
	assert.Equal(t, &interfaces.WebhookData{
		EventName:               "push",
		PushedRepoURL:           "https://github.com/test/hello_bb_ci.git",
		PushedTag:               "v1.1.0",
		SHA:                     "258044d28288d5f6f1c5928b0e22580296fec666",
		TargetRepoURL:           "https://github.com/test/hello_bb_ci.git",
		TargetRepoDefaultBranch: "main",
	}, data)
}

func TestParseRequest_TagDeletionEvent_ReturnsNil(t *testing.T) {
	env := testenv.GetTestEnv(t)
	req := webhookRequest(t, "push", test_data.DeleteTagEvent)

	data, err := github.NewProvider(env).ParseWebhookData(req)

	assert.NoError(t, err)
	assert.Nil(t, data)
}

func TestParseRequest_ValidPullRequestEvent_Success(t *testing.T) {
	env := testenv.GetTestEnv(t)
	req := webhookRequest(t, "pull_request", test_data.PullRequestEvent)

	data, err := github.NewProvider(env).ParseWebhookData(req)

	assert.NoError(t, err)
	assert.Equal(t, &interfaces.WebhookData{
		EventName:               "pull_request",
		PushedRepoURL:           "https://github.com/test/hello_bb_ci.git",
		PushedBranch:            "pr-1613157046",
		SHA:                     "21006e203e433034cd4d82859d28d3bc1dbdf9f7",
		TargetRepoURL:           "https://github.com/test/hello_bb_ci.git",
		TargetRepoDefaultBranch: "main",
		TargetBranch:            "main",
		PullRequestAuthor:       "test",
		PullRequestNumber:       37,
		PullRequestAction:       "opened",
	}, data)
}

func TestParseRequest_ValidPullRequestReviewEvent_Success(t *testing.T) {
	env := testenv.GetTestEnv(t)
	req := webhookRequest(t, "pull_request_review", test_data.PullRequestApprovedReviewEvent)

	data, err := github.NewProvider(env).ParseWebhookData(req)

	assert.NoError(t, err)
	assert.Equal(t, &interfaces.WebhookData{
		EventName:               "pull_request",
		PushedRepoURL:           "https://github.com/test2/bb-workflows-test.git",
		PushedBranch:            "pr-test",
		SHA:                     "7d27db5443e48541a49693422c3b30fe6e8e3e9f",
		TargetRepoURL:           "https://github.com/test/bb-workflows-test.git",
		TargetRepoDefaultBranch: "main",
		IsTargetRepoPublic:      true,
		TargetBranch:            "main",
		PullRequestNumber:       1,
		PullRequestAuthor:       "test2",
		PullRequestApprover:     "test",
		PullRequestAction:       "approved",
	}, data)
}

func TestParseRequest_InvalidEvent_Error(t *testing.T) {
	env := testenv.GetTestEnv(t)
	req := webhookRequest(t, "push", []byte{})

	data, err := github.NewProvider(env).ParseWebhookData(req)

	assert.Error(t, err)
	assert.Nil(t, data)
}

func pullRequestEvent(action string) *gh.PullRequestEvent {
	repo := &gh.Repository{
		CloneURL:      new("https://github.com/test/repo.git"),
		DefaultBranch: new("main"),
		Private:       new(false),
	}
	return &gh.PullRequestEvent{
		Action: new(action),
		PullRequest: &gh.PullRequest{
			Number: new(7),
			User:   &gh.User{Login: new("author")},
			Head: &gh.PullRequestBranch{
				Ref:  new("feature"),
				SHA:  new("deadbeef"),
				Repo: repo,
			},
			Base: &gh.PullRequestBranch{
				Ref:  new("main"),
				Repo: repo,
			},
		},
	}
}

func TestParseWebhookData_ApprovingReviewOfOutdatedCommit_Ignored(t *testing.T) {
	pr := pullRequestEvent("opened").PullRequest
	pr.Head.SHA = new("headafterreview")
	event := &gh.PullRequestReviewEvent{
		Action:      new("submitted"),
		PullRequest: pr,
		Review: &gh.PullRequestReview{
			State:    new("approved"),
			User:     &gh.User{Login: new("maintainer")},
			CommitID: new("reviewedcommit"),
		},
	}

	data, err := github.ParseWebhookData(event)

	assert.NoError(t, err)
	assert.Nil(t, data)
}

func TestParseWebhookData_ReadyForReview_IsPullRequestEventWithAction(t *testing.T) {
	data, err := github.ParseWebhookData(pullRequestEvent("ready_for_review"))

	assert.NoError(t, err)
	assert.Equal(t, &interfaces.WebhookData{
		EventName:               "pull_request",
		PushedRepoURL:           "https://github.com/test/repo.git",
		PushedBranch:            "feature",
		SHA:                     "deadbeef",
		TargetRepoURL:           "https://github.com/test/repo.git",
		TargetRepoDefaultBranch: "main",
		IsTargetRepoPublic:      true,
		TargetBranch:            "main",
		PullRequestAuthor:       "author",
		PullRequestNumber:       7,
		PullRequestAction:       "ready_for_review",
	}, data)
}

func TestParseWebhookData_PullRequestOpened_RecordsAction(t *testing.T) {
	data, err := github.ParseWebhookData(pullRequestEvent("opened"))

	assert.NoError(t, err)
	assert.Equal(t, "pull_request", data.EventName)
	assert.Equal(t, "opened", data.PullRequestAction)
}

func TestParseWebhookData_AutoMergeEnabled_RecordsAction(t *testing.T) {
	data, err := github.ParseWebhookData(pullRequestEvent("auto_merge_enabled"))

	assert.NoError(t, err)
	assert.Equal(t, &interfaces.WebhookData{
		EventName:               "pull_request",
		PushedRepoURL:           "https://github.com/test/repo.git",
		PushedBranch:            "feature",
		SHA:                     "deadbeef",
		TargetRepoURL:           "https://github.com/test/repo.git",
		TargetRepoDefaultBranch: "main",
		IsTargetRepoPublic:      true,
		TargetBranch:            "main",
		PullRequestAuthor:       "author",
		PullRequestNumber:       7,
		PullRequestAction:       "auto_merge_enabled",
	}, data)
}

func TestParseWebhookData_DraftPullRequest_RecordsIsDraft(t *testing.T) {
	event := pullRequestEvent("opened")
	event.PullRequest.Draft = new(true)

	data, err := github.ParseWebhookData(event)

	assert.NoError(t, err)
	assert.True(t, data.PullRequestIsDraft)
}

func TestParseWebhookData_UnhandledPullRequestAction_Ignored(t *testing.T) {
	data, err := github.ParseWebhookData(pullRequestEvent("unsupported_action"))

	assert.NoError(t, err)
	assert.Nil(t, data)
}

func TestParseWebhookData_CommentEvent(t *testing.T) {
	for _, tc := range []struct {
		name          string
		action        string
		isPullRequest bool
		body          string
		want          *interfaces.WebhookData
	}{
		{
			name:          "supported command on pull request",
			action:        "created",
			isPullRequest: true,
			body:          "/bb-review",
			want: &interfaces.WebhookData{
				EventName:               "pull_request_comment",
				TargetRepoURL:           "https://github.com/test/repo.git",
				TargetRepoDefaultBranch: "main",
				IsTargetRepoPublic:      true,
				PullRequestNumber:       7,
				CommentAuthor:           "maintainer",
				CommentBody:             "/bb-review",
			},
		},
		{
			name:          "supported command with whitespace",
			action:        "created",
			isPullRequest: true,
			body:          "  /bb-review\n",
			want: &interfaces.WebhookData{
				EventName:               "pull_request_comment",
				TargetRepoURL:           "https://github.com/test/repo.git",
				TargetRepoDefaultBranch: "main",
				IsTargetRepoPublic:      true,
				PullRequestNumber:       7,
				CommentAuthor:           "maintainer",
				CommentBody:             "  /bb-review\n",
			},
		},
		{
			name:          "unsupported command",
			action:        "created",
			isPullRequest: true,
			body:          "  /unsupported-command\n",
		},
		{
			name:          "non-command comment",
			action:        "created",
			isPullRequest: true,
			body:          "please take another look",
		},
		{
			name:          "edited comment",
			action:        "edited",
			isPullRequest: true,
			body:          "/bb-review",
		},
		{
			name:          "deleted comment",
			action:        "deleted",
			isPullRequest: true,
			body:          "/bb-review",
		},
		{
			name:          "comment on issue",
			action:        "created",
			isPullRequest: false,
			body:          "/bb-review",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			issue := &gh.Issue{Number: new(7)}
			if tc.isPullRequest {
				issue.PullRequestLinks = &gh.PullRequestLinks{URL: new("https://api.github.com/repos/test/repo/pulls/7")}
			}
			event := &gh.IssueCommentEvent{
				Action: new(tc.action),
				Repo: &gh.Repository{
					CloneURL:      new("https://github.com/test/repo.git"),
					DefaultBranch: new("main"),
					Private:       new(false),
				},
				Issue:   issue,
				Comment: &gh.IssueComment{Body: new(tc.body), User: &gh.User{Login: new("maintainer")}},
			}

			data, err := github.ParseWebhookData(event)

			assert.NoError(t, err)
			assert.Equal(t, tc.want, data)
		})
	}
}
