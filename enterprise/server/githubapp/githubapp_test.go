package githubapp

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/buildbuddy-io/buildbuddy/enterprise/server/testutil/enterprise_testenv"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/tables"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/util/db"
	"github.com/buildbuddy-io/buildbuddy/server/util/ioutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/google/go-github/v59/github"
	"github.com/stretchr/testify/require"

	cappb "github.com/buildbuddy-io/buildbuddy/proto/capability"
	ghpb "github.com/buildbuddy-io/buildbuddy/proto/github"
)

const (
	testUserID         = "US1"
	testGroupID        = "GR1"
	testOwner          = "test-org"
	testRepo           = "test-repo"
	testInstallationID = int64(1234)
	fakeToken          = "fake-token"
)

var (
	testRepoURL = "https://github.com/" + testOwner + "/" + testRepo
)

type fakeAppClient struct {
	t                            testing.TB
	wantInstallationID           int64
	createTokenCalls             int
	createTokenFailures          int
	createTokenFailureStatusCode int
}

func (c *fakeAppClient) CreateInstallationToken(_ context.Context, installationID int64, opts *github.InstallationTokenOptions) (*github.InstallationToken, *github.Response, error) {
	c.createTokenCalls++
	require.Equal(c.t, c.wantInstallationID, installationID)
	if c.createTokenCalls <= c.createTokenFailures {
		if c.createTokenFailureStatusCode != 0 {
			res := &github.Response{Response: &http.Response{StatusCode: c.createTokenFailureStatusCode}}
			return nil, res, &github.ErrorResponse{Response: res.Response, Message: "request failed"}
		}
		return nil, nil, status.UnavailableError("transient error")
	}
	return &github.InstallationToken{Token: new(fakeToken)}, &github.Response{
		Response: &http.Response{StatusCode: http.StatusCreated},
	}, nil
}

func (c *fakeAppClient) GetInstallation(_ context.Context, _ int64) (*github.Installation, *github.Response, error) {
	return nil, nil, status.UnimplementedError("GetInstallation not implemented")
}

func (c *fakeAppClient) FindRepositoryInstallation(_ context.Context, _, _ string) (*github.Installation, *github.Response, error) {
	return nil, nil, status.UnimplementedError("FindRepositoryInstallation not implemented")
}

func newTestApp(env *testenv.TestEnv, client githubAppClient) *GitHubApp {
	return &GitHubApp{
		env: env,
		newAppClient: func(context.Context) (githubAppClient, error) {
			return client, nil
		},
	}
}

func setupEnv(t *testing.T) (*testenv.TestEnv, context.Context) {
	te := enterprise_testenv.New(t)
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers(testUserID, testGroupID))
	te.SetAuthenticator(auth)
	ctx, err := auth.WithAuthenticatedUser(context.Background(), testUserID)
	require.NoError(t, err)
	return te, ctx
}

func TestNormalizeTemplateURL(t *testing.T) {
	testCases := []struct {
		name    string
		url     string
		want    string
		wantErr bool
	}{
		{
			name: "GitHub URL",
			url:  "https://github.com/acme/template.git",
			want: "https://github.com/acme/template",
		},
		{
			name: "GitHub shorthand",
			url:  "acme/template",
			want: "https://github.com/acme/template",
		},
		{
			name:    "non-GitHub host",
			url:     "https://git.example/acme/template.git",
			wantErr: true,
		},
		{
			name:    "GitHub lookalike host",
			url:     "https://github.com.example/acme/template.git",
			wantErr: true,
		},
		{
			name:    "GitHub in userinfo",
			url:     "https://github.com@git.example/acme/template.git",
			wantErr: true,
		},
		{
			name:    "file URL",
			url:     "file:///tmp/template.git",
			wantErr: true,
		},
		{
			name:    "localhost",
			url:     "http://localhost/acme/template.git",
			wantErr: true,
		},
		{
			name:    "custom port",
			url:     "https://github.com:443/acme/template.git",
			wantErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeTemplateURL(tc.url)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func insertInstallation(t *testing.T, te *testenv.TestEnv, ctx context.Context) {
	err := te.GetDBHandle().NewQuery(ctx, "test_insert_installation").Create(&tables.GitHubAppInstallation{
		UserID:         testUserID,
		GroupID:        testGroupID,
		InstallationID: testInstallationID,
		Owner:          testOwner,
	})
	require.NoError(t, err)
}

func insertRepo(t *testing.T, te *testenv.TestEnv, ctx context.Context) {
	err := te.GetDBHandle().NewQuery(ctx, "test_insert_repo").Create(&tables.GitRepository{
		GroupID: testGroupID,
		RepoURL: testRepoURL,
		AppID:   1,
		Perms:   1,
	})
	require.NoError(t, err)
}

func TestGetRepositoryInstallationToken(t *testing.T) {
	te, ctx := setupEnv(t)
	insertInstallation(t, te, ctx)
	insertRepo(t, te, ctx)
	client := &fakeAppClient{
		t:                  t,
		wantInstallationID: testInstallationID,
	}
	app := newTestApp(te, client)

	tok, err := app.GetRepositoryInstallationToken(ctx, testGroupID, testRepoURL)
	require.NoError(t, err)
	require.Equal(t, fakeToken, tok)
	require.Equal(t, 1, client.createTokenCalls)
}

func TestGetRepositoryInstallationToken_RetriesTokenCreation(t *testing.T) {
	te, ctx := setupEnv(t)
	insertInstallation(t, te, ctx)
	insertRepo(t, te, ctx)
	client := &fakeAppClient{
		t:                   t,
		wantInstallationID:  testInstallationID,
		createTokenFailures: 2,
	}
	app := newTestApp(te, client)

	tok, err := app.GetRepositoryInstallationToken(ctx, testGroupID, testRepoURL)
	require.NoError(t, err)
	require.Equal(t, fakeToken, tok)
	require.Equal(t, 3, client.createTokenCalls)
}

func TestGetRepositoryInstallationToken_DoesNotRetryAuthFailure(t *testing.T) {
	te, ctx := setupEnv(t)
	insertInstallation(t, te, ctx)
	insertRepo(t, te, ctx)
	client := &fakeAppClient{
		t:                            t,
		wantInstallationID:           testInstallationID,
		createTokenFailures:          1,
		createTokenFailureStatusCode: http.StatusUnauthorized,
	}
	app := newTestApp(te, client)

	_, err := app.GetRepositoryInstallationToken(ctx, testGroupID, testRepoURL)
	require.Error(t, err)
	require.Equal(t, 1, client.createTokenCalls)
}

func TestGetRepositoryInstallationToken_NormalizesRepoURL(t *testing.T) {
	te, ctx := setupEnv(t)
	insertInstallation(t, te, ctx)
	insertRepo(t, te, ctx)
	client := &fakeAppClient{
		t:                  t,
		wantInstallationID: testInstallationID,
	}
	app := newTestApp(te, client)

	tok, err := app.GetRepositoryInstallationToken(ctx, testGroupID, testRepoURL+".git")
	require.NoError(t, err)
	require.Equal(t, fakeToken, tok)
	require.Equal(t, 1, client.createTokenCalls)
}

func TestGetRepositoryInstallationToken_Unauthorized(t *testing.T) {
	te, _ := setupEnv(t)

	// Create a context for a user in a different group.
	auth := testauth.NewTestAuthenticator(t, testauth.TestUsers("US2", "GR2"))
	unauthorizedCtx, err := auth.WithAuthenticatedUser(context.Background(), "US2")
	require.NoError(t, err)

	client := &fakeAppClient{
		t: t,
	}
	app := newTestApp(te, client)

	token, err := app.GetRepositoryInstallationToken(unauthorizedCtx, testGroupID, testRepoURL)
	require.Error(t, err)
	require.Empty(t, token)
	require.Equal(t, 0, client.createTokenCalls)
}

func TestGetRepositoryInstallationToken_RepoNotImported(t *testing.T) {
	te, ctx := setupEnv(t)
	insertInstallation(t, te, ctx)
	// Don't create a repo. This can happen if the user installs the BB GitHub app but doesn't
	// explicitly import any repos to BB.

	client := &fakeAppClient{
		t: t,
	}
	app := newTestApp(te, client)

	tok, err := app.GetRepositoryInstallationToken(ctx, testGroupID, testRepoURL)
	require.Error(t, err)
	require.Empty(t, tok)
	require.Equal(t, 0, client.createTokenCalls)
}
func TestGetInstallationTokenForInternalUseOnly(t *testing.T) {
	te, ctx := setupEnv(t)
	insertInstallation(t, te, ctx)
	app := newTestApp(te, &fakeAppClient{
		t:                  t,
		wantInstallationID: testInstallationID,
	})

	tok, err := app.GetInstallationTokenForInternalUseOnly(ctx, testOwner)
	require.NoError(t, err)
	require.Equal(t, fakeToken, tok.GetToken())

	// We support status reporting if you install the BB GitHub app but don't import any repos to BB.
	// Make sure we don't return an error, even if the repo is not imported to BB.
	gitRepository := &tables.GitRepository{}
	err = te.GetDBHandle().NewQuery(ctx, "test_get_installation_token_for_status_reporting_only").Raw(`
		SELECT *
		FROM "GitRepositories"
		WHERE group_id = ?
	`, testGroupID).Take(gitRepository)
	require.Error(t, err)
}

func TestReplaceRejectsSymlink(t *testing.T) {
	templateDir := t.TempDir()
	targetDir := t.TempDir()
	targetPath := filepath.Join(targetDir, "target.txt")
	require.NoError(t, os.WriteFile(targetPath, []byte("before"), 0644))
	require.NoError(t, os.Symlink(targetPath, filepath.Join(templateDir, "link.txt")))

	err := replace(templateDir, map[string]string{"before": "after"})
	require.ErrorContains(t, err, "template cannot contain symlinks")

	contents, err := os.ReadFile(targetPath)
	require.NoError(t, err)
	require.Equal(t, "before", string(contents))
}

func TestTemplateDirectoryRejectsIntermediateSymlink(t *testing.T) {
	templateDir := t.TempDir()
	targetDir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(targetDir, "subdir"), 0755))
	require.NoError(t, os.Symlink(targetDir, filepath.Join(templateDir, "link")))

	path := filepath.Join(templateDir, "link/subdir")
	require.False(t, isDirectoryWithinRoot(templateDir, path))
}

func TestRemoveGitHubWorkflowsDoesNotFollowSymlink(t *testing.T) {
	templateDir := t.TempDir()
	targetDir := t.TempDir()
	workflowsDir := filepath.Join(targetDir, "workflows")
	require.NoError(t, os.Mkdir(workflowsDir, 0755))
	require.NoError(t, os.Symlink(targetDir, filepath.Join(templateDir, ".github")))

	require.Error(t, removeGitHubWorkflows(templateDir))
	_, err := os.Stat(workflowsDir)
	require.NoError(t, err)
}

func TestUnlinkGitHubRepo_DeletesScheduledRuns(t *testing.T) {
	te, ctx := setupEnv(t)
	insertRepo(t, te, ctx)
	otherRepoURL := "https://github.com/" + testOwner + "/other-repo"
	for _, sr := range []*tables.ScheduledRun{
		{ScheduleID: "WFS:1", GroupID: testGroupID, RepoURL: testRepoURL, ActionName: "a", CronExpr: "0 * * * *"},
		{ScheduleID: "WFS:2", GroupID: testGroupID, RepoURL: testRepoURL, ActionName: "b", CronExpr: "0 0 * * *"},
		// Same group, different repo.
		{ScheduleID: "WFS:3", GroupID: testGroupID, RepoURL: otherRepoURL, ActionName: "a", CronExpr: "0 * * * *"},
		// Same repo URL, different group.
		{ScheduleID: "WFS:4", GroupID: "GR2", RepoURL: testRepoURL, ActionName: "a", CronExpr: "0 * * * *"},
	} {
		err := te.GetDBHandle().NewQuery(ctx, "test_insert_scheduled_run").Create(sr)
		require.NoError(t, err)
	}
	app := newTestApp(te, &fakeAppClient{t: t})

	_, err := app.UnlinkGitHubRepo(ctx, &ghpb.UnlinkRepoRequest{RepoUrl: testRepoURL})
	require.NoError(t, err)

	// Only the scheduled runs for the unlinked repo in the user's group should
	// be deleted.
	remaining, err := db.ScanAll(te.GetDBHandle().NewQuery(ctx, "test_get_scheduled_runs").Raw(`
		SELECT * FROM "ScheduledRuns"
	`), &tables.ScheduledRun{})
	require.NoError(t, err)
	var remainingIDs []string
	for _, sr := range remaining {
		remainingIDs = append(remainingIDs, sr.ScheduleID)
	}
	require.ElementsMatch(t, []string{"WFS:3", "WFS:4"}, remainingIDs)
}

func insertScheduledRunsForInstallationTest(t *testing.T, te *testenv.TestEnv, ctx context.Context) {
	for _, sr := range []*tables.ScheduledRun{
		{ScheduleID: "WFS:1", GroupID: testGroupID, RepoURL: testRepoURL, ActionName: "a", CronExpr: "0 * * * *"},
		// Same group and owner (different casing), different repo.
		{ScheduleID: "WFS:2", GroupID: testGroupID, RepoURL: "https://github.com/Test-Org/other-repo", ActionName: "a", CronExpr: "0 * * * *"},
		// Same group, different owner.
		{ScheduleID: "WFS:3", GroupID: testGroupID, RepoURL: "https://github.com/other-org/repo", ActionName: "a", CronExpr: "0 * * * *"},
		// Same repo URL, different group.
		{ScheduleID: "WFS:4", GroupID: "GR2", RepoURL: testRepoURL, ActionName: "a", CronExpr: "0 * * * *"},
	} {
		err := te.GetDBHandle().NewQuery(ctx, "test_insert_scheduled_run").Create(sr)
		require.NoError(t, err)
	}
}

func remainingScheduleIDs(t *testing.T, te *testenv.TestEnv, ctx context.Context) []string {
	remaining, err := db.ScanAll(te.GetDBHandle().NewQuery(ctx, "test_get_scheduled_runs").Raw(`
		SELECT * FROM "ScheduledRuns"
	`), &tables.ScheduledRun{})
	require.NoError(t, err)
	var ids []string
	for _, sr := range remaining {
		ids = append(ids, sr.ScheduleID)
	}
	return ids
}

func TestUninstallApp_CallbackHandler_DeletesScheduledRuns(t *testing.T) {
	te, ctx := setupEnv(t)
	insertInstallation(t, te, ctx)
	insertScheduledRunsForInstallationTest(t, te, ctx)
	app := newTestApp(te, &fakeAppClient{t: t})

	err := app.handleInstallationEvent(ctx, "installation", &github.InstallationEvent{
		Action:       new("deleted"),
		Installation: &github.Installation{ID: new(testInstallationID)},
	})
	require.NoError(t, err)

	require.ElementsMatch(t, []string{"WFS:3", "WFS:4"}, remainingScheduleIDs(t, te, ctx))
	installations, err := db.ScanAll(te.GetDBHandle().NewQuery(ctx, "test_get_installations").Raw(`
		SELECT * FROM "GitHubAppInstallations"
	`), &tables.GitHubAppInstallation{})
	require.NoError(t, err)
	require.Empty(t, installations)
}

func TestUnlinkGitHubAppInstallation_DeletesScheduledRuns(t *testing.T) {
	te := enterprise_testenv.New(t)
	user := testauth.User(testUserID, testGroupID)
	user.GroupMemberships[0].Capabilities = append(user.GroupMemberships[0].Capabilities, cappb.Capability_ORG_ADMIN)
	auth := testauth.NewTestAuthenticator(t, map[string]interfaces.UserInfo{testUserID: user})
	te.SetAuthenticator(auth)
	ctx, err := auth.WithAuthenticatedUser(context.Background(), testUserID)
	require.NoError(t, err)
	insertInstallation(t, te, ctx)
	insertScheduledRunsForInstallationTest(t, te, ctx)
	app := newTestApp(te, &fakeAppClient{t: t})

	_, err = app.UnlinkGitHubAppInstallation(ctx, &ghpb.UnlinkAppInstallationRequest{InstallationId: testInstallationID})
	require.NoError(t, err)

	require.ElementsMatch(t, []string{"WFS:3", "WFS:4"}, remainingScheduleIDs(t, te, ctx))
}

func TestValidateWebhookPayload(t *testing.T) {
	payload := []byte(`{"action":"created"}`)

	for _, test := range []struct {
		name                   string
		webhookSecret          string
		webhookSecretAlternate string
		requestIsSigned        bool
		requestSigningSecret   string
		wantErr                bool
	}{
		{
			name:                   "primary_only/request_signature_primary/succeeds",
			webhookSecret:          "primary-secret",
			webhookSecretAlternate: "",
			requestIsSigned:        true,
			requestSigningSecret:   "primary-secret",
			wantErr:                false,
		},
		{
			name:                   "primary_only/request_signature_alt/fails",
			webhookSecret:          "primary-secret",
			webhookSecretAlternate: "",
			requestIsSigned:        true,
			requestSigningSecret:   "alt-secret",
			wantErr:                true,
		},
		{
			name:                   "primary_only/request_signature_invalid/fails",
			webhookSecret:          "primary-secret",
			webhookSecretAlternate: "",
			requestIsSigned:        true,
			requestSigningSecret:   "invalid-secret",
			wantErr:                true,
		},
		{
			name:                   "primary_only/request_signature_empty/fails",
			webhookSecret:          "primary-secret",
			webhookSecretAlternate: "",
			requestIsSigned:        true,
			requestSigningSecret:   "",
			wantErr:                true,
		},
		{
			name:                   "primary_only/request_signature_missing/fails",
			webhookSecret:          "primary-secret",
			webhookSecretAlternate: "",
			requestIsSigned:        false,
			requestSigningSecret:   "",
			wantErr:                true,
		},
		{
			name:                   "primary_and_alt/request_signature_primary/succeeds",
			webhookSecret:          "primary-secret",
			webhookSecretAlternate: "alt-secret",
			requestIsSigned:        true,
			requestSigningSecret:   "primary-secret",
			wantErr:                false,
		},
		{
			name:                   "primary_and_alt/request_signature_alt/succeeds",
			webhookSecret:          "primary-secret",
			webhookSecretAlternate: "alt-secret",
			requestIsSigned:        true,
			requestSigningSecret:   "alt-secret",
			wantErr:                false,
		},
		{
			name:                   "primary_and_alt/request_signature_invalid/fails",
			webhookSecret:          "primary-secret",
			webhookSecretAlternate: "alt-secret",
			requestIsSigned:        true,
			requestSigningSecret:   "invalid-secret",
			wantErr:                true,
		},
		{
			name:                   "primary_and_alt/request_signature_empty/fails",
			webhookSecret:          "primary-secret",
			webhookSecretAlternate: "alt-secret",
			requestIsSigned:        true,
			requestSigningSecret:   "",
			wantErr:                true,
		},
		{
			name:                   "primary_and_alt/request_signature_missing/fails",
			webhookSecret:          "primary-secret",
			webhookSecretAlternate: "alt-secret",
			requestIsSigned:        false,
			requestSigningSecret:   "",
			wantErr:                true,
		},
		{
			name:                   "alt_only/request_signature_primary/fails",
			webhookSecret:          "",
			webhookSecretAlternate: "alt-secret",
			requestIsSigned:        true,
			requestSigningSecret:   "primary-secret",
			wantErr:                true,
		},
		{
			name:                   "alt_only/request_signature_alt/succeeds",
			webhookSecret:          "",
			webhookSecretAlternate: "alt-secret",
			requestIsSigned:        true,
			requestSigningSecret:   "alt-secret",
			wantErr:                false,
		},
		{
			name:                   "alt_only/request_signature_invalid/fails",
			webhookSecret:          "",
			webhookSecretAlternate: "alt-secret",
			requestIsSigned:        true,
			requestSigningSecret:   "invalid-secret",
			wantErr:                true,
		},
		{
			name:                   "alt_only/request_signature_empty/fails",
			webhookSecret:          "",
			webhookSecretAlternate: "alt-secret",
			requestIsSigned:        true,
			requestSigningSecret:   "",
			wantErr:                true,
		},
		{
			name:                   "alt_only/request_signature_missing/fails",
			webhookSecret:          "",
			webhookSecretAlternate: "alt-secret",
			requestIsSigned:        false,
			requestSigningSecret:   "",
			wantErr:                true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			app := &GitHubApp{
				webhookSecret:          test.webhookSecret,
				webhookSecretAlternate: test.webhookSecretAlternate,
			}

			req, err := http.NewRequest("POST", "http://localhost/webhooks/github/app", bytes.NewReader(payload))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			if test.requestIsSigned {
				hash := hmac.New(sha256.New, []byte(test.requestSigningSecret))
				hash.Write(payload)
				signature := "sha256=" + hex.EncodeToString(hash.Sum(nil))
				req.Header.Set(github.SHA256SignatureHeader, signature)
			}

			got, err := app.validateWebhookPayload(req)
			if test.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, payload, got)
		})
	}
}

func TestHandleWebhookRequest_RejectsPayloadOverLimit(t *testing.T) {
	app := &GitHubApp{
		webhookSecret: "primary-secret",
	}

	body := io.LimitReader(ioutil.NewByteRepeater('x'), githubWebhookMaxPayloadSize+1)
	req, err := http.NewRequest("POST", "http://localhost/webhooks/github/app", body)
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")

	w := httptest.NewRecorder()
	app.handleWebhookRequest(w, req)
	require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
}
