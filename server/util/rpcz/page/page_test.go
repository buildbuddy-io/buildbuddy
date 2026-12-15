package page_test

import (
	"context"
	"fmt"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/page"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/tracker"
	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/html"
)

type env struct {
	tr    *tracker.Tracker
	clock *clockwork.FakeClock
}

func newEnv() *env {
	clock := clockwork.NewFakeClock()
	return &env{tracker.New(clock), clock}
}

// begin starts an RPC and returns its context and ID. A client RPC begun from
// a server RPC's context is that RPC's child.
func (e *env) begin(t *testing.T, ctx context.Context, side tracker.Side, method string) (context.Context, uint64) {
	ctx, r := e.tr.NewRecord(ctx, method, side)
	r.Begin(time.Now())
	var id uint64
	for _, in := range e.tr.Snapshot() {
		id = max(id, in.ID)
	}
	return ctx, id
}

func (e *env) get(t *testing.T, url string) string {
	rec := httptest.NewRecorder()
	page.Handler(e.tr).ServeHTTP(rec, httptest.NewRequest("GET", url, nil))
	require.Equal(t, 200, rec.Code, rec.Body.String())
	requireBalancedTags(t, rec.Body.String())
	return rec.Body.String()
}

// requireBalancedTags fails unless every non-void element in s is closed, in
// order. html.Parse accepts anything, so it can't catch a broken template.
func requireBalancedTags(t *testing.T, s string) {
	t.Helper()
	void := map[string]bool{"br": true, "meta": true, "link": true, "img": true, "input": true, "hr": true}
	var open []string
	z := html.NewTokenizer(strings.NewReader(s))
	for {
		switch z.Next() {
		case html.ErrorToken:
			require.ErrorIs(t, z.Err(), io.EOF)
			require.Empty(t, open, "unclosed elements")
			return
		case html.StartTagToken:
			name, _ := z.TagName()
			if !void[string(name)] {
				open = append(open, string(name))
			}
		case html.EndTagToken:
			name, _ := z.TagName()
			require.NotEmpty(t, open, "</%s> closes nothing", name)
			require.Equal(t, open[len(open)-1], string(name), "mismatched end tag")
			open = open[:len(open)-1]
		case html.TextToken, html.SelfClosingTagToken, html.CommentToken, html.DoctypeToken:
		}
	}
}

// requireInOrder fails unless each of subs is in s, after the one before it.
func requireInOrder(t *testing.T, s string, subs ...string) {
	t.Helper()
	pos := 0
	for _, sub := range subs {
		i := strings.Index(s[pos:], sub)
		require.GreaterOrEqual(t, i, 0, "%q not found after offset %d in:\n%s", sub, pos, s)
		pos += i + len(sub)
	}
}

func row(id uint64) string { return fmt.Sprintf(`id="rpc-%d"`, id) }

func TestSummaryPage(t *testing.T) {
	e := newEnv()
	e.begin(t, context.Background(), tracker.SideServer, "/a.B/Server")
	e.begin(t, context.Background(), tracker.SideClient, "/a.B/Client")
	idleCtx, _ := e.begin(t, context.Background(), tracker.SideServer, "/a.B/Idle")
	tracker.FromContext(idleCtx).End(true)

	body := e.get(t, "/debug/rpcz")
	requireInOrder(t, body,
		"<h3>Server</h3>", `href="?side=server&amp;method=%2fa.B%2fServer"`,
		"<h3>Client</h3>", `href="?side=client&amp;method=%2fa.B%2fClient"`)
	// Methods seen since startup stay listed, without a link, once idle.
	requireInOrder(t, body, `<tr class="idle">`, `<td>/a.B/Idle</td>`, `<td class="n">0</td>`)
}

func TestMethodPageListsMostStalledFirst(t *testing.T) {
	e := newEnv()
	_, oldest := e.begin(t, context.Background(), tracker.SideServer, "/a.B/C")
	e.clock.Advance(time.Minute)
	_, newest := e.begin(t, context.Background(), tracker.SideServer, "/a.B/C")
	e.clock.Advance(time.Second)
	_, otherMethod := e.begin(t, context.Background(), tracker.SideServer, "/a.B/Other")
	_, clientSide := e.begin(t, context.Background(), tracker.SideClient, "/a.B/C")

	body := e.get(t, "/debug/rpcz?method=/a.B/C")
	requireInOrder(t, body, row(oldest), row(newest))
	require.NotContains(t, body, row(otherMethod))
	require.NotContains(t, body, row(clientSide))

	body = e.get(t, "/debug/rpcz?method=/a.B/C&min_stalled=30s")
	require.Contains(t, body, row(oldest))
	require.NotContains(t, body, row(newest))

	body = e.get(t, "/debug/rpcz?side=client&method=/a.B/C")
	require.Contains(t, body, row(clientSide))
	require.NotContains(t, body, row(oldest))
}

func TestMethodPageLinksChildRPCs(t *testing.T) {
	e := newEnv()
	parentCtx, parent := e.begin(t, context.Background(), tracker.SideServer, "/a.B/Parent")
	_, child := e.begin(t, parentCtx, tracker.SideClient, "/a.B/Child")
	tracker.SetPhase(parentCtx, "calling child")

	body := e.get(t, "/debug/rpcz?method=/a.B/Parent")
	requireInOrder(t, body, row(parent), fmt.Sprintf(`href="?side=client&amp;method=%%2fa.B%%2fChild#rpc-%d"`, child), "</tr>")
}

func TestMethodPageShowsHandlerNameForServerRPCs(t *testing.T) {
	e := newEnv()
	const method = "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs"
	const handler = "_ContentAddressableStorage_FindMissingBlobs_Handler"

	body := e.get(t, "/debug/rpcz?method="+method)
	require.Contains(t, body, handler)
	require.Contains(t, body, "/debug/pprof/goroutine?debug=2")
	require.NotContains(t, e.get(t, "/debug/rpcz?side=client&method="+method), handler)
}

func TestMethodPageShowsGapInHistory(t *testing.T) {
	for _, tc := range []struct {
		msgs    int
		wantGap string
	}{
		{msgs: tracker.HistoryFirst + tracker.HistoryLast},
		{msgs: tracker.HistoryFirst + tracker.HistoryLast + 5, wantGap: "  ... 5 not kept\n"},
	} {
		t.Run(fmt.Sprint(tc.msgs), func(t *testing.T) {
			e := newEnv()
			ctx, _ := e.begin(t, context.Background(), tracker.SideServer, "/a.B/C")
			for i := 1; i <= tc.msgs; i++ {
				tracker.FromContext(ctx).Received(time.Now(), i)
			}

			body := e.get(t, "/debug/rpcz?method=/a.B/C")
			require.Contains(t, body, fmt.Sprintf("messages: %d\n", tc.msgs))
			if tc.wantGap == "" {
				require.NotContains(t, body, "not kept")
				return
			}
			first := fmt.Sprintf("recv %d B", tracker.HistoryFirst)
			last := fmt.Sprintf("recv %d B", tc.msgs-tracker.HistoryLast+1)
			requireInOrder(t, body, first, tc.wantGap, last)
		})
	}
}

func TestInvalidMinStalled(t *testing.T) {
	rec := httptest.NewRecorder()
	page.Handler(tracker.New(nil)).ServeHTTP(rec, httptest.NewRequest("GET", "/debug/rpcz?min_stalled=bogus", nil))
	require.Equal(t, 400, rec.Code)
}
