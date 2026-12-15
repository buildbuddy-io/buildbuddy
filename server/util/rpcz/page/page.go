// Package page has the rendering logic and html template for the /debug/rpcz page.
package page

import (
	_ "embed"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/tracker"
)

//go:embed page.html
var pageHTML string

var pageTemplate = template.Must(template.New("rpcz").Funcs(template.FuncMap{
	"fields": fieldStrings,
	"ts":     func(t time.Time) string { return t.Format("15:04:05.000") },
	"tsus":   func(t time.Time) string { return t.Format("15:04:05.000000") },
	"since":  func(start, t time.Time) string { return fmt.Sprintf("+%.6fs", t.Sub(start).Seconds()) },
	"gap":    gapLine,
	"dur":    func(d time.Duration) string { return fmt.Sprintf("%.3fs", d.Seconds()) },
}).Parse(pageHTML))

// Handler serves the rpcz page for t. It only uses relative links so that it
// works behind tunnels and port-forwards.
//
// Query parameters: method=<full method> lists that method's RPCs (side=client
// selects client RPCs), and min_stalled=<duration> hides RPCs stalled for less
// than that.
func Handler(t *tracker.Tracker) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		q, err := parseQuery(req.URL.Query())
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var data pageData
		if q.method == "" {
			data = summaryPage(t.Summaries())
		} else {
			data = methodPage(t.Snapshot(), q)
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := pageTemplate.Execute(w, data); err != nil {
			log.Warningf("rpcz: render page: %s", err)
		}
	})
}

type query struct {
	method     string
	side       tracker.Side
	minStalled time.Duration
}

func parseQuery(v url.Values) (query, error) {
	q := query{method: v.Get("method"), side: tracker.SideServer}
	if v.Get("side") == string(tracker.SideClient) {
		q.side = tracker.SideClient
	}
	if s := v.Get("min_stalled"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil {
			return query{}, fmt.Errorf("invalid min_stalled: %w", err)
		}
		q.minStalled = d
	}
	return q, nil
}

type pageData struct {
	// Set on the summary page.
	Sections []section

	// Set on a method's page.
	Method      string
	Side        tracker.Side
	HandlerName string
	Infos       []tracker.Info
	Children    map[uint64][]childRPC
}

type section struct {
	Title     string
	Summaries []*tracker.MethodSummary
}

type childRPC struct {
	ID           uint64
	Method, Peer string
	Age, Stalled time.Duration
}

func summaryPage(summaries []*tracker.MethodSummary) pageData {
	var server, client []*tracker.MethodSummary
	for _, s := range summaries {
		if s.Side == tracker.SideServer {
			server = append(server, s)
		} else {
			client = append(client, s)
		}
	}
	return pageData{Sections: []section{{"Server", server}, {"Client", client}}}
}

// methodPage lists q's RPCs, most stalled first, with the client RPCs each one
// made.
func methodPage(infos []tracker.Info, q query) pageData {
	data := pageData{Method: q.method, Side: q.side, Children: map[uint64][]childRPC{}}
	if q.side == tracker.SideServer {
		data.HandlerName = handlerName(q.method)
	}
	for _, in := range infos {
		if in.ParentID != 0 {
			data.Children[in.ParentID] = append(data.Children[in.ParentID], childRPC{in.ID, in.Method, in.Peer, in.Age, in.Stalled})
		}
		if in.Method == q.method && in.Side == q.side && in.Stalled >= q.minStalled {
			data.Infos = append(data.Infos, in)
		}
	}
	sort.Slice(data.Infos, func(i, j int) bool {
		return data.Infos[i].Stalled > data.Infos[j].Stalled
	})
	return data
}

// handlerName is the generated gRPC handler function to look for in a
// goroutine dump: _<Service>_<Method>_Handler, Service being the last
// component of the service name.
func handlerName(full string) string {
	service, method, _ := strings.Cut(strings.TrimPrefix(full, "/"), "/")
	if i := strings.LastIndex(service, "."); i >= 0 {
		service = service[i+1:]
	}
	return "_" + service + "_" + method + "_Handler"
}

func fieldStrings(f *log.Fields) []string {
	var parts []string
	f.Range(func(k, v string) { parts = append(parts, k+"="+v) })
	return parts
}

// gapLine goes before history item i: after the first tracker.HistoryFirst items,
// if any weren't kept.
func gapLine(i, kept int, total uint64) string {
	if i != tracker.HistoryFirst || total == uint64(kept) {
		return ""
	}
	return fmt.Sprintf("  ... %d not kept\n", total-uint64(kept))
}
