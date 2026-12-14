// Package page serves the /debug/rpcz page for an rpcz.Tracker.
package page

import (
	_ "embed"
	"fmt"
	"html/template"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz"
)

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

type childRPC struct {
	ID           uint64
	Method, Peer string
	Age, Stalled time.Duration
}

//go:embed page.html
var pageHTML string

var pageTemplate = template.Must(template.New("rpcz").Funcs(template.FuncMap{
	"fields": func(f *log.Fields) []string {
		var parts []string
		f.Range(func(k, v string) { parts = append(parts, k+"="+v) })
		return parts
	},
	"ts":    func(t time.Time) string { return t.Format("15:04:05.000") },
	"tsus":  func(t time.Time) string { return t.Format("15:04:05.000000") },
	"since": func(start, t time.Time) string { return fmt.Sprintf("+%.6fs", t.Sub(start).Seconds()) },
	// The line before the kept items after the first two, if any weren't kept.
	"gap": func(i, kept int, total uint64) string {
		if i != rpcz.HistoryFirst || total == uint64(kept) {
			return ""
		}
		return fmt.Sprintf("  ... %d not kept\n", total-uint64(kept))
	},
	"dur": func(d time.Duration) string { return fmt.Sprintf("%.3fs", d.Seconds()) },
}).Parse(pageHTML))

// Handler serves the rpcz page for t. It only uses relative links so that it
// works behind tunnels and port-forwards.
//
// Query parameters: method=<full method> lists that method's RPCs (side=client
// selects client RPCs), and min_stalled=<duration> hides RPCs stalled for less
// than that.
func Handler(t *rpcz.Tracker) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		method := req.URL.Query().Get("method")
		side := rpcz.SideServer
		if req.URL.Query().Get("side") == string(rpcz.SideClient) {
			side = rpcz.SideClient
		}
		var minStalled time.Duration
		if v := req.URL.Query().Get("min_stalled"); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil {
				http.Error(w, "invalid min_stalled: "+err.Error(), http.StatusBadRequest)
				return
			}
			minStalled = d
		}
		type section struct {
			Title     string
			Summaries []*rpcz.MethodSummary
		}
		data := struct {
			Method      string
			Side        rpcz.Side
			HandlerName string
			Infos       []rpcz.Info
			Children    map[uint64][]childRPC
			Sections    []section
		}{Method: method, Side: side}
		if method == "" {
			var server, client []*rpcz.MethodSummary
			for _, s := range t.Summaries() {
				if s.Side == rpcz.SideServer {
					server = append(server, s)
				} else {
					client = append(client, s)
				}
			}
			data.Sections = []section{{"Server", server}, {"Client", client}}
		} else {
			infos := t.Snapshot()
			if side == rpcz.SideServer {
				data.HandlerName = handlerName(method)
			}
			data.Children = map[uint64][]childRPC{}
			for _, in := range infos {
				if in.ParentID != 0 {
					data.Children[in.ParentID] = append(data.Children[in.ParentID], childRPC{in.ID, in.Method, in.Peer, in.Age, in.Stalled})
				}
				if in.Method == method && in.Side == side && in.Stalled >= minStalled {
					data.Infos = append(data.Infos, in)
				}
			}
			sort.Slice(data.Infos, func(i, j int) bool {
				return data.Infos[i].Stalled > data.Infos[j].Stalled
			})
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := pageTemplate.Execute(w, data); err != nil {
			log.Warningf("rpcz: render page: %s", err)
		}
	})
}
