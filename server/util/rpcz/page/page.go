// Package page serves the /debug/rpcz page for an rpcz.Tracker.
package page

import (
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
}).Parse(`{{define "help"}}<span class="help">?<span class="tip">{{.}}</span></span>{{end}}<!DOCTYPE html>
<html><head><title>rpcz</title>
<style>
body{font:13px system-ui,sans-serif;margin:16px 24px;color:#222}
a{color:#1a5fb4;text-decoration:none}a:hover{text-decoration:underline}
table{border-collapse:collapse;font:12px ui-monospace,monospace;margin-bottom:20px}
th{font:600 12px system-ui,sans-serif;text-align:left;background:#f1f3f5;border-bottom:1px solid #ccc;padding:5px 10px;white-space:nowrap;position:sticky;top:0;cursor:pointer;user-select:none}
th[data-dir=asc]::after{content:" \25B2";font-size:9px}th[data-dir=desc]::after{content:" \25BC";font-size:9px}
td{padding:4px 10px;border-bottom:1px solid #eee;vertical-align:top;white-space:nowrap}
tbody tr:hover td{background:#f7f9fb}
td.n,th.n{text-align:right}
td.wrap{white-space:normal;min-width:20em}
.f{white-space:nowrap;margin-right:1em}
.idle td{color:#aaa}
tr.logs td{background:#fafafa}
a.tl{text-decoration:none;font-size:14px}
th.nosort{cursor:default}
pre{margin:2px 0;white-space:pre-wrap;word-break:break-all}
.help{display:inline-block;position:relative;width:13px;height:13px;margin-left:4px;border:1px solid #999;border-radius:50%;color:#777;font:10px/13px system-ui,sans-serif;text-align:center;cursor:help;vertical-align:1px}
.tip{display:none;position:absolute;top:18px;left:-10px;z-index:1;width:26em;padding:8px 10px;border-radius:4px;background:#333;color:#fff;font:12px/1.45 system-ui,sans-serif;text-align:left;white-space:pre-line}
th.r .tip{left:auto;right:-10px}
.help:hover .tip{display:block}
</style>
<script>
// Sorts by the clicked column; a request's log row moves with it, and empty
// cells sort last.
function sortBy(ev){
  const th=ev.target.closest("th");
  if(!th||th.classList.contains("nosort")||ev.target.closest(".help"))return;
  const b=th.closest("table").tBodies[0],i=th.cellIndex,num=th.classList.contains("n");
  const dir=th.dataset.dir==="asc"?"desc":"asc";
  for(const h of th.parentNode.cells)delete h.dataset.dir;
  th.dataset.dir=dir;
  const groups=[];
  for(const r of [...b.rows]){if(r.classList.contains("logs"))groups[groups.length-1].push(r);else groups.push([r])}
  const key=g=>{const c=g[0].cells[i],t=c?c.textContent.trim():"";return t===""?null:num?parseFloat(t):t};
  groups.sort((x,y)=>{
    const a=key(x),c=key(y);
    if(a===null||c===null)return (a===null)-(c===null);
    const d=num?a-c:a.localeCompare(c);
    return dir==="asc"?d:-d;
  });
  for(const g of groups)b.append(...g);
}
function toggleHistory(a){const r=a.closest("tr").nextElementSibling;r.hidden=!r.hidden;a.textContent=r.hidden?"\u25B8":"\u25BE";return false}
</script></head>
<body>
<h2><a href="?">rpcz</a>{{if .Method}}: {{.Side}} {{.Method}}{{end}}</h2>
<p><a href="/debug/pprof/goroutine?debug=2">goroutine dump</a>{{if .HandlerName}}; search it for {{.HandlerName}}{{end}}</p>
{{if .Method}}
<table>
<thead onclick="sortBy(event)"><tr><th class="nosort">{{template "help" "Click an arrow to show the RPC's history: messages received and sent, phases set with rpcz.SetPhase, and lines logged with the RPC's context (each cut to 1 KiB). Each keeps its first 2 and last 16 entries."}}</th>
<th>started</th>
<th class="n">age{{template "help" "Time since the RPC started."}}</th>
{{if eq .Side "client"}}<th class="n">stalled{{template "help" "Time since the RPC last made progress: started, or sent or received a message."}}</th>
<th>phase{{template "help" "Always running for client RPCs: the call is in flight."}}</th>
{{else}}<th class="n">stalled{{template "help" "Time since the RPC last made progress: started, received or sent a message, or changed phase.\nAlways 0 while a stream is only waiting for the client's next message."}}</th>
<th>phase{{template "help" "running: in the handler.\nwaiting on client: a stream handler is blocked waiting for the client's next message.\nsending (flow control): a stream handler is blocked until the client reads what was already sent.\n\nAnything else was set by the handler with rpcz.SetPhase. While a stream call overrides it, the handler's phase is shown in parentheses."}}</th>{{end}}
<th class="n">phase age{{template "help" "Time since the handler last set its phase, or since the RPC started if it never did."}}</th>
<th>peer{{template "help" "Remote address of the client (server RPCs) or server (client RPCs)."}}</th>
<th class="n">deadline in{{template "help" "Time left before the RPC's deadline. Empty if it has none."}}</th>
<th class="n">msgs in</th>
<th class="n">msgs out</th>
<th class="r">fields{{template "help" "Log fields on the RPC's context, such as invocation and request IDs."}}</th>
<th class="r">in-flight client RPCs{{template "help" "Outgoing gRPC calls this RPC made that are still in flight."}}</th></tr></thead>
<tbody>
{{range $in := .Infos}}<tr id="rpc-{{.ID}}"><td>{{if or .Messages .PhaseChanges .Logs}}<a href="#" class="tl" title="history" onclick="return toggleHistory(this)">&#9656;</a>{{end}}</td><td>{{ts .Start}}</td><td class="n">{{dur .Age}}</td><td class="n">{{dur .Stalled}}</td><td>{{.Phase}}{{if ne .Phase .HandlerPhase}} ({{.HandlerPhase}}){{end}}</td><td class="n">{{dur .PhaseAge}}</td><td>{{.Peer}}</td><td class="n">{{if not .Deadline.IsZero}}{{dur .DeadlineIn}}{{end}}</td><td class="n">{{.MsgsIn}}</td><td class="n">{{.MsgsOut}}</td><td class="wrap">{{range fields .Fields}}<span class="f">{{.}}</span> {{end}}</td><td>{{range index $.Children .ID}}<a href="?side=client&amp;method={{.Method}}#rpc-{{.ID}}">{{.Method}}</a> -&gt; {{.Peer}} (age {{dur .Age}}, stalled {{dur .Stalled}})<br>{{end}}</td></tr>
{{if or .Messages .PhaseChanges .Logs}}<tr class="logs" hidden><td></td><td colspan="11"><pre>
{{- if .Messages}}messages: {{.TotalMessages}}
{{range $i, $m := .Messages}}{{gap $i (len $in.Messages) $in.TotalMessages}}  {{tsus .Time}} {{since $in.Start .Time}} {{if .Sent}}sent{{else}}recv{{end}} {{.Size}} B
{{end}}{{end}}
{{- if .PhaseChanges}}phase changes: {{.TotalPhaseChanges}}
{{range $i, $p := .PhaseChanges}}{{gap $i (len $in.PhaseChanges) $in.TotalPhaseChanges}}  {{tsus .Time}} {{since $in.Start .Time}} {{.Phase}}
{{end}}{{end}}
{{- if .Logs}}log lines: {{.TotalLogs}}
{{range $i, $l := .Logs}}{{gap $i (len $in.Logs) $in.TotalLogs}}  {{tsus .Time}} {{since $in.Start .Time}} {{.Level}} {{.Msg}}
{{end}}{{end}}</pre></td></tr>{{end}}
{{end}}</tbody></table>
{{else}}
{{range .Sections}}<h3>{{.Title}}</h3>
<table>
<thead onclick="sortBy(event)"><tr><th>method</th>
<th class="n">active{{template "help" "RPCs of this method in flight now."}}</th>
<th class="n">oldest{{template "help" "Age of the longest-running in-flight RPC."}}</th>
<th class="n r">max stalled{{template "help" "Longest time any in-flight RPC has gone without progress.\nServer streams only waiting for the client's next message count as 0."}}</th></tr></thead>
<tbody>
{{range .Summaries}}{{if .Active}}<tr><td><a href="?side={{.Side}}&amp;method={{.Method}}">{{.Method}}</a></td><td class="n">{{.Active}}</td><td class="n">{{dur .OldestAge}}</td><td class="n">{{dur .MaxStalled}}</td></tr>
{{else}}<tr class="idle"><td>{{.Method}}</td><td class="n">0</td><td></td><td></td></tr>{{end}}
{{end}}</tbody></table>
{{end}}
<p>A client stream that its caller abandoned without canceling it or reading it to the end stays listed under Client until its context is canceled. gRPC keeps such streams open too.</p>
{{end}}
</body></html>
`))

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
