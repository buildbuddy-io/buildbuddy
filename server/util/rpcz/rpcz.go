// Package rpcz tracks in-flight RPCs so that stuck ones can be found. It
// serves a /debug/rpcz page and exports per-method in-flight and max-stalled
// gauges.
package rpcz

import (
	"context"
	"html/template"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
)

var enabled = flag.Bool("rpcz.enabled", false, "Enables the /debug/rpcz in-flight RPC tracker.")

// Phases shown for streams blocked in a call; the default handler phase is
// PhaseRunning. Handlers can set their own with SetPhase.
const (
	PhaseRunning         = "running"
	PhaseWaitingOnClient = "waiting on client"
	PhaseSending         = "sending (flow control)"
)

type Side string

const (
	SideServer Side = "server"
	SideClient Side = "client"
)

const numShards = 64

var (
	defaultTracker = sync.OnceValue(func() *Tracker {
		t := New(nil)
		prometheus.MustRegister(t)
		MirrorLogs()
		return t
	})

	inflightDesc = prometheus.NewDesc(
		"buildbuddy_rpc_inflight",
		"Number of in-flight RPCs.",
		[]string{"side", "grpc_service", "grpc_method"}, nil)
	maxStalledDesc = prometheus.NewDesc(
		"buildbuddy_rpc_inflight_max_stalled_seconds",
		"Longest time since any in-flight RPC made progress. Streams blocked waiting on the client are not stalled.",
		[]string{"side", "grpc_service", "grpc_method"}, nil)
)

// Enabled returns whether the tracker is enabled by flag.
func Enabled() bool {
	return *enabled
}

// Default returns the process-wide tracker, registering its metrics on first
// use.
func Default() *Tracker {
	return defaultTracker()
}

type recordKey struct{}

type Record struct {
	id     uint64
	method string
	side   Side
	start  int64 // unix nanos
	// The server RPC this client RPC was made from, if any.
	parent *Record
	// Zero if the RPC has no deadline.
	deadline time.Time
	tracker  *Tracker

	msgsIn, msgsOut atomic.Int64
	fields          atomic.Pointer[log.Fields]
	// Allocated on the first mirrored log line; most RPCs never log.
	logs atomic.Pointer[logRing]

	lastProgress atomic.Int64 // unix nanos

	// Outstanding stream calls. They are counters rather than phases because
	// a handler may Recv and Send from different goroutines.
	recvWaiting atomic.Int32
	sendBlocked atomic.Int32

	// Guards peer and the handler-set phase. A client's peer is only known
	// after the RPC begins.
	mu         sync.Mutex
	peer       net.Addr
	phase      string
	phaseSince int64 // unix nanos

	// Guarded by the shard mutex.
	prev, next *Record
	inserted   bool
}

// SetPhase records what the RPC is currently doing and counts as progress.
// phase must be a static string. Nil-safe, so it can be called on the result
// of FromContext.
func (r *Record) SetPhase(phase string) {
	if r == nil {
		return
	}
	now := r.tracker.now().UnixNano()
	r.mu.Lock()
	r.phase = phase
	r.phaseSince = now
	r.mu.Unlock()
	r.lastProgress.Store(now)
}

const (
	logRingSize = 16
	maxLogBytes = 1 << 10
)

type logEntry struct {
	seq   uint64
	time  int64 // unix nanos
	level zerolog.Level
	msg   string
}

// logRing keeps the last logRingSize log lines of an RPC.
type logRing struct {
	slots     [logRingSize]atomic.Pointer[logEntry]
	total     atomic.Uint64
	firstTime atomic.Int64 // unix nanos
}

// MirrorLogs makes log.Ctx* lines logged with the context of a tracked RPC
// show up on that RPC's page.
func MirrorLogs() {
	log.SetCtxLogHook(mirrorLog)
}

func mirrorLog(ctx context.Context, level zerolog.Level, msg string) {
	r := FromContext(ctx)
	if r == nil {
		return
	}
	// Handlers may add fields after the interceptor stored them.
	r.fields.Store(log.ContextFields(ctx))
	r.appendLog(level, msg)
}

func (r *Record) appendLog(level zerolog.Level, msg string) {
	if len(msg) > maxLogBytes {
		msg = msg[:maxLogBytes] + "..."
	} else {
		// Don't pin the backing array of a larger string.
		msg = strings.Clone(msg)
	}
	ring := r.logs.Load()
	if ring == nil {
		r.logs.CompareAndSwap(nil, &logRing{})
		ring = r.logs.Load()
	}
	now := r.tracker.now().UnixNano()
	seq := ring.total.Add(1) - 1
	if seq == 0 {
		ring.firstTime.Store(now)
	}
	ring.slots[seq%logRingSize].Store(&logEntry{seq: seq, time: now, level: level, msg: msg})
}

// LogLine is a log line logged with an RPC's context.
type LogLine struct {
	Time  time.Time
	Level string
	Msg   string
}

// logLines returns the retained lines, oldest first, and how many earlier
// lines were dropped and when the first of them was logged.
func (r *Record) logLines() (lines []LogLine, dropped uint64, firstTime time.Time) {
	ring := r.logs.Load()
	if ring == nil {
		return nil, 0, time.Time{}
	}
	total := ring.total.Load()
	for seq := total - min(total, logRingSize); seq < total; seq++ {
		// A concurrent append may not have stored its entry yet, or a newer
		// one may have replaced the slot.
		e := ring.slots[seq%logRingSize].Load()
		if e == nil || e.seq != seq {
			continue
		}
		lines = append(lines, LogLine{time.Unix(0, e.time), e.level.String(), e.msg})
	}
	if total > logRingSize {
		dropped = total - logRingSize
		firstTime = time.Unix(0, ring.firstTime.Load())
	}
	return lines, dropped, firstTime
}

// FromContext returns the tracked RPC of ctx, or nil. Hot paths that set
// several phases can look it up once.
func FromContext(ctx context.Context) *Record {
	r, _ := ctx.Value(recordKey{}).(*Record)
	return r
}

// stalled is zero while the stream is only waiting on the client.
func (r *Record) stalled(now int64) time.Duration {
	if r.recvWaiting.Load() > 0 && r.sendBlocked.Load() == 0 {
		return 0
	}
	return time.Duration(now - r.lastProgress.Load())
}

type shard struct {
	mu   sync.Mutex
	head *Record
	_    [48]byte // Avoid false sharing between shard locks.
}

// Tracker tracks in-flight RPCs.
type Tracker struct {
	// If nil, real time is used and event timestamps from gRPC are reused
	// instead of reading the clock.
	clock  clockwork.Clock
	nextID atomic.Uint64
	shards [numShards]shard

	// Every method seen so far, so the gauges can report 0 for idle methods
	// instead of dropping their series. Copy-on-write: reads are lock-free.
	seen   atomic.Pointer[map[methodKey]struct{}]
	seenMu sync.Mutex
}

// New returns a tracker. A nil clock means real time.
func New(clock clockwork.Clock) *Tracker {
	return &Tracker{clock: clock}
}

func (t *Tracker) now() time.Time {
	if t.clock == nil {
		return time.Now()
	}
	return t.clock.Now()
}

// at returns the unix nanos to use for an event gRPC already timestamped.
func (t *Tracker) at(event time.Time) int64 {
	if t.clock == nil {
		return event.UnixNano()
	}
	return t.clock.Now().UnixNano()
}

// SetPhase is FromContext(ctx).SetPhase(phase). It does nothing if ctx has no
// tracked RPC.
func SetPhase(ctx context.Context, phase string) {
	FromContext(ctx).SetPhase(phase)
}

func (t *Tracker) shardFor(r *Record) *shard {
	return &t.shards[r.id%numShards]
}

// ServerOptions returns the options that track server RPCs. The interceptors
// should be installed after any that enrich the context's log fields.
func (t *Tracker) ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.StatsHandler(t.StatsHandler()),
		grpc.ChainUnaryInterceptor(t.unaryInterceptor),
		grpc.ChainStreamInterceptor(t.streamInterceptor),
	}
}

// StatsHandler returns the server-side stats handler that creates and tracks
// the RPC records.
func (t *Tracker) StatsHandler() stats.Handler {
	return handler{t, SideServer}
}

// ClientStatsHandler returns the client-side stats handler. Client RPCs made
// with the context of a tracked server RPC are linked to it. It should be
// registered after other stats handlers on the connection.
func (t *Tracker) ClientStatsHandler() stats.Handler {
	return handler{t, SideClient}
}

type handler struct {
	t    *Tracker
	side Side
}

func (h handler) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	r := &Record{
		id:      h.t.nextID.Add(1),
		method:  info.FullMethodName,
		side:    h.side,
		tracker: h.t,
		phase:   PhaseRunning,
	}
	if h.side == SideServer {
		if p, ok := peer.FromContext(ctx); ok {
			r.peer = p.Addr
		}
	} else {
		// The record is only in the returned ctx, so handlers still see the
		// server RPC's record.
		r.parent = FromContext(ctx)
	}
	r.deadline, _ = ctx.Deadline()
	return context.WithValue(ctx, recordKey{}, r)
}

func (h handler) HandleRPC(ctx context.Context, s stats.RPCStats) {
	r := FromContext(ctx)
	if r == nil {
		return
	}
	switch ev := s.(type) {
	case *stats.Begin:
		// Inserted here rather than at TagRPC: gRPC tags unknown methods but
		// never ends them.
		now := h.t.at(ev.BeginTime)
		r.start, r.phaseSince = now, now
		r.lastProgress.Store(now)
		h.t.insert(r)
	case *stats.OutHeader:
		if h.side == SideClient && ev.RemoteAddr != nil {
			r.mu.Lock()
			r.peer = ev.RemoteAddr
			r.mu.Unlock()
		}
	case *stats.InPayload:
		r.lastProgress.Store(h.t.at(ev.RecvTime))
		r.msgsIn.Add(1)
	case *stats.OutPayload:
		r.lastProgress.Store(h.t.at(ev.SentTime))
		r.msgsOut.Add(1)
	case *stats.End:
		h.t.remove(r)
	}
}

func (h handler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (h handler) HandleConn(context.Context, stats.ConnStats) {}

func (t *Tracker) markSeen(r *Record) {
	k := methodKey{r.side, r.method}
	if m := t.seen.Load(); m != nil {
		if _, ok := (*m)[k]; ok {
			return
		}
	}
	t.seenMu.Lock()
	defer t.seenMu.Unlock()
	old := t.seen.Load()
	next := map[methodKey]struct{}{k: {}}
	if old != nil {
		for k := range *old {
			next[k] = struct{}{}
		}
	}
	t.seen.Store(&next)
}

func (t *Tracker) insert(r *Record) {
	t.markSeen(r)
	s := t.shardFor(r)
	s.mu.Lock()
	defer s.mu.Unlock()
	r.next = s.head
	if s.head != nil {
		s.head.prev = r
	}
	s.head = r
	r.inserted = true
}

func (t *Tracker) remove(r *Record) {
	s := t.shardFor(r)
	s.mu.Lock()
	defer s.mu.Unlock()
	if !r.inserted {
		return
	}
	if r.prev != nil {
		r.prev.next = r.next
	} else {
		s.head = r.next
	}
	if r.next != nil {
		r.next.prev = r.prev
	}
	r.prev, r.next, r.inserted = nil, nil, false
}

func (t *Tracker) unaryInterceptor(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if r := FromContext(ctx); r != nil {
		r.fields.Store(log.ContextFields(ctx))
	}
	return handler(ctx, req)
}

func (t *Tracker) streamInterceptor(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	r := FromContext(ss.Context())
	if r == nil {
		return handler(srv, ss)
	}
	r.fields.Store(log.ContextFields(ss.Context()))
	return handler(srv, &trackedStream{ServerStream: ss, r: r})
}

// trackedStream records which calls are blocked. Progress is recorded by the
// stats handler.
type trackedStream struct {
	grpc.ServerStream
	r *Record
}

func (s *trackedStream) RecvMsg(m any) error {
	s.r.recvWaiting.Add(1)
	defer s.r.recvWaiting.Add(-1)
	return s.ServerStream.RecvMsg(m)
}

func (s *trackedStream) SendMsg(m any) error {
	s.r.sendBlocked.Add(1)
	defer s.r.sendBlocked.Add(-1)
	return s.ServerStream.SendMsg(m)
}

// Info is a point-in-time copy of an in-flight RPC.
type Info struct {
	ID      uint64
	Method  string
	Side    Side
	Age     time.Duration
	Stalled time.Duration
	// Phase is "sending (flow control)" or "waiting on client" while a stream
	// call is blocked, and the handler-set phase otherwise.
	Phase string
	// HandlerPhase is the phase last set with SetPhase, and PhaseAge how long
	// ago.
	HandlerPhase string
	PhaseAge     time.Duration
	Peer         string
	// ParentID is the ID of the server RPC a client RPC was made from, or 0.
	ParentID uint64
	// Deadline is zero if the RPC has none.
	Deadline   time.Time
	DeadlineIn time.Duration
	MsgsIn     int64
	MsgsOut    int64
	Fields     *log.Fields
	// Logs are the lines logged with the RPC's context, oldest first.
	// DroppedLogs earlier lines were evicted, the first at FirstLogTime.
	Logs         []LogLine
	DroppedLogs  uint64
	FirstLogTime time.Time
}

// Snapshot returns all in-flight RPCs.
func (t *Tracker) Snapshot() []Info {
	now := t.now()
	var recs []*Record
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		for r := s.head; r != nil; r = r.next {
			recs = append(recs, r)
		}
		s.mu.Unlock()
	}
	out := make([]Info, len(recs))
	for i, r := range recs {
		out[i] = r.info(now)
	}
	return out
}

func (r *Record) info(now time.Time) Info {
	n := now.UnixNano()
	r.mu.Lock()
	phase, since, peer := r.phase, r.phaseSince, r.peer
	r.mu.Unlock()
	in := Info{
		ID:           r.id,
		Method:       r.method,
		Side:         r.side,
		Age:          time.Duration(n - r.start),
		Stalled:      r.stalled(n),
		Phase:        phase,
		HandlerPhase: phase,
		PhaseAge:     time.Duration(n - since),
		Deadline:     r.deadline,
		MsgsIn:       r.msgsIn.Load(),
		MsgsOut:      r.msgsOut.Load(),
		Fields:       r.fields.Load(),
	}
	in.Logs, in.DroppedLogs, in.FirstLogTime = r.logLines()
	if r.sendBlocked.Load() > 0 {
		in.Phase = PhaseSending
	} else if r.recvWaiting.Load() > 0 {
		in.Phase = PhaseWaitingOnClient
	}
	if peer != nil {
		in.Peer = peer.String()
	}
	if r.parent != nil {
		in.ParentID = r.parent.id
	}
	if !r.deadline.IsZero() {
		in.DeadlineIn = r.deadline.Sub(now)
	}
	return in
}

type methodKey struct {
	side   Side
	method string
}

type methodSummary struct {
	Side       Side
	Method     string
	Active     int
	OldestAge  time.Duration
	MaxStalled time.Duration
}

type summaries map[methodKey]*methodSummary

func (m summaries) add(side Side, method string, age, stalled time.Duration) {
	k := methodKey{side, method}
	s := m[k]
	if s == nil {
		s = &methodSummary{Side: side, Method: method}
		m[k] = s
	}
	s.Active++
	s.OldestAge = max(s.OldestAge, age)
	s.MaxStalled = max(s.MaxStalled, stalled)
}

func (m summaries) sorted() []*methodSummary {
	out := make([]*methodSummary, 0, len(m))
	for _, s := range m {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Method != out[j].Method {
			return out[i].Method < out[j].Method
		}
		return out[i].Side < out[j].Side
	})
	return out
}

// summarizeActive summarizes in-flight RPCs by method without building an
// Info per RPC or copying log rings; it only reads atomics under each shard
// lock.
func (t *Tracker) summarizeActive() summaries {
	n := t.now().UnixNano()
	m := summaries{}
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		for r := s.head; r != nil; r = r.next {
			m.add(r.side, r.method, time.Duration(n-r.start), r.stalled(n))
		}
		s.mu.Unlock()
	}
	return m
}

func splitMethod(full string) (service, method string) {
	service, method, _ = strings.Cut(strings.TrimPrefix(full, "/"), "/")
	return service, method
}

// Describe sends nothing: the series set is dynamic.
func (t *Tracker) Describe(chan<- *prometheus.Desc) {}

// Collect implements prometheus.Collector.
func (t *Tracker) Collect(ch chan<- prometheus.Metric) {
	m := t.summarizeActive()
	if seen := t.seen.Load(); seen != nil {
		for k := range *seen {
			if m[k] == nil {
				m[k] = &methodSummary{Side: k.side, Method: k.method}
			}
		}
	}
	for _, s := range m.sorted() {
		service, method := splitMethod(s.Method)
		side := string(s.Side)
		ch <- prometheus.MustNewConstMetric(inflightDesc, prometheus.GaugeValue, float64(s.Active), side, service, method)
		ch <- prometheus.MustNewConstMetric(maxStalledDesc, prometheus.GaugeValue, s.MaxStalled.Seconds(), side, service, method)
	}
}

// handlerName is the generated gRPC handler function to look for in a
// goroutine dump: _<Service>_<Method>_Handler, Service being the last
// component of the service name.
func handlerName(full string) string {
	service, method := splitMethod(full)
	if i := strings.LastIndex(service, "."); i >= 0 {
		service = service[i+1:]
	}
	return "_" + service + "_" + method + "_Handler"
}

type childRPC struct {
	Method, Peer string
	Age, Stalled time.Duration
}

var pageTemplate = template.Must(template.New("rpcz").Funcs(template.FuncMap{
	"fields": func(f *log.Fields) string {
		var parts []string
		f.Range(func(k, v string) { parts = append(parts, k+"="+v) })
		return strings.Join(parts, " ")
	},
	"ts":  func(t time.Time) string { return t.Format("15:04:05.000") },
	"dur": func(d time.Duration) string { return d.Round(time.Millisecond).String() },
}).Parse(`<!DOCTYPE html>
<html><head><title>rpcz</title>
<style>body{font-family:monospace}td,th{padding:2px 10px;text-align:left}</style></head>
<body>
<h2><a href="?">rpcz</a>{{if .Method}}: {{.Side}} {{.Method}}{{end}}</h2>
<p><a href="/debug/pprof/goroutine?debug=2">goroutine dump</a>{{if .HandlerName}}; search it for {{.HandlerName}}{{end}}</p>
{{if .Method}}
<table>
<tr><th>id</th><th>age</th><th>stalled</th><th>phase</th><th>handler phase age</th><th>peer</th><th>deadline in</th><th>msgs in</th><th>msgs out</th><th>fields</th><th>in-flight client RPCs</th></tr>
{{range .Infos}}<tr><td>{{.ID}}</td><td>{{dur .Age}}</td><td>{{dur .Stalled}}</td><td>{{.Phase}}{{if ne .Phase .HandlerPhase}} (handler: {{.HandlerPhase}}){{end}}</td><td>{{dur .PhaseAge}}</td><td>{{.Peer}}</td><td>{{if not .Deadline.IsZero}}{{dur .DeadlineIn}}{{end}}</td><td>{{.MsgsIn}}</td><td>{{.MsgsOut}}</td><td>{{fields .Fields}}</td><td>{{range index $.Children .ID}}{{.Method}} -&gt; {{.Peer}} (age {{dur .Age}}, stalled {{dur .Stalled}})<br>{{end}}</td></tr>
{{if .Logs}}<tr><td></td><td colspan="10"><pre>{{if .DroppedLogs}}{{.DroppedLogs}} earlier lines dropped ({{ts .FirstLogTime}} to {{ts (index .Logs 0).Time}})
{{end}}{{range .Logs}}{{ts .Time}} {{.Level}} {{.Msg}}
{{end}}</pre></td></tr>{{end}}
{{end}}</table>
{{else}}
{{range .Sections}}<h3>{{.Title}}</h3>
<table>
<tr><th>method</th><th>active</th><th>oldest</th><th>max stalled</th></tr>
{{range .Summaries}}<tr><td><a href="?side={{.Side}}&amp;method={{.Method}}">{{.Method}}</a></td><td>{{.Active}}</td><td>{{dur .OldestAge}}</td><td>{{dur .MaxStalled}}</td></tr>
{{end}}</table>
{{end}}
<p>gRPC never ends client streams that the caller abandoned without canceling or draining them, so those stay listed under Client and keep their parent server RPC from being freed.</p>
{{end}}
</body></html>
`))

// Handler serves the rpcz page. It only uses relative links so that it works
// behind tunnels and port-forwards.
//
// Query parameters: method=<full method> lists that method's RPCs (side=client
// selects client RPCs), and min_stalled=<duration> hides RPCs stalled for less
// than that.
func (t *Tracker) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		method := req.URL.Query().Get("method")
		side := SideServer
		if req.URL.Query().Get("side") == string(SideClient) {
			side = SideClient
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
			Summaries []*methodSummary
		}
		data := struct {
			Method      string
			Side        Side
			HandlerName string
			Infos       []Info
			Children    map[uint64][]childRPC
			Sections    []section
		}{Method: method, Side: side}
		if method == "" {
			var server, client []*methodSummary
			for _, s := range t.summarizeActive().sorted() {
				if s.Side == SideServer {
					server = append(server, s)
				} else {
					client = append(client, s)
				}
			}
			data.Sections = []section{{"Server", server}, {"Client", client}}
		} else {
			infos := t.Snapshot()
			if side == SideServer {
				data.HandlerName = handlerName(method)
			}
			data.Children = map[uint64][]childRPC{}
			for _, in := range infos {
				if in.ParentID != 0 {
					data.Children[in.ParentID] = append(data.Children[in.ParentID], childRPC{in.Method, in.Peer, in.Age, in.Stalled})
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
