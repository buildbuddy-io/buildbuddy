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

const SideServer Side = "server"

const numShards = 64

var (
	defaultTracker = sync.OnceValue(func() *Tracker {
		t := New(nil)
		prometheus.MustRegister(t)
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
	peer   net.Addr
	// Zero if the RPC has no deadline.
	deadline time.Time
	tracker  *Tracker

	msgsIn, msgsOut atomic.Int64
	fields          atomic.Pointer[log.Fields]

	lastProgress atomic.Int64 // unix nanos

	// Outstanding stream calls. They are counters rather than phases because
	// a handler may Recv and Send from different goroutines.
	recvWaiting atomic.Int32
	sendBlocked atomic.Int32

	// Guards the handler-set phase.
	mu         sync.Mutex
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
	return serverHandler{t}
}

type serverHandler struct{ t *Tracker }

func (h serverHandler) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	r := &Record{
		id:      h.t.nextID.Add(1),
		method:  info.FullMethodName,
		side:    SideServer,
		tracker: h.t,
		phase:   PhaseRunning,
	}
	if p, ok := peer.FromContext(ctx); ok {
		r.peer = p.Addr
	}
	r.deadline, _ = ctx.Deadline()
	return context.WithValue(ctx, recordKey{}, r)
}

func (h serverHandler) HandleRPC(ctx context.Context, s stats.RPCStats) {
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

func (h serverHandler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (h serverHandler) HandleConn(context.Context, stats.ConnStats) {}

func (t *Tracker) insert(r *Record) {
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
	// Deadline is zero if the RPC has none.
	Deadline   time.Time
	DeadlineIn time.Duration
	MsgsIn     int64
	MsgsOut    int64
	Fields     *log.Fields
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
	phase, since := r.phase, r.phaseSince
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
	if r.sendBlocked.Load() > 0 {
		in.Phase = PhaseSending
	} else if r.recvWaiting.Load() > 0 {
		in.Phase = PhaseWaitingOnClient
	}
	if r.peer != nil {
		in.Peer = r.peer.String()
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

func summarize(infos []Info) []*methodSummary {
	byKey := map[methodKey]*methodSummary{}
	for _, in := range infos {
		k := methodKey{in.Side, in.Method}
		s := byKey[k]
		if s == nil {
			s = &methodSummary{Side: in.Side, Method: in.Method}
			byKey[k] = s
		}
		s.Active++
		s.OldestAge = max(s.OldestAge, in.Age)
		s.MaxStalled = max(s.MaxStalled, in.Stalled)
	}
	out := make([]*methodSummary, 0, len(byKey))
	for _, s := range byKey {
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

func splitMethod(full string) (service, method string) {
	service, method, _ = strings.Cut(strings.TrimPrefix(full, "/"), "/")
	return service, method
}

// Describe sends nothing: the series set is dynamic.
func (t *Tracker) Describe(chan<- *prometheus.Desc) {}

// Collect implements prometheus.Collector.
func (t *Tracker) Collect(ch chan<- prometheus.Metric) {
	for _, s := range summarize(t.Snapshot()) {
		service, method := splitMethod(s.Method)
		side := string(s.Side)
		ch <- prometheus.MustNewConstMetric(inflightDesc, prometheus.GaugeValue, float64(s.Active), side, service, method)
		ch <- prometheus.MustNewConstMetric(maxStalledDesc, prometheus.GaugeValue, s.MaxStalled.Seconds(), side, service, method)
	}
}

var pageTemplate = template.Must(template.New("rpcz").Funcs(template.FuncMap{
	"fields": func(f *log.Fields) string {
		var parts []string
		f.Range(func(k, v string) { parts = append(parts, k+"="+v) })
		return strings.Join(parts, " ")
	},
	"dur": func(d time.Duration) string { return d.Round(time.Millisecond).String() },
}).Parse(`<!DOCTYPE html>
<html><head><title>rpcz</title>
<style>body{font-family:monospace}td,th{padding:2px 10px;text-align:left}</style></head>
<body>
<h2><a href="?">rpcz</a>{{if .Method}}: {{.Method}}{{end}}</h2>
{{if .Method}}
<table>
<tr><th>id</th><th>age</th><th>stalled</th><th>phase</th><th>handler phase age</th><th>peer</th><th>deadline in</th><th>msgs in</th><th>msgs out</th><th>fields</th></tr>
{{range .Infos}}<tr><td>{{.ID}}</td><td>{{dur .Age}}</td><td>{{dur .Stalled}}</td><td>{{.Phase}}{{if ne .Phase .HandlerPhase}} (handler: {{.HandlerPhase}}){{end}}</td><td>{{dur .PhaseAge}}</td><td>{{.Peer}}</td><td>{{if not .Deadline.IsZero}}{{dur .DeadlineIn}}{{end}}</td><td>{{.MsgsIn}}</td><td>{{.MsgsOut}}</td><td>{{fields .Fields}}</td></tr>
{{end}}</table>
{{else}}
<table>
<tr><th>side</th><th>method</th><th>active</th><th>oldest</th><th>max stalled</th></tr>
{{range .Summaries}}<tr><td>{{.Side}}</td><td><a href="?method={{.Method}}">{{.Method}}</a></td><td>{{.Active}}</td><td>{{dur .OldestAge}}</td><td>{{dur .MaxStalled}}</td></tr>
{{end}}</table>
{{end}}
</body></html>
`))

// Handler serves the rpcz page. It only uses relative links so that it works
// behind tunnels and port-forwards.
//
// Query parameters: method=<full method> lists that method's RPCs, and
// min_stalled=<duration> hides RPCs stalled for less than that.
func (t *Tracker) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		method := req.URL.Query().Get("method")
		var minStalled time.Duration
		if v := req.URL.Query().Get("min_stalled"); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil {
				http.Error(w, "invalid min_stalled: "+err.Error(), http.StatusBadRequest)
				return
			}
			minStalled = d
		}
		infos := t.Snapshot()
		data := struct {
			Method    string
			Infos     []Info
			Summaries []*methodSummary
		}{Method: method}
		if method == "" {
			data.Summaries = summarize(infos)
		} else {
			for _, in := range infos {
				if in.Method == method && in.Stalled >= minStalled {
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
