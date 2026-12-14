// Package rpcz tracks in-flight RPCs so that stuck ones can be found. It
// serves a /debug/rpcz page and exports per-method in-flight and max-stalled
// gauges.
package rpcz

import (
	"context"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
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

// Bounds the methods remembered for idle rows and zero-valued gauges.
const maxSeen = 1000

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

func Enabled() bool {
	return *enabled
}

// Default returns the process-wide tracker, registering its metrics on first
// use.
func Default() *Tracker {
	return defaultTracker()
}

type recordKey struct{}

// Record is the tracker's state for one in-flight RPC: a row on the rpcz page.
// It lives in the RPC's context from when gRPC tags the RPC until it ends.
type Record struct {
	id     uint64
	method string
	side   Side
	start  int64 // unix nanos
	// For client RPCs, the ID of the server RPC it was made from. 0 for server
	// RPCs and client RPCs made outside one.
	parentID uint64
	deadline time.Time
	tracker  *Tracker
	// Atomic because a client's peer is only known after the RPC begins.
	peer   atomic.Pointer[net.Addr]
	fields atomic.Pointer[log.Fields]

	lastProgress     atomic.Int64 // unix nanos
	recvWaitingCount atomic.Int32
	sendBlockedCount atomic.Int32

	msgsIn, msgsOut atomic.Int64
	msgs            history[Message]
	// Allocated on first use; most RPCs never set a phase or log.
	phases atomic.Pointer[history[PhaseChange]]
	logs   atomic.Pointer[history[LogLine]]

	links listLinks
}

// listLinks are a Record's place in its shard's list of in-flight RPCs.
// Guarded by the shard mutex.
type listLinks struct {
	prev, next *Record
	inserted   bool
}

// SetPhase records what the RPC is currently doing, such as "waiting for
// task to be scheduled", and counts as progress. Use a constant: recent
// phases are kept for the page, so building one per call costs an allocation
// and memory; put dynamic detail in a log line. Nil-safe, so it can be called
// on the result of FromContext.
func (r *Record) SetPhase(phase string) {
	if r == nil {
		return
	}
	now := r.tracker.now()
	loadOrNew(&r.phases).push(PhaseChange{now, phase})
	r.lastProgress.Store(now.UnixNano())
}

// currentPhase is PhaseRunning since the start if the handler never set one.
func (r *Record) currentPhase(changes []PhaseChange) (phase string, since time.Time) {
	if len(changes) == 0 {
		return PhaseRunning, time.Unix(0, r.start)
	}
	last := changes[len(changes)-1]
	return last.Phase, last.Time
}

// Each history keeps its first HistoryFirst and last HistoryLast entries.
const (
	HistoryFirst = 2
	HistoryLast  = 16
)

// history keeps the first and the last items pushed, and how many were pushed
// in total. Safe for concurrent use.
type history[T any] struct {
	mu    sync.Mutex
	total uint64
	first [HistoryFirst]T
	// Allocated once first is full, so short histories, such as a unary RPC's
	// two messages, don't allocate it.
	last *[HistoryLast]T
}

func (h *history[T]) push(v T) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.total < HistoryFirst {
		h.first[h.total] = v
	} else {
		if h.last == nil {
			h.last = new([HistoryLast]T)
		}
		h.last[(h.total-HistoryFirst)%HistoryLast] = v
	}
	h.total++
}

// snapshot returns the kept items, oldest first; those between the first and
// the last ones weren't kept. Nil-safe.
func (h *history[T]) snapshot() (items []T, total uint64) {
	if h == nil {
		return nil, 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	items = append(items, h.first[:min(h.total, HistoryFirst)]...)
	for seq := max(h.total, HistoryFirst+HistoryLast) - HistoryLast; seq < h.total; seq++ {
		items = append(items, h.last[(seq-HistoryFirst)%HistoryLast])
	}
	return items, h.total
}

func loadOrNew[T any](p *atomic.Pointer[T]) *T {
	if v := p.Load(); v != nil {
		return v
	}
	p.CompareAndSwap(nil, new(T))
	return p.Load()
}

type Message struct {
	Time time.Time
	Sent bool
	Size int
}

type PhaseChange struct {
	Time  time.Time
	Phase string
}

type LogLine struct {
	Time  time.Time
	Level string
	Msg   string
}

const maxLogBytes = 1 << 10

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
	if len(msg) > maxLogBytes {
		msg = msg[:maxLogBytes] + "..."
	} else {
		// Don't pin the backing array of a larger string.
		msg = strings.Clone(msg)
	}
	loadOrNew(&r.logs).push(LogLine{r.tracker.now(), level.String(), msg})
}

// FromContext returns the tracked RPC of ctx, or nil. Hot paths that set
// several phases can look it up once.
func FromContext(ctx context.Context) *Record {
	r, _ := ctx.Value(recordKey{}).(*Record)
	return r
}

// stalled is zero while the stream is only waiting on the client.
func (r *Record) stalled(now int64) time.Duration {
	if r.recvWaitingCount.Load() > 0 && r.sendBlockedCount.Load() == 0 {
		return 0
	}
	return time.Duration(now - r.lastProgress.Load())
}

type shard struct {
	mu   sync.Mutex
	head *Record
	_    [48]byte // Avoid false sharing between shard locks.
}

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
	}
	if h.side == SideServer {
		if p, ok := peer.FromContext(ctx); ok {
			r.peer.Store(&p.Addr)
		}
	} else {
		// The record is only in the returned ctx, so handlers still see the
		// server RPC's record.
		if parent := FromContext(ctx); parent != nil {
			r.parentID = parent.id
		}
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
		r.start = now
		r.lastProgress.Store(now)
		h.t.insert(r)
	case *stats.OutHeader:
		if h.side == SideClient && ev.RemoteAddr != nil {
			addr := ev.RemoteAddr
			r.peer.Store(&addr)
		}
	case *stats.InPayload:
		now := h.t.at(ev.RecvTime)
		r.lastProgress.Store(now)
		r.msgsIn.Add(1)
		r.msgs.push(Message{time.Unix(0, now), false, ev.Length})
	case *stats.OutPayload:
		now := h.t.at(ev.SentTime)
		r.lastProgress.Store(now)
		r.msgsOut.Add(1)
		r.msgs.push(Message{time.Unix(0, now), true, ev.Length})
	case *stats.End:
		// With request forwarding, clients can send any method name; the
		// backend rejects made-up ones as Unimplemented.
		if status.Code(ev.Error) != codes.Unimplemented {
			h.t.markSeen(r)
		}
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
		if _, ok := (*m)[k]; ok || len(*m) >= maxSeen {
			return
		}
	}
	t.seenMu.Lock()
	defer t.seenMu.Unlock()
	old := t.seen.Load()
	if old != nil && len(*old) >= maxSeen {
		return
	}
	next := map[methodKey]struct{}{k: {}}
	if old != nil {
		for k := range *old {
			next[k] = struct{}{}
		}
	}
	t.seen.Store(&next)
}

func (t *Tracker) insert(r *Record) {
	s := t.shardFor(r)
	s.mu.Lock()
	defer s.mu.Unlock()
	r.links.next = s.head
	if s.head != nil {
		s.head.links.prev = r
	}
	s.head = r
	r.links.inserted = true
}

func (t *Tracker) remove(r *Record) {
	s := t.shardFor(r)
	s.mu.Lock()
	defer s.mu.Unlock()
	l := &r.links
	if !l.inserted {
		return
	}
	if l.prev != nil {
		l.prev.links.next = l.next
	} else {
		s.head = l.next
	}
	if l.next != nil {
		l.next.links.prev = l.prev
	}
	*l = listLinks{}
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
	s.r.recvWaitingCount.Add(1)
	defer s.r.recvWaitingCount.Add(-1)
	return s.ServerStream.RecvMsg(m)
}

func (s *trackedStream) SendMsg(m any) error {
	s.r.sendBlockedCount.Add(1)
	defer s.r.sendBlockedCount.Add(-1)
	return s.ServerStream.SendMsg(m)
}

// Info is a point-in-time copy of an in-flight RPC.
type Info struct {
	ID      uint64
	Method  string
	Side    Side
	Start   time.Time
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
	// The first and the most recent messages, phase changes and log lines,
	// oldest first, and how many there were in total; those in between weren't
	// kept.
	Messages          []Message
	TotalMessages     uint64
	PhaseChanges      []PhaseChange
	TotalPhaseChanges uint64
	Logs              []LogLine
	TotalLogs         uint64
}

func (t *Tracker) Snapshot() []Info {
	now := t.now()
	var recs []*Record
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		for r := s.head; r != nil; r = r.links.next {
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
	phaseChanges, totalPhaseChanges := r.phases.Load().snapshot()
	phase, since := r.currentPhase(phaseChanges)
	in := Info{
		ID:           r.id,
		Method:       r.method,
		Side:         r.side,
		Start:        time.Unix(0, r.start),
		Age:          time.Duration(n - r.start),
		Stalled:      r.stalled(n),
		Phase:        phase,
		HandlerPhase: phase,
		PhaseAge:     now.Sub(since),
		Deadline:     r.deadline,
		MsgsIn:       r.msgsIn.Load(),
		MsgsOut:      r.msgsOut.Load(),
		ParentID:     r.parentID,
		Fields:       r.fields.Load(),

		PhaseChanges:      phaseChanges,
		TotalPhaseChanges: totalPhaseChanges,
	}
	in.Messages, in.TotalMessages = r.msgs.snapshot()
	in.Logs, in.TotalLogs = r.logs.Load().snapshot()
	if r.sendBlockedCount.Load() > 0 {
		in.Phase = PhaseSending
	} else if r.recvWaitingCount.Load() > 0 {
		in.Phase = PhaseWaitingOnClient
	}
	if p := r.peer.Load(); p != nil {
		in.Peer = (*p).String()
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

// MethodSummary summarizes the in-flight RPCs of one method.
type MethodSummary struct {
	Side       Side
	Method     string
	Active     int
	OldestAge  time.Duration
	MaxStalled time.Duration
}

type summaries map[methodKey]*MethodSummary

func (m summaries) add(side Side, method string, age, stalled time.Duration) {
	k := methodKey{side, method}
	s := m[k]
	if s == nil {
		s = &MethodSummary{Side: side, Method: method}
		m[k] = s
	}
	s.Active++
	s.OldestAge = max(s.OldestAge, age)
	s.MaxStalled = max(s.MaxStalled, stalled)
}

func (m summaries) sorted() []*MethodSummary {
	out := make([]*MethodSummary, 0, len(m))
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
		for r := s.head; r != nil; r = r.links.next {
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

// Summaries summarizes in-flight RPCs by method, sorted by method, including
// idle methods seen before. Cheaper than Snapshot: it copies nothing per RPC.
func (t *Tracker) Summaries() []*MethodSummary {
	return t.summarize().sorted()
}

// Describe sends nothing: the series set is dynamic.
func (t *Tracker) Describe(chan<- *prometheus.Desc) {}

// summarize is summarizeActive plus empty summaries for idle methods seen
// before.
func (t *Tracker) summarize() summaries {
	m := t.summarizeActive()
	if seen := t.seen.Load(); seen != nil {
		for k := range *seen {
			if m[k] == nil {
				m[k] = &MethodSummary{Side: k.side, Method: k.method}
			}
		}
	}
	return m
}

func (t *Tracker) Collect(ch chan<- prometheus.Metric) {
	for _, s := range t.summarize().sorted() {
		// Method names come from clients and can be invalid UTF-8, which
		// MustNewConstMetric would panic on.
		if !utf8.ValidString(s.Method) {
			continue
		}
		service, method := splitMethod(s.Method)
		side := string(s.Side)
		ch <- prometheus.MustNewConstMetric(inflightDesc, prometheus.GaugeValue, float64(s.Active), side, service, method)
		ch <- prometheus.MustNewConstMetric(maxStalledDesc, prometheus.GaugeValue, s.MaxStalled.Seconds(), side, service, method)
	}
}
