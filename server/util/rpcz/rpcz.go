// Package rpcz tracks in-flight RPCs so that stuck ones can be found. It
// serves a /debug/rpcz page and exports per-method in-flight and max-stalled
// gauges.
package rpcz

import (
	"context"
	"fmt"
	"html/template"
	"net"
	"net/http"
	"slices"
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

// Record is the tracker's state for one in-flight RPC: a row on the rpcz page.
// It lives in the RPC's context from when gRPC tags the RPC until it ends.
type Record struct {
	id     uint64
	method string
	side   Side
	start  int64 // unix nanos
	// ID of the server RPC this client RPC was made from, or 0. Not a pointer,
	// so an abandoned client stream doesn't keep its parent alive.
	parentID uint64
	// Zero if the RPC has no deadline.
	deadline time.Time
	tracker  *Tracker
	// A client's peer is only known after the RPC begins.
	peer   atomic.Pointer[net.Addr]
	fields atomic.Pointer[log.Fields]

	lastProgress atomic.Int64 // unix nanos
	// Outstanding Recv and Send calls of a server stream handler. They are
	// counters rather than phases because a handler may Recv and Send from
	// different goroutines.
	recvWaiting atomic.Int32
	sendBlocked atomic.Int32

	msgs   msgLog
	phases phaseLog
	// Allocated on the first mirrored log line; most RPCs never log.
	logs atomic.Pointer[logRing]

	// Guarded by the shard mutex.
	prev, next *Record
	inserted   bool
}

// SetPhase records what the RPC is currently doing, such as "waiting for
// task to be scheduled", and counts as progress. phase must be a static
// string. Nil-safe, so it can be called on the result of FromContext.
func (r *Record) SetPhase(phase string) {
	if r == nil {
		return
	}
	now := r.tracker.now().UnixNano()
	r.phases.set(now, phase)
	r.lastProgress.Store(now)
}

const (
	EventRecv    = "recv"
	EventSent    = "sent"
	EventPhase   = "phase"
	EventLog     = "log"
	EventDropped = "dropped"
)

// Event is an entry of an RPC's timeline.
type Event struct {
	Time time.Time
	Kind string
	// Size is the message size in bytes for recv and sent events.
	Size int
	// Text is the size, phase, "<level> <message>" of a log line, or what was
	// dropped.
	Text string
}

// withDropped inserts a marker for dropped events before events[i].
func withDropped(events []Event, i int, dropped uint64, what string) []Event {
	if dropped == 0 || i >= len(events) {
		return events
	}
	return slices.Insert(events, i, Event{
		Time: events[i].Time,
		Kind: EventDropped,
		Text: fmt.Sprintf("%d earlier %s dropped", dropped, what),
	})
}

const (
	numFirstMsgs = 2
	msgRingSize  = 16

	msgTagBits = 8
	msgTagMask = 1<<msgTagBits - 1
)

// msgLog counts an RPC's messages and keeps the time, direction and size of
// the first and the most recent ones. It is written without locks or
// allocations, because it is updated for every message.
type msgLog struct {
	in, out atomic.Int64
	total   atomic.Uint64
	// Inline, so RPCs with few messages, such as all unary ones, never
	// allocate the ring.
	first [numFirstMsgs]msgSlot
	ring  atomic.Pointer[[msgRingSize]msgSlot]
}

// msgSlot is one message in a msgLog, packed into two words that are each
// written atomically. meta holds the offset from the RPC start in nanos, a
// tag and the direction bit; size holds the size and the tag. The tag is the
// low bits of the sequence number plus one (so that a never written slot
// doesn't match seq 0), and lets readers skip a slot whose words come from
// different writes.
type msgSlot struct {
	meta, size atomic.Uint64
}

func msgTag(seq uint64) uint64 {
	return (seq + 1) & msgTagMask
}

func (m *msgLog) add(offset int64, sent bool, size int) {
	var dir uint64
	if sent {
		m.out.Add(1)
		dir = 1
	} else {
		m.in.Add(1)
	}
	seq := m.total.Add(1) - 1
	var s *msgSlot
	if seq < numFirstMsgs {
		s = &m.first[seq]
	} else {
		ring := m.ring.Load()
		if ring == nil {
			m.ring.CompareAndSwap(nil, &[msgRingSize]msgSlot{})
			ring = m.ring.Load()
		}
		s = &ring[(seq-numFirstMsgs)%msgRingSize]
	}
	tag := msgTag(seq)
	s.size.Store(uint64(size)<<msgTagBits | tag)
	s.meta.Store(uint64(max(offset, 0))<<(msgTagBits+1) | tag<<1 | dir)
}

func readMsg(s *msgSlot, seq uint64, start int64) (Event, bool) {
	meta, size := s.meta.Load(), s.size.Load()
	tag := msgTag(seq)
	if (meta>>1)&msgTagMask != tag || size&msgTagMask != tag {
		return Event{}, false
	}
	e := Event{
		Time: time.Unix(0, start+int64(meta>>(msgTagBits+1))),
		Kind: EventRecv,
		Size: int(size >> msgTagBits),
	}
	if meta&1 == 1 {
		e.Kind = EventSent
	}
	e.Text = fmt.Sprintf("%d B", e.Size)
	return e, true
}

// events returns the retained messages, oldest first. start is the RPC start
// in unix nanos.
func (m *msgLog) events(start int64) []Event {
	var out []Event
	total := m.total.Load()
	for seq := range min(total, numFirstMsgs) {
		if e, ok := readMsg(&m.first[seq], seq, start); ok {
			out = append(out, e)
		}
	}
	ring := m.ring.Load()
	if ring == nil {
		return out
	}
	from := max(total, numFirstMsgs+msgRingSize) - msgRingSize
	tail := len(out)
	for seq := from; seq < total; seq++ {
		if e, ok := readMsg(&ring[(seq-numFirstMsgs)%msgRingSize], seq, start); ok {
			out = append(out, e)
		}
	}
	return withDropped(out, tail, from-numFirstMsgs, "messages")
}

const phaseRingSize = 16

// phaseLog holds the phases a handler set with SetPhase: the current one and
// the most recent changes. Phases are rare enough that a mutex, uncontended
// except while the page is read, is simpler than a lock-free ring.
type phaseLog struct {
	mu    sync.Mutex
	total uint64
	// Allocated on the first set; most handlers never set a phase.
	ring *[phaseRingSize]phaseEntry
}

type phaseEntry struct {
	time  int64 // unix nanos
	phase string
}

func (p *phaseLog) set(now int64, phase string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ring == nil {
		p.ring = &[phaseRingSize]phaseEntry{}
	}
	p.ring[p.total%phaseRingSize] = phaseEntry{now, phase}
	p.total++
}

// snapshot returns the current phase and when it was set, which is
// PhaseRunning at start if none was, and the retained changes, oldest first.
func (p *phaseLog) snapshot(start int64) (current string, since int64, events []Event) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.total == 0 {
		return PhaseRunning, start, nil
	}
	last := p.ring[(p.total-1)%phaseRingSize]
	from := p.total - min(p.total, phaseRingSize)
	for seq := from; seq < p.total; seq++ {
		e := p.ring[seq%phaseRingSize]
		events = append(events, Event{Time: time.Unix(0, e.time), Kind: EventPhase, Text: e.phase})
	}
	return last.phase, last.time, withDropped(events, 0, from, "phase changes")
}

const (
	logRingSize = 16
	maxLogBytes = 1 << 10
)

// logRing keeps the last logRingSize lines logged with an RPC's context.
type logRing struct {
	slots [logRingSize]atomic.Pointer[logEntry]
	total atomic.Uint64
}

type logEntry struct {
	seq   uint64
	time  int64 // unix nanos
	level zerolog.Level
	msg   string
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
	ring := r.logs.Load()
	if ring == nil {
		r.logs.CompareAndSwap(nil, &logRing{})
		ring = r.logs.Load()
	}
	ring.append(r.tracker.now().UnixNano(), level, msg)
}

func (l *logRing) append(now int64, level zerolog.Level, msg string) {
	if len(msg) > maxLogBytes {
		msg = msg[:maxLogBytes] + "..."
	} else {
		// Don't pin the backing array of a larger string.
		msg = strings.Clone(msg)
	}
	seq := l.total.Add(1) - 1
	l.slots[seq%logRingSize].Store(&logEntry{seq: seq, time: now, level: level, msg: msg})
}

// events returns the retained lines, oldest first. Nil-safe.
func (l *logRing) events() []Event {
	if l == nil {
		return nil
	}
	var out []Event
	total := l.total.Load()
	from := total - min(total, logRingSize)
	for seq := from; seq < total; seq++ {
		// A concurrent append may not have stored its entry yet, or a newer
		// one may have replaced the slot.
		e := l.slots[seq%logRingSize].Load()
		if e == nil || e.seq != seq {
			continue
		}
		out = append(out, Event{Time: time.Unix(0, e.time), Kind: EventLog, Text: e.level.String() + " " + e.msg})
	}
	return withDropped(out, 0, from, "log lines")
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
		r.msgs.add(now-r.start, false, ev.Length)
	case *stats.OutPayload:
		now := h.t.at(ev.SentTime)
		r.lastProgress.Store(now)
		r.msgs.add(now-r.start, true, ev.Length)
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
	// Timeline is the RPC's retained messages, phase changes and log lines,
	// oldest first, with markers where earlier ones were dropped.
	Timeline []Event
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
	phase, since, phases := r.phases.snapshot(r.start)
	in := Info{
		ID:           r.id,
		Method:       r.method,
		Side:         r.side,
		Start:        time.Unix(0, r.start),
		Age:          time.Duration(n - r.start),
		Stalled:      r.stalled(n),
		Phase:        phase,
		HandlerPhase: phase,
		PhaseAge:     time.Duration(n - since),
		Deadline:     r.deadline,
		MsgsIn:       r.msgs.in.Load(),
		MsgsOut:      r.msgs.out.Load(),
		ParentID:     r.parentID,
		Fields:       r.fields.Load(),
	}
	in.Timeline = slices.Concat(r.msgs.events(r.start), phases, r.logs.Load().events())
	// Stable, so a dropped marker stays before the event it shares a time with.
	slices.SortStableFunc(in.Timeline, func(a, b Event) int { return a.Time.Compare(b.Time) })
	if r.sendBlocked.Load() > 0 {
		in.Phase = PhaseSending
	} else if r.recvWaiting.Load() > 0 {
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

// summarize is summarizeActive plus empty summaries for idle methods seen
// before.
func (t *Tracker) summarize() summaries {
	m := t.summarizeActive()
	if seen := t.seen.Load(); seen != nil {
		for k := range *seen {
			if m[k] == nil {
				m[k] = &methodSummary{Side: k.side, Method: k.method}
			}
		}
	}
	return m
}

// Collect implements prometheus.Collector.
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
	"dur":   func(d time.Duration) string { return fmt.Sprintf("%.3fs", d.Seconds()) },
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
  if(!th||ev.target.closest(".help"))return;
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
function toggleLogs(a){const r=a.closest("tr").nextElementSibling;r.hidden=!r.hidden;a.textContent=r.hidden?"show "+a.dataset.n:"hide";return false}
</script></head>
<body>
<h2><a href="?">rpcz</a>{{if .Method}}: {{.Side}} {{.Method}}{{end}}</h2>
<p><a href="/debug/pprof/goroutine?debug=2">goroutine dump</a>{{if .HandlerName}}; search it for {{.HandlerName}}{{end}}</p>
{{if .Method}}
<table>
<thead onclick="sortBy(event)"><tr><th>started</th>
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
<th class="r">in-flight client RPCs{{template "help" "Outgoing gRPC calls this RPC made that are still in flight."}}</th>
<th class="r">timeline{{template "help" "Messages received and sent (the first 2 and last 16), the last 16 phases set with rpcz.SetPhase, and the last 16 lines logged with this RPC's context (each cut to 1 KiB), merged by time."}}</th></tr></thead>
<tbody>
{{range $in := .Infos}}<tr id="rpc-{{.ID}}"><td>{{ts .Start}}</td><td class="n">{{dur .Age}}</td><td class="n">{{dur .Stalled}}</td><td>{{.Phase}}{{if ne .Phase .HandlerPhase}} ({{.HandlerPhase}}){{end}}</td><td class="n">{{dur .PhaseAge}}</td><td>{{.Peer}}</td><td class="n">{{if not .Deadline.IsZero}}{{dur .DeadlineIn}}{{end}}</td><td class="n">{{.MsgsIn}}</td><td class="n">{{.MsgsOut}}</td><td class="wrap">{{range fields .Fields}}<span class="f">{{.}}</span> {{end}}</td><td>{{range index $.Children .ID}}<a href="?side=client&amp;method={{.Method}}#rpc-{{.ID}}">{{.Method}}</a> -&gt; {{.Peer}} (age {{dur .Age}}, stalled {{dur .Stalled}})<br>{{end}}</td><td>{{if .Timeline}}<a href="#" data-n="{{len .Timeline}}" onclick="return toggleLogs(this)">show {{len .Timeline}}</a>{{end}}</td></tr>
{{if .Timeline}}<tr class="logs" hidden><td></td><td colspan="11"><pre>{{range .Timeline}}{{tsus .Time}} {{since $in.Start .Time}} {{printf "%-7s" .Kind}} {{.Text}}
{{end}}</pre></td></tr>{{end}}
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
			for _, s := range t.summarize().sorted() {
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
