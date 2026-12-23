// Package tracker has the core of rpcz: a Record tracks a single RPC, and a
// Tracker tracks all in-flight RPCs and exports per-method in-flight and
// max-stalled gauges.
//
// An RPC is stalled for the time since it last made progress: began, sent or
// received a message, or changed phase. A stream waiting for the peer's next
// message (between StartRecv and EndRecv) isn't stalled, since that's up to
// the peer, unless one of its sends is also blocked. For example:
//   - A unary handler stuck on a lock for 30s is stalled for 30s.
//   - A stream handler that has waited 10m for the client's next message,
//     such as an idle bidi stream, is not stalled.
//   - A stream handler blocked for 10s in Send because the client isn't
//     reading (flow control) is stalled for at least 10s, even if it is also
//     waiting in Recv.
package tracker

import (
	"cmp"
	"context"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/jonboulle/clockwork"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
)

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

type shard struct {
	mu   sync.Mutex
	head *Record
	// Pads a shard to a 64-byte cache line, so cores locking adjacent shards
	// don't contend for one line: tracking is ~15% faster on 12 cores.
	_ [48]byte
}

// Tracker tracks all in-flight RPCs, holding a sharded linked list of Records.
// It is optimized for low overhead and low contention, even at high
// request rates.
type Tracker struct {
	shards [numShards]shard
	// Incremented on every RPC; kept off the first shard's cache line.
	nextID atomic.Uint64
	// Set by tests to control time. Nil in production; system time is used instead.
	clock clockwork.Clock
}

// New returns a new Tracker, with a clock dependency-injected for testing.
func New(clock clockwork.Clock) *Tracker {
	return &Tracker{clock: clock}
}

func (t *Tracker) NewRecord(ctx context.Context, method string, side Side) (context.Context, *Record) {
	r := &Record{
		id:      t.nextID.Add(1),
		method:  method,
		side:    side,
		tracker: t,
	}
	if side == SideClient {
		if parent := FromContext(ctx); parent != nil {
			r.parentID = parent.id
		}
	}
	r.deadline, _ = ctx.Deadline()
	return context.WithValue(ctx, recordKey{}, r), r
}

// Snapshot returns a copy of the full Info for each in-flight RPCs, so that
// callers can use the data without holding the Tracker's locks.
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

// Summaries summarizes in-flight RPCs by method, sorted by method. Cheaper
// than Snapshot: it copies nothing per RPC.
func (t *Tracker) Summaries() []*MethodSummary {
	return t.summarize().sorted()
}

func (t *Tracker) now() time.Time {
	if t.clock == nil {
		return time.Now()
	}
	return t.clock.Now()
}

// at returns when an event gRPC reported at the given time happened, in unix
// nanos. gRPC's times are real, so with a test clock, they're replaced with
// the test clock's time to stay comparable with now().
func (t *Tracker) at(event time.Time) int64 {
	if t.clock == nil {
		return event.UnixNano()
	}
	return t.clock.Now().UnixNano()
}

func (t *Tracker) shardFor(r *Record) *shard {
	return &t.shards[r.id%numShards]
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
	// Ended without Begin: unlinking would clobber the shard's head.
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

type recordKey struct{}

// Record is the tracker's state for one in-flight RPC: a row on the rpcz page.
// It lives in the RPC's context, from NewRecord until the RPC ends.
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

func FromContext(ctx context.Context) *Record {
	r, _ := ctx.Value(recordKey{}).(*Record)
	return r
}

// SetPhase records what the RPC in ctx is currently doing, such as "waiting
// for task to be scheduled", and counts as progress. Use a constant: recent
// phases are kept for the page, so building one per call costs an allocation
// and memory; put dynamic detail in a log line. Does nothing if ctx has no
// tracked RPC.
func SetPhase(ctx context.Context, phase string) {
	FromContext(ctx).SetPhase(phase)
}

// SetPhase records what the RPC is currently doing, such as "waiting for
// task to be scheduled", and counts as progress. Nil-safe.
func (r *Record) SetPhase(phase string) {
	if r == nil {
		return
	}
	now := r.tracker.now()
	loadOrNew(&r.phases).push(PhaseChange{now, phase})
	r.lastProgress.Store(now.UnixNano())
}

func (r *Record) Begin(start time.Time) {
	now := r.tracker.at(start)
	r.start = now
	r.lastProgress.Store(now)
	r.tracker.insert(r)
}

func (r *Record) End() {
	r.tracker.remove(r)
}

func (r *Record) SetPeer(addr net.Addr) {
	r.peer.Store(&addr)
}

// SetFields sets the log fields shown for the RPC. Log lines mirrored from
// its context replace them with that context's fields.
func (r *Record) SetFields(f *log.Fields) {
	r.fields.Store(f)
}

// Received records a message of size bytes received at the given time.
func (r *Record) Received(at time.Time, size int) {
	r.message(at, false, size)
}

// Sent records a message of size bytes sent at the given time.
func (r *Record) Sent(at time.Time, size int) {
	r.message(at, true, size)
}

// StartRecv and EndRecv bracket a stream's wait for the peer's next message.
// While one is outstanding and no send is blocked, the RPC isn't stalled.
func (r *Record) StartRecv() { r.recvWaitingCount.Add(1) }
func (r *Record) EndRecv()   { r.recvWaitingCount.Add(-1) }

// StartSend and EndSend bracket a stream's send, which blocks while the peer
// isn't reading.
func (r *Record) StartSend() { r.sendBlockedCount.Add(1) }
func (r *Record) EndSend()   { r.sendBlockedCount.Add(-1) }

func (r *Record) message(at time.Time, sent bool, size int) {
	now := r.tracker.at(at)
	r.lastProgress.Store(now)
	if sent {
		r.msgsOut.Add(1)
	} else {
		r.msgsIn.Add(1)
	}
	r.msgs.push(Message{time.Unix(0, now), sent, size})
}

// stalled returns how long the RPC has been stalled, as described in the
// package doc.
func (r *Record) stalled(now int64) time.Duration {
	if r.recvWaitingCount.Load() > 0 && r.sendBlockedCount.Load() == 0 {
		return 0
	}
	return time.Duration(now - r.lastProgress.Load())
}

func (r *Record) currentPhase(changes []PhaseChange) (phase string, since time.Time) {
	if len(changes) == 0 {
		return PhaseRunning, time.Unix(0, r.start)
	}
	last := changes[len(changes)-1]
	return last.Phase, last.Time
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
	// A blocked send wins over a wait in Recv: the peer isn't reading.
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

// MethodSummary summarizes the in-flight RPCs of one method.
type MethodSummary struct {
	Side       Side
	Method     string
	Active     int
	OldestAge  time.Duration
	MaxStalled time.Duration
}

type methodKey struct {
	side   Side
	method string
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
	slices.SortFunc(out, func(a, b *MethodSummary) int {
		return cmp.Or(cmp.Compare(a.Method, b.Method), cmp.Compare(a.Side, b.Side))
	})
	return out
}

// summarize summarizes in-flight RPCs by method without building an
// Info per RPC or copying log rings; it only reads atomics under each shard
// lock.
func (t *Tracker) summarize() summaries {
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

var (
	inflightDesc = prometheus.NewDesc(
		"buildbuddy_rpc_inflight",
		"Number of in-flight RPCs.",
		[]string{"side", "grpc_service", "grpc_method"}, nil)
	maxStalledDesc = prometheus.NewDesc(
		"buildbuddy_rpc_inflight_max_stalled_seconds",
		"Longest time since any in-flight RPC made progress. Streams blocked waiting on the client are not stalled.",
		[]string{"side", "grpc_service", "grpc_method"}, nil)
)

// Describe sends nothing: the series set is dynamic.
func (t *Tracker) Describe(chan<- *prometheus.Desc) {}

func (t *Tracker) Collect(ch chan<- prometheus.Metric) {
	for _, s := range t.summarize() {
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

func splitMethod(full string) (service, method string) {
	service, method, _ = strings.Cut(strings.TrimPrefix(full, "/"), "/")
	return service, method
}

const (
	HistoryFirst = 2  // Number of first items to keep forever
	HistoryLast  = 16 // Number of most recent items to keep in a ring
)

// history is primarily a ring buffer, but it also keeps the first `HistoryFirst` items
// forever. For histories that fit entirely in `HistoryFirst`, `last` is never allocated.
// Safe for concurrent use.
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

// snapshot copies the kept items, oldest first, so they can be used without
// holding the history's lock. Nil-safe.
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
