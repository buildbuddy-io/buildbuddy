// Package grpctrack contains the gRPC stats handler and interceptors
// needed to integrate a tracker.Tracker into gRPC servers and clients.
package grpctrack

import (
	"context"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/tracker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

// ServerOptions returns the options that track a server's RPCs with t. The
// interceptors should be installed after any that enrich the context's log
// fields.
func ServerOptions(t *tracker.Tracker) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.StatsHandler(handler{t, tracker.SideServer}),
		grpc.ChainUnaryInterceptor(unaryInterceptor),
		grpc.ChainStreamInterceptor(streamInterceptor),
	}
}

// ClientStatsHandler returns the stats handler that tracks a client's RPCs
// with t. Client RPCs made with the context of a tracked server RPC are linked
// to it. It should be registered after other stats handlers on the connection.
func ClientStatsHandler(t *tracker.Tracker) stats.Handler {
	return handler{t, tracker.SideClient}
}

type handler struct {
	t    *tracker.Tracker
	side tracker.Side
}

func (h handler) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	ctx, r := h.t.NewRecord(ctx, info.FullMethodName, h.side)
	if h.side == tracker.SideServer {
		if p, ok := peer.FromContext(ctx); ok {
			r.SetPeer(p.Addr)
		}
	}
	return ctx
}

func (h handler) HandleRPC(ctx context.Context, s stats.RPCStats) {
	r := tracker.FromContext(ctx)
	if r == nil {
		return
	}
	switch ev := s.(type) {
	case *stats.Begin:
		// Begun here rather than at TagRPC: gRPC tags unknown methods but
		// never ends them.
		r.Begin(ev.BeginTime)
	case *stats.OutHeader:
		if h.side == tracker.SideClient && ev.RemoteAddr != nil {
			r.SetPeer(ev.RemoteAddr)
		}
	case *stats.InPayload:
		r.Received(ev.RecvTime, ev.Length)
	case *stats.OutPayload:
		r.Sent(ev.SentTime, ev.Length)
	case *stats.End:
		// With request forwarding, the backend rejects made-up methods as
		// Unimplemented.
		r.End(status.Code(ev.Error) != codes.Unimplemented)
	}
}

func (h handler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (h handler) HandleConn(context.Context, stats.ConnStats) {}

func unaryInterceptor(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if r := tracker.FromContext(ctx); r != nil {
		r.SetFields(log.ContextFields(ctx))
	}
	return handler(ctx, req)
}

func streamInterceptor(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	r := tracker.FromContext(ss.Context())
	if r == nil {
		return handler(srv, ss)
	}
	r.SetFields(log.ContextFields(ss.Context()))
	return handler(srv, &trackedStream{ServerStream: ss, r: r})
}

// trackedStream records which calls are blocked. Progress is recorded by the
// stats handler.
type trackedStream struct {
	grpc.ServerStream
	r *tracker.Record
}

func (s *trackedStream) RecvMsg(m any) error {
	s.r.StartRecv()
	defer s.r.EndRecv()
	return s.ServerStream.RecvMsg(m)
}

func (s *trackedStream) SendMsg(m any) error {
	s.r.StartSend()
	defer s.r.EndSend()
	return s.ServerStream.SendMsg(m)
}
