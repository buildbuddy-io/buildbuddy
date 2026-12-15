// Package rpcz tracks in-flight RPCs and exposes a /debug/rpcz page showing them.
// This is useful for identifying stuck RPCs. Enabled with --rpcz.enabled.
// Most implementation is contained in the 3 subpackages:
//   - tracker: the core objects (Tracker and Record) used for tracking
//   - grpctrack: gRPC integration
//   - page: rendering logic and html template for the /debug/rpcz page.
package rpcz

import (
	"context"
	"net/http"
	"sync"

	"github.com/buildbuddy-io/buildbuddy/server/util/flag"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/grpctrack"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/page"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/tracker"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
)

var (
	enabled = flag.Bool("rpcz.enabled", false, "Enables the /debug/rpcz in-flight RPC tracker.")

	defaultTracker = sync.OnceValue(func() *tracker.Tracker {
		t := tracker.New(nil)
		prometheus.MustRegister(t)
		tracker.MirrorLogs()
		return t
	})
)

func Enabled() bool {
	return *enabled
}

// ServerOptions tracks a gRPC server's RPCs. Nil if rpcz is disabled.
func ServerOptions() []grpc.ServerOption {
	if !*enabled {
		return nil
	}
	return grpctrack.ServerOptions(defaultTracker())
}

// DialOptions tracks a gRPC client's RPCs. Nil if rpcz is disabled.
func DialOptions() []grpc.DialOption {
	if !*enabled {
		return nil
	}
	return []grpc.DialOption{grpc.WithStatsHandler(grpctrack.ClientStatsHandler(defaultTracker()))}
}

// Handler serves the /debug/rpcz page.
func Handler() http.Handler {
	return page.Handler(defaultTracker())
}

// SetPhase records what the RPC in ctx is currently doing, such as "waiting
// for task to be scheduled", and counts as progress. Use a constant: recent
// phases are kept for the page, so building one per call costs an allocation
// and memory; put dynamic detail in a log line. Does nothing if ctx has no
// tracked RPC.
func SetPhase(ctx context.Context, phase string) {
	tracker.SetPhase(ctx, phase)
}
