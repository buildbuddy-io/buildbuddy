package grpc_server

import (
	"context"
	"flag"
	"fmt"
	"math"
	"net"
	"net/http"
	"runtime"
	"runtime/pprof"
	"runtime/trace"
	"strings"
	"sync"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/environment"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/rpc/interceptors"
	"github.com/buildbuddy-io/buildbuddy/server/util/alert"
	"github.com/buildbuddy-io/buildbuddy/server/util/clientip"
	"github.com/buildbuddy-io/buildbuddy/server/util/expflag"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_forward"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/experimental"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/stats"

	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	_ "google.golang.org/grpc/encoding/gzip" // imported for side effects; DO NOT REMOVE.
	hlpb "google.golang.org/grpc/health/grpc_health_v1"
)

var (
	gRPCOverHTTPPortEnabled = flag.Bool("app.grpc_over_http_port_enabled", true, "Enables grpc traffic to be served over the http port.")

	// Support large BEP messages: https://github.com/bazelbuild/bazel/issues/12050
	gRPCMaxRecvMsgSizeBytes           = flag.Int("grpc_max_recv_msg_size_bytes", 50_000_000, "Configures the max GRPC receive message size [bytes]")
	deprecatedGRPCMaxRecvMsgSizeBytes = flag.Int("app.grpc_max_recv_msg_size_bytes", 50_000_000, "DEPRECATED: use --grpc_max_recv_msg_size_bytes instead")

	gRPCPort  = flag.Int("grpc_port", 1985, "The port to listen for gRPC traffic on")
	gRPCSPort = flag.Int("grpcs_port", 1986, "The port to listen for gRPCS traffic on")

	maxConnectionAge      = flag.Duration("grpc_max_connection_age", 0, "Age after which native gRPC server connections begin draining, with +/-10% jitter. Existing RPCs may continue during the grace period. 0 (the default) disables connection aging. Does not apply to gRPC served over the HTTP port.")
	maxConnectionAgeGrace = flag.Duration("grpc_max_connection_age_grace", 0, "Additional time after connection aging begins before forcibly closing active RPCs. 0 allows existing RPCs to finish without a time limit. Requires grpc_max_connection_age to be positive when nonzero.")

	internalGRPCPort  = flag.Int("internal_grpc_port", 1987, "The port to listen for internal gRPC traffic on")
	internalGRPCSPort = flag.Int("internal_grpcs_port", 1988, "The port to listen for internal gRPCS traffic on")

	enablePrometheusHistograms = flag.Bool("app.enable_prometheus_histograms", true, "If true, collect prometheus histograms for all RPCs")

	serverWorkerMultiplier = flag.Int("grpc_server_worker_multiplier", 2, "Multiplier applied to GOMAXPROCS to determine the number of gRPC server workers. 0 disables workers")

	pprofRequestLabels = flag.Bool("monitoring.pprof_request_labels", false, "If true, label the goroutines of each gRPC request, and any they start, with the request's method, so CPU profiles can be broken down by method.")
	enableTraceTasks   = expflag.Bool("monitoring.enable_trace_tasks", false, "If true, wrap each gRPC request in a runtime/trace task and region, so execution traces can be broken down per request. Evaluated before authentication, so group targeting doesn't apply.")
)

func GRPCPort() int {
	return *gRPCPort
}

func GRPCSPort() int {
	return *gRPCSPort
}

func InternalGRPCPort() int {
	return *internalGRPCPort
}

func InternalGRPCSPort() int {
	return *internalGRPCSPort
}

func MaxRecvMsgSizeBytes() int {
	if *deprecatedGRPCMaxRecvMsgSizeBytes > *gRPCMaxRecvMsgSizeBytes {
		return *deprecatedGRPCMaxRecvMsgSizeBytes
	}
	return *gRPCMaxRecvMsgSizeBytes
}

type GRPCServerConfig struct {
	ExtraChainedUnaryInterceptors  []grpc.UnaryServerInterceptor
	ExtraChainedStreamInterceptors []grpc.StreamServerInterceptor
	PostAuthUnaryInterceptors      []grpc.UnaryServerInterceptor
	PostAuthStreamInterceptors     []grpc.StreamServerInterceptor
	ExtraStatsHandlers             []stats.Handler
	// EnableConnectionAging applies the connection age flags to this listener.
	// Only enable it on listeners accepting load-balanced client traffic.
	EnableConnectionAging bool
}

type GRPCServer struct {
	env      environment.Env
	hostPort string
	server   *grpc.Server
}

func (b *GRPCServer) GetServer() *grpc.Server {
	return b.server
}

func New(env environment.Env, port int, ssl bool, config GRPCServerConfig) (*GRPCServer, error) {
	if err := clientip.Init(); err != nil {
		return nil, err
	}
	b := &GRPCServer{env: env}
	if ssl && !env.GetSSLService().IsEnabled() {
		return nil, status.InvalidArgumentError("GRPCS requires SSL Service")
	}
	b.hostPort = fmt.Sprintf("%s:%d", b.env.GetListenAddr(), port)

	var credentialOption grpc.ServerOption = nil
	if ssl {
		creds, err := b.env.GetSSLService().GetGRPCSTLSCreds()
		if err != nil {
			return nil, status.InternalErrorf("Error getting SSL creds: %s", err)
		}
		credentialOption = grpc.Creds(creds)
	}

	grpcOptions := CommonGRPCServerOptionsWithConfig(env, config)
	if config.EnableConnectionAging {
		opt, err := connectionAgeOption()
		if err != nil {
			return nil, err
		}
		if opt != nil {
			grpcOptions = append(grpcOptions, opt)
		}
	}
	if credentialOption != nil {
		grpcOptions = append(grpcOptions, credentialOption)
		log.Infof("gRPCS listening on %s", b.hostPort)
	} else {
		log.Infof("gRPC listening on %s", b.hostPort)
	}
	if fwdingOptions := grpc_forward.GetForwardingServerOption(env); fwdingOptions != nil {
		grpcOptions = append(grpcOptions, fwdingOptions)
	}
	b.server = grpc.NewServer(grpcOptions...)

	// Support reflection so that tools like grpc-cli (aka stubby) can
	// enumerate our services and call them.
	reflection.Register(b.server)

	// Initialize timeseries for all known grpc methods.
	Metrics().InitializeMetrics(b.server)

	// Register health check service.
	hlpb.RegisterHealthServer(b.server, b.env.GetHealthChecker())
	return b, nil
}

func (b *GRPCServer) Start() error {
	lis, err := net.Listen("tcp", b.hostPort)
	if err != nil {
		return status.InternalErrorf("Failed to listen: %s", err)
	}

	go func() {
		_ = b.server.Serve(lis)
	}()
	b.env.GetHealthChecker().RegisterShutdownFunction(GRPCShutdownFunc(b.server))
	return nil
}

func EnableGRPCOverHTTP(env *real_environment.RealEnv, grpcServer *grpc.Server) {
	if *gRPCOverHTTPPortEnabled {
		env.SetMux(&gRPCMux{
			env.GetMux(),
			grpcServer,
		})
	}
}

func GRPCShutdown(ctx context.Context, grpcServer *grpc.Server) error {
	// Attempt to graceful stop this grpcServer. Graceful stop will
	// disallow new connections, but existing ones are allowed to
	// finish. To ensure this doesn't hang forever, we also kick off
	// a goroutine that will hard stop the server 100ms before the
	// shutdown function deadline.
	deadline, ok := ctx.Deadline()
	if !ok {
		grpcServer.Stop()
		return nil
	}
	delay := time.Until(deadline) - (100 * time.Millisecond)
	ctx, cancel := context.WithTimeout(ctx, delay)
	go func() {
		select {
		case <-ctx.Done():
			log.Infof("Graceful stop of GRPC server succeeded.")
			grpcServer.Stop()
		case <-time.After(delay):
			log.Warningf("Hard-stopping GRPC Server!")
			grpcServer.Stop()
		}
	}()
	grpcServer.GracefulStop()
	cancel()
	return nil
}

func GRPCShutdownFunc(grpcServer *grpc.Server) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		return GRPCShutdown(ctx, grpcServer)
	}
}

func CommonGRPCServerOptions(env environment.Env) []grpc.ServerOption {
	return CommonGRPCServerOptionsWithConfig(env, GRPCServerConfig{})
}

// Metrics returns middleware that can be used to obtain gRPC interceptors
// that add prometheus metrics for handled RPCs.
//
// e.g. grpc_server.Metrics().UnaryServerInterceptor()
//
// N.B. OnceValue is used to ensure that prometheus.MustRegister is only called
// once.
var Metrics = sync.OnceValue(func() *grpc_prometheus.ServerMetrics {
	var opts []grpc_prometheus.ServerMetricsOption
	if *enablePrometheusHistograms {
		opts = append(opts, grpc_prometheus.WithServerHandlingTimeHistogram(
			grpc_prometheus.WithHistogramBuckets(
				[]float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10})))
	}
	ms := grpc_prometheus.NewServerMetrics(opts...)
	prometheus.MustRegister(ms)
	return ms
})

func CommonGRPCServerOptionsWithConfig(env environment.Env, config GRPCServerConfig) []grpc.ServerOption {
	workerMultiplier := uint32(*serverWorkerMultiplier)
	if workerMultiplier > 1000 {
		// Even 100 is too big, but just catch overflow.
		alert.UnexpectedEvent(
			"grpc_server_worker_multiplier_invalid",
			"uint32(grpc_server_worker_multiplier) is too large (%v). Disabling workers", *serverWorkerMultiplier)
		workerMultiplier = 0
	}
	statsHandler := otelgrpc.NewServerHandler(otelgrpc.WithMeterProvider(rpcutil.MeterProvider()))
	if *rpcutil.OTELGRPCMessageEventsEnabled {
		statsHandler = rpcutil.WithTracingMessageEvents(statsHandler)
	}
	opts := []grpc.ServerOption{
		grpc.StatsHandler(statsHandler),
		rpcutil.ServerSizeMetricsOption(),
		interceptors.GetUnaryInterceptor(env, config.ExtraChainedUnaryInterceptors...),
		interceptors.GetStreamInterceptor(env, config.ExtraChainedStreamInterceptors...),
		grpc.ChainUnaryInterceptor(config.PostAuthUnaryInterceptors...),
		grpc.ChainStreamInterceptor(config.PostAuthStreamInterceptors...),
		grpc.StreamInterceptor(interceptors.TracedStreamServerInterceptor("grpc_server.MetricsInterceptor", Metrics().StreamServerInterceptor())),
		grpc.UnaryInterceptor(interceptors.TracedUnaryServerInterceptor("grpc_server.MetricsInterceptor", Metrics().UnaryServerInterceptor())),
		experimental.BufferPool(mem.DefaultBufferPool()),
		grpc.MaxRecvMsgSize(MaxRecvMsgSizeBytes()),
		grpc.NumStreamWorkers(uint32(runtime.GOMAXPROCS(0)) * workerMultiplier),
		KeepaliveEnforcementPolicy(),
	}
	if *pprofRequestLabels {
		// Chained interceptors run in order, so prepending makes these the
		// outermost ones after the metrics interceptor.
		opts = append([]grpc.ServerOption{
			grpc.ChainUnaryInterceptor(pprofLabelsUnaryInterceptor),
			grpc.ChainStreamInterceptor(pprofLabelsStreamInterceptor),
		}, opts...)
	}
	for _, h := range config.ExtraStatsHandlers {
		opts = append(opts, grpc.StatsHandler(h))
	}
	// Registered first and last so that the trace region covers the other
	// stats handlers.
	opts = append([]grpc.ServerOption{grpc.StatsHandler(traceTaskStartHandler{})}, opts...)
	opts = append(opts, grpc.StatsHandler(traceTaskEndHandler{}))
	return opts
}

func connectionAgeOption() (grpc.ServerOption, error) {
	if *maxConnectionAge < 0 || *maxConnectionAgeGrace < 0 {
		return nil, status.InvalidArgumentError("grpc_max_connection_age and grpc_max_connection_age_grace must be nonnegative")
	}
	if *maxConnectionAge == 0 {
		if *maxConnectionAgeGrace > 0 {
			return nil, status.InvalidArgumentError("grpc_max_connection_age_grace requires a positive grpc_max_connection_age")
		}
		return nil, nil
	}
	// grpc-go divides the age by 10 to compute its jitter bound.
	// Positive ages below 10ns truncate that bound to zero and panic in rand.Int64N.
	if *maxConnectionAge < 10*time.Nanosecond {
		return nil, status.InvalidArgumentError("positive grpc_max_connection_age must be at least 10ns")
	}
	// Its largest positive jitter is age/10 - 1ns. Ensure adding it cannot
	// overflow time.Duration and turn a very large age into immediate draining.
	maxJitter := *maxConnectionAge/10 - time.Nanosecond
	if *maxConnectionAge > time.Duration(math.MaxInt64)-maxJitter {
		return nil, status.InvalidArgumentError("grpc_max_connection_age is too large to add jitter; use 0s to disable aging")
	}
	// grpc-go interprets a zero grace period as unlimited, allowing long-lived
	// streams to finish while new RPCs use replacement connections.
	return grpc.KeepaliveParams(keepalive.ServerParameters{
		MaxConnectionAge:      *maxConnectionAge,
		MaxConnectionAgeGrace: *maxConnectionAgeGrace,
	}), nil
}

func pprofLabelsUnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	pprof.Do(ctx, pprof.Labels("grpc_method", info.FullMethod), func(ctx context.Context) {
		resp, err = handler(ctx, req)
	})
	return resp, err
}

func pprofLabelsStreamInterceptor(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
	pprof.Do(ss.Context(), pprof.Labels("grpc_method", info.FullMethod), func(context.Context) {
		err = handler(srv, ss)
	})
	return err
}

type requestTraceKey struct{}

type requestTrace struct {
	method string
	task   *trace.Task
	region *trace.Region
}

// Stats handlers rather than interceptors, so the region also covers request
// decoding and response encoding.
type traceTaskStartHandler struct{}

func (traceTaskStartHandler) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	if !trace.IsEnabled() || !enableTraceTasks.Get(ctx) {
		return ctx
	}
	ctx, task := trace.NewTask(ctx, info.FullMethodName)
	return context.WithValue(ctx, requestTraceKey{}, &requestTrace{method: info.FullMethodName, task: task})
}

func (traceTaskStartHandler) HandleRPC(ctx context.Context, s stats.RPCStats) {
	if _, ok := s.(*stats.Begin); !ok {
		return
	}
	// go tool trace only breaks down time per region, so each RPC needs one as
	// well as a task. It's started here rather than in TagRPC because gRPC
	// calls TagRPC for unknown methods but never ends them, so their region
	// would never be closed.
	if rt, ok := ctx.Value(requestTraceKey{}).(*requestTrace); ok {
		rt.region = trace.StartRegion(ctx, rt.method)
	}
}

func (traceTaskStartHandler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (traceTaskStartHandler) HandleConn(context.Context, stats.ConnStats) {}

type traceTaskEndHandler struct{}

func (traceTaskEndHandler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (traceTaskEndHandler) HandleRPC(ctx context.Context, s stats.RPCStats) {
	if _, ok := s.(*stats.End); !ok {
		return
	}
	if rt, ok := ctx.Value(requestTraceKey{}).(*requestTrace); ok {
		if rt.region != nil {
			rt.region.End()
		}
		rt.task.End()
	}
}

func (traceTaskEndHandler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (traceTaskEndHandler) HandleConn(context.Context, stats.ConnStats) {}

func KeepaliveEnforcementPolicy() grpc.ServerOption {
	// Set to avoid errors: Bandwidth exhausted HTTP/2 error code: ENHANCE_YOUR_CALM Received Goaway too_many_pings
	return grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
		MinTime:             10 * time.Second, // If a client pings more than once every 10 seconds, terminate the connection
		PermitWithoutStream: true,             // Allow pings even when there are no active streams
	})
}

type gRPCMux struct {
	interfaces.HttpServeMux
	grpcServer *grpc.Server
}

func (g *gRPCMux) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor == 2 && strings.HasPrefix(
		r.Header.Get("Content-Type"), "application/grpc") {
		g.grpcServer.ServeHTTP(w, r)
	} else {
		g.HttpServeMux.ServeHTTP(w, r)
	}
}
