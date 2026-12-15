// Serves /debug/rpcz with synthetic, prod-shaped gRPC traffic between an
// "app" server and a "cache" server, for previewing the page locally:
//
//	bazel run //server/util/rpcz/demo -- --port=9090
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	_ "net/http/pprof"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/grpctrack"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/page"
	"github.com/buildbuddy-io/buildbuddy/server/util/rpcz/tracker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/wrapperspb"

	pspb "github.com/buildbuddy-io/buildbuddy/proto/ping_service"
)

var (
	port = flag.Int("port", 9090, "HTTP port to serve /debug/rpcz on.")
	tr   = tracker.New(nil)
)

type unaryFn func(ctx context.Context) error
type streamFn func(ctx context.Context, ss grpc.ServerStream) error

func unary(fn unaryFn) func(any, context.Context, func(any) error, grpc.UnaryServerInterceptor) (any, error) {
	return func(_ any, ctx context.Context, dec func(any) error, ic grpc.UnaryServerInterceptor) (any, error) {
		req := &pspb.PingRequest{}
		if err := dec(req); err != nil {
			return nil, err
		}
		h := func(ctx context.Context, _ any) (any, error) { return &pspb.PingResponse{}, fn(ctx) }
		return ic(ctx, req, &grpc.UnaryServerInfo{}, h)
	}
}

// service builds a ServiceDesc from full method names; stream methods are
// bidi.
func service(name string, unaries map[string]unaryFn, streams map[string]streamFn) *grpc.ServiceDesc {
	d := &grpc.ServiceDesc{ServiceName: name, HandlerType: (*any)(nil)}
	for m, fn := range unaries {
		d.Methods = append(d.Methods, grpc.MethodDesc{MethodName: m, Handler: unary(fn)})
	}
	for m, fn := range streams {
		d.Streams = append(d.Streams, grpc.StreamDesc{
			StreamName: m, ServerStreams: true, ClientStreams: true,
			Handler: func(_ any, ss grpc.ServerStream) error { return fn(ss.Context(), ss) },
		})
	}
	return d
}

func serve(descs ...*grpc.ServiceDesc) string {
	srv := grpc.NewServer(grpctrack.ServerOptions(tr)...)
	for _, d := range descs {
		srv.RegisterService(d, struct{}{})
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	go srv.Serve(lis)
	return lis.Addr().String()
}

func dial(addr string, tracked bool) *grpc.ClientConn {
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	if tracked {
		opts = append(opts, grpc.WithStatsHandler(grpctrack.ClientStatsHandler(tr)))
	}
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		panic(err)
	}
	return conn
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func jitter(lo, hi time.Duration) time.Duration {
	return lo + time.Duration(rand.Int64N(int64(hi-lo)+1))
}

func id() string {
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", rand.Uint32(), rand.Uint32()&0xffff, rand.Uint32()&0xffff, rand.Uint32()&0xffff, rand.Uint64()&0xffffffffffff)
}

func invoke(ctx context.Context, conn *grpc.ClientConn, method string) error {
	return conn.Invoke(ctx, method, &pspb.PingRequest{}, &pspb.PingResponse{})
}

var bidi = &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}

func main() {
	flag.Parse()
	tracker.MirrorLogs()

	// Cache server: mostly fast, occasionally very slow.
	cacheAddr := serve(
		service("build.bazel.remote.execution.v2.ContentAddressableStorage", map[string]unaryFn{
			"FindMissingBlobs": func(ctx context.Context) error {
				if rand.IntN(40) == 0 {
					rpcz.SetPhase(ctx, "pebble: waiting for read lock")
					log.CtxWarningf(ctx, "FindMissingBlobs: 2481 digests, partition PART_DEFAULT, slow lookup")
					return sleep(ctx, jitter(30*time.Second, 3*time.Minute))
				}
				return sleep(ctx, jitter(2*time.Millisecond, 300*time.Millisecond))
			},
			"BatchReadBlobs": func(ctx context.Context) error {
				return sleep(ctx, jitter(5*time.Millisecond, 2*time.Second))
			},
		}, nil),
		service("distributed_cache.DistributedCache", map[string]unaryFn{
			"FindMissing": func(ctx context.Context) error {
				rpcz.SetPhase(ctx, "waiting on peer cache-7")
				return sleep(ctx, jitter(time.Second, 90*time.Second))
			},
		}, nil),
		service("google.bytestream.ByteStream", nil, map[string]streamFn{
			"Write": func(ctx context.Context, ss grpc.ServerStream) error {
				log.CtxInfof(ctx, "ByteStream Write: uploads/%s/blobs/%x/%d", id(), rand.Uint64(), rand.IntN(1<<28))
				for ss.RecvMsg(&pspb.PingRequest{}) == nil {
				}
				return nil
			},
			// The client never reads, so the server blocks on flow control.
			"Read": func(ctx context.Context, ss grpc.ServerStream) error {
				big := &wrapperspb.BytesValue{Value: make([]byte, 1<<20)}
				for {
					if err := ss.SendMsg(big); err != nil {
						return err
					}
				}
			},
		}),
	)
	cache := dial(cacheAddr, true)

	// App server: calls the cache.
	appAddr := serve(
		service("build.bazel.remote.execution.v2.Execution", nil, map[string]streamFn{
			"Execute": func(ctx context.Context, ss grpc.ServerStream) error {
				ctx = log.EnrichContext(ctx, "invocation_id", id())
				ctx = log.EnrichContext(ctx, "execution_id", "uploads/"+id()+"/blobs/"+fmt.Sprintf("%x", rand.Uint64())+"/142")
				if err := ss.RecvMsg(&pspb.PingRequest{}); err != nil {
					return err
				}
				rpcz.SetPhase(ctx, "checking action cache")
				log.CtxInfof(ctx, "Execute: action %x/142, skip_cache_lookup=false", rand.Uint64())
				if err := invoke(ctx, cache, "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs"); err != nil {
					return err
				}
				rpcz.SetPhase(ctx, "waiting for task to be scheduled")
				log.CtxInfof(ctx, "Scheduling task on pool %q, os=linux arch=amd64", "default")
				if err := sleep(ctx, jitter(100*time.Millisecond, 5*time.Second)); err != nil {
					return err
				}
				rpcz.SetPhase(ctx, "streaming operation updates")
				log.CtxInfof(ctx, "Task leased by executor %s", "executor-"+id()[:8])
				for range rand.IntN(30) {
					if err := sleep(ctx, jitter(500*time.Millisecond, 3*time.Second)); err != nil {
						return err
					}
					if err := ss.SendMsg(&pspb.PingResponse{}); err != nil {
						return err
					}
				}
				log.CtxInfof(ctx, "Execution complete, exit code 0")
				return nil
			},
		}),
		service("scheduler.Scheduler", nil, map[string]streamFn{
			"RegisterAndStreamWork": func(ctx context.Context, ss grpc.ServerStream) error {
				ctx = log.EnrichContext(ctx, "executor_id", "executor-"+id()[:8])
				log.CtxInfof(ctx, "Executor registered, pool=default capacity=16 cores")
				for {
					if err := ss.RecvMsg(&pspb.PingRequest{}); err != nil {
						return err
					}
					if err := ss.SendMsg(&pspb.PingResponse{}); err != nil {
						return err
					}
				}
			},
		}),
		service("google.devtools.build.v1.PublishBuildEvent", nil, map[string]streamFn{
			"PublishBuildToolEventStream": func(ctx context.Context, ss grpc.ServerStream) error {
				ctx = log.EnrichContext(ctx, "invocation_id", id())
				log.CtxInfof(ctx, "Opened invocation channel")
				for n := 0; ; n++ {
					if err := ss.RecvMsg(&pspb.PingRequest{}); err != nil {
						log.CtxInfof(ctx, "Closed invocation channel after %d events", n)
						return nil
					}
					if n%25 == 0 {
						rpcz.SetPhase(ctx, "flushing event log chunk")
						log.CtxInfof(ctx, "Flushed event log chunk %d", n/25)
						if err := invoke(ctx, cache, "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs"); err != nil {
							return err
						}
						rpcz.SetPhase(ctx, tracker.PhaseRunning)
					}
					if err := ss.SendMsg(&pspb.PingResponse{}); err != nil {
						return err
					}
				}
			},
		}),
		service("buildbuddy.service.BuildBuddyService", map[string]unaryFn{
			"GetInvocation": func(ctx context.Context) error {
				ctx = log.EnrichContext(ctx, "invocation_id", id())
				ctx = log.EnrichContext(ctx, "group_id", "GR"+fmt.Sprint(rand.Int64N(1e12)))
				rpcz.SetPhase(ctx, "querying invocation DB")
				if err := sleep(ctx, jitter(10*time.Millisecond, 800*time.Millisecond)); err != nil {
					return err
				}
				if rand.IntN(4) == 0 {
					rpcz.SetPhase(ctx, "checking cache for artifacts")
					return invoke(ctx, cache, "/distributed_cache.DistributedCache/FindMissing")
				}
				return nil
			},
		}, nil),
	)
	app := dial(appAddr, false)
	cacheExternal := dial(cacheAddr, false)

	// Load generators (untracked clients, like Bazel and executors).
	loop := func(every time.Duration, fn func()) {
		go func() {
			for {
				go fn()
				time.Sleep(jitter(every/2, every*3/2))
			}
		}()
	}
	streamFor := func(conn *grpc.ClientConn, method string, timeout time.Duration, sendEvery time.Duration, n int) {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		s, err := conn.NewStream(ctx, bidi, method)
		if err != nil {
			return
		}
		go func() {
			for s.RecvMsg(&pspb.PingResponse{}) == nil {
			}
		}()
		for range n {
			if s.SendMsg(&pspb.PingRequest{}) != nil {
				return
			}
			if sleep(ctx, jitter(sendEvery/2, sendEvery*3/2)) != nil {
				return
			}
		}
		s.CloseSend()
		<-ctx.Done()
	}

	// Long-lived executor streams: mostly waiting on the client.
	for range 12 {
		go func() {
			for {
				streamFor(app, "/scheduler.Scheduler/RegisterAndStreamWork", jitter(5*time.Minute, 30*time.Minute), 20*time.Second, 1<<30)
			}
		}()
	}
	loop(400*time.Millisecond, func() {
		streamFor(app, "/build.bazel.remote.execution.v2.Execution/Execute", 10*time.Minute, time.Hour, 1)
	})
	loop(3*time.Second, func() {
		streamFor(app, "/google.devtools.build.v1.PublishBuildEvent/PublishBuildToolEventStream", 10*time.Minute, 300*time.Millisecond, 20+rand.IntN(300))
	})
	loop(150*time.Millisecond, func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = invoke(ctx, app, "/buildbuddy.service.BuildBuddyService/GetInvocation")
	})
	loop(50*time.Millisecond, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		_ = invoke(ctx, cacheExternal, "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs")
	})
	loop(200*time.Millisecond, func() {
		streamFor(cacheExternal, "/google.bytestream.ByteStream/Write", time.Minute, 200*time.Millisecond, 1+rand.IntN(20))
	})
	// A couple of reads whose client stopped reading.
	for range 2 {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
			defer cancel()
			s, err := cacheExternal.NewStream(ctx, bidi, "/google.bytestream.ByteStream/Read")
			if err != nil {
				return
			}
			s.SendMsg(&pspb.PingRequest{})
			<-ctx.Done()
		}()
	}

	http.Handle("/debug/rpcz", page.Handler(tr))
	fmt.Printf("serving http://localhost:%d/debug/rpcz\n", *port)
	if err := http.ListenAndServe(fmt.Sprintf(":%d", *port), nil); err != nil {
		panic(err)
	}
}
