// Package sidecar is the entrypoint for the bb CLI's sidecar binary: the
// long-lived helper process that bazel talks to in place of the configured
// BES and remote cache backends. It wires up the gRPC services and listens on
// a unix socket; the CLI side that starts and manages this process lives in
// cli/sidecar.
//
// Related packages:
//   - cli/sidecar — CLI-side lifecycle management (start, reuse, argv rewrite)
//     for the sidecar process built from this package.
//   - cli/sidecar_proxy — the gRPC services (ByteStream/CAS/AC/Capabilities)
//     this binary exposes to bazel.
//
// TODO: Move this out of `cmd` since it is no longer a cmd.
package sidecar

import (
	"context"
	"flag"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/buildbuddy-io/buildbuddy/cli/config"
	"github.com/buildbuddy-io/buildbuddy/cli/devnull"
	"github.com/buildbuddy-io/buildbuddy/cli/sidecar_proxy"
	"github.com/buildbuddy-io/buildbuddy/server/backends/disk_cache"
	"github.com/buildbuddy-io/buildbuddy/server/build_event_protocol/build_event_proxy"
	"github.com/buildbuddy-io/buildbuddy/server/build_event_protocol/build_event_server"
	"github.com/buildbuddy-io/buildbuddy/server/nullauth"
	"github.com/buildbuddy-io/buildbuddy/server/real_environment"
	"github.com/buildbuddy-io/buildbuddy/server/rpc/interceptors"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/bazel_request"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_client"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_server"
	"github.com/buildbuddy-io/buildbuddy/server/util/healthcheck"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"

	bspb "github.com/buildbuddy-io/buildbuddy/proto/bytestream"
	pepb "github.com/buildbuddy-io/buildbuddy/proto/publish_build_event"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/sidecar"
)

const (
	// Default max size for the sidecar's local cache.
	defaultMaxCacheSizeBytes = 10_000_000_000 // 10 GB

	// How long the API keys set for an invocation are used.
	credentialsTTL = 24 * time.Hour
)

var (
	serverType = flag.String("server_type", "sidecar", "The server type to match on health checks")

	listenAddr  = flag.String("listen_addr", "localhost:1991", "Local address to listen on.")
	besBackend  = flag.String("bes_backend", "", "Server address to proxy build events to. Multiple servers can be specified if comma-separated.")
	remoteCache = flag.String("remote_cache", "", "Server address to cache events to.")

	cacheDir          = flag.String("cache_dir", "", "Root directory to use for local cache")
	cacheMaxSizeBytes = flag.Int64("cache_max_size_bytes", 0, "Max cache size, in bytes")
	inactivityTimeout = flag.Duration("inactivity_timeout", 5*time.Minute, "Sidecar will terminate after this much inactivity")
	besSynchronous    = flag.Bool("bes_synchronous", false, "If true, wait until acknowledged")
)

var (
	lastUseMu sync.RWMutex
	lastUse   time.Time
)

func maybeUpdateLastUse() {
	lastUseMu.RLock()
	needsUpdate := time.Since(lastUse) > time.Second
	lastUseMu.RUnlock()

	if !needsUpdate {
		return
	}

	lastUseMu.Lock()
	lastUse = time.Now()
	lastUseMu.Unlock()
}

func startInactivityWatcher(ctx context.Context, inactiveCallbackFn func()) {
	maybeUpdateLastUse()
	go func() {
		active := true
		for active {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
				lastUseMu.RLock()
				if time.Since(lastUse) > *inactivityTimeout {
					active = false
				}
				lastUseMu.RUnlock()
			}
		}
		inactiveCallbackFn()
	}()
}

func inactivityUnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		maybeUpdateLastUse()
		return handler(ctx, req)
	}
}

func inactivityStreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		maybeUpdateLastUse()
		return handler(srv, stream)
	}
}

func initializeEnv() *real_environment.RealEnv {
	healthChecker := healthcheck.NewHealthChecker(*serverType)
	env := real_environment.NewRealEnv(healthChecker)
	env.SetAuthenticator(&nullauth.NullAuthenticator{})
	env.SetBuildEventHandler(&devnull.BuildEventHandler{})
	return env
}

func initializeGRPCServer(env *real_environment.RealEnv, svc *sidecarService) (*grpc.Server, net.Listener) {
	var lis net.Listener
	var err error
	if after, ok := strings.CutPrefix(*listenAddr, "unix://"); ok {
		sockPath := after
		lis, err = net.Listen("unix", sockPath)
		// The API keys set for invocations must only be used by the user that
		// set them.
		lis = sameUserListener{lis}
		svc.credentials = make(map[string]invocationCredentials)
	} else {
		lis, err = net.Listen("tcp", *listenAddr)
	}
	if err != nil {
		log.Fatalf("Failed to listen: %s", err.Error())
	}
	log.Debugf("gRPC listening on %q", *listenAddr)
	grpcOptions := []grpc.ServerOption{
		interceptors.GetUnaryInterceptor(env),
		interceptors.GetStreamInterceptor(env),
		grpc.ChainUnaryInterceptor(inactivityUnaryInterceptor(), svc.credentialsUnaryInterceptor(), interceptors.PropagateMetadataUnaryInterceptor(authutil.APIKeyHeader)),
		grpc.ChainStreamInterceptor(inactivityStreamInterceptor(), svc.credentialsStreamInterceptor(), interceptors.PropagateMetadataStreamInterceptor(authutil.APIKeyHeader)),
		grpc.MaxRecvMsgSize(grpc_server.MaxRecvMsgSizeBytes()),
		grpc_server.KeepaliveEnforcementPolicy(),
	}
	grpcServer := grpc.NewServer(grpcOptions...)
	reflection.Register(grpcServer)
	return grpcServer, lis
}

func registerBESProxy(env *real_environment.RealEnv, grpcServer *grpc.Server) {
	buildEventProxyClients := make([]pepb.PublishBuildEventClient, 0)
	targets := make([]string, 0)
	for besBE := range strings.SplitSeq(*besBackend, ",") {
		besTarget := normalizeGrpcTarget(besBE)
		targets = append(targets, besTarget)
		buildEventProxyClients = append(buildEventProxyClients, build_event_proxy.NewBuildEventProxyClient(env, besTarget, *besSynchronous))
	}
	env.SetBuildEventProxyClients(buildEventProxyClients)

	// Register to handle build event protocol messages.
	buildEventServer, err := build_event_server.NewBuildEventProtocolServer(env, *besSynchronous)
	if err != nil {
		log.Fatalf("Error initializing BuildEventProtocolServer: %s", err.Error())
	}
	pepb.RegisterPublishBuildEventServer(grpcServer, buildEventServer)
	log.Infof("BES proxy: will proxy requests to %q", strings.Join(targets, ", "))
}

func registerCacheProxy(ctx context.Context, env *real_environment.RealEnv, grpcServer *grpc.Server) {
	cacheTarget := normalizeGrpcTarget(*remoteCache)
	conn, err := grpc_client.DialSimple(cacheTarget)
	if err != nil {
		log.Fatalf("Error dialing remote cache: %s", err.Error())
	}
	cacheProxy, err := sidecar_proxy.NewCacheProxy(ctx, env, conn)
	if err != nil {
		log.Fatalf("Error initializing cache proxy: %s", err.Error())
	}
	bspb.RegisterByteStreamServer(grpcServer, cacheProxy)
	repb.RegisterActionCacheServer(grpcServer, cacheProxy)
	repb.RegisterContentAddressableStorageServer(grpcServer, cacheProxy)
	repb.RegisterCapabilitiesServer(grpcServer, cacheProxy)
	log.Infof("Cache proxy: will proxy requests to %s", cacheTarget)
}

type sidecarService struct {
	mu sync.Mutex
	// credentials maps invocation IDs to the API keys set for them. It is nil
	// unless the sidecar listens on a unix socket.
	credentials map[string]invocationCredentials
}

type invocationCredentials struct {
	cacheAPIKey, besAPIKey string
	expires                time.Time
}

func (s *sidecarService) SetCredentials(ctx context.Context, req *scpb.SetCredentialsRequest) (*scpb.SetCredentialsResponse, error) {
	if req.GetInvocationId() == "" {
		return nil, status.InvalidArgumentError("invocation_id is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.credentials == nil {
		return nil, status.FailedPreconditionError("credentials can only be set over a unix socket")
	}
	now := time.Now()
	for iid, c := range s.credentials {
		if now.After(c.expires) {
			delete(s.credentials, iid)
		}
	}
	s.credentials[req.GetInvocationId()] = invocationCredentials{
		cacheAPIKey: req.GetCacheApiKey(),
		besAPIKey:   req.GetBesApiKey(),
		expires:     now.Add(credentialsTTL),
	}
	return &scpb.SetCredentialsResponse{}, nil
}

// withCredentials adds the API key set for the invocation of a request to its
// incoming metadata if it doesn't carry one, so that the request is forwarded
// as if Bazel had sent the API key.
func (s *sidecarService) withCredentials(ctx context.Context, fullMethod string) context.Context {
	md, _ := metadata.FromIncomingContext(ctx)
	if len(md.Get(authutil.APIKeyHeader)) > 0 {
		return ctx
	}
	iid := bazel_request.GetInvocationID(ctx)
	if iid == "" {
		return ctx
	}
	s.mu.Lock()
	c, ok := s.credentials[iid]
	s.mu.Unlock()
	if !ok || time.Now().After(c.expires) {
		return ctx
	}
	apiKey := c.cacheAPIKey
	if strings.HasPrefix(fullMethod, "/"+pepb.PublishBuildEvent_ServiceDesc.ServiceName+"/") {
		apiKey = c.besAPIKey
	}
	if apiKey == "" {
		return ctx
	}
	md = md.Copy()
	md.Set(authutil.APIKeyHeader, apiKey)
	return metadata.NewIncomingContext(ctx, md)
}

func (s *sidecarService) credentialsUnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return handler(s.withCredentials(ctx, info.FullMethod), req)
	}
}

func (s *sidecarService) credentialsStreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return handler(srv, &contextServerStream{stream, s.withCredentials(stream.Context(), info.FullMethod)})
	}
}

type contextServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *contextServerStream) Context() context.Context {
	return s.ctx
}

// sameUserListener only accepts connections from processes of the user that
// runs the sidecar.
type sameUserListener struct {
	net.Listener
}

func (l sameUserListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		uid, err := peerUID(conn)
		if err == nil && uid == os.Getuid() {
			return conn, nil
		}
		log.Warningf("Rejecting connection from user %d: %v", uid, err)
		conn.Close()
	}
}

func (s *sidecarService) Ping(ctx context.Context, req *scpb.PingRequest) (*scpb.PingResponse, error) {
	return &scpb.PingResponse{}, nil
}

func normalizeGrpcTarget(target string) string {
	if strings.HasPrefix(target, "grpc://") || strings.HasPrefix(target, "grpcs://") {
		return target
	}
	return "grpcs://" + target
}

func initializeDiskCache(env *real_environment.RealEnv) {
	maxSizeBytes := int64(defaultMaxCacheSizeBytes)
	if *cacheMaxSizeBytes != 0 {
		maxSizeBytes = *cacheMaxSizeBytes
	}
	c, err := disk_cache.NewDiskCache(env, &disk_cache.Options{RootDirectory: *cacheDir}, maxSizeBytes)
	if err != nil {
		log.Fatalf("Error configuring cache: %s", err)
	}
	env.SetCache(c)
}

func Handle() {
	if os.Getenv(config.BbIsSidecar) != "1" {
		return
	}
	defer os.Exit(0)

	flag.Parse()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := log.Configure(); err != nil {
		log.Fatalf("Failed to configure logging: %s", err)
	}

	env := initializeEnv()
	svc := &sidecarService{}
	grpcServer, lis := initializeGRPCServer(env, svc)
	env.GetHealthChecker().RegisterShutdownFunction(grpc_server.GRPCShutdownFunc(grpcServer))

	// Shutdown the server gracefully after a period of inactivity configurable
	// with the --inactivity_timeout flag.
	startInactivityWatcher(ctx, func() {
		env.GetHealthChecker().Shutdown()
	})

	if *cacheDir != "" {
		initializeDiskCache(env)
	}
	if *besBackend != "" {
		registerBESProxy(env, grpcServer)
	}
	if *remoteCache != "" {
		registerCacheProxy(ctx, env, grpcServer)
	}
	if *besBackend == "" && *remoteCache == "" {
		log.Fatal("No services configured. At least one of --bes_backend or --remote_cache must be provided!")
	}

	scpb.RegisterSidecarServer(grpcServer, svc)

	log.Printf("Listening on %s", lis.Addr())
	grpcServer.Serve(lis)
	env.GetHealthChecker().WaitForGracefulShutdown()
}
