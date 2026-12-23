package interceptors_test

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/rpc/interceptors"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testauth"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testenv"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testport"
	"github.com/buildbuddy-io/buildbuddy/server/util/authutil"
	"github.com/buildbuddy-io/buildbuddy/server/util/clientip"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_client"
	"github.com/buildbuddy-io/buildbuddy/server/util/grpc_server"
	"github.com/buildbuddy-io/buildbuddy/server/util/log"
	"github.com/buildbuddy-io/buildbuddy/server/util/random"
	"github.com/buildbuddy-io/buildbuddy/server/util/status"
	"github.com/buildbuddy-io/buildbuddy/server/util/subdomain"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	apipb "github.com/buildbuddy-io/buildbuddy/proto/api/v1"
	pspb "github.com/buildbuddy-io/buildbuddy/proto/ping_service"
)

type pingServer struct {
	lastClientIP   string
	lastSubdomain  string
	lastIncomingMD metadata.MD
	lastOutgoingMD metadata.MD
}

type apiServer struct {
	apipb.UnimplementedApiServiceServer
	runCalls int
}

func (s *apiServer) Run(ctx context.Context, req *apipb.RunRequest) (*apipb.RunResponse, error) {
	s.runCalls++
	return &apipb.RunResponse{}, nil
}

func (p *pingServer) Ping(ctx context.Context, req *pspb.PingRequest) (*pspb.PingResponse, error) {
	p.lastClientIP = clientip.Get(ctx)
	p.lastSubdomain = subdomain.Get(ctx)
	p.lastIncomingMD, _ = metadata.FromIncomingContext(ctx)
	p.lastOutgoingMD, _ = metadata.FromOutgoingContext(ctx)
	return &pspb.PingResponse{
		Tag: req.GetTag(),
	}, nil
}

func TestRoleAuthInterceptor_AppliesToAPIService(t *testing.T) {
	listenAddr := fmt.Sprintf("localhost:%d", testport.FindFree(t))

	member := testauth.User("member", "GR1")
	env := testenv.GetTestEnv(t)
	env.SetAuthenticator(testauth.NewTestAuthenticator(t, map[string]interfaces.UserInfo{
		"member": member,
	}))

	grpcServer := grpc.NewServer(grpc_server.CommonGRPCServerOptions(env)...)
	server := &apiServer{}
	apipb.RegisterApiServiceServer(grpcServer, server)
	lis, err := net.Listen("tcp", listenAddr)
	require.NoError(t, err)
	go func() { grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.Dial(listenAddr, grpc.WithInsecure())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	client := apipb.NewApiServiceClient(conn)

	_, err = client.Run(context.Background(), &apipb.RunRequest{})
	require.True(t, status.IsPermissionDeniedError(err), "expected PermissionDenied, got %v", err)

	ctx := metadata.AppendToOutgoingContext(context.Background(), authutil.APIKeyHeader, "member")
	_, err = client.Run(ctx, &apipb.RunRequest{})
	require.NoError(t, err)
	require.Equal(t, 1, server.runCalls)
}

func TestClientIPInterceptor_FallsBackToPeerAddress(t *testing.T) {
	ctx := context.Background()
	listenAddr := fmt.Sprintf("localhost:%d", testport.FindFree(t))

	env := testenv.GetTestEnv(t)
	grpcOptions := grpc_server.CommonGRPCServerOptions(env)
	grpcServer := grpc.NewServer(grpcOptions...)
	ps := &pingServer{}
	pspb.RegisterApiServer(grpcServer, ps)

	lis, err := net.Listen("tcp", listenAddr)
	require.NoError(t, err)
	go func() {
		grpcServer.Serve(lis)
	}()
	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.Dial(listenAddr, grpc.WithInsecure())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	client := pspb.NewApiClient(conn)
	_, err = client.Ping(ctx, &pspb.PingRequest{Tag: 123})
	require.NoError(t, err)

	assert.Equal(t, "127.0.0.1", ps.lastClientIP)
}

func BenchmarkBare(b *testing.B) {
	ctx := context.Background()
	listenAddr := fmt.Sprintf("localhost:%d", testport.FindFree(b))
	grpcServer := grpc.NewServer()
	ps := &pingServer{}
	pspb.RegisterApiServer(grpcServer, ps)

	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		b.Fatal(err)
	}
	go func() {
		grpcServer.Serve(lis)
	}()

	conn, err := grpc.Dial(listenAddr, grpc.WithInsecure())
	if err != nil {
		b.Fatal(err)
	}
	client := pspb.NewApiClient(conn)

	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		b.StopTimer()
		req := &pspb.PingRequest{
			Tag: random.RandUint64(),
		}
		b.StartTimer()
		rsp, err := client.Ping(ctx, req)
		if err != nil {
			b.Fatal(err)
		}
		if rsp.GetTag() != req.GetTag() {
			b.Fatal("tag mismatch")
		}
	}
	grpcServer.Stop()
}

func BenchmarkInstrumentedClient(b *testing.B) {
	*log.LogLevel = "error"
	*log.IncludeShortFileName = true
	log.Configure()

	ctx := context.Background()
	listenAddr := fmt.Sprintf("localhost:%d", testport.FindFree(b))

	grpcServer := grpc.NewServer()
	ps := &pingServer{}
	pspb.RegisterApiServer(grpcServer, ps)

	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		b.Fatal(err)
	}
	go func() {
		grpcServer.Serve(lis)
	}()

	conn, err := grpc_client.DialSimple("grpc://" + listenAddr)
	if err != nil {
		b.Fatal(err)
	}
	client := pspb.NewApiClient(conn)

	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		b.StopTimer()
		req := &pspb.PingRequest{
			Tag: random.RandUint64(),
		}
		b.StartTimer()
		rsp, err := client.Ping(ctx, req)
		if err != nil {
			b.Fatal(err)
		}
		if rsp.GetTag() != req.GetTag() {
			b.Fatal("tag mismatch")
		}
	}
	grpcServer.Stop()
}

func BenchmarkInstrumentedServer(b *testing.B) {
	*log.LogLevel = "error"
	*log.IncludeShortFileName = true
	log.Configure()

	ctx := context.Background()
	listenAddr := fmt.Sprintf("localhost:%d", testport.FindFree(b))

	env := testenv.GetTestEnv(b)
	grpcOptions := grpc_server.CommonGRPCServerOptions(env)
	grpcServer := grpc.NewServer(grpcOptions...)
	ps := &pingServer{}
	pspb.RegisterApiServer(grpcServer, ps)

	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		b.Fatal(err)
	}
	go func() {
		grpcServer.Serve(lis)
	}()

	conn, err := grpc.Dial(listenAddr, grpc.WithInsecure())
	if err != nil {
		b.Fatal(err)
	}
	client := pspb.NewApiClient(conn)

	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		b.StopTimer()
		req := &pspb.PingRequest{
			Tag: random.RandUint64(),
		}
		b.StartTimer()
		rsp, err := client.Ping(ctx, req)
		if err != nil {
			b.Fatal(err)
		}
		if rsp.GetTag() != req.GetTag() {
			b.Fatal("tag mismatch")
		}
	}
	grpcServer.Stop()
}

func BenchmarkInstrumentedAll(b *testing.B) {
	*log.LogLevel = "error"
	*log.IncludeShortFileName = true
	log.Configure()

	ctx := context.Background()
	listenAddr := fmt.Sprintf("localhost:%d", testport.FindFree(b))

	env := testenv.GetTestEnv(b)
	grpcOptions := grpc_server.CommonGRPCServerOptions(env)
	grpcServer := grpc.NewServer(grpcOptions...)
	ps := &pingServer{}
	pspb.RegisterApiServer(grpcServer, ps)

	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		b.Fatal(err)
	}
	go func() {
		grpcServer.Serve(lis)
	}()

	conn, err := grpc_client.DialSimple("grpc://" + listenAddr)
	if err != nil {
		b.Fatal(err)
	}
	client := pspb.NewApiClient(conn)

	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		b.StopTimer()
		req := &pspb.PingRequest{
			Tag: random.RandUint64(),
		}
		b.StartTimer()
		rsp, err := client.Ping(ctx, req)
		if err != nil {
			b.Fatal(err)
		}
		if rsp.GetTag() != req.GetTag() {
			b.Fatal("tag mismatch")
		}
	}
	grpcServer.Stop()
}

// fakeValidatedIdentityKey is the context key under which the fake stores the
// validated identity, mirroring the real service's private context key.
const fakeValidatedIdentityKey = "test-validated-client-identity"

// fakeClientIdentityService mimics the real client-identity service's
// validate-then-read contract: ValidateIncomingIdentity reads the identity from
// the incoming header and stores it in the context, and IdentityFromContext
// reads it back. This lets the test verify that the identity interceptor runs
// (populating the context) before addClientIPToContext reads the identity — i.e.
// that the interceptor ordering is correct; if they were reordered,
// IdentityFromContext would return NotFound and the override would not happen.
//
// The header carries the bare client name rather than a signed JWT; JWT
// signing/validation is covered by the clientidentity package's own tests.
type fakeClientIdentityService struct {
	interfaces.ClientIdentityService
}

func (f *fakeClientIdentityService) AddIdentityToContext(ctx context.Context) (context.Context, error) {
	return ctx, nil
}

func (f *fakeClientIdentityService) NewIdentityHeader(si *interfaces.ClientIdentity, expiration time.Duration) (string, error) {
	return "", nil
}

func (f *fakeClientIdentityService) CachedIdentityHeader(si *interfaces.ClientIdentity) (string, error) {
	return "", nil
}

func (f *fakeClientIdentityService) ValidateIncomingIdentity(ctx context.Context) (context.Context, error) {
	vals := metadata.ValueFromIncomingContext(ctx, authutil.ClientIdentityHeaderName)
	if len(vals) == 0 {
		return ctx, nil
	}
	return context.WithValue(ctx, fakeValidatedIdentityKey, &interfaces.ClientIdentity{Client: vals[0]}), nil
}

func (f *fakeClientIdentityService) IdentityFromContext(ctx context.Context) (*interfaces.ClientIdentity, error) {
	si, ok := ctx.Value(fakeValidatedIdentityKey).(*interfaces.ClientIdentity)
	if !ok {
		return nil, status.NotFoundError("identity not presented")
	}
	return si, nil
}

func TestTrustedClientIPInterceptor(t *testing.T) {
	const assertedIP = "10.1.2.3"

	for _, tc := range []struct {
		name string
		// clientIdentity is sent in the client-identity header; "" sends none.
		clientIdentity string
		// xff is sent as X-Forwarded-For header lines, one per element. When
		// set, the server trusts X-Forwarded-For and picks its last entry.
		xff    []string
		wantIP string
	}{
		{
			name:           "proxy identity may assert client IP",
			clientIdentity: interfaces.ClientIdentityGRPCProxy,
			wantIP:         assertedIP,
		},
		{
			name:           "app identity may not assert client IP",
			clientIdentity: interfaces.ClientIdentityApp,
			wantIP:         "127.0.0.1",
		},
		{
			name:           "cache-proxy identity may not assert client IP",
			clientIdentity: interfaces.ClientIdentityCacheProxy,
			wantIP:         "127.0.0.1",
		},
		{
			name:           "untrusted caller without identity may not assert client IP",
			clientIdentity: "",
			wantIP:         "127.0.0.1",
		},
		{
			name:           "proxy identity takes precedence over X-Forwarded-For",
			clientIdentity: interfaces.ClientIdentityGRPCProxy,
			xff:            []string{"9.9.9.9, 8.8.8.8"},
			wantIP:         assertedIP,
		},
		{
			name:           "app identity ignores asserted IP and uses last X-Forwarded-For entry",
			clientIdentity: interfaces.ClientIdentityApp,
			xff:            []string{"9.9.9.9, 8.8.8.8"},
			wantIP:         "8.8.8.8",
		},
		{
			name:           "uses last entry across multiple X-Forwarded-For lines",
			clientIdentity: interfaces.ClientIdentityApp,
			xff:            []string{"9.9.9.9", "8.8.8.8"},
			wantIP:         "8.8.8.8",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if len(tc.xff) > 0 {
				flags.Set(t, "auth.trust_xforwardedfor_header", true)
				flags.Set(t, "auth.xforwardedfor_trusted_hops", 1)
			}
			listenAddr := fmt.Sprintf("localhost:%d", testport.FindFree(t))

			env := testenv.GetTestEnv(t)
			env.SetClientIdentityService(&fakeClientIdentityService{})

			grpcServer := grpc.NewServer(grpc_server.CommonGRPCServerOptions(env)...)
			ps := &pingServer{}
			pspb.RegisterApiServer(grpcServer, ps)

			lis, err := net.Listen("tcp", listenAddr)
			require.NoError(t, err)
			go func() { grpcServer.Serve(lis) }()
			t.Cleanup(grpcServer.Stop)

			conn, err := grpc.Dial(listenAddr, grpc.WithInsecure())
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			ctx := metadata.AppendToOutgoingContext(context.Background(), clientip.HeaderName, assertedIP)
			for _, v := range tc.xff {
				ctx = metadata.AppendToOutgoingContext(ctx, "x-forwarded-for", v)
			}
			if tc.clientIdentity != "" {
				ctx = metadata.AppendToOutgoingContext(ctx, authutil.ClientIdentityHeaderName, tc.clientIdentity)
			}
			_, err = pspb.NewApiClient(conn).Ping(ctx, &pspb.PingRequest{Tag: 123})
			require.NoError(t, err)

			assert.Equal(t, tc.wantIP, ps.lastClientIP)
		})
	}
}

func TestTrustedSubdomainInterceptor(t *testing.T) {
	const assertedSubdomain = "acme"

	for _, tc := range []struct {
		name string
		// clientIdentity is sent in the client-identity header; "" sends none.
		clientIdentity string
		wantSubdomain  string
	}{
		{
			name:           "proxy identity may assert subdomain",
			clientIdentity: interfaces.ClientIdentityGRPCProxy,
			wantSubdomain:  assertedSubdomain,
		},
		{
			name:           "app identity may not assert subdomain",
			clientIdentity: interfaces.ClientIdentityApp,
			wantSubdomain:  "",
		},
		{
			name:           "cache-proxy identity may not assert subdomain",
			clientIdentity: interfaces.ClientIdentityCacheProxy,
			wantSubdomain:  "",
		},
		{
			name:           "untrusted caller without identity may not assert subdomain",
			clientIdentity: "",
			wantSubdomain:  "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags.Set(t, "app.enable_subdomain_matching", true)
			listenAddr := fmt.Sprintf("localhost:%d", testport.FindFree(t))

			env := testenv.GetTestEnv(t)
			env.SetClientIdentityService(&fakeClientIdentityService{})

			grpcServer := grpc.NewServer(grpc_server.CommonGRPCServerOptions(env)...)
			ps := &pingServer{}
			pspb.RegisterApiServer(grpcServer, ps)

			lis, err := net.Listen("tcp", listenAddr)
			require.NoError(t, err)
			go func() { grpcServer.Serve(lis) }()
			t.Cleanup(grpcServer.Stop)

			conn, err := grpc.Dial(listenAddr, grpc.WithInsecure())
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			ctx := metadata.AppendToOutgoingContext(context.Background(), subdomain.HeaderName, assertedSubdomain)
			if tc.clientIdentity != "" {
				ctx = metadata.AppendToOutgoingContext(ctx, authutil.ClientIdentityHeaderName, tc.clientIdentity)
			}
			_, err = pspb.NewApiClient(conn).Ping(ctx, &pspb.PingRequest{Tag: 123})
			require.NoError(t, err)

			assert.Equal(t, tc.wantSubdomain, ps.lastSubdomain)
		})
	}
}

// TestSubdomainInterceptorIgnoresHeaderWhenMatchingDisabled verifies that a
// trusted proxy can't turn on subdomain restrictions for a server that has
// subdomain matching disabled.
func TestSubdomainInterceptorIgnoresHeaderWhenMatchingDisabled(t *testing.T) {
	flags.Set(t, "app.enable_subdomain_matching", false)
	listenAddr := fmt.Sprintf("localhost:%d", testport.FindFree(t))

	env := testenv.GetTestEnv(t)
	env.SetClientIdentityService(&fakeClientIdentityService{})

	grpcServer := grpc.NewServer(grpc_server.CommonGRPCServerOptions(env)...)
	ps := &pingServer{}
	pspb.RegisterApiServer(grpcServer, ps)

	lis, err := net.Listen("tcp", listenAddr)
	require.NoError(t, err)
	go func() { grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.Dial(listenAddr, grpc.WithInsecure())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	ctx := metadata.AppendToOutgoingContext(context.Background(), subdomain.HeaderName, "acme")
	ctx = metadata.AppendToOutgoingContext(ctx, authutil.ClientIdentityHeaderName, interfaces.ClientIdentityGRPCProxy)
	_, err = pspb.NewApiClient(conn).Ping(ctx, &pspb.PingRequest{Tag: 123})
	require.NoError(t, err)

	assert.Equal(t, "", ps.lastSubdomain)
}

func TestInternalHeadersAreStrippedBeforePropagation(t *testing.T) {
	const internalHeader = authutil.InternalHeaderPrefix + "test"

	for _, tc := range []struct {
		name           string
		clientIdentity string // sent in the client-identity header; "" sends none
		wantStripped   bool
	}{
		{
			name:           "untrusted caller without identity is stripped",
			clientIdentity: "",
			wantStripped:   true,
		},
		{
			name:           "untrusted caller with unknown identity is stripped",
			clientIdentity: "some-untrusted-client",
			wantStripped:   true,
		},
		{
			name:           "grpc-proxy identity is preserved",
			clientIdentity: interfaces.ClientIdentityGRPCProxy,
			wantStripped:   false,
		},
		{
			name:           "app identity is preserved",
			clientIdentity: interfaces.ClientIdentityApp,
			wantStripped:   false,
		},
		{
			name:           "executor identity is preserved",
			clientIdentity: interfaces.ClientIdentityExecutor,
			wantStripped:   false,
		},
		{
			name:           "cache proxy identity is preserved",
			clientIdentity: interfaces.ClientIdentityCacheProxy,
			wantStripped:   false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listenAddr := fmt.Sprintf("localhost:%d", testport.FindFree(t))

			env := testenv.GetTestEnv(t)
			env.SetClientIdentityService(&fakeClientIdentityService{})

			grpcServer := grpc.NewServer(grpc_server.CommonGRPCServerOptionsWithConfig(env, grpc_server.GRPCServerConfig{
				ExtraChainedUnaryInterceptors: []grpc.UnaryServerInterceptor{
					interceptors.PropagateMetadataUnaryInterceptor(internalHeader),
				},
			})...)
			ps := &pingServer{}
			pspb.RegisterApiServer(grpcServer, ps)

			lis, err := net.Listen("tcp", listenAddr)
			require.NoError(t, err)
			go func() { grpcServer.Serve(lis) }()
			t.Cleanup(grpcServer.Stop)

			conn, err := grpc.Dial(listenAddr, grpc.WithInsecure())
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			ctx := metadata.AppendToOutgoingContext(context.Background(), internalHeader, "spoofed")
			if tc.clientIdentity != "" {
				ctx = metadata.AppendToOutgoingContext(ctx, authutil.ClientIdentityHeaderName, tc.clientIdentity)
			}
			_, err = pspb.NewApiClient(conn).Ping(ctx, &pspb.PingRequest{Tag: 123})
			require.NoError(t, err)

			if tc.wantStripped {
				assert.Empty(t, ps.lastIncomingMD.Get(internalHeader))
				assert.Empty(t, ps.lastOutgoingMD.Get(internalHeader))
			} else {
				assert.Equal(t, []string{"spoofed"}, ps.lastIncomingMD.Get(internalHeader))
				assert.Equal(t, []string{"spoofed"}, ps.lastOutgoingMD.Get(internalHeader))
			}
		})
	}
}

func TestPropagateMetadata(t *testing.T) {
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(
		"x-propagated", "a",
		"x-propagated", "b",
		authutil.ContextTokenStringKey, "jwt-a",
		authutil.ContextTokenStringKey, "jwt-b",
		"x-not-propagated", "c",
	))
	var outgoing metadata.MD
	interceptor := interceptors.PropagateMetadataUnaryInterceptor("x-propagated", authutil.ContextTokenStringKey)
	_, err := interceptor(ctx, nil, &grpc.UnaryServerInfo{}, func(ctx context.Context, req any) (any, error) {
		outgoing, _ = metadata.FromOutgoingContext(ctx)
		return nil, nil
	})
	require.NoError(t, err)
	assert.Equal(t, metadata.Pairs(
		"x-propagated", "a",
		"x-propagated", "b",
		authutil.ContextTokenStringKey, "jwt-b",
	), outgoing)
}
