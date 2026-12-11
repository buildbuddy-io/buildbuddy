package environment

import (
	"context"
	"io/fs"
	"sync"

	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/go-redis/redis/v8"
	"github.com/jonboulle/clockwork"
	"google.golang.org/grpc"

	bbspb "github.com/buildbuddy-io/buildbuddy/proto/buildbuddy_service"
	bspb "github.com/buildbuddy-io/buildbuddy/proto/bytestream"
	cspb "github.com/buildbuddy-io/buildbuddy/proto/cache_service"
	hitpb "github.com/buildbuddy-io/buildbuddy/proto/hit_tracker"
	ofpb "github.com/buildbuddy-io/buildbuddy/proto/oci_fetcher"
	pepb "github.com/buildbuddy-io/buildbuddy/proto/publish_build_event"
	rapb "github.com/buildbuddy-io/buildbuddy/proto/remote_asset"
	repb "github.com/buildbuddy-io/buildbuddy/proto/remote_execution"
	scpb "github.com/buildbuddy-io/buildbuddy/proto/scheduler"
	telpb "github.com/buildbuddy-io/buildbuddy/proto/telemetry"
)

// The environment struct allows for easily injecting many of buildbuddy's core
// dependencies without enumerating them.
//
// Rather than requiring a handler to have a signature like this:
//  - func NewXHandler(a interfaces.A, b interfaces.B, c interfaces.C) *Handler {}
// you can instead have a handler like this:
//   - func NewXHandler(env *environment.Env) *Handler {}
//
// Code that accepts an environment for dependency injection is required to
// gracefully handle missing *optional* dependencies.
//
// Do not put anything in the environment that would not be broadly useful
// across handlers.

type Env interface {
	// The following dependencies are required.
	GetServerContext() context.Context

	// Optional dependencies below here. For example: enterprise-only things,
	// or services that may not always be configured, like webhooks.
	GetDBHandle() interfaces.DBHandle
	// GetStaticFilesystem returns the FS that is used to serve from the /static
	// directory.
	GetStaticFilesystem() fs.FS
	// GetAppFilesystem returns the FS used to serve JS and CSS resources needed
	// by the app, including the app bundle and any lazily loaded JS chunks.
	GetAppFilesystem() fs.FS
	GetBlobstore() interfaces.Blobstore
	GetInvocationDB() interfaces.InvocationDB
	GetHealthChecker() interfaces.HealthChecker
	GetAuthenticator() interfaces.Authenticator
	GetWebhooks() []interfaces.Webhook
	GetBuildEventHandler() interfaces.BuildEventHandler
	GetBuildEventProxyClients() []pepb.PublishBuildEventClient
	GetCache() interfaces.Cache
	GetUserDB() interfaces.UserDB
	GetAuthDB() interfaces.AuthDB
	GetInvocationStatService() interfaces.InvocationStatService
	GetExecutionService() interfaces.ExecutionService
	GetExecutionSearchService() interfaces.ExecutionSearchService
	GetInvocationSearchService() interfaces.InvocationSearchService
	GetSplashPrinter() interfaces.SplashPrinter
	GetActionCacheClient() repb.ActionCacheClient
	GetByteStreamClient() bspb.ByteStreamClient
	GetLocalByteStreamClient() bspb.ByteStreamClient
	GetPooledByteStreamClient() interfaces.PooledByteStreamClient
	GetSchedulerClient() scpb.SchedulerClient
	GetCapabilitiesClient() repb.CapabilitiesClient
	GetRemoteExecutionClient() repb.ExecutionClient
	GetContentAddressableStorageClient() repb.ContentAddressableStorageClient
	GetLocalContentAddressableStorageClient() repb.ContentAddressableStorageClient
	GetAPIService() interfaces.ApiService
	GetFileCache() interfaces.FileCache
	GetRemoteExecutionService() interfaces.RemoteExecutionService
	GetSchedulerService() interfaces.SchedulerService
	GetCacheProxyRegistryService() interfaces.CacheProxyRegistryService
	GetCacheRoutingService() interfaces.CacheRoutingService
	GetTaskRouter() interfaces.TaskRouter
	GetTaskSizer() interfaces.TaskSizer
	GetJWTAuthenticator() interfaces.JWTAuthenticator
	GetDefaultRedisClient() redis.UniversalClient
	GetRemoteExecutionRedisClient() redis.UniversalClient
	GetRemoteExecutionRedisPubSubClient() redis.UniversalClient
	GetMetricsCollector() interfaces.MetricsCollector
	GetKeyValStore() interfaces.KeyValStore
	GetRepoDownloader() interfaces.RepoDownloader
	GetWorkflowService() interfaces.WorkflowService
	GetWorkspaceService() interfaces.WorkspaceService
	GetGitHubAppService() interfaces.GitHubAppService
	GetRunnerService() interfaces.RunnerService
	GetGitProviders() interfaces.GitProviders
	GetUsageService() interfaces.UsageService
	GetNotificationService() interfaces.NotificationService
	GetUsageTracker() interfaces.UsageTracker
	GetXcodeLocator() interfaces.XcodeLocator
	GetQuotaManager() interfaces.QuotaManager
	GetGroupStatusChecker() interfaces.GroupStatusChecker
	GetMux() interfaces.HttpServeMux
	GetHTTPServerWaitGroup() *sync.WaitGroup
	GetInternalHTTPMux() interfaces.HttpServeMux
	GetListenAddr() string
	GetBuildBuddyServer() interfaces.BuildBuddyServer
	GetBuildBuddyServiceClient() bbspb.BuildBuddyServiceClient
	GetSSLService() interfaces.SSLService
	GetBuildEventServer() pepb.PublishBuildEventServer
	GetGitHubStatusService() interfaces.GitHubStatusService
	GetLocalCASServer() repb.ContentAddressableStorageServer
	GetCASServer() repb.ContentAddressableStorageServer
	GetLocalByteStreamServer() interfaces.ByteStreamServer
	GetByteStreamServer() bspb.ByteStreamServer
	GetLocalActionCacheServer() repb.ActionCacheServer
	GetActionCacheServer() repb.ActionCacheServer
	GetCacheClient() cspb.CacheClient
	GetLocalCacheClient() cspb.CacheClient
	GetPushServer() rapb.PushServer
	GetFetchServer() rapb.FetchServer
	GetCapabilitiesServer() repb.CapabilitiesServer
	GetGRPCServer() *grpc.Server
	GetGRPCSServer() *grpc.Server
	GetInternalGRPCServer() *grpc.Server
	GetInternalGRPCSServer() *grpc.Server
	GetOLAPDBHandle() interfaces.OLAPDBHandle
	GetKMS() interfaces.KMS
	GetSecretService() interfaces.SecretService
	GetExecutionCollector() interfaces.ExecutionCollector
	GetCrypter() interfaces.Crypter
	GetSingleFlightDeduper() interfaces.SingleFlightDeduper
	GetPromQuerier() interfaces.PromQuerier
	GetAuditLogger() interfaces.AuditLogger
	GetIPRulesEnforcer() interfaces.IPRulesEnforcer
	GetIPRulesService() interfaces.IPRulesService
	GetOIDCTrustService() interfaces.OIDCTrustService
	GetClientIdentityService() interfaces.ClientIdentityService
	GetImageCacheAuthenticator() interfaces.ImageCacheAuthenticator
	GetServerNotificationService() interfaces.ServerNotificationService
	GetGCPService() interfaces.GCPService
	GetMCPService() interfaces.MCPService
	GetSCIMService() interfaces.SCIMService
	GetCommandRunner() interfaces.CommandRunner
	GetCodesearchService() interfaces.CodesearchService
	GetSnapshotService() interfaces.SnapshotService
	GetAuthService() interfaces.AuthService
	GetRegistryService() interfaces.RegistryService
	GetPubSub() interfaces.PubSub
	GetClock() clockwork.Clock
	GetCPULeaser() interfaces.CPULeaser
	GetHitTrackerFactory() interfaces.HitTrackerFactory
	GetHitTrackerServiceServer() hitpb.HitTrackerServiceServer
	GetTelemetryServer() telpb.TelemetryServer
	GetExperimentFlagProvider() interfaces.ExperimentFlagProvider
	GetOCIFetcherClient() ofpb.OCIFetcherClient
}
