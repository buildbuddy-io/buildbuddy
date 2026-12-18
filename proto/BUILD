load("@com_google_protobuf//bazel:proto_library.bzl", "proto_library")
load("@io_bazel_rules_go//proto:compiler.bzl", "go_proto_compiler")
load(":defs.bzl", "go_proto_library", "ts_proto_library")

package(default_visibility = ["//visibility:public"])

# Keep one proto_library per file. By default, Go bindings remain manual
# because they use custom import paths and vtprotobuf modes. Subpackages can
# opt into Go generation. TypeScript bindings use our protobufjs wrapper and
# remain explicitly maintained.
# gazelle:proto file
# gazelle:go_generate_proto false
# gazelle:ts disable
#
# External proto imports are not indexed from this workspace.
# gazelle:resolve proto google/api/annotations.proto @googleapis//google/api:annotations_proto
# gazelle:resolve proto google/api/client.proto @googleapis//google/api:client_proto
# gazelle:resolve proto google/api/field_behavior.proto @googleapis//google/api:field_behavior_proto
# gazelle:resolve proto google/longrunning/operations.proto @googleapis//google/longrunning:operations_proto
# gazelle:resolve proto google/rpc/status.proto @googleapis//google/rpc:status_proto
# gazelle:resolve proto kythe/proto/analysis.proto @io_kythe//kythe/proto:analysis_proto
# gazelle:resolve proto kythe/proto/common.proto @io_kythe//kythe/proto:common_proto
# gazelle:resolve proto kythe/proto/explore.proto @io_kythe//kythe/proto:explore_proto
# gazelle:resolve proto kythe/proto/filetree.proto @io_kythe//kythe/proto:filetree_proto
# gazelle:resolve proto kythe/proto/graph.proto @io_kythe//kythe/proto:graph_proto
# gazelle:resolve proto kythe/proto/identifier.proto @io_kythe//kythe/proto:identifier_proto
# gazelle:resolve proto kythe/proto/link.proto @io_kythe//kythe/proto:link_proto
# gazelle:resolve proto kythe/proto/status_service.proto @io_kythe//kythe/proto:status_service_proto
# gazelle:resolve proto kythe/proto/storage.proto @io_kythe//kythe/proto:storage_proto
# gazelle:resolve proto kythe/proto/xref.proto @io_kythe//kythe/proto:xref_proto
# gazelle:resolve proto github.com/planetscale/vtprotobuf/vtproto/ext.proto @com_github_planetscale_vtprotobuf//include/github.com/planetscale/vtprotobuf/vtproto:vtproto_proto
# gazelle:resolve proto io/prometheus/client/metrics.proto @com_github_prometheus_client_model//io/prometheus/client:io_prometheus_client_proto

go_proto_compiler(
    name = "vtprotobuf_view_compiler",
    plugin = "//tools/protoc-gen-go-vtproto-view",
    suffix = "_vtview.pb.go",
    valid_archive = False,
    deps = [
        "@com_github_planetscale_vtprotobuf//protohelpers",
    ],
)

go_proto_compiler(
    name = "vtprotobuf_compiler",
    # marshal depends on size. Pool only generates code for messages with the
    # vtprotobuf mempool annotation.
    options = ["features=marshal+unmarshal+size+pool+clone"],
    plugin = "@com_github_planetscale_vtprotobuf//cmd/protoc-gen-go-vtproto",
    suffix = "_vtproto.pb.go",
    valid_archive = False,
    deps = [
        "@com_github_planetscale_vtprotobuf//protohelpers",
        "@com_github_planetscale_vtprotobuf//types/known/anypb",
        "@com_github_planetscale_vtprotobuf//types/known/durationpb",
        "@com_github_planetscale_vtprotobuf//types/known/emptypb",
        "@com_github_planetscale_vtprotobuf//types/known/fieldmaskpb",
        "@com_github_planetscale_vtprotobuf//types/known/structpb",
        "@com_github_planetscale_vtprotobuf//types/known/timestamppb",
        "@com_github_planetscale_vtprotobuf//types/known/wrapperspb",
    ],
)

proto_library(
    name = "acl_proto",
    srcs = ["acl.proto"],
    deps = [
        ":user_id_proto",
    ],
)

proto_library(
    name = "action_cache_proto",
    srcs = ["action_cache.proto"],
)

proto_library(
    name = "api_key_proto",
    srcs = ["api_key.proto"],
    deps = [
        ":capability_proto",
        ":context_proto",
        "@com_google_protobuf//:duration_proto",
        "@com_google_protobuf//:timestamp_proto",
    ],
)

proto_library(
    name = "atlas_proto",
    srcs = ["atlas.proto"],
    deps = ["@com_google_protobuf//:timestamp_proto"],
)

proto_library(
    name = "auditlog_proto",
    srcs = [
        "auditlog.proto",
    ],
    deps = [
        ":api_key_proto",
        ":context_proto",
        ":encryption_proto",
        ":github_proto",
        ":group_proto",
        ":invocation_proto",
        ":iprules_proto",
        ":secrets_proto",
        ":usage_proto",
        ":user_list_proto",
        ":workflow_proto",
        "@com_google_protobuf//:timestamp_proto",
    ],
)

proto_library(
    name = "auth_proto",
    srcs = ["auth.proto"],
)

proto_library(
    name = "stardoc_output_proto",
    srcs = ["stardoc_output.proto"],
)

proto_library(
    name = "bazel_flags_proto",
    srcs = ["bazel_flags.proto"],
)

proto_library(
    name = "bazel_query_proto",
    srcs = ["bazel_query.proto"],
    deps = [
        ":stardoc_output_proto",
    ],
)

proto_library(
    name = "buck_data_proto",
    srcs = ["buck_data.proto"],
    deps = [
        ":buck_error_proto",
        ":buck_host_sharing_proto",
        "@com_google_protobuf//:duration_proto",
        "@com_google_protobuf//:empty_proto",
        "@com_google_protobuf//:timestamp_proto",
    ],
)

proto_library(
    name = "buck_error_proto",
    srcs = ["buck_error.proto"],
)

proto_library(
    name = "buck_host_sharing_proto",
    srcs = ["buck_host_sharing.proto"],
)

proto_library(
    name = "build_status_proto",
    srcs = [
        "build_status.proto",
    ],
    deps = [
        "@com_google_protobuf//:any_proto",
        "@com_google_protobuf//:wrappers_proto",
    ],
)

proto_library(
    name = "build_events_proto",
    srcs = [
        "build_events.proto",
    ],
    deps = [
        ":build_status_proto",
        "@com_google_protobuf//:any_proto",
        "@com_google_protobuf//:timestamp_proto",
    ],
)

proto_library(
    name = "bytestream_proto",
    srcs = ["bytestream.proto"],
    deps = [
        ":capability_proto",
        ":reference_proto",
    ],
)

proto_library(
    name = "cache_proto",
    srcs = [
        "cache.proto",
    ],
    deps = [
        ":context_proto",
        ":remote_execution_proto",
        ":resource_proto",
        "@com_google_protobuf//:duration_proto",
        "@com_google_protobuf//:field_mask_proto",
        "@com_google_protobuf//:timestamp_proto",
        "@googleapis//google/rpc:status_proto",
    ],
)

proto_library(
    name = "cache_proxy_proto",
    srcs = ["cache_proxy.proto"],
    deps = [
        ":acl_proto",
        ":context_proto",
        ":profile_proto",
        ":upgrade_proto",
        "@com_google_protobuf//:timestamp_proto",
    ],
)

proto_library(
    name = "capability_proto",
    srcs = [
        "capability.proto",
    ],
)

proto_library(
    name = "certgenerator_proto",
    srcs = [
        "certgenerator.proto",
    ],
)

proto_library(
    name = "config_proto",
    srcs = [
        "config.proto",
    ],
)

proto_library(
    name = "server_notification_proto",
    srcs = [
        "server_notification.proto",
    ],
)

proto_library(
    name = "distributed_cache_proto",
    srcs = [
        "distributed_cache.proto",
    ],
    deps = [
        ":reference_proto",
        ":remote_execution_proto",
        ":resource_proto",
        "@com_github_planetscale_vtprotobuf//include/github.com/planetscale/vtprotobuf/vtproto:vtproto_proto",
    ],
)

proto_library(
    name = "reference_proto",
    srcs = [
        "reference.proto",
    ],
    deps = [
        ":resource_proto",
        ":storage_proto",
    ],
)

proto_library(
    name = "resource_proto",
    srcs = [
        "resource.proto",
    ],
    deps = [
        ":remote_execution_proto",
    ],
)

proto_library(
    name = "routing_proto",
    srcs = [
        "routing.proto",
    ],
)

proto_library(
    name = "execution_stats_proto",
    srcs = [
        "execution_stats.proto",
    ],
    deps = [
        ":acl_proto",
        ":context_proto",
        ":experiments_proto",
        ":invocation_status_proto",
        ":remote_execution_proto",
        ":scheduler_proto",
        ":stat_filter_proto",
        ":stats_proto",
        "@com_google_protobuf//:duration_proto",
        "@com_google_protobuf//:timestamp_proto",
        "@googleapis//google/longrunning:operations_proto",
        "@googleapis//google/rpc:status_proto",
    ],
)

proto_library(
    name = "failure_details_proto",
    srcs = [
        "failure_details.proto",
    ],
    deps = [
        "@com_google_protobuf//:descriptor_proto",
    ],
)

proto_library(
    name = "firecracker_proto",
    srcs = ["firecracker.proto"],
    deps = [
        ":remote_execution_proto",
        "@com_google_protobuf//:timestamp_proto",
    ],
)

proto_library(
    name = "git_proto",
    srcs = ["git.proto"],
)

proto_library(
    name = "gateway_proto",
    srcs = ["gateway.proto"],
    deps = [
        "@com_google_protobuf//:timestamp_proto",
        "@googleapis//google/rpc:status_proto",
    ],
)

go_proto_library(
    name = "gateway_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/gateway",
    proto = ":gateway_proto",
    deps = [
        "@org_golang_google_genproto_googleapis_rpc//status",
    ],
)

proto_library(
    name = "gateway_service_proto",
    srcs = ["gateway_service.proto"],
    deps = [":gateway_proto"],
)

go_proto_library(
    name = "gateway_service_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/gateway_service",
    mode = "services_only",
    proto = ":gateway_service_proto",
    deps = [":gateway_go_proto"],
)

proto_library(
    name = "github_proto",
    srcs = ["github.proto"],
    deps = [":context_proto"],
)

proto_library(
    name = "gcp_proto",
    srcs = ["gcp.proto"],
    deps = [":context_proto"],
)

proto_library(
    name = "package_load_metrics_proto",
    srcs = ["package_load_metrics.proto"],
    deps = [
        "@com_google_protobuf//:duration_proto",
    ],
)

proto_library(
    name = "pagination_proto",
    srcs = ["pagination.proto"],
)

proto_library(
    name = "quota_proto",
    srcs = ["quota.proto"],
    deps = [
        ":context_proto",
        "@com_google_protobuf//:duration_proto",
    ],
)

proto_library(
    name = "publish_build_event_proto",
    srcs = [
        "publish_build_event.proto",
    ],
    deps = [
        ":build_events_proto",
        "@com_google_protobuf//:duration_proto",
        "@com_google_protobuf//:empty_proto",
        "@googleapis//google/api:annotations_proto",
        "@googleapis//google/api:client_proto",
        "@googleapis//google/api:field_behavior_proto",
    ],
)

proto_library(
    name = "storage_proto",
    srcs = [
        "storage.proto",
    ],
    deps = [
        ":remote_execution_proto",
        ":resource_proto",
        ":view_proto",
        "@com_github_planetscale_vtprotobuf//include/github.com/planetscale/vtprotobuf/vtproto:vtproto_proto",
    ],
)

proto_library(
    name = "raft_proto",
    srcs = [
        "raft.proto",
    ],
    deps = [
        ":storage_proto",
        "@googleapis//google/rpc:status_proto",
    ],
)

proto_library(
    name = "metadata_proto",
    srcs = [
        "metadata.proto",
    ],
    deps = [
        ":storage_proto",
    ],
)

proto_library(
    name = "secrets_proto",
    srcs = ["secrets.proto"],
    deps = [
        ":context_proto",
    ],
)

proto_library(
    name = "spawn_proto",
    srcs = ["spawn.proto"],
    deps = [
        "@com_google_protobuf//:duration_proto",
        "@com_google_protobuf//:timestamp_proto",
    ],
)

proto_library(
    name = "spawn_diff_proto",
    srcs = ["spawn_diff.proto"],
    deps = [
        ":spawn_proto",
        "@com_google_protobuf//:duration_proto",
    ],
)

proto_library(
    name = "stat_filter_proto",
    srcs = ["stat_filter.proto"],
    deps = [
        ":invocation_status_proto",
        "@com_google_protobuf//:descriptor_proto",
    ],
)

proto_library(
    name = "stats_proto",
    srcs = ["stats.proto"],
    deps = [
        ":context_proto",
        ":invocation_status_proto",
        ":stat_filter_proto",
        "@com_google_protobuf//:duration_proto",
        "@com_google_protobuf//:timestamp_proto",
    ],
)

proto_library(
    name = "target_proto",
    srcs = [
        "target.proto",
    ],
    deps = [
        ":build_event_stream_proto",
        ":context_proto",
        "//proto/api/v1:common_proto",
        "@com_google_protobuf//:timestamp_proto",
    ],
)

proto_library(
    name = "target_pagination_proto",
    srcs = [
        "target_pagination.proto",
    ],
)

proto_library(
    name = "usage_proto",
    srcs = [
        "usage.proto",
    ],
    deps = [
        ":context_proto",
        ":user_id_proto",
        "@com_google_protobuf//:timestamp_proto",
    ],
)

proto_library(
    name = "view_proto",
    srcs = [
        "view.proto",
    ],
    deps = [
        "@com_google_protobuf//:descriptor_proto",
    ],
)

proto_library(
    name = "eventlog_proto",
    srcs = [
        "eventlog.proto",
    ],
    deps = [
        ":context_proto",
        ":invocation_status_proto",
        "@com_github_planetscale_vtprotobuf//include/github.com/planetscale/vtprotobuf/vtproto:vtproto_proto",
    ],
)

proto_library(
    name = "workflow_proto",
    srcs = [
        "workflow.proto",
    ],
    deps = [
        ":context_proto",
        ":firecracker_proto",
        ":invocation_status_proto",
        "@com_google_protobuf//:duration_proto",
        "@googleapis//google/rpc:status_proto",
    ],
)

proto_library(
    name = "workspace_proto",
    srcs = [
        "workspace.proto",
    ],
    deps = [
        ":context_proto",
    ],
)

proto_library(
    name = "runner_proto",
    srcs = [
        "runner.proto",
    ],
    deps = [
        ":context_proto",
        ":git_proto",
        ":remote_execution_proto",
    ],
)

proto_library(
    name = "vmexec_proto",
    srcs = ["vmexec.proto"],
    deps = [
        ":remote_execution_proto",
        "@com_google_protobuf//:duration_proto",
        "@googleapis//google/rpc:status_proto",
    ],
)

proto_library(
    name = "vmvfs_proto",
    srcs = ["vmvfs.proto"],
    deps = [":remote_execution_proto"],
)

proto_library(
    name = "vfs_proto",
    srcs = ["vfs.proto"],
)

proto_library(
    name = "build_event_stream_proto",
    srcs = ["build_event_stream.proto"],
    deps = [
        ":action_cache_proto",
        ":command_line_proto",
        ":failure_details_proto",
        ":invocation_policy_proto",
        ":package_load_metrics_proto",
        "@com_google_protobuf//:any_proto",
        "@com_google_protobuf//:duration_proto",
        "@com_google_protobuf//:timestamp_proto",
    ],
)

proto_library(
    name = "invocation_policy_proto",
    srcs = ["invocation_policy.proto"],
    deps = [
        ":strategy_policy_proto",
    ],
)

proto_library(
    name = "strategy_policy_proto",
    srcs = ["strategy_policy.proto"],
)

proto_library(
    name = "command_line_proto",
    srcs = ["command_line.proto"],
    deps = [
        ":option_filters_proto",
    ],
)

proto_library(
    name = "option_filters_proto",
    srcs = ["option_filters.proto"],
)

proto_library(
    name = "invocation_proto",
    srcs = ["invocation.proto"],
    deps = [
        ":acl_proto",
        ":build_event_stream_proto",
        ":cache_proto",
        ":capability_proto",
        ":command_line_proto",
        ":context_proto",
        ":invocation_status_proto",
        ":stat_filter_proto",
        ":target_proto",
        "@com_google_protobuf//:duration_proto",
        "@com_google_protobuf//:timestamp_proto",
    ],
)

proto_library(
    name = "invocation_status_proto",
    srcs = ["invocation_status.proto"],
)

proto_library(
    name = "iprules_proto",
    srcs = ["iprules.proto"],
    deps = [
        ":context_proto",
    ],
)

proto_library(
    name = "user_proto",
    srcs = ["user.proto"],
    exports = [":user_id_proto"],
    deps = [
        ":context_proto",
        ":group_proto",
        ":user_id_proto",
    ],
)

proto_library(
    name = "user_list_proto",
    srcs = ["user_list.proto"],
    deps = [
        ":context_proto",
        ":user_id_proto",
    ],
)

proto_library(
    name = "user_id_proto",
    srcs = ["user_id.proto"],
)

proto_library(
    name = "group_proto",
    srcs = [
        "grp.proto",
    ],
    deps = [
        ":capability_proto",
        ":context_proto",
        ":user_id_proto",
        ":user_list_proto",
    ],
)

proto_library(
    name = "context_proto",
    srcs = ["context.proto"],
    deps = [
        ":user_id_proto",
    ],
)

proto_library(
    name = "raft_service_proto",
    srcs = ["raft_service.proto"],
    deps = [
        ":raft_proto",
    ],
)

proto_library(
    name = "metadata_service_proto",
    srcs = ["metadata_service.proto"],
    deps = [
        ":metadata_proto",
    ],
)

proto_library(
    name = "ping_service_proto",
    srcs = ["ping_service.proto"],
)

proto_library(
    name = "buildbuddy_service_proto",
    srcs = ["buildbuddy_service.proto"],
    deps = [
        ":api_key_proto",
        ":auditlog_proto",
        ":bazel_config_proto",
        ":cache_proto",
        ":cache_proxy_proto",
        ":encryption_proto",
        ":eventlog_proto",
        ":execution_stats_proto",
        ":gcp_proto",
        ":github_proto",
        ":group_proto",
        ":index_proto",
        ":invocation_proto",
        ":iprules_proto",
        ":notification_proto",
        ":oidc_proto",
        ":quota_proto",
        ":repo_proto",
        ":runner_proto",
        ":scheduler_proto",
        ":search_proto",
        ":secrets_proto",
        ":stats_proto",
        ":target_proto",
        ":usage_proto",
        ":user_list_proto",
        ":user_proto",
        ":workflow_proto",
        ":workspace_proto",
        ":zip_proto",
    ],
)

proto_library(
    name = "notification_proto",
    srcs = ["notification.proto"],
    deps = [
        ":context_proto",
    ],
)

proto_library(
    name = "oidc_proto",
    srcs = ["oidc.proto"],
    deps = [
        ":capability_proto",
        ":context_proto",
        "@com_google_protobuf//:duration_proto",
        "@com_google_protobuf//:timestamp_proto",
    ],
)

proto_library(
    name = "profile_proto",
    srcs = ["profile.proto"],
    deps = [
        "@com_google_protobuf//:duration_proto",
        "@googleapis//google/rpc:status_proto",
    ],
)

proto_library(
    name = "upgrade_proto",
    srcs = ["upgrade.proto"],
)

proto_library(
    name = "semver_proto",
    srcs = ["semver.proto"],
)

proto_library(
    name = "sidecar_proto",
    srcs = ["sidecar.proto"],
)

proto_library(
    name = "repo_proto",
    srcs = ["repo.proto"],
    deps = [
        ":context_proto",
    ],
)

proto_library(
    name = "registry_proto",
    srcs = ["registry.proto"],
    deps = [":remote_execution_proto"],
)

proto_library(
    name = "remote_asset_proto",
    srcs = ["remote_asset.proto"],
    deps = [
        ":remote_execution_proto",
        "@com_google_protobuf//:duration_proto",
        "@com_google_protobuf//:timestamp_proto",
        "@googleapis//google/api:annotations_proto",
        "@googleapis//google/rpc:status_proto",
    ],
)

proto_library(
    name = "remote_execution_log_proto",
    srcs = ["remote_execution_log.proto"],
    deps = [
        ":bytestream_proto",
        ":remote_execution_proto",
        "@com_google_protobuf//:timestamp_proto",
        "@googleapis//google/longrunning:operations_proto",
        "@googleapis//google/rpc:status_proto",
    ],
)

proto_library(
    name = "experiments_proto",
    srcs = ["experiments.proto"],
    deps = ["@com_google_protobuf//:struct_proto"],
)

proto_library(
    name = "remote_execution_proto",
    srcs = ["remote_execution.proto"],
    deps = [
        ":experiments_proto",
        ":scheduler_proto",
        ":semver_proto",
        "@com_google_protobuf//:any_proto",
        "@com_google_protobuf//:duration_proto",
        "@com_google_protobuf//:timestamp_proto",
        "@com_google_protobuf//:wrappers_proto",
        "@googleapis//google/api:annotations_proto",
        "@googleapis//google/longrunning:operations_proto",
        "@googleapis//google/rpc:status_proto",
    ],
)

proto_library(
    name = "execution_graph_proto",
    srcs = [
        "execution_graph.proto",
    ],
)

proto_library(
    name = "bazel_config_proto",
    srcs = ["bazel_config.proto"],
    deps = [
        ":api_key_proto",
        ":context_proto",
    ],
)

proto_library(
    name = "telemetry_proto",
    srcs = ["telemetry.proto"],
    deps = [
        "@googleapis//google/rpc:status_proto",
    ],
)

proto_library(
    name = "scheduler_proto",
    srcs = ["scheduler.proto"],
    deps = [
        ":acl_proto",
        ":context_proto",
        ":trace_proto",
        ":upgrade_proto",
        "@com_google_protobuf//:duration_proto",
        "@com_google_protobuf//:timestamp_proto",
        "@googleapis//google/rpc:status_proto",
    ],
)

proto_library(
    name = "trace_proto",
    srcs = ["trace.proto"],
)

alias(
    name = "worker_proto",
    actual = "@bazel_worker_api//:worker_protocol_proto",
)

proto_library(
    name = "stored_invocation_proto",
    srcs = ["stored_invocation.proto"],
)

proto_library(
    name = "zip_proto",
    srcs = ["zip.proto"],
    deps = [
        ":context_proto",
        "@com_github_planetscale_vtprotobuf//include/github.com/planetscale/vtprotobuf/vtproto:vtproto_proto",
    ],
)

proto_library(
    name = "encryption_proto",
    srcs = ["encryption.proto"],
    deps = [
        ":context_proto",
    ],
)

proto_library(
    name = "metrics_proto",
    srcs = ["metrics.proto"],
    deps = [
        "@com_github_prometheus_client_model//io/prometheus/client:io_prometheus_client_proto",
    ],
)

proto_library(
    name = "index_proto",
    srcs = ["index.proto"],
    deps = [
        ":context_proto",
        ":git_proto",
    ],
)

proto_library(
    name = "search_proto",
    srcs = ["search.proto"],
    deps = [
        ":context_proto",
        "@io_kythe//kythe/proto:common_proto",
        "@io_kythe//kythe/proto:filetree_proto",
        "@io_kythe//kythe/proto:graph_proto",
        "@io_kythe//kythe/proto:xref_proto",
    ],
)

proto_library(
    name = "search_rating_proto",
    srcs = ["search_rating.proto"],
    deps = [
        ":git_proto",
        ":search_proto",
    ],
)

proto_library(
    name = "cache_service_proto",
    srcs = ["cache_service.proto"],
    deps = [
        ":cache_proto",
    ],
)

proto_library(
    name = "codesearch_service_proto",
    srcs = ["codesearch_service.proto"],
    deps = [
        ":index_proto",
        ":search_proto",
    ],
)

ts_proto_library(
    name = "kythe_common_ts_proto",
    proto = "@io_kythe//kythe/proto:common_proto",
    deps = [
        ":timestamp_ts_proto",
    ],
)

ts_proto_library(
    name = "kythe_graph_ts_proto",
    proto = "@io_kythe//kythe/proto:graph_proto",
    deps = [
        ":kythe_common_ts_proto",
    ],
)

ts_proto_library(
    name = "kythe_xref_ts_proto",
    proto = "@io_kythe//kythe/proto:xref_proto",
    deps = [
        ":kythe_common_ts_proto",
    ],
)

ts_proto_library(
    name = "kythe_identifier_ts_proto",
    proto = "@io_kythe//kythe/proto:identifier_proto",
)

ts_proto_library(
    name = "kythe_filetree_ts_proto",
    proto = "@io_kythe//kythe/proto:filetree_proto",
)

proto_library(
    name = "kythe_service_proto",
    srcs = ["kythe_service.proto"],
    deps = [
        "@io_kythe//kythe/proto:analysis_proto",
        "@io_kythe//kythe/proto:explore_proto",
        "@io_kythe//kythe/proto:filetree_proto",
        "@io_kythe//kythe/proto:graph_proto",
        "@io_kythe//kythe/proto:identifier_proto",
        "@io_kythe//kythe/proto:link_proto",
        "@io_kythe//kythe/proto:status_service_proto",
        "@io_kythe//kythe/proto:storage_proto",
        "@io_kythe//kythe/proto:xref_proto",
    ],
)

proto_library(
    name = "ociregistry_proto",
    srcs = ["ociregistry.proto"],
)

proto_library(
    name = "oci_fetcher_proto",
    srcs = ["oci_fetcher.proto"],
    deps = [":registry_proto"],
)

proto_library(
    name = "hit_tracker_proto",
    srcs = ["hit_tracker.proto"],
    deps = [
        ":cache_proto",
        ":remote_execution_proto",
        ":resource_proto",
        "@com_google_protobuf//:duration_proto",
    ],
)

# Go proto rules below here

go_proto_library(
    name = "acl_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/acl",
    proto = ":acl_proto",
    deps = [
        ":user_id_go_proto",
    ],
)

go_proto_library(
    name = "action_cache_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/action_cache",
    proto = ":action_cache_proto",
)

go_proto_library(
    name = "api_key_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/api_key",
    proto = ":api_key_proto",
    deps = [
        ":capability_go_proto",
        ":context_go_proto",
    ],
)

go_proto_library(
    name = "atlas_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/atlas",
    mode = "messages_and_services",
    proto = ":atlas_proto",
    deps = ["@org_golang_google_protobuf//types/known/timestamppb"],
)

go_proto_library(
    name = "auditlog_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/auditlog",
    proto = ":auditlog_proto",
    deps = [
        ":api_key_go_proto",
        ":context_go_proto",
        ":encryption_go_proto",
        ":github_go_proto",
        ":group_go_proto",
        ":invocation_go_proto",
        ":iprules_go_proto",
        ":secrets_go_proto",
        ":usage_go_proto",
        ":user_list_go_proto",
        ":workflow_go_proto",
    ],
)

go_proto_library(
    name = "auth_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/auth",
    mode = "messages_and_services",
    proto = ":auth_proto",
)

go_proto_library(
    name = "stardoc_output_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/stardoc_output",
    proto = ":stardoc_output_proto",
)

go_proto_library(
    name = "bazel_flags_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/bazel_flags",
    proto = ":bazel_flags_proto",
)

go_proto_library(
    name = "bazel_query_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/bazel_query",
    proto = ":bazel_query_proto",
    deps = [
        ":stardoc_output_go_proto",
    ],
)

go_proto_library(
    name = "buck_data_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/buckdata",
    proto = ":buck_data_proto",
    deps = [
        ":buck_error_go_proto",
        ":buck_host_sharing_go_proto",
    ],
)

go_proto_library(
    name = "buck_error_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/buckerror",
    proto = ":buck_error_proto",
)

go_proto_library(
    name = "buck_host_sharing_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/buckhostsharing",
    proto = ":buck_host_sharing_proto",
)

go_proto_library(
    name = "build_status_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/build_status",
    proto = ":build_status_proto",
)

go_proto_library(
    name = "build_events_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/build_events",
    proto = ":build_events_proto",
    deps = [
        ":build_status_go_proto",
    ],
)

go_proto_library(
    name = "bytestream_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/bytestream",
    mode = "messages_and_services",
    proto = ":bytestream_proto",
    deps = [
        ":capability_go_proto",
        ":reference_go_proto",
    ],
)

go_proto_library(
    name = "config_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/config",
    proto = ":config_proto",
)

go_proto_library(
    name = "server_notification_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/server_notification",
    proto = ":server_notification_proto",
)

go_proto_library(
    name = "execution_stats_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/execution_stats",
    proto = ":execution_stats_proto",
    deps = [
        ":acl_go_proto",
        ":context_go_proto",
        ":experiments_go_proto",
        ":invocation_status_go_proto",
        ":remote_execution_go_proto",
        ":resource_go_proto",
        ":scheduler_go_proto",
        ":stat_filter_go_proto",
        ":stats_go_proto",
        "@com_google_cloud_go_longrunning//autogen/longrunningpb",
        "@org_golang_google_genproto_googleapis_rpc//status",
    ],
)

go_proto_library(
    name = "failure_details_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/failure_details",
    proto = ":failure_details_proto",
)

go_proto_library(
    name = "firecracker_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/firecracker",
    proto = ":firecracker_proto",
    deps = [
        ":remote_execution_go_proto",
    ],
)

go_proto_library(
    name = "git_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/git",
    proto = ":git_proto",
    deps = [
    ],
)

go_proto_library(
    name = "github_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/github",
    proto = ":github_proto",
    deps = [
        ":context_go_proto",
    ],
)

go_proto_library(
    name = "gcp_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/gcp",
    proto = ":gcp_proto",
    deps = [
        ":context_go_proto",
    ],
)

go_proto_library(
    name = "pagination_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/pagination",
    proto = ":pagination_proto",
)

go_proto_library(
    name = "package_load_metrics_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/package_load_metrics",
    proto = ":package_load_metrics_proto",
)

go_proto_library(
    name = "publish_build_event_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/publish_build_event",
    mode = "messages_and_services",
    proto = ":publish_build_event_proto",
    deps = [
        ":build_events_go_proto",
        "@org_golang_google_genproto_googleapis_api//annotations",
    ],
)

go_proto_library(
    name = "usage_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/usage",
    proto = ":usage_proto",
    deps = [
        ":context_go_proto",
        ":user_id_go_proto",
        "@org_golang_google_protobuf//types/known/timestamppb",
    ],
)

go_proto_library(
    name = "build_event_stream_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/build_event_stream",
    proto = ":build_event_stream_proto",
    deps = [
        ":action_cache_go_proto",
        ":command_line_go_proto",
        ":failure_details_go_proto",
        ":invocation_policy_go_proto",
        ":package_load_metrics_go_proto",
    ],
)

go_proto_library(
    name = "quota_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/quota",
    proto = ":quota_proto",
    deps = [
        ":context_go_proto",
    ],
)

go_proto_library(
    name = "secrets_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/secrets",
    proto = ":secrets_proto",
    deps = [
        ":context_go_proto",
    ],
)

go_proto_library(
    name = "spawn_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/spawn",
    proto = ":spawn_proto",
    deps = [
        ":context_go_proto",
        ":invocation_status_go_proto",
        ":stat_filter_go_proto",
    ],
)

go_proto_library(
    name = "spawn_diff_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/spawn_diff",
    proto = ":spawn_diff_proto",
    deps = [
        ":spawn_go_proto",
    ],
)

go_proto_library(
    name = "stat_filter_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/stat_filter",
    proto = ":stat_filter_proto",
    deps = [
        ":invocation_status_go_proto",
    ],
)

go_proto_library(
    name = "stats_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/stats",
    proto = ":stats_proto",
    deps = [
        ":context_go_proto",
        ":invocation_status_go_proto",
        ":stat_filter_go_proto",
    ],
)

go_proto_library(
    name = "target_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/target",
    proto = ":target_proto",
    deps = [
        ":build_event_stream_go_proto",
        ":context_go_proto",
        "//proto/api/v1:common_go_proto",
    ],
)

go_proto_library(
    name = "target_pagination_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/target_pagination",
    proto = ":target_pagination_proto",
)

go_proto_library(
    name = "eventlog_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/eventlog",
    proto = ":eventlog_proto",
    deps = [
        ":context_go_proto",
        ":invocation_status_go_proto",
        "@com_github_planetscale_vtprotobuf//include/github.com/planetscale/vtprotobuf/vtproto:vtproto_go_proto",
    ],
)

go_proto_library(
    name = "vmexec_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/vmexec",
    mode = "messages_and_services",
    proto = ":vmexec_proto",
    deps = [
        ":remote_execution_go_proto",
        "@org_golang_google_genproto_googleapis_rpc//status",
    ],
)

go_proto_library(
    name = "vmvfs_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/vmvfs",
    mode = "messages_and_services",
    proto = ":vmvfs_proto",
    deps = [
        ":remote_execution_go_proto",
    ],
)

go_proto_library(
    name = "vfs_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/vfs",
    mode = "messages_and_services",
    proto = ":vfs_proto",
)

go_proto_library(
    name = "workflow_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/workflow",
    proto = ":workflow_proto",
    deps = [
        ":context_go_proto",
        ":firecracker_go_proto",
        ":invocation_status_go_proto",
        ":remote_execution_go_proto",
        "@org_golang_google_genproto_googleapis_rpc//status",
    ],
)

go_proto_library(
    name = "workspace_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/workspace",
    proto = ":workspace_proto",
    deps = [
        ":context_go_proto",
    ],
)

go_proto_library(
    name = "storage_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/storage",
    proto = ":storage_proto",
    views = True,
    deps = [
        ":remote_execution_go_proto",
        ":resource_go_proto",
        ":view_go_proto",
        "@com_github_planetscale_vtprotobuf//include/github.com/planetscale/vtprotobuf/vtproto:vtproto_go_proto",
    ],
)

go_proto_library(
    name = "view_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/view",
    proto = ":view_proto",
)

go_proto_library(
    name = "raft_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/raft",
    proto = ":raft_proto",
    deps = [
        ":storage_go_proto",
        "@org_golang_google_genproto_googleapis_rpc//status",
    ],
)

go_proto_library(
    name = "metadata_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/metadata",
    proto = ":metadata_proto",
    deps = [
        ":storage_go_proto",
    ],
)

go_proto_library(
    name = "runner_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/runner",
    proto = ":runner_proto",
    deps = [
        ":context_go_proto",
        ":git_go_proto",
        ":remote_execution_go_proto",
    ],
)

go_proto_library(
    name = "invocation_policy_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/invocation_policy",
    proto = ":invocation_policy_proto",
    deps = [
        ":strategy_policy_go_proto",
    ],
)

go_proto_library(
    name = "strategy_policy_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/strategy_policy",
    proto = ":strategy_policy_proto",
)

go_proto_library(
    name = "command_line_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/command_line",
    proto = ":command_line_proto",
    deps = [
        ":option_filters_go_proto",
    ],
)

go_proto_library(
    name = "resource_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/resource",
    proto = ":resource_proto",
    deps = [
        ":remote_execution_go_proto",
    ],
)

go_proto_library(
    name = "routing_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/routing",
    proto = ":routing_proto",
)

go_proto_library(
    name = "option_filters_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/options",
    proto = ":option_filters_proto",
)

go_proto_library(
    name = "invocation_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/invocation",
    proto = ":invocation_proto",
    deps = [
        ":acl_go_proto",
        ":build_event_stream_go_proto",
        ":cache_go_proto",
        ":capability_go_proto",
        ":command_line_go_proto",
        ":context_go_proto",
        ":invocation_status_go_proto",
        ":stat_filter_go_proto",
        ":target_go_proto",
    ],
)

go_proto_library(
    name = "invocation_status_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/invocation_status",
    proto = ":invocation_status_proto",
)

go_proto_library(
    name = "iprules_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/iprules",
    mode = "messages_and_services",
    proto = ":iprules_proto",
    deps = [
        ":context_go_proto",
    ],
)

go_proto_library(
    name = "raft_service_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/raft_service",
    mode = "services_only",
    proto = ":raft_service_proto",
    deps = [
        ":raft_go_proto",
    ],
)

go_proto_library(
    name = "metadata_service_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/metadata_service",
    mode = "services_only",
    proto = ":metadata_service_proto",
    deps = [
        ":metadata_go_proto",
    ],
)

go_proto_library(
    name = "ping_service_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/ping_service",
    mode = "messages_and_services",
    proto = ":ping_service_proto",
)

go_proto_library(
    name = "buildbuddy_service_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/buildbuddy_service",
    mode = "services_only",
    proto = ":buildbuddy_service_proto",
    deps = [
        ":api_key_go_proto",
        ":auditlog_go_proto",
        ":bazel_config_go_proto",
        ":cache_go_proto",
        ":cache_proxy_go_proto",
        ":encryption_go_proto",
        ":eventlog_go_proto",
        ":execution_stats_go_proto",
        ":gcp_go_proto",
        ":github_go_proto",
        ":group_go_proto",
        ":index_go_proto",
        ":invocation_go_proto",
        ":iprules_go_proto",
        ":notification_go_proto",
        ":oidc_go_proto",
        ":quota_go_proto",
        ":repo_go_proto",
        ":resource_go_proto",
        ":runner_go_proto",
        ":scheduler_go_proto",
        ":search_go_proto",
        ":secrets_go_proto",
        ":stats_go_proto",
        ":target_go_proto",
        ":usage_go_proto",
        ":user_go_proto",
        ":user_list_go_proto",
        ":workflow_go_proto",
        ":workspace_go_proto",
        ":zip_go_proto",
    ],
)

go_proto_library(
    name = "notification_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/notification",
    proto = ":notification_proto",
    deps = [
        ":context_go_proto",
    ],
)

go_proto_library(
    name = "oidc_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/oidc",
    proto = ":oidc_proto",
    deps = [
        ":capability_go_proto",
        ":context_go_proto",
    ],
)

go_proto_library(
    name = "profile_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/profile",
    proto = ":profile_proto",
    deps = ["@org_golang_google_genproto_googleapis_rpc//status"],
)

go_proto_library(
    name = "upgrade_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/upgrade",
    proto = ":upgrade_proto",
)

go_proto_library(
    name = "semver_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/semver",
    proto = ":semver_proto",
)

go_proto_library(
    name = "sidecar_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/sidecar",
    mode = "messages_and_services",
    proto = ":sidecar_proto",
)

go_proto_library(
    name = "registry_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/registry",
    mode = "messages_and_services",
    proto = ":registry_proto",
    deps = [":remote_execution_go_proto"],
)

go_proto_library(
    name = "user_id_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/user_id",
    proto = ":user_id_proto",
)

go_proto_library(
    name = "user_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/user",
    proto = ":user_proto",
    deps = [
        ":context_go_proto",
        ":group_go_proto",
        ":user_id_go_proto",
    ],
)

go_proto_library(
    name = "user_list_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/user_list",
    proto = ":user_list_proto",
    deps = [
        ":context_go_proto",
        ":user_id_go_proto",
    ],
)

go_proto_library(
    name = "group_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/group",
    proto = ":group_proto",
    deps = [
        ":api_key_go_proto",
        ":capability_go_proto",
        ":context_go_proto",
        ":user_id_go_proto",
        ":user_list_go_proto",
    ],
)

go_proto_library(
    name = "cache_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/cache",
    proto = ":cache_proto",
    deps = [
        ":context_go_proto",
        ":execution_stats_go_proto",
        ":remote_execution_go_proto",
        ":resource_go_proto",
        "@org_golang_google_genproto_googleapis_rpc//status",
    ],
)

go_proto_library(
    name = "cache_proxy_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/cache_proxy",
    mode = "messages_and_services",
    proto = ":cache_proxy_proto",
    deps = [
        ":acl_go_proto",
        ":context_go_proto",
        ":profile_go_proto",
        ":upgrade_go_proto",
    ],
)

go_proto_library(
    name = "capability_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/capability",
    proto = ":capability_proto",
)

go_proto_library(
    name = "certgenerator_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/certgenerator",
    mode = "messages_and_services",
    proto = ":certgenerator_proto",
    deps = [
    ],
)

go_proto_library(
    name = "context_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/context",
    proto = ":context_proto",
    deps = [
        ":user_id_go_proto",
    ],
)

go_proto_library(
    name = "bazel_config_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/bazel_config",
    proto = ":bazel_config_proto",
    deps = [
        ":api_key_go_proto",
        ":context_go_proto",
    ],
)

go_proto_library(
    name = "distributed_cache_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/distributed_cache",
    mode = "messages_and_services",
    proto = ":distributed_cache_proto",
    deps = [
        ":reference_go_proto",
        ":remote_execution_go_proto",
        ":resource_go_proto",
        "@com_github_planetscale_vtprotobuf//include/github.com/planetscale/vtprotobuf/vtproto:vtproto_go_proto",
    ],
)

go_proto_library(
    name = "reference_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/reference",
    proto = ":reference_proto",
    deps = [
        ":resource_go_proto",
        ":storage_go_proto",
    ],
)

go_proto_library(
    name = "remote_asset_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/remote_asset",
    mode = "messages_and_services",
    proto = ":remote_asset_proto",
    deps = [
        ":remote_execution_go_proto",
        ":semver_go_proto",
        "@com_google_cloud_go_longrunning//autogen/longrunningpb",
        "@org_golang_google_genproto_googleapis_api//annotations",
        "@org_golang_google_genproto_googleapis_rpc//status",
    ],
)

go_proto_library(
    name = "remote_execution_log_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/remote_execution_log",
    proto = ":remote_execution_log_proto",
    deps = [
        ":bytestream_go_proto",
        ":remote_execution_go_proto",
        "@com_google_cloud_go_longrunning//autogen/longrunningpb",
        "@org_golang_google_genproto_googleapis_api//annotations",
        "@org_golang_google_genproto_googleapis_rpc//status",
    ],
)

go_proto_library(
    name = "experiments_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/experiments",
    proto = ":experiments_proto",
)

go_proto_library(
    name = "remote_execution_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/remote_execution",
    mode = "messages_and_services",
    proto = ":remote_execution_proto",
    deps = [
        ":experiments_go_proto",
        ":scheduler_go_proto",
        ":semver_go_proto",
        "@com_google_cloud_go_longrunning//autogen/longrunningpb",
        "@org_golang_google_genproto_googleapis_api//annotations",
        "@org_golang_google_genproto_googleapis_rpc//status",
    ],
)

go_proto_library(
    name = "repo_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/repo",
    proto = ":repo_proto",
    deps = [
        ":context_go_proto",
    ],
)

go_proto_library(
    name = "telemetry_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/telemetry",
    mode = "messages_and_services",
    proto = ":telemetry_proto",
    deps = [
        "@org_golang_google_genproto_googleapis_rpc//status",
    ],
)

go_proto_library(
    name = "scheduler_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/scheduler",
    mode = "messages_and_services",
    proto = ":scheduler_proto",
    deps = [
        ":acl_go_proto",
        ":context_go_proto",
        ":trace_go_proto",
        ":upgrade_go_proto",
        "@org_golang_google_genproto_googleapis_rpc//status",
    ],
)

go_proto_library(
    name = "trace_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/trace",
    mode = "messages_and_services",
    proto = ":trace_proto",
)

go_proto_library(
    name = "worker_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/worker",
    mode = "messages_and_services",
    proto = ":worker_proto",
)

go_proto_library(
    name = "stored_invocation_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/stored_invocation",
    proto = ":stored_invocation_proto",
)

go_proto_library(
    name = "zip_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/zip",
    proto = ":zip_proto",
    deps = [
        ":context_go_proto",
        ":remote_execution_go_proto",
        "@com_github_planetscale_vtprotobuf//include/github.com/planetscale/vtprotobuf/vtproto:vtproto_go_proto",
    ],
)

go_proto_library(
    name = "encryption_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/encryption",
    mode = "messages_and_services",
    proto = ":encryption_proto",
    deps = [
        ":context_go_proto",
    ],
)

go_proto_library(
    name = "metrics_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/metrics",
    proto = ":metrics_proto",
    deps = [
        "@com_github_prometheus_client_model//io/prometheus/client:go",
    ],
)

go_proto_library(
    name = "index_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/index",
    proto = ":index_proto",
    deps = [
        ":context_go_proto",
        ":git_go_proto",
        ":resource_go_proto",
    ],
)

go_proto_library(
    name = "search_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/search",
    proto = ":search_proto",
    deps = [
        ":context_go_proto",
        "@io_kythe//kythe/proto:common_go_proto",
        "@io_kythe//kythe/proto:filetree_go_proto",
        "@io_kythe//kythe/proto:graph_go_proto",
        "@io_kythe//kythe/proto:xref_go_proto",
    ],
)

go_proto_library(
    name = "search_rating_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/search_rating",
    proto = ":search_rating_proto",
    deps = [
        ":git_go_proto",
        ":search_go_proto",
    ],
)

go_proto_library(
    name = "cache_service_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/cache_service",
    mode = "services_only",
    proto = ":cache_service_proto",
    deps = [
        ":cache_go_proto",
    ],
)

go_proto_library(
    name = "codesearch_service_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/codesearch_service",
    mode = "services_only",
    proto = ":codesearch_service_proto",
    deps = [
        ":index_go_proto",
        ":search_go_proto",
    ],
)

go_proto_library(
    name = "kythe_service_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/kythe_service",
    mode = "services_only",
    proto = ":kythe_service_proto",
    deps = [
        "@io_kythe//kythe/proto:analysis_go_proto",
        "@io_kythe//kythe/proto:explore_go_proto",
        "@io_kythe//kythe/proto:filetree_go_proto",
        "@io_kythe//kythe/proto:graph_go_proto",
        "@io_kythe//kythe/proto:identifier_go_proto",
        "@io_kythe//kythe/proto:link_go_proto",
        "@io_kythe//kythe/proto:status_service_go_proto",
        "@io_kythe//kythe/proto:storage_go_proto",
        "@io_kythe//kythe/proto:xref_go_proto",
    ],
)

go_proto_library(
    name = "ociregistry_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/ociregistry",
    proto = ":ociregistry_proto",
)

go_proto_library(
    name = "oci_fetcher_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/oci_fetcher",
    mode = "messages_and_services",
    proto = ":oci_fetcher_proto",
    deps = [":registry_go_proto"],
)

go_proto_library(
    name = "hit_tracker_go_proto",
    importpath = "github.com/buildbuddy-io/buildbuddy/proto/hit_tracker",
    mode = "messages_and_services",
    proto = ":hit_tracker_proto",
    deps = [
        ":cache_go_proto",
        ":remote_execution_go_proto",
        ":resource_go_proto",
    ],
)

# TypeScript proto rules below here

ts_proto_library(
    name = "acl_ts_proto",
    proto = ":acl_proto",
    deps = [
        ":user_id_ts_proto",
    ],
)

ts_proto_library(
    name = "action_cache_ts_proto",
    proto = ":action_cache_proto",
)

ts_proto_library(
    name = "api_key_ts_proto",
    proto = ":api_key_proto",
    deps = [
        ":capability_ts_proto",
        ":context_ts_proto",
        ":duration_ts_proto",
        ":timestamp_ts_proto",
    ],
)

ts_proto_library(
    name = "atlas_ts_proto",
    proto = ":atlas_proto",
    deps = [":timestamp_ts_proto"],
)

ts_proto_library(
    name = "auditlog_ts_proto",
    proto = ":auditlog_proto",
    deps = [
        ":api_key_ts_proto",
        ":context_ts_proto",
        ":encryption_ts_proto",
        ":github_ts_proto",
        ":group_ts_proto",
        ":invocation_ts_proto",
        ":iprules_ts_proto",
        ":secrets_ts_proto",
        ":timestamp_ts_proto",
        ":usage_ts_proto",
        ":user_list_ts_proto",
        ":workflow_ts_proto",
    ],
)

ts_proto_library(
    name = "bazel_config_ts_proto",
    proto = ":bazel_config_proto",
    deps = [
        ":api_key_ts_proto",
        ":context_ts_proto",
    ],
)

ts_proto_library(
    name = "config_ts_proto",
    proto = ":config_proto",
)

ts_proto_library(
    name = "server_notification_ts_proto",
    proto = ":server_notification_proto",
)

ts_proto_library(
    name = "execution_stats_ts_proto",
    proto = ":execution_stats_proto",
    deps = [
        ":acl_ts_proto",
        ":context_ts_proto",
        ":duration_ts_proto",
        ":experiments_ts_proto",
        ":google_longrunning_ts_proto",
        ":grpc_status_ts_proto",
        ":invocation_status_ts_proto",
        ":remote_execution_ts_proto",
        ":scheduler_ts_proto",
        ":stat_filter_ts_proto",
        ":stats_ts_proto",
        ":timestamp_ts_proto",
    ],
)

ts_proto_library(
    name = "git_ts_proto",
    proto = ":git_proto",
    deps = [
    ],
)

ts_proto_library(
    name = "github_ts_proto",
    proto = ":github_proto",
    deps = [
        ":context_ts_proto",
    ],
)

ts_proto_library(
    name = "gcp_ts_proto",
    proto = ":gcp_proto",
    deps = [
        ":context_ts_proto",
    ],
)

ts_proto_library(
    name = "package_load_metrics_ts_proto",
    proto = ":package_load_metrics_proto",
    deps = [
        ":duration_ts_proto",
    ],
)

ts_proto_library(
    name = "quota_ts_proto",
    proto = ":quota_proto",
    deps = [
        ":context_ts_proto",
        ":duration_ts_proto",
    ],
)

ts_proto_library(
    name = "resource_ts_proto",
    proto = ":resource_proto",
    deps = [
        ":remote_execution_ts_proto",
    ],
)

ts_proto_library(
    name = "secrets_ts_proto",
    proto = ":secrets_proto",
    deps = [
        ":context_ts_proto",
    ],
)

ts_proto_library(
    name = "spawn_ts_proto",
    proto = ":spawn_proto",
    deps = [
        ":context_ts_proto",
        ":duration_ts_proto",
        ":invocation_status_ts_proto",
        ":stat_filter_ts_proto",
        ":timestamp_ts_proto",
    ],
)

ts_proto_library(
    name = "stat_filter_ts_proto",
    proto = ":stat_filter_proto",
    deps = [
        ":descriptor_ts_proto",
        ":invocation_status_ts_proto",
    ],
)

ts_proto_library(
    name = "stats_ts_proto",
    proto = ":stats_proto",
    deps = [
        ":context_ts_proto",
        ":duration_ts_proto",
        ":invocation_status_ts_proto",
        ":stat_filter_ts_proto",
        ":timestamp_ts_proto",
    ],
)

ts_proto_library(
    name = "scheduler_ts_proto",
    proto = ":scheduler_proto",
    deps = [
        ":acl_ts_proto",
        ":context_ts_proto",
        ":duration_ts_proto",
        ":grpc_status_ts_proto",
        ":timestamp_ts_proto",
        ":trace_ts_proto",
        ":upgrade_ts_proto",
    ],
)

ts_proto_library(
    name = "trace_ts_proto",
    proto = ":trace_proto",
)

ts_proto_library(
    name = "failure_details_ts_proto",
    proto = ":failure_details_proto",
    deps = [
        ":descriptor_ts_proto",
    ],
)

ts_proto_library(
    name = "build_event_stream_ts_proto",
    proto = ":build_event_stream_proto",
    deps = [
        ":action_cache_ts_proto",
        ":any_ts_proto",
        ":command_line_ts_proto",
        ":descriptor_ts_proto",
        ":duration_ts_proto",
        ":failure_details_ts_proto",
        ":invocation_policy_ts_proto",
        ":package_load_metrics_ts_proto",
        ":timestamp_ts_proto",
    ],
)

ts_proto_library(
    name = "build_status_ts_proto",
    proto = ":build_status_proto",
    deps = [
        ":any_ts_proto",
        ":wrappers_ts_proto",
    ],
)

ts_proto_library(
    name = "target_ts_proto",
    proto = ":target_proto",
    deps = [
        ":build_event_stream_ts_proto",
        ":context_ts_proto",
        ":timestamp_ts_proto",
        "//proto/api/v1:common_ts_proto",
    ],
)

ts_proto_library(
    name = "eventlog_ts_proto",
    proto = ":eventlog_proto",
    deps = [
        ":context_ts_proto",
        ":invocation_status_ts_proto",
        ":vtproto_ts_proto",
    ],
)

ts_proto_library(
    name = "workflow_ts_proto",
    proto = ":workflow_proto",
    deps = [
        ":context_ts_proto",
        ":duration_ts_proto",
        ":firecracker_ts_proto",
        ":grpc_status_ts_proto",
        ":invocation_status_ts_proto",
        ":remote_execution_ts_proto",
    ],
)

ts_proto_library(
    name = "workspace_ts_proto",
    proto = ":workspace_proto",
    deps = [
        ":context_ts_proto",
    ],
)

ts_proto_library(
    name = "command_line_ts_proto",
    proto = ":command_line_proto",
    deps = [
        ":option_filters_ts_proto",
    ],
)

ts_proto_library(
    name = "option_filters_ts_proto",
    proto = ":option_filters_proto",
)

ts_proto_library(
    name = "context_ts_proto",
    proto = ":context_proto",
    deps = [
        ":user_id_ts_proto",
    ],
)

ts_proto_library(
    name = "invocation_status_ts_proto",
    proto = ":invocation_status_proto",
)

ts_proto_library(
    name = "stored_invocation_ts_proto",
    proto = ":stored_invocation_proto",
)

ts_proto_library(
    name = "invocation_ts_proto",
    proto = ":invocation_proto",
    deps = [
        ":acl_ts_proto",
        ":build_event_stream_ts_proto",
        ":cache_ts_proto",
        ":capability_ts_proto",
        ":command_line_ts_proto",
        ":context_ts_proto",
        ":duration_ts_proto",
        ":invocation_status_ts_proto",
        ":stat_filter_ts_proto",
        ":target_ts_proto",
        ":timestamp_ts_proto",
    ],
)

ts_proto_library(
    name = "invocation_policy_ts_proto",
    proto = ":invocation_policy_proto",
    deps = [
        ":strategy_policy_ts_proto",
    ],
)

ts_proto_library(
    name = "strategy_policy_ts_proto",
    proto = ":strategy_policy_proto",
    deps = [],
)

ts_proto_library(
    name = "iprules_ts_proto",
    proto = ":iprules_proto",
    deps = [
        ":context_ts_proto",
    ],
)

ts_proto_library(
    name = "notification_ts_proto",
    proto = ":notification_proto",
    deps = [
        ":context_ts_proto",
    ],
)

ts_proto_library(
    name = "oidc_ts_proto",
    proto = ":oidc_proto",
    deps = [
        ":capability_ts_proto",
        ":context_ts_proto",
        ":duration_ts_proto",
        ":timestamp_ts_proto",
    ],
)

ts_proto_library(
    name = "profile_ts_proto",
    proto = ":profile_proto",
    deps = [
        ":duration_ts_proto",
        ":grpc_status_ts_proto",
    ],
)

ts_proto_library(
    name = "upgrade_ts_proto",
    proto = ":upgrade_proto",
)

ts_proto_library(
    name = "usage_ts_proto",
    proto = ":usage_proto",
    deps = [
        ":context_ts_proto",
        ":timestamp_ts_proto",
        ":user_id_ts_proto",
    ],
)

ts_proto_library(
    name = "search_ts_proto",
    proto = ":search_proto",
    deps = [
        ":context_ts_proto",
        ":kythe_common_ts_proto",
        ":kythe_filetree_ts_proto",
        ":kythe_graph_ts_proto",
        ":kythe_xref_ts_proto",
    ],
)

ts_proto_library(
    name = "index_ts_proto",
    proto = ":index_proto",
    deps = [
        ":context_ts_proto",
        ":git_ts_proto",
    ],
)

ts_proto_library(
    name = "group_ts_proto",
    proto = ":group_proto",
    deps = [
        ":api_key_ts_proto",
        ":capability_ts_proto",
        ":context_ts_proto",
        ":user_id_ts_proto",
        ":user_list_ts_proto",
    ],
)

ts_proto_library(
    name = "grpc_code_ts_proto",
    proto = "@googleapis//google/rpc:code_proto",
)

ts_proto_library(
    name = "grpc_status_ts_proto",
    proto = "@googleapis//google/rpc:status_proto",
    deps = [":any_ts_proto"],
)

ts_proto_library(
    name = "grpc_error_details_ts_proto",
    proto = "@googleapis//google/rpc:error_details_proto",
    deps = [
        ":any_ts_proto",
        ":duration_ts_proto",
    ],
)

ts_proto_library(
    name = "google_api_annotations_ts_proto",
    proto = "@googleapis//google/api:annotations_proto",
    deps = [
        ":descriptor_ts_proto",
        ":duration_ts_proto",
    ],
)

ts_proto_library(
    name = "google_longrunning_ts_proto",
    proto = "@googleapis//google/longrunning:operations_proto",
    deps = [
        ":any_ts_proto",
        ":duration_ts_proto",
        ":empty_ts_proto",
        ":grpc_status_ts_proto",
    ],
)

ts_proto_library(
    name = "empty_ts_proto",
    proto = "@com_google_protobuf//:empty_proto",
)

ts_proto_library(
    name = "timestamp_ts_proto",
    proto = "@com_google_protobuf//:timestamp_proto",
)

ts_proto_library(
    name = "descriptor_ts_proto",
    proto = "@com_google_protobuf//:descriptor_proto",
)

ts_proto_library(
    name = "duration_ts_proto",
    proto = "@com_google_protobuf//:duration_proto",
)

ts_proto_library(
    name = "any_ts_proto",
    proto = "@com_google_protobuf//:any_proto",
)

ts_proto_library(
    name = "wrappers_ts_proto",
    proto = "@com_google_protobuf//:wrappers_proto",
)

ts_proto_library(
    name = "semver_ts_proto",
    proto = ":semver_proto",
)

ts_proto_library(
    name = "field_mask_ts_proto",
    proto = "@com_google_protobuf//:field_mask_proto",
)

ts_proto_library(
    name = "vtproto_ts_proto",
    proto = "@com_github_planetscale_vtprotobuf//include/github.com/planetscale/vtprotobuf/vtproto:vtproto_proto",
    deps = ["descriptor_ts_proto"],
)

ts_proto_library(
    name = "cache_ts_proto",
    proto = ":cache_proto",
    deps = [
        ":context_ts_proto",
        ":duration_ts_proto",
        ":execution_stats_ts_proto",
        ":field_mask_ts_proto",
        ":grpc_status_ts_proto",
        ":remote_execution_ts_proto",
        ":resource_ts_proto",
        ":timestamp_ts_proto",
    ],
)

ts_proto_library(
    name = "cache_proxy_ts_proto",
    proto = ":cache_proxy_proto",
    deps = [
        ":acl_ts_proto",
        ":context_ts_proto",
        ":profile_ts_proto",
        ":timestamp_ts_proto",
        ":upgrade_ts_proto",
    ],
)

ts_proto_library(
    name = "capability_ts_proto",
    proto = ":capability_proto",
)

ts_proto_library(
    name = "user_id_ts_proto",
    proto = ":user_id_proto",
)

ts_proto_library(
    name = "user_ts_proto",
    proto = ":user_proto",
    deps = [
        ":context_ts_proto",
        ":group_ts_proto",
        ":user_id_ts_proto",
    ],
)

ts_proto_library(
    name = "user_list_ts_proto",
    proto = ":user_list_proto",
    deps = [
        ":context_ts_proto",
        ":user_id_ts_proto",
    ],
)

ts_proto_library(
    name = "encryption_ts_proto",
    proto = ":encryption_proto",
    deps = [":context_ts_proto"],
)

ts_proto_library(
    name = "buildbuddy_service_ts_proto",
    proto = ":buildbuddy_service_proto",
    deps = [
        ":api_key_ts_proto",
        ":auditlog_ts_proto",
        ":bazel_config_ts_proto",
        ":cache_proxy_ts_proto",
        ":cache_ts_proto",
        ":encryption_ts_proto",
        ":eventlog_ts_proto",
        ":execution_stats_ts_proto",
        ":gcp_ts_proto",
        ":github_ts_proto",
        ":group_ts_proto",
        ":index_ts_proto",
        ":invocation_ts_proto",
        ":iprules_ts_proto",
        ":notification_ts_proto",
        ":oidc_ts_proto",
        ":quota_ts_proto",
        ":repo_ts_proto",
        ":runner_ts_proto",
        ":scheduler_ts_proto",
        ":search_ts_proto",
        ":secrets_ts_proto",
        ":stats_ts_proto",
        ":target_ts_proto",
        ":usage_ts_proto",
        ":user_list_ts_proto",
        ":user_ts_proto",
        ":workflow_ts_proto",
        ":workspace_ts_proto",
        ":zip_ts_proto",
    ],
)

ts_proto_library(
    name = "repo_ts_proto",
    proto = ":repo_proto",
    deps = [
        ":context_ts_proto",
    ],
)

ts_proto_library(
    name = "struct_ts_proto",
    proto = "@com_google_protobuf//:struct_proto",
)

ts_proto_library(
    name = "experiments_ts_proto",
    proto = ":experiments_proto",
    deps = [":struct_ts_proto"],
)

ts_proto_library(
    name = "remote_execution_ts_proto",
    proto = ":remote_execution_proto",
    deps = [
        ":any_ts_proto",
        ":duration_ts_proto",
        ":experiments_ts_proto",
        ":google_api_annotations_ts_proto",
        ":google_longrunning_ts_proto",
        ":grpc_status_ts_proto",
        ":scheduler_ts_proto",
        ":semver_ts_proto",
        ":timestamp_ts_proto",
        ":wrappers_ts_proto",
    ],
)

ts_proto_library(
    name = "execution_graph_ts_proto",
    proto = ":execution_graph_proto",
)

ts_proto_library(
    name = "runner_ts_proto",
    proto = ":runner_proto",
    deps = [
        ":context_ts_proto",
        ":git_ts_proto",
        ":remote_execution_ts_proto",
    ],
)

ts_proto_library(
    name = "firecracker_ts_proto",
    proto = ":firecracker_proto",
    deps = [
        ":remote_execution_ts_proto",
        ":timestamp_ts_proto",
    ],
)

ts_proto_library(
    name = "zip_ts_proto",
    proto = ":zip_proto",
    deps = [
        ":context_ts_proto",
        ":vtproto_ts_proto",
    ],
)
