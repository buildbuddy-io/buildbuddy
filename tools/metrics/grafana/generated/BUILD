package(default_visibility = ["//visibility:public"])

# Aggregated filegroup for every Grafana dashboard generated from Go source
# under this tree. Downstream consumers (e.g. the grafana dashboards container
# layer in the internal repo) reference this single label instead of listing
# each generator individually.
#
# Register a new generator by adding its genrule output below.
filegroup(
    name = "all_dashboards",
    srcs = [
        "//tools/metrics/grafana/generated/baremetal_networking:baremetal-networking.json",
        "//tools/metrics/grafana/generated/baremetal_power:baremetal-power.json",
        "//tools/metrics/grafana/generated/buildbuddy:buildbuddy.json",
        "//tools/metrics/grafana/generated/cache:cache.json",
        "//tools/metrics/grafana/generated/cache_proxy:cache-proxy.json",
        "//tools/metrics/grafana/generated/cdc:cdc.json",
        "//tools/metrics/grafana/generated/disk_performance:disk-performance.json",
        "//tools/metrics/grafana/generated/go_runtime:go-runtime.json",
        "//tools/metrics/grafana/generated/mac_rack_thermal:mac-rack-thermal.json",
        "//tools/metrics/grafana/generated/nameserver:nameserver.json",
        "//tools/metrics/grafana/generated/oci_image_fetches:oci-image-fetches.json",
        "//tools/metrics/grafana/generated/raft:raft.json",
        "//tools/metrics/grafana/generated/traffic_stats:traffic-stats.json",
    ],
)
