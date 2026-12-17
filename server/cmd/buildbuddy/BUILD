load("@io_bazel_rules_docker//container:container.bzl", "container_image")
load("@io_bazel_rules_docker//go:image.bzl", "go_image")
load("@io_bazel_rules_go//go:def.bzl", "go_binary", "go_library")
load("@rules_distroless//distroless:defs.bzl", "flatten")
load("@rules_img//img:image.bzl", "image_index", "image_manifest")
load("@rules_img//img:layer.bzl", "image_layer", "layer_from_tar")
load("@rules_img//img:load.bzl", "image_load")
load("@rules_img//img:push.bzl", "image_push")
load("@rules_pkg//pkg:tar.bzl", "pkg_tar")
load("//images:common.bzl", "APP_PACKAGE_ROOT")
load("//rules:utils.bzl", "runfiles_directory")


BINARY_NAME = "buildbuddy"

filegroup(
    name = "licenses",
    data = [
        "//:licenses",
    ],
)

filegroup(
    name = "runfiles",
    data = [
        "//app:app_bundle",
        "//app:sha",
        "//app:style",
        "//static",
    ],
)

filegroup(
    name = "config_files",
    data = [
        "//config:config_files",
    ],
)

# Use the go_binary rule to create an executable from our main file. Depend on
# the static_content we created above so they are included.
go_binary(
    name = BINARY_NAME,
    args = [
        "--config_file=config/buildbuddy.local.yaml",
        "--max_shutdown_duration=3s",
        "--static_directory=/static",
        "--app_directory=/app",
    ],
    data = [
        ":runfiles",
        ":config_files",
    ],
    embed = [":buildbuddy_lib"],
    visibility = ["//visibility:public"],
)

go_library(
    name = "buildbuddy_lib",
    srcs = ["main.go"],
    importpath = "github.com/buildbuddy-io/buildbuddy/server/cmd/buildbuddy",
    visibility = [":__subpackages__"],
    deps = [
        "//app:bundle",
        "//server/config",
        "//server/janitor",
        "//server/libmain",
        "//server/remote_cache/capabilities_server",
        "//server/telemetry",
        "//server/util/grpc_server",
        "//server/util/healthcheck",
        "//server/util/log",
        "//server/version",
        "@org_golang_google_grpc//xds",
    ],
)

image_layer(
    name = "symlink_layer",
    annotations = {
        "org.opencontainers.image.title": "`/buildbuddy` to `/tmp`",
        "org.opencontainers.image.description": (
            "Contains a symlink from `/buildbuddy` to `/tmp`."
        ),
        "org.opencontainers.image.vendor": "BuildBuddy",
    },
    symlinks = {
        "buildbuddy": "tmp",
    },
    tags = ["manual"],
)

image_layer(
    name = "binary_layer",
    srcs = {APP_PACKAGE_ROOT + "/" + BINARY_NAME: ":" + BINARY_NAME},
    annotations = {
        "org.opencontainers.image.title": "FOSS BuildBuddy Server",
        "org.opencontainers.image.description": (
            "Contains the FOSS BuildBuddy server binary."
        ),
        "org.opencontainers.image.vendor": "BuildBuddy",
    },
    # Do not include runfiles so that we can separate configuration files out
    # into a separate layer. This lets us use a base image without those files
    # when building our production images.
    include_runfiles = False,
    tags = ["manual"],
)

pkg_tar(
    name = "runfiles_tar",
    srcs = [
        ":licenses",
        ":runfiles",
    ],
    include_runfiles = True,
    package_dir = APP_PACKAGE_ROOT,
    remap_paths = {
        ".runfiles/": "%s.runfiles/" % BINARY_NAME,
    },
    tags = ["manual"],
)

layer_from_tar(
    name = "runfiles_layer",
    src = "runfiles_tar",
    annotations = {
        "org.opencontainers.image.title": "FOSS BuildBuddy Server Runfiles",
        "org.opencontainers.image.description": (
            "Contains the runfiles necessary to run the FOSS " +
            "server. Does not include configuration files."
        ),
        "org.opencontainers.image.vendor": "BuildBuddy",
    },
    optimize = True,
    tags = ["manual"],
)

image_manifest(
    name = "base_image_manifest",
    annotations = {
        "org.opencontainers.image.title": "FOSS BuildBuddy Server (unconfigured)",
        "org.opencontainers.image.description": (
            "Contains the BuildBuddy binary, runfiles, and symlinks " +
            "necessary to run the FOSS BuildBuddy server. Does not " +
            "include configuration files."
        ),
        "org.opencontainers.image.vendor": "BuildBuddy",
    },
    base = "//images/distroless/base-nossl:manifest",
    entrypoint = [
        "/%s/%s" % (
            APP_PACKAGE_ROOT,
            BINARY_NAME,
        ),
    ],
    layers = [
        ":symlink_layer",
        ":runfiles_layer",
        ":binary_layer",
    ],
    tags = ["manual"],
)

pkg_tar(
    name = "config_files_tar",
    srcs = [
        ":config_files",
    ],
    include_runfiles = True,
    package_dir = APP_PACKAGE_ROOT,
    remap_paths = {
        ".runfiles/%s/" % runfiles_directory(): "",
    },
    tags = ["manual"],
)

pkg_tar(
    name = "config_symlink_tar",
    mode = "0755",
    symlinks = {
        "config.yaml": "%s/config/buildbuddy.release.yaml" % APP_PACKAGE_ROOT,
    },
    tags = ["manual"],
)

flatten(
    name = "config_tar",
    tags = ["manual"],
    tars = [
        ":config_files_tar",
        ":config_symlink_tar",
    ],
)

layer_from_tar(
    name = "config_layer",
    src = "config_tar",
    annotations = {
        "org.opencontainers.image.title": "FOSS BuildBuddy Server Configuration",
        "org.opencontainers.image.description": (
            "Contains the FOSS BuildBuddy server configuration files."
        ),
        "org.opencontainers.image.vendor": "BuildBuddy",
    },
    optimize = True,
    tags = ["manual"],
)

image_manifest(
    name = "image_manifest",
    annotations = {
        "org.opencontainers.image.title": "FOSS BuildBuddy Server",
        "org.opencontainers.image.description": (
            "Contains the BuildBuddy binary, runfiles, configuration files, " +
            "and symlinks necessary to run the FOSS BuildBuddy server."
        ),
        "org.opencontainers.image.vendor": "BuildBuddy",
    },
    base = ":base_image_manifest",
    layers = [
        ":config_layer",
    ],
    tags = ["manual"],
)

image_index(
    name = "index",
    manifests = [":image_manifest"],
    platforms = [
        "//platforms:linux_x86_64",
        "//platforms:linux_arm64",
    ],
    tags = ["manual"],
    visibility = ["//visibility:public"],
)

image_load(
    name = "image",
    # Explicitly use containerd for clarity. The container will be accessible
    # via `nerdctl` in the "moby" namespace.
    #
    # We use containerd, as advised by `rules_img`, to avoid `docker load`,
    # which, if the host system is not using the containerd backend for docker,
    # will create a custom docker manifest.
    # Loading into containerd allows us to load the exact OCI image we've built
    # with the expected digest.
    daemon = "containerd",
    image = ":image_manifest",
    registry = "buildbuddy.io",
    repository = "app",
    tag = "latest",
    tags = ["manual"],
)

image_push(
    name = "release_image",
    build_settings = {
        "version": "//:version",
    },
    image = ":index",
    manifest_tags = select({
        "//:is_version_unset": ["{{.STABLE_VERSION_TAG}}-{{.arch}}"],
        "//conditions:default": ["{{.version}}-{{.arch}}"],
    }),
    registry = "gcr.io",
    repository = "flame-public/buildbuddy-app-onprem",
    stamp = select({
        "//:is_version_unset": "force",
        "//conditions:default": "auto",
    }),
    tag_list = select({
        "//:is_version_unset": ["{{.STABLE_VERSION_TAG}}"],
        "//conditions:default": ["{{.version}}"],
    }) + select({
        "//images:update_latest_tag": ["latest"],
        "//conditions:default": [],
    }),
    tags = ["manual"],
    visibility = ["//visibility:public"],
)
