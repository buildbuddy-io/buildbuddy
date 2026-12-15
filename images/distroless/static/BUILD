# Adapted from the example at https://github.com/bazel-contrib/rules_img/tree/main/e2e/generic/custom_distroless_base_image

load("@rules_distroless//distroless:defs.bzl", "cacerts", "flatten", "group", "passwd")
load("@rules_img//img:image.bzl", "image_index", "image_manifest")
load("@rules_img//img:layer.bzl", "layer_from_tar")
load("@rules_img//img:load.bzl", "image_load")
load("@rules_pkg//pkg:tar.bzl", "pkg_tar")

package(default_visibility = ["//visibility:public"])

# Create group entries (similar to groupadd)
group(
    name = "groups",
    entries = [
        # Root group
        dict(
            name = "root",
            gid = 0,
            users = ["root"],
        ),
    ],
    tags = ["manual"],
)

# Create passwd entries (similar to useradd/passwd)
passwd(
    name = "passwd",
    entries = [
        # Root user
        dict(
            gecos = ["root"],
            gid = 0,
            home = "/root",
            shell = "/usr/sbin/nologin",
            uid = 0,
            username = "root",
        ),
    ],
    tags = ["manual"],
)

# Generate CA certificates bundle
cacerts(
    name = "ca_certificates",
    package = "@debian13//ca-certificates/amd64:data",
    tags = ["manual"],
    # the cacerts rule currently doesn't support running on Windows
    target_compatible_with = select({
        "@platforms//os:windows": ["@platforms//:incompatible"],
        "//conditions:default": [],
    }),
)

pkg_tar(
    name = "nsswitch_conf",
    srcs = [
        "nsswitch.conf",
    ],
    mode = "0644",
    package_dir = "etc",
    tags = ["manual"],
)

pkg_tar(
    name = "run_dir",
    empty_dirs = [
        "run",
    ],
    mode = "0755",
    tags = ["manual"],
)

pkg_tar(
    name = "run_lock_dir",
    create_parents = False,
    empty_dirs = [
        "run/lock",
    ],
    mode = "1777",
    tags = ["manual"],
)

pkg_tar(
    name = "symlinks",
    create_parents = False,
    mode = "0755",
    symlinks = {
        "/var/run": "/run",
        "/var/lock": "/run/lock",
    },
    tags = ["manual"],
)

[
    flatten(
        name = "tar_%s" % arch,
        tags = ["manual"],
        target_compatible_with = [
            "@platforms//os:linux",
            "@platforms//cpu:%s" % {
                "amd64": "x86_64",
                "arm64": "aarch64",
            }[arch],
        ],
        tars = [
            "@debian13//base-files/%s" % arch,
            "@debian13//netbase/%s" % arch,
            "@debian13//tzdata/%s" % arch,
            "@debian13//tzdata-legacy/%s" % arch,
            "@debian13//media-types/%s" % arch,
            ":groups",
            ":passwd",
            ":nsswitch_conf",
            ":ca_certificates",
            ":run_dir",
            ":run_lock_dir",
            ":symlinks",
        ],
    )
    for arch in [
        "amd64",
        "arm64",
    ]
]

[
    layer_from_tar(
        name = "layer_%s" % arch,
        src = "tar_%s" % arch,
        annotations = {
            "org.opencontainers.image.title": "Distroless static (debian13)",
            "org.opencontainers.image.description": (
                "Minimal debian13 environment"
            ),
            "org.opencontainers.image.vendor": "BuildBuddy",
        },
        optimize = True,
        tags = ["manual"],
        target_compatible_with = [
            "@platforms//os:linux",
            "@platforms//cpu:%s" % {
                "amd64": "x86_64",
                "arm64": "aarch64",
            }[arch],
        ],
    )
    for arch in [
        "amd64",
        "arm64",
    ]
]

# Create a complete distroless static image with all features
image_manifest(
    name = "manifest",
    env = {
        "PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        "SSL_CERT_FILE": "/etc/ssl/certs/ca-certificates.crt",
    },
    layers = select({
        "@platforms//cpu:arm64": [":layer_arm64"],
        "@platforms//cpu:x86_64": [":layer_amd64"],
    }),
    tags = ["manual"],
    user = "root",
)

image_index(
    name = "index",
    manifests = [":manifest"],
    platforms = [
        "//platforms:linux_x86_64",
        "//platforms:linux_arm64",
    ],
    tags = ["manual"],
    target_compatible_with = select({
        # the cacerts target referenced
        # from here currently doesn't
        # support running on Windows
        "@platforms//os:windows": ["@platforms//:incompatible"],
        "//conditions:default": [],
    }),
)

# Load a multi-platform image
image_load(
    name = "load",
    # Explicitly use containerd for clarity. The container will be accessible
    # via `nerdctl` in the "moby" namespace.
    #
    # We use containerd, as advised by `rules_img`, to avoid `docker load`,
    # which, if the host system is not using the containerd backend for docker,
    # will create a custom docker manifest.
    # Loading into containerd allows us to load the exact OCI image we've built
    # with the expected digest.
    daemon = "containerd",
    image = ":index",  # References an image_index
    registry = "buildbuddy.io",
    repository = "distroless/static",
    tag = "latest",
    tags = ["manual"],
)
