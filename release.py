#!/usr/bin/env python3
import argparse
import os
import platform
import requests
import subprocess
import sys
import tempfile
import time
import json
from dataclasses import dataclass
from typing import NoReturn

"""
release.py - A simple script to create a release.

This script will do the following:

  1) Check that your working repository is clean.
  2) Compute a new version tag by bumping a base version tag (see
     --base_version), and create the tag pointing at HEAD.
  3) Pushes the tag to GitHub.
     This kicks off some workflows which will build the release artifacts.
     With --version, steps 2 and 3 are skipped and that version is used.
  4) Builds and tags new Docker images locally, and pushes them to the registry.
     Also updates the ":latest" tag for each image.
"""

@dataclass
class ImageConfig:
    registry: str
    repository: str
    tags: list[str]

@dataclass
class ManifestTagsConfig:
    manifest_tags: list[str]

def die(message) -> NoReturn:
    print(message)
    sys.exit(1)

def run_or_die(cmd, capture_stdout=False):
    print("(debug) running cmd: %s" % cmd)
    stdout = sys.stdout
    if capture_stdout:
        stdout = subprocess.PIPE
    p = subprocess.run(cmd, shell=True, stdout=stdout, stderr=sys.stderr, encoding='utf-8')
    if p.returncode != 0:
        die("Command failed with code %d" % (p.returncode))
    return p

def nonempty_lines(text):
    lines = text.split('\n')
    lines = [line for line in lines if line]
    return lines

def workspace_is_clean():
    print('Checking if workspace is clean.')
    p = subprocess.Popen('git status --untracked-files=no --porcelain',
                         shell=True, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT)
    out = [l.decode() for l in p.stdout.readlines()]
    print('git status output:\n%s' % "\n".join(out))
    return len(out) == 0

def is_published_release(version_tag):
    github_token = os.environ.get('GITHUB_TOKEN')
    # This API does not return draft releases
    query_url = f"https://api.github.com/repos/buildbuddy-io/buildbuddy/releases/tags/{version_tag}"
    headers = {'Authorization': f'token {github_token}'}
    r = requests.get(query_url, headers=headers)
    if r.status_code == 401:
        die("Invalid github credentials. Did you set the GITHUB_TOKEN environment variable?")
    elif r.status_code == 200:
        return True
    else:
        return False

def bump_patch_version(version):
    parts = version.split(".")
    patch_int = int(parts[-1])
    parts[-1] = str(patch_int +1)
    return ".".join(parts)

def bump_minor_version(version):
    parts = version.split(".")
    # Bump minor version
    minor_version = int(parts[-2])
    parts[-2] = str(minor_version +1)
    # Set patch version to 0
    parts[-1] = str(0)
    return ".".join(parts)

def yes_or_no(question):
    while "the answer is invalid":
        reply = input(question+" (y/n): ").lower().strip()
        if reply[:1] == "y":
            return True
        if reply[:1] == "n":
            return False

def is_valid_version(version):
    return version.startswith("v")

def get_version_override():
    version = input('What version do you want to release?\n').lower().strip()
    if is_valid_version(version):
        return version
    else:
        print("Invalid version: %s -- versions must start with 'v'" % version)
        return get_version_override()


def confirm_new_version(version):
    while not yes_or_no("Please confirm you want to release version %s" % version):
        version = get_version_override()
    return version

IMAGE_INDEX_MEDIA_TYPES = [
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
]

IMAGE_MANIFEST_MEDIA_TYPES = IMAGE_INDEX_MEDIA_TYPES + [
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
]

LINUX_IMAGE_PLATFORMS = [
    ("amd64", "//platforms:linux_x86_64"),
    ("arm64", "//platforms:linux_arm64"),
]

def get_image(project, tag):
    query_url = f"https://gcr.io/v2/{project}/manifests/{tag}"
    r = requests.get(query_url, headers={"Accept": ", ".join(IMAGE_MANIFEST_MEDIA_TYPES)})
    if r.status_code == 404:
        return None
    if not r.ok:
        die(f"Could not fetch image gcr.io/{project}:{tag}: HTTP {r.status_code}")
    digest = r.headers.get("Docker-Content-Digest")
    if digest is None:
        die(f"Registry did not return a digest for image gcr.io/{project}:{tag}.")
    media_type = r.headers.get("Content-Type", "").split(";")[0].strip().lower()
    if media_type not in IMAGE_MANIFEST_MEDIA_TYPES:
        die(f"Registry returned an unsupported media type for image gcr.io/{project}:{tag}: {media_type!r}")
    return {"digest": digest, "media_type": media_type}

def create_and_push_tag(old_version, new_version, release_notes=''):
    commit_message = "Bump tag %s -> %s (release.py)" % (old_version, new_version)
    if len(release_notes) > 0:
        commit_message = "\n".join([commit_message, release_notes])

    commit_msg_file = tempfile.NamedTemporaryFile(mode='w+', delete=False)
    commit_msg_file_name = commit_msg_file.name
    commit_msg_file.write(commit_message)
    commit_msg_file.close()

    tag_cmd = 'git tag -a %s -F "%s"' % (new_version, commit_msg_file_name)
    run_or_die(tag_cmd)
    push_tag_cmd = 'git push origin %s' % new_version
    run_or_die(push_tag_cmd)

# push a docker image
def push_image_for_project(project, version_tag, bazel_target, skip_update_latest_tag, platform_target=None):
    version_image = get_image(project, version_tag)
    if version_image is None:
        build_image_with_bazel(bazel_target, platform_target)
        tag_and_push_image_with_docker(bazel_target, project, version_tag)
    else:
        print(f'Image gcr.io/{project}:{version_tag} already exists, skipping bazel build.')

    update_latest_tag(project, version_tag, version_image, skip_update_latest_tag)

# push a rules_img index
def push_index_for_target(version_tag, bazel_target, skip_update_latest_tag):
    index_release_args = [
        '-c',
        'opt',
        '--stamp',
        '--define=release=true',
        bazel_target,
    ]
    if version_tag != "":
        index_release_args.append(f'--//:version={version_tag}')
    if not skip_update_latest_tag:
        index_release_args.append(f'--//images:enable_update_latest_tag')
    config_path = run_or_die(
        ' '.join(
            [
                'bazel',
                'cquery',
                '--output=files',
                '--aspects=//images:common.bzl%deploy_config_aspect',
                '--output_groups=load_config',
            ] + index_release_args,
        ),
        capture_stdout=True,
    ).stdout.strip()
    run_or_die(
        ' '.join(
            [
                'bazel',
                'build',
                '--aspects=//images:common.bzl%deploy_config_aspect',
                '--output_groups=load_config'
            ] + index_release_args,
        )
    )
    with open(config_path) as f:
        config = ImageConfig(**json.load(f))
    project = config.registry + '/' + config.repository
    tags = [tag for tag in config.tags if tag != 'latest']

    manifest_tags_paths = run_or_die(
        ' '.join(
            [
                'bazel',
                'cquery',
                '--output=files',
                '--aspects=//images:common.bzl%deploy_config_aspect',
                '--output_groups=manifest_tags',
            ] + index_release_args,
        ),
        capture_stdout=True,
    ).stdout.strip().split(sep="\n")
    run_or_die(
        ' '.join(
            [
                'bazel',
                'build',
                '--aspects=//images:common.bzl%deploy_config_aspect',
                '--output_groups=manifest_tags'
            ] + index_release_args,
        )
    )
    for manifest_tags_path in manifest_tags_paths:
        with open(manifest_tags_path) as f:
            tags.extend(ManifestTagsConfig(**json.load(f)).manifest_tags)

    if any(get_image(project, tag) == None for tag in tags):
        run_or_die(
            ' '.join(
                [
                    'bazel',
                    'run',
                ] + index_release_args,
            ),
        )
    else:
        print(f'Image gcr.io/{project}:{version_tag} already exists, skipping bazel build.')
        update_latest_tag(project, tags[0], None, skip_update_latest_tag)

def push_multi_platform_image_for_project(project, version_tag, bazel_target, skip_update_latest_tag):
    version_image = get_image(project, version_tag)
    if version_image is not None and version_image["media_type"] not in IMAGE_INDEX_MEDIA_TYPES:
        die(f"Image gcr.io/{project}:{version_tag} already exists but is not multi-platform. Use a new version tag.")
    if version_image is None:
        architecture_images = []
        for architecture, platform_target in LINUX_IMAGE_PLATFORMS:
            architecture_tag = f"{version_tag}-{architecture}"
            push_image_for_project(
                project, architecture_tag, bazel_target,
                skip_update_latest_tag=True, platform_target=platform_target,
            )
            architecture_images.append(f"gcr.io/{project}:{architecture_tag}")
        create_and_push_multi_platform_manifest(project, version_tag, architecture_images)
    else:
        print(f'Image gcr.io/{project}:{version_tag} already exists, skipping bazel build.')

    update_latest_tag(project, version_tag, version_image, skip_update_latest_tag)

def update_latest_tag(project, version_tag, version_image, skip_update_latest_tag):
    if skip_update_latest_tag:
        return

    version_image = version_image or get_image(project, version_tag)
    if version_image is None:
        die(f"Could not fetch image with tag {version_tag} from project {project}.")

    latest_image = get_image(project, "latest")
    if latest_image is None:
        print(f"No 'latest' tag found for {project}; tagging current version as latest.")
    elif (
        latest_image["media_type"] in IMAGE_INDEX_MEDIA_TYPES
        and version_image["media_type"] not in IMAGE_INDEX_MEDIA_TYPES
    ):
        die(f"Refusing to replace multi-platform gcr.io/{project}:latest with single-platform {version_tag}. "
            "Publish a multi-platform image or use --skip_latest_tag.")
    elif version_image["digest"] == latest_image["digest"]:
        return

    add_tag_cmd = f"echo 'yes' | gcloud container images add-tag gcr.io/{project}:{version_tag} gcr.io/{project}:latest"
    run_or_die(add_tag_cmd)

def build_image_with_bazel(bazel_target, platform_target=None):
    print(f"Building docker image target {bazel_target}")
    # Note: we are not using container_push targets here, because it has a bug
    # where it uses "application/vnd.oci.image.layer.v1.tar" mediaType for some
    # image layers on arm64, which podman and containerd cannot handle.
    # https://github.com/buildbuddy-io/buildbuddy-internal/issues/3316
    platform_flag = f" --platforms={platform_target}" if platform_target else ""
    run_or_die(f'bazel run -c opt --stamp --define=release=true{platform_flag} {bazel_target}')

def tag_and_push_image_with_docker(bazel_target, project, version_tag):
    # rules_docker uses a convention where "//PACKAGE:LABEL" gets locally tagged
    # with "bazel/PACKAGE:LABEL".
    local_image_ref = bazel_target.replace('//', 'bazel/')
    remote_image_ref = f'gcr.io/{project}:{version_tag}'
    print(f'Tagging and pushing {remote_image_ref}')
    run_or_die(f'docker tag {local_image_ref} {remote_image_ref}')
    run_or_die(f'docker push {remote_image_ref}')

def create_and_push_multi_platform_manifest(project, version_tag, architecture_images):
    remote_image_ref = f'gcr.io/{project}:{version_tag}'
    print(f'Creating and pushing multi-platform manifest {remote_image_ref}')
    # A failed push leaves the local manifest behind; allow the release to retry.
    run_or_die(f'docker manifest create --amend {remote_image_ref} {" ".join(architecture_images)}')
    run_or_die(f'docker manifest push --purge {remote_image_ref}')

def update_docker_images(images, version_tag, skip_update_latest_tag, arch_specific_proxy_tag):
    clean_cmd = 'bazel clean --expunge'
    run_or_die(clean_cmd)

    # OSS app
    if 'buildbuddy-app-onprem' in images:
        push_multi_platform_image_for_project("flame-public/buildbuddy-app-onprem", version_tag, '//server/cmd/buildbuddy:buildbuddy_image', skip_update_latest_tag)
    # Enterprise app
    if 'buildbuddy-app-enterprise' in images:
        push_index_for_target(version_tag, '//enterprise/server/cmd/server:release_image', skip_update_latest_tag)
    # Enterprise executor
    if 'buildbuddy-executor-enterprise' in images:
        push_index_for_target(version_tag, '//enterprise/server/cmd/executor:release_image', skip_update_latest_tag)
    # Enterprise cache proxy
    if 'buildbuddy-proxy-enterprise' in images:
        proxy_tag = 'enterprise-' + version_tag
        if arch_specific_proxy_tag:
            proxy_tag += '-' + get_cpu_architecture()
        # Skip "latest" tag for arch-specific images, since the latest tag
        # should only apply to the multiarch one.
        skip_latest_tag = skip_update_latest_tag or arch_specific_proxy_tag
        push_image_for_project("flame-public/buildbuddy-proxy-enterprise", proxy_tag, '//enterprise/server/cmd/cache_proxy:cache_proxy_image', skip_latest_tag)

def generate_release_notes(old_version):
    release_notes_cmd = 'git log --max-count=50 --pretty=format:"%ci %cn: %s"' + ' %s...HEAD' % old_version
    p = subprocess.Popen(release_notes_cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    buf = ""
    while True:
        line = p.stdout.readline()
        if not line:
            break
        buf += line.decode("utf-8")
    return buf

def get_highest_version():
    p = run_or_die("./tools/repo_highest_version.sh", capture_stdout=True)
    return p.stdout.strip()

def get_branch_highest_version():
    p = run_or_die("./tools/branch_highest_version.sh", capture_stdout=True)
    return p.stdout.strip()

def tag_exists(tag):
    p = subprocess.run(['git', 'rev-parse', '--verify', '--quiet', f'refs/tags/{tag}'], stdout=subprocess.DEVNULL)
    return p.returncode == 0

def is_shallow_repository():
    p = run_or_die('git rev-parse --is-shallow-repository', capture_stdout=True)
    return p.stdout.strip() == 'true'

def is_ancestor(ancestor, descendant):
    p = subprocess.run(['git', 'merge-base', '--is-ancestor', ancestor, descendant])
    return p.returncode == 0

def get_cpu_architecture():
    arch = platform.machine()
    if arch in ['x86_64', 'AMD64']:
        return 'amd64'
    elif arch in ['aarch64', 'arm64', 'ARM64']:
        return 'arm64'
    else:
        die('unknown CPU architecture ' + arch)

def bump_and_tag_version(args):
    # A patch bumps this branch's own version, and none reuses it; anything else
    # bumps the highest version in the repo.
    if args.base_version:
        old_version = args.base_version
    elif args.bump_version_type in ('patch', 'none'):
        old_version = get_branch_highest_version()
    else:
        old_version = get_highest_version()
    if not tag_exists(old_version):
        die(f"Version tag {old_version} does not exist.")
    # The highest version tag isn't always an ancestor of HEAD (release tags may
    # be on cherry-picks), so only check an explicitly requested base.
    if args.base_version and not is_ancestor(old_version, 'HEAD'):
        die(f"HEAD does not contain {old_version}. Is --base_version from this branch, and is the full history fetched?")
    is_old_version_published = is_published_release(old_version)

    if not is_old_version_published and not args.force:
        die(f"The tag {old_version} does not correspond to a published github release." +
            " It may be a draft release or it may have never been created." +
            " If you still want to upgrade the version, rerun the script with --force.")

    if args.bump_version_type == 'none':
        return old_version

    if args.bump_version_type == 'patch':
        new_version = bump_patch_version(old_version)
    elif args.bump_version_type == 'minor':
        new_version = bump_minor_version(old_version)
    else:
        die(f"Unimplemented bump version type: {args.bump_version_type}")

    release_notes = generate_release_notes(old_version)
    print("release notes:\n %s" % release_notes)
    print('I found existing version: %s' % old_version)
    if not args.auto:
        new_version = confirm_new_version(new_version)
    if tag_exists(new_version):
        die(f"Version tag {new_version} already exists.")
    print("Ok, I'm doing it! bumping %s => %s..." % (old_version, new_version))

    time.sleep(2)
    create_and_push_tag(old_version, new_version, release_notes)
    print("Pushed tag for new version %s" % new_version)
    return new_version

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--auto', default=False, action='store_true')
    parser.add_argument('--allow_dirty', default=False, action='store_true')
    parser.add_argument('--force', default=False, action='store_true')
    parser.add_argument('--bump_version_type', default=None, choices=['major', 'minor', 'patch', 'none'], help='Defaults to minor. Not allowed with --version.')
    parser.add_argument('--base_version', default='', help='Existing version tag to bump, like v2.12.8. Defaults to the highest version tag reachable from HEAD (the branch\'s own version) for patch and none, and to the highest version tag in the repo for minor. Ignored with --version.')
    parser.add_argument('--update_app_image', default=False, action='store_true')
    parser.add_argument('--update_enterprise_app_image', default=False, action='store_true')
    parser.add_argument('--update_executor_image', default=False, action='store_true')
    parser.add_argument('--update_proxy_image', default=False, action='store_true')
    parser.add_argument('--arch_specific_executor_tag', default=None, action='store_const', const=None, help='DEPRECATED: The executor now always builds and pushes a muilti-platform image index.')
    parser.add_argument('--arch_specific_proxy_tag', default=False, action='store_true', help='Suffix the cache proxy image tag with the CPU architecture (amd64 or arm64)')
    parser.add_argument('--version', default='', help='Existing version tag to build docker images with, like v2.12.8. Skips looking up, bumping and tagging a version.')
    parser.add_argument('--skip_latest_tag', default=False, action='store_true')
    parser.add_argument('--mark_workspace_as_safe', default='')
    args = parser.parse_args()
    if args.version and args.bump_version_type:
        die('--version and --bump_version_type are mutually exclusive: --version skips bumping and tagging.')
    if not args.bump_version_type:
        args.bump_version_type = 'minor'

    images = []
    if args.update_app_image:
        images.append("buildbuddy-app-onprem")
    if args.update_enterprise_app_image:
        images.append("buildbuddy-app-enterprise")
    if args.update_executor_image:
        images.append("buildbuddy-executor-enterprise")
    if args.update_proxy_image:
        images.append("buildbuddy-proxy-enterprise")

    if args.mark_workspace_as_safe:
        run_or_die('git config --global --add safe.directory %s' % args.mark_workspace_as_safe)

    # Images are built with --stamp, and a shallow clone may be missing the
    # version tag from its history, so the images would be stamped "unknown".
    if images and is_shallow_repository():
        die('Refusing to build images in a shallow clone: they would be stamped with version "unknown". ' +
            'Fetch the full history first (e.g. fetch-depth: 0, or git fetch --unshallow).')

    if workspace_is_clean():
        print("Workspace is clean!")
    elif args.allow_dirty:
        print("WARNING: Workspace contains uncommitted changes; ignoring due to --allow_dirty.")
    else:
        die('Your workspace has uncommitted changes. ' +
            'Please run this in a clean workspace!')

    run_or_die('git fetch --all --tags')
    if args.version:
        new_version = args.version
    else:
        new_version = bump_and_tag_version(args)

    # Write the version tag to $GITHUB_OUTPUT if it exists.
    github_outputs_file = os.environ.get('GITHUB_OUTPUT')
    if github_outputs_file:
        with open(github_outputs_file, 'a') as f:
            f.write('version_tag=' + new_version + '\n')
        print("Wrote version_tag output to $GITHUB_OUTPUT")

    if images:
        print('Building and pushing docker images', images)
        update_docker_images(
            images, new_version, args.skip_latest_tag, args.arch_specific_proxy_tag
        )
    print("Done -- proceed with the release guide!")

if __name__ == "__main__":
    main()
