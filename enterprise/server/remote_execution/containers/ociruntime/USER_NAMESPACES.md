# Offline native OCI in a Kubernetes user namespace

This is a Linux experiment, not a Helm preset. The pod starts without any
capabilities. Offline mode requires a dedicated OCI-only executor. Its actions
get private loopback. Requests for external networking fail rather than
overriding the offline policy. The executor still needs its pod network to
reach the scheduler, cache and registry.

## Boundary and prerequisites

- Kubernetes 1.38 with the [CgroupOptions feature gate](https://kubernetes.io/docs/tasks/configure-pod-container/security-context/#configure-cgroup-options-for-a-container)
  enabled and a runtime that supports it. Check `status.declaredFeatures` on
  the node. In kind, stock containerd 2.3.4 left the pod Pending. The test
  node used [containerd PR 14039](https://github.com/containerd/containerd/pull/14039)
  at `e4374a0ddb95ba5be4ce474476724820328cb0b7`, not a released runtime.
- Use cgroup v2 with `nsdelegate`, kubelet `cgroupsPerQOS` and delegated
  cpu, cpuset, io, memory and pids controllers. Kubernetes limits the pod's
  subtree to 250 cgroups and 50 levels; leave space for the executor and tasks.
  Only the container's subtree should be writable. The pod's CPU and memory
  limits still apply. Do not mount host cgroups, runtime sockets or devices.
- The kernel and runtime must support pod user namespaces, nested user
  namespaces and OverlayFS with `userxattr` on the scratch volume. The lab
  used Linux 7.3.9 and Btrfs. Nested kind also needed a fresh sysfs mount
  in the disposable node's private mount namespace for pod sandbox creation.
- The pod starts as UID/GID 1000. `unshare` maps only this identity to
  root in a second user namespace and makes mounts private. The executor
  gains capabilities **in that namespace**, not in the pod or on the node.
  Actions share the executor's user namespace, not its PID, mount or network
  namespace. This is not a VM boundary. Do not assume kernel isolation,
  protection against a compromised executor, or multi-tenant safety.
- Use images with only 0:0 ownership and run as 0:0 inside the action.
  Ordinary distro images can fail on unmapped IDs; ownership is not flattened.
  Keep caches private to the executor. Use small images for this test:
  non-root deletions across separate intermediate overlay mounts in very
  large layer stacks are not covered.
- Actions share the executor's per-user process limit. Set per-action PID
  limits and leave headroom for the executor and runtime.

The offline flag is opt-in. The layer and cleanup fixes are not: all
native OCI executors will re-pull layers after the v4 cache change. The
cache must support user xattrs for opaque directories. Files previously
visible despite an opaque marker can disappear. One-shot crun cleanup
now runs in a separate PID namespace even outside this experiment.

## Pod configuration

Use a dedicated lab node. The example uses a local seccomp profile, not
`Unconfined`. To reproduce the lab profile, start from the effective OCI
`linux.seccomp` object for an otherwise identical drop-ALL container using
`RuntimeDefault` on that node. Replace the filtered `clone` rule with an
allow rule and allow these additional syscalls:

```text
unshare setns mount umount2 pivot_root open_tree mount_setattr move_mount
fsopen fsconfig fsmount sethostname
```

Also allow `keyctl` only for argument 0 equal to 1 (join session keyring).
Keep the runtime's `clone3` ENOSYS rule. Install the resulting profile as
`bb-lab.json` under the kubelet's seccomp directory. These are lab settings,
not a minimal syscall policy. They expose more kernel functionality than
the default. Review them and the broader proc access before any deployment.

This pod runs the provider tests described below. Kubernetes 1.38 Baseline
admitted this profile in the lab. Restricted rejected both `procMount` and
the writable cgroup mount. With the default proc masks, even skipping the
ping sysctl did not allow crun to mount a private procfs.

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: offline-oci
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  hostUsers: false
  securityContext:
    fsGroup: 1000
  containers:
    - name: executor
      image: bb-oci-lab/test:offline
      imagePullPolicy: Never
      securityContext:
        privileged: false
        capabilities:
          drop: ["ALL"]
        runAsNonRoot: true
        runAsUser: 1000
        runAsGroup: 1000
        allowPrivilegeEscalation: false
        seccompProfile:
          type: Localhost
          localhostProfile: bb-lab.json
        procMount: Unmasked
        cgroupOptions:
          mountMode: ReadWrite
      command: ["/bin/bash", "-ec"]
      args:
        - |
          id; grep -E '^Cap(Eff|Bnd)|^NoNewPrivs|^Seccomp:' /proc/self/status
          TEST_TMPDIR=$(mktemp -d)
          export TEST_TMPDIR HOME=$TEST_TMPDIR TMPDIR=$TEST_TMPDIR XDG_RUNTIME_DIR=$TEST_TMPDIR
          export RUNFILES_MANIFEST_FILE=/opt/test/manifest
          cd /sys/fs/cgroup
          mkdir executor
          echo 0 > executor/cgroup.procs
          cd "$TEST_TMPDIR"
          exec unshare -Urm --propagation private /opt/test/ociruntime_test \
            -test.v -test.count 5 -test.run '^(TestImageStoreExtractsWhiteouts|TestOfflineOCI)$'
      volumeMounts:
        - { name: scratch, mountPath: /tmp }
      resources:
        limits: { cpu: "2", memory: 2Gi }
  volumes:
    - name: scratch
      emptyDir: {}
```

## Run the experiment

The test target currently requires Linux x86-64. From the repository root,
build and package the test binary with its selected Bazel runfiles:

```bash
pkg=enterprise/server/remote_execution/containers/ociruntime
bazel build --remote_download_outputs=toplevel "//$pkg:ociruntime_test"
bin=bazel-bin/$pkg/ociruntime_test_/ociruntime_test
dir=$(mktemp -d)
cp -L "$bin" "$dir/ociruntime_test"
while read -r key path; do
  case "$key" in
    */file/crun|*/file/busybox|_repo_mapping)
      cp -L "$path" "$dir/${key##*/}"
      echo "$key /opt/test/${key##*/}" >> "$dir/manifest" ;;
  esac
done < "$bin.runfiles_manifest"
printf 'FROM debian:bookworm-slim\nCOPY . /opt/test/\n' > "$dir/Dockerfile"
docker build -t bb-oci-lab/test:offline "$dir"
```

Load the image on the node, create the pod and inspect its logs. Require
zero effective and bounding capabilities before `unshare`, `NoNewPrivs: 1`,
and passing (not skipped) whiteout, Run and CreateExec tests. They check
merged deletions, private PID and network namespaces, loopback, an
additional seccomp filter, the action PID limit, CPU and memory reporting
and workspace output. They check that Remove returns successfully, not
that cancellation leaves no resources behind. Negative controls:
`RuntimeDefault` denied `unshare` in the lab; a read-only cgroup mount
prevented creation of the executor leaf.

## Verify the executor separately

Use a private lab scheduler with no other executors. The offline flag
restricts one executor, not scheduler routing. Joining a shared pool can
send ordinary actions to this executor or lab actions to connected workers.

Build a separate **action image** from the static BusyBox in `$dir`
above. The Debian-based provider test image is not the action image.
Use a scratch image with the following Dockerfile and `$dir` as the build
context. Both files must be owned by 0:0. The executor uses `sleep` to
keep a reusable container alive.

```dockerfile
FROM scratch
COPY --chown=0:0 --chmod=0755 busybox /bin/busybox
COPY --chown=0:0 --chmod=0755 busybox /bin/sleep
ENV PATH=/bin
```

Make this image available from a lab registry the executor can pull
from. Set `SINGLE_OWNER_IMAGE` to its registry reference, for example
`registry.example.org/lab/offline:latest`. Use `/bin/busybox sh -ec` to
run the checks, invoking applets as `/bin/busybox cat`, etc.

For the **executor pod**, package the executor binary, bundled crun and
util-linux instead of the provider tests. Set `APP_TARGET` to the lab app,
supply the lab cache flags and replace the test script with the following.
**Do not** move the process into a leaf yourself: the executor sets up both
child cgroups at startup.

```bash
export HOME=/tmp XDG_RUNTIME_DIR=/tmp/xdg
mkdir -p -m 700 "$XDG_RUNTIME_DIR"
exec unshare -Urm --propagation private /usr/local/bin/executor \
  --config_file= --executor.enable_oci --executor.oci.offline --executor.child_cgroups_enabled \
  --executor.oci.runtime=/usr/local/bin/crun --executor.oci.runtime_root=/tmp/oci-run \
  --executor.app_target="$APP_TARGET" --executor.default_image="$SINGLE_OWNER_IMAGE"
```

Leave host integrations and default-image warmup disabled. To check the
scheduler, cache and cleanup paths that the provider tests do not cover:

1. Run a remote-only Bazel action with `--spawn_strategy=remote` and
   `--remote_accept_cached=false`, using execution properties
   `container-image=docker://$SINGLE_OWNER_IMAGE`, `workload-isolation-type=oci`
   and `network=off`. Copy a declared input to a declared output. Check
   that a remote action ran and the downloaded output matches. Changing
   `network` to `external` must fail before execution.
2. Run an action that waits for a 30-second child with the execution
   property `default-timeout=3s`. From the executor's namespaces, confirm
   a populated child under `/sys/fs/cgroup/buildbuddy.executor.tasks`,
   a crun status file under `/tmp/oci-run` and a rootfs mount in
   `/proc/self/mountinfo` while it runs.
3. Require a timeout, then verify that the action's cgroup, runtime state
   and mount disappear and the executor still accepts work. Repeat with
   `recycle-runner=true` using an image with sleep on PATH. Compare
   against the pre-action state so unrelated idle runners are not
   mistaken for leaks.
