# Local FerrisBuild

A local FerrisBuild server and a Linux worker in podman, to reproduce a
worker bug and check its fix before anything is deployed.

Labels and paths here are this module's: run them from its root. Inside
Cosmos the module is `bazel/rbe` and its labels take the `@ferrisbuild` prefix
(`bazel run @ferrisbuild//local:up` from the repository root); the scripts find
which of the two they run in (`local/workspace.sh`).

```bash
bazel run //local:up   # Ctrl-C stops both
```

`FERRIS_LOCAL_SERVER` picks how the server runs (`podman` by default on macOS,
`host` by default on Linux):

- **`podman` (`//local:up_podman`, default on macOS):** loads
  `//oci:server.arm64.image.load` (`ghcr.io/ferrisbuild/ferris-server:latest`)
  and runs the server container (`ferrisbuild-local-server`) with
  `$FERRIS_LOCAL_DIR/server` mounted at `/data`, publishing `9094` (gRPC) and
  `8088` (HTTP) on `localhost`. Because `//local:up` selects `//local:up_podman`
  on macOS, it never builds `//:ferris-server` for the Mac host. Set
  `FERRIS_LOCAL_SERVER_IMAGE` to run a preloaded image without invoking the
  loader. Ctrl-C stops both containers.
- **`host` (`//local:up_host`, default on Linux):** builds and runs
  `//:ferris-server` directly on the host, while the worker runs in podman.
  On Linux, run `//local:up_podman` to run the server in podman as well.

Both the Linux server image and the Linux worker cross-compile with the
hermetic LLVM toolchain of the root module.

Then build what failed from the workspace that failed, with every action on
that worker: `--remote_executor=grpc://localhost:9094` and an execution
platform for `linux/arm64`, a separate output base, and
`--noremote_accept_cached` so nothing comes from the cache:

```bash
bazel --output_base=$HOME/.cache/ferrisbuild-local/output_base \
  build --config=rbe-local --noremote_accept_cached --keep_going //your:target
```

- The server listens on `0.0.0.0:9094` (gRPC) and `:8088` (HTTP: `/readyz`,
  `/metrics`, UI), without authentication; its log and data live in
  `~/.cache/ferrisbuild-local` (`FERRIS_LOCAL_DIR`).
- The worker is the `linux/arm64` binary on `debian:bookworm-slim`, the base
  of the production image, with 16 slots (`FERRIS_LOCAL_SLOTS`) and
  `/workspace` on a podman volume recreated on every run: an empty blob cache,
  like a freshly scheduled worker. In `podman machine` that volume is XFS with
  reflink, like the instance-store NVMe of the worker nodes.
  `FERRIS_LOCAL_WORKER_IMAGE` swaps the base image and
  `FERRIS_LOCAL_WORKER_LABELS` its labels (`os=linux,arch=arm64`), as
  [`conformance/`](../conformance/README.md) does.
- Each action runs under the worker image's bwrap
  (`//third_party/bubblewrap`), as in production (`FERRIS_WORKER_SANDBOX=bwrap`);
  `FERRIS_LOCAL_SANDBOX=off` runs them directly.
- The worker gives actions network unless `FERRIS_LOCAL_NETWORK=off`, the
  `FERRIS_WORKER_NETWORK` of production; a `Network` exec property (`on`/`off`)
  overrides it per action.
- The container runs without a seccomp profile or SELinux label, as an EKS
  pod does. `FERRIS_LOCAL_CGROUPS` (`auto` by default, `off`, `required`)
  is the worker's `FERRIS_WORKER_CGROUPS`: each action in a cgroup of its own,
  all of them sharing the container's memory limit minus 1 GiB.
  `FERRIS_LOCAL_MEMORY` (e.g. `3g`) sets that limit, so an action that runs
  out of memory can be told from one that takes the whole worker down.
- `--output_base` keeps the build away from your usual one, and its local
  action cache: run `bazel clean` against it between two runs you want to
  compare, or Bazel skips the actions that already succeeded.
- `--config=rbe-local` names those flags in the workspace's `.bazelrc`. It
  has to send every action to the worker, the ones a regular remote config
  keeps local (`no-remote-exec`) included, or Linux tools run on the host.

To compare a fix, build `//:worker` for `//platforms:linux_arm64` with and
without it and run the same build against each.

## UI with hot reload

With `//local:up` running, the vite dev server serves `ui/src` live on
`http://localhost:5173` and proxies `/api` (and its websocket) to the local
server; `FERRIS_API_URL` points it elsewhere:

```bash
FERRIS_OIDC_ISSUER=http://localhost:8080/realms/ferris FERRIS_OIDC_CLIENT_ID=ferris-rbe-ui bazel run //ui:dev
```

`FERRIS_OIDC_ISSUER` and `FERRIS_OIDC_CLIENT_ID` fill the same env-config the server
injects in production; the client has to accept `http://localhost:5173/` as a
redirect and a post-logout redirect URI ([docs/oidc.md](../docs/oidc.md)).

## Multi-tenancy: `tenancy/e2e.sh`

Keycloak with two tenants, the server with tenancy and auth on, and a worker,
then Bazel builds as each user; it checks what each tenant may read and
exits 1 on any failure. See [docs/tenancy.md](../docs/tenancy.md#checking-it).

## Remote downloader for public tenants: `downloader/e2e.sh`

A fake GitHub OIDC issuer, the server in podman with the public pull-through
cache on, and Bazel builds as a public tenant with
`--experimental_remote_downloader` and its local fallback, the flags
`github/setup` writes. It fetches from the real upstreams (Maven Central, npm,
GitHub releases, archives and raw files), so it needs network, and exits 1 on
any failure. It checks that:

- an asset with a `sha256` is fetched by the server, lands in the tenant's
  public CAS and is served from the cache the second time;
- an asset without a `sha256`, or from a host off
  `FERRIS_PUBLIC_PROXY_ALLOWED_HOSTS`, is refused and Bazel downloads it
  itself;
- a tenant whose `allow_remote_downloader` is turned off while the server
  runs gets `PERMISSION_DENIED` and Bazel downloads the asset itself;
- nothing is written to the private CAS or the private proxy cache.

Every build also sends Bazel's own downloads (its registry and the archives
of its built-in modules) through the downloader, so the fetch counters move
by more than one per build.

## Ephemeral runners

`local/ephemeral/run.sh` builds a golden volume with a warm Bazel server and
its CRIU dump, then restores it in fresh containers over a dm-thin snapshot, a
copy and two overlays, and over three snapshots at once. It needs root podman
and a kernel with dm-thin (`podman machine` has both) and takes about five
minutes. Results and the design they
support: [ephemeral-runners.md](../docs/ephemeral-runners.md).
`local/ephemeral/watchfs_run.sh` dumps a server with and without `--watchfs`
and restores each in fresh containers that change files after the restore and,
over a fresh dump, before it: CRIU brings the inotify watches back (4,044 for
4,000 packages), a change after the restore is seen either way, and one made
while the server was dumped is seen only without `--watchfs`, which is why
`job-warm` resumes the server before the checkout. `IOPS=<n>` throttles the
disk like a gp3 volume and `PKGS=<n>` sizes the workspace.
`local/ephemeral/pids_run.sh <snapshot>` (a Linux arm64 `snapshot` binary,
`bazel build //:ferris-runner --remote_download_toplevel`) runs
`pids_e2e.sh` in that image: a server restored by `criu` alone, with the PID
floor written only afterwards, starts threads at low TIDs and its dump fails
with `Unable to create a thread: -17` in a namespace with a process on one of
them; `ferris-runner resume` writes the floor first and the dump restores anywhere.

## Native GitHub CI: `github-ci/e2e.sh`

Runs `//oci:server.arm64.image` and real `//oci:ci-runner.arm64.image` containers
in podman against local mock GitHub and Kubernetes APIs (`mock_services.py`),
exercising:

- non-Linux platform rejection (`FerrisBuild / config = error`);
- `fork_policy: trusted_only` holding external PRs behind the 1-click Check Run
  `"FerrisBuild / approval"` (`"Approve and run"`), denying non-`write+` clicks
  without touching `actions`, approving on `write+` with `pull_requests = []`
  resolved via `external_id`, and ignoring duplicate clicks idempotently;
- acyclic `needs` DAG execution inside `//oci:ci-runner` (`uid=1001`, zero token
  in `.bazelrc`, `FETCH_HEAD == FERRIS_COMMIT_SHA`);
- alternative `ferris:run` label approval (`triage+`) with immediate label
  deletion, failing step pod log capture using Kubernetes `tailLines`, redaction
  via `GET /api/ci-jobs` and `/log` (`text/plain` + `X-Content-Type-Options: nosniff`);
- `/ferris rerun` rejection on unapproved PRs and `attempt + 1` on approved PRs;
- Prometheus `rbe_github_ci_*` metrics exposure.
