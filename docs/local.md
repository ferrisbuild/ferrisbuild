# Local FerrisBuild (`ferris start`)

Run a single-user native FerrisBuild server on macOS (`arm64`) or Linux without
containers, Kubernetes, S3, or cloud accounts. By default, local mode gives you
a loopback remote cache, Build Event Service (BES), and the embedded web UI
(builds, timeline, critical path, action graph, and dependency graph) while
actions continue to run locally on your machine (`exec_enabled = false`).

Pass `--worker` (or set `FERRIS_LOCAL_WORKER=true`) to also start an embedded
native execution worker—sandboxed with Seatbelt (`/usr/bin/sandbox-exec`) on
macOS and rootless `bubblewrap` (`bwrap`) on Linux—so you can run real remote
execution locally (`--config=ferris-rbe`) and inspect `/workers`, the execution
queue, timeline execution phases, and cache hits in the local UI.

If you need to run Linux actions on macOS inside a Podman container instead of
native host actions, see [`local/README.md`](../local/README.md).

## Quickstart

Build the unified `ferris` binary from this module (or install a release
archive):

```bash
bazel build -c opt //:ferris
```

Start the local server (detaches in the background and waits until `/readyz`
returns `200 OK`):

```bash
# Cache + BES + UI only (default, exec_enabled = false):
ferris start

# Cache + BES + UI + embedded native execution worker (exec_enabled = true):
ferris start --worker
```

Write the Bazel configs to `~/.bazelrc` (idempotent, delimited by markers;
never alters plain `bazel build` invocations without `--config`):

```bash
ferris env --write
```

Or write them to a separate rc file without touching `~/.bazelrc`:

```bash
ferris env --write /tmp/ferris.bazelrc
bazel --bazelrc=/tmp/ferris.bazelrc build --config=ferris-rbe //...
```

Run builds with the local cache and BES, or with local remote execution, then
open the web UI:

```bash
bazel build --config=ferris //...       # remote cache + BES
bazel build --config=ferris-rbe //...   # remote execution + cache + BES (requires --worker)
ferris ui
```

Inspect status (including worker readiness, slots, and diagnostics), stop the
server, or wipe local cache, worker, and BES state:

```bash
ferris status
ferris status --json
ferris stop
ferris stop --purge
```

`ferris stop --purge` deletes only the local state directory
(`~/.ferris/local/` or `--dir`, including `worker/`) and never touches cloud
credentials in `~/.ferris/token.json` or `~/.ferris/config.json`.

## `--config=ferris`, `--config=ferris-bes`, and `--config=ferris-rbe`

`ferris env` defines three named configs so cache-sensitive and remote-execution
workflows stay separate:

| Config | Flags | When to use |
| --- | --- | --- |
| `--config=ferris` | `--remote_cache`, `--bes_backend`, `--bes_results_url`, profile label/output flags | Normal development: local remote cache hits/misses plus full BES, Timeline, Critical Path, and Action Graph in the UI. |
| `--config=ferris-bes` | `--bes_backend`, `--bes_results_url`, profile label/output flags (no `--remote_cache`) | Cache-comparison or cache-isolation runs (for example testing `--disk_cache=...` or verifying an action without remote cache interference). |
| `--config=ferris-rbe` | `--remote_executor`, `--remote_cache`, `--bes_backend`, `--bes_results_url`, `--noremote_local_fallback`, profile label/output flags | Local remote execution through the embedded `--worker` (never silently falls back to local execution when the worker is unavailable). |

Because Bazel only uploads `command.profile.gz` over ByteStream when
`--remote_cache` is configured, `--config=ferris-bes` records build status,
targets, action counts, runners, and errors in `/builds` without populating the
Timeline or Action Graph tabs; use `--config=ferris` or `--config=ferris-rbe`
when you want the full profile in the UI.

With `--config=ferris-rbe`, Bazel's built-in host platform
(`@@platforms//host:host`) has empty `exec_properties` and matches the embedded
local worker automatically—no custom `platform()` declaration or
`--extra_execution_platforms` flag is required. On macOS, the worker advertises
`os=macos`, `os=darwin`, `arch=arm64`, and `cgroups=off`; on Linux it advertises
`os=linux`, `arch=<arch>`, and `cgroups=off`.

## Native worker sandboxing (`--worker`)

The embedded worker executes actions natively on the host without containers or
virtual machines:

- **macOS (`arm64`):** Isolates every action with `/usr/bin/sandbox-exec`
  (Seatbelt), the same kernel sandbox used by Bazel's `darwin-sandbox`. Writes
  are restricted to the action's execution directory, its temporary directory,
  and standard null devices; network access is denied unless permitted by
  `FERRIS_LOCAL_WORKER_NETWORK`. Generated `.sb` profiles are removed
  unconditionally when each action finishes, times out, or is cancelled.
- **Linux (rootless `bwrap`):** Isolates every action with `bubblewrap`
  (`bwrap`) using unprivileged user, mount, IPC, UTS, and best-effort cgroup
  namespaces—without requiring root, `setuid`/`setgid`, `systemd-run`, or
  cgroups (`cgroups=off`). The worker resolves `bwrap` from
  `FERRIS_LOCAL_WORKER_BWRAP` or `PATH`.
- **Ubuntu 23.10+ AppArmor and graceful degradation:** Ubuntu 23.10 and newer
  (including Ubuntu 24.04) restrict unprivileged user namespaces via AppArmor by
  default (`kernel.apparmor_restrict_unprivileged_userns=1`), which prevents
  rootless `bwrap` from creating sandboxes. Before advertising remote execution,
  `ferris start --worker` probes the sandbox. If `bwrap` is missing or blocked
  by AppArmor, `ferris start` prints an actionable diagnostic, records it in
  `ferris status --json` (`worker_requested: true`, `worker_enabled: false`,
  `worker_note`), and keeps the local cache, BES, and UI running
  (`exec_enabled = false`). To enable the Linux worker on Ubuntu 23.10+, install
  `bubblewrap` (`sudo apt install bubblewrap`) and either configure an AppArmor
  profile for `bwrap` or allow unprivileged user namespaces
  (`sudo sysctl -w kernel.apparmor_restrict_unprivileged_userns=0`).
- **Scope limits:** Local `--worker` runs host-native actions only (no Linux
  actions on macOS, no VM/micro-VM, no per-action cgroup CPU/memory limits, and
  no Windows support).

Calling `ferris start` while a daemon is already running in the same `--dir` is
idempotent when no conflicting options are passed, and fails with an explicit
error if you request different ports, cache size, or worker settings (`--worker`,
`--worker-slots`, `FERRIS_LOCAL_WORKER_*`)—run `ferris stop` first to restart
with the new settings.

## Dependency Graph (`/graph`)

Local mode includes the dependency graph viewer at `http://127.0.0.1:8088/graph`.
Publish any Bazel workspace without logging into a cloud server:

```bash
ferris graph publish --api-url http://127.0.0.1:8088
ferris graph status --api-url http://127.0.0.1:8088
```

When `--api-url` targets plaintext loopback HTTP (`127.0.0.1`, `localhost`, or
`[::1]`) and neither `FERRIS_TOKEN` nor `--github-oidc` is set, `ferris graph`
sends unauthenticated requests instead of requiring an OIDC login session.

## Options and state layout

Configuration follows twelve-factor precedence: **CLI flag > `FERRIS_LOCAL_*` >
default**.

| Flag | Env var | Default | Meaning |
| --- | --- | --- | --- |
| `--port` | `FERRIS_LOCAL_PORT` | `9094` | Loopback gRPC port (`127.0.0.1:<port>`) for CAS, AC, ByteStream, Execution, and BES |
| `--http-port` | `FERRIS_LOCAL_HTTP_PORT` | `8088` | Loopback HTTP port (`127.0.0.1:<http_port>`) for the web UI and API |
| `--cache-gb` | `FERRIS_LOCAL_CACHE_GB` | `4` | Disk cap in GiB for CAS (AC is capped at `1 GiB`, BES at `512 MiB`) |
| `--dir` | `FERRIS_LOCAL_DIR` | `~/.ferris/local` | State directory (`server.lock`, `server.pid`, `state.json`, `server.log`, `data/{cas,ac,bes,graphs}`, `worker/`) |
| `--worker` | `FERRIS_LOCAL_WORKER` | `false` | Enable the embedded native execution worker (`true`/`false`, `1`/`0`) |
| `--worker-slots` | `FERRIS_LOCAL_WORKER_SLOTS` | `min(cpus, 4)` | Concurrent action slots for the embedded worker |
| — | `FERRIS_LOCAL_WORKER_CACHE_GB` | `2` | Local blob cache cap in GiB under `<dir>/worker/` |
| — | `FERRIS_LOCAL_WORKER_NETWORK` | `off` | Per-action network policy (`off`, `on`, or `never`) |
| — | `FERRIS_LOCAL_WORKER_BWRAP` | unset (`PATH`) | Explicit path to the `bwrap` binary on Linux |
| `--foreground` | — | `false` | Keep the server in the foreground instead of detaching |
| `--config` (on `env`) | — | `ferris` | Base config name (`build:<config>`, `build:<config>-bes`, and `build:<config>-rbe`) |

## Isolation and privacy

- Binds strictly to `127.0.0.1` and rejects non-loopback addresses.
- Disk-only storage with bounded caps; no S3, no Kubernetes leader election, no
  remote workers unless `--worker` is explicitly enabled, and no telemetry.
- Ignores cloud, cluster, and standalone worker environment variables
  (`FERRIS_OIDC_*`, `RBE_KEYCLOAK_*`, `FERRIS_PUBLIC_BES_HOSTS`,
  `FERRIS_CAS_S3_*`, `FERRIS_AUTH_*`, `FERRIS_GRPC_AUTH_*`,
  `FERRIS_LEADER_LEASE`, `FERRIS_CAS_ENDPOINT`, `FERRIS_SERVER_ENDPOINT`,
  `FERRIS_WORKER_*`, `FERRIS_KEEP_EXECROOT`,
  `FERRIS_DEFAULT_ACTION_TIMEOUT_SECS`, `FERRIS_EXTRA_PLATFORM_PROPERTIES`,
  `FERRIS_MAX_GRPC_MSG_SIZE`) and always serves an empty `env-config` (`{}`) to
  the web UI.
- On `SIGTERM` or `SIGINT`, cancels and drains the embedded worker before
  shutting down the gRPC/HTTP server so no child action processes or Seatbelt
  profile files are left behind.
- Cloud subcommands (`ferris login`, `ferris token`, `ferris connect`,
  `ferris mcp`, `ferris report`, `ferris credential-helper`, `ferris graph`)
  remain explicit and unchanged.
