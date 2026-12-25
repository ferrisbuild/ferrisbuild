# Local FerrisBuild (`ferris start`)

Run a single-user native FerrisBuild server on macOS (`arm64`) or Linux without
containers, Kubernetes, S3, or cloud accounts. Local mode gives you a loopback
remote cache, Build Event Service (BES), and the embedded web UI (builds,
timeline, critical path, action graph, and dependency graph) while actions
continue to run locally on your machine (`exec_enabled = false`).

If you also need a local Linux remote-execution worker in Podman, see
[`local/README.md`](../local/README.md).

## Quickstart

Build the unified `ferris` binary from this module:

```bash
bazel build -c opt //:ferris
```

Start the local server (detaches in the background and waits until `/readyz`
returns `200 OK`):

```bash
ferris start
```

Write the Bazel configs to `~/.bazelrc` (idempotent, delimited by markers;
never alters plain `bazel build` invocations without `--config`):

```bash
ferris env --write
```

Or write them to a separate rc file without touching `~/.bazelrc`:

```bash
ferris env --write /tmp/ferris.bazelrc
bazel --bazelrc=/tmp/ferris.bazelrc build --config=ferris //...
```

Run builds with the local cache and BES, then open the web UI:

```bash
bazel build --config=ferris //...
ferris ui
```

Inspect status, stop the server, or wipe local cache and BES state:

```bash
ferris status
ferris status --json
ferris stop
ferris stop --purge
```

`ferris stop --purge` deletes only the local state directory
(`~/.ferris/local/` or `--dir`) and never touches cloud credentials in
`~/.ferris/token.json` or `~/.ferris/config.json`.

## `--config=ferris` vs `--config=ferris-bes`

`ferris env` defines two named configs so cache-sensitive workflows stay clean:

| Config | Flags | When to use |
| --- | --- | --- |
| `--config=ferris` | `--remote_cache`, `--bes_backend`, `--bes_results_url`, profile label/output flags | Normal development: local remote cache hits/misses plus full BES, Timeline, Critical Path, and Action Graph in the UI. |
| `--config=ferris-bes` | `--bes_backend`, `--bes_results_url`, profile label/output flags (no `--remote_cache`) | Cache-comparison or cache-isolation runs (for example testing `--disk_cache=...` or verifying an action without remote cache interference). |

Because Bazel only uploads `command.profile.gz` over ByteStream when
`--remote_cache` is configured, `--config=ferris-bes` records build status,
targets, action counts, runners, and errors in `/builds` without populating the
Timeline or Action Graph tabs; use `--config=ferris` when you want the full
profile in the UI.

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

| Flag / Env | Default | Meaning |
| --- | --- | --- |
| `--port` | `9094` | Loopback gRPC port (`127.0.0.1:<port>`) for CAS, AC, ByteStream, and BES |
| `--http-port` | `8088` | Loopback HTTP port (`127.0.0.1:<http_port>`) for the web UI and API |
| `--cache-gb` | `4` | Disk cap in GiB for CAS (AC is capped at `1 GiB`, BES at `512 MiB`) |
| `--dir` / `FERRIS_LOCAL_DIR` | `~/.ferris/local` | State directory (`server.lock`, `server.pid`, `state.json`, `server.log`, `data/{cas,ac,bes,graphs}`) |
| `--foreground` | `false` | Keep the server in the foreground instead of detaching |
| `--config` (on `env`) | `ferris` | Base config name (`build:<config>` and `build:<config>-bes`) |

## Isolation and privacy

- Binds strictly to `127.0.0.1` and rejects non-loopback addresses.
- Disk-only storage with bounded caps; no S3, no Kubernetes leader election, no
  remote workers (`exec_enabled = false`), and no telemetry.
- Ignores cloud and cluster environment variables (`FERRIS_OIDC_*`,
  `RBE_KEYCLOAK_*`, `FERRIS_PUBLIC_BES_HOSTS`, `FERRIS_CAS_S3_*`,
  `FERRIS_LEADER_LEASE`) and always serves an empty `env-config` (`{}`) to the
  web UI.
- Cloud subcommands (`ferris login`, `ferris token`, `ferris connect`,
  `ferris mcp`, `ferris report`, `ferris credential-helper`, `ferris graph`)
  remain explicit and unchanged.
