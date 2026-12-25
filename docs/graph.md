# Dependency Graph Viewer

FerrisBuild includes an integrated Bazel dependency graph viewer at `/graph`.
It lets developers explore target dependencies and Bzlmod module graphs one
layer at a time and rank target and source-file hotspots by transitive
dependents and 6-month commit churn, without adding any database or storing
Git credentials on the server.

## Architecture

Extraction happens where a warm Bazel checkout already exists (a developer
machine or a CI job) via `ferris-cli graph publish`. The server stores and
serves compact snapshots:

1. **Client extraction (`ferris-cli graph publish`):**
   - Runs `bazel query '//...:*' --output=streamed_jsonproto --keep_going` in
     parallel with `git log --relative --since="6 months ago" --no-merges --no-renames --name-only`,
     followed by `bazel mod graph --output=json`. `--bazelrc` adds a startup rc to
     both commands, and a final `--bes_backend=` prevents extraction from emitting BES invocations.
     `--relative` makes file paths cross correctly with labels in nested workspaces.
   - Streams the query output line by line (retaining `RULE`, `SOURCE_FILE`,
     `GENERATED_FILE` linked to its generating rule, and `@external` leaves),
     interns labels and rule kinds into a compact `GraphSnapshot` v1 payload,
     compresses it with `zstd`, and uploads it to `PUT /api/graphs/{workspace}`
     with `X-Graph-Sha256`.
   - Commit hashes and commit messages never leave the checkout; only per-node
     distinct commit counts are uploaded.
2. **Server storage (`GraphStore` in `ferris-server`):**
   - Validates compressed size (`<= 16 MiB`), decompressed size (`<= 128 MiB`),
     node count (`<= 500,000`), and edge count (`<= 5,000,000`).
   - Builds a compact CSR index (forward + reverse adjacency + parallel
     transitive-dependent counts + Bzlmod module index) off the async runtime
     using a bounded concurrency semaphore (`2` concurrent builds).
   - Writes through to S3 (`<prefix>graphs/<tenant_dir>/<workspace>/{latest.snap.zst,meta.json}`)
     before returning `200 OK` when `FERRIS_CAS_S3_BUCKET` is configured, writes
     atomically (`tmp` + `rename`) to local disk (`<cache_dir>/graphs/`), and
     keeps resident indexes inside a memory-bounded LRU cache.
   - On leader failover or LRU eviction, the promoted leader syncs catalog
     `meta.json` entries from S3 without blocking `/readyz`. The first read
     triggers a deduplicated background reload (returning `503 Service Unavailable`
     with `state: "loading"` and `Retry-After` until ready).
3. **Web UI (`/graph`):**
   - Renders one open layer at a time (`<= 51` DOM nodes per page, paginated
     with an in-canvas **Show N more** card), supports `Targets`, `Modules`,
     and `Hotspots` (`Hotspots · Targets` and `Hotspots · Files`), and links
     bidirectionally with `/targets/:label`.

## Local usage

Authenticate once with `ferris-cli login` (or export `FERRIS_TOKEN`) and
publish from any Bazel workspace checkout (against a local `ferris start`
server over `http://127.0.0.1:8088`, no login is required):

```bash
ferris-cli graph publish --api-url https://rbe.example.com
```

By default, the workspace name is detected from `module(name = "...")` in
`MODULE.bazel`, falling back to the directory name normalized to
`[a-z0-9][a-z0-9._-]{0,62}`.

Check the status of a published workspace:

```bash
ferris-cli graph status --api-url https://rbe.example.com --workspace my-repo
```

Dry-run extraction without uploading:

```bash
ferris-cli graph publish --dry-run
```

### CLI flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `--workspace <name>` | auto from `MODULE.bazel` or dir | Workspace slug (`[a-z0-9][a-z0-9._-]{0,62}`) |
| `--dir <path>` | `.` | Path to the Bazel checkout |
| `--bazel <bin>` | `bazelisk` in `PATH`, else `bazel` | Bazel executable to invoke |
| `--bazelrc <path>` | none | Extra startup rc for `bazel query` and `bazel mod graph`; BES is always disabled with a final `--bes_backend=` |
| `--api-url <url>` | `FERRIS_API_URL`, `FERRIS_MCP_URL`, or `~/.ferris/config.json` | FerrisBuild HTTP base URL |
| `--tenant <name>` | caller default | Explicit tenant namespace for multi-tenant callers |
| `--since <spec>` | `6 months ago` | `git log --since` window for commit churn |
| `--no-git` | `false` | Skip `git log` extraction |
| `--no-modules` | `false` | Skip `bazel mod graph` extraction |
| `--dry-run` | `false` | Extract, compress, and print metrics without uploading |
| `--github-oidc` | `false` | Authenticate with a GitHub Actions OIDC JWT (default branch of `public_bes: true` repos) |
| `--audience <url>` | `FERRIS_GITHUB_AUDIENCE` or `--api-url` origin | OIDC audience claim when `--github-oidc` is enabled |

## CI integration

Publish automatically after merges to the default branch using a non-interactive
client token (`FERRIS_TOKEN`, or a custom env variable named by
`FERRIS_TOKEN_ENV`).

### GitLab CI example

```yaml
publish-dependency-graph:
  stage: post-merge
  rules:
    - if: $CI_COMMIT_BRANCH == $CI_DEFAULT_BRANCH
  variables:
    FERRIS_API_URL: "https://rbe.example.com"
  script:
    - ferris-cli graph publish --workspace my-repo
```

### GitHub Actions example (OIDC, zero stored secrets)

For repositories configured with `"public_bes": true` in
`FERRIS_GITHUB_OIDC_CONFIG`, default-branch workflows may publish their own
tenant's snapshot directly with `--github-oidc`:

```yaml
name: Publish dependency graph
on:
  push:
    branches: [main]

permissions:
  contents: read
  id-token: write

jobs:
  publish-graph:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
        with:
          fetch-depth: 0
      - name: Publish graph snapshot
        run: ferris-cli graph publish --api-url https://app.ferris.build --github-oidc
```

For managed setup in a dedicated job of the same authorized workflow, use `github/setup` with `graph: true`, `bes: false`, `workspace`, and `dir`. It exposes `outputs.ferris-cli`, validates the workspace slug, writes `GRAPH_WORKSPACE` when BES is enabled, and publishes only on `push`/`workflow_dispatch` directly on `github.event.repository.default_branch`. Secondary branches, PRs, and tags do not invoke extraction. `fetch-depth: 0` is required for complete churn history.

For private or self-hosted instances using static tokens, export `FERRIS_TOKEN`
(or `FERRIS_TOKEN_ENV`) instead of passing `--github-oidc`.

Shallow clones (`fetch-depth: 1`) work, but 6-month commit churn will reflect
only the fetched history and `SnapshotMeta.warning` explicitly reports that
limitation instead of presenting the history as complete.

## REST API

All endpoints live under `/api/graphs` on the server HTTP listener:

| Endpoint | Purpose |
| --- | --- |
| `GET /api/graphs` | List workspaces visible to the caller (optional `?tenant=`) |
| `PUT /api/graphs/{workspace}` | Upload `zstd` `GraphSnapshot` v1 (`<= 16 MiB`, optional `X-Graph-Sha256`, `?tenant=`) |
| `DELETE /api/graphs/{workspace}` | Remove a stored workspace from RAM, disk, and S3 |
| `GET /api/graphs/{workspace}/status` | Return `{ state: "ready" \| "loading" \| "error" \| "empty", meta, error }` |
| `GET /api/graphs/{workspace}/roots` | Paginated entry points (`?graph=targets\|modules&deliverables=true\|false&tests=true\|false&q=&offset=&limit=`) |
| `GET /api/graphs/{workspace}/children` | Paginated direct outgoing dependencies (`?label=&graph=&external=&offset=&limit=`) |
| `GET /api/graphs/{workspace}/parents` | Paginated direct incoming dependents (`?label=&graph=&external=&offset=&limit=`) |
| `GET /api/graphs/{workspace}/hotspots` | Paginated hotspot rankings (`?of=targets\|files&sort=dependents\|changes&external=&q=&offset=&limit=`) |

## Tenancy and authorization

- **Reads (`GET`):** enforce `caller.sees(&tenant)` and return `404 Not Found`
  for workspaces belonging to another tenant or unknown labels. Multi-tenant
  callers and operators may pass `?tenant=<name>` (or `?tenant=_shared` to
  target the shared namespace explicitly without colliding with a tenant
  literally named `shared`).
  - When public BES tenants (`public_bes: true`) are configured, anonymous
    `GET`/`HEAD` requests to `/api/graphs` and
    `/api/graphs/{workspace}/{status,roots,children,parents,hotspots}` receive
    a read-only `Principal` scoped strictly to those tenants; shared and
    non-public tenants remain invisible (`404` / empty list), URL credentials
    in snapshot warnings or errors are redacted, and internal storage error
    messages are withheld from read-only callers.
- **Writes (`PUT` / `DELETE`):**
  - `Role::Worker` credentials are rejected with `401 Unauthorized`.
  - Read-only tokens (`FERRIS_AUTH_READONLY_TOKENS`) are rejected with
    `403 Forbidden`.
  - Static client tokens (`Role::Client`) and OIDC developers
    (`Role::Developer`) resolve their target tenant via `Membership::resolve`.
  - GitHub Actions OIDC JWTs are accepted **only** for
    `PUT /api/graphs/{workspace}` when the token was minted for a `push` or
    `workflow_dispatch` event directly on the configured `default_branch` of a
    repository with `public_bes: true`; the target tenant is locked to that
    repository's tenant. Pull-request JWTs (even when `pr_role: "client"` is
    configured), release-tag pushes (`refs/tags/*` even when
    `allow_release_tags: true`), `public_bes: false` repositories, `DELETE`,
    and all other HTTP routes return `403 Forbidden`.
  - When `FERRIS_AUTH_ENABLED=false`, reads and writes operate in the shared
    namespace.

## Configuration and observability

| Env var | Helm value | Default | Meaning |
| --- | --- | --- | --- |
| `FERRIS_GRAPH_MAX_MEMORY_MB` | `graph.maxMemoryMb` | `256` | Soft RAM cap (MiB) for cached CSR indexes across all tenants |
| `FERRIS_GRAPH_MAX_WORKSPACES_PER_TENANT` | `graph.maxWorkspacesPerTenant` | `32` | Maximum stored workspaces per tenant |

Prometheus metrics exported on `/metrics`:

- `rbe_graph_workspaces`: number of workspaces tracked in the server catalog.
- `rbe_graph_memory_bytes`: total heap memory held by resident CSR indexes.
- `rbe_graph_publishes_total{outcome="ok"|"error"}`: cumulative snapshot publish
  outcomes.

## Limits and graceful degradation

- **Payload limits:** `<= 16 MiB` compressed upload (`413 Payload Too Large`),
  `<= 128 MiB` decompressed JSON (`400 Bad Request`), `<= 500,000` nodes,
  `<= 5,000,000` directed edges, pagination `limit` clamped to `1..=1000`.
- **Partial query (`bazel query` exit code 3):** keeps valid parsed targets and
  records a warning shown as an **Incomplete graph** badge in `/graph`.
- **Missing Git history:** sets `git_available: false`, shows a notice in the
  UI, and disables sorting by 6-month commits while keeping transitive
  dependents active.
- **Missing Bzlmod:** records `modules_error` and still publishes the target
  graph cleanly.
- **Point-in-time snapshots:** the UI **Reload** button fetches the latest
  snapshot published to the server; updating the snapshot itself requires
  running `ferris-cli graph publish` from a checkout or CI job.
