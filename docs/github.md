# GitHub Actions

FerrisBuild ships two composite GitHub Actions:

- `github/setup`: configures opt-in Bazel Build Event Service (BES), remote cache, and remote execution on GitHub-hosted runners using short-lived GitHub Actions OIDC tokens with zero stored secrets.
- `github/prepare`: checks out a repository onto a warm ARC runner (restoring a CRIU warm Bazel server generation).

## Public repositories with `github/setup` (OIDC, zero secrets)

Add a `try-import` line to the repository's `.bazelrc`:

```text
try-import %workspace%/.bazelrc.ferris
```

Each repository chooses which FerrisBuild features to enable through four boolean inputs (`"true"` or `"false"`):

- `bes` (default `"true"`): writes `--bes_backend`, `--bes_instance_name`, `--bes_results_url`, `--bes_upload_mode=nowait_for_upload_complete`, and `--build_metadata` (using `github.event.pull_request.head.sha` as `COMMIT_SHA` on `pull_request` events), appends the filtered link to `$GITHUB_STEP_SUMMARY` (when `write-summary: true`), and sets `outputs.builds-url`.
- `remote-cache` (default `"false"`): writes `--remote_cache`, `--remote_instance_name`, `--remote_download_minimal` (overridable via `remote-download-outputs: minimal|toplevel|all`), `--remote_cache_compression`, and `--jobs=64` (overridable via `jobs`, or `""` to keep Bazel's default). On 4-vCPU GitHub-hosted runners these defaults avoid serializing hundreds of uncompressed cache checks and intermediate downloads over 4 lanes while keeping local CPU-bound execution capped at host CPUs.
- `remote-execution` (default `"false"`): writes `--remote_executor`; requires `remote-cache: true` (setting `remote-execution: true` without `remote-cache: true` fails with `::error::`).
- `remote-downloader` (default `"false"`): writes `--experimental_remote_downloader` and `--experimental_remote_downloader_local_fallback`, so Bazel asks FerrisBuild for external downloads first and falls back to a direct HTTP download when the server declines one; requires `remote-cache: true` and a tenant whose policy allows the downloader.

`--credential_helper` and `--credential_helper_cache_duration` are written whenever at least one of `bes`, `remote-cache`, or `remote-execution` is `"true"`. Setting those three to `"false"` writes an empty `.bazelrc.ferris` with `outputs.enabled=false` without requesting an OIDC token or downloading `ferris-cli`.

### Example: BES only (default)

```yaml
name: Bazel (FerrisBuild BES)

on:
  push:
    branches: [main]
  pull_request:
  workflow_dispatch:

permissions:
  contents: read
  id-token: write

jobs:
  test:
    runs-on: ubuntu-24.04-arm
    steps:
      - uses: actions/checkout@v4
      - uses: ferrisbuild/ferrisbuild/github/setup@<version>
        with:
          tenant: gh-example-repo
          version: <release-tag>
          sha256: <archive-sha256>
      - run: bazel test //...
```

By default `grpc-endpoint` is `grpcs://app.ferris.build`, `bes-url` defaults to `https://app.ferris.build`, and the OIDC audience defaults to `https://app.ferris.build`. Self-hosted deployments can override `grpc-endpoint`, `bes-url`, and `audience`.

### Example: Remote cache + BES

```yaml
      - uses: ferrisbuild/ferrisbuild/github/setup@<version>
        with:
          tenant: gh-example-repo
          version: <release-tag>
          sha256: <archive-sha256>
          remote-cache: true
```

### Example: Remote cache + remote downloader

```yaml
      - uses: ferrisbuild/ferrisbuild/github/setup@<version>
        with:
          tenant: gh-example-repo
          version: <release-tag>
          sha256: <archive-sha256>
          remote-cache: true
          remote-downloader: true
```

FerrisBuild only serves downloads that carry a `sha256` integrity and come from an allowed public host over `https://`; anything else is downloaded directly by Bazel through the local fallback. Bazel skips the remote downloader for artifacts already present in its repository cache, so the server sees fewer requests on runners that restore that cache.

### Example: Remote cache + remote execution + BES

```yaml
      - uses: ferrisbuild/ferrisbuild/github/setup@<version>
        with:
          tenant: gh-example-repo
          version: <release-tag>
          sha256: <archive-sha256>
          bes: true
          remote-cache: true
          remote-execution: true
```

### How authentication works

Release archives are named `ferrisbuild-<version>-<os>-<arch>.tar.gz`. For older releases, `github/setup` falls back to the legacy `ferrisrbe-` name when `SHA256SUMS` has no FerrisBuild entry or, with an explicit `inputs.sha256`, only when the FerrisBuild download returns HTTP 404. Other HTTP errors do not trigger the fallback.

1. `github/setup` verifies the downloaded `ferris-cli` archive against `inputs.sha256` (or the release's `SHA256SUMS`) and installs a small credential-helper wrapper in `$RUNNER_TEMP/ferris-bin/`.
2. Bazel invokes the wrapper (`ferris-cli credential-helper get --github-oidc --audience <aud>`), which requests a short-lived RS256 JWT from `ACTIONS_ID_TOKEN_REQUEST_URL` using `ACTIONS_ID_TOKEN_REQUEST_TOKEN`, caches it in `$RUNNER_TEMP` with mode `0600`, renews it proactively 60 seconds before `exp`, and returns a Bazel 8/9 credential helper JSON payload with an RFC 3339 `expires` field.
3. `ferris-server` verifies the JWT signature against GitHub's JWKS, checks `iss`, `aud`, `nbf`, `exp`, numeric `repository_id` and `repository_owner_id`, `event_name`, `ref`, and `job_workflow_ref`, and scopes the caller strictly to its tenant's Action Cache and CAS namespaces.
4. When `bes` is `"true"`, every Bazel invocation prints its direct `--bes_results_url` link in the job logs, `outputs.builds-url` is populated, and `github/setup` appends a filtered link (`<bes-url>/builds?tenant=<tenant>&commit=<sha>`) to `$GITHUB_STEP_SUMMARY` so jobs that invoke `bazel` multiple times surface all of their builds in one place. When `bes` is `"false"`, no BES flags, `builds-url`, or Job Summary entries are emitted.

### Trust levels and fork pull requests

- **`push` / `workflow_dispatch` on the default branch (`Role::Client`):** reads and writes the tenant's Action Cache, reads and writes the tenant's isolated CAS, executes on the isolated public worker pool, and publishes BES.
- **Same-repository `pull_request` (`Role::Developer` by default):** reads the tenant's Action Cache, uses remote execution and BES, and cannot call `UpdateActionResult` (so unreviewed PRs cannot poison the default branch's Action Cache).
- **Fork `pull_request`:** GitHub Actions does not expose `ACTIONS_ID_TOKEN_REQUEST_URL` to fork pull requests. `github/setup` detects this, writes an empty `.bazelrc.ferris`, sets `outputs.enabled=false`, and exits `0` so the job runs cleanly on the GitHub-hosted runner without failing or touching secrets.

### Security rules

- **Never use `pull_request_target`:** both `github/setup` and `ferris-server` reject `pull_request_target` unconditionally (`PERMISSION_DENIED`). Untrusted fork code must never receive an OIDC token minted for the base repository.
- **Never run warm or self-hosted ARC runners on `pull_request` or `pull_request_target` of a public repository:** keep warm runners (`github/prepare` below) strictly in a separate workflow triggered only by `on: push: branches: [main]` (and optionally `workflow_dispatch`), isolated from untrusted PR code.
- **Action stdout/stderr in public BES:** when a tenant's BES view is published read-only, build logs and action stdout/stderr are public just like GitHub Actions logs. Never print secrets or tokens from build or test actions.

---

## Warm runners with `github/prepare` (ARC)

A job on a warm runner (GitHub Actions Runner Controller, with the FerrisBuild
runner image) uses `github/prepare` in place of `actions/checkout`.
It is referenced remotely, by repository and version, because the job has no
checkout yet for a local `./…` path to point into:

```yaml
jobs:
  build:
    runs-on: ferris-arm64
    steps:
      - uses: ferrisbuild/ferrisbuild/github/prepare@<version>
        with:
          job-type: build
      - run: bazel build //...
```

The action does three things:

1. It restores the job's warm generation with `ferris-runner job-warm`, run
   with `sudo`. This only happens when `job-type` is set and the runner image
   sets `FERRIS_API_URL`. The job is named `JOB_NAME` (`GITHUB_JOB` by
   default) and the repository `REPO_URL` (its GitHub URL by default), as
   the producer named the profile.
2. It checks the commit out in `$GITHUB_WORKSPACE` with
   `ferris-runner prepare`, so the later steps run where the restored server
   analyzed.
3. It adds the job's build metadata (`JOB_NAME` is `GITHUB_JOB`, `REPO_URL`
   is the repository's URL, `COMMIT_SHA` and `BRANCH_NAME`, the pull
   request's head branch on a pull request) and, when due, `--nowatchfs` to
   `~/.bazelrc`. The producer warms the profiles at the head of the default
   branch, which it learns from the builds that carry it.

`token` (by default `github.token`) authenticates the fetch through a
credential helper and is never written to `.git/config`. A later step that
fetches has to bring its own credentials.

The producer has to analyze the profile in that same path, so the profile's
workspace is the runner's `$GITHUB_WORKSPACE`, for example
`/home/runner/_work/<repo>/<repo>`. When the warm-up names another path, the
step fails, because a silent cold start would be worse. The variables the
action reads are described in `ferris-runner --help`, under `prepare`.

## Public read-only BES and log redaction

When a repository in `FERRIS_GITHUB_OIDC_CONFIG` sets `"public_bes": true` (or
its tenant is listed in `FERRIS_PUBLIC_BES_TENANTS`), anonymous visitors may
browse that tenant's builds, targets, tests, dependency graphs (`/graph`,
`/api/graphs*`), timelines, inputs, profiles, and referenced action
stdout/stderr blobs in read-only mode without signing in.
Live WebSockets (`/api/ws`), worker listings, sandboxes, reports, MCP, graph
deletion (`DELETE /api/graphs/{workspace}`), and global CAS/blob endpoints
remain unavailable to anonymous visitors and GitHub OIDC tokens. Default-branch (`push` / `workflow_dispatch` on `refs/heads/<default_branch>`)
GitHub Actions OIDC tokens for `public_bes: true` repositories may publish
snapshots strictly to their own tenant via `PUT /api/graphs/{workspace}`
(`ferris-cli graph publish --github-oidc`), while pull-request tokens (even
when `pr_role: "client"` is configured), release-tag pushes (`refs/tags/*` even
when `allow_release_tags: true`), `public_bes: false` repositories, and every
other HTTP route remain rejected with `403 Forbidden`.

FerrisBuild redacts secret environment variables and URL userinfo in command
lines, options, and `WorkspaceStatus` events (including GitHub Actions runtime
variables such as `ACTIONS_ID_TOKEN_REQUEST_URL`, `ACTIONS_RUNTIME_URL`, and
`ACTIONS_CACHE_URL`). However, action `stdout` and `stderr` blobs published to
a public tenant's BES are visible to anyone — just like public GitHub Actions
job logs — so build and test actions in public repositories must never print
secrets to stdout or stderr.
