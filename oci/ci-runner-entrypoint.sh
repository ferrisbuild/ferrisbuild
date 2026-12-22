#!/usr/bin/env bash
set -euo pipefail

workspace_root="${FERRIS_WORKSPACE_DIR:-/workspace}"
steps_file="${FERRIS_STEPS_FILE:-/run/ferris-ci/steps.json}"
ferris_cli="${FERRIS_CLI_BIN:-/usr/local/bin/ferris-cli}"
python_bin="${FERRIS_PYTHON_BIN:-python3}"

export HOME="${workspace_root}/.home"
export XDG_CACHE_HOME="${workspace_root}/.cache"
export BAZELISK_HOME="${workspace_root}/.bazelisk"
repo_dir="${workspace_root}/src"

mkdir -p "$HOME" "$XDG_CACHE_HOME" "$BAZELISK_HOME" "$repo_dir"

git_url="${FERRIS_SANDBOX_GIT_URL:-}"
fetch_ref="${FERRIS_FETCH_REF:-}"
commit_sha="${FERRIS_COMMIT_SHA:-}"
fetch_depth="${FERRIS_FETCH_DEPTH:-1}"

if [[ -z "$git_url" || -z "$fetch_ref" || -z "$commit_sha" ]]; then
  echo "ERROR: FERRIS_SANDBOX_GIT_URL, FERRIS_FETCH_REF, and FERRIS_COMMIT_SHA are required" >&2
  exit 1
fi

if [[ ! -f "$steps_file" ]]; then
  echo "ERROR: steps file not found at $steps_file" >&2
  exit 1
fi

git config --global --add safe.directory '*'
git init -q "$repo_dir"
git -C "$repo_dir" remote add origin "$git_url"
if [[ "$fetch_depth" == "0" ]]; then
  git -C "$repo_dir" fetch --no-tags origin "$fetch_ref"
else
  git -C "$repo_dir" fetch --no-tags --depth="$fetch_depth" origin "$fetch_ref"
fi

actual_sha="$(git -C "$repo_dir" rev-parse FETCH_HEAD | tr '[:upper:]' '[:lower:]')"
expected_sha="$(printf '%s' "$commit_sha" | tr '[:upper:]' '[:lower:]')"
if [[ "$actual_sha" != "$expected_sha" ]]; then
  echo "ERROR: FETCH_HEAD ($actual_sha) does not match expected FERRIS_COMMIT_SHA ($commit_sha)" >&2
  exit 1
fi

git -C "$repo_dir" checkout -q --detach "$actual_sha"

extract_host() {
  local raw=$1
  raw="${raw#*://}"
  raw="${raw%%/*}"
  if [[ "$raw" == \[*\]* ]]; then
    raw="${raw#\[}"
    raw="${raw%%\]*}"
  else
    raw="${raw%%:*}"
  fi
  printf '%s' "$raw"
}

cred_helper="${workspace_root}/.ferris-cred-helper.sh"
printf '#!/usr/bin/env bash\nset -euo pipefail\nexec %q credential-helper "$@" --token-env FERRIS_CI_TOKEN\n' \
  "$ferris_cli" > "$cred_helper"
chmod 0755 "$cred_helper"

bazelrc="${HOME}/.bazelrc"
: > "$bazelrc"

endpoint_host=""
if [[ -n "${FERRIS_ENDPOINT:-}" ]]; then
  endpoint_host="$(extract_host "$FERRIS_ENDPOINT")"
  if [[ -n "$endpoint_host" ]]; then
    printf 'common --credential_helper=%s=%s\n' "$endpoint_host" "$cred_helper" >> "$bazelrc"
  fi
  printf 'build --remote_cache=%s\n' "$FERRIS_ENDPOINT" >> "$bazelrc"
  if [[ -n "${FERRIS_TENANT:-}" ]]; then
    printf 'build --remote_instance_name=%s\n' "$FERRIS_TENANT" >> "$bazelrc"
  fi
  if [[ "${FERRIS_BES_ENABLED:-true}" == "true" ]]; then
    printf 'build --bes_backend=%s\n' "$FERRIS_ENDPOINT" >> "$bazelrc"
    if [[ -n "${FERRIS_TENANT:-}" ]]; then
      printf 'build --bes_instance_name=%s\n' "$FERRIS_TENANT" >> "$bazelrc"
    fi
    if [[ -n "${FERRIS_BES_RESULTS_URL:-}" ]]; then
      printf 'build --bes_results_url=%s/\n' "${FERRIS_BES_RESULTS_URL%/}" >> "$bazelrc"
    fi
    printf 'build --bes_keywords=ferris_ci_native\n' >> "$bazelrc"
    printf 'build --build_metadata=COMMIT_SHA=%s\n' "$actual_sha" >> "$bazelrc"
    if [[ -n "${REPO_URL:-}" ]]; then
      printf 'build --build_metadata=REPO_URL=%s\n' "$REPO_URL" >> "$bazelrc"
    fi
    if [[ "${FERRIS_IS_DEFAULT_BRANCH:-false}" == "true" && -n "${FERRIS_DEFAULT_BRANCH:-}" ]]; then
      printf 'build --build_metadata=BRANCH_NAME=%s\n' "$FERRIS_DEFAULT_BRANCH" >> "$bazelrc"
    fi
    if [[ -n "${PR_NUMBER:-}" ]]; then
      printf 'build --build_metadata=PR_NUMBER=%s\n' "$PR_NUMBER" >> "$bazelrc"
    fi
    if [[ -n "${GRAPH_WORKSPACE:-}" ]]; then
      printf 'build --build_metadata=GRAPH_WORKSPACE=%s\n' "$GRAPH_WORKSPACE" >> "$bazelrc"
    fi
  fi
fi

if [[ -n "${FERRIS_DOWNLOADER_URL:-}" ]]; then
  downloader_host="$(extract_host "$FERRIS_DOWNLOADER_URL")"
  if [[ -n "$downloader_host" && "$downloader_host" != "$endpoint_host" ]]; then
    printf 'common --credential_helper=%s=%s\n' "$downloader_host" "$cred_helper" >> "$bazelrc"
  fi
  printf 'common --experimental_remote_downloader=%s\n' "$FERRIS_DOWNLOADER_URL" >> "$bazelrc"
  printf 'common --experimental_remote_downloader_local_fallback\n' >> "$bazelrc"
fi

workdir="$repo_dir"
if [[ -n "${FERRIS_WORKDIR:-}" ]]; then
  workdir="${repo_dir}/${FERRIS_WORKDIR}"
fi

if [[ ! -d "$workdir" ]]; then
  echo "ERROR: configured workdir does not exist: ${FERRIS_WORKDIR:-.}" >&2
  exit 1
fi

export FERRIS_REPO_DIR="$repo_dir"
export FERRIS_BAZELRC="$bazelrc"

"$python_bin" - "$steps_file" "$workdir" "$repo_dir" "$ferris_cli" <<'PY'
import json
import os
import subprocess
import sys

steps_file, workdir, repo_dir, ferris_cli = sys.argv[1:5]
with open(steps_file, "r", encoding="utf-8") as handle:
    payload = json.load(handle)

steps = payload.get("steps") or []
for idx, step in enumerate(steps, start=1):
    name = step.get("name") or f"step-{idx}"
    cmd = step.get("run") or ""
    print(f"=== [step {idx}/{len(steps)}] {name} ===", flush=True)
    result = subprocess.run(
        ["bash", "-euo", "pipefail", "-c", cmd],
        cwd=workdir,
    )
    if result.returncode != 0:
        sys.exit(result.returncode)

if os.environ.get("FERRIS_IS_DEFAULT_BRANCH") == "true":
    graph_entries = payload.get("graph_publish") or []
    tenant = os.environ.get("FERRIS_TENANT", "")
    api_url = os.environ.get("FERRIS_API_URL", "")
    env = dict(os.environ)
    env["FERRIS_TOKEN_ENV"] = "FERRIS_CI_TOKEN"
    for entry in graph_entries:
        rel_dir = entry.get("dir") or "."
        workspace = entry.get("workspace") or ""
        target_dir = os.path.normpath(os.path.join(repo_dir, rel_dir))
        print(
            f"=== [graph_publish] workspace={workspace} dir={rel_dir} ===",
            flush=True,
        )
        args = [
            ferris_cli,
            "graph",
            "publish",
            "--dir",
            target_dir,
            "--workspace",
            workspace,
        ]
        if tenant:
            args.extend(["--tenant", tenant])
        if api_url:
            args.extend(["--api-url", api_url])
        result = subprocess.run(args, cwd=repo_dir, env=env)
        if result.returncode != 0:
            sys.exit(result.returncode)
PY
