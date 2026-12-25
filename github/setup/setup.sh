#!/usr/bin/env bash
set -euo pipefail

if [[ "${GITHUB_EVENT_NAME:-}" == "pull_request_target" ]]; then
  echo "::error::ferrisbuild/github/setup refuses pull_request_target workflows"
  exit 1
fi

bes="${FERRIS_SETUP_BES-true}"
remote_cache="${FERRIS_SETUP_REMOTE_CACHE-false}"
remote_exec="${FERRIS_SETUP_REMOTE_EXEC-false}"
remote_downloader="${FERRIS_SETUP_REMOTE_DOWNLOADER-false}"
graph="${FERRIS_SETUP_GRAPH-false}"
progress="${FERRIS_SETUP_PROGRESS-false}"
workspace="${FERRIS_SETUP_WORKSPACE:-}"
dir="${FERRIS_SETUP_DIR:-.}"
default_branch="${FERRIS_SETUP_DEFAULT_BRANCH:-}"
write_summary="${FERRIS_SETUP_WRITE_SUMMARY-true}"
remote_download_outputs="${FERRIS_SETUP_REMOTE_DOWNLOAD_OUTPUTS-minimal}"
jobs="${FERRIS_SETUP_JOBS-64}"

validate_bool() {
  local name="$1"
  local val="$2"
  if [[ "$val" != "true" && "$val" != "false" ]]; then
    echo "::error::invalid value for ${name}: '${val}' (expected 'true' or 'false')"
    exit 1
  fi
}

validate_bool "bes" "$bes"
validate_bool "remote-cache" "$remote_cache"
validate_bool "remote-execution" "$remote_exec"
validate_bool "remote-downloader" "$remote_downloader"
validate_bool "graph" "$graph"
validate_bool "progress" "$progress"
validate_bool "write-summary" "$write_summary"

urlencode() {
  local input="$1" hex
  while read -r -n2 hex; do
    case "$hex" in
      3[0-9] | 4[1-9A-F] | 5[0-9A] | 6[1-9A-F] | 7[0-9A] | 2D | 2E | 5F | 7E)
        printf '%b' "\\x${hex}"
        ;;
      *)
        printf '%%%s' "$hex"
        ;;
    esac
  done < <(printf '%s' "$input" | od -An -v -tx1 | tr -d '[:space:]' | tr 'a-f' 'A-F')
}

bazelrc_build_metadata() {
  local key="$1" value="$2"
  if [[ "$value" =~ ^[A-Za-z0-9._/:@+,=%-]*$ ]]; then
    printf 'common --build_metadata=%s=%s\n' "$key" "$value"
    return
  fi
  value="${value//\\/\\\\}"
  value="${value//\"/\\\"}"
  printf 'common "--build_metadata=%s=%s"\n' "$key" "$value"
}

case "$remote_download_outputs" in
  minimal | toplevel | all) ;;
  *)
    echo "::error::invalid value for remote-download-outputs: '${remote_download_outputs}' (expected 'minimal', 'toplevel', or 'all')"
    exit 1
    ;;
esac

if [[ -n "$jobs" && ! "$jobs" =~ ^[1-9][0-9]*$ ]]; then
  echo "::error::invalid value for jobs: '${jobs}' (expected a positive integer or empty)"
  exit 1
fi

if [[ "$remote_exec" == "true" && "$remote_cache" != "true" ]]; then
  echo "::error::remote-execution requires remote-cache to be enabled (set remote-cache: true)"
  exit 1
fi

if [[ "$remote_downloader" == "true" && "$remote_cache" != "true" ]]; then
  echo "::error::remote-downloader requires remote-cache to be enabled (set remote-cache: true)"
  exit 1
fi

if [[ ! "${FERRIS_SETUP_TENANT:-}" =~ ^[a-z0-9][a-z0-9._-]{0,62}$ ]]; then
  echo "::error::invalid tenant name: ${FERRIS_SETUP_TENANT:-}"
  exit 1
fi

if [[ -n "$workspace" && ( ! "$workspace" =~ ^[a-z0-9][a-z0-9._-]{0,62}$ || "$workspace" == *..* ) ]]; then
  echo "::error::invalid workspace name: ${workspace}"
  exit 1
fi

for value in \
  "${FERRIS_SETUP_GRPC_ENDPOINT:-}" \
  "${FERRIS_SETUP_BES_URL:-}" \
  "${FERRIS_SETUP_AUDIENCE:-}" \
  "${FERRIS_SETUP_CACHE_DURATION:-}" \
  "${FERRIS_SETUP_BAZELRC:-}" \
  "${FERRIS_SETUP_PR_HEAD_SHA:-}" \
  "${workspace}" \
  "${dir}" \
  "${default_branch}" \
  "${remote_download_outputs}" \
  "${jobs}"; do
  if [[ "$value" == *$'\n'* || "$value" == *$'\r'* ]]; then
    echo "::error::configuration input must not contain newlines"
    exit 1
  fi
done

grpc_endpoint="${FERRIS_SETUP_GRPC_ENDPOINT:-grpcs://app.ferris.build}"
grpc_no_scheme="${grpc_endpoint#*://}"
grpc_host_port="${grpc_no_scheme%%/*}"
grpc_host="${grpc_host_port%%:*}"

bes_url="${FERRIS_SETUP_BES_URL:-}"
if [[ ( "$bes" == "true" || "$graph" == "true" ) && -z "$bes_url" ]]; then
  if [[ "$grpc_endpoint" == grpcs://* && -n "$grpc_host" ]]; then
    bes_url="https://${grpc_host}"
  else
    echo "::error::bes-url is required when bes or graph is true and grpc-endpoint is not grpcs://"
    exit 1
  fi
fi

bazelrc="${FERRIS_SETUP_BAZELRC:-.bazelrc.ferris}"
mkdir -p "$(dirname "$bazelrc")"

if [[ "$bes" == "false" && "$remote_cache" == "false" && "$remote_exec" == "false" && "$graph" == "false" ]]; then
  : > "$bazelrc"
  echo "enabled=false" >> "$GITHUB_OUTPUT"
  echo "bazelrc=$bazelrc" >> "$GITHUB_OUTPUT"
  echo "builds-url=" >> "$GITHUB_OUTPUT"
  echo "ferris-cli=" >> "$GITHUB_OUTPUT"
  echo "::notice::FerrisBuild disabled (bes, remote-cache, remote-execution, and graph are all false)"
  exit 0
fi

if [[ -z "$grpc_endpoint" ]]; then
  echo "::error::grpc-endpoint is required when FerrisBuild is enabled"
  exit 1
fi

if [[ -z "${ACTIONS_ID_TOKEN_REQUEST_URL:-}" || -z "${ACTIONS_ID_TOKEN_REQUEST_TOKEN:-}" ]]; then
  : > "$bazelrc"
  echo "enabled=false" >> "$GITHUB_OUTPUT"
  echo "bazelrc=$bazelrc" >> "$GITHUB_OUTPUT"
  echo "builds-url=" >> "$GITHUB_OUTPUT"
  echo "ferris-cli=" >> "$GITHUB_OUTPUT"
  echo "::notice::GitHub OIDC token is unavailable (for example on a fork PR); running locally without FerrisBuild"
  exit 0
fi

temp_root="${RUNNER_TEMP:-/tmp}"
bin_dir="${temp_root}/ferris-bin"
mkdir -p "$bin_dir"

if [[ -n "${FERRIS_SETUP_CLI:-}" ]]; then
  if [[ ! -x "$FERRIS_SETUP_CLI" ]]; then
    echo "::error::ferris-cli at $FERRIS_SETUP_CLI is not executable"
    exit 1
  fi
  cli_path="$FERRIS_SETUP_CLI"
elif [[ -z "${FERRIS_SETUP_VERSION:-}" ]] && command -v ferris-cli >/dev/null 2>&1; then
  cli_path="$(command -v ferris-cli)"
elif [[ -z "${FERRIS_SETUP_VERSION:-}" ]] && command -v ferris >/dev/null 2>&1; then
  cli_path="$(command -v ferris)"
else
  if [[ -z "${FERRIS_SETUP_VERSION:-}" ]]; then
    echo "::error::set inputs.version (release tag) or inputs.ferris-cli when ferris-cli is not pre-installed"
    exit 1
  fi
  case "$(uname -s)" in
    Linux) os="linux" ;;
    Darwin) os="darwin" ;;
    *)
      echo "::error::unsupported operating system: $(uname -s)"
      exit 1
      ;;
  esac
  case "$(uname -m)" in
    aarch64 | arm64) arch="arm64" ;;
    x86_64 | amd64) arch="amd64" ;;
    *)
      echo "::error::unsupported architecture: $(uname -m)"
      exit 1
      ;;
  esac
  ver="${FERRIS_SETUP_VERSION#v}"
  primary_archive="ferrisbuild-${ver}-${os}-${arch}.tar.gz"
  legacy_archive="ferrisrbe-${ver}-${os}-${arch}.tar.gz"
  base_url="${FERRIS_SETUP_RELEASE_BASE_URL:-https://github.com/${FERRIS_SETUP_RELEASE_REPO:-ferrisbuild/ferrisbuild}/releases/download/${FERRIS_SETUP_VERSION}}"
  dl_dir="${temp_root}/ferris-download"
  mkdir -p "$dl_dir"
  if [[ -n "${FERRIS_SETUP_SHA256:-}" ]]; then
    expected_sha="$FERRIS_SETUP_SHA256"
    http_code="$(curl -sSL --retry 3 --retry-delay 2 --retry-connrefused -w '%{http_code}' -o "${dl_dir}/${primary_archive}" "${base_url}/${primary_archive}")"
    if [[ "$http_code" == "200" ]]; then
      archive="$primary_archive"
    elif [[ "$http_code" == "404" ]]; then
      rm -f "${dl_dir}/${primary_archive}"
      archive="$legacy_archive"
      curl -fsSL --retry 3 --retry-delay 2 "${base_url}/${archive}" -o "${dl_dir}/${archive}"
    else
      echo "::error::download of ${primary_archive} failed with HTTP ${http_code}"
      exit 1
    fi
  else
    curl -fsSL --retry 3 --retry-delay 2 "${base_url}/SHA256SUMS" -o "${dl_dir}/SHA256SUMS"
    expected_sha="$(awk -v file="$primary_archive" '$2 == file || $2 == ("./" file) { print $1; exit }' "${dl_dir}/SHA256SUMS")"
    archive="$primary_archive"
    if [[ -z "$expected_sha" ]]; then
      archive="$legacy_archive"
      expected_sha="$(awk -v file="$archive" '$2 == file || $2 == ("./" file) { print $1; exit }' "${dl_dir}/SHA256SUMS")"
    fi
    if [[ -z "$expected_sha" ]]; then
      echo "::error::SHA256SUMS did not contain an entry for ${primary_archive} or ${legacy_archive}"
      exit 1
    fi
    curl -fsSL --retry 3 --retry-delay 2 "${base_url}/${archive}" -o "${dl_dir}/${archive}"
  fi
  expected_sha="$(printf '%s' "$expected_sha" | tr -d '[:space:]' | tr '[:upper:]' '[:lower:]')"
  if command -v sha256sum >/dev/null 2>&1; then
    actual_sha="$(sha256sum "${dl_dir}/${archive}" | awk '{ print $1 }')"
  else
    actual_sha="$(shasum -a 256 "${dl_dir}/${archive}" | awk '{ print $1 }')"
  fi
  if [[ "$actual_sha" != "$expected_sha" ]]; then
    echo "::error::SHA-256 mismatch for ${archive}: expected ${expected_sha}, got ${actual_sha}"
    exit 1
  fi
  if tar -C "$bin_dir" -xzf "${dl_dir}/${archive}" ./ferris-cli 2>/dev/null || tar -C "$bin_dir" -xzf "${dl_dir}/${archive}" ferris-cli 2>/dev/null; then
    chmod 0755 "${bin_dir}/ferris-cli"
    cli_path="${bin_dir}/ferris-cli"
  elif tar -C "$bin_dir" -xzf "${dl_dir}/${archive}" ./ferris 2>/dev/null || tar -C "$bin_dir" -xzf "${dl_dir}/${archive}" ferris 2>/dev/null; then
    chmod 0755 "${bin_dir}/ferris"
    cli_path="${bin_dir}/ferris"
  else
    echo "::error::archive ${archive} did not contain ferris-cli or ferris"
    exit 1
  fi
fi

audience="${FERRIS_SETUP_AUDIENCE:-https://${grpc_host}}"
cache_duration="${FERRIS_SETUP_CACHE_DURATION:-180s}"

helper_path="${bin_dir}/ferris-credential-helper"
printf '#!/usr/bin/env bash\nset -euo pipefail\nexec %q credential-helper "$@" --github-oidc --audience %q\n' \
  "$cli_path" "$audience" > "$helper_path"
chmod 0755 "$helper_path"

commit_sha="${GITHUB_SHA:-}"
if [[ "${GITHUB_EVENT_NAME:-}" == "pull_request" && -n "${FERRIS_SETUP_PR_HEAD_SHA:-}" ]]; then
  commit_sha="${FERRIS_SETUP_PR_HEAD_SHA}"
fi

{
  printf 'common --credential_helper=%s=%s\n' "$grpc_host" "$helper_path"
  printf 'common --credential_helper_cache_duration=%s\n' "$cache_duration"
  if [[ "$remote_cache" == "true" ]]; then
    printf 'common --remote_cache=%s\n' "$grpc_endpoint"
    printf 'common --remote_instance_name=%s\n' "$FERRIS_SETUP_TENANT"
    case "$remote_download_outputs" in
      minimal)
        printf 'common --remote_download_minimal\n'
        ;;
      toplevel)
        printf 'common --remote_download_toplevel\n'
        ;;
      all)
        printf 'common --remote_download_outputs=all\n'
        ;;
    esac
    printf 'common --remote_cache_compression\n'
    if [[ -n "$jobs" ]]; then
      printf 'common --jobs=%s\n' "$jobs"
    fi
  fi
  if [[ "$remote_exec" == "true" ]]; then
    printf 'common --remote_executor=%s\n' "$grpc_endpoint"
  fi
  if [[ "$remote_downloader" == "true" ]]; then
    printf 'common --experimental_remote_downloader=%s\n' "$grpc_endpoint"
    printf 'common --experimental_remote_downloader_local_fallback\n'
  fi
  if [[ "$bes" == "true" ]]; then
    bes_base="${bes_url%/}"
    branch_name="${GITHUB_HEAD_REF:-${GITHUB_REF_NAME:-}}"
    branch_name="${branch_name//$'\r'/}"
    branch_name="${branch_name//$'\n'/}"
    repo_url="${GITHUB_SERVER_URL:-https://github.com}/${GITHUB_REPOSITORY:-}"
    pr_number=""
    if [[ "${GITHUB_EVENT_NAME:-}" == "pull_request" && "${GITHUB_REF:-}" =~ ^refs/pull/([0-9]+)/ ]]; then
      pr_number="${BASH_REMATCH[1]}"
    fi
    printf 'common --bes_backend=%s\n' "$grpc_endpoint"
    printf 'common --bes_instance_name=%s\n' "$FERRIS_SETUP_TENANT"
    printf 'common --bes_results_url=%s/builds/\n' "$bes_base"
    printf 'common --bes_upload_mode=nowait_for_upload_complete\n'
    if [[ "$progress" == "true" ]]; then
      printf 'common --build_event_publish_all_actions\n'
    fi
    bazelrc_build_metadata REPO_URL "$repo_url"
    repo_root="${GITHUB_WORKSPACE:-}"
    repo_root="${repo_root//$'\r'/}"
    repo_root="${repo_root//$'\n'/}"
    repo_root="${repo_root%/}"
    if [[ -n "$repo_root" ]]; then
      bazelrc_build_metadata REPO_ROOT "$repo_root"
    fi
    if [[ -n "$branch_name" ]]; then
      bazelrc_build_metadata BRANCH_NAME "$branch_name"
    fi
    if [[ -n "$commit_sha" ]]; then
      bazelrc_build_metadata COMMIT_SHA "$commit_sha"
    fi
    if [[ -n "${GITHUB_RUN_ID:-}" ]]; then
      bazelrc_build_metadata GITHUB_RUN_ID "$GITHUB_RUN_ID"
    fi
    if [[ -n "${GITHUB_RUN_ATTEMPT:-}" ]]; then
      bazelrc_build_metadata GITHUB_RUN_ATTEMPT "$GITHUB_RUN_ATTEMPT"
    fi
    job_name="${FERRIS_SETUP_JOB_NAME:-${JOB_NAME:-${GITHUB_JOB:-}}}"
    job_name="${job_name//$'\r'/}"
    job_name="${job_name//$'\n'/}"
    if [[ -n "$job_name" ]]; then
      bazelrc_build_metadata JOB_NAME "$job_name"
    fi
    if [[ -n "${FERRIS_SETUP_JOB_NAME:-}" && -n "$job_name" ]]; then
      printf 'common --build_metadata=JOB_NAME_EXPLICIT=true\n'
    fi
    if [[ -n "$workspace" ]]; then
      bazelrc_build_metadata GRAPH_WORKSPACE "$workspace"
    fi
    if [[ -n "$pr_number" ]]; then
      bazelrc_build_metadata PR_NUMBER "$pr_number"
    fi
  fi
} > "$bazelrc"

builds_url=""
if [[ "$bes" == "true" ]]; then
  bes_base="${bes_url%/}"
  builds_url="${bes_base}/builds?tenant=$(urlencode "$FERRIS_SETUP_TENANT")"
  if [[ -n "$job_name" ]]; then
    builds_url="${builds_url}&job=$(urlencode "$job_name")"
  fi
  if [[ -n "${GITHUB_RUN_ID:-}" ]]; then
    builds_url="${builds_url}&run_id=$(urlencode "$GITHUB_RUN_ID")"
  fi
  if [[ -n "${GITHUB_RUN_ATTEMPT:-}" ]]; then
    builds_url="${builds_url}&attempt=$(urlencode "$GITHUB_RUN_ATTEMPT")"
  fi
  if [[ -n "$commit_sha" ]]; then
    builds_url="${builds_url}&commit=$(urlencode "$commit_sha")"
  fi
  if [[ "$write_summary" == "true" && -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    printf '### FerrisBuild builds\n\n- [View builds for `%s` on `%s`](%s)\n' \
      "$FERRIS_SETUP_TENANT" "${commit_sha:-HEAD}" "$builds_url" >> "$GITHUB_STEP_SUMMARY"
  fi
fi

if [[ -n "$default_branch" && "${GITHUB_REF:-}" == "refs/heads/${default_branch}" && "$graph" == "true" && ( "${GITHUB_EVENT_NAME:-}" == "push" || "${GITHUB_EVENT_NAME:-}" == "workflow_dispatch" ) ]]; then
  bazelrc_dir="$(cd "$(dirname "$bazelrc")" && pwd)"
  graph_args=(
    graph publish
    --api-url "${bes_url%/}"
    --tenant "$FERRIS_SETUP_TENANT"
    --dir "$dir"
    --bazelrc "${bazelrc_dir}/$(basename "$bazelrc")"
    --github-oidc
    --audience "$audience"
  )
  if [[ -n "$workspace" ]]; then
    graph_args+=(--workspace "$workspace")
  fi
  if ! "$cli_path" "${graph_args[@]}"; then
    echo "::warning::graph publish failed for ${workspace:-auto}; continuing build"
  fi
fi

echo "enabled=true" >> "$GITHUB_OUTPUT"
echo "bazelrc=$bazelrc" >> "$GITHUB_OUTPUT"
echo "builds-url=$builds_url" >> "$GITHUB_OUTPUT"
echo "ferris-cli=$cli_path" >> "$GITHUB_OUTPUT"
