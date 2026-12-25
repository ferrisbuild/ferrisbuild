#!/usr/bin/env bash
set -euo pipefail

setup_script="${FERRIS_SETUP_SCRIPT:?FERRIS_SETUP_SCRIPT is required}"
action_yml="${FERRIS_SETUP_ACTION_YML:?FERRIS_SETUP_ACTION_YML is required}"

work_root="$(mktemp -d "${TEST_TMPDIR:-/tmp}/ferris-setup-test.XXXXXX")"
trap 'rm -rf "$work_root"' EXIT

fake_cli="${work_root}/ferris-cli"
cat > "$fake_cli" <<'EOF'
#!/usr/bin/env bash
if [[ -n "${FERRIS_TEST_CLI_LOG:-}" ]]; then
  printf '%s\n' "$*" >> "${FERRIS_TEST_CLI_LOG}"
fi
echo ok
exit "${FERRIS_TEST_CLI_EXIT:-0}"
EOF
chmod 0755 "$fake_cli"

trap_bin="${work_root}/trap-bin"
mkdir -p "$trap_bin"
curl_log="${work_root}/curl.called"
cat > "${trap_bin}/curl" <<EOF
#!/usr/bin/env bash
echo "\$*" >> "${curl_log}"
exit 99
EOF
chmod 0755 "${trap_bin}/curl"

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

assert_file_contains() {
  local file="$1"
  local pattern="$2"
  local label="$3"
  if ! grep -Fq -- "$pattern" "$file"; then
    echo "--- contents of ${file} ---" >&2
    cat "$file" >&2
    fail "${label}: expected '${pattern}' in ${file}"
  fi
}

assert_file_not_contains() {
  local file="$1"
  local pattern="$2"
  local label="$3"
  if grep -Fq -- "$pattern" "$file"; then
    echo "--- contents of ${file} ---" >&2
    cat "$file" >&2
    fail "${label}: did not expect '${pattern}' in ${file}"
  fi
}

assert_file_empty() {
  local file="$1"
  local label="$2"
  if [[ -s "$file" ]]; then
    echo "--- contents of ${file} ---" >&2
    cat "$file" >&2
    fail "${label}: expected ${file} to be empty"
  fi
}

assert_eq() {
  local got="$1"
  local want="$2"
  local label="$3"
  if [[ "$got" != "$want" ]]; then
    fail "${label}: got '${got}', want '${want}'"
  fi
}

last_rc=""
last_out=""
last_summary=""
last_runner_temp=""
last_stdout=""
last_stderr=""
last_status=0

run_setup() {
  local case_name="$1"
  shift
  local case_dir="${work_root}/${case_name}"
  mkdir -p "${case_dir}/tmp"
  last_runner_temp="${case_dir}/tmp"
  last_rc="${case_dir}/.bazelrc.ferris"
  last_out="${case_dir}/github_output"
  last_summary="${case_dir}/github_summary"
  last_stdout="${case_dir}/stdout"
  last_stderr="${case_dir}/stderr"
  : > "$last_out"
  : > "$last_summary"

  set +e
  env -i \
    "PATH=${trap_bin}:${PATH}" \
    "RUNNER_TEMP=${last_runner_temp}" \
    "GITHUB_OUTPUT=${last_out}" \
    "GITHUB_STEP_SUMMARY=${last_summary}" \
    "GITHUB_EVENT_NAME=push" \
    "GITHUB_REF=refs/heads/main" \
    "GITHUB_REF_NAME=main" \
    "FERRIS_SETUP_DEFAULT_BRANCH=main" \
    "GITHUB_SERVER_URL=https://github.com" \
    "GITHUB_REPOSITORY=xangcastle/rules_vite" \
    "GITHUB_SHA=deadbeef1234" \
    "GITHUB_RUN_ID=9001" \
    "GITHUB_RUN_ATTEMPT=2" \
    "GITHUB_JOB=test" \
    "ACTIONS_ID_TOKEN_REQUEST_URL=http://127.0.0.1:9/oidc" \
    "ACTIONS_ID_TOKEN_REQUEST_TOKEN=secret-req-token" \
    "FERRIS_SETUP_TENANT=gh-rules-vite" \
    "FERRIS_SETUP_GRPC_ENDPOINT=grpcs://rbe-grpc.example.com:443" \
    "FERRIS_SETUP_BES_URL=https://rbe.example.com" \
    "FERRIS_SETUP_AUDIENCE=" \
    "FERRIS_SETUP_VERSION=" \
    "FERRIS_SETUP_SHA256=" \
    "FERRIS_SETUP_RELEASE_REPO=ferrisbuild/ferrisbuild" \
    "FERRIS_SETUP_CLI=${fake_cli}" \
    "FERRIS_SETUP_BAZELRC=${last_rc}" \
    "FERRIS_SETUP_CACHE_DURATION=180s" \
    "FERRIS_SETUP_WRITE_SUMMARY=true" \
    "$@" \
    bash "$setup_script" > "$last_stdout" 2> "$last_stderr"
  last_status=$?
  set -e
}

run_setup "default-bes-only"
assert_eq "$last_status" "0" "default-bes-only exit"
assert_file_contains "$last_rc" "common --credential_helper=rbe-grpc.example.com=" "default-bes-only helper"
assert_file_contains "$last_rc" "common --credential_helper_cache_duration=180s" "default-bes-only cache duration"
assert_file_contains "$last_rc" "common --bes_backend=grpcs://rbe-grpc.example.com:443" "default-bes-only bes_backend"
assert_file_contains "$last_rc" "common --bes_instance_name=gh-rules-vite" "default-bes-only bes_instance_name"
assert_file_contains "$last_rc" "common --bes_results_url=https://rbe.example.com/builds/" "default-bes-only bes_results_url"
assert_file_contains "$last_rc" "common --bes_upload_mode=nowait_for_upload_complete" "default-bes-only bes_upload_mode"
assert_file_not_contains "$last_rc" "--build_event_publish_all_actions" "default-bes-only progress disabled"
assert_file_contains "$last_rc" "common --build_metadata=REPO_URL=https://github.com/xangcastle/rules_vite" "default-bes-only repo_url"
assert_file_contains "$last_rc" "common --build_metadata=BRANCH_NAME=main" "default-bes-only branch"
assert_file_contains "$last_rc" "common --build_metadata=COMMIT_SHA=deadbeef1234" "default-bes-only sha"
assert_file_contains "$last_rc" "common --build_metadata=GITHUB_RUN_ID=9001" "default-bes-only run_id"
assert_file_contains "$last_rc" "common --build_metadata=GITHUB_RUN_ATTEMPT=2" "default-bes-only run_attempt"
assert_file_contains "$last_rc" "common --build_metadata=JOB_NAME=test" "default-bes-only job"
assert_file_not_contains "$last_rc" "JOB_NAME_EXPLICIT" "default-bes-only no explicit job marker"
assert_file_not_contains "$last_rc" "--remote_cache" "default-bes-only no remote_cache"
assert_file_not_contains "$last_rc" "--remote_instance_name" "default-bes-only no remote_instance_name"
assert_file_not_contains "$last_rc" "--remote_download" "default-bes-only no remote_download"
assert_file_not_contains "$last_rc" "--jobs=" "default-bes-only no jobs"
assert_file_not_contains "$last_rc" "--remote_executor" "default-bes-only no remote_executor"
assert_file_not_contains "$last_rc" "remote_downloader" "default-bes-only no remote_downloader"
assert_file_contains "$last_out" "enabled=true" "default-bes-only enabled"
assert_file_contains "$last_out" "builds-url=https://rbe.example.com/builds?tenant=gh-rules-vite&job=test&run_id=9001&attempt=2&commit=deadbeef1234" "default-bes-only builds-url"
assert_file_contains "$last_summary" "https://rbe.example.com/builds?tenant=gh-rules-vite&job=test&run_id=9001&attempt=2&commit=deadbeef1234" "default-bes-only summary"
assert_file_contains "${last_runner_temp}/ferris-bin/ferris-credential-helper" "--github-oidc --audience https://rbe-grpc.example.com" "default-bes-only helper script"
assert_file_not_contains "${last_runner_temp}/ferris-bin/ferris-credential-helper" "secret-req-token" "default-bes-only no token leak"

run_setup "cache-only" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=true" \
  "FERRIS_SETUP_REMOTE_EXEC=false" \
  "FERRIS_SETUP_BES_URL="
assert_eq "$last_status" "0" "cache-only exit"
assert_file_contains "$last_rc" "common --credential_helper=rbe-grpc.example.com=" "cache-only helper"
assert_file_contains "$last_rc" "common --credential_helper_cache_duration=180s" "cache-only cache duration"
assert_file_contains "$last_rc" "common --remote_cache=grpcs://rbe-grpc.example.com:443" "cache-only remote_cache"
assert_file_contains "$last_rc" "common --remote_instance_name=gh-rules-vite" "cache-only remote_instance_name"
assert_file_contains "$last_rc" "common --remote_download_minimal" "cache-only remote_download_minimal"
assert_file_contains "$last_rc" "common --remote_cache_compression" "cache-only remote_cache_compression"
assert_file_contains "$last_rc" "common --jobs=64" "cache-only jobs"
assert_file_not_contains "$last_rc" "--remote_executor" "cache-only no remote_executor"
assert_file_not_contains "$last_rc" "remote_downloader" "cache-only no remote_downloader"
assert_file_not_contains "$last_rc" "--bes_backend" "cache-only no bes_backend"
assert_file_not_contains "$last_rc" "--bes_upload_mode" "cache-only no bes_upload_mode"
assert_file_not_contains "$last_rc" "--bes_instance_name" "cache-only no bes_instance_name"
assert_file_not_contains "$last_rc" "--bes_results_url" "cache-only no bes_results_url"
assert_file_not_contains "$last_rc" "--build_metadata" "cache-only no build_metadata"
assert_file_contains "$last_out" "enabled=true" "cache-only enabled"
assert_file_contains "$last_out" "builds-url=" "cache-only builds-url key"
assert_file_not_contains "$last_out" "builds-url=http" "cache-only empty builds-url"
assert_file_empty "$last_summary" "cache-only empty summary"

run_setup "cache-and-bes" \
  "FERRIS_SETUP_BES=true" \
  "FERRIS_SETUP_REMOTE_CACHE=true" \
  "FERRIS_SETUP_REMOTE_EXEC=false"
assert_eq "$last_status" "0" "cache-and-bes exit"
assert_file_contains "$last_rc" "common --credential_helper=rbe-grpc.example.com=" "cache-and-bes helper"
assert_file_contains "$last_rc" "common --remote_cache=grpcs://rbe-grpc.example.com:443" "cache-and-bes remote_cache"
assert_file_contains "$last_rc" "common --remote_instance_name=gh-rules-vite" "cache-and-bes remote_instance_name"
assert_file_contains "$last_rc" "common --remote_download_minimal" "cache-and-bes remote_download_minimal"
assert_file_contains "$last_rc" "common --remote_cache_compression" "cache-and-bes remote_cache_compression"
assert_file_contains "$last_rc" "common --jobs=64" "cache-and-bes jobs"
assert_file_not_contains "$last_rc" "--remote_executor" "cache-and-bes no remote_executor"
assert_file_contains "$last_rc" "common --bes_backend=grpcs://rbe-grpc.example.com:443" "cache-and-bes bes_backend"
assert_file_contains "$last_rc" "common --bes_instance_name=gh-rules-vite" "cache-and-bes bes_instance_name"
assert_file_contains "$last_rc" "common --bes_results_url=https://rbe.example.com/builds/" "cache-and-bes bes_results_url"
assert_file_contains "$last_rc" "common --bes_upload_mode=nowait_for_upload_complete" "cache-and-bes bes_upload_mode"
assert_file_contains "$last_rc" "common --build_metadata=COMMIT_SHA=deadbeef1234" "cache-and-bes metadata"
assert_file_contains "$last_out" "enabled=true" "cache-and-bes enabled"
assert_file_contains "$last_out" "builds-url=https://rbe.example.com/builds?tenant=gh-rules-vite&job=test&run_id=9001&attempt=2&commit=deadbeef1234" "cache-and-bes builds-url"
assert_file_contains "$last_summary" "https://rbe.example.com/builds?tenant=gh-rules-vite&job=test&run_id=9001&attempt=2&commit=deadbeef1234" "cache-and-bes summary"

run_setup "progress-enabled" \
  "FERRIS_SETUP_PROGRESS=true"
assert_eq "$last_status" "0" "progress-enabled exit"
assert_file_contains "$last_rc" "common --build_event_publish_all_actions" "progress-enabled all actions"

run_setup "cache-and-exec" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=true" \
  "FERRIS_SETUP_REMOTE_EXEC=true" \
  "FERRIS_SETUP_BES_URL="
assert_eq "$last_status" "0" "cache-and-exec exit"
assert_file_contains "$last_rc" "common --credential_helper=rbe-grpc.example.com=" "cache-and-exec helper"
assert_file_contains "$last_rc" "common --remote_cache=grpcs://rbe-grpc.example.com:443" "cache-and-exec remote_cache"
assert_file_contains "$last_rc" "common --remote_instance_name=gh-rules-vite" "cache-and-exec remote_instance_name"
assert_file_contains "$last_rc" "common --remote_executor=grpcs://rbe-grpc.example.com:443" "cache-and-exec remote_executor"
assert_file_not_contains "$last_rc" "--bes_" "cache-and-exec no bes flags"
assert_file_not_contains "$last_rc" "--build_metadata" "cache-and-exec no build_metadata"
assert_file_contains "$last_out" "enabled=true" "cache-and-exec enabled"
assert_file_not_contains "$last_out" "builds-url=http" "cache-and-exec empty builds-url"
assert_file_empty "$last_summary" "cache-and-exec empty summary"

run_setup "cache-and-downloader" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=true" \
  "FERRIS_SETUP_REMOTE_DOWNLOADER=true" \
  "FERRIS_SETUP_BES_URL="
assert_eq "$last_status" "0" "cache-and-downloader exit"
assert_file_contains "$last_rc" "common --credential_helper=rbe-grpc.example.com=" "cache-and-downloader helper"
assert_file_contains "$last_rc" "common --remote_cache=grpcs://rbe-grpc.example.com:443" "cache-and-downloader remote_cache"
assert_file_contains "$last_rc" "common --remote_instance_name=gh-rules-vite" "cache-and-downloader remote_instance_name"
assert_file_contains "$last_rc" "common --experimental_remote_downloader=grpcs://rbe-grpc.example.com:443" "cache-and-downloader remote_downloader"
assert_eq "$(grep -Fxc -- "common --experimental_remote_downloader_local_fallback" "$last_rc")" "1" "cache-and-downloader local fallback"
assert_file_not_contains "$last_rc" "--remote_executor" "cache-and-downloader no remote_executor"
assert_file_not_contains "$last_rc" "--bes_" "cache-and-downloader no bes flags"
assert_file_contains "$last_out" "enabled=true" "cache-and-downloader enabled"

run_setup "downloader-explicit-false" \
  "FERRIS_SETUP_BES=true" \
  "FERRIS_SETUP_REMOTE_CACHE=true" \
  "FERRIS_SETUP_REMOTE_EXEC=true" \
  "FERRIS_SETUP_REMOTE_DOWNLOADER=false"
assert_eq "$last_status" "0" "downloader-explicit-false exit"
assert_file_contains "$last_rc" "common --remote_cache=grpcs://rbe-grpc.example.com:443" "downloader-explicit-false remote_cache"
assert_file_not_contains "$last_rc" "remote_downloader" "downloader-explicit-false no remote_downloader"

run_setup "all-four" \
  "FERRIS_SETUP_BES=true" \
  "FERRIS_SETUP_REMOTE_CACHE=true" \
  "FERRIS_SETUP_REMOTE_EXEC=true" \
  "FERRIS_SETUP_REMOTE_DOWNLOADER=true"
assert_eq "$last_status" "0" "all-four exit"
assert_file_contains "$last_rc" "common --remote_executor=grpcs://rbe-grpc.example.com:443" "all-four remote_executor"
assert_file_contains "$last_rc" "common --experimental_remote_downloader=grpcs://rbe-grpc.example.com:443" "all-four remote_downloader"
assert_file_contains "$last_rc" "common --experimental_remote_downloader_local_fallback" "all-four local fallback"
assert_file_contains "$last_rc" "common --bes_backend=grpcs://rbe-grpc.example.com:443" "all-four bes_backend"

run_setup "all-three-pr" \
  "GITHUB_EVENT_NAME=pull_request" \
  "GITHUB_REF=refs/pull/42/merge" \
  "GITHUB_HEAD_REF=feat-optin" \
  "FERRIS_SETUP_BES=true" \
  "FERRIS_SETUP_REMOTE_CACHE=true" \
  "FERRIS_SETUP_REMOTE_EXEC=true"
assert_eq "$last_status" "0" "all-three-pr exit"
assert_file_contains "$last_rc" "common --credential_helper=rbe-grpc.example.com=" "all-three-pr helper"
assert_file_contains "$last_rc" "common --remote_cache=grpcs://rbe-grpc.example.com:443" "all-three-pr remote_cache"
assert_file_contains "$last_rc" "common --remote_instance_name=gh-rules-vite" "all-three-pr remote_instance_name"
assert_file_contains "$last_rc" "common --remote_executor=grpcs://rbe-grpc.example.com:443" "all-three-pr remote_executor"
assert_file_contains "$last_rc" "common --bes_backend=grpcs://rbe-grpc.example.com:443" "all-three-pr bes_backend"
assert_file_contains "$last_rc" "common --build_metadata=BRANCH_NAME=feat-optin" "all-three-pr branch"
assert_file_contains "$last_rc" "common --build_metadata=PR_NUMBER=42" "all-three-pr pr_number"
assert_file_contains "$last_out" "enabled=true" "all-three-pr enabled"
assert_file_contains "$last_summary" "https://rbe.example.com/builds?tenant=gh-rules-vite&job=test&run_id=9001&attempt=2&commit=deadbeef1234" "all-three-pr summary"

run_setup "pr-head-sha" \
  "GITHUB_EVENT_NAME=pull_request" \
  "GITHUB_REF=refs/pull/42/merge" \
  "GITHUB_HEAD_REF=feat-optin" \
  "GITHUB_SHA=deadbeef1234" \
  "FERRIS_SETUP_PR_HEAD_SHA=cafebabe5678" \
  "FERRIS_SETUP_BES=true"
assert_eq "$last_status" "0" "pr-head-sha exit"
assert_file_contains "$last_rc" "common --build_metadata=COMMIT_SHA=cafebabe5678" "pr-head-sha commit_sha"
assert_file_not_contains "$last_rc" "common --build_metadata=COMMIT_SHA=deadbeef1234" "pr-head-sha does not use merge sha"
assert_file_contains "$last_out" "builds-url=https://rbe.example.com/builds?tenant=gh-rules-vite&job=test&run_id=9001&attempt=2&commit=cafebabe5678" "pr-head-sha builds-url"
assert_file_contains "$last_summary" "https://rbe.example.com/builds?tenant=gh-rules-vite&job=test&run_id=9001&attempt=2&commit=cafebabe5678" "pr-head-sha summary link"
assert_file_contains "$last_summary" 'on `cafebabe5678`' "pr-head-sha summary sha"

run_setup "push-ignores-pr-head-sha" \
  "GITHUB_EVENT_NAME=push" \
  "GITHUB_SHA=deadbeef1234" \
  "FERRIS_SETUP_PR_HEAD_SHA=cafebabe5678" \
  "FERRIS_SETUP_BES=true"
assert_eq "$last_status" "0" "push-ignores-pr-head-sha exit"
assert_file_contains "$last_rc" "common --build_metadata=COMMIT_SHA=deadbeef1234" "push-ignores-pr-head-sha uses github sha"
assert_file_contains "$last_out" "builds-url=https://rbe.example.com/builds?tenant=gh-rules-vite&job=test&run_id=9001&attempt=2&commit=deadbeef1234" "push-ignores-pr-head-sha builds-url"

run_setup "job-name-url-encoding" \
  "FERRIS_SETUP_JOB_NAME=ci / lint & build+test 50% β"
assert_eq "$last_status" "0" "job-name-url-encoding exit"
assert_file_contains "$last_rc" "common --build_metadata=JOB_NAME_EXPLICIT=true" "job-name-url-encoding explicit marker"
assert_file_contains "$last_out" "job=ci%20%2F%20lint%20%26%20build%2Btest%2050%25%20%CE%B2" "job-name-url-encoding encoded job"

run_setup "job-name-rfc3986" \
  "FERRIS_SETUP_JOB_NAME=ferris (root)@[]"$'\\^`{}|\x7f'
assert_eq "$last_status" "0" "job-name-rfc3986 exit"
assert_file_contains "$last_out" "job=ferris%20%28root%29%40%5B%5D%5C%5E%60%7B%7D%7C%7F" "job-name-rfc3986 encoded job"

run_setup "bazelrc-quotes-metadata" \
  "GITHUB_WORKSPACE=/home/runner/my work" \
  'FERRIS_SETUP_JOB_NAME=ferris (react) "x" \ # y'
assert_eq "$last_status" "0" "bazelrc-quotes-metadata exit"
assert_file_contains "$last_rc" 'common "--build_metadata=JOB_NAME=ferris (react) \"x\" \\ # y"' "bazelrc-quotes-metadata job name is one bazelrc token"
assert_file_contains "$last_rc" 'common "--build_metadata=REPO_ROOT=/home/runner/my work"' "bazelrc-quotes-metadata repo root is one bazelrc token"
assert_file_not_contains "$last_rc" "common --build_metadata=JOB_NAME=ferris (react)" "bazelrc-quotes-metadata no bare job name"

run_setup "bes-no-summary" \
  "FERRIS_SETUP_BES=true" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_EXEC=false" \
  "FERRIS_SETUP_WRITE_SUMMARY=false"
assert_eq "$last_status" "0" "bes-no-summary exit"
assert_file_contains "$last_out" "builds-url=https://rbe.example.com/builds?tenant=gh-rules-vite&job=test&run_id=9001&attempt=2&commit=deadbeef1234" "bes-no-summary builds-url"
assert_file_empty "$last_summary" "bes-no-summary summary skipped"

run_setup "all-false" \
  "ACTIONS_ID_TOKEN_REQUEST_URL=" \
  "ACTIONS_ID_TOKEN_REQUEST_TOKEN=" \
  "FERRIS_SETUP_CLI=" \
  "FERRIS_SETUP_VERSION=v9.9.9" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_EXEC=false" \
  "FERRIS_SETUP_BES_URL="
assert_eq "$last_status" "0" "all-false exit"
assert_file_empty "$last_rc" "all-false empty bazelrc"
assert_file_contains "$last_out" "enabled=false" "all-false enabled=false"
assert_file_not_contains "$last_out" "builds-url=http" "all-false empty builds-url"
assert_file_empty "$last_summary" "all-false empty summary"
if [[ -e "${last_runner_temp}/ferris-bin/ferris-credential-helper" ]]; then
  fail "all-false must not create credential helper"
fi
if [[ -e "$curl_log" ]]; then
  fail "all-false must not invoke curl"
fi

: > "${work_root}/graph-only-cli.log"
run_setup "graph-only" \
  "FERRIS_SETUP_GRAPH=true" \
  "FERRIS_SETUP_WORKSPACE=rules_thrift-e2e-fbthrift" \
  "FERRIS_SETUP_DIR=e2e/fbthrift" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_EXEC=false" \
  "FERRIS_SETUP_BES_URL=" \
  "FERRIS_TEST_CLI_LOG=${work_root}/graph-only-cli.log"
assert_eq "$last_status" "0" "graph-only exit"
assert_file_contains "$last_out" "enabled=true" "graph-only enabled"
assert_file_contains "$last_out" "ferris-cli=${fake_cli}" "graph-only cli output"
assert_file_not_contains "$last_out" "builds-url=http" "graph-only empty builds-url"
assert_file_not_contains "$last_rc" "--bes_backend" "graph-only no BES backend"
assert_file_contains "${work_root}/graph-only-cli.log" "graph publish" "graph-only publishes snapshot"
assert_file_contains "${work_root}/graph-only-cli.log" "--github-oidc" "graph-only uses OIDC"
assert_file_contains "${work_root}/graph-only-cli.log" "--workspace rules_thrift-e2e-fbthrift" "graph-only workspace"
assert_file_contains "${work_root}/graph-only-cli.log" "--dir e2e/fbthrift" "graph-only dir"
assert_file_contains "${work_root}/graph-only-cli.log" "--bazelrc ${last_rc}" "graph-only bazelrc"

: > "${work_root}/graph-pr-cli.log"
run_setup "graph-pr" \
  "GITHUB_EVENT_NAME=pull_request" \
  "GITHUB_REF=refs/pull/42/merge" \
  "GITHUB_HEAD_REF=feat-graph" \
  "FERRIS_SETUP_GRAPH=true" \
  "FERRIS_SETUP_WORKSPACE=rules_thrift" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_EXEC=false" \
  "FERRIS_SETUP_BES_URL=" \
  "FERRIS_TEST_CLI_LOG=${work_root}/graph-pr-cli.log"
assert_eq "$last_status" "0" "graph-pr exit"
assert_file_empty "${work_root}/graph-pr-cli.log" "graph-pr never publishes"

: > "${work_root}/graph-feature-cli.log"
run_setup "graph-feature" \
  "GITHUB_REF=refs/heads/feature" \
  "GITHUB_REF_NAME=feature" \
  "FERRIS_SETUP_GRAPH=true" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_EXEC=false" \
  "FERRIS_SETUP_BES_URL=" \
  "FERRIS_TEST_CLI_LOG=${work_root}/graph-feature-cli.log"
assert_eq "$last_status" "0" "graph-feature exit"
assert_file_empty "${work_root}/graph-feature-cli.log" "graph-feature never publishes"

: > "${work_root}/graph-tag-cli.log"
run_setup "graph-tag" \
  "GITHUB_REF=refs/tags/v1.0.0" \
  "GITHUB_REF_NAME=v1.0.0" \
  "FERRIS_SETUP_GRAPH=true" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_EXEC=false" \
  "FERRIS_SETUP_BES_URL=" \
  "FERRIS_TEST_CLI_LOG=${work_root}/graph-tag-cli.log"
assert_eq "$last_status" "0" "graph-tag exit"
assert_file_empty "${work_root}/graph-tag-cli.log" "graph-tag never publishes"

: > "${work_root}/graph-dispatch-cli.log"
run_setup "graph-dispatch" \
  "GITHUB_EVENT_NAME=workflow_dispatch" \
  "FERRIS_SETUP_GRAPH=true" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_EXEC=false" \
  "FERRIS_SETUP_BES_URL=" \
  "FERRIS_TEST_CLI_LOG=${work_root}/graph-dispatch-cli.log"
assert_eq "$last_status" "0" "graph-dispatch exit"
assert_file_contains "${work_root}/graph-dispatch-cli.log" "graph publish" "graph-dispatch publishes"

: > "${work_root}/graph-dispatch-feature-cli.log"
run_setup "graph-dispatch-feature" \
  "GITHUB_EVENT_NAME=workflow_dispatch" \
  "GITHUB_REF=refs/heads/feature" \
  "GITHUB_REF_NAME=feature" \
  "FERRIS_SETUP_GRAPH=true" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_EXEC=false" \
  "FERRIS_SETUP_BES_URL=" \
  "FERRIS_TEST_CLI_LOG=${work_root}/graph-dispatch-feature-cli.log"
assert_eq "$last_status" "0" "graph-dispatch-feature exit"
assert_file_empty "${work_root}/graph-dispatch-feature-cli.log" "graph-dispatch-feature never publishes"

: > "${work_root}/graph-failure-cli.log"
run_setup "graph-failure" \
  "FERRIS_SETUP_GRAPH=true" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_EXEC=false" \
  "FERRIS_SETUP_BES_URL=" \
  "FERRIS_TEST_CLI_LOG=${work_root}/graph-failure-cli.log" \
  "FERRIS_TEST_CLI_EXIT=17"
assert_eq "$last_status" "0" "graph-failure keeps build green"
assert_file_contains "$last_stdout" "::warning::graph publish failed" "graph-failure warning"

run_setup "workspace-metadata" \
  "FERRIS_SETUP_WORKSPACE=rules_thrift-e2e-fbthrift"
assert_eq "$last_status" "0" "workspace-metadata exit"
assert_file_contains "$last_rc" "common --build_metadata=GRAPH_WORKSPACE=rules_thrift-e2e-fbthrift" "workspace-metadata value"

run_setup "bad-workspace" \
  "FERRIS_SETUP_WORKSPACE=../bad"
assert_eq "$last_status" "1" "bad-workspace exit"
assert_file_contains "$last_stdout" "::error::invalid workspace" "bad-workspace message"

run_setup "exec-without-cache-bes-true" \
  "FERRIS_SETUP_BES=true" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_EXEC=true"
assert_eq "$last_status" "1" "exec-without-cache-bes-true exit"
assert_file_contains "$last_stdout" "::error::" "exec-without-cache-bes-true error annotation"
assert_file_contains "$last_stdout" "remote-cache" "exec-without-cache-bes-true message"

run_setup "exec-without-cache-bes-false" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_EXEC=true"
assert_eq "$last_status" "1" "exec-without-cache-bes-false exit"
assert_file_contains "$last_stdout" "::error::" "exec-without-cache-bes-false error annotation"

run_setup "downloader-without-cache-bes-true" \
  "FERRIS_SETUP_BES=true" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_DOWNLOADER=true"
assert_eq "$last_status" "1" "downloader-without-cache-bes-true exit"
assert_file_contains "$last_stdout" "::error::remote-downloader requires remote-cache" "downloader-without-cache-bes-true message"
if [[ -e "$last_rc" ]]; then
  fail "downloader-without-cache-bes-true must not write a bazelrc"
fi

run_setup "downloader-without-cache-bes-false" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_DOWNLOADER=true"
assert_eq "$last_status" "1" "downloader-without-cache-bes-false exit"
assert_file_contains "$last_stdout" "::error::remote-downloader requires remote-cache" "downloader-without-cache-bes-false message"

for bad_case in \
  "bad-bes:FERRIS_SETUP_BES=yes" \
  "bad-downloader:FERRIS_SETUP_REMOTE_DOWNLOADER=on" \
  "bad-cache:FERRIS_SETUP_REMOTE_CACHE=1" \
  "bad-exec-empty:FERRIS_SETUP_REMOTE_EXEC=" \
  "bad-summary:FERRIS_SETUP_WRITE_SUMMARY=maybe" \
  "bad-graph:FERRIS_SETUP_GRAPH=yes" \
  "bad-progress:FERRIS_SETUP_PROGRESS=yes" \
  "bad-download-outputs:FERRIS_SETUP_REMOTE_DOWNLOAD_OUTPUTS=bogus" \
  "bad-jobs-zero:FERRIS_SETUP_JOBS=0" \
  "bad-jobs-text:FERRIS_SETUP_JOBS=fast"; do
  name="${bad_case%%:*}"
  kv="${bad_case#*:}"
  run_setup "$name" "$kv"
  assert_eq "$last_status" "1" "${name} exit"
  assert_file_contains "$last_stdout" "::error::" "${name} error annotation"
done

run_setup "cache-toplevel-custom-jobs" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=true" \
  "FERRIS_SETUP_REMOTE_DOWNLOAD_OUTPUTS=toplevel" \
  "FERRIS_SETUP_JOBS=32" \
  "FERRIS_SETUP_BES_URL="
assert_eq "$last_status" "0" "cache-toplevel-custom-jobs exit"
assert_file_contains "$last_rc" "common --remote_download_toplevel" "cache-toplevel-custom-jobs toplevel"
assert_file_not_contains "$last_rc" "--remote_download_minimal" "cache-toplevel-custom-jobs no minimal"
assert_file_contains "$last_rc" "common --remote_cache_compression" "cache-toplevel-custom-jobs compression"
assert_file_contains "$last_rc" "common --jobs=32" "cache-toplevel-custom-jobs jobs=32"

run_setup "cache-all-no-jobs" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=true" \
  "FERRIS_SETUP_REMOTE_DOWNLOAD_OUTPUTS=all" \
  "FERRIS_SETUP_JOBS=" \
  "FERRIS_SETUP_BES_URL="
assert_eq "$last_status" "0" "cache-all-no-jobs exit"
assert_file_contains "$last_rc" "common --remote_download_outputs=all" "cache-all-no-jobs outputs=all"
assert_file_not_contains "$last_rc" "--jobs=" "cache-all-no-jobs omits jobs"

run_setup "single-host-default" \
  "FERRIS_SETUP_GRPC_ENDPOINT=" \
  "FERRIS_SETUP_BES_URL=" \
  "FERRIS_SETUP_BES=true" \
  "FERRIS_SETUP_REMOTE_CACHE=true" \
  "FERRIS_SETUP_REMOTE_EXEC=true"
assert_eq "$last_status" "0" "single-host-default exit"
assert_file_contains "$last_rc" "common --credential_helper=app.ferris.build=" "single-host-default helper"
assert_file_contains "$last_rc" "common --remote_cache=grpcs://app.ferris.build" "single-host-default remote_cache"
assert_file_contains "$last_rc" "common --remote_executor=grpcs://app.ferris.build" "single-host-default remote_executor"
assert_file_contains "$last_rc" "common --bes_backend=grpcs://app.ferris.build" "single-host-default bes_backend"
assert_file_contains "$last_rc" "common --bes_results_url=https://app.ferris.build/builds/" "single-host-default bes_results_url"
assert_file_contains "$last_out" "builds-url=https://app.ferris.build/builds?tenant=gh-rules-vite&job=test&run_id=9001&attempt=2&commit=deadbeef1234" "single-host-default builds-url"
assert_file_contains "$last_summary" "https://app.ferris.build/builds?tenant=gh-rules-vite&job=test&run_id=9001&attempt=2&commit=deadbeef1234" "single-host-default summary"
assert_file_contains "${last_runner_temp}/ferris-bin/ferris-credential-helper" "--github-oidc --audience https://app.ferris.build" "single-host-default audience"

run_setup "bes-missing-url-plain-grpc" \
  "FERRIS_SETUP_GRPC_ENDPOINT=grpc://127.0.0.1:9094" \
  "FERRIS_SETUP_BES=true" \
  "FERRIS_SETUP_BES_URL="
assert_eq "$last_status" "1" "bes-missing-url-plain-grpc exit"
assert_file_contains "$last_stdout" "::error::" "bes-missing-url-plain-grpc error annotation"

run_setup "no-oidc-fork-pr" \
  "GITHUB_EVENT_NAME=pull_request" \
  "GITHUB_REF=refs/pull/99/merge" \
  "ACTIONS_ID_TOKEN_REQUEST_URL=" \
  "ACTIONS_ID_TOKEN_REQUEST_TOKEN=" \
  "FERRIS_SETUP_CLI=" \
  "FERRIS_SETUP_VERSION=v9.9.9" \
  "FERRIS_SETUP_BES=true" \
  "FERRIS_SETUP_REMOTE_CACHE=true" \
  "FERRIS_SETUP_REMOTE_EXEC=true" \
  "FERRIS_SETUP_REMOTE_DOWNLOADER=true"
assert_eq "$last_status" "0" "no-oidc-fork-pr exit"
assert_file_empty "$last_rc" "no-oidc-fork-pr empty bazelrc"
assert_file_contains "$last_out" "enabled=false" "no-oidc-fork-pr enabled=false"
assert_file_not_contains "$last_out" "builds-url=http" "no-oidc-fork-pr empty builds-url"
assert_file_empty "$last_summary" "no-oidc-fork-pr empty summary"
if [[ -e "${last_runner_temp}/ferris-bin/ferris-credential-helper" ]]; then
  fail "no-oidc-fork-pr must not create credential helper"
fi
if [[ -e "$curl_log" ]]; then
  fail "no-oidc-fork-pr must not invoke curl"
fi

run_setup "pull-request-target" \
  "GITHUB_EVENT_NAME=pull_request_target" \
  "FERRIS_SETUP_BES=true" \
  "FERRIS_SETUP_REMOTE_CACHE=true" \
  "FERRIS_SETUP_REMOTE_EXEC=true"
assert_eq "$last_status" "1" "pull-request-target exit"
assert_file_contains "$last_stdout" "::error::" "pull-request-target error annotation"

run_setup "pull-request-target-all-false" \
  "GITHUB_EVENT_NAME=pull_request_target" \
  "FERRIS_SETUP_BES=false" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_EXEC=false"
assert_eq "$last_status" "1" "pull-request-target-all-false exit"
assert_file_contains "$last_stdout" "::error::" "pull-request-target-all-false error annotation"

run_setup "matrix-job-name-and-repo-root" \
  "FERRIS_SETUP_BES=true" \
  "FERRIS_SETUP_JOB_NAME=warm-web" \
  "GITHUB_WORKSPACE=/home/runner/_work/app/app/"
assert_eq "$last_status" "0" "matrix-job-name-and-repo-root exit"
assert_file_contains "$last_rc" "common --build_metadata=JOB_NAME=warm-web" "matrix job-name override"
assert_file_not_contains "$last_rc" "common --build_metadata=JOB_NAME=test" "matrix job-name replaces GITHUB_JOB"
assert_file_contains "$last_rc" "common --build_metadata=REPO_ROOT=/home/runner/_work/app/app" "matrix repo_root trimmed"

platform_fixtures="${work_root}/platform-fixtures"
platform_stage="${work_root}/platform-stage"
mkdir -p "$platform_fixtures" "$platform_stage"
cp "$fake_cli" "${platform_stage}/ferris-cli"
: > "${platform_fixtures}/SHA256SUMS.primary"
: > "${platform_fixtures}/SHA256SUMS.legacy"
for pair in "linux-amd64" "linux-arm64" "darwin-arm64"; do
  for brand in ferrisbuild ferrisrbe; do
    archive="${brand}-3.1.1-${pair}.tar.gz"
    tar -C "$platform_stage" -czf "${platform_fixtures}/${archive}" ./ferris-cli
    if command -v sha256sum >/dev/null 2>&1; then
      digest="$(sha256sum "${platform_fixtures}/${archive}" | awk '{ print $1 }')"
    else
      digest="$(shasum -a 256 "${platform_fixtures}/${archive}" | awk '{ print $1 }')"
    fi
    if [[ "$brand" == ferrisbuild ]]; then
      checksum_kind=primary
    else
      checksum_kind=legacy
    fi
    printf '%s  ./%s\n' "$digest" "$archive" >> "${platform_fixtures}/SHA256SUMS.${checksum_kind}"
  done
done
cp "${platform_fixtures}/SHA256SUMS.primary" "${platform_fixtures}/SHA256SUMS"

platform_bin="${work_root}/platform-bin"
mkdir -p "$platform_bin"
platform_curl_log="${work_root}/platform-curl.log"
cat > "${platform_bin}/curl" <<EOF
#!/usr/bin/env bash
set -euo pipefail
out=""
url=""
http_code=""
while [[ \$# -gt 0 ]]; do
  case "\$1" in
    -o) out="\$2"; shift 2 ;;
    -w) http_code="\$2"; shift 2 ;;
    --retry|--retry-delay) shift 2 ;;
    -*) shift ;;
    *) url="\$1"; shift ;;
  esac
done
printf '%s\n' "\$url" >> "${platform_curl_log}"
status=200
if [[ "\$url" == *"/ferrisbuild-"* ]]; then
  status="\${FERRIS_TEST_PRIMARY_HTTP:-200}"
fi
if [[ "\$status" != 200 ]]; then
  printf 'HTTP %s\n' "\$status" > "\$out"
elif [[ "\$url" == */SHA256SUMS ]]; then
  cp "${platform_fixtures}/SHA256SUMS" "\$out"
else
  cp "${platform_fixtures}/\$(basename "\$url")" "\$out"
fi
if [[ -n "\$http_code" ]]; then
  printf '%s' "\$status"
fi
EOF
cat > "${platform_bin}/uname" <<'EOF'
#!/usr/bin/env bash
case "${1:-}" in
  -s) printf '%s\n' "${FAKE_UNAME_S}" ;;
  -m) printf '%s\n' "${FAKE_UNAME_M}" ;;
  *) printf '%s\n' "${FAKE_UNAME_S}" ;;
esac
EOF
chmod 0755 "${platform_bin}/curl" "${platform_bin}/uname"

for spec in \
  "os-linux-amd64:Linux:x86_64:ferrisbuild-3.1.1-linux-amd64.tar.gz" \
  "os-linux-arm64:Linux:aarch64:ferrisbuild-3.1.1-linux-arm64.tar.gz" \
  "os-darwin-arm64:Darwin:arm64:ferrisbuild-3.1.1-darwin-arm64.tar.gz"; do
  IFS=':' read -r case_id fake_s fake_m expected_archive <<< "$spec"
  : > "$platform_curl_log"
  run_setup "$case_id" \
    "PATH=${platform_bin}:${PATH}" \
    "FAKE_UNAME_S=${fake_s}" \
    "FAKE_UNAME_M=${fake_m}" \
    "GITHUB_REPOSITORY=org/app" \
    "FERRIS_SETUP_TENANT=gh-app" \
    "FERRIS_SETUP_CLI=" \
    "FERRIS_SETUP_VERSION=v3.1.1" \
    "FERRIS_SETUP_BES=true"
  assert_eq "$last_status" "0" "${case_id} exit"
  assert_file_contains "$platform_curl_log" "/v3.1.1/${expected_archive}" "${case_id} archive url"
  assert_file_not_contains "$platform_curl_log" "/v3.1.1/ferrisrbe-" "${case_id} does not request legacy"
  assert_file_contains "$last_out" "enabled=true" "${case_id} enabled"
done

cp "${platform_fixtures}/SHA256SUMS.legacy" "${platform_fixtures}/SHA256SUMS"
for spec in \
  "legacy-sums-linux-amd64:Linux:x86_64:ferrisrbe-3.1.1-linux-amd64.tar.gz" \
  "legacy-sums-linux-arm64:Linux:aarch64:ferrisrbe-3.1.1-linux-arm64.tar.gz" \
  "legacy-sums-darwin-arm64:Darwin:arm64:ferrisrbe-3.1.1-darwin-arm64.tar.gz"; do
  IFS=':' read -r case_id fake_s fake_m expected_archive <<< "$spec"
  : > "$platform_curl_log"
  run_setup "$case_id" \
    "PATH=${platform_bin}:${PATH}" \
    "FAKE_UNAME_S=${fake_s}" \
    "FAKE_UNAME_M=${fake_m}" \
    "GITHUB_REPOSITORY=org/app" \
    "FERRIS_SETUP_TENANT=gh-app" \
    "FERRIS_SETUP_CLI=" \
    "FERRIS_SETUP_VERSION=v3.1.1" \
    "FERRIS_SETUP_BES=true"
  assert_eq "$last_status" "0" "${case_id} exit"
  assert_file_contains "$platform_curl_log" "/v3.1.1/${expected_archive}" "${case_id} legacy archive url"
  assert_file_not_contains "$platform_curl_log" "/v3.1.1/ferrisbuild-" "${case_id} avoids a primary 404"
  assert_file_contains "$last_out" "enabled=true" "${case_id} enabled"
done

if command -v sha256sum >/dev/null 2>&1; then
  darwin_legacy_digest="$(sha256sum "${platform_fixtures}/ferrisrbe-3.1.1-darwin-arm64.tar.gz" | awk '{ print $1 }')"
  linux_legacy_digest="$(sha256sum "${platform_fixtures}/ferrisrbe-3.1.1-linux-amd64.tar.gz" | awk '{ print $1 }')"
else
  darwin_legacy_digest="$(shasum -a 256 "${platform_fixtures}/ferrisrbe-3.1.1-darwin-arm64.tar.gz" | awk '{ print $1 }')"
  linux_legacy_digest="$(shasum -a 256 "${platform_fixtures}/ferrisrbe-3.1.1-linux-amd64.tar.gz" | awk '{ print $1 }')"
fi
: > "$platform_curl_log"
run_setup "legacy-explicit-404-darwin" \
  "PATH=${platform_bin}:${PATH}" \
  "FAKE_UNAME_S=Darwin" \
  "FAKE_UNAME_M=arm64" \
  "FERRIS_TEST_PRIMARY_HTTP=404" \
  "GITHUB_REPOSITORY=org/app" \
  "FERRIS_SETUP_TENANT=gh-app" \
  "FERRIS_SETUP_CLI=" \
  "FERRIS_SETUP_VERSION=v3.1.1" \
  "FERRIS_SETUP_SHA256=${darwin_legacy_digest}" \
  "FERRIS_SETUP_BES=true"
assert_eq "$last_status" "0" "legacy-explicit-404-darwin exit"
assert_file_contains "$platform_curl_log" "/v3.1.1/ferrisbuild-3.1.1-darwin-arm64.tar.gz" "legacy-explicit-404-darwin primary attempt"
assert_file_contains "$platform_curl_log" "/v3.1.1/ferrisrbe-3.1.1-darwin-arm64.tar.gz" "legacy-explicit-404-darwin legacy fallback"
assert_file_contains "$last_out" "enabled=true" "legacy-explicit-404-darwin enabled"

: > "$platform_curl_log"
run_setup "explicit-500-no-fallback" \
  "PATH=${platform_bin}:${PATH}" \
  "FAKE_UNAME_S=Linux" \
  "FAKE_UNAME_M=x86_64" \
  "FERRIS_TEST_PRIMARY_HTTP=500" \
  "GITHUB_REPOSITORY=org/app" \
  "FERRIS_SETUP_TENANT=gh-app" \
  "FERRIS_SETUP_CLI=" \
  "FERRIS_SETUP_VERSION=v3.1.1" \
  "FERRIS_SETUP_SHA256=${linux_legacy_digest}" \
  "FERRIS_SETUP_BES=true"
assert_eq "$last_status" "1" "explicit-500-no-fallback exit"
assert_file_contains "$last_stdout" "failed with HTTP 500" "explicit-500-no-fallback error"
assert_file_not_contains "$platform_curl_log" "/v3.1.1/ferrisrbe-" "explicit-500-no-fallback never requests legacy"
if [[ -e "${last_runner_temp}/ferris-bin/ferris-cli" ]]; then
  fail "explicit-500-no-fallback must not extract the CLI"
fi

run_setup "os-unsupported-freebsd" \
  "PATH=${platform_bin}:${PATH}" \
  "FAKE_UNAME_S=FreeBSD" \
  "FAKE_UNAME_M=x86_64" \
  "GITHUB_REPOSITORY=org/app" \
  "FERRIS_SETUP_TENANT=gh-app" \
  "FERRIS_SETUP_CLI=" \
  "FERRIS_SETUP_VERSION=v3.1.1" \
  "FERRIS_SETUP_BES=true"
assert_eq "$last_status" "1" "os-unsupported-freebsd exit"
assert_file_contains "$last_stdout" "::error::unsupported operating system: FreeBSD" "os-unsupported-freebsd error"

dual_stage="${work_root}/dual-stage"
mkdir -p "$dual_stage"
printf '#!/usr/bin/env bash\necho ferris-cli\n' > "${dual_stage}/ferris-cli"
printf '#!/usr/bin/env bash\necho ferris-unified\n' > "${dual_stage}/ferris"
chmod 0755 "${dual_stage}/ferris-cli" "${dual_stage}/ferris"
dual_archive="${platform_fixtures}/ferrisbuild-4.4.0-darwin-arm64.tar.gz"
tar -C "$dual_stage" -czf "$dual_archive" ./ferris-cli ./ferris
if command -v sha256sum >/dev/null 2>&1; then
  dual_digest="$(sha256sum "$dual_archive" | awk '{ print $1 }')"
else
  dual_digest="$(shasum -a 256 "$dual_archive" | awk '{ print $1 }')"
fi
run_setup "dual-archive-prefers-ferris-cli" \
  "PATH=${platform_bin}:${PATH}" \
  "FAKE_UNAME_S=Darwin" \
  "FAKE_UNAME_M=arm64" \
  "GITHUB_REPOSITORY=org/app" \
  "FERRIS_SETUP_TENANT=gh-app" \
  "FERRIS_SETUP_CLI=" \
  "FERRIS_SETUP_VERSION=v4.4.0" \
  "FERRIS_SETUP_SHA256=${dual_digest}" \
  "FERRIS_SETUP_BES=true"
assert_eq "$last_status" "0" "dual-archive-prefers-ferris-cli exit"
assert_file_contains "$last_out" "ferris-cli=${last_runner_temp}/ferris-bin/ferris-cli" "dual-archive extracts ferris-cli"
if [[ -e "${last_runner_temp}/ferris-bin/ferris" ]]; then
  fail "dual-archive-prefers-ferris-cli must not extract ferris when ferris-cli is present"
fi

ferris_only_stage="${work_root}/ferris-only-stage"
mkdir -p "$ferris_only_stage"
printf '#!/usr/bin/env bash\necho ferris-unified\n' > "${ferris_only_stage}/ferris"
chmod 0755 "${ferris_only_stage}/ferris"
ferris_only_archive="${platform_fixtures}/ferrisbuild-4.4.1-darwin-arm64.tar.gz"
tar -C "$ferris_only_stage" -czf "$ferris_only_archive" ./ferris
if command -v sha256sum >/dev/null 2>&1; then
  ferris_only_digest="$(sha256sum "$ferris_only_archive" | awk '{ print $1 }')"
else
  ferris_only_digest="$(shasum -a 256 "$ferris_only_archive" | awk '{ print $1 }')"
fi
run_setup "ferris-only-archive-fallback" \
  "PATH=${platform_bin}:${PATH}" \
  "FAKE_UNAME_S=Darwin" \
  "FAKE_UNAME_M=arm64" \
  "GITHUB_REPOSITORY=org/app" \
  "FERRIS_SETUP_TENANT=gh-app" \
  "FERRIS_SETUP_CLI=" \
  "FERRIS_SETUP_VERSION=v4.4.1" \
  "FERRIS_SETUP_SHA256=${ferris_only_digest}" \
  "FERRIS_SETUP_BES=true"
assert_eq "$last_status" "0" "ferris-only-archive-fallback exit"
assert_file_contains "$last_out" "ferris-cli=${last_runner_temp}/ferris-bin/ferris" "ferris-only-archive falls back to ferris"

ferris_path_dir="${work_root}/ferris-only-path"
mkdir -p "$ferris_path_dir"
printf '#!/usr/bin/env bash\nexit 0\n' > "${ferris_path_dir}/ferris"
chmod 0755 "${ferris_path_dir}/ferris"
run_setup "preinstalled-ferris-on-path" \
  "PATH=${ferris_path_dir}:/usr/bin:/bin" \
  "GITHUB_REPOSITORY=org/app" \
  "FERRIS_SETUP_TENANT=gh-app" \
  "FERRIS_SETUP_CLI=" \
  "FERRIS_SETUP_VERSION=" \
  "FERRIS_SETUP_BES=true"
assert_eq "$last_status" "0" "preinstalled-ferris-on-path exit"
assert_file_contains "$last_out" "ferris-cli=${ferris_path_dir}/ferris" "preinstalled-ferris-on-path resolves ferris"

assert_file_contains "$action_yml" 'exec bash "${GITHUB_ACTION_PATH}/setup.sh"' "action.yml invokes setup.sh"
assert_file_contains "$action_yml" "default: ferrisbuild/ferrisbuild" "action.yml release repo default"
assert_file_not_contains "$action_yml" "default: ferrisbuild/ferrisrbe" "action.yml removes old release repo default"
assert_file_contains "$action_yml" "FERRIS_SETUP_JOB_NAME:" "action.yml wires job-name"
assert_file_contains "$action_yml" "FERRIS_SETUP_GRAPH:" "action.yml wires graph"
assert_file_contains "$action_yml" "FERRIS_SETUP_PROGRESS:" "action.yml wires progress"
assert_file_contains "$action_yml" "FERRIS_SETUP_WORKSPACE:" "action.yml wires workspace"
assert_file_contains "$action_yml" "FERRIS_SETUP_DIR:" "action.yml wires dir"
assert_file_contains "$action_yml" 'FERRIS_SETUP_DEFAULT_BRANCH: ${{ github.event.repository.default_branch }}' "action.yml wires default branch"
assert_file_contains "$action_yml" "FERRIS_SETUP_BES:" "action.yml wires bes"
assert_file_contains "$action_yml" "FERRIS_SETUP_REMOTE_CACHE:" "action.yml wires remote-cache"
assert_file_contains "$action_yml" "FERRIS_SETUP_REMOTE_DOWNLOAD_OUTPUTS:" "action.yml wires remote-download-outputs"
assert_file_contains "$action_yml" "FERRIS_SETUP_JOBS:" "action.yml wires jobs"
assert_file_contains "$action_yml" "FERRIS_SETUP_REMOTE_EXEC:" "action.yml wires remote-execution"
assert_file_contains "$action_yml" 'FERRIS_SETUP_REMOTE_DOWNLOADER: ${{ inputs.remote-downloader }}' "action.yml wires remote-downloader"
assert_file_contains "$action_yml" 'FERRIS_SETUP_PR_HEAD_SHA: ${{ github.event.pull_request.head.sha }}' "action.yml wires pr head sha"

awk '
  /^  grpc-endpoint:$/ { block="grpc-endpoint"; next }
  /^  bes:$/ { block="bes"; next }
  /^  remote-cache:$/ { block="remote-cache"; next }
  /^  remote-download-outputs:$/ { block="remote-download-outputs"; next }
  /^  jobs:$/ { block="jobs"; next }
  /^  remote-execution:$/ { block="remote-execution"; next }
  /^  remote-downloader:$/ { block="remote-downloader"; next }
  /^  graph:$/ { block="graph"; next }
  /^  [a-z]/ { block="" }
  block != "" && /^    default:/ {
    val=$2
    gsub(/"/, "", val)
    defaults[block]=val
  }
  END {
    if (defaults["grpc-endpoint"] != "grpcs://app.ferris.build") exit 10
    if (defaults["bes"] != "true") exit 11
    if (defaults["remote-cache"] != "false") exit 12
    if (defaults["remote-execution"] != "false") exit 13
    if (defaults["remote-download-outputs"] != "minimal") exit 14
    if (defaults["jobs"] != "64") exit 15
    if (defaults["remote-downloader"] != "false") exit 16
    if (defaults["graph"] != "false") exit 17
  }
' "$action_yml" || fail "action.yml input defaults mismatch"

echo "PASS: all github/setup unit tests passed"
