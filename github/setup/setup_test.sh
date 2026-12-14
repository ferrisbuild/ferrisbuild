#!/usr/bin/env bash
set -euo pipefail

setup_script="${FERRIS_SETUP_SCRIPT:?FERRIS_SETUP_SCRIPT is required}"
action_yml="${FERRIS_SETUP_ACTION_YML:?FERRIS_SETUP_ACTION_YML is required}"

work_root="$(mktemp -d "${TEST_TMPDIR:-/tmp}/ferris-setup-test.XXXXXX")"
trap 'rm -rf "$work_root"' EXIT

fake_cli="${work_root}/ferris-cli"
cat > "$fake_cli" <<'EOF'
#!/usr/bin/env bash
echo ok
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
    "GITHUB_REF_NAME=main" \
    "GITHUB_SERVER_URL=https://github.com" \
    "GITHUB_REPOSITORY=xangcastle/rules_vite" \
    "GITHUB_SHA=deadbeef1234" \
    "GITHUB_RUN_ID=9001" \
    "GITHUB_JOB=test" \
    "ACTIONS_ID_TOKEN_REQUEST_URL=http://127.0.0.1:9/oidc" \
    "ACTIONS_ID_TOKEN_REQUEST_TOKEN=secret-req-token" \
    "FERRIS_SETUP_TENANT=gh-rules-vite" \
    "FERRIS_SETUP_GRPC_ENDPOINT=grpcs://rbe-grpc.example.com:443" \
    "FERRIS_SETUP_BES_URL=https://rbe.example.com" \
    "FERRIS_SETUP_AUDIENCE=" \
    "FERRIS_SETUP_VERSION=" \
    "FERRIS_SETUP_SHA256=" \
    "FERRIS_SETUP_RELEASE_REPO=ferrisbuild/ferrisrbe" \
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
assert_file_contains "$last_rc" "common --build_metadata=REPO_URL=https://github.com/xangcastle/rules_vite" "default-bes-only repo_url"
assert_file_contains "$last_rc" "common --build_metadata=BRANCH_NAME=main" "default-bes-only branch"
assert_file_contains "$last_rc" "common --build_metadata=COMMIT_SHA=deadbeef1234" "default-bes-only sha"
assert_file_contains "$last_rc" "common --build_metadata=GITHUB_RUN_ID=9001" "default-bes-only run_id"
assert_file_contains "$last_rc" "common --build_metadata=JOB_NAME=test" "default-bes-only job"
assert_file_not_contains "$last_rc" "--remote_cache" "default-bes-only no remote_cache"
assert_file_not_contains "$last_rc" "--remote_instance_name" "default-bes-only no remote_instance_name"
assert_file_not_contains "$last_rc" "--remote_executor" "default-bes-only no remote_executor"
assert_file_contains "$last_out" "enabled=true" "default-bes-only enabled"
assert_file_contains "$last_out" "builds-url=https://rbe.example.com/builds?tenant=gh-rules-vite&commit=deadbeef1234" "default-bes-only builds-url"
assert_file_contains "$last_summary" "https://rbe.example.com/builds?tenant=gh-rules-vite&commit=deadbeef1234" "default-bes-only summary"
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
assert_file_not_contains "$last_rc" "--remote_executor" "cache-only no remote_executor"
assert_file_not_contains "$last_rc" "--bes_backend" "cache-only no bes_backend"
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
assert_file_not_contains "$last_rc" "--remote_executor" "cache-and-bes no remote_executor"
assert_file_contains "$last_rc" "common --bes_backend=grpcs://rbe-grpc.example.com:443" "cache-and-bes bes_backend"
assert_file_contains "$last_rc" "common --bes_instance_name=gh-rules-vite" "cache-and-bes bes_instance_name"
assert_file_contains "$last_rc" "common --bes_results_url=https://rbe.example.com/builds/" "cache-and-bes bes_results_url"
assert_file_contains "$last_rc" "common --build_metadata=COMMIT_SHA=deadbeef1234" "cache-and-bes metadata"
assert_file_contains "$last_out" "enabled=true" "cache-and-bes enabled"
assert_file_contains "$last_out" "builds-url=https://rbe.example.com/builds?tenant=gh-rules-vite&commit=deadbeef1234" "cache-and-bes builds-url"
assert_file_contains "$last_summary" "https://rbe.example.com/builds?tenant=gh-rules-vite&commit=deadbeef1234" "cache-and-bes summary"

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
assert_file_contains "$last_summary" "https://rbe.example.com/builds?tenant=gh-rules-vite&commit=deadbeef1234" "all-three-pr summary"

run_setup "bes-no-summary" \
  "FERRIS_SETUP_BES=true" \
  "FERRIS_SETUP_REMOTE_CACHE=false" \
  "FERRIS_SETUP_REMOTE_EXEC=false" \
  "FERRIS_SETUP_WRITE_SUMMARY=false"
assert_eq "$last_status" "0" "bes-no-summary exit"
assert_file_contains "$last_out" "builds-url=https://rbe.example.com/builds?tenant=gh-rules-vite&commit=deadbeef1234" "bes-no-summary builds-url"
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

for bad_case in \
  "bad-bes:FERRIS_SETUP_BES=yes" \
  "bad-cache:FERRIS_SETUP_REMOTE_CACHE=1" \
  "bad-exec-empty:FERRIS_SETUP_REMOTE_EXEC=" \
  "bad-summary:FERRIS_SETUP_WRITE_SUMMARY=maybe"; do
  name="${bad_case%%:*}"
  kv="${bad_case#*:}"
  run_setup "$name" "$kv"
  assert_eq "$last_status" "1" "${name} exit"
  assert_file_contains "$last_stdout" "::error::" "${name} error annotation"
done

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
assert_file_contains "$last_out" "builds-url=https://app.ferris.build/builds?tenant=gh-rules-vite&commit=deadbeef1234" "single-host-default builds-url"
assert_file_contains "$last_summary" "https://app.ferris.build/builds?tenant=gh-rules-vite&commit=deadbeef1234" "single-host-default summary"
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
  "FERRIS_SETUP_REMOTE_EXEC=true"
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

assert_file_contains "$action_yml" 'exec bash "${GITHUB_ACTION_PATH}/setup.sh"' "action.yml invokes setup.sh"
assert_file_contains "$action_yml" "FERRIS_SETUP_BES:" "action.yml wires bes"
assert_file_contains "$action_yml" "FERRIS_SETUP_REMOTE_CACHE:" "action.yml wires remote-cache"
assert_file_contains "$action_yml" "FERRIS_SETUP_REMOTE_EXEC:" "action.yml wires remote-execution"

awk '
  /^  grpc-endpoint:$/ { block="grpc-endpoint"; next }
  /^  bes:$/ { block="bes"; next }
  /^  remote-cache:$/ { block="remote-cache"; next }
  /^  remote-execution:$/ { block="remote-execution"; next }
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
  }
' "$action_yml" || fail "action.yml input defaults mismatch"

echo "PASS: all github/setup unit tests passed"
