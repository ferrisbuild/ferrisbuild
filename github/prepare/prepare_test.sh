#!/usr/bin/env bash
set -euo pipefail

script="$FERRIS_PREPARE_SCRIPT"
action_yml="$FERRIS_PREPARE_ACTION_YML"
tmp="$(mktemp -d)"
helper_pid=""
cleanup() {
  if [[ -n "$helper_pid" ]]; then
    kill "$helper_pid" 2>/dev/null || true
    wait "$helper_pid" 2>/dev/null || true
  fi
  rm -rf "$tmp"
}
trap cleanup EXIT

grep -q 'prepare.sh' "$action_yml"
grep -q 'warm-socket' "$action_yml"
grep -q 'job-name' "$action_yml"
grep -q 'workspace-subdir' "$action_yml"

mkdir -p "$tmp/bin" "$tmp/ws" "$tmp/scratch"

cat > "$tmp/bin/sudo" <<'EOF'
#!/usr/bin/env bash
echo "SUDO_CALLED $*" >> "$TEST_LOG"
shift
"$@"
EOF
chmod +x "$tmp/bin/sudo"

cat > "$tmp/bin/ferris-runner" <<'EOF'
#!/usr/bin/env bash
echo "RUNNER_CALLED $*" >> "$TEST_LOG"
if [[ "${1:-}" == "warm-restore" ]]; then
  printf '%s\n' "$FAKE_GENERATION_WS" > "$FERRIS_SCRATCH/workspace"
  if [[ -n "${FAKE_GENERATION_REPO_ROOT:-}" ]]; then
    printf '%s\n' "$FAKE_GENERATION_REPO_ROOT" > "$FERRIS_SCRATCH/repo_root"
  else
    rm -f "$FERRIS_SCRATCH/repo_root"
  fi
  exit 0
fi
if [[ "${1:-}" == "job-warm" ]]; then
  echo "JOB_WARM_ENV JOB_NAME=${JOB_NAME:-} REPO_URL=${REPO_URL:-}" >> "$TEST_LOG"
  exit 0
fi
if [[ "${1:-}" == "prepare" ]]; then
  echo "PREPARE_ENV JOB_NAME=${JOB_NAME:-} FERRIS_WORKSPACE=${FERRIS_WORKSPACE:-}" >> "$TEST_LOG"
  printf 'cd "%s"\n' "$FERRIS_WORKSPACE"
  exit 0
fi
exit 1
EOF
chmod +x "$tmp/bin/ferris-runner"

printf 'dummy-token\n' > "$tmp/helper.token"
chmod 0400 "$tmp/helper.token"
"$FERRIS_REAL_RUNNER" warm-helper \
  --socket "$tmp/restore.sock" \
  --repo "https://github.com/org/repo" \
  --token-file "$tmp/helper.token" \
  --exit-after-restore >/dev/null 2>&1 &
helper_pid=$!

for _ in $(seq 1 100); do
  if [[ -S "$tmp/restore.sock" ]]; then
    break
  fi
  sleep 0.05
done
[[ -S "$tmp/restore.sock" ]]

log_sidecar="$tmp/sidecar.log"
out_sidecar="$tmp/sidecar.out"
TEST_LOG="$log_sidecar" \
  FAKE_GENERATION_WS="$tmp/ws" \
  PATH="$tmp/bin:$PATH" \
  FERRIS_RUNNER="$tmp/bin/ferris-runner" \
  FERRIS_JOB_TYPE="react" \
  FERRIS_WARM_SOCKET="$tmp/restore.sock" \
  FERRIS_SCRATCH="$tmp/scratch" \
  FERRIS_API_URL="https://rbe.example.test" \
  GITHUB_WORKSPACE="$tmp/ws" \
  GITHUB_OUTPUT="$out_sidecar" \
  bash "$script"

if grep -q 'SUDO_CALLED' "$log_sidecar"; then
  echo "expected sidecar mode to never invoke sudo" >&2
  cat "$log_sidecar" >&2
  exit 1
fi
grep -q "RUNNER_CALLED warm-restore --socket $tmp/restore.sock react" "$log_sidecar"
grep -q 'RUNNER_CALLED prepare' "$log_sidecar"
grep -q "^workspace=$tmp/ws$" "$out_sidecar"

rm -f "$tmp/scratch/workspace"
log_mismatch="$tmp/mismatch.log"
out_mismatch="$tmp/mismatch.out"
if TEST_LOG="$log_mismatch" \
  FAKE_GENERATION_WS="/other/workspace" \
  PATH="$tmp/bin:$PATH" \
  FERRIS_RUNNER="$tmp/bin/ferris-runner" \
  FERRIS_JOB_TYPE="react" \
  FERRIS_WARM_SOCKET="$tmp/restore.sock" \
  FERRIS_SCRATCH="$tmp/scratch" \
  GITHUB_WORKSPACE="$tmp/ws" \
  GITHUB_OUTPUT="$out_mismatch" \
  bash "$script" > "$tmp/mismatch.stdout" 2>&1; then
  echo "expected workspace mismatch to fail" >&2
  exit 1
fi
grep -q '::error::the warm generation was analyzed in /other/workspace' "$tmp/mismatch.stdout"

kill "$helper_pid" 2>/dev/null || true
wait "$helper_pid" 2>/dev/null || true
helper_pid=""
rm -f "$tmp/restore.sock" "$tmp/scratch/workspace"
log_legacy="$tmp/legacy.log"
out_legacy="$tmp/legacy.out"
TEST_LOG="$log_legacy" \
  PATH="$tmp/bin:$PATH" \
  FERRIS_RUNNER="$tmp/bin/ferris-runner" \
  FERRIS_JOB_TYPE="react" \
  FERRIS_WARM_SOCKET="$tmp/restore.sock" \
  FERRIS_SCRATCH="$tmp/scratch" \
  FERRIS_API_URL="https://rbe.example.test" \
  GITHUB_JOB="build-react" \
  GITHUB_SERVER_URL="https://github.com" \
  GITHUB_REPOSITORY="org/repo" \
  GITHUB_WORKSPACE="$tmp/ws" \
  GITHUB_OUTPUT="$out_legacy" \
  bash "$script"

grep -q "SUDO_CALLED -E $tmp/bin/ferris-runner job-warm react" "$log_legacy"
grep -q 'JOB_WARM_ENV JOB_NAME=build-react REPO_URL=https://github.com/org/repo' "$log_legacy"
grep -q "^workspace=$tmp/ws$" "$out_legacy"

log_cold="$tmp/cold.log"
out_cold="$tmp/cold.out"
TEST_LOG="$log_cold" \
  PATH="$tmp/bin:$PATH" \
  FERRIS_RUNNER="$tmp/bin/ferris-runner" \
  FERRIS_JOB_TYPE="" \
  FERRIS_WARM_SOCKET="$tmp/restore.sock" \
  FERRIS_SCRATCH="$tmp/scratch" \
  FERRIS_API_URL="https://rbe.example.test" \
  GITHUB_WORKSPACE="$tmp/ws" \
  GITHUB_OUTPUT="$out_cold" \
  bash "$script"

if grep -qE 'SUDO_CALLED|warm-restore|job-warm' "$log_cold"; then
  echo "expected cold mode to skip restore" >&2
  cat "$log_cold" >&2
  exit 1
fi
grep -q 'RUNNER_CALLED prepare' "$log_cold"
grep -q "^workspace=$tmp/ws$" "$out_cold"

"$FERRIS_REAL_RUNNER" warm-helper \
  --socket "$tmp/restore.sock" \
  --repo "https://github.com/org/repo" \
  --token-file "$tmp/helper.token" \
  --exit-after-restore >/dev/null 2>&1 &
helper_pid=$!
for _ in $(seq 1 100); do
  if [[ -S "$tmp/restore.sock" ]]; then
    break
  fi
  sleep 0.05
done
[[ -S "$tmp/restore.sock" ]]

log_subdir="$tmp/subdir.log"
out_subdir="$tmp/subdir.out"
TEST_LOG="$log_subdir" \
  FAKE_GENERATION_WS="$tmp/ws/e2e/react" \
  FAKE_GENERATION_REPO_ROOT="$tmp/ws" \
  PATH="$tmp/bin:$PATH" \
  FERRIS_RUNNER="$tmp/bin/ferris-runner" \
  FERRIS_JOB_TYPE="warm-react" \
  FERRIS_JOB_NAME="warm-react" \
  FERRIS_WORKSPACE_SUBDIR="e2e/react" \
  FERRIS_WARM_SOCKET="$tmp/restore.sock" \
  FERRIS_SCRATCH="$tmp/scratch" \
  GITHUB_JOB="test" \
  GITHUB_WORKSPACE="$tmp/ws" \
  GITHUB_OUTPUT="$out_subdir" \
  bash "$script"

grep -q "RUNNER_CALLED warm-restore --socket $tmp/restore.sock warm-react" "$log_subdir"
grep -q "PREPARE_ENV JOB_NAME=warm-react FERRIS_WORKSPACE=$tmp/ws" "$log_subdir"
grep -q "^workspace=$tmp/ws$" "$out_subdir"

if TEST_LOG="$tmp/subdir_bad_ws.log" \
  FAKE_GENERATION_WS="$tmp/ws/e2e/other" \
  FAKE_GENERATION_REPO_ROOT="$tmp/ws" \
  PATH="$tmp/bin:$PATH" \
  FERRIS_RUNNER="$tmp/bin/ferris-runner" \
  FERRIS_JOB_TYPE="warm-react" \
  FERRIS_WORKSPACE_SUBDIR="e2e/react" \
  FERRIS_WARM_SOCKET="$tmp/restore.sock" \
  FERRIS_SCRATCH="$tmp/scratch" \
  GITHUB_WORKSPACE="$tmp/ws" \
  GITHUB_OUTPUT="$tmp/subdir_bad_ws.out" \
  bash "$script" > "$tmp/subdir_bad_ws.stdout" 2>&1; then
  echo "expected sub-workspace mismatch to fail" >&2
  exit 1
fi
grep -q "not in $tmp/ws/e2e/react" "$tmp/subdir_bad_ws.stdout"

if TEST_LOG="$tmp/subdir_bad_rr.log" \
  FAKE_GENERATION_WS="$tmp/ws/e2e/react" \
  FAKE_GENERATION_REPO_ROOT="/other/root" \
  PATH="$tmp/bin:$PATH" \
  FERRIS_RUNNER="$tmp/bin/ferris-runner" \
  FERRIS_JOB_TYPE="warm-react" \
  FERRIS_WORKSPACE_SUBDIR="e2e/react" \
  FERRIS_WARM_SOCKET="$tmp/restore.sock" \
  FERRIS_SCRATCH="$tmp/scratch" \
  GITHUB_WORKSPACE="$tmp/ws" \
  GITHUB_OUTPUT="$tmp/subdir_bad_rr.out" \
  bash "$script" > "$tmp/subdir_bad_rr.stdout" 2>&1; then
  echo "expected repo_root mismatch to fail" >&2
  exit 1
fi
grep -q '::error::the warm generation was checked out in /other/root' "$tmp/subdir_bad_rr.stdout"

if TEST_LOG="$tmp/subdir_missing_rr.log" \
  FAKE_GENERATION_WS="$tmp/ws/e2e/react" \
  FAKE_GENERATION_REPO_ROOT="" \
  PATH="$tmp/bin:$PATH" \
  FERRIS_RUNNER="$tmp/bin/ferris-runner" \
  FERRIS_JOB_TYPE="warm-react" \
  FERRIS_WORKSPACE_SUBDIR="e2e/react" \
  FERRIS_WARM_SOCKET="$tmp/restore.sock" \
  FERRIS_SCRATCH="$tmp/scratch" \
  GITHUB_WORKSPACE="$tmp/ws" \
  GITHUB_OUTPUT="$tmp/subdir_missing_rr.out" \
  bash "$script" > "$tmp/subdir_missing_rr.stdout" 2>&1; then
  echo "expected missing repo_root for sub-workspace to fail" >&2
  exit 1
fi
grep -q '::error::the warm generation for sub-workspace e2e/react has no repo_root metadata' "$tmp/subdir_missing_rr.stdout"
if grep -q 'RUNNER_CALLED prepare' "$tmp/subdir_missing_rr.log"; then
  echo "expected prepare to not run when repo_root metadata is missing" >&2
  exit 1
fi

for bad_subdir in "../escape" "/etc/passwd" "e2e/../escape" ".."; do
  if TEST_LOG="$tmp/bad_subdir.log" \
    PATH="$tmp/bin:$PATH" \
    FERRIS_RUNNER="$tmp/bin/ferris-runner" \
    FERRIS_JOB_TYPE="" \
    FERRIS_WORKSPACE_SUBDIR="$bad_subdir" \
    FERRIS_SCRATCH="$tmp/scratch" \
    GITHUB_WORKSPACE="$tmp/ws" \
    GITHUB_OUTPUT="$tmp/bad_subdir.out" \
    bash "$script" > "$tmp/bad_subdir.stdout" 2>&1; then
    echo "expected invalid workspace-subdir '$bad_subdir' to fail" >&2
    exit 1
  fi
  grep -q '::error::invalid workspace-subdir:' "$tmp/bad_subdir.stdout"
done
