#!/usr/bin/env bash
set -euo pipefail

warm_socket="${FERRIS_WARM_SOCKET:-/run/ferris-warm/restore.sock}"
scratch_dir="${FERRIS_SCRATCH:-/scratch}"

if [[ -n "${FERRIS_JOB_NAME:-}" ]]; then
  job_name="${FERRIS_JOB_NAME//$'\r'/}"
  job_name="${job_name//$'\n'/}"
  export JOB_NAME="$job_name"
fi

workspace_subdir="${FERRIS_WORKSPACE_SUBDIR:-}"
workspace_subdir="${workspace_subdir//$'\r'/}"
workspace_subdir="${workspace_subdir//$'\n'/}"
while [[ "$workspace_subdir" == ./* ]]; do
  workspace_subdir="${workspace_subdir#./}"
done
workspace_subdir="${workspace_subdir%/}"
if [[ "$workspace_subdir" == "." ]]; then
  workspace_subdir=""
fi
if [[ -n "$workspace_subdir" ]]; then
  if [[ "$workspace_subdir" == /* || "$workspace_subdir" == ".." || "$workspace_subdir" == ../* || "$workspace_subdir" == */.. || "$workspace_subdir" == */../* ]]; then
    echo "::error::invalid workspace-subdir: $workspace_subdir"
    exit 1
  fi
fi

if [[ -n "${FERRIS_JOB_TYPE:-}" ]]; then
  if [[ -S "$warm_socket" ]]; then
    "$FERRIS_RUNNER" warm-restore --socket "$warm_socket" "$FERRIS_JOB_TYPE" \
      || echo "ferris: no generation for $FERRIS_JOB_TYPE, this job starts cold"
  elif [[ -n "${FERRIS_API_URL:-}" ]]; then
    JOB_NAME="${JOB_NAME:-$GITHUB_JOB}" \
      REPO_URL="${REPO_URL:-${GITHUB_SERVER_URL%/}/$GITHUB_REPOSITORY}" \
      sudo -E "$FERRIS_RUNNER" job-warm "$FERRIS_JOB_TYPE" \
      || echo "ferris: no generation for $FERRIS_JOB_TYPE, this job starts cold"
  fi
fi

expected_repo_root="${GITHUB_WORKSPACE%/}"
expected_workspace="$expected_repo_root"
if [[ -n "$workspace_subdir" ]]; then
  expected_workspace="${expected_repo_root}/${workspace_subdir}"
fi

generation=$(cat "${scratch_dir}/workspace" 2>/dev/null || true)
if [[ -n "$generation" && "${generation%/}" != "$expected_workspace" ]]; then
  echo "::error::the warm generation was analyzed in $generation, not in $expected_workspace"
  exit 1
fi

generation_repo_root=$(cat "${scratch_dir}/repo_root" 2>/dev/null || true)
if [[ -n "$generation" && -n "$workspace_subdir" && -z "$generation_repo_root" ]]; then
  echo "::error::the warm generation for sub-workspace $workspace_subdir has no repo_root metadata; refusing to check out inside the sub-workspace"
  exit 1
fi
if [[ -n "$generation_repo_root" && "${generation_repo_root%/}" != "$expected_repo_root" ]]; then
  echo "::error::the warm generation was checked out in $generation_repo_root, not in $expected_repo_root"
  exit 1
fi

ferris_shell=$(FERRIS_WORKSPACE="$GITHUB_WORKSPACE" "$FERRIS_RUNNER" prepare)
eval "$ferris_shell"
echo "workspace=$PWD" >> "$GITHUB_OUTPUT"
