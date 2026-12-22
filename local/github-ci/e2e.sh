#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$here/../workspace.sh"
repo=$ferris_workspace
state="${FERRIS_GITHUB_CI_E2E_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/ferrisbuild-github-ci-e2e}"
gh_port=18291
k8s_port=18292
grpc_port=19294
http_port=18288
container="ferrisbuild-github-ci-e2e-server"
runner_image="ghcr.io/ferrisbuild/ferris-ci-runner:latest"
server_image="ghcr.io/ferrisbuild/ferris-server:latest"
webhook_secret="local-e2e-webhook-secret"
tenant="gh-acme-repo"
unset CONTAINERS_CONF

bzl() {
  (cd "$repo" && COSMOS_REMOTE=off bazel "$1" --noenable_platform_specific_config "${@:2}")
}

cleanup() {
  if [[ -n "${mock_pid:-}" ]]; then
    kill "$mock_pid" 2>/dev/null || true
  fi
  if [[ -z "${KEEP:-}" ]]; then
    podman logs "$container" >"$state/server.log" 2>&1 || true
    podman rm -f "$container" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

failed=0
check() {
  local name=$1 got=$2 want=$3
  if [[ "$got" == "$want" ]]; then
    echo "PASS $name"
  else
    echo "FAIL $name: got '$got', want '$want'"
    failed=1
  fi
}

rm -rf "$state"
mkdir -p "$state/conf" "$state/kube" "$state/data" "$state/repo-work"

git init -q --bare "$state/repo.git"
git init -q "$state/repo-work"
git -C "$state/repo-work" config user.name "Local E2E"
git -C "$state/repo-work" config user.email "e2e@example.test"
printf 'hello native ci\n' > "$state/repo-work/README.txt"
git -C "$state/repo-work" add README.txt
git -C "$state/repo-work" commit -q -m "initial"
sha_ok="$(git -C "$state/repo-work" rev-parse HEAD)"
git -C "$state/repo-work" push -q "$state/repo.git" HEAD:refs/heads/main
git -C "$state/repo-work" push -q "$state/repo.git" HEAD:refs/pull/10/head
git -C "$state/repo-work" push -q "$state/repo.git" HEAD:refs/pull/11/head
git -C "$state/repo-work" push -q "$state/repo.git" HEAD:refs/pull/12/head
printf 'macos test\n' >> "$state/repo-work/README.txt"
git -C "$state/repo-work" commit -aqm "macos config commit"
sha_macos="$(git -C "$state/repo-work" rev-parse HEAD)"
git -C "$state/repo-work" push -q "$state/repo.git" HEAD:refs/heads/macos-test

openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout "$state/kube-server.key" \
  -out "$state/kube/ca.crt" \
  -days 1 \
  -subj "/CN=host.containers.internal" \
  -addext "subjectAltName=DNS:host.containers.internal,IP:127.0.0.1" \
  >/dev/null 2>&1
printf 'fake-k8s-sa-token' > "$state/kube/token"
printf 'gitlab' > "$state/kube/namespace"

openssl genrsa -out "$state/conf/github-app.pem" 2048 >/dev/null 2>&1
printf '12345' > "$state/conf/app-id"
printf '%s' "$webhook_secret" > "$state/conf/webhook-secret"
openssl rand -hex 32 > "$state/conf/ci-token.key"

cat > "$state/conf/pod-template.json" <<'JSON'
{
  "apiVersion": "v1",
  "kind": "Pod",
  "metadata": {
    "labels": {
      "app": "ferris-oss-ci"
    }
  },
  "spec": {
    "containers": [
      {
        "name": "runner",
        "image": "ghcr.io/ferrisbuild/ferris-ci-runner:latest",
        "args": ["/usr/local/bin/ferris-ci-entrypoint"],
        "env": [
          {"name": "FERRIS_ENDPOINT", "value": "grpcs://rbe.example.test:443"},
          {"name": "FERRIS_BES_RESULTS_URL", "value": "https://app.example.test/builds"}
        ]
      }
    ]
  }
}
JSON

cat > "$state/conf/pools.json" <<JSON
{
  "oss-github-ci": {
    "namespace": "ferris-oss-ci",
    "allowed_images": ["$runner_image"],
    "isolated_quota": 4
  }
}
JSON

cat > "$state/conf/github-oidc.json" <<JSON
{
  "issuer": "http://host.containers.internal:$gh_port/oidc",
  "audience": "https://rbe.example.test",
  "repos": [
    {
      "tenant": "$tenant",
      "repository_id": "12345",
      "repository_owner_id": "67890",
      "default_branch": "main",
      "public_bes": true,
      "allowed_workflow_ref_prefixes": ["acme/repo/.github/workflows/ci.yml@"],
      "native_ci": {
        "enabled": true,
        "pool": "oss-github-ci",
        "allowed_images": {
          "default": "$runner_image"
        },
        "default_image": "default",
        "max_concurrent_runs": 4,
        "max_concurrent_jobs": 4,
        "max_jobs_per_run": 8,
        "max_job_timeout_secs": 300,
        "scheduling_timeout_secs": 60,
        "fork_policy": "trusted_only",
        "allow_warm_main": false
      }
    }
  ]
}
JSON

if [[ -z "$ferris" ]]; then
  bzl run --extra_toolchains=@llvm_toolchains//:all "//oci:server.arm64.image.load" >"$state/build-server.log" 2>&1
  bzl run --extra_toolchains=@llvm_toolchains//:all "//oci:ci-runner.arm64.image.load" >"$state/build-runner.log" 2>&1
else
  bzl run "${ferris}//oci:server.arm64.image.load" >"$state/build-server.log" 2>&1
  bzl run "${ferris}//oci:ci-runner.arm64.image.load" >"$state/build-runner.log" 2>&1
fi

python3 "$here/mock_services.py" \
  "$gh_port" "$k8s_port" \
  "$state/kube/ca.crt" "$state/kube-server.key" \
  "$state/repo.git" "$runner_image" \
  >"$state/mock.log" 2>&1 &
mock_pid=$!

for _ in $(seq 1 40); do
  if curl -sf "http://127.0.0.1:$gh_port/_state" >/dev/null 2>&1; then
    break
  fi
  sleep 0.25
done

python3 - "$gh_port" "$sha_ok" "$sha_macos" <<'PY'
import json, sys, urllib.request

gh_port, sha_ok, sha_macos = sys.argv[1:4]
yaml_ok = """version: 1
jobs:
  build:
    name: build
    steps:
      - name: verify-env
        run: |
          test "$(id -u)" = "1001"
          test -f README.txt
          grep -q "common --credential_helper=rbe.example.test=" "$FERRIS_BAZELRC"
          ! grep -q "credential_helper=/" "$FERRIS_BAZELRC"
          grep -q "build --bes_results_url=https://app.example.test/builds/" "$FERRIS_BAZELRC"
          ! grep -q "ferris_ci_v1." "$FERRIS_BAZELRC"
          echo "build ok"
  test:
    name: test
    needs: [build]
    steps:
      - name: test-step
        run: echo "dag downstream ok"
"""
yaml_fail = """version: 1
jobs:
  check:
    name: check
    steps:
      - name: leak-and-fail
        run: |
          echo "leaked=$FERRIS_CI_TOKEN"
          exit 2
"""
yaml_macos = """version: 1
jobs:
  darwin:
    platform: macos
    steps:
      - name: darwin
        run: echo nope
"""
payload = {
    "default_branch_sha": sha_ok,
    "yamls": {
        sha_ok: yaml_ok,
        sha_macos: yaml_macos,
    },
    "prs": {
        10: {"state": "open", "head": {"sha": sha_ok}},
        11: {"state": "open", "head": {"sha": sha_ok}},
        12: {"state": "open", "head": {"sha": sha_ok}},
    },
}
req = urllib.request.Request(
    f"http://127.0.0.1:{gh_port}/_control",
    data=json.dumps(payload).encode("utf-8"),
    headers={"Content-Type": "application/json"},
    method="POST",
)
urllib.request.urlopen(req).read()
PY

podman rm -f "$container" >/dev/null 2>&1 || true
podman run -d --name "$container" \
  -p "127.0.0.1:$grpc_port:$grpc_port" \
  -p "127.0.0.1:$http_port:$http_port" \
  -v "$state/conf:/conf:ro" \
  -v "$state/kube:/var/run/secrets/kubernetes.io/serviceaccount:ro" \
  -v "$state/data:/data" \
  -e RUST_LOG=info \
  -e FERRIS_BIND_ADDRESS=0.0.0.0 \
  -e FERRIS_PORT="$grpc_port" \
  -e FERRIS_HTTP_PORT="$http_port" \
  -e FERRIS_CACHE_DIR=/data/cache \
  -e FERRIS_BES_DATA_DIR=/data/bes \
  -e FERRIS_PUBLIC_CAS_DIR=/data/public-cas \
  -e FERRIS_GRPC_AUTH_ENABLED=true \
  -e FERRIS_AUTH_ENABLED=true \
  -e FERRIS_AUTH_STATIC_TOKENS=operator-token \
  -e FERRIS_GITHUB_OIDC_CONFIG=/conf/github-oidc.json \
  -e FERRIS_GITHUB_STATUS_ENABLED=true \
  -e FERRIS_GITHUB_APP_ID_FILE=/conf/app-id \
  -e FERRIS_GITHUB_APP_PRIVATE_KEY_FILE=/conf/github-app.pem \
  -e FERRIS_GITHUB_WEBHOOK_SECRET_FILE=/conf/webhook-secret \
  -e FERRIS_GITHUB_API_URL="http://host.containers.internal:$gh_port" \
  -e FERRIS_CI_TOKEN_KEY_FILE=/conf/ci-token.key \
  -e FERRIS_SANDBOX_POD_TEMPLATE=/conf/pod-template.json \
  -e FERRIS_SANDBOX_NAMESPACE=gitlab \
  -e FERRIS_SANDBOX_POOLS=/conf/pools.json \
  -e KUBERNETES_SERVICE_HOST=host.containers.internal \
  -e KUBERNETES_SERVICE_PORT="$k8s_port" \
  "$server_image" >/dev/null

for _ in $(seq 1 60); do
  if curl -sf "http://127.0.0.1:$http_port/readyz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

send_webhook() {
  local event=$1 delivery=$2 body=$3
  local sig
  sig="$(printf '%s' "$body" | openssl dgst -sha256 -hmac "$webhook_secret" | awk '{print $NF}')"
  curl -sf -o /dev/null -w '%{http_code}' \
    -X POST "http://127.0.0.1:$http_port/api/webhooks/github" \
    -H "Content-Type: application/json" \
    -H "X-GitHub-Event: $event" \
    -H "X-GitHub-Delivery: $delivery" \
    -H "X-Hub-Signature-256: sha256=$sig" \
    --data-raw "$body"
}

wait_for() {
  local expr=$1 timeout=${2:-45}
  local deadline=$((SECONDS + timeout))
  while (( SECONDS < deadline )); do
    if python3 - "$gh_port" "$expr" <<'PY'
import json, sys, urllib.request
gh_port, expr = sys.argv[1], sys.argv[2]
state = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{gh_port}/_state").read())
sys.exit(0 if eval(expr, {"state": state}) else 1)
PY
    then
      return 0
    fi
    sleep 1
  done
  return 1
}

wait_check() {
  local name=$1 expr=$2 timeout=${3:-45}
  if wait_for "$expr" "$timeout"; then
    check "$name" "0" "0"
  else
    check "$name" "timeout" "0"
  fi
}

code="$(send_webhook "push" "del-macos" "{\"ref\":\"refs/heads/main\",\"deleted\":false,\"after\":\"$sha_macos\",\"repository\":{\"full_name\":\"acme/repo\",\"id\":12345}}")"
check "webhook push macos accepted" "$code" "202"
wait_check "non-linux platform rejected with FerrisBuild / config error" \
  "any(s.get('context') == 'FerrisBuild / config' and s.get('state') == 'error' and 'linux/arm64' in s.get('description', '') for s in state['statuses'])" 20

code="$(send_webhook "pull_request" "del-pr10-open" "{\"action\":\"opened\",\"number\":10,\"repository\":{\"full_name\":\"acme/repo\",\"id\":12345},\"pull_request\":{\"number\":10,\"state\":\"open\",\"author_association\":\"CONTRIBUTOR\",\"user\":{\"login\":\"external\"},\"head\":{\"sha\":\"$sha_ok\"}}}")"
check "webhook external PR #10 accepted" "$code" "202"
wait_check "trusted_only holds external CONTRIBUTOR PR with approval Check Run" \
  "any(cr.get('name') == 'FerrisBuild / approval' and cr.get('conclusion') == 'action_required' for cr in state['check_runs'].values())" 20

check_run_id="$(python3 - "$gh_port" <<'PY'
import json, sys, urllib.request
state = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[1]}/_state").read())
for cid, cr in state["check_runs"].items():
    if cr.get("name") == "FerrisBuild / approval":
        print(cid)
        break
PY
)"

code="$(send_webhook "check_run" "del-pr10-deny" "{\"action\":\"requested_action\",\"requested_action\":{\"identifier\":\"approve_run\"},\"sender\":{\"login\":\"triager\"},\"repository\":{\"full_name\":\"acme/repo\",\"id\":12345},\"check_run\":{\"id\":$check_run_id,\"head_sha\":\"$sha_ok\",\"external_id\":\"ferris-approval:pr:10:$sha_ok\",\"pull_requests\":[],\"app\":{\"id\":12345}}}")"
check "denied triage check_run click accepted" "$code" "202"
sleep 4
patches_after_deny="$(python3 - "$gh_port" <<'PY'
import json, sys, urllib.request
state = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[1]}/_state").read())
print(len(state["check_run_patches"]))
PY
)"
check "denied non-write+ click does not mutate check_run actions" "$patches_after_deny" "0"

code="$(send_webhook "check_run" "del-pr10-approve" "{\"action\":\"requested_action\",\"requested_action\":{\"identifier\":\"approve_run\"},\"sender\":{\"login\":\"maintainer\"},\"repository\":{\"full_name\":\"acme/repo\",\"id\":12345},\"check_run\":{\"id\":$check_run_id,\"head_sha\":\"$sha_ok\",\"external_id\":\"ferris-approval:pr:10:$sha_ok\",\"pull_requests\":[],\"app\":{\"id\":12345}}}")"
check "write+ check_run approval accepted" "$code" "202"
code="$(send_webhook "check_run" "del-pr10-approve-dup" "{\"action\":\"requested_action\",\"requested_action\":{\"identifier\":\"approve_run\"},\"sender\":{\"login\":\"maintainer\"},\"repository\":{\"full_name\":\"acme/repo\",\"id\":12345},\"check_run\":{\"id\":$check_run_id,\"head_sha\":\"$sha_ok\",\"external_id\":\"ferris-approval:pr:10:$sha_ok\",\"pull_requests\":[],\"app\":{\"id\":12345}}}")"
check "duplicate check_run approval accepted" "$code" "202"

wait_check "ci-runner container executed DAG build -> test to success" \
  "any(s.get('context') == 'FerrisBuild / test' and s.get('state') == 'success' for s in state['statuses'])" 60

pr10_patch_ok="$(python3 - "$gh_port" "$check_run_id" <<'PY'
import json, sys, urllib.request
state = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[1]}/_state").read())
cr = state["check_runs"][sys.argv[2]]
print("ok" if cr.get("conclusion") == "success" and cr.get("actions") == [] else "bad")
PY
)"
check "approval check_run patched to success with empty actions" "$pr10_patch_ok" "ok"

python3 - "$gh_port" "$sha_ok" <<'PY'
import json, sys, urllib.request
gh_port, sha_ok = sys.argv[1:3]
yaml_fail = """version: 1
jobs:
  check:
    name: check
    steps:
      - name: leak-and-fail
        run: |
          echo "leaked=$FERRIS_CI_TOKEN"
          exit 2
"""
req = urllib.request.Request(
    f"http://127.0.0.1:{gh_port}/_control",
    data=json.dumps({"yamls": {sha_ok: yaml_fail}}).encode("utf-8"),
    headers={"Content-Type": "application/json"},
    method="POST",
)
urllib.request.urlopen(req).read()
PY

code="$(send_webhook "pull_request" "del-pr11-open" "{\"action\":\"opened\",\"number\":11,\"repository\":{\"full_name\":\"acme/repo\",\"id\":12345},\"pull_request\":{\"number\":11,\"state\":\"open\",\"author_association\":\"NONE\",\"user\":{\"login\":\"external\"},\"head\":{\"sha\":\"$sha_ok\"}}}")"
check "webhook external PR #11 accepted" "$code" "202"
sleep 4
code="$(send_webhook "pull_request" "del-pr11-label" "{\"action\":\"labeled\",\"number\":11,\"label\":{\"name\":\"ferris:run\"},\"sender\":{\"login\":\"triager\"},\"repository\":{\"full_name\":\"acme/repo\",\"id\":12345},\"pull_request\":{\"number\":11,\"state\":\"open\",\"author_association\":\"NONE\",\"user\":{\"login\":\"external\"},\"head\":{\"sha\":\"$sha_ok\"}}}")"
check "triage+ ferris:run label webhook accepted" "$code" "202"

wait_check "failed container step reported failure status" \
  "any(s.get('context') == 'FerrisBuild / check' and s.get('state') == 'failure' for s in state['statuses'])" 60

label_deleted="$(python3 - "$gh_port" <<'PY'
import json, sys, urllib.request
state = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[1]}/_state").read())
print("yes" if any(d["pr"] == "11" and d["label"] == "ferris:run" for d in state["deleted_labels"]) else "no")
PY
)"
check "ferris:run label immediately deleted on approval" "$label_deleted" "yes"

tail_query_ok="$(python3 - "$gh_port" <<'PY'
import json, sys, urllib.request
state = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[1]}/_state").read())
qs = state["pod_log_queries"]
ok = len(qs) > 0 and all("tailLines" in q and "tailBytes" not in q for q in qs)
print("ok" if ok else f"bad:{qs}")
PY
)"
check "pod log capture used Kubernetes tailLines without tailBytes" "$tail_query_ok" "ok"

api_log_ok="$(python3 - "$http_port" "$tenant" <<'PY'
import json, sys, urllib.request
http_port, tenant = sys.argv[1:3]
resp = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{http_port}/api/ci-jobs?tenant={tenant}&job=check").read())
jobs = resp.get("jobs", [])
if not jobs:
    print("no-jobs")
    sys.exit(0)
job = jobs[0]
if job.get("status") != "failed" or job.get("exit_code") != 2 or not job.get("has_log") or not job.get("log_url"):
    print(f"bad-job:{job}")
    sys.exit(0)
with urllib.request.urlopen(f"http://127.0.0.1:{http_port}{job['log_url']}") as log_resp:
    ctype = log_resp.headers.get("Content-Type", "")
    nosniff = log_resp.headers.get("X-Content-Type-Options", "")
    text = log_resp.read().decode("utf-8")
ok = (
    "text/plain" in ctype
    and nosniff.lower() == "nosniff"
    and "[MASKED]" in text
    and "ferris_ci_v1." not in text
)
print("ok" if ok else f"bad-log:{ctype}|{nosniff}|{text[:120]}")
PY
)"
check "GET /api/ci-jobs + redacted /log endpoint verified" "$api_log_ok" "ok"

code="$(send_webhook "pull_request" "del-pr12-open" "{\"action\":\"opened\",\"number\":12,\"repository\":{\"full_name\":\"acme/repo\",\"id\":12345},\"pull_request\":{\"number\":12,\"state\":\"open\",\"author_association\":\"NONE\",\"user\":{\"login\":\"external\"},\"head\":{\"sha\":\"$sha_ok\"}}}")"
check "webhook unapproved PR #12 accepted" "$code" "202"
sleep 4
pods_before_unapproved_rerun="$(python3 - "$gh_port" <<'PY'
import json, sys, urllib.request
state = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[1]}/_state").read())
print(state["pods"])
PY
)"
statuses_before_unapproved_rerun="$(python3 - "$gh_port" <<'PY'
import json, sys, urllib.request
state = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{sys.argv[1]}/_state").read())
print(len(state["statuses"]))
PY
)"
code="$(send_webhook "issue_comment" "del-pr12-rerun-unapproved" "{\"action\":\"created\",\"sender\":{\"login\":\"maintainer\"},\"repository\":{\"full_name\":\"acme/repo\",\"id\":12345},\"issue\":{\"number\":12,\"pull_request\":{\"url\":\"https://api.github.test/pulls/12\"}},\"comment\":{\"body\":\"/ferris rerun\"}}")"
check "unapproved PR /ferris rerun webhook accepted" "$code" "202"
sleep 4
unapproved_rerun_noop="$(python3 - "$gh_port" "$pods_before_unapproved_rerun" "$statuses_before_unapproved_rerun" <<'PY'
import json, sys, urllib.request
gh_port, before_pods, before_statuses = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
state = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{gh_port}/_state").read())
print("ok" if state["pods"] == before_pods and len(state["statuses"]) == before_statuses else f"mutated:pods={state['pods']}/{before_pods},statuses={len(state['statuses'])}/{before_statuses}")
PY
)"
check "unapproved PR #12 /ferris rerun creates 0 pods and 0 statuses" "$unapproved_rerun_noop" "ok"
code="$(send_webhook "issue_comment" "del-pr11-rerun-approved" "{\"action\":\"created\",\"sender\":{\"login\":\"maintainer\"},\"repository\":{\"full_name\":\"acme/repo\",\"id\":12345},\"issue\":{\"number\":11,\"pull_request\":{\"url\":\"https://api.github.test/pulls/11\"}},\"comment\":{\"body\":\"/ferris rerun\"}}")"
check "approved PR /ferris rerun webhook accepted" "$code" "202"

wait_check "/ferris rerun on approved PR #11 incremented attempt to 2" \
  "any(s.get('context') == 'FerrisBuild / check' and 'attempt=2' in s.get('target_url', '') for s in state['statuses'])" 30

metrics_ok="$(python3 - "$http_port" <<'PY'
import sys, urllib.request
req = urllib.request.Request(
    f"http://127.0.0.1:{sys.argv[1]}/metrics",
    headers={"Authorization": "Bearer operator-token"},
)
text = urllib.request.urlopen(req).read().decode("utf-8")
required = [
    "rbe_github_ci_runs_total",
    "rbe_github_ci_jobs_total",
    "rbe_github_ci_active_jobs",
    "rbe_github_ci_deliveries_total",
    "rbe_github_ci_approvals_total",
]
missing = [m for m in required if m not in text]
print("ok" if not missing else f"missing:{missing}")
PY
)"
check "Prometheus exposes native GitHub CI metrics" "$metrics_ok" "ok"

exit "$failed"
