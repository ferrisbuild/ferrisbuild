#!/usr/bin/env bash
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$here/../workspace.sh"
repo=$ferris_workspace
bzl() { (cd "$repo" && COSMOS_REMOTE=off bazel "$1" --noenable_platform_specific_config "${@:2}"); }
state="${FERRIS_DOWNLOADER_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/ferrisbuild-downloader}"
issuer_port=18190
grpc_port=19894
http_port=18888
container=ferrisbuild-downloader-server
issuer="http://host.containers.internal:$issuer_port/github"
unset CONTAINERS_CONF
audience="https://rbe.example.com"
tenant=gh-example-repo
allowed_hosts="repo1.maven.org,registry.npmjs.org,github.com,objects.githubusercontent.com,release-assets.githubusercontent.com,github-releases.githubusercontent.com,raw.githubusercontent.com,codeload.github.com,bcr.bazel.build,mirror.bazel.build,releases.bazel.build"

maven_url=https://repo1.maven.org/maven2/org/hamcrest/hamcrest-core/1.3/hamcrest-core-1.3.jar
npm_url=https://registry.npmjs.org/left-pad/-/left-pad-1.3.0.tgz
release_url=https://github.com/bazelbuild/bazel-skylib/releases/download/1.7.1/bazel-skylib-1.7.1.tar.gz
archive_url=https://github.com/bazelbuild/platforms/archive/refs/tags/0.0.10.tar.gz
raw_url=https://raw.githubusercontent.com/bazelbuild/bazel/7.4.0/LICENSE
foreign_url=https://www.gnu.org/licenses/gpl-3.0.txt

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

kill_bazel() {
  local pid
  pid=$(cat "$1/server/server.pid.txt" 2>/dev/null) && kill -9 "$pid" 2>/dev/null
}

stop() {
  for output_base in "$state"/ob-*; do
    kill_bazel "$output_base"
  done
  podman logs "$container" >"$state/server.log" 2>&1
  podman rm -f "$container" >/dev/null 2>&1 || true
  [[ -n "${issuer_pid:-}" ]] && kill "$issuer_pid" 2>/dev/null
}
trap stop EXIT

base64url() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }

sign_jwt() {
  local now header claims
  now=$(date +%s)
  header=$(printf '{"alg":"RS256","typ":"JWT","kid":"gh-e2e"}' | base64url)
  claims=$(printf '{"iss":"%s","aud":"%s","nbf":%d,"exp":%d,"repository_id":"1000001","repository_owner_id":"2000002","event_name":"%s","ref":"%s","job_workflow_ref":"example-org/example-repo/.github/workflows/ci.yml@%s","run_id":"9001"}' \
    "$issuer" "$audience" $((now - 10)) $((now + 3000)) "$1" "$2" "$2" | base64url)
  printf '%s.%s.%s' "$header" "$claims" \
    "$(printf '%s.%s' "$header" "$claims" | openssl dgst -sha256 -sign "$state/issuer.pem" -binary | base64url)"
}

write_policy() {
  cat >"$state/conf/github-oidc.json.tmp" <<EOF
{"issuer": "$issuer", "audience": "$audience", "repos": [{
  "tenant": "$tenant", "repository_id": "1000001", "repository_owner_id": "2000002",
  "default_branch": "main",
  "allowed_workflow_ref_prefixes": ["example-org/example-repo/.github/workflows/ci.yml@"],
  "max_cas_bytes": 1073741824,
  "allow_remote_downloader": $1}]}
EOF
  mv "$state/conf/github-oidc.json.tmp" "$state/conf/github-oidc.json"
}

metric() {
  curl -s -H "Authorization: Bearer operator-token" "http://127.0.0.1:$http_port/metrics" |
    grep -F "$1" | awk '{print $NF}' | head -1
}

fetches() { local n; n=$(metric "rbe_tenant_remote_asset_fetches_total{outcome=\"$1\",tenant=\"$tenant\"}"); echo "${n:-0}"; }

in_public_cas() { [[ -f "$state/data/public-cas/$tenant/${1:0:2}/${1:2:2}/${1:4}" ]] && echo yes || echo no; }

sha256_of() { curl -sfL "$1" | shasum -a 256 | cut -d' ' -f1; }

build() {
  local name=$1 output_base="$state/ob-$1"
  shift
  kill_bazel "$output_base"
  chmod -R u+w "$output_base" 2>/dev/null
  rm -rf "$output_base"
  (cd "$state/ws/$name" && bazel --nohome_rc --nosystem_rc --output_base="$output_base" build \
    --repository_cache= --repo_contents_cache= --disk_cache= \
    --remote_cache=grpc://127.0.0.1:$grpc_port --remote_instance_name=$tenant \
    --experimental_remote_downloader=grpc://127.0.0.1:$grpc_port \
    --experimental_remote_downloader_local_fallback \
    --remote_header="authorization=Bearer $token" \
    --remote_downloader_header="authorization=Bearer $token" \
    "$@" //:all >"$state/$name.log" 2>&1)
}

workspace() {
  local name=$1
  mkdir -p "$state/ws/$name"
  cat >"$state/ws/$name/MODULE.bazel"
  echo 'genrule(name = "g", srcs = ["@asset//file"], outs = ["g.out"], cmd = "wc -c $(SRCS) > $@")' >"$state/ws/$name/BUILD.bazel"
}

http_file_workspace() {
  local name=$1 url=$2 sha=$3
  workspace "$name" <<EOF
module(name = "downloader_$name")
http_file = use_repo_rule("@bazel_tools//tools/build_defs/repo:http.bzl", "http_file")
http_file(name = "asset", urls = ["$url"]$([[ -n "$sha" ]] && echo ", sha256 = \"$sha\""))
EOF
}

rm -rf "$state" && mkdir -p "$state/bin" "$state/conf" "$state/data" "$state/issuer/github/.well-known" "$state/ws"
openssl genrsa -out "$state/issuer.pem" 2048 2>/dev/null
modulus=$(openssl rsa -in "$state/issuer.pem" -noout -modulus 2>/dev/null | cut -d= -f2 | xxd -r -p | base64url)
printf '{"issuer":"%s","jwks_uri":"%s/jwks"}' "$issuer" "$issuer" >"$state/issuer/github/.well-known/openid-configuration"
printf '{"keys":[{"kid":"gh-e2e","kty":"RSA","alg":"RS256","use":"sig","n":"%s","e":"AQAB"}]}' "$modulus" >"$state/issuer/github/jwks"
(cd "$state/issuer" && exec python3 -I -m http.server "$issuer_port" >"$state/issuer.log" 2>&1) &
issuer_pid=$!

bzl build ${ferris}//oci:server.arm64 >"$state/build.log" 2>&1 || { tail -20 "$state/build.log"; exit 2; }
cp -f "$(bzl info execution_root 2>/dev/null)/$(bzl cquery --output=files ${ferris}//oci:server.arm64 2>/dev/null)" "$state/bin/server"

write_policy true
podman rm -f "$container" >/dev/null 2>&1 || true
podman run -d --name "$container" -p "127.0.0.1:$grpc_port:$grpc_port" -p "127.0.0.1:$http_port:$http_port" \
  -v "$state/bin:/app:ro,z" -v "$state/conf:/conf:ro,z" -v "$state/data:/data:z" \
  -e RUST_LOG=info -e FERRIS_BIND_ADDRESS=0.0.0.0 -e FERRIS_PORT=$grpc_port -e FERRIS_HTTP_PORT=$http_port \
  -e FERRIS_CACHE_DIR=/data/server -e FERRIS_BES_DATA_DIR=/data/server/bes \
  -e FERRIS_GRPC_AUTH_ENABLED=true -e FERRIS_AUTH_ENABLED=true -e FERRIS_AUTH_STATIC_TOKENS=operator-token \
  -e FERRIS_GITHUB_OIDC_CONFIG=/conf/github-oidc.json \
  -e FERRIS_PUBLIC_CAS_DIR=/data/public-cas \
  -e FERRIS_PUBLIC_PROXY_DIR=/data/public-proxy -e FERRIS_PUBLIC_PROXY_ALLOWED_HOSTS="$allowed_hosts" \
  -e FERRIS_PROXY_PRIVATE_HOSTS=www.gnu.org \
  docker.io/library/debian:bookworm-slim /app/server >"$state/podman.log" 2>&1 || { cat "$state/podman.log"; exit 2; }
for _ in $(seq 1 60); do curl -sf "http://127.0.0.1:$http_port/readyz" >/dev/null && break; sleep 1; done
curl -sf "http://127.0.0.1:$http_port/readyz" >/dev/null || { podman logs --tail 20 "$container"; exit 2; }

token=$(sign_jwt push refs/heads/main)

for asset in "maven $maven_url" "npm $npm_url" "release $release_url" "archive $archive_url" "raw $raw_url"; do
  read -r name url <<<"$asset"
  sha=$(sha256_of "$url")
  http_file_workspace "$name" "$url" "$sha"
  before=$(fetches upstream_fetch)
  build "$name"
  check "$name builds" "$?" 0
  check "$name was fetched by the server" "$([[ $(($(fetches upstream_fetch) - before)) -ge 1 ]] && echo yes)" yes
  check "$name is in the tenant's public CAS" "$(in_public_cas "$sha")" yes
  check "$name did not fall back" "$(grep -c 'Remote Cache:' "$state/$name.log")" 0
done

before=$(fetches upstream_fetch)
hits=$(fetches cache_hit)
build release
check "a second build of the release asset succeeds" "$?" 0
check "served from the public cache" "$([[ $(($(fetches cache_hit) - hits)) -ge 1 ]] && echo yes)" yes
check "nothing fetched upstream again" "$(($(fetches upstream_fetch) - before))" 0

public_blobs=$(find "$state/data/public-cas" -type f 2>/dev/null | wc -l | tr -d ' ')
check "the assets are in the public CAS" "$([[ "$public_blobs" -ge 5 ]] && echo yes || echo "$public_blobs")" yes
check "the public CAS is the tenant's" "$(find "$state/data/public-cas" -type f | grep -vc "/$tenant/")" 0
check "the private CAS holds nothing" "$(find "$state/data/server" -type f -path '*/cas/*' 2>/dev/null | wc -l | tr -d ' ')" 0
check "the private proxy cache holds nothing" "$(find "$state/data/server" -type f -path '*/proxy/blobs/*' 2>/dev/null | wc -l | tr -d ' ')" 0

http_file_workspace nosha "$raw_url" ""
before=$(fetches upstream_fetch)
build nosha
check "an asset without sha256 falls back to HTTP" "$?" 0
check "an asset without sha256 is not fetched by the server" "$(($(fetches upstream_fetch) - before))" 0

foreign_sha=$(sha256_of "$foreign_url")
http_file_workspace foreign "$foreign_url" "$foreign_sha"
before=$(fetches upstream_fetch)
rejected=$(fetches rejected_host)
build foreign
check "a host off the allowlist falls back to HTTP" "$?" 0
check "a host off the allowlist is rejected" "$([[ $(($(fetches rejected_host) - rejected)) -ge 1 ]] && echo yes)" yes
check "a host off the allowlist is not fetched by the server" "$(($(fetches upstream_fetch) - before))" 0
check "a host off the allowlist is not in the public CAS" "$(in_public_cas "$foreign_sha")" no

write_policy false
sleep 3
before=$(fetches upstream_fetch)
hits=$(fetches cache_hit)
build maven
check "a tenant switched off falls back to HTTP" "$?" 0
check "refused with PERMISSION_DENIED" "$(grep -c 'PERMISSION_DENIED' "$state/maven.log" | sed 's/[1-9][0-9]*/yes/')" yes
check "nothing fetched for a tenant switched off" "$(($(fetches upstream_fetch) - before))" 0
check "nothing served from the cache to a tenant switched off" "$(($(fetches cache_hit) - hits))" 0
check "the private CAS still holds nothing" "$(find "$state/data/server" -type f -path '*/cas/*' 2>/dev/null | wc -l | tr -d ' ')" 0

echo
echo "fetches by outcome:"
curl -s -H "Authorization: Bearer operator-token" "http://127.0.0.1:$http_port/metrics" | grep '^rbe_tenant_remote_asset'

exit $failed
