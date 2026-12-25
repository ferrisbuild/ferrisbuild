#!/usr/bin/env bash
# A local FerrisBuild: the server on this machine and a Linux worker in podman.
set -euo pipefail

server_loader=""
server_bin=""
if [[ "${1:-}" == "--server-loader" ]]; then
  server_loader="$2"
  shift 2
else
  server_bin="$(realpath "$1")"
  shift
fi
worker_bin="$(realpath "$1")"
# Without a bwrap (conformance/ci.sh passes none) the actions run unsandboxed.
bwrap_bin="${2:+$(realpath "$2")}"

default_server_mode="host"
if [[ -n "$server_loader" || "$(uname -s)" == Darwin ]]; then
  default_server_mode="podman"
fi
server_mode="${FERRIS_LOCAL_SERVER:-$default_server_mode}"
server_image="${FERRIS_LOCAL_SERVER_IMAGE:-ghcr.io/ferrisbuild/ferris-server:latest}"
case "$server_mode" in
  host)
    if [[ -z "$server_bin" ]]; then
      echo "FERRIS_LOCAL_SERVER=host requires a host server binary; run //local:up_host" >&2
      exit 2
    fi
    ;;
  podman)
    if [[ -z "$server_loader" && -z "${FERRIS_LOCAL_SERVER_IMAGE:-}" ]]; then
      echo "FERRIS_LOCAL_SERVER=podman requires a server image loader; run //local:up_podman (or set FERRIS_LOCAL_SERVER_IMAGE)" >&2
      exit 2
    fi
    ;;
  *)
    echo "unknown FERRIS_LOCAL_SERVER: $server_mode (expected host or podman)" >&2
    exit 2
    ;;
esac

state="${FERRIS_LOCAL_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/ferrisbuild-local}"
grpc_port="${FERRIS_LOCAL_GRPC_PORT:-9094}"
http_port="${FERRIS_LOCAL_HTTP_PORT:-8088}"
slots="${FERRIS_LOCAL_SLOTS:-16}"
container="ferrisbuild-local-worker"
server_container="ferrisbuild-local-server"
volume="ferrisbuild-local-workspace"

# A podman machine VM reaches the host by name; native podman shares the host network instead.
is_remote_podman=false
if [[ "$(podman info --format '{{.Host.ServiceIsRemote}}')" == true ]]; then
  is_remote_podman=true
  server_host=host.containers.internal
  network=()
else
  server_host=localhost
  network=(--network=host)
fi

if [[ "$server_mode" == podman ]]; then
  if [[ "$is_remote_podman" == true ]]; then
    server_net=(-p "127.0.0.1:$grpc_port:$grpc_port" -p "127.0.0.1:$http_port:$http_port")
    network=(--network="container:$server_container")
  else
    server_net=(--network=host)
  fi
  server_host=localhost
fi

# No seccomp profile and no SELinux label, as an EKS pod runs: bwrap and cgroup delegation need that.
security=(--security-opt seccomp=unconfined --security-opt label=disable)
memory=()
[[ -n "${FERRIS_LOCAL_MEMORY:-}" ]] && memory=(--memory "$FERRIS_LOCAL_MEMORY")

mkdir -p "$state/server" "$state/bin"
# podman mounts real files only; the runfiles entry is a symlink into the output base.
cp -f "$worker_bin" "$state/bin/worker"
sandbox=(-e FERRIS_WORKER_SANDBOX=off)
if [[ -n "$bwrap_bin" ]]; then
  cp -f "$bwrap_bin" "$state/bin/bwrap"
  sandbox=(-v "$state/bin/bwrap:/usr/local/bin/bwrap:ro,z" -e FERRIS_WORKER_SANDBOX="${FERRIS_LOCAL_SANDBOX:-bwrap}")
fi

stop() {
  trap - EXIT
  podman rm -f "$container" >/dev/null 2>&1 || true
  if [[ "$server_mode" == podman ]]; then
    podman rm -f "$server_container" >/dev/null 2>&1 || true
  fi
  [[ -n "${worker_pid:-}" ]] && kill "$worker_pid" 2>/dev/null || true
  [[ -n "${server_pid:-}" ]] && kill "$server_pid" 2>/dev/null || true
}
trap stop EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [[ "$server_mode" == podman ]]; then
  if [[ -n "$server_loader" && -z "${FERRIS_LOCAL_SERVER_IMAGE:-}" ]]; then
    mkdir -p "$state/loader-bin"
    ln -sf "$(command -v podman)" "$state/loader-bin/docker"
    loader_env=(PATH="$state/loader-bin:$PATH")
    if [[ -n "${RUNFILES_DIR:-}" ]]; then
      loader_env+=(RUNFILES_DIR="$RUNFILES_DIR")
    elif [[ -d "$0.runfiles" ]]; then
      loader_env+=(RUNFILES_DIR="$0.runfiles")
    fi
    env "${loader_env[@]}" "$server_loader"
  fi
  podman rm -f "$server_container" >/dev/null 2>&1 || true
  server_extra_env=()
  [[ -n "${FERRIS_EXTRA_PLATFORM_PROPERTIES:-}" ]] && server_extra_env+=(-e "FERRIS_EXTRA_PLATFORM_PROPERTIES=$FERRIS_EXTRA_PLATFORM_PROPERTIES")
  podman run --name "$server_container" --rm "${server_net[@]}" \
    -v "$state/server:/data:z" \
    -e RUST_LOG="${RUST_LOG:-info,rbe_server::server::byte_stream=warn}" \
    -e FERRIS_BIND_ADDRESS=0.0.0.0 -e FERRIS_PORT="$grpc_port" -e FERRIS_HTTP_PORT="$http_port" \
    -e FERRIS_CACHE_DIR=/data -e FERRIS_BES_DATA_DIR=/data/bes \
    ${server_extra_env[@]+"${server_extra_env[@]}"} \
    "$server_image" >"$state/server.log" 2>&1 &
  server_pid=$!
else
  env RUST_LOG="${RUST_LOG:-info,rbe_server::server::byte_stream=warn}" \
    FERRIS_BIND_ADDRESS=0.0.0.0 FERRIS_PORT="$grpc_port" FERRIS_HTTP_PORT="$http_port" \
    FERRIS_CACHE_DIR="$state/server" FERRIS_BES_DATA_DIR="$state/server/bes" \
    "$server_bin" >"$state/server.log" 2>&1 &
  server_pid=$!
fi

ready=false
for _ in $(seq 1 120); do
  if curl -fs "http://localhost:$http_port/readyz" >/dev/null 2>&1; then
    ready=true
    break
  fi
  kill -0 "$server_pid" 2>/dev/null || { tail -20 "$state/server.log"; exit 1; }
  sleep 0.5
done
if [[ "$ready" != true ]]; then
  echo "server did not become ready on http://localhost:$http_port/readyz" >&2
  tail -20 "$state/server.log" >&2 || true
  exit 1
fi
echo "server: grpc://localhost:$grpc_port, http://localhost:$http_port (mode: $server_mode, log: $state/server.log)"

# Every run starts with an empty blob cache, like a freshly scheduled worker.
podman rm -f "$container" >/dev/null 2>&1 || true
podman volume rm -f "$volume" >/dev/null 2>&1 || true
podman volume create "$volume" >/dev/null

echo "worker: $slots slots in podman ($container); build with --config=rbe-local from the monorepo root"
podman run --name "$container" --rm ${network[@]+"${network[@]}"} "${security[@]}" ${memory[@]+"${memory[@]}"} \
  -v "$state/bin:/app:ro,z" -v "$volume:/workspace" "${sandbox[@]}" \
  -e RUST_LOG="${RUST_LOG:-info}" -e FERRIS_WORKER_ID=local \
  -e FERRIS_SERVER_ENDPOINT="http://$server_host:$grpc_port" \
  -e FERRIS_CAS_ENDPOINT="http://$server_host:$grpc_port" \
  -e FERRIS_MAX_CONCURRENT="$slots" -e FERRIS_MAX_CONCURRENT_DOWNLOADS=32 \
  -e FERRIS_WORKDIR=/workspace -e FERRIS_WORKER_LABELS="${FERRIS_LOCAL_WORKER_LABELS:-os=linux,arch=arm64}" \
  -e FERRIS_WORKER_CACHE_MAX_GB="${FERRIS_LOCAL_CACHE_GB:-40}" \
  -e FERRIS_WORKER_NETWORK="${FERRIS_LOCAL_NETWORK:-on}" \
  -e FERRIS_WORKER_CGROUPS="${FERRIS_LOCAL_CGROUPS:-auto}" \
  "${FERRIS_LOCAL_WORKER_IMAGE:-docker.io/library/debian:bookworm-slim}" /app/worker &
worker_pid=$!
wait "$worker_pid"
