#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'EOF'
Usage: render_formula.sh [--base-url URL] <version> <SHA256SUMS>

Renders Formula/ferris.rb for ferrisbuild/homebrew-tap from a release tag or
version (e.g. v4.4.0 or 4.4.0) and its SHA256SUMS file.
EOF
  exit 2
}

base_url=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --base-url)
      [[ $# -ge 2 ]] || usage
      base_url="${2%/}"
      shift 2
      ;;
    --help | -h)
      usage
      ;;
    -*)
      echo "render_formula.sh: unknown option: $1" >&2
      usage
      ;;
    *)
      break
      ;;
  esac
done

[[ $# -eq 2 ]] || usage
raw_version="$1"
sums_file="$2"

version="${raw_version#v}"
if [[ ! "$version" =~ ^[0-9A-Za-z][0-9A-Za-z._-]*$ ]]; then
  echo "render_formula.sh: invalid version: ${raw_version}" >&2
  exit 1
fi
if [[ ! -f "$sums_file" ]]; then
  echo "render_formula.sh: SHA256SUMS file not found: ${sums_file}" >&2
  exit 1
fi

if [[ -z "$base_url" ]]; then
  base_url="https://github.com/ferrisbuild/ferrisbuild/releases/download/v${version}"
fi

lookup_sha() {
  local archive="$1"
  local sha
  sha="$(awk -v file="$archive" '$2 == file || $2 == ("./" file) { print tolower($1); exit }' "$sums_file")"
  if [[ ! "$sha" =~ ^[0-9a-f]{64}$ ]]; then
    echo "render_formula.sh: missing or invalid sha256 for ${archive} in ${sums_file}" >&2
    exit 1
  fi
  printf '%s' "$sha"
}

darwin_arm64_archive="ferrisbuild-${version}-darwin-arm64.tar.gz"
linux_arm64_archive="ferrisbuild-${version}-linux-arm64.tar.gz"
linux_amd64_archive="ferrisbuild-${version}-linux-amd64.tar.gz"

darwin_arm64_sha="$(lookup_sha "$darwin_arm64_archive")"
linux_arm64_sha="$(lookup_sha "$linux_arm64_archive")"
linux_amd64_sha="$(lookup_sha "$linux_amd64_archive")"

cat <<EOF
class Ferris < Formula
  desc "Local remote cache, Build Event Service, and web UI for Bazel"
  homepage "https://ferris.build"
  url "${base_url}/${darwin_arm64_archive}"
  sha256 "${darwin_arm64_sha}"
  license "MIT"

  on_macos do
    depends_on arch: :arm64
  end

  on_linux do
    on_arm do
      url "${base_url}/${linux_arm64_archive}"
      sha256 "${linux_arm64_sha}"
    end

    on_intel do
      url "${base_url}/${linux_amd64_archive}"
      sha256 "${linux_amd64_sha}"
    end
  end

  def install
    bin.install "ferris"
  end

  def caveats
    <<~EOS
      Start a local FerrisBuild server (127.0.0.1 only, no containers):
        ferris start

      Or run it as a background service:
        brew services start ferris

      When managed by brew services, stop it with:
        brew services stop ferris
      (ferris stop triggers an automatic restart while keep_alive is active.)

      Add --config=ferris and --config=ferris-bes to ~/.bazelrc:
        ferris env --write
    EOS
  end

  service do
    run [opt_bin/"ferris", "start", "--foreground"]
    keep_alive true
    log_path var/"log/ferris.log"
    error_log_path var/"log/ferris.log"
  end

  test do
    assert_match "ferris start", shell_output("#{bin}/ferris --help")
    out = shell_output("#{bin}/ferris env --dir #{testpath}/local")
    assert_match "build:ferris --remote_cache=grpc://127.0.0.1:9094", out
    assert_match "build:ferris-bes --bes_backend=grpc://127.0.0.1:9094", out
  end
end
EOF
