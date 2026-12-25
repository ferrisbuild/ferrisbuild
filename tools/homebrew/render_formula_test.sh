#!/usr/bin/env bash
set -euo pipefail

script="${FERRIS_RENDER_FORMULA:?missing FERRIS_RENDER_FORMULA}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

sha_darwin="1111111111111111111111111111111111111111111111111111111111111111"
sha_linux_arm="2222222222222222222222222222222222222222222222222222222222222222"
sha_linux_amd="3333333333333333333333333333333333333333333333333333333333333333"

cat > "${work}/SHA256SUMS" <<EOF
${sha_darwin}  ./ferrisbuild-4.4.0-darwin-arm64.tar.gz
${sha_linux_arm}  ./ferrisbuild-4.4.0-linux-arm64.tar.gz
${sha_linux_amd}  ferrisbuild-4.4.0-linux-amd64.tar.gz
EOF

formula="${work}/ferris.rb"
bash "$script" v4.4.0 "${work}/SHA256SUMS" > "$formula"

grep -Fq 'class Ferris < Formula' "$formula"
grep -Fq 'version "4.4.0"' "$formula"
grep -Fq 'url "https://github.com/ferrisbuild/ferrisbuild/releases/download/v4.4.0/ferrisbuild-4.4.0-darwin-arm64.tar.gz"' "$formula"
grep -Fq "sha256 \"${sha_darwin}\"" "$formula"
grep -Fq 'url "https://github.com/ferrisbuild/ferrisbuild/releases/download/v4.4.0/ferrisbuild-4.4.0-linux-arm64.tar.gz"' "$formula"
grep -Fq "sha256 \"${sha_linux_arm}\"" "$formula"
grep -Fq 'url "https://github.com/ferrisbuild/ferrisbuild/releases/download/v4.4.0/ferrisbuild-4.4.0-linux-amd64.tar.gz"' "$formula"
grep -Fq "sha256 \"${sha_linux_amd}\"" "$formula"
grep -Fq 'bin.install "ferris"' "$formula"
if grep -Fq 'ferris-cli' "$formula"; then
  echo "FAIL: formula must install only ferris, never ferris-cli" >&2
  exit 1
fi

if command -v ruby >/dev/null 2>&1; then
  ruby -c "$formula" >/dev/null
fi

local_formula="${work}/ferris-local.rb"
bash "$script" --base-url "file://${work}" 4.4.0 "${work}/SHA256SUMS" > "$local_formula"
grep -Fq "url \"file://${work}/ferrisbuild-4.4.0-darwin-arm64.tar.gz\"" "$local_formula"

grep -v 'linux-amd64' "${work}/SHA256SUMS" > "${work}/SHA256SUMS.missing"
if bash "$script" v4.4.0 "${work}/SHA256SUMS.missing" >/dev/null 2>&1; then
  echo "FAIL: missing archive checksum must fail" >&2
  exit 1
fi

echo "PASS: render_formula tests passed"
