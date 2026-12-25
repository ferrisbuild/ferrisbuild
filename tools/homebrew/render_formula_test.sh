#!/usr/bin/env bash
set -euo pipefail

script="${FERRIS_RENDER_FORMULA:?missing FERRIS_RENDER_FORMULA}"
tap_readme="${FERRIS_TAP_README:?missing FERRIS_TAP_README}"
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
grep -Fq 'homepage "https://ferris.build"' "$formula"
grep -Fq 'url "https://github.com/ferrisbuild/ferrisbuild/releases/download/v4.4.0/ferrisbuild-4.4.0-darwin-arm64.tar.gz"' "$formula"
grep -Fq "sha256 \"${sha_darwin}\"" "$formula"
grep -Fq 'url "https://github.com/ferrisbuild/ferrisbuild/releases/download/v4.4.0/ferrisbuild-4.4.0-linux-arm64.tar.gz"' "$formula"
grep -Fq "sha256 \"${sha_linux_arm}\"" "$formula"
grep -Fq 'url "https://github.com/ferrisbuild/ferrisbuild/releases/download/v4.4.0/ferrisbuild-4.4.0-linux-amd64.tar.gz"' "$formula"
grep -Fq "sha256 \"${sha_linux_amd}\"" "$formula"
grep -Fq 'bin.install "ferris"' "$formula"

if grep -Fq 'version "4.4.0"' "$formula"; then
  echo "FAIL: formula should let Homebrew detect version from the archive URL" >&2
  exit 1
fi

awk '
  /^  on_macos do$/ { in_macos = 1; next }
  in_macos && /^  end$/ { in_macos = 0 }
  in_macos && /depends_on arch: :arm64/ { found = 1 }
  END { exit(found ? 0 : 1) }
' "$formula"

awk '
  /^  service do$/ { in_service = 1; next }
  in_service && /^  end$/ { in_service = 0 }
  in_service && /run \[opt_bin\/"ferris", "start", "--foreground"\]/ { has_run = 1 }
  in_service && /keep_alive true/ { has_keep_alive = 1 }
  in_service && /log_path var\/"log\/ferris\.log"/ { has_log = 1 }
  in_service && /error_log_path var\/"log\/ferris\.log"/ { has_err_log = 1 }
  END { exit((has_run && has_keep_alive && has_log && has_err_log) ? 0 : 1) }
' "$formula"

awk '
  /^  def caveats$/ { in_caveats = 1; next }
  in_caveats && /^  end$/ { in_caveats = 0 }
  in_caveats && /brew services start ferris/ { has_start = 1 }
  in_caveats && /brew services stop ferris/ { has_stop = 1 }
  END { exit((has_start && has_stop) ? 0 : 1) }
' "$formula"

if grep -Fq 'ferris-cli' "$formula"; then
  echo "FAIL: formula must install only ferris, never ferris-cli" >&2
  exit 1
fi

if command -v ruby >/dev/null 2>&1; then
  ruby -c "$formula" >/dev/null
fi

grep -Fq 'brew install ferrisbuild/tap/ferris' "$tap_readme"
grep -Fq 'brew tap ferrisbuild/tap' "$tap_readme"
grep -Fq 'brew install ferris' "$tap_readme"
grep -Fq 'brew upgrade ferris' "$tap_readme"
grep -Fq 'brew services start ferris' "$tap_readme"
grep -Fq 'brew services stop ferris' "$tap_readme"
grep -Fq 'https://ferris.build' "$tap_readme"
grep -Fq 'https://github.com/ferrisbuild/ferrisbuild' "$tap_readme"

local_formula="${work}/ferris-local.rb"
bash "$script" --base-url "file://${work}" 4.4.0 "${work}/SHA256SUMS" > "$local_formula"
grep -Fq "url \"file://${work}/ferrisbuild-4.4.0-darwin-arm64.tar.gz\"" "$local_formula"

grep -v 'linux-amd64' "${work}/SHA256SUMS" > "${work}/SHA256SUMS.missing"
if bash "$script" v4.4.0 "${work}/SHA256SUMS.missing" >/dev/null 2>&1; then
  echo "FAIL: missing archive checksum must fail" >&2
  exit 1
fi

echo "PASS: render_formula tests passed"
