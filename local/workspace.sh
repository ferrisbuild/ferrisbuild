ferris_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
if grep -qs 'module_name = "ferrisbuild"' "$ferris_root/../../MODULE.bazel"; then
  ferris_workspace=$(cd "$ferris_root/../.." && pwd)
  ferris=@ferrisbuild
  ferris_bin=external/ferrisbuild+
else
  ferris_workspace=$ferris_root
  ferris=
  ferris_bin=.
fi
