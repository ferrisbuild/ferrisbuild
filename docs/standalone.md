# FerrisBuild on its own

FerrisBuild is a Bazel module, `ferrisbuild`, that builds with this directory as
the workspace. When consumed as a dependency from a larger workspace, it is
wired with `local_path_override` (or a registry release); here it is the main
repository.

```bash
bazel build --config=linux-arm64 //...
bazel test --config=linux-arm64 //...
bazel build --config=linux-arm64 --config=lint //...   # clippy -D warnings and rustfmt
```

The server and worker OCI images build for both `linux/amd64`
(`--config=linux-amd64`) and `linux/arm64` (`--config=linux-arm64`), both
registering the hermetic LLVM toolchain the C dependencies build with; release
archives carry the server, the worker and `ferris-runner` for both, and CRIU
targets Linux on `arm64`.
CRIU is the module `criu`, in `third_party/criu`, the same 4.2.1 the product
ships.

## What only applies here

`MODULE.bazel` carries what a dependency's module cannot impose on the one that
uses it, and Bazel ignores when FerrisBuild is not the root:

- `local_path_override` of `criu` to `third_party/criu`;
- `git_override` of `rules_vite`, with
  `third_party/patches/rules_vite-0001-vite-build-in-a-dependency-module.patch`
  (its `vite_build` takes the sources of a module that is not the root);
- `single_version_override` of `rules_rust` with the coverage patch
  ([coverage.md](coverage.md));
- the Rust toolchain, registered as a dev dependency.

A parent workspace depending on `ferrisbuild` must apply the same overrides in
its own `MODULE.bazel` so both build the same thing. The module asks for
rules_js 3.6.1 or later: before 3.5.1 its package store pointed its symlinks two
characters off when the `node_modules` tree lives in an external repository.

## Remote cache and execution

`--config=remote` runs the actions on Linux workers whose platform has
`OSFamily=linux` (`//platforms:linux_arm64_remote`) and keeps outputs remote.
The endpoint is the site's, in `user.bazelrc` (ignored by git):

```
build --remote_executor=grpcs://<host>
build --remote_cache=grpcs://<host>
common --credential_helper=<host>=<helper>
```

## CI

GitHub Actions (`.github/workflows/ci.yml`) runs the `linux/arm64` test and lint
commands plus `linux/amd64` worker sandbox verification and image builds on pull
requests and pushes to `main`.
