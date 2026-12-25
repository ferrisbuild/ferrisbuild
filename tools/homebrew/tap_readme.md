# Homebrew Tap for FerrisBuild

Install the single-binary local FerrisBuild server and CLI (`ferris`) on macOS (Apple Silicon `arm64`) or Linux (`arm64`, `amd64`):

```bash
brew install ferrisbuild/tap/ferris
```

Or tap first and install:

```bash
brew tap ferrisbuild/tap
brew install ferris
```

Upgrade to the latest release:

```bash
brew upgrade ferris
```

## Quickstart

Start the local server directly:

```bash
ferris start
ferris env --write
bazel build --config=ferris //...
ferris ui
```

Or run it as a background service (auto-starts at login and restarts on exit; logs go to `$(brew --prefix)/var/log/ferris.log`):

```bash
brew services start ferris
```

When running under `brew services`, stop it with `brew services stop ferris` (`ferris stop` stops the process, and the service manager restarts it automatically).

See [ferris.build](https://ferris.build) and [ferrisbuild/ferrisbuild](https://github.com/ferrisbuild/ferrisbuild) for full documentation.
