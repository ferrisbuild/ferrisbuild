"""Linter aspects of FerrisBuild, which lint the crates of this module when it is the main repository."""

load(":clippy.bzl", "lint_clippy_aspect")

clippy = lint_clippy_aspect(
    config = Label("//:clippy.toml"),
)
