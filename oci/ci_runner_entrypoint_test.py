"""Hermetic tests for ci-runner-entrypoint.sh."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

FAKE_GIT = """#!/usr/bin/env bash
set -euo pipefail
repo_dir=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    -C) repo_dir="$2"; shift 2 ;;
    -c) shift 2 ;;
    *) break ;;
  esac
done
cmd="${1:-}"
shift || true
printf '%s %s\\n' "$cmd" "$*" >> "${FAKE_GIT_LOG}"
case "$cmd" in
  config|remote)
    exit 0
    ;;
  init)
    target="${@: -1}"
    mkdir -p "$target/pkg"
    printf 'hello\\n' > "$target/pkg/README.txt"
    exit 0
    ;;
  fetch)
    exit 0
    ;;
  rev-parse)
    printf '%s\\n' "${FAKE_FETCH_HEAD}"
    exit 0
    ;;
  checkout)
    exit 0
    ;;
  *)
    exit 0
    ;;
esac
"""

FAKE_CLI = """#!/usr/bin/env bash
set -euo pipefail
printf '%s|%s\\n' "${FERRIS_TOKEN_ENV:-}" "$*" >> "${FAKE_CLI_LOG}"
"""


def write_executable(path: Path, content: str) -> None:
    """Writes an executable script to path."""
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


class CiRunnerEntrypointTest(unittest.TestCase):
    """Verifies checkout SHA validation, zero-token bazelrc, steps, and graph_publish."""

    def setUp(self) -> None:
        self.entrypoint = Path(sys.argv[1]).resolve()
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()
        write_executable(self.bin_dir / "git", FAKE_GIT)
        self.fake_cli = self.bin_dir / "ferris-cli"
        write_executable(self.fake_cli, FAKE_CLI)
        self.git_log = self.root / "git.log"
        self.cli_log = self.root / "cli.log"
        self.commit_sha = "a" * 40

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def run_entrypoint(
        self,
        steps_payload: dict[str, object],
        extra_env: dict[str, str] | None = None,
        fetch_head: str | None = None,
    ) -> tuple[subprocess.CompletedProcess[str], Path]:
        """Executes ci-runner-entrypoint.sh in an isolated workspace."""
        ws = self.root / f"ws-{len(list(self.root.glob('ws-*')))}"
        steps_file = self.root / f"steps-{ws.name}.json"
        steps_file.write_text(json.dumps(steps_payload), encoding="utf-8")
        env = dict(os.environ)
        env["PATH"] = f"{self.bin_dir}:{env.get('PATH', '/usr/bin:/bin')}"
        env["FAKE_GIT_LOG"] = str(self.git_log)
        env["FAKE_CLI_LOG"] = str(self.cli_log)
        env["FAKE_FETCH_HEAD"] = fetch_head or self.commit_sha
        env["FERRIS_WORKSPACE_DIR"] = str(ws)
        env["FERRIS_STEPS_FILE"] = str(steps_file)
        env["FERRIS_CLI_BIN"] = str(self.fake_cli)
        env["FERRIS_PYTHON_BIN"] = sys.executable
        env["FERRIS_SANDBOX_GIT_URL"] = "https://github.com/acme/repo.git"
        env["FERRIS_FETCH_REF"] = "refs/pull/42/head"
        env["FERRIS_FETCH_DEPTH"] = "1"
        env["FERRIS_COMMIT_SHA"] = self.commit_sha
        env["FERRIS_TENANT"] = "gh-acme-repo"
        env["FERRIS_WORKDIR"] = "pkg"
        env["FERRIS_ENDPOINT"] = "grpcs://rbe.example.test:443"
        env["FERRIS_BES_ENABLED"] = "true"
        env["FERRIS_IS_DEFAULT_BRANCH"] = "false"
        env["FERRIS_CI_TOKEN"] = "ferris_ci_v1.secret-token-value.sig"
        if extra_env:
            env.update(extra_env)
        proc = subprocess.run(
            ["bash", str(self.entrypoint)],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        return proc, ws

    def test_pr_steps_zero_token_bazelrc_and_skips_graph_publish(self) -> None:
        """PR runs scope credential helpers by host, normalize bes_results_url, and skip graph_publish."""
        payload = {
            "steps": [
                {
                    "name": "check-workdir",
                    "run": 'test -f README.txt && printf "ok\\n" > "$FERRIS_WORKSPACE_DIR/marker"',
                },
                {
                    "name": "check-bazelrc",
                    "run": (
                        '! grep -q "secret-token-value" "$FERRIS_BAZELRC"'
                        ' && ! grep -q "credential_helper=/" "$FERRIS_BAZELRC"'
                        ' && grep -q "common --credential_helper=rbe.example.test=$FERRIS_WORKSPACE_DIR/.ferris-cred-helper.sh" "$FERRIS_BAZELRC"'
                        ' && grep -q "common --credential_helper=dl.example.test=$FERRIS_WORKSPACE_DIR/.ferris-cred-helper.sh" "$FERRIS_BAZELRC"'
                        ' && grep -q "build --remote_instance_name=gh-acme-repo" "$FERRIS_BAZELRC"'
                        ' && grep -q "build --bes_instance_name=gh-acme-repo" "$FERRIS_BAZELRC"'
                        ' && grep -q "build --bes_backend=grpcs://rbe.example.test:443" "$FERRIS_BAZELRC"'
                        ' && grep -q "build --bes_results_url=https://app.example.test/builds/" "$FERRIS_BAZELRC"'
                        ' && grep -q "common --experimental_remote_downloader=grpcs://dl.example.test:443" "$FERRIS_BAZELRC"'
                        ' && grep -q "common --experimental_remote_downloader_local_fallback" "$FERRIS_BAZELRC"'
                    ),
                },
            ],
            "graph_publish": [{"dir": "pkg", "workspace": "demo-ws"}],
        }
        proc, ws = self.run_entrypoint(
            payload,
            extra_env={
                "FERRIS_BES_RESULTS_URL": "https://app.example.test/builds",
                "FERRIS_DOWNLOADER_URL": "grpcs://dl.example.test:443",
            },
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual((ws / "marker").read_text(encoding="utf-8").strip(), "ok")
        self.assertFalse(self.cli_log.exists())

        helper_text = (ws / ".ferris-cred-helper.sh").read_text(encoding="utf-8")
        self.assertIn('credential-helper "$@" --token-env FERRIS_CI_TOKEN', helper_text)

        helper_proc = subprocess.run(
            [str(ws / ".ferris-cred-helper.sh"), "get"],
            env={**os.environ, "FAKE_CLI_LOG": str(self.cli_log)},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.assertEqual(helper_proc.returncode, 0, helper_proc.stderr)
        self.assertIn(
            "|credential-helper get --token-env FERRIS_CI_TOKEN",
            self.cli_log.read_text(encoding="utf-8"),
        )

    def test_default_branch_runs_graph_publish_with_token_env(self) -> None:
        """Default-branch runs invoke ferris-cli graph publish using FERRIS_TOKEN_ENV."""
        payload = {
            "steps": [
                {
                    "name": "check-no-bes",
                    "run": (
                        '! grep -q "bes_backend=" "$FERRIS_BAZELRC"'
                        ' && grep -q "credential_helper=" "$FERRIS_BAZELRC"'
                    ),
                }
            ],
            "graph_publish": [{"dir": "pkg", "workspace": "demo-ws"}],
        }
        proc, _ = self.run_entrypoint(
            payload,
            extra_env={
                "FERRIS_FETCH_REF": "refs/heads/main",
                "FERRIS_FETCH_DEPTH": "0",
                "FERRIS_BES_ENABLED": "false",
                "FERRIS_IS_DEFAULT_BRANCH": "true",
                "FERRIS_API_URL": "https://app.example.test",
            },
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        calls = self.cli_log.read_text(encoding="utf-8")
        self.assertIn("FERRIS_CI_TOKEN|graph publish --dir", calls)
        self.assertIn(
            "--workspace demo-ws --tenant gh-acme-repo --api-url https://app.example.test",
            calls,
        )

    def test_fetch_head_mismatch_fails_closed(self) -> None:
        """Mismatched FETCH_HEAD aborts before executing any step."""
        payload = {
            "steps": [{"name": "never", "run": 'touch "$FERRIS_WORKSPACE_DIR/ran"'}],
            "graph_publish": [],
        }
        proc, ws = self.run_entrypoint(payload, fetch_head="b" * 40)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("does not match expected FERRIS_COMMIT_SHA", proc.stderr)
        self.assertFalse((ws / "ran").exists())

    def test_failing_step_propagates_exit_code_and_stops(self) -> None:
        """Non-zero step exit code aborts remaining steps and propagates."""
        payload = {
            "steps": [
                {"name": "fail", "run": "exit 7"},
                {"name": "never", "run": 'touch "$FERRIS_WORKSPACE_DIR/after"'},
            ],
            "graph_publish": [],
        }
        proc, ws = self.run_entrypoint(payload)
        self.assertEqual(proc.returncode, 7)
        self.assertFalse((ws / "after").exists())


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
