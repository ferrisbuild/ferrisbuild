"""Local mock GitHub API and Kubernetes API executing real ci-runner containers."""

from __future__ import annotations

import base64
import http.server
import json
import os
import ssl
import subprocess
import sys
import tempfile
import threading
import urllib.parse


class State:
    """Shared in-memory state for the mock GitHub and Kubernetes servers."""

    def __init__(self, repo_git: str, runner_image: str) -> None:
        self.lock = threading.Lock()
        self.repo_git = repo_git
        self.runner_image = runner_image
        self.yamls: dict[str, str | None] = {}
        self.prs: dict[int, dict[str, object]] = {}
        self.default_branch_sha: str = ""
        self.permissions: dict[str, str] = {
            "maintainer": "write",
            "triager": "triage",
            "external": "read",
        }
        self.statuses: list[dict[str, object]] = []
        self.check_runs: dict[int, dict[str, object]] = {}
        self.check_run_patches: list[dict[str, object]] = []
        self.next_check_run_id = 7001
        self.deleted_labels: list[dict[str, str]] = []
        self.secrets: dict[tuple[str, str], dict[str, object]] = {}
        self.pods: dict[tuple[str, str], dict[str, object]] = {}
        self.pod_logs: dict[tuple[str, str], str] = {}
        self.pod_log_queries: list[dict[str, list[str]]] = []
        self.pod_counter = 0

    def spawn_runner_container(
        self,
        namespace: str,
        pod_name: str,
        pod: dict[str, object],
    ) -> None:
        """Runs the pod's steps inside the real ci-runner OCI image via podman."""
        spec = pod.get("spec", {})
        containers = spec.get("containers", [])
        container = containers[0] if containers else {}
        image = container.get("image") or self.runner_image
        secret_name = None
        for volume in spec.get("volumes", []):
            sec = volume.get("secret")
            if isinstance(sec, dict) and sec.get("secretName"):
                secret_name = str(sec["secretName"])
                break
        with self.lock:
            secret = self.secrets.get((namespace, secret_name)) if secret_name else None
            secret_data = dict(secret.get("stringData", {})) if secret else {}
            for key, encoded in (secret.get("data", {}) if secret else {}).items():
                if key not in secret_data:
                    secret_data[key] = base64.b64decode(encoded).decode("utf-8")

        env_map: dict[str, str] = {}
        for item in container.get("env", []):
            name = item.get("name")
            if not name:
                continue
            if "value" in item:
                env_map[name] = str(item["value"])
            elif "valueFrom" in item:
                ref = item["valueFrom"].get("secretKeyRef", {})
                key = ref.get("key")
                if key and key in secret_data:
                    env_map[name] = str(secret_data[key])

        env_map["FERRIS_SANDBOX_GIT_URL"] = "/git/repo.git"
        steps_content = secret_data.get(
            "file--steps.json", '{"steps":[],"graph_publish":[]}'
        )

        def worker() -> None:
            with tempfile.TemporaryDirectory(prefix="ferris-ci-e2e-pod-") as tmp:
                steps_path = os.path.join(tmp, "steps.json")
                with open(steps_path, "w", encoding="utf-8") as handle:
                    handle.write(steps_content)
                cmd = [
                    "podman",
                    "run",
                    "--rm",
                    "-v",
                    f"{steps_path}:/run/ferris-ci/steps.json:ro",
                    "-v",
                    f"{self.repo_git}:/git/repo.git:ro",
                ]
                for key, val in sorted(env_map.items()):
                    cmd.extend(["-e", f"{key}={val}"])
                cmd.append(str(image))
                proc = subprocess.run(
                    cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                with self.lock:
                    self.pod_logs[(namespace, pod_name)] = proc.stdout
                    existing = self.pods.get((namespace, pod_name))
                    if existing is not None:
                        phase = "Succeeded" if proc.returncode == 0 else "Failed"
                        existing["status"] = {
                            "phase": phase,
                            "containerStatuses": [
                                {
                                    "name": container.get("name", "sandbox"),
                                    "state": {
                                        "terminated": {
                                            "exitCode": proc.returncode,
                                        }
                                    },
                                }
                            ],
                        }

        thread = threading.Thread(target=worker, daemon=True)
        thread.start()


def make_github_handler(state: State):
    """Builds the HTTP handler class implementing mock GitHub REST endpoints."""

    class GitHubHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: object) -> None:
            return

        def send_json(self, code: int, payload: object) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def read_json(self) -> dict[str, object]:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            return json.loads(raw.decode("utf-8"))

        def do_GET(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            query = urllib.parse.parse_qs(parsed.query)

            if path == "/_state":
                with state.lock:
                    self.send_json(
                        200,
                        {
                            "statuses": list(state.statuses),
                            "check_runs": dict(state.check_runs),
                            "check_run_patches": list(state.check_run_patches),
                            "deleted_labels": list(state.deleted_labels),
                            "pods": len(state.pods),
                            "pod_log_queries": list(state.pod_log_queries),
                        },
                    )
                return

            if path == "/repos/acme/repo/installation":
                self.send_json(200, {"id": 999})
                return

            if path == "/repos/acme/repo/contents/.ferris/ci.yaml":
                ref = query.get("ref", [""])[0]
                with state.lock:
                    yaml_text = state.yamls.get(ref)
                if yaml_text is None:
                    self.send_json(404, {"message": "Not Found"})
                    return
                encoded = base64.b64encode(yaml_text.encode("utf-8")).decode("ascii")
                self.send_json(
                    200,
                    {
                        "type": "file",
                        "encoding": "base64",
                        "content": encoded,
                    },
                )
                return

            if path.startswith("/repos/acme/repo/collaborators/") and path.endswith(
                "/permission"
            ):
                login = path.split("/")[5]
                with state.lock:
                    perm = state.permissions.get(login, "none")
                self.send_json(200, {"permission": perm})
                return

            if path.startswith("/repos/acme/repo/pulls/"):
                pr_number = int(path.rsplit("/", 1)[1])
                with state.lock:
                    pr = state.prs.get(pr_number)
                if pr is None:
                    self.send_json(404, {"message": "Not Found"})
                    return
                self.send_json(200, pr)
                return

            if path == "/repos/acme/repo/git/ref/heads/main":
                with state.lock:
                    sha = state.default_branch_sha
                self.send_json(200, {"object": {"sha": sha}})
                return

            if path.startswith("/repos/acme/repo/commits/") and path.endswith(
                "/status"
            ):
                sha = path.split("/")[5]
                latest_by_context: dict[str, dict[str, object]] = {}
                with state.lock:
                    for entry in state.statuses:
                        if entry.get("sha") == sha:
                            ctx = str(entry.get("context", ""))
                            latest_by_context[ctx] = entry
                self.send_json(200, {"statuses": list(latest_by_context.values())})
                return

            self.send_json(404, {"message": f"unhandled GET {path}"})

        def do_POST(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            body = self.read_json()

            if path == "/_control":
                with state.lock:
                    for sha, content in body.get("yamls", {}).items():
                        state.yamls[str(sha)] = content
                    for pr_str, pr_val in body.get("prs", {}).items():
                        state.prs[int(pr_str)] = pr_val
                    if "default_branch_sha" in body:
                        state.default_branch_sha = str(body["default_branch_sha"])
                self.send_json(200, {"ok": True})
                return

            if path == "/app/installations/999/access_tokens":
                self.send_json(
                    201,
                    {
                        "token": "ghs_local_test_token",
                        "expires_at": "2099-01-01T00:00:00Z",
                    },
                )
                return

            if path.startswith("/repos/acme/repo/statuses/"):
                sha = path.rsplit("/", 1)[1]
                entry = dict(body)
                entry["sha"] = sha
                with state.lock:
                    state.statuses.append(entry)
                self.send_json(201, entry)
                return

            if path == "/repos/acme/repo/check-runs":
                with state.lock:
                    check_id = state.next_check_run_id
                    state.next_check_run_id += 1
                    record = dict(body)
                    record["id"] = check_id
                    state.check_runs[check_id] = record
                self.send_json(201, record)
                return

            self.send_json(404, {"message": f"unhandled POST {path}"})

        def do_PATCH(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            body = self.read_json()
            if path.startswith("/repos/acme/repo/check-runs/"):
                check_id = int(path.rsplit("/", 1)[1])
                with state.lock:
                    existing = state.check_runs.get(check_id, {"id": check_id})
                    existing.update(body)
                    state.check_runs[check_id] = existing
                    patch_entry = dict(body)
                    patch_entry["id"] = check_id
                    state.check_run_patches.append(patch_entry)
                self.send_json(200, existing)
                return
            self.send_json(404, {"message": f"unhandled PATCH {path}"})

        def do_DELETE(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            if "/labels/" in path:
                parts = path.split("/")
                pr_number = parts[5]
                label = urllib.parse.unquote(parts[7])
                with state.lock:
                    state.deleted_labels.append({"pr": pr_number, "label": label})
                self.send_json(200, [])
                return
            self.send_json(404, {"message": f"unhandled DELETE {path}"})

    return GitHubHandler


def make_kube_handler(state: State):
    """Builds the HTTPS handler class implementing minimal Kubernetes Pod/Secret APIs."""

    class KubeHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: object) -> None:
            return

        def send_json(self, code: int, payload: object) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def send_text(self, code: int, text: str) -> None:
            body = text.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def read_json(self) -> dict[str, object]:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            return json.loads(raw.decode("utf-8"))

        def do_GET(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            if (
                len(parts) == 5
                and parts[:3] == ["api", "v1", "namespaces"]
                and parts[4] == "pods"
            ):
                ns = parts[3]
                with state.lock:
                    items = [
                        pod for (pod_ns, _), pod in state.pods.items() if pod_ns == ns
                    ]
                self.send_json(200, {"items": items})
                return
            if (
                len(parts) == 6
                and parts[:3] == ["api", "v1", "namespaces"]
                and parts[4] == "pods"
            ):
                ns, name = parts[3], parts[5]
                with state.lock:
                    pod = state.pods.get((ns, name))
                if pod is None:
                    self.send_json(404, {"message": "Not Found"})
                    return
                self.send_json(200, pod)
                return
            if (
                len(parts) == 7
                and parts[:3] == ["api", "v1", "namespaces"]
                and parts[4] == "pods"
                and parts[6] == "log"
            ):
                ns, name = parts[3], parts[5]
                query = urllib.parse.parse_qs(parsed.query)
                with state.lock:
                    state.pod_log_queries.append(query)
                    text = state.pod_logs.get((ns, name), "")
                self.send_text(200, text)
                return
            self.send_json(404, {"message": f"unhandled GET {parsed.path}"})

        def do_POST(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            body = self.read_json()
            if (
                len(parts) == 5
                and parts[:3] == ["api", "v1", "namespaces"]
                and parts[4] == "secrets"
            ):
                ns = parts[3]
                meta = body.setdefault("metadata", {})
                name = str(meta["name"])
                meta["namespace"] = ns
                with state.lock:
                    state.secrets[(ns, name)] = body
                self.send_json(201, body)
                return
            if (
                len(parts) == 5
                and parts[:3] == ["api", "v1", "namespaces"]
                and parts[4] == "pods"
            ):
                ns = parts[3]
                meta = body.setdefault("metadata", {})
                with state.lock:
                    state.pod_counter += 1
                    name = meta.get("name") or f"ferris-ci-{state.pod_counter}"
                    meta["name"] = name
                    meta["namespace"] = ns
                    meta.setdefault("uid", f"uid-{state.pod_counter}")
                    body["status"] = {"phase": "Running"}
                    state.pods[(ns, str(name))] = body
                state.spawn_runner_container(ns, str(name), body)
                self.send_json(201, body)
                return
            self.send_json(404, {"message": f"unhandled POST {parsed.path}"})

        def do_PATCH(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            body = self.read_json()
            if (
                len(parts) == 6
                and parts[:3] == ["api", "v1", "namespaces"]
                and parts[4] == "secrets"
            ):
                ns, name = parts[3], parts[5]
                with state.lock:
                    sec = state.secrets.get((ns, name))
                    if sec is None:
                        self.send_json(404, {"message": "Not Found"})
                        return
                    owners = body.get("metadata", {}).get("ownerReferences")
                    if owners is not None:
                        sec.setdefault("metadata", {})["ownerReferences"] = owners
                self.send_json(200, sec)
                return
            if (
                len(parts) == 6
                and parts[:3] == ["api", "v1", "namespaces"]
                and parts[4] == "pods"
            ):
                self.send_json(200, {})
                return
            self.send_json(404, {"message": f"unhandled PATCH {parsed.path}"})

        def do_DELETE(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            parts = [p for p in parsed.path.split("/") if p]
            if (
                len(parts) == 6
                and parts[:3] == ["api", "v1", "namespaces"]
                and parts[4] == "pods"
            ):
                ns, name = parts[3], parts[5]
                with state.lock:
                    state.pods.pop((ns, name), None)
                self.send_json(200, {})
                return
            if (
                len(parts) == 6
                and parts[:3] == ["api", "v1", "namespaces"]
                and parts[4] == "secrets"
            ):
                ns, name = parts[3], parts[5]
                with state.lock:
                    state.secrets.pop((ns, name), None)
                self.send_json(200, {})
                return
            self.send_json(404, {"message": f"unhandled DELETE {parsed.path}"})

    return KubeHandler


def main() -> None:
    """Runs mock GitHub (HTTP) and mock Kubernetes (HTTPS) concurrently."""
    gh_port = int(sys.argv[1])
    k8s_port = int(sys.argv[2])
    cert_file = sys.argv[3]
    key_file = sys.argv[4]
    repo_git = sys.argv[5]
    runner_image = sys.argv[6]

    state = State(repo_git=repo_git, runner_image=runner_image)
    gh_server = http.server.ThreadingHTTPServer(
        ("0.0.0.0", gh_port),
        make_github_handler(state),
    )
    k8s_server = http.server.ThreadingHTTPServer(
        ("0.0.0.0", k8s_port),
        make_kube_handler(state),
    )
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(certfile=cert_file, keyfile=key_file)
    k8s_server.socket = ctx.wrap_socket(k8s_server.socket, server_side=True)

    threading.Thread(target=gh_server.serve_forever, daemon=True).start()
    k8s_server.serve_forever()


if __name__ == "__main__":
    main()
