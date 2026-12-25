//! `ferris` — single binary for local FerrisBuild (`start`, `stop`, `status`,
//! `ui`, `env`) and authenticated cloud/CLI commands (`login`, `token`,
//! `connect`, `mcp`, `report`, `scale-to-zero`, `graph`, `install`,
//! `credential-helper`).
//!
//! `main` stays synchronous so `ferris start` detaches its child daemon before
//! any Tokio runtime thread exists.

mod local;

use include_dir::{include_dir, Dir};

static UI_ASSETS: Dir<'static> = include_dir!("$RBE_UI_DIST");

const USAGE: &str = "ferris — local FerrisBuild server and CLI

LOCAL SERVER:
  ferris start [OPTIONS]       Start local FerrisBuild (127.0.0.1 cache, BES and UI)
  ferris stop [--purge]        Stop local FerrisBuild (--purge deletes local state & cache)
  ferris status [--json]       Show local server status, endpoints and cache usage
  ferris ui                    Open the local FerrisBuild UI in the browser
  ferris env [OPTIONS]         Print or write --config=ferris, -bes and -rbe

START OPTIONS:
  --port <PORT>                Loopback gRPC port (default $FERRIS_LOCAL_PORT or 9094)
  --http-port <PORT>           Loopback HTTP/UI port (default $FERRIS_LOCAL_HTTP_PORT or 8088)
  --cache-gb <GIB>             Local CAS disk cap in GiB (default $FERRIS_LOCAL_CACHE_GB or 4)
  --dir <PATH>                 State directory (default $FERRIS_LOCAL_DIR or ~/.ferris/local)
  --worker                     Enable embedded native local worker ($FERRIS_LOCAL_WORKER)
  --worker-slots <N>           Local worker concurrency ($FERRIS_LOCAL_WORKER_SLOTS)
  --foreground                 Run the server in the foreground instead of daemonizing

ENV OPTIONS:
  --write [PATH]               Insert/update the block in PATH (default ~/.bazelrc)
  --config <NAME>              Config prefix (default ferris; writes <NAME>, <NAME>-bes, <NAME>-rbe)
  --dir <PATH>                 State directory to read active ports from

CLOUD & CLI COMMANDS:
  ferris login                 OAuth2 login (PKCE, loopback) against the OIDC issuer
  ferris token [--refresh]     Print the current access token
  ferris connect [OPTIONS]     Port-forward to a cluster + local proxy with a Bearer token
  ferris mcp                   Stdio MCP server in front of the public MCP endpoint
  ferris report [OPTIONS]      Before/after invoice metrics from BES or neutral JSON
  ferris scale-to-zero [OPTS]  Simulate MIN_NODES=0 over BES history or neutral JSON
  ferris graph <publish|status> [OPTIONS]
                               Extract and upload Bazel dependency graphs, or inspect status
  ferris install               Copy binary to ~/.ferris/bin/ferris-cli and save FERRIS_MCP_URL
  ferris credential-helper get [--github-oidc [--audience <AUD>] | --token-env <VAR>]
                               Bazel credential helper (--credential_helper)";

fn main() {
    if let Err(e) = run() {
        eprintln!("error: {e:#}");
        std::process::exit(1);
    }
}

fn run() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    dispatch(&args)
}

fn dispatch(args: &[String]) -> anyhow::Result<()> {
    match args.first().map(String::as_str) {
        Some("start") => local::cmd_start(&args[1..], &UI_ASSETS),
        Some("stop") => local::cmd_stop(&args[1..]),
        Some("status") => local::cmd_status(&args[1..]),
        Some("ui") => local::cmd_ui(&args[1..]),
        Some("env") => local::cmd_env(&args[1..]),
        Some("--help" | "-h" | "help") | None => {
            println!("{USAGE}");
            Ok(())
        }
        Some(cmd) if ferris_cli::is_subcommand(cmd) => {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            rt.block_on(ferris_cli::dispatch(args))
        }
        Some(other) => anyhow::bail!("unknown command: {other}\n\n{USAGE}"),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::net::TcpListener;
    use std::path::{Path, PathBuf};
    use std::process::{Command, Output, Stdio};

    fn ferris_bin() -> PathBuf {
        let raw = std::env::var("FERRIS_BIN").expect("FERRIS_BIN env var must be set");
        let path = PathBuf::from(&raw);
        if path.is_absolute() {
            return path;
        }
        if let Ok(runfiles) = std::env::var("RUNFILES_DIR") {
            let ws = std::env::var("TEST_WORKSPACE").unwrap_or_else(|_| "_main".to_string());
            let candidate = Path::new(&runfiles).join(&ws).join(&path);
            if candidate.exists() {
                return candidate;
            }
            let alt = Path::new(&runfiles).join("ferrisbuild+").join(&path);
            if alt.exists() {
                return alt;
            }
        }
        path
    }

    fn run_ferris(home: &Path, args: &[&str], extra_env: &[(&str, &str)]) -> Output {
        let mut cmd = Command::new(ferris_bin());
        cmd.args(args)
            .env("HOME", home)
            .env("FERRIS_OIDC_ISSUER", "https://ignored.example.com/realms/x")
            .env("FERRIS_AUTH_ENABLED", "true")
            .env("FERRIS_GRPC_AUTH_ENABLED", "true")
            .env("FERRIS_CAS_S3_BUCKET", "ignored-bucket")
            .env("FERRIS_LEADER_LEASE", "ignored-lease")
            .env("FERRIS_CAS_ENDPOINT", "https://ignored-cas.example:9094")
            .env("FERRIS_SERVER_ENDPOINT", "https://ignored-srv.example:9092")
            .env("FERRIS_WORKER_TOKEN", "ignored-worker-token")
            .env("FERRIS_WORKER_LABELS", "pool=contaminated")
            .env("FERRIS_WORKER_SANDBOX", "off")
            .env("FERRIS_WORKER_NETWORK", "on")
            .env("FERRIS_KEEP_EXECROOT", "1")
            .env("FERRIS_DEFAULT_ACTION_TIMEOUT_SECS", "1")
            .env("FERRIS_EXTRA_PLATFORM_PROPERTIES", "ContaminatedProp");
        for (key, value) in extra_env {
            cmd.env(key, value);
        }
        cmd.output().expect("running ferris binary")
    }

    fn http_get_json(port: u16, path: &str) -> serde_json::Value {
        use std::io::{Read as _, Write as _};
        let mut stream =
            std::net::TcpStream::connect(format!("127.0.0.1:{port}")).expect("connect http");
        let req =
            format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).unwrap();
        let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        serde_json::from_slice(&raw[split + 4..]).unwrap()
    }

    async fn query_exec_enabled(grpc_port: u16) -> bool {
        use rbe_proto::build::bazel::remote::execution::v2::capabilities_client::CapabilitiesClient;
        use rbe_proto::build::bazel::remote::execution::v2::GetCapabilitiesRequest;
        let mut client = CapabilitiesClient::connect(format!("http://127.0.0.1:{grpc_port}"))
            .await
            .unwrap();
        let caps = client
            .get_capabilities(GetCapabilitiesRequest {
                instance_name: String::new(),
            })
            .await
            .unwrap()
            .into_inner();
        caps.execution_capabilities
            .map(|c| c.exec_enabled)
            .unwrap_or(false)
    }

    #[cfg(target_os = "macos")]
    fn sha256_digest(bytes: &[u8]) -> rbe_proto::build::bazel::remote::execution::v2::Digest {
        use sha2::{Digest as _, Sha256};
        rbe_proto::build::bazel::remote::execution::v2::Digest {
            hash: format!("{:x}", Sha256::digest(bytes)),
            size_bytes: bytes.len() as i64,
        }
    }

    #[cfg(target_os = "macos")]
    async fn execute_shell_action(
        grpc_port: u16,
        script: &str,
        output_file: Option<&str>,
    ) -> rbe_proto::build::bazel::remote::execution::v2::ExecuteResponse {
        use prost::Message as _;
        use rbe_proto::build::bazel::remote::execution::v2::content_addressable_storage_client::ContentAddressableStorageClient;
        use rbe_proto::build::bazel::remote::execution::v2::execution_client::ExecutionClient;
        use rbe_proto::build::bazel::remote::execution::v2::{
            batch_update_blobs_request, Action, BatchUpdateBlobsRequest, Command as ReapiCommand,
            Directory, ExecuteRequest, ExecuteResponse,
        };

        let endpoint = format!("http://127.0.0.1:{grpc_port}");
        let mut cas = ContentAddressableStorageClient::connect(endpoint.clone())
            .await
            .unwrap();
        let mut exec = ExecutionClient::connect(endpoint).await.unwrap();

        let empty_dir = Directory::default().encode_to_vec();
        let empty_dir_digest = sha256_digest(&empty_dir);
        let cmd = ReapiCommand {
            arguments: vec!["/bin/sh".to_string(), "-c".to_string(), script.to_string()],
            output_paths: output_file.into_iter().map(String::from).collect(),
            ..Default::default()
        }
        .encode_to_vec();
        let cmd_digest = sha256_digest(&cmd);
        let action = Action {
            command_digest: Some(cmd_digest.clone()),
            input_root_digest: Some(empty_dir_digest.clone()),
            timeout: Some(prost_types::Duration {
                seconds: 30,
                nanos: 0,
            }),
            do_not_cache: true,
            ..Default::default()
        }
        .encode_to_vec();
        let action_digest = sha256_digest(&action);

        cas.batch_update_blobs(BatchUpdateBlobsRequest {
            instance_name: String::new(),
            requests: vec![
                batch_update_blobs_request::Request {
                    digest: Some(empty_dir_digest),
                    data: empty_dir,
                    compressor: 0,
                },
                batch_update_blobs_request::Request {
                    digest: Some(cmd_digest),
                    data: cmd,
                    compressor: 0,
                },
                batch_update_blobs_request::Request {
                    digest: Some(action_digest.clone()),
                    data: action,
                    compressor: 0,
                },
            ],
            digest_function: 1,
        })
        .await
        .unwrap();

        let mut stream = exec
            .execute(ExecuteRequest {
                instance_name: String::new(),
                skip_cache_lookup: true,
                action_digest: Some(action_digest),
                digest_function: 1,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let mut final_op = None;
        while let Some(op) = stream.message().await.unwrap() {
            if op.done {
                final_op = Some(op);
                break;
            }
        }
        let op = final_op.expect("execution stream completed with done=true");
        let Some(rbe_proto::google::longrunning::operation::Result::Response(any)) = op.result
        else {
            panic!("expected ExecuteResponse, got {:?}", op.result);
        };
        ExecuteResponse::decode(any.value.as_slice()).unwrap()
    }

    #[test]
    fn full_daemon_lifecycle_status_env_ui_purge_and_legacy_subcommands() {
        let tmp = tempfile::TempDir::new().unwrap();
        let home = tmp.path().join("home");
        let ferris_home = home.join(".ferris");
        let state_dir = ferris_home.join("local");
        fs::create_dir_all(&ferris_home).unwrap();
        let token_file = ferris_home.join("token.json");
        let config_file = ferris_home.join("config.json");
        fs::write(&token_file, r#"{"access_token":"keep-me"}"#).unwrap();
        fs::write(
            &config_file,
            r#"{"mcp_url":"https://keep.example.com/mcp"}"#,
        )
        .unwrap();

        let stopped = run_ferris(&home, &["status", "--json"], &[]);
        assert!(
            stopped.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&stopped.stderr)
        );
        let stopped_json: serde_json::Value = serde_json::from_slice(&stopped.stdout).unwrap();
        assert_eq!(stopped_json["running"], false);

        let started = run_ferris(&home, &["start", "--port", "0", "--http-port", "0"], &[]);
        assert!(
            started.status.success(),
            "start failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&started.stdout),
            String::from_utf8_lossy(&started.stderr)
        );

        let status = run_ferris(&home, &["status", "--json"], &[]);
        assert!(status.status.success());
        let status_json: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
        assert_eq!(status_json["running"], true);
        assert_eq!(status_json["ready"], true);
        assert_eq!(status_json["worker_requested"], false);
        assert_eq!(status_json["worker_enabled"], false);
        let grpc_port = status_json["port"].as_u64().unwrap() as u16;
        let http_port = status_json["http_port"].as_u64().unwrap() as u16;
        assert_ne!(grpc_port, 0);
        assert_ne!(http_port, 0);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert!(
            !rt.block_on(query_exec_enabled(grpc_port)),
            "start without --worker must advertise exec_enabled=false"
        );
        assert_eq!(
            http_get_json(http_port, "/api/workers"),
            serde_json::json!([])
        );

        let idempotent = run_ferris(&home, &["start"], &[]);
        assert!(
            idempotent.status.success(),
            "idempotent start failed: {}",
            String::from_utf8_lossy(&idempotent.stderr)
        );
        assert!(String::from_utf8_lossy(&idempotent.stdout).contains("already running"));

        let worker_conflict = run_ferris(&home, &["start", "--worker"], &[]);
        assert!(
            !worker_conflict.status.success(),
            "start --worker must fail when daemon runs without worker"
        );
        assert!(
            String::from_utf8_lossy(&worker_conflict.stderr).contains("ferris stop"),
            "{}",
            String::from_utf8_lossy(&worker_conflict.stderr)
        );

        let worker_env_conflict = run_ferris(&home, &["start"], &[("FERRIS_LOCAL_WORKER", "true")]);
        assert!(
            !worker_env_conflict.status.success(),
            "FERRIS_LOCAL_WORKER=true must fail when daemon runs without worker"
        );

        let env_stdout = run_ferris(&home, &["env"], &[]);
        assert!(env_stdout.status.success());
        let env_text = String::from_utf8_lossy(&env_stdout.stdout);
        assert!(
            env_text.contains(&format!(
                "build:ferris --remote_cache=grpc://127.0.0.1:{grpc_port}"
            )),
            "{env_text}"
        );
        assert!(
            env_text.contains(&format!(
                "build:ferris-bes --bes_backend=grpc://127.0.0.1:{grpc_port}"
            )),
            "{env_text}"
        );
        assert!(!env_text.contains("build:ferris-bes --remote_cache"));
        assert!(
            env_text.contains(&format!(
                "build:ferris-rbe --remote_executor=grpc://127.0.0.1:{grpc_port}"
            )),
            "{env_text}"
        );
        assert!(env_text.contains("build:ferris-rbe --noremote_local_fallback"));

        let bazelrc = tmp.path().join("test.bazelrc");
        let bazelrc_arg = bazelrc.to_string_lossy().to_string();
        let write1 = run_ferris(&home, &["env", "--write", &bazelrc_arg], &[]);
        assert!(
            write1.status.success(),
            "{}",
            String::from_utf8_lossy(&write1.stderr)
        );
        let write2 = run_ferris(&home, &["env", "--write", &bazelrc_arg], &[]);
        assert!(write2.status.success());
        let written = fs::read_to_string(&bazelrc).unwrap();
        assert_eq!(written.matches("# >>> ferris local >>>").count(), 1);
        assert!(written.contains(&format!("http://127.0.0.1:{http_port}/builds/")));

        let ui_out = run_ferris(&home, &["ui"], &[("FERRIS_BROWSER_CMD", "true")]);
        assert!(
            ui_out.status.success(),
            "{}",
            String::from_utf8_lossy(&ui_out.stderr)
        );
        assert!(String::from_utf8_lossy(&ui_out.stdout)
            .contains(&format!("http://127.0.0.1:{http_port}/")));

        let mut cred_child = Command::new(ferris_bin())
            .args(["credential-helper", "get", "--token-env", "TEST_FERRIS_TOK"])
            .env("HOME", &home)
            .env("TEST_FERRIS_TOK", "secret-token")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        {
            use std::io::Write as _;
            let mut stdin = cred_child.stdin.take().unwrap();
            stdin
                .write_all(br#"{"uri":"https://example.com"}"#)
                .unwrap();
        }
        let cred_out = cred_child.wait_with_output().unwrap();
        assert!(
            cred_out.status.success(),
            "{}",
            String::from_utf8_lossy(&cred_out.stderr)
        );
        assert!(String::from_utf8_lossy(&cred_out.stdout).contains("Bearer secret-token"));

        let purged = run_ferris(&home, &["stop", "--purge"], &[]);
        assert!(
            purged.status.success(),
            "stop --purge failed: {}",
            String::from_utf8_lossy(&purged.stderr)
        );
        assert!(!state_dir.exists());
        assert_eq!(
            fs::read_to_string(&token_file).unwrap(),
            r#"{"access_token":"keep-me"}"#
        );
        assert_eq!(
            fs::read_to_string(&config_file).unwrap(),
            r#"{"mcp_url":"https://keep.example.com/mcp"}"#
        );
    }

    #[test]
    fn stop_ignores_recycled_pid_when_lock_is_not_held_and_start_reports_port_collision() {
        let tmp = tempfile::TempDir::new().unwrap();
        let home = tmp.path().join("home");
        let dir = tmp.path().join("local-dir");
        fs::create_dir_all(&dir).unwrap();

        let mut unrelated = Command::new("/bin/sleep").arg("30").spawn().unwrap();
        let unrelated_pid = unrelated.id();
        fs::write(dir.join("server.pid"), format!("{unrelated_pid}\n")).unwrap();
        fs::write(
            dir.join("state.json"),
            format!(
                r#"{{"pid":{unrelated_pid},"port":19994,"http_port":18998,"cache_gb":1,"data_dir":"/tmp","started_at":"2026-01-01T00:00:00Z"}}"#
            ),
        )
        .unwrap();

        let dir_arg = dir.to_string_lossy().to_string();
        let stop = run_ferris(&home, &["stop", "--dir", &dir_arg], &[]);
        assert!(
            stop.status.success(),
            "{}",
            String::from_utf8_lossy(&stop.stderr)
        );
        assert!(
            unrelated.try_wait().unwrap().is_none(),
            "stop must never kill an unrelated process when server.lock is not held"
        );
        let _ = unrelated.kill();
        let _ = unrelated.wait();
        assert!(!dir.join("server.pid").exists());
        assert!(!dir.join("state.json").exists());

        let busy = TcpListener::bind("127.0.0.1:0").unwrap();
        let busy_port = busy.local_addr().unwrap().port().to_string();
        let conflict = run_ferris(
            &home,
            &[
                "start",
                "--dir",
                &dir_arg,
                "--port",
                &busy_port,
                "--http-port",
                "0",
            ],
            &[],
        );
        assert!(!conflict.status.success());
        let stderr = String::from_utf8_lossy(&conflict.stderr);
        assert!(
            stderr.contains("Failed to bind") || stderr.contains("Address already in use"),
            "expected bind failure in stderr, got: {stderr}"
        );
        drop(busy);
    }

    #[test]
    fn unknown_subcommand_prints_ferris_usage() {
        let tmp = tempfile::TempDir::new().unwrap();
        let home = tmp.path().join("home");
        let out = run_ferris(&home, &["startt"], &[]);
        assert!(!out.status.success());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("unknown command: startt"), "{stderr}");
        assert!(stderr.contains("ferris start [OPTIONS]"), "{stderr}");
        assert!(stderr.contains("ferris env [OPTIONS]"), "{stderr}");
        assert!(
            !stderr.contains("ferris-cli — authenticated access"),
            "{stderr}"
        );
    }

    #[test]
    fn local_subcommands_support_help_flags() {
        let tmp = tempfile::TempDir::new().unwrap();
        let home = tmp.path().join("home");
        for (subcmd, expected) in [
            ("start", "ferris start [OPTIONS]"),
            ("stop", "ferris stop [OPTIONS]"),
            ("status", "ferris status [OPTIONS]"),
            ("ui", "ferris ui [OPTIONS]"),
            ("env", "ferris env [OPTIONS]"),
        ] {
            for flag in ["--help", "-h"] {
                let out = run_ferris(&home, &[subcmd, flag], &[]);
                assert!(
                    out.status.success(),
                    "{subcmd} {flag} failed: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
                let stdout = String::from_utf8_lossy(&out.stdout);
                assert!(stdout.contains(expected), "{subcmd} {flag}: {stdout}");
            }
        }
    }

    #[test]
    fn start_propagates_twelve_factor_env_and_foreground_exits_cleanly_on_sigint() {
        let tmp = tempfile::TempDir::new().unwrap();
        let home = tmp.path().join("home");
        let dir = tmp.path().join("custom-state");
        let dir_str = dir.to_string_lossy().to_string();

        let started = run_ferris(
            &home,
            &["start", "--port", "0", "--http-port", "0"],
            &[
                ("FERRIS_LOCAL_DIR", &dir_str),
                ("FERRIS_LOCAL_CACHE_GB", "3"),
            ],
        );
        assert!(
            started.status.success(),
            "start failed: {}",
            String::from_utf8_lossy(&started.stderr)
        );
        let status = run_ferris(
            &home,
            &["status", "--json"],
            &[("FERRIS_LOCAL_DIR", &dir_str)],
        );
        assert!(status.status.success());
        let json: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
        assert_eq!(json["running"], true);
        assert_eq!(json["cache_gb"], 3);

        let cache_conflict = run_ferris(
            &home,
            &["start", "--cache-gb", "5"],
            &[("FERRIS_LOCAL_DIR", &dir_str)],
        );
        assert!(!cache_conflict.status.success());

        let stopped = run_ferris(&home, &["stop"], &[("FERRIS_LOCAL_DIR", &dir_str)]);
        assert!(stopped.status.success());

        let fg_dir = tmp.path().join("fg-state");
        let fg_dir_str = fg_dir.to_string_lossy().to_string();
        let mut child = Command::new(ferris_bin())
            .args([
                "start",
                "--foreground",
                "--port",
                "0",
                "--http-port",
                "0",
                "--dir",
                &fg_dir_str,
            ])
            .env("HOME", &home)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !fg_dir.join("state.json").exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        assert!(fg_dir.join("state.json").exists(), "foreground never bound");
        unsafe {
            libc::kill(child.id() as i32, libc::SIGINT);
        }
        let exit_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let status = loop {
            if let Some(st) = child.try_wait().unwrap() {
                break st;
            }
            assert!(
                std::time::Instant::now() < exit_deadline,
                "foreground did not exit promptly on SIGINT"
            );
            std::thread::sleep(std::time::Duration::from_millis(25));
        };
        assert!(status.success(), "foreground exited with {status}");
        assert!(!fg_dir.join("state.json").exists());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_worker_degrades_cleanly_on_missing_bwrap_or_apparmor() {
        use std::os::unix::fs::PermissionsExt as _;

        let tmp = tempfile::TempDir::new().unwrap();
        let home = tmp.path().join("home");
        let dir1 = tmp.path().join("missing-bwrap-dir");
        let dir1_str = dir1.to_string_lossy().to_string();
        let missing_bwrap = tmp.path().join("does-not-exist-bwrap");
        let missing_str = missing_bwrap.to_string_lossy().to_string();

        let started = run_ferris(
            &home,
            &[
                "start",
                "--worker",
                "--port",
                "0",
                "--http-port",
                "0",
                "--dir",
                &dir1_str,
            ],
            &[("FERRIS_LOCAL_WORKER_BWRAP", &missing_str)],
        );
        assert!(
            started.status.success(),
            "degraded start should succeed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&started.stdout),
            String::from_utf8_lossy(&started.stderr)
        );
        let status = run_ferris(&home, &["status", "--json", "--dir", &dir1_str], &[]);
        assert!(status.status.success());
        let json: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
        assert_eq!(json["running"], true);
        assert_eq!(json["ready"], true);
        assert_eq!(json["worker_requested"], true);
        assert_eq!(json["worker_enabled"], false);
        assert!(json["worker_note"]
            .as_str()
            .unwrap_or_default()
            .contains("bwrap"));
        let grpc_port = json["port"].as_u64().unwrap() as u16;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert!(!rt.block_on(query_exec_enabled(grpc_port)));
        assert!(run_ferris(&home, &["stop", "--dir", &dir1_str], &[])
            .status
            .success());

        let fake_bwrap = tmp.path().join("fake-apparmor-bwrap");
        fs::write(
            &fake_bwrap,
            "#!/bin/sh\necho 'bwrap: setting up uid map: Permission denied' >&2\nexit 1\n",
        )
        .unwrap();
        fs::set_permissions(&fake_bwrap, fs::Permissions::from_mode(0o755)).unwrap();
        let fake_str = fake_bwrap.to_string_lossy().to_string();
        let dir2 = tmp.path().join("apparmor-dir");
        let dir2_str = dir2.to_string_lossy().to_string();

        let started2 = run_ferris(
            &home,
            &[
                "start",
                "--worker",
                "--port",
                "0",
                "--http-port",
                "0",
                "--dir",
                &dir2_str,
            ],
            &[("FERRIS_LOCAL_WORKER_BWRAP", &fake_str)],
        );
        assert!(
            started2.status.success(),
            "AppArmor-degraded start should succeed: {}",
            String::from_utf8_lossy(&started2.stderr)
        );
        assert!(
            String::from_utf8_lossy(&started2.stdout).contains("AppArmor"),
            "{}",
            String::from_utf8_lossy(&started2.stdout)
        );
        let status2 = run_ferris(&home, &["status", "--json", "--dir", &dir2_str], &[]);
        let json2: serde_json::Value = serde_json::from_slice(&status2.stdout).unwrap();
        assert_eq!(json2["worker_requested"], true);
        assert_eq!(json2["worker_enabled"], false);
        assert!(json2["worker_note"]
            .as_str()
            .unwrap_or_default()
            .contains("AppArmor"));
        assert!(run_ferris(&home, &["stop", "--dir", &dir2_str], &[])
            .status
            .success());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_worker_executes_reapi_action_ignores_contaminated_env_and_stops_cleanly() {
        let tmp = tempfile::TempDir::new().unwrap();
        let home = tmp.path().join("home");
        let ferris_home = home.join(".ferris");
        fs::create_dir_all(&ferris_home).unwrap();
        let token_file = ferris_home.join("token.json");
        fs::write(&token_file, r#"{"access_token":"keep-cloud-token"}"#).unwrap();

        let started = run_ferris(
            &home,
            &[
                "start",
                "--worker",
                "--worker-slots",
                "2",
                "--port",
                "0",
                "--http-port",
                "0",
            ],
            &[],
        );
        assert!(
            started.status.success(),
            "start --worker failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&started.stdout),
            String::from_utf8_lossy(&started.stderr)
        );

        let status = run_ferris(&home, &["status", "--json"], &[]);
        assert!(status.status.success());
        let status_json: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
        assert_eq!(status_json["worker_requested"], true);
        assert_eq!(status_json["worker_enabled"], true);
        assert_eq!(status_json["worker_slots"], 2);
        assert_eq!(status_json["worker_id"], "local");
        let grpc_port = status_json["port"].as_u64().unwrap() as u16;
        let http_port = status_json["http_port"].as_u64().unwrap() as u16;

        let slots_conflict = run_ferris(&home, &["start", "--worker", "--worker-slots", "1"], &[]);
        assert!(!slots_conflict.status.success());

        let workers = http_get_json(http_port, "/api/workers");
        let worker_list = workers.as_array().expect("/api/workers returns array");
        assert!(
            worker_list.iter().any(|w| w["worker_id"] == "local"),
            "expected local worker in {workers}"
        );

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        assert!(rt.block_on(query_exec_enabled(grpc_port)));

        let exec_resp = rt.block_on(execute_shell_action(
            grpc_port,
            "echo hello-seatbelt > out.txt; echo stdout-ok",
            Some("out.txt"),
        ));
        let action_res = exec_resp.result.expect("action result");
        assert_eq!(action_res.exit_code, 0);
        assert_eq!(action_res.stdout_raw, b"stdout-ok\n");
        assert_eq!(action_res.output_files.len(), 1);
        let worker_dir = ferris_home.join("local/worker");
        let leaked_execs: Vec<_> = fs::read_dir(&worker_dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| {
                let name = e.file_name().to_string_lossy().to_string();
                name.starts_with("exec-") || name.ends_with(".sb")
            })
            .collect();
        assert!(
            leaked_execs.is_empty(),
            "execroot/profile must be cleaned despite FERRIS_KEEP_EXECROOT=1: {leaked_execs:?}"
        );

        let slow = rt.spawn(execute_shell_action(grpc_port, "sleep 60", None));
        let wait_exec = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < wait_exec {
            let has_exec = fs::read_dir(&worker_dir)
                .unwrap()
                .filter_map(Result::ok)
                .any(|e| e.file_name().to_string_lossy().starts_with("exec-"));
            if has_exec {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }

        let stop_started = std::time::Instant::now();
        let stopped = run_ferris(&home, &["stop"], &[]);
        assert!(
            stopped.status.success(),
            "stop failed: {}",
            String::from_utf8_lossy(&stopped.stderr)
        );
        assert!(
            stop_started.elapsed() < std::time::Duration::from_secs(8),
            "stop took {:?} (should finish well before SIGKILL)",
            stop_started.elapsed()
        );
        slow.abort();

        let leftover_after_stop: Vec<_> = fs::read_dir(&worker_dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| {
                let name = e.file_name().to_string_lossy().to_string();
                name.starts_with("exec-") || name.ends_with(".sb")
            })
            .collect();
        assert!(
            leftover_after_stop.is_empty(),
            "leftover execroot/.sb after SIGTERM stop: {leftover_after_stop:?}"
        );

        let fg_dir = tmp.path().join("fg-worker");
        let fg_dir_str = fg_dir.to_string_lossy().to_string();
        let mut fg_child = Command::new(ferris_bin())
            .args([
                "start",
                "--foreground",
                "--worker",
                "--port",
                "0",
                "--http-port",
                "0",
                "--dir",
                &fg_dir_str,
            ])
            .env("HOME", &home)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let state_deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let fg_grpc_port = loop {
            if let Ok(bytes) = fs::read(fg_dir.join("state.json")) {
                if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                    if val["worker_enabled"] == true {
                        break val["port"].as_u64().unwrap() as u16;
                    }
                }
            }
            assert!(
                std::time::Instant::now() < state_deadline,
                "foreground worker did not register"
            );
            std::thread::sleep(std::time::Duration::from_millis(25));
        };
        let fg_slow = rt.spawn(execute_shell_action(fg_grpc_port, "sleep 60", None));
        let fg_worker_dir = fg_dir.join("worker");
        let wait_fg_exec = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < wait_fg_exec {
            if fs::read_dir(&fg_worker_dir)
                .ok()
                .into_iter()
                .flatten()
                .filter_map(Result::ok)
                .any(|e| e.file_name().to_string_lossy().starts_with("exec-"))
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        let sigint_started = std::time::Instant::now();
        unsafe {
            libc::kill(fg_child.id() as i32, libc::SIGINT);
        }
        let fg_exit = loop {
            if let Some(st) = fg_child.try_wait().unwrap() {
                break st;
            }
            assert!(
                sigint_started.elapsed() < std::time::Duration::from_secs(8),
                "foreground worker did not stop on SIGINT"
            );
            std::thread::sleep(std::time::Duration::from_millis(25));
        };
        fg_slow.abort();
        assert!(fg_exit.success(), "foreground worker exited with {fg_exit}");
        let leftover_fg: Vec<_> = fs::read_dir(&fg_worker_dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| {
                let name = e.file_name().to_string_lossy().to_string();
                name.starts_with("exec-") || name.ends_with(".sb")
            })
            .collect();
        assert!(
            leftover_fg.is_empty(),
            "leftover execroot/.sb after SIGINT: {leftover_fg:?}"
        );

        let purged = run_ferris(&home, &["stop", "--purge"], &[]);
        assert!(purged.status.success());
        assert!(!ferris_home.join("local").exists());
        assert_eq!(
            fs::read_to_string(&token_file).unwrap(),
            r#"{"access_token":"keep-cloud-token"}"#
        );
    }
}
