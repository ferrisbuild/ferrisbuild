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
  ferris env [OPTIONS]         Print or write --config=ferris and --config=ferris-bes

START OPTIONS:
  --port <PORT>                Loopback gRPC port (default 9094)
  --http-port <PORT>           Loopback HTTP/UI port (default 8088)
  --cache-gb <GIB>             Local CAS disk cap in GiB (default 4)
  --dir <PATH>                 State directory (default $FERRIS_LOCAL_DIR or ~/.ferris/local)
  --foreground                 Run the server in the foreground instead of daemonizing

ENV OPTIONS:
  --write [PATH]               Insert/update the block in PATH (default ~/.bazelrc)
  --config <NAME>              Config prefix (default ferris; writes <NAME> and <NAME>-bes)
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
            .env("FERRIS_LEADER_LEASE", "ignored-lease");
        for (key, value) in extra_env {
            cmd.env(key, value);
        }
        cmd.output().expect("running ferris binary")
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
        let grpc_port = status_json["port"].as_u64().unwrap() as u16;
        let http_port = status_json["http_port"].as_u64().unwrap() as u16;
        assert_ne!(grpc_port, 0);
        assert_ne!(http_port, 0);

        let idempotent = run_ferris(&home, &["start"], &[]);
        assert!(
            idempotent.status.success(),
            "idempotent start failed: {}",
            String::from_utf8_lossy(&idempotent.stderr)
        );
        assert!(String::from_utf8_lossy(&idempotent.stdout).contains("already running"));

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
}
