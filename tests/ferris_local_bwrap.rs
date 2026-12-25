//! Privileged Linux end-to-end test for `ferris start --worker` using real
//! rootless `bwrap` (`rbe:privileged-test`, gated by `RBE_PRIVILEGED_TESTS=1`).

#[cfg(target_os = "linux")]
mod linux_bwrap {
    use std::fs;
    use std::io::{Read as _, Write as _};
    use std::net::TcpStream;
    use std::path::{Path, PathBuf};
    use std::process::{Command, Output, Stdio};
    use std::time::{Duration, Instant};

    use prost::Message as _;
    use rbe_proto::build::bazel::remote::execution::v2::capabilities_client::CapabilitiesClient;
    use rbe_proto::build::bazel::remote::execution::v2::content_addressable_storage_client::ContentAddressableStorageClient;
    use rbe_proto::build::bazel::remote::execution::v2::execution_client::ExecutionClient;
    use rbe_proto::build::bazel::remote::execution::v2::{
        batch_update_blobs_request, Action, BatchUpdateBlobsRequest, Command as ReapiCommand,
        Digest, Directory, ExecuteRequest, ExecuteResponse, GetCapabilitiesRequest,
    };
    use sha2::{Digest as _, Sha256};

    fn resolve_runfile(var: &str) -> PathBuf {
        let raw = std::env::var(var).unwrap_or_else(|_| panic!("{var} must be set"));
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
        let mut cmd = Command::new(resolve_runfile("FERRIS_BIN"));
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
        let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).expect("connect http");
        let req =
            format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).unwrap();
        let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        serde_json::from_slice(&raw[split + 4..]).unwrap()
    }

    fn sha256_digest(bytes: &[u8]) -> Digest {
        Digest {
            hash: format!("{:x}", Sha256::digest(bytes)),
            size_bytes: bytes.len() as i64,
        }
    }

    async fn execute_shell_action(
        grpc_port: u16,
        script: &str,
        output_file: Option<&str>,
    ) -> ExecuteResponse {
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn linux_ferris_start_worker_runs_rootless_bwrap_reapi_e2e() {
        if std::env::var_os("RBE_PRIVILEGED_TESTS").is_none() {
            return;
        }
        let bwrap = resolve_runfile("RBE_TEST_BWRAP");
        let bwrap_str = bwrap.to_string_lossy().to_string();

        let tmp = tempfile::TempDir::new().unwrap();
        let home = tmp.path().join("home");
        let ferris_home = home.join(".ferris");
        fs::create_dir_all(&ferris_home).unwrap();
        let token_file = ferris_home.join("token.json");
        fs::write(&token_file, r#"{"access_token":"keep-linux-token"}"#).unwrap();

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
            &[("FERRIS_LOCAL_WORKER_BWRAP", &bwrap_str)],
        );
        assert!(
            started.status.success(),
            "start --worker failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&started.stdout),
            String::from_utf8_lossy(&started.stderr)
        );

        let status = run_ferris(&home, &["status", "--json"], &[]);
        assert!(status.status.success());
        let json: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
        assert_eq!(json["running"], true);
        assert_eq!(json["ready"], true);
        assert_eq!(json["worker_requested"], true);
        assert_eq!(json["worker_enabled"], true);
        assert_eq!(json["worker_slots"], 2);
        assert_eq!(json["worker_id"], "local");
        let grpc_port = json["port"].as_u64().unwrap() as u16;
        let http_port = json["http_port"].as_u64().unwrap() as u16;

        let workers = http_get_json(http_port, "/api/workers");
        let list = workers.as_array().expect("/api/workers returns array");
        assert!(
            list.iter().any(|w| w["worker_id"] == "local"),
            "expected local worker in {workers}"
        );

        let mut caps_client = CapabilitiesClient::connect(format!("http://127.0.0.1:{grpc_port}"))
            .await
            .unwrap();
        let caps = caps_client
            .get_capabilities(GetCapabilitiesRequest {
                instance_name: String::new(),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(
            caps.execution_capabilities
                .expect("execution capabilities")
                .exec_enabled
        );

        let resp = execute_shell_action(
            grpc_port,
            "echo hello-bwrap > out.txt; echo bwrap-ok",
            Some("out.txt"),
        )
        .await;
        let result = resp.result.expect("action result");
        assert_eq!(result.exit_code, 0);
        assert_eq!(result.stdout_raw, b"bwrap-ok\n");
        assert_eq!(result.output_files.len(), 1);
        let meta = result.execution_metadata.expect("execution metadata");
        assert_eq!(meta.worker, "local");
        assert!(meta.execution_start_timestamp.is_some());
        assert!(meta.execution_completed_timestamp.is_some());

        let worker_dir = ferris_home.join("local/worker");
        let leaked: Vec<_> = fs::read_dir(&worker_dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with("exec-"))
            .collect();
        assert!(
            leaked.is_empty(),
            "execroot must be cleaned despite FERRIS_KEEP_EXECROOT=1: {leaked:?}"
        );

        let slow = tokio::spawn(execute_shell_action(grpc_port, "sleep 60", None));
        let wait_exec = Instant::now() + Duration::from_secs(5);
        while Instant::now() < wait_exec {
            if fs::read_dir(&worker_dir)
                .unwrap()
                .filter_map(Result::ok)
                .any(|e| e.file_name().to_string_lossy().starts_with("exec-"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let stop_started = Instant::now();
        let stopped = run_ferris(&home, &["stop", "--purge"], &[]);
        assert!(
            stopped.status.success(),
            "stop --purge failed: {}",
            String::from_utf8_lossy(&stopped.stderr)
        );
        assert!(
            stop_started.elapsed() < Duration::from_secs(8),
            "stop took {:?} (should finish well before SIGKILL)",
            stop_started.elapsed()
        );
        slow.abort();
        assert!(!ferris_home.join("local").exists());
        assert_eq!(
            fs::read_to_string(&token_file).unwrap(),
            r#"{"access_token":"keep-linux-token"}"#
        );

        let fg_dir = tmp.path().join("fg-bwrap");
        let fg_dir_str = fg_dir.to_string_lossy().to_string();
        let mut fg_child = Command::new(resolve_runfile("FERRIS_BIN"))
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
            .env("FERRIS_LOCAL_WORKER_BWRAP", &bwrap_str)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let reg_deadline = Instant::now() + Duration::from_secs(10);
        let fg_port = loop {
            if let Ok(bytes) = fs::read(fg_dir.join("state.json")) {
                if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                    if val["worker_enabled"] == true {
                        break val["port"].as_u64().unwrap() as u16;
                    }
                }
            }
            assert!(Instant::now() < reg_deadline, "fg worker did not register");
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        let fg_slow = tokio::spawn(execute_shell_action(fg_port, "sleep 60", None));
        let fg_worker_dir = fg_dir.join("worker");
        let wait_fg = Instant::now() + Duration::from_secs(5);
        while Instant::now() < wait_fg {
            if fs::read_dir(&fg_worker_dir)
                .ok()
                .into_iter()
                .flatten()
                .filter_map(Result::ok)
                .any(|e| e.file_name().to_string_lossy().starts_with("exec-"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let sigint_started = Instant::now();
        unsafe {
            libc::kill(fg_child.id() as i32, libc::SIGINT);
        }
        let fg_status = loop {
            if let Some(st) = fg_child.try_wait().unwrap() {
                break st;
            }
            assert!(
                sigint_started.elapsed() < Duration::from_secs(8),
                "foreground bwrap worker did not stop on SIGINT"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        fg_slow.abort();
        assert!(fg_status.success(), "foreground exited with {fg_status}");
    }
}
