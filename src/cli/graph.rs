//! `ferris-cli graph publish` and `ferris-cli graph status` subcommands.
//!
//! Extracts the Bazel target graph with an optional caller rc and BES disabled,
//! recent commit history with paths relative to the checkout, and the Bzlmod
//! module graph. It packs them into a compact `zstd` [`GraphSnapshot`] v1 and
//! publishes it to `PUT /api/graphs/{workspace}`.

use std::future::Future;
use std::io::{BufReader, Cursor};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Instant;

use anyhow::{bail, Context, Result};
use chrono::Utc;
use reqwest::StatusCode;
use serde::Deserialize;

use rbe_graph::{
    build_snapshot, encode_zstd, normalize_workspace_name, parse_bazel_query, parse_git_log,
    parse_mod_graph, validate_workspace_name, EncodedSnapshot, GraphIndex, ModuleSnapshot,
    ParsedQuery, SnapshotMeta, GIT_COMMIT_MARKER,
};

const DEFAULT_SINCE: &str = "6 months ago";
const GRAPH_SHA256_HEADER: &str = "x-graph-sha256";

const GRAPH_USAGE: &str = "USAGE:
  ferris-cli graph publish [OPTIONS]
  ferris-cli graph status [OPTIONS]

PUBLISH OPTIONS:
  --workspace <NAME>  Workspace slug (default: module name in MODULE.bazel or directory name)
  --dir <PATH>        Workspace checkout directory (default: .)
  --bazel <BIN>       Bazel binary (default: bazelisk in PATH, else bazel)
  --bazelrc <PATH>    Extra Bazel startup rc for query and mod graph; BES is disabled explicitly
  --api-url <URL>     FerrisBuild base URL (default: FERRIS_API_URL or FERRIS_MCP_URL)
  --tenant <TENANT>   Optional target tenant query parameter
  --since <EXPR>      Git history window for change counts (default: \"6 months ago\")
  --no-git            Skip git log extraction
  --no-modules        Skip bazel mod graph extraction
  --dry-run           Build and report snapshot stats without uploading
  --github-oidc       Authenticate with a GitHub Actions OIDC JWT (public_bes default branch)
  --audience <URL>    OIDC audience for --github-oidc (default: FERRIS_GITHUB_AUDIENCE or --api-url origin)

STATUS OPTIONS:
  --workspace <NAME>  Workspace slug (default: module name in MODULE.bazel or directory name)
  --dir <PATH>        Workspace checkout directory (default: .)
  --api-url <URL>     FerrisBuild base URL (default: FERRIS_API_URL or FERRIS_MCP_URL)
  --tenant <TENANT>   Optional tenant query parameter";

#[derive(Debug, Clone)]
struct PublishArgs {
    workspace: Option<String>,
    dir: PathBuf,
    bazel: Option<String>,
    bazelrc: Option<PathBuf>,
    api_url: Option<String>,
    tenant: Option<String>,
    since: String,
    no_git: bool,
    no_modules: bool,
    dry_run: bool,
    github_oidc: bool,
    audience: Option<String>,
}

#[derive(Debug, Clone)]
struct StatusArgs {
    workspace: Option<String>,
    dir: PathBuf,
    api_url: Option<String>,
    tenant: Option<String>,
}

struct ExtractedSnapshot {
    workspace: String,
    encoded: EncodedSnapshot,
    total_nodes: usize,
    rule_count: usize,
    source_count: usize,
    generated_count: usize,
    external_count: usize,
    edge_count: usize,
    deliverable_count: usize,
    module_count: usize,
    meta: SnapshotMeta,
    total_ms: u64,
}

#[derive(Debug, Deserialize)]
struct StatusSummary {
    #[serde(default)]
    total_nodes: usize,
    #[serde(default)]
    edge_count: usize,
    #[serde(default)]
    deliverable_count: usize,
    #[serde(default)]
    module_count: usize,
    meta: Option<SnapshotMeta>,
}

#[derive(Debug, Deserialize)]
struct RemoteGraphMeta {
    sha256: String,
    compressed_bytes: u64,
    summary: StatusSummary,
}

#[derive(Debug, Deserialize)]
struct RemoteWorkspaceStatus {
    state: String,
    #[serde(default)]
    tenant: String,
    workspace: String,
    meta: Option<RemoteGraphMeta>,
    error: Option<String>,
}

enum AuthMode {
    None,
    Static(String),
    Oidc,
}

/// Entry point for `ferris-cli graph <subcommand> ...`.
pub async fn run(args: &[String]) -> Result<()> {
    match args.first().map(String::as_str) {
        Some("publish") => {
            if let Some(parsed) = parse_publish_args(&args[1..])? {
                run_publish(parsed).await
            } else {
                println!("{GRAPH_USAGE}");
                Ok(())
            }
        }
        Some("status") => {
            if let Some(parsed) = parse_status_args(&args[1..])? {
                run_status(parsed).await
            } else {
                println!("{GRAPH_USAGE}");
                Ok(())
            }
        }
        Some("--help" | "-h" | "help") | None => {
            println!("{GRAPH_USAGE}");
            Ok(())
        }
        Some(other) => bail!("unknown graph subcommand: {other}\n\n{GRAPH_USAGE}"),
    }
}

fn parse_publish_args(args: &[String]) -> Result<Option<PublishArgs>> {
    let mut workspace = None;
    let mut dir = PathBuf::from(".");
    let mut bazel = None;
    let mut bazelrc = None;
    let mut api_url = None;
    let mut tenant = None;
    let mut since = DEFAULT_SINCE.to_string();
    let mut no_git = false;
    let mut no_modules = false;
    let mut dry_run = false;
    let mut github_oidc = false;
    let mut audience = None;

    let mut iter = args.iter();
    while let Some(flag) = iter.next() {
        let mut value = || {
            iter.next()
                .cloned()
                .with_context(|| format!("{flag} needs a value"))
        };
        match flag.as_str() {
            "--workspace" => workspace = Some(value()?),
            "--dir" => dir = PathBuf::from(value()?),
            "--bazel" => bazel = Some(value()?),
            "--bazelrc" => bazelrc = Some(PathBuf::from(value()?)),
            "--api-url" => api_url = Some(value()?),
            "--tenant" => tenant = Some(value()?),
            "--since" => since = value()?,
            "--no-git" => no_git = true,
            "--no-modules" => no_modules = true,
            "--dry-run" => dry_run = true,
            "--github-oidc" => github_oidc = true,
            "--audience" => {
                github_oidc = true;
                audience = Some(value()?);
            }
            "--help" | "-h" => return Ok(None),
            other => bail!("unknown graph publish flag: {other}"),
        }
    }

    Ok(Some(PublishArgs {
        workspace,
        dir,
        bazel,
        bazelrc,
        api_url,
        tenant,
        since,
        no_git,
        no_modules,
        dry_run,
        github_oidc,
        audience,
    }))
}

fn parse_status_args(args: &[String]) -> Result<Option<StatusArgs>> {
    let mut workspace = None;
    let mut dir = PathBuf::from(".");
    let mut api_url = None;
    let mut tenant = None;

    let mut iter = args.iter();
    while let Some(flag) = iter.next() {
        let mut value = || {
            iter.next()
                .cloned()
                .with_context(|| format!("{flag} needs a value"))
        };
        match flag.as_str() {
            "--workspace" => workspace = Some(value()?),
            "--dir" => dir = PathBuf::from(value()?),
            "--api-url" => api_url = Some(value()?),
            "--tenant" => tenant = Some(value()?),
            "--help" | "-h" => return Ok(None),
            other => bail!("unknown graph status flag: {other}"),
        }
    }

    Ok(Some(StatusArgs {
        workspace,
        dir,
        api_url,
        tenant,
    }))
}

fn detect_workspace_name(explicit: Option<&str>, dir: &Path) -> Result<String> {
    if let Some(name) = explicit {
        validate_workspace_name(name).map_err(|e| anyhow::anyhow!(e))?;
        return Ok(name.to_string());
    }
    if let Some(module_name) = parse_module_name_from_file(&dir.join("MODULE.bazel")) {
        let normalized = normalize_workspace_name(&module_name);
        if validate_workspace_name(&normalized).is_ok() {
            return Ok(normalized);
        }
    }
    let canonical = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    let dir_name = canonical
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("workspace");
    Ok(normalize_workspace_name(dir_name))
}

fn parse_module_name_from_file(path: &Path) -> Option<String> {
    let contents = std::fs::read_to_string(path).ok()?;
    parse_module_name_from_text(&contents)
}

fn is_starlark_ident_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn skip_starlark_string(bytes: &[u8], start: usize) -> Option<usize> {
    let quote = *bytes.get(start)?;
    if quote != b'"' && quote != b'\'' {
        return None;
    }
    let triple = start + 2 < bytes.len() && bytes[start + 1] == quote && bytes[start + 2] == quote;
    let mut i = start + if triple { 3 } else { 1 };
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\\' {
            i = (i + 2).min(bytes.len());
            continue;
        }
        if triple {
            if i + 2 < bytes.len()
                && bytes[i] == quote
                && bytes[i + 1] == quote
                && bytes[i + 2] == quote
            {
                return Some(i + 3);
            }
        } else if b == quote {
            return Some(i + 1);
        }
        i += 1;
    }
    Some(bytes.len())
}

fn strip_starlark_comments(contents: &str) -> String {
    let bytes = contents.as_bytes();
    let mut out = String::with_capacity(contents.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'"' || b == b'\'' {
            let end = skip_starlark_string(bytes, i).unwrap_or(bytes.len());
            out.push_str(&contents[i..end]);
            i = end;
            continue;
        }
        if b == b'#' {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        let ch = contents[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn find_matching_paren(text: &str, open_idx: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut depth = 0usize;
    let mut i = open_idx;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'"' || b == b'\'' {
            i = skip_starlark_string(bytes, i).unwrap_or(bytes.len());
            continue;
        }
        if b == b'(' {
            depth += 1;
        } else if b == b')' {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

fn parse_quoted_string_value(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let quote = *bytes.first()?;
    if quote != b'"' && quote != b'\'' {
        return None;
    }
    let end = skip_starlark_string(bytes, 0)?;
    let triple = bytes.len() >= 3 && bytes[1] == quote && bytes[2] == quote;
    let delim_len = if triple { 3 } else { 1 };
    if end < delim_len * 2 {
        return None;
    }
    let candidate = raw[delim_len..end - delim_len].trim();
    if candidate.is_empty() {
        None
    } else {
        Some(candidate.to_string())
    }
}

fn parse_name_kwarg_from_block(block: &str) -> Option<String> {
    let bytes = block.as_bytes();
    let mut i = 0;
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'"' || b == b'\'' {
            i = skip_starlark_string(bytes, i).unwrap_or(bytes.len());
            continue;
        }
        match b {
            b'(' => {
                paren_depth += 1;
                i += 1;
                continue;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
                continue;
            }
            b'[' | b'{' => {
                bracket_depth += 1;
                i += 1;
                continue;
            }
            b']' | b'}' => {
                bracket_depth = bracket_depth.saturating_sub(1);
                i += 1;
                continue;
            }
            _ => {}
        }
        if paren_depth == 0
            && bracket_depth == 0
            && block[i..].starts_with("name")
            && (i == 0 || !is_starlark_ident_byte(bytes[i - 1]))
            && bytes
                .get(i + "name".len())
                .is_none_or(|&next| !is_starlark_ident_byte(next))
        {
            let after_name = block[i + "name".len()..].trim_start();
            if let Some(after_eq) = after_name.strip_prefix('=') {
                if !after_eq.starts_with('=') {
                    if let Some(value) = parse_quoted_string_value(after_eq.trim_start()) {
                        return Some(value);
                    }
                }
            }
        }
        i += 1;
    }
    None
}

fn parse_module_name_from_text(contents: &str) -> Option<String> {
    let cleaned = strip_starlark_comments(contents);
    let bytes = cleaned.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'"' || b == b'\'' {
            i = skip_starlark_string(bytes, i).unwrap_or(bytes.len());
            continue;
        }
        if cleaned[i..].starts_with("module")
            && (i == 0 || !is_starlark_ident_byte(bytes[i - 1]))
            && bytes
                .get(i + "module".len())
                .is_none_or(|&next| !is_starlark_ident_byte(next))
        {
            let mut open = i + "module".len();
            while open < bytes.len() && bytes[open].is_ascii_whitespace() {
                open += 1;
            }
            if bytes.get(open) == Some(&b'(') {
                let close = find_matching_paren(&cleaned, open)?;
                let block = &cleaned[open + 1..close];
                if let Some(name) = parse_name_kwarg_from_block(block) {
                    return Some(name);
                }
                i = close + 1;
                continue;
            }
        }
        i += 1;
    }
    None
}

fn resolve_bazel_binary(explicit: Option<&str>) -> String {
    if let Some(bin) = explicit {
        return bin.to_string();
    }
    if command_in_path("bazelisk") {
        "bazelisk".to_string()
    } else {
        "bazel".to_string()
    }
}

fn command_in_path(binary: &str) -> bool {
    let Some(path_var) = std::env::var_os("PATH") else {
        return false;
    };
    std::env::split_paths(&path_var).any(|dir| {
        let candidate = dir.join(binary);
        candidate.is_file()
    })
}

fn resolve_base_url(configured: Option<String>) -> Result<String> {
    let mcp_url = match crate::env::var("FERRIS_MCP_URL") {
        Some(url) => Some(url),
        None => crate::store::load_settings()?.mcp_url,
    };
    match configured {
        Some(url) => crate::report::api_url(Some(url), None),
        None => crate::report::api_url(crate::env::var("FERRIS_API_URL"), mcp_url),
    }
}

fn resolve_static_token() -> Option<String> {
    let token_env = crate::env::var("FERRIS_TOKEN_ENV").unwrap_or_else(|| "FERRIS_TOKEN".into());
    crate::env::var(&token_env)
        .or_else(|| std::env::var(&token_env).ok())
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn extract_snapshot_blocking(args: &PublishArgs) -> Result<ExtractedSnapshot> {
    extract_snapshot_blocking_with_git(args, "git")
}

fn extract_snapshot_blocking_with_git(args: &PublishArgs, git: &str) -> Result<ExtractedSnapshot> {
    let total_start = Instant::now();
    let workspace = detect_workspace_name(args.workspace.as_deref(), &args.dir)?;
    let bazel = resolve_bazel_binary(args.bazel.as_deref());
    let bazelrc = match &args.bazelrc {
        Some(path) if path.is_absolute() => Some(path.clone()),
        Some(path) => Some(std::env::current_dir()?.join(path)),
        None => None,
    };
    let dir = args.dir.clone();
    let since = args.since.clone();
    let no_git = args.no_git;

    let (query_res, git_res) = std::thread::scope(|scope| {
        let query_dir = dir.clone();
        let query_bin = bazel.clone();
        let query_bazelrc = bazelrc.clone();
        let query_handle =
            scope.spawn(move || run_bazel_query(&query_bin, &query_dir, query_bazelrc.as_deref()));

        let git_handle = scope.spawn(move || {
            if no_git {
                GitExtraction::Skipped
            } else {
                run_git_extraction_with_git(&dir, &since, git)
            }
        });

        let query_res = query_handle
            .join()
            .unwrap_or_else(|_| Err(anyhow::anyhow!("bazel query worker panicked")));
        let git_res = git_handle.join().unwrap_or_else(|_| GitExtraction::Failed {
            reason: "git worker panicked".to_string(),
            ms: 0,
        });
        (query_res, git_res)
    });

    let QueryExtraction {
        parsed,
        warning: query_warning,
        ms: bazel_query_ms,
    } = query_res?;

    let mut warnings = Vec::new();
    if let Some(w) = query_warning {
        warnings.push(w);
    }

    let (changes, git_available, commit, branch, shallow, git_log_ms) = match git_res {
        GitExtraction::Ok {
            log_bytes,
            commit,
            branch,
            shallow,
            ms,
        } => {
            let changes = parse_git_log(Cursor::new(&log_bytes), &parsed)
                .context("parsing git log output")?;
            (changes, true, commit, branch, shallow, ms)
        }
        GitExtraction::Skipped => (Vec::new(), false, None, None, false, 0),
        GitExtraction::Failed { reason, ms } => {
            warnings.push(format!("git history unavailable: {reason}"));
            (Vec::new(), false, None, None, false, ms)
        }
    };
    if shallow {
        warnings
            .push("git history is shallow; change counts cover only fetched commits".to_string());
    }

    let (modules, modules_error, mod_graph_ms) = if args.no_modules {
        (None, None, 0)
    } else {
        run_mod_graph(&bazel, &args.dir, bazelrc.as_deref())
    };

    let warning = if warnings.is_empty() {
        None
    } else {
        Some(warnings.join("; "))
    };
    let meta = SnapshotMeta {
        workspace: workspace.clone(),
        commit,
        branch,
        generated_at: Utc::now().to_rfc3339(),
        git_available,
        warning,
        modules_error,
        bazel_query_ms,
        git_log_ms,
        mod_graph_ms,
    };

    let snapshot = build_snapshot(parsed, changes, modules, meta.clone())
        .context("building graph snapshot")?;
    let index = GraphIndex::from_snapshot(&snapshot).context("validating graph index")?;
    let summary = index.summary();
    let encoded = encode_zstd(&snapshot).context("encoding zstd graph snapshot")?;
    let total_ms = total_start.elapsed().as_millis() as u64;

    Ok(ExtractedSnapshot {
        workspace,
        encoded,
        total_nodes: summary.total_nodes,
        rule_count: summary.rule_count,
        source_count: summary.source_file_count,
        generated_count: summary.generated_file_count,
        external_count: summary.external_count,
        edge_count: summary.edge_count,
        deliverable_count: summary.deliverable_count,
        module_count: summary.module_count,
        meta,
        total_ms,
    })
}

struct QueryExtraction {
    parsed: ParsedQuery,
    warning: Option<String>,
    ms: u64,
}

fn run_bazel_query(bazel: &str, dir: &Path, bazelrc: Option<&Path>) -> Result<QueryExtraction> {
    let start = Instant::now();
    let mut command = Command::new(bazel);
    command.current_dir(dir);
    if let Some(path) = bazelrc {
        command.arg(format!("--bazelrc={}", path.display()));
    }
    let mut child = command
        .args([
            "query",
            "//...:*",
            "--output=streamed_jsonproto",
            "--keep_going",
            "--bes_backend=",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("spawning {bazel} query"))?;

    let stdout = child
        .stdout
        .take()
        .context("capturing bazel query stdout")?;
    let stderr_handle = child.stderr.take().map(|mut err| {
        std::thread::spawn(move || {
            let mut buf = String::new();
            let _ = std::io::Read::read_to_string(&mut err, &mut buf);
            buf
        })
    });

    let parsed = parse_bazel_query(BufReader::new(stdout)).context("parsing bazel query output")?;
    let status = child.wait().context("waiting for bazel query")?;
    let stderr_text = stderr_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();
    let ms = start.elapsed().as_millis() as u64;

    let code = status.code().unwrap_or(-1);
    if code == 0 {
        return Ok(QueryExtraction {
            parsed,
            warning: None,
            ms,
        });
    }
    if code == 3 && !parsed.labels.is_empty() {
        return Ok(QueryExtraction {
            parsed,
            warning: Some("bazel query completed with partial errors (exit code 3)".to_string()),
            ms,
        });
    }
    let tail = stderr_text.trim();
    bail!(
        "{bazel} query failed with exit code {code}{}",
        if tail.is_empty() {
            String::new()
        } else {
            format!(": {tail}")
        }
    );
}

enum GitExtraction {
    Ok {
        log_bytes: Vec<u8>,
        commit: Option<String>,
        branch: Option<String>,
        shallow: bool,
        ms: u64,
    },
    Skipped,
    Failed {
        reason: String,
        ms: u64,
    },
}

fn run_git_extraction_with_git(dir: &Path, since: &str, git: &str) -> GitExtraction {
    let start = Instant::now();
    let format_arg = format!("--pretty=format:{GIT_COMMIT_MARKER}");
    let since_arg = format!("--since={since}");
    let output = Command::new(git)
        .current_dir(dir)
        .args([
            "-c",
            "core.quotePath=false",
            "log",
            "--relative",
            &since_arg,
            "--no-merges",
            "--no-renames",
            "--name-only",
            &format_arg,
        ])
        .output();
    let ms = start.elapsed().as_millis() as u64;
    let output = match output {
        Ok(out) => out,
        Err(err) => {
            return GitExtraction::Failed {
                reason: err.to_string(),
                ms,
            }
        }
    };
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return GitExtraction::Failed {
            reason: if stderr.is_empty() {
                format!("git log exited with {}", output.status)
            } else {
                stderr
            },
            ms,
        };
    }

    let shallow = matches!(
        git_stdout(git, dir, &["rev-parse", "--is-shallow-repository"]).as_deref(),
        Some("true")
    );
    let commit = git_stdout(git, dir, &["rev-parse", "HEAD"]);
    let branch = git_stdout(git, dir, &["rev-parse", "--abbrev-ref", "HEAD"]);
    GitExtraction::Ok {
        log_bytes: output.stdout,
        commit,
        branch,
        shallow,
        ms,
    }
}

fn git_stdout(git: &str, dir: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new(git)
        .current_dir(dir)
        .args(args)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8(out.stdout).ok()?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn run_mod_graph(
    bazel: &str,
    dir: &Path,
    bazelrc: Option<&Path>,
) -> (Option<ModuleSnapshot>, Option<String>, u64) {
    let start = Instant::now();
    let mut command = Command::new(bazel);
    command.current_dir(dir);
    if let Some(path) = bazelrc {
        command.arg(format!("--bazelrc={}", path.display()));
    }
    let output = command
        .args(["mod", "graph", "--output=json", "--bes_backend="])
        .output();
    let ms = start.elapsed().as_millis() as u64;
    let output = match output {
        Ok(out) => out,
        Err(err) => {
            return (
                None,
                Some(format!("failed running {bazel} mod graph: {err}")),
                ms,
            )
        }
    };
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let detail = if stderr.is_empty() {
            format!("{bazel} mod graph exited with {}", output.status)
        } else {
            stderr
        };
        return (None, Some(detail), ms);
    }
    match parse_mod_graph(&output.stdout) {
        Ok(mods) => (Some(mods), None, ms),
        Err(err) => (None, Some(format!("failed parsing mod graph: {err}")), ms),
    }
}

fn build_endpoint_url(base: &str, path: &str, tenant: Option<&str>) -> Result<reqwest::Url> {
    let mut url = reqwest::Url::parse(&format!("{base}{path}"))
        .context("building FerrisBuild graph endpoint URL")?;
    if let Some(tenant) = tenant.map(str::trim).filter(|t| !t.is_empty()) {
        url.query_pairs_mut().append_pair("tenant", tenant);
    }
    Ok(url)
}

fn is_loopback_http_url(base: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(base) else {
        return false;
    };
    if url.scheme() != "http" {
        return false;
    }
    let Some(host) = url.host_str() else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let bare = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    bare.parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}

fn resolve_auth_mode(base: &str) -> AuthMode {
    if let Some(token) = resolve_static_token() {
        return AuthMode::Static(token);
    }
    if is_loopback_http_url(base) {
        return AuthMode::None;
    }
    AuthMode::Oidc
}

async fn send_with_auth<F, Fut>(
    client: &reqwest::Client,
    mode: &AuthMode,
    mut token_provider: F,
    build_req: impl Fn(&reqwest::Client, Option<&str>) -> reqwest::RequestBuilder,
) -> Result<reqwest::Response>
where
    F: FnMut(bool) -> Fut,
    Fut: Future<Output = Result<String>>,
{
    match mode {
        AuthMode::None => build_req(client, None)
            .send()
            .await
            .context("calling FerrisBuild graph API"),
        AuthMode::Static(token) => build_req(client, Some(token.as_str()))
            .send()
            .await
            .context("calling FerrisBuild graph API"),
        AuthMode::Oidc => {
            let token = token_provider(false).await?;
            let resp = build_req(client, Some(token.as_str()))
                .send()
                .await
                .context("calling FerrisBuild graph API")?;
            if resp.status() == StatusCode::UNAUTHORIZED {
                let refreshed = token_provider(true).await?;
                return build_req(client, Some(refreshed.as_str()))
                    .send()
                    .await
                    .context("retrying FerrisBuild graph API after token refresh");
            }
            Ok(resp)
        }
    }
}

fn resolve_github_oidc_audience(explicit: Option<&str>, api_url: &str) -> Result<String> {
    if let Some(aud) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(aud.to_string());
    }
    if let Ok(env_aud) = std::env::var("FERRIS_GITHUB_AUDIENCE") {
        let trimmed = env_aud.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }
    let parsed = reqwest::Url::parse(api_url)
        .with_context(|| format!("invalid --api-url {api_url:?} while deriving OIDC audience"))?;
    let host = parsed
        .host_str()
        .context("--api-url must include a host to derive the GitHub OIDC audience")?;
    let mut origin = format!("{}://{host}", parsed.scheme());
    if let Some(port) = parsed.port() {
        origin.push_str(&format!(":{port}"));
    }
    Ok(origin)
}

async fn run_publish(args: PublishArgs) -> Result<()> {
    let base = if args.dry_run {
        None
    } else {
        Some(resolve_base_url(args.api_url.clone())?)
    };
    let github_oidc_env = match (&base, args.github_oidc) {
        (Some(base_url), true) => {
            let audience = resolve_github_oidc_audience(args.audience.as_deref(), base_url)?;
            Some(crate::github_oidc::GitHubOidcEnv::from_env(audience)?)
        }
        _ => None,
    };

    let extract_args = args.clone();
    let extracted = tokio::task::spawn_blocking(move || extract_snapshot_blocking(&extract_args))
        .await
        .context("joining snapshot extraction task")??;

    let Some(base) = base else {
        print_extraction_summary(&extracted, None);
        return Ok(());
    };
    let mode = if let Some(oidc_env) = github_oidc_env {
        let cached = crate::github_oidc::obtain_token(&oidc_env).await?;
        AuthMode::Static(cached.token)
    } else {
        resolve_auth_mode(&base)
    };
    let client = rbe_tls_roots::http_client_builder().build()?;
    let url = build_endpoint_url(
        &base,
        &format!("/api/graphs/{}", extracted.workspace),
        args.tenant.as_deref(),
    )?;

    let upload_start = Instant::now();
    publish_to_url(&client, &url, &extracted.encoded, &mode, |force| {
        crate::valid_access_token(force)
    })
    .await?;
    let upload_ms = upload_start.elapsed().as_millis() as u64;

    print_extraction_summary(&extracted, Some((url.as_str(), upload_ms)));
    Ok(())
}

async fn publish_to_url<F, Fut>(
    client: &reqwest::Client,
    url: &reqwest::Url,
    encoded: &EncodedSnapshot,
    mode: &AuthMode,
    token_provider: F,
) -> Result<()>
where
    F: FnMut(bool) -> Fut,
    Fut: Future<Output = Result<String>>,
{
    let response = send_with_auth(client, mode, token_provider, |client, token| {
        let req = client
            .put(url.clone())
            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
            .header(reqwest::header::CONTENT_ENCODING, "zstd")
            .header(GRAPH_SHA256_HEADER, &encoded.sha256)
            .body(encoded.bytes.clone());
        match token {
            Some(tok) => req.bearer_auth(tok),
            None => req,
        }
    })
    .await?;

    let status = response.status();
    let body = response
        .text()
        .await
        .context("reading graph publish response")?;
    if !status.is_success() {
        let trimmed = body.trim();
        bail!(
            "PUT {} returned {}{}",
            url,
            status,
            if trimmed.is_empty() {
                String::new()
            } else {
                format!(": {trimmed}")
            }
        );
    }
    Ok(())
}

async fn run_status(args: StatusArgs) -> Result<()> {
    let workspace = detect_workspace_name(args.workspace.as_deref(), &args.dir)?;
    let base = resolve_base_url(args.api_url)?;
    let mode = resolve_auth_mode(&base);
    let client = rbe_tls_roots::http_client_builder().build()?;
    let url = build_endpoint_url(
        &base,
        &format!("/api/graphs/{workspace}/status"),
        args.tenant.as_deref(),
    )?;

    let status = fetch_status_from_url(&client, &url, &mode, |force| {
        crate::valid_access_token(force)
    })
    .await?;

    println!(
        "workspace={} tenant={} state={}",
        status.workspace,
        if status.tenant.is_empty() {
            "shared"
        } else {
            &status.tenant
        },
        status.state
    );
    if let Some(meta) = status.meta {
        println!(
            "nodes={} edges={} deliverables={} modules={} zstd_bytes={} sha256={}",
            meta.summary.total_nodes,
            meta.summary.edge_count,
            meta.summary.deliverable_count,
            meta.summary.module_count,
            meta.compressed_bytes,
            &meta.sha256[..meta.sha256.len().min(12)]
        );
        if let Some(snap_meta) = meta.summary.meta {
            println!(
                "commit={} branch={} generated_at={}",
                snap_meta.commit.as_deref().unwrap_or("-"),
                snap_meta.branch.as_deref().unwrap_or("-"),
                snap_meta.generated_at
            );
            if let Some(warning) = snap_meta.warning {
                println!("warning={warning}");
            }
        }
    }
    if let Some(err) = status.error {
        println!("error={err}");
    }
    Ok(())
}

async fn fetch_status_from_url<F, Fut>(
    client: &reqwest::Client,
    url: &reqwest::Url,
    mode: &AuthMode,
    token_provider: F,
) -> Result<RemoteWorkspaceStatus>
where
    F: FnMut(bool) -> Fut,
    Fut: Future<Output = Result<String>>,
{
    let response = send_with_auth(client, mode, token_provider, |client, token| {
        let req = client.get(url.clone());
        match token {
            Some(tok) => req.bearer_auth(tok),
            None => req,
        }
    })
    .await?;
    let status = response.status();
    let body = response
        .text()
        .await
        .context("reading graph status response")?;
    if !status.is_success() {
        let trimmed = body.trim();
        bail!(
            "GET {} returned {}{}",
            url,
            status,
            if trimmed.is_empty() {
                String::new()
            } else {
                format!(": {trimmed}")
            }
        );
    }
    serde_json::from_str(&body).context("parsing graph status JSON")
}

fn print_extraction_summary(extracted: &ExtractedSnapshot, uploaded: Option<(&str, u64)>) {
    println!(
        "workspace={} nodes={} (rules={} sources={} generated={} external={}) edges={} deliverables={} modules={}",
        extracted.workspace,
        extracted.total_nodes,
        extracted.rule_count,
        extracted.source_count,
        extracted.generated_count,
        extracted.external_count,
        extracted.edge_count,
        extracted.deliverable_count,
        extracted.module_count
    );
    println!(
        "zstd_bytes={} sha256={} query_ms={} git_ms={} mod_ms={} total_ms={}",
        extracted.encoded.bytes.len(),
        extracted.encoded.sha256,
        extracted.meta.bazel_query_ms,
        extracted.meta.git_log_ms,
        extracted.meta.mod_graph_ms,
        extracted.total_ms
    );
    if let Some(warning) = &extracted.meta.warning {
        println!("warning={warning}");
    }
    if let Some(mod_err) = &extracted.meta.modules_error {
        println!("modules_error={mod_err}");
    }
    if let Some((url, upload_ms)) = uploaded {
        println!("published={url} upload_ms={upload_ms}");
    } else {
        println!("dry_run=true");
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use axum::{
        body::Bytes,
        extract::State,
        http::{HeaderMap, StatusCode as AxumStatus},
        routing::{get, put},
        Json, Router,
    };
    use tempfile::TempDir;

    use super::*;
    use rbe_graph::decode_zstd;

    fn write_executable(path: &Path, script: &str) {
        std::fs::write(path, script).unwrap();
        let mut perms = std::fs::metadata(path).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(path, perms).unwrap();
    }

    #[test]
    fn workspace_detection_reads_module_bazel_and_normalizes_fallback() {
        let dir = TempDir::new().unwrap();
        std::fs::write(
            dir.path().join("MODULE.bazel"),
            "module(\n    name = \"My_Demo_Repo\",\n    version = \"0.1.0\",\n)\n",
        )
        .unwrap();
        assert_eq!(
            detect_workspace_name(None, dir.path()).unwrap(),
            "my_demo_repo"
        );
        assert_eq!(
            detect_workspace_name(Some("custom-ws"), dir.path()).unwrap(),
            "custom-ws"
        );
        assert!(detect_workspace_name(Some("../bad"), dir.path()).is_err());

        let bare = TempDir::new().unwrap();
        let detected = detect_workspace_name(None, bare.path()).unwrap();
        assert!(validate_workspace_name(&detected).is_ok());
    }

    #[test]
    fn module_bazel_parser_respects_identifier_boundaries_and_comments() {
        let with_repo_name = r#"
# module(name = "commented_out")
foo_module(name = "wrong_call")
module(
    # a comment with ) and name = "ignored"
    repo_name = "foo",
    bazel_compatibility = [">=7.0 (name = \"nested\")"],
    name = "bar",
)
"#;
        assert_eq!(
            parse_module_name_from_text(with_repo_name).as_deref(),
            Some("bar")
        );

        let single_quoted = "module(repo_name = 'alias', name = 'actual_mod')";
        assert_eq!(
            parse_module_name_from_text(single_quoted).as_deref(),
            Some("actual_mod")
        );
    }

    #[tokio::test]
    async fn subcommand_help_exits_ok_and_publish_validates_url_before_extraction() {
        run(&["publish".to_string(), "--help".to_string()])
            .await
            .expect("publish --help returns Ok");
        run(&["status".to_string(), "-h".to_string()])
            .await
            .expect("status -h returns Ok");

        let dir = TempDir::new().unwrap();
        let marker = dir.path().join("bazel-was-invoked");
        let fake_bazel = dir.path().join("fake-bazel");
        write_executable(
            &fake_bazel,
            &format!(
                "#!/usr/bin/env bash\ntouch '{}'\nexit 1\n",
                marker.display()
            ),
        );

        let err = run_publish(PublishArgs {
            workspace: Some("sample-app".to_string()),
            dir: dir.path().to_path_buf(),
            bazel: Some(fake_bazel.to_string_lossy().into_owned()),
            bazelrc: None,
            api_url: Some("not-a-valid-url".to_string()),
            tenant: None,
            since: DEFAULT_SINCE.to_string(),
            no_git: true,
            no_modules: true,
            dry_run: false,
            github_oidc: false,
            audience: None,
        })
        .await
        .expect_err("invalid --api-url must fail before running bazel");
        assert!(
            !marker.exists(),
            "bazel should not be invoked when --api-url is invalid (err: {err})"
        );
    }

    #[test]
    fn extraction_degrades_gracefully_on_partial_query_missing_git_and_missing_bzlmod() {
        let dir = TempDir::new().unwrap();
        std::fs::write(
            dir.path().join("MODULE.bazel"),
            "module(name = \"sample_app\")\n",
        )
        .unwrap();
        let fake_bazel = dir.path().join("fake-bazel");
        let bazelrc = dir.path().join("graph.bazelrc");
        std::fs::write(&bazelrc, "common --bes_backend=grpcs://occupied.example\n").unwrap();
        let bazel_log = dir.path().join("bazel-args.log");
        write_executable(
            &fake_bazel,
            &format!(
                r#"#!/usr/bin/env bash
printf '%s\n' "$*" >> '{}'
if [[ "$1" == --bazelrc=* ]]; then
  shift
fi
if [[ "$1" == "query" ]]; then
  echo '{{"type":"SOURCE_FILE","sourceFile":{{"name":"//app:main.rs"}}}}'
  echo '{{"type":"RULE","rule":{{"name":"//app:bin","ruleClass":"rust_binary","ruleInput":["//app:main.rs"]}}}}'
  exit 3
fi
if [[ "$1" == "mod" ]]; then
  echo "ERROR: Bzlmod is disabled" >&2
  exit 2
fi
exit 1
"#,
                bazel_log.display()
            ),
        );

        let args = PublishArgs {
            workspace: None,
            dir: dir.path().to_path_buf(),
            bazel: Some(fake_bazel.to_string_lossy().into_owned()),
            bazelrc: Some(bazelrc.clone()),
            api_url: None,
            tenant: None,
            since: DEFAULT_SINCE.to_string(),
            no_git: false,
            no_modules: false,
            dry_run: true,
            github_oidc: false,
            audience: None,
        };
        let extracted = extract_snapshot_blocking(&args).expect("partial extraction succeeds");
        assert_eq!(extracted.workspace, "sample_app");
        assert_eq!(extracted.total_nodes, 2);
        assert_eq!(extracted.rule_count, 1);
        assert!(!extracted.meta.git_available);
        let warning = extracted.meta.warning.as_deref().unwrap_or("");
        assert!(warning.contains("exit code 3"), "{warning}");
        assert!(warning.contains("git history unavailable"), "{warning}");
        assert!(extracted
            .meta
            .modules_error
            .as_deref()
            .unwrap_or("")
            .contains("Bzlmod is disabled"));
        let bazel_args = std::fs::read_to_string(&bazel_log).unwrap();
        let query_args = format!(
            "--bazelrc={} query //...:* --output=streamed_jsonproto --keep_going --bes_backend=",
            bazelrc.display()
        );
        let mod_args = format!(
            "--bazelrc={} mod graph --output=json --bes_backend=",
            bazelrc.display()
        );
        assert!(bazel_args.lines().any(|line| line == query_args));
        assert!(bazel_args.lines().any(|line| line == mod_args));

        let decoded = decode_zstd(&extracted.encoded.bytes).expect("valid zstd");
        assert_eq!(decoded.meta.workspace, "sample_app");
    }

    #[tokio::test]
    async fn publish_with_static_token_and_oidc_401_refresh_against_mock_axum() {
        #[derive(Clone, Default)]
        struct MockState {
            expected_token: String,
            received_sha: Arc<Mutex<Option<String>>>,
            received_len: Arc<Mutex<usize>>,
            put_attempts: Arc<AtomicUsize>,
        }

        let state = MockState {
            expected_token: "fresh-token".to_string(),
            ..Default::default()
        };

        let app = Router::new()
            .route(
                "/api/graphs/sample-app",
                put(
                    |State(st): State<MockState>, headers: HeaderMap, body: Bytes| async move {
                        st.put_attempts.fetch_add(1, Ordering::SeqCst);
                        let auth = headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if auth != format!("Bearer {}", st.expected_token) {
                            return AxumStatus::UNAUTHORIZED;
                        }
                        assert_eq!(
                            headers
                                .get(axum::http::header::CONTENT_ENCODING)
                                .and_then(|v| v.to_str().ok()),
                            Some("zstd")
                        );
                        let sha = headers
                            .get(GRAPH_SHA256_HEADER)
                            .and_then(|v| v.to_str().ok())
                            .unwrap()
                            .to_string();
                        decode_zstd(&body).expect("server decodes uploaded snapshot");
                        *st.received_sha.lock().unwrap() = Some(sha);
                        *st.received_len.lock().unwrap() = body.len();
                        AxumStatus::OK
                    },
                ),
            )
            .route(
                "/api/graphs/sample-app/status",
                get(
                    |State(st): State<MockState>, headers: HeaderMap| async move {
                        let auth = headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if auth != format!("Bearer {}", st.expected_token) {
                            return (AxumStatus::UNAUTHORIZED, Json(serde_json::json!({})));
                        }
                        (
                            AxumStatus::OK,
                            Json(serde_json::json!({
                                "state": "ready",
                                "tenant": "acme",
                                "workspace": "sample-app",
                                "meta": {
                                    "sha256": "deadbeef1234",
                                    "compressed_bytes": 128,
                                    "summary": {
                                        "total_nodes": 2,
                                        "edge_count": 1,
                                        "module_count": 0
                                    }
                                }
                            })),
                        )
                    },
                ),
            )
            .with_state(state.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let parsed = parse_bazel_query(Cursor::new(
            r#"{"type":"RULE","rule":{"name":"//app:bin","ruleClass":"rust_binary","ruleInput":[]}}"#,
        ))
        .unwrap();
        let meta = SnapshotMeta {
            workspace: "sample-app".to_string(),
            commit: Some("abc".to_string()),
            branch: Some("main".to_string()),
            generated_at: "2026-12-09T00:00:00Z".to_string(),
            git_available: false,
            warning: None,
            modules_error: None,
            bazel_query_ms: 1,
            git_log_ms: 0,
            mod_graph_ms: 0,
        };
        let snap = build_snapshot(parsed, Vec::new(), None, meta).unwrap();
        let encoded = encode_zstd(&snap).unwrap();

        let client = reqwest::Client::new();
        let put_url = build_endpoint_url(
            &format!("http://{addr}"),
            "/api/graphs/sample-app",
            Some("acme"),
        )
        .unwrap();

        publish_to_url(
            &client,
            &put_url,
            &encoded,
            &AuthMode::Static("fresh-token".to_string()),
            |_| async { unreachable!("static mode must not invoke OIDC") },
        )
        .await
        .expect("static token upload succeeds");
        assert_eq!(state.put_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(
            state.received_sha.lock().unwrap().as_deref(),
            Some(encoded.sha256.as_str())
        );

        let refresh_calls = Arc::new(AtomicUsize::new(0));
        let rc = Arc::clone(&refresh_calls);
        publish_to_url(&client, &put_url, &encoded, &AuthMode::Oidc, move |force| {
            let rc = Arc::clone(&rc);
            async move {
                if force {
                    rc.fetch_add(1, Ordering::SeqCst);
                    Ok("fresh-token".to_string())
                } else {
                    Ok("stale-token".to_string())
                }
            }
        })
        .await
        .expect("OIDC 401 refresh retry succeeds");
        assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);
        assert_eq!(state.put_attempts.load(Ordering::SeqCst), 3);

        let status_url = build_endpoint_url(
            &format!("http://{addr}"),
            "/api/graphs/sample-app/status",
            Some("acme"),
        )
        .unwrap();
        let fetched = fetch_status_from_url(
            &client,
            &status_url,
            &AuthMode::Static("fresh-token".to_string()),
            |_| async { unreachable!() },
        )
        .await
        .expect("status succeeds");
        assert_eq!(fetched.state, "ready");
        assert_eq!(fetched.tenant, "acme");
        assert_eq!(fetched.meta.unwrap().summary.total_nodes, 2);

        server.abort();
    }

    #[test]
    fn git_log_paths_are_relative_to_subworkspace() {
        let dir = TempDir::new().unwrap();
        let nested = dir.path().join("e2e/vanilla");
        std::fs::create_dir_all(&nested).unwrap();
        let fake_git = dir.path().join("fake-git");
        write_executable(
            &fake_git,
            r#"#!/usr/bin/env bash
if [[ "$1" == "-c" ]]; then
  if [[ " $* " == *" --relative "* ]]; then
    printf '___COMMIT___\nprivate/run.bzl\n'
  else
    printf '___COMMIT___\ne2e/vanilla/private/run.bzl\n'
  fi
  exit 0
fi
if [[ "$1" == "rev-parse" && "$2" == "--is-shallow-repository" ]]; then
  if [[ -f "${0}.shallow" ]]; then
    printf 'true\n'
  else
    printf 'false\n'
  fi
  exit 0
fi
if [[ "$1" == "rev-parse" && "$2" == "HEAD" ]]; then
  printf 'deadbeef\n'
  exit 0
fi
if [[ "$1" == "rev-parse" && "$2" == "--abbrev-ref" ]]; then
  printf 'main\n'
  exit 0
fi
exit 1
"#,
        );

        let extracted =
            run_git_extraction_with_git(&nested, "10 years ago", fake_git.to_str().unwrap());
        let GitExtraction::Ok {
            log_bytes,
            commit,
            branch,
            ..
        } = extracted
        else {
            panic!("git extraction failed");
        };
        let log = String::from_utf8(log_bytes).unwrap();
        assert!(log.contains("\nprivate/run.bzl\n"), "{log}");
        assert!(!log.contains("e2e/vanilla/private/run.bzl"), "{log}");
        assert_eq!(commit.as_deref(), Some("deadbeef"));
        assert_eq!(branch.as_deref(), Some("main"));

        let fake_bazel = dir.path().join("fake-bazel");
        write_executable(
            &fake_bazel,
            r#"#!/usr/bin/env bash
printf '%s\n' '{"type":"SOURCE_FILE","sourceFile":{"name":"//private:run.bzl"}}'
exit 3
"#,
        );
        let args = PublishArgs {
            workspace: Some("nested_ws".to_string()),
            dir: nested.clone(),
            bazel: Some(fake_bazel.to_string_lossy().into_owned()),
            bazelrc: None,
            api_url: None,
            tenant: None,
            since: "10 years ago".to_string(),
            no_git: false,
            no_modules: true,
            dry_run: true,
            github_oidc: false,
            audience: None,
        };
        let extracted = extract_snapshot_blocking_with_git(&args, fake_git.to_str().unwrap())
            .expect("complete history extraction");
        assert!(extracted.meta.git_available);
        let warning = extracted.meta.warning.as_deref().unwrap_or("");
        assert!(warning.contains("exit code 3"), "{warning}");
        assert!(!warning.contains("shallow"), "{warning}");
        let decoded = decode_zstd(&extracted.encoded.bytes).unwrap();
        assert_eq!(decoded.changes.len(), 1);
        assert_eq!(decoded.changes[0].commits, 1);

        std::fs::write(fake_git.with_extension("shallow"), "").unwrap();
        let shallow = extract_snapshot_blocking_with_git(&args, fake_git.to_str().unwrap())
            .expect("shallow history extraction");
        let warning = shallow.meta.warning.as_deref().unwrap_or("");
        assert!(warning.contains("exit code 3"), "{warning}");
        assert!(warning.contains("shallow"), "{warning}");
        let decoded = decode_zstd(&shallow.encoded.bytes).unwrap();
        assert_eq!(decoded.changes.len(), 1);
        assert_eq!(decoded.changes[0].commits, 1);
    }

    #[test]
    fn parse_publish_args_supports_github_oidc_and_derives_audience_origin() {
        let args: Vec<String> = [
            "--api-url",
            "https://app.ferris.build/sub/path",
            "--bazelrc",
            "custom.bazelrc",
            "--github-oidc",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();
        let parsed = parse_publish_args(&args).unwrap().unwrap();
        assert!(parsed.github_oidc);
        assert_eq!(parsed.bazelrc.as_deref(), Some(Path::new("custom.bazelrc")));
        assert_eq!(parsed.audience, None);
        assert_eq!(
            resolve_github_oidc_audience(None, "https://app.ferris.build/sub/path").unwrap(),
            "https://app.ferris.build"
        );
        assert_eq!(
            resolve_github_oidc_audience(
                Some("https://custom.example"),
                "https://app.ferris.build"
            )
            .unwrap(),
            "https://custom.example"
        );

        let with_aud: Vec<String> = ["--audience", "https://app.ferris.build"]
            .into_iter()
            .map(str::to_string)
            .collect();
        let parsed_aud = parse_publish_args(&with_aud).unwrap().unwrap();
        assert!(parsed_aud.github_oidc);
        assert_eq!(
            parsed_aud.audience.as_deref(),
            Some("https://app.ferris.build")
        );
    }

    #[test]
    fn loopback_http_detection_matches_only_plaintext_loopback() {
        assert!(is_loopback_http_url("http://127.0.0.1:8088"));
        assert!(is_loopback_http_url("http://127.0.0.2:8088/api"));
        assert!(is_loopback_http_url("http://localhost:8088"));
        assert!(is_loopback_http_url("http://LOCALHOST:8088"));
        assert!(is_loopback_http_url("http://[::1]:8088"));

        assert!(!is_loopback_http_url("https://127.0.0.1:8088"));
        assert!(!is_loopback_http_url("https://localhost:8088"));
        assert!(!is_loopback_http_url("http://rbe.example.com:8088"));
        assert!(!is_loopback_http_url("https://rbe.example.com"));
        assert!(!is_loopback_http_url("not-a-url"));
    }

    #[tokio::test]
    async fn unauthenticated_loopback_publish_and_status_omit_authorization_header() {
        let saw_auth = Arc::new(AtomicUsize::new(0));
        let saw_auth_put = Arc::clone(&saw_auth);
        let saw_auth_get = Arc::clone(&saw_auth);

        let app = Router::new()
            .route(
                "/api/graphs/local-ws",
                put(move |headers: HeaderMap, body: Bytes| {
                    let saw_auth = Arc::clone(&saw_auth_put);
                    async move {
                        if headers.contains_key(axum::http::header::AUTHORIZATION) {
                            saw_auth.fetch_add(1, Ordering::SeqCst);
                            return AxumStatus::BAD_REQUEST;
                        }
                        decode_zstd(&body).expect("server decodes uploaded snapshot");
                        AxumStatus::OK
                    }
                }),
            )
            .route(
                "/api/graphs/local-ws/status",
                get(move |headers: HeaderMap| {
                    let saw_auth = Arc::clone(&saw_auth_get);
                    async move {
                        if headers.contains_key(axum::http::header::AUTHORIZATION) {
                            saw_auth.fetch_add(1, Ordering::SeqCst);
                            return (AxumStatus::BAD_REQUEST, Json(serde_json::json!({})));
                        }
                        (
                            AxumStatus::OK,
                            Json(serde_json::json!({
                                "state": "ready",
                                "tenant": "",
                                "workspace": "local-ws"
                            })),
                        )
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let parsed = parse_bazel_query(Cursor::new(
            r#"{"type":"RULE","rule":{"name":"//app:bin","ruleClass":"rust_binary","ruleInput":[]}}"#,
        ))
        .unwrap();
        let meta = SnapshotMeta {
            workspace: "local-ws".to_string(),
            commit: None,
            branch: None,
            generated_at: "2026-12-25T00:00:00Z".to_string(),
            git_available: false,
            warning: None,
            modules_error: None,
            bazel_query_ms: 1,
            git_log_ms: 0,
            mod_graph_ms: 0,
        };
        let snap = build_snapshot(parsed, Vec::new(), None, meta).unwrap();
        let encoded = encode_zstd(&snap).unwrap();

        let client = reqwest::Client::new();
        let put_url =
            build_endpoint_url(&format!("http://{addr}"), "/api/graphs/local-ws", None).unwrap();
        publish_to_url(&client, &put_url, &encoded, &AuthMode::None, |_| async {
            unreachable!("AuthMode::None must not invoke OIDC token provider")
        })
        .await
        .expect("unauthenticated local publish succeeds");

        let status_url = build_endpoint_url(
            &format!("http://{addr}"),
            "/api/graphs/local-ws/status",
            None,
        )
        .unwrap();
        let fetched = fetch_status_from_url(&client, &status_url, &AuthMode::None, |_| async {
            unreachable!("AuthMode::None must not invoke OIDC token provider")
        })
        .await
        .expect("unauthenticated local status succeeds");
        assert_eq!(fetched.state, "ready");
        assert_eq!(fetched.workspace, "local-ws");
        assert_eq!(saw_auth.load(Ordering::SeqCst), 0);

        server.abort();
    }
}
