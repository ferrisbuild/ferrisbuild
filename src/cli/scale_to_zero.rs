//! Simulate MIN_NODES=0 over a neutral window or the retained BES history.

use std::collections::BTreeSet;
use std::path::PathBuf;

use anyhow::{bail, Context};
use chrono::Utc;
use rbe_report::scale::{bes_coverage, ScaleToZeroReport, DEFAULT_COLD_START_SECONDS};
use rbe_report::{WindowInput, WorkRecord, WorkUnit};
use serde::Deserialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutputFormat {
    Json,
    Markdown,
}

#[derive(Debug)]
struct ScaleArgs {
    input: Option<WindowInput>,
    api_url: Option<String>,
    start: Option<String>,
    end: Option<String>,
    node_hourly_rate: f64,
    cold_start_seconds: u64,
    format: OutputFormat,
}

fn parse_args(args: &[String]) -> anyhow::Result<ScaleArgs> {
    let mut input_path = None;
    let mut api_url = None;
    let mut start = None;
    let mut end = None;
    let mut node_hourly_rate = None;
    let mut cold_start_seconds = None;
    let mut format = OutputFormat::Markdown;
    let mut seen = BTreeSet::new();
    let mut iter = args.iter();
    while let Some(flag) = iter.next() {
        if !seen.insert(flag.clone()) {
            bail!("{flag} is given more than once")
        }
        let mut value = || {
            iter.next()
                .cloned()
                .with_context(|| format!("{flag} needs a value"))
        };
        match flag.as_str() {
            "--input" => input_path = Some(PathBuf::from(value()?)),
            "--api-url" => api_url = Some(value()?),
            "--start" => start = Some(value()?),
            "--end" => end = Some(value()?),
            "--node-hourly-rate" => {
                node_hourly_rate = Some(crate::report::number(flag, &value()?)?)
            }
            "--cold-start-seconds" => {
                cold_start_seconds = Some(value()?.parse::<u64>().with_context(|| {
                    format!("{flag}: cold start seconds must be a positive integer")
                })?)
            }
            "--format" => {
                format = match value()?.as_str() {
                    "json" => OutputFormat::Json,
                    "markdown" => OutputFormat::Markdown,
                    other => bail!("--format must be json or markdown, not {other}"),
                }
            }
            other => bail!("unknown scale-to-zero flag: {other}"),
        }
    }
    let remote_options = api_url.is_some() || start.is_some() || end.is_some();
    if input_path.is_some() && remote_options {
        bail!("--input cannot be combined with --api-url, --start or --end")
    }
    if input_path.is_none() && (start.is_none() || end.is_none()) {
        bail!("a BES simulation needs --start and --end; a local one needs --input")
    }
    let node_hourly_rate = node_hourly_rate.context("--node-hourly-rate is required")?;
    let input = input_path
        .as_deref()
        .map(crate::report::read_window)
        .transpose()?;
    Ok(ScaleArgs {
        input,
        api_url,
        start,
        end,
        node_hourly_rate,
        cold_start_seconds: cold_start_seconds.unwrap_or(DEFAULT_COLD_START_SECONDS),
        format,
    })
}

#[derive(Debug, Deserialize)]
struct BuildPage {
    builds: Vec<BuildItem>,
    next_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BuildItem {
    invocation_id: String,
    start_time: Option<String>,
    duration_ms: u64,
    status: BuildStatus,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum BuildStatus {
    InProgress,
    Success,
    Failure,
    Interrupted,
}

impl BuildItem {
    fn record(self) -> WorkRecord {
        let status = match self.status {
            BuildStatus::InProgress => "in_progress",
            BuildStatus::Success => "success",
            BuildStatus::Failure => "failure",
            BuildStatus::Interrupted => "interrupted",
        };
        WorkRecord {
            id: self.invocation_id,
            started_at: self.start_time.unwrap_or_default(),
            duration_ms: self.duration_ms,
            status: status.to_string(),
            tenant: None,
            command: None,
            job_name: None,
            warm_image: None,
        }
    }
}

async fn builds_page(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    cursor: Option<&str>,
) -> anyhow::Result<BuildPage> {
    let mut request = client
        .get(format!("{base}/api/builds"))
        .bearer_auth(token)
        .query(&[("limit", "500")]);
    if let Some(cursor) = cursor {
        request = request.query(&[("cursor", cursor)]);
    }
    let response = request.send().await.context("calling the BES builds API")?;
    let status = response.status();
    let body = response
        .text()
        .await
        .context("reading the BES builds API answer")?;
    if !status.is_success() {
        bail!("builds API answered {status}: {body}")
    }
    serde_json::from_str(&body).context("invalid JSON from the builds API")
}

#[derive(Debug, Deserialize)]
struct GlobalStats {
    since: Option<String>,
}

async fn global_stats(
    client: &reqwest::Client,
    base: &str,
    token: &str,
) -> anyhow::Result<GlobalStats> {
    let response = client
        .get(format!("{base}/api/stats"))
        .bearer_auth(token)
        .send()
        .await
        .context("calling the BES stats API")?;
    let status = response.status();
    let body = response
        .text()
        .await
        .context("reading the BES stats API answer")?;
    if !status.is_success() {
        bail!("stats API answered {status}: {body}")
    }
    serde_json::from_str(&body).context("invalid JSON from the stats API")
}

async fn bes_window(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    start: String,
    end: String,
) -> anyhow::Result<WindowInput> {
    let stats = global_stats(client, base, token).await?;
    let oldest = stats
        .since
        .context("no retained BES coverage for the scale-to-zero simulation")?;
    let (coverage_start, coverage_end) =
        bes_coverage(&start, &end, &oldest, Utc::now()).map_err(anyhow::Error::msg)?;
    let mut records = Vec::new();
    let mut cursor = None;
    loop {
        let page = builds_page(client, base, token, cursor.as_deref()).await?;
        records.extend(page.builds.into_iter().map(BuildItem::record));
        match page.next_cursor {
            Some(next) => {
                if cursor.as_deref() == Some(next.as_str()) {
                    bail!("builds API repeated cursor {next}")
                }
                cursor = Some(next);
            }
            None => break,
        }
    }
    Ok(WindowInput {
        unit: WorkUnit::BazelInvocation,
        source: "bes".to_string(),
        start,
        end,
        records,
        node_groups: Vec::new(),
        work_scope: "server_visible_tenants".to_string(),
        node_scope: "not_used_in_simulation".to_string(),
        coverage_start: Some(coverage_start),
        coverage_end: Some(coverage_end),
        strict_timestamps: false,
        allow_unpriced_node_groups: false,
        platform_savings: None,
        include_savings: false,
    })
}

async fn calculate(args: ScaleArgs) -> anyhow::Result<ScaleToZeroReport> {
    let rate = args.node_hourly_rate;
    let cold_start_seconds = args.cold_start_seconds;
    let input = match args.input {
        Some(input) => input,
        None => {
            let mcp_url = match crate::env::var("FERRIS_MCP_URL") {
                Some(url) => Some(url),
                None => crate::store::load_settings()?.mcp_url,
            };
            let base = match args.api_url {
                Some(url) => crate::report::api_url(Some(url), None)?,
                None => crate::report::api_url(crate::env::var("FERRIS_API_URL"), mcp_url)?,
            };
            let token = crate::valid_access_token(false).await?;
            let client = rbe_tls_roots::http_client_builder().build()?;
            bes_window(
                &client,
                &base,
                &token,
                args.start.expect("validated start"),
                args.end.expect("validated end"),
            )
            .await?
        }
    };
    ScaleToZeroReport::with_cold_start(input, rate, cold_start_seconds).map_err(anyhow::Error::msg)
}

pub async fn run(args: &[String]) -> anyhow::Result<()> {
    let args = parse_args(args)?;
    let format = args.format;
    let report = calculate(args).await?;
    match format {
        OutputFormat::Json => println!("{}", serde_json::to_string_pretty(&report)?),
        OutputFormat::Markdown => print!("{}", report.markdown()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(args: &[&str]) -> Vec<String> {
        args.iter().map(|arg| arg.to_string()).collect()
    }

    #[test]
    fn local_input_rejects_remote_window_options() {
        let error = parse_args(&strings(&[
            "--input",
            "jobs.json",
            "--start",
            "2026-11-01T00:00:00Z",
            "--node-hourly-rate",
            "0.5",
        ]))
        .unwrap_err();
        assert!(error.to_string().contains("cannot be combined"), "{error}");
    }

    #[test]
    fn repeated_flags_are_rejected_before_reading_input() {
        let error = parse_args(&strings(&[
            "--input",
            "one.json",
            "--input",
            "two.json",
            "--node-hourly-rate",
            "0.5",
        ]))
        .unwrap_err();
        assert!(error.to_string().contains("more than once"), "{error}");
    }

    #[tokio::test]
    async fn a_local_simulation_runs_from_neutral_json() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("jobs.json");
        std::fs::write(
            &path,
            r#"{
                "unit":"forge_job",
                "start":"2026-11-01T00:00:00Z",
                "end":"2026-11-02T00:00:00Z",
                "records":[{"id":"1","started_at":"2026-11-01T01:00:00Z","duration_ms":60000,"status":"success"}],
                "node_groups":[]
            }"#,
        )
        .unwrap();
        let report = calculate(
            parse_args(&strings(&[
                "--input",
                path.to_str().unwrap(),
                "--node-hourly-rate",
                "0.5",
            ]))
            .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(report.rows[0].cold_starts, 1);
        assert_eq!(report.rows[0].cold_starts_per_month, 30.0);
        assert!((report.rows[0].node_hours - 22.5 / 60.0).abs() < 1e-12);
    }

    #[tokio::test]
    async fn the_bes_source_reads_every_page_and_preserves_statuses() {
        use axum::{extract::Query, http::HeaderMap, response::Json, routing::get, Router};
        use std::collections::HashMap;

        let handler = |Query(params): Query<HashMap<String, String>>, headers: HeaderMap| async move {
            assert_eq!(
                headers
                    .get(reqwest::header::AUTHORIZATION)
                    .and_then(|value| value.to_str().ok()),
                Some("Bearer token")
            );
            let body = if params.contains_key("cursor") {
                serde_json::json!({
                    "builds": [
                        {"invocation_id":"two","start_time":"2026-11-01T03:00:00Z","duration_ms":60000,"status":"failure"},
                        {"invocation_id":"missing","start_time":null,"duration_ms":60000,"status":"success"}
                    ],
                    "next_cursor": null,
                    "total": 3
                })
            } else {
                serde_json::json!({
                    "builds": [{"invocation_id":"one","start_time":"2026-11-01T01:00:00Z","duration_ms":60000,"status":"success"}],
                    "next_cursor": "page-2",
                    "total": 2
                })
            };
            Json(body)
        };
        let app = Router::new().route("/api/builds", get(handler)).route(
            "/api/stats",
            get(|| async { Json(serde_json::json!({"since": "2026-10-01T00:00:00Z"})) }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let input = bes_window(
            &reqwest::Client::new(),
            &format!("http://{address}"),
            "token",
            "2026-11-01T00:00:00Z".to_string(),
            "2026-11-02T00:00:00Z".to_string(),
        )
        .await
        .unwrap();
        assert_eq!(input.records.len(), 3);
        assert_eq!(input.records[0].status, "success");
        assert_eq!(input.records[1].status, "failure");
        let report = ScaleToZeroReport::new(input, 0.5).unwrap();
        assert_eq!(report.work_count, 2);
        assert_eq!(report.skipped_records.invalid_start_time, 1);
        assert_eq!(report.rows[0].cold_starts, 2);
    }
}
