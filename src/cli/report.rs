//! Before/after invoice reports from a neutral JSON window or the BES API.

use std::path::{Path, PathBuf};

use anyhow::{bail, Context};
use rbe_report::{NodeGroupInput, Report, ReportRequest, WindowInput};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutputFormat {
    Json,
    Markdown,
}

#[derive(Debug)]
struct ReportArgs {
    input: Option<WindowInput>,
    baseline: Option<PathBuf>,
    api_url: Option<String>,
    start: Option<String>,
    end: Option<String>,
    node_groups: Vec<NodeGroupInput>,
    format: OutputFormat,
}

fn assignment(flag: &str, value: String) -> anyhow::Result<(String, String)> {
    let Some((name, value)) = value.split_once('=') else {
        bail!("{flag} expects NODEGROUP=VALUE")
    };
    if name.is_empty() || value.is_empty() {
        bail!("{flag} expects a non-empty NODEGROUP=VALUE")
    }
    Ok((name.to_string(), value.to_string()))
}

pub(crate) fn number(flag: &str, value: &str) -> anyhow::Result<f64> {
    let parsed = value
        .parse::<f64>()
        .with_context(|| format!("{flag}: invalid number {value}"))?;
    if !parsed.is_finite() || parsed < 0.0 {
        bail!("{flag}: value must be finite and non-negative")
    }
    Ok(parsed)
}

fn node_group(flag: &str, value: String) -> anyhow::Result<NodeGroupInput> {
    let (nodegroup, measurements) = assignment(flag, value)?;
    let Some((seconds, starts)) = measurements.split_once(':') else {
        bail!("{flag} expects NODEGROUP=NODE_SECONDS:COLD_STARTS")
    };
    if starts.contains(':') {
        bail!("{flag} expects NODEGROUP=NODE_SECONDS:COLD_STARTS")
    }
    let cold_starts = starts
        .parse::<u64>()
        .with_context(|| format!("{flag}: cold starts must be a non-negative integer"))?;
    Ok(NodeGroupInput {
        nodegroup,
        node_seconds: number(flag, seconds)?,
        cold_starts,
        hourly_rate: None,
        cost_dollars: None,
        ondemand_hourly_rate: None,
        instance_type: None,
        zone: None,
    })
}

fn group_mut<'a>(
    groups: &'a mut [NodeGroupInput],
    flag: &str,
    name: &str,
) -> anyhow::Result<&'a mut NodeGroupInput> {
    groups
        .iter_mut()
        .find(|group| group.nodegroup == name)
        .with_context(|| format!("{flag}: declare {name} first with --node"))
}

fn parse_args(args: &[String]) -> anyhow::Result<ReportArgs> {
    let mut input_path = None;
    let mut baseline = None;
    let mut api_url = None;
    let mut start = None;
    let mut end = None;
    let mut node_groups = Vec::new();
    let mut rates = Vec::new();
    let mut costs = Vec::new();
    let mut instance_types = Vec::new();
    let mut zones = Vec::new();
    let mut format = OutputFormat::Markdown;
    let mut iter = args.iter();
    while let Some(flag) = iter.next() {
        let mut value = || {
            iter.next()
                .cloned()
                .with_context(|| format!("{flag} needs a value"))
        };
        match flag.as_str() {
            "--input" => input_path = Some(PathBuf::from(value()?)),
            "--baseline" => baseline = Some(PathBuf::from(value()?)),
            "--api-url" => api_url = Some(value()?),
            "--start" => start = Some(value()?),
            "--end" => end = Some(value()?),
            "--node" => node_groups.push(node_group(flag, value()?)?),
            "--node-hourly-rate" => rates.push(assignment(flag, value()?)?),
            "--node-cost" => costs.push(assignment(flag, value()?)?),
            "--node-instance-type" => instance_types.push(assignment(flag, value()?)?),
            "--node-zone" => zones.push(assignment(flag, value()?)?),
            "--format" => {
                format = match value()?.as_str() {
                    "json" => OutputFormat::Json,
                    "markdown" => OutputFormat::Markdown,
                    other => bail!("--format must be json or markdown, not {other}"),
                }
            }
            other => bail!("unknown report flag: {other}"),
        }
    }
    let mut names = node_groups
        .iter()
        .map(|group| &group.nodegroup)
        .collect::<Vec<_>>();
    names.sort();
    if names.windows(2).any(|names| names[0] == names[1]) {
        bail!("--node names a nodegroup more than once")
    }
    if let Some((name, _)) = rates
        .iter()
        .find(|(name, _)| costs.iter().any(|(cost_name, _)| cost_name == name))
    {
        bail!("--node-hourly-rate and --node-cost are mutually exclusive for {name}")
    }
    let remote_options = api_url.is_some()
        || start.is_some()
        || end.is_some()
        || !node_groups.is_empty()
        || !instance_types.is_empty()
        || !zones.is_empty();
    if input_path.is_some() && remote_options {
        bail!("--input cannot be combined with --api-url, --start, --end or --node options")
    }
    if input_path.is_none() && (start.is_none() || end.is_none()) {
        bail!("a remote report needs --start and --end; a local one needs --input")
    }
    let mut input = input_path.as_deref().map(read_window).transpose()?;
    for (name, value) in rates {
        let rate = number("--node-hourly-rate", &value)?;
        if let Some(window) = &mut input {
            let group = window
                .node_groups
                .iter_mut()
                .find(|group| group.nodegroup == name)
                .with_context(|| {
                    format!(
                        "--node-hourly-rate: nodegroup {name} does not exist in the input window"
                    )
                })?;
            group.hourly_rate = Some(rate);
            group.cost_dollars = None;
        } else {
            let group = group_mut(&mut node_groups, "--node-hourly-rate", &name)?;
            group.hourly_rate = Some(rate);
            group.cost_dollars = None;
        }
    }
    for (name, value) in costs {
        let cost = number("--node-cost", &value)?;
        if let Some(window) = &mut input {
            let group = window
                .node_groups
                .iter_mut()
                .find(|group| group.nodegroup == name)
                .with_context(|| {
                    format!("--node-cost: nodegroup {name} does not exist in the input window")
                })?;
            group.cost_dollars = Some(cost);
            group.hourly_rate = None;
        } else {
            let group = group_mut(&mut node_groups, "--node-cost", &name)?;
            group.cost_dollars = Some(cost);
            group.hourly_rate = None;
        }
    }
    for (name, value) in instance_types {
        group_mut(&mut node_groups, "--node-instance-type", &name)?.instance_type = Some(value);
    }
    for (name, value) in zones {
        group_mut(&mut node_groups, "--node-zone", &name)?.zone = Some(value);
    }
    Ok(ReportArgs {
        input,
        baseline,
        api_url,
        start,
        end,
        node_groups,
        format,
    })
}

pub(crate) fn read_window(path: &Path) -> anyhow::Result<WindowInput> {
    let contents = std::fs::read_to_string(path)
        .with_context(|| format!("reading report window {}", path.display()))?;
    serde_json::from_str(&contents)
        .with_context(|| format!("invalid report window {}", path.display()))
}

pub(crate) fn api_url(
    configured: Option<String>,
    mcp_url: Option<String>,
) -> anyhow::Result<String> {
    let url = match configured {
        Some(url) => url,
        None => {
            let mcp = mcp_url.context(
                "no API endpoint: use --api-url, set FERRIS_API_URL or configure FERRIS_MCP_URL",
            )?;
            let mcp = mcp.trim_end_matches('/');
            mcp.strip_suffix("/mcp").unwrap_or(mcp).to_string()
        }
    };
    let url = url.trim_end_matches('/').to_string();
    let parsed = reqwest::Url::parse(&url).context("invalid FerrisBuild API URL")?;
    if !matches!(parsed.scheme(), "http" | "https") {
        bail!("FerrisBuild API URL must use http or https")
    }
    Ok(url)
}

async fn remote_report(args: ReportArgs) -> anyhow::Result<Report> {
    let mcp_url = match crate::env::var("FERRIS_MCP_URL") {
        Some(url) => Some(url),
        None => crate::store::load_settings()?.mcp_url,
    };
    let base = match args.api_url {
        Some(url) => api_url(Some(url), None)?,
        None => api_url(crate::env::var("FERRIS_API_URL"), mcp_url)?,
    };
    let request = ReportRequest {
        start: args.start.expect("validated start"),
        end: args.end.expect("validated end"),
        node_groups: args.node_groups,
        baseline: args.baseline.as_deref().map(read_window).transpose()?,
    };
    let token = crate::valid_access_token(false).await?;
    let response = rbe_tls_roots::http_client_builder()
        .build()?
        .post(format!("{base}/api/report"))
        .bearer_auth(token)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(serde_json::to_vec(&request)?)
        .send()
        .await
        .context("calling the FerrisBuild report API")?;
    let status = response.status();
    let body = response
        .text()
        .await
        .context("reading the report API answer")?;
    if !status.is_success() {
        bail!("report API answered {status}: {body}")
    }
    serde_json::from_str(&body).context("invalid JSON from the report API")
}

async fn calculate(args: ReportArgs) -> anyhow::Result<Report> {
    if args.input.is_none() {
        return remote_report(args).await;
    }
    let actual = args.input.expect("local input");
    let baseline = args.baseline.as_deref().map(read_window).transpose()?;
    Report::new(actual, baseline, "").map_err(anyhow::Error::msg)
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
    fn node_options_bind_measurements_prices_and_invoice_costs() {
        let args = parse_args(&strings(&[
            "--start",
            "2026-11-01T00:00:00Z",
            "--end",
            "2026-11-02T00:00:00Z",
            "--node-hourly-rate",
            "workers=0.25",
            "--node",
            "workers=3600:2",
            "--node-instance-type",
            "workers=m7g.8xlarge",
            "--node-zone",
            "workers=us-east-1a",
        ]))
        .unwrap();
        assert_eq!(args.node_groups.len(), 1);
        let group = &args.node_groups[0];
        assert_eq!(group.node_seconds, 3600.0);
        assert_eq!(group.cold_starts, 2);
        assert_eq!(group.hourly_rate, Some(0.25));
        assert_eq!(group.cost_dollars, None);
        assert_eq!(group.instance_type.as_deref(), Some("m7g.8xlarge"));
        assert_eq!(group.zone.as_deref(), Some("us-east-1a"));
    }

    #[test]
    fn local_input_cannot_be_mixed_with_remote_measurements() {
        let error = parse_args(&strings(&[
            "--input",
            "actual.json",
            "--node",
            "workers=3600:2",
        ]))
        .unwrap_err();
        assert!(error.to_string().contains("cannot be combined"), "{error}");
    }

    #[test]
    fn rate_and_invoice_cost_are_rejected_for_the_same_nodegroup() {
        let error = parse_args(&strings(&[
            "--start",
            "2026-11-01T00:00:00Z",
            "--end",
            "2026-11-02T00:00:00Z",
            "--node",
            "workers=3600:2",
            "--node-hourly-rate",
            "workers=0.25",
            "--node-cost",
            "workers=12.5",
        ]))
        .unwrap_err();
        assert!(error.to_string().contains("mutually exclusive"), "{error}");
    }

    #[test]
    fn api_url_comes_from_the_mcp_endpoint_without_its_suffix() {
        assert_eq!(
            api_url(None, Some("https://rbe.example.com/mcp".to_string())).unwrap(),
            "https://rbe.example.com"
        );
        assert_eq!(
            api_url(Some("http://localhost:18080/".to_string()), None).unwrap(),
            "http://localhost:18080"
        );
    }

    #[tokio::test]
    async fn a_local_report_runs_end_to_end_from_neutral_json() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("actual.json");
        std::fs::write(
            &path,
            r#"{
                "unit":"forge_job",
                "start":"2026-11-01T00:00:00Z",
                "end":"2026-11-02T00:00:00Z",
                "records":[{"id":"1","started_at":"2026-11-01T01:00:00Z","duration_ms":60000,"status":"success"}],
                "node_groups":[{"nodegroup":"ci","node_seconds":3600,"cold_starts":1,"hourly_rate":0.5}]
            }"#,
        )
        .unwrap();
        let report = calculate(
            parse_args(&strings(&[
                "--input",
                path.to_str().unwrap(),
                "--format",
                "json",
            ]))
            .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(report.actual.successful_minutes, 1.0);
        assert_eq!(report.actual.cost_per_success_minute, Some(0.5));
        assert_eq!(report.actual.cold_starts_per_month, Some(30.0));
    }

    #[tokio::test]
    async fn local_input_accepts_rate_and_invoice_overrides_by_nodegroup() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("actual.json");
        std::fs::write(
            &path,
            r#"{
                "unit":"forge_job",
                "start":"2026-11-01T00:00:00Z",
                "end":"2026-11-02T00:00:00Z",
                "records":[{"id":"1","started_at":"2026-11-01T01:00:00Z","duration_ms":60000,"status":"success"}],
                "node_groups":[
                    {"nodegroup":"ci","node_seconds":3600,"cold_starts":1,"hourly_rate":0.5,"cost_dollars":9},
                    {"nodegroup":"workers","node_seconds":3600,"cold_starts":0,"hourly_rate":0.25,"cost_dollars":8}
                ]
            }"#,
        )
        .unwrap();
        let args = parse_args(&strings(&[
            "--input",
            path.to_str().unwrap(),
            "--node-cost",
            "ci=12.5",
            "--node-hourly-rate",
            "workers=0.75",
        ]))
        .unwrap();
        let groups = &args.input.as_ref().unwrap().node_groups;
        assert_eq!(groups[0].cost_dollars, Some(12.5));
        assert_eq!(groups[0].hourly_rate, None);
        assert_eq!(groups[1].hourly_rate, Some(0.75));
        assert_eq!(groups[1].cost_dollars, None);
        let report = calculate(args).await.unwrap();
        assert_eq!(report.actual.cost_dollars, Some(13.25));

        let error = parse_args(&strings(&[
            "--input",
            path.to_str().unwrap(),
            "--node-cost",
            "missing=1",
        ]))
        .unwrap_err();
        assert!(error.to_string().contains("does not exist"), "{error}");
    }
}
