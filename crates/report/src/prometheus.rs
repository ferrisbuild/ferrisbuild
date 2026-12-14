//! Read-only PromQL queries against the cluster's Prometheus, which keeps the
//! history of every `rbe_*` series across server restarts; the server's own
//! `/metrics` only covers the current process.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;

use crate::{ActionCacheSavingsInput, ExternalsSavingsInput, NodeGroupInput, PlatformSavingsInput};

/// Base URL of the Prometheus HTTP API, e.g.
/// `http://prometheus.default.svc.cluster.local:9090`. Unset disables the tool.
pub const ENV_PROMETHEUS_URL: &str = "FERRIS_PROMETHEUS_URL";

/// Series kept in one answer; the rest are counted in `truncated_series`.
pub const MAX_SERIES: usize = 50;

/// Points per series a range query may ask for.
pub const MAX_POINTS: u64 = 500;

/// Points per series a range query gets when no step is given.
const DEFAULT_POINTS: u64 = 120;

/// Smallest step: the scrape interval, below which points repeat.
const MIN_STEP: Duration = Duration::from_secs(15);

const QUERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Largest answer read from Prometheus, which is parsed whole before
/// [`MAX_SERIES`] truncates it: a high-cardinality query must not reach the
/// leader's memory, which has little to spare.
const MAX_ANSWER_BYTES: usize = 8 << 20;

/// A client of one Prometheus HTTP API.
#[derive(Clone)]
pub struct PrometheusClient {
    base: String,
    http: reqwest::Client,
    max_answer_bytes: usize,
}

impl PrometheusClient {
    pub fn new(base: &str) -> Self {
        Self {
            base: base.trim_end_matches('/').to_string(),
            http: rbe_tls_roots::http_client_builder()
                .timeout(QUERY_TIMEOUT)
                .build()
                .unwrap_or_default(),
            max_answer_bytes: MAX_ANSWER_BYTES,
        }
    }

    /// The client for [`ENV_PROMETHEUS_URL`], if it is set.
    pub fn from_env() -> Option<Self> {
        rbe_core::env::non_blank(ENV_PROMETHEUS_URL).map(|url| Self::new(&url))
    }

    /// Evaluates `expr` now, or over the `range` ending now every `step`, and
    /// returns Prometheus' `data` with at most [`MAX_SERIES`] series.
    ///
    /// # Errors
    ///
    /// The reason Prometheus refused the query, or why it could not be asked.
    pub async fn query(
        &self,
        expr: &str,
        range: Option<Duration>,
        step: Option<Duration>,
    ) -> Result<Value, String> {
        let request = match range {
            None => self
                .http
                .get(format!("{}/api/v1/query", self.base))
                .query(&[("query", expr)]),
            Some(range) => {
                let step = range_step(range, step)?;
                let end = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|e| e.to_string())?
                    .as_secs();
                let start = end.saturating_sub(range.as_secs());
                self.http
                    .get(format!("{}/api/v1/query_range", self.base))
                    .query(&[
                        ("query", expr.to_string()),
                        ("start", start.to_string()),
                        ("end", end.to_string()),
                        ("step", step.as_secs().to_string()),
                    ])
            }
        };
        self.answer(request).await
    }

    /// Evaluates `expr` at `unix_seconds`, for an increase that ends there.
    pub async fn query_at(&self, expr: &str, unix_seconds: u64) -> Result<Value, String> {
        let request = self
            .http
            .get(format!("{}/api/v1/query", self.base))
            .query(&[("query", expr), ("time", &unix_seconds.to_string())]);
        self.answer(request).await
    }

    async fn answer(&self, request: reqwest::RequestBuilder) -> Result<Value, String> {
        let mut response = request
            .send()
            .await
            .map_err(|e| format!("Prometheus is unreachable: {}", with_causes(&e)))?;
        let too_large = || {
            format!(
                "Prometheus answered more than {} bytes: narrow the query (fewer series, a shorter range or a longer step)",
                self.max_answer_bytes
            )
        };
        if response
            .content_length()
            .is_some_and(|length| length > self.max_answer_bytes as u64)
        {
            return Err(too_large());
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| format!("Prometheus answer could not be read: {e}"))?
        {
            if body.len() + chunk.len() > self.max_answer_bytes {
                return Err(too_large());
            }
            body.extend_from_slice(&chunk);
        }
        let answer: Value = serde_json::from_slice(&body).map_err(|_| {
            format!(
                "Prometheus answered something that is not JSON: {:.200}",
                String::from_utf8_lossy(&body)
            )
        })?;
        if answer["status"] != "success" {
            return Err(format!(
                "Prometheus refused the query ({}): {}",
                answer["errorType"].as_str().unwrap_or("error"),
                answer["error"].as_str().unwrap_or("no reason given")
            ));
        }
        Ok(truncated(answer["data"].clone()))
    }
}

/// Failure while collecting historical node-group usage from Prometheus.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeGroupsError {
    /// Caller-supplied window boundaries are invalid.
    InvalidWindow(String),
    /// Prometheus could not be reached, refused the query, or returned invalid data.
    Upstream(String),
}

impl std::fmt::Display for NodeGroupsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidWindow(message) | Self::Upstream(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for NodeGroupsError {}

fn window_bounds(start: &str, end: &str) -> Result<(u64, u64, i64), NodeGroupsError> {
    let start_at = chrono::DateTime::parse_from_rfc3339(start).map_err(|error| {
        NodeGroupsError::InvalidWindow(format!("start is not RFC 3339: {error}"))
    })?;
    let end_at = chrono::DateTime::parse_from_rfc3339(end)
        .map_err(|error| NodeGroupsError::InvalidWindow(format!("end is not RFC 3339: {error}")))?;
    let window_seconds = (end_at - start_at).num_seconds();
    if window_seconds <= 0 {
        return Err(NodeGroupsError::InvalidWindow(
            "start must be before end".to_string(),
        ));
    }
    Ok((
        start_at.timestamp().max(0) as u64,
        end_at.timestamp().max(0) as u64,
        window_seconds,
    ))
}

/// Node usage observed between two RFC 3339 timestamps, with a unique instance
/// type when the scalers report exactly one for the group over the window.
pub async fn node_groups_at(
    client: &PrometheusClient,
    start: &str,
    end: &str,
) -> Result<Vec<NodeGroupInput>, NodeGroupsError> {
    let (_, end_seconds, window_seconds) = window_bounds(start, end)?;
    let seconds = client
        .query_at(
            &format!("sum by (nodegroup) (increase({{__name__=~\"(rbe|gitlab_runner_scaler)_node_group_node_seconds_total\"}}[{window_seconds}s]))"),
            end_seconds,
        )
        .await
        .map_err(NodeGroupsError::Upstream)?;
    let starts = client
        .query_at(
            &format!("round(sum by (nodegroup) (increase({{__name__=~\"(rbe|gitlab_runner_scaler)_node_group_cold_starts_total\"}}[{window_seconds}s])))"),
            end_seconds,
        )
        .await
        .map_err(NodeGroupsError::Upstream)?;
    let info = client
        .query_at(
            &format!("max by (nodegroup, instance_type) (last_over_time({{__name__=~\"(rbe|gitlab_runner_scaler)_node_group_instance_info\"}}[{window_seconds}s]))"),
            end_seconds,
        )
        .await
        .map_err(NodeGroupsError::Upstream)?;
    let node_seconds: BTreeMap<String, f64> = numbered_series(&seconds, "nodegroup")
        .map_err(NodeGroupsError::Upstream)?
        .into_iter()
        .map(|(labels, value)| (labels["nodegroup"].clone(), value))
        .collect();
    let cold_starts: BTreeMap<String, f64> = numbered_series(&starts, "nodegroup")
        .map_err(NodeGroupsError::Upstream)?
        .into_iter()
        .map(|(labels, value)| (labels["nodegroup"].clone(), value))
        .collect();
    let mut instance_types: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (labels, _) in numbered_series(&info, "instance_type").map_err(NodeGroupsError::Upstream)? {
        let Some(nodegroup) = labels.get("nodegroup") else {
            continue;
        };
        let Some(instance_type) = labels.get("instance_type") else {
            continue;
        };
        instance_types
            .entry(nodegroup.clone())
            .or_default()
            .insert(instance_type.clone());
    }
    let mut names: BTreeSet<String> = node_seconds.keys().cloned().collect();
    names.extend(cold_starts.keys().cloned());
    names
        .into_iter()
        .map(|nodegroup| {
            let types = instance_types.get(&nodegroup);
            let starts = rounded_u64(
                cold_starts.get(&nodegroup).copied().unwrap_or(0.0),
                &nodegroup,
            )?;
            Ok(NodeGroupInput {
                nodegroup: nodegroup.clone(),
                node_seconds: node_seconds.get(&nodegroup).copied().unwrap_or(0.0),
                cold_starts: starts,
                hourly_rate: None,
                cost_dollars: None,
                ondemand_hourly_rate: None,
                instance_type: types
                    .filter(|types| types.len() == 1)
                    .and_then(|types| types.first().cloned()),
                zone: None,
            })
        })
        .collect()
}

/// Platform-wide savings counters and window-covered spot/on-demand price
/// averages between two RFC 3339 timestamps.
///
/// Missing series stay `None` (never fabricated as zero). Spot and on-demand
/// price gauges are kept for an `instance_type` only when Prometheus observed
/// samples from the start of the window (within two coverage steps), so a
/// window that predates the price gauges never extrapolates later prices
/// backward.
pub async fn savings_at(
    client: &PrometheusClient,
    start: &str,
    end: &str,
) -> Result<PlatformSavingsInput, NodeGroupsError> {
    let (start_seconds, end_seconds, window_seconds) = window_bounds(start, end)?;

    let saved_exec_secs = optional_sum_at(
        client,
        &format!(
            "sum(increase(rbe_action_cache_saved_execution_seconds_total[{window_seconds}s]))"
        ),
        end_seconds,
    )
    .await?;
    let measured_hits = optional_u64_at(
        client,
        &format!(
            "round(sum(increase(rbe_action_cache_saved_execution_hits_total[{window_seconds}s])))"
        ),
        end_seconds,
        "rbe_action_cache_saved_execution_hits_total",
    )
    .await?;
    let total_hits = optional_u64_at(
        client,
        &format!("round(sum(increase(rbe_action_cache_hits_total[{window_seconds}s])))"),
        end_seconds,
        "rbe_action_cache_hits_total",
    )
    .await?;

    let proxy_hits = optional_u64_at(
        client,
        &format!("round(sum(increase(rbe_proxy_cache_hits_total[{window_seconds}s])))"),
        end_seconds,
        "rbe_proxy_cache_hits_total",
    )
    .await?;
    let proxy_coalesced = optional_u64_at(
        client,
        &format!("round(sum(increase(rbe_proxy_singleflight_coalesced_total[{window_seconds}s])))"),
        end_seconds,
        "rbe_proxy_singleflight_coalesced_total",
    )
    .await?;
    let proxy_misses = optional_u64_at(
        client,
        &format!("round(sum(increase(rbe_proxy_cache_misses_total[{window_seconds}s])))"),
        end_seconds,
        "rbe_proxy_cache_misses_total",
    )
    .await?;
    let proxy_hit_bytes = optional_u64_at(
        client,
        &format!("round(sum(increase(rbe_proxy_cache_hit_bytes_total[{window_seconds}s])))"),
        end_seconds,
        "rbe_proxy_cache_hit_bytes_total",
    )
    .await?;
    let proxy_upstream_bytes = optional_u64_at(
        client,
        &format!("round(sum(increase(rbe_proxy_upstream_bytes_total[{window_seconds}s])))"),
        end_seconds,
        "rbe_proxy_upstream_bytes_total",
    )
    .await?;

    let coverage_step = (window_seconds / 24).clamp(60, 3600) as u64;
    let max_first_seen = start_seconds.saturating_add(coverage_step.saturating_mul(2)) as f64;
    let window_spot_prices = covered_prices_at(
        client,
        "rbe_spot_price_dollars_per_hour",
        window_seconds,
        coverage_step,
        end_seconds,
        max_first_seen,
    )
    .await?;
    let window_ondemand_prices = covered_prices_at(
        client,
        "rbe_ondemand_price_dollars_per_hour",
        window_seconds,
        coverage_step,
        end_seconds,
        max_first_seen,
    )
    .await?;

    Ok(PlatformSavingsInput {
        action_cache: Some(ActionCacheSavingsInput {
            saved_execution_seconds: saved_exec_secs,
            measured_hits,
            total_hits,
        }),
        externals: Some(ExternalsSavingsInput {
            cache_hits: proxy_hits,
            coalesced: proxy_coalesced,
            misses: proxy_misses,
            saved_bytes: proxy_hit_bytes,
            upstream_bytes: proxy_upstream_bytes,
        }),
        window_spot_prices,
        window_ondemand_prices,
    })
}

async fn optional_sum_at(
    client: &PrometheusClient,
    expr: &str,
    end_seconds: u64,
) -> Result<Option<f64>, NodeGroupsError> {
    let data = client
        .query_at(expr, end_seconds)
        .await
        .map_err(NodeGroupsError::Upstream)?;
    vector_sum(&data).map_err(NodeGroupsError::Upstream)
}

async fn optional_u64_at(
    client: &PrometheusClient,
    expr: &str,
    end_seconds: u64,
    metric: &str,
) -> Result<Option<u64>, NodeGroupsError> {
    match optional_sum_at(client, expr, end_seconds).await? {
        Some(value) => rounded_u64(value, metric).map(Some),
        None => Ok(None),
    }
}

async fn covered_prices_at(
    client: &PrometheusClient,
    metric: &str,
    window_seconds: i64,
    coverage_step: u64,
    end_seconds: u64,
    max_first_seen: f64,
) -> Result<BTreeMap<String, f64>, NodeGroupsError> {
    let avg_data = client
        .query_at(
            &format!("avg by (instance_type) (avg_over_time({metric}[{window_seconds}s]))"),
            end_seconds,
        )
        .await
        .map_err(NodeGroupsError::Upstream)?;
    let averages: BTreeMap<String, f64> = numbered_series(&avg_data, "instance_type")
        .map_err(NodeGroupsError::Upstream)?
        .into_iter()
        .map(|(labels, value)| (labels["instance_type"].clone(), value))
        .collect();
    if averages.is_empty() {
        return Ok(BTreeMap::new());
    }
    let first_data = client
        .query_at(
            &format!(
                "min by (instance_type) (min_over_time(timestamp({metric})[{window_seconds}s:{coverage_step}s]))"
            ),
            end_seconds,
        )
        .await
        .map_err(NodeGroupsError::Upstream)?;
    let first_seen: BTreeMap<String, f64> = numbered_series(&first_data, "instance_type")
        .map_err(NodeGroupsError::Upstream)?
        .into_iter()
        .map(|(labels, value)| (labels["instance_type"].clone(), value))
        .collect();
    Ok(averages
        .into_iter()
        .filter(|(instance_type, _)| {
            first_seen
                .get(instance_type)
                .is_some_and(|seen| *seen <= max_first_seen)
        })
        .collect())
}

fn vector_sum(data: &Value) -> Result<Option<f64>, String> {
    if data["truncated_series"].as_u64().unwrap_or(0) > 0 {
        return Err("Prometheus returned too many series for a complete report".to_string());
    }
    let result = data["result"]
        .as_array()
        .ok_or_else(|| "Prometheus returned no result array".to_string())?;
    if result.is_empty() {
        return Ok(None);
    }
    let mut total = 0.0_f64;
    for series in result {
        let value = series["value"][1]
            .as_str()
            .ok_or_else(|| "Prometheus sample has no numeric value".to_string())?
            .parse::<f64>()
            .map_err(|error| format!("Prometheus sample is not numeric: {error}"))?;
        if !value.is_finite() || value < 0.0 {
            return Err("Prometheus sample is not finite and non-negative".to_string());
        }
        total += value;
    }
    if !total.is_finite() {
        return Err("Prometheus sample total is not finite".to_string());
    }
    Ok(Some(total))
}

fn rounded_u64(value: f64, nodegroup: &str) -> Result<u64, NodeGroupsError> {
    let rounded = value.round();
    if !rounded.is_finite() || rounded < 0.0 || rounded >= u64::MAX as f64 {
        return Err(NodeGroupsError::Upstream(format!(
            "{nodegroup}: cold_starts value {value} does not fit in u64"
        )));
    }
    Ok(rounded as u64)
}

type LabeledValues = Vec<(BTreeMap<String, String>, f64)>;

fn numbered_series(data: &Value, numeric_label: &str) -> Result<LabeledValues, String> {
    if data["truncated_series"].as_u64().unwrap_or(0) > 0 {
        return Err("Prometheus returned too many series for a complete report".to_string());
    }
    let result = data["result"]
        .as_array()
        .ok_or_else(|| "Prometheus returned no result array".to_string())?;
    let mut samples = Vec::new();
    for series in result {
        let labels: BTreeMap<String, String> = series["metric"]
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(name, value)| Some((name.clone(), value.as_str()?.to_string())))
            .collect();
        if !labels.contains_key(numeric_label) {
            return Err(format!(
                "Prometheus series is missing label {numeric_label}"
            ));
        }
        let value = series["value"][1]
            .as_str()
            .ok_or_else(|| "Prometheus sample has no numeric value".to_string())?
            .parse::<f64>()
            .map_err(|error| format!("Prometheus sample is not numeric: {error}"))?;
        if !value.is_finite() || value < 0.0 {
            return Err("Prometheus sample is not finite and non-negative".to_string());
        }
        samples.push((labels, value));
    }
    Ok(samples)
}

/// `error` followed by each error that caused it, which reqwest's own
/// message leaves out (a refused connection, a DNS failure).
fn with_causes(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut cause = error.source();
    while let Some(inner) = cause {
        message.push_str(": ");
        message.push_str(&inner.to_string());
        cause = inner.source();
    }
    message
}

/// The step of a range query: `step` when given, else `range` over
/// [`DEFAULT_POINTS`]; never under [`MIN_STEP`].
///
/// # Errors
///
/// When the step would give more than [`MAX_POINTS`] points.
fn range_step(range: Duration, step: Option<Duration>) -> Result<Duration, String> {
    let step = step.unwrap_or(range / DEFAULT_POINTS as u32).max(MIN_STEP);
    let points = range.as_secs() / step.as_secs().max(1);
    if points > MAX_POINTS {
        return Err(format!(
            "{points} points per series is too many; use a step of at least {}s",
            range.as_secs().div_ceil(MAX_POINTS)
        ));
    }
    Ok(step)
}

/// `data` with its `result` cut to [`MAX_SERIES`] series, and the number of
/// series left out in `truncated_series` when any were.
fn truncated(mut data: Value) -> Value {
    if let Some(result) = data["result"].as_array_mut() {
        if result.len() > MAX_SERIES {
            let dropped = result.len() - MAX_SERIES;
            result.truncate(MAX_SERIES);
            data["truncated_series"] = dropped.into();
        }
    }
    data
}

/// A Prometheus-style duration: a number and one of `s`, `m`, `h`, `d`, `w`.
///
/// # Errors
///
/// For anything else.
pub fn parse_duration(text: &str) -> Result<Duration, String> {
    let text = text.trim();
    let unit_at = text
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(|| format!("{text:?} has no unit (s, m, h, d or w)"))?;
    let (amount, unit) = text.split_at(unit_at);
    let amount: u64 = amount
        .parse()
        .map_err(|_| format!("{text:?} does not start with a number"))?;
    let seconds = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86_400,
        "w" => 604_800,
        _ => return Err(format!("{text:?} has an unknown unit; use s, m, h, d or w")),
    };
    amount
        .checked_mul(seconds)
        .map(Duration::from_secs)
        .ok_or_else(|| format!("{text:?} is too long"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{extract::Query, routing::get, Json, Router};
    use std::collections::HashMap;

    #[test]
    fn durations_read_like_prometheus_ones() {
        assert_eq!(parse_duration("90s").unwrap(), Duration::from_secs(90));
        assert_eq!(parse_duration("6h").unwrap(), Duration::from_secs(21_600));
        assert_eq!(
            parse_duration(" 7d ").unwrap(),
            Duration::from_secs(604_800)
        );
        assert_eq!(
            parse_duration("2w").unwrap(),
            Duration::from_secs(1_209_600)
        );
        for bad in ["", "7", "d", "7y", "1.5h", "-1h"] {
            assert!(parse_duration(bad).is_err(), "{bad:?}");
        }
        assert!(parse_duration("99999999999999w").is_err());
        assert!(parse_duration("18446744073709551615s").is_ok());
    }

    #[test]
    fn the_default_step_gives_about_120_points_and_too_fine_a_step_is_refused() {
        let week = Duration::from_secs(604_800);
        assert_eq!(range_step(week, None).unwrap(), Duration::from_secs(5040));
        assert_eq!(
            range_step(Duration::from_secs(600), None).unwrap(),
            MIN_STEP,
            "never below the scrape interval"
        );
        let error = range_step(week, Some(Duration::from_secs(60))).unwrap_err();
        assert!(error.contains("at least 1210s"), "{error}");
    }

    /// A Prometheus that answers instant queries with `series` copies of one
    /// series, refuses `bad(`, and echoes the range parameters it got.
    async fn fake_prometheus(series: usize) -> String {
        let instant = move |Query(params): Query<HashMap<String, String>>| async move {
            if params["query"] == "bad(" {
                return Json(serde_json::json!({
                    "status": "error", "errorType": "bad_data", "error": "parse error"
                }));
            }
            let one = serde_json::json!({"metric": {"query": params["query"]}, "value": [0, "1"]});
            Json(serde_json::json!({
                "status": "success",
                "data": {"resultType": "vector", "result": vec![one; series]}
            }))
        };
        let range = |Query(params): Query<HashMap<String, String>>| async move {
            Json(serde_json::json!({
                "status": "success",
                "data": {"resultType": "matrix", "result": [{"metric": params, "values": []}]}
            }))
        };
        let app = Router::new()
            .route("/api/v1/query", get(instant))
            .route("/api/v1/query_range", get(range));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{address}/")
    }

    #[tokio::test]
    async fn an_answer_past_the_size_limit_is_refused_before_it_is_parsed() {
        let mut client = PrometheusClient::new(&fake_prometheus(500).await);
        client.max_answer_bytes = 4096;

        let error = client
            .query("{__name__=~\".+\"}", None, None)
            .await
            .unwrap_err();

        assert!(error.contains("more than 4096 bytes"), "{error}");
        client.max_answer_bytes = MAX_ANSWER_BYTES;
        assert!(client.query("rbe_workers", None, None).await.is_ok());
    }

    #[tokio::test]
    async fn an_instant_query_returns_its_series_up_to_the_limit() {
        let client = PrometheusClient::new(&fake_prometheus(MAX_SERIES + 7).await);

        let data = client.query("rbe_workers", None, None).await.unwrap();

        assert_eq!(data["result"].as_array().unwrap().len(), MAX_SERIES);
        assert_eq!(data["truncated_series"], 7);
        assert_eq!(data["result"][0]["metric"]["query"], "rbe_workers");
    }

    #[tokio::test]
    async fn a_range_query_asks_for_the_window_ending_now() {
        let client = PrometheusClient::new(&fake_prometheus(1).await);

        let data = client
            .query("up", Some(Duration::from_secs(3600)), None)
            .await
            .unwrap();

        let asked = &data["result"][0]["metric"];
        let start: u64 = asked["start"].as_str().unwrap().parse().unwrap();
        let end: u64 = asked["end"].as_str().unwrap().parse().unwrap();
        assert_eq!(end - start, 3600);
        assert_eq!(asked["step"], "30");
        assert!(data.get("truncated_series").is_none());
    }

    #[tokio::test]
    async fn a_refused_query_reports_why() {
        let client = PrometheusClient::new(&fake_prometheus(1).await);
        let error = client.query("bad(", None, None).await.unwrap_err();
        assert_eq!(
            error,
            "Prometheus refused the query (bad_data): parse error"
        );
    }

    #[tokio::test]
    async fn node_usage_is_read_at_the_window_end_with_instance_types() {
        let handler = |Query(params): Query<HashMap<String, String>>| async move {
            assert!(params.contains_key("time"));
            let query = params["query"].as_str();
            let result = if query.contains("node_seconds_total") {
                serde_json::json!([{"metric":{"nodegroup":"workers"},"value":[0,"3600"]}])
            } else if query.contains("cold_starts_total") {
                serde_json::json!([{"metric":{"nodegroup":"workers"},"value":[0,"1.9"]}])
            } else {
                assert!(
                    query.contains("last_over_time(") && query.contains("[86400s]"),
                    "expected windowed last_over_time query, got {query}"
                );
                serde_json::json!([{"metric":{"nodegroup":"workers","instance_type":"m7g.8xlarge"},"value":[0,"1"]}])
            };
            Json(serde_json::json!({
                "status": "success",
                "data": {"resultType": "vector", "result": result}
            }))
        };
        let app = Router::new().route("/api/v1/query", get(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = PrometheusClient::new(&format!("http://{address}"));

        let groups = node_groups_at(&client, "2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z")
            .await
            .unwrap();

        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].nodegroup, "workers");
        assert_eq!(groups[0].node_seconds, 3600.0);
        assert_eq!(groups[0].cold_starts, 2);
        assert_eq!(groups[0].instance_type.as_deref(), Some("m7g.8xlarge"));
    }

    #[tokio::test]
    async fn node_usage_distinguishes_invalid_window_from_upstream_errors() {
        let client = PrometheusClient::new("http://127.0.0.1:1");
        let invalid = node_groups_at(&client, "2026-11-02T00:00:00Z", "2026-11-01T00:00:00Z")
            .await
            .unwrap_err();
        assert!(
            matches!(invalid, NodeGroupsError::InvalidWindow(_)),
            "{invalid:?}"
        );

        let handler = |Query(params): Query<HashMap<String, String>>| async move {
            let query = params["query"].as_str();
            let result = if query.contains("cold_starts_total") {
                serde_json::json!([{"metric":{"nodegroup":"workers"},"value":[0,"1e20"]}])
            } else {
                serde_json::json!([])
            };
            Json(serde_json::json!({
                "status": "success",
                "data": {"resultType": "vector", "result": result}
            }))
        };
        let app = Router::new().route("/api/v1/query", get(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let overflow_client = PrometheusClient::new(&format!("http://{address}"));
        let overflow = node_groups_at(
            &overflow_client,
            "2026-11-01T00:00:00Z",
            "2026-11-02T00:00:00Z",
        )
        .await
        .unwrap_err();
        assert!(
            matches!(overflow, NodeGroupsError::Upstream(ref msg) if msg.contains("u64")),
            "{overflow:?}"
        );
    }

    #[tokio::test]
    async fn savings_at_reads_counters_and_excludes_partial_price_history() {
        let start = "2026-12-01T00:00:00Z";
        let end = "2026-12-10T00:00:00Z";
        let start_unix = chrono::DateTime::parse_from_rfc3339(start)
            .unwrap()
            .timestamp();
        let late_unix = chrono::DateTime::parse_from_rfc3339("2026-12-08T00:00:00Z")
            .unwrap()
            .timestamp();

        let handler = move |Query(params): Query<HashMap<String, String>>| async move {
            let query = params["query"].as_str();
            let result = if query.contains("rbe_action_cache_saved_execution_seconds_total") {
                serde_json::json!([{"metric":{},"value":[0,"7200"]}])
            } else if query.contains("rbe_action_cache_saved_execution_hits_total") {
                serde_json::json!([{"metric":{},"value":[0,"120"]}])
            } else if query.contains("rbe_action_cache_hits_total") {
                serde_json::json!([{"metric":{},"value":[0,"150"]}])
            } else if query.contains("rbe_proxy_cache_hits_total") {
                serde_json::json!([{"metric":{},"value":[0,"40"]}])
            } else if query.contains("rbe_proxy_singleflight_coalesced_total") {
                serde_json::json!([{"metric":{},"value":[0,"5"]}])
            } else if query.contains("rbe_proxy_cache_misses_total") {
                serde_json::json!([{"metric":{},"value":[0,"10"]}])
            } else if query.contains("rbe_proxy_cache_hit_bytes_total") {
                serde_json::json!([{"metric":{},"value":[0,"1048576"]}])
            } else if query.contains("rbe_proxy_upstream_bytes_total") {
                serde_json::json!([{"metric":{},"value":[0,"204800"]}])
            } else if query.contains("timestamp(rbe_spot_price_dollars_per_hour)")
                || query.contains("timestamp(rbe_ondemand_price_dollars_per_hour)")
            {
                serde_json::json!([
                    {"metric":{"instance_type":"m7g.4xlarge"},"value":[0, start_unix.to_string()]},
                    {"metric":{"instance_type":"c7g.8xlarge"},"value":[0, late_unix.to_string()]}
                ])
            } else if query.contains("rbe_spot_price_dollars_per_hour") {
                serde_json::json!([
                    {"metric":{"instance_type":"m7g.4xlarge"},"value":[0,"0.20"]},
                    {"metric":{"instance_type":"c7g.8xlarge"},"value":[0,"0.35"]}
                ])
            } else if query.contains("rbe_ondemand_price_dollars_per_hour") {
                serde_json::json!([
                    {"metric":{"instance_type":"m7g.4xlarge"},"value":[0,"0.65"]},
                    {"metric":{"instance_type":"c7g.8xlarge"},"value":[0,"1.16"]}
                ])
            } else {
                serde_json::json!([])
            };
            Json(serde_json::json!({
                "status": "success",
                "data": {"resultType": "vector", "result": result}
            }))
        };
        let app = Router::new().route("/api/v1/query", get(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = PrometheusClient::new(&format!("http://{address}"));

        let savings = savings_at(&client, start, end).await.unwrap();
        let cache = savings.action_cache.unwrap();
        assert_eq!(cache.saved_execution_seconds, Some(7200.0));
        assert_eq!(cache.measured_hits, Some(120));
        assert_eq!(cache.total_hits, Some(150));

        let ext = savings.externals.unwrap();
        assert_eq!(ext.cache_hits, Some(40));
        assert_eq!(ext.coalesced, Some(5));
        assert_eq!(ext.misses, Some(10));
        assert_eq!(ext.saved_bytes, Some(1_048_576));
        assert_eq!(ext.upstream_bytes, Some(204_800));

        assert_eq!(savings.window_spot_prices.get("m7g.4xlarge"), Some(&0.20));
        assert_eq!(
            savings.window_ondemand_prices.get("m7g.4xlarge"),
            Some(&0.65)
        );
        assert!(
            !savings.window_spot_prices.contains_key("c7g.8xlarge"),
            "gauges starting mid-window (e.g. 2026-12-08) must not extrapolate backward"
        );
        assert!(!savings.window_ondemand_prices.contains_key("c7g.8xlarge"));
    }
}
