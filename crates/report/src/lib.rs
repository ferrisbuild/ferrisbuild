//! Reproducible before/after reports for Bazel invocations and forge jobs.
//! The pure calculation is shared by the REST API, MCP and the CLI; node
//! totals and prices stay explicit so an invoice export works without AWS.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

pub mod prometheus;
pub mod savings;
pub mod scale;

pub use savings::{
    ActionCacheSavings, ActionCacheSavingsInput, ExternalsSavings, ExternalsSavingsInput,
    PlatformSavingsInput, SavingsReport, SpotSavings, WarmBuildSavings, MIN_WARM_COLD_SAMPLES,
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

pub const REPORT_SCHEMA_VERSION: u32 = 1;
pub const MONTH_SECONDS: f64 = 30.0 * 24.0 * 60.0 * 60.0;

/// Comma-separated `nodegroup=hourly_rate` table applied by the server when a
/// node group carries neither `hourly_rate` nor `cost_dollars`.
pub const ENV_NODE_HOURLY_RATES: &str = "FERRIS_NODE_HOURLY_RATES";

/// Comma-separated `nodegroup=hourly_rate` table of reference on-demand hourly
/// rates applied by the server when a node group carries no explicit
/// `ondemand_hourly_rate`. Useful for mixed-instance spot node groups where
/// single-instance AWS price gauges do not identify the group's baseline.
pub const ENV_NODE_ONDEMAND_HOURLY_RATES: &str = "FERRIS_NODE_ONDEMAND_HOURLY_RATES";

/// Parses comma-separated `nodegroup=hourly_rate` entries into finite
/// non-negative hourly rates alongside any malformed entries.
pub fn parse_node_hourly_rates(raw: &str) -> (BTreeMap<String, f64>, Vec<String>) {
    let mut rates = BTreeMap::new();
    let mut invalid = Vec::new();
    for entry in raw
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
    {
        let Some((name, value)) = entry.split_once('=') else {
            invalid.push(entry.to_string());
            continue;
        };
        let name = name.trim();
        let value = value.trim();
        if name.is_empty() {
            invalid.push(entry.to_string());
            continue;
        }
        match value.parse::<f64>() {
            Ok(rate) if rate.is_finite() && rate >= 0.0 => {
                rates.insert(name.to_string(), rate);
            }
            _ => invalid.push(entry.to_string()),
        }
    }
    (rates, invalid)
}

/// Applies configured server rates to node groups without an explicit rate or
/// invoice cost.
pub fn apply_node_hourly_rates(node_groups: &mut [NodeGroupInput], rates: &BTreeMap<String, f64>) {
    for group in node_groups {
        if group.hourly_rate.is_none() && group.cost_dollars.is_none() {
            if let Some(rate) = rates.get(group.nodegroup.trim()) {
                group.hourly_rate = Some(*rate);
            }
        }
    }
}

/// Applies configured reference on-demand hourly rates to node groups without
/// an explicit `ondemand_hourly_rate`.
pub fn apply_node_ondemand_hourly_rates(
    node_groups: &mut [NodeGroupInput],
    rates: &BTreeMap<String, f64>,
) {
    for group in node_groups {
        if group.ondemand_hourly_rate.is_none() {
            if let Some(rate) = rates.get(group.nodegroup.trim()) {
                group.ondemand_hourly_rate = Some(*rate);
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkUnit {
    BazelInvocation,
    ForgeJob,
}

impl WorkUnit {
    pub fn noun(self) -> &'static str {
        match self {
            Self::BazelInvocation => "invocaciones de Bazel",
            Self::ForgeJob => "jobs de forja",
        }
    }

    pub fn singular(self) -> &'static str {
        match self {
            Self::BazelInvocation => "invocación de Bazel",
            Self::ForgeJob => "job de forja",
        }
    }

    fn completed_noun(self) -> &'static str {
        match self {
            Self::BazelInvocation => "invocaciones de Bazel terminadas",
            Self::ForgeJob => "jobs de forja terminados",
        }
    }

    fn completed_with_article(self) -> &'static str {
        match self {
            Self::BazelInvocation => "las invocaciones de Bazel terminadas",
            Self::ForgeJob => "los jobs de forja terminados",
        }
    }

    fn all_completed(self) -> &'static str {
        match self {
            Self::BazelInvocation => "todas las invocaciones de Bazel terminadas",
            Self::ForgeJob => "todos los jobs de forja terminados",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkRecord {
    pub id: String,
    pub started_at: String,
    pub duration_ms: u64,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_image: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeGroupInput {
    pub nodegroup: String,
    pub node_seconds: f64,
    pub cold_starts: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hourly_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_dollars: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ondemand_hourly_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zone: Option<String>,
}

fn neutral_source() -> String {
    "neutral_json".to_string()
}

fn provided_scope() -> String {
    "provided_window".to_string()
}

fn strict_timestamps() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WindowInput {
    pub unit: WorkUnit,
    #[serde(default = "neutral_source")]
    pub source: String,
    pub start: String,
    pub end: String,
    #[serde(default)]
    pub records: Vec<WorkRecord>,
    #[serde(default)]
    pub node_groups: Vec<NodeGroupInput>,
    #[serde(default = "provided_scope")]
    pub work_scope: String,
    #[serde(default = "provided_scope")]
    pub node_scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coverage_start: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coverage_end: Option<String>,
    #[serde(default = "strict_timestamps", skip_serializing, skip_deserializing)]
    pub strict_timestamps: bool,
    #[serde(default, skip_serializing, skip_deserializing)]
    pub allow_unpriced_node_groups: bool,
    #[serde(default, skip_serializing, skip_deserializing)]
    pub platform_savings: Option<PlatformSavingsInput>,
    #[serde(default, skip_serializing, skip_deserializing)]
    pub include_savings: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportRequest {
    pub start: String,
    pub end: String,
    #[serde(default)]
    pub node_groups: Vec<NodeGroupInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline: Option<WindowInput>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeGroupReport {
    pub nodegroup: String,
    pub node_seconds: f64,
    pub node_hours: f64,
    pub cold_starts: u64,
    pub cold_starts_per_month: f64,
    pub hourly_rate: Option<f64>,
    pub rate_source: String,
    pub cost_dollars: Option<f64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkippedRecords {
    pub total: usize,
    pub outside_window: usize,
    pub invalid_start_time: usize,
    pub non_terminal_status: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowReport {
    pub source: String,
    pub start: String,
    pub end: String,
    pub window_seconds: f64,
    pub work_scope: String,
    pub node_scope: String,
    pub in_progress_count: usize,
    pub skipped_records: SkippedRecords,
    pub work_count: usize,
    pub successful_work_count: usize,
    pub total_minutes: f64,
    pub successful_minutes: f64,
    pub p50_duration_seconds: Option<f64>,
    pub p90_duration_seconds: Option<f64>,
    pub node_groups: Vec<NodeGroupReport>,
    pub node_hours: Option<f64>,
    pub cost_dollars: Option<f64>,
    pub cost_per_success_minute: Option<f64>,
    pub node_hours_per_work_hour: Option<f64>,
    pub cold_starts: Option<u64>,
    pub cold_starts_per_month: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub savings: Option<SavingsReport>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MetricDelta {
    pub baseline: Option<f64>,
    pub actual: Option<f64>,
    pub absolute: Option<f64>,
    pub percent: Option<f64>,
}

impl MetricDelta {
    fn new(baseline: Option<f64>, actual: Option<f64>) -> Self {
        let absolute = baseline.zip(actual).map(|(before, after)| after - before);
        let percent = match (baseline, actual) {
            (Some(before), Some(after)) if before != 0.0 => Some((after - before) / before * 100.0),
            _ => None,
        };
        Self {
            baseline,
            actual,
            absolute,
            percent,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Comparison {
    pub cost_per_success_minute: MetricDelta,
    pub node_hours_per_work_hour: MetricDelta,
    pub cold_starts_per_month: MetricDelta,
    pub p50_duration_seconds: MetricDelta,
    pub p90_duration_seconds: MetricDelta,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Report {
    pub schema_version: u32,
    pub unit: WorkUnit,
    pub actual: WindowReport,
    pub baseline: Option<WindowReport>,
    pub comparison: Option<Comparison>,
}

impl Report {
    pub fn new(
        actual: WindowInput,
        baseline: Option<WindowInput>,
        actual_metrics: &str,
    ) -> Result<Self, String> {
        if let Some(before) = &baseline {
            if before.unit != actual.unit {
                return Err(format!(
                    "cannot compare {} with {}: use the same unit on both sides",
                    before.unit.singular(),
                    actual.unit.singular()
                ));
            }
        }
        let unit = actual.unit;
        let actual = WindowReport::compute(actual, actual_metrics)?;
        let baseline = baseline
            .map(|input| WindowReport::compute(input, ""))
            .transpose()?;
        let comparison = baseline.as_ref().map(|before| Comparison {
            cost_per_success_minute: MetricDelta::new(
                before.cost_per_success_minute,
                actual.cost_per_success_minute,
            ),
            node_hours_per_work_hour: MetricDelta::new(
                before.node_hours_per_work_hour,
                actual.node_hours_per_work_hour,
            ),
            cold_starts_per_month: MetricDelta::new(
                before.cold_starts_per_month,
                actual.cold_starts_per_month,
            ),
            p50_duration_seconds: MetricDelta::new(
                before.p50_duration_seconds,
                actual.p50_duration_seconds,
            ),
            p90_duration_seconds: MetricDelta::new(
                before.p90_duration_seconds,
                actual.p90_duration_seconds,
            ),
        });
        if let Some(comparison) = &comparison {
            for delta in [
                &comparison.cost_per_success_minute,
                &comparison.node_hours_per_work_hour,
                &comparison.cold_starts_per_month,
                &comparison.p50_duration_seconds,
                &comparison.p90_duration_seconds,
            ] {
                finite_option(delta.absolute, "comparison absolute delta")?;
                finite_option(delta.percent, "comparison percent delta")?;
            }
        }
        Ok(Self {
            schema_version: REPORT_SCHEMA_VERSION,
            unit,
            actual,
            baseline,
            comparison,
        })
    }

    pub fn markdown(&self) -> String {
        let mut out = String::new();
        writeln!(out, "# Reporte antes/después de FerrisBuild").unwrap();
        writeln!(out).unwrap();
        writeln!(out, "Unidad: **{}**.", self.unit.noun()).unwrap();
        writeln!(out).unwrap();
        window_markdown(&mut out, "Actual", &self.actual, self.unit);
        if let Some(baseline) = &self.baseline {
            window_markdown(&mut out, "Baseline", baseline, self.unit);
        }
        if let Some(comparison) = &self.comparison {
            writeln!(out, "## Comparación").unwrap();
            writeln!(out).unwrap();
            writeln!(out, "| Indicador | Baseline | Actual | Cambio | Cambio % |").unwrap();
            writeln!(out, "| --- | ---: | ---: | ---: | ---: |").unwrap();
            comparison_line(
                &mut out,
                "Coste por minuto con éxito ($)",
                &comparison.cost_per_success_minute,
                6,
            );
            comparison_line(
                &mut out,
                "Horas de nodo por hora de trabajo",
                &comparison.node_hours_per_work_hour,
                3,
            );
            comparison_line(
                &mut out,
                "Arranques en frío al mes",
                &comparison.cold_starts_per_month,
                3,
            );
            comparison_line(
                &mut out,
                "Duración p50 (s)",
                &comparison.p50_duration_seconds,
                3,
            );
            comparison_line(
                &mut out,
                "Duración p90 (s)",
                &comparison.p90_duration_seconds,
                3,
            );
            writeln!(out).unwrap();
        }
        writeln!(out, "## Fuentes y fórmulas").unwrap();
        writeln!(out).unwrap();
        writeln!(out, "- Minutos: suma de las duraciones de {} dentro de cada ventana; los minutos con éxito solo suman `status=success`.", self.unit.completed_with_article()).unwrap();
        writeln!(out, "- Atribución: el trabajo se asigna por hora de inicio, con inicio incluido y fin excluido. `node_seconds` y `cold_starts` son agregados recortados a esa misma ventana.").unwrap();
        writeln!(out, "- Alcance: los nodegroups aportados por el llamante no se prorratean por tenant; `work_scope` y `node_scope` muestran qué cubre cada lado. Estados desconocidos o no terminales quedan en `skipped_records`; los builds en curso, en `in_progress_count`.").unwrap();
        writeln!(out, "- Coste por minuto con éxito: `coste total / minutos con éxito`. El coste de un grupo viene de `cost_dollars` de la factura o de `node_seconds / 3600 × hourly_rate`.").unwrap();
        writeln!(
            out,
            "- Horas de nodo por hora de trabajo: `node_seconds / duración total en segundos`."
        )
        .unwrap();
        writeln!(out, "- Arranques en frío al mes: `cold_starts × 2592000 / window_seconds`, una extrapolación de 30 días, no una predicción.").unwrap();
        writeln!(
            out,
            "- p50 y p90 usan rango más cercano sobre las duraciones ordenadas de {}.",
            self.unit.all_completed()
        )
        .unwrap();
        writeln!(out, "- Sin tarifa explícita, el servidor aplica `FERRIS_NODE_HOURLY_RATES` si el grupo está configurado y, si no, el gauge spot del tipo y zona (media aritmética con varias zonas) o el gauge on-demand; si Prometheus descubre un grupo sin tarifa resoluble queda como `unpriced` (`sin datos`, nunca `0`). Un baseline nunca toma precios actuales implícitos.").unwrap();
        out
    }
}

impl WindowReport {
    pub fn compute(input: WindowInput, actual_metrics: &str) -> Result<Self, String> {
        let start = timestamp(&input.start, "start")?;
        let end = timestamp(&input.end, "end")?;
        let window_seconds = (end - start).num_milliseconds() as f64 / 1000.0;
        if window_seconds <= 0.0 {
            return Err("start must be before end".to_string());
        }
        let mut durations = Vec::new();
        let mut in_window_success = Vec::new();
        let mut successful_duration_ms = 0_u64;
        let mut successful_work_count = 0_usize;
        let mut in_progress_count = 0_usize;
        let mut skipped_records = SkippedRecords::default();
        for record in &input.records {
            let started = match timestamp(
                &record.started_at,
                &format!("record {} started_at", record.id),
            ) {
                Ok(started) => started,
                Err(error) if input.strict_timestamps => return Err(error),
                Err(_) => {
                    skipped_records.invalid_start_time += 1;
                    continue;
                }
            };
            if started < start || started >= end {
                skipped_records.outside_window += 1;
                continue;
            }
            if in_progress(&record.status) {
                in_progress_count += 1;
                continue;
            }
            if !completed(&record.status) {
                skipped_records.non_terminal_status += 1;
                continue;
            }
            durations.push(record.duration_ms);
            if record.status.eq_ignore_ascii_case("success") {
                successful_duration_ms = successful_duration_ms
                    .checked_add(record.duration_ms)
                    .ok_or_else(|| {
                        "the successful duration overflows u64; split the report window".to_string()
                    })?;
                successful_work_count += 1;
                in_window_success.push(record);
            }
        }
        skipped_records.total = skipped_records.outside_window
            + skipped_records.invalid_start_time
            + skipped_records.non_terminal_status;
        durations.sort_unstable();
        let total_duration_ms = durations.iter().try_fold(0_u64, |total, duration| {
            total.checked_add(*duration).ok_or_else(|| {
                "the total duration overflows u64; split the report window".to_string()
            })
        })?;
        let monthly_factor = MONTH_SECONDS / window_seconds;
        let mut unique_nodegroups = BTreeSet::new();
        for group in &input.node_groups {
            if !unique_nodegroups.insert(group.nodegroup.trim()) {
                return Err(format!(
                    "duplicate nodegroup {:?} in report window",
                    group.nodegroup.trim()
                ));
            }
        }
        let mut node_groups = input
            .node_groups
            .iter()
            .map(|group| {
                NodeGroupReport::compute(
                    group,
                    monthly_factor,
                    actual_metrics,
                    input.allow_unpriced_node_groups,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        node_groups.sort_by(|a, b| a.nodegroup.cmp(&b.nodegroup));
        let has_node_data = !node_groups.is_empty();
        let node_hours = finite_option(
            has_node_data.then(|| node_groups.iter().map(|group| group.node_hours).sum()),
            "node_hours",
        )?;
        let cost_dollars = finite_option(
            if has_node_data {
                node_groups.iter().map(|group| group.cost_dollars).sum()
            } else {
                None
            },
            "cost_dollars",
        )?;
        let cold_starts = if has_node_data {
            Some(node_groups.iter().try_fold(0_u64, |total, group| {
                total.checked_add(group.cold_starts).ok_or_else(|| {
                    "cold_starts overflows u64; check the node-group inputs".to_string()
                })
            })?)
        } else {
            None
        };
        let successful_minutes = successful_duration_ms as f64 / 60_000.0;
        let total_minutes = total_duration_ms as f64 / 60_000.0;
        let cost_per_success_minute = finite_option(
            match (cost_dollars, successful_minutes) {
                (Some(cost), minutes) if minutes > 0.0 => Some(cost / minutes),
                _ => None,
            },
            "cost_per_success_minute",
        )?;
        let node_hours_per_work_hour = finite_option(
            match (node_hours, total_duration_ms) {
                (Some(hours), milliseconds) if milliseconds > 0 => {
                    Some(hours * 3_600_000.0 / milliseconds as f64)
                }
                _ => None,
            },
            "node_hours_per_work_hour",
        )?;
        let cold_starts_per_month = finite_option(
            cold_starts.map(|starts| starts as f64 * monthly_factor),
            "cold_starts_per_month",
        )?;
        let savings = savings::compute_savings(
            &in_window_success,
            &input.node_groups,
            &node_groups,
            input.platform_savings.as_ref(),
            input.include_savings,
        )?;
        Ok(Self {
            source: input.source,
            start: start.to_rfc3339(),
            end: end.to_rfc3339(),
            window_seconds,
            work_scope: input.work_scope,
            node_scope: input.node_scope,
            in_progress_count,
            skipped_records,
            work_count: durations.len(),
            successful_work_count,
            total_minutes,
            successful_minutes,
            p50_duration_seconds: percentile(&durations, 0.50),
            p90_duration_seconds: percentile(&durations, 0.90),
            node_groups,
            node_hours,
            cost_dollars,
            cost_per_success_minute,
            node_hours_per_work_hour,
            cold_starts,
            cold_starts_per_month,
            savings,
        })
    }
}

impl NodeGroupReport {
    fn compute(
        input: &NodeGroupInput,
        monthly_factor: f64,
        actual_metrics: &str,
        allow_unpriced: bool,
    ) -> Result<Self, String> {
        if input.nodegroup.trim().is_empty() {
            return Err("nodegroup must not be empty".to_string());
        }
        finite_nonnegative(input.node_seconds, "node_seconds", &input.nodegroup)?;
        if let Some(rate) = input.hourly_rate {
            finite_nonnegative(rate, "hourly_rate", &input.nodegroup)?;
        }
        if let Some(cost) = input.cost_dollars {
            finite_nonnegative(cost, "cost_dollars", &input.nodegroup)?;
        }
        if input.cost_dollars.is_some() && input.hourly_rate.is_some() {
            return Err(format!(
                "{}: hourly_rate and cost_dollars are mutually exclusive",
                input.nodegroup
            ));
        }
        let node_hours = input.node_seconds / 3600.0;
        let (hourly_rate, rate_source, calculated_cost) = match input.cost_dollars {
            Some(cost) => (input.hourly_rate, "invoice".to_string(), Some(cost)),
            None => match input.hourly_rate {
                Some(rate) => (
                    Some(rate),
                    "configured".to_string(),
                    Some(node_hours * rate),
                ),
                None => match gauge_rate(input, actual_metrics) {
                    Ok((rate, source)) => (Some(rate), source, Some(node_hours * rate)),
                    Err(_) if allow_unpriced => (None, "unpriced".to_string(), None),
                    Err(error) => return Err(error),
                },
            },
        };
        if let Some(cost) = calculated_cost {
            if !cost.is_finite() {
                return Err(format!(
                    "{}: cost_dollars is not finite; check node_seconds and hourly_rate",
                    input.nodegroup
                ));
            }
        }
        let cold_starts_per_month = finite_option(
            Some(input.cold_starts as f64 * monthly_factor),
            "cold_starts_per_month",
        )?
        .expect("a node group always has a monthly value");
        Ok(Self {
            nodegroup: input.nodegroup.clone(),
            node_seconds: input.node_seconds,
            node_hours,
            cold_starts: input.cold_starts,
            cold_starts_per_month,
            hourly_rate,
            rate_source,
            cost_dollars: calculated_cost,
        })
    }
}

pub(crate) fn finite_nonnegative(value: f64, field: &str, nodegroup: &str) -> Result<(), String> {
    if value.is_finite() && value >= 0.0 {
        Ok(())
    } else {
        Err(format!(
            "{nodegroup}: {field} must be finite and non-negative"
        ))
    }
}

fn timestamp(value: &str, field: &str) -> Result<DateTime<Utc>, String> {
    DateTime::parse_from_rfc3339(value)
        .map(|parsed| parsed.with_timezone(&Utc))
        .map_err(|error| format!("{field} is not RFC 3339: {error}"))
}

pub(crate) fn in_progress(status: &str) -> bool {
    ["in_progress", "running"]
        .iter()
        .any(|current| status.eq_ignore_ascii_case(current))
}

pub(crate) fn completed(status: &str) -> bool {
    [
        "action_required",
        "canceled",
        "cancelled",
        "error",
        "failed",
        "failure",
        "interrupted",
        "neutral",
        "success",
        "timed_out",
    ]
    .iter()
    .any(|terminal| status.eq_ignore_ascii_case(terminal))
}

pub(crate) fn finite_option(value: Option<f64>, field: &str) -> Result<Option<f64>, String> {
    match value {
        Some(value) if !value.is_finite() => {
            Err(format!("{field} is not finite; check the report inputs"))
        }
        _ => Ok(value),
    }
}

pub(crate) fn percentile(sorted: &[u64], quantile: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = (quantile * sorted.len() as f64).ceil() as usize;
    Some(sorted[rank.max(1) - 1] as f64 / 1000.0)
}

fn gauge_rate(input: &NodeGroupInput, metrics: &str) -> Result<(f64, String), String> {
    let instance_type = input.instance_type.as_deref().ok_or_else(|| {
        format!(
            "{}: hourly_rate or cost_dollars is required without instance_type for gauge pricing",
            input.nodegroup
        )
    })?;
    let spot = prices(
        metrics,
        "rbe_spot_price_dollars_per_hour",
        instance_type,
        input.zone.as_deref(),
    );
    if !spot.is_empty() {
        let rate = spot.iter().sum::<f64>() / spot.len() as f64;
        let source = if spot.len() == 1 {
            "spot_gauge"
        } else {
            "spot_gauge_mean"
        };
        return Ok((rate, source.to_string()));
    }
    let ondemand = prices(
        metrics,
        "rbe_ondemand_price_dollars_per_hour",
        instance_type,
        None,
    );
    if !ondemand.is_empty() {
        let rate = ondemand.iter().sum::<f64>() / ondemand.len() as f64;
        return Ok((rate, "ondemand_gauge".to_string()));
    }
    Err(format!(
        "{}: no explicit price and no spot or on-demand gauge for instance_type {instance_type}",
        input.nodegroup
    ))
}

fn prices(metrics: &str, name: &str, instance_type: &str, zone: Option<&str>) -> Vec<f64> {
    metrics
        .lines()
        .filter_map(|line| {
            let sample = line.strip_prefix(name)?.strip_prefix('{')?;
            let (labels, value) = sample.split_once('}')?;
            let instance = format!("instance_type=\"{instance_type}\"");
            let zone_label = zone.map(|zone| format!("zone=\"{zone}\""));
            let matches = labels.split(',').any(|label| label == instance)
                && zone_label
                    .as_ref()
                    .is_none_or(|wanted| labels.split(',').any(|label| label == wanted));
            if !matches {
                return None;
            }
            value
                .split_whitespace()
                .next()
                .and_then(|value| value.parse::<f64>().ok())
                .filter(|value| value.is_finite() && *value >= 0.0)
        })
        .collect()
}

fn window_markdown(out: &mut String, title: &str, window: &WindowReport, unit: WorkUnit) {
    writeln!(out, "## {title}").unwrap();
    writeln!(out).unwrap();
    writeln!(
        out,
        "Fuente: `{}`. Ventana: `{}` a `{}` ({} s).",
        window.source, window.start, window.end, window.window_seconds
    )
    .unwrap();
    writeln!(
        out,
        "Alcance del trabajo: `{}`. Alcance de los nodegroups: `{}`.",
        window.work_scope, window.node_scope
    )
    .unwrap();
    writeln!(
        out,
        "En curso: {}. Omitidos del cálculo: {} (fuera de ventana: {}, fecha inválida: {}, estado no terminal o desconocido: {}).",
        window.in_progress_count,
        window.skipped_records.total,
        window.skipped_records.outside_window,
        window.skipped_records.invalid_start_time,
        window.skipped_records.non_terminal_status
    )
    .unwrap();
    writeln!(out).unwrap();
    writeln!(out, "| Indicador | Valor |").unwrap();
    writeln!(out, "| --- | ---: |").unwrap();
    writeln!(out, "| {} | {} |", unit.completed_noun(), window.work_count).unwrap();
    writeln!(
        out,
        "| {} con éxito | {} |",
        unit.noun(),
        window.successful_work_count
    )
    .unwrap();
    writeln!(out, "| Minutos totales | {:.3} |", window.total_minutes).unwrap();
    writeln!(
        out,
        "| Minutos con éxito | {:.3} |",
        window.successful_minutes
    )
    .unwrap();
    writeln!(
        out,
        "| Duración p50 (s) | {} |",
        optional(window.p50_duration_seconds, 3)
    )
    .unwrap();
    writeln!(
        out,
        "| Duración p90 (s) | {} |",
        optional(window.p90_duration_seconds, 3)
    )
    .unwrap();
    writeln!(
        out,
        "| Horas de nodo | {} |",
        optional(window.node_hours, 3)
    )
    .unwrap();
    writeln!(
        out,
        "| Coste total ($) | {} |",
        optional(window.cost_dollars, 6)
    )
    .unwrap();
    writeln!(
        out,
        "| Coste por minuto con éxito ($) | {} |",
        optional(window.cost_per_success_minute, 6)
    )
    .unwrap();
    writeln!(
        out,
        "| Horas de nodo por hora de trabajo | {} |",
        optional(window.node_hours_per_work_hour, 3)
    )
    .unwrap();
    writeln!(
        out,
        "| Arranques en frío observados | {} |",
        window
            .cold_starts
            .map_or_else(|| "sin datos".to_string(), |value| value.to_string())
    )
    .unwrap();
    writeln!(
        out,
        "| Arranques en frío al mes | {} |",
        optional(window.cold_starts_per_month, 3)
    )
    .unwrap();
    writeln!(out).unwrap();
    if !window.node_groups.is_empty() {
        writeln!(out, "| Grupo | Horas de nodo | Arranques | Arranques/mes | Tarifa ($/h) | Fuente de precio | Coste ($) |").unwrap();
        writeln!(out, "| --- | ---: | ---: | ---: | ---: | --- | ---: |").unwrap();
        for group in &window.node_groups {
            writeln!(
                out,
                "| {} | {:.3} | {} | {:.3} | {} | {} | {} |",
                group.nodegroup,
                group.node_hours,
                group.cold_starts,
                group.cold_starts_per_month,
                optional(group.hourly_rate, 6),
                group.rate_source,
                optional(group.cost_dollars, 6)
            )
            .unwrap();
        }
        writeln!(out).unwrap();
    }
    if let Some(savings) = &window.savings {
        savings::write_savings_markdown(out, savings);
    }
}

fn optional(value: Option<f64>, precision: usize) -> String {
    value.map_or_else(
        || "sin datos".to_string(),
        |value| format!("{value:.precision$}"),
    )
}

fn comparison_line(out: &mut String, label: &str, delta: &MetricDelta, precision: usize) {
    let percent = delta
        .percent
        .map_or_else(|| "sin datos".to_string(), |value| format!("{value:.2}%"));
    writeln!(
        out,
        "| {label} | {} | {} | {} | {percent} |",
        optional(delta.baseline, precision),
        optional(delta.actual, precision),
        optional(delta.absolute, precision)
    )
    .unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn forge() -> WindowInput {
        serde_json::from_str(include_str!("../testdata/forge_window.json")).unwrap()
    }

    fn bes() -> WindowInput {
        serde_json::from_str(include_str!("../testdata/bes_window.json")).unwrap()
    }

    #[test]
    fn a_fixture_has_reproducible_invoice_metrics() {
        let report = Report::new(forge(), None, "").unwrap();
        let actual = report.actual;
        assert_eq!(actual.work_count, 4);
        assert_eq!(actual.successful_work_count, 2);
        assert_eq!(actual.total_minutes, 10.0);
        assert_eq!(actual.successful_minutes, 3.0);
        assert_eq!(actual.p50_duration_seconds, Some(120.0));
        assert_eq!(actual.p90_duration_seconds, Some(240.0));
        assert_eq!(actual.node_hours, Some(3.0));
        assert_eq!(actual.cost_dollars, Some(1.0));
        assert_eq!(actual.cost_per_success_minute, Some(1.0 / 3.0));
        assert_eq!(actual.node_hours_per_work_hour, Some(18.0));
        assert_eq!(actual.cold_starts, Some(10));
        assert_eq!(actual.cold_starts_per_month, Some(150.0 / 7.0));
        assert_eq!(actual.node_groups[0].nodegroup, "ci-runners");
        assert_eq!(actual.node_groups[0].rate_source, "configured");
        assert_eq!(actual.node_groups[1].rate_source, "invoice");
    }

    #[test]
    fn a_comparison_rejects_forge_jobs_against_bazel_invocations() {
        let error = Report::new(forge(), Some(bes()), "").unwrap_err();
        assert!(error.contains("same unit"), "{error}");
    }

    #[test]
    fn a_comparison_reports_absolute_and_relative_deltas() {
        let baseline = bes();
        let mut actual = baseline.clone();
        actual.node_groups[0].node_seconds = 7200.0;
        actual.node_groups[0].cold_starts = 4;
        let report = Report::new(actual, Some(baseline), "").unwrap();
        let comparison = report.comparison.unwrap();
        assert_eq!(comparison.cost_per_success_minute.absolute, Some(1.0 / 6.0));
        assert_eq!(comparison.cost_per_success_minute.percent, Some(100.0));
        assert_eq!(comparison.node_hours_per_work_hour.absolute, Some(20.0));
        assert_eq!(comparison.cold_starts_per_month.absolute, Some(30.0 / 7.0));
    }

    #[test]
    fn missing_work_or_node_measurements_are_not_rendered_as_zero() {
        let mut input = bes();
        input.records.clear();
        input.node_groups.clear();
        let actual = WindowReport::compute(input, "").unwrap();
        assert_eq!(actual.cost_dollars, None);
        assert_eq!(actual.cost_per_success_minute, None);
        assert_eq!(actual.node_hours_per_work_hour, None);
        assert_eq!(actual.cold_starts_per_month, None);
        assert_eq!(actual.p50_duration_seconds, None);
    }

    #[test]
    fn explicit_cost_does_not_need_aws_or_a_rate() {
        let mut input = bes();
        input.node_groups[0].hourly_rate = None;
        input.node_groups[0].cost_dollars = Some(12.5);
        let actual = WindowReport::compute(input, "").unwrap();
        assert_eq!(actual.cost_dollars, Some(12.5));
        assert_eq!(actual.node_groups[0].rate_source, "invoice");
    }

    #[test]
    fn spot_gauges_fill_a_rate_and_average_multiple_zones() {
        let mut input = bes();
        input.node_groups[0].hourly_rate = None;
        input.node_groups[0].instance_type = Some("m7g.8xlarge".to_string());
        let metrics = concat!(
            "rbe_spot_price_dollars_per_hour{instance_type=\"m7g.8xlarge\",zone=\"us-east-1a\"} 0.2\n",
            "rbe_spot_price_dollars_per_hour{instance_type=\"m7g.8xlarge\",zone=\"us-east-1b\"} 0.4\n"
        );
        let actual = WindowReport::compute(input, metrics).unwrap();
        let rate = actual.node_groups[0].hourly_rate.unwrap();
        assert!((rate - 0.3).abs() < 1e-12);
        assert_eq!(actual.node_groups[0].rate_source, "spot_gauge_mean");
        assert_eq!(actual.cost_dollars, Some(rate));
    }

    #[test]
    fn on_demand_is_the_last_price_fallback() {
        let mut input = bes();
        input.node_groups[0].hourly_rate = None;
        input.node_groups[0].instance_type = Some("m7g.8xlarge".to_string());
        let metrics = "rbe_ondemand_price_dollars_per_hour{instance_type=\"m7g.8xlarge\"} 1.17\n";
        let actual = WindowReport::compute(input, metrics).unwrap();
        assert_eq!(actual.node_groups[0].rate_source, "ondemand_gauge");
        assert_eq!(actual.cost_dollars, Some(1.17));
    }

    #[test]
    fn a_missing_price_is_an_error_not_an_opaque_zero_cost() {
        let mut input = bes();
        input.node_groups[0].hourly_rate = None;
        let error = WindowReport::compute(input, "").unwrap_err();
        assert!(error.contains("instance_type"), "{error}");
    }

    #[test]
    fn json_and_markdown_expose_the_unit_sources_and_formulas() {
        let report = Report::new(forge(), None, "").unwrap();
        let encoded = serde_json::to_string_pretty(&report).unwrap();
        let decoded: Report = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, report);
        let markdown = report.markdown();
        assert!(markdown.contains("jobs de forja"));
        assert!(markdown.contains("gitlab_export"));
        assert!(markdown.contains("coste total / minutos con éxito"));
        assert!(markdown.contains("no una predicción"));
        assert!(!markdown.contains("duración cero"));
        assert!(!encoded.contains("zero_duration"));
    }

    #[test]
    fn duplicate_nodegroups_are_rejected_after_trimming() {
        let mut input = bes();
        let mut duplicate = input.node_groups[0].clone();
        duplicate.nodegroup = format!(" {} ", duplicate.nodegroup);
        input.node_groups.push(duplicate);
        let error = WindowReport::compute(input, "").unwrap_err();
        assert!(error.contains("duplicate nodegroup"), "{error}");
    }

    #[test]
    fn prometheus_prices_require_an_exact_name_and_read_the_sample_value() {
        let mut input = bes();
        input.node_groups[0].hourly_rate = None;
        input.node_groups[0].instance_type = Some("m7g.8xlarge".to_string());
        let metrics = concat!(
            "rbe_spot_price_dollars_per_hour_updated{instance_type=\"m7g.8xlarge\",zone=\"us-east-1a\"} 99\n",
            "rbe_spot_price_dollars_per_hour{instance_type=\"m7g.8xlarge\",zone=\"us-east-1a\"} 0.42 1700000000000\n"
        );
        let actual = WindowReport::compute(input, metrics).unwrap();
        assert_eq!(actual.node_groups[0].hourly_rate, Some(0.42));
        assert_eq!(actual.cost_dollars, Some(0.42));
    }

    #[test]
    fn markdown_uses_grammatical_completed_work_names_for_both_units() {
        let forge_markdown = Report::new(forge(), None, "").unwrap().markdown();
        assert!(forge_markdown.contains("| jobs de forja terminados |"));
        assert!(forge_markdown.contains("de los jobs de forja terminados dentro"));
        assert!(forge_markdown.contains("de todos los jobs de forja terminados."));
        let bes_markdown = Report::new(bes(), None, "").unwrap().markdown();
        assert!(bes_markdown.contains("| invocaciones de Bazel terminadas |"));
        assert!(bes_markdown.contains("de las invocaciones de Bazel terminadas dentro"));
        assert!(bes_markdown.contains("de todas las invocaciones de Bazel terminadas."));
    }

    #[test]
    fn blank_status_is_not_completed_work() {
        assert!(!completed(""));
        assert!(!completed(" \t "));
    }

    #[test]
    fn report_request_roundtrip_does_not_serialize_internal_timestamp_policy() {
        let request = ReportRequest {
            start: "2026-11-01T00:00:00Z".to_string(),
            end: "2026-11-15T00:00:00Z".to_string(),
            node_groups: Vec::new(),
            baseline: Some(bes()),
        };
        let encoded = serde_json::to_string(&request).unwrap();
        assert!(!encoded.contains("strict_timestamps"));
        let decoded: ReportRequest = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, request);
    }

    #[test]
    fn cold_start_totals_are_checked_for_overflow() {
        let mut input = bes();
        input.node_groups[0].cold_starts = u64::MAX;
        let mut second = input.node_groups[0].clone();
        second.nodegroup = "other".to_string();
        second.cold_starts = 2;
        input.node_groups.push(second);
        let error = WindowReport::compute(input, "").unwrap_err();
        assert!(error.contains("cold_starts overflows u64"), "{error}");
    }

    #[test]
    fn statuses_timestamps_and_window_edges_have_explicit_accounting() {
        let record = |id: &str, started_at: &str, status: &str, duration_ms: u64| WorkRecord {
            id: id.to_string(),
            started_at: started_at.to_string(),
            duration_ms,
            status: status.to_string(),
            tenant: None,
            command: None,
            job_name: None,
            warm_image: None,
        };
        let mut input = bes();
        input.node_groups.clear();
        input.strict_timestamps = false;
        input.records = vec![
            record("start", "2026-11-01T00:00:00Z", "success", 60_000),
            record("end", "2026-11-15T00:00:00Z", "success", 60_000),
            record("manual", "2026-11-02T00:00:00Z", "manual", 0),
            record("scheduled", "2026-11-02T00:00:00Z", "scheduled", 0),
            record("preparing", "2026-11-02T00:00:00Z", "preparing", 0),
            record("waiting", "2026-11-02T00:00:00Z", "waiting_for_resource", 0),
            record("unknown", "2026-11-02T00:00:00Z", "new_status", 0),
            record("running", "2026-11-02T00:00:00Z", "running", 60_000),
            record("invalid", "not-a-date", "success", 60_000),
            record("missing", "", "success", 60_000),
        ];
        let actual = WindowReport::compute(input.clone(), "").unwrap();
        assert_eq!(actual.work_count, 1);
        assert_eq!(actual.total_minutes, 1.0);
        assert_eq!(actual.p50_duration_seconds, Some(60.0));
        assert_eq!(actual.in_progress_count, 1);
        assert_eq!(actual.skipped_records.outside_window, 1);
        assert_eq!(actual.skipped_records.non_terminal_status, 5);
        assert_eq!(actual.skipped_records.invalid_start_time, 2);
        assert_eq!(actual.skipped_records.total, 8);
        assert_eq!(actual.work_scope, "provided_window");

        input.strict_timestamps = true;
        let error = WindowReport::compute(input.clone(), "").unwrap_err();
        assert!(error.contains("not RFC 3339"), "{error}");
        let mut encoded = serde_json::to_value(input).unwrap();
        encoded["strict_timestamps"] = serde_json::json!(false);
        let error = serde_json::from_value::<WindowInput>(encoded).unwrap_err();
        assert!(error
            .to_string()
            .contains("unknown field `strict_timestamps`"));
    }

    #[test]
    fn non_finite_costs_are_rejected_before_serialization() {
        let mut input = bes();
        input.node_groups[0].node_seconds = f64::MAX;
        input.node_groups[0].hourly_rate = Some(2.0);
        let error = WindowReport::compute(input, "").unwrap_err();
        assert!(error.contains("not finite"), "{error}");
    }

    #[test]
    fn rate_and_invoice_cost_are_also_exclusive_in_the_input_model() {
        let mut input = bes();
        input.node_groups[0].cost_dollars = Some(1.0);
        let error = WindowReport::compute(input, "").unwrap_err();
        assert!(error.contains("mutually exclusive"), "{error}");
    }

    #[test]
    fn unpriced_node_groups_preserve_usage_without_faking_zero_cost() {
        let mut input = bes();
        input.allow_unpriced_node_groups = true;
        input.node_groups[0].hourly_rate = None;
        input.node_groups.push(NodeGroupInput {
            nodegroup: "ci-runners".to_string(),
            node_seconds: 7200.0,
            cold_starts: 3,
            hourly_rate: Some(0.25),
            cost_dollars: None,
            ondemand_hourly_rate: None,
            instance_type: None,
            zone: None,
        });
        let report = Report::new(input, None, "").unwrap();
        let actual = &report.actual;
        assert_eq!(actual.node_hours, Some(3.0));
        assert_eq!(actual.cold_starts, Some(5));
        assert_eq!(actual.cost_dollars, None);
        assert_eq!(actual.cost_per_success_minute, None);
        assert!(actual.node_hours_per_work_hour.is_some());
        assert!(actual.cold_starts_per_month.is_some());
        let priced = actual
            .node_groups
            .iter()
            .find(|group| group.nodegroup == "ci-runners")
            .unwrap();
        assert_eq!(priced.rate_source, "configured");
        assert_eq!(priced.cost_dollars, Some(0.5));
        let unpriced = actual
            .node_groups
            .iter()
            .find(|group| group.nodegroup != "ci-runners")
            .unwrap();
        assert_eq!(unpriced.rate_source, "unpriced");
        assert_eq!(unpriced.hourly_rate, None);
        assert_eq!(unpriced.cost_dollars, None);
        let markdown = report.markdown();
        assert!(markdown.contains("| unpriced | sin datos |"), "{markdown}");
    }

    #[test]
    fn node_hourly_rates_parser_keeps_valid_entries_and_reports_invalid_ones() {
        let (rates, invalid) = parse_node_hourly_rates(
            " ci-runners = 0.2575 , rbe-workers=0.312, bad, =1.0, neg=-0.5, nan=NaN, inf=inf ",
        );
        assert_eq!(rates.get("ci-runners"), Some(&0.2575));
        assert_eq!(rates.get("rbe-workers"), Some(&0.312));
        assert_eq!(rates.len(), 2);
        assert_eq!(
            invalid,
            vec!["bad", "=1.0", "neg=-0.5", "nan=NaN", "inf=inf"]
        );

        let mut groups = vec![
            NodeGroupInput {
                nodegroup: "ci-runners".to_string(),
                node_seconds: 3600.0,
                cold_starts: 0,
                hourly_rate: None,
                cost_dollars: None,
                ondemand_hourly_rate: None,
                instance_type: None,
                zone: None,
            },
            NodeGroupInput {
                nodegroup: "rbe-workers".to_string(),
                node_seconds: 3600.0,
                cold_starts: 0,
                hourly_rate: None,
                cost_dollars: Some(1.0),
                ondemand_hourly_rate: None,
                instance_type: None,
                zone: None,
            },
        ];
        apply_node_hourly_rates(&mut groups, &rates);
        assert_eq!(groups[0].hourly_rate, Some(0.2575));
        assert_eq!(groups[1].hourly_rate, None);
    }

    #[test]
    fn allow_unpriced_node_groups_is_internal_and_rejected_in_json() {
        let mut encoded = serde_json::to_value(bes()).unwrap();
        encoded["allow_unpriced_node_groups"] = serde_json::json!(true);
        let error = serde_json::from_value::<WindowInput>(encoded).unwrap_err();
        assert!(error
            .to_string()
            .contains("unknown field `allow_unpriced_node_groups`"));
    }

    #[test]
    fn savings_compute_action_cache_warm_builds_externals_and_spot_truthfully() {
        let make_record = |id: &str,
                           tenant: Option<&str>,
                           job: &str,
                           command: &str,
                           warm_image: &str,
                           duration_ms: u64| WorkRecord {
            id: id.to_string(),
            started_at: "2026-11-02T00:00:00Z".to_string(),
            duration_ms,
            status: "success".to_string(),
            tenant: tenant.map(str::to_string),
            command: Some(command.to_string()),
            job_name: Some(job.to_string()),
            warm_image: Some(warm_image.to_string()),
        };

        let mut input = bes();
        input.records = vec![
            make_record(
                "c1",
                Some("acme"),
                "quality:build",
                "build",
                "cold",
                120_000,
            ),
            make_record(
                "c2",
                Some("acme"),
                "quality:build",
                "build",
                "cold",
                180_000,
            ),
            make_record(
                "c3",
                Some("acme"),
                "quality:build",
                "build",
                "cold",
                240_000,
            ),
            make_record("w1", Some("acme"), "quality:build", "build", "warm", 60_000),
            make_record("w2", Some("acme"), "quality:build", "build", "warm", 60_000),
            make_record(
                "other-w1",
                Some("beta"),
                "quality:build",
                "build",
                "warm",
                30_000,
            ),
        ];
        input.node_groups = vec![
            NodeGroupInput {
                nodegroup: "mixed-spot".to_string(),
                node_seconds: 7200.0,
                cold_starts: 0,
                hourly_rate: Some(0.25),
                cost_dollars: None,
                ondemand_hourly_rate: None,
                instance_type: None,
                zone: None,
            },
            NodeGroupInput {
                nodegroup: "single-spot".to_string(),
                node_seconds: 3600.0,
                cold_starts: 0,
                hourly_rate: None,
                cost_dollars: None,
                ondemand_hourly_rate: None,
                instance_type: Some("m7g.4xlarge".to_string()),
                zone: None,
            },
        ];
        apply_node_ondemand_hourly_rates(
            &mut input.node_groups,
            &BTreeMap::from([("mixed-spot".to_string(), 0.75)]),
        );
        input.allow_unpriced_node_groups = true;
        input.platform_savings = Some(PlatformSavingsInput {
            action_cache: Some(ActionCacheSavingsInput {
                saved_execution_seconds: Some(3600.0),
                measured_hits: Some(40),
                total_hits: Some(50),
            }),
            externals: Some(ExternalsSavingsInput {
                cache_hits: Some(20),
                coalesced: Some(5),
                misses: Some(4),
                saved_bytes: Some(512_000),
                upstream_bytes: Some(128_000),
            }),
            window_spot_prices: BTreeMap::from([("m7g.4xlarge".to_string(), 0.20)]),
            window_ondemand_prices: BTreeMap::from([("m7g.4xlarge".to_string(), 0.60)]),
        });

        let report = Report::new(input, None, "").unwrap();
        let savings = report.actual.savings.as_ref().expect("savings present");

        let cache = savings.action_cache.as_ref().unwrap();
        assert_eq!(cache.unit, "action_execution_hours");
        assert_eq!(cache.saved_execution_hours, Some(1.0));
        assert_eq!(cache.measured_hits, Some(40));
        assert_eq!(cache.total_hits, Some(50));

        let warm = savings.warm_builds.as_ref().unwrap();
        assert_eq!(warm.unit, "invocation_wall_hours");
        assert_eq!(warm.total_warm_builds, 3);
        assert_eq!(warm.covered_warm_builds, 2);
        assert_eq!(warm.comparable_jobs, 1);
        assert!((warm.saved_wall_hours.unwrap() - (240.0 / 3600.0)).abs() < 1e-9);

        let ext = savings.externals.as_ref().unwrap();
        assert_eq!(ext.served_from_cache, Some(25));
        assert_eq!(ext.saved_bytes, Some(512_000));

        let spot = savings.spot_vs_ondemand.as_ref().unwrap();
        assert!((spot.covered_node_hours - 3.0).abs() < 1e-9);
        assert!((spot.total_node_hours - 3.0).abs() < 1e-9);
        assert!((spot.spot_cost_dollars.unwrap() - 0.70).abs() < 1e-9);
        assert!((spot.ondemand_cost_dollars.unwrap() - 2.10).abs() < 1e-9);
        assert!((spot.savings_dollars.unwrap() - 1.40).abs() < 1e-9);

        let markdown = report.markdown();
        assert!(markdown.contains("### Ahorros verificables"), "{markdown}");
        assert!(markdown.contains("action_execution_hours"), "{markdown}");
        assert!(markdown.contains("invocation_wall_hours"), "{markdown}");
        assert!(markdown.contains("Spot vs On-Demand"), "{markdown}");
    }

    #[test]
    fn savings_return_none_with_reasons_when_baselines_or_rates_are_missing() {
        let mut input = bes();
        input.include_savings = true;
        input.platform_savings = Some(PlatformSavingsInput {
            action_cache: Some(ActionCacheSavingsInput {
                saved_execution_seconds: Some(0.0),
                measured_hits: Some(0),
                total_hits: Some(12),
            }),
            externals: Some(ExternalsSavingsInput::default()),
            window_spot_prices: BTreeMap::new(),
            window_ondemand_prices: BTreeMap::new(),
        });
        let actual = WindowReport::compute(input, "").unwrap();
        let savings = actual.savings.expect("savings present");
        let cache = savings.action_cache.unwrap();
        assert_eq!(cache.saved_execution_hours, None);
        assert_eq!(
            cache.unavailable_reason.as_deref(),
            Some("no_measured_hits_in_window")
        );
        let warm = savings.warm_builds.unwrap();
        assert_eq!(warm.saved_wall_hours, None);
        assert_eq!(
            warm.unavailable_reason.as_deref(),
            Some("no_warm_builds_in_window")
        );
        let ext = savings.externals.unwrap();
        assert_eq!(ext.served_from_cache, None);
        assert_eq!(
            ext.unavailable_reason.as_deref(),
            Some("no_externals_samples")
        );
        let spot = savings.spot_vs_ondemand.unwrap();
        assert_eq!(spot.savings_dollars, None);
        assert_eq!(
            spot.unavailable_reason.as_deref(),
            Some("missing_spot_or_ondemand_rates")
        );
    }
}
