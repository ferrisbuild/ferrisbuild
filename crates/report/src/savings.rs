//! Verifiable savings calculations attached to [`crate::WindowReport`].
//!
//! Every figure is derived directly from measured execution timestamps,
//! retained BES build durations, pull-through cache byte counters, or explicit
//! / in-window spot vs on-demand rates. Missing baselines or incomplete price
//! coverage return `None` with an explicit reason instead of fabricating zero
//! or extrapolating pre-existing history.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

use crate::{
    finite_nonnegative, finite_option, percentile, NodeGroupInput, NodeGroupReport, WorkRecord,
};

/// Minimum number of successful cold invocations required in a
/// `(tenant, job_name, command)` group before comparing against warm builds.
pub const MIN_WARM_COLD_SAMPLES: usize = 3;

/// Raw ActionCache counter increases collected from Prometheus for one window.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ActionCacheSavingsInput {
    pub saved_execution_seconds: Option<f64>,
    pub measured_hits: Option<u64>,
    pub total_hits: Option<u64>,
}

/// Raw pull-through proxy counter increases collected from Prometheus for one window.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ExternalsSavingsInput {
    pub cache_hits: Option<u64>,
    pub coalesced: Option<u64>,
    pub misses: Option<u64>,
    pub saved_bytes: Option<u64>,
    pub upstream_bytes: Option<u64>,
}

/// Platform-wide savings inputs queried from Prometheus for one report window.
///
/// Only populated when the caller has platform visibility (`sees_platform`).
/// `window_spot_prices` and `window_ondemand_prices` hold per-`instance_type`
/// averages whose samples cover the window, never extrapolated before the
/// gauges existed.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PlatformSavingsInput {
    pub action_cache: Option<ActionCacheSavingsInput>,
    pub externals: Option<ExternalsSavingsInput>,
    pub window_spot_prices: BTreeMap<String, f64>,
    pub window_ondemand_prices: BTreeMap<String, f64>,
}

/// Worker execution hours avoided by verified Action Cache hits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ActionCacheSavings {
    pub unit: String,
    pub saved_execution_hours: Option<f64>,
    pub measured_hits: Option<u64>,
    pub total_hits: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
}

/// Invocation wall-clock hours saved by CRIU warm images compared against cold
/// runs of the same `(tenant, job_name, command)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WarmBuildSavings {
    pub unit: String,
    pub saved_wall_hours: Option<f64>,
    pub covered_warm_builds: usize,
    pub total_warm_builds: usize,
    pub comparable_jobs: usize,
    pub min_cold_samples: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
}

/// Downloads and bytes served by the pull-through `Externals` cache without
/// hitting upstream origins.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExternalsSavings {
    pub served_from_cache: Option<u64>,
    pub coalesced: Option<u64>,
    pub misses: Option<u64>,
    pub saved_bytes: Option<u64>,
    pub upstream_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
}

/// Estimated dollars saved by running spot capacity instead of on-demand over
/// the node groups that have both prices verified within the window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SpotSavings {
    pub savings_dollars: Option<f64>,
    pub savings_percent: Option<f64>,
    pub ondemand_cost_dollars: Option<f64>,
    pub spot_cost_dollars: Option<f64>,
    pub covered_node_hours: f64,
    pub total_node_hours: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
}

/// Verifiable savings summary for one [`crate::WindowReport`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SavingsReport {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action_cache: Option<ActionCacheSavings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_builds: Option<WarmBuildSavings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub externals: Option<ExternalsSavings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spot_vs_ondemand: Option<SpotSavings>,
}

pub(crate) fn compute_savings(
    in_window_success: &[&WorkRecord],
    input_groups: &[NodeGroupInput],
    report_groups: &[NodeGroupReport],
    platform: Option<&PlatformSavingsInput>,
    include_savings: bool,
) -> Result<Option<SavingsReport>, String> {
    for group in input_groups {
        if let Some(rate) = group.ondemand_hourly_rate {
            finite_nonnegative(rate, "ondemand_hourly_rate", &group.nodegroup)?;
        }
    }
    let has_warm_records = in_window_success
        .iter()
        .any(|record| record.warm_image.is_some());
    let has_ondemand_rates = input_groups
        .iter()
        .any(|group| group.ondemand_hourly_rate.is_some());
    if !include_savings && platform.is_none() && !has_warm_records && !has_ondemand_rates {
        return Ok(None);
    }

    let action_cache = platform
        .and_then(|data| data.action_cache.as_ref())
        .map(compute_action_cache)
        .transpose()?;
    let warm_builds = Some(compute_warm_builds(in_window_success)?);
    let externals = platform
        .and_then(|data| data.externals.as_ref())
        .map(compute_externals);
    let spot_vs_ondemand = if platform.is_some() || has_ondemand_rates {
        Some(compute_spot_savings(input_groups, report_groups, platform)?)
    } else {
        None
    };

    Ok(Some(SavingsReport {
        action_cache,
        warm_builds,
        externals,
        spot_vs_ondemand,
    }))
}

fn compute_action_cache(input: &ActionCacheSavingsInput) -> Result<ActionCacheSavings, String> {
    let saved_secs = finite_option(input.saved_execution_seconds, "saved_execution_seconds")?;
    if let Some(secs) = saved_secs {
        if secs < 0.0 {
            return Err("saved_execution_seconds must be non-negative".to_string());
        }
    }
    let (saved_execution_hours, unavailable_reason) = match saved_secs {
        None => (None, Some("no_saved_execution_samples".to_string())),
        Some(secs) if input.measured_hits.unwrap_or(0) > 0 => (Some(secs / 3600.0), None),
        Some(_) if input.total_hits.unwrap_or(0) > 0 => {
            (None, Some("no_measured_hits_in_window".to_string()))
        }
        Some(_) => (Some(0.0), None),
    };
    Ok(ActionCacheSavings {
        unit: "action_execution_hours".to_string(),
        saved_execution_hours,
        measured_hits: input.measured_hits,
        total_hits: input.total_hits,
        unavailable_reason,
    })
}

fn compute_warm_builds(in_window_success: &[&WorkRecord]) -> Result<WarmBuildSavings, String> {
    type GroupKey<'a> = (&'a str, &'a str, &'a str);
    let mut groups: BTreeMap<GroupKey<'_>, (Vec<u64>, Vec<u64>)> = BTreeMap::new();
    let mut total_warm_builds = 0_usize;

    for record in in_window_success {
        let Some(image) = record.warm_image.as_deref() else {
            continue;
        };
        let is_warm = image.eq_ignore_ascii_case("warm");
        let is_cold = image.eq_ignore_ascii_case("cold");
        if !is_warm && !is_cold {
            continue;
        }
        if is_warm {
            total_warm_builds += 1;
        }
        let Some(job) = record
            .job_name
            .as_deref()
            .map(str::trim)
            .filter(|job| !job.is_empty())
        else {
            continue;
        };
        let tenant = record.tenant.as_deref().unwrap_or("");
        let command = record.command.as_deref().unwrap_or("");
        let entry = groups.entry((tenant, job, command)).or_default();
        if is_warm {
            entry.0.push(record.duration_ms);
        } else {
            entry.1.push(record.duration_ms);
        }
    }

    let mut saved_seconds = 0.0_f64;
    let mut covered_warm_builds = 0_usize;
    let mut comparable_jobs = 0_usize;
    for (mut warm, mut cold) in groups.into_values() {
        if warm.is_empty() || cold.len() < MIN_WARM_COLD_SAMPLES {
            continue;
        }
        warm.sort_unstable();
        cold.sort_unstable();
        let Some(p50_warm) = percentile(&warm, 0.50) else {
            continue;
        };
        let Some(p50_cold) = percentile(&cold, 0.50) else {
            continue;
        };
        let delta = (p50_cold - p50_warm).max(0.0);
        saved_seconds += delta * warm.len() as f64;
        covered_warm_builds += warm.len();
        comparable_jobs += 1;
    }

    let (saved_wall_hours, unavailable_reason) = if comparable_jobs > 0 {
        (
            finite_option(Some(saved_seconds / 3600.0), "saved_wall_hours")?,
            None,
        )
    } else if total_warm_builds == 0 {
        (None, Some("no_warm_builds_in_window".to_string()))
    } else {
        (None, Some("insufficient_cold_baseline".to_string()))
    };

    Ok(WarmBuildSavings {
        unit: "invocation_wall_hours".to_string(),
        saved_wall_hours,
        covered_warm_builds,
        total_warm_builds,
        comparable_jobs,
        min_cold_samples: MIN_WARM_COLD_SAMPLES,
        unavailable_reason,
    })
}

fn compute_externals(input: &ExternalsSavingsInput) -> ExternalsSavings {
    let served_from_cache = match (input.cache_hits, input.coalesced) {
        (Some(hits), Some(coalesced)) => Some(hits.saturating_add(coalesced)),
        (Some(hits), None) => Some(hits),
        (None, Some(coalesced)) => Some(coalesced),
        (None, None) => None,
    };
    let unavailable_reason = if served_from_cache.is_none() && input.saved_bytes.is_none() {
        Some("no_externals_samples".to_string())
    } else {
        None
    };
    ExternalsSavings {
        served_from_cache,
        coalesced: input.coalesced,
        misses: input.misses,
        saved_bytes: input.saved_bytes,
        upstream_bytes: input.upstream_bytes,
        unavailable_reason,
    }
}

fn compute_spot_savings(
    input_groups: &[NodeGroupInput],
    report_groups: &[NodeGroupReport],
    platform: Option<&PlatformSavingsInput>,
) -> Result<SpotSavings, String> {
    let by_name: BTreeMap<&str, &NodeGroupInput> = input_groups
        .iter()
        .map(|group| (group.nodegroup.trim(), group))
        .collect();
    let total_node_hours: f64 = report_groups.iter().map(|group| group.node_hours).sum();
    let mut covered_node_hours = 0.0_f64;
    let mut spot_cost_total = 0.0_f64;
    let mut ondemand_cost_total = 0.0_f64;

    for report in report_groups {
        if report.node_hours <= 0.0 {
            continue;
        }
        let Some(input) = by_name.get(report.nodegroup.trim()) else {
            continue;
        };
        let ondemand_rate = input.ondemand_hourly_rate.or_else(|| {
            let instance_type = input.instance_type.as_deref()?;
            platform?.window_ondemand_prices.get(instance_type).copied()
        });
        let Some(ondemand_rate) = ondemand_rate else {
            continue;
        };
        let spot_cost = match report.rate_source.as_str() {
            "invoice" | "configured" => report.cost_dollars,
            _ => input
                .instance_type
                .as_deref()
                .and_then(|instance_type| platform?.window_spot_prices.get(instance_type).copied())
                .map(|rate| report.node_hours * rate),
        };
        let Some(spot_cost) = spot_cost else {
            continue;
        };
        let ondemand_cost = report.node_hours * ondemand_rate;
        if !spot_cost.is_finite() || !ondemand_cost.is_finite() {
            return Err(format!(
                "{}: spot vs on-demand cost is not finite",
                report.nodegroup
            ));
        }
        covered_node_hours += report.node_hours;
        spot_cost_total += spot_cost;
        ondemand_cost_total += ondemand_cost;
    }

    if covered_node_hours > 0.0 {
        let savings = ondemand_cost_total - spot_cost_total;
        let savings_percent = if ondemand_cost_total > 0.0 {
            Some((savings / ondemand_cost_total) * 100.0)
        } else {
            None
        };
        Ok(SpotSavings {
            savings_dollars: finite_option(Some(savings), "spot_savings_dollars")?,
            savings_percent: finite_option(savings_percent, "spot_savings_percent")?,
            ondemand_cost_dollars: finite_option(
                Some(ondemand_cost_total),
                "spot_ondemand_cost_dollars",
            )?,
            spot_cost_dollars: finite_option(Some(spot_cost_total), "spot_cost_dollars")?,
            covered_node_hours,
            total_node_hours,
            unavailable_reason: None,
        })
    } else {
        let reason = if total_node_hours <= 0.0 {
            "no_node_usage_in_window"
        } else {
            "missing_spot_or_ondemand_rates"
        };
        Ok(SpotSavings {
            savings_dollars: None,
            savings_percent: None,
            ondemand_cost_dollars: None,
            spot_cost_dollars: None,
            covered_node_hours: 0.0,
            total_node_hours,
            unavailable_reason: Some(reason.to_string()),
        })
    }
}

pub(crate) fn write_savings_markdown(out: &mut String, savings: &SavingsReport) {
    writeln!(out, "### Ahorros verificables").unwrap();
    writeln!(out).unwrap();
    if let Some(cache) = &savings.action_cache {
        match cache.saved_execution_hours {
            Some(hours) => writeln!(
                out,
                "- ActionCache ({}): **{hours:.2} h** (hits medidos: {}, hits totales: {})",
                cache.unit,
                opt_u64(cache.measured_hits),
                opt_u64(cache.total_hits)
            )
            .unwrap(),
            None => writeln!(
                out,
                "- ActionCache ({}): sin datos ({})",
                cache.unit,
                cache.unavailable_reason.as_deref().unwrap_or("sin datos")
            )
            .unwrap(),
        }
    }
    if let Some(warm) = &savings.warm_builds {
        match warm.saved_wall_hours {
            Some(hours) => writeln!(
                out,
                "- CRIU / warm builds ({}): **{hours:.2} h** ({}/{} builds warm cubiertos en {} jobs comparables, mínimo {} cold)",
                warm.unit,
                warm.covered_warm_builds,
                warm.total_warm_builds,
                warm.comparable_jobs,
                warm.min_cold_samples
            )
            .unwrap(),
            None => writeln!(
                out,
                "- CRIU / warm builds ({}): sin datos ({}; {} builds warm en ventana)",
                warm.unit,
                warm.unavailable_reason.as_deref().unwrap_or("sin datos"),
                warm.total_warm_builds
            )
            .unwrap(),
        }
    }
    if let Some(ext) = &savings.externals {
        match (ext.served_from_cache, ext.saved_bytes) {
            (Some(served), Some(bytes)) => writeln!(
                out,
                "- Externals: **{served}** descargas servidas desde caché (coalesced: {}, misses: {}), **{bytes}** bytes evitados a upstream (upstream: {})",
                opt_u64(ext.coalesced),
                opt_u64(ext.misses),
                opt_u64(ext.upstream_bytes)
            )
            .unwrap(),
            (Some(served), None) => writeln!(
                out,
                "- Externals: **{served}** descargas servidas desde caché (bytes servidos sin datos en ventana)"
            )
            .unwrap(),
            _ => writeln!(
                out,
                "- Externals: sin datos ({})",
                ext.unavailable_reason.as_deref().unwrap_or("sin datos")
            )
            .unwrap(),
        }
    }
    if let Some(spot) = &savings.spot_vs_ondemand {
        match spot.savings_dollars {
            Some(dollars) => writeln!(
                out,
                "- Spot vs On-Demand: **${dollars:.2}** ({}, cobertura {:.2}/{:.2} h de nodo)",
                spot.savings_percent
                    .map_or_else(|| "sin %".to_string(), |pct| format!("{pct:.1}%")),
                spot.covered_node_hours,
                spot.total_node_hours
            )
            .unwrap(),
            None => writeln!(
                out,
                "- Spot vs On-Demand: sin datos ({})",
                spot.unavailable_reason.as_deref().unwrap_or("sin datos")
            )
            .unwrap(),
        }
    }
    writeln!(out).unwrap();
}

fn opt_u64(value: Option<u64>) -> String {
    value.map_or_else(|| "sin datos".to_string(), |v| v.to_string())
}
