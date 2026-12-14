//! Deterministic simulation of one node scaling to zero after the last job.
//! The input is the same neutral window used by the invoice report, whether
//! its records are Bazel invocations or jobs exported by a forge.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{
    completed, finite_option, in_progress, SkippedRecords, WindowInput, WorkUnit, MONTH_SECONDS,
};

pub const SCALE_TO_ZERO_SCHEMA_VERSION: u32 = 1;
pub const DELAYS_MINUTES: [u32; 6] = [15, 30, 45, 60, 120, 180];
pub const DEFAULT_COLD_START_SECONDS: u64 = 390;
pub const MIN_EXTRAPOLATION_SECONDS: u64 = 7 * 24 * 60 * 60;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScaleToZeroRow {
    pub delay_minutes: u32,
    pub cold_starts: u64,
    pub cold_starts_per_month: f64,
    pub cold_wait_minutes_per_month: f64,
    pub node_hours: f64,
    pub node_hours_per_month: f64,
    pub hours_per_avoided_cold_start: Option<f64>,
    pub estimated_savings_dollars_per_month: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlwaysOn {
    pub node_hours: f64,
    pub node_hours_per_month: f64,
    pub cost_dollars_per_month: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScaleToZeroReport {
    pub schema_version: u32,
    pub unit: WorkUnit,
    pub source: String,
    pub start: String,
    pub end: String,
    pub coverage: String,
    pub coverage_start: String,
    pub coverage_end: String,
    pub window_seconds: f64,
    pub cold_start_seconds: u64,
    pub warnings: Vec<String>,
    pub in_progress_count: usize,
    pub skipped_records: SkippedRecords,
    pub work_count: usize,
    pub node_hourly_rate: f64,
    pub rows: Vec<ScaleToZeroRow>,
    pub always_on: AlwaysOn,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Interval {
    start_ms: i64,
    end_ms: i64,
    in_progress: bool,
}

#[derive(Debug, Default)]
struct Intervals {
    items: Vec<Interval>,
    in_progress_count: usize,
    skipped_records: SkippedRecords,
}

#[derive(Debug, Clone, Copy)]
struct Outcome {
    cold_starts: u64,
    billed_ms: i64,
    node_hours: f64,
}

impl ScaleToZeroReport {
    pub fn new(input: WindowInput, node_hourly_rate: f64) -> Result<Self, String> {
        Self::with_cold_start(input, node_hourly_rate, DEFAULT_COLD_START_SECONDS)
    }

    pub fn with_cold_start(
        input: WindowInput,
        node_hourly_rate: f64,
        cold_start_seconds: u64,
    ) -> Result<Self, String> {
        Self::with_cold_start_at(input, node_hourly_rate, cold_start_seconds, Utc::now())
    }

    pub fn with_cold_start_at(
        input: WindowInput,
        node_hourly_rate: f64,
        cold_start_seconds: u64,
        now: DateTime<Utc>,
    ) -> Result<Self, String> {
        if !node_hourly_rate.is_finite() || node_hourly_rate <= 0.0 {
            return Err("node_hourly_rate must be finite and greater than zero".to_string());
        }
        if cold_start_seconds == 0 {
            return Err("cold_start_seconds must be greater than zero".to_string());
        }
        let requested_start = timestamp(&input.start, "start")?;
        let requested_end = timestamp(&input.end, "end")?;
        let start = timestamp(
            input.coverage_start.as_deref().unwrap_or(&input.start),
            "coverage_start",
        )?;
        let end = timestamp(
            input.coverage_end.as_deref().unwrap_or(&input.end),
            "coverage_end",
        )?;
        if start < requested_start || end > requested_end || start >= end {
            return Err("coverage must be non-empty and inside the requested window".to_string());
        }
        if end > now {
            return Err("coverage_end must not be in the future".to_string());
        }
        let start_ms = start.timestamp_millis();
        let end_ms = end.timestamp_millis();
        let window_seconds = (end_ms - start_ms) as f64 / 1000.0;
        let coverage = if input.coverage_start.is_some() || input.coverage_end.is_some() {
            "bes_retention"
        } else {
            "declared_window"
        };
        let mut warnings = Vec::new();
        if start != requested_start || end != requested_end {
            warnings.push("the requested window was clipped to the covered interval".to_string());
        }
        if window_seconds < MIN_EXTRAPOLATION_SECONDS as f64 {
            warnings.push(
                "monthly extrapolation is unreliable for windows shorter than 7 days".to_string(),
            );
        }
        warnings.push(format!(
            "each cold start adds {cold_start_seconds}s of node time and job wait"
        ));
        let intervals = intervals(&input, start_ms, end_ms, now.timestamp_millis())?;
        if intervals.items.is_empty() {
            return Err(
                "no usable work records in the covered window; savings cannot be computed"
                    .to_string(),
            );
        }
        let monthly_factor = MONTH_SECONDS / window_seconds;
        let always_hours = window_seconds / 3600.0;
        let always_on = AlwaysOn {
            node_hours: always_hours,
            node_hours_per_month: finite_option(
                Some(always_hours * monthly_factor),
                "always_on node_hours_per_month",
            )?
            .expect("always-on hours are present"),
            cost_dollars_per_month: finite_option(
                Some(always_hours * monthly_factor * node_hourly_rate),
                "always_on cost_dollars_per_month",
            )?
            .expect("always-on cost is present"),
        };
        let mut rows = Vec::new();
        let mut previous = simulate(&intervals.items, start_ms, end_ms, 0, cold_start_seconds);
        for delay_minutes in DELAYS_MINUTES {
            let outcome = simulate(
                &intervals.items,
                start_ms,
                end_ms,
                i64::from(delay_minutes) * 60_000,
                cold_start_seconds,
            );
            let avoided = previous
                .cold_starts
                .checked_sub(outcome.cold_starts)
                .expect("cold starts must not increase with delay");
            debug_assert!(previous.billed_ms <= outcome.billed_ms);
            let hours_per_avoided_cold_start =
                (avoided > 0).then(|| (outcome.node_hours - previous.node_hours) / avoided as f64);
            rows.push(ScaleToZeroRow {
                delay_minutes,
                cold_starts: outcome.cold_starts,
                cold_starts_per_month: finite_option(
                    Some(outcome.cold_starts as f64 * monthly_factor),
                    "cold_starts_per_month",
                )?
                .expect("monthly cold starts are present"),
                cold_wait_minutes_per_month: finite_option(
                    Some(
                        outcome.cold_starts as f64 * monthly_factor * cold_start_seconds as f64
                            / 60.0,
                    ),
                    "cold_wait_minutes_per_month",
                )?
                .expect("monthly cold-start wait is present"),
                node_hours: outcome.node_hours,
                node_hours_per_month: finite_option(
                    Some(outcome.node_hours * monthly_factor),
                    "node_hours_per_month",
                )?
                .expect("monthly node hours are present"),
                hours_per_avoided_cold_start: finite_option(
                    hours_per_avoided_cold_start,
                    "hours_per_avoided_cold_start",
                )?,
                estimated_savings_dollars_per_month: finite_option(
                    Some((always_hours - outcome.node_hours) * monthly_factor * node_hourly_rate),
                    "estimated_savings_dollars_per_month",
                )?
                .expect("monthly savings are present"),
            });
            previous = outcome;
        }
        Ok(Self {
            schema_version: SCALE_TO_ZERO_SCHEMA_VERSION,
            unit: input.unit,
            source: input.source,
            start: requested_start.to_rfc3339(),
            end: requested_end.to_rfc3339(),
            coverage: coverage.to_string(),
            coverage_start: start.to_rfc3339(),
            coverage_end: end.to_rfc3339(),
            window_seconds,
            cold_start_seconds,
            warnings,
            in_progress_count: intervals.in_progress_count,
            skipped_records: intervals.skipped_records,
            work_count: intervals.items.len(),
            node_hourly_rate,
            rows,
            always_on,
        })
    }

    pub fn markdown(&self) -> String {
        let mut out = String::new();
        writeln!(out, "# Simulador de escalado a cero (`MIN_NODES=0`)").unwrap();
        writeln!(out).unwrap();
        writeln!(
            out,
            "Unidad: **{}**. Fuente: `{}`.",
            self.unit.noun(),
            self.source
        )
        .unwrap();
        writeln!(
            out,
            "Ventana: `{}` a `{}`; {} trabajos incluidos. Tarifa: **{:.6} $/h de nodo**.",
            self.start, self.end, self.work_count, self.node_hourly_rate
        )
        .unwrap();
        writeln!(
            out,
            "Cobertura: **{}**, de `{}` a `{}`.",
            self.coverage, self.coverage_start, self.coverage_end
        )
        .unwrap();
        writeln!(
            out,
            "En curso: {}. Omitidos de la simulación: {} (fuera de ventana: {}, fecha inválida: {}, estado no terminal o desconocido: {}).",
            self.in_progress_count,
            self.skipped_records.total,
            self.skipped_records.outside_window,
            self.skipped_records.invalid_start_time,
            self.skipped_records.non_terminal_status
        )
        .unwrap();
        for warning in &self.warnings {
            writeln!(out, "- **Aviso:** {warning}").unwrap();
        }
        writeln!(out).unwrap();
        writeln!(out, "| Espera | Arranques | Arranques/mes | Espera min/mes | Nodo h (ventana) | Nodo h/mes | h extra por arranque evitado | Ahorro estimado $/mes |").unwrap();
        writeln!(
            out,
            "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
        )
        .unwrap();
        for row in &self.rows {
            let marginal = row
                .hours_per_avoided_cold_start
                .map_or_else(|| "sin datos".to_string(), |value| format!("{value:.3}"));
            writeln!(
                out,
                "| {} min | {} | {:.3} | {:.1} | {:.3} | {:.3} | {} | {:.2} |",
                row.delay_minutes,
                row.cold_starts,
                row.cold_starts_per_month,
                row.cold_wait_minutes_per_month,
                row.node_hours,
                row.node_hours_per_month,
                marginal,
                row.estimated_savings_dollars_per_month
            )
            .unwrap();
        }
        writeln!(
            out,
            "| siempre (`MIN_NODES=1`) | 0 | 0.000 | 0.0 | {:.3} | {:.3} | sin datos | 0.00 |",
            self.always_on.node_hours, self.always_on.node_hours_per_month
        )
        .unwrap();
        writeln!(out).unwrap();
        writeln!(
            out,
            "Coste siempre encendido: **{:.2} $/mes**.",
            self.always_on.cost_dollars_per_month
        )
        .unwrap();
        writeln!(out).unwrap();
        writeln!(out, "## Modelo y fórmulas").unwrap();
        writeln!(out).unwrap();
        writeln!(out, "- Un solo nodo está encendido desde el inicio del primer trabajo hasta `max(fin de trabajos solapados) + espera`; los trabajos solapados no añaden nodos ni arranques.").unwrap();
        writeln!(out, "- La cobertura se limita a datos reales. Un trabajo activo al inicio mantiene el nodo encendido sin arranque nuevo; los trabajos en curso y los de duración cero sí se simulan: uno en curso ocupa el nodo hasta ahora (o hasta el fin de la ventana), y uno en curso sin duración que empezó antes de la ventana queda fuera porque no se sabe cuánto lleva. Evitar arranques puede bajar las horas de nodo cuando la espera añadida es menor que el arranque ahorrado; entonces «horas por arranque evitado» sale negativo. Los ids duplicados se fusionan conservando el último fin.").unwrap();
        writeln!(out, "- Cada arranque añade {} s de nodo por frío y la misma espera al job; `espera min/mes` extrapola esa espera a 30 días.", self.cold_start_seconds).unwrap();
        writeln!(out, "- Arranques/mes y nodo h/mes extrapolan 30 días: valor de la ventana × `2592000 / window_seconds`.").unwrap();
        writeln!(out, "- Horas extra por arranque evitado: `(horas de esta espera - horas de la espera anterior) / arranques evitados`. La primera fila se compara con 0 min; es un coste marginal, no horas ahorradas ni una media.").unwrap();
        writeln!(out, "- Ahorro estimado: `(horas siempre encendido - horas simuladas con arranques incluidos) × factor mensual × tarifa`; puede ser negativo. No incluye licencia, discos, red ni el valor del tiempo de espera del job.").unwrap();
        out
    }
}

fn timestamp(value: &str, field: &str) -> Result<DateTime<Utc>, String> {
    DateTime::parse_from_rfc3339(value)
        .map(|parsed| parsed.with_timezone(&Utc))
        .map_err(|error| format!("{field} is not RFC 3339: {error}"))
}

pub fn bes_coverage(
    start: &str,
    end: &str,
    oldest_retained: &str,
    now: DateTime<Utc>,
) -> Result<(String, String), String> {
    let requested_start = timestamp(start, "start")?;
    let requested_end = timestamp(end, "end")?;
    let oldest = timestamp(oldest_retained, "oldest_retained")?;
    let coverage_start = requested_start.max(oldest);
    let coverage_end = requested_end.min(now);
    if coverage_start >= coverage_end {
        return Err("no BES coverage in the requested window".to_string());
    }
    Ok((coverage_start.to_rfc3339(), coverage_end.to_rfc3339()))
}

fn intervals(
    input: &WindowInput,
    window_start_ms: i64,
    window_end_ms: i64,
    now_ms: i64,
) -> Result<Intervals, String> {
    let mut result = Intervals::default();
    let mut unique = BTreeMap::new();
    for record in &input.records {
        let started = match timestamp(
            &record.started_at,
            &format!("record {} started_at", record.id),
        ) {
            Ok(started) => started,
            Err(error) if input.strict_timestamps => return Err(error),
            Err(_) => {
                result.skipped_records.invalid_start_time += 1;
                continue;
            }
        };
        let start_ms = started.timestamp_millis();
        let in_progress = in_progress(&record.status);
        let duration_ms = i64::try_from(record.duration_ms)
            .map_err(|_| format!("record {} duration is too large", record.id))?;
        let reported_end_ms = start_ms
            .checked_add(duration_ms)
            .ok_or_else(|| format!("record {} end overflows the timestamp", record.id))?;
        let end_ms = in_progress_end(
            in_progress,
            record.duration_ms,
            start_ms,
            reported_end_ms,
            now_ms.min(window_end_ms),
        );
        let outside = start_ms >= window_end_ms
            || if record.duration_ms == 0 {
                start_ms < window_start_ms
            } else {
                end_ms <= window_start_ms
            };
        if outside {
            result.skipped_records.outside_window += 1;
            continue;
        }
        if !in_progress && !completed(&record.status) {
            result.skipped_records.non_terminal_status += 1;
            continue;
        }
        unique
            .entry(record.id.clone())
            .and_modify(|interval: &mut Interval| {
                interval.end_ms = interval.end_ms.max(end_ms);
                interval.in_progress |= in_progress;
            })
            .or_insert(Interval {
                start_ms,
                end_ms,
                in_progress,
            });
    }
    result.items = unique.into_values().collect();
    result
        .items
        .sort_by_key(|interval| (interval.start_ms, interval.end_ms));
    result.in_progress_count = result
        .items
        .iter()
        .filter(|interval| interval.in_progress)
        .count();
    result.skipped_records.total = result.skipped_records.outside_window
        + result.skipped_records.invalid_start_time
        + result.skipped_records.non_terminal_status;
    Ok(result)
}

/// When a record stops occupying the node. A finished record ends where it
/// reports. One still in progress has no end yet: it runs until `horizon_ms`
/// (now, or the window's end if that comes first), and a duration it already
/// reports only shortens that. BES reports an in-progress build with a zero
/// duration, so a zero there means "still running", not "took no time"; one
/// that started before the window gives no way to tell how long it ran, and
/// is left outside it by the caller.
fn in_progress_end(
    in_progress: bool,
    duration_ms: u64,
    start_ms: i64,
    reported_end_ms: i64,
    horizon_ms: i64,
) -> i64 {
    if !in_progress {
        return reported_end_ms;
    }
    let end_ms = if duration_ms == 0 {
        horizon_ms
    } else {
        reported_end_ms.min(horizon_ms)
    };
    end_ms.max(start_ms)
}

fn simulate(
    intervals: &[Interval],
    window_start_ms: i64,
    window_end_ms: i64,
    delay_ms: i64,
    cold_start_seconds: u64,
) -> Outcome {
    let mut on_since_ms = None;
    let mut last_activity_end_ms = window_start_ms;
    let mut off_at_ms = window_start_ms;
    let mut cold_starts = 0_u64;
    let mut billed_ms = 0_i64;
    for interval in intervals {
        if interval.start_ms < window_start_ms {
            on_since_ms.get_or_insert(window_start_ms);
            last_activity_end_ms = last_activity_end_ms.max(interval.end_ms.min(window_end_ms));
        } else {
            let job_start_ms = interval.start_ms;
            let job_end_ms = interval.end_ms.min(window_end_ms);
            match on_since_ms {
                None => {
                    cold_starts += 1;
                    on_since_ms = Some(job_start_ms);
                    last_activity_end_ms = job_end_ms;
                }
                Some(started_ms) if job_start_ms > off_at_ms => {
                    billed_ms += (off_at_ms - started_ms).max(0);
                    cold_starts += 1;
                    on_since_ms = Some(job_start_ms);
                    last_activity_end_ms = job_end_ms;
                }
                Some(_) => {
                    last_activity_end_ms = last_activity_end_ms.max(job_end_ms);
                }
            }
        }
        off_at_ms = last_activity_end_ms
            .saturating_add(delay_ms)
            .min(window_end_ms);
    }
    if let Some(started_ms) = on_since_ms {
        billed_ms += (off_at_ms - started_ms).max(0);
    }
    Outcome {
        cold_starts,
        billed_ms,
        node_hours: billed_ms as f64 / 3_600_000.0
            + cold_starts as f64 * cold_start_seconds as f64 / 3600.0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WorkRecord;

    fn fixture() -> WindowInput {
        serde_json::from_str(include_str!("../testdata/scale_window.json")).unwrap()
    }

    fn close(left: f64, right: f64) {
        assert!((left - right).abs() < 1e-9, "{left} != {right}");
    }

    #[test]
    fn the_fixture_produces_reproducible_rows_and_savings() {
        let report = ScaleToZeroReport::new(fixture(), 2.0).unwrap();
        assert_eq!(report.work_count, 3);
        assert_eq!(report.in_progress_count, 1);
        assert_eq!(report.skipped_records.outside_window, 1);
        assert_eq!(report.skipped_records.total, 1);
        assert_eq!(report.rows.len(), 6);
        assert_eq!(report.coverage, "declared_window");
        assert_eq!(report.warnings.len(), 2);
        close(report.always_on.node_hours_per_month, 720.0);
        close(report.always_on.cost_dollars_per_month, 1440.0);
        let fifteen = &report.rows[0];
        assert_eq!(fifteen.cold_starts, 3);
        close(fifteen.node_hours, 94.5 / 60.0);
        close(fifteen.cold_starts_per_month, 90.0);
        close(fifteen.cold_wait_minutes_per_month, 585.0);
        close(fifteen.node_hours_per_month, 47.25);
        close(fifteen.estimated_savings_dollars_per_month, 1345.5);
        assert_eq!(fifteen.hours_per_avoided_cold_start, None);
        let two_hours = &report.rows[4];
        assert_eq!(two_hours.cold_starts, 1);
        close(two_hours.node_hours, 316.5 / 60.0);
        close(two_hours.cold_starts_per_month, 30.0);
        close(two_hours.cold_wait_minutes_per_month, 195.0);
        close(two_hours.node_hours_per_month, 158.25);
        close(two_hours.estimated_savings_dollars_per_month, 1123.5);
        close(two_hours.hours_per_avoided_cold_start.unwrap(), 1.725);
        close(report.rows[1].node_hours, 2.325);
        close(report.rows[1].estimated_savings_dollars_per_month, 1300.5);
        close(report.rows[2].node_hours, 3.075);
        close(report.rows[2].estimated_savings_dollars_per_month, 1255.5);
        assert_eq!(report.rows[3].cold_starts, 2);
        close(report.rows[3].node_hours, 3.55);
        close(report.rows[3].estimated_savings_dollars_per_month, 1227.0);
        close(report.rows[3].hours_per_avoided_cold_start.unwrap(), 0.475);
        close(report.rows[5].node_hours, 6.275);
        close(report.rows[5].estimated_savings_dollars_per_month, 1063.5);
        assert_eq!(report.rows[5].hours_per_avoided_cold_start, None);
    }

    #[test]
    fn overlapping_jobs_share_one_node_and_one_cold_start() {
        let mut input = fixture();
        input.records = vec![
            WorkRecord {
                id: "one".to_string(),
                started_at: "2026-11-01T01:00:00Z".to_string(),
                duration_ms: 600_000,
                status: "success".to_string(),
                tenant: None,
                command: None,
                job_name: None,
                warm_image: None,
            },
            WorkRecord {
                id: "two".to_string(),
                started_at: "2026-11-01T01:05:00Z".to_string(),
                duration_ms: 600_000,
                status: "success".to_string(),
                tenant: None,
                command: None,
                job_name: None,
                warm_image: None,
            },
        ];
        let report = ScaleToZeroReport::new(input, 2.0).unwrap();
        assert_eq!(report.rows[0].cold_starts, 1);
        close(report.rows[0].node_hours, 0.5 + 390.0 / 3600.0);
    }

    #[test]
    fn a_job_active_at_the_window_start_is_not_a_new_cold_start() {
        let mut input = fixture();
        input.start = "2026-11-01T01:00:00Z".to_string();
        input.end = "2026-11-01T02:00:00Z".to_string();
        input.records = vec![WorkRecord {
            id: "continuing".to_string(),
            started_at: "2026-11-01T00:30:00Z".to_string(),
            duration_ms: 3_600_000,
            status: "success".to_string(),
            tenant: None,
            command: None,
            job_name: None,
            warm_image: None,
        }];
        let report = ScaleToZeroReport::new(input, 2.0).unwrap();
        assert_eq!(report.rows[0].cold_starts, 0);
        close(report.rows[0].node_hours, 0.75);
    }

    #[test]
    fn zero_duration_records_at_the_start_edge_are_not_outside() {
        let record = |id: &str, started_at: &str, status: &str| WorkRecord {
            id: id.to_string(),
            started_at: started_at.to_string(),
            duration_ms: 0,
            status: status.to_string(),
            tenant: None,
            command: None,
            job_name: None,
            warm_image: None,
        };
        let mut input = fixture();
        input.strict_timestamps = false;
        input.records = vec![
            record("running", "2026-11-01T00:00:00Z", "in_progress"),
            record("zero", "2026-11-01T00:00:00Z", "success"),
            record("manual", "2026-11-01T00:00:00Z", "manual"),
            record("invalid", "not-a-date", "success"),
            record("before", "2026-10-31T23:59:59Z", "success"),
            record("end", "2026-11-02T00:00:00Z", "success"),
        ];
        let report = ScaleToZeroReport::new(input, 2.0).unwrap();
        assert_eq!(report.work_count, 2);
        assert_eq!(report.in_progress_count, 1);
        assert_eq!(report.skipped_records.non_terminal_status, 1);
        assert_eq!(report.skipped_records.invalid_start_time, 1);
        assert_eq!(report.skipped_records.outside_window, 2);
        assert_eq!(report.skipped_records.total, 4);
    }

    #[test]
    fn an_empty_window_is_an_error_not_invented_savings() {
        let mut input = fixture();
        input.records.clear();
        let error = ScaleToZeroReport::new(input, 2.0).unwrap_err();
        assert!(error.contains("no usable work records"), "{error}");
    }

    #[test]
    fn nested_duplicate_and_unsorted_records_give_exact_rows() {
        let record = |id: &str, started_at: &str, duration_ms: u64| WorkRecord {
            id: id.to_string(),
            started_at: started_at.to_string(),
            duration_ms,
            status: "success".to_string(),
            tenant: None,
            command: None,
            job_name: None,
            warm_image: None,
        };
        let mut input = fixture();
        input.records = vec![
            record("a", "2026-11-01T04:00:00Z", 600_000),
            record("d", "2026-11-01T01:00:00Z", 3_600_000),
            record("c", "2026-11-01T01:10:00Z", 600_000),
            record("d", "2026-11-01T01:00:00Z", 1_200_000),
            record("b", "2026-11-01T02:00:00Z", 600_000),
        ];
        let report = ScaleToZeroReport::new(input, 2.0).unwrap();
        assert_eq!(report.work_count, 4);
        assert_eq!(report.rows[0].cold_starts, 2);
        close(report.rows[0].node_hours, (85.0 + 25.0 + 13.0) / 60.0);
        for (index, delay) in [15, 30, 45, 60, 120, 180].into_iter().enumerate() {
            let row = &report.rows[index];
            assert_eq!(row.delay_minutes, delay);
            if index > 0 {
                assert!(row.cold_starts <= report.rows[index - 1].cold_starts);
            }
        }
        assert_eq!(report.rows[5].cold_starts, 1);
        close(report.rows[5].node_hours, (190.0 + 180.0 + 6.5) / 60.0);
    }

    #[test]
    fn avoiding_cold_starts_across_short_gaps_lowers_node_hours() {
        let mut input = fixture();
        input.records = (0..12)
            .map(|index| WorkRecord {
                id: format!("job-{index:02}"),
                started_at: format!("2026-11-01T0{}:{:02}:00Z", 1 + index / 10, index % 10 * 6),
                duration_ms: 60_000,
                status: "success".to_string(),
                tenant: None,
                command: None,
                job_name: None,
                warm_image: None,
            })
            .collect();
        let report = ScaleToZeroReport::new(input, 2.0).unwrap();
        let waiting = &report.rows[0];
        assert_eq!(waiting.cold_starts, 1);
        close(waiting.node_hours, (12.0 + 11.0 * 5.0 + 15.0 + 6.5) / 60.0);
        let without_waiting = (12.0 + 12.0 * 6.5) / 60.0;
        assert!(waiting.node_hours < without_waiting);
        close(
            waiting.hours_per_avoided_cold_start.unwrap(),
            (waiting.node_hours - without_waiting) / 11.0,
        );
    }

    #[test]
    fn work_in_progress_runs_to_the_horizon_only_when_it_started_in_the_window() {
        let record = |id: &str, started_at: &str, duration_ms: u64| WorkRecord {
            id: id.to_string(),
            started_at: started_at.to_string(),
            duration_ms,
            status: "in_progress".to_string(),
            tenant: None,
            command: None,
            job_name: None,
            warm_image: None,
        };
        let mut input = fixture();
        input.records = vec![
            record("running", "2026-11-01T23:00:00Z", 0),
            record("stale", "2026-10-31T23:00:00Z", 0),
            record("ended-before", "2026-10-31T22:00:00Z", 1_800_000),
        ];
        let report = ScaleToZeroReport::new(input, 2.0).unwrap();
        assert_eq!(report.work_count, 1);
        assert_eq!(report.in_progress_count, 1);
        assert_eq!(report.skipped_records.outside_window, 2);
        assert_eq!(report.rows[0].cold_starts, 1);
        close(report.rows[0].node_hours, (60.0 + 6.5) / 60.0);
        assert_eq!(in_progress_end(true, 0, 10, 10, 50), 50);
        assert_eq!(in_progress_end(true, 20, 10, 30, 50), 30);
        assert_eq!(in_progress_end(true, 90, 10, 100, 50), 50);
        assert_eq!(in_progress_end(true, 0, 60, 60, 50), 60);
        assert_eq!(in_progress_end(false, 0, 10, 10, 50), 10);
    }

    #[test]
    fn a_job_starting_exactly_at_shutdown_does_not_cold_start_and_ends_clip() {
        let record = |id: &str, started_at: &str, duration_ms: u64| WorkRecord {
            id: id.to_string(),
            started_at: started_at.to_string(),
            duration_ms,
            status: "success".to_string(),
            tenant: None,
            command: None,
            job_name: None,
            warm_image: None,
        };
        let mut input = fixture();
        input.records = vec![
            record("a", "2026-11-01T01:00:00Z", 600_000),
            record("b", "2026-11-01T01:25:00Z", 600_000),
            record("c", "2026-11-01T23:50:00Z", 1_200_000),
        ];
        let report = ScaleToZeroReport::new(input, 2.0).unwrap();
        assert_eq!(report.rows[0].cold_starts, 2);
        close(report.rows[0].node_hours, (50.0 + 10.0 + 13.0) / 60.0);
    }

    #[test]
    fn coverage_is_explicit_and_future_coverage_is_rejected() {
        let mut input = fixture();
        input.start = "2026-10-01T00:00:00Z".to_string();
        input.coverage_start = Some("2026-11-01T00:00:00Z".to_string());
        input.coverage_end = Some("2026-11-02T00:00:00Z".to_string());
        let now = DateTime::parse_from_rfc3339("2026-12-07T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let report = ScaleToZeroReport::with_cold_start_at(input.clone(), 2.0, 390, now).unwrap();
        assert_eq!(report.coverage, "bes_retention");
        assert_eq!(report.coverage_start, "2026-11-01T00:00:00+00:00");
        assert_eq!(report.warnings.len(), 3);
        input.end = "2026-12-31T00:00:00Z".to_string();
        input.coverage_end = Some("2026-12-31T00:00:00Z".to_string());
        let error = ScaleToZeroReport::with_cold_start_at(input, 2.0, 390, now).unwrap_err();
        assert!(error.contains("future"), "{error}");
    }

    #[test]
    fn zero_rate_is_an_error_not_a_zero_savings_table() {
        let error = ScaleToZeroReport::new(fixture(), 0.0).unwrap_err();
        assert!(error.contains("greater than zero"), "{error}");
    }

    #[test]
    fn json_and_markdown_keep_the_simulation_auditable() {
        let report = ScaleToZeroReport::new(fixture(), 2.0).unwrap();
        let encoded = serde_json::to_string_pretty(&report).unwrap();
        let decoded: ScaleToZeroReport = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded.schema_version, report.schema_version);
        assert_eq!(decoded.rows.len(), report.rows.len());
        close(
            decoded.rows[4].node_hours_per_month,
            report.rows[4].node_hours_per_month,
        );
        let markdown = report.markdown();
        for needle in [
            "15 min",
            "180 min",
            "MIN_NODES=1",
            "coste marginal",
            "No incluye licencia",
        ] {
            assert!(markdown.contains(needle), "missing {needle}");
        }
    }
}
