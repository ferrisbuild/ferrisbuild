//! BEP overlays for build progress, bounded by snapshot structure and journal sequence.

use std::collections::{BTreeMap, BTreeSet};

use chrono::DateTime;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::models::{BuildStatus, BuildSummary};
use rbe_graph::{GraphError, GraphIndex, GraphSubgraph, TraversalLimits};
use rbe_metrics::Metrics;

/// Execution state of one graph node, derived only from direct evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuildNodeStatus {
    Done,
    Failed,
    Cached,
    Pending,
    Unreported,
    NonTarget,
    OutsideScope,
    Unmapped,
}

impl BuildNodeStatus {
    pub(crate) fn rank(self) -> u8 {
        match self {
            Self::Failed => 5,
            Self::Pending => 4,
            Self::Done => 3,
            Self::Cached => 2,
            Self::Unreported => 1,
            Self::NonTarget | Self::OutsideScope | Self::Unmapped => 0,
        }
    }
}

/// Availability of the snapshot structure beneath the BEP evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuildGraphState {
    Ready,
    Stale,
    Unavailable,
    OutsideScope,
}

/// One failed test configuration, aspect or attempt, suitable for a tooltip.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedAttempt {
    pub configuration_id: String,
    pub aspect: String,
    pub run: Option<i32>,
    pub shard: Option<i32>,
    pub attempt: Option<i32>,
    pub status: String,
}

/// Public, redacted view of one target in the live build graph.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildGraphNode {
    pub label: String,
    pub node_type: String,
    pub kind: Option<String>,
    pub status: BuildNodeStatus,
    pub mnemonic: Option<String>,
    pub cached: Option<bool>,
    pub duration_ms: u64,
    pub test_status: Option<String>,
    pub failed_attempts: Vec<FailedAttempt>,
}

/// Directed dependency between two labels already visible in the response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildGraphEdge {
    pub from: String,
    pub to: String,
}

/// Direction of a one-hop expansion.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GraphDirection {
    #[default]
    Children,
    Parents,
}

/// Pagination and filtering for one graph response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildGraphQuery {
    pub focus: Option<String>,
    pub direction: GraphDirection,
    pub status: Option<BuildNodeStatus>,
    pub offset: usize,
    pub limit: usize,
}

impl Default for BuildGraphQuery {
    fn default() -> Self {
        Self {
            focus: None,
            direction: GraphDirection::Children,
            status: None,
            offset: 0,
            limit: 50,
        }
    }
}

/// A one-hop, page-bounded build graph response with journal metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildGraph {
    pub state: BuildGraphState,
    pub build_status: BuildStatus,
    pub next_seq: i64,
    pub summary_seq: i64,
    pub total: usize,
    pub offset: usize,
    pub limit: usize,
    pub focus: Option<BuildGraphNode>,
    pub nodes: Vec<BuildGraphNode>,
    pub edges: Vec<BuildGraphEdge>,
    pub degraded: Option<String>,
}

/// Minimal live update for one target; no command, blob or raw action payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphDelta {
    pub label: String,
    pub status: BuildNodeStatus,
    pub mnemonic: Option<String>,
    pub cached: Option<bool>,
    pub duration_ms: u64,
    pub test_status: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct OutcomeKey {
    label: String,
    configuration_id: String,
    aspect: String,
}

#[derive(Debug, Clone)]
struct Outcome {
    status: BuildNodeStatus,
    mnemonic: Option<String>,
    cached: Option<bool>,
    duration_ms: u64,
    test_status: Option<String>,
    run: Option<i32>,
    shard: Option<i32>,
    attempt: Option<i32>,
}

#[derive(Default)]
struct EventAnalysis {
    next_seq: i64,
    summary_seq: i64,
    patterns: Vec<String>,
    children: Vec<String>,
    legacy_scope: bool,
    scope_closed: bool,
    outcomes: BTreeMap<OutcomeKey, Vec<Outcome>>,
    test_results: BTreeMap<OutcomeKey, Vec<Outcome>>,
    test_summaries: BTreeMap<OutcomeKey, Outcome>,
}

fn text<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

fn boolean(value: &Value, key: &str) -> Option<bool> {
    value.get(key).and_then(Value::as_bool)
}

fn duration_between(start: Option<&str>, end: Option<&str>) -> u64 {
    let Some(start) = start.and_then(|value| DateTime::parse_from_rfc3339(value).ok()) else {
        return 0;
    };
    let Some(end) = end.and_then(|value| DateTime::parse_from_rfc3339(value).ok()) else {
        return 0;
    };
    (end - start).num_milliseconds().max(0) as u64
}

fn label_from_id(id: &str) -> Option<String> {
    for prefix in [
        "TargetCompleted:",
        "AspectCompleted:",
        "TestResult:",
        "TestSummary:",
        "TargetConfigured:",
        "ActionCompleted:",
    ] {
        if let Some(rest) = id.strip_prefix(prefix) {
            let label = if prefix == "AspectCompleted:" {
                rest.rsplit_once(':').map_or(rest, |(label, _)| label)
            } else {
                rest
            };
            return (!label.is_empty()).then(|| label.to_string());
        }
    }
    None
}

fn outcome_key(event: &Value, label: &str) -> OutcomeKey {
    OutcomeKey {
        label: label.to_string(),
        configuration_id: text(event, "configuration_id")
            .unwrap_or("legacy")
            .to_string(),
        aspect: text(event, "aspect").unwrap_or("legacy").to_string(),
    }
}

fn integer(event: &Value, key: &str) -> Option<i32> {
    event
        .get(key)
        .and_then(Value::as_i64)
        .map(|value| value as i32)
}

fn outcome(event: &Value, kind: &str) -> Outcome {
    let mnemonic = event
        .get("payload")
        .unwrap_or(event)
        .get(kind)
        .and_then(|payload| text(payload, "type"));
    Outcome {
        status: BuildNodeStatus::Unreported,
        mnemonic: mnemonic.map(str::to_string),
        cached: None,
        duration_ms: 0,
        test_status: None,
        run: integer(event, "run"),
        shard: integer(event, "shard"),
        attempt: integer(event, "attempt"),
    }
}

fn test_outcome(status: i64) -> (BuildNodeStatus, &'static str) {
    match status {
        1 => (BuildNodeStatus::Done, "PASSED"),
        2 => (BuildNodeStatus::Failed, "FLAKY"),
        3 => (BuildNodeStatus::Failed, "TIMEOUT"),
        4 => (BuildNodeStatus::Failed, "FAILED"),
        5 => (BuildNodeStatus::Failed, "INCOMPLETE"),
        6 => (BuildNodeStatus::Failed, "REMOTE_FAILURE"),
        7 => (BuildNodeStatus::Failed, "FAILED_TO_BUILD"),
        8 => (BuildNodeStatus::Failed, "TOOL_HALTED_BEFORE_TESTING"),
        _ => (BuildNodeStatus::Unreported, "NO_STATUS"),
    }
}

fn changes_summary(kind: &str) -> bool {
    matches!(
        kind,
        "BuildStarted"
            | "BuildMetadata"
            | "StructuredCommandLine"
            | "WorkspaceStatus"
            | "OptionsParsed"
            | "PatternExpanded"
            | "TargetConfigured"
            | "TargetComplete"
            | "ActionExecuted"
            | "TestResult"
            | "TestSummary"
            | "Progress"
            | "BuildToolLogs"
            | "BuildMetrics"
            | "BuildFinished"
            | "BuildInterrupted"
    )
}

fn absorb_event(analysis: &mut EventAnalysis, event: &Value, ordinal: i64) {
    let sequence = event.get("_seq").and_then(Value::as_i64).unwrap_or(ordinal);
    analysis.next_seq = analysis.next_seq.max(sequence);
    let kind = event.get("kind").and_then(Value::as_str).unwrap_or("");
    if changes_summary(kind) {
        analysis.summary_seq = analysis.summary_seq.max(sequence);
    }
    let id = event.get("id").and_then(Value::as_str).unwrap_or("");
    if kind == "PatternExpanded" {
        analysis.scope_closed = true;
        for prefix in ["Pattern:", "PatternSkipped:"] {
            if let Some(patterns) = id.strip_prefix(prefix) {
                analysis.patterns.extend(
                    patterns
                        .split(',')
                        .filter(|pattern| !pattern.is_empty())
                        .map(str::to_string),
                );
            }
        }
        for child in event
            .get("children")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if child.get("other").is_some() {
                analysis.legacy_scope = true;
            }
            if let Some(label) = child
                .get("target_configured")
                .and_then(|target| text(target, "label"))
            {
                analysis.children.push(label.to_string());
            }
        }
    }
    let payload = event.get("payload").unwrap_or(event);
    match kind {
        "ActionExecuted" => {
            let Some(action) = payload.get("ActionExecuted") else {
                return;
            };
            let label = text(action, "label")
                .map(str::to_string)
                .or_else(|| label_from_id(id));
            let Some(label) = label else { return };
            let success = boolean(action, "success").unwrap_or(false);
            let cached = boolean(action, "cached");
            let mut outcome = outcome(event, "ActionExecuted");
            outcome.status = if !success {
                BuildNodeStatus::Failed
            } else if cached == Some(true) {
                BuildNodeStatus::Cached
            } else {
                BuildNodeStatus::Done
            };
            outcome.cached = cached;
            outcome.duration_ms =
                duration_between(text(action, "start_time"), text(action, "end_time"));
            analysis
                .outcomes
                .entry(outcome_key(event, &label))
                .or_default()
                .push(outcome);
        }
        "TargetComplete" => {
            let Some(completed) = payload.get("Completed") else {
                return;
            };
            let Some(label) = label_from_id(id) else {
                return;
            };
            let success = boolean(completed, "success").unwrap_or(false);
            let mut outcome = outcome(event, "Completed");
            outcome.status = if success {
                BuildNodeStatus::Done
            } else {
                BuildNodeStatus::Failed
            };
            analysis
                .outcomes
                .entry(outcome_key(event, &label))
                .or_default()
                .push(outcome);
        }
        "TestResult" => {
            let Some(result) = payload.get("TestResult") else {
                return;
            };
            let Some(label) = label_from_id(id) else {
                return;
            };
            let raw_status = result.get("status").and_then(Value::as_i64).unwrap_or(0);
            let (status, test_status) = test_outcome(raw_status);
            let cached_remotely = boolean(result, "cached_remotely");
            let cached_locally = boolean(result, "cached_locally");
            let cached = if cached_remotely == Some(true) || cached_locally == Some(true) {
                Some(true)
            } else if cached_remotely == Some(false) || cached_locally == Some(false) {
                Some(false)
            } else {
                None
            };
            let mut outcome = outcome(event, "TestResult");
            outcome.status = if status == BuildNodeStatus::Done && cached == Some(true) {
                BuildNodeStatus::Cached
            } else {
                status
            };
            outcome.cached = cached;
            outcome.duration_ms = result
                .get("duration_ms")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            outcome.test_status = Some(test_status.to_string());
            analysis
                .test_results
                .entry(outcome_key(event, &label))
                .or_default()
                .push(outcome);
        }
        "TestSummary" => {
            let Some(summary) = payload.get("TestSummary") else {
                return;
            };
            let Some(label) = label_from_id(id) else {
                return;
            };
            let (status, test_status) = test_outcome(
                summary
                    .get("overall_status")
                    .and_then(Value::as_i64)
                    .unwrap_or(0),
            );
            let mut outcome = outcome(event, "TestSummary");
            outcome.status = status;
            outcome.test_status = Some(test_status.to_string());
            analysis
                .test_summaries
                .insert(outcome_key(event, &label), outcome);
        }
        _ => {}
    }
}

fn analyze_events(events: &[Value]) -> EventAnalysis {
    let mut analysis = EventAnalysis::default();
    for (index, event) in events.iter().enumerate() {
        absorb_event(&mut analysis, event, index as i64 + 1);
    }
    analysis
}

/// Converts one stored event into the minimal public live delta, if it carries target evidence.
pub fn event_delta(event: &Value, ordinal: i64) -> Vec<GraphDelta> {
    let mut analysis = EventAnalysis::default();
    absorb_event(&mut analysis, event, ordinal);
    analysis
        .outcomes
        .into_iter()
        .chain(analysis.test_results)
        .chain(
            analysis
                .test_summaries
                .into_iter()
                .map(|(key, outcome)| (key, vec![outcome])),
        )
        .flat_map(|(key, outcomes)| {
            let best = outcomes
                .into_iter()
                .max_by_key(|outcome| outcome.status.rank());
            best.map(|outcome| GraphDelta {
                label: canonical_label(&key.label),
                status: outcome.status,
                mnemonic: outcome.mnemonic,
                cached: outcome.cached,
                duration_ms: outcome.duration_ms,
                test_status: outcome.test_status,
            })
        })
        .collect()
}

fn canonical_label(label: &str) -> String {
    let root = label
        .strip_prefix("@@//")
        .or_else(|| label.strip_prefix("@//"))
        .map(|rest| format!("//{rest}"))
        .unwrap_or_else(|| label.to_string());
    if let Some(package) = root
        .strip_prefix("//")
        .filter(|rest| !rest.contains(':') && *rest != "..." && !rest.ends_with("/..."))
    {
        return format!(
            "//{package}:{}",
            package.rsplit('/').next().unwrap_or(package)
        );
    }
    root
}

fn pattern_matches(label: &str, pattern: &str) -> bool {
    let canonical = canonical_label(label);
    if pattern == "//..." {
        return canonical.starts_with("//");
    }
    if let Some(package) = pattern.strip_suffix("/...") {
        let package = package.trim_start_matches('@').trim_start_matches('/');
        return canonical.strip_prefix("//").is_some_and(|rest| {
            rest == package
                || rest.starts_with(&format!("{package}/"))
                || rest.starts_with(&format!("{package}:"))
        });
    }
    canonical == canonical_label(pattern)
}

fn package_of(label: &str) -> &str {
    label
        .strip_prefix("//")
        .and_then(|rest| rest.split(':').next())
        .unwrap_or("")
}

#[derive(Default)]
struct Scope {
    requested: BTreeSet<String>,
    state: Option<BuildGraphState>,
}

fn apply_exclusions(requested: &mut BTreeSet<String>, patterns: &[String]) {
    let negative: Vec<String> = patterns
        .iter()
        .filter_map(|pattern| pattern.strip_prefix('-').map(str::to_string))
        .collect();
    requested.retain(|label| {
        !negative
            .iter()
            .any(|pattern| pattern_matches(label, pattern))
    });
}

fn supported_pattern(pattern: &str) -> bool {
    let pattern = pattern.strip_prefix('-').unwrap_or(pattern);
    if pattern.is_empty() {
        return false;
    }
    let pattern = canonical_label(pattern);
    if pattern == "//..." {
        return true;
    }
    if !pattern.starts_with("//") || pattern.contains('*') || pattern.ends_with(":all") {
        return false;
    }
    if let Some(package) = pattern.strip_suffix("/...") {
        return !package.contains(':');
    }
    !pattern.contains("/...:")
}

fn expand_patterns(index: &GraphIndex, patterns: &[String]) -> BTreeSet<String> {
    let mut requested = BTreeSet::new();
    for pattern in patterns.iter().filter(|pattern| !pattern.starts_with('-')) {
        if pattern != "//..." && !pattern.ends_with("/...") {
            requested.insert(canonical_label(pattern));
        }
        for id in index.node_ids() {
            let view = index.node_view(id);
            if pattern_matches(&view.label, pattern) {
                requested.insert(canonical_label(&view.label));
            }
        }
    }
    let suites: Vec<String> = requested
        .iter()
        .filter(|label| {
            index.lookup_label(label).is_some_and(|id| {
                index
                    .node_view(id)
                    .kind
                    .as_deref()
                    .is_some_and(|kind| kind == "test_suite" || kind.ends_with("_test_suite"))
            })
        })
        .cloned()
        .collect();
    for suite in suites {
        requested.remove(&suite);
        for id in index.node_ids() {
            let view = index.node_view(id);
            if package_of(&view.label) == package_of(&suite)
                && view
                    .kind
                    .as_deref()
                    .is_some_and(|kind| kind.ends_with("_test"))
            {
                requested.insert(view.label);
            }
        }
    }
    apply_exclusions(&mut requested, patterns);
    requested
}

fn scope_for(analysis: &EventAnalysis, index: Option<&GraphIndex>) -> Scope {
    if analysis.legacy_scope {
        return Scope {
            state: Some(BuildGraphState::OutsideScope),
            ..Default::default()
        };
    }
    let mut scope = Scope::default();
    if analysis
        .patterns
        .iter()
        .any(|pattern| !supported_pattern(pattern))
    {
        scope.state = Some(BuildGraphState::OutsideScope);
        return scope;
    }
    if !analysis.children.is_empty() {
        scope.requested = analysis
            .children
            .iter()
            .map(|label| canonical_label(label))
            .collect();
        if let Some(index) = index {
            let children: Vec<String> = scope.requested.iter().cloned().collect();
            scope.requested = expand_patterns(index, &children);
        }
        apply_exclusions(&mut scope.requested, &analysis.patterns);
        return scope;
    }
    if !analysis.patterns.is_empty() {
        let Some(index) = index else {
            scope.state = Some(BuildGraphState::Unavailable);
            return scope;
        };
        scope.requested = expand_patterns(index, &analysis.patterns);
        return scope;
    }
    if analysis.scope_closed {
        return scope;
    }
    scope.requested = analysis
        .outcomes
        .keys()
        .chain(analysis.test_results.keys())
        .chain(analysis.test_summaries.keys())
        .map(|key| canonical_label(&key.label))
        .collect();
    scope
}

fn blank_node(
    label: String,
    index: Option<&GraphIndex>,
    build_status: BuildStatus,
) -> BuildGraphNode {
    let view = index.and_then(|index| index.lookup_label(&label).map(|id| index.node_view(id)));
    let Some(view) = view else {
        return BuildGraphNode {
            label,
            node_type: "unmapped".to_string(),
            kind: None,
            status: BuildNodeStatus::Unmapped,
            mnemonic: None,
            cached: None,
            duration_ms: 0,
            test_status: None,
            failed_attempts: Vec::new(),
        };
    };
    let status = if view.node_type != "rule" {
        BuildNodeStatus::NonTarget
    } else if build_status == BuildStatus::InProgress {
        BuildNodeStatus::Pending
    } else {
        BuildNodeStatus::Unreported
    };
    BuildGraphNode {
        label: view.label,
        node_type: view.node_type,
        kind: view.kind,
        status,
        mnemonic: None,
        cached: None,
        duration_ms: 0,
        test_status: None,
        failed_attempts: Vec::new(),
    }
}

fn merge_outcomes(node: &mut BuildGraphNode, analysis: &EventAnalysis) {
    if node.status == BuildNodeStatus::NonTarget {
        return;
    }
    let keys: BTreeSet<&OutcomeKey> = analysis
        .outcomes
        .keys()
        .chain(analysis.test_results.keys())
        .chain(analysis.test_summaries.keys())
        .filter(|key| canonical_label(&key.label) == node.label)
        .collect();
    let mut candidates = Vec::new();
    for key in keys {
        candidates.extend(
            analysis
                .outcomes
                .get(key)
                .into_iter()
                .flatten()
                .cloned()
                .map(|outcome| (key, outcome)),
        );
        if let Some(summary) = analysis.test_summaries.get(key) {
            candidates.push((key, summary.clone()));
        } else {
            candidates.extend(
                analysis
                    .test_results
                    .get(key)
                    .into_iter()
                    .flatten()
                    .cloned()
                    .map(|outcome| (key, outcome)),
            );
        }
    }
    let Some((_, best)) = candidates
        .iter()
        .max_by_key(|(_, outcome)| outcome.status.rank())
    else {
        return;
    };
    node.status = best.status;
    node.mnemonic = best.mnemonic.clone();
    node.cached = best.cached;
    node.duration_ms = candidates
        .iter()
        .map(|(_, outcome)| outcome.duration_ms)
        .sum();
    node.test_status = best.test_status.clone();
    node.failed_attempts = candidates
        .iter()
        .filter(|(_, outcome)| outcome.status == BuildNodeStatus::Failed)
        .map(|(key, outcome)| FailedAttempt {
            configuration_id: key.configuration_id.clone(),
            aspect: key.aspect.clone(),
            run: outcome.run,
            shard: outcome.shard,
            attempt: outcome.attempt,
            status: outcome
                .test_status
                .clone()
                .or_else(|| outcome.mnemonic.clone())
                .unwrap_or_else(|| "failed".to_string()),
        })
        .collect();
}

fn label_priority(node: &BuildGraphNode) -> (u8, &str) {
    match node.status {
        BuildNodeStatus::Failed => (0, node.label.as_str()),
        BuildNodeStatus::Unmapped => (1, node.label.as_str()),
        _ => (2, node.label.as_str()),
    }
}

/// Builds a one-hop response from stored BEP events and an optional immutable snapshot.
pub fn build_graph_from_events(
    events: &[Value],
    summary: &BuildSummary,
    index: Option<&GraphIndex>,
    query: &BuildGraphQuery,
) -> Result<BuildGraph, GraphError> {
    let analysis = analyze_events(events);
    let build_status = summary.status;
    let scope = scope_for(&analysis, index);
    let state = scope.state.unwrap_or_else(|| {
        if index.is_none() {
            BuildGraphState::Unavailable
        } else {
            let snapshot_commit = index.and_then(|index| index.meta().commit.as_deref());
            let build_commit = summary.metadata.get("COMMIT_SHA").map(String::as_str);
            if snapshot_commit.is_some() && snapshot_commit == build_commit {
                BuildGraphState::Ready
            } else {
                BuildGraphState::Stale
            }
        }
    });
    let subgraph = match index {
        Some(index) if state != BuildGraphState::OutsideScope => {
            let roots: Vec<u32> = scope
                .requested
                .iter()
                .filter_map(|label| index.lookup_label(label))
                .collect();
            index.dependency_closure(&roots, TraversalLimits::default())?
        }
        _ => GraphSubgraph {
            nodes: Vec::new(),
            edges: Vec::new(),
        },
    };
    let mut labels = scope.requested.clone();
    if let Some(index) = index {
        for &id in &subgraph.nodes {
            labels.insert(index.label(id).to_string());
        }
    }
    if matches!(
        state,
        BuildGraphState::Stale | BuildGraphState::Unavailable | BuildGraphState::OutsideScope
    ) {
        labels.extend(analysis.outcomes.keys().map(|key| key.label.clone()));
        labels.extend(analysis.test_results.keys().map(|key| key.label.clone()));
        labels.extend(analysis.test_summaries.keys().map(|key| key.label.clone()));
    }
    let mut nodes: BTreeMap<String, BuildGraphNode> = labels
        .into_iter()
        .map(|label| {
            let node = blank_node(canonical_label(&label), index, build_status);
            (node.label.clone(), node)
        })
        .collect();
    let outcome_labels: BTreeSet<String> = analysis
        .outcomes
        .keys()
        .chain(analysis.test_results.keys())
        .chain(analysis.test_summaries.keys())
        .map(|key| canonical_label(&key.label))
        .collect();
    for label in outcome_labels {
        if let Some(node) = nodes.get_mut(&label) {
            merge_outcomes(node, &analysis);
        }
    }

    let focus = query.focus.as_ref().map(|label| canonical_label(label));
    let focus_node = match &focus {
        Some(label) => Some(
            nodes
                .get(label)
                .cloned()
                .ok_or_else(|| GraphError::NotFound(format!("unknown focus '{label}'")))?,
        ),
        None => None,
    };
    let initial_layer = focus.is_none() && query.status.is_none();
    let mut candidates: Vec<BuildGraphNode> = match &focus {
        None if initial_layer => nodes
            .values()
            .filter(|node| {
                scope.requested.contains(&node.label)
                    || matches!(
                        node.status,
                        BuildNodeStatus::Failed | BuildNodeStatus::Unmapped
                    )
            })
            .cloned()
            .collect(),
        None => nodes.values().cloned().collect(),
        Some(label) => subgraph
            .edges
            .iter()
            .filter_map(|(from, to)| match query.direction {
                GraphDirection::Children
                    if index.is_some_and(|index| index.label(*from) == *label) =>
                {
                    Some(index.and_then(|index| index.lookup_label(index.label(*to))))
                }
                GraphDirection::Parents
                    if index.is_some_and(|index| index.label(*to) == *label) =>
                {
                    Some(index.and_then(|index| index.lookup_label(index.label(*from))))
                }
                _ => None,
            })
            .filter_map(|id| id.and_then(|id| index.map(|index| index.label(id).to_string())))
            .filter_map(|label| nodes.get(&label).cloned())
            .collect(),
    };
    if let Some(status) = query.status {
        candidates.retain(|node| node.status == status);
    }
    if initial_layer {
        candidates.sort_by(|a, b| {
            (
                label_priority(a).0,
                !scope.requested.contains(&a.label),
                a.node_type != "rule",
                a.label.as_str(),
            )
                .cmp(&(
                    label_priority(b).0,
                    !scope.requested.contains(&b.label),
                    b.node_type != "rule",
                    b.label.as_str(),
                ))
        });
    } else {
        candidates.sort_by(|a, b| label_priority(a).cmp(&label_priority(b)));
    }
    let total = candidates.len();
    let limit = query.limit.clamp(1, 50);
    let offset = query.offset.min(total);
    let visible: Vec<BuildGraphNode> = candidates.into_iter().skip(offset).take(limit).collect();
    let visible_labels: BTreeSet<String> = visible.iter().map(|node| node.label.clone()).collect();
    let edges = match index {
        Some(index) => subgraph
            .edges
            .iter()
            .filter(|(from, to)| {
                let from = index.label(*from);
                let to = index.label(*to);
                visible_labels.contains(from) && visible_labels.contains(to)
                    || focus.as_ref().is_some_and(|focus| {
                        (from == focus && visible_labels.contains(to))
                            || (to == focus && visible_labels.contains(from))
                    })
            })
            .map(|(from, to)| BuildGraphEdge {
                from: index.label(*from).to_string(),
                to: index.label(*to).to_string(),
            })
            .collect(),
        None => Vec::new(),
    };
    let degraded = match state {
        BuildGraphState::OutsideScope => Some("outside_scope".to_string()),
        BuildGraphState::Unavailable => Some("bep".to_string()),
        BuildGraphState::Ready | BuildGraphState::Stale => None,
    };
    Ok(BuildGraph {
        state,
        build_status,
        next_seq: analysis.next_seq,
        summary_seq: analysis.summary_seq,
        total,
        offset,
        limit,
        focus: focus_node,
        nodes: visible,
        edges,
        degraded,
    })
}

/// Delta response for a sequence cursor, including metadata even when empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphDeltaPage {
    pub next_seq: i64,
    pub summary_seq: i64,
    pub build_status: BuildStatus,
    pub deltas: Vec<GraphDelta>,
    pub resync_required: bool,
}

#[derive(Debug, Default)]
struct GraphHead {
    next_seq: i64,
    summary_seq: i64,
    first_seq: i64,
    rehydrated: bool,
    last_used: u64,
    memory_bytes: usize,
    build_status: Option<BuildStatus>,
    deltas: BTreeMap<String, (i64, GraphDelta)>,
}

impl GraphHead {
    fn measured_memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .deltas
                .iter()
                .map(|(label, (_, delta))| {
                    label.capacity()
                        + std::mem::size_of::<(i64, GraphDelta)>()
                        + delta.mnemonic.as_ref().map_or(0, String::capacity)
                        + delta.test_status.as_ref().map_or(0, String::capacity)
                })
                .sum::<usize>()
    }
}

#[derive(Debug)]
struct CachedGraph {
    graph: std::sync::Arc<BuildGraph>,
    memory_bytes: usize,
    last_used: u64,
}

type SnapshotCacheKey = (String, i64, Option<String>, String);

#[derive(Debug, Default)]
struct CacheState {
    snapshots: BTreeMap<SnapshotCacheKey, CachedGraph>,
    heads: BTreeMap<String, GraphHead>,
    memory_bytes: usize,
    use_seq: u64,
}

fn build_status_key(status: BuildStatus) -> &'static str {
    match status {
        BuildStatus::InProgress => "in_progress",
        BuildStatus::Success => "success",
        BuildStatus::Failure => "failure",
        BuildStatus::Interrupted => "interrupted",
    }
}

fn snapshot_cache_key(
    invocation_id: &str,
    next_seq: i64,
    status: BuildStatus,
    index: Option<&GraphIndex>,
) -> SnapshotCacheKey {
    let snapshot = index.map(|index| {
        let meta = index.meta();
        format!(
            "{}:{}:{}",
            meta.workspace,
            meta.commit.as_deref().unwrap_or(""),
            meta.generated_at
        )
    });
    (
        invocation_id.to_string(),
        next_seq,
        snapshot,
        build_status_key(status).to_string(),
    )
}

/// Separate LRU for overlays and in-memory heads used by empty delta polls.
#[derive(Debug, Clone)]
pub struct BuildGraphCache {
    state: std::sync::Arc<parking_lot::Mutex<CacheState>>,
    max_memory_bytes: usize,
    metrics: Option<std::sync::Arc<Metrics>>,
}

impl BuildGraphCache {
    /// Reads the overlay memory budget, defaulting to 64 MiB per replica.
    pub fn from_env() -> Self {
        let max_memory_mb = rbe_core::env::parsed::<usize>("FERRIS_BUILD_GRAPH_MAX_MEMORY_MB")
            .filter(|mb| *mb > 0)
            .unwrap_or(64);
        Self {
            state: std::sync::Arc::new(parking_lot::Mutex::new(CacheState::default())),
            max_memory_bytes: max_memory_mb.saturating_mul(1024 * 1024),
            metrics: None,
        }
    }

    /// Exports evictions from this overlay cache, never from the snapshot LRU.
    pub fn with_metrics(mut self, metrics: std::sync::Arc<Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    fn next_use(state: &mut CacheState) -> u64 {
        state.use_seq = state.use_seq.saturating_add(1);
        state.use_seq
    }

    fn evict_lru(&self, state: &mut CacheState) {
        while state.memory_bytes > self.max_memory_bytes {
            let snapshot = state
                .snapshots
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(key, entry)| (key.clone(), entry.last_used));
            let head = state
                .heads
                .iter()
                .min_by_key(|(_, head)| head.last_used)
                .map(|(key, head)| (key.clone(), head.last_used));
            let evict_head = match (&snapshot, &head) {
                (None, None) => break,
                (Some(_), None) => false,
                (None, Some(_)) => true,
                (Some((_, snapshot_used)), Some((_, head_used))) => head_used <= snapshot_used,
            };
            if evict_head {
                let key = head.expect("head selected").0;
                if let Some(removed) = state.heads.remove(&key) {
                    state.memory_bytes = state.memory_bytes.saturating_sub(removed.memory_bytes);
                }
            } else {
                let key = snapshot.expect("snapshot selected").0;
                if let Some(removed) = state.snapshots.remove(&key) {
                    state.memory_bytes = state.memory_bytes.saturating_sub(removed.memory_bytes);
                }
            }
            if let Some(metrics) = &self.metrics {
                metrics.record_build_graph_cache_eviction("lru");
            }
        }
    }

    /// Sequence metadata already known in memory, without touching disk.
    pub fn head_metadata(&self, invocation_id: &str) -> (i64, i64, Option<BuildStatus>) {
        let state = self.state.lock();
        let head = state.heads.get(invocation_id);
        (
            head.map_or(0, |head| head.next_seq),
            head.map_or(0, |head| head.summary_seq),
            head.and_then(|head| head.build_status),
        )
    }

    /// Whether this invocation already has a head, including an empty event log.
    pub fn contains_head(&self, invocation_id: &str) -> bool {
        self.state.lock().heads.contains_key(invocation_id)
    }

    /// Records one event and returns the minimal deltas to coalesce into the live bus.
    pub fn record_event(
        &self,
        invocation_id: &str,
        event: &Value,
        sequence_number: Option<i64>,
        build_status: Option<BuildStatus>,
    ) -> Vec<GraphDelta> {
        let mut state = self.state.lock();
        let use_seq = Self::next_use(&mut state);
        let head = state.heads.entry(invocation_id.to_string()).or_default();
        let sequence = sequence_number.unwrap_or(head.next_seq + 1);
        if sequence <= head.next_seq {
            return Vec::new();
        }
        if head.next_seq == 0 {
            head.first_seq = sequence;
        }
        let deltas = event_delta(event, sequence);
        head.next_seq = sequence;
        head.last_used = use_seq;
        let kind = event.get("kind").and_then(Value::as_str).unwrap_or("");
        if changes_summary(kind) {
            head.summary_seq = head.summary_seq.max(sequence);
        }
        head.build_status = build_status.or(head.build_status);
        let mut public = Vec::new();
        for delta in deltas {
            if head
                .deltas
                .get(&delta.label)
                .is_some_and(|(_, current)| current.status.rank() > delta.status.rank())
            {
                continue;
            }
            public.push(delta.clone());
            head.deltas.insert(delta.label.clone(), (sequence, delta));
        }
        let measured = head.measured_memory_bytes();
        let previous = head.memory_bytes;
        head.memory_bytes = measured;
        state.memory_bytes = state
            .memory_bytes
            .saturating_add(measured)
            .saturating_sub(previous);
        self.evict_lru(&mut state);
        public
    }

    /// Keeps the authoritative summary status when a live build is closed.
    pub fn set_build_status(&self, invocation_id: &str, build_status: BuildStatus) {
        let mut state = self.state.lock();
        if let Some(head) = state.heads.get_mut(invocation_id) {
            head.build_status = Some(build_status);
        }
    }

    /// Returns deltas newer than `since_seq`, serving an unchanged head without disk.
    pub fn delta(
        &self,
        invocation_id: &str,
        since_seq: i64,
        events: &[Value],
        build_status: BuildStatus,
    ) -> GraphDeltaPage {
        if !self.state.lock().heads.contains_key(invocation_id) {
            for (index, event) in events.iter().enumerate() {
                let ordinal = index as i64 + 1;
                let sequence = event
                    .get("_seq")
                    .and_then(Value::as_i64)
                    .map_or(ordinal, |sequence| sequence.max(ordinal));
                drop(self.record_event(invocation_id, event, Some(sequence), None));
            }
            if let Some(head) = self.state.lock().heads.get_mut(invocation_id) {
                head.rehydrated = true;
            }
        }
        let mut state = self.state.lock();
        let use_seq = Self::next_use(&mut state);
        let Some(head) = state.heads.get_mut(invocation_id) else {
            drop(state);
            let analysis = analyze_events(events);
            return GraphDeltaPage {
                next_seq: analysis.next_seq,
                summary_seq: analysis.summary_seq,
                build_status,
                deltas: Vec::new(),
                resync_required: true,
            };
        };
        head.last_used = use_seq;
        let next_seq = head.next_seq;
        let summary_seq = head.summary_seq;
        let resync_required = since_seq < 0
            || since_seq > next_seq
            || (!head.rehydrated && since_seq < head.first_seq.saturating_sub(1));
        let deltas = if resync_required || since_seq == next_seq {
            Vec::new()
        } else {
            head.deltas
                .values()
                .filter(|(sequence, _)| *sequence > since_seq)
                .map(|(_, delta)| delta.clone())
                .collect()
        };
        GraphDeltaPage {
            next_seq,
            summary_seq,
            build_status,
            deltas,
            resync_required,
        }
    }

    /// Returns a compatible cached snapshot without reopening the event log.
    pub fn cached_snapshot(
        &self,
        invocation_id: &str,
        summary: &BuildSummary,
        index: Option<&GraphIndex>,
        query: &BuildGraphQuery,
    ) -> Option<std::sync::Arc<BuildGraph>> {
        if query != &BuildGraphQuery::default() {
            return None;
        }
        let next_seq = self.head_metadata(invocation_id).0;
        let key = snapshot_cache_key(invocation_id, next_seq, summary.status, index);
        let mut state = self.state.lock();
        let use_seq = Self::next_use(&mut state);
        let entry = state.snapshots.get_mut(&key)?;
        entry.last_used = use_seq;
        Some(entry.graph.clone())
    }

    /// Returns a cached snapshot or builds and inserts it outside the async runtime.
    pub async fn snapshot(
        &self,
        invocation_id: &str,
        events: Vec<Value>,
        summary: BuildSummary,
        index: Option<std::sync::Arc<GraphIndex>>,
        query: BuildGraphQuery,
    ) -> Result<std::sync::Arc<BuildGraph>, GraphError> {
        let cacheable = query == BuildGraphQuery::default();
        let next_seq = self.head_metadata(invocation_id).0;
        let cache_key = cacheable
            .then(|| snapshot_cache_key(invocation_id, next_seq, summary.status, index.as_deref()));
        if let Some(key) = &cache_key {
            let mut state = self.state.lock();
            state.use_seq += 1;
            let use_seq = state.use_seq;
            if let Some(entry) = state.snapshots.get_mut(key) {
                entry.last_used = use_seq;
                return Ok(entry.graph.clone());
            }
        }
        let graph = std::sync::Arc::new(
            tokio::task::spawn_blocking(move || {
                build_graph_from_events(&events, &summary, index.as_deref(), &query)
            })
            .await
            .map_err(|error| GraphError::Codec(error.to_string()))??,
        );
        if cacheable {
            let memory_bytes = graph_memory_bytes(&graph);
            let mut state = self.state.lock();
            state.use_seq += 1;
            let use_seq = state.use_seq;
            if let Some(previous) = state.snapshots.insert(
                cache_key.expect("cacheable snapshot key"),
                CachedGraph {
                    graph: graph.clone(),
                    memory_bytes,
                    last_used: use_seq,
                },
            ) {
                state.memory_bytes = state.memory_bytes.saturating_sub(previous.memory_bytes);
            }
            state.memory_bytes = state.memory_bytes.saturating_add(memory_bytes);
            self.evict_lru(&mut state);
        }
        Ok(graph)
    }
}

fn graph_memory_bytes(graph: &BuildGraph) -> usize {
    std::mem::size_of::<BuildGraph>()
        + graph
            .nodes
            .iter()
            .map(|node| node.label.capacity() + node.kind.as_ref().map_or(0, String::capacity))
            .sum::<usize>()
        + graph
            .edges
            .iter()
            .map(|edge| edge.from.capacity() + edge.to.capacity())
            .sum::<usize>()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rbe_graph::{GraphSnapshot, RuleEntry, SnapshotMeta, SNAPSHOT_VERSION};

    fn sample_index() -> GraphIndex {
        let snapshot = GraphSnapshot {
            version: SNAPSHOT_VERSION,
            meta: SnapshotMeta {
                workspace: "demo".to_string(),
                commit: Some("abc123".to_string()),
                branch: Some("main".to_string()),
                generated_at: "2026-01-01T00:00:00Z".to_string(),
                git_available: true,
                warning: None,
                modules_error: None,
                bazel_query_ms: 1,
                git_log_ms: 1,
                mod_graph_ms: 1,
            },
            labels: vec![
                "//a:a".to_string(),
                "//b:b".to_string(),
                "//c:c".to_string(),
                "//pkg:suite".to_string(),
                "//pkg:test".to_string(),
                "//pkg:file".to_string(),
            ],
            kinds: vec![
                "rust_library".to_string(),
                "rust_test".to_string(),
                "test_suite".to_string(),
            ],
            rules: vec![
                RuleEntry {
                    id: 0,
                    kind: 0,
                    deps: vec![1, 5],
                    deliverable: false,
                },
                RuleEntry {
                    id: 1,
                    kind: 0,
                    deps: vec![2],
                    deliverable: false,
                },
                RuleEntry {
                    id: 2,
                    kind: 0,
                    deps: vec![],
                    deliverable: false,
                },
                RuleEntry {
                    id: 3,
                    kind: 2,
                    deps: vec![],
                    deliverable: false,
                },
                RuleEntry {
                    id: 4,
                    kind: 1,
                    deps: vec![],
                    deliverable: false,
                },
            ],
            source_files: vec![5],
            generated_files: vec![],
            changes: vec![],
            modules: None,
        };
        GraphIndex::from_snapshot(&snapshot).expect("test index")
    }

    fn large_index() -> GraphIndex {
        let labels: Vec<String> = (0..60)
            .map(|index| format!("//pkg:t{index:02}"))
            .chain(std::iter::once("//z:broken".to_string()))
            .collect();
        let mut rules: Vec<RuleEntry> = (0..60)
            .map(|id| RuleEntry {
                id,
                kind: 0,
                deps: if id == 0 { vec![60] } else { Vec::new() },
                deliverable: false,
            })
            .collect();
        rules.push(RuleEntry {
            id: 60,
            kind: 0,
            deps: Vec::new(),
            deliverable: false,
        });
        let snapshot = GraphSnapshot {
            version: SNAPSHOT_VERSION,
            meta: SnapshotMeta {
                workspace: "demo".to_string(),
                commit: Some("abc123".to_string()),
                branch: Some("main".to_string()),
                generated_at: "2026-01-01T00:00:00Z".to_string(),
                git_available: true,
                warning: None,
                modules_error: None,
                bazel_query_ms: 1,
                git_log_ms: 1,
                mod_graph_ms: 1,
            },
            labels,
            kinds: vec!["rust_library".to_string()],
            rules,
            source_files: Vec::new(),
            generated_files: Vec::new(),
            changes: Vec::new(),
            modules: None,
        };
        GraphIndex::from_snapshot(&snapshot).expect("large test index")
    }

    fn summary(status: BuildStatus) -> BuildSummary {
        BuildSummary {
            invocation_id: "inv".to_string(),
            status,
            metadata: std::collections::BTreeMap::from([(
                "COMMIT_SHA".to_string(),
                "abc123".to_string(),
            )]),
            ..Default::default()
        }
    }

    fn pattern(id: &str, children: Value) -> Value {
        serde_json::json!({
            "id": id,
            "kind": "PatternExpanded",
            "children": children,
            "payload": {"Expanded": {}},
        })
    }

    fn complete(label: &str, success: bool, seq: i64) -> Value {
        serde_json::json!({
            "id": format!("TargetCompleted:{label}"),
            "kind": "TargetComplete",
            "_seq": seq,
            "payload": {"Completed": {"success": success}},
        })
    }

    fn finished(success: bool, seq: i64) -> Value {
        serde_json::json!({
            "kind": "BuildFinished",
            "_seq": seq,
            "payload": {"Finished": {"overall_success": success}},
        })
    }

    fn by_label<'a>(graph: &'a BuildGraph, label: &str) -> &'a BuildGraphNode {
        graph
            .nodes
            .iter()
            .find(|node| node.label == label)
            .unwrap_or_else(|| panic!("missing {label} in {:?}", graph.nodes))
    }

    #[test]
    fn overlays_scope_and_terminal_status_without_inventing_edges() {
        let index = sample_index();
        let events = vec![
            pattern("Pattern://a:a", serde_json::json!([])),
            complete("//a:a", true, 1),
            complete("//b:b", false, 2),
        ];
        let running = build_graph_from_events(
            &events,
            &summary(BuildStatus::InProgress),
            Some(&index),
            &BuildGraphQuery::default(),
        )
        .unwrap();
        assert_eq!(running.state, BuildGraphState::Ready);
        assert_eq!(running.total, 2);
        assert_eq!(by_label(&running, "//b:b").status, BuildNodeStatus::Failed);
        assert_eq!(by_label(&running, "//a:a").status, BuildNodeStatus::Done);
        assert_eq!(running.edges.len(), 1);
        assert_eq!(running.nodes[0].label, "//b:b");
        assert!(!running.nodes.iter().any(|node| {
            node.label == "//pkg:file" && node.status == BuildNodeStatus::NonTarget
        }));
        let page = build_graph_from_events(
            &events,
            &summary(BuildStatus::InProgress),
            Some(&index),
            &BuildGraphQuery {
                offset: 1,
                limit: 2,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(page.total, 2);
        assert_eq!(page.offset, 1);
        assert_eq!(page.limit, 2);
        assert_eq!(page.nodes.len(), 1);
        assert_eq!(page.nodes[0].label, "//a:a");

        let mut terminal_events = events.clone();
        terminal_events.push(finished(false, 7));
        let terminal = build_graph_from_events(
            &terminal_events,
            &summary(BuildStatus::Failure),
            Some(&index),
            &BuildGraphQuery {
                focus: Some("//b:b".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            by_label(&terminal, "//c:c").status,
            BuildNodeStatus::Unreported
        );
        assert_eq!(terminal.next_seq, 7);
        assert_eq!(terminal.summary_seq, 7);

        let children = build_graph_from_events(
            &events,
            &summary(BuildStatus::InProgress),
            Some(&index),
            &BuildGraphQuery {
                focus: Some("//b:b".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(children.nodes.len(), 1);
        assert_eq!(children.nodes[0].label, "//c:c");
        let parents = build_graph_from_events(
            &events,
            &summary(BuildStatus::InProgress),
            Some(&index),
            &BuildGraphQuery {
                focus: Some("//c:c".to_string()),
                direction: GraphDirection::Parents,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(parents.nodes.len(), 1);
        assert_eq!(parents.nodes[0].label, "//b:b");
    }

    #[test]
    fn initial_layer_prioritizes_failed_and_unmapped_before_requested_targets() {
        let index = large_index();
        let targets = (0..60)
            .map(|index| format!("//pkg:t{index:02}"))
            .chain(std::iter::once("//z:unmapped".to_string()))
            .collect::<Vec<_>>()
            .join(",");
        let graph = build_graph_from_events(
            &[
                pattern(&format!("Pattern:{targets}"), serde_json::json!([])),
                complete("//z:broken", false, 1),
            ],
            &summary(BuildStatus::InProgress),
            Some(&index),
            &BuildGraphQuery::default(),
        )
        .unwrap();
        assert_eq!(graph.total, 62);
        assert_eq!(graph.nodes.len(), 50);
        assert_eq!(graph.nodes[0].label, "//z:broken");
        assert_eq!(graph.nodes[0].status, BuildNodeStatus::Failed);
        assert_eq!(graph.nodes[1].label, "//z:unmapped");
        assert_eq!(graph.nodes[1].status, BuildNodeStatus::Unmapped);
        assert_eq!(graph.nodes[2].label, "//pkg:t00");
    }

    #[test]
    fn scope_degrades_unmapped_non_target_and_legacy_children_explicitly() {
        let index = sample_index();
        let unmapped = build_graph_from_events(
            &[pattern("Pattern://new", serde_json::json!([]))],
            &summary(BuildStatus::InProgress),
            Some(&index),
            &BuildGraphQuery::default(),
        )
        .unwrap();
        assert_eq!(
            by_label(&unmapped, "//new:new").status,
            BuildNodeStatus::Unmapped
        );

        let non_target = build_graph_from_events(
            &[pattern("Pattern://pkg:file", serde_json::json!([]))],
            &summary(BuildStatus::InProgress),
            Some(&index),
            &BuildGraphQuery::default(),
        )
        .unwrap();
        assert_eq!(
            by_label(&non_target, "//pkg:file").status,
            BuildNodeStatus::NonTarget
        );

        let legacy = build_graph_from_events(
            &[pattern(
                "Pattern://...",
                serde_json::json!([{"other": "TargetConfiguredId { label: \"//a\" }"}]),
            )],
            &summary(BuildStatus::InProgress),
            Some(&index),
            &BuildGraphQuery::default(),
        )
        .unwrap();
        assert_eq!(legacy.state, BuildGraphState::OutsideScope);
        assert!(legacy.nodes.is_empty());

        let mut stale_summary = summary(BuildStatus::InProgress);
        stale_summary
            .metadata
            .insert("COMMIT_SHA".to_string(), "different".to_string());
        let stale = build_graph_from_events(
            &[],
            &stale_summary,
            Some(&index),
            &BuildGraphQuery::default(),
        )
        .unwrap();
        assert_eq!(stale.state, BuildGraphState::Stale);
        let unavailable = build_graph_from_events(
            &[pattern("Pattern://a:a", serde_json::json!([]))],
            &summary(BuildStatus::InProgress),
            None,
            &BuildGraphQuery::default(),
        )
        .unwrap();
        assert_eq!(unavailable.state, BuildGraphState::Unavailable);
        assert_eq!(unavailable.degraded.as_deref(), Some("bep"));
        let direct = build_graph_from_events(
            &[
                pattern("Pattern://a:a", serde_json::json!([])),
                complete("//a:a", false, 1),
            ],
            &summary(BuildStatus::InProgress),
            None,
            &BuildGraphQuery::default(),
        )
        .unwrap();
        assert_eq!(by_label(&direct, "//a:a").status, BuildNodeStatus::Failed);
        assert_eq!(canonical_label("@@//a/b:t"), "//a/b:t");
        assert_eq!(canonical_label("@//a/b"), "//a/b:b");
        assert_eq!(canonical_label("//a/b/c"), "//a/b/c:c");
        assert_eq!(canonical_label("//foo/..."), "//foo/...");
        assert_eq!(canonical_label("@ext//a:b"), "@ext//a:b");
        assert_eq!(canonical_label("@@repo+//a:b"), "@@repo+//a:b");
        let mut canonical_event = complete("@@//a/b:t", true, 1);
        canonical_event["id"] = serde_json::json!("TargetCompleted:@@//a/b:t");
        assert_eq!(event_delta(&canonical_event, 1)[0].label, "//a/b:t");
        assert!(pattern_matches("//foo:bar", "//foo/..."));
        assert!(pattern_matches("//a:a", "//..."));
        assert!(!pattern_matches("@crates//:serde", "//..."));
        for unsupported in [
            "-",
            "-//pkg:all",
            "//pkg:all",
            "//pkg:*",
            "//...:all",
            "@ext//...",
            "pkg:target",
        ] {
            let graph = build_graph_from_events(
                &[pattern(
                    &format!("Pattern:{unsupported}"),
                    serde_json::json!([]),
                )],
                &summary(BuildStatus::InProgress),
                Some(&index),
                &BuildGraphQuery::default(),
            )
            .unwrap();
            assert_eq!(graph.state, BuildGraphState::OutsideScope, "{unsupported}");
        }
        let excluded = build_graph_from_events(
            &[pattern("Pattern://...,-//pkg/...", serde_json::json!([]))],
            &summary(BuildStatus::InProgress),
            Some(&index),
            &BuildGraphQuery::default(),
        )
        .unwrap();
        assert_eq!(excluded.state, BuildGraphState::Ready);
        assert_eq!(excluded.total, 3);
        assert!(!excluded
            .nodes
            .iter()
            .any(|node| node.label.starts_with("//pkg:")));
        let stale = build_graph_from_events(
            &[
                pattern("Pattern://a:a", serde_json::json!([])),
                complete("//new:dep", false, 1),
            ],
            &stale_summary,
            Some(&index),
            &BuildGraphQuery::default(),
        )
        .unwrap();
        assert_eq!(stale.state, BuildGraphState::Stale);
        assert_eq!(
            by_label(&stale, "//new:dep").status,
            BuildNodeStatus::Failed
        );
    }

    #[test]
    fn test_suite_expands_to_tests_and_test_summary_precedes_passing_attempts() {
        let index = sample_index();
        let suite = build_graph_from_events(
            &[pattern("Pattern://pkg:suite", serde_json::json!([]))],
            &summary(BuildStatus::InProgress),
            Some(&index),
            &BuildGraphQuery::default(),
        )
        .unwrap();
        assert_eq!(suite.total, 1);
        assert_eq!(suite.nodes[0].label, "//pkg:test");
        let children = build_graph_from_events(
            &[pattern(
                "Pattern://pkg:suite",
                serde_json::json!([{"target_configured": {"label": "//pkg:suite"}}]),
            )],
            &summary(BuildStatus::InProgress),
            Some(&index),
            &BuildGraphQuery::default(),
        )
        .unwrap();
        assert_eq!(children.total, 1);
        assert_eq!(children.nodes[0].label, "//pkg:test");

        let result = serde_json::json!({
            "id": "TestResult://pkg:test",
            "kind": "TestResult",
            "configuration_id": "cfg-1",
            "run": 0,
            "shard": 2,
            "attempt": 0,
            "payload": {"TestResult": {"status": 1, "cached_remotely": true}},
        });
        let summary_event = serde_json::json!({
            "id": "TestSummary://pkg:test",
            "kind": "TestSummary",
            "configuration_id": "cfg-1",
            "payload": {"TestSummary": {"overall_status": 2}},
        });
        let graph = build_graph_from_events(
            &[
                pattern("Pattern://pkg:test", serde_json::json!([])),
                result,
                summary_event,
            ],
            &summary(BuildStatus::InProgress),
            Some(&index),
            &BuildGraphQuery::default(),
        )
        .unwrap();
        let test = by_label(&graph, "//pkg:test");
        assert_eq!(test.status, BuildNodeStatus::Failed);
        assert_eq!(test.failed_attempts.len(), 1);
        assert_eq!(test.failed_attempts[0].configuration_id, "cfg-1");
        assert_eq!(test.failed_attempts[0].shard, None);
        assert_eq!(test.failed_attempts[0].attempt, None);
    }

    #[test]
    fn outcomes_aggregate_every_configuration_and_aspect_before_picking_a_status() {
        let mut first = complete("//pkg:test", false, 1);
        first["configuration_id"] = serde_json::json!("cfg-1");
        first["aspect"] = serde_json::json!("aspect-1");
        let mut second = complete("//pkg:test", false, 2);
        second["configuration_id"] = serde_json::json!("cfg-2");
        second["aspect"] = serde_json::json!("aspect-2");
        let mut third = complete("//pkg:test", true, 3);
        third["configuration_id"] = serde_json::json!("cfg-3");
        third["aspect"] = serde_json::json!("aspect-3");
        let graph = build_graph_from_events(
            &[
                pattern("Pattern://pkg:test", serde_json::json!([])),
                first,
                second,
                third,
            ],
            &summary(BuildStatus::InProgress),
            Some(&sample_index()),
            &BuildGraphQuery::default(),
        )
        .unwrap();
        let test = by_label(&graph, "//pkg:test");
        assert_eq!(test.status, BuildNodeStatus::Failed);
        assert_eq!(test.failed_attempts.len(), 2);
        assert_eq!(test.failed_attempts[0].configuration_id, "cfg-1");
        assert_eq!(test.failed_attempts[0].aspect, "aspect-1");
        assert_eq!(test.failed_attempts[1].configuration_id, "cfg-2");
        assert_eq!(test.failed_attempts[1].aspect, "aspect-2");
    }

    #[test]
    fn cached_requires_direct_evidence_and_delta_stays_minimal() {
        let action = serde_json::json!({
            "id": "ActionCompleted://a:a",
            "kind": "ActionExecuted",
            "_seq": 9,
            "payload": {
                "ActionExecuted": {
                    "success": true,
                    "type": "CppCompile",
                    "cached": true,
                    "start_time": "2026-01-01T00:00:00Z",
                    "end_time": "2026-01-01T00:00:02Z",
                }
            }
        });
        let graph = build_graph_from_events(
            &[
                pattern("Pattern://a:a", serde_json::json!([])),
                action.clone(),
            ],
            &summary(BuildStatus::InProgress),
            Some(&sample_index()),
            &BuildGraphQuery::default(),
        )
        .unwrap();
        let node = by_label(&graph, "//a:a");
        assert_eq!(node.status, BuildNodeStatus::Cached);
        assert_eq!(node.cached, Some(true));
        assert_eq!(node.duration_ms, 2000);

        let deltas = event_delta(&action, 9);
        assert_eq!(deltas.len(), 1);
        assert_eq!(deltas[0].status, BuildNodeStatus::Cached);
        assert_eq!(deltas[0].duration_ms, 2000);
        let json = serde_json::to_value(&deltas[0]).unwrap();
        for key in [
            "configuration_id",
            "aspect",
            "run",
            "shard",
            "attempt",
            "strategy_details",
        ] {
            assert!(json.get(key).is_none(), "delta leaked {key}");
        }
        assert_eq!(deltas[0].mnemonic.as_deref(), Some("CppCompile"));
        let locally_cached = serde_json::json!({
            "id": "TestResult://pkg:test",
            "kind": "TestResult",
            "payload": {"TestResult": {
                "status": 1,
                "cached_remotely": false,
                "cached_locally": true,
            }},
        });
        let test_deltas = event_delta(&locally_cached, 1);
        assert_eq!(test_deltas[0].cached, Some(true));
        assert_eq!(test_deltas[0].status, BuildNodeStatus::Cached);
    }

    #[test]
    fn delta_rehydrates_mixed_sequences_and_ignores_replayed_events() {
        let cache = BuildGraphCache::from_env();
        let mut legacy = complete("//a:a", true, 0);
        legacy.as_object_mut().unwrap().remove("_seq");
        let newer = complete("//b:b", false, 7);
        let unmodeled = serde_json::json!({"kind": "Unmodeled", "_seq": 9});
        let events = vec![legacy, newer.clone(), unmodeled];
        let page = cache.delta("inv", 0, &events, BuildStatus::Failure);
        assert_eq!(page.next_seq, 9);
        assert_eq!(page.summary_seq, 7);
        assert_eq!(page.build_status, BuildStatus::Failure);
        assert_eq!(page.deltas.len(), 2);
        assert!(!page.resync_required);

        assert!(cache
            .record_event("inv", &newer, Some(7), Some(BuildStatus::Success))
            .is_empty());
        let current = cache.delta("inv", 9, &[], BuildStatus::Failure);
        assert!(current.deltas.is_empty());
        assert_eq!(current.next_seq, 9);
        assert_eq!(current.summary_seq, 7);
        assert_eq!(current.build_status, BuildStatus::Failure);
        assert_eq!(cache.state.lock().heads["inv"].deltas.len(), 2);
    }

    #[tokio::test]
    async fn snapshot_cache_distinguishes_graph_index_and_build_status() {
        let cache = BuildGraphCache::from_env();
        let first = cache
            .snapshot(
                "same",
                Vec::new(),
                summary(BuildStatus::Success),
                None,
                BuildGraphQuery::default(),
            )
            .await
            .unwrap();
        let failed = cache
            .snapshot(
                "same",
                Vec::new(),
                summary(BuildStatus::Failure),
                None,
                BuildGraphQuery::default(),
            )
            .await
            .unwrap();
        assert_eq!(first.build_status, BuildStatus::Success);
        assert_eq!(failed.build_status, BuildStatus::Failure);
        let index = std::sync::Arc::new(sample_index());
        let with_index = cache
            .snapshot(
                "same",
                Vec::new(),
                summary(BuildStatus::Failure),
                Some(index.clone()),
                BuildGraphQuery::default(),
            )
            .await
            .unwrap();
        assert_eq!(with_index.state, BuildGraphState::Ready);
        let cached = cache
            .cached_snapshot(
                "same",
                &summary(BuildStatus::Failure),
                Some(index.as_ref()),
                &BuildGraphQuery::default(),
            )
            .unwrap();
        assert!(std::sync::Arc::ptr_eq(&cached, &with_index));
    }

    #[test]
    fn delta_heads_are_bounded_coalesced_and_resync_after_eviction() {
        let mut cache = BuildGraphCache::from_env();
        cache.record_event("one", &complete("//a:a", true, 1), Some(1), None);
        cache.max_memory_bytes = cache.state.lock().heads["one"].memory_bytes;
        cache.record_event("two", &complete("//b:b", false, 2), Some(2), None);
        {
            let state = cache.state.lock();
            assert!(!state.heads.contains_key("one"));
            assert_eq!(state.heads.len(), 1);
            assert!(state.memory_bytes <= cache.max_memory_bytes);
        }
        let resync = cache.delta("two", 0, &[], BuildStatus::Failure);
        assert!(resync.resync_required);
        assert_eq!(resync.next_seq, 2);
        assert!(resync.deltas.is_empty());
        let events = vec![complete("//a:a", true, 1)];
        let rehydrated = cache.delta("one", 0, &events, BuildStatus::Failure);
        assert!(!rehydrated.resync_required);
        assert_eq!(rehydrated.deltas.len(), 1);
        cache.record_event("latest", &complete("//a:a", true, 1), Some(1), None);
        cache.record_event("latest", &complete("//a:a", false, 2), Some(2), None);
        assert!(cache
            .record_event("latest", &complete("//a:a", true, 3), Some(3), None)
            .is_empty());
        let state = cache.state.lock();
        assert_eq!(state.heads["latest"].deltas.len(), 1);
        assert_eq!(state.heads["latest"].deltas["//a:a"].0, 2);
        assert_eq!(
            state.heads["latest"].deltas["//a:a"].1.status,
            BuildNodeStatus::Failed
        );
    }

    #[tokio::test]
    async fn snapshot_lru_is_bounded_and_reports_evictions() {
        let metrics = std::sync::Arc::new(Metrics::new());
        let mut cache = BuildGraphCache::from_env().with_metrics(metrics.clone());
        let first = cache
            .snapshot(
                "one",
                Vec::new(),
                summary(BuildStatus::Success),
                None,
                BuildGraphQuery::default(),
            )
            .await
            .unwrap();
        cache.max_memory_bytes = graph_memory_bytes(&first);
        let second = cache
            .snapshot(
                "two",
                Vec::new(),
                summary(BuildStatus::Success),
                None,
                BuildGraphQuery::default(),
            )
            .await
            .unwrap();
        assert!(cache
            .snapshot(
                "two",
                Vec::new(),
                summary(BuildStatus::Success),
                None,
                BuildGraphQuery::default(),
            )
            .await
            .unwrap()
            .eq(&second));
        cache
            .snapshot(
                "three",
                Vec::new(),
                summary(BuildStatus::Success),
                None,
                BuildGraphQuery::default(),
            )
            .await
            .unwrap();
        let state = cache.state.lock();
        assert_eq!(state.snapshots.len(), 1);
        assert_eq!(state.snapshots.keys().next().unwrap().0, "three");
        assert!(state.memory_bytes <= cache.max_memory_bytes);
        drop(state);
        let exported = metrics.gather();
        assert!(exported.contains("rbe_build_graph_cache_evictions_total{reason=\"lru\"} 2"));
        assert!(
            exported.lines().any(|line| {
                line.starts_with("rbe_build_graph_requests_total{")
                    && line.contains("route=\"delta\"")
                    && line.contains("outcome=\"ok\"")
                    && line.ends_with("} 0")
            }),
            "{exported}"
        );
        assert!(!exported.contains("invocation_id="));
    }
}
