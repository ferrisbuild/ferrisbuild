//! Paginated query parameters and JSON response DTOs for `GraphIndex`.

use serde::{Deserialize, Serialize};

use crate::{DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT};

/// Selects whether a query operates on the Bazel target graph or the Bzlmod module graph.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GraphKind {
    /// Bazel targets (`RULE`, `SOURCE_FILE`, `GENERATED_FILE`, `@external`).
    #[default]
    Targets,
    /// Resolved Bzlmod modules from `bazel mod graph`.
    Modules,
}

/// Entity family ranked by [`HotspotsQuery`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HotspotTarget {
    /// Bazel rules (and optionally external leaves).
    #[default]
    Targets,
    /// Workspace source files (`SOURCE_FILE`).
    Files,
}

/// Ranking metric for [`HotspotsQuery`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HotspotSort {
    /// Sort descending by transitive dependent count.
    #[default]
    Dependents,
    /// Sort descending by 6-month distinct commit count.
    Changes,
}

/// Public view of one target or module node returned by `/roots`, `/children`, and `/parents`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeView {
    /// Bazel label (e.g. `//pkg:app`) or Bzlmod module key (e.g. `rules_rust@0.68.0`).
    pub label: String,
    /// Structural node type (`rule`, `source_file`, `generated_file`, `external`, or `module`).
    pub node_type: String,
    /// Rule class for `rule` nodes, or module version for `module` nodes when present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// True for `@external` targets outside the main repository.
    pub external: bool,
    /// True when the rule carries the Bazel `deliverable` tag.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deliverable: bool,
    /// Number of direct outgoing dependencies.
    pub dep_count: u32,
    /// Number of direct incoming dependents.
    pub dependent_count: u32,
    /// Number of distinct transitive dependents reachable in the reverse graph.
    pub transitive_dependents: u32,
    /// Distinct commit count within the extraction window.
    pub changes: u32,
}

/// Query parameters for entry-point (`roots`) listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootsQuery {
    /// Target graph or Bzlmod module graph.
    pub graph: GraphKind,
    /// Filter target roots to rules tagged `deliverable`.
    pub deliverables: bool,
    /// Include `*_test` rules alongside entry-point roots.
    pub tests: bool,
    /// Optional case-insensitive substring filter on label or kind.
    pub q: Option<String>,
    /// Pagination offset.
    pub offset: usize,
    /// Requested page size (clamped to `1..=MAX_PAGE_LIMIT`).
    pub limit: usize,
}

impl Default for RootsQuery {
    fn default() -> Self {
        Self {
            graph: GraphKind::Targets,
            deliverables: false,
            tests: false,
            q: None,
            offset: 0,
            limit: DEFAULT_PAGE_LIMIT,
        }
    }
}

/// Paginated response for entry-point (`roots`) queries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RootsResponse {
    /// Nodes in the requested page.
    pub items: Vec<NodeView>,
    /// Total matching root nodes before pagination.
    pub total: usize,
    /// Applied offset.
    pub offset: usize,
    /// Applied page limit.
    pub limit: usize,
    /// True when the workspace had no binaries/images and fell back to zero-parent public rules.
    pub fallback_used: bool,
}

/// Query parameters for one-hop `children` (deps) or `parents` (used-by) expansion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NeighborsQuery {
    /// Target graph or Bzlmod module graph.
    pub graph: GraphKind,
    /// Label or module key of the focus node.
    pub label: String,
    /// Include `@external` leaves when `graph == GraphKind::Targets`.
    pub external: bool,
    /// Pagination offset.
    pub offset: usize,
    /// Requested page size (clamped to `1..=MAX_PAGE_LIMIT`).
    pub limit: usize,
}

impl NeighborsQuery {
    /// Creates a default one-hop query focused on `label`.
    pub fn for_label(label: impl Into<String>) -> Self {
        Self {
            graph: GraphKind::Targets,
            label: label.into(),
            external: true,
            offset: 0,
            limit: DEFAULT_PAGE_LIMIT,
        }
    }
}

/// Paginated response for `children` or `parents` expansion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NeighborsResponse {
    /// Metadata for the focus node itself.
    pub focus: NodeView,
    /// Neighbor nodes in the requested page.
    pub items: Vec<NodeView>,
    /// Total matching neighbors before pagination.
    pub total: usize,
    /// Applied offset.
    pub offset: usize,
    /// Applied page limit.
    pub limit: usize,
}

/// Query parameters for ranked hotspot queries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotspotsQuery {
    /// Rank targets or source files.
    pub of: HotspotTarget,
    /// Rank by transitive dependents or git changes.
    pub sort: HotspotSort,
    /// Include `@external` leaves when `of == HotspotTarget::Targets`.
    pub external: bool,
    /// Optional case-insensitive substring filter preserving global 1-based `rank`.
    pub q: Option<String>,
    /// Pagination offset.
    pub offset: usize,
    /// Requested page size (clamped to `1..=MAX_PAGE_LIMIT`).
    pub limit: usize,
}

impl Default for HotspotsQuery {
    fn default() -> Self {
        Self {
            of: HotspotTarget::Targets,
            sort: HotspotSort::Dependents,
            external: false,
            q: None,
            offset: 0,
            limit: DEFAULT_PAGE_LIMIT,
        }
    }
}

/// One ranked hotspot row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HotspotItem {
    /// 1-based global rank within the selected `(of, sort, external)` ordering, preserved under `q`.
    pub rank: usize,
    /// Bazel label.
    pub label: String,
    /// Structural node type (`rule`, `source_file`, or `external`).
    pub node_type: String,
    /// Rule class for `rule` nodes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// True for `@external` targets.
    pub external: bool,
    /// Direct incoming dependents.
    pub direct_dependents: u32,
    /// Distinct transitive incoming dependents.
    pub transitive_dependents: u32,
    /// Distinct commits touching this node in the extraction window.
    pub changes: u32,
}

/// Paginated response for hotspot rankings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HotspotsResponse {
    /// Rows in the requested page.
    pub items: Vec<HotspotItem>,
    /// Total matching rows before pagination.
    pub total: usize,
    /// Applied offset.
    pub offset: usize,
    /// Applied page limit.
    pub limit: usize,
    /// Maximum `transitive_dependents` across the unsearched scope (for proportional bar scaling).
    pub max_transitive_dependents: u32,
    /// Maximum `changes` across the unsearched scope (for proportional bar scaling).
    pub max_changes: u32,
    /// Whether git history was available in the snapshot.
    pub git_available: bool,
}

/// Clamps a caller-supplied pagination limit into `1..=MAX_PAGE_LIMIT`.
pub(crate) fn clamp_limit(limit: usize) -> usize {
    if limit == 0 {
        DEFAULT_PAGE_LIMIT
    } else {
        limit.min(MAX_PAGE_LIMIT)
    }
}
