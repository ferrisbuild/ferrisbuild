//! Compact Bazel dependency graph snapshot, streaming parsers, CSR index,
//! and paginated query / hotspot engine shared by `ferris-server` and `ferris-cli`.

pub mod index;
pub mod parsers;
pub mod query;
pub mod snapshot;

pub use index::{GraphIndex, GraphSummary, ModuleIndex};
pub use parsers::{
    build_snapshot, parse_bazel_query, parse_git_log, parse_mod_graph, ParsedQuery,
    GIT_COMMIT_MARKER,
};
pub use query::{
    GraphKind, HotspotItem, HotspotSort, HotspotTarget, HotspotsQuery, HotspotsResponse,
    NeighborsQuery, NeighborsResponse, NodeView, RootsQuery, RootsResponse,
};
pub use snapshot::{
    decode_zstd, encode_zstd, sha256_hex, ChangeEntry, EncodedSnapshot, GeneratedFileEntry,
    GraphSnapshot, ModuleNodeEntry, ModuleSnapshot, RuleEntry, SnapshotMeta,
};

use thiserror::Error;

/// Current binary/JSON wire version of [`GraphSnapshot`].
pub const SNAPSHOT_VERSION: u32 = 1;

/// Maximum accepted compressed payload size in bytes (`16 MiB`).
pub const MAX_COMPRESSED_BYTES: usize = 16 * 1024 * 1024;

/// Maximum accepted decompressed payload size in bytes (`128 MiB`).
pub const MAX_DECOMPRESSED_BYTES: usize = 128 * 1024 * 1024;

/// Maximum number of interned graph nodes permitted in one snapshot.
pub const MAX_NODES: usize = 500_000;

/// Maximum number of directed edges permitted in one snapshot.
pub const MAX_EDGES: usize = 5_000_000;

/// Default page size for paginated graph endpoints.
pub const DEFAULT_PAGE_LIMIT: usize = 50;

/// Upper bound on page size for paginated graph endpoints.
pub const MAX_PAGE_LIMIT: usize = 1_000;

/// Resource budgets for a bounded dependency closure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TraversalLimits {
    /// Maximum distinct nodes visited, including the roots.
    pub max_nodes: usize,
    /// Maximum directed edges returned.
    pub max_edges: usize,
}

impl Default for TraversalLimits {
    fn default() -> Self {
        Self {
            max_nodes: 50_000,
            max_edges: 200_000,
        }
    }
}

/// A complete dependency closure within [`TraversalLimits`], using snapshot node IDs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphSubgraph {
    /// Visited nodes in deterministic traversal order.
    pub nodes: Vec<u32>,
    /// Directed dependency edges from each node to its direct dependencies.
    pub edges: Vec<(u32, u32)>,
}

/// Structured errors returned by snapshot validation, codecs, parsers, and queries.
#[derive(Debug, Error)]
pub enum GraphError {
    /// Workspace slug does not match `[a-z0-9][a-z0-9._-]{0,62}` or contains `..`.
    #[error("invalid workspace name '{0}': expected [a-z0-9][a-z0-9._-]{{0,62}}")]
    InvalidWorkspaceName(String),

    /// Compressed payload exceeds [`MAX_COMPRESSED_BYTES`].
    #[error("compressed snapshot size {size} exceeds limit of {limit} bytes")]
    CompressedTooLarge {
        /// Actual compressed size in bytes.
        size: usize,
        /// Configured limit in bytes.
        limit: usize,
    },

    /// Decompressed payload exceeds [`MAX_DECOMPRESSED_BYTES`].
    #[error("decompressed snapshot exceeds limit of {limit} bytes")]
    DecompressedTooLarge {
        /// Configured limit in bytes.
        limit: usize,
    },

    /// Snapshot version is not supported by this build.
    #[error("unsupported snapshot version {found}, expected {expected}")]
    UnsupportedVersion {
        /// Version found in the payload.
        found: u32,
        /// Version expected by this library.
        expected: u32,
    },

    /// Node count exceeds [`MAX_NODES`].
    #[error("snapshot node count {count} exceeds limit of {limit}")]
    TooManyNodes {
        /// Actual node count.
        count: usize,
        /// Configured limit.
        limit: usize,
    },

    /// Edge count exceeds [`MAX_EDGES`].
    #[error("snapshot edge count {count} exceeds limit of {limit}")]
    TooManyEdges {
        /// Actual edge count.
        count: usize,
        /// Configured limit.
        limit: usize,
    },

    /// Structural invariant violated inside a snapshot or parser input.
    #[error("invalid graph snapshot: {0}")]
    InvalidSnapshot(String),

    /// Requested label or graph kind cannot be served.
    #[error("not found: {0}")]
    NotFound(String),

    /// Traversal exceeded its configured node or edge budget.
    #[error("traversal_limit: {resource} budget of {limit} exceeded")]
    TraversalLimit {
        /// Budget exhausted by this traversal.
        resource: &'static str,
        /// Configured limit that was not exceeded intentionally.
        limit: usize,
    },

    /// Invalid query parameter.
    #[error("invalid query: {0}")]
    InvalidQuery(String),

    /// Compression or serialization error.
    #[error("codec error: {0}")]
    Codec(String),

    /// Underlying I/O error while reading a stream.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Validates a workspace slug against `[a-z0-9][a-z0-9._-]{0,62}` without `..`.
pub fn validate_workspace_name(name: &str) -> Result<(), GraphError> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 63 || name.contains("..") {
        return Err(GraphError::InvalidWorkspaceName(name.to_string()));
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err(GraphError::InvalidWorkspaceName(name.to_string()));
    }
    if !bytes
        .iter()
        .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(GraphError::InvalidWorkspaceName(name.to_string()));
    }
    Ok(())
}

/// Normalizes an arbitrary directory or module name into a valid workspace slug.
pub fn normalize_workspace_name(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(63));
    let mut last_dot = false;
    for ch in raw.chars() {
        if out.len() >= 63 {
            break;
        }
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_lowercase() || lower.is_ascii_digit() {
            out.push(lower);
            last_dot = false;
        } else if !out.is_empty() && matches!(lower, '.' | '_' | '-') {
            if lower == '.' && last_dot {
                continue;
            }
            out.push(lower);
            last_dot = lower == '.';
        } else if !out.is_empty() && !out.ends_with('-') {
            out.push('-');
            last_dot = false;
        }
    }
    while out.ends_with(['.', '_', '-']) {
        out.pop();
    }
    if out.is_empty() {
        "workspace".to_string()
    } else {
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_name_validation_accepts_valid_slugs_and_rejects_bad_ones() {
        for valid in ["a", "my-repo", "app_v1.2", "0-test", &"a".repeat(63)] {
            assert!(validate_workspace_name(valid).is_ok(), "{valid}");
        }
        for invalid in [
            "",
            "-lead",
            ".lead",
            "_lead",
            "Upper",
            "has space",
            "a/b",
            "a..b",
            &"a".repeat(64),
        ] {
            assert!(validate_workspace_name(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn workspace_name_normalization_produces_valid_slugs() {
        assert_eq!(normalize_workspace_name("My_App Repo!"), "my_app-repo");
        assert_eq!(normalize_workspace_name("---.."), "workspace");
        assert_eq!(normalize_workspace_name("foo..bar"), "foo.bar");
        assert!(validate_workspace_name(&normalize_workspace_name(&"X".repeat(100))).is_ok());
    }
}
