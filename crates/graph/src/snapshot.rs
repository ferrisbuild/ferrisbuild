//! Compact `GraphSnapshot` v1 schema, structural validator, and bounded `zstd` codec.

use std::collections::HashSet;
use std::io::{Read, Write};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    validate_workspace_name, GraphError, MAX_COMPRESSED_BYTES, MAX_DECOMPRESSED_BYTES, MAX_EDGES,
    MAX_NODES, SNAPSHOT_VERSION,
};

/// Default `zstd` compression level used when encoding snapshots.
pub const ZSTD_LEVEL: i32 = 3;

/// Provenance and extraction timings stored alongside a snapshot.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotMeta {
    /// Validated workspace slug (`[a-z0-9][a-z0-9._-]{0,62}`).
    pub workspace: String,
    /// Git commit SHA at extraction time, if available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    /// Git branch name at extraction time, if available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// RFC 3339 UTC timestamp when the snapshot was generated.
    pub generated_at: String,
    /// Whether `git log` history was available and indexed.
    #[serde(default)]
    pub git_available: bool,
    /// Non-fatal extraction warning (for example partial `bazel query` exit code 3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
    /// Error text when `bazel mod graph` could not be collected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modules_error: Option<String>,
    /// Wall-clock duration of `bazel query` on the client in milliseconds.
    #[serde(default)]
    pub bazel_query_ms: u64,
    /// Wall-clock duration of `git log` on the client in milliseconds.
    #[serde(default)]
    pub git_log_ms: u64,
    /// Wall-clock duration of `bazel mod graph` on the client in milliseconds.
    #[serde(default)]
    pub mod_graph_ms: u64,
}

/// One Bazel rule target with interned label ID, kind ID, and deduplicated dependency IDs.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuleEntry {
    /// Index into [`GraphSnapshot::labels`].
    pub id: u32,
    /// Index into [`GraphSnapshot::kinds`].
    pub kind: u16,
    /// Deduplicated indices into [`GraphSnapshot::labels`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deps: Vec<u32>,
    /// True when the rule carries the Bazel `deliverable` tag.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deliverable: bool,
}

/// One generated file target linked to its generating rule.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GeneratedFileEntry {
    /// Index into [`GraphSnapshot::labels`].
    pub id: u32,
    /// Index of the generating rule in [`GraphSnapshot::labels`].
    pub generating_rule: u32,
}

/// Distinct commit count attached to one source file or rule node.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChangeEntry {
    /// Index into [`GraphSnapshot::labels`].
    pub id: u32,
    /// Number of commits touching this node within the extraction window.
    pub commits: u32,
}

/// One Bzlmod module node in [`ModuleSnapshot`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ModuleNodeEntry {
    /// Display key such as `rules_rust@0.68.1` or root module name.
    pub key: String,
    /// Module name without version.
    pub name: String,
    /// Resolved module version (empty for the root module if unset).
    #[serde(default)]
    pub version: String,
}

/// Resolved Bzlmod module graph extracted from `bazel mod graph --output=json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ModuleSnapshot {
    /// Key of the root module node.
    pub root: String,
    /// Unique module nodes indexed by position (`0..nodes.len()`).
    pub nodes: Vec<ModuleNodeEntry>,
    /// Directed dependency edges `(from_idx, to_idx)` into `nodes`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<(u32, u32)>,
}

/// Compact, interned representation of a Bazel workspace dependency graph.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GraphSnapshot {
    /// Schema version; must equal [`SNAPSHOT_VERSION`].
    pub version: u32,
    /// Provenance and extraction metadata.
    pub meta: SnapshotMeta,
    /// Interned Bazel labels; position is the `node_id`.
    pub labels: Vec<String>,
    /// Interned rule classes; position is the `kind_id`.
    pub kinds: Vec<String>,
    /// Rule nodes and their direct `ruleInput` dependencies.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rules: Vec<RuleEntry>,
    /// Source file node IDs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_files: Vec<u32>,
    /// Generated file nodes linked to their generating rules.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub generated_files: Vec<GeneratedFileEntry>,
    /// Per-node commit counts from `git log`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changes: Vec<ChangeEntry>,
    /// Optional resolved Bzlmod module graph.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modules: Option<ModuleSnapshot>,
}

/// Result of encoding a [`GraphSnapshot`] with `zstd`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedSnapshot {
    /// Compressed `zstd` payload ready for `PUT /api/graphs/{workspace}`.
    pub bytes: Vec<u8>,
    /// Lowercase hex SHA-256 of `bytes`.
    pub sha256: String,
    /// Uncompressed JSON size in bytes before compression.
    pub uncompressed_bytes: usize,
}

impl GraphSnapshot {
    /// Validates version, slug, bounds, and index integrity across the entire snapshot.
    pub fn validate(&self) -> Result<(), GraphError> {
        if self.version != SNAPSHOT_VERSION {
            return Err(GraphError::UnsupportedVersion {
                found: self.version,
                expected: SNAPSHOT_VERSION,
            });
        }
        validate_workspace_name(&self.meta.workspace)?;
        if self.labels.len() > MAX_NODES {
            return Err(GraphError::TooManyNodes {
                count: self.labels.len(),
                limit: MAX_NODES,
            });
        }
        if self.kinds.len() >= u16::MAX as usize {
            return Err(GraphError::InvalidSnapshot(format!(
                "kind table size {} exceeds u16::MAX - 1",
                self.kinds.len()
            )));
        }
        let mut unique_labels = HashSet::with_capacity(self.labels.len());
        for (idx, label) in self.labels.iter().enumerate() {
            if label.is_empty() {
                return Err(GraphError::InvalidSnapshot(format!(
                    "label at index {idx} is empty"
                )));
            }
            if !unique_labels.insert(label.as_str()) {
                return Err(GraphError::InvalidSnapshot(format!(
                    "duplicate label '{label}' in snapshot"
                )));
            }
        }
        for (idx, kind) in self.kinds.iter().enumerate() {
            if kind.is_empty() {
                return Err(GraphError::InvalidSnapshot(format!(
                    "kind at index {idx} is empty"
                )));
            }
        }

        let node_count = self.labels.len();
        let kind_count = self.kinds.len();
        let mut defined = vec![false; node_count];
        let mut total_edges: usize = 0;

        for rule in &self.rules {
            let id = rule.id as usize;
            if id >= node_count {
                return Err(GraphError::InvalidSnapshot(format!(
                    "rule id {id} out of bounds ({node_count})"
                )));
            }
            if defined[id] {
                return Err(GraphError::InvalidSnapshot(format!(
                    "node id {id} declared more than once"
                )));
            }
            defined[id] = true;
            if (rule.kind as usize) >= kind_count {
                return Err(GraphError::InvalidSnapshot(format!(
                    "rule kind {} out of bounds ({kind_count})",
                    rule.kind
                )));
            }
            total_edges = total_edges.saturating_add(rule.deps.len());
            if total_edges > MAX_EDGES {
                return Err(GraphError::TooManyEdges {
                    count: total_edges,
                    limit: MAX_EDGES,
                });
            }
            for &dep in &rule.deps {
                if (dep as usize) >= node_count {
                    return Err(GraphError::InvalidSnapshot(format!(
                        "rule {id} dependency {dep} out of bounds ({node_count})"
                    )));
                }
            }
        }

        for &src in &self.source_files {
            let id = src as usize;
            if id >= node_count {
                return Err(GraphError::InvalidSnapshot(format!(
                    "source file id {id} out of bounds ({node_count})"
                )));
            }
            if defined[id] {
                return Err(GraphError::InvalidSnapshot(format!(
                    "node id {id} declared more than once"
                )));
            }
            defined[id] = true;
        }

        for gen in &self.generated_files {
            let id = gen.id as usize;
            let producer = gen.generating_rule as usize;
            if id >= node_count || producer >= node_count {
                return Err(GraphError::InvalidSnapshot(format!(
                    "generated file ({id} -> {producer}) out of bounds ({node_count})"
                )));
            }
            if defined[id] {
                return Err(GraphError::InvalidSnapshot(format!(
                    "node id {id} declared more than once"
                )));
            }
            defined[id] = true;
            total_edges = total_edges.saturating_add(1);
            if total_edges > MAX_EDGES {
                return Err(GraphError::TooManyEdges {
                    count: total_edges,
                    limit: MAX_EDGES,
                });
            }
        }

        for change in &self.changes {
            if (change.id as usize) >= node_count {
                return Err(GraphError::InvalidSnapshot(format!(
                    "change entry id {} out of bounds ({node_count})",
                    change.id
                )));
            }
        }

        if let Some(modules) = &self.modules {
            if modules.nodes.len() > MAX_NODES {
                return Err(GraphError::TooManyNodes {
                    count: modules.nodes.len(),
                    limit: MAX_NODES,
                });
            }
            total_edges = total_edges.saturating_add(modules.edges.len());
            if total_edges > MAX_EDGES {
                return Err(GraphError::TooManyEdges {
                    count: total_edges,
                    limit: MAX_EDGES,
                });
            }
            let mod_count = modules.nodes.len();
            let mut seen_keys = HashSet::with_capacity(mod_count);
            for (idx, node) in modules.nodes.iter().enumerate() {
                if node.key.is_empty() {
                    return Err(GraphError::InvalidSnapshot(format!(
                        "module node {idx} has empty key"
                    )));
                }
                if !seen_keys.insert(node.key.as_str()) {
                    return Err(GraphError::InvalidSnapshot(format!(
                        "duplicate module key '{}'",
                        node.key
                    )));
                }
            }
            for &(from, to) in &modules.edges {
                if (from as usize) >= mod_count || (to as usize) >= mod_count {
                    return Err(GraphError::InvalidSnapshot(format!(
                        "module edge ({from} -> {to}) out of bounds ({mod_count})"
                    )));
                }
            }
        }

        Ok(())
    }
}

/// Computes lowercase hex SHA-256 over `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

/// Validates and compresses a [`GraphSnapshot`] with `zstd` level [`ZSTD_LEVEL`].
pub fn encode_zstd(snapshot: &GraphSnapshot) -> Result<EncodedSnapshot, GraphError> {
    snapshot.validate()?;
    let json = serde_json::to_vec(snapshot).map_err(|e| GraphError::Codec(e.to_string()))?;
    if json.len() > MAX_DECOMPRESSED_BYTES {
        return Err(GraphError::DecompressedTooLarge {
            limit: MAX_DECOMPRESSED_BYTES,
        });
    }
    let mut encoder = zstd::stream::Encoder::new(Vec::new(), ZSTD_LEVEL)
        .map_err(|e| GraphError::Codec(e.to_string()))?;
    encoder
        .write_all(&json)
        .map_err(|e| GraphError::Codec(e.to_string()))?;
    let bytes = encoder
        .finish()
        .map_err(|e| GraphError::Codec(e.to_string()))?;
    if bytes.len() > MAX_COMPRESSED_BYTES {
        return Err(GraphError::CompressedTooLarge {
            size: bytes.len(),
            limit: MAX_COMPRESSED_BYTES,
        });
    }
    let sha256 = sha256_hex(&bytes);
    Ok(EncodedSnapshot {
        bytes,
        sha256,
        uncompressed_bytes: json.len(),
    })
}

/// Decompresses a `zstd` payload with strict zip-bomb bounds and validates the resulting snapshot.
pub fn decode_zstd(bytes: &[u8]) -> Result<GraphSnapshot, GraphError> {
    if bytes.len() > MAX_COMPRESSED_BYTES {
        return Err(GraphError::CompressedTooLarge {
            size: bytes.len(),
            limit: MAX_COMPRESSED_BYTES,
        });
    }
    let decoder =
        zstd::stream::Decoder::new(bytes).map_err(|e| GraphError::Codec(e.to_string()))?;
    let mut limited = decoder.take((MAX_DECOMPRESSED_BYTES + 1) as u64);
    let mut raw = Vec::new();
    limited
        .read_to_end(&mut raw)
        .map_err(|e| GraphError::Codec(e.to_string()))?;
    if raw.len() > MAX_DECOMPRESSED_BYTES {
        return Err(GraphError::DecompressedTooLarge {
            limit: MAX_DECOMPRESSED_BYTES,
        });
    }
    let snapshot: GraphSnapshot =
        serde_json::from_slice(&raw).map_err(|e| GraphError::Codec(e.to_string()))?;
    snapshot.validate()?;
    Ok(snapshot)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_snapshot() -> GraphSnapshot {
        GraphSnapshot {
            version: SNAPSHOT_VERSION,
            meta: SnapshotMeta {
                workspace: "sample-ws".to_string(),
                commit: Some("abc1234".to_string()),
                branch: Some("main".to_string()),
                generated_at: "2026-01-01T00:00:00Z".to_string(),
                git_available: true,
                warning: None,
                modules_error: None,
                bazel_query_ms: 100,
                git_log_ms: 50,
                mod_graph_ms: 25,
            },
            labels: vec![
                "//app:server".to_string(),
                "//lib:core".to_string(),
                "//lib:core.rs".to_string(),
                "@ext_pkg//:lib".to_string(),
            ],
            kinds: vec!["rust_binary".to_string(), "rust_library".to_string()],
            rules: vec![
                RuleEntry {
                    id: 0,
                    kind: 0,
                    deps: vec![1],
                    deliverable: false,
                },
                RuleEntry {
                    id: 1,
                    kind: 1,
                    deps: vec![2, 3],
                    deliverable: false,
                },
            ],
            source_files: vec![2],
            generated_files: vec![],
            changes: vec![
                ChangeEntry { id: 1, commits: 4 },
                ChangeEntry { id: 2, commits: 4 },
            ],
            modules: Some(ModuleSnapshot {
                root: "sample_ws".to_string(),
                nodes: vec![
                    ModuleNodeEntry {
                        key: "sample_ws".to_string(),
                        name: "sample_ws".to_string(),
                        version: String::new(),
                    },
                    ModuleNodeEntry {
                        key: "rules_rust@0.68.0".to_string(),
                        name: "rules_rust".to_string(),
                        version: "0.68.0".to_string(),
                    },
                ],
                edges: vec![(0, 1)],
            }),
        }
    }

    #[test]
    fn roundtrip_zstd_preserves_snapshot_and_sha256() {
        let snap = sample_snapshot();
        let encoded = encode_zstd(&snap).expect("encode");
        assert_eq!(encoded.sha256, sha256_hex(&encoded.bytes));
        assert!(encoded.bytes.len() < encoded.uncompressed_bytes);
        let decoded = decode_zstd(&encoded.bytes).expect("decode");
        assert_eq!(decoded, snap);
    }

    #[test]
    fn rejects_unsupported_version_and_out_of_bounds_ids() {
        let mut bad_ver = sample_snapshot();
        bad_ver.version = 99;
        assert!(matches!(
            bad_ver.validate(),
            Err(GraphError::UnsupportedVersion {
                found: 99,
                expected: 1
            })
        ));

        let mut bad_dep = sample_snapshot();
        bad_dep.rules[0].deps.push(999);
        assert!(matches!(
            bad_dep.validate(),
            Err(GraphError::InvalidSnapshot(_))
        ));

        let mut duplicate_node = sample_snapshot();
        duplicate_node.source_files.push(0);
        assert!(matches!(
            duplicate_node.validate(),
            Err(GraphError::InvalidSnapshot(_))
        ));
    }

    #[test]
    fn rejects_corrupt_zstd_and_decompressed_zip_bomb() {
        assert!(matches!(
            decode_zstd(b"not valid zstd bytes"),
            Err(GraphError::Codec(_))
        ));

        let zeros = vec![0u8; MAX_DECOMPRESSED_BYTES + 4096];
        let compressed = zstd::stream::encode_all(zeros.as_slice(), 3).expect("compress zeros");
        assert!(compressed.len() < MAX_COMPRESSED_BYTES);
        assert!(matches!(
            decode_zstd(&compressed),
            Err(GraphError::DecompressedTooLarge { .. })
        ));
    }
}
