//! Compact CSR graph index (`GraphIndex`), parallel transitive-dependent BFS,
//! Bzlmod `ModuleIndex`, memory accounting, and paginated query execution.

use std::cmp::Ordering;
use std::collections::{HashSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::query::{
    clamp_limit, GraphKind, HotspotItem, HotspotSort, HotspotTarget, HotspotsQuery,
    HotspotsResponse, NeighborsQuery, NeighborsResponse, NodeView, RootsQuery, RootsResponse,
};
use crate::snapshot::{GraphSnapshot, ModuleSnapshot, SnapshotMeta};
use crate::GraphError;

const NO_KIND: u16 = u16::MAX;
const MAX_BFS_WORKERS: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum NodeType {
    Rule = 0,
    SourceFile = 1,
    GeneratedFile = 2,
    External = 3,
}

impl NodeType {
    fn as_str(self) -> &'static str {
        match self {
            Self::Rule => "rule",
            Self::SourceFile => "source_file",
            Self::GeneratedFile => "generated_file",
            Self::External => "external",
        }
    }
}

/// Summary statistics for a loaded [`GraphIndex`], suitable for `/status` and workspace listings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphSummary {
    /// Snapshot provenance metadata.
    pub meta: SnapshotMeta,
    /// Total interned nodes in the target graph.
    pub total_nodes: usize,
    /// Number of `RULE` nodes.
    pub rule_count: usize,
    /// Number of `SOURCE_FILE` nodes.
    pub source_file_count: usize,
    /// Number of `GENERATED_FILE` nodes.
    pub generated_file_count: usize,
    /// Number of `@external` leaf nodes.
    pub external_count: usize,
    /// Total directed edges in the target graph.
    pub edge_count: usize,
    /// Number of default public entry-point roots.
    pub root_count: usize,
    /// Number of rules tagged `deliverable`.
    #[serde(default)]
    pub deliverable_count: usize,
    /// Number of `*_test` roots.
    pub test_root_count: usize,
    /// Number of Bzlmod modules, or `0` if unavailable.
    pub module_count: usize,
    /// Number of directed Bzlmod module edges, or `0` if unavailable.
    pub module_edge_count: usize,
    /// Estimated heap memory footprint of the loaded index in bytes.
    pub memory_bytes: usize,
}

/// Compact CSR index for the Bzlmod module graph (`bazel mod graph`).
#[derive(Debug, Clone)]
pub struct ModuleIndex {
    root_id: Option<u32>,
    keys: Vec<String>,
    versions: Vec<String>,
    sorted_by_key: Vec<u32>,
    fwd_offsets: Vec<u32>,
    fwd_targets: Vec<u32>,
    rev_offsets: Vec<u32>,
    rev_targets: Vec<u32>,
    transitive_dependents: Vec<u32>,
}

impl ModuleIndex {
    /// Builds a CSR [`ModuleIndex`] from a validated [`ModuleSnapshot`].
    pub fn from_snapshot(snapshot: &ModuleSnapshot) -> Self {
        let n = snapshot.nodes.len();
        let keys: Vec<String> = snapshot.nodes.iter().map(|m| m.key.clone()).collect();
        let versions: Vec<String> = snapshot.nodes.iter().map(|m| m.version.clone()).collect();
        let root_id = keys
            .iter()
            .position(|k| k == &snapshot.root)
            .map(|i| i as u32);

        let mut sorted_by_key: Vec<u32> = (0..n as u32).collect();
        sorted_by_key.sort_unstable_by(|&a, &b| keys[a as usize].cmp(&keys[b as usize]));

        let (fwd_offsets, fwd_targets, rev_offsets, rev_targets) =
            build_csr(n, &snapshot.edges, |id| keys[id as usize].as_str());
        let transitive_dependents = compute_transitive_dependents(n, &rev_offsets, &rev_targets);

        Self {
            root_id,
            keys,
            versions,
            sorted_by_key,
            fwd_offsets,
            fwd_targets,
            rev_offsets,
            rev_targets,
            transitive_dependents,
        }
    }

    /// Number of module nodes in this index.
    pub fn node_count(&self) -> usize {
        self.keys.len()
    }

    /// Number of directed module edges in this index.
    pub fn edge_count(&self) -> usize {
        self.fwd_targets.len()
    }

    /// Estimated heap memory in bytes.
    pub fn memory_bytes(&self) -> usize {
        let string_bytes: usize = self
            .keys
            .iter()
            .chain(self.versions.iter())
            .map(String::capacity)
            .sum();
        string_bytes
            + self.keys.capacity() * size_of::<String>()
            + self.versions.capacity() * size_of::<String>()
            + self.sorted_by_key.capacity() * size_of::<u32>()
            + self.fwd_offsets.capacity() * size_of::<u32>()
            + self.fwd_targets.capacity() * size_of::<u32>()
            + self.rev_offsets.capacity() * size_of::<u32>()
            + self.rev_targets.capacity() * size_of::<u32>()
            + self.transitive_dependents.capacity() * size_of::<u32>()
    }

    /// Looks up a module node ID by exact key.
    pub fn lookup(&self, key: &str) -> Option<u32> {
        self.sorted_by_key
            .binary_search_by(|&id| self.keys[id as usize].as_str().cmp(key))
            .ok()
            .map(|pos| self.sorted_by_key[pos])
    }

    fn node_view(&self, id: u32) -> NodeView {
        let idx = id as usize;
        let dep_count = self.fwd_offsets[idx + 1] - self.fwd_offsets[idx];
        let dependent_count = self.rev_offsets[idx + 1] - self.rev_offsets[idx];
        let version = &self.versions[idx];
        NodeView {
            label: self.keys[idx].clone(),
            node_type: "module".to_string(),
            kind: if version.is_empty() {
                None
            } else {
                Some(version.clone())
            },
            external: Some(id) != self.root_id,
            deliverable: false,
            dep_count,
            dependent_count,
            transitive_dependents: self.transitive_dependents[idx],
            changes: 0,
        }
    }

    fn roots(&self, query: &RootsQuery) -> RootsResponse {
        let limit = clamp_limit(query.limit);
        let q_lower = query
            .q
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);

        let candidates: Vec<u32> = if let Some(root) = self.root_id {
            if q_lower.is_some() {
                self.sorted_by_key.clone()
            } else {
                vec![root]
            }
        } else {
            self.sorted_by_key.clone()
        };

        let matching: Vec<u32> = candidates
            .into_iter()
            .filter(|&id| {
                if let Some(needle) = &q_lower {
                    contains_ascii_ci(&self.keys[id as usize], needle)
                } else {
                    true
                }
            })
            .collect();

        let total = matching.len();
        let items = matching
            .into_iter()
            .skip(query.offset)
            .take(limit)
            .map(|id| self.node_view(id))
            .collect();
        RootsResponse {
            items,
            total,
            offset: query.offset,
            limit,
            fallback_used: false,
        }
    }

    fn neighbors(
        &self,
        query: &NeighborsQuery,
        forward: bool,
    ) -> Result<NeighborsResponse, GraphError> {
        let id = self
            .lookup(&query.label)
            .ok_or_else(|| GraphError::NotFound(format!("unknown module '{}'", query.label)))?;
        let idx = id as usize;
        let slice = if forward {
            &self.fwd_targets[self.fwd_offsets[idx] as usize..self.fwd_offsets[idx + 1] as usize]
        } else {
            &self.rev_targets[self.rev_offsets[idx] as usize..self.rev_offsets[idx + 1] as usize]
        };
        let limit = clamp_limit(query.limit);
        let total = slice.len();
        let items = slice
            .iter()
            .copied()
            .skip(query.offset)
            .take(limit)
            .map(|neighbor| self.node_view(neighbor))
            .collect();
        Ok(NeighborsResponse {
            focus: self.node_view(id),
            items,
            total,
            offset: query.offset,
            limit,
        })
    }
}

/// Compact in-memory CSR index for a Bazel workspace dependency graph.
#[derive(Debug, Clone)]
pub struct GraphIndex {
    meta: SnapshotMeta,
    label_arena: String,
    label_spans: Vec<(u32, u32)>,
    kinds: Vec<String>,
    node_types: Vec<NodeType>,
    kind_ids: Vec<u16>,
    changes: Vec<u32>,
    sorted_by_label: Vec<u32>,
    fwd_offsets: Vec<u32>,
    fwd_targets: Vec<u32>,
    rev_offsets: Vec<u32>,
    rev_targets: Vec<u32>,
    transitive_dependents: Vec<u32>,
    public_roots: Vec<u32>,
    roots_fallback_used: bool,
    deliverable_roots: Vec<u32>,
    deliverable_ids: Vec<u32>,
    test_roots: Vec<u32>,
    targets_by_dependents: Vec<u32>,
    targets_by_changes: Vec<u32>,
    files_by_dependents: Vec<u32>,
    files_by_changes: Vec<u32>,
    rule_count: usize,
    source_file_count: usize,
    generated_file_count: usize,
    external_count: usize,
    modules: Option<ModuleIndex>,
}

impl GraphIndex {
    /// Builds a [`GraphIndex`] from a [`GraphSnapshot`], validating invariants and computing
    /// CSR adjacency plus parallel reverse-BFS transitive dependents.
    pub fn from_snapshot(snapshot: &GraphSnapshot) -> Result<Self, GraphError> {
        snapshot.validate()?;
        let n = snapshot.labels.len();

        let total_label_bytes: usize = snapshot.labels.iter().map(String::len).sum();
        let mut label_arena = String::with_capacity(total_label_bytes);
        let mut label_spans = Vec::with_capacity(n);
        for label in &snapshot.labels {
            let start = u32::try_from(label_arena.len()).map_err(|_| {
                GraphError::InvalidSnapshot("label arena exceeds u32 byte offset".to_string())
            })?;
            let len = u32::try_from(label.len()).map_err(|_| {
                GraphError::InvalidSnapshot("label exceeds u32 byte length".to_string())
            })?;
            label_arena.push_str(label);
            label_spans.push((start, len));
        }

        let mut node_types = vec![NodeType::External; n];
        let mut kind_ids = vec![NO_KIND; n];
        let mut deliverable_ids: Vec<u32> = Vec::new();
        for rule in &snapshot.rules {
            let idx = rule.id as usize;
            node_types[idx] = NodeType::Rule;
            kind_ids[idx] = rule.kind;
            if rule.deliverable {
                deliverable_ids.push(rule.id);
            }
        }
        deliverable_ids.sort_unstable();
        for &src in &snapshot.source_files {
            node_types[src as usize] = NodeType::SourceFile;
        }
        for gen in &snapshot.generated_files {
            node_types[gen.id as usize] = NodeType::GeneratedFile;
        }

        let mut changes = vec![0u32; n];
        for entry in &snapshot.changes {
            changes[entry.id as usize] = entry.commits;
        }

        let mut raw_edges: Vec<(u32, u32)> = Vec::new();
        for rule in &snapshot.rules {
            for &dep in &rule.deps {
                if dep != rule.id {
                    raw_edges.push((rule.id, dep));
                }
            }
        }
        for gen in &snapshot.generated_files {
            if gen.id != gen.generating_rule {
                raw_edges.push((gen.id, gen.generating_rule));
            }
        }

        let span_str = |id: u32| -> &str {
            let (start, len) = label_spans[id as usize];
            &label_arena[start as usize..(start + len) as usize]
        };

        let mut sorted_by_label: Vec<u32> = (0..n as u32).collect();
        sorted_by_label.sort_unstable_by(|&a, &b| span_str(a).cmp(span_str(b)));

        let (fwd_offsets, fwd_targets, rev_offsets, rev_targets) =
            build_csr(n, &raw_edges, span_str);
        let transitive_dependents = compute_transitive_dependents(n, &rev_offsets, &rev_targets);

        let mut primary_roots: Vec<u32> = Vec::new();
        let mut fallback_roots: Vec<u32> = Vec::new();
        let mut deliverable_roots: Vec<u32> = Vec::with_capacity(deliverable_ids.len());
        let mut test_roots: Vec<u32> = Vec::new();

        for &id in &sorted_by_label {
            let idx = id as usize;
            if node_types[idx] != NodeType::Rule {
                continue;
            }
            let is_deliverable = deliverable_ids.binary_search(&id).is_ok();
            if is_deliverable {
                deliverable_roots.push(id);
            }
            let kind = &snapshot.kinds[kind_ids[idx] as usize];
            if kind.starts_with('_') {
                continue;
            }
            if is_test_kind(kind) {
                test_roots.push(id);
            } else if is_deliverable || is_entry_point_kind(kind) {
                primary_roots.push(id);
            } else if rev_offsets[idx + 1] == rev_offsets[idx] {
                fallback_roots.push(id);
            }
        }

        let (public_roots, roots_fallback_used) = if !primary_roots.is_empty() {
            (primary_roots, false)
        } else {
            (fallback_roots, true)
        };

        let mut rule_count = 0usize;
        let mut source_file_count = 0usize;
        let mut generated_file_count = 0usize;
        let mut external_count = 0usize;
        let mut target_ids: Vec<u32> = Vec::new();
        let mut file_ids: Vec<u32> = Vec::new();

        for id in 0..n as u32 {
            match node_types[id as usize] {
                NodeType::Rule => {
                    rule_count += 1;
                    target_ids.push(id);
                }
                NodeType::External => {
                    external_count += 1;
                    target_ids.push(id);
                }
                NodeType::SourceFile => {
                    source_file_count += 1;
                    file_ids.push(id);
                }
                NodeType::GeneratedFile => {
                    generated_file_count += 1;
                }
            }
        }

        let cmp_by_dependents = |&a: &u32, &b: &u32| -> Ordering {
            let ai = a as usize;
            let bi = b as usize;
            let a_direct = rev_offsets[ai + 1] - rev_offsets[ai];
            let b_direct = rev_offsets[bi + 1] - rev_offsets[bi];
            transitive_dependents[bi]
                .cmp(&transitive_dependents[ai])
                .then_with(|| b_direct.cmp(&a_direct))
                .then_with(|| span_str(a).cmp(span_str(b)))
        };

        let cmp_by_changes = |&a: &u32, &b: &u32| -> Ordering {
            let ai = a as usize;
            let bi = b as usize;
            changes[bi]
                .cmp(&changes[ai])
                .then_with(|| transitive_dependents[bi].cmp(&transitive_dependents[ai]))
                .then_with(|| span_str(a).cmp(span_str(b)))
        };

        let mut targets_by_dependents = target_ids.clone();
        targets_by_dependents.sort_unstable_by(cmp_by_dependents);

        let mut targets_by_changes = target_ids;
        targets_by_changes.sort_unstable_by(cmp_by_changes);

        let mut files_by_dependents = file_ids.clone();
        files_by_dependents.sort_unstable_by(cmp_by_dependents);

        let mut files_by_changes = file_ids;
        files_by_changes.sort_unstable_by(cmp_by_changes);

        let modules = snapshot.modules.as_ref().map(ModuleIndex::from_snapshot);

        Ok(Self {
            meta: snapshot.meta.clone(),
            label_arena,
            label_spans,
            kinds: snapshot.kinds.clone(),
            node_types,
            kind_ids,
            changes,
            sorted_by_label,
            fwd_offsets,
            fwd_targets,
            rev_offsets,
            rev_targets,
            transitive_dependents,
            public_roots,
            roots_fallback_used,
            deliverable_roots,
            deliverable_ids,
            test_roots,
            targets_by_dependents,
            targets_by_changes,
            files_by_dependents,
            files_by_changes,
            rule_count,
            source_file_count,
            generated_file_count,
            external_count,
            modules,
        })
    }

    /// Returns the snapshot provenance metadata.
    pub fn meta(&self) -> &SnapshotMeta {
        &self.meta
    }

    /// Returns the label string for `id`.
    pub fn label(&self, id: u32) -> &str {
        let (start, len) = self.label_spans[id as usize];
        &self.label_arena[start as usize..(start + len) as usize]
    }

    /// Iterates over every snapshot node ID without exposing the CSR vectors.
    pub fn node_ids(&self) -> impl Iterator<Item = u32> + '_ {
        0..self.label_spans.len() as u32
    }

    /// Looks up a target node ID by exact Bazel label in $O(\log N)$ time.
    pub fn lookup_label(&self, label: &str) -> Option<u32> {
        self.sorted_by_label
            .binary_search_by(|&id| self.label(id).cmp(label))
            .ok()
            .map(|pos| self.sorted_by_label[pos])
    }

    /// Returns the full dependency closure of `roots` without exposing the CSR storage.
    pub fn dependency_closure(
        &self,
        roots: &[u32],
        limits: crate::TraversalLimits,
    ) -> Result<crate::GraphSubgraph, GraphError> {
        let mut visited = HashSet::with_capacity(roots.len().min(limits.max_nodes));
        let mut nodes = Vec::with_capacity(visited.capacity());
        let mut queue = VecDeque::with_capacity(roots.len().min(limits.max_nodes));
        let mut edges = Vec::with_capacity(limits.max_edges.min(1024));
        for &root in roots {
            if root as usize >= self.label_spans.len() {
                return Err(GraphError::NotFound(format!("unknown node id {root}")));
            }
            if visited.contains(&root) {
                continue;
            }
            if visited.len() >= limits.max_nodes {
                return Err(GraphError::TraversalLimit {
                    resource: "nodes",
                    limit: limits.max_nodes,
                });
            }
            visited.insert(root);
            nodes.push(root);
            queue.push_back(root);
        }
        while let Some(node) = queue.pop_front() {
            let idx = node as usize;
            let start = self.fwd_offsets[idx] as usize;
            let end = self.fwd_offsets[idx + 1] as usize;
            for &dependency in &self.fwd_targets[start..end] {
                if edges.len() >= limits.max_edges {
                    return Err(GraphError::TraversalLimit {
                        resource: "edges",
                        limit: limits.max_edges,
                    });
                }
                edges.push((node, dependency));
                if visited.contains(&dependency) {
                    continue;
                }
                if visited.len() >= limits.max_nodes {
                    return Err(GraphError::TraversalLimit {
                        resource: "nodes",
                        limit: limits.max_nodes,
                    });
                }
                visited.insert(dependency);
                nodes.push(dependency);
                queue.push_back(dependency);
            }
        }
        Ok(crate::GraphSubgraph { nodes, edges })
    }

    /// Returns the estimated heap footprint of this index in bytes (used for LRU eviction).
    pub fn memory_bytes(&self) -> usize {
        let kinds_bytes: usize = self.kinds.iter().map(String::capacity).sum();
        let base = self.label_arena.capacity()
            + self.label_spans.capacity() * size_of::<(u32, u32)>()
            + kinds_bytes
            + self.kinds.capacity() * size_of::<String>()
            + self.node_types.capacity() * size_of::<NodeType>()
            + self.kind_ids.capacity() * size_of::<u16>()
            + self.changes.capacity() * size_of::<u32>()
            + self.sorted_by_label.capacity() * size_of::<u32>()
            + self.fwd_offsets.capacity() * size_of::<u32>()
            + self.fwd_targets.capacity() * size_of::<u32>()
            + self.rev_offsets.capacity() * size_of::<u32>()
            + self.rev_targets.capacity() * size_of::<u32>()
            + self.transitive_dependents.capacity() * size_of::<u32>()
            + self.public_roots.capacity() * size_of::<u32>()
            + self.deliverable_roots.capacity() * size_of::<u32>()
            + self.deliverable_ids.capacity() * size_of::<u32>()
            + self.test_roots.capacity() * size_of::<u32>()
            + self.targets_by_dependents.capacity() * size_of::<u32>()
            + self.targets_by_changes.capacity() * size_of::<u32>()
            + self.files_by_dependents.capacity() * size_of::<u32>()
            + self.files_by_changes.capacity() * size_of::<u32>();
        base + self.modules.as_ref().map_or(0, ModuleIndex::memory_bytes)
    }

    /// Returns aggregate counts and metadata for `/status`.
    pub fn summary(&self) -> GraphSummary {
        GraphSummary {
            meta: self.meta.clone(),
            total_nodes: self.label_spans.len(),
            rule_count: self.rule_count,
            source_file_count: self.source_file_count,
            generated_file_count: self.generated_file_count,
            external_count: self.external_count,
            edge_count: self.fwd_targets.len(),
            root_count: self.public_roots.len(),
            deliverable_count: self.deliverable_roots.len(),
            test_root_count: self.test_roots.len(),
            module_count: self.modules.as_ref().map_or(0, ModuleIndex::node_count),
            module_edge_count: self.modules.as_ref().map_or(0, ModuleIndex::edge_count),
            memory_bytes: self.memory_bytes(),
        }
    }

    /// Returns a paginated list of entry-point roots for targets or Bzlmod modules.
    pub fn roots(&self, query: &RootsQuery) -> Result<RootsResponse, GraphError> {
        if query.graph == GraphKind::Modules {
            let modules = self.modules.as_ref().ok_or_else(|| {
                GraphError::NotFound(
                    self.meta
                        .modules_error
                        .clone()
                        .unwrap_or_else(|| "module graph is not available".to_string()),
                )
            })?;
            return Ok(modules.roots(query));
        }

        let limit = clamp_limit(query.limit);
        let q_lower = query
            .q
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);

        let base_roots: &[u32] = if query.deliverables {
            &self.deliverable_roots
        } else {
            &self.public_roots
        };

        let mut merged: Vec<u32> = if query.tests {
            let mut combined = Vec::with_capacity(base_roots.len() + self.test_roots.len());
            combined.extend_from_slice(base_roots);
            combined.extend_from_slice(&self.test_roots);
            combined.sort_unstable_by(|&a, &b| self.label(a).cmp(self.label(b)));
            combined.dedup();
            combined
        } else {
            base_roots.to_vec()
        };

        if let Some(needle) = &q_lower {
            merged.retain(|&id| self.matches_query(id, needle));
        }

        let total = merged.len();
        let items = merged
            .into_iter()
            .skip(query.offset)
            .take(limit)
            .map(|id| self.node_view(id))
            .collect();

        Ok(RootsResponse {
            items,
            total,
            offset: query.offset,
            limit,
            fallback_used: !query.deliverables && self.roots_fallback_used,
        })
    }

    /// Returns direct outgoing dependencies (`children`) of `query.label`.
    pub fn children(&self, query: &NeighborsQuery) -> Result<NeighborsResponse, GraphError> {
        self.neighbors(query, true)
    }

    /// Returns direct incoming dependents (`parents` / used-by) of `query.label`.
    pub fn parents(&self, query: &NeighborsQuery) -> Result<NeighborsResponse, GraphError> {
        self.neighbors(query, false)
    }

    /// Returns paginated hotspot rankings preserving 1-based global rank under search `q`.
    pub fn hotspots(&self, query: &HotspotsQuery) -> HotspotsResponse {
        let limit = clamp_limit(query.limit);
        let q_lower = query
            .q
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);

        let ranking: &[u32] = match (query.of, query.sort) {
            (HotspotTarget::Targets, HotspotSort::Dependents) => &self.targets_by_dependents,
            (HotspotTarget::Targets, HotspotSort::Changes) => &self.targets_by_changes,
            (HotspotTarget::Files, HotspotSort::Dependents) => &self.files_by_dependents,
            (HotspotTarget::Files, HotspotSort::Changes) => &self.files_by_changes,
        };

        let dep_ranking: &[u32] = match query.of {
            HotspotTarget::Targets => &self.targets_by_dependents,
            HotspotTarget::Files => &self.files_by_dependents,
        };
        let change_ranking: &[u32] = match query.of {
            HotspotTarget::Targets => &self.targets_by_changes,
            HotspotTarget::Files => &self.files_by_changes,
        };

        let include_node = |id: u32| -> bool {
            query.of == HotspotTarget::Files
                || query.external
                || self.node_types[id as usize] != NodeType::External
        };

        let max_transitive_dependents = dep_ranking
            .iter()
            .copied()
            .find(|&id| include_node(id))
            .map_or(0, |id| self.transitive_dependents[id as usize]);
        let max_changes = change_ranking
            .iter()
            .copied()
            .find(|&id| include_node(id))
            .map_or(0, |id| self.changes[id as usize]);

        let mut global_rank = 0usize;
        let mut total = 0usize;
        let mut items = Vec::with_capacity(limit.min(ranking.len()));

        for &id in ranking {
            if !include_node(id) {
                continue;
            }
            global_rank += 1;
            if let Some(needle) = &q_lower {
                if !self.matches_query(id, needle) {
                    continue;
                }
            }
            if total >= query.offset && items.len() < limit {
                let idx = id as usize;
                let direct_dependents = self.rev_offsets[idx + 1] - self.rev_offsets[idx];
                items.push(HotspotItem {
                    rank: global_rank,
                    label: self.label(id).to_string(),
                    node_type: self.node_types[idx].as_str().to_string(),
                    kind: self.kind_of(id).map(str::to_string),
                    external: self.is_external(id),
                    direct_dependents,
                    transitive_dependents: self.transitive_dependents[idx],
                    changes: self.changes[idx],
                });
            }
            total += 1;
        }

        HotspotsResponse {
            items,
            total,
            offset: query.offset,
            limit,
            max_transitive_dependents,
            max_changes,
            git_available: self.meta.git_available,
        }
    }

    fn neighbors(
        &self,
        query: &NeighborsQuery,
        forward: bool,
    ) -> Result<NeighborsResponse, GraphError> {
        if query.graph == GraphKind::Modules {
            let modules = self.modules.as_ref().ok_or_else(|| {
                GraphError::NotFound(
                    self.meta
                        .modules_error
                        .clone()
                        .unwrap_or_else(|| "module graph is not available".to_string()),
                )
            })?;
            return modules.neighbors(query, forward);
        }

        let id = self
            .lookup_label(&query.label)
            .ok_or_else(|| GraphError::NotFound(format!("unknown label '{}'", query.label)))?;
        let idx = id as usize;
        let slice = if forward {
            &self.fwd_targets[self.fwd_offsets[idx] as usize..self.fwd_offsets[idx + 1] as usize]
        } else {
            &self.rev_targets[self.rev_offsets[idx] as usize..self.rev_offsets[idx + 1] as usize]
        };

        let limit = clamp_limit(query.limit);
        let mut total = 0usize;
        let mut items = Vec::with_capacity(limit.min(slice.len()));
        for &neighbor in slice {
            if !query.external && self.is_external(neighbor) {
                continue;
            }
            if total >= query.offset && items.len() < limit {
                items.push(self.node_view(neighbor));
            }
            total += 1;
        }

        Ok(NeighborsResponse {
            focus: self.node_view(id),
            items,
            total,
            offset: query.offset,
            limit,
        })
    }

    fn kind_of(&self, id: u32) -> Option<&str> {
        let kid = self.kind_ids[id as usize];
        if kid == NO_KIND {
            None
        } else {
            Some(self.kinds[kid as usize].as_str())
        }
    }

    fn is_external(&self, id: u32) -> bool {
        self.node_types[id as usize] == NodeType::External || self.label(id).starts_with('@')
    }

    fn matches_query(&self, id: u32, needle_lower: &str) -> bool {
        if contains_ascii_ci(self.label(id), needle_lower) {
            return true;
        }
        if let Some(kind) = self.kind_of(id) {
            return contains_ascii_ci(kind, needle_lower);
        }
        false
    }

    pub fn node_view(&self, id: u32) -> NodeView {
        let idx = id as usize;
        let dep_count = self.fwd_offsets[idx + 1] - self.fwd_offsets[idx];
        let dependent_count = self.rev_offsets[idx + 1] - self.rev_offsets[idx];
        NodeView {
            label: self.label(id).to_string(),
            node_type: self.node_types[idx].as_str().to_string(),
            kind: self.kind_of(id).map(str::to_string),
            external: self.is_external(id),
            deliverable: self.deliverable_ids.binary_search(&id).is_ok(),
            dep_count,
            dependent_count,
            transitive_dependents: self.transitive_dependents[idx],
            changes: self.changes[idx],
        }
    }
}

fn is_entry_point_kind(kind: &str) -> bool {
    kind.ends_with("_binary") || kind.ends_with("_application") || kind == "oci_image"
}

fn is_test_kind(kind: &str) -> bool {
    kind.ends_with("_test")
}

fn contains_ascii_ci(haystack: &str, needle_lower: &str) -> bool {
    if needle_lower.is_empty() {
        return true;
    }
    let h = haystack.as_bytes();
    let n = needle_lower.as_bytes();
    if n.len() > h.len() {
        return false;
    }
    h.windows(n.len()).any(|window| {
        window
            .iter()
            .zip(n)
            .all(|(&a, &b)| a.to_ascii_lowercase() == b)
    })
}

fn build_csr<'a, F>(
    node_count: usize,
    edges: &[(u32, u32)],
    label_of: F,
) -> (Vec<u32>, Vec<u32>, Vec<u32>, Vec<u32>)
where
    F: Fn(u32) -> &'a str,
{
    let mut unique_edges: Vec<(u32, u32)> =
        edges.iter().copied().filter(|&(u, v)| u != v).collect();
    unique_edges.sort_unstable();
    unique_edges.dedup();

    let mut fwd_counts = vec![0u32; node_count];
    let mut rev_counts = vec![0u32; node_count];
    for &(u, v) in &unique_edges {
        fwd_counts[u as usize] += 1;
        rev_counts[v as usize] += 1;
    }

    let mut fwd_offsets = vec![0u32; node_count + 1];
    let mut rev_offsets = vec![0u32; node_count + 1];
    for i in 0..node_count {
        fwd_offsets[i + 1] = fwd_offsets[i] + fwd_counts[i];
        rev_offsets[i + 1] = rev_offsets[i] + rev_counts[i];
    }

    let mut fwd_cursor = fwd_offsets[..node_count].to_vec();
    let mut rev_cursor = rev_offsets[..node_count].to_vec();
    let mut fwd_targets = vec![0u32; unique_edges.len()];
    let mut rev_targets = vec![0u32; unique_edges.len()];

    for &(u, v) in &unique_edges {
        let fi = fwd_cursor[u as usize] as usize;
        fwd_targets[fi] = v;
        fwd_cursor[u as usize] += 1;

        let ri = rev_cursor[v as usize] as usize;
        rev_targets[ri] = u;
        rev_cursor[v as usize] += 1;
    }

    for i in 0..node_count {
        let f_start = fwd_offsets[i] as usize;
        let f_end = fwd_offsets[i + 1] as usize;
        fwd_targets[f_start..f_end].sort_unstable_by(|&a, &b| label_of(a).cmp(label_of(b)));

        let r_start = rev_offsets[i] as usize;
        let r_end = rev_offsets[i + 1] as usize;
        rev_targets[r_start..r_end].sort_unstable_by(|&a, &b| label_of(a).cmp(label_of(b)));
    }

    (fwd_offsets, fwd_targets, rev_offsets, rev_targets)
}

fn compute_transitive_dependents(
    node_count: usize,
    rev_offsets: &[u32],
    rev_targets: &[u32],
) -> Vec<u32> {
    if node_count == 0 {
        return Vec::new();
    }
    let workers = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
        .clamp(1, MAX_BFS_WORKERS)
        .min(node_count);

    if workers == 1 || node_count < 256 {
        let mut out = vec![0u32; node_count];
        run_bfs_range(0, &mut out, node_count, rev_offsets, rev_targets);
        return out;
    }

    let mut out = vec![0u32; node_count];
    let chunk_size = node_count.div_ceil(workers);
    std::thread::scope(|scope| {
        for (chunk_idx, slice) in out.chunks_mut(chunk_size).enumerate() {
            let start = chunk_idx * chunk_size;
            scope.spawn(move || {
                run_bfs_range(start, slice, node_count, rev_offsets, rev_targets);
            });
        }
    });
    out
}

fn run_bfs_range(
    start: usize,
    out: &mut [u32],
    node_count: usize,
    rev_offsets: &[u32],
    rev_targets: &[u32],
) {
    let mut visited_epoch = vec![0u32; node_count];
    let mut queue: VecDeque<u32> = VecDeque::with_capacity(64);
    let mut epoch: u32 = 0;

    for (local_idx, slot) in out.iter_mut().enumerate() {
        let root = start + local_idx;
        let r_start = rev_offsets[root] as usize;
        let r_end = rev_offsets[root + 1] as usize;
        if r_start == r_end {
            *slot = 0;
            continue;
        }
        epoch = epoch.wrapping_add(1);
        if epoch == 0 {
            visited_epoch.fill(0);
            epoch = 1;
        }
        visited_epoch[root] = epoch;
        queue.clear();
        let mut count: u32 = 0;
        for &parent in &rev_targets[r_start..r_end] {
            let p_idx = parent as usize;
            if visited_epoch[p_idx] != epoch {
                visited_epoch[p_idx] = epoch;
                queue.push_back(parent);
                count += 1;
            }
        }
        while let Some(curr) = queue.pop_front() {
            let ci = curr as usize;
            let cs = rev_offsets[ci] as usize;
            let ce = rev_offsets[ci + 1] as usize;
            for &parent in &rev_targets[cs..ce] {
                let p_idx = parent as usize;
                if visited_epoch[p_idx] != epoch {
                    visited_epoch[p_idx] = epoch;
                    queue.push_back(parent);
                    count += 1;
                }
            }
        }
        *slot = count;
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;
    use crate::parsers::{build_snapshot, parse_bazel_query, parse_git_log, parse_mod_graph};

    fn sample_meta() -> SnapshotMeta {
        SnapshotMeta {
            workspace: "acme-mono".to_string(),
            commit: Some("deadbeef".to_string()),
            branch: Some("main".to_string()),
            generated_at: "2026-01-01T00:00:00Z".to_string(),
            git_available: true,
            warning: None,
            modules_error: None,
            bazel_query_ms: 12,
            git_log_ms: 8,
            mod_graph_ms: 5,
        }
    }

    fn build_sample_index() -> GraphIndex {
        let query = r#"
{"type":"SOURCE_FILE","sourceFile":{"name":"//core:util.rs"}}
{"type":"SOURCE_FILE","sourceFile":{"name":"//api:handler.rs"}}
{"type":"SOURCE_FILE","sourceFile":{"name":"//app:main.rs"}}
{"type":"GENERATED_FILE","generatedFile":{"name":"//proto:wire.rs","generatingRule":"//proto:gen"}}
{"type":"RULE","rule":{"name":"//proto:gen","ruleClass":"genrule","ruleInput":[]}}
{"type":"RULE","rule":{"name":"//core:util","ruleClass":"rust_library","ruleInput":["//core:util.rs","//proto:wire.rs","@crates//:serde"]}}
{"type":"RULE","rule":{"name":"//api:handler","ruleClass":"rust_library","ruleInput":["//api:handler.rs","//core:util"]}}
{"type":"RULE","rule":{"name":"//app:server","ruleClass":"rust_binary","ruleInput":["//app:main.rs","//api:handler"]}}
{"type":"RULE","rule":{"name":"//app:server_test","ruleClass":"rust_test","ruleInput":["//api:handler"]}}
{"type":"RULE","rule":{"name":"//internal:helper","ruleClass":"_internal_rule","ruleInput":[]}}
"#;
        let git = "\
___COMMIT___
core/util.rs
___COMMIT___
core/util.rs
api/handler.rs
___COMMIT___
api/handler.rs
";
        let mods = br#"{
            "key": "<root>",
            "name": "acme_mono",
            "version": "",
            "dependencies": [
                {
                    "key": "rules_rust@0.68.0",
                    "name": "rules_rust",
                    "version": "0.68.0",
                    "dependencies": [
                        {"key": "platforms@1.0.0", "name": "platforms", "version": "1.0.0"}
                    ]
                }
            ]
        }"#;
        let parsed = parse_bazel_query(Cursor::new(query)).expect("parse query");
        let changes = parse_git_log(Cursor::new(git), &parsed).expect("parse git");
        let modules = parse_mod_graph(mods).expect("parse mods");
        let snapshot =
            build_snapshot(parsed, changes, Some(modules), sample_meta()).expect("build snapshot");
        GraphIndex::from_snapshot(&snapshot).expect("build index")
    }

    #[test]
    fn dependency_closure_covers_a_dag_once_and_honors_defaults() {
        let index = build_sample_index();
        let root = index.lookup_label("//app:server").unwrap();
        let subgraph = index
            .dependency_closure(&[root], crate::TraversalLimits::default())
            .expect("complete closure");
        let mut labels: Vec<&str> = subgraph.nodes.iter().map(|&id| index.label(id)).collect();
        assert_eq!(labels[0], "//app:server");
        labels.sort_unstable();
        assert_eq!(
            labels,
            vec![
                "//api:handler",
                "//api:handler.rs",
                "//app:main.rs",
                "//app:server",
                "//core:util",
                "//core:util.rs",
                "//proto:gen",
                "//proto:wire.rs",
                "@crates//:serde",
            ]
        );
        assert_eq!(subgraph.edges.len(), 8);
        assert_eq!(crate::TraversalLimits::default().max_nodes, 50_000);
        assert_eq!(crate::TraversalLimits::default().max_edges, 200_000);

        let disconnected = index.lookup_label("//internal:helper").unwrap();
        let only_root = index
            .dependency_closure(&[disconnected], crate::TraversalLimits::default())
            .unwrap();
        assert_eq!(only_root.nodes, vec![disconnected]);
        assert!(only_root.edges.is_empty());
        let empty = index
            .dependency_closure(&[], crate::TraversalLimits::default())
            .unwrap();
        assert!(empty.nodes.is_empty() && empty.edges.is_empty());
        assert!(matches!(
            index.dependency_closure(&[u32::MAX], crate::TraversalLimits::default()),
            Err(GraphError::NotFound(_))
        ));
    }

    #[test]
    fn dependency_closure_deduplicates_diamonds_and_stops_at_limits() {
        let query = r#"
{"type":"RULE","rule":{"name":"//diamond:top","ruleClass":"rust_library","ruleInput":["//diamond:left","//diamond:right"]}}
{"type":"RULE","rule":{"name":"//diamond:left","ruleClass":"rust_library","ruleInput":["//diamond:shared"]}}
{"type":"RULE","rule":{"name":"//diamond:right","ruleClass":"rust_library","ruleInput":["//diamond:shared"]}}
{"type":"RULE","rule":{"name":"//diamond:shared","ruleClass":"rust_library","ruleInput":["//diamond:leaf"]}}
{"type":"RULE","rule":{"name":"//diamond:leaf","ruleClass":"rust_library","ruleInput":[]}}
"#;
        let parsed = parse_bazel_query(Cursor::new(query)).expect("parse diamond");
        let snapshot =
            build_snapshot(parsed, vec![], None, sample_meta()).expect("diamond snapshot");
        let index = GraphIndex::from_snapshot(&snapshot).expect("diamond index");
        let top = index.lookup_label("//diamond:top").unwrap();
        let closure = index
            .dependency_closure(&[top], crate::TraversalLimits::default())
            .expect("diamond closure");
        assert_eq!(closure.nodes.len(), 5);
        assert_eq!(closure.edges.len(), 5);

        let sample = build_sample_index();
        let root = sample.lookup_label("//app:server").unwrap();
        assert!(matches!(
            sample.dependency_closure(
                &[root],
                crate::TraversalLimits {
                    max_nodes: 2,
                    max_edges: 200_000,
                }
            ),
            Err(GraphError::TraversalLimit {
                resource: "nodes",
                limit: 2
            })
        ));
        assert!(matches!(
            sample.dependency_closure(
                &[root],
                crate::TraversalLimits {
                    max_nodes: 50_000,
                    max_edges: 3,
                }
            ),
            Err(GraphError::TraversalLimit {
                resource: "edges",
                limit: 3
            })
        ));
    }

    #[test]
    fn roots_returns_public_entry_points_and_includes_tests_when_requested() {
        let index = build_sample_index();
        let default_roots = index.roots(&RootsQuery::default()).expect("roots");
        assert!(!default_roots.fallback_used);
        assert_eq!(default_roots.total, 1);
        assert_eq!(default_roots.items[0].label, "//app:server");

        let with_tests = index
            .roots(&RootsQuery {
                tests: true,
                ..RootsQuery::default()
            })
            .expect("roots with tests");
        assert_eq!(with_tests.total, 2);
        assert_eq!(
            with_tests
                .items
                .iter()
                .map(|n| n.label.as_str())
                .collect::<Vec<_>>(),
            vec!["//app:server", "//app:server_test"]
        );
    }

    #[test]
    fn roots_falls_back_to_zero_parent_public_rules_when_workspace_has_no_binaries() {
        let query = r#"
{"type":"RULE","rule":{"name":"//lib:leaf","ruleClass":"rust_library","ruleInput":[]}}
{"type":"RULE","rule":{"name":"//lib:top","ruleClass":"rust_library","ruleInput":["//lib:leaf"]}}
{"type":"RULE","rule":{"name":"//lib:priv","ruleClass":"_hidden_rule","ruleInput":[]}}
"#;
        let parsed = parse_bazel_query(Cursor::new(query)).expect("parse query");
        let snap = build_snapshot(parsed, vec![], None, sample_meta()).expect("snapshot");
        let index = GraphIndex::from_snapshot(&snap).expect("index");
        let roots = index.roots(&RootsQuery::default()).expect("roots");
        assert!(roots.fallback_used);
        assert_eq!(roots.total, 1);
        assert_eq!(roots.items[0].label, "//lib:top");
    }

    #[test]
    fn children_and_parents_paginate_and_filter_external() {
        let index = build_sample_index();
        let all_deps = index
            .children(&NeighborsQuery::for_label("//core:util"))
            .expect("children");
        assert_eq!(all_deps.total, 3);
        assert_eq!(
            all_deps
                .items
                .iter()
                .map(|n| n.label.as_str())
                .collect::<Vec<_>>(),
            vec!["//core:util.rs", "//proto:wire.rs", "@crates//:serde"]
        );

        let no_ext = index
            .children(&NeighborsQuery {
                external: false,
                ..NeighborsQuery::for_label("//core:util")
            })
            .expect("children without external");
        assert_eq!(no_ext.total, 2);
        assert!(no_ext.items.iter().all(|n| !n.external));

        let parents = index
            .parents(&NeighborsQuery::for_label("//api:handler"))
            .expect("parents");
        assert_eq!(parents.total, 2);
        assert_eq!(
            parents
                .items
                .iter()
                .map(|n| n.label.as_str())
                .collect::<Vec<_>>(),
            vec!["//app:server", "//app:server_test"]
        );
    }

    #[test]
    fn transitive_dependents_flow_through_generated_files_and_hotspots_preserve_global_rank() {
        let index = build_sample_index();
        let gen_id = index.lookup_label("//proto:gen").expect("gen");
        let gen_parents = index
            .parents(&NeighborsQuery::for_label("//proto:gen"))
            .expect("gen parents");
        assert_eq!(gen_parents.focus.transitive_dependents, 5);
        assert_eq!(index.transitive_dependents[gen_id as usize], 5);

        let all_hot = index.hotspots(&HotspotsQuery::default());
        assert_eq!(all_hot.items[0].label, "//proto:gen");
        assert_eq!(all_hot.items[0].rank, 1);
        assert_eq!(all_hot.items[0].transitive_dependents, 5);

        let searched = index.hotspots(&HotspotsQuery {
            q: Some("handler".to_string()),
            ..HotspotsQuery::default()
        });
        assert_eq!(searched.total, 1);
        let expected_rank = all_hot
            .items
            .iter()
            .find(|row| row.label == "//api:handler")
            .expect("handler in all")
            .rank;
        assert_eq!(searched.items[0].rank, expected_rank);

        let files_by_changes = index.hotspots(&HotspotsQuery {
            of: HotspotTarget::Files,
            sort: HotspotSort::Changes,
            ..HotspotsQuery::default()
        });
        assert_eq!(files_by_changes.total, 3);
        assert_eq!(files_by_changes.items[0].changes, 2);
    }

    #[test]
    fn module_graph_queries_return_root_and_neighbors() {
        let index = build_sample_index();
        let mod_roots = index
            .roots(&RootsQuery {
                graph: GraphKind::Modules,
                ..RootsQuery::default()
            })
            .expect("module roots");
        assert_eq!(mod_roots.total, 1);
        assert_eq!(mod_roots.items[0].label, "acme_mono");

        let mod_children = index
            .children(&NeighborsQuery {
                graph: GraphKind::Modules,
                ..NeighborsQuery::for_label("acme_mono")
            })
            .expect("module children");
        assert_eq!(mod_children.total, 1);
        assert_eq!(mod_children.items[0].label, "rules_rust@0.68.0");
        assert_eq!(mod_children.items[0].kind.as_deref(), Some("0.68.0"));
        assert!(index.memory_bytes() > 0);
        assert_eq!(index.summary().module_count, 3);
    }

    #[test]
    fn parallel_bfs_matches_chain_depth_and_deduplicates_edges() {
        let n: u32 = 400;
        let labels: Vec<String> = (0..n).map(|i| format!("//chain:t{i:04}")).collect();
        let rules = (0..n)
            .map(|i| crate::snapshot::RuleEntry {
                id: i,
                kind: 0,
                deps: if i + 1 < n {
                    vec![i + 1, i + 1]
                } else {
                    vec![]
                },
                deliverable: false,
            })
            .collect();
        let snap = GraphSnapshot {
            version: crate::SNAPSHOT_VERSION,
            meta: sample_meta(),
            labels,
            kinds: vec!["rust_library".to_string()],
            rules,
            source_files: vec![],
            generated_files: vec![],
            changes: vec![],
            modules: None,
        };
        let index = GraphIndex::from_snapshot(&snap).expect("chain index");
        assert_eq!(index.summary().edge_count, (n - 1) as usize);
        let tail = index
            .parents(&NeighborsQuery::for_label("//chain:t0399"))
            .expect("tail parents");
        assert_eq!(tail.focus.dependent_count, 1);
        assert_eq!(tail.focus.transitive_dependents, n - 1);
    }

    #[test]
    #[ignore]
    fn bench_from_env_capture() {
        use std::fs::File;
        use std::io::BufReader;
        use std::time::Instant;

        let query_path =
            std::env::var("GRAPH_BENCH_QUERY_FILE").expect("set GRAPH_BENCH_QUERY_FILE");
        let git_path = std::env::var("GRAPH_BENCH_GIT_FILE").ok();
        let mod_path = std::env::var("GRAPH_BENCH_MOD_FILE").ok();

        let t0 = Instant::now();
        let q_file = File::open(&query_path).expect("open query file");
        let parsed = parse_bazel_query(BufReader::new(q_file)).expect("parse bazel query");
        let parse_query_ms = t0.elapsed().as_secs_f64() * 1000.0;

        let t1 = Instant::now();
        let changes = match &git_path {
            Some(path) => {
                let g_file = File::open(path).expect("open git file");
                parse_git_log(BufReader::new(g_file), &parsed).expect("parse git log")
            }
            None => Vec::new(),
        };
        let parse_git_ms = t1.elapsed().as_secs_f64() * 1000.0;

        let t2 = Instant::now();
        let modules = match &mod_path {
            Some(path) => {
                let bytes = std::fs::read(path).expect("read mod graph file");
                Some(parse_mod_graph(&bytes).expect("parse mod graph"))
            }
            None => None,
        };
        let parse_mod_ms = t2.elapsed().as_secs_f64() * 1000.0;

        let mut meta = sample_meta();
        meta.workspace = "bench-workspace".to_string();
        meta.git_available = git_path.is_some();
        let snapshot = build_snapshot(parsed, changes, modules, meta).expect("build snapshot");

        let t3 = Instant::now();
        let encoded = crate::snapshot::encode_zstd(&snapshot).expect("encode zstd");
        let encode_ms = t3.elapsed().as_secs_f64() * 1000.0;

        let t4 = Instant::now();
        let decoded = crate::snapshot::decode_zstd(&encoded.bytes).expect("decode zstd");
        let decode_ms = t4.elapsed().as_secs_f64() * 1000.0;

        let t5 = Instant::now();
        let index = GraphIndex::from_snapshot(&decoded).expect("build csr index");
        let index_ms = t5.elapsed().as_secs_f64() * 1000.0;

        let summary = index.summary();
        let t6 = Instant::now();
        let roots = index.roots(&RootsQuery::default()).expect("roots");
        let roots_ms = t6.elapsed().as_secs_f64() * 1000.0;

        let t7 = Instant::now();
        let hot_targets = index.hotspots(&HotspotsQuery::default());
        let hot_files = index.hotspots(&HotspotsQuery {
            of: HotspotTarget::Files,
            sort: HotspotSort::Changes,
            ..HotspotsQuery::default()
        });
        let hotspots_ms = t7.elapsed().as_secs_f64() * 1000.0;

        let t8 = Instant::now();
        if let Some(first) = hot_targets.items.first() {
            let _ = index.parents(&NeighborsQuery::for_label(&first.label));
            let _ = index.children(&NeighborsQuery::for_label(&first.label));
        }
        let neighbors_ms = t8.elapsed().as_secs_f64() * 1000.0;

        println!(
            "BENCH nodes={} rules={} srcs={} gens={} ext={} edges={} roots={} deliverables={} tests={} mods={} mod_edges={}",
            summary.total_nodes,
            summary.rule_count,
            summary.source_file_count,
            summary.generated_file_count,
            summary.external_count,
            summary.edge_count,
            summary.root_count,
            summary.deliverable_count,
            summary.test_root_count,
            summary.module_count,
            summary.module_edge_count
        );
        println!(
            "BENCH json_bytes={} zstd_bytes={} csr_memory_bytes={} roots_page={} top_target_deps={} top_file_changes={}",
            encoded.uncompressed_bytes,
            encoded.bytes.len(),
            summary.memory_bytes,
            roots.items.len(),
            hot_targets.max_transitive_dependents,
            hot_files.max_changes
        );
        println!(
            "BENCH parse_query_ms={parse_query_ms:.1} parse_git_ms={parse_git_ms:.1} parse_mod_ms={parse_mod_ms:.1} encode_ms={encode_ms:.1} decode_ms={decode_ms:.1} index_and_bfs_ms={index_ms:.1} roots_ms={roots_ms:.2} hotspots_ms={hotspots_ms:.2} neighbors_ms={neighbors_ms:.2}"
        );
    }

    #[test]
    fn deliverable_roots_filter_and_legacy_summary_deserialization() {
        let query = r#"
{"type":"RULE","rule":{"name":"//app:server","ruleClass":"rust_binary","ruleInput":["//lib:core"]}}
{"type":"RULE","rule":{"name":"//app:publish","ruleClass":"package_publish","attribute":[{"name":"tags","stringListValue":["deliverable"]}],"ruleInput":["//app:server"]}}
{"type":"RULE","rule":{"name":"//app:server_test","ruleClass":"rust_test","ruleInput":["//lib:core"]}}
{"type":"RULE","rule":{"name":"//lib:core","ruleClass":"rust_library","ruleInput":[]}}
"#;
        let parsed = parse_bazel_query(Cursor::new(query)).expect("parse");
        let snapshot = build_snapshot(parsed, vec![], None, sample_meta()).expect("snapshot");
        let index = GraphIndex::from_snapshot(&snapshot).expect("index");

        let summary = index.summary();
        assert_eq!(summary.deliverable_count, 1);
        assert_eq!(summary.root_count, 2);

        let only_deliverables = index
            .roots(&RootsQuery {
                deliverables: true,
                ..RootsQuery::default()
            })
            .expect("deliverable roots");
        assert_eq!(only_deliverables.total, 1);
        assert_eq!(only_deliverables.items[0].label, "//app:publish");
        assert!(only_deliverables.items[0].deliverable);
        assert!(!only_deliverables.fallback_used);

        let deliverables_and_tests = index
            .roots(&RootsQuery {
                deliverables: true,
                tests: true,
                ..RootsQuery::default()
            })
            .expect("deliverables + tests");
        assert_eq!(deliverables_and_tests.total, 2);

        let all_roots = index.roots(&RootsQuery::default()).expect("all roots");
        assert_eq!(all_roots.total, 2);
        assert!(all_roots
            .items
            .iter()
            .any(|n| n.label == "//app:publish" && n.deliverable));
        assert!(all_roots
            .items
            .iter()
            .any(|n| n.label == "//app:server" && !n.deliverable));

        let legacy_summary_json = serde_json::json!({
            "meta": sample_meta(),
            "total_nodes": 1,
            "rule_count": 1,
            "source_file_count": 0,
            "generated_file_count": 0,
            "external_count": 0,
            "edge_count": 0,
            "root_count": 1,
            "test_root_count": 0,
            "module_count": 0,
            "module_edge_count": 0,
            "memory_bytes": 128
        });
        let parsed_summary: GraphSummary =
            serde_json::from_value(legacy_summary_json).expect("legacy summary");
        assert_eq!(parsed_summary.deliverable_count, 0);
    }
}
