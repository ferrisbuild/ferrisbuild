//! Streaming parsers for `bazel query --output=streamed_jsonproto`,
//! `git log --no-merges --no-renames --name-only`, and `bazel mod graph --output=json`.

use std::collections::{HashMap, HashSet};
use std::io::BufRead;

use serde::de::{Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;

use crate::snapshot::{
    ChangeEntry, GeneratedFileEntry, GraphSnapshot, ModuleNodeEntry, ModuleSnapshot, RuleEntry,
    SnapshotMeta,
};
use crate::{GraphError, MAX_EDGES, MAX_NODES, SNAPSHOT_VERSION};

/// Line delimiter emitted by `git log --pretty=format:___COMMIT___` between commits.
pub const GIT_COMMIT_MARKER: &str = "___COMMIT___";

/// Intermediate normalized output of [`parse_bazel_query`], ready to join with git history.
#[derive(Debug, Clone)]
pub struct ParsedQuery {
    /// Interned Bazel labels; index is `node_id`.
    pub labels: Vec<String>,
    /// Interned rule class names; index is `kind_id`.
    pub kinds: Vec<String>,
    /// Parsed rule targets with deduplicated dependency IDs.
    pub rules: Vec<RuleEntry>,
    /// Parsed `SOURCE_FILE` node IDs.
    pub source_files: Vec<u32>,
    /// Parsed `GENERATED_FILE` nodes linked to their generating rules.
    pub generated_files: Vec<GeneratedFileEntry>,
    /// Lookup from repo-relative path (e.g. `pkg/sub/file.rs`) to `SOURCE_FILE` `node_id`.
    pub source_path_to_node: HashMap<String, u32>,
    /// Lookup from `SOURCE_FILE` `node_id` to direct owning `RULE` `node_id`s.
    pub source_to_rules: HashMap<u32, Vec<u32>>,
}

#[derive(Deserialize)]
struct StreamedTarget {
    #[serde(rename = "type")]
    target_type: String,
    #[serde(default)]
    rule: Option<RuleProto>,
    #[serde(rename = "sourceFile", default)]
    source_file: Option<SourceFileProto>,
    #[serde(rename = "generatedFile", default)]
    generated_file: Option<GeneratedFileProto>,
}

#[derive(Deserialize)]
struct RuleProto {
    name: String,
    #[serde(rename = "ruleClass")]
    rule_class: String,
    #[serde(rename = "ruleInput", default)]
    rule_input: Vec<String>,
    #[serde(
        rename = "attribute",
        default,
        deserialize_with = "deserialize_is_deliverable"
    )]
    deliverable: bool,
}

struct ExactStrMatch(&'static str);

impl<'de> Visitor<'de> for ExactStrMatch {
    type Value = bool;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a string")
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        Ok(v == self.0)
    }
}

struct ExactStr(bool);

impl<'de> Deserialize<'de> for ExactStr {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer
            .deserialize_str(ExactStrMatch("tags"))
            .map(Self)
    }
}

struct DeliverableTagEntry(bool);

impl<'de> Deserialize<'de> for DeliverableTagEntry {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer
            .deserialize_str(ExactStrMatch("deliverable"))
            .map(Self)
    }
}

struct ContainsDeliverableList(bool);

impl<'de> Deserialize<'de> for ContainsDeliverableList {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ListVisitor;
        impl<'de> Visitor<'de> for ListVisitor {
            type Value = bool;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a list of tag strings")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut found = false;
                while !found {
                    match seq.next_element::<DeliverableTagEntry>()? {
                        Some(DeliverableTagEntry(true)) => found = true,
                        Some(DeliverableTagEntry(false)) => {}
                        None => return Ok(false),
                    }
                }
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(true)
            }
        }
        deserializer.deserialize_seq(ListVisitor).map(Self)
    }
}

enum AttrKey {
    Name,
    StringListValue,
    Other,
}

impl<'de> Deserialize<'de> for AttrKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl<'de> Visitor<'de> for KeyVisitor {
            type Value = AttrKey;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an attribute field name")
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(match v {
                    "name" => AttrKey::Name,
                    "stringListValue" => AttrKey::StringListValue,
                    _ => AttrKey::Other,
                })
            }
        }
        deserializer.deserialize_identifier(KeyVisitor)
    }
}

struct DeliverableAttribute(bool);

impl<'de> Deserialize<'de> for DeliverableAttribute {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct AttrVisitor;
        impl<'de> Visitor<'de> for AttrVisitor {
            type Value = bool;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a Bazel rule attribute object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut is_tags: Option<bool> = None;
                let mut has_deliverable = false;
                while let Some(key) = map.next_key::<AttrKey>()? {
                    match key {
                        AttrKey::Name => {
                            is_tags = Some(map.next_value::<ExactStr>()?.0);
                        }
                        AttrKey::StringListValue if is_tags != Some(false) => {
                            if map.next_value::<ContainsDeliverableList>()?.0 {
                                has_deliverable = true;
                            }
                        }
                        AttrKey::StringListValue | AttrKey::Other => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(is_tags == Some(true) && has_deliverable)
            }
        }
        deserializer.deserialize_map(AttrVisitor).map(Self)
    }
}

fn deserialize_is_deliverable<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<bool, D::Error> {
    struct AttrsVisitor;
    impl<'de> Visitor<'de> for AttrsVisitor {
        type Value = bool;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a list of Bazel rule attributes")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut found = false;
            while !found {
                match seq.next_element::<DeliverableAttribute>()? {
                    Some(DeliverableAttribute(true)) => found = true,
                    Some(DeliverableAttribute(false)) => {}
                    None => return Ok(false),
                }
            }
            while seq.next_element::<IgnoredAny>()?.is_some() {}
            Ok(true)
        }
    }
    deserializer.deserialize_seq(AttrsVisitor)
}

#[derive(Deserialize)]
struct SourceFileProto {
    name: String,
}

#[derive(Deserialize)]
struct GeneratedFileProto {
    name: String,
    #[serde(rename = "generatingRule")]
    generating_rule: String,
}

#[derive(Deserialize)]
struct ModGraphNode {
    key: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    version: String,
    #[serde(default)]
    dependencies: Vec<ModGraphNode>,
    #[serde(default)]
    cycles: Vec<ModGraphNode>,
}

/// Converts a main-repo Bazel label (`//pkg:sub/file` or `//:file`) into its repo-relative path.
pub fn repo_path_from_label(label: &str) -> Option<String> {
    let stripped = label.strip_prefix("//")?;
    let (pkg, target) = stripped.split_once(':')?;
    if target.is_empty() {
        return None;
    }
    if pkg.is_empty() {
        Some(target.to_string())
    } else {
        Some(format!("{pkg}/{target}"))
    }
}

/// Streams newline-delimited `bazel query --output=streamed_jsonproto` records into a [`ParsedQuery`].
pub fn parse_bazel_query<R: BufRead>(mut reader: R) -> Result<ParsedQuery, GraphError> {
    let mut label_to_id: HashMap<String, u32> = HashMap::new();
    let mut labels: Vec<String> = Vec::new();
    let mut kind_to_id: HashMap<String, u16> = HashMap::new();
    let mut kinds: Vec<String> = Vec::new();

    let mut rules: Vec<RuleEntry> = Vec::new();
    let mut source_files: Vec<u32> = Vec::new();
    let mut generated_files: Vec<GeneratedFileEntry> = Vec::new();
    let mut defined_nodes: HashSet<u32> = HashSet::new();
    let mut total_edges: usize = 0;

    let mut line = String::new();
    let mut line_num: usize = 0;

    loop {
        line.clear();
        let bytes = reader.read_line(&mut line)?;
        if bytes == 0 {
            break;
        }
        line_num += 1;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let target: StreamedTarget = serde_json::from_str(trimmed).map_err(|e| {
            GraphError::InvalidSnapshot(format!(
                "invalid streamed_jsonproto on line {line_num}: {e}"
            ))
        })?;

        match target.target_type.as_str() {
            "RULE" => {
                let Some(rule) = target.rule else {
                    continue;
                };
                if rule.name.is_empty() || rule.rule_class.is_empty() {
                    continue;
                }
                let id = intern_label(&rule.name, &mut label_to_id, &mut labels)?;
                if !defined_nodes.insert(id) {
                    continue;
                }
                let kind = intern_kind(&rule.rule_class, &mut kind_to_id, &mut kinds)?;
                let mut seen_deps: HashSet<u32> = HashSet::with_capacity(rule.rule_input.len());
                let mut deps: Vec<u32> = Vec::with_capacity(rule.rule_input.len());
                for input in &rule.rule_input {
                    if input.is_empty() {
                        continue;
                    }
                    let dep_id = intern_label(input, &mut label_to_id, &mut labels)?;
                    if dep_id != id && seen_deps.insert(dep_id) {
                        deps.push(dep_id);
                    }
                }
                total_edges = total_edges.saturating_add(deps.len());
                if total_edges > MAX_EDGES {
                    return Err(GraphError::TooManyEdges {
                        count: total_edges,
                        limit: MAX_EDGES,
                    });
                }
                rules.push(RuleEntry {
                    id,
                    kind,
                    deps,
                    deliverable: rule.deliverable,
                });
            }
            "SOURCE_FILE" => {
                let Some(src) = target.source_file else {
                    continue;
                };
                if src.name.is_empty() {
                    continue;
                }
                let id = intern_label(&src.name, &mut label_to_id, &mut labels)?;
                if defined_nodes.insert(id) {
                    source_files.push(id);
                }
            }
            "GENERATED_FILE" => {
                let Some(gen) = target.generated_file else {
                    continue;
                };
                if gen.name.is_empty() || gen.generating_rule.is_empty() {
                    continue;
                }
                let id = intern_label(&gen.name, &mut label_to_id, &mut labels)?;
                if !defined_nodes.insert(id) {
                    continue;
                }
                let producer = intern_label(&gen.generating_rule, &mut label_to_id, &mut labels)?;
                if producer != id {
                    total_edges = total_edges.saturating_add(1);
                    if total_edges > MAX_EDGES {
                        return Err(GraphError::TooManyEdges {
                            count: total_edges,
                            limit: MAX_EDGES,
                        });
                    }
                    generated_files.push(GeneratedFileEntry {
                        id,
                        generating_rule: producer,
                    });
                }
            }
            _ => {}
        }
    }

    let source_set: HashSet<u32> = source_files.iter().copied().collect();
    let mut source_path_to_node: HashMap<String, u32> = HashMap::with_capacity(source_files.len());
    for &src_id in &source_files {
        if let Some(path) = repo_path_from_label(&labels[src_id as usize]) {
            source_path_to_node.insert(path, src_id);
        }
    }

    let mut source_to_rules: HashMap<u32, Vec<u32>> = HashMap::new();
    for rule in &rules {
        for &dep in &rule.deps {
            if source_set.contains(&dep) {
                source_to_rules.entry(dep).or_default().push(rule.id);
            }
        }
    }

    Ok(ParsedQuery {
        labels,
        kinds,
        rules,
        source_files,
        generated_files,
        source_path_to_node,
        source_to_rules,
    })
}

/// Streams `git log --no-merges --no-renames --name-only --pretty=format:___COMMIT___`
/// and computes per-file commit counts plus distinct-commit counts for direct owning rules.
pub fn parse_git_log<R: BufRead>(
    mut reader: R,
    parsed: &ParsedQuery,
) -> Result<Vec<ChangeEntry>, GraphError> {
    let mut counts: HashMap<u32, u32> = HashMap::new();
    let mut commit_files: HashSet<u32> = HashSet::new();
    let mut commit_rules: HashSet<u32> = HashSet::new();

    let mut line = String::new();
    loop {
        line.clear();
        let bytes = reader.read_line(&mut line)?;
        if bytes == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed == GIT_COMMIT_MARKER {
            flush_commit(&mut counts, &mut commit_files, &mut commit_rules);
            continue;
        }
        let normalized = trimmed.trim_start_matches("./");
        if let Some(&src_id) = parsed.source_path_to_node.get(normalized) {
            commit_files.insert(src_id);
            if let Some(owners) = parsed.source_to_rules.get(&src_id) {
                commit_rules.extend(owners.iter().copied());
            }
        }
    }
    flush_commit(&mut counts, &mut commit_files, &mut commit_rules);

    let mut entries: Vec<ChangeEntry> = counts
        .into_iter()
        .filter(|&(_, commits)| commits > 0)
        .map(|(id, commits)| ChangeEntry { id, commits })
        .collect();
    entries.sort_unstable_by_key(|entry| entry.id);
    Ok(entries)
}

/// Parses `bazel mod graph --output=json` into a normalized [`ModuleSnapshot`].
pub fn parse_mod_graph(bytes: &[u8]) -> Result<ModuleSnapshot, GraphError> {
    let root_node: ModGraphNode = serde_json::from_slice(bytes)
        .map_err(|e| GraphError::InvalidSnapshot(format!("invalid bazel mod graph JSON: {e}")))?;

    let mut key_to_id: HashMap<String, u32> = HashMap::new();
    let mut nodes: Vec<ModuleNodeEntry> = Vec::new();
    let mut edge_set: HashSet<(u32, u32)> = HashSet::new();
    let mut edges: Vec<(u32, u32)> = Vec::new();

    let root_key = display_module_key(&root_node);
    walk_mod_node(
        &root_node,
        &mut key_to_id,
        &mut nodes,
        &mut edge_set,
        &mut edges,
    )?;

    Ok(ModuleSnapshot {
        root: root_key,
        nodes,
        edges,
    })
}

/// Combines parsed query targets, optional git change counts, optional Bzlmod modules,
/// and metadata into a validated [`GraphSnapshot`] v1.
pub fn build_snapshot(
    parsed: ParsedQuery,
    changes: Vec<ChangeEntry>,
    modules: Option<ModuleSnapshot>,
    meta: SnapshotMeta,
) -> Result<GraphSnapshot, GraphError> {
    let snapshot = GraphSnapshot {
        version: SNAPSHOT_VERSION,
        meta,
        labels: parsed.labels,
        kinds: parsed.kinds,
        rules: parsed.rules,
        source_files: parsed.source_files,
        generated_files: parsed.generated_files,
        changes,
        modules,
    };
    snapshot.validate()?;
    Ok(snapshot)
}

fn intern_label(
    label: &str,
    map: &mut HashMap<String, u32>,
    table: &mut Vec<String>,
) -> Result<u32, GraphError> {
    if let Some(&id) = map.get(label) {
        return Ok(id);
    }
    if table.len() >= MAX_NODES {
        return Err(GraphError::TooManyNodes {
            count: table.len() + 1,
            limit: MAX_NODES,
        });
    }
    let id = table.len() as u32;
    let owned = label.to_string();
    table.push(owned.clone());
    map.insert(owned, id);
    Ok(id)
}

fn intern_kind(
    kind: &str,
    map: &mut HashMap<String, u16>,
    table: &mut Vec<String>,
) -> Result<u16, GraphError> {
    if let Some(&id) = map.get(kind) {
        return Ok(id);
    }
    if table.len() >= u16::MAX as usize - 1 {
        return Err(GraphError::InvalidSnapshot(
            "too many distinct rule kinds".to_string(),
        ));
    }
    let id = table.len() as u16;
    let owned = kind.to_string();
    table.push(owned.clone());
    map.insert(owned, id);
    Ok(id)
}

fn flush_commit(
    counts: &mut HashMap<u32, u32>,
    commit_files: &mut HashSet<u32>,
    commit_rules: &mut HashSet<u32>,
) {
    for id in commit_files.drain() {
        *counts.entry(id).or_insert(0) += 1;
    }
    for id in commit_rules.drain() {
        *counts.entry(id).or_insert(0) += 1;
    }
}

fn display_module_key(node: &ModGraphNode) -> String {
    if node.key == "<root>" {
        if node.name.is_empty() {
            "<root>".to_string()
        } else if node.version.is_empty() {
            node.name.clone()
        } else {
            format!("{}@{}", node.name, node.version)
        }
    } else {
        node.key.clone()
    }
}

fn intern_module(
    node: &ModGraphNode,
    key_to_id: &mut HashMap<String, u32>,
    nodes: &mut Vec<ModuleNodeEntry>,
) -> Result<u32, GraphError> {
    let key = display_module_key(node);
    if let Some(&id) = key_to_id.get(&key) {
        return Ok(id);
    }
    if nodes.len() >= MAX_NODES {
        return Err(GraphError::TooManyNodes {
            count: nodes.len() + 1,
            limit: MAX_NODES,
        });
    }
    let id = nodes.len() as u32;
    let name = if node.name.is_empty() {
        key.split('@').next().unwrap_or(&key).to_string()
    } else {
        node.name.clone()
    };
    nodes.push(ModuleNodeEntry {
        key: key.clone(),
        name,
        version: node.version.clone(),
    });
    key_to_id.insert(key, id);
    Ok(id)
}

fn walk_mod_node(
    node: &ModGraphNode,
    key_to_id: &mut HashMap<String, u32>,
    nodes: &mut Vec<ModuleNodeEntry>,
    edge_set: &mut HashSet<(u32, u32)>,
    edges: &mut Vec<(u32, u32)>,
) -> Result<u32, GraphError> {
    let from_id = intern_module(node, key_to_id, nodes)?;
    for child in &node.dependencies {
        let to_id = walk_mod_node(child, key_to_id, nodes, edge_set, edges)?;
        if from_id != to_id && edge_set.insert((from_id, to_id)) {
            if edges.len() >= MAX_EDGES {
                return Err(GraphError::TooManyEdges {
                    count: edges.len() + 1,
                    limit: MAX_EDGES,
                });
            }
            edges.push((from_id, to_id));
        }
    }
    for cyc in &node.cycles {
        let to_id = intern_module(cyc, key_to_id, nodes)?;
        if from_id != to_id && edge_set.insert((from_id, to_id)) {
            if edges.len() >= MAX_EDGES {
                return Err(GraphError::TooManyEdges {
                    count: edges.len() + 1,
                    limit: MAX_EDGES,
                });
            }
            edges.push((from_id, to_id));
        }
    }
    Ok(from_id)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    const SAMPLE_QUERY: &str = r#"
{"type":"SOURCE_FILE","sourceFile":{"name":"//pkg/app:main.rs"}}
{"type":"SOURCE_FILE","sourceFile":{"name":"//pkg/lib:a.rs"}}
{"type":"SOURCE_FILE","sourceFile":{"name":"//pkg/lib:sub/b.rs"}}
{"type":"GENERATED_FILE","generatedFile":{"name":"//pkg/gen:schema.rs","generatingRule":"//pkg/gen:codegen"}}
{"type":"RULE","rule":{"name":"//pkg/gen:codegen","ruleClass":"genrule","ruleInput":[]}}
{"type":"RULE","rule":{"name":"//pkg/lib:lib","ruleClass":"rust_library","ruleInput":["//pkg/lib:a.rs","//pkg/lib:sub/b.rs","//pkg/lib:a.rs","//pkg/gen:schema.rs","@crates//:serde"]}}
{"type":"RULE","rule":{"name":"//pkg/app:server","ruleClass":"rust_binary","ruleInput":["//pkg/app:main.rs","//pkg/lib:lib"]}}
"#;

    #[test]
    fn parses_streamed_jsonproto_deduplicates_deps_and_tracks_generated_and_external() {
        let parsed = parse_bazel_query(Cursor::new(SAMPLE_QUERY)).expect("parse query");
        assert_eq!(parsed.rules.len(), 3);
        assert_eq!(parsed.source_files.len(), 3);
        assert_eq!(parsed.generated_files.len(), 1);
        assert!(parsed.labels.iter().any(|l| l == "@crates//:serde"));
        assert_eq!(
            parsed.source_path_to_node.get("pkg/lib/sub/b.rs").copied(),
            parsed
                .labels
                .iter()
                .position(|l| l == "//pkg/lib:sub/b.rs")
                .map(|i| i as u32)
        );
        let lib_id = parsed
            .labels
            .iter()
            .position(|l| l == "//pkg/lib:lib")
            .expect("lib id") as u32;
        let lib_rule = parsed
            .rules
            .iter()
            .find(|r| r.id == lib_id)
            .expect("lib rule");
        assert_eq!(lib_rule.deps.len(), 4);
    }

    #[test]
    fn git_log_counts_distinct_commits_per_rule_when_multiple_srcs_change() {
        let parsed = parse_bazel_query(Cursor::new(SAMPLE_QUERY)).expect("parse query");
        let git_log = "\
___COMMIT___
pkg/lib/a.rs
pkg/lib/sub/b.rs

___COMMIT___
pkg/lib/a.rs
pkg/app/main.rs
untracked/ignored.txt

___COMMIT___
pkg/app/main.rs
";
        let changes = parse_git_log(Cursor::new(git_log), &parsed).expect("parse git");
        let by_label: HashMap<&str, u32> = changes
            .iter()
            .map(|c| (parsed.labels[c.id as usize].as_str(), c.commits))
            .collect();
        assert_eq!(by_label.get("//pkg/lib:a.rs"), Some(&2));
        assert_eq!(by_label.get("//pkg/lib:sub/b.rs"), Some(&1));
        assert_eq!(by_label.get("//pkg/lib:lib"), Some(&2));
        assert_eq!(by_label.get("//pkg/app:main.rs"), Some(&2));
        assert_eq!(by_label.get("//pkg/app:server"), Some(&2));
    }

    #[test]
    fn parses_bzlmod_graph_with_unexpanded_refs_and_deduplicated_edges() {
        let json = br#"{
            "key": "<root>",
            "name": "demo_ws",
            "version": "",
            "dependencies": [
                {
                    "key": "rules_rust@0.68.0",
                    "name": "rules_rust",
                    "version": "0.68.0",
                    "dependencies": [
                        {"key": "platforms@1.0.0", "name": "platforms", "version": "1.0.0", "unexpanded": true}
                    ]
                },
                {
                    "key": "platforms@1.0.0",
                    "name": "platforms",
                    "version": "1.0.0",
                    "dependencies": []
                }
            ]
        }"#;
        let mods = parse_mod_graph(json).expect("parse mod graph");
        assert_eq!(mods.root, "demo_ws");
        assert_eq!(mods.nodes.len(), 3);
        assert_eq!(mods.edges.len(), 3);
    }

    #[test]
    fn parses_deliverable_tag_regardless_of_attribute_field_order() {
        let query = r#"
{"type":"RULE","rule":{"name":"//svc:publish","ruleClass":"package_publish","attribute":[{"name":"features","stringListValue":["deliverable"]},{"name":"tags","type":"STRING_LIST","stringListValue":["manual","deliverable"]}],"ruleInput":[]}}
{"type":"RULE","rule":{"name":"//svc:reversed","ruleClass":"package_publish","attribute":[{"stringListValue":["deliverable"],"name":"tags"}],"ruleInput":[]}}
{"type":"RULE","rule":{"name":"//svc:not_tagged","ruleClass":"rust_binary","attribute":[{"name":"features","stringListValue":["deliverable"]},{"name":"tags","stringListValue":["manual"]}],"ruleInput":[]}}
{"type":"RULE","rule":{"name":"//svc:no_attrs","ruleClass":"rust_binary","ruleInput":[]}}
"#;
        let parsed = parse_bazel_query(Cursor::new(query)).expect("parse query");
        let by_label: HashMap<&str, bool> = parsed
            .rules
            .iter()
            .map(|r| (parsed.labels[r.id as usize].as_str(), r.deliverable))
            .collect();
        assert_eq!(by_label.get("//svc:publish"), Some(&true));
        assert_eq!(by_label.get("//svc:reversed"), Some(&true));
        assert_eq!(by_label.get("//svc:not_tagged"), Some(&false));
        assert_eq!(by_label.get("//svc:no_attrs"), Some(&false));

        let legacy_rule: RuleEntry =
            serde_json::from_str(r#"{"id":0,"kind":0,"deps":[1]}"#).expect("legacy v1 rule");
        assert!(!legacy_rule.deliverable);
        let serialized_plain = serde_json::to_string(&legacy_rule).expect("serialize plain");
        assert!(!serialized_plain.contains("deliverable"));
    }
}
