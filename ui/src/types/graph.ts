/** Lifecycle state reported by `/api/graphs/{workspace}/status` and workspace listings. */
export type WorkspaceState = "ready" | "loading" | "error" | "empty";

/** Selects whether a graph query operates on Bazel targets or Bzlmod modules. */
export type GraphKind = "targets" | "modules";

/** Entity family ranked by `/api/graphs/{workspace}/hotspots`. */
export type HotspotTarget = "targets" | "files";

/** Ranking metric for `/api/graphs/{workspace}/hotspots`. */
export type HotspotSort = "dependents" | "changes";

/** Structural node classification returned by graph endpoints. */
export type GraphNodeType =
  | "rule"
  | "source_file"
  | "generated_file"
  | "external"
  | "module";

/** Provenance and extraction timings captured by `ferris-cli graph publish`. */
export interface SnapshotMeta {
  workspace: string;
  commit?: string;
  branch?: string;
  generated_at: string;
  git_available: boolean;
  warning?: string;
  modules_error?: string;
  bazel_query_ms: number;
  git_log_ms: number;
  mod_graph_ms: number;
}

/** Summary statistics of a loaded graph index. */
export interface GraphSummary {
  meta: SnapshotMeta;
  total_nodes: number;
  rule_count: number;
  source_file_count: number;
  generated_file_count: number;
  external_count: number;
  edge_count: number;
  root_count: number;
  deliverable_count?: number;
  test_root_count: number;
  module_count: number;
  module_edge_count: number;
  memory_bytes: number;
}

/** Persistent catalog metadata stored alongside a workspace snapshot. */
export interface GraphMeta {
  tenant: string;
  workspace: string;
  sha256: string;
  compressed_bytes: number;
  summary: GraphSummary;
  published_at: string;
}

/** Status payload returned by `GET /api/graphs` entries and `GET /api/graphs/{workspace}/status`. */
export interface WorkspaceStatus {
  tenant: string;
  workspace: string;
  state: WorkspaceState;
  meta: GraphMeta | null;
  error: string | null;
}

/** Response envelope for `GET /api/graphs`. */
export interface GraphListResponse {
  workspaces: WorkspaceStatus[];
}

/** Response body returned with HTTP 503 while a workspace reloads into memory. */
export interface GraphUnavailableResponse {
  state: WorkspaceState;
  tenant: string;
  workspace: string;
  meta: GraphMeta;
  error?: string;
}

/** One target or Bzlmod module node returned by `/roots`, `/children`, and `/parents`. */
export interface NodeView {
  label: string;
  node_type: GraphNodeType;
  kind?: string;
  external: boolean;
  deliverable?: boolean;
  dep_count: number;
  dependent_count: number;
  transitive_dependents: number;
  changes: number;
}

/** Paginated response for `GET /api/graphs/{workspace}/roots`. */
export interface RootsResponse {
  items: NodeView[];
  total: number;
  offset: number;
  limit: number;
  fallback_used: boolean;
}

/** Paginated response for `GET /api/graphs/{workspace}/children` and `/parents`. */
export interface NeighborsResponse {
  focus: NodeView;
  items: NodeView[];
  total: number;
  offset: number;
  limit: number;
}

/** One ranked row returned by `GET /api/graphs/{workspace}/hotspots`. */
export interface HotspotItem {
  rank: number;
  label: string;
  node_type: GraphNodeType;
  kind?: string;
  external: boolean;
  direct_dependents: number;
  transitive_dependents: number;
  changes: number;
}

/** Paginated response for `GET /api/graphs/{workspace}/hotspots`. */
export interface HotspotsResponse {
  items: HotspotItem[];
  total: number;
  offset: number;
  limit: number;
  max_transitive_dependents: number;
  max_changes: number;
  git_available: boolean;
}
