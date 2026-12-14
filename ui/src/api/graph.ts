import axios from "axios";
import api from "./bes";
import type {
  GraphKind,
  GraphListResponse,
  GraphUnavailableResponse,
  HotspotSort,
  HotspotTarget,
  HotspotsResponse,
  NeighborsResponse,
  RootsResponse,
  WorkspaceStatus,
} from "../types/graph";

/** Query options for `GET /api/graphs/{workspace}/roots`. */
export interface GraphRootsQuery {
  tenant?: string;
  graph?: GraphKind;
  deliverables?: boolean;
  tests?: boolean;
  q?: string;
  offset?: number;
  limit?: number;
}

/** Query options for `GET /api/graphs/{workspace}/children` and `/parents`. */
export interface GraphNeighborsQuery {
  label: string;
  tenant?: string;
  graph?: GraphKind;
  external?: boolean;
  offset?: number;
  limit?: number;
}

/** Query options for `GET /api/graphs/{workspace}/hotspots`. */
export interface GraphHotspotsQuery {
  tenant?: string;
  of?: HotspotTarget;
  sort?: HotspotSort;
  external?: boolean;
  q?: string;
  offset?: number;
  limit?: number;
}

/** Structured error thrown when a graph query hits HTTP 503 because the snapshot is still loading. */
export class GraphLoadingError extends Error {
  readonly payload: GraphUnavailableResponse;
  readonly retryAfterSeconds: number;

  constructor(payload: GraphUnavailableResponse, retryAfterSeconds: number) {
    super(`Graph workspace "${payload.workspace}" is loading into memory`);
    this.name = "GraphLoadingError";
    this.payload = payload;
    this.retryAfterSeconds = retryAfterSeconds;
  }
}

/** Type guard for [`GraphLoadingError`]. */
export function isGraphLoadingError(error: unknown): error is GraphLoadingError {
  return error instanceof GraphLoadingError;
}

/**
 * Encodes a tenant selector for `/api/graphs/*` query strings.
 *
 * Maps the empty shared-namespace string to `_shared` so multi-tenant users
 * unambiguously target the shared namespace without colliding with a tenant
 * literally named `shared`.
 */
export function encodeTenantParam(tenant?: string | null): string | undefined {
  if (tenant === undefined || tenant === null) return undefined;
  const trimmed = tenant.trim();
  return trimmed === "" ? "_shared" : trimmed;
}

/** Builds the encoded API path prefix for one workspace. */
export function graphBasePath(workspace: string): string {
  return `/graphs/${encodeURIComponent(workspace)}`;
}

/** Builds clean query parameters for `/api/graphs/{workspace}/roots`. */
export function buildRootsParams(
  query: GraphRootsQuery = {},
): Record<string, string | number | boolean> {
  const params: Record<string, string | number | boolean> = {};
  const tenant = encodeTenantParam(query.tenant);
  if (tenant !== undefined) params.tenant = tenant;
  if (query.graph !== undefined) params.graph = query.graph;
  if (query.deliverables !== undefined) params.deliverables = query.deliverables;
  if (query.tests !== undefined) params.tests = query.tests;
  if (query.q !== undefined && query.q.trim() !== "") params.q = query.q.trim();
  if (query.offset !== undefined) params.offset = query.offset;
  if (query.limit !== undefined) params.limit = query.limit;
  return params;
}

/** Builds clean query parameters for `/api/graphs/{workspace}/children` and `/parents`. */
export function buildNeighborsParams(
  query: GraphNeighborsQuery,
): Record<string, string | number | boolean> {
  const params: Record<string, string | number | boolean> = {
    label: query.label,
  };
  const tenant = encodeTenantParam(query.tenant);
  if (tenant !== undefined) params.tenant = tenant;
  if (query.graph !== undefined) params.graph = query.graph;
  if (query.external !== undefined) params.external = query.external;
  if (query.offset !== undefined) params.offset = query.offset;
  if (query.limit !== undefined) params.limit = query.limit;
  return params;
}

/** Builds clean query parameters for `/api/graphs/{workspace}/hotspots`. */
export function buildHotspotsParams(
  query: GraphHotspotsQuery = {},
): Record<string, string | number | boolean> {
  const params: Record<string, string | number | boolean> = {};
  const tenant = encodeTenantParam(query.tenant);
  if (tenant !== undefined) params.tenant = tenant;
  if (query.of !== undefined) params.of = query.of;
  if (query.sort !== undefined) params.sort = query.sort;
  if (query.external !== undefined) params.external = query.external;
  if (query.q !== undefined && query.q.trim() !== "") params.q = query.q.trim();
  if (query.offset !== undefined) params.offset = query.offset;
  if (query.limit !== undefined) params.limit = query.limit;
  return params;
}

/** Parses an HTTP 503 response body when the server reports `state: "loading"`. */
export function parseGraphLoadingResponse(
  status: number | undefined,
  data: unknown,
  retryAfterHeader?: unknown,
): GraphLoadingError | null {
  if (status !== 503 || !data || typeof data !== "object") return null;
  const candidate = data as Partial<GraphUnavailableResponse>;
  if (
    candidate.state !== "loading" ||
    typeof candidate.workspace !== "string" ||
    typeof candidate.tenant !== "string" ||
    !candidate.meta
  ) {
    return null;
  }
  const parsedRetry = Number.parseInt(String(retryAfterHeader ?? "1"), 10);
  const retryAfterSeconds =
    Number.isFinite(parsedRetry) && parsedRetry > 0 ? parsedRetry : 1;
  return new GraphLoadingError(
    candidate as GraphUnavailableResponse,
    retryAfterSeconds,
  );
}

/** Re-throws HTTP 503 loading responses as [`GraphLoadingError`]. */
function rethrowGraphError(error: unknown): never {
  if (axios.isAxiosError(error)) {
    const loading = parseGraphLoadingResponse(
      error.response?.status,
      error.response?.data,
      error.response?.headers?.["retry-after"],
    );
    if (loading) throw loading;
  }
  throw error;
}

/** Builds the copyable `ferris-cli graph publish` command for the current workspace. */
export function publishCommand(workspace?: string | null, tenant?: string | null): string {
  const parts = ["ferris-cli", "graph", "publish"];
  const ws = workspace?.trim();
  if (ws) parts.push("--workspace", ws);
  const tn = tenant?.trim();
  if (tn && tn !== "_shared") parts.push("--tenant", tn);
  return parts.join(" ");
}

/** Shortens a Git commit SHA for compact status display. */
export function shortCommit(commit?: string | null): string | null {
  const trimmed = commit?.trim();
  if (!trimmed) return null;
  return trimmed.slice(0, 8);
}

/**
 * Selects the active workspace entry from `GET /api/graphs` given URL query parameters.
 *
 * When `requestedWorkspace` is present, matches both workspace and optional
 * tenant (treating `_shared` as `""`); otherwise falls back to the first
 * available workspace.
 */
export function resolveSelectedWorkspace(
  workspaces: WorkspaceStatus[],
  requestedWorkspace?: string | null,
  requestedTenant?: string | null,
): WorkspaceStatus | null {
  if (workspaces.length === 0) return null;
  const ws = requestedWorkspace?.trim();
  if (!ws) return workspaces[0];
  const rawTenant = requestedTenant?.trim();
  if (rawTenant) {
    const normalizedTenant = rawTenant === "_shared" ? "" : rawTenant;
    return (
      workspaces.find(
        (item) => item.workspace === ws && item.tenant === normalizedTenant,
      ) ?? null
    );
  }
  return workspaces.find((item) => item.workspace === ws) ?? null;
}

/** Lists all dependency graph workspaces visible to the signed-in caller. */
export async function listGraphs(): Promise<WorkspaceStatus[]> {
  const { data } = await api.get<GraphListResponse>("/graphs");
  return data.workspaces;
}

/** Fetches the current lifecycle status and summary metadata for one workspace. */
export async function getGraphStatus(
  workspace: string,
  tenant?: string,
): Promise<WorkspaceStatus> {
  const encodedTenant = encodeTenantParam(tenant);
  const { data } = await api.get<WorkspaceStatus>(
    `${graphBasePath(workspace)}/status`,
    { params: encodedTenant !== undefined ? { tenant: encodedTenant } : {} },
  );
  return data;
}

/** Fetches paginated entry-point roots for the target or Bzlmod module graph. */
export async function getGraphRoots(
  workspace: string,
  query: GraphRootsQuery = {},
): Promise<RootsResponse> {
  try {
    const { data } = await api.get<RootsResponse>(
      `${graphBasePath(workspace)}/roots`,
      { params: buildRootsParams(query) },
    );
    return data;
  } catch (error) {
    rethrowGraphError(error);
  }
}

/** Fetches paginated direct outgoing dependencies (`children`) of a focused node. */
export async function getGraphChildren(
  workspace: string,
  query: GraphNeighborsQuery,
): Promise<NeighborsResponse> {
  try {
    const { data } = await api.get<NeighborsResponse>(
      `${graphBasePath(workspace)}/children`,
      { params: buildNeighborsParams(query) },
    );
    return data;
  } catch (error) {
    rethrowGraphError(error);
  }
}

/** Fetches paginated direct incoming dependents (`parents`) of a focused node. */
export async function getGraphParents(
  workspace: string,
  query: GraphNeighborsQuery,
): Promise<NeighborsResponse> {
  try {
    const { data } = await api.get<NeighborsResponse>(
      `${graphBasePath(workspace)}/parents`,
      { params: buildNeighborsParams(query) },
    );
    return data;
  } catch (error) {
    rethrowGraphError(error);
  }
}

/** Fetches paginated hotspot rankings for targets or source files. */
export async function getGraphHotspots(
  workspace: string,
  query: GraphHotspotsQuery = {},
): Promise<HotspotsResponse> {
  try {
    const { data } = await api.get<HotspotsResponse>(
      `${graphBasePath(workspace)}/hotspots`,
      { params: buildHotspotsParams(query) },
    );
    return data;
  } catch (error) {
    rethrowGraphError(error);
  }
}

/** Deletes a stored workspace graph snapshot from the server. */
export async function deleteGraph(
  workspace: string,
  tenant?: string,
): Promise<void> {
  const encodedTenant = encodeTenantParam(tenant);
  await api.delete(graphBasePath(workspace), {
    params: encodedTenant !== undefined ? { tenant: encodedTenant } : {},
  });
}
