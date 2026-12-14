import type {
  GraphKind,
  HotspotSort,
  HotspotTarget,
} from "@/types/graph";

/** Active top-level `/graph` view encoded in `?view=`. */
export type GraphView = GraphKind | "hotspots";

/** Expansion direction around a focused node encoded in `?direction=`. */
export type GraphDirection = "deps" | "parents";

/** Complete URL-synchronized navigation state for `/graph`. */
export interface GraphUrlState {
  workspace: string | null;
  tenant: string | null;
  view: GraphView;
  focus: string | null;
  direction: GraphDirection;
  deliverables: boolean | null;
  tests: boolean;
  external: boolean;
  of: HotspotTarget;
  sort: HotspotSort;
  q: string;
}

/** One positioned segment inside a collapsible breadcrumb trail. */
export interface BreadcrumbSegment {
  label: string;
  index: number;
}

/** Partition of a breadcrumb trail into leading, collapsed middle, and trailing items. */
export interface CollapsedBreadcrumb {
  leading: BreadcrumbSegment[];
  collapsed: BreadcrumbSegment[];
  trailing: BreadcrumbSegment[];
}

/** Default `external` toggle value for a given view (`false` in Hotspots, `true` in Targets). */
export function defaultExternalForView(view: GraphView): boolean {
  return view !== "hotspots";
}

/** Parses `/graph` query parameters into normalized navigation state. */
export function parseGraphUrlState(params: URLSearchParams): GraphUrlState {
  const rawWorkspace = params.get("workspace")?.trim() || null;
  const rawTenant = params.get("tenant")?.trim() || null;
  const rawView = params.get("view")?.trim();
  const view: GraphView =
    rawView === "modules"
      ? "modules"
      : rawView === "hotspots"
        ? "hotspots"
        : "targets";
  const rawFocus = params.get("focus")?.trim() || null;
  const rawDirection = params.get("direction")?.trim();
  const direction: GraphDirection =
    rawDirection === "parents" ? "parents" : "deps";
  const rawDeliverables = params.get("deliverables")?.trim().toLowerCase();
  const deliverables: boolean | null =
    rawDeliverables === "true" || rawDeliverables === "1"
      ? true
      : rawDeliverables === "false" || rawDeliverables === "0"
        ? false
        : null;
  const rawTests = params.get("tests")?.trim().toLowerCase();
  const tests = rawTests === "true" || rawTests === "1";

  const rawExternal = params.get("external")?.trim().toLowerCase();
  const external =
    rawExternal === "true" || rawExternal === "1"
      ? true
      : rawExternal === "false" || rawExternal === "0"
        ? false
        : defaultExternalForView(view);

  const rawOf = params.get("of")?.trim();
  const of: HotspotTarget = rawOf === "files" ? "files" : "targets";
  const rawSort = params.get("sort")?.trim();
  const sort: HotspotSort = rawSort === "changes" ? "changes" : "dependents";
  const q = params.get("q") ?? "";

  return {
    workspace: rawWorkspace,
    tenant: rawTenant,
    view,
    focus: rawFocus,
    direction,
    deliverables,
    tests,
    external,
    of,
    sort,
    q,
  };
}

/** Produces a new `URLSearchParams` applying `patch` while omitting default values. */
export function writeGraphUrlState(
  current: URLSearchParams,
  patch: Partial<GraphUrlState>,
): URLSearchParams {
  const prev = parseGraphUrlState(current);
  const nextView = patch.view ?? prev.view;
  const viewChanged = patch.view !== undefined && patch.view !== prev.view;
  const merged: GraphUrlState = {
    ...prev,
    ...patch,
    external:
      patch.external !== undefined
        ? patch.external
        : viewChanged
          ? defaultExternalForView(nextView)
          : prev.external,
  };
  const next = new URLSearchParams(current);

  if (merged.workspace) next.set("workspace", merged.workspace);
  else next.delete("workspace");

  if (merged.tenant) next.set("tenant", merged.tenant);
  else next.delete("tenant");

  if (merged.view !== "targets") next.set("view", merged.view);
  else next.delete("view");

  if (merged.view !== "hotspots" && merged.focus) {
    next.set("focus", merged.focus);
  } else {
    next.delete("focus");
  }

  if (
    merged.view !== "hotspots" &&
    merged.focus &&
    merged.direction !== "deps"
  ) {
    next.set("direction", merged.direction);
  } else {
    next.delete("direction");
  }

  if (merged.view === "targets" && merged.deliverables !== null) {
    next.set("deliverables", merged.deliverables ? "true" : "false");
  } else {
    next.delete("deliverables");
  }

  if (merged.view === "targets" && merged.tests) {
    next.set("tests", "true");
  } else {
    next.delete("tests");
  }

  if (merged.view === "hotspots") {
    if (merged.of !== "targets") next.set("of", merged.of);
    else next.delete("of");

    if (merged.sort !== "dependents") next.set("sort", merged.sort);
    else next.delete("sort");

    if (merged.q.trim() !== "") next.set("q", merged.q.trim());
    else next.delete("q");

    if (merged.of === "targets" && merged.external) {
      next.set("external", "true");
    } else {
      next.delete("external");
    }
  } else {
    next.delete("of");
    next.delete("sort");
    next.delete("q");
    if (merged.view === "targets" && !merged.external) {
      next.set("external", "false");
    } else {
      next.delete("external");
    }
  }

  return next;
}

/** Appends `nextLabel` to a breadcrumb trail, truncating back if already present. */
export function pushBreadcrumb(trail: string[], nextLabel: string): string[] {
  const existingIndex = trail.indexOf(nextLabel);
  if (existingIndex >= 0) {
    return trail.slice(0, existingIndex + 1);
  }
  return [...trail, nextLabel];
}

/**
 * Collapses long breadcrumb trails to keep the first hop and the most recent
 * hops visible while tucking intermediate hops into a dropdown menu.
 */
export function collapseBreadcrumb(
  trail: string[],
  maxVisible = 5,
): CollapsedBreadcrumb {
  const segments: BreadcrumbSegment[] = trail.map((label, index) => ({
    label,
    index,
  }));
  const limit = Math.max(3, maxVisible);
  if (segments.length <= limit) {
    return {
      leading: segments,
      collapsed: [],
      trailing: [],
    };
  }
  const trailingCount = limit - 2;
  return {
    leading: [segments[0]],
    collapsed: segments.slice(1, segments.length - trailingCount),
    trailing: segments.slice(segments.length - trailingCount),
  };
}

/**
 * Resolves the effective Deliverables root filter for the active workspace.
 *
 * Defaults to `true` whenever the workspace defines `deliverable`-tagged rules,
 * and falls back to `false` when the workspace has none.
 */
export function effectiveDeliverablesFilter(
  urlDeliverables: boolean | null,
  deliverableCount: number,
): boolean {
  if (deliverableCount <= 0) return false;
  return urlDeliverables ?? true;
}

/** Returns the effective hotspot sort metric, falling back to `dependents` when git history is absent. */
export function effectiveHotspotSort(
  sort: HotspotSort,
  gitAvailable: boolean,
): HotspotSort {
  if (!gitAvailable && sort === "changes") return "dependents";
  return sort;
}

/** Computes a bounded `0..100` bar width percentage for proportional hotspot bars. */
export function proportionalBarPercent(value: number, max: number): number {
  if (value <= 0 || max <= 0) return 0;
  return Math.max(2, Math.min(100, Math.round((value / max) * 100)));
}

/**
 * Returns the trimmed query string to push to the URL once `debouncedSearch`
 * catches up to `searchInput`, preventing a stale debounced value from
 * reverting an immediate `Escape` clear or browser Back/Forward change.
 */
export function nextSyncedHotspotQuery(
  searchInput: string,
  debouncedSearch: string,
  urlQuery: string,
): string | null {
  if (debouncedSearch !== searchInput) return null;
  const next = debouncedSearch.trim();
  return next !== urlQuery.trim() ? next : null;
}

/**
 * Returns the query string to send to `/hotspots`, preferring `urlQuery` while
 * `debouncedSearch` is still catching up to an immediate reset.
 */
export function activeHotspotQuery(
  searchInput: string,
  debouncedSearch: string,
  urlQuery: string,
): string {
  return debouncedSearch === searchInput
    ? debouncedSearch.trim()
    : urlQuery.trim();
}

/** Builds a `/targets/:label` route path for a Bazel target label. */
export function targetHistoryHref(label: string): string {
  return `/targets/${encodeURIComponent(label)}`;
}

/** Builds a `/graph` route path focused on `label`. */
export function graphTargetHref(
  label: string,
  workspace?: string | null,
  tenant?: string | null,
): string {
  const params = new URLSearchParams();
  if (workspace?.trim()) params.set("workspace", workspace.trim());
  if (tenant?.trim()) params.set("tenant", tenant.trim());
  params.set("focus", label);
  return `/graph?${params.toString()}`;
}
