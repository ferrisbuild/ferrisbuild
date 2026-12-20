import { useCallback, useEffect, useRef, useState } from "react";
import {
  getBuildGraph,
  getBuildGraphDelta,
  isGraphLoadingError,
  isGraphSnapshotError,
  isGraphTraversalLimitError,
  type BuildGraphQuery,
} from "../api/graph";
import { isAnonymousPublic } from "../auth/oidc";
import { live } from "../lib/live";
import type { BuildStatus, LiveEvent } from "../types";
import type {
  BuildGraph,
  BuildGraphNode,
  BuildNodeStatus,
  GraphDelta,
  GraphDeltaPage,
} from "../types/graph";
import { useAnonymousPolling } from "./useLive";

/** Maximum automatic retries when the snapshot store responds with HTTP 503 Loading. */
export const MAX_GRAPH_LOADING_RETRIES = 5;

const NODE_STATUS_RANK: Record<BuildNodeStatus, number> = {
  failed: 5,
  done: 4,
  cached: 3,
  pending: 2,
  unreported: 1,
  non_target: 0,
  outside_scope: 0,
  unmapped: 0,
};

/** Returns the monotonic delta-progression rank so completions advance pending nodes without hiding failures. */
export function buildNodeStatusRank(status: BuildNodeStatus): number {
  return NODE_STATUS_RANK[status];
}

function mergeDeltaIntoNode(
  node: BuildGraphNode,
  delta: GraphDelta,
): BuildGraphNode {
  if (buildNodeStatusRank(node.status) > buildNodeStatusRank(delta.status)) {
    return node;
  }
  return {
    ...node,
    status: delta.status,
    mnemonic: delta.mnemonic ?? node.mnemonic,
    cached: delta.cached !== undefined ? delta.cached : node.cached,
    duration_ms:
      delta.duration_ms > 0 ? delta.duration_ms : node.duration_ms,
    test_status: delta.test_status ?? node.test_status,
  };
}

/**
 * Applies coalesced graph deltas onto the currently displayed layer without
 * regressing higher-precedence statuses (such as `failed` back to `done`).
 * Signals `needsResync` when an unfiltered initial layer needs a new priority
 * `failed`/`unmapped` node or when a status filter's membership changed.
 */
export function applyBuildGraphDeltas(
  current: BuildGraph,
  deltas: GraphDelta[],
  nextSeq: number,
  activeStatusFilter?: BuildNodeStatus,
): { graph: BuildGraph; needsResync: boolean } {
  if (deltas.length === 0) {
    return {
      graph:
        nextSeq > current.next_seq
          ? { ...current, next_seq: nextSeq }
          : current,
      needsResync: false,
    };
  }
  const byLabel = new Map<string, GraphDelta>();
  for (const delta of deltas) {
    const existing = byLabel.get(delta.label);
    if (
      existing &&
      buildNodeStatusRank(existing.status) > buildNodeStatusRank(delta.status)
    ) {
      continue;
    }
    byLabel.set(delta.label, delta);
  }

  let needsResync = false;
  let changed = false;
  const visibleLabels = new Set<string>();
  const nextFocus = current.focus
    ? (() => {
        visibleLabels.add(current.focus.label);
        const delta = byLabel.get(current.focus.label);
        if (!delta) return current.focus;
        changed = true;
        return mergeDeltaIntoNode(current.focus, delta);
      })()
    : current.focus;

  const nextNodes = current.nodes.map((node) => {
    visibleLabels.add(node.label);
    const delta = byLabel.get(node.label);
    if (!delta) return node;
    const merged = mergeDeltaIntoNode(node, delta);
    if (merged !== node) changed = true;
    if (activeStatusFilter && merged.status !== activeStatusFilter) {
      needsResync = true;
    }
    return merged;
  });

  for (const delta of byLabel.values()) {
    if (visibleLabels.has(delta.label)) continue;
    if (
      !current.focus &&
      !activeStatusFilter &&
      current.offset === 0 &&
      (delta.status === "failed" || delta.status === "unmapped")
    ) {
      needsResync = true;
    }
    if (activeStatusFilter && delta.status === activeStatusFilter) {
      needsResync = true;
    }
  }

  if (!changed && nextSeq <= current.next_seq) {
    return { graph: current, needsResync };
  }
  return {
    graph: {
      ...current,
      next_seq: Math.max(current.next_seq, nextSeq),
      focus: nextFocus,
      nodes: nextNodes,
    },
    needsResync,
  };
}

/** Callbacks connecting graph delta metadata back to `useLiveBuild`. */
export interface BuildGraphSyncOptions {
  initialBuildStatus: BuildStatus;
  onSummaryAdvance?: () => void;
  onBuildTerminal?: () => void;
}

/** State returned by [`useBuildGraph`] for `?tab=graph`. */
export interface UseBuildGraphResult {
  graph: BuildGraph | null;
  loading: boolean;
  snapshotLoading: boolean;
  loadingAttempt: number;
  loadingDegraded: boolean;
  snapshotError: string | null;
  traversalLimitReason: string | null;
  requestError: string | null;
  deltaBuildStatus: BuildStatus;
  retry: () => void;
}

/**
 * Loads one bounded layer of `GET /api/builds/{id}/graph` and keeps it live via
 * bounded REST delta polling for anonymous visitors or coalesced WS `graph_delta`
 * frames for authenticated users.
 */
export function useBuildGraph(
  buildId: string,
  query: BuildGraphQuery,
  options: BuildGraphSyncOptions,
): UseBuildGraphResult {
  const { initialBuildStatus, onSummaryAdvance, onBuildTerminal } = options;
  const focus = query.focus;
  const direction = query.direction;
  const status = query.status;
  const offset = query.offset;
  const limit = query.limit;

  const [graph, setGraph] = useState<BuildGraph | null>(null);
  const [loading, setLoading] = useState(true);
  const [snapshotLoading, setSnapshotLoading] = useState(false);
  const [loadingAttempt, setLoadingAttempt] = useState(0);
  const [loadingDegraded, setLoadingDegraded] = useState(false);
  const [snapshotError, setSnapshotError] = useState<string | null>(null);
  const [traversalLimitReason, setTraversalLimitReason] = useState<
    string | null
  >(null);
  const [requestError, setRequestError] = useState<string | null>(null);
  const [deltaBuildStatus, setDeltaBuildStatus] =
    useState<BuildStatus>(initialBuildStatus);
  const [retryNonce, setRetryNonce] = useState(0);

  const graphRef = useRef<BuildGraph | null>(null);
  const mountedRef = useRef(true);
  const activeBuildIdRef = useRef(buildId);
  activeBuildIdRef.current = buildId;
  const initialBuildStatusRef = useRef(initialBuildStatus);
  initialBuildStatusRef.current = initialBuildStatus;
  const loadingTimerRef = useRef<number | null>(null);
  const lastSeqRef = useRef(0);
  const lastSummarySeqRef = useRef(-1);
  const terminalNotifiedRef = useRef(false);
  const requestIdRef = useRef(0);
  const canResyncGraphRef = useRef(true);
  canResyncGraphRef.current =
    !snapshotLoading &&
    !loadingDegraded &&
    snapshotError === null &&
    traversalLimitReason === null;
  const callbacksRef = useRef({ onSummaryAdvance, onBuildTerminal });
  callbacksRef.current = { onSummaryAdvance, onBuildTerminal };

  const updateGraph = useCallback((next: BuildGraph | null) => {
    graphRef.current = next;
    setGraph(next);
  }, []);

  const clearLoadingTimer = useCallback(() => {
    if (loadingTimerRef.current !== null) {
      window.clearTimeout(loadingTimerRef.current);
      loadingTimerRef.current = null;
    }
  }, []);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
      clearLoadingTimer();
    };
  }, [clearLoadingTimer]);

  useEffect(() => {
    clearLoadingTimer();
    updateGraph(null);
    lastSeqRef.current = 0;
    lastSummarySeqRef.current = -1;
    terminalNotifiedRef.current = false;
    setDeltaBuildStatus(initialBuildStatusRef.current);
  }, [buildId, clearLoadingTimer, updateGraph]);

  const syncBuildMeta = useCallback(
    (
      nextSeq: number | undefined,
      summarySeq: number | undefined,
      nextBuildStatus: BuildStatus | undefined,
      seedOnly = false,
    ) => {
      if (nextSeq !== undefined && nextSeq > lastSeqRef.current) {
        lastSeqRef.current = nextSeq;
      }
      if (nextBuildStatus !== undefined) {
        setDeltaBuildStatus(nextBuildStatus);
      }
      const isTerminal =
        nextBuildStatus !== undefined && nextBuildStatus !== "in_progress";
      if (summarySeq !== undefined) {
        if (lastSummarySeqRef.current < 0) {
          lastSummarySeqRef.current = summarySeq;
        } else if (summarySeq > lastSummarySeqRef.current) {
          lastSummarySeqRef.current = summarySeq;
          if (!isTerminal) {
            callbacksRef.current.onSummaryAdvance?.();
          }
        }
      }
      if (isTerminal && !terminalNotifiedRef.current) {
        terminalNotifiedRef.current = true;
        if (!seedOnly || initialBuildStatusRef.current === "in_progress") {
          callbacksRef.current.onBuildTerminal?.();
        }
      }
    },
    [],
  );

  const fetchSnapshot = useCallback(
    async (quiet = false) => {
      clearLoadingTimer();
      const requestId = ++requestIdRef.current;
      if (!quiet) {
        setLoading(true);
        setLoadingAttempt(0);
        setLoadingDegraded(false);
        setSnapshotError(null);
        setTraversalLimitReason(null);
        setRequestError(null);
      }

      const runAttempt = async (attempt: number): Promise<void> => {
        try {
          const data = await getBuildGraph(buildId, {
            focus,
            direction,
            status,
            offset,
            limit,
          });
          if (!mountedRef.current || requestId !== requestIdRef.current) return;
          updateGraph(data);
          setSnapshotLoading(false);
          setLoadingAttempt(0);
          setLoadingDegraded(false);
          setSnapshotError(null);
          setRequestError(null);
          setTraversalLimitReason(
            data.degraded === "traversal_limit"
              ? "Dependency closure exceeded the server traversal budget."
              : null,
          );
          syncBuildMeta(
            data.next_seq,
            data.summary_seq,
            data.build_status,
            !quiet,
          );
          setLoading(false);
        } catch (err) {
          if (!mountedRef.current || requestId !== requestIdRef.current) return;
          if (isGraphLoadingError(err)) {
            syncBuildMeta(
              err.payload.next_seq,
              err.payload.summary_seq,
              err.payload.build_status,
              false,
            );
            if (attempt < MAX_GRAPH_LOADING_RETRIES) {
              const nextAttempt = attempt + 1;
              setSnapshotLoading(true);
              setLoadingAttempt(nextAttempt);
              setLoading(false);
              const delayMs = Math.max(1, err.retryAfterSeconds) * 1000;
              loadingTimerRef.current = window.setTimeout(() => {
                loadingTimerRef.current = null;
                if (!mountedRef.current || requestId !== requestIdRef.current) {
                  return;
                }
                void runAttempt(nextAttempt);
              }, delayMs);
              return;
            }
            setSnapshotLoading(false);
            setLoadingDegraded(true);
            setLoading(false);
            return;
          }
          if (isGraphSnapshotError(err)) {
            syncBuildMeta(
              err.payload.next_seq,
              err.payload.summary_seq,
              err.payload.build_status,
              false,
            );
            setSnapshotLoading(false);
            setLoadingDegraded(false);
            setSnapshotError(err.message);
            setLoading(false);
            return;
          }
          if (isGraphTraversalLimitError(err)) {
            setSnapshotLoading(false);
            setLoadingDegraded(false);
            setTraversalLimitReason(err.message);
            setLoading(false);
            return;
          }
          setSnapshotLoading(false);
          setRequestError(
            err instanceof Error
              ? err.message
              : "Failed to load build dependency graph",
          );
          setLoading(false);
        }
      };

      await runAttempt(0);
    },
    [
      buildId,
      focus,
      direction,
      status,
      offset,
      limit,
      clearLoadingTimer,
      syncBuildMeta,
      updateGraph,
    ],
  );

  useEffect(() => {
    void fetchSnapshot(false);
    return () => {
      requestIdRef.current += 1;
      clearLoadingTimer();
    };
  }, [fetchSnapshot, retryNonce, clearLoadingTimer]);

  const pollDelta = useCallback(async () => {
    const targetBuildId = buildId;
    try {
      const page = await getBuildGraphDelta(targetBuildId, lastSeqRef.current);
      if (!mountedRef.current || activeBuildIdRef.current !== targetBuildId) {
        return { ok: false as const };
      }
      const prevSeq = lastSeqRef.current;
      const shouldNotifyTerminal =
        page.build_status !== "in_progress" && !terminalNotifiedRef.current;
      syncBuildMeta(page.next_seq, page.summary_seq, page.build_status, false);

      if (
        (page.resync_required || shouldNotifyTerminal) &&
        canResyncGraphRef.current
      ) {
        void fetchSnapshot(true);
      } else if (page.deltas.length > 0 && page.next_seq > prevSeq) {
        const current = graphRef.current;
        if (current) {
          const result = applyBuildGraphDeltas(
            current,
            page.deltas,
            page.next_seq,
            status,
          );
          updateGraph(result.graph);
          if (result.needsResync && canResyncGraphRef.current) {
            void fetchSnapshot(true);
          }
        }
      }
      return { ok: true as const, data: page };
    } catch {
      return { ok: false as const };
    }
  }, [buildId, status, syncBuildMeta, fetchSnapshot, updateGraph]);

  useAnonymousPolling<GraphDeltaPage>(
    Boolean(buildId) && !loading && deltaBuildStatus === "in_progress",
    pollDelta,
    (page) => [
      page.next_seq,
      page.summary_seq,
      page.build_status,
      page.deltas.length,
      page.resync_required,
    ],
    (page) => page.build_status === "in_progress",
  );

  useEffect(() => {
    if (!buildId || isAnonymousPublic()) return;
    return live.subscribe({ build: { id: buildId } }, (event: LiveEvent) => {
      if (!mountedRef.current || activeBuildIdRef.current !== buildId) return;
      if (event.type === "graph_delta" && event.invocation_id === buildId) {
        if (event.seq <= lastSeqRef.current) return;
        lastSeqRef.current = event.seq;
        const current = graphRef.current;
        if (current) {
          const result = applyBuildGraphDeltas(
            current,
            event.deltas,
            event.seq,
            status,
          );
          updateGraph(result.graph);
          if (result.needsResync && canResyncGraphRef.current) {
            void fetchSnapshot(true);
          }
        }
      } else if (
        event.type === "build_updated" &&
        event.build.invocation_id === buildId
      ) {
        setDeltaBuildStatus(event.build.status);
        if (
          event.build.status !== "in_progress" &&
          canResyncGraphRef.current
        ) {
          void fetchSnapshot(true);
        }
      } else if (event.type === "resync" && canResyncGraphRef.current) {
        void fetchSnapshot(true);
      }
    });
  }, [buildId, status, fetchSnapshot, updateGraph]);

  const retry = useCallback(() => {
    setRetryNonce((n) => n + 1);
  }, []);

  return {
    graph,
    loading,
    snapshotLoading,
    loadingAttempt,
    loadingDegraded,
    snapshotError,
    traversalLimitReason,
    requestError,
    deltaBuildStatus,
    retry,
  };
}
