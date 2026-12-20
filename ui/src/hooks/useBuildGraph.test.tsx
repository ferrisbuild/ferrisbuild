/** @vitest-environment jsdom */

import { act, renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  GraphLoadingError,
  GraphSnapshotError,
  GraphTraversalLimitError,
  getBuildGraph,
  getBuildGraphDelta,
} from "../api/graph";
import type { LiveEvent } from "../types";
import type { BuildGraph, GraphDeltaPage } from "../types/graph";
import {
  MAX_GRAPH_LOADING_RETRIES,
  applyBuildGraphDeltas,
  useBuildGraph,
} from "./useBuildGraph";

let anonymous = true;
let wsHandler: ((event: LiveEvent) => void) | null = null;

vi.mock("../auth/oidc", () => ({
  isAnonymousPublic: () => anonymous,
}));

vi.mock("../lib/live", () => ({
  live: {
    subscribe: vi.fn((_topic: unknown, handler: (event: LiveEvent) => void) => {
      wsHandler = handler;
      return () => {
        if (wsHandler === handler) wsHandler = null;
      };
    }),
  },
}));

vi.mock("../api/graph", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api/graph")>();
  return {
    ...actual,
    getBuildGraph: vi.fn(),
    getBuildGraphDelta: vi.fn(),
  };
});

function sampleGraph(overrides: Partial<BuildGraph> = {}): BuildGraph {
  return {
    state: "ready",
    build_status: "in_progress",
    next_seq: 10,
    summary_seq: 5,
    total: 2,
    offset: 0,
    limit: 50,
    focus: null,
    nodes: [
      {
        label: "//app:server",
        node_type: "rule",
        kind: "rust_binary",
        status: "pending",
        mnemonic: null,
        cached: null,
        duration_ms: 0,
        test_status: null,
        failed_attempts: [],
      },
      {
        label: "//lib:core",
        node_type: "rule",
        kind: "rust_library",
        status: "done",
        mnemonic: "Rustc",
        cached: false,
        duration_ms: 300,
        test_status: null,
        failed_attempts: [],
      },
    ],
    edges: [],
    degraded: null,
    ...overrides,
  };
}

async function advance(ms: number) {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(ms);
  });
}

describe("applyBuildGraphDeltas", () => {
  it("never regresses failed nodes back to done and requests resync on new priority failures", () => {
    const base = sampleGraph({
      nodes: [
        {
          label: "//app:server",
          node_type: "rule",
          kind: "rust_binary",
          status: "failed",
          mnemonic: "Rustc",
          cached: false,
          duration_ms: 400,
          test_status: null,
          failed_attempts: [],
        },
      ],
    });

    const monotonic = applyBuildGraphDeltas(
      base,
      [
        {
          label: "//app:server",
          status: "done",
          mnemonic: "Rustc",
          cached: false,
          duration_ms: 100,
          test_status: null,
        },
      ],
      12,
    );
    expect(monotonic.graph.nodes[0].status).toBe("failed");
    expect(monotonic.needsResync).toBe(false);

    const priorityFailure = applyBuildGraphDeltas(
      base,
      [
        {
          label: "//dep:broken",
          status: "failed",
          mnemonic: "CppCompile",
          cached: false,
          duration_ms: 200,
          test_status: null,
        },
      ],
      13,
    );
    expect(priorityFailure.needsResync).toBe(true);
  });
});

describe("useBuildGraph", () => {
  beforeEach(() => {
    anonymous = true;
    wsHandler = null;
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.clearAllMocks();
    vi.restoreAllMocks();
  });

  it("retries HTTP 503 loading up to 5 times before degrading and recovers on manual retry", async () => {
    const loadingErr = new GraphLoadingError(
      {
        state: "loading",
        tenant: "acme",
        workspace: "demo",
        meta: null,
        next_seq: 1,
        summary_seq: 1,
        build_status: "success",
      },
      1,
    );
    vi.mocked(getBuildGraph).mockRejectedValue(loadingErr);

    const { result, unmount } = renderHook(() =>
      useBuildGraph(
        "inv-loading",
        { limit: 50 },
        { initialBuildStatus: "success" },
      ),
    );

    await advance(0);
    expect(result.current.snapshotLoading).toBe(true);
    expect(result.current.loadingDegraded).toBe(false);
    expect(result.current.loadingAttempt).toBe(1);

    for (let attempt = 1; attempt <= MAX_GRAPH_LOADING_RETRIES; attempt++) {
      await advance(1000);
    }

    expect(vi.mocked(getBuildGraph)).toHaveBeenCalledTimes(
      MAX_GRAPH_LOADING_RETRIES + 1,
    );
    expect(result.current.snapshotLoading).toBe(false);
    expect(result.current.loadingDegraded).toBe(true);

    vi.mocked(getBuildGraph).mockResolvedValueOnce(
      sampleGraph({ build_status: "success" }),
    );
    await act(async () => {
      result.current.retry();
      await Promise.resolve();
    });
    expect(result.current.loadingDegraded).toBe(false);
    expect(result.current.graph?.state).toBe("ready");
    unmount();
  });

  it("degrades immediately on GraphSnapshotError and GraphTraversalLimitError", async () => {
    vi.mocked(getBuildGraph).mockRejectedValueOnce(
      new GraphSnapshotError({
        state: "error",
        tenant: "acme",
        workspace: "demo",
        meta: null,
        error: "snapshot storage unavailable",
      }),
    );

    const first = renderHook(() =>
      useBuildGraph("inv-err", { limit: 50 }, { initialBuildStatus: "success" }),
    );
    await advance(0);
    expect(first.result.current.snapshotError).toBe(
      "snapshot storage unavailable",
    );
    expect(first.result.current.snapshotLoading).toBe(false);
    first.unmount();

    vi.mocked(getBuildGraph).mockRejectedValueOnce(
      new GraphTraversalLimitError("closure exceeded 50000 nodes"),
    );
    const second = renderHook(() =>
      useBuildGraph(
        "inv-limit",
        { limit: 50 },
        { initialBuildStatus: "success" },
      ),
    );
    await advance(0);
    expect(second.result.current.traversalLimitReason).toBe(
      "closure exceeded 50000 nodes",
    );
    second.unmount();
  });

  it("polls deltas anonymously with 1->2->5s backoff, advances summary_seq, and stops on terminal delta", async () => {
    vi.mocked(getBuildGraph).mockResolvedValue(sampleGraph());
    const onSummaryAdvance = vi.fn();
    const onBuildTerminal = vi.fn();

    let deltaPage: GraphDeltaPage = {
      next_seq: 10,
      summary_seq: 5,
      build_status: "in_progress",
      deltas: [],
      resync_required: false,
    };
    vi.mocked(getBuildGraphDelta).mockImplementation(async () => deltaPage);

    const { result, unmount } = renderHook(() =>
      useBuildGraph(
        "inv-live",
        { limit: 50 },
        {
          initialBuildStatus: "in_progress",
          onSummaryAdvance,
          onBuildTerminal,
        },
      ),
    );
    await advance(0);
    expect(result.current.graph?.nodes[0].status).toBe("pending");

    await advance(1000);
    expect(vi.mocked(getBuildGraphDelta)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(getBuildGraphDelta)).toHaveBeenLastCalledWith(
      "inv-live",
      10,
    );

    await advance(1000);
    expect(vi.mocked(getBuildGraphDelta)).toHaveBeenCalledTimes(2);
    await advance(2000);
    expect(vi.mocked(getBuildGraphDelta)).toHaveBeenCalledTimes(3);
    await advance(4999);
    expect(vi.mocked(getBuildGraphDelta)).toHaveBeenCalledTimes(3);

    deltaPage = {
      next_seq: 11,
      summary_seq: 7,
      build_status: "in_progress",
      deltas: [
        {
          label: "//app:server",
          status: "done",
          mnemonic: "Rustc",
          cached: false,
          duration_ms: 850,
          test_status: null,
        },
      ],
      resync_required: false,
    };
    await advance(1);
    expect(vi.mocked(getBuildGraphDelta)).toHaveBeenCalledTimes(4);
    expect(result.current.graph?.nodes[0].status).toBe("done");
    expect(onSummaryAdvance).toHaveBeenCalledTimes(1);
    expect(onBuildTerminal).not.toHaveBeenCalled();

    deltaPage = {
      next_seq: 12,
      summary_seq: 8,
      build_status: "success",
      deltas: [],
      resync_required: false,
    };
    await advance(1000);
    expect(vi.mocked(getBuildGraphDelta)).toHaveBeenCalledTimes(5);
    expect(onBuildTerminal).toHaveBeenCalledTimes(1);

    await advance(10_000);
    expect(vi.mocked(getBuildGraphDelta)).toHaveBeenCalledTimes(5);
    unmount();
  });

  it("applies authenticated WebSocket graph_delta with seq deduplication and resync", async () => {
    anonymous = false;
    vi.mocked(getBuildGraph).mockResolvedValue(sampleGraph());

    const { result, unmount } = renderHook(() =>
      useBuildGraph(
        "inv-ws",
        { limit: 50 },
        { initialBuildStatus: "in_progress" },
      ),
    );
    await advance(0);
    expect(wsHandler).not.toBeNull();
    expect(vi.mocked(getBuildGraphDelta)).not.toHaveBeenCalled();

    await act(async () => {
      wsHandler?.({
        type: "graph_delta",
        invocation_id: "inv-ws",
        seq: 10,
        deltas: [
          {
            label: "//app:server",
            status: "failed",
            mnemonic: "Rustc",
            cached: false,
            duration_ms: 500,
            test_status: null,
          },
        ],
      });
    });
    expect(result.current.graph?.nodes[0].status).toBe("pending");

    await act(async () => {
      wsHandler?.({
        type: "graph_delta",
        invocation_id: "inv-ws",
        seq: 11,
        deltas: [
          {
            label: "//app:server",
            status: "failed",
            mnemonic: "Rustc",
            cached: false,
            duration_ms: 500,
            test_status: null,
          },
        ],
      });
    });
    expect(result.current.graph?.nodes[0].status).toBe("failed");

    await act(async () => {
      wsHandler?.({ type: "resync" });
      await Promise.resolve();
    });
    expect(vi.mocked(getBuildGraph)).toHaveBeenCalledTimes(2);
    unmount();
  });

  it("triggers quiet snapshot resync on unseen failed target via REST delta and WebSocket", async () => {
    vi.mocked(getBuildGraph).mockResolvedValue(sampleGraph());
    vi.mocked(getBuildGraphDelta).mockResolvedValueOnce({
      next_seq: 11,
      summary_seq: 6,
      build_status: "in_progress",
      deltas: [
        {
          label: "//dep:new_failure",
          status: "failed",
          mnemonic: "CppCompile",
          cached: false,
          duration_ms: 120,
          test_status: null,
        },
      ],
      resync_required: false,
    });

    const restHook = renderHook(() =>
      useBuildGraph(
        "inv-resync-rest",
        { limit: 50 },
        { initialBuildStatus: "in_progress" },
      ),
    );
    await advance(0);
    expect(vi.mocked(getBuildGraph)).toHaveBeenCalledTimes(1);

    await advance(1000);
    expect(vi.mocked(getBuildGraph)).toHaveBeenCalledTimes(2);
    restHook.unmount();

    vi.mocked(getBuildGraph).mockClear();
    anonymous = false;
    const wsHook = renderHook(() =>
      useBuildGraph(
        "inv-resync-ws",
        { limit: 50 },
        { initialBuildStatus: "in_progress" },
      ),
    );
    await advance(0);
    expect(vi.mocked(getBuildGraph)).toHaveBeenCalledTimes(1);

    await act(async () => {
      wsHandler?.({
        type: "graph_delta",
        invocation_id: "inv-resync-ws",
        seq: 11,
        deltas: [
          {
            label: "//dep:ws_failure",
            status: "failed",
            mnemonic: "CppCompile",
            cached: false,
            duration_ms: 90,
            test_status: null,
          },
        ],
      });
      await Promise.resolve();
    });
    expect(vi.mocked(getBuildGraph)).toHaveBeenCalledTimes(2);
    wsHook.unmount();
  });

  it("does not abort or duplicate snapshot refresh when initialBuildStatus flips to terminal after onBuildTerminal", async () => {
    vi.mocked(getBuildGraph)
      .mockResolvedValueOnce(sampleGraph())
      .mockResolvedValueOnce(sampleGraph({ build_status: "success", next_seq: 12 }));
    vi.mocked(getBuildGraphDelta).mockResolvedValueOnce({
      next_seq: 12,
      summary_seq: 8,
      build_status: "success",
      deltas: [],
      resync_required: false,
    });
    const onBuildTerminal = vi.fn();

    const { rerender, unmount } = renderHook(
      ({ status }: { status: "in_progress" | "success" }) =>
        useBuildGraph(
          "inv-term",
          { limit: 50 },
          { initialBuildStatus: status, onBuildTerminal },
        ),
      { initialProps: { status: "in_progress" as "in_progress" | "success" } },
    );
    await advance(0);
    expect(vi.mocked(getBuildGraph)).toHaveBeenCalledTimes(1);

    await advance(1000);
    expect(onBuildTerminal).toHaveBeenCalledTimes(1);
    expect(vi.mocked(getBuildGraph)).toHaveBeenCalledTimes(2);

    rerender({ status: "success" });
    await advance(0);
    expect(vi.mocked(getBuildGraph)).toHaveBeenCalledTimes(2);
    unmount();
  });

  it("clears previous build graph, ignores stale in-flight pollDelta on buildId switch, and cancels quiet 503 timers on unmount", async () => {
    let resolveStaleDelta!: (page: GraphDeltaPage) => void;
    vi.mocked(getBuildGraph)
      .mockResolvedValueOnce(sampleGraph({ build_status: "in_progress" }))
      .mockRejectedValueOnce(
        new GraphSnapshotError({
          state: "error",
          tenant: "acme",
          workspace: "demo",
          meta: null,
          error: "build B snapshot failed",
        }),
      );
    vi.mocked(getBuildGraphDelta).mockImplementationOnce(
      () =>
        new Promise<GraphDeltaPage>((resolve) => {
          resolveStaleDelta = resolve;
        }),
    );

    const onBuildTerminal = vi.fn();
    const { result, rerender, unmount } = renderHook(
      ({ id }: { id: string }) =>
        useBuildGraph(
          id,
          { limit: 50 },
          { initialBuildStatus: "in_progress", onBuildTerminal },
        ),
      { initialProps: { id: "inv-a" } },
    );
    await advance(0);
    expect(result.current.graph?.nodes).toHaveLength(2);

    await advance(1000);
    expect(vi.mocked(getBuildGraphDelta)).toHaveBeenCalledWith("inv-a", 10);

    rerender({ id: "inv-b" });
    await advance(0);
    expect(result.current.graph).toBeNull();
    expect(result.current.snapshotError).toBe("build B snapshot failed");

    await act(async () => {
      resolveStaleDelta({
        next_seq: 99,
        summary_seq: 99,
        build_status: "success",
        deltas: [],
        resync_required: false,
      });
      await Promise.resolve();
    });
    expect(onBuildTerminal).not.toHaveBeenCalled();
    expect(result.current.deltaBuildStatus).toBe("in_progress");
    unmount();

    vi.mocked(getBuildGraph).mockClear();
    vi.mocked(getBuildGraphDelta).mockClear();
    vi.mocked(getBuildGraph)
      .mockResolvedValueOnce(sampleGraph({ build_status: "in_progress" }))
      .mockRejectedValueOnce(
        new GraphLoadingError(
          {
            state: "loading",
            tenant: "acme",
            workspace: "demo",
            meta: null,
          },
          1,
        ),
      );
    vi.mocked(getBuildGraphDelta).mockResolvedValueOnce({
      next_seq: 11,
      summary_seq: 6,
      build_status: "in_progress",
      deltas: [],
      resync_required: true,
    });

    const quietTimerHook = renderHook(() =>
      useBuildGraph(
        "inv-quiet-timer",
        { limit: 50 },
        { initialBuildStatus: "in_progress" },
      ),
    );
    await advance(0);
    await advance(1000);
    expect(vi.mocked(getBuildGraph)).toHaveBeenCalledTimes(2);
    quietTimerHook.unmount();
    await advance(10_000);
    expect(vi.mocked(getBuildGraph)).toHaveBeenCalledTimes(2);
  });
});
