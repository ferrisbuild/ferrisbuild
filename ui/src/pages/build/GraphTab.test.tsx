/** @vitest-environment jsdom */

import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  GraphLoadingError,
  GraphSnapshotError,
  getBuildGraph,
  getBuildGraphDelta,
} from "@/api/graph";
import type { GraphCanvasProps } from "@/components/graph/GraphCanvas";
import { overlayStatusLabel } from "@/components/graph/GraphNode";
import { MAX_GRAPH_LOADING_RETRIES } from "@/hooks/useBuildGraph";
import type { BuildSummary, TargetExecution } from "@/types";
import type { BuildGraph } from "@/types/graph";
import GraphTab from "./GraphTab";

vi.mock("@/auth/oidc", () => ({
  isAnonymousPublic: () => true,
}));

vi.mock("@/lib/live", () => ({
  live: { subscribe: vi.fn(() => vi.fn()) },
}));

vi.mock("@/api/graph", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/api/graph")>();
  return {
    ...actual,
    getBuildGraph: vi.fn(),
    getBuildGraphDelta: vi.fn(),
  };
});

vi.mock("@/components/graph/GraphCanvas", () => ({
  default: ({
    focus,
    items,
    direction,
    onSelectNode,
  }: GraphCanvasProps) => (
    <div data-testid="graph-canvas" data-direction={direction}>
      {focus && (
        <div data-testid="canvas-focus">
          {focus.label}{" "}
          {focus.build_overlay ? overlayStatusLabel(focus.build_overlay) : ""}
        </div>
      )}
      {items.map((item) => (
        <button
          key={item.label}
          type="button"
          onClick={() => onSelectNode(item.label)}
        >
          {item.label}{" "}
          {item.build_overlay ? overlayStatusLabel(item.build_overlay) : ""}
        </button>
      ))}
    </div>
  ),
}));

const build: BuildSummary = {
  invocation_id: "inv-1",
  command: "test",
  workspace: "",
  start_time: "2026-01-01T00:00:00Z",
  action_cache_hits: 0,
  pattern: [],
  status: "success",
  total_actions: 3,
  cached_actions: 1,
  remote_cache_hits: 0,
  local_actions: 2,
  failed_actions: 1,
  targets: [],
  errors: [],
  metadata: { GRAPH_WORKSPACE: "rules_thrift-e2e-fbthrift" },
};

const target: TargetExecution = {
  label: "//amb:left_and_right_cc",
  target_kind: "cc_library",
  invocation_id: "inv-1",
  status: "failure",
  tags: [],
  build_duration_ms: 1000,
  action_duration_ms: 2000,
  action_count: 3,
  cached_actions: 1,
  failed_actions: 1,
  env_vars: {},
  cache_hits: 1,
  cache_misses: 2,
  missed_mnemonics: {},
};

function sampleGraph(overrides: Partial<BuildGraph> = {}): BuildGraph {
  return {
    state: "ready",
    build_status: "success",
    next_seq: 4,
    summary_seq: 4,
    total: 2,
    offset: 0,
    limit: 50,
    focus: null,
    nodes: [
      {
        label: "//amb:left_and_right_cc",
        node_type: "rule",
        kind: "cc_library",
        status: "failed",
        mnemonic: "CppCompile",
        cached: false,
        duration_ms: 2000,
        test_status: null,
        failed_attempts: [
          {
            configuration_id: "k8-fastbuild",
            aspect: "",
            run: 1,
            shard: null,
            attempt: 2,
            status: "FAILED",
          },
        ],
      },
      {
        label: "//lib:base",
        node_type: "rule",
        kind: "cc_library",
        status: "cached",
        mnemonic: "CppCompile",
        cached: true,
        duration_ms: 100,
        test_status: null,
        failed_attempts: [],
      },
    ],
    edges: [],
    degraded: null,
    ...overrides,
  };
}

function renderTab(
  customBuild: BuildSummary = build,
  customTargets: TargetExecution[] = [target],
) {
  return render(
    <MemoryRouter>
      <GraphTab build={customBuild} targets={customTargets} />
    </MemoryRouter>,
  );
}

describe("GraphTab", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.mocked(getBuildGraphDelta).mockResolvedValue({
      next_seq: 4,
      summary_seq: 4,
      build_status: "success",
      deltas: [],
      resync_required: false,
    });
  });

  afterEach(() => {
    cleanup();
    vi.useRealTimers();
    vi.clearAllMocks();
  });

  it("renders interactive 1-hop canvas, focus expansion with failed_attempts, direction toggle, and status filter", async () => {
    vi.mocked(getBuildGraph).mockImplementation(async (_id, query) => {
      if (query?.focus === "//amb:left_and_right_cc") {
        return sampleGraph({
          focus: sampleGraph().nodes[0],
          nodes: [sampleGraph().nodes[1]],
          total: 1,
          limit: 49,
        });
      }
      return sampleGraph();
    });

    renderTab();
    await act(async () => {
      await Promise.resolve();
    });

    expect(screen.getByTestId("graph-canvas")).toBeTruthy();
    expect(screen.getByText(/\/\/amb:left_and_right_cc Failed/)).toBeTruthy();

    fireEvent.click(screen.getByText(/\/\/amb:left_and_right_cc Failed/));
    await act(async () => {
      await Promise.resolve();
    });

    expect(vi.mocked(getBuildGraph)).toHaveBeenLastCalledWith("inv-1", {
      focus: "//amb:left_and_right_cc",
      direction: "children",
      status: undefined,
      offset: 0,
      limit: 49,
    });
    expect(screen.getByText(/Failed attempts \(1\)/)).toBeTruthy();
    expect(screen.getByText(/cfg=k8-fastbuild/)).toBeTruthy();
    expect(screen.getByText("Build history")).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: "Cached" }));
    await act(async () => {
      await Promise.resolve();
    });
    expect(vi.mocked(getBuildGraph)).toHaveBeenLastCalledWith("inv-1", {
      focus: "//amb:left_and_right_cc",
      direction: "children",
      status: "cached",
      offset: 0,
      limit: 49,
    });
  });

  it("explains stale snapshots and expected probe failures honestly", async () => {
    vi.mocked(getBuildGraph).mockResolvedValue(
      sampleGraph({ state: "stale", build_status: "failure" }),
    );
    renderTab({
      ...build,
      status: "failure",
      metadata: { ...build.metadata, FERRIS_PROBE: "expect_failures" },
    });
    await act(async () => {
      await Promise.resolve();
    });

    expect(screen.getByText("Stale snapshot")).toBeTruthy();
    expect(screen.getByText(/post-build graph job/)).toBeTruthy();
    expect(
      screen.getByText(/\/\/amb:left_and_right_cc failed · expected/),
    ).toBeTruthy();
    expect(screen.getByText(/validations designed to fail/)).toBeTruthy();
  });

  it("retries HTTP 503 loading 5 times and degrades to BEP table with Retry button", async () => {
    vi.mocked(getBuildGraph).mockRejectedValue(
      new GraphLoadingError(
        {
          state: "loading",
          tenant: "",
          workspace: "rules_thrift-e2e-fbthrift",
          meta: null,
        },
        1,
      ),
    );
    renderTab();
    await act(async () => {
      await Promise.resolve();
    });

    expect(screen.getByText("Loading dependency graph index")).toBeTruthy();
    expect(screen.queryByText("Graph still loading")).toBeNull();

    for (let i = 0; i < MAX_GRAPH_LOADING_RETRIES; i++) {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1000);
      });
    }

    expect(screen.getByText("Graph still loading")).toBeTruthy();
    expect(screen.getByText("//amb:left_and_right_cc")).toBeTruthy();

    vi.mocked(getBuildGraph).mockResolvedValueOnce(sampleGraph());
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    await act(async () => {
      await Promise.resolve();
    });
    expect(screen.getByTestId("graph-canvas")).toBeTruthy();
  });

  it("degrades immediately on snapshot error, traversal_limit, and unavailable states", async () => {
    vi.mocked(getBuildGraph).mockRejectedValueOnce(
      new GraphSnapshotError({
        state: "error",
        tenant: "",
        workspace: "rules_thrift-e2e-fbthrift",
        meta: null,
        error: "corrupt snapshot",
      }),
    );
    const { unmount } = renderTab();
    await act(async () => {
      await Promise.resolve();
    });
    expect(screen.getByText("Snapshot error")).toBeTruthy();
    expect(screen.getByText("corrupt snapshot")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Retry" })).toBeTruthy();
    unmount();

    vi.mocked(getBuildGraph).mockResolvedValueOnce(
      sampleGraph({
        state: "unavailable",
        degraded: "traversal_limit",
      }),
    );
    const second = renderTab();
    await act(async () => {
      await Promise.resolve();
    });
    expect(screen.getByText("Traversal limit")).toBeTruthy();
    expect(screen.getByText(/partial dependency graph/)).toBeTruthy();
    expect(screen.queryByTestId("graph-canvas")).toBeNull();
    second.unmount();

    vi.mocked(getBuildGraph).mockResolvedValueOnce(
      sampleGraph({
        state: "unavailable",
        degraded: "bep",
        nodes: [],
        total: 0,
      }),
    );
    renderTab({ ...build, metadata: {} }, []);
    await act(async () => {
      await Promise.resolve();
    });
    expect(screen.getByText(/No GRAPH_WORKSPACE metadata/)).toBeTruthy();
    expect(
      screen.getByText("Waiting for target completion events."),
    ).toBeTruthy();
  });
});
