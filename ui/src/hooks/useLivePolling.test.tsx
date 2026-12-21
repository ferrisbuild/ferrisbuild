/** @vitest-environment jsdom */

import { act, renderHook } from "@testing-library/react";
import { AxiosError, AxiosHeaders } from "axios";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  getBuild,
  getBuilds,
  getBuildTargets,
  getEvents,
  getLog,
  getStats,
} from "../api/bes";
import type { BuildSummary, GlobalStats } from "../types";
import { useAnonymousPolling, useLiveBuild, useLiveBuilds } from "./useLive";

vi.mock("../auth/oidc", () => ({ isAnonymousPublic: () => true }));
vi.mock("../lib/live", () => ({
  live: { subscribe: vi.fn(() => vi.fn()), onStatus: vi.fn(), status: "live" },
}));
vi.mock("../api/bes", () => ({
  getBuild: vi.fn(),
  getBuilds: vi.fn(),
  getBuildTargets: vi.fn(),
  getEvents: vi.fn(),
  getLog: vi.fn(),
  getStats: vi.fn(),
}));

const build: BuildSummary = {
  invocation_id: "inv-1",
  tenant: "gh-rules-thrift",
  command: "test",
  workspace: "",
  start_time: "2026-01-01T00:00:00Z",
  action_cache_hits: 0,
  pattern: [],
  status: "success",
  total_actions: 0,
  cached_actions: 0,
  remote_cache_hits: 0,
  local_actions: 0,
  failed_actions: 0,
  targets: [],
  errors: [],
  metadata: {
    COMMIT_SHA: "abc123",
    JOB_NAME: "test",
    GITHUB_RUN_ID: "9001",
    GITHUB_RUN_ATTEMPT: "1",
    GRAPH_WORKSPACE: "rules_thrift",
  },
};

const stats: GlobalStats = {
  since: null,
  total_builds: 1,
  in_progress_builds: 0,
  successful_builds: 1,
  failed_builds: 0,
  interrupted_builds: 0,
  probe_builds: 0,
  total_actions: 0,
  executed_actions: 0,
  cached_actions: 0,
  failed_actions: 0,
};

function page(builds: BuildSummary[]) {
  return {
    builds,
    next_cursor: null,
    total: builds.length,
    status_counts: {
      all: builds.length,
      in_progress: builds.filter((item) => item.status === "in_progress")
        .length,
      success: builds.filter((item) => item.status === "success").length,
      failure: builds.filter((item) => item.status === "failure").length,
      interrupted: 0,
      probe: 0,
    },
  };
}

function httpError(status: number) {
  const config = { headers: new AxiosHeaders() };
  return new AxiosError(
    `Request failed with status code ${status}`,
    "ERR_BAD_REQUEST",
    config,
    undefined,
    { status, statusText: "", headers: {}, config, data: "" },
  );
}

async function advance(ms: number) {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(ms);
  });
}

describe("anonymous polling behavior", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.mocked(getStats).mockResolvedValue(stats);
    vi.mocked(getEvents).mockResolvedValue([]);
    vi.mocked(getBuildTargets).mockResolvedValue([]);
    vi.mocked(getLog).mockResolvedValue("");
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.clearAllMocks();
    vi.restoreAllMocks();
  });

  it("uses fresh results for 1, 2, 5 second delays and resets on new content", async () => {
    let value = 0;
    const snapshot = vi.fn(async () => ({
      ok: true as const,
      data: { value },
    }));
    const { unmount } = renderHook(() =>
      useAnonymousPolling<{ value: number }>(
        true,
        snapshot,
        (data) => data.value,
        () => true,
      ),
    );

    await advance(1000);
    expect(snapshot).toHaveBeenCalledTimes(1);
    await advance(1000);
    expect(snapshot).toHaveBeenCalledTimes(2);
    await advance(2000);
    expect(snapshot).toHaveBeenCalledTimes(3);
    await advance(4999);
    expect(snapshot).toHaveBeenCalledTimes(3);
    value = 1;
    await advance(1);
    expect(snapshot).toHaveBeenCalledTimes(4);
    await advance(1000);
    expect(snapshot).toHaveBeenCalledTimes(5);
    unmount();
  });

  it("backs off errors exponentially and resumes the normal cadence after recovery", async () => {
    let failing = true;
    const snapshot = vi.fn(async () =>
      failing
        ? { ok: false as const }
        : { ok: true as const, data: { value: 1 } },
    );
    const { unmount } = renderHook(() =>
      useAnonymousPolling<{ value: number }>(
        true,
        snapshot,
        (data) => data.value,
        () => true,
      ),
    );

    await advance(1000);
    expect(snapshot).toHaveBeenCalledTimes(1);
    await advance(1000);
    expect(snapshot).toHaveBeenCalledTimes(2);
    await advance(2000);
    expect(snapshot).toHaveBeenCalledTimes(3);
    await advance(3999);
    expect(snapshot).toHaveBeenCalledTimes(3);
    await advance(1);
    expect(snapshot).toHaveBeenCalledTimes(4);
    failing = false;
    await advance(8000);
    expect(snapshot).toHaveBeenCalledTimes(5);
    await advance(1000);
    expect(snapshot).toHaveBeenCalledTimes(6);
    unmount();
  });

  it("pauses while hidden and wakes immediately on visibilitychange", async () => {
    const hidden = vi.spyOn(document, "hidden", "get").mockReturnValue(true);
    const snapshot = vi.fn(async () => ({
      ok: true as const,
      data: { value: 0 },
    }));
    const { unmount } = renderHook(() =>
      useAnonymousPolling<{ value: number }>(
        true,
        snapshot,
        (data) => data.value,
        () => true,
      ),
    );

    await advance(5000);
    expect(snapshot).not.toHaveBeenCalled();
    hidden.mockReturnValue(false);
    await act(async () => {
      document.dispatchEvent(new Event("visibilitychange"));
      await Promise.resolve();
    });
    expect(snapshot).toHaveBeenCalledTimes(1);
    unmount();
  });

  it("discovers a second sequential invocation after the first one finished", async () => {
    let current = [build];
    vi.mocked(getBuilds).mockImplementation(async (query) =>
      page(query?.status === "in_progress" ? [] : current),
    );
    const { result, unmount } = renderHook(() =>
      useLiveBuilds(50, undefined, { job: "test", follow: true }),
    );
    await advance(0);
    expect(result.current.builds).toHaveLength(1);

    current = [build, { ...build, invocation_id: "inv-2" }];
    await advance(1000);
    expect(result.current.builds.map((item) => item.invocation_id)).toEqual([
      "inv-1",
      "inv-2",
    ]);
    unmount();
  });

  it("refreshes a running detail once at the terminal state and then stops", async () => {
    let current: BuildSummary = { ...build, status: "in_progress" };
    vi.mocked(getBuild).mockImplementation(async () => current);
    const { result, unmount } = renderHook(() => useLiveBuild("inv-1"));
    await advance(0);
    expect(result.current.build?.status).toBe("in_progress");

    current = { ...current, status: "success" };
    await advance(1000);
    expect(result.current.build?.status).toBe("success");
    const calls = vi.mocked(getBuild).mock.calls.length;
    await advance(10_000);
    expect(vi.mocked(getBuild)).toHaveBeenCalledTimes(calls);
    unmount();
  });

  it("polls only visible tab resources anonymously and suppresses polling on the graph tab", async () => {
    let current: BuildSummary = { ...build, status: "in_progress" };
    vi.mocked(getBuild).mockImplementation(async () => current);

    const { rerender, unmount } = renderHook(
      ({ tab }: { tab: "overview" | "targets" | "output" | "graph" }) =>
        useLiveBuild("inv-1", tab),
      {
        initialProps: {
          tab: "overview" as "overview" | "targets" | "output" | "graph",
        },
      },
    );
    await advance(0);
    vi.mocked(getBuild).mockClear();
    vi.mocked(getBuildTargets).mockClear();
    vi.mocked(getEvents).mockClear();
    vi.mocked(getLog).mockClear();

    await advance(1000);
    expect(vi.mocked(getBuild)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(getBuildTargets)).not.toHaveBeenCalled();
    expect(vi.mocked(getEvents)).not.toHaveBeenCalled();
    expect(vi.mocked(getLog)).not.toHaveBeenCalled();

    rerender({ tab: "targets" });
    await advance(0);
    expect(vi.mocked(getBuildTargets)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(getEvents)).not.toHaveBeenCalled();
    expect(vi.mocked(getLog)).not.toHaveBeenCalled();

    vi.mocked(getBuild).mockClear();
    vi.mocked(getBuildTargets).mockClear();
    rerender({ tab: "output" });
    await advance(0);
    expect(vi.mocked(getBuild)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(getEvents)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(getLog)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(getBuildTargets)).not.toHaveBeenCalled();

    vi.mocked(getBuild).mockClear();
    vi.mocked(getEvents).mockClear();
    vi.mocked(getLog).mockClear();
    rerender({ tab: "graph" });
    await advance(10_000);
    expect(vi.mocked(getBuild)).not.toHaveBeenCalled();
    expect(vi.mocked(getBuildTargets)).not.toHaveBeenCalled();
    expect(vi.mocked(getEvents)).not.toHaveBeenCalled();
    expect(vi.mocked(getLog)).not.toHaveBeenCalled();

    current = { ...current, status: "success" };
    rerender({ tab: "overview" });
    await advance(0);
    expect(vi.mocked(getBuild)).toHaveBeenCalled();
    expect(vi.mocked(getBuildTargets)).toHaveBeenCalled();
    expect(vi.mocked(getEvents)).toHaveBeenCalled();
    expect(vi.mocked(getLog)).toHaveBeenCalled();
    unmount();
  });

  it("stops polling a build the server answers 404 for", async () => {
    vi.mocked(getBuild).mockRejectedValue(httpError(404));
    const { result, unmount } = renderHook(() => useLiveBuild("inv-1"));
    await advance(0);
    expect(result.current.notFound).toBe(true);
    const calls = vi.mocked(getBuild).mock.calls.length;

    await advance(60_000);
    expect(vi.mocked(getBuild).mock.calls.length).toBe(calls);
    unmount();
  });

  it("does not report other load errors as not found", async () => {
    vi.mocked(getBuild).mockRejectedValue(httpError(500));
    const { result, unmount } = renderHook(() => useLiveBuild("inv-1"));
    await advance(0);
    expect(result.current.error).toBe("Request failed with status code 500");
    expect(result.current.notFound).toBe(false);
    unmount();
  });

  it("clears not found and polls again after moving to a visible build", async () => {
    vi.mocked(getBuild).mockImplementation(async (id) => {
      if (id === "inv-1") throw httpError(404);
      return { ...build, invocation_id: id, status: "in_progress" };
    });
    const { result, rerender, unmount } = renderHook(
      ({ id }) => useLiveBuild(id),
      { initialProps: { id: "inv-1" } },
    );
    await advance(0);
    expect(result.current.notFound).toBe(true);

    rerender({ id: "inv-2" });
    await advance(0);
    expect(result.current.notFound).toBe(false);
    expect(result.current.build?.invocation_id).toBe("inv-2");
    const calls = vi.mocked(getBuild).mock.calls.length;

    await advance(1000);
    expect(vi.mocked(getBuild).mock.calls.length).toBeGreaterThan(calls);
    unmount();
  });
});
