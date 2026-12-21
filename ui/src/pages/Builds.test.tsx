/** @vitest-environment jsdom */

import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { useLiveBuild, useLiveBuilds } from "@/hooks/useLive";
import type { BuildSummary } from "@/types";
import BuildDetail from "./BuildDetail";
import Builds from "./Builds";

vi.mock("@/hooks/useLive", () => ({
  useAnonymousPolling: vi.fn(),
  useLiveBuild: vi.fn(),
  useLiveBuilds: vi.fn(),
}));
vi.mock("@/api/graph", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/api/graph")>();
  return {
    ...actual,
    getBuildGraph: vi.fn(async () => ({
      state: "unavailable",
      build_status: "success",
      next_seq: 1,
      summary_seq: 1,
      total: 0,
      offset: 0,
      limit: 50,
      focus: null,
      nodes: [],
      edges: [],
      degraded: "bep",
    })),
    getBuildGraphDelta: vi.fn(async () => ({
      next_seq: 1,
      summary_seq: 1,
      build_status: "success",
      deltas: [],
      resync_required: false,
    })),
  };
});
vi.mock("./build/InputsTab", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./build/InputsTab")>();
  return { ...actual, useBuildInputs: () => ({ inputs: null, error: null }) };
});

function makeBuild(
  id: string,
  overrides: Partial<BuildSummary> = {},
): BuildSummary {
  return {
    invocation_id: id,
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
      JOB_NAME: "ferris (root)",
      GITHUB_RUN_ID: "9001",
      GITHUB_RUN_ATTEMPT: "2",
      GRAPH_WORKSPACE: "rules_thrift",
    },
    ...overrides,
  };
}

function listResult(builds: BuildSummary[], retainedTotal = builds.length) {
  return {
    builds,
    running: builds.filter((build) => build.status === "in_progress"),
    total: builds.length,
    statusCounts: {
      all: retainedTotal,
      in_progress: 0,
      success: builds.filter((build) => build.status === "success").length,
      failure: builds.filter((build) => build.status === "failure").length,
      interrupted: 0,
      probe: 0,
    },
    hasMore: false,
    loadMore: vi.fn(),
    loadingMore: false,
    stats: null,
    loading: false,
    error: null,
  };
}

function LocationProbe() {
  const location = useLocation();
  return (
    <output data-testid="location">{`${location.pathname}${location.search}`}</output>
  );
}

function currentLocation() {
  return new URL(
    screen.getByTestId("location").textContent ?? "",
    "http://ferris.test",
  );
}

function renderAt(path: string) {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <LocationProbe />
      <Routes>
        <Route path="/builds" element={<Builds />} />
        <Route path="/builds/:id" element={<BuildDetail />} />
      </Routes>
    </MemoryRouter>,
  );
}

const filteredPath =
  "/builds?tenant=gh-rules-thrift&job=ferris%20(root)&run_id=9001&attempt=2&commit=abc123";

describe("build navigation", () => {
  beforeEach(() => {
    vi.mocked(useLiveBuild).mockReturnValue({
      build: makeBuild("inv/1"),
      targets: [],
      events: [],
      failures: [],
      log: "",
      loading: false,
      error: null,
      notFound: false,
      refreshSummary: vi.fn(),
      refreshFinal: vi.fn(),
    });
  });

  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  it("lands on the encoded invocation, shows its workspace and returns without a redirect loop", async () => {
    const build = makeBuild("inv/1");
    vi.mocked(useLiveBuilds).mockReturnValue(listResult([build]));
    renderAt(filteredPath);

    await waitFor(() =>
      expect(currentLocation().pathname).toBe("/builds/inv%2F1"),
    );
    expect(screen.getAllByText("rules_thrift").length).toBeGreaterThan(0);
    expect(currentLocation().searchParams.get("tab")).toBe("graph");
    expect(useLiveBuild).toHaveBeenCalledWith("inv/1", "graph");
    const tabsList = screen.getByRole("tablist");
    expect(tabsList.className).toContain("flex-wrap");
    expect(tabsList.className).toContain("max-w-full");

    fireEvent.click(screen.getByRole("link", { name: "Back to builds" }));
    await waitFor(() => expect(currentLocation().pathname).toBe("/builds"));
    await act(async () => {
      await Promise.resolve();
    });
    expect(currentLocation().pathname).toBe("/builds");
    expect(currentLocation().searchParams.get("job")).toBe("ferris (root)");
    expect(currentLocation().searchParams.get("tab")).toBeNull();
    expect(screen.getByLabelText("Run filter")).toHaveProperty("value", "9001");
  });

  it("keeps the list open when a status filter leaves one match and preserves query on row clicks", async () => {
    const first = makeBuild("inv/1");
    const second = makeBuild("inv/2", {
      metadata: { ...first.metadata, GRAPH_WORKSPACE: "rules_thrift-gazelle" },
    });
    vi.mocked(useLiveBuilds).mockImplementation((_pageSize, status) =>
      status === "probe"
        ? listResult([second], 2)
        : listResult([first, second], 2),
    );
    renderAt(filteredPath);

    fireEvent.click(screen.getByRole("tab", { name: /Probes/ }));
    await waitFor(() => expect(screen.getByText("inv/2")).toBeTruthy());
    expect(currentLocation().pathname).toBe("/builds");

    fireEvent.click(screen.getByRole("tab", { name: /All/ }));
    await waitFor(() => expect(screen.getByText("inv/1")).toBeTruthy());
    fireEvent.click(screen.getByText("inv/1"));
    await waitFor(() =>
      expect(currentLocation().pathname).toBe("/builds/inv%2F1"),
    );
    expect(currentLocation().searchParams.get("job")).toBe("ferris (root)");
    expect(currentLocation().searchParams.get("run_id")).toBe("9001");
    expect(currentLocation().searchParams.get("attempt")).toBe("2");
    const sibling = screen
      .getAllByRole("link")
      .find((link) => link.textContent?.includes("inv/2"));
    expect(sibling?.getAttribute("href")).toContain("/builds/inv%2F2?");
    expect(sibling?.getAttribute("href")).toContain("run_id=9001");
  });

  it("keeps active selectors while waiting and does not mistake search misses for missing BES events", async () => {
    vi.mocked(useLiveBuilds).mockReturnValue(listResult([], 0));
    const view = renderAt(filteredPath);

    expect(screen.getByText("waiting for first BES event")).toBeTruthy();
    expect(screen.getByLabelText("Run filter")).toHaveProperty("value", "9001");
    expect(screen.getByLabelText("Attempt filter")).toHaveProperty(
      "value",
      "2",
    );
    view.unmount();

    vi.mocked(useLiveBuilds).mockReturnValue(
      listResult([makeBuild("inv/1"), makeBuild("inv/2")], 2),
    );
    renderAt(filteredPath);
    fireEvent.change(
      screen.getByPlaceholderText("Invocation, pattern, user, branch…"),
      { target: { value: "no-match" } },
    );
    expect(screen.queryByText("waiting for first BES event")).toBeNull();
    expect(
      screen.getByText(/Nothing in the .* loaded builds matches/),
    ).toBeTruthy();
    expect(currentLocation().pathname).toBe("/builds");
  });
});
