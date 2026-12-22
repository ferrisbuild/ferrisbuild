/** @vitest-environment jsdom */

import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { getCiJobLog, getCiJobs } from "@/api/bes";
import { login } from "@/auth/oidc";
import { useLiveBuild, useLiveBuilds } from "@/hooks/useLive";
import type { BuildSummary, CiJobView, TargetExecution } from "@/types";
import BuildDetail from "./BuildDetail";

vi.mock("@/api/bes", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/api/bes")>();
  return {
    ...actual,
    getCiJobs: vi.fn(async () => []),
    getCiJobLog: vi.fn(async () => ""),
  };
});

const session = vi.hoisted(() => ({ anonymous: true, signsIn: true }));

vi.mock("@/auth/oidc", () => ({
  isAnonymousPublic: () => session.anonymous,
  get signsIn() {
    return session.signsIn;
  },
  login: vi.fn(),
}));
vi.mock("@/hooks/useLive", () => ({
  useAnonymousPolling: vi.fn(),
  useLiveBuild: vi.fn(),
  useLiveBuilds: vi.fn(),
}));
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
    tenant: "gh-acme",
    command: "build",
    workspace: "app",
    start_time: "2026-01-01T00:00:00Z",
    end_time: "2026-01-01T00:00:02Z",
    duration_ms: 2000,
    action_cache_hits: 0,
    pattern: ["//:invalid_target"],
    status: "failure",
    total_actions: 3,
    cached_actions: 0,
    remote_cache_hits: 0,
    local_actions: 0,
    failed_actions: 1,
    runners: { internal: 2 },
    targets: ["//:invalid_target"],
    errors: ["ValidationAction failed: expected diagnostic"],
    metadata: {
      REPO_URL: "https://github.com/acme/app",
      COMMIT_SHA: "0123456789abcd",
      JOB_NAME: "ci (root)",
      GITHUB_RUN_ID: "12345",
      GITHUB_RUN_ATTEMPT: "1",
      FERRIS_PROBE: "expect_failures",
    },
    ...overrides,
  };
}

function makeTarget(
  overrides: Partial<TargetExecution> = {},
): TargetExecution {
  return {
    label: "//:invalid_target",
    target_kind: "py_library rule",
    invocation_id: "00000000-0000-0000-0000-000000000002",
    status: "success",
    tags: [],
    build_duration_ms: 0,
    action_duration_ms: 0,
    action_count: 1,
    cached_actions: 0,
    failed_actions: 0,
    env_vars: {},
    cache_hits: 0,
    cache_misses: 0,
    missed_mnemonics: {},
    ...overrides,
  };
}

function listResult(builds: BuildSummary[], total = builds.length) {
  return {
    builds,
    running: [],
    total,
    statusCounts: {
      all: total,
      in_progress: 0,
      success: 0,
      failure: 0,
      interrupted: 0,
      probe: total,
    },
    hasMore: false,
    loadMore: vi.fn(),
    loadingMore: false,
    stats: null,
    loading: false,
    error: null,
  };
}

function missingBuild() {
  vi.mocked(useLiveBuild).mockReturnValue({
    build: null,
    targets: [],
    events: [],
    failures: [],
    log: "",
    loading: false,
    error: "Request failed with status code 404",
    notFound: true,
    refreshSummary: vi.fn(),
    refreshFinal: vi.fn(),
  });
}

function renderDetail(
  path = "/builds/00000000-0000-0000-0000-000000000001",
) {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <Routes>
        <Route path="/builds/:id" element={<BuildDetail />} />
      </Routes>
    </MemoryRouter>,
  );
}

describe("build detail of a build the caller cannot see", () => {
  beforeEach(() => {
    vi.mocked(getCiJobs).mockResolvedValue([]);
    vi.mocked(getCiJobLog).mockResolvedValue("");
  });

  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    session.anonymous = true;
    session.signsIn = true;
  });

  it("asks an anonymous visitor to sign in instead of showing the raw 404", () => {
    missingBuild();
    renderDetail();

    expect(screen.queryByText(/status code 404/)).toBeNull();
    expect(
      screen.getByText("This build is private or does not exist."),
    ).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Sign in" }));
    expect(login).toHaveBeenCalledOnce();
  });

  it("shows no sign-in button on a public host that cannot sign in", () => {
    session.signsIn = false;
    missingBuild();
    renderDetail();

    expect(
      screen.getByText("This build is private or does not exist."),
    ).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Sign in" })).toBeNull();
  });

  it("tells a signed-in user the build does not exist", () => {
    session.anonymous = false;
    missingBuild();
    renderDetail();

    expect(screen.queryByText(/status code 404/)).toBeNull();
    expect(screen.getByText("Build not found.")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Sign in" })).toBeNull();
  });
});

describe("probe build detail and sibling selector", () => {
  beforeEach(() => {
    vi.mocked(getCiJobs).mockResolvedValue([]);
    vi.mocked(getCiJobLog).mockResolvedValue("");
  });

  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  it("renders neutral probe KPI, expected-failure notice, accurate executed count, and failed target status", () => {
    const probeBuild = makeBuild("00000000-0000-0000-0000-000000000002");
    const target = makeTarget({
      label: "//:invalid_target",
      target_kind: "py_library rule",
      status: "success",
      failed_actions: 1,
      cache_hits: 0,
      cache_misses: 0,
    });
    vi.mocked(useLiveBuild).mockReturnValue({
      build: probeBuild,
      targets: [target],
      events: [],
      failures: [],
      log: "",
      loading: false,
      error: null,
      notFound: false,
      refreshSummary: vi.fn(),
      refreshFinal: vi.fn(),
    });
    vi.mocked(useLiveBuilds).mockReturnValue(listResult([probeBuild]));

    renderDetail(
      "/builds/00000000-0000-0000-0000-000000000002?tab=overview",
    );

    const failedLabel = screen.getByText("Failed actions");
    const failedValue = failedLabel.nextElementSibling as HTMLElement;
    expect(failedValue.textContent).toBe("1");
    expect(failedValue.className).not.toContain("text-destructive");

    expect(screen.getByText("Expected probe failure")).toBeTruthy();
    expect(screen.getByText("FERRIS_PROBE=expect_failures")).toBeTruthy();
    expect(
      screen.getByText(
        /0 remote cache hits · 1 executed \(1 failed · expected\) · 0 skipped by the action cache/,
      ),
    ).toBeTruthy();

    const commitLinks = screen
      .getAllByRole("link")
      .filter((link) =>
        link
          .getAttribute("href")
          ?.includes("https://github.com/acme/app/commit/0123456789abcd"),
      );
    expect(commitLinks.length).toBeGreaterThan(0);

    const runLinks = screen
      .getAllByRole("link")
      .filter((link) =>
        link
          .getAttribute("href")
          ?.includes("https://github.com/acme/app/actions/runs/12345/attempts/1"),
      );
    expect(runLinks.length).toBeGreaterThan(0);

    cleanup();
    renderDetail(
      "/builds/00000000-0000-0000-0000-000000000002?tab=targets",
    );

    const failedTab = screen.getByRole("tab", { name: /Failed/ });
    expect(failedTab.textContent).toContain("1");
    expect(screen.getByText("//:invalid_target")).toBeTruthy();
    expect(screen.getByText("Failed · expected")).toBeTruthy();
    expect(screen.queryByText("Success")).toBeNull();
  });

  it("keeps destructive styling on non-probe failed builds", () => {
    const realFailure = makeBuild("failed-1", {
      metadata: {
        REPO_URL: "https://github.com/acme/app",
        COMMIT_SHA: "0123456789abcd",
      },
    });
    const target = makeTarget({
      invocation_id: "failed-1",
      label: "//:broken",
      target_kind: "py_test rule",
      status: "failure",
      failed_actions: 1,
    });
    vi.mocked(useLiveBuild).mockReturnValue({
      build: realFailure,
      targets: [target],
      events: [],
      failures: [],
      log: "",
      loading: false,
      error: null,
      notFound: false,
      refreshSummary: vi.fn(),
      refreshFinal: vi.fn(),
    });
    vi.mocked(useLiveBuilds).mockReturnValue(listResult([realFailure]));

    renderDetail("/builds/failed-1?tab=overview");
    const failedValue = screen.getByText("Failed actions")
      .nextElementSibling as HTMLElement;
    expect(failedValue.className).toContain("text-destructive");
    expect(screen.getByText("Errors")).toBeTruthy();
    expect(screen.queryByText("Expected probe failure")).toBeNull();

    cleanup();
    renderDetail("/builds/failed-1?tab=targets");
    expect(screen.getAllByText("Failure").length).toBeGreaterThan(0);
    expect(screen.queryByText("Failed · expected")).toBeNull();
  });

  it("renders a compact sibling invocation bar with searchable floating jump popover", () => {
    const siblings = Array.from({ length: 52 }, (_, index) =>
      makeBuild(`inv-${String(index + 1).padStart(3, "0")}`, {
        pattern: [`//pkg:target_${index + 1}`],
        metadata: {
          REPO_URL: "https://github.com/acme/app",
          COMMIT_SHA: "0123456789abcd",
          JOB_NAME: "ci (root)",
          GITHUB_RUN_ID: "12345",
          GITHUB_RUN_ATTEMPT: "1",
          GRAPH_WORKSPACE: `ws_${index + 1}`,
        },
      }),
    );
    vi.mocked(useLiveBuild).mockReturnValue({
      build: siblings[0],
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
    vi.mocked(useLiveBuilds).mockReturnValue(listResult(siblings, 52));

    renderDetail("/builds/inv-001?job=ci%20(root)&run_id=12345");

    expect(useLiveBuilds).toHaveBeenCalledWith(
      100,
      undefined,
      expect.objectContaining({
        job: "ci (root)",
        run_id: "12345",
      }),
    );
    const bar = screen.getByTestId("sibling-invocations-bar");
    expect(bar.textContent).toContain("1 / 52");
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(screen.queryByText("build //pkg:target_42")).toBeNull();

    const prevButton = screen.getByRole("button", {
      name: "Previous invocation",
    });
    expect(prevButton.hasAttribute("disabled")).toBe(true);
    const nextLink = screen.getByRole("link", { name: "Next invocation" });
    expect(nextLink.getAttribute("href")).toContain("/builds/inv-002?");

    fireEvent.click(screen.getByRole("button", { name: "Jump" }));
    expect(
      screen.getByRole("dialog", { name: "Switch job invocation" }),
    ).toBeTruthy();

    fireEvent.change(
      screen.getByPlaceholderText(
        "Filter by pattern, workspace, status, or id…",
      ),
      { target: { value: "target_42" } },
    );
    const jumpLink = screen.getByRole("link", { name: /target_42/ });
    expect(jumpLink.getAttribute("href")).toContain("/builds/inv-042?");
    expect(screen.queryByText("build //pkg:target_10")).toBeNull();
  });

  it("explains when the current invocation is outside the loaded sibling window", () => {
    const current = makeBuild("inv-140", {
      metadata: {
        REPO_URL: "https://github.com/acme/app",
        COMMIT_SHA: "0123456789abcd",
        JOB_NAME: "ci (root)",
        GITHUB_RUN_ID: "12345",
        GITHUB_RUN_ATTEMPT: "1",
      },
    });
    const latest = Array.from({ length: 100 }, (_, index) =>
      makeBuild(`inv-${String(index + 1).padStart(3, "0")}`, {
        metadata: current.metadata,
      }),
    );
    vi.mocked(useLiveBuild).mockReturnValue({
      build: current,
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
    vi.mocked(useLiveBuilds).mockReturnValue(listResult(latest, 140));

    renderDetail("/builds/inv-140?job=ci%20(root)&run_id=12345");

    const bar = screen.getByTestId("sibling-invocations-bar");
    expect(bar.textContent).toContain("Not in latest 100 of 140");
    expect(
      screen
        .getByRole("button", { name: "Previous invocation" })
        .hasAttribute("disabled"),
    ).toBe(true);
    expect(
      screen
        .getByRole("button", { name: "Next invocation" })
        .hasAttribute("disabled"),
    ).toBe(true);
  });

  it("renders the native CI job banner and runner log on direct build navigation when the surrounding CI job failed", async () => {
    const failedJob: CiJobView = {
      tenant: "gh-acme",
      repository: "acme/app",
      run_id: 1001760000000099,
      attempt: 1,
      job_slug: "integration",
      job_name: "integration",
      context: "FerrisBuild / integration",
      context_hash: "c".repeat(64),
      head_sha: "0123456789abcd",
      pr_number: 9,
      status: "failed",
      summary: "Failed (exit code 1)",
      exit_code: 1,
      has_log: true,
      log_url: `/api/ci-jobs/1001760000000099/1/${"c".repeat(64)}/log?tenant=gh-acme`,
      created_at: "2026-01-01T00:00:00Z",
      finished_at: "2026-01-01T00:01:00Z",
    };
    vi.mocked(getCiJobs).mockResolvedValue([failedJob]);
    vi.mocked(getCiJobLog).mockResolvedValue("post-bazel smoke script failed\n");

    const nativeBuild = makeBuild("inv-native-1", {
      status: "success",
      failed_actions: 0,
      errors: [],
      metadata: {
        REPO_URL: "https://github.com/acme/app",
        COMMIT_SHA: "0123456789abcd",
        JOB_NAME: "integration",
        GITHUB_RUN_ID: "1001760000000099",
        GITHUB_RUN_ATTEMPT: "1",
        FERRIS_CI_SOURCE: "native",
      },
    });
    vi.mocked(useLiveBuild).mockReturnValue({
      build: nativeBuild,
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
    vi.mocked(useLiveBuilds).mockReturnValue(listResult([nativeBuild], 1));

    renderDetail("/builds/inv-native-1");

    await waitFor(() =>
      expect(screen.getByTestId("ci-job-banner")).toBeTruthy(),
    );
    await waitFor(() =>
      expect(screen.getByTestId("ci-job-log").textContent).toContain(
        "post-bazel smoke script failed",
      ),
    );
    expect(screen.getByText("FerrisBuild / integration")).toBeTruthy();
    expect(screen.getByText("Failed (exit code 1)")).toBeTruthy();
  });

  it("polls /api/ci-jobs on BuildDetail while running and surfaces a post-BES failure live", async () => {
    vi.useFakeTimers();
    try {
      const runningJob: CiJobView = {
        tenant: "gh-acme",
        repository: "acme/app",
        run_id: 1001760000000100,
        attempt: 1,
        job_slug: "integration",
        job_name: "integration",
        context: "FerrisBuild / integration",
        context_hash: "e".repeat(64),
        head_sha: "0123456789abcd",
        pr_number: 10,
        status: "running",
        summary: "Running",
        exit_code: null,
        has_log: false,
        log_url: null,
        created_at: "2026-01-01T00:00:00Z",
        started_at: "2026-01-01T00:00:01Z",
      };
      const failedJob: CiJobView = {
        ...runningJob,
        status: "failed",
        summary: "Failed (exit code 3)",
        exit_code: 3,
        has_log: true,
        log_url: `/api/ci-jobs/1001760000000100/1/${"e".repeat(64)}/log?tenant=gh-acme`,
        finished_at: "2026-01-01T00:00:20Z",
      };
      vi.mocked(getCiJobs)
        .mockResolvedValueOnce([runningJob])
        .mockResolvedValueOnce([failedJob]);
      vi.mocked(getCiJobLog).mockResolvedValue("step 2 live failure\n");

      const nativeBuild = makeBuild("inv-native-live", {
        status: "success",
        failed_actions: 0,
        errors: [],
        metadata: {
          REPO_URL: "https://github.com/acme/app",
          COMMIT_SHA: "0123456789abcd",
          JOB_NAME: "integration",
          GITHUB_RUN_ID: "1001760000000100",
          GITHUB_RUN_ATTEMPT: "1",
          FERRIS_CI_SOURCE: "native",
        },
      });
      vi.mocked(useLiveBuild).mockReturnValue({
        build: nativeBuild,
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
      vi.mocked(useLiveBuilds).mockReturnValue(listResult([nativeBuild], 1));

      renderDetail("/builds/inv-native-live");

      await act(async () => {
        await Promise.resolve();
      });
      expect(screen.queryByTestId("ci-job-banner")).toBeNull();

      await act(async () => {
        await vi.advanceTimersByTimeAsync(3000);
      });
      await act(async () => {
        await Promise.resolve();
      });

      expect(screen.getByTestId("ci-job-banner")).toBeTruthy();
      expect(screen.getByText("Failed (exit code 3)")).toBeTruthy();
      expect(screen.getByTestId("ci-job-log").textContent).toContain(
        "step 2 live failure",
      );
      expect(vi.mocked(getCiJobs)).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
    }
  });
});
