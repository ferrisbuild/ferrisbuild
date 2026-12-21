import axios from "axios";
import { useCallback, useEffect, useRef, useState } from "react";
import {
  getBuild,
  getBuilds,
  getBuildTargets,
  getEvents,
  getLog,
  getStats,
} from "../api/bes";
import { isAnonymousPublic } from "../auth/oidc";
import { live, type LiveStatus } from "../lib/live";
import type {
  BuildEvent,
  BuildStatus,
  BuildStatusFilter,
  BuildStatusCounts,
  BuildSummary,
  FailedAction,
  GlobalStats,
  LiveEvent,
  TargetExecution,
  WorkerView,
} from "../types";

export function useLiveStatus() {
  const [status, setStatus] = useState<LiveStatus>(live.status);
  useEffect(() => live.onStatus(setStatus), []);
  return status;
}

function upsertBuild(list: BuildSummary[], build: BuildSummary) {
  const rest = list.filter((b) => b.invocation_id !== build.invocation_id);
  return [build, ...rest].sort((a, b) =>
    (b.start_time ?? "").localeCompare(a.start_time ?? ""),
  );
}

/** Applies the same probe-aware status filter as the BES listing API. */
export function matchesBuildStatusFilter(
  build: Pick<BuildSummary, "status" | "metadata">,
  status?: BuildStatusFilter,
) {
  if (!status) return true;
  const probe =
    build.status === "failure" && build.metadata?.FERRIS_PROBE !== undefined;
  if (status === "probe") return probe;
  if (status === "failure") return build.status === "failure" && !probe;
  return build.status === status;
}

/** The bounded anonymous polling cadence after an unchanged response. */
export function nextAnonymousPollDelay(current: number) {
  return current < 2000 ? 2000 : 5000;
}

type PollResult<T> = { ok: true; data: T } | { ok: false };

type BuildsSnapshot = {
  builds: BuildSummary[];
  running: BuildSummary[];
  total: number;
  statusCounts: BuildStatusCounts | null;
  stats: GlobalStats | null;
};

/** Build detail tabs whose live data requirements differ during anonymous polling. */
export type BuildDetailTab =
  | "overview"
  | "inputs"
  | "targets"
  | "timeline"
  | "output"
  | "graph";

type BuildTabPollSnapshot = {
  build: BuildSummary;
  targets?: TargetExecution[];
  events?: BuildEvent[];
  log?: string;
};

/** Polls fresh snapshots anonymously without opening the public WebSocket. */
export function useAnonymousPolling<T>(
  enabled: boolean,
  snapshot: () => Promise<PollResult<T>>,
  signature: (data: T) => unknown,
  shouldContinue: (data: T) => boolean,
) {
  const pollingRef = useRef({ delay: 1000, errorDelay: 1000, signature: "" });
  const handlersRef = useRef({ signature, shouldContinue });
  handlersRef.current = { signature, shouldContinue };
  useEffect(() => {
    if (!enabled || !isAnonymousPublic()) return;
    pollingRef.current = { delay: 1000, errorDelay: 1000, signature: "" };
    let cancelled = false;
    let inFlight = false;
    let timer: number | undefined;
    const tick = async () => {
      if (cancelled || inFlight) return;
      if (document.hidden) {
        timer = window.setTimeout(tick, 5000);
        return;
      }
      inFlight = true;
      let result: PollResult<T>;
      try {
        result = await snapshot();
      } catch {
        result = { ok: false };
      }
      inFlight = false;
      if (cancelled) return;
      if (document.hidden) {
        timer = window.setTimeout(tick, 5000);
        return;
      }
      if (!result.ok) {
        const delay = pollingRef.current.errorDelay;
        pollingRef.current.errorDelay = Math.min(30_000, delay * 2);
        timer = window.setTimeout(tick, delay);
        return;
      }
      pollingRef.current.errorDelay = 1000;
      const nextSignature = JSON.stringify(
        handlersRef.current.signature(result.data),
      );
      pollingRef.current.delay =
        nextSignature === pollingRef.current.signature
          ? nextAnonymousPollDelay(pollingRef.current.delay)
          : 1000;
      pollingRef.current.signature = nextSignature;
      if (!handlersRef.current.shouldContinue(result.data)) return;
      timer = window.setTimeout(tick, pollingRef.current.delay);
    };
    const onVisibilityChange = () => {
      if (document.hidden || cancelled) return;
      window.clearTimeout(timer);
      void tick();
    };
    document.addEventListener("visibilitychange", onVisibilityChange);
    timer = window.setTimeout(tick, pollingRef.current.delay);
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
      document.removeEventListener("visibilitychange", onVisibilityChange);
    };
  }, [enabled, snapshot]);
}

/** Most running builds the dashboard asks for; the server's page maximum. */
const RUNNING_LIMIT = 500;

/**
 * First page of builds, every running build and the dashboard stats, kept
 * current from the `builds` topic. `loadMore` appends the next page; the
 * server pages by cursor.
 */
export function useLiveBuilds(
  pageSize = 50,
  status?: BuildStatusFilter,
  filters?: {
    tenant?: string;
    commit?: string;
    job?: string;
    run_id?: string;
    attempt?: string;
    follow?: boolean;
  },
) {
  const tenant = filters?.tenant;
  const commit = filters?.commit;
  const job = filters?.job;
  const runId = filters?.run_id;
  const attempt = filters?.attempt;
  const follow = filters?.follow === true;
  const [builds, setBuilds] = useState<BuildSummary[]>([]);
  const [running, setRunning] = useState<BuildSummary[]>([]);
  const [total, setTotal] = useState(0);
  const [statusCounts, setStatusCounts] = useState<BuildStatusCounts | null>(
    null,
  );
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [stats, setStats] = useState<GlobalStats | null>(null);
  const [loading, setLoading] = useState(true);
  const [loadingMore, setLoadingMore] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const requestRef = useRef(0);
  const seenStatusRef = useRef(new Map<string, BuildStatus>());

  /** Reloads the REST snapshot; `quiet` (a resync) keeps the current list on screen. */
  const snapshot = useCallback(
    async (quiet = false) => {
      const requestId = ++requestRef.current;
      if (!quiet) setLoading(true);
      setLoadingMore(false);
      try {
        const [page, runningPage, statsData] = await Promise.all([
          getBuilds({
            limit: pageSize,
            status,
            tenant,
            commit,
            job,
            run_id: runId,
            attempt,
          }),
          getBuilds({
            limit: RUNNING_LIMIT,
            status: "in_progress",
            tenant,
            commit,
            job,
            run_id: runId,
            attempt,
          }),
          getStats(),
        ]);
        if (requestId !== requestRef.current) return { ok: false as const };
        const seen = new Map<string, BuildStatus>();
        for (const item of page.builds)
          seen.set(item.invocation_id, item.status);
        for (const item of runningPage.builds) {
          seen.set(item.invocation_id, item.status);
        }
        seenStatusRef.current = seen;
        setBuilds(page.builds);
        setRunning(runningPage.builds);
        setTotal(page.total);
        setStatusCounts(page.status_counts ?? null);
        setNextCursor(page.next_cursor ?? null);
        setStats(statsData);
        setError(null);
        return {
          ok: true as const,
          data: {
            builds: page.builds,
            running: runningPage.builds,
            total: page.total,
            statusCounts: page.status_counts ?? null,
            stats: statsData,
          },
        };
      } catch (err) {
        if (requestId !== requestRef.current) return { ok: false as const };
        setError(err instanceof Error ? err.message : "Failed to load builds");
        return { ok: false as const };
      } finally {
        if (requestId === requestRef.current) setLoading(false);
      }
    },
    [pageSize, status, tenant, commit, job, runId, attempt],
  );
  const resync = useCallback(() => snapshot(true), [snapshot]);

  const loadMore = useCallback(async () => {
    if (!nextCursor || loadingMore) return;
    const requestId = requestRef.current;
    setLoadingMore(true);
    try {
      const page = await getBuilds({
        limit: pageSize,
        cursor: nextCursor,
        status,
        tenant,
        commit,
        job,
        run_id: runId,
        attempt,
      });
      if (requestId !== requestRef.current) return;
      for (const item of page.builds) {
        seenStatusRef.current.set(item.invocation_id, item.status);
      }
      setBuilds((list) => {
        const known = new Set(list.map((b) => b.invocation_id));
        return [
          ...list,
          ...page.builds.filter((b) => !known.has(b.invocation_id)),
        ];
      });
      setTotal(page.total);
      if (page.status_counts) setStatusCounts(page.status_counts);
      setNextCursor(page.next_cursor ?? null);
    } catch (err) {
      if (requestId !== requestRef.current) return;
      setError(err instanceof Error ? err.message : "Failed to load builds");
    } finally {
      if (requestId === requestRef.current) setLoadingMore(false);
    }
  }, [
    nextCursor,
    loadingMore,
    pageSize,
    status,
    tenant,
    commit,
    job,
    runId,
    attempt,
  ]);

  useEffect(() => {
    snapshot();
    return live.subscribe("builds", (event: LiveEvent) => {
      if (event.type === "build_updated") {
        const { build } = event;
        if (tenant && build.tenant !== tenant) return;
        if (commit && build.metadata?.COMMIT_SHA !== commit) return;
        if (job && build.metadata?.JOB_NAME !== job) return;
        if (runId && build.metadata?.GITHUB_RUN_ID !== runId) return;
        if (attempt && build.metadata?.GITHUB_RUN_ATTEMPT !== attempt) return;
        const previous = seenStatusRef.current.get(build.invocation_id);
        seenStatusRef.current.set(build.invocation_id, build.status);
        setBuilds((list) =>
          matchesBuildStatusFilter(build, status)
            ? upsertBuild(list, build)
            : list.filter((b) => b.invocation_id !== build.invocation_id),
        );
        setRunning((list) =>
          build.status === "in_progress"
            ? upsertBuild(list, build)
            : list.filter((b) => b.invocation_id !== build.invocation_id),
        );
        if (previous !== build.status) {
          const requestId = requestRef.current;
          getBuilds({
            limit: 1,
            status,
            tenant,
            commit,
            job,
            run_id: runId,
            attempt,
          })
            .then((page) => {
              if (requestId !== requestRef.current) return;
              setTotal(page.total);
              if (page.status_counts) setStatusCounts(page.status_counts);
            })
            .catch(() => {});
        }
        if (build.status !== "in_progress") getStats().then(setStats);
      } else if (event.type === "resync") {
        snapshot(true);
      }
    });
  }, [snapshot, status, tenant, commit, job, runId, attempt]);

  useAnonymousPolling<BuildsSnapshot>(
    follow || builds.length === 0 || running.length > 0,
    resync,
    (data) => data,
    (data) => follow || data.builds.length === 0 || data.running.length > 0,
  );

  return {
    builds,
    running,
    total,
    statusCounts,
    hasMore: nextCursor !== null,
    loadMore,
    loadingMore,
    stats,
    loading,
    error,
  };
}

function failedActionsOf(events: BuildEvent[]): FailedAction[] {
  return events
    .filter((e) => e.kind === "ActionExecuted")
    .map(
      (e) => e.payload.ActionExecuted as FailedAction & { success?: boolean },
    )
    .filter((a) => a && a.success === false);
}

function spliceLog(current: string, from: number, lines: string[]) {
  const kept = current === "" ? [] : current.split("\n");
  kept.length = Math.min(kept.length, from);
  return [...kept, ...lines].join("\n");
}

/** One build with its targets, log and failures, updated as it runs. */
export function useLiveBuild(
  id: string | undefined,
  requestedTab?: BuildDetailTab,
) {
  const [build, setBuild] = useState<BuildSummary | null>(null);
  const [targets, setTargets] = useState<TargetExecution[]>([]);
  const [events, setEvents] = useState<BuildEvent[]>([]);
  const [failures, setFailures] = useState<FailedAction[]>([]);
  const [log, setLog] = useState("");
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [notFound, setNotFound] = useState(false);
  const pendingLog = useRef<{ from: number; lines: string[] }[]>([]);
  const flush = useRef<number | null>(null);
  const activeIdRef = useRef(id);
  activeIdRef.current = id;
  const tab: BuildDetailTab =
    requestedTab ?? (build?.status === "in_progress" ? "output" : "overview");
  const mountedTabRef = useRef<{
    id: string | undefined;
    tab: BuildDetailTab;
    ready: boolean;
  }>({
    id,
    tab,
    ready: false,
  });

  const snapshot = useCallback(async () => {
    if (!id) return { ok: false as const };
    try {
      const [buildData, eventsData, targetsData, logText] = await Promise.all([
        getBuild(id),
        getEvents(id),
        getBuildTargets(id),
        getLog(id),
      ]);
      if (activeIdRef.current !== id) return { ok: false as const };
      setBuild(buildData);
      setEvents(eventsData);
      setFailures(failedActionsOf(eventsData));
      setTargets(targetsData);
      setLog(logText);
      setError(null);
      setNotFound(false);
      return {
        ok: true as const,
        data: {
          build: buildData,
          events: eventsData,
          targets: targetsData,
          log: logText,
        },
      };
    } catch (err) {
      if (activeIdRef.current !== id) return { ok: false as const };
      setNotFound(
        axios.isAxiosError(err) && err.response?.status === 404,
      );
      setError(err instanceof Error ? err.message : "Failed to load build");
      return { ok: false as const };
    } finally {
      if (activeIdRef.current === id) setLoading(false);
    }
  }, [id]);

  const refreshSummary = useCallback(async () => {
    if (!id) return { ok: false as const };
    try {
      const buildData = await getBuild(id);
      if (activeIdRef.current !== id) return { ok: false as const };
      setBuild(buildData);
      setError(null);
      setNotFound(false);
      return { ok: true as const, data: buildData };
    } catch {
      return { ok: false as const };
    }
  }, [id]);

  const pollTab = useCallback(async (): Promise<
    PollResult<BuildTabPollSnapshot>
  > => {
    if (!id) return { ok: false as const };
    try {
      if (tab === "targets") {
        const [buildData, targetsData] = await Promise.all([
          getBuild(id),
          getBuildTargets(id),
        ]);
        if (activeIdRef.current !== id) return { ok: false as const };
        if (buildData.status !== "in_progress") {
          return snapshot();
        }
        setBuild(buildData);
        setTargets(targetsData);
        setError(null);
        setNotFound(false);
        return { ok: true as const, data: { build: buildData, targets: targetsData } };
      }
      if (tab === "output") {
        const [buildData, eventsData, logText] = await Promise.all([
          getBuild(id),
          getEvents(id),
          getLog(id),
        ]);
        if (activeIdRef.current !== id) return { ok: false as const };
        if (buildData.status !== "in_progress") {
          return snapshot();
        }
        setBuild(buildData);
        setEvents(eventsData);
        setFailures(failedActionsOf(eventsData));
        setLog(logText);
        setError(null);
        setNotFound(false);
        return {
          ok: true as const,
          data: { build: buildData, events: eventsData, log: logText },
        };
      }
      const buildData = await getBuild(id);
      if (activeIdRef.current !== id) return { ok: false as const };
      if (buildData.status !== "in_progress") {
        return snapshot();
      }
      setBuild(buildData);
      setError(null);
      setNotFound(false);
      return { ok: true as const, data: { build: buildData } };
    } catch (err) {
      if (activeIdRef.current !== id) return { ok: false as const };
      setNotFound(
        axios.isAxiosError(err) && err.response?.status === 404,
      );
      setError(err instanceof Error ? err.message : "Failed to load build");
      return { ok: false as const };
    }
  }, [id, tab, snapshot]);

  useEffect(() => {
    if (!id) return;
    setLoading(true);
    setNotFound(false);
    void snapshot();
    const applyLog = () => {
      flush.current = null;
      const chunks = pendingLog.current;
      pendingLog.current = [];
      setLog((current) =>
        chunks.reduce((acc, c) => spliceLog(acc, c.from, c.lines), current),
      );
    };
    const unsubscribe = live.subscribe({ build: { id } }, (event: LiveEvent) => {
      switch (event.type) {
        case "build_updated":
          if (event.build.invocation_id === id) setBuild(event.build);
          break;
        case "target_completed":
          setTargets((list) =>
            list.some((t) => t.label === event.label)
              ? list
              : [
                  ...list,
                  {
                    label: event.label,
                    target_kind: "",
                    invocation_id: id,
                    status: event.success ? "success" : "failure",
                    tags: [],
                    build_duration_ms: 0,
                    action_duration_ms: 0,
                    action_count: 0,
                    cached_actions: 0,
                    failed_actions: 0,
                    env_vars: {},
                    cache_hits: 0,
                    cache_misses: 0,
                    missed_mnemonics: {},
                  },
                ],
          );
          break;
        case "targets_updated":
          setTargets(event.targets);
          break;
        case "log_appended":
          pendingLog.current.push({ from: event.from, lines: event.lines });
          if (flush.current === null)
            flush.current = requestAnimationFrame(applyLog);
          break;
        case "action_failed":
          setFailures((list) => [...list, event.action as FailedAction]);
          setEvents((list) => [
            ...list,
            {
              kind: "ActionExecuted",
              payload: { ActionExecuted: event.action },
            },
          ]);
          break;
        case "resync":
          void snapshot();
          break;
      }
    });
    return () => {
      unsubscribe();
      if (flush.current !== null) {
        cancelAnimationFrame(flush.current);
        flush.current = null;
      }
      pendingLog.current = [];
    };
  }, [id, snapshot]);

  useEffect(() => {
    const previous = mountedTabRef.current;
    if (loading || !build) {
      mountedTabRef.current = { id, tab, ready: false };
      return;
    }
    mountedTabRef.current = { id, tab, ready: true };
    if (!id || !isAnonymousPublic()) return;
    if (!previous.ready || previous.id !== id || previous.tab === tab) return;
    if (tab === "graph" || build.status !== "in_progress") return;
    void pollTab();
  }, [id, tab, loading, build, pollTab]);

  useAnonymousPolling<BuildTabPollSnapshot>(
    Boolean(id) &&
      !loading &&
      !notFound &&
      tab !== "graph" &&
      (!build || build.status === "in_progress"),
    pollTab,
    (data) => data,
    (data) => data.build.status === "in_progress",
  );

  return {
    build,
    targets,
    events,
    failures,
    log,
    loading,
    error,
    notFound,
    refreshSummary,
    refreshFinal: snapshot,
  };
}

/**
 * The last `maxLines` console lines of a build, kept current from its
 * `log_appended` events. Lines are numbered from the start of the console:
 * `base` is how many were dropped from the front.
 */
export function useLiveLogTail(id: string, maxLines = 200) {
  const [tail, setTail] = useState<{ base: number; lines: string[] }>({
    base: 0,
    lines: [],
  });

  useEffect(() => {
    const trim = (base: number, lines: string[]) =>
      lines.length > maxLines
        ? {
            base: base + lines.length - maxLines,
            lines: lines.slice(-maxLines),
          }
        : { base, lines };
    const load = () =>
      getLog(id)
        .then((text) => setTail(trim(0, text === "" ? [] : text.split("\n"))))
        .catch(() => {});
    load();
    return live.subscribe({ build: { id } }, (event: LiveEvent) => {
      if (event.type === "log_appended" && event.invocation_id === id) {
        setTail(({ base, lines }) =>
          event.from >= base
            ? trim(base, [...lines.slice(0, event.from - base), ...event.lines])
            : trim(event.from, event.lines),
        );
      } else if (event.type === "resync") {
        load();
      }
    });
  }, [id, maxLines]);

  return tail.lines.join("\n");
}

export function useLiveWorkers() {
  const [workers, setWorkers] = useState<WorkerView[] | null>(null);
  useEffect(
    () =>
      live.subscribe("workers", (event: LiveEvent) => {
        if (event.type === "workers_updated") setWorkers(event.workers);
      }),
    [],
  );
  return workers;
}
