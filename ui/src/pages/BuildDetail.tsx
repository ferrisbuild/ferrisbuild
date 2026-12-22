import { useEffect, useMemo, useRef, useState } from "react";
import { Link, useParams, useSearchParams } from "react-router-dom";
import {
  ArrowLeftIcon,
  ChevronLeftIcon,
  ChevronRightIcon,
  ChevronsUpDownIcon,
  LogInIcon,
  SearchIcon,
  SearchXIcon,
} from "lucide-react";
import { isAnonymousPublic, login, signsIn } from "@/auth/oidc";
import { useLiveBuild, useLiveBuilds } from "@/hooks/useLive";
import StatusBadge, {
  buildStatus,
  isProbeBuild,
} from "@/components/StatusBadge";
import {
  CiJobBanner,
  isCiJobFailure,
  useCiJobs,
} from "@/components/CiJobBanner";
import {
  BuildOrigin,
  invocationTitle,
  isNativeCiRunId,
} from "@/components/BuildMeta";
import {
  cacheHitRatio,
  formatDuration,
  formatElapsed,
  formatPercent,
} from "@/lib/format";
import type { BuildSummary } from "@/types";
import { Button } from "@/shadcn/ui/button";
import { Card, CardContent } from "@/shadcn/ui/card";
import { Input } from "@/shadcn/ui/input";
import { Skeleton } from "@/shadcn/ui/skeleton";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/shadcn/ui/tabs";
import InputsTab, { useBuildInputs } from "./build/InputsTab";
import OutputTab from "./build/OutputTab";
import OverviewTab from "./build/OverviewTab";
import TargetsTab from "./build/TargetsTab";
import TimelineTab from "./build/TimelineTab";
import GraphTab from "./build/GraphTab";

const TABS = [
  "overview",
  "inputs",
  "targets",
  "timeline",
  "output",
  "graph",
] as const;
type Tab = (typeof TABS)[number];

function useNow(active: boolean) {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    if (!active) return;
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, [active]);
  return now;
}

function Metric({
  label,
  value,
  tone,
}: {
  label: string;
  value: string;
  tone?: "destructive";
}) {
  return (
    <div className="min-w-0 px-5 py-3">
      <p className="text-xs text-muted-foreground">{label}</p>
      <p
        className={
          tone === "destructive"
            ? "text-lg font-semibold text-destructive tabular-nums"
            : "text-lg font-semibold tabular-nums"
        }
      >
        {value}
      </p>
    </div>
  );
}

function Header({
  build,
  targetCount,
  backSearch,
}: {
  build: BuildSummary;
  targetCount: number;
  backSearch: string;
}) {
  const live = build.status === "in_progress";
  const probe = isProbeBuild(build);
  const title = invocationTitle(build);
  const now = useNow(live);
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="min-w-0 space-y-1">
          <div className="flex items-center gap-3">
            <Button variant="ghost" size="icon" className="-ml-2" asChild>
              <Link
                to={`/builds${backSearch ? `?${backSearch}` : ""}`}
                state={{ fromBuildDetail: true }}
                aria-label="Back to builds"
              >
                <ArrowLeftIcon />
              </Link>
            </Button>
            <StatusBadge status={buildStatus(build)} />
            <h2 className="truncate text-xl font-semibold" title={title}>
              {title}
            </h2>
            {build.metadata?.GRAPH_WORKSPACE && (
              <span className="rounded-md border px-2 py-1 font-mono text-xs text-muted-foreground">
                {build.metadata.GRAPH_WORKSPACE}
              </span>
            )}
          </div>
          <p className="truncate pl-10 text-sm text-muted-foreground">
            <BuildOrigin build={build} />{" "}
            <span className="font-mono text-xs">{build.invocation_id}</span>
          </p>
        </div>
        <Button variant="outline" size="sm" asChild>
          <Link to={`/misses/${encodeURIComponent(build.invocation_id)}`}>
            <SearchXIcon /> Cache misses
          </Link>
        </Button>
      </div>
      <Card className="py-0">
        <CardContent className="grid grid-cols-2 divide-x divide-y px-0 sm:grid-cols-5 sm:divide-y-0">
          <Metric
            label={live ? "Running for" : "Duration"}
            value={
              live
                ? formatElapsed(build.start_time, now)
                : formatDuration(build.duration_ms)
            }
          />
          <Metric
            label="Actions"
            value={build.total_actions.toLocaleString()}
          />
          <Metric
            label="Cache hits"
            value={formatPercent(cacheHitRatio(build))}
          />
          <Metric
            label="Failed actions"
            value={build.failed_actions.toLocaleString()}
            tone={!probe && build.failed_actions > 0 ? "destructive" : undefined}
          />
          <Metric label="Targets" value={targetCount.toLocaleString()} />
        </CardContent>
      </Card>
    </div>
  );
}

function SiblingInvocations({
  build,
  search,
}: {
  build: BuildSummary;
  search: string;
}) {
  if (
    !build.tenant ||
    !build.metadata?.COMMIT_SHA ||
    !build.metadata.JOB_NAME ||
    !build.metadata.GITHUB_RUN_ID ||
    !build.metadata.GITHUB_RUN_ATTEMPT
  ) {
    return null;
  }
  return <SiblingInvocationResults build={build} search={search} />;
}

function SiblingInvocationResults({
  build,
  search,
}: {
  build: BuildSummary;
  search: string;
}) {
  const {
    builds: siblings,
    total,
    loading,
  } = useLiveBuilds(100, undefined, {
    tenant: build.tenant,
    commit: build.metadata?.COMMIT_SHA,
    job: build.metadata?.JOB_NAME,
    run_id: build.metadata?.GITHUB_RUN_ID,
    attempt: build.metadata?.GITHUB_RUN_ATTEMPT,
    follow: true,
  });
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState("");
  const containerRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    setOpen(false);
    setQuery("");
  }, [build.invocation_id]);

  useEffect(() => {
    if (!open) return;
    const handlePointerDown = (event: MouseEvent) => {
      if (
        containerRef.current &&
        !containerRef.current.contains(event.target as Node)
      ) {
        setOpen(false);
      }
    };
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") setOpen(false);
    };
    document.addEventListener("mousedown", handlePointerDown);
    document.addEventListener("keydown", handleKeyDown);
    return () => {
      document.removeEventListener("mousedown", handlePointerDown);
      document.removeEventListener("keydown", handleKeyDown);
    };
  }, [open]);

  const siblingTotal = Math.max(total, siblings.length);
  const currentIndex = siblings.findIndex(
    (sibling) => sibling.invocation_id === build.invocation_id,
  );
  const prev = currentIndex > 0 ? siblings[currentIndex - 1] : undefined;
  const next =
    currentIndex >= 0 && currentIndex + 1 < siblings.length
      ? siblings[currentIndex + 1]
      : undefined;

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return siblings;
    return siblings.filter((sibling) => {
      const title = invocationTitle(sibling).toLowerCase();
      const workspace = (sibling.metadata?.GRAPH_WORKSPACE ?? "").toLowerCase();
      const status = buildStatus(sibling).toLowerCase();
      return (
        title.includes(q) ||
        workspace.includes(q) ||
        status.includes(q) ||
        sibling.invocation_id.toLowerCase().includes(q)
      );
    });
  }, [siblings, query]);

  const linkTo = (invocationId: string) => ({
    pathname: `/builds/${encodeURIComponent(invocationId)}`,
    search,
  });

  return (
    <div
      ref={containerRef}
      data-testid="sibling-invocations-bar"
      className="relative flex min-h-11 items-center justify-between gap-3 rounded-xl border bg-card px-4 py-2 text-sm"
    >
      <div className="flex min-w-0 items-center gap-2">
        {loading && siblings.length === 0 ? (
          <Skeleton className="h-4 w-48" />
        ) : siblingTotal <= 1 ? (
          <span className="truncate text-xs text-muted-foreground">
            1 invocation in{" "}
            <span className="font-medium text-foreground">
              {build.metadata?.JOB_NAME}
            </span>
          </span>
        ) : (
          <>
            {currentIndex >= 0 ? (
              <span className="shrink-0 font-medium tabular-nums">
                {currentIndex + 1} / {siblingTotal}
              </span>
            ) : (
              <span className="shrink-0 text-xs text-muted-foreground tabular-nums">
                Not in latest {siblings.length} of {siblingTotal}
              </span>
            )}
            <span
              className="hidden truncate text-xs text-muted-foreground sm:inline"
              title={build.metadata?.JOB_NAME}
            >
              {build.metadata?.JOB_NAME}
            </span>
          </>
        )}
      </div>

      {siblings.length >= 2 && (
        <div className="flex shrink-0 items-center gap-1.5">
          {prev ? (
            <Button variant="outline" size="icon-sm" asChild>
              <Link
                to={linkTo(prev.invocation_id)}
                aria-label="Previous invocation"
                title={`Previous: ${invocationTitle(prev)} (${prev.invocation_id.slice(0, 8)})`}
              >
                <ChevronLeftIcon className="size-4" />
                <span className="sr-only">{prev.invocation_id.slice(0, 8)}</span>
              </Link>
            </Button>
          ) : (
            <Button
              variant="outline"
              size="icon-sm"
              disabled
              aria-label="Previous invocation"
            >
              <ChevronLeftIcon className="size-4" />
            </Button>
          )}
          {next ? (
            <Button variant="outline" size="icon-sm" asChild>
              <Link
                to={linkTo(next.invocation_id)}
                aria-label="Next invocation"
                title={`Next: ${invocationTitle(next)} (${next.invocation_id.slice(0, 8)})`}
              >
                <ChevronRightIcon className="size-4" />
                <span className="sr-only">{next.invocation_id.slice(0, 8)}</span>
              </Link>
            </Button>
          ) : (
            <Button
              variant="outline"
              size="icon-sm"
              disabled
              aria-label="Next invocation"
            >
              <ChevronRightIcon className="size-4" />
            </Button>
          )}
          <Button
            type="button"
            variant="outline"
            size="sm"
            aria-expanded={open}
            aria-haspopup="dialog"
            onClick={() => setOpen((value) => !value)}
          >
            Jump
            <ChevronsUpDownIcon className="size-3.5 text-muted-foreground" />
          </Button>
        </div>
      )}

      {open && siblings.length >= 2 && (
        <div
          role="dialog"
          aria-label="Switch job invocation"
          className="absolute top-full right-0 z-30 mt-1.5 w-[min(34rem,calc(100vw-2rem))] rounded-xl border bg-popover p-2 text-popover-foreground shadow-lg"
        >
          <div className="relative">
            <SearchIcon className="pointer-events-none absolute top-1/2 left-2.5 size-4 -translate-y-1/2 text-muted-foreground" />
            <Input
              type="search"
              value={query}
              onChange={(event) => setQuery(event.target.value)}
              placeholder="Filter by pattern, workspace, status, or id…"
              className="h-8 pl-8 text-xs"
              autoFocus
            />
          </div>
          <div
            aria-label="Job invocations"
            className="mt-2 max-h-80 space-y-1 overflow-y-auto"
          >
            {filtered.length === 0 ? (
              <p className="px-3 py-4 text-center text-xs text-muted-foreground">
                No invocations match &ldquo;{query.trim()}&rdquo;.
              </p>
            ) : (
              filtered.map((sibling) => {
                const title = invocationTitle(sibling);
                const active = sibling.invocation_id === build.invocation_id;
                return (
                  <Link
                    key={sibling.invocation_id}
                    to={linkTo(sibling.invocation_id)}
                    aria-current={active ? "page" : undefined}
                    onClick={() => setOpen(false)}
                    title={title}
                    className={`flex items-center gap-2 rounded-md px-2.5 py-2 text-xs hover:bg-accent ${
                      active ? "bg-accent font-medium" : ""
                    }`}
                  >
                    <StatusBadge status={buildStatus(sibling)} />
                    <span className="min-w-0 flex-1 truncate">{title}</span>
                    {sibling.metadata?.GRAPH_WORKSPACE && (
                      <code className="shrink-0 rounded bg-muted px-1 py-0.5 text-[11px] text-muted-foreground">
                        {sibling.metadata.GRAPH_WORKSPACE}
                      </code>
                    )}
                    <code className="shrink-0 text-[11px] text-muted-foreground">
                      {sibling.invocation_id.slice(0, 8)}
                    </code>
                  </Link>
                );
              })
            )}
          </div>
        </div>
      )}
    </div>
  );
}

function NativeCiJobNotice({ build }: { build: BuildSummary }) {
  const tenant = build.tenant;
  const runId = build.metadata?.GITHUB_RUN_ID;
  const attempt = build.metadata?.GITHUB_RUN_ATTEMPT;
  const jobName = build.metadata?.JOB_NAME;
  const isNative = Boolean(
    tenant &&
      runId &&
      jobName &&
      (build.metadata?.FERRIS_CI_SOURCE === "native" || isNativeCiRunId(runId)),
  );
  const { jobs } = useCiJobs(
    {
      tenant,
      run_id: runId,
      attempt,
      job: jobName,
    },
    isNative,
  );
  const visible = jobs.filter((job) => isCiJobFailure(job) || job.has_log);

  if (visible.length === 0) return null;
  return (
    <div className="space-y-2">
      {visible.map((job) => (
        <CiJobBanner
          key={`${job.run_id}-${job.attempt}-${job.context_hash}`}
          job={job}
        />
      ))}
    </div>
  );
}

export default function BuildDetail() {
  const { id = "" } = useParams<{ id: string }>();
  const [params, setParams] = useSearchParams();
  const requested = params.get("tab") as Tab | null;
  const requestedTab: Tab | undefined =
    requested && TABS.includes(requested) ? requested : undefined;
  const {
    build,
    targets,
    failures,
    log,
    loading,
    error,
    notFound,
    refreshSummary,
    refreshFinal,
  } = useLiveBuild(id, requestedTab);
  const { inputs, error: inputsError } = useBuildInputs(id);
  const backParams = new URLSearchParams(params);
  backParams.delete("tab");

  if (loading)
    return (
      <div className="space-y-4">
        <Skeleton className="h-10 w-2/3" />
        <Skeleton className="h-20 rounded-xl" />
        <Skeleton className="h-96 rounded-xl" />
      </div>
    );
  if (error && notFound && isAnonymousPublic())
    return (
      <div className="space-y-3">
        <p className="text-sm text-muted-foreground">
          This build is private or does not exist.
        </p>
        {signsIn && (
          <Button size="sm" onClick={() => void login()}>
            <LogInIcon />
            Sign in
          </Button>
        )}
      </div>
    );
  if (error && notFound)
    return <p className="text-sm text-muted-foreground">Build not found.</p>;
  if (error) return <p className="text-sm text-destructive">{error}</p>;
  if (!build)
    return <p className="text-sm text-muted-foreground">Build not found.</p>;

  const tab: Tab =
    requestedTab ?? (build.status === "in_progress" ? "output" : "overview");

  return (
    <div className="space-y-6">
      <Header
        build={build}
        targetCount={Math.max(targets.length, build.target_count ?? 0)}
        backSearch={backParams.toString()}
      />
      <SiblingInvocations build={build} search={params.toString()} />
      <NativeCiJobNotice build={build} />
      <Tabs
        value={tab}
        onValueChange={(next) =>
          setParams(
            (p) => {
              p.set("tab", next);
              return p;
            },
            { replace: true },
          )
        }
        className="gap-4"
      >
        <TabsList className="w-full max-w-full flex-wrap justify-start gap-1 group-data-[orientation=horizontal]/tabs:h-auto sm:w-fit [&>[data-slot=tabs-trigger]]:h-8 [&>[data-slot=tabs-trigger]]:flex-none">
          <TabsTrigger value="overview">Overview</TabsTrigger>
          <TabsTrigger value="inputs">Inputs</TabsTrigger>
          <TabsTrigger value="targets">
            Targets
            <span className="text-muted-foreground tabular-nums">
              {targets.length}
            </span>
          </TabsTrigger>
          <TabsTrigger value="timeline">Timeline</TabsTrigger>
          <TabsTrigger value="output">Output</TabsTrigger>
          <TabsTrigger value="graph">Graph</TabsTrigger>
        </TabsList>
        <TabsContent value="overview">
          <OverviewTab build={build} inputs={inputs} />
        </TabsContent>
        <TabsContent value="inputs">
          <InputsTab build={build} inputs={inputs} error={inputsError} />
        </TabsContent>
        <TabsContent value="targets">
          <TargetsTab build={build} targets={targets} />
        </TabsContent>
        <TabsContent value="timeline">
          <TimelineTab build={build} />
        </TabsContent>
        <TabsContent value="output">
          <OutputTab build={build} log={log} failures={failures} />
        </TabsContent>
        <TabsContent value="graph">
          <GraphTab
            build={build}
            targets={targets}
            onSummaryAdvance={refreshSummary}
            onBuildTerminal={refreshFinal}
          />
        </TabsContent>
      </Tabs>
    </div>
  );
}
