import { useEffect, useState } from "react";
import { Link, useParams, useSearchParams } from "react-router-dom";
import { ArrowLeftIcon, LogInIcon, SearchXIcon } from "lucide-react";
import { isAnonymousPublic, login, signsIn } from "@/auth/oidc";
import { useLiveBuild, useLiveBuilds } from "@/hooks/useLive";
import StatusBadge, { buildStatus } from "@/components/StatusBadge";
import { BuildOrigin, invocationTitle } from "@/components/BuildMeta";
import {
  cacheHitRatio,
  formatDuration,
  formatElapsed,
  formatPercent,
} from "@/lib/format";
import type { BuildSummary } from "@/types";
import { Button } from "@/shadcn/ui/button";
import { Card, CardContent } from "@/shadcn/ui/card";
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
            <h2 className="truncate text-xl font-semibold">
              {invocationTitle(build)}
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
            tone={build.failed_actions > 0 ? "destructive" : undefined}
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
  const { builds: siblings } = useLiveBuilds(50, undefined, {
    tenant: build.tenant,
    commit: build.metadata?.COMMIT_SHA,
    job: build.metadata?.JOB_NAME,
    run_id: build.metadata?.GITHUB_RUN_ID,
    attempt: build.metadata?.GITHUB_RUN_ATTEMPT,
    follow: true,
  });
  if (siblings.length < 2) return null;
  return (
    <Card className="py-0">
      <CardContent className="space-y-3 px-5 py-4">
        <p className="text-sm font-medium">
          {siblings.length} invocations for this job. Choose another without
          losing the run or attempt filters.
        </p>
        <div className="flex flex-wrap gap-2">
          {siblings.map((sibling) => (
            <Link
              key={sibling.invocation_id}
              to={{
                pathname: `/builds/${encodeURIComponent(sibling.invocation_id)}`,
                search,
              }}
              className={`rounded-md border px-3 py-2 text-sm hover:bg-accent ${
                sibling.invocation_id === build.invocation_id ? "bg-accent" : ""
              }`}
            >
              <span className="mr-2 inline-flex items-center gap-2">
                <StatusBadge status={buildStatus(sibling)} />
                <span>{invocationTitle(sibling)}</span>
              </span>
              {sibling.metadata?.GRAPH_WORKSPACE && (
                <code className="mr-2 text-xs">
                  {sibling.metadata.GRAPH_WORKSPACE}
                </code>
              )}
              <code className="text-xs text-muted-foreground">
                {sibling.invocation_id.slice(0, 8)}
              </code>
            </Link>
          ))}
        </div>
      </CardContent>
    </Card>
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
