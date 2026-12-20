import { useEffect, useMemo, useState } from "react";
import { useLocation, useNavigate, useSearchParams } from "react-router-dom";
import { HammerIcon, InboxIcon, Loader2Icon, XIcon } from "lucide-react";
import { useLiveBuilds } from "@/hooks/useLive";
import StatusBadge, { buildStatus } from "@/components/StatusBadge";
import { BuildOrigin, invocationTitle } from "@/components/BuildMeta";
import { EmptyState, PageHeader, SearchInput } from "@/components/page";
import {
  cacheHitRatio,
  formatDuration,
  formatPercent,
  timeAgo,
} from "@/lib/format";
import type { BuildStatusFilter } from "@/types";
import { Badge } from "@/shadcn/ui/badge";
import { Button } from "@/shadcn/ui/button";
import { Card, CardContent } from "@/shadcn/ui/card";
import { Skeleton } from "@/shadcn/ui/skeleton";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/shadcn/ui/table";
import { Tabs, TabsList, TabsTrigger } from "@/shadcn/ui/tabs";

type Filter = "all" | BuildStatusFilter;

const FILTERS: { key: Filter; label: string }[] = [
  { key: "all", label: "All" },
  { key: "in_progress", label: "Running" },
  { key: "success", label: "Passed" },
  { key: "failure", label: "Failed" },
  { key: "probe", label: "Probes" },
  { key: "interrupted", label: "Interrupted" },
];

export default function Builds() {
  const navigate = useNavigate();
  const location = useLocation();
  const [searchParams, setSearchParams] = useSearchParams();
  const tenantFilter = searchParams.get("tenant") || undefined;
  const commitFilter = searchParams.get("commit") || undefined;
  const jobFilter = searchParams.get("job") || undefined;
  const runIdFilter = searchParams.get("run_id") || undefined;
  const attemptFilter = searchParams.get("attempt") || undefined;
  const hasInvocationFilters = Boolean(
    jobFilter || runIdFilter || attemptFilter,
  );
  const [filter, setFilter] = useState<Filter>("all");
  const [query, setQuery] = useState("");
  const trimmedQuery = query.trim();
  const fromBuildDetail = location.state?.fromBuildDetail === true;
  const {
    builds,
    total,
    statusCounts,
    hasMore,
    loadMore,
    loadingMore,
    loading,
    error,
  } = useLiveBuilds(50, filter === "all" ? undefined : filter, {
    tenant: tenantFilter,
    commit: commitFilter,
    job: jobFilter,
    run_id: runIdFilter,
    attempt: attemptFilter,
    follow: hasInvocationFilters,
  });

  const retainedTotal = statusCounts?.all ?? total;
  const runIds = useMemo(
    () =>
      Array.from(
        new Set([
          runIdFilter,
          ...builds.map((build) => build.metadata?.GITHUB_RUN_ID),
        ]),
      ).filter((value): value is string => Boolean(value)),
    [builds, runIdFilter],
  );
  const attempts = useMemo(
    () =>
      Array.from(
        new Set([
          attemptFilter,
          ...builds.map((build) => build.metadata?.GITHUB_RUN_ATTEMPT),
        ]),
      ).filter((value): value is string => Boolean(value)),
    [builds, attemptFilter],
  );
  const updateFilter = (key: string, value: string) => {
    const next = new URLSearchParams(searchParams);
    if (value) next.set(key, value);
    else next.delete(key);
    setSearchParams(next, { replace: true });
  };
  useEffect(() => {
    if (
      !hasInvocationFilters ||
      fromBuildDetail ||
      loading ||
      builds.length !== 1 ||
      retainedTotal !== 1 ||
      filter !== "all" ||
      trimmedQuery
    ) {
      return;
    }
    const next = new URLSearchParams(searchParams);
    next.set("tab", "graph");
    navigate(
      {
        pathname: `/builds/${encodeURIComponent(builds[0].invocation_id)}`,
        search: next.toString(),
      },
      { replace: true },
    );
  }, [
    hasInvocationFilters,
    fromBuildDetail,
    loading,
    builds,
    retainedTotal,
    filter,
    trimmedQuery,
    navigate,
    searchParams,
  ]);

  const visible = useMemo(() => {
    const q = trimmedQuery.toLowerCase();
    if (!q) return builds;
    return builds.filter(
      (b) =>
        b.invocation_id.toLowerCase().includes(q) ||
        invocationTitle(b).toLowerCase().includes(q) ||
        Object.values(b.metadata ?? {}).some((v) =>
          v.toLowerCase().includes(q),
        ),
    );
  }, [builds, trimmedQuery]);

  const filterLabel =
    FILTERS.find((item) => item.key === filter)?.label.toLowerCase() ?? "all";

  return (
    <div className="space-y-6">
      <PageHeader
        icon={HammerIcon}
        title="Builds"
        description={`Every invocation that streamed to this BES · ${retainedTotal.toLocaleString()} retained`}
      />

      {(tenantFilter || commitFilter || hasInvocationFilters) && (
        <div className="flex flex-wrap items-center gap-2 text-xs">
          {tenantFilter && (
            <Badge variant="secondary" className="font-mono">
              tenant: {tenantFilter}
            </Badge>
          )}
          {commitFilter && (
            <Badge variant="secondary" className="font-mono">
              commit: {commitFilter.slice(0, 12)}
            </Badge>
          )}
          {jobFilter && (
            <Badge variant="secondary" className="font-mono">
              job: {jobFilter}
            </Badge>
          )}
          {hasInvocationFilters && (
            <span className="flex items-center gap-2">
              <select
                aria-label="Run filter"
                className="h-6 rounded-md border bg-background px-2 text-xs"
                value={runIdFilter ?? "all"}
                onChange={(event) =>
                  updateFilter(
                    "run_id",
                    event.target.value === "all" ? "" : event.target.value,
                  )
                }
              >
                <option value="all">All runs</option>
                {runIds.map((runId) => (
                  <option key={runId} value={runId}>
                    {runId}
                  </option>
                ))}
              </select>
              <select
                aria-label="Attempt filter"
                className="h-6 rounded-md border bg-background px-2 text-xs"
                value={attemptFilter ?? "all"}
                onChange={(event) =>
                  updateFilter(
                    "attempt",
                    event.target.value === "all" ? "" : event.target.value,
                  )
                }
              >
                <option value="all">All attempts</option>
                {attempts.map((attempt) => (
                  <option key={attempt} value={attempt}>
                    {attempt}
                  </option>
                ))}
              </select>
            </span>
          )}
          <Button
            variant="ghost"
            size="sm"
            className="h-6 px-2 text-xs"
            onClick={() => {
              const next = new URLSearchParams(searchParams);
              next.delete("tenant");
              next.delete("commit");
              next.delete("job");
              next.delete("run_id");
              next.delete("attempt");
              setSearchParams(next);
            }}
          >
            <XIcon className="size-3" />
            Clear filters
          </Button>
        </div>
      )}

      <Card className="gap-0 py-0">
        <div className="flex flex-col gap-3 border-b px-6 py-4 lg:flex-row lg:items-center lg:justify-between">
          <Tabs value={filter} onValueChange={(v) => setFilter(v as Filter)}>
            <TabsList>
              {FILTERS.map(({ key, label }) => (
                <TabsTrigger key={key} value={key}>
                  {label}
                  <span className="text-muted-foreground tabular-nums">
                    {(
                      statusCounts?.[key] ?? (filter === key ? total : 0)
                    ).toLocaleString()}
                  </span>
                </TabsTrigger>
              ))}
            </TabsList>
          </Tabs>
          <SearchInput
            value={query}
            onChange={setQuery}
            placeholder="Invocation, pattern, user, branch…"
            className="lg:w-80"
          />
        </div>
        <CardContent className="px-0">
          {loading ? (
            <div className="space-y-2 p-6">
              {Array.from({ length: 8 }, (_, i) => (
                <Skeleton key={i} className="h-10" />
              ))}
            </div>
          ) : error ? (
            <p className="px-6 py-6 text-sm text-destructive">{error}</p>
          ) : visible.length === 0 &&
            hasInvocationFilters &&
            retainedTotal === 0 &&
            filter === "all" &&
            !trimmedQuery ? (
            <EmptyState icon={InboxIcon} title="waiting for first BES event">
              <span className="font-mono text-xs">
                {jobFilter && <>job={jobFilter} </>}
                {runIdFilter && <>run_id={runIdFilter} </>}
                {attemptFilter && <>attempt={attemptFilter}</>}
              </span>
            </EmptyState>
          ) : visible.length === 0 ? (
            <EmptyState icon={InboxIcon} title="No builds here">
              {retainedTotal === 0
                ? "Point Bazel at this server with --bes_backend and builds show up live."
                : trimmedQuery
                  ? `Nothing in the ${builds.length.toLocaleString()} loaded builds matches "${trimmedQuery}".`
                  : `No ${filterLabel} builds in retained history.`}
            </EmptyState>
          ) : (
            <Table>
              <TableHeader className="bg-muted/40">
                <TableRow>
                  <TableHead className="pl-6">Status</TableHead>
                  <TableHead>Invocation</TableHead>
                  <TableHead>Origin</TableHead>
                  <TableHead className="text-right">Duration</TableHead>
                  <TableHead className="text-right">Actions</TableHead>
                  <TableHead className="text-right">Cache hits</TableHead>
                  <TableHead className="pr-6 text-right">Started</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {visible.map((build) => (
                  <TableRow
                    key={build.invocation_id}
                    className="cursor-pointer"
                    onClick={() =>
                      navigate({
                        pathname: `/builds/${encodeURIComponent(build.invocation_id)}`,
                        search: searchParams.toString(),
                      })
                    }
                  >
                    <TableCell className="pl-6">
                      <StatusBadge status={buildStatus(build)} />
                    </TableCell>
                    <TableCell className="max-w-sm">
                      <div className="truncate font-medium">
                        {invocationTitle(build)}
                      </div>
                      {build.metadata?.GRAPH_WORKSPACE && (
                        <div className="mt-1">
                          <Badge
                            variant="outline"
                            className="font-mono text-xs"
                          >
                            {build.metadata.GRAPH_WORKSPACE}
                          </Badge>
                        </div>
                      )}
                      <div className="truncate font-mono text-xs text-muted-foreground">
                        {build.invocation_id}
                      </div>
                    </TableCell>
                    <TableCell className="max-w-xs truncate text-sm">
                      <BuildOrigin build={build} />
                    </TableCell>
                    <TableCell className="text-right tabular-nums">
                      {build.status === "in_progress"
                        ? "–"
                        : formatDuration(build.duration_ms)}
                    </TableCell>
                    <TableCell className="text-right tabular-nums">
                      {build.total_actions.toLocaleString()}
                    </TableCell>
                    <TableCell className="text-right tabular-nums">
                      {formatPercent(cacheHitRatio(build))}
                    </TableCell>
                    <TableCell className="pr-6 text-right text-muted-foreground">
                      {timeAgo(build.start_time)}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
        </CardContent>
        {(hasMore || Boolean(trimmedQuery)) && !loading && (
          <div className="flex items-center justify-between border-t px-6 py-3 text-sm text-muted-foreground">
            <span className="tabular-nums">
              {trimmedQuery
                ? `${visible.length.toLocaleString()} matches in ${builds.length.toLocaleString()} loaded of ${total.toLocaleString()} ${filter === "all" ? "retained" : filterLabel}`
                : `${builds.length.toLocaleString()} of ${total.toLocaleString()} ${filter === "all" ? "retained" : filterLabel} loaded`}
            </span>
            {hasMore && (
              <Button
                variant="outline"
                size="sm"
                onClick={loadMore}
                disabled={loadingMore}
              >
                {loadingMore && <Loader2Icon className="animate-spin" />}
                Load more
              </Button>
            )}
          </div>
        )}
      </Card>
    </div>
  );
}
