import { useCallback, useEffect, useMemo, useState } from "react";
import { Link } from "react-router-dom";
import {
  AlertCircleIcon,
  AlertTriangleIcon,
  ArrowDownRightIcon,
  ArrowUpLeftIcon,
  HistoryIcon,
  InfoIcon,
  NetworkIcon,
  RefreshCwIcon,
} from "lucide-react";
import { cn } from "cn";
import GraphBreadcrumb from "@/components/graph/GraphBreadcrumb";
import GraphCanvas from "@/components/graph/GraphCanvas";
import { overlayStatusLabel } from "@/components/graph/GraphNode";
import { FOCUS_PAGE_SIZE, ROOTS_PAGE_SIZE } from "@/components/graph/layout";
import { pushBreadcrumb, targetHistoryHref } from "@/components/graph/urlState";
import { EmptyState } from "@/components/page";
import StatusBadge from "@/components/StatusBadge";
import {
  MAX_GRAPH_LOADING_RETRIES,
  useBuildGraph,
} from "@/hooks/useBuildGraph";
import { formatDuration } from "@/lib/format";
import type { BuildSummary, TargetExecution } from "@/types";
import type {
  BuildGraphDirection,
  BuildGraphNode,
  BuildNodeStatus,
  NodeView,
} from "@/types/graph";
import { Badge } from "@/shadcn/ui/badge";
import { Button } from "@/shadcn/ui/button";
import { Card, CardContent } from "@/shadcn/ui/card";
import { Skeleton } from "@/shadcn/ui/skeleton";
import { Tabs, TabsList, TabsTrigger } from "@/shadcn/ui/tabs";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/shadcn/ui/table";

const STATUS_FILTERS: { value?: BuildNodeStatus; label: string }[] = [
  { label: "All" },
  { value: "failed", label: "Failed" },
  { value: "pending", label: "Pending" },
  { value: "done", label: "Done" },
  { value: "cached", label: "Cached" },
  { value: "unreported", label: "Unreported" },
  { value: "unmapped", label: "Unmapped" },
  { value: "non_target", label: "Non-target" },
  { value: "outside_scope", label: "Outside scope" },
];

const NODE_STATUS_BADGE_CLASS: Record<BuildNodeStatus, string> = {
  done: "border-success/30 bg-success/10 text-success",
  failed: "border-destructive/30 bg-destructive/10 text-destructive",
  cached: "border-chart-2/30 bg-chart-2/10 text-chart-2",
  pending: "border-primary/30 bg-primary/10 text-primary",
  unreported: "border-border bg-muted text-muted-foreground",
  non_target: "border-border bg-muted/60 text-muted-foreground",
  outside_scope: "border-border bg-muted/60 text-muted-foreground",
  unmapped: "border-warning/40 bg-warning/15 text-foreground",
};

/** Adapts one live build graph node to the shared 1-hop canvas card model. */
export function buildGraphNodeToNodeView(
  node: BuildGraphNode,
  expectedProbeFailure: boolean,
): NodeView {
  const nodeType: NodeView["node_type"] =
    node.node_type === "source_file" ||
    node.node_type === "generated_file" ||
    node.node_type === "module"
      ? node.node_type
      : "rule";
  const navigable =
    node.status !== "unmapped" && node.status !== "outside_scope";
  return {
    label: node.label,
    node_type: nodeType,
    kind: node.kind ?? undefined,
    external: node.label.startsWith("@"),
    deliverable: false,
    dep_count: 0,
    dependent_count: 0,
    transitive_dependents: 0,
    changes: 0,
    build_overlay: {
      status: node.status,
      expectedFailure: expectedProbeFailure && node.status === "failed",
      mnemonic: node.mnemonic ?? null,
      cached: node.cached ?? null,
      duration_ms: node.duration_ms,
      test_status: node.test_status ?? null,
      failed_attempts: node.failed_attempts,
      navigable,
    },
  };
}

interface DegradedNotice {
  badge: string;
  tone: "destructive" | "warning" | "muted";
  title: string;
  detail: string;
  canRetry: boolean;
}

function NodeOverlayBadge({
  node,
  expectedProbeFailure,
}: {
  node: BuildGraphNode;
  expectedProbeFailure: boolean;
}) {
  const label = overlayStatusLabel({
    status: node.status,
    expectedFailure: expectedProbeFailure && node.status === "failed",
  });
  return (
    <Badge
      variant="outline"
      className={cn("text-xs", NODE_STATUS_BADGE_CLASS[node.status])}
    >
      {label}
    </Badge>
  );
}

function FocusedNodeStrip({
  node,
  expectedProbeFailure,
}: {
  node: BuildGraphNode;
  expectedProbeFailure: boolean;
}) {
  return (
    <div className="space-y-2 border-b bg-muted/20 px-4 py-3 text-xs">
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5">
        <span className="font-mono text-sm font-medium text-foreground">
          {node.label}
        </span>
        <NodeOverlayBadge
          node={node}
          expectedProbeFailure={expectedProbeFailure}
        />
        {node.kind && (
          <Badge variant="outline" className="font-mono text-[11px]">
            {node.kind}
          </Badge>
        )}
        {node.mnemonic && (
          <span className="font-mono text-muted-foreground">
            mnemonic: {node.mnemonic}
          </span>
        )}
        {node.cached !== undefined && node.cached !== null && (
          <span className="text-muted-foreground">
            cached: {node.cached ? "yes" : "no"}
          </span>
        )}
        {node.duration_ms > 0 && (
          <span className="text-muted-foreground tabular-nums">
            duration: {formatDuration(node.duration_ms)}
          </span>
        )}
        {node.test_status && (
          <span className="font-mono text-muted-foreground">
            test: {node.test_status}
          </span>
        )}
      </div>
      {node.failed_attempts.length > 0 && (
        <div className="space-y-1 rounded-md border border-destructive/30 bg-destructive/5 px-3 py-2">
          <p className="font-medium text-destructive">
            Failed attempts ({node.failed_attempts.length})
          </p>
          <ul className="space-y-1 font-mono text-[11px] text-muted-foreground">
            {node.failed_attempts.map((attempt, index) => {
              const coords = [
                `cfg=${attempt.configuration_id}`,
                attempt.aspect ? `aspect=${attempt.aspect}` : null,
                attempt.run !== undefined && attempt.run !== null
                  ? `run=${attempt.run}`
                  : null,
                attempt.shard !== undefined && attempt.shard !== null
                  ? `shard=${attempt.shard}`
                  : null,
                attempt.attempt !== undefined && attempt.attempt !== null
                  ? `attempt=${attempt.attempt}`
                  : null,
              ]
                .filter(Boolean)
                .join(" · ");
              return (
                <li
                  key={`${attempt.configuration_id}:${attempt.aspect}:${attempt.run ?? ""}:${attempt.shard ?? ""}:${attempt.attempt ?? ""}:${index}`}
                  className="flex flex-wrap items-center gap-2"
                >
                  <Badge
                    variant="outline"
                    className="border-destructive/30 bg-destructive/10 px-1.5 py-0 text-[10px] text-destructive"
                  >
                    {attempt.status}
                  </Badge>
                  <span>{coords}</span>
                </li>
              );
            })}
          </ul>
        </div>
      )}
    </div>
  );
}

function DegradedBepTable({
  graphNodes,
  targets,
  expectedProbeFailure,
}: {
  graphNodes: BuildGraphNode[];
  targets: TargetExecution[];
  expectedProbeFailure: boolean;
}) {
  if (graphNodes.length > 0) {
    return (
      <Table>
        <TableHeader className="bg-muted/40">
          <TableRow>
            <TableHead className="pl-6">Target</TableHead>
            <TableHead>Kind</TableHead>
            <TableHead>Status</TableHead>
            <TableHead>Mnemonic</TableHead>
            <TableHead>Cached</TableHead>
            <TableHead className="pr-6 text-right">Duration</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {graphNodes.map((node) => (
            <TableRow key={node.label}>
              <TableCell className="max-w-lg truncate pl-6 font-mono text-xs">
                {node.label}
              </TableCell>
              <TableCell className="text-sm text-muted-foreground">
                {node.kind || "–"}
              </TableCell>
              <TableCell>
                <div className="flex flex-wrap items-center gap-1.5">
                  <NodeOverlayBadge
                    node={node}
                    expectedProbeFailure={expectedProbeFailure}
                  />
                  {node.test_status && (
                    <span className="font-mono text-[11px] text-muted-foreground">
                      {node.test_status}
                    </span>
                  )}
                </div>
              </TableCell>
              <TableCell className="font-mono text-xs text-muted-foreground">
                {node.mnemonic || "–"}
              </TableCell>
              <TableCell className="text-sm text-muted-foreground">
                {node.cached === undefined || node.cached === null
                  ? "–"
                  : node.cached
                    ? "Yes"
                    : "No"}
              </TableCell>
              <TableCell className="pr-6 text-right tabular-nums">
                {node.duration_ms > 0 ? formatDuration(node.duration_ms) : "–"}
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    );
  }

  if (targets.length === 0) {
    return (
      <p className="text-sm text-muted-foreground">
        Waiting for target completion events.
      </p>
    );
  }

  return (
    <Table>
      <TableHeader className="bg-muted/40">
        <TableRow>
          <TableHead className="pl-6">Target</TableHead>
          <TableHead>Kind</TableHead>
          <TableHead>Status</TableHead>
          <TableHead className="text-right">Actions</TableHead>
          <TableHead className="text-right">Cached</TableHead>
          <TableHead className="pr-6 text-right">Duration</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {targets.map((target) => (
          <TableRow key={target.label}>
            <TableCell className="max-w-lg truncate pl-6 font-mono text-xs">
              {target.label}
            </TableCell>
            <TableCell className="text-sm text-muted-foreground">
              {target.target_kind || "–"}
            </TableCell>
            <TableCell>
              <div className="flex flex-wrap items-center gap-1.5">
                <StatusBadge status={target.status} />
                {expectedProbeFailure && target.status === "failure" && (
                  <Badge variant="outline" className="text-[11px]">
                    failed · expected
                  </Badge>
                )}
              </div>
            </TableCell>
            <TableCell className="text-right tabular-nums">
              {target.action_count.toLocaleString()}
            </TableCell>
            <TableCell className="text-right tabular-nums">
              {target.cached_actions.toLocaleString()}
            </TableCell>
            <TableCell className="pr-6 text-right tabular-nums">
              {formatDuration(target.action_duration_ms)}
            </TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  );
}

/** Props for the live build dependency graph tab (`?tab=graph`). */
export interface GraphTabProps {
  build: BuildSummary;
  targets: TargetExecution[];
  onSummaryAdvance?: () => void;
  onBuildTerminal?: () => void;
}

/**
 * Interactive 1-hop build dependency graph overlay with explicit loading,
 * stale, traversal-limit, and unavailable BEP degradation states.
 */
export default function GraphTab({
  build,
  targets,
  onSummaryAdvance,
  onBuildTerminal,
}: GraphTabProps) {
  const [focus, setFocus] = useState<string | null>(null);
  const [direction, setDirection] = useState<BuildGraphDirection>("children");
  const [statusFilter, setStatusFilter] = useState<BuildNodeStatus | undefined>(
    undefined,
  );
  const [offset, setOffset] = useState(0);
  const [trail, setTrail] = useState<string[]>([]);

  useEffect(() => {
    setFocus(null);
    setDirection("children");
    setStatusFilter(undefined);
    setOffset(0);
    setTrail([]);
  }, [build.invocation_id]);

  const pageSize = focus ? FOCUS_PAGE_SIZE : ROOTS_PAGE_SIZE;
  const query = useMemo(
    () => ({
      focus: focus ?? undefined,
      direction,
      status: statusFilter,
      offset,
      limit: pageSize,
    }),
    [focus, direction, statusFilter, offset, pageSize],
  );

  const {
    graph,
    loading,
    snapshotLoading,
    loadingAttempt,
    loadingDegraded,
    snapshotError,
    traversalLimitReason,
    requestError,
    retry,
  } = useBuildGraph(build.invocation_id, query, {
    initialBuildStatus: build.status,
    onSummaryAdvance,
    onBuildTerminal,
  });

  const workspace = build.metadata?.GRAPH_WORKSPACE;
  const expectedProbeFailure =
    build.status === "failure" && build.metadata?.FERRIS_PROBE !== undefined;

  const degradedNotice: DegradedNotice | null = useMemo(() => {
    if (loadingDegraded) {
      return {
        badge: "Graph still loading",
        tone: "warning",
        title: "Graph still loading into memory",
        detail:
          "Automatic retries timed out while warming the workspace snapshot. Showing reported BEP targets below without inferring dependency edges.",
        canRetry: true,
      };
    }
    if (snapshotError) {
      return {
        badge: "Snapshot error",
        tone: "destructive",
        title: "Could not load dependency graph snapshot",
        detail: snapshotError,
        canRetry: true,
      };
    }
    if (traversalLimitReason) {
      return {
        badge: "Traversal limit",
        tone: "warning",
        title: "Dependency graph exceeded traversal limit",
        detail: `${traversalLimitReason} Showing reported BEP targets instead of a partial dependency graph.`,
        canRetry: false,
      };
    }
    if (graph?.state === "outside_scope") {
      return {
        badge: "Outside scope",
        tone: "muted",
        title: "Build scope is outside the published graph snapshot",
        detail:
          "Target patterns or legacy BEP metadata prevented an exact dependency closure. Showing reported BEP targets without inferring dependency edges.",
        canRetry: false,
      };
    }
    if (graph?.state === "unavailable") {
      return {
        badge: "BEP overlay · degraded target table",
        tone: "muted",
        title: workspace
          ? `Dependency snapshot unavailable for ${workspace}`
          : "No workspace dependency snapshot",
        detail: workspace
          ? `Workspace ${workspace}. Dependency structure is shown only when its snapshot is available; this table never infers edges.`
          : "No GRAPH_WORKSPACE metadata. Showing reported targets without inferring a workspace or dependency edges.",
        canRetry: false,
      };
    }
    if (requestError) {
      return {
        badge: "Graph request failed",
        tone: "destructive",
        title: "Could not load build dependency graph",
        detail: requestError,
        canRetry: true,
      };
    }
    return null;
  }, [
    loadingDegraded,
    snapshotError,
    traversalLimitReason,
    graph?.state,
    workspace,
    requestError,
  ]);

  const handleSelectNode = useCallback(
    (label: string) => {
      if (label === focus) return;
      setTrail((current) => pushBreadcrumb(current, label));
      setFocus(label);
      setOffset(0);
    },
    [focus],
  );

  const handleResetToRoots = useCallback(() => {
    setTrail([]);
    setFocus(null);
    setDirection("children");
    setOffset(0);
  }, []);

  const handleSelectBreadcrumbIndex = useCallback(
    (index: number) => {
      const targetLabel = trail[index];
      if (!targetLabel) return;
      setTrail(trail.slice(0, index + 1));
      setFocus(targetLabel);
      setOffset(0);
    },
    [trail],
  );

  const handleDirectionChange = useCallback(
    (next: BuildGraphDirection) => {
      if (next === direction) return;
      setDirection(next);
      setOffset(0);
    },
    [direction],
  );

  const handleStatusFilterChange = useCallback(
    (next: BuildNodeStatus | undefined) => {
      setStatusFilter(next);
      setOffset(0);
    },
    [],
  );

  const total = graph?.total ?? 0;
  const handlePrevPage = useCallback(() => {
    setOffset((current) => Math.max(0, current - pageSize));
  }, [pageSize]);

  const handleNextPage = useCallback(() => {
    setOffset((current) =>
      current + pageSize < total ? current + pageSize : current,
    );
  }, [total, pageSize]);

  const focusView = useMemo(
    () =>
      graph?.focus
        ? buildGraphNodeToNodeView(graph.focus, expectedProbeFailure)
        : null,
    [graph?.focus, expectedProbeFailure],
  );

  const itemViews = useMemo(
    () =>
      (graph?.nodes ?? []).map((node) =>
        buildGraphNodeToNodeView(node, expectedProbeFailure),
      ),
    [graph?.nodes, expectedProbeFailure],
  );

  if (snapshotLoading) {
    return (
      <Card>
        <CardContent className="flex flex-col items-center gap-3 py-12 text-center">
          <span className="flex size-10 items-center justify-center rounded-full bg-warning/15 text-warning">
            <RefreshCwIcon className="size-5 animate-spin" />
          </span>
          <p className="font-medium">Loading dependency graph index</p>
          <p className="max-w-md text-sm text-muted-foreground">
            The server is warming the workspace snapshot into memory
            {workspace ? ` for ${workspace}` : ""}. Retrying automatically (
            {loadingAttempt} of {MAX_GRAPH_LOADING_RETRIES}).
          </p>
        </CardContent>
      </Card>
    );
  }

  if (loading && !graph && !degradedNotice) {
    return (
      <div className="space-y-4">
        <Skeleton className="h-12 rounded-xl" />
        <Skeleton className="h-[460px] rounded-xl" />
      </div>
    );
  }

  if (degradedNotice) {
    return (
      <div className="space-y-4">
        <div className="space-y-2 rounded-xl border bg-card p-4">
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div className="space-y-1">
              <div className="flex flex-wrap items-center gap-2">
                <Badge
                  variant={
                    degradedNotice.tone === "destructive"
                      ? "destructive"
                      : "outline"
                  }
                  className={cn(
                    degradedNotice.tone === "warning" &&
                      "border-warning/50 bg-warning/10 text-foreground",
                  )}
                >
                  {degradedNotice.badge}
                </Badge>
                {expectedProbeFailure && (
                  <Badge variant="outline">failed · expected</Badge>
                )}
              </div>
              <p className="text-sm font-medium">{degradedNotice.title}</p>
              <p className="text-sm text-muted-foreground">
                {degradedNotice.detail}
              </p>
            </div>
            {degradedNotice.canRetry && (
              <Button type="button" variant="outline" size="sm" onClick={retry}>
                <RefreshCwIcon className="size-3.5" />
                Retry
              </Button>
            )}
          </div>
          {expectedProbeFailure && (
            <p className="text-sm text-muted-foreground">
              This probe failed by design. It may execute validations designed
              to fail; its targets keep their reported status.
            </p>
          )}
        </div>
        <DegradedBepTable
          graphNodes={graph?.nodes ?? []}
          targets={targets}
          expectedProbeFailure={expectedProbeFailure}
        />
      </div>
    );
  }

  if (!graph) {
    return null;
  }

  const isStale = graph.state === "stale";
  const canvasDirection = direction === "parents" ? "parents" : "deps";

  return (
    <Card className="gap-0 overflow-hidden py-0">
      <div className="flex flex-wrap items-center justify-between gap-3 border-b px-4 py-3">
        <div className="flex flex-wrap items-center gap-2">
          {workspace && (
            <span className="font-mono text-xs font-semibold text-foreground">
              {workspace}
            </span>
          )}
          <Badge
            variant={isStale ? "outline" : "secondary"}
            className={cn(
              "gap-1.5",
              isStale && "border-warning/50 bg-warning/10 text-foreground",
            )}
          >
            <span
              className={cn(
                "size-1.5 rounded-full",
                isStale ? "bg-warning" : "bg-success",
              )}
            />
            {isStale ? "Stale snapshot" : "Ready"}
          </Badge>
          {expectedProbeFailure && (
            <Badge variant="outline">failed · expected</Badge>
          )}
          {focus && (
            <Tabs
              value={direction}
              onValueChange={(value) =>
                handleDirectionChange(value as BuildGraphDirection)
              }
            >
              <TabsList>
                <TabsTrigger value="children" className="gap-1.5">
                  <ArrowDownRightIcon className="size-3.5" />
                  Deps
                </TabsTrigger>
                <TabsTrigger value="parents" className="gap-1.5">
                  <ArrowUpLeftIcon className="size-3.5" />
                  Used by
                </TabsTrigger>
              </TabsList>
            </Tabs>
          )}
        </div>
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={loading}
          onClick={retry}
        >
          <RefreshCwIcon className={cn("size-3.5", loading && "animate-spin")} />
          Reload
        </Button>
      </div>

      {isStale && (
        <div className="flex items-start gap-2 border-b bg-warning/5 px-4 py-2.5 text-xs text-muted-foreground">
          <InfoIcon className="mt-0.5 size-3.5 shrink-0 text-warning" />
          <span>
            Showing dependency structure from an earlier published snapshot. On
            live main builds, the current commit&apos;s snapshot is published by
            the post-build graph job; node statuses still reflect this
            build&apos;s live BEP events.
          </span>
        </div>
      )}

      {expectedProbeFailure && (
        <div className="flex items-start gap-2 border-b bg-muted/30 px-4 py-2.5 text-xs text-muted-foreground">
          <AlertTriangleIcon className="mt-0.5 size-3.5 shrink-0 text-warning" />
          <span>
            This probe failed by design. It may execute validations designed to
            fail; failed targets are marked{" "}
            <span className="font-medium text-foreground">
              failed · expected
            </span>{" "}
            without hiding failure evidence.
          </span>
        </div>
      )}

      <div
        role="group"
        aria-label="Filter graph nodes by status"
        className="flex flex-wrap items-center gap-1.5 border-b px-4 py-2.5"
      >
        {STATUS_FILTERS.map((entry) => {
          const active = statusFilter === entry.value;
          return (
            <Button
              key={entry.label}
              type="button"
              size="sm"
              variant={active ? "secondary" : "outline"}
              aria-pressed={active}
              className={cn(
                "h-7 px-2.5 text-xs",
                active && "border-primary/40 ring-1 ring-primary/30",
              )}
              onClick={() => handleStatusFilterChange(entry.value)}
            >
              {entry.label}
            </Button>
          );
        })}
      </div>

      <GraphBreadcrumb
        view="targets"
        rootLabel="Requested targets"
        trail={trail}
        onResetToRoots={handleResetToRoots}
        onSelectIndex={handleSelectBreadcrumbIndex}
        actions={
          graph.focus && graph.focus.node_type === "rule" ? (
            <Button variant="outline" size="sm" asChild>
              <Link to={targetHistoryHref(graph.focus.label)}>
                <HistoryIcon className="size-3.5" />
                Build history
              </Link>
            </Button>
          ) : undefined
        }
      />

      {graph.focus && (
        <FocusedNodeStrip
          node={graph.focus}
          expectedProbeFailure={expectedProbeFailure}
        />
      )}

      {!focus && itemViews.length === 0 ? (
        <EmptyState
          icon={statusFilter ? AlertCircleIcon : NetworkIcon}
          title={
            statusFilter
              ? `No targets with status "${statusFilter}"`
              : "No targets reported yet"
          }
          className="py-16"
        >
          {statusFilter ? (
            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => handleStatusFilterChange(undefined)}
            >
              Clear status filter
            </Button>
          ) : (
            "Waiting for requested targets or completion events."
          )}
        </EmptyState>
      ) : (
        <GraphCanvas
          view="targets"
          focus={focusView}
          items={itemViews}
          total={graph.total}
          offset={graph.offset}
          pageSize={pageSize}
          direction={canvasDirection}
          externalHidden={false}
          loading={loading}
          onSelectNode={handleSelectNode}
          onPrevPage={handlePrevPage}
          onNextPage={handleNextPage}
        />
      )}

      <div className="flex flex-wrap items-center justify-between gap-2 border-t bg-muted/20 px-4 py-2 text-[11px] text-muted-foreground">
        <span>
          Click any target to inspect direct neighbors (1 hop, up to 50 nodes
          per page). Bazel BEP reports completions rather than ActionStarted, so
          in-flight targets stay pending until they finish.
        </span>
        <span className="font-mono tabular-nums">
          {graph.total.toLocaleString()} in layer
        </span>
      </div>
    </Card>
  );
}
