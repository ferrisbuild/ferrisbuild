import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import axios from "axios";
import { Link, useSearchParams } from "react-router-dom";
import {
  AlertCircleIcon,
  AlertTriangleIcon,
  ArrowDownRightIcon,
  ArrowUpLeftIcon,
  BoxesIcon,
  CheckIcon,
  ChevronDownIcon,
  ClockIcon,
  CopyIcon,
  FlameIcon,
  FlaskConicalIcon,
  GitBranchIcon,
  GitCommitHorizontalIcon,
  GlobeIcon,
  HardDriveIcon,
  HistoryIcon,
  LayersIcon,
  NetworkIcon,
  RefreshCwIcon,
  RocketIcon,
  Share2Icon,
  TargetIcon,
  TerminalIcon,
  UploadIcon,
} from "lucide-react";
import { cn } from "cn";
import {
  encodeTenantParam,
  getGraphChildren,
  getGraphParents,
  getGraphRoots,
  getGraphStatus,
  isGraphLoadingError,
  listGraphs,
  publishCommand,
  resolveSelectedWorkspace,
  shortCommit,
} from "@/api/graph";
import { isAnonymousPublic } from "@/auth/oidc";
import GraphBreadcrumb from "@/components/graph/GraphBreadcrumb";
import GraphCanvas from "@/components/graph/GraphCanvas";
import HotspotsView from "@/components/graph/HotspotsView";
import { FOCUS_PAGE_SIZE, ROOTS_PAGE_SIZE } from "@/components/graph/layout";
import {
  effectiveDeliverablesFilter,
  parseGraphUrlState,
  pushBreadcrumb,
  targetHistoryHref,
  writeGraphUrlState,
  type GraphDirection,
  type GraphUrlState,
  type GraphView,
} from "@/components/graph/urlState";
import { EmptyState, PageHeader, SearchInput } from "@/components/page";
import { useDebounced } from "@/hooks/useDebounced";
import { formatBytes, timeAgo } from "@/lib/format";
import type {
  GraphKind,
  GraphUnavailableResponse,
  HotspotSort,
  HotspotTarget,
  NodeView,
  WorkspaceState,
  WorkspaceStatus,
} from "@/types/graph";
import { Badge } from "@/shadcn/ui/badge";
import { Button } from "@/shadcn/ui/button";
import { Card, CardContent } from "@/shadcn/ui/card";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/shadcn/ui/dropdown-menu";
import { Separator } from "@/shadcn/ui/separator";
import { Skeleton } from "@/shadcn/ui/skeleton";
import { Tabs, TabsList, TabsTrigger } from "@/shadcn/ui/tabs";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/shadcn/ui/tooltip";

const LOADING_POLL_MS = 1000;

interface LayerState {
  focus: NodeView | null;
  items: NodeView[];
  total: number;
  offset: number;
  fallbackUsed: boolean;
}

const EMPTY_LAYER: LayerState = {
  focus: null,
  items: [],
  total: 0,
  offset: 0,
  fallbackUsed: false,
};

function stateDotClass(state: WorkspaceState): string {
  switch (state) {
    case "ready":
      return "bg-success";
    case "loading":
      return "bg-warning";
    case "error":
      return "bg-destructive";
    case "empty":
      return "bg-muted-foreground";
  }
}

function stateLabel(state: WorkspaceState): string {
  switch (state) {
    case "ready":
      return "Ready";
    case "loading":
      return "Loading";
    case "error":
      return "Error";
    case "empty":
      return "Empty";
  }
}

function stateBadgeVariant(
  state: WorkspaceState,
): "secondary" | "outline" | "destructive" {
  if (state === "error") return "destructive";
  if (state === "ready") return "secondary";
  return "outline";
}

function CopyCommandBlock({ command }: { command: string }) {
  const [copied, setCopied] = useState(false);

  const handleCopy = () => {
    void navigator.clipboard
      ?.writeText(command)
      .then(() => {
        setCopied(true);
        setTimeout(() => setCopied(false), 1500);
      })
      .catch(() => {});
  };

  return (
    <div className="flex items-center gap-2 rounded-lg border bg-muted/50 px-3 py-2">
      <TerminalIcon className="size-3.5 shrink-0 text-muted-foreground" />
      <code className="min-w-0 flex-1 overflow-x-auto font-mono text-xs text-foreground">
        {command}
      </code>
      <Button
        type="button"
        variant="ghost"
        size="icon"
        className="size-7 shrink-0"
        title="Copy command"
        onClick={handleCopy}
      >
        {copied ? (
          <CheckIcon className="size-3.5 text-success" />
        ) : (
          <CopyIcon className="size-3.5" />
        )}
      </Button>
    </div>
  );
}

function PublishPopover({
  workspace,
  tenant,
}: {
  workspace?: string | null;
  tenant?: string | null;
}) {
  const [open, setOpen] = useState(false);
  const containerRef = useRef<HTMLDivElement>(null);
  const command = publishCommand(workspace, tenant);

  useEffect(() => {
    if (!open) return;
    const onPointerDown = (event: MouseEvent) => {
      if (
        containerRef.current &&
        !containerRef.current.contains(event.target as Node)
      ) {
        setOpen(false);
      }
    };
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") setOpen(false);
    };
    document.addEventListener("mousedown", onPointerDown);
    document.addEventListener("keydown", onKeyDown);
    return () => {
      document.removeEventListener("mousedown", onPointerDown);
      document.removeEventListener("keydown", onKeyDown);
    };
  }, [open]);

  return (
    <div ref={containerRef} className="relative">
      <Button
        type="button"
        size="sm"
        aria-expanded={open}
        aria-haspopup="dialog"
        onClick={() => setOpen((current) => !current)}
      >
        <UploadIcon className="size-4" />
        Publish from checkout
      </Button>
      {open && (
        <div
          role="dialog"
          aria-label="Publish dependency graph from checkout"
          className="absolute top-full right-0 z-30 mt-2 w-[min(28rem,calc(100vw-2rem))] rounded-xl border bg-popover p-4 text-popover-foreground shadow-lg"
        >
          <div className="space-y-3">
            <div>
              <p className="text-sm font-medium">Publish from checkout</p>
              <p className="mt-1 text-xs text-muted-foreground">
                Run this command inside a Bazel checkout or CI job to extract
                and upload a compressed graph snapshot. FerrisBuild does not store
                Git credentials or local checkouts on the server.
              </p>
            </div>
            <CopyCommandBlock command={command} />
            <p className="text-xs text-muted-foreground">
              Uses your <code className="font-mono">ferris-cli login</code>{" "}
              session locally, or{" "}
              <code className="font-mono">FERRIS_TOKEN</code> in CI. Click{" "}
              <span className="font-medium text-foreground">Reload</span> after
              publishing to fetch the latest snapshot.
            </p>
          </div>
        </div>
      )}
    </div>
  );
}

function WorkspaceSelector({
  workspaces,
  selected,
  showTenants,
  onSelect,
}: {
  workspaces: WorkspaceStatus[];
  selected: WorkspaceStatus | null;
  showTenants: boolean;
  onSelect: (ws: WorkspaceStatus) => void;
}) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button variant="outline" size="sm" className="max-w-64 gap-2">
          {selected && (
            <span
              className={cn(
                "size-2 shrink-0 rounded-full",
                stateDotClass(selected.state),
              )}
            />
          )}
          <span className="truncate font-mono text-xs">
            {selected ? selected.workspace : "Select workspace"}
          </span>
          {selected && showTenants && (
            <Badge variant="secondary" className="px-1.5 py-0 text-[10px]">
              {selected.tenant || "shared"}
            </Badge>
          )}
          <ChevronDownIcon className="ml-auto size-3.5 shrink-0 text-muted-foreground" />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="min-w-64">
        <DropdownMenuLabel>Workspaces</DropdownMenuLabel>
        <DropdownMenuSeparator />
        {workspaces.map((item) => {
          const isSelected =
            selected?.workspace === item.workspace &&
            selected?.tenant === item.tenant;
          const commit = shortCommit(item.meta?.summary.meta.commit);
          return (
            <DropdownMenuItem
              key={`${item.tenant}:${item.workspace}`}
              onClick={() => onSelect(item)}
              className="flex items-center justify-between gap-3"
            >
              <div className="flex min-w-0 items-center gap-2">
                <span
                  className={cn(
                    "size-2 shrink-0 rounded-full",
                    stateDotClass(item.state),
                  )}
                />
                <div className="min-w-0">
                  <div className="flex items-center gap-1.5">
                    <span className="truncate font-mono text-xs font-medium">
                      {item.workspace}
                    </span>
                    {showTenants && (
                      <Badge
                        variant="outline"
                        className="px-1 py-0 text-[10px]"
                      >
                        {item.tenant || "shared"}
                      </Badge>
                    )}
                  </div>
                  {(item.meta?.summary.meta.branch || commit) && (
                    <div className="truncate text-[11px] text-muted-foreground">
                      {[item.meta?.summary.meta.branch, commit]
                        .filter(Boolean)
                        .join(" · ")}
                    </div>
                  )}
                </div>
              </div>
              {isSelected && (
                <CheckIcon className="size-4 shrink-0 text-primary" />
              )}
            </DropdownMenuItem>
          );
        })}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

/** Top-level `/graph` page: workspace selection, honest status bar, and interactive 1-layer canvas. */
export default function Graph() {
  const [params, setParams] = useSearchParams();
  const urlState = useMemo(() => parseGraphUrlState(params), [params]);

  const [workspaces, setWorkspaces] = useState<WorkspaceStatus[]>([]);
  const [listLoading, setListLoading] = useState(true);
  const [listError, setListError] = useState<string | null>(null);
  const [status, setStatus] = useState<WorkspaceStatus | null>(null);
  const [statusLoading, setStatusLoading] = useState(false);
  const [statusError, setStatusError] = useState<string | null>(null);
  const [reloadNonce, setReloadNonce] = useState(0);

  const [trail, setTrail] = useState<string[]>(() =>
    urlState.focus ? [urlState.focus] : [],
  );
  const [offset, setOffset] = useState(0);
  const [rootFilter, setRootFilter] = useState("");
  const debouncedRootFilter = useDebounced(rootFilter, 250);
  const [layer, setLayer] = useState<LayerState>(EMPTY_LAYER);
  const [layerLoading, setLayerLoading] = useState(false);
  const [layerError, setLayerError] = useState<string | null>(null);

  const patchUrl = useCallback(
    (patch: Partial<GraphUrlState>, replace = false) => {
      setParams((current) => writeGraphUrlState(current, patch), { replace });
    },
    [setParams],
  );

  const selectedFromList = useMemo(
    () =>
      resolveSelectedWorkspace(
        workspaces,
        urlState.workspace,
        urlState.tenant,
      ),
    [workspaces, urlState.workspace, urlState.tenant],
  );

  const showTenants = useMemo(() => {
    const tenants = new Set(workspaces.map((w) => w.tenant));
    return tenants.size > 1 || workspaces.some((w) => w.tenant !== "");
  }, [workspaces]);

  const selectWorkspace = useCallback(
    (target: WorkspaceStatus) => {
      const encodedTenant = encodeTenantParam(target.tenant);
      setTrail([]);
      setOffset(0);
      setRootFilter("");
      patchUrl(
        {
          workspace: target.workspace,
          tenant: showTenants && encodedTenant ? encodedTenant : null,
          focus: null,
          direction: "deps",
          deliverables: null,
        },
        true,
      );
    },
    [patchUrl, showTenants],
  );

  useEffect(() => {
    if (!urlState.focus) {
      setTrail([]);
    } else {
      setTrail((current) =>
        current[current.length - 1] === urlState.focus
          ? current
          : pushBreadcrumb(current, urlState.focus!),
      );
    }
    setOffset(0);
  }, [urlState.focus, urlState.view, urlState.direction]);

  useEffect(() => {
    let cancelled = false;
    async function fetchList() {
      try {
        setListLoading(true);
        const items = await listGraphs();
        if (cancelled) return;
        setWorkspaces(items);
        setListError(null);
      } catch (err) {
        if (cancelled) return;
        setListError(
          err instanceof Error
            ? err.message
            : "Failed to load graph workspaces",
        );
      } finally {
        if (!cancelled) setListLoading(false);
      }
    }
    void fetchList();
    return () => {
      cancelled = true;
    };
  }, [reloadNonce]);

  const activeWorkspaceName =
    selectedFromList?.workspace ?? urlState.workspace;
  const activeTenant = selectedFromList
    ? selectedFromList.tenant
    : (urlState.tenant ?? undefined);

  useEffect(() => {
    if (!activeWorkspaceName) {
      setStatus(null);
      setStatusError(null);
      setStatusLoading(false);
      return;
    }

    let cancelled = false;
    let pollTimer: ReturnType<typeof setTimeout> | undefined;
    setStatus(null);
    setStatusError(null);

    async function fetchStatus(isPoll: boolean) {
      if (!activeWorkspaceName) return;
      try {
        if (!isPoll) setStatusLoading(true);
        const nextStatus = await getGraphStatus(
          activeWorkspaceName,
          activeTenant,
        );
        if (cancelled) return;
        setStatus(nextStatus);
        setStatusError(null);
        setWorkspaces((current) =>
          current.map((entry) =>
            entry.workspace === nextStatus.workspace &&
            entry.tenant === nextStatus.tenant
              ? nextStatus
              : entry,
          ),
        );
        if (nextStatus.state === "loading") {
          pollTimer = setTimeout(() => {
            void fetchStatus(true);
          }, LOADING_POLL_MS);
        }
      } catch (err) {
        if (cancelled) return;
        if (axios.isAxiosError(err) && err.response?.status === 404) {
          setStatus({
            tenant: activeTenant ?? "",
            workspace: activeWorkspaceName,
            state: "empty",
            meta: null,
            error: null,
          });
          setStatusError(null);
          return;
        }
        setStatusError(
          err instanceof Error
            ? err.message
            : "Failed to load workspace status",
        );
      } finally {
        if (!cancelled && !isPoll) setStatusLoading(false);
      }
    }

    void fetchStatus(false);
    return () => {
      cancelled = true;
      clearTimeout(pollTimer);
    };
  }, [activeWorkspaceName, activeTenant, reloadNonce]);

  const activeStatus = status ?? selectedFromList;
  const meta = activeStatus?.meta ?? null;
  const summary = meta?.summary ?? null;
  const snapshotMeta = summary?.meta ?? null;
  const commit = shortCommit(snapshotMeta?.commit);
  const pageSize = urlState.focus ? FOCUS_PAGE_SIZE : ROOTS_PAGE_SIZE;
  const deliverableCount = summary?.deliverable_count ?? 0;
  const effectiveDeliverables = effectiveDeliverablesFilter(
    urlState.deliverables,
    deliverableCount,
  );
  const modulesUnavailable =
    Boolean(snapshotMeta?.modules_error) ||
    (summary !== null && summary.module_count === 0);

  const canvasView: GraphKind =
    urlState.view === "modules" ? "modules" : "targets";

  useEffect(() => {
    setOffset(0);
  }, [
    urlState.tests,
    urlState.external,
    effectiveDeliverables,
    debouncedRootFilter,
  ]);

  useEffect(() => {
    if (
      !activeWorkspaceName ||
      activeStatus?.state !== "ready" ||
      !summary ||
      urlState.view === "hotspots" ||
      (urlState.view === "modules" && modulesUnavailable)
    ) {
      setLayer(EMPTY_LAYER);
      setLayerError(null);
      setLayerLoading(false);
      return;
    }

    let cancelled = false;
    async function fetchLayer() {
      if (!activeWorkspaceName) return;
      try {
        setLayerLoading(true);
        if (!urlState.focus) {
          const data = await getGraphRoots(activeWorkspaceName, {
            tenant: activeTenant,
            graph: canvasView,
            deliverables:
              canvasView === "targets" && effectiveDeliverables
                ? true
                : undefined,
            tests: canvasView === "targets" ? urlState.tests : undefined,
            q: debouncedRootFilter || undefined,
            offset,
            limit: ROOTS_PAGE_SIZE,
          });
          if (cancelled) return;
          setLayer({
            focus: null,
            items: data.items,
            total: data.total,
            offset: data.offset,
            fallbackUsed: data.fallback_used,
          });
          setLayerError(null);
        } else {
          const query = {
            tenant: activeTenant,
            label: urlState.focus,
            graph: canvasView,
            external:
              canvasView === "targets" ? urlState.external : undefined,
            offset,
            limit: FOCUS_PAGE_SIZE,
          };
          const data =
            urlState.direction === "parents"
              ? await getGraphParents(activeWorkspaceName, query)
              : await getGraphChildren(activeWorkspaceName, query);
          if (cancelled) return;
          setLayer({
            focus: data.focus,
            items: data.items,
            total: data.total,
            offset: data.offset,
            fallbackUsed: false,
          });
          setLayerError(null);
        }
      } catch (err) {
        if (cancelled) return;
        if (isGraphLoadingError(err)) {
          setStatus({
            tenant: err.payload.tenant,
            workspace: err.payload.workspace,
            state: "loading",
            meta: err.payload.meta,
            error: null,
          });
          setReloadNonce((n) => n + 1);
          return;
        }
        if (axios.isAxiosError(err) && err.response?.status === 404) {
          setLayerError(
            urlState.focus
              ? `Node "${urlState.focus}" was not found in this snapshot.`
              : "Workspace snapshot is no longer available.",
          );
          return;
        }
        setLayerError(
          err instanceof Error ? err.message : "Failed to load graph layer",
        );
      } finally {
        if (!cancelled) setLayerLoading(false);
      }
    }

    void fetchLayer();
    return () => {
      cancelled = true;
    };
  }, [
    activeWorkspaceName,
    activeTenant,
    activeStatus?.state,
    summary,
    urlState.view,
    canvasView,
    urlState.focus,
    urlState.direction,
    effectiveDeliverables,
    urlState.tests,
    urlState.external,
    debouncedRootFilter,
    offset,
    modulesUnavailable,
    reloadNonce,
  ]);

  const handleSelectNode = useCallback(
    (label: string) => {
      if (label === urlState.focus) return;
      setTrail((current) => pushBreadcrumb(current, label));
      setOffset(0);
      patchUrl({ focus: label });
    },
    [patchUrl, urlState.focus],
  );

  const handleResetToRoots = useCallback(() => {
    setTrail([]);
    setOffset(0);
    patchUrl({ focus: null, direction: "deps" });
  }, [patchUrl]);

  const handleSelectBreadcrumbIndex = useCallback(
    (index: number) => {
      const targetLabel = trail[index];
      if (!targetLabel) return;
      setTrail(trail.slice(0, index + 1));
      setOffset(0);
      patchUrl({ focus: targetLabel });
    },
    [patchUrl, trail],
  );

  const handleViewChange = useCallback(
    (nextView: GraphView) => {
      if (nextView === urlState.view) return;
      setTrail([]);
      setOffset(0);
      setRootFilter("");
      patchUrl({ view: nextView, focus: null, direction: "deps" }, true);
    },
    [patchUrl, urlState.view],
  );

  const handleDirectionChange = useCallback(
    (nextDirection: GraphDirection) => {
      if (nextDirection === urlState.direction) return;
      setOffset(0);
      patchUrl({ direction: nextDirection }, true);
    },
    [patchUrl, urlState.direction],
  );

  const handlePrevPage = useCallback(() => {
    setOffset((current) => Math.max(0, current - pageSize));
  }, [pageSize]);

  const handleNextPage = useCallback(() => {
    setOffset((current) =>
      current + pageSize < layer.total ? current + pageSize : current,
    );
  }, [layer.total, pageSize]);

  const handleOpenHotspotInCanvas = useCallback(
    (label: string, direction: GraphDirection) => {
      setTrail([label]);
      setOffset(0);
      patchUrl({
        view: "targets",
        focus: label,
        direction,
      });
    },
    [patchUrl],
  );

  const handleHotspotLoading = useCallback(
    (payload: GraphUnavailableResponse) => {
      setStatus({
        tenant: payload.tenant,
        workspace: payload.workspace,
        state: "loading",
        meta: payload.meta,
        error: null,
      });
      setReloadNonce((n) => n + 1);
    },
    [],
  );

  const handleChangeHotspotOf = useCallback(
    (nextOf: HotspotTarget) => patchUrl({ of: nextOf }, true),
    [patchUrl],
  );

  const handleChangeHotspotSort = useCallback(
    (nextSort: HotspotSort) => patchUrl({ sort: nextSort }, true),
    [patchUrl],
  );

  const handleChangeHotspotExternal = useCallback(
    (nextExternal: boolean) => patchUrl({ external: nextExternal }, true),
    [patchUrl],
  );

  const handleChangeHotspotQ = useCallback(
    (nextQ: string) => patchUrl({ q: nextQ }, true),
    [patchUrl],
  );

  const refreshing = listLoading || statusLoading;
  const readOnlyPublic = isAnonymousPublic();

  return (
    <div className="space-y-4">
      <PageHeader
        icon={NetworkIcon}
        title="Graph"
        description="Explore Bazel target and Bzlmod module dependencies published from checkouts or CI."
      >
        {workspaces.length > 0 && (
          <WorkspaceSelector
            workspaces={workspaces}
            selected={selectedFromList}
            showTenants={showTenants}
            onSelect={selectWorkspace}
          />
        )}
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={refreshing}
          onClick={() => setReloadNonce((n) => n + 1)}
        >
          <RefreshCwIcon
            className={cn("size-4", refreshing && "animate-spin")}
          />
          Reload
        </Button>
        {!readOnlyPublic && (
          <PublishPopover
            workspace={activeWorkspaceName}
            tenant={activeTenant}
          />
        )}
      </PageHeader>

      {listError ? (
        <Card>
          <CardContent className="flex flex-col items-start gap-3 py-6 sm:flex-row sm:items-center sm:justify-between">
            <div className="flex items-start gap-2.5 text-sm text-destructive">
              <AlertCircleIcon className="mt-0.5 size-4 shrink-0" />
              <div>
                <p className="font-medium">Could not load dependency graphs</p>
                <p className="text-xs opacity-90">{listError}</p>
              </div>
            </div>
            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => setReloadNonce((n) => n + 1)}
            >
              Retry
            </Button>
          </CardContent>
        </Card>
      ) : listLoading && workspaces.length === 0 && !urlState.workspace ? (
        <div className="space-y-4">
          <Skeleton className="h-14 rounded-xl" />
          <Skeleton className="h-[460px] rounded-xl" />
        </div>
      ) : !activeWorkspaceName ? (
        <Card>
          <CardContent className="py-4">
            <EmptyState
              icon={NetworkIcon}
              title="No dependency graphs published yet"
            >
              {readOnlyPublic
                ? "No public dependency graphs are available to inspect yet."
                : "Publish a compact snapshot from any Bazel checkout or CI pipeline to explore targets, Bzlmod modules, and dependency hotspots."}
            </EmptyState>
            {!readOnlyPublic && (
              <div className="mx-auto max-w-lg pb-6">
                <CopyCommandBlock command={publishCommand()} />
              </div>
            )}
          </CardContent>
        </Card>
      ) : (
        <>
          <Card className="gap-0 py-0">
            <div className="flex flex-wrap items-center gap-x-4 gap-y-2 px-5 py-3 text-xs">
              <div className="flex items-center gap-2">
                <span className="font-mono text-sm font-semibold text-foreground">
                  {activeWorkspaceName}
                </span>
                {activeStatus && (
                  <Badge
                    variant={stateBadgeVariant(activeStatus.state)}
                    className="gap-1.5"
                  >
                    <span
                      className={cn(
                        "size-1.5 rounded-full",
                        stateDotClass(activeStatus.state),
                      )}
                    />
                    {stateLabel(activeStatus.state)}
                  </Badge>
                )}
                {showTenants && activeStatus && (
                  <Badge variant="outline">
                    {activeStatus.tenant || "shared"}
                  </Badge>
                )}
              </div>

              {snapshotMeta && (
                <>
                  <Separator
                    orientation="vertical"
                    className="hidden h-4! sm:block"
                  />
                  <div className="flex flex-wrap items-center gap-x-4 gap-y-1.5 text-muted-foreground">
                    {snapshotMeta.branch && (
                      <span className="inline-flex items-center gap-1">
                        <GitBranchIcon className="size-3.5" />
                        <span className="font-mono text-foreground">
                          {snapshotMeta.branch}
                        </span>
                      </span>
                    )}
                    {commit && (
                      <Tooltip>
                        <TooltipTrigger asChild>
                          <span className="inline-flex items-center gap-1 font-mono text-foreground">
                            <GitCommitHorizontalIcon className="size-3.5 text-muted-foreground" />
                            {commit}
                          </span>
                        </TooltipTrigger>
                        <TooltipContent className="font-mono text-xs">
                          {snapshotMeta.commit}
                        </TooltipContent>
                      </Tooltip>
                    )}
                    <Tooltip>
                      <TooltipTrigger asChild>
                        <span className="inline-flex items-center gap-1">
                          <ClockIcon className="size-3.5" />
                          {timeAgo(snapshotMeta.generated_at)}
                        </span>
                      </TooltipTrigger>
                      <TooltipContent>
                        Generated{" "}
                        {new Date(snapshotMeta.generated_at).toLocaleString()}
                      </TooltipContent>
                    </Tooltip>
                    {meta && (
                      <span className="inline-flex items-center gap-1 tabular-nums">
                        <HardDriveIcon className="size-3.5" />
                        {formatBytes(meta.compressed_bytes)}
                      </span>
                    )}
                  </div>
                </>
              )}

              {summary && (
                <>
                  <Separator
                    orientation="vertical"
                    className="hidden h-4! lg:block"
                  />
                  <div className="flex flex-wrap items-center gap-x-3.5 gap-y-1 text-muted-foreground tabular-nums">
                    <span className="inline-flex items-center gap-1">
                      <TargetIcon className="size-3.5" />
                      <strong className="text-foreground">
                        {summary.rule_count.toLocaleString()}
                      </strong>{" "}
                      rules
                    </span>
                    <span className="inline-flex items-center gap-1">
                      <Share2Icon className="size-3.5" />
                      <strong className="text-foreground">
                        {summary.edge_count.toLocaleString()}
                      </strong>{" "}
                      edges
                    </span>
                    <span className="inline-flex items-center gap-1">
                      <LayersIcon className="size-3.5" />
                      <strong className="text-foreground">
                        {summary.root_count.toLocaleString()}
                      </strong>{" "}
                      roots
                    </span>
                    {deliverableCount > 0 && (
                      <span className="inline-flex items-center gap-1">
                        <RocketIcon className="size-3.5" />
                        <strong className="text-foreground">
                          {deliverableCount.toLocaleString()}
                        </strong>{" "}
                        deliverables
                      </span>
                    )}
                    <span className="inline-flex items-center gap-1">
                      <BoxesIcon className="size-3.5" />
                      <strong className="text-foreground">
                        {snapshotMeta?.modules_error
                          ? "–"
                          : summary.module_count.toLocaleString()}
                      </strong>{" "}
                      modules
                    </span>
                  </div>
                </>
              )}

              <div className="ml-auto flex flex-wrap items-center gap-2">
                {snapshotMeta?.warning && (
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <Badge
                        variant="outline"
                        className="gap-1 border-warning/50 bg-warning/10 text-foreground"
                      >
                        <AlertTriangleIcon className="size-3.5 text-warning" />
                        Incomplete graph
                      </Badge>
                    </TooltipTrigger>
                    <TooltipContent className="max-w-sm">
                      {snapshotMeta.warning}
                    </TooltipContent>
                  </Tooltip>
                )}
                {snapshotMeta && !snapshotMeta.git_available && (
                  <Badge variant="outline" className="text-muted-foreground">
                    No git history
                  </Badge>
                )}
                {snapshotMeta?.modules_error && (
                  <Tooltip>
                    <TooltipTrigger asChild>
                      <Badge
                        variant="outline"
                        className="text-muted-foreground"
                      >
                        Modules unavailable
                      </Badge>
                    </TooltipTrigger>
                    <TooltipContent className="max-w-sm">
                      {snapshotMeta.modules_error}
                    </TooltipContent>
                  </Tooltip>
                )}
              </div>
            </div>

            {snapshotMeta?.warning && (
              <div className="flex items-start gap-2 border-t bg-warning/5 px-5 py-2.5 text-xs text-muted-foreground">
                <AlertTriangleIcon className="mt-0.5 size-3.5 shrink-0 text-warning" />
                <span>{snapshotMeta.warning}</span>
              </div>
            )}
          </Card>

          {statusError ? (
            <Card>
              <CardContent className="flex flex-col items-start gap-3 py-6 sm:flex-row sm:items-center sm:justify-between">
                <div className="flex items-start gap-2.5 text-sm text-destructive">
                  <AlertCircleIcon className="mt-0.5 size-4 shrink-0" />
                  <div>
                    <p className="font-medium">
                      Could not load workspace status
                    </p>
                    <p className="text-xs opacity-90">{statusError}</p>
                  </div>
                </div>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  onClick={() => setReloadNonce((n) => n + 1)}
                >
                  Retry
                </Button>
              </CardContent>
            </Card>
          ) : statusLoading && !activeStatus ? (
            <Skeleton className="h-[520px] rounded-xl" />
          ) : activeStatus?.state === "loading" ? (
            <Card>
              <CardContent className="flex flex-col items-center gap-3 py-12 text-center">
                <span className="flex size-10 items-center justify-center rounded-full bg-warning/15 text-warning">
                  <RefreshCwIcon className="size-5 animate-spin" />
                </span>
                <p className="font-medium">Loading graph index into memory</p>
                <p className="max-w-md text-sm text-muted-foreground">
                  The server is reading the stored snapshot for{" "}
                  <code className="font-mono text-foreground">
                    {activeWorkspaceName}
                  </code>{" "}
                  and rebuilding its CSR dependency index. This page updates
                  automatically as soon as it is ready.
                </p>
              </CardContent>
            </Card>
          ) : activeStatus?.state === "error" ? (
            <Card>
              <CardContent className="space-y-4 py-6">
                <div className="flex items-start gap-2.5 text-sm text-destructive">
                  <AlertCircleIcon className="mt-0.5 size-4 shrink-0" />
                  <div>
                    <p className="font-medium">
                      Failed to load snapshot for {activeWorkspaceName}
                    </p>
                    {activeStatus.error && (
                      <p className="mt-1 font-mono text-xs opacity-90">
                        {activeStatus.error}
                      </p>
                    )}
                  </div>
                </div>
                {!readOnlyPublic && (
                  <div className="max-w-lg">
                    <CopyCommandBlock
                      command={publishCommand(activeWorkspaceName, activeTenant)}
                    />
                  </div>
                )}
              </CardContent>
            </Card>
          ) : activeStatus?.state === "empty" || !summary ? (
            <Card>
              <CardContent className="py-4">
                <EmptyState
                  icon={NetworkIcon}
                  title={`No snapshot found for "${activeWorkspaceName}"`}
                >
                  {readOnlyPublic
                    ? "Pick another workspace from the selector above."
                    : "Publish this workspace from a Bazel checkout or pick another workspace from the selector above."}
                </EmptyState>
                {!readOnlyPublic && (
                  <div className="mx-auto max-w-lg pb-6">
                    <CopyCommandBlock
                      command={publishCommand(activeWorkspaceName, activeTenant)}
                    />
                  </div>
                )}
              </CardContent>
            </Card>
          ) : (
            <Card className="gap-0 overflow-hidden py-0">
              <div className="flex flex-wrap items-center justify-between gap-3 border-b px-4 py-3">
                <div className="flex flex-wrap items-center gap-2.5">
                  <Tabs
                    value={urlState.view}
                    onValueChange={(value) =>
                      handleViewChange(value as GraphView)
                    }
                  >
                    <TabsList>
                      <TabsTrigger value="targets" className="gap-1.5">
                        <TargetIcon className="size-3.5" />
                        Targets
                      </TabsTrigger>
                      <TabsTrigger value="modules" className="gap-1.5">
                        <BoxesIcon className="size-3.5" />
                        Modules
                      </TabsTrigger>
                      <TabsTrigger value="hotspots" className="gap-1.5">
                        <FlameIcon className="size-3.5" />
                        Hotspots
                      </TabsTrigger>
                    </TabsList>
                  </Tabs>

                  {urlState.view !== "hotspots" && urlState.focus && (
                    <Tabs
                      value={urlState.direction}
                      onValueChange={(value) =>
                        handleDirectionChange(value as GraphDirection)
                      }
                    >
                      <TabsList>
                        <TabsTrigger value="deps" className="gap-1.5">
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

                {urlState.view !== "hotspots" && (
                  <div className="flex flex-wrap items-center gap-2">
                    {!urlState.focus &&
                      !(urlState.view === "modules" && modulesUnavailable) && (
                        <SearchInput
                          value={rootFilter}
                          onChange={setRootFilter}
                          placeholder={
                            urlState.view === "modules"
                              ? "Filter modules…"
                              : effectiveDeliverables
                                ? "Filter deliverables…"
                                : "Filter entry points…"
                          }
                          className="sm:w-64"
                        />
                      )}

                    {urlState.view === "targets" &&
                      !urlState.focus &&
                      deliverableCount > 0 && (
                        <Button
                          type="button"
                          size="sm"
                          variant={
                            effectiveDeliverables ? "secondary" : "outline"
                          }
                          aria-pressed={effectiveDeliverables}
                          onClick={() =>
                            patchUrl(
                              {
                                deliverables: effectiveDeliverables
                                  ? false
                                  : null,
                              },
                              true,
                            )
                          }
                          className={cn(
                            effectiveDeliverables &&
                              "border-primary/40 ring-1 ring-primary/30",
                          )}
                        >
                          <RocketIcon className="size-3.5" />
                          Deliverables
                          <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
                            {deliverableCount.toLocaleString()}
                          </span>
                        </Button>
                      )}

                    {urlState.view === "targets" && !urlState.focus && (
                      <Button
                        type="button"
                        size="sm"
                        variant={urlState.tests ? "secondary" : "outline"}
                        aria-pressed={urlState.tests}
                        onClick={() =>
                          patchUrl({ tests: !urlState.tests }, true)
                        }
                        className={cn(
                          urlState.tests &&
                            "border-primary/40 ring-1 ring-primary/30",
                        )}
                      >
                        <FlaskConicalIcon className="size-3.5" />
                        Include tests
                        {summary.test_root_count > 0 && (
                          <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
                            +{summary.test_root_count.toLocaleString()}
                          </span>
                        )}
                      </Button>
                    )}

                    {urlState.view === "targets" && urlState.focus && (
                      <Button
                        type="button"
                        size="sm"
                        variant={urlState.external ? "secondary" : "outline"}
                        aria-pressed={urlState.external}
                        onClick={() =>
                          patchUrl({ external: !urlState.external }, true)
                        }
                        className={cn(
                          urlState.external &&
                            "border-primary/40 ring-1 ring-primary/30",
                        )}
                      >
                        <GlobeIcon className="size-3.5" />
                        Show @external
                      </Button>
                    )}
                  </div>
                )}
              </div>

              {urlState.view === "hotspots" ? (
                <HotspotsView
                  workspace={activeWorkspaceName}
                  tenant={activeTenant}
                  of={urlState.of}
                  sort={urlState.sort}
                  external={urlState.external}
                  q={urlState.q}
                  gitAvailable={Boolean(snapshotMeta?.git_available)}
                  reloadNonce={reloadNonce}
                  onChangeOf={handleChangeHotspotOf}
                  onChangeSort={handleChangeHotspotSort}
                  onChangeExternal={handleChangeHotspotExternal}
                  onChangeQ={handleChangeHotspotQ}
                  onOpenInCanvas={handleOpenHotspotInCanvas}
                  onWorkspaceLoading={handleHotspotLoading}
                />
              ) : (
                <>
                  <GraphBreadcrumb
                    view={canvasView}
                    trail={trail}
                    onResetToRoots={handleResetToRoots}
                    onSelectIndex={handleSelectBreadcrumbIndex}
                    actions={
                      canvasView === "targets" &&
                      layer.focus &&
                      layer.focus.node_type === "rule" ? (
                        <Button variant="outline" size="sm" asChild>
                          <Link to={targetHistoryHref(layer.focus.label)}>
                            <HistoryIcon className="size-3.5" />
                            Build history
                          </Link>
                        </Button>
                      ) : undefined
                    }
                  />

                  {urlState.view === "modules" && modulesUnavailable ? (
                    <EmptyState
                      icon={BoxesIcon}
                      title="Bzlmod module graph unavailable"
                      className="py-16"
                    >
                      {snapshotMeta?.modules_error ??
                        "This snapshot does not contain Bzlmod module graph data."}
                    </EmptyState>
                  ) : layerError ? (
                    <div className="flex flex-col items-center gap-3 px-6 py-16 text-center">
                      <AlertCircleIcon className="size-6 text-destructive" />
                      <p className="text-sm font-medium text-destructive">
                        {layerError}
                      </p>
                      {urlState.focus && (
                        <Button
                          type="button"
                          variant="outline"
                          size="sm"
                          onClick={handleResetToRoots}
                        >
                          Back to entry points
                        </Button>
                      )}
                    </div>
                  ) : layerLoading &&
                    layer.items.length === 0 &&
                    !layer.focus ? (
                    <div className="flex h-[460px] items-center justify-center">
                      <RefreshCwIcon className="size-5 animate-spin text-muted-foreground" />
                    </div>
                  ) : !urlState.focus && layer.items.length === 0 ? (
                    <EmptyState
                      icon={
                        urlState.view === "modules" ? BoxesIcon : TargetIcon
                      }
                      title={
                        rootFilter
                          ? "No matching entry points"
                          : "No entry points found"
                      }
                      className="py-16"
                    >
                      {rootFilter
                        ? `No ${urlState.view === "modules" ? "modules" : effectiveDeliverables ? "deliverables" : "targets"} matched "${rootFilter}".`
                        : effectiveDeliverables
                          ? "Try turning off Deliverables or enabling Include tests."
                          : "Try enabling Include tests to inspect test entry points."}
                    </EmptyState>
                  ) : (
                    <GraphCanvas
                      view={canvasView}
                      focus={layer.focus}
                      items={layer.items}
                      total={layer.total}
                      offset={layer.offset}
                      pageSize={pageSize}
                      direction={urlState.direction}
                      externalHidden={
                        urlState.view === "targets" && !urlState.external
                      }
                      loading={layerLoading}
                      onSelectNode={handleSelectNode}
                      onPrevPage={handlePrevPage}
                      onNextPage={handleNextPage}
                    />
                  )}
                </>
              )}

              <div className="flex flex-wrap items-center justify-between gap-2 border-t bg-muted/20 px-4 py-2 text-[11px] text-muted-foreground">
                <span>
                  {urlState.view === "hotspots"
                    ? "Click any row to open it in the dependency graph canvas. Press / to search."
                    : "Click any node with dependencies to focus its next layer. Scroll to pan, pinch or use controls to zoom."}
                </span>
                <span className="font-mono tabular-nums">
                  {summary.total_nodes.toLocaleString()} nodes ·{" "}
                  {formatBytes(summary.memory_bytes)} CSR
                  {meta ? ` · sha256:${meta.sha256.slice(0, 8)}` : ""}
                </span>
              </div>
            </Card>
          )}
        </>
      )}
    </div>
  );
}
