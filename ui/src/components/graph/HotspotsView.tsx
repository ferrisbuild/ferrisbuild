import { useEffect, useRef, useState } from "react";
import {
  AlertCircleIcon,
  FileCodeIcon,
  FlameIcon,
  GitCommitHorizontalIcon,
  GlobeIcon,
  NetworkIcon,
  RefreshCwIcon,
  SearchIcon,
  TargetIcon,
} from "lucide-react";
import { cn } from "cn";
import { getGraphHotspots, isGraphLoadingError } from "@/api/graph";
import Pager from "@/components/Pager";
import { EmptyState } from "@/components/page";
import { useDebounced } from "@/hooks/useDebounced";
import type {
  GraphUnavailableResponse,
  HotspotItem,
  HotspotSort,
  HotspotTarget,
} from "@/types/graph";
import { Badge } from "@/shadcn/ui/badge";
import { Button } from "@/shadcn/ui/button";
import { Input } from "@/shadcn/ui/input";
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
import { Tooltip, TooltipContent, TooltipTrigger } from "@/shadcn/ui/tooltip";
import {
  activeHotspotQuery,
  effectiveHotspotSort,
  nextSyncedHotspotQuery,
  proportionalBarPercent,
  type GraphDirection,
} from "./urlState";

const PAGE_SIZE = 50;

/** Props for the paginated Hotspots table view inside `/graph`. */
export interface HotspotsViewProps {
  workspace: string;
  tenant?: string;
  of: HotspotTarget;
  sort: HotspotSort;
  external: boolean;
  q: string;
  gitAvailable: boolean;
  reloadNonce: number;
  onChangeOf: (next: HotspotTarget) => void;
  onChangeSort: (next: HotspotSort) => void;
  onChangeExternal: (next: boolean) => void;
  onChangeQ: (next: string) => void;
  onOpenInCanvas: (label: string, direction: GraphDirection) => void;
  onWorkspaceLoading: (payload: GraphUnavailableResponse) => void;
}

function isEditableElement(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false;
  const tag = target.tagName;
  return (
    tag === "INPUT" ||
    tag === "TEXTAREA" ||
    tag === "SELECT" ||
    target.isContentEditable
  );
}

/** Ranked `Hotspots · Targets` and `Hotspots · Files` view with server search and global rank preservation. */
export default function HotspotsView({
  workspace,
  tenant,
  of,
  sort,
  external,
  q,
  gitAvailable,
  reloadNonce,
  onChangeOf,
  onChangeSort,
  onChangeExternal,
  onChangeQ,
  onOpenInCanvas,
  onWorkspaceLoading,
}: HotspotsViewProps) {
  const [searchInput, setSearchInput] = useState(q);
  const [page, setPage] = useState(0);
  const [items, setItems] = useState<HotspotItem[]>([]);
  const [total, setTotal] = useState(0);
  const [maxTransitive, setMaxTransitive] = useState(0);
  const [serverGitAvailable, setServerGitAvailable] = useState(gitAvailable);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const searchRef = useRef<HTMLInputElement>(null);

  const debouncedSearch = useDebounced(searchInput, 250);
  const effectiveGit = gitAvailable && serverGitAvailable;
  const activeSort = effectiveHotspotSort(sort, effectiveGit);
  const queryText = activeHotspotQuery(searchInput, debouncedSearch, q);

  useEffect(() => {
    setSearchInput(q);
  }, [q]);

  useEffect(() => {
    const synced = nextSyncedHotspotQuery(searchInput, debouncedSearch, q);
    if (synced !== null) {
      onChangeQ(synced);
    }
  }, [searchInput, debouncedSearch, onChangeQ, q]);

  useEffect(() => {
    setPage(0);
  }, [workspace, tenant, of, activeSort, external, queryText]);

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "/" && !event.metaKey && !event.ctrlKey && !event.altKey) {
        if (isEditableElement(event.target)) return;
        event.preventDefault();
        searchRef.current?.focus();
        searchRef.current?.select();
      } else if (
        event.key === "Escape" &&
        document.activeElement === searchRef.current
      ) {
        event.preventDefault();
        if (searchInput) {
          setSearchInput("");
          onChangeQ("");
        }
        searchRef.current?.blur();
      }
    };
    document.addEventListener("keydown", onKeyDown);
    return () => document.removeEventListener("keydown", onKeyDown);
  }, [onChangeQ, searchInput]);

  useEffect(() => {
    let cancelled = false;
    async function load() {
      try {
        setLoading(true);
        const data = await getGraphHotspots(workspace, {
          tenant,
          of,
          sort: activeSort,
          external: of === "targets" ? external : undefined,
          q: queryText || undefined,
          offset: page * PAGE_SIZE,
          limit: PAGE_SIZE,
        });
        if (cancelled) return;
        setItems(data.items);
        setTotal(data.total);
        setMaxTransitive(data.max_transitive_dependents);
        setServerGitAvailable(data.git_available);
        setError(null);
      } catch (err) {
        if (cancelled) return;
        if (isGraphLoadingError(err)) {
          onWorkspaceLoading(err.payload);
          return;
        }
        setError(
          err instanceof Error ? err.message : "Failed to load hotspots",
        );
      } finally {
        if (!cancelled) setLoading(false);
      }
    }
    void load();
    return () => {
      cancelled = true;
    };
  }, [
    workspace,
    tenant,
    of,
    activeSort,
    external,
    queryText,
    page,
    reloadNonce,
    onWorkspaceLoading,
  ]);

  return (
    <div>
      <div className="flex flex-wrap items-center justify-between gap-3 border-b bg-muted/20 px-4 py-3">
        <div className="flex flex-wrap items-center gap-2.5">
          <Tabs
            value={of}
            onValueChange={(value) => onChangeOf(value as HotspotTarget)}
          >
            <TabsList>
              <TabsTrigger value="targets" className="gap-1.5">
                <TargetIcon className="size-3.5" />
                Hotspots · Targets
              </TabsTrigger>
              <TabsTrigger value="files" className="gap-1.5">
                <FileCodeIcon className="size-3.5" />
                Hotspots · Files
              </TabsTrigger>
            </TabsList>
          </Tabs>

          <Tabs
            value={activeSort}
            onValueChange={(value) => {
              const nextSort = value as HotspotSort;
              if (nextSort === "changes" && !effectiveGit) return;
              onChangeSort(nextSort);
            }}
          >
            <TabsList>
              <TabsTrigger value="dependents" className="gap-1.5">
                <FlameIcon className="size-3.5" />
                Transitive dependents
              </TabsTrigger>
              {effectiveGit ? (
                <TabsTrigger value="changes" className="gap-1.5">
                  <GitCommitHorizontalIcon className="size-3.5" />
                  Commits (6m)
                </TabsTrigger>
              ) : (
                <Tooltip>
                  <TooltipTrigger asChild>
                    <span className="inline-flex">
                      <TabsTrigger
                        value="changes"
                        disabled
                        className="gap-1.5"
                      >
                        <GitCommitHorizontalIcon className="size-3.5" />
                        Commits (6m)
                      </TabsTrigger>
                    </span>
                  </TooltipTrigger>
                  <TooltipContent>
                    Git history was not captured in this snapshot.
                  </TooltipContent>
                </Tooltip>
              )}
            </TabsList>
          </Tabs>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          {of === "targets" && (
            <Button
              type="button"
              size="sm"
              variant={external ? "secondary" : "outline"}
              aria-pressed={external}
              onClick={() => onChangeExternal(!external)}
              className={cn(
                external && "border-primary/40 ring-1 ring-primary/30",
              )}
            >
              <GlobeIcon className="size-3.5" />
              Show @external
            </Button>
          )}

          <div className="relative w-full sm:w-72">
            <SearchIcon className="pointer-events-none absolute top-1/2 left-2.5 size-4 -translate-y-1/2 text-muted-foreground" />
            <Input
              ref={searchRef}
              id="graph-hotspots-search"
              name="q"
              type="search"
              value={searchInput}
              onChange={(event) => setSearchInput(event.target.value)}
              placeholder={
                of === "files"
                  ? "Search source files… (press /)"
                  : "Search targets or rule kind… (press /)"
              }
              className="pl-8 pr-10"
            />
            {!searchInput && (
              <kbd className="pointer-events-none absolute top-1/2 right-2.5 hidden -translate-y-1/2 rounded border bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground sm:inline-block">
                /
              </kbd>
            )}
          </div>
        </div>
      </div>

      {!effectiveGit && (
        <div className="flex items-center gap-2 border-b bg-muted/30 px-4 py-2 text-xs text-muted-foreground">
          <GitCommitHorizontalIcon className="size-3.5 shrink-0" />
          <span>
            6-month commit counts are unavailable for this snapshot; sorting by
            commits is disabled.
          </span>
        </div>
      )}

      {error ? (
        <div className="flex items-center gap-2.5 px-6 py-8 text-sm text-destructive">
          <AlertCircleIcon className="size-4 shrink-0" />
          <span>{error}</span>
        </div>
      ) : loading && items.length === 0 ? (
        <div className="space-y-2 p-6">
          {Array.from({ length: 8 }, (_, i) => (
            <Skeleton key={i} className="h-10" />
          ))}
        </div>
      ) : items.length === 0 ? (
        <EmptyState
          icon={of === "files" ? FileCodeIcon : TargetIcon}
          title={
            queryText
              ? `No ${of} matched "${queryText}"`
              : `No ${of} in this snapshot`
          }
          className="py-14"
        >
          {queryText
            ? "Press Escape or clear the search input to view the full ranking."
            : of === "files"
              ? "This snapshot contains no indexed workspace source files."
              : "Publish a workspace snapshot with Bazel rules to populate target hotspots."}
        </EmptyState>
      ) : (
        <div className="relative">
          {loading && (
            <div className="pointer-events-none absolute top-2.5 right-4 z-10 inline-flex items-center gap-1.5 rounded-md border bg-card/90 px-2 py-1 text-xs text-muted-foreground shadow-xs">
              <RefreshCwIcon className="size-3 animate-spin" />
              Updating…
            </div>
          )}
          <Table>
            <TableHeader className="bg-muted/40">
              <TableRow>
                <TableHead className="w-16 pl-6 text-right">Rank</TableHead>
                <TableHead>{of === "files" ? "Source file" : "Target"}</TableHead>
                <TableHead className="w-64">Transitive dependents</TableHead>
                <TableHead className="w-28 text-right">Direct</TableHead>
                <TableHead className="w-32 pr-6 text-right">
                  Commits (6m)
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {items.map((item) => {
                const widthPct = proportionalBarPercent(
                  item.transitive_dependents,
                  maxTransitive,
                );
                const openDirection: GraphDirection =
                  of === "files" || item.external ? "parents" : "deps";
                return (
                  <TableRow
                    key={item.label}
                    className="group cursor-pointer"
                    onClick={() => onOpenInCanvas(item.label, openDirection)}
                  >
                    <TableCell className="pl-6 text-right font-mono text-xs text-muted-foreground tabular-nums">
                      #{item.rank.toLocaleString()}
                    </TableCell>
                    <TableCell className="max-w-lg">
                      <div className="flex items-center gap-2">
                        <span
                          className="truncate font-mono text-xs font-medium group-hover:text-primary"
                          title={item.label}
                        >
                          {item.label}
                        </span>
                        <NetworkIcon className="size-3.5 shrink-0 text-muted-foreground opacity-0 transition-opacity group-hover:opacity-100" />
                      </div>
                      <div className="mt-0.5 flex items-center gap-1.5 text-xs text-muted-foreground">
                        <span className="truncate font-mono text-[11px]">
                          {item.kind ??
                            (item.external ? "@external" : item.node_type)}
                        </span>
                        {item.external && (
                          <Badge
                            variant="outline"
                            className="px-1 py-0 text-[10px]"
                          >
                            external
                          </Badge>
                        )}
                      </div>
                    </TableCell>
                    <TableCell>
                      <div className="flex items-center gap-3">
                        <div className="h-2 flex-1 overflow-hidden rounded-full bg-muted">
                          <div
                            className="h-full rounded-full bg-primary/80"
                            style={{ width: `${widthPct}%` }}
                          />
                        </div>
                        <span className="w-16 text-right font-mono text-xs font-semibold tabular-nums">
                          {item.transitive_dependents.toLocaleString()}
                        </span>
                      </div>
                    </TableCell>
                    <TableCell className="text-right font-mono text-xs text-muted-foreground tabular-nums">
                      {item.direct_dependents.toLocaleString()}
                    </TableCell>
                    <TableCell className="pr-6 text-right font-mono text-xs tabular-nums">
                      {effectiveGit ? (
                        <span
                          className={cn(
                            item.changes > 0
                              ? "font-medium text-foreground"
                              : "text-muted-foreground",
                          )}
                        >
                          {item.changes.toLocaleString()}
                        </span>
                      ) : (
                        <span className="text-muted-foreground">–</span>
                      )}
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        </div>
      )}

      <Pager
        page={page}
        pageSize={PAGE_SIZE}
        total={total}
        loading={loading}
        onPage={setPage}
      />
    </div>
  );
}
