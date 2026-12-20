import { memo } from "react";
import { Handle, Position, type NodeProps } from "@xyflow/react";
import {
  ArrowDownRightIcon,
  ArrowUpLeftIcon,
  ChevronRightIcon,
  FileCodeIcon,
  PackageIcon,
  PlusCircleIcon,
  RocketIcon,
} from "lucide-react";
import { cn } from "cn";
import { formatDuration } from "@/lib/format";
import type { BuildNodeOverlay, BuildNodeStatus } from "@/types/graph";
import { Badge } from "@/shadcn/ui/badge";
import {
  splitNodeLabel,
  type EmptyLayerNodeData,
  type LoadMoreNodeData,
  type TargetNodeData,
} from "./layout";

const OVERLAY_STATUS_STYLE: Record<
  BuildNodeStatus,
  { label: string; badgeClass: string; borderClass?: string }
> = {
  done: {
    label: "Done",
    badgeClass: "border-success/30 bg-success/10 text-success",
  },
  failed: {
    label: "Failed",
    badgeClass: "border-destructive/30 bg-destructive/10 text-destructive",
    borderClass: "border-destructive/50",
  },
  cached: {
    label: "Cached",
    badgeClass: "border-chart-2/30 bg-chart-2/10 text-chart-2",
  },
  pending: {
    label: "Pending",
    badgeClass: "border-primary/30 bg-primary/10 text-primary",
  },
  unreported: {
    label: "Unreported",
    badgeClass: "border-border bg-muted text-muted-foreground",
  },
  non_target: {
    label: "Non-target",
    badgeClass: "border-border bg-muted/60 text-muted-foreground",
  },
  outside_scope: {
    label: "Outside scope",
    badgeClass: "border-border bg-muted/60 text-muted-foreground",
  },
  unmapped: {
    label: "Unmapped",
    badgeClass: "border-warning/40 bg-warning/15 text-foreground",
    borderClass: "border-warning/50",
  },
};

/** Returns the visible badge label for a build graph node status. */
export function overlayStatusLabel(overlay: BuildNodeOverlay): string {
  if (overlay.status === "failed" && overlay.expectedFailure) {
    return "failed · expected";
  }
  return OVERLAY_STATUS_STYLE[overlay.status].label;
}

/** Builds a concise tooltip detailing execution metadata and failed attempts. */
export function overlayNodeTooltip(
  label: string,
  overlay: BuildNodeOverlay,
): string {
  const lines = [label, `Status: ${overlayStatusLabel(overlay)}`];
  if (overlay.mnemonic) lines.push(`Mnemonic: ${overlay.mnemonic}`);
  if (overlay.test_status) lines.push(`Test: ${overlay.test_status}`);
  if (overlay.cached !== undefined && overlay.cached !== null) {
    lines.push(`Cached: ${overlay.cached ? "yes" : "no"}`);
  }
  if (overlay.duration_ms && overlay.duration_ms > 0) {
    lines.push(`Duration: ${formatDuration(overlay.duration_ms)}`);
  }
  if (overlay.failed_attempts && overlay.failed_attempts.length > 0) {
    for (const attempt of overlay.failed_attempts) {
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
        .join(", ");
      lines.push(`Failed (${attempt.status}): ${coords}`);
    }
  }
  return lines.join("\n");
}

function nodeTypeTag(data: TargetNodeData): string {
  const { node } = data;
  if (node.node_type === "module") {
    return node.kind ? `v${node.kind}` : "root module";
  }
  if (node.kind) return node.kind;
  if (node.external) return "@external";
  if (node.node_type === "source_file") return "source_file";
  if (node.node_type === "generated_file") return "generated_file";
  return node.node_type;
}

/** Custom React Flow card for Bazel targets and Bzlmod modules. */
export const TargetGraphNode = memo(function TargetGraphNode({
  data,
}: NodeProps & { data: TargetNodeData }) {
  const { node, isFocus, canExpand, direction, onSelect } = data;
  const { prefix, name } = splitNodeLabel(node.label);
  const tag = nodeTypeTag(data);
  const isLeaf = !isFocus && !canExpand;
  const overlay = node.build_overlay;
  const overlayStyle = overlay ? OVERLAY_STATUS_STYLE[overlay.status] : null;
  const tooltip = overlay
    ? overlayNodeTooltip(node.label, overlay)
    : node.label;

  return (
    <div
      role="button"
      tabIndex={0}
      title={tooltip}
      onClick={() => onSelect(node.label)}
      onKeyDown={(event) => {
        if (event.key === "Enter" || event.key === " ") {
          event.preventDefault();
          onSelect(node.label);
        }
      }}
      className={cn(
        "group relative flex h-full w-full flex-col justify-between rounded-xl border px-3.5 py-2.5 text-left transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring",
        isFocus
          ? "border-primary bg-card ring-2 ring-primary/25 shadow-sm"
          : canExpand
            ? "cursor-pointer border-border bg-card shadow-[0_3px_0_0_var(--border)] hover:border-foreground/40 hover:bg-accent/40"
            : "cursor-pointer border-dashed border-border/80 bg-muted/35 hover:border-foreground/30",
        !isFocus && overlayStyle?.borderClass,
      )}
    >
      <Handle
        type="target"
        id="top"
        position={Position.Top}
        className="opacity-0!"
        isConnectable={false}
      />
      <Handle
        type="source"
        id="top"
        position={Position.Top}
        className="opacity-0!"
        isConnectable={false}
      />

      <div className="flex items-start justify-between gap-2">
        <div className="min-w-0 flex-1">
          {prefix && (
            <div className="truncate font-mono text-[11px] leading-tight text-muted-foreground">
              {prefix}
            </div>
          )}
          <div
            className={cn(
              "flex items-center gap-1 font-mono text-xs font-semibold leading-snug",
              isFocus ? "text-primary" : "text-card-foreground",
            )}
          >
            {node.deliverable && (
              <RocketIcon
                className="size-3 shrink-0 text-primary"
                aria-label="Deliverable"
              />
            )}
            <span className="truncate">{name}</span>
          </div>
        </div>
        <div className="flex shrink-0 items-center gap-1">
          {overlay && overlayStyle && (
            <Badge
              variant="outline"
              className={cn("px-1.5 py-0 text-[10px]", overlayStyle.badgeClass)}
            >
              {overlayStatusLabel(overlay)}
            </Badge>
          )}
          {isFocus ? (
            <Badge className="shrink-0 bg-primary px-1.5 py-0 text-[10px] text-primary-foreground">
              Focus
            </Badge>
          ) : canExpand ? (
            <ChevronRightIcon className="mt-0.5 size-4 shrink-0 text-muted-foreground transition-transform group-hover:translate-x-0.5 group-hover:text-foreground" />
          ) : node.node_type === "source_file" ? (
            <FileCodeIcon className="mt-0.5 size-3.5 shrink-0 text-muted-foreground/70" />
          ) : node.external ? (
            <PackageIcon className="mt-0.5 size-3.5 shrink-0 text-muted-foreground/70" />
          ) : null}
        </div>
      </div>

      <div className="mt-1.5 flex items-center justify-between gap-2 text-[11px]">
        <span
          className={cn(
            "truncate font-mono",
            isLeaf ? "text-muted-foreground/80" : "text-muted-foreground",
          )}
        >
          {tag}
        </span>
        {overlay ? (
          <div className="flex shrink-0 items-center gap-1.5 font-mono text-[11px] text-muted-foreground tabular-nums">
            {overlay.mnemonic && (
              <span className="max-w-24 truncate">{overlay.mnemonic}</span>
            )}
            {overlay.test_status && (
              <span className="max-w-20 truncate">{overlay.test_status}</span>
            )}
            {overlay.duration_ms !== undefined && overlay.duration_ms > 0 && (
              <span>{formatDuration(overlay.duration_ms)}</span>
            )}
          </div>
        ) : (
          <div className="flex shrink-0 items-center gap-2 font-mono text-[11px] text-muted-foreground tabular-nums">
            <span
              className={cn(
                "inline-flex items-center gap-0.5",
                direction === "deps" && node.dep_count > 0 && "text-foreground",
              )}
              title="Direct dependencies"
            >
              <ArrowDownRightIcon className="size-3" />
              {node.dep_count.toLocaleString()}
            </span>
            <span
              className={cn(
                "inline-flex items-center gap-0.5",
                direction === "parents" &&
                  node.dependent_count > 0 &&
                  "text-foreground",
              )}
              title="Direct dependents"
            >
              <ArrowUpLeftIcon className="size-3" />
              {node.dependent_count.toLocaleString()}
            </span>
          </div>
        )}
      </div>

      <Handle
        type="source"
        id="bottom"
        position={Position.Bottom}
        className="opacity-0!"
        isConnectable={false}
      />
      <Handle
        type="target"
        id="bottom"
        position={Position.Bottom}
        className="opacity-0!"
        isConnectable={false}
      />
    </div>
  );
});

/** In-canvas pagination card advancing to the next slice of neighbors or roots. */
export const LoadMoreGraphNode = memo(function LoadMoreGraphNode({
  data,
}: NodeProps & { data: LoadMoreNodeData }) {
  const { remaining, nextPageCount, total, onLoadNextPage } = data;
  return (
    <button
      type="button"
      onClick={onLoadNextPage}
      className="flex h-full w-full cursor-pointer flex-col items-center justify-center gap-1 rounded-xl border border-dashed border-border bg-card/80 px-4 py-2 text-center transition-colors hover:border-primary/60 hover:bg-accent/50 focus-visible:ring-2 focus-visible:ring-ring"
    >
      <Handle
        type="target"
        id="top"
        position={Position.Top}
        className="opacity-0!"
        isConnectable={false}
      />
      <Handle
        type="source"
        id="top"
        position={Position.Top}
        className="opacity-0!"
        isConnectable={false}
      />
      <span className="inline-flex items-center gap-1.5 text-xs font-medium text-foreground">
        <PlusCircleIcon className="size-3.5 text-primary" />
        Show {nextPageCount.toLocaleString()} more
      </span>
      <span className="text-[11px] text-muted-foreground tabular-nums">
        {remaining.toLocaleString()} remaining of {total.toLocaleString()}
      </span>
    </button>
  );
});

/** Empty-state card placed beneath a focused node with zero visible neighbors. */
export const EmptyLayerGraphNode = memo(function EmptyLayerGraphNode({
  data,
}: NodeProps & { data: EmptyLayerNodeData }) {
  return (
    <div className="flex h-full w-full flex-col items-center justify-center rounded-xl border border-dashed border-border bg-muted/30 px-4 py-2 text-center">
      <Handle
        type="target"
        id="top"
        position={Position.Top}
        className="opacity-0!"
        isConnectable={false}
      />
      <Handle
        type="source"
        id="top"
        position={Position.Top}
        className="opacity-0!"
        isConnectable={false}
      />
      <p className="text-xs font-medium text-foreground">{data.title}</p>
      <p className="mt-0.5 line-clamp-2 text-[11px] text-muted-foreground">
        {data.subtitle}
      </p>
    </div>
  );
});
