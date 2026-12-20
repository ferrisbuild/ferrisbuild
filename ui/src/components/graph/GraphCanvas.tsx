import { useEffect, useMemo, useRef, useState } from "react";
import {
  Background,
  BackgroundVariant,
  Controls,
  MiniMap,
  Panel,
  ReactFlow,
  ReactFlowProvider,
  useReactFlow,
  type NodeTypes,
} from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import { ChevronLeftIcon, ChevronRightIcon, RefreshCwIcon } from "lucide-react";
import type { GraphKind, NodeView } from "@/types/graph";
import { Button } from "@/shadcn/ui/button";
import {
  EmptyLayerGraphNode,
  LoadMoreGraphNode,
  TargetGraphNode,
} from "./GraphNode";
import {
  NARROW_VIEWPORT_PX,
  buildGraphLayout,
  type GraphFlowNode,
} from "./layout";
import type { GraphDirection } from "./urlState";

const NODE_TYPES: NodeTypes = {
  targetNode: TargetGraphNode,
  loadMoreNode: LoadMoreGraphNode,
  emptyNode: EmptyLayerGraphNode,
};

function prefersReducedMotion(): boolean {
  if (typeof window === "undefined" || !window.matchMedia) return false;
  return window.matchMedia("(prefers-reduced-motion: reduce)").matches;
}

function FitViewOnLayerChange({ layerKey }: { layerKey: string }) {
  const { fitView } = useReactFlow();

  useEffect(() => {
    const duration = prefersReducedMotion() ? 0 : 180;
    const frame = requestAnimationFrame(() => {
      void fitView({ padding: 0.16, maxZoom: 1.05, duration });
    });
    return () => cancelAnimationFrame(frame);
  }, [fitView, layerKey]);

  return null;
}

/** Props for the interactive 1-layer React Flow graph canvas. */
export interface GraphCanvasProps {
  view: GraphKind;
  focus: NodeView | null;
  items: NodeView[];
  total: number;
  offset: number;
  pageSize: number;
  direction: GraphDirection;
  externalHidden: boolean;
  loading: boolean;
  onSelectNode: (label: string) => void;
  onPrevPage: () => void;
  onNextPage: () => void;
}

function minimapNodeColor(node: GraphFlowNode): string {
  if (node.type === "targetNode") {
    const status = node.data.node.build_overlay?.status;
    if (status === "failed") return "var(--destructive)";
    if (status === "done") return "var(--success)";
    if (status === "cached") return "var(--chart-2)";
    if (status === "pending") return "var(--primary)";
    if (status === "unmapped") return "var(--warning)";
    if (node.data.isFocus) return "var(--primary)";
  }
  if (node.type === "loadMoreNode") {
    return "var(--muted-foreground)";
  }
  return "var(--border)";
}

/** Interactive 1-layer graph canvas built on `@xyflow/react` with deterministic layout. */
export default function GraphCanvas({
  view,
  focus,
  items,
  total,
  offset,
  pageSize,
  direction,
  externalHidden,
  loading,
  onSelectNode,
  onPrevPage,
  onNextPage,
}: GraphCanvasProps) {
  const containerRef = useRef<HTMLDivElement>(null);
  const [viewportWidth, setViewportWidth] = useState(1200);
  const [hoveredNodeId, setHoveredNodeId] = useState<string | null>(null);

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const updateWidth = () => {
      const next = Math.round(el.getBoundingClientRect().width);
      if (next > 0) setViewportWidth(next);
    };
    updateWidth();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(updateWidth);
    observer.observe(el);
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    setHoveredNodeId(null);
  }, [view, focus?.label, direction, offset]);

  const baseLayout = useMemo(
    () =>
      buildGraphLayout({
        focus,
        items,
        total,
        offset,
        pageSize,
        direction,
        viewportWidth,
        externalHidden,
        onSelectNode,
        onLoadNextPage: onNextPage,
      }),
    [
      focus,
      items,
      total,
      offset,
      pageSize,
      direction,
      viewportWidth,
      externalHidden,
      onSelectNode,
      onNextPage,
    ],
  );

  const edges = useMemo(() => {
    if (!hoveredNodeId) return baseLayout.edges;
    return baseLayout.edges.map((edge) => {
      const highlighted =
        edge.source === hoveredNodeId || edge.target === hoveredNodeId;
      if (!highlighted) return edge;
      const stroke = "var(--primary)";
      return {
        ...edge,
        zIndex: 10,
        style: {
          ...edge.style,
          stroke,
          strokeWidth: 2,
        },
        markerEnd:
          typeof edge.markerEnd === "object" && edge.markerEnd !== null
            ? { ...edge.markerEnd, color: stroke }
            : edge.markerEnd,
      };
    });
  }, [baseLayout.edges, hoveredNodeId]);

  const layerKey = `${view}:${focus?.label ?? ""}:${direction}:${offset}:${baseLayout.isNarrow ? "n" : "w"}:${items.length}`;
  const rangeStart = total === 0 ? 0 : offset + 1;
  const rangeEnd = Math.min(total, offset + items.length);
  const hasPrev = offset > 0;
  const hasNext = offset + items.length < total;
  const showMiniMap = viewportWidth > NARROW_VIEWPORT_PX;

  return (
    <div
      ref={containerRef}
      className="ferris-graph-canvas relative h-[min(70vh,680px)] min-h-[420px] w-full bg-background/60"
    >
      <ReactFlowProvider>
        <ReactFlow
          nodes={baseLayout.nodes}
          edges={edges}
          nodeTypes={NODE_TYPES}
          minZoom={0.2}
          maxZoom={1.75}
          nodesDraggable={false}
          nodesConnectable={false}
          elementsSelectable={true}
          panOnScroll={true}
          zoomOnPinch={true}
          proOptions={{ hideAttribution: true }}
          onNodeMouseEnter={(_, node) => setHoveredNodeId(node.id)}
          onNodeMouseLeave={() => setHoveredNodeId(null)}
        >
          <Background
            variant={BackgroundVariant.Dots}
            gap={20}
            size={1}
            bgColor="var(--background)"
            color="var(--border)"
          />
          <Controls showInteractive={false} />
          {showMiniMap && (
            <MiniMap
              pannable
              zoomable
              nodeColor={(n) => minimapNodeColor(n as GraphFlowNode)}
              maskColor="color-mix(in oklch, var(--background) 78%, transparent)"
            />
          )}
          <FitViewOnLayerChange layerKey={layerKey} />

          {(total > 0 || loading) && (
            <Panel
              position="top-right"
              className="flex items-center gap-2 rounded-lg border bg-card/90 px-2.5 py-1.5 text-xs shadow-xs backdrop-blur"
            >
              {loading && (
                <RefreshCwIcon className="size-3.5 animate-spin text-muted-foreground" />
              )}
              {total > 0 && (
                <span className="text-muted-foreground tabular-nums">
                  {rangeStart.toLocaleString()}–{rangeEnd.toLocaleString()} of{" "}
                  {total.toLocaleString()}
                </span>
              )}
              {(hasPrev || hasNext) && (
                <div className="flex items-center gap-1">
                  <Button
                    type="button"
                    variant="outline"
                    size="icon"
                    className="size-6"
                    aria-label="Previous page"
                    disabled={!hasPrev || loading}
                    onClick={onPrevPage}
                  >
                    <ChevronLeftIcon className="size-3.5" />
                  </Button>
                  <Button
                    type="button"
                    variant="outline"
                    size="icon"
                    className="size-6"
                    aria-label="Next page"
                    disabled={!hasNext || loading}
                    onClick={onNextPage}
                  >
                    <ChevronRightIcon className="size-3.5" />
                  </Button>
                </div>
              )}
            </Panel>
          )}
        </ReactFlow>
      </ReactFlowProvider>
    </div>
  );
}
