import { MarkerType, type Edge, type Node } from "@xyflow/react";
import type { NodeView } from "@/types/graph";
import type { GraphDirection } from "./urlState";

/** Viewport width threshold at which the grid collapses to a vertical column. */
export const NARROW_VIEWPORT_PX = 720;

/** Page size for root entry-point queries (`<= 50` roots + `<= 1` pagination card = `<= 51` nodes). */
export const ROOTS_PAGE_SIZE = 50;

/** Page size for focused neighbor queries (`1` focus + `<= 49` neighbors + `<= 1` pagination card = `<= 51` nodes). */
export const FOCUS_PAGE_SIZE = 49;

/** Maximum React Flow nodes allowed in the DOM for any single rendered layer. */
export const MAX_LAYER_NODES = 51;

/** Standard card width in canvas pixels. */
export const NODE_WIDTH = 264;

/** Standard card height in canvas pixels. */
export const NODE_HEIGHT = 82;

/** Focused card width in canvas pixels. */
export const FOCUS_WIDTH = 312;

/** Focused card height in canvas pixels. */
export const FOCUS_HEIGHT = 96;

const COL_GAP = 24;
const ROW_GAP = 22;
const FOCUS_GAP = 72;
const NARROW_FOCUS_GAP = 48;
const MAX_DESKTOP_COLS = 5;

/** Data payload rendered by custom target/module node cards. */
export interface TargetNodeData extends Record<string, unknown> {
  node: NodeView;
  isFocus: boolean;
  canExpand: boolean;
  direction: GraphDirection;
  onSelect: (label: string) => void;
}

/** Data payload rendered by the in-canvas pagination card. */
export interface LoadMoreNodeData extends Record<string, unknown> {
  remaining: number;
  nextPageCount: number;
  total: number;
  offset: number;
  onLoadNextPage: () => void;
}

/** Data payload rendered by the empty-layer card below a focus node. */
export interface EmptyLayerNodeData extends Record<string, unknown> {
  title: string;
  subtitle: string;
}

/** Typed React Flow node union produced by [`buildGraphLayout`]. */
export type GraphFlowNode =
  | Node<TargetNodeData, "targetNode">
  | Node<LoadMoreNodeData, "loadMoreNode">
  | Node<EmptyLayerNodeData, "emptyNode">;

/** Typed React Flow edge produced by [`buildGraphLayout`]. */
export type GraphFlowEdge = Edge;

/** Input parameters for [`buildGraphLayout`]. */
export interface GraphLayoutInput {
  focus: NodeView | null;
  items: NodeView[];
  total: number;
  offset: number;
  pageSize: number;
  direction: GraphDirection;
  viewportWidth: number;
  externalHidden?: boolean;
  hoveredNodeId?: string | null;
  onSelectNode: (label: string) => void;
  onLoadNextPage: () => void;
}

/** Deterministic positioned nodes and edges for one open graph layer. */
export interface GraphLayoutResult {
  nodes: GraphFlowNode[];
  edges: GraphFlowEdge[];
  columns: number;
  isNarrow: boolean;
}

/** Determines whether a node has further hops in the active exploration direction. */
export function isNavigableNode(
  node: NodeView,
  focus: NodeView | null,
  direction: GraphDirection,
): boolean {
  if (node.build_overlay !== undefined) {
    return node.build_overlay.navigable ?? false;
  }
  if (!focus || direction === "deps") {
    return node.dep_count > 0;
  }
  return node.dependent_count > 0;
}

/** Splits a Bazel label into muted package prefix and bold target suffix. */
export function splitNodeLabel(label: string): {
  prefix: string | null;
  name: string;
} {
  const colonIdx = label.lastIndexOf(":");
  if (colonIdx > 0 && colonIdx < label.length - 1) {
    return {
      prefix: label.slice(0, colonIdx),
      name: label.slice(colonIdx),
    };
  }
  const atIdx = label.indexOf("@");
  if (atIdx > 0 && !label.startsWith("@")) {
    return {
      prefix: label.slice(0, atIdx),
      name: label.slice(atIdx),
    };
  }
  return { prefix: null, name: label };
}

function chooseColumnCount(cardCount: number, viewportWidth: number): number {
  if (cardCount <= 1 || viewportWidth <= NARROW_VIEWPORT_PX) {
    return 1;
  }
  const usableWidth = Math.max(NODE_WIDTH, viewportWidth - 96);
  const fitCols = Math.max(
    2,
    Math.min(
      MAX_DESKTOP_COLS,
      Math.floor((usableWidth + COL_GAP) / (NODE_WIDTH + COL_GAP)),
    ),
  );
  if (cardCount <= fitCols) {
    return cardCount;
  }
  const balanced = Math.ceil(Math.sqrt(cardCount));
  return Math.max(2, Math.min(fitCols, balanced));
}

function buildEdge(
  id: string,
  focusId: string,
  neighborId: string,
  direction: GraphDirection,
  highlighted: boolean,
  dashed = false,
): GraphFlowEdge {
  const source = direction === "deps" ? focusId : neighborId;
  const target = direction === "deps" ? neighborId : focusId;
  const sourceHandle = direction === "deps" ? "bottom" : "top";
  const targetHandle = direction === "deps" ? "top" : "bottom";
  const stroke = highlighted ? "var(--primary)" : "var(--border)";
  return {
    id,
    source,
    target,
    sourceHandle,
    targetHandle,
    type: "smoothstep",
    animated: false,
    markerEnd: {
      type: MarkerType.ArrowClosed,
      color: stroke,
      width: 14,
      height: 14,
    },
    style: {
      stroke,
      strokeWidth: highlighted ? 2 : 1.25,
      strokeDasharray: dashed ? "5 4" : undefined,
    },
    zIndex: highlighted ? 10 : 0,
  };
}

/**
 * Computes a deterministic 1-layer star + centered grid layout.
 *
 * - Focus node sits centered at the top (`y = 0`) with its direct neighbors
 *   arranged in a horizontally centered grid below.
 * - Root view (`focus === null`) renders entry points directly in a centered grid.
 * - Narrow viewports (`<= 720px`) collapse cleanly into a single vertical column.
 * - Total emitted nodes never exceed [`MAX_LAYER_NODES`] (`51`).
 */
export function buildGraphLayout(input: GraphLayoutInput): GraphLayoutResult {
  const {
    focus,
    items,
    total,
    offset,
    pageSize,
    direction,
    viewportWidth,
    externalHidden = false,
    hoveredNodeId = null,
    onSelectNode,
    onLoadNextPage,
  } = input;

  const isNarrow = viewportWidth <= NARROW_VIEWPORT_PX;
  const remaining = Math.max(0, total - (offset + items.length));
  const hasMore = remaining > 0;
  const maxItems = Math.max(
    0,
    MAX_LAYER_NODES - (focus ? 1 : 0) - (hasMore ? 1 : 0),
  );
  const visibleItems = items.slice(0, maxItems);

  const nodes: GraphFlowNode[] = [];
  const edges: GraphFlowEdge[] = [];

  const focusId = focus ? `focus:${focus.label}` : null;
  if (focus && focusId) {
    nodes.push({
      id: focusId,
      type: "targetNode",
      position: { x: -FOCUS_WIDTH / 2, y: 0 },
      width: FOCUS_WIDTH,
      height: FOCUS_HEIGHT,
      draggable: false,
      selectable: true,
      data: {
        node: focus,
        isFocus: true,
        canExpand: false,
        direction,
        onSelect: onSelectNode,
      },
    });
  }

  const gridStartY = focus
    ? FOCUS_HEIGHT + (isNarrow ? NARROW_FOCUS_GAP : FOCUS_GAP)
    : 0;

  if (focus && focusId && visibleItems.length === 0) {
    const emptyId = `empty:${focus.label}`;
    const title =
      direction === "deps" ? "No dependencies" : "No dependents";
    const subtitle =
      direction === "deps" && externalHidden && focus.dep_count > 0
        ? "All direct dependencies are @external targets (currently hidden)."
        : direction === "deps"
          ? "This node has no outgoing dependencies in this snapshot."
          : "No other targets depend on this node in this snapshot.";

    nodes.push({
      id: emptyId,
      type: "emptyNode",
      position: { x: -NODE_WIDTH / 2, y: gridStartY },
      width: NODE_WIDTH,
      height: NODE_HEIGHT,
      draggable: false,
      selectable: false,
      data: { title, subtitle },
    });
    edges.push(buildEdge(`edge:${focusId}:${emptyId}`, focusId, emptyId, direction, false, true));
    return { nodes, edges, columns: 1, isNarrow };
  }

  const totalCards = visibleItems.length + (hasMore ? 1 : 0);
  const columns = chooseColumnCount(totalCards, viewportWidth);
  const rowCount = Math.ceil(totalCards / columns);

  for (let idx = 0; idx < totalCards; idx += 1) {
    const row = Math.floor(idx / columns);
    const col = idx % columns;
    const isLastRow = row === rowCount - 1;
    const colsInRow = isLastRow ? totalCards - row * columns : columns;
    const rowWidth = colsInRow * NODE_WIDTH + (colsInRow - 1) * COL_GAP;
    const startX = -rowWidth / 2;
    const x = Math.round(startX + col * (NODE_WIDTH + COL_GAP));
    const y = Math.round(gridStartY + row * (NODE_HEIGHT + ROW_GAP));

    if (idx < visibleItems.length) {
      const item = visibleItems[idx];
      const nodeId = `node:${item.label}`;
      nodes.push({
        id: nodeId,
        type: "targetNode",
        position: { x, y },
        width: NODE_WIDTH,
        height: NODE_HEIGHT,
        draggable: false,
        selectable: true,
        data: {
          node: item,
          isFocus: false,
          canExpand: isNavigableNode(item, focus, direction),
          direction,
          onSelect: onSelectNode,
        },
      });
      if (focusId) {
        const highlighted = hoveredNodeId === nodeId;
        edges.push(
          buildEdge(
            `edge:${focusId}:${nodeId}`,
            focusId,
            nodeId,
            direction,
            highlighted,
          ),
        );
      }
    } else {
      const moreId = `more:${offset + visibleItems.length}`;
      const nextPageCount = Math.min(pageSize, remaining);
      nodes.push({
        id: moreId,
        type: "loadMoreNode",
        position: { x, y },
        width: NODE_WIDTH,
        height: NODE_HEIGHT,
        draggable: false,
        selectable: true,
        data: {
          remaining,
          nextPageCount,
          total,
          offset,
          onLoadNextPage,
        },
      });
      if (focusId) {
        const highlighted = hoveredNodeId === moreId;
        edges.push(
          buildEdge(
            `edge:${focusId}:${moreId}`,
            focusId,
            moreId,
            direction,
            highlighted,
            true,
          ),
        );
      }
    }
  }

  return { nodes, edges, columns, isNarrow };
}
