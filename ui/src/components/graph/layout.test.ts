import { describe, expect, it } from "vitest";
import type { NodeView } from "@/types/graph";
import {
  FOCUS_HEIGHT,
  FOCUS_PAGE_SIZE,
  MAX_LAYER_NODES,
  NARROW_VIEWPORT_PX,
  NODE_WIDTH,
  ROOTS_PAGE_SIZE,
  buildGraphLayout,
  isNavigableNode,
  splitNodeLabel,
} from "./layout";
import {
  activeHotspotQuery,
  collapseBreadcrumb,
  effectiveDeliverablesFilter,
  effectiveHotspotSort,
  graphTargetHref,
  nextSyncedHotspotQuery,
  parseGraphUrlState,
  proportionalBarPercent,
  pushBreadcrumb,
  targetHistoryHref,
  writeGraphUrlState,
} from "./urlState";

function makeNode(
  label: string,
  overrides: Partial<NodeView> = {},
): NodeView {
  return {
    label,
    node_type: "rule",
    kind: "rust_library",
    external: false,
    dep_count: 3,
    dependent_count: 2,
    transitive_dependents: 5,
    changes: 1,
    ...overrides,
  };
}

describe("buildGraphLayout", () => {
  it("centers focus at top and lays out direct dependencies in a centered desktop grid", () => {
    const focus = makeNode("//app:server", { kind: "rust_binary", dep_count: 4 });
    const items = [
      makeNode("//lib:a"),
      makeNode("//lib:b"),
      makeNode("//lib:c"),
      makeNode("//lib:d", { dep_count: 0, node_type: "source_file", kind: undefined }),
    ];

    const result = buildGraphLayout({
      focus,
      items,
      total: 4,
      offset: 0,
      pageSize: FOCUS_PAGE_SIZE,
      direction: "deps",
      viewportWidth: 1280,
      onSelectNode: () => {},
      onLoadNextPage: () => {},
    });

    expect(result.isNarrow).toBe(false);
    expect(result.columns).toBe(4);
    expect(result.nodes).toHaveLength(5);
    expect(result.edges).toHaveLength(4);

    const focusNode = result.nodes[0];
    expect(focusNode.position.y).toBe(0);
    expect(focusNode.type).toBe("targetNode");

    const rowY = result.nodes[1].position.y;
    expect(rowY).toBeGreaterThan(FOCUS_HEIGHT);
    const childXs = result.nodes.slice(1).map((n) => n.position.x);
    expect(childXs[0] + childXs[3] + NODE_WIDTH).toBe(0);

    expect(result.edges[0].source).toBe("focus://app:server");
    expect(result.edges[0].target).toBe("node://lib:a");
  });

  it("reverses edge direction when exploring incoming dependents (parents)", () => {
    const focus = makeNode("//core:lib", { dependent_count: 2 });
    const items = [makeNode("//svc:api"), makeNode("//svc:worker")];

    const result = buildGraphLayout({
      focus,
      items,
      total: 2,
      offset: 0,
      pageSize: FOCUS_PAGE_SIZE,
      direction: "parents",
      hoveredNodeId: "node://svc:api",
      viewportWidth: 1280,
      onSelectNode: () => {},
      onLoadNextPage: () => {},
    });

    expect(result.edges[0].source).toBe("node://svc:api");
    expect(result.edges[0].target).toBe("focus://core:lib");
    expect(result.edges[0].style?.stroke).toBe("var(--primary)");
    expect(result.edges[1].style?.stroke).toBe("var(--border)");
  });

  it("collapses to a single vertical column on narrow viewports (<= 720px)", () => {
    const focus = makeNode("//app:server");
    const items = [makeNode("//lib:a"), makeNode("//lib:b"), makeNode("//lib:c")];

    const result = buildGraphLayout({
      focus,
      items,
      total: 3,
      offset: 0,
      pageSize: FOCUS_PAGE_SIZE,
      direction: "deps",
      viewportWidth: NARROW_VIEWPORT_PX,
      onSelectNode: () => {},
      onLoadNextPage: () => {},
    });

    expect(result.isNarrow).toBe(true);
    expect(result.columns).toBe(1);
    const xs = new Set(result.nodes.slice(1).map((n) => n.position.x));
    expect(xs.size).toBe(1);
    expect(result.nodes[2].position.y).toBeGreaterThan(result.nodes[1].position.y);
    expect(result.nodes[3].position.y).toBeGreaterThan(result.nodes[2].position.y);
  });

  it("never exceeds 51 DOM nodes even for huge fan-out targets with pagination", () => {
    const focus = makeNode("//mega:bundle", { dep_count: 7034 });
    const items = Array.from({ length: 60 }, (_, i) =>
      makeNode(`//dep:t${i}`),
    );

    const focusedResult = buildGraphLayout({
      focus,
      items,
      total: 7034,
      offset: 0,
      pageSize: FOCUS_PAGE_SIZE,
      direction: "deps",
      viewportWidth: 1440,
      onSelectNode: () => {},
      onLoadNextPage: () => {},
    });

    expect(focusedResult.nodes.length).toBeLessThanOrEqual(MAX_LAYER_NODES);
    expect(focusedResult.nodes[focusedResult.nodes.length - 1]?.type).toBe(
      "loadMoreNode",
    );

    const rootsResult = buildGraphLayout({
      focus: null,
      items,
      total: 355,
      offset: 0,
      pageSize: ROOTS_PAGE_SIZE,
      direction: "deps",
      viewportWidth: 1440,
      onSelectNode: () => {},
      onLoadNextPage: () => {},
    });

    expect(rootsResult.nodes.length).toBeLessThanOrEqual(MAX_LAYER_NODES);
    expect(rootsResult.edges).toHaveLength(0);
    expect(rootsResult.nodes[rootsResult.nodes.length - 1]?.type).toBe(
      "loadMoreNode",
    );
  });

  it("renders a No dependencies card when a focused node has zero visible neighbors", () => {
    const focus = makeNode("//leaf:file", { dep_count: 0 });
    const result = buildGraphLayout({
      focus,
      items: [],
      total: 0,
      offset: 0,
      pageSize: FOCUS_PAGE_SIZE,
      direction: "deps",
      viewportWidth: 1200,
      onSelectNode: () => {},
      onLoadNextPage: () => {},
    });

    expect(result.nodes).toHaveLength(2);
    expect(result.nodes[1].type).toBe("emptyNode");
    if (result.nodes[1].type === "emptyNode") {
      expect(result.nodes[1].data.title).toBe("No dependencies");
    }
  });

  it("distinguishes navigable nodes from leaves and splits Bazel/module labels", () => {
    const ruleWithDeps = makeNode("//a:b", { dep_count: 2, dependent_count: 0 });
    const leaf = makeNode("//a:main.rs", { dep_count: 0, dependent_count: 4 });

    expect(isNavigableNode(ruleWithDeps, null, "deps")).toBe(true);
    expect(isNavigableNode(leaf, null, "deps")).toBe(false);
    expect(isNavigableNode(leaf, ruleWithDeps, "parents")).toBe(true);
    expect(isNavigableNode(ruleWithDeps, leaf, "parents")).toBe(false);
    expect(
      isNavigableNode(
        makeNode("//live:target", {
          dep_count: 0,
          dependent_count: 0,
          build_overlay: { status: "done", navigable: true },
        }),
        null,
        "deps",
      ),
    ).toBe(true);
    expect(
      isNavigableNode(
        makeNode("//live:unmapped", {
          dep_count: 2,
          build_overlay: { status: "unmapped", navigable: false },
        }),
        null,
        "deps",
      ),
    ).toBe(false);

    expect(splitNodeLabel("//pkg/sub:server")).toEqual({
      prefix: "//pkg/sub",
      name: ":server",
    });
    expect(splitNodeLabel("rules_rust@0.70.0")).toEqual({
      prefix: "rules_rust",
      name: "@0.70.0",
    });
    expect(splitNodeLabel("@crates//:serde")).toEqual({
      prefix: "@crates//",
      name: ":serde",
    });
  });
});

describe("URL state and breadcrumb collapsing", () => {
  it("parses and round-trips graph URL params while omitting defaults", () => {
    const parsed = parseGraphUrlState(
      new URLSearchParams(
        "workspace=demo&view=modules&focus=rules_rust@0.70.0&direction=parents&tests=true&external=false",
      ),
    );
    expect(parsed).toEqual({
      workspace: "demo",
      tenant: null,
      view: "modules",
      focus: "rules_rust@0.70.0",
      direction: "parents",
      deliverables: null,
      tests: true,
      external: false,
      of: "targets",
      sort: "dependents",
      q: "",
    });

    const reset = writeGraphUrlState(
      new URLSearchParams("workspace=demo&view=modules&focus=a&direction=parents&tests=true&external=false"),
      {
        view: "targets",
        focus: null,
        direction: "deps",
        tests: false,
        external: true,
      },
    );
    expect(reset.toString()).toBe("workspace=demo");
  });

  it("truncates breadcrumb loops and collapses long trails cleanly", () => {
    expect(pushBreadcrumb(["//a:1", "//b:2", "//c:3"], "//b:2")).toEqual([
      "//a:1",
      "//b:2",
    ]);
    expect(pushBreadcrumb(["//a:1"], "//b:2")).toEqual(["//a:1", "//b:2"]);

    const short = collapseBreadcrumb(["//a:1", "//b:2", "//c:3"], 5);
    expect(short.collapsed).toEqual([]);
    expect(short.leading.map((s) => s.label)).toEqual([
      "//a:1",
      "//b:2",
      "//c:3",
    ]);

    const long = collapseBreadcrumb(
      ["//1:a", "//2:b", "//3:c", "//4:d", "//5:e", "//6:f", "//7:g"],
      5,
    );
    expect(long.leading.map((s) => s.label)).toEqual(["//1:a"]);
    expect(long.collapsed.map((s) => s.label)).toEqual(["//2:b", "//3:c", "//4:d"]);
    expect(long.trailing.map((s) => s.label)).toEqual(["//5:e", "//6:f", "//7:g"]);
  });

  it("handles hotspots URL state, external defaults, sort fallback, bars, and cross-links", () => {
    const defaultHotspots = parseGraphUrlState(
      new URLSearchParams("workspace=demo&view=hotspots"),
    );
    expect(defaultHotspots.view).toBe("hotspots");
    expect(defaultHotspots.of).toBe("targets");
    expect(defaultHotspots.sort).toBe("dependents");
    expect(defaultHotspots.external).toBe(false);
    expect(defaultHotspots.q).toBe("");

    const customHotspots = parseGraphUrlState(
      new URLSearchParams(
        "workspace=demo&view=hotspots&of=files&sort=changes&q=auth&external=true",
      ),
    );
    expect(customHotspots.of).toBe("files");
    expect(customHotspots.sort).toBe("changes");
    expect(customHotspots.q).toBe("auth");
    expect(customHotspots.external).toBe(true);

    const switchedToTargets = writeGraphUrlState(
      new URLSearchParams("workspace=demo&view=hotspots&of=files&sort=changes&q=auth"),
      { view: "targets", focus: "//core:lib" },
    );
    expect(switchedToTargets.toString()).toBe(
      "workspace=demo&focus=%2F%2Fcore%3Alib",
    );

    expect(effectiveHotspotSort("changes", true)).toBe("changes");
    expect(effectiveHotspotSort("changes", false)).toBe("dependents");
    expect(effectiveHotspotSort("dependents", false)).toBe("dependents");

    expect(proportionalBarPercent(0, 100)).toBe(0);
    expect(proportionalBarPercent(1, 1000)).toBe(2);
    expect(proportionalBarPercent(50, 100)).toBe(50);
    expect(proportionalBarPercent(200, 100)).toBe(100);

    expect(targetHistoryHref("//pkg:server")).toBe("/targets/%2F%2Fpkg%3Aserver");
    expect(graphTargetHref("//pkg:server")).toBe(
      "/graph?focus=%2F%2Fpkg%3Aserver",
    );
    expect(graphTargetHref("//pkg:server", "demo", "acme")).toBe(
      "/graph?workspace=demo&tenant=acme&focus=%2F%2Fpkg%3Aserver",
    );

    expect(nextSyncedHotspotQuery("", "core", "")).toBeNull();
    expect(activeHotspotQuery("", "core", "")).toBe("");
    expect(nextSyncedHotspotQuery("core", "core", "")).toBe("core");
    expect(activeHotspotQuery("core", "core", "")).toBe("core");
    expect(nextSyncedHotspotQuery("back", "core", "back")).toBeNull();
    expect(activeHotspotQuery("back", "core", "back")).toBe("back");
  });

  it("defaults Deliverables filter on when deliverables exist and syncs URL overrides", () => {
    expect(effectiveDeliverablesFilter(null, 0)).toBe(false);
    expect(effectiveDeliverablesFilter(true, 0)).toBe(false);
    expect(effectiveDeliverablesFilter(null, 110)).toBe(true);
    expect(effectiveDeliverablesFilter(true, 110)).toBe(true);
    expect(effectiveDeliverablesFilter(false, 110)).toBe(false);

    const parsedDefault = parseGraphUrlState(new URLSearchParams("workspace=demo"));
    expect(parsedDefault.deliverables).toBeNull();

    const disabled = writeGraphUrlState(new URLSearchParams("workspace=demo"), {
      deliverables: false,
    });
    expect(disabled.toString()).toBe("workspace=demo&deliverables=false");
    expect(parseGraphUrlState(disabled).deliverables).toBe(false);

    const reenabledDefault = writeGraphUrlState(disabled, { deliverables: null });
    expect(reenabledDefault.toString()).toBe("workspace=demo");

    const switchedToModules = writeGraphUrlState(disabled, { view: "modules" });
    expect(switchedToModules.toString()).toBe("workspace=demo&view=modules");
  });
});
