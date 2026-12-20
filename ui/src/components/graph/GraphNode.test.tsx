import { renderToStaticMarkup } from "react-dom/server";
import { ReactFlowProvider } from "@xyflow/react";
import { describe, expect, it } from "vitest";
import type { NodeView } from "@/types/graph";
import {
  TargetGraphNode,
  overlayNodeTooltip,
  overlayStatusLabel,
} from "./GraphNode";
import type { TargetNodeData } from "./layout";

function renderCard(node: NodeView) {
  const data: TargetNodeData = {
    node,
    isFocus: false,
    canExpand: true,
    direction: "deps",
    onSelect: () => {},
  };
  return renderToStaticMarkup(
    <ReactFlowProvider>
      <TargetGraphNode
        id="n1"
        type="targetNode"
        data={data}
        selected={false}
        dragging={false}
        zIndex={0}
        selectable={true}
        deletable={false}
        draggable={false}
        isConnectable={false}
        positionAbsoluteX={0}
        positionAbsoluteY={0}
      />
    </ReactFlowProvider>,
  );
}

describe("TargetGraphNode build overlay", () => {
  it("keeps static /graph cards free of live status badges", () => {
    const html = renderCard({
      label: "//app:server",
      node_type: "rule",
      kind: "rust_binary",
      external: false,
      dep_count: 5,
      dependent_count: 2,
      transitive_dependents: 0,
      changes: 0,
    });
    expect(html).toContain(":server");
    expect(html).toContain("rust_binary");
    expect(html).not.toContain("Done");
    expect(html).not.toContain("Failed");
    expect(html).not.toContain("Pending");
    expect(html).not.toContain("Unmapped");
  });

  it("renders status badges and execution metadata when build_overlay is present", () => {
    const html = renderCard({
      label: "//app:server",
      node_type: "rule",
      kind: "rust_binary",
      external: false,
      dep_count: 0,
      dependent_count: 0,
      transitive_dependents: 0,
      changes: 0,
      build_overlay: {
        status: "failed",
        expectedFailure: true,
        mnemonic: "Rustc",
        cached: false,
        duration_ms: 1500,
        test_status: "FAILED",
        failed_attempts: [
          {
            configuration_id: "k8-fastbuild",
            aspect: "lint",
            run: 1,
            shard: 2,
            attempt: 3,
            status: "FAILED",
          },
        ],
        navigable: true,
      },
    });
    expect(html).toContain("failed · expected");
    expect(html).toContain("Rustc");
    expect(html).toContain("FAILED");
    expect(html).toContain("1s");
  });

  it("formats status labels and detailed tooltips with failed_attempts", () => {
    expect(overlayStatusLabel({ status: "done" })).toBe("Done");
    expect(overlayStatusLabel({ status: "failed" })).toBe("Failed");
    expect(
      overlayStatusLabel({ status: "failed", expectedFailure: true }),
    ).toBe("failed · expected");
    expect(overlayStatusLabel({ status: "cached" })).toBe("Cached");
    expect(overlayStatusLabel({ status: "pending" })).toBe("Pending");
    expect(overlayStatusLabel({ status: "unreported" })).toBe("Unreported");
    expect(overlayStatusLabel({ status: "non_target" })).toBe("Non-target");
    expect(overlayStatusLabel({ status: "outside_scope" })).toBe(
      "Outside scope",
    );
    expect(overlayStatusLabel({ status: "unmapped" })).toBe("Unmapped");

    const tip = overlayNodeTooltip("//pkg:test", {
      status: "failed",
      mnemonic: "TestRunner",
      cached: false,
      duration_ms: 2500,
      test_status: "TIMEOUT",
      failed_attempts: [
        {
          configuration_id: "cfg-1",
          aspect: "",
          run: 2,
          shard: 1,
          attempt: 3,
          status: "TIMEOUT",
        },
      ],
    });
    expect(tip).toContain("//pkg:test");
    expect(tip).toContain("Status: Failed");
    expect(tip).toContain("Mnemonic: TestRunner");
    expect(tip).toContain("Test: TIMEOUT");
    expect(tip).toContain("Cached: no");
    expect(tip).toContain("Duration: 2s");
    expect(tip).toContain("Failed (TIMEOUT): cfg=cfg-1, run=2, shard=1, attempt=3");
  });
});
