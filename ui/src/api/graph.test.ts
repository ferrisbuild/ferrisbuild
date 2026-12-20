import { describe, expect, it } from "vitest";
import {
  GraphLoadingError,
  GraphSnapshotError,
  GraphTraversalLimitError,
  buildBuildGraphParams,
  buildHotspotsParams,
  buildNeighborsParams,
  buildRootsParams,
  encodeTenantParam,
  graphBasePath,
  isGraphLoadingError,
  isGraphSnapshotError,
  isGraphTraversalLimitError,
  parseGraphErrorResponse,
  parseGraphLoadingResponse,
  parseGraphTraversalLimitResponse,
  publishCommand,
  resolveSelectedWorkspace,
  shortCommit,
} from "./graph";
import type { GraphMeta, WorkspaceStatus } from "../types/graph";

function sampleMeta(workspace: string, tenant: string): GraphMeta {
  return {
    tenant,
    workspace,
    sha256: "abc123",
    compressed_bytes: 1024,
    published_at: "2026-12-09T00:00:00Z",
    summary: {
      meta: {
        workspace,
        commit: "0123456789abcdef",
        branch: "main",
        generated_at: "2026-12-09T00:00:00Z",
        git_available: true,
        bazel_query_ms: 100,
        git_log_ms: 50,
        mod_graph_ms: 25,
      },
      total_nodes: 10,
      rule_count: 6,
      source_file_count: 3,
      generated_file_count: 0,
      external_count: 1,
      edge_count: 12,
      root_count: 2,
      test_root_count: 1,
      module_count: 3,
      module_edge_count: 2,
      memory_bytes: 4096,
    },
  };
}

describe("graph API helpers", () => {
  it("encodes shared and named tenants without colliding on literal 'shared'", () => {
    expect(encodeTenantParam(undefined)).toBeUndefined();
    expect(encodeTenantParam(null)).toBeUndefined();
    expect(encodeTenantParam("")).toBe("_shared");
    expect(encodeTenantParam("   ")).toBe("_shared");
    expect(encodeTenantParam("shared")).toBe("shared");
    expect(encodeTenantParam("acme")).toBe("acme");
  });

  it("builds encoded workspace paths and query parameter objects", () => {
    expect(graphBasePath("demo.app")).toBe("/graphs/demo.app");
    expect(graphBasePath("a/b")).toBe("/graphs/a%2Fb");

    expect(
      buildRootsParams({
        tenant: "",
        graph: "modules",
        deliverables: true,
        tests: true,
        q: "  core  ",
        offset: 50,
        limit: 100,
      }),
    ).toEqual({
      tenant: "_shared",
      graph: "modules",
      deliverables: true,
      tests: true,
      q: "core",
      offset: 50,
      limit: 100,
    });

    expect(buildRootsParams({ q: "   " })).toEqual({});

    expect(
      buildNeighborsParams({
        label: "//pkg:app",
        tenant: "team-a",
        graph: "targets",
        external: false,
        offset: 0,
        limit: 50,
      }),
    ).toEqual({
      label: "//pkg:app",
      tenant: "team-a",
      graph: "targets",
      external: false,
      offset: 0,
      limit: 50,
    });

    expect(
      buildHotspotsParams({
        tenant: "team-a",
        of: "files",
        sort: "changes",
        external: false,
        q: "main.rs",
        offset: 0,
        limit: 50,
      }),
    ).toEqual({
      tenant: "team-a",
      of: "files",
      sort: "changes",
      external: false,
      q: "main.rs",
      offset: 0,
      limit: 50,
    });
  });

  it("formats copyable ferris-cli publish commands and short commits", () => {
    expect(publishCommand()).toBe("ferris-cli graph publish");
    expect(publishCommand("my-repo", "")).toBe(
      "ferris-cli graph publish --workspace my-repo",
    );
    expect(publishCommand("my-repo", "_shared")).toBe(
      "ferris-cli graph publish --workspace my-repo",
    );
    expect(publishCommand("my-repo", "acme")).toBe(
      "ferris-cli graph publish --workspace my-repo --tenant acme",
    );

    expect(shortCommit("0123456789abcdef")).toBe("01234567");
    expect(shortCommit("   ")).toBeNull();
    expect(shortCommit(undefined)).toBeNull();
  });

  it("parses HTTP 503 loading payloads into GraphLoadingError", () => {
    const meta = sampleMeta("sample-app", "acme");
    const err = parseGraphLoadingResponse(
      503,
      {
        state: "loading",
        tenant: "acme",
        workspace: "sample-app",
        meta,
      },
      "2",
    );
    expect(err).toBeInstanceOf(GraphLoadingError);
    expect(isGraphLoadingError(err)).toBe(true);
    expect(err?.retryAfterSeconds).toBe(2);
    expect(err?.payload.workspace).toBe("sample-app");

    expect(parseGraphLoadingResponse(500, { state: "loading" })).toBeNull();
    expect(parseGraphLoadingResponse(503, { state: "error" })).toBeNull();
  });

  it("builds bounded build-graph query params clamping limit to 1..50", () => {
    expect(
      buildBuildGraphParams({
        focus: "  //app:server  ",
        direction: "parents",
        status: "failed",
        offset: 50,
        limit: 200,
      }),
    ).toEqual({
      focus: "//app:server",
      direction: "parents",
      status: "failed",
      offset: 50,
      limit: 50,
    });
    expect(buildBuildGraphParams({ focus: "   ", limit: 0 })).toEqual({
      limit: 1,
    });
    expect(buildBuildGraphParams({})).toEqual({});
  });

  it("parses HTTP 503 error and HTTP 422 traversal-limit graph responses", () => {
    const snapErr = parseGraphErrorResponse(503, {
      state: "error",
      tenant: "acme",
      workspace: "sample-app",
      meta: null,
      error: "snapshot failed to load",
      next_seq: 12,
      summary_seq: 10,
      build_status: "in_progress",
    });
    expect(snapErr).toBeInstanceOf(GraphSnapshotError);
    expect(isGraphSnapshotError(snapErr)).toBe(true);
    expect(snapErr?.message).toBe("snapshot failed to load");
    expect(snapErr?.payload.next_seq).toBe(12);
    expect(parseGraphErrorResponse(503, { state: "loading" })).toBeNull();
    expect(parseGraphErrorResponse(500, { state: "error" })).toBeNull();

    const limitErr = parseGraphTraversalLimitResponse(422, {
      error: "dependency closure exceeded node budget",
    });
    expect(limitErr).toBeInstanceOf(GraphTraversalLimitError);
    expect(isGraphTraversalLimitError(limitErr)).toBe(true);
    expect(limitErr?.message).toBe("dependency closure exceeded node budget");
    expect(
      parseGraphTraversalLimitResponse(422, "traversal_limit: node budget exceeded")
        ?.message,
    ).toBe("traversal_limit: node budget exceeded");
    expect(parseGraphTraversalLimitResponse(400, { error: "bad" })).toBeNull();
  });

  it("resolves selected workspace across shared and tenant namespaces", () => {
    const workspaces: WorkspaceStatus[] = [
      {
        tenant: "",
        workspace: "app",
        state: "ready",
        meta: sampleMeta("app", ""),
        error: null,
      },
      {
        tenant: "acme",
        workspace: "app",
        state: "ready",
        meta: sampleMeta("app", "acme"),
        error: null,
      },
      {
        tenant: "acme",
        workspace: "tools",
        state: "loading",
        meta: sampleMeta("tools", "acme"),
        error: null,
      },
    ];

    expect(resolveSelectedWorkspace(workspaces)).toEqual(workspaces[0]);
    expect(resolveSelectedWorkspace(workspaces, "app", "acme")).toEqual(
      workspaces[1],
    );
    expect(resolveSelectedWorkspace(workspaces, "app", "_shared")).toEqual(
      workspaces[0],
    );
    expect(resolveSelectedWorkspace(workspaces, "app", "beta")).toBeNull();
    expect(
      resolveSelectedWorkspace([workspaces[1]], "app", "_shared"),
    ).toBeNull();
    expect(resolveSelectedWorkspace(workspaces, "missing")).toBeNull();
    expect(resolveSelectedWorkspace([])).toBeNull();
  });
});
