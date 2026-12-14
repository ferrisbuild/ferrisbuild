import { describe, expect, it } from "vitest";
import { blobUrl } from "./bes";

describe("BES API helpers", () => {
  it("scopes action blob URLs to the owning build id", () => {
    expect(
      blobUrl("build-123", {
        name: "stderr",
        digest: "a".repeat(64),
        length: 42,
      }),
    ).toBe(`/api/builds/build-123/blobs/${"a".repeat(64)}/42`);

    expect(
      blobUrl("build/with/slash", {
        name: "stdout",
        digest: "b".repeat(64),
        length: 7,
      }),
    ).toBe(`/api/builds/build%2Fwith%2Fslash/blobs/${"b".repeat(64)}/7`);

    expect(blobUrl("", { name: "stderr", digest: "a".repeat(64), length: 1 })).toBeUndefined();
    expect(blobUrl("build-123", null)).toBeUndefined();
    expect(blobUrl("build-123", { name: "stderr", digest: "", length: 1 })).toBeUndefined();
    expect(blobUrl("build-123", { name: "stderr", digest: "a".repeat(64), length: 0 })).toBeUndefined();
  });
});
