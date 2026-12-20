import { describe, expect, it } from "vitest";
import { matchesBuildStatusFilter, nextAnonymousPollDelay } from "./useLive";

describe("live build filtering", () => {
  it("keeps expected-failure probes out of real failures in live updates", () => {
    const probe = {
      status: "failure",
      metadata: { FERRIS_PROBE: "expect_failures" },
    } as const;
    const failure = { status: "failure", metadata: {} } as const;
    const runningProbe = {
      status: "in_progress",
      metadata: { FERRIS_PROBE: "expect_failures" },
    } as const;

    expect(matchesBuildStatusFilter(probe, "probe")).toBe(true);
    expect(matchesBuildStatusFilter(probe, "failure")).toBe(false);
    expect(matchesBuildStatusFilter(probe)).toBe(true);
    expect(matchesBuildStatusFilter(failure, "failure")).toBe(true);
    expect(matchesBuildStatusFilter(failure, "probe")).toBe(false);
    expect(matchesBuildStatusFilter(runningProbe, "in_progress")).toBe(true);
    expect(matchesBuildStatusFilter(runningProbe, "probe")).toBe(false);
  });
});

describe("anonymous polling cadence", () => {
  it("backs off from one to two to five seconds and stays bounded", () => {
    expect(nextAnonymousPollDelay(1000)).toBe(2000);
    expect(nextAnonymousPollDelay(2000)).toBe(5000);
    expect(nextAnonymousPollDelay(5000)).toBe(5000);
  });
});
