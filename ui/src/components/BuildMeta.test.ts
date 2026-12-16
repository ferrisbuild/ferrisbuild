import { describe, expect, it } from "vitest";
import { commitUrl, mergeRequestUrl } from "./BuildMeta";

describe("BuildMeta URL helpers", () => {
  it("builds GitHub pull request URLs for github.com repositories", () => {
    expect(
      mergeRequestUrl({
        REPO_URL: "https://github.com/org/repo",
        PR_NUMBER: "28",
      }),
    ).toBe("https://github.com/org/repo/pull/28");
  });

  it("builds GitHub commit URLs for github.com repositories", () => {
    expect(
      commitUrl({
        REPO_URL: "https://github.com/org/repo",
        COMMIT_SHA: "73196585abcdef",
      }),
    ).toBe("https://github.com/org/repo/commit/73196585abcdef");
  });

  it("normalizes trailing slashes and host casing for GitHub REPO_URL", () => {
    const meta = {
      REPO_URL: "https://GitHub.com/org/repo/",
      PR_NUMBER: "42",
      COMMIT_SHA: "deadbeef",
    };
    expect(mergeRequestUrl(meta)).toBe("https://GitHub.com/org/repo/pull/42");
    expect(commitUrl(meta)).toBe(
      "https://GitHub.com/org/repo/commit/deadbeef",
    );
  });

  it("preserves GitLab merge request and commit URLs for non-GitHub hosts", () => {
    const meta = {
      REPO_URL: "https://gitlab.example.com/group/project/",
      PR_NUMBER: "5740",
      COMMIT_SHA: "a0c9830e0364",
    };
    expect(mergeRequestUrl(meta)).toBe(
      "https://gitlab.example.com/group/project/-/merge_requests/5740",
    );
    expect(commitUrl(meta)).toBe(
      "https://gitlab.example.com/group/project/-/commit/a0c9830e0364",
    );
  });

  it("prefers explicit PR_URL and returns undefined when fields are missing", () => {
    expect(
      mergeRequestUrl({
        REPO_URL: "https://github.com/org/repo",
        PR_NUMBER: "28",
        PR_URL: "https://github.com/org/repo/pull/99",
      }),
    ).toBe("https://github.com/org/repo/pull/99");
    expect(
      mergeRequestUrl({ REPO_URL: "https://github.com/org/repo" }),
    ).toBeUndefined();
    expect(
      commitUrl({ REPO_URL: "https://github.com/org/repo" }),
    ).toBeUndefined();
  });
});
