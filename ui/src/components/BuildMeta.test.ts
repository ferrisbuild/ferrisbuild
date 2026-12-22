import { describe, expect, it } from "vitest";
import {
  commitUrl,
  githubRepoUrl,
  githubRunUrl,
  mergeRequestUrl,
} from "./BuildMeta";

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

  it("falls back to GITHUB_REPOSITORY and builds GitHub Actions run URLs", () => {
    const meta = {
      GITHUB_REPOSITORY: "acme/app",
      PR_NUMBER: "12",
      COMMIT_SHA: "0123456789abcd",
      GITHUB_RUN_ID: "12345",
      GITHUB_RUN_ATTEMPT: "2",
    };
    expect(githubRepoUrl(meta)).toBe("https://github.com/acme/app");
    expect(mergeRequestUrl(meta)).toBe("https://github.com/acme/app/pull/12");
    expect(commitUrl(meta)).toBe(
      "https://github.com/acme/app/commit/0123456789abcd",
    );
    expect(commitUrl(meta, "fedcba987654")).toBe(
      "https://github.com/acme/app/commit/fedcba987654",
    );
    expect(githubRunUrl(meta)).toBe(
      "https://github.com/acme/app/actions/runs/12345/attempts/2",
    );
    expect(
      githubRunUrl({
        REPO_URL: "https://github.com/org/repo.git",
        GITHUB_RUN_ID: "9001",
      }),
    ).toBe("https://github.com/org/repo/actions/runs/9001");
    expect(
      githubRunUrl({
        GITHUB_REPOSITORY: "acme/app",
        GITHUB_RUN_ID: "not-a-number",
      }),
    ).toBeUndefined();
    expect(
      githubRunUrl({
        GITHUB_REPOSITORY: "acme/app",
        GITHUB_RUN_ID: "1001760000000001",
      }),
    ).toBeUndefined();
    expect(
      githubRunUrl({
        GITHUB_REPOSITORY: "acme/app",
        GITHUB_RUN_ID: "12345",
        FERRIS_CI_SOURCE: "native",
      }),
    ).toBeUndefined();
    expect(
      githubRepoUrl({ GITHUB_REPOSITORY: "invalid/slug/extra" }),
    ).toBeUndefined();
    expect(githubRepoUrl({ GITHUB_REPOSITORY: "../app" })).toBeUndefined();
    expect(githubRepoUrl({ GITHUB_REPOSITORY: "acme/.." })).toBeUndefined();
    expect(githubRepoUrl({ GITHUB_REPOSITORY: "./app" })).toBeUndefined();
    expect(githubRepoUrl({ GITHUB_REPOSITORY: "acme/." })).toBeUndefined();
    expect(commitUrl(meta, "abc123")).toBeUndefined();
    expect(commitUrl(meta, "not-a-sha")).toBeUndefined();
    expect(commitUrl(meta, "../evil")).toBeUndefined();
    expect(
      mergeRequestUrl({
        REPO_URL: "https://github.com/acme/app",
        PR_NUMBER: "12/files",
      }),
    ).toBeUndefined();
    expect(
      mergeRequestUrl({
        GITHUB_REPOSITORY: "acme/app",
        PR_NUMBER: "../1",
      }),
    ).toBeUndefined();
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
    expect(githubRunUrl({ ...meta, GITHUB_RUN_ID: "9001" })).toBeUndefined();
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
