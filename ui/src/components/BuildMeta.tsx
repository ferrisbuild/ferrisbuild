import type { BuildSummary } from "../types";

export function invocationTitle(build: BuildSummary) {
  const pattern = build.pattern?.length ? ` ${build.pattern.join(" ")}` : "";
  return `${build.command}${pattern}`;
}

function isGitHubRepoUrl(url?: string): boolean {
  if (!url) return false;
  try {
    return new URL(url).hostname.toLowerCase() === "github.com";
  } catch {
    return false;
  }
}

const GITHUB_REPO_SLUG = /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/;
const COMMIT_SHA_RE = /^[0-9a-fA-F]{7,40}$/;
const DIGITS_ONLY = /^\d+$/;
/** Disjoint inclusive floor for native FerrisBuild CI run IDs (`10^15`). */
export const NATIVE_CI_RUN_ID_MIN = 1_000_000_000_000_000;

export function isNativeCiRunId(runId?: string | number | null): boolean {
  if (runId === undefined || runId === null) return false;
  if (typeof runId === "number") return runId >= NATIVE_CI_RUN_ID_MIN;
  if (!DIGITS_ONLY.test(runId)) return false;
  return Number(runId) >= NATIVE_CI_RUN_ID_MIN;
}

function isValidGitHubSlug(slug: string): boolean {
  if (!GITHUB_REPO_SLUG.test(slug)) return false;
  const [owner, repo] = slug.split("/");
  return owner !== "." && owner !== ".." && repo !== "." && repo !== "..";
}

/** Resolves a GitHub repository base URL from `REPO_URL` or `GITHUB_REPOSITORY`. */
export function githubRepoUrl(meta: Record<string, string>): string | undefined {
  if (meta.REPO_URL && isGitHubRepoUrl(meta.REPO_URL)) {
    return meta.REPO_URL.replace(/\/+$/, "").replace(/\.git$/, "");
  }
  const slug = meta.GITHUB_REPOSITORY?.trim();
  if (slug && isValidGitHubSlug(slug)) {
    return `https://github.com/${slug}`;
  }
  return undefined;
}

export function mergeRequestUrl(meta: Record<string, string>) {
  if (meta.PR_URL) return meta.PR_URL;
  if (meta.PR_NUMBER && DIGITS_ONLY.test(meta.PR_NUMBER)) {
    if (meta.REPO_URL) {
      const base = meta.REPO_URL.replace(/\/+$/, "");
      return isGitHubRepoUrl(base)
        ? `${base.replace(/\.git$/, "")}/pull/${meta.PR_NUMBER}`
        : `${base}/-/merge_requests/${meta.PR_NUMBER}`;
    }
    const github = githubRepoUrl(meta);
    if (github) return `${github}/pull/${meta.PR_NUMBER}`;
  }
  return undefined;
}

export function commitUrl(
  meta: Record<string, string>,
  commitOverride?: string,
) {
  const sha = commitOverride ?? meta.COMMIT_SHA;
  if (!sha || !COMMIT_SHA_RE.test(sha)) return undefined;
  if (meta.REPO_URL) {
    const base = meta.REPO_URL.replace(/\/+$/, "");
    return isGitHubRepoUrl(base)
      ? `${base.replace(/\.git$/, "")}/commit/${sha}`
      : `${base}/-/commit/${sha}`;
  }
  const github = githubRepoUrl(meta);
  if (github) return `${github}/commit/${sha}`;
  return undefined;
}

/** Builds a GitHub Actions run URL (omitted for native FerrisBuild CI runs). */
export function githubRunUrl(
  meta: Record<string, string>,
  runIdOverride?: string,
  attemptOverride?: string,
): string | undefined {
  const base = githubRepoUrl(meta);
  const runId = runIdOverride ?? meta.GITHUB_RUN_ID;
  if (!base || !runId || !DIGITS_ONLY.test(runId)) return undefined;
  if (meta.FERRIS_CI_SOURCE === "native" || isNativeCiRunId(runId)) {
    return undefined;
  }
  const attempt = attemptOverride ?? meta.GITHUB_RUN_ATTEMPT;
  if (attempt && DIGITS_ONLY.test(attempt)) {
    return `${base}/actions/runs/${runId}/attempts/${attempt}`;
  }
  return `${base}/actions/runs/${runId}`;
}

function ExternalLink({
  href,
  title,
  children,
}: {
  href?: string;
  title?: string;
  children: React.ReactNode;
}) {
  if (!href) return <>{children}</>;
  return (
    <a
      href={href}
      title={title}
      target="_blank"
      rel="noreferrer"
      className="text-primary hover:underline"
      onClick={(event) => event.stopPropagation()}
    >
      {children}
    </a>
  );
}

/** One-line origin: who, which MR, branch, and GitHub commit/run links. Empty when no CI metadata. */
export function BuildOrigin({ build }: { build: BuildSummary }) {
  const meta = build.metadata ?? {};
  const user = meta.USER || meta.USER_LOGIN;
  const branch = meta.PR_SOURCE_BRANCH_NAME || meta.BRANCH_NAME;
  const github = Boolean(githubRepoUrl(meta));
  const prPrefix = github ? "#" : "!";
  const commitHref = commitUrl(meta);
  const runHref = githubRunUrl(meta);
  if (
    !user &&
    !meta.PR_NUMBER &&
    !branch &&
    !commitHref &&
    !runHref
  ) {
    return null;
  }
  return (
    <span className="inline-flex flex-wrap items-center gap-x-2 gap-y-0.5 text-sm text-foreground/80">
      {user && <span>{user}</span>}
      {meta.PR_NUMBER && (
        <ExternalLink href={mergeRequestUrl(meta)}>
          {prPrefix}
          {meta.PR_NUMBER}
        </ExternalLink>
      )}
      {branch && (
        <code className="rounded bg-muted px-1 py-0.5 text-xs">{branch}</code>
      )}
      {meta.COMMIT_SHA && commitHref && (
        <ExternalLink href={commitHref} title={meta.COMMIT_SHA}>
          <code className="text-xs">{meta.COMMIT_SHA.slice(0, 7)}</code>
        </ExternalLink>
      )}
      {meta.GITHUB_RUN_ID && runHref && (
        <ExternalLink
          href={runHref}
          title={`GitHub Actions run ${meta.GITHUB_RUN_ID}${meta.GITHUB_RUN_ATTEMPT ? ` (attempt ${meta.GITHUB_RUN_ATTEMPT})` : ""}`}
        >
          <code className="text-xs">
            run {meta.GITHUB_RUN_ID}
            {meta.GITHUB_RUN_ATTEMPT ? `/${meta.GITHUB_RUN_ATTEMPT}` : ""}
          </code>
        </ExternalLink>
      )}
    </span>
  );
}

function Field({
  label,
  children,
}: {
  label: string;
  children: React.ReactNode;
}) {
  return (
    <div>
      <dt className="text-sm font-medium text-muted-foreground">{label}</dt>
      <dd className="mt-1 text-sm text-foreground">{children}</dd>
    </div>
  );
}

/** CI provenance card: user, MR, branches, commit, job and pipeline links. */
export function BuildOriginCard({ build }: { build: BuildSummary }) {
  const meta = build.metadata ?? {};
  const known = new Set([
    "USER",
    "USER_LOGIN",
    "PR_NUMBER",
    "PR_ID",
    "PR_URL",
    "PR_SOURCE_BRANCH_NAME",
    "PR_TARGET_BRANCH_NAME",
    "BRANCH_NAME",
    "COMMIT_SHA",
    "COMMIT_MESSAGE",
    "COMMIT_AUTHOR",
    "COMMIT_AUTHOR_NAME",
    "COMMIT_AUTHOR_EMAIL",
    "COMMIT_TIMESTAMP",
    "BUILD_URL",
    "PIPELINE_URL",
    "REPO_URL",
    "REPO_OWNER",
    "REPO_NAME",
    "VCS",
    "CI_HOST",
    "RUN_TYPE",
    "ASPECT_TASK_NAME",
    "ASPECT_TASK_ID",
    "ROLE",
    "GITHUB_REPOSITORY",
    "GITHUB_RUN_ID",
    "GITHUB_RUN_ATTEMPT",
  ]);
  const extra = Object.entries(meta).filter(([k]) => !known.has(k));
  if (Object.keys(meta).length === 0) {
    return (
      <p className="text-sm text-muted-foreground">
        No CI metadata. Pass{" "}
        <code className="rounded bg-muted px-1 py-0.5 text-xs">
          --build_metadata=KEY=VALUE
        </code>{" "}
        to attach it.
      </p>
    );
  }
  const branch = meta.PR_SOURCE_BRANCH_NAME || meta.BRANCH_NAME;
  const github = Boolean(githubRepoUrl(meta));
  const prPrefix = github ? "#" : "!";
  const runHref = githubRunUrl(meta);
  return (
    <dl className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-3">
      {(meta.USER || meta.USER_LOGIN) && (
        <Field label="User">
          {meta.USER}
          {meta.USER_LOGIN && (
            <span className="text-muted-foreground"> @{meta.USER_LOGIN}</span>
          )}
        </Field>
      )}
      {meta.PR_NUMBER && (
        <Field label={github ? "Pull request" : "Merge request"}>
          <ExternalLink href={mergeRequestUrl(meta)}>
            {prPrefix}
            {meta.PR_NUMBER}
          </ExternalLink>
          {meta.PR_TARGET_BRANCH_NAME && (
            <span className="text-muted-foreground">
              {" "}
              → {meta.PR_TARGET_BRANCH_NAME}
            </span>
          )}
        </Field>
      )}
      {branch && (
        <Field label="Branch">
          <code className="rounded bg-muted px-1 py-0.5 text-xs">{branch}</code>
        </Field>
      )}
      {meta.COMMIT_SHA && (
        <Field label="Commit">
          <ExternalLink href={commitUrl(meta)}>
            <code className="text-xs">{meta.COMMIT_SHA.slice(0, 10)}</code>
          </ExternalLink>
          {meta.COMMIT_MESSAGE && (
            <span
              className="block truncate text-muted-foreground"
              title={meta.COMMIT_MESSAGE}
            >
              {meta.COMMIT_MESSAGE.split("\n")[0]}
            </span>
          )}
        </Field>
      )}
      {(meta.BUILD_URL || meta.PIPELINE_URL) && (
        <Field label="CI">
          {meta.BUILD_URL && (
            <ExternalLink href={meta.BUILD_URL}>Job</ExternalLink>
          )}
          {meta.BUILD_URL && meta.PIPELINE_URL && " · "}
          {meta.PIPELINE_URL && (
            <ExternalLink href={meta.PIPELINE_URL}>Pipeline</ExternalLink>
          )}
          {meta.ASPECT_TASK_NAME && (
            <span className="text-muted-foreground">
              {" "}
              · {meta.ASPECT_TASK_NAME}
            </span>
          )}
        </Field>
      )}
      {meta.GITHUB_RUN_ID && (
        <Field label="GitHub Actions">
          <ExternalLink href={runHref}>
            <code className="text-xs">
              run {meta.GITHUB_RUN_ID}
              {meta.GITHUB_RUN_ATTEMPT ? `/${meta.GITHUB_RUN_ATTEMPT}` : ""}
            </code>
          </ExternalLink>
        </Field>
      )}
      {(meta.ROLE || meta.RUN_TYPE) && (
        <Field label="Run">
          {[meta.ROLE, meta.RUN_TYPE].filter(Boolean).join(" · ")}
        </Field>
      )}
      {extra.map(([k, v]) => (
        <Field key={k} label={k}>
          <span className="break-all">{v}</span>
        </Field>
      ))}
    </dl>
  );
}
