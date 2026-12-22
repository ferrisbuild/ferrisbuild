import { useEffect, useState } from "react";
import {
  AlertCircleIcon,
  CheckCircle2Icon,
  ChevronDownIcon,
  ChevronUpIcon,
  ClockIcon,
  Loader2Icon,
  TerminalIcon,
  XCircleIcon,
} from "lucide-react";
import { getCiJobLog, getCiJobs, type CiJobsQuery } from "@/api/bes";
import type { CiJobStatus, CiJobView } from "@/types";
import { Badge } from "@/shadcn/ui/badge";
import { Button } from "@/shadcn/ui/button";
import { Card, CardContent } from "@/shadcn/ui/card";

/** Polling interval while any matched native CI job is pending or running. */
export const CI_JOB_POLL_MS = 3000;

/** True when a native CI job has not reached a terminal state yet. */
export function isCiJobActive(job: CiJobView): boolean {
  return job.status === "pending" || job.status === "running";
}

/** True when a native CI job ended in a non-passing terminal state. */
export function isCiJobFailure(job: CiJobView): boolean {
  return (
    job.status === "failed" ||
    job.status === "error" ||
    job.status === "cancelled" ||
    job.status === "skipped"
  );
}

/** True when single-invocation auto-redirect must stay suppressed so the user
 * sees the native CI job failure or captured runner pod log. */
export function shouldSuppressAutoRedirect(jobs: CiJobView[]): boolean {
  return jobs.some((job) => isCiJobFailure(job) || job.has_log);
}

/** Loads matching native CI jobs and polls periodically while any job remains
 * `pending` or `running`, stopping automatically once all jobs are terminal. */
export function useCiJobs(
  query: CiJobsQuery,
  enabled: boolean,
): { jobs: CiJobView[]; ready: boolean } {
  const key = enabled
    ? JSON.stringify([
        query.tenant ?? "",
        query.run_id ?? "",
        query.attempt ?? "",
        query.commit ?? "",
        query.job ?? "",
      ])
    : "";
  const [state, setState] = useState<{ key: string; jobs: CiJobView[] }>({
    key: "",
    jobs: [],
  });

  useEffect(() => {
    if (!enabled) return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const load = () => {
      getCiJobs({
        tenant: query.tenant,
        run_id: query.run_id,
        attempt: query.attempt,
        commit: query.commit,
        job: query.job,
      })
        .then((jobs) => {
          if (cancelled) return;
          setState({ key, jobs });
          if (jobs.some(isCiJobActive)) {
            timer = setTimeout(load, CI_JOB_POLL_MS);
          }
        })
        .catch(() => {
          if (cancelled) return;
          setState({ key, jobs: [] });
        });
    };

    load();
    return () => {
      cancelled = true;
      if (timer !== undefined) clearTimeout(timer);
    };
  }, [
    enabled,
    key,
    query.tenant,
    query.run_id,
    query.attempt,
    query.commit,
    query.job,
  ]);

  const ready = !enabled || state.key === key;
  const jobs = enabled && state.key === key ? state.jobs : [];
  return { jobs, ready };
}

const STATUS_META: Record<
  CiJobStatus,
  {
    label: string;
    variant: "default" | "secondary" | "destructive" | "outline";
    Icon: typeof CheckCircle2Icon;
    spin?: boolean;
  }
> = {
  pending: { label: "Queued", variant: "secondary", Icon: ClockIcon },
  running: {
    label: "Running",
    variant: "secondary",
    Icon: Loader2Icon,
    spin: true,
  },
  succeeded: { label: "Passed", variant: "default", Icon: CheckCircle2Icon },
  failed: { label: "Failed", variant: "destructive", Icon: XCircleIcon },
  error: { label: "Error", variant: "destructive", Icon: AlertCircleIcon },
  cancelled: {
    label: "Cancelled",
    variant: "outline",
    Icon: XCircleIcon,
  },
  skipped: { label: "Skipped", variant: "outline", Icon: ClockIcon },
};

/** Banner displaying one native FerrisBuild CI job's status, summary, exit code,
 * and redacted runner pod log tail when available. */
export function CiJobBanner({
  job,
  defaultExpanded,
}: {
  job: CiJobView;
  defaultExpanded?: boolean;
}) {
  const failed = isCiJobFailure(job);
  const logUrl = job.has_log && job.log_url ? job.log_url : undefined;
  const [manualExpanded, setManualExpanded] = useState<boolean | null>(null);
  const expanded =
    manualExpanded ?? defaultExpanded ?? (Boolean(logUrl) && failed);
  const [logText, setLogText] = useState<string | null>(null);
  const [logLoading, setLogLoading] = useState(false);
  const [logError, setLogError] = useState<string | null>(null);

  useEffect(() => {
    if (!expanded || !logUrl) return;
    let cancelled = false;
    setLogLoading(true);
    setLogError(null);
    getCiJobLog(logUrl)
      .then((text) => {
        if (!cancelled) {
          setLogText(text);
          setLogLoading(false);
        }
      })
      .catch(() => {
        if (!cancelled) {
          setLogError("Unable to load runner pod log.");
          setLogLoading(false);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [expanded, logUrl]);

  const meta = STATUS_META[job.status];
  const StatusIcon = meta.Icon;

  return (
    <Card
      data-testid="ci-job-banner"
      className={
        failed
          ? "border-destructive/50 bg-destructive/5 py-0"
          : "border-border bg-card py-0"
      }
    >
      <CardContent className="space-y-3 px-4 py-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex min-w-0 flex-wrap items-center gap-2">
            <Badge variant={meta.variant} className="gap-1">
              <StatusIcon
                className={meta.spin ? "size-3 animate-spin" : "size-3"}
              />
              {meta.label}
            </Badge>
            <span className="font-medium text-sm">{job.context}</span>
            {job.summary && (
              <span className="text-sm text-muted-foreground">
                {job.summary}
              </span>
            )}
            {typeof job.exit_code === "number" && (
              <Badge variant="outline" className="font-mono text-xs">
                exit {job.exit_code}
              </Badge>
            )}
          </div>
          <div className="flex items-center gap-2">
            <span className="font-mono text-xs text-muted-foreground">
              run {job.run_id}/{job.attempt}
            </span>
            {logUrl && (
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="h-7 gap-1 px-2 text-xs"
                onClick={() => setManualExpanded(!expanded)}
              >
                <TerminalIcon className="size-3" />
                {expanded ? "Hide runner log" : "View runner log"}
                {expanded ? (
                  <ChevronUpIcon className="size-3" />
                ) : (
                  <ChevronDownIcon className="size-3" />
                )}
              </Button>
            )}
          </div>
        </div>
        {expanded && logUrl && (
          <div className="rounded-md border bg-background">
            {logLoading && logText === null ? (
              <p className="px-3 py-2 text-xs text-muted-foreground">
                Loading runner log…
              </p>
            ) : logError ? (
              <p className="px-3 py-2 text-xs text-destructive">{logError}</p>
            ) : (
              <pre
                data-testid="ci-job-log"
                className="max-h-96 overflow-auto p-3 font-mono text-xs whitespace-pre-wrap break-words"
              >
                {logText ?? ""}
              </pre>
            )}
          </div>
        )}
      </CardContent>
    </Card>
  );
}
