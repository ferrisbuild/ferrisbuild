import { useEffect, useState } from "react";
import {
  Clock3Icon,
  DollarSignIcon,
  FlameIcon,
  PackageIcon,
  RefreshCwIcon,
  SnowflakeIcon,
  TrendingDownIcon,
  ZapIcon,
  type LucideIcon,
} from "lucide-react";
import { postReport } from "@/api/bes";
import { formatBytes } from "@/lib/format";
import type {
  ActionCacheSavings,
  ExternalsSavings,
  InvoiceReport,
  SpotSavings,
  WarmBuildSavings,
} from "@/types";
import { Button } from "@/shadcn/ui/button";
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/shadcn/ui/card";
import { Skeleton } from "@/shadcn/ui/skeleton";

const WINDOWS = [7, 30] as const;
type WindowDays = (typeof WINDOWS)[number];

function number(value: number | null | undefined, digits = 2): string {
  return value === null || value === undefined
    ? "–"
    : value.toLocaleString(undefined, {
        minimumFractionDigits: digits,
        maximumFractionDigits: digits,
      });
}

function dollars(value: number | null | undefined, digits = 2): string {
  return value === null || value === undefined
    ? "–"
    : `$${number(value, digits)}`;
}

function humanizeIdentifier(value: string): string {
  const spaced = value.replace(/_/g, " ").trim();
  return spaced ? spaced[0].toUpperCase() + spaced.slice(1) : value;
}

function formatWorkScope(scope?: string): string {
  if (!scope) return "Loading scope";
  if (scope === "all_visible_tenants") return "All visible tenants";
  if (scope === "platform_all_tenants") return "All platform tenants";
  if (scope === "provided_window") return "Provided window";
  if (scope.startsWith("tenants:")) {
    const tenants = scope
      .slice("tenants:".length)
      .split(",")
      .map((tenant) => tenant.trim())
      .filter(Boolean);
    if (tenants.length === 1) return `Tenant: ${tenants[0]}`;
    if (tenants.length > 1) return `Tenants: ${tenants.join(", ")}`;
  }
  return humanizeIdentifier(scope);
}

function formatNodeScope(scope?: string): string {
  if (!scope) return "Loading node groups";
  if (scope === "prometheus_node_groups_not_tenant_allocated") {
    return "Fleet node groups from Prometheus (not split by tenant)";
  }
  if (scope === "caller_provided_node_groups_not_tenant_allocated") {
    return "Caller-provided node groups (not split by tenant)";
  }
  if (scope === "fleet_prometheus_requires_operator") {
    return "Fleet node groups require operator access";
  }
  if (scope === "provided_window") return "Provided node groups";
  return humanizeIdentifier(scope);
}

function seconds(value: number | null | undefined, digits = 1): string {
  return value === null || value === undefined
    ? "–"
    : `${number(value, digits)}s`;
}

function formatActionCacheTile(
  savings: ActionCacheSavings | null | undefined,
  operatorOnly: boolean,
): { value: string; detail: string } {
  if (!savings) {
    return {
      value: "–",
      detail: operatorOnly
        ? "Platform operators only"
        : "No ActionCache data in window",
    };
  }
  if (
    savings.saved_execution_hours !== null &&
    savings.saved_execution_hours !== undefined
  ) {
    const measured = savings.measured_hits?.toLocaleString() ?? "–";
    const total =
      savings.total_hits !== null &&
      savings.total_hits !== undefined &&
      savings.measured_hits !== null &&
      savings.measured_hits !== undefined &&
      savings.total_hits > savings.measured_hits
        ? ` of ${savings.total_hits.toLocaleString()}`
        : "";
    return {
      value: `${number(savings.saved_execution_hours, 1)} action-h`,
      detail: `${measured}${total} measured hits · worker execution time`,
    };
  }
  if (savings.unavailable_reason === "no_measured_hits_in_window") {
    return {
      value: "–",
      detail: "No measured hit durations in window",
    };
  }
  if (savings.unavailable_reason === "no_saved_execution_samples") {
    return {
      value: "–",
      detail: "No ActionCache metrics in window",
    };
  }
  return {
    value: "–",
    detail: savings.unavailable_reason
      ? humanizeIdentifier(savings.unavailable_reason)
      : "No ActionCache data in window",
  };
}

function formatWarmBuildsTile(savings: WarmBuildSavings | null | undefined): {
  value: string;
  detail: string;
} {
  if (!savings) {
    return {
      value: "–",
      detail: "No warm build data in window",
    };
  }
  if (
    savings.saved_wall_hours !== null &&
    savings.saved_wall_hours !== undefined
  ) {
    const jobsLabel = savings.comparable_jobs === 1 ? "job" : "jobs";
    return {
      value: `${number(savings.saved_wall_hours, 1)} build-h`,
      detail: `${savings.covered_warm_builds.toLocaleString()}/${savings.total_warm_builds.toLocaleString()} warm builds · ${savings.comparable_jobs} comparable ${jobsLabel}`,
    };
  }
  if (savings.unavailable_reason === "insufficient_cold_baseline") {
    return {
      value: "–",
      detail: `No cold baseline in window (needs ≥${savings.min_cold_samples} cold runs/job)`,
    };
  }
  if (savings.unavailable_reason === "no_warm_builds_in_window") {
    return {
      value: "–",
      detail: "No warm builds in window",
    };
  }
  return {
    value: "–",
    detail: savings.unavailable_reason
      ? humanizeIdentifier(savings.unavailable_reason)
      : "No cold baseline in window",
  };
}

function formatExternalsTile(
  savings: ExternalsSavings | null | undefined,
  operatorOnly: boolean,
): { value: string; detail: string } {
  if (!savings) {
    return {
      value: "–",
      detail: operatorOnly
        ? "Platform operators only"
        : "No Externals data in window",
    };
  }
  const served = savings.served_from_cache;
  const savedBytes = savings.saved_bytes;
  const hasCount = served !== null && served !== undefined;
  const hasBytes = savedBytes !== null && savedBytes !== undefined;
  if (!hasCount && !hasBytes) {
    return {
      value: "–",
      detail: "No Externals metrics in window",
    };
  }
  const parts: string[] = [];
  if (hasCount) {
    parts.push(`${served.toLocaleString()} hits`);
  }
  if (hasBytes) {
    parts.push(formatBytes(savedBytes));
  }
  const detailParts: string[] = [];
  if (savings.coalesced !== null && savings.coalesced !== undefined) {
    detailParts.push(`${savings.coalesced.toLocaleString()} coalesced`);
  }
  if (savings.misses !== null && savings.misses !== undefined) {
    const upstream =
      savings.upstream_bytes !== null && savings.upstream_bytes !== undefined
        ? ` (${formatBytes(savings.upstream_bytes)})`
        : "";
    detailParts.push(
      `${savings.misses.toLocaleString()} upstream misses${upstream}`,
    );
  }
  return {
    value: parts.join(" · "),
    detail:
      detailParts.length > 0
        ? detailParts.join(" · ")
        : "Served from pull-through cache",
  };
}

function formatSpotTile(
  savings: SpotSavings | null | undefined,
  operatorOnly: boolean,
): { value: string; detail: string } {
  if (!savings) {
    return {
      value: "–",
      detail: operatorOnly
        ? "Platform operators only"
        : "No price data in window",
    };
  }
  if (
    savings.savings_dollars !== null &&
    savings.savings_dollars !== undefined
  ) {
    const pct =
      savings.savings_percent !== null && savings.savings_percent !== undefined
        ? ` (${number(savings.savings_percent, 1)}%)`
        : "";
    return {
      value: `${dollars(savings.savings_dollars, 2)}${pct}`,
      detail: `${number(savings.covered_node_hours, 1)} / ${number(savings.total_node_hours, 1)} node-h covered`,
    };
  }
  if (savings.unavailable_reason === "no_node_usage_in_window") {
    return {
      value: "–",
      detail: "No node usage in window",
    };
  }
  return {
    value: "–",
    detail: "No price data in window",
  };
}

function Metric({
  icon: Icon,
  label,
  value,
  detail,
}: {
  icon: LucideIcon;
  label: string;
  value: string;
  detail: string;
}) {
  return (
    <div className="flex items-start gap-3 rounded-lg border bg-muted/20 p-3">
      <span className="mt-0.5 flex size-8 shrink-0 items-center justify-center rounded-lg bg-primary/10 text-primary">
        <Icon className="size-4" />
      </span>
      <div className="min-w-0">
        <p className="text-xs text-muted-foreground">{label}</p>
        <p className="text-xl font-semibold tabular-nums">{value}</p>
        <p className="text-xs text-muted-foreground">{detail}</p>
      </div>
    </div>
  );
}

export default function RoiCard() {
  const [windowDays, setWindowDays] = useState<WindowDays>(30);
  const [report, setReport] = useState<InvoiceReport | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [revision, setRevision] = useState(0);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    setError(null);
    const end = new Date();
    const start = new Date(end.getTime() - windowDays * 24 * 60 * 60 * 1000);
    postReport(start.toISOString(), end.toISOString())
      .then((value) => {
        if (!cancelled) setReport(value);
      })
      .catch((reason: unknown) => {
        if (!cancelled) {
          setError(reason instanceof Error ? reason.message : "Report failed");
        }
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [windowDays, revision]);

  const actual = report?.actual;
  const savings = actual?.savings;
  const operatorOnly =
    actual?.node_scope === "fleet_prometheus_requires_operator";
  const actionCacheTile = formatActionCacheTile(
    savings?.action_cache,
    operatorOnly,
  );
  const warmBuildsTile = formatWarmBuildsTile(savings?.warm_builds);
  const externalsTile = formatExternalsTile(savings?.externals, operatorOnly);
  const spotTile = formatSpotTile(savings?.spot_vs_ondemand, operatorOnly);

  return (
    <Card>
      <CardHeader>
        <CardTitle>CI invoice metrics · last {windowDays} days</CardTitle>
        <CardDescription>
          Bazel invocations · {formatWorkScope(actual?.work_scope)} ·{" "}
          {formatNodeScope(actual?.node_scope)}
        </CardDescription>
        <CardAction className="flex items-center gap-2">
          <div
            className="inline-flex items-center rounded-md border bg-muted/30 p-0.5"
            role="group"
            aria-label="Report window"
          >
            {WINDOWS.map((days) => (
              <Button
                key={days}
                type="button"
                variant={windowDays === days ? "secondary" : "ghost"}
                size="sm"
                className="h-7 px-2.5 text-xs"
                disabled={loading && windowDays === days}
                aria-pressed={windowDays === days}
                onClick={() => setWindowDays(days)}
              >
                {days} days
              </Button>
            ))}
          </div>
          <Button
            variant="outline"
            size="sm"
            disabled={loading}
            onClick={() => setRevision((value) => value + 1)}
          >
            <RefreshCwIcon className={loading ? "animate-spin" : undefined} />
            Refresh
          </Button>
        </CardAction>
      </CardHeader>
      <CardContent className="space-y-4">
        {loading && !actual ? (
          <div className="space-y-3">
            <div className="grid grid-cols-1 gap-3 md:grid-cols-3">
              {Array.from({ length: 3 }, (_, index) => (
                <Skeleton key={index} className="h-24 rounded-lg" />
              ))}
            </div>
            <div className="grid grid-cols-1 gap-3 md:grid-cols-2 lg:grid-cols-4">
              {Array.from({ length: 4 }, (_, index) => (
                <Skeleton key={index} className="h-24 rounded-lg" />
              ))}
            </div>
          </div>
        ) : error && !actual ? (
          <p className="text-sm text-destructive">{error}</p>
        ) : (
          <div className="space-y-4">
            <div className="grid grid-cols-1 gap-3 md:grid-cols-3">
              <Metric
                icon={DollarSignIcon}
                label="Cost per successful minute"
                value={dollars(actual?.cost_per_success_minute, 4)}
                detail={`${dollars(actual?.cost_dollars)} total · ${number(actual?.successful_minutes, 1)} successful min`}
              />
              <Metric
                icon={Clock3Icon}
                label="Node-hours per invocation-hour"
                value={number(actual?.node_hours_per_work_hour, 2)}
                detail={`${number(actual?.node_hours, 1)} node-hours · ${number(actual?.total_minutes, 1)} invocation min`}
              />
              <Metric
                icon={SnowflakeIcon}
                label="Cold starts per month"
                value={number(actual?.cold_starts_per_month, 1)}
                detail={`${actual?.cold_starts ?? "–"} observed · 30-day extrapolation`}
              />
            </div>
            <div className="space-y-2 border-t pt-4">
              <p className="text-xs font-medium text-muted-foreground">
                Verifiable savings
              </p>
              <div className="grid grid-cols-1 gap-3 md:grid-cols-2 lg:grid-cols-4">
                <Metric
                  icon={ZapIcon}
                  label="ActionCache saved"
                  value={actionCacheTile.value}
                  detail={actionCacheTile.detail}
                />
                <Metric
                  icon={FlameIcon}
                  label="CRIU warm saved"
                  value={warmBuildsTile.value}
                  detail={warmBuildsTile.detail}
                />
                <Metric
                  icon={PackageIcon}
                  label="Externals served"
                  value={externalsTile.value}
                  detail={externalsTile.detail}
                />
                <Metric
                  icon={TrendingDownIcon}
                  label="Spot vs on-demand"
                  value={spotTile.value}
                  detail={spotTile.detail}
                />
              </div>
            </div>
          </div>
        )}
        {actual && (
          <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-muted-foreground">
            <span>
              Duration p50/p90: {seconds(actual.p50_duration_seconds)} /{" "}
              {seconds(actual.p90_duration_seconds)}
            </span>
            <span>{actual.in_progress_count} in progress</span>
            <span>{actual.skipped_records.total} skipped</span>
            <span>{actual.node_groups.length} node groups</span>
          </div>
        )}
        {error && actual && <p className="text-xs text-destructive">{error}</p>}
      </CardContent>
    </Card>
  );
}
