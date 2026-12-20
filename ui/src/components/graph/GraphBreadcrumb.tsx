import { Fragment, type ReactNode } from "react";
import { ChevronRightIcon, EllipsisIcon, HomeIcon } from "lucide-react";
import { cn } from "cn";
import type { GraphKind } from "@/types/graph";
import { Button } from "@/shadcn/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/shadcn/ui/dropdown-menu";
import { collapseBreadcrumb, type BreadcrumbSegment } from "./urlState";

interface GraphBreadcrumbProps {
  view: GraphKind;
  trail: string[];
  onResetToRoots: () => void;
  onSelectIndex: (index: number) => void;
  actions?: ReactNode;
  rootLabel?: string;
}

/** Collapsible breadcrumb trail with `--primary` accent on the active segment. */
export default function GraphBreadcrumb({
  view,
  trail,
  onResetToRoots,
  onSelectIndex,
  actions,
  rootLabel: customRootLabel,
}: GraphBreadcrumbProps) {
  const { leading, collapsed, trailing } = collapseBreadcrumb(trail);
  const rootLabel =
    customRootLabel ?? (view === "modules" ? "Modules" : "Entry points");
  const lastIndex = trail.length - 1;

  const renderSegment = (segment: BreadcrumbSegment) => {
    const isActive = segment.index === lastIndex;
    return (
      <Fragment key={`${segment.index}:${segment.label}`}>
        <ChevronRightIcon className="size-3.5 shrink-0 text-muted-foreground" />
        {isActive ? (
          <span
            aria-current="page"
            title={segment.label}
            className="max-w-xs truncate rounded-md bg-primary/10 px-2 py-0.5 font-mono text-xs font-medium text-primary sm:max-w-md"
          >
            {segment.label}
          </span>
        ) : (
          <button
            type="button"
            title={segment.label}
            onClick={() => onSelectIndex(segment.index)}
            className="max-w-44 cursor-pointer truncate rounded-md px-1.5 py-0.5 font-mono text-xs text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
          >
            {segment.label}
          </button>
        )}
      </Fragment>
    );
  };

  return (
    <nav
      aria-label="Graph navigation path"
      className="flex min-h-9 flex-wrap items-center justify-between gap-2 border-b px-4 py-2 text-xs"
    >
      <div className="flex min-w-0 flex-wrap items-center gap-1">
        <button
          type="button"
          onClick={onResetToRoots}
          className={cn(
            "inline-flex cursor-pointer items-center gap-1.5 rounded-md px-2 py-0.5 font-medium transition-colors",
            trail.length === 0
              ? "bg-primary/10 text-primary"
              : "text-muted-foreground hover:bg-muted hover:text-foreground",
          )}
        >
          <HomeIcon className="size-3.5" />
          <span>{rootLabel}</span>
        </button>

        {leading.map(renderSegment)}

        {collapsed.length > 0 && (
          <>
            <ChevronRightIcon className="size-3.5 shrink-0 text-muted-foreground" />
            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button
                  type="button"
                  variant="ghost"
                  size="icon"
                  className="size-6"
                  aria-label={`Show ${collapsed.length} collapsed steps`}
                >
                  <EllipsisIcon className="size-3.5" />
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="start" className="max-w-md">
                {collapsed.map((segment) => (
                  <DropdownMenuItem
                    key={`${segment.index}:${segment.label}`}
                    onClick={() => onSelectIndex(segment.index)}
                    className="font-mono text-xs"
                  >
                    <span className="truncate">{segment.label}</span>
                  </DropdownMenuItem>
                ))}
              </DropdownMenuContent>
            </DropdownMenu>
          </>
        )}

        {trailing.map(renderSegment)}
      </div>

      {actions && (
        <div className="flex shrink-0 items-center gap-2">{actions}</div>
      )}
    </nav>
  );
}
