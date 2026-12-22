import { useEffect } from "react";
import { NavLink, Outlet, useLocation } from "react-router-dom";
import {
  ChevronsUpDownIcon,
  FlaskConicalIcon,
  GlobeIcon,
  HammerIcon,
  LayoutDashboardIcon,
  LogInIcon,
  LogOutIcon,
  NetworkIcon,
  ServerIcon,
  TargetIcon,
} from "lucide-react";
import { cn } from "cn";
import {
  isAnonymousPublic,
  isSignedIn,
  login,
  logout,
  profile as signedInProfile,
  signsIn,
} from "@/auth/oidc";
import { useLiveStatus } from "@/hooks/useLive";
import { ThemeToggle } from "@/components/theme";
import { Button } from "@/shadcn/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/shadcn/ui/dropdown-menu";
import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarGroupContent,
  SidebarGroupLabel,
  SidebarHeader,
  SidebarInset,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarProvider,
} from "@/shadcn/ui/sidebar";

const GITHUB_URL = "https://github.com/ferrisbuild";

const NAV = [
  { to: "/", label: "Dashboard", icon: LayoutDashboardIcon, end: true, public: true },
  { to: "/builds", label: "Builds", icon: HammerIcon, public: true },
  { to: "/targets", label: "Targets", icon: TargetIcon, public: true },
  { to: "/tests", label: "Tests", icon: FlaskConicalIcon, public: true },
  { to: "/workers", label: "Workers", icon: ServerIcon, public: false },
  { to: "/externals", label: "Externals", icon: GlobeIcon, public: false },
  { to: "/graph", label: "Graph", icon: NetworkIcon, public: true },
];

function pageTitle(pathname: string) {
  const match = NAV.filter((n) => n.to !== "/").find((n) =>
    pathname.startsWith(n.to),
  );
  if (match) return match.label;
  if (pathname.startsWith("/misses")) return "Cache misses";
  return "Dashboard";
}

function LiveIndicator() {
  const status = useLiveStatus();
  if (isAnonymousPublic()) return null;
  const color =
    status === "live"
      ? "bg-success"
      : status === "reconnecting"
        ? "bg-destructive"
        : "bg-warning";
  return (
    <span className="inline-flex items-center gap-2 text-xs text-muted-foreground">
      <span className="relative flex size-2">
        {status === "live" && (
          <span
            className={cn(
              "absolute inline-flex size-full animate-ping rounded-full opacity-60",
              color,
            )}
          />
        )}
        <span
          className={cn("relative inline-flex size-2 rounded-full", color)}
        />
      </span>
      {status}
    </span>
  );
}

function UserMenu() {
  if (!signsIn) return null;
  if (!isSignedIn()) {
    return (
      <SidebarMenu>
        <SidebarMenuItem>
          <SidebarMenuButton size="lg" onClick={() => void login()}>
            <span className="flex size-8 shrink-0 items-center justify-center rounded-lg bg-sidebar-accent text-xs font-semibold">
              <LogInIcon className="size-4" />
            </span>
            <span className="grid flex-1 text-left text-sm leading-tight">
              <span className="truncate font-medium">Sign in</span>
              <span className="truncate text-xs text-muted-foreground">
                Public read-only view
              </span>
            </span>
          </SidebarMenuButton>
        </SidebarMenuItem>
      </SidebarMenu>
    );
  }
  const profile = signedInProfile();
  const name = profile?.name ?? profile?.preferred_username ?? "Signed in";
  const initials = name
    .split(/\s+/)
    .map((part) => part[0])
    .join("")
    .slice(0, 2)
    .toUpperCase();
  return (
    <SidebarMenu>
      <SidebarMenuItem>
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <SidebarMenuButton size="lg">
              <span className="flex size-8 shrink-0 items-center justify-center rounded-lg bg-sidebar-accent text-xs font-semibold">
                {initials}
              </span>
              <span className="grid flex-1 text-left text-sm leading-tight">
                <span className="truncate font-medium">{name}</span>
                <span className="truncate text-xs text-muted-foreground">
                  {profile?.email}
                </span>
              </span>
              <ChevronsUpDownIcon className="ml-auto size-4" />
            </SidebarMenuButton>
          </DropdownMenuTrigger>
          <DropdownMenuContent side="right" align="end" className="min-w-56">
            <DropdownMenuLabel className="font-normal text-muted-foreground">
              {profile?.preferred_username}
            </DropdownMenuLabel>
            <DropdownMenuSeparator />
            <DropdownMenuItem onClick={() => void logout()}>
              <LogOutIcon /> Log out
            </DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      </SidebarMenuItem>
    </SidebarMenu>
  );
}

function MobileUserMenu() {
  if (!signsIn) return null;
  if (!isSignedIn()) {
    return (
      <Button
        variant="ghost"
        size="icon"
        aria-label="Sign in"
        className="md:hidden"
        onClick={() => void login()}
      >
        <LogInIcon className="size-4" />
      </Button>
    );
  }
  const profile = signedInProfile();
  const name = profile?.name ?? profile?.preferred_username ?? "Signed in";
  const initials = name
    .split(/\s+/)
    .map((part) => part[0])
    .join("")
    .slice(0, 2)
    .toUpperCase();
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button
          variant="ghost"
          size="icon"
          aria-label={`User menu for ${name}`}
          className="md:hidden"
        >
          <span className="flex size-6 items-center justify-center rounded-full bg-sidebar-accent text-xs font-semibold">
            {initials}
          </span>
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="min-w-56">
        <DropdownMenuLabel className="font-normal text-muted-foreground">
          {profile?.preferred_username}
        </DropdownMenuLabel>
        <DropdownMenuSeparator />
        <DropdownMenuItem onClick={() => void logout()}>
          <LogOutIcon /> Log out
        </DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

export function preventSidebarToggle(event: Event) {
  const { key, metaKey, ctrlKey } = event as KeyboardEvent;
  if (key.toLowerCase() === "b" && (metaKey || ctrlKey)) {
    event.preventDefault();
    event.stopImmediatePropagation();
  }
}

export function installSidebarKeyboardGuard(target: EventTarget) {
  target.addEventListener("keydown", preventSidebarToggle, { capture: true });
  return () =>
    target.removeEventListener("keydown", preventSidebarToggle, {
      capture: true,
    });
}

function FerrisBuildLogo({ className }: { className?: string }) {
  return (
    <svg
      xmlns="http://www.w3.org/2000/svg"
      viewBox="-36 -36 584 584"
      role="img"
      aria-label="FerrisBuild logo"
      className={className}
    >
      <path fill="#FF9B42" d="M144 32 l112 112 -112 112 l-112 -112z" />
      <path fill="#F54A00" d="M32 144 v112 l112 112 v-112z" />
      <path fill="#FF9B42" d="M368 32 l112 112 -112 112 -112 -112z" />
      <path fill="#F54A00" d="M480 144 v112 l-112 112 v-112z" />
      <path fill="#F54A00" d="M256 144 l112 112 -112 112 -112 -112z" />
      <path fill="#B83200" d="M256 368 v112 l-112 -112 v-112z" />
      <path fill="#7A1F00" d="M256 368 l112 -112 v112 l-112 112z" />
    </svg>
  );
}

function GitHubMark({ className }: { className?: string }) {
  return (
    <svg
      xmlns="http://www.w3.org/2000/svg"
      viewBox="0 0 24 24"
      fill="currentColor"
      aria-hidden="true"
      className={className}
    >
      <path d="M12 .297c-6.63 0-12 5.373-12 12 0 5.303 3.438 9.8 8.205 11.385.6.113.82-.258.82-.577 0-.285-.01-1.04-.015-2.04-3.338.724-4.042-1.61-4.042-1.61C4.422 18.07 3.633 17.7 3.633 17.7c-1.087-.744.084-.729.084-.729 1.205.084 1.838 1.236 1.838 1.236 1.07 1.835 2.809 1.305 3.495.998.108-.776.417-1.305.76-1.605-2.665-.3-5.466-1.332-5.466-5.93 0-1.31.465-2.38 1.235-3.22-.135-.303-.54-1.523.105-3.176 0 0 1.005-.322 3.3 1.23.96-.267 1.98-.399 3-.405 1.02.006 2.04.138 3 .405 2.28-1.552 3.285-1.23 3.285-1.23.645 1.653.24 2.873.12 3.176.765.84 1.23 1.91 1.23 3.22 0 4.61-2.805 5.625-5.475 5.92.42.36.81 1.096.81 2.22 0 1.606-.015 2.896-.015 3.286 0 .315.21.69.825.57C20.565 22.092 24 17.592 24 12.297c0-6.627-5.373-12-12-12" />
    </svg>
  );
}

export default function Layout() {
  const { pathname } = useLocation();
  useEffect(() => installSidebarKeyboardGuard(window), []);
  return (
    <SidebarProvider open={false} onOpenChange={() => undefined}>
      <Sidebar collapsible="icon">
        <SidebarHeader>
          <SidebarMenu>
            <SidebarMenuItem>
              <SidebarMenuButton size="lg" asChild>
                <NavLink to="/">
                  <span className="flex size-8 shrink-0 items-center justify-center rounded-lg bg-sidebar-accent text-sidebar-foreground">
                    <FerrisBuildLogo className="size-6" />
                  </span>
                  <span className="grid flex-1 text-left leading-tight">
                    <span className="truncate font-semibold">FerrisBuild</span>
                    <span className="truncate text-xs text-muted-foreground">
                      Remote build execution
                    </span>
                  </span>
                </NavLink>
              </SidebarMenuButton>
            </SidebarMenuItem>
          </SidebarMenu>
        </SidebarHeader>
        <SidebarContent>
          <SidebarGroup>
            <SidebarGroupLabel>Platform</SidebarGroupLabel>
            <SidebarGroupContent>
              <SidebarMenu>
                {NAV.filter((item) => !isAnonymousPublic() || item.public).map(
                  ({ to, label, icon: Icon, end }) => (
                  <SidebarMenuItem key={to}>
                    <NavLink to={to} end={end}>
                      {({ isActive }) => (
                        <SidebarMenuButton
                          isActive={isActive}
                          tooltip={label}
                          asChild
                        >
                          <span>
                            <Icon
                              className={cn(isActive && "text-sidebar-primary")}
                            />
                            <span>{label}</span>
                          </span>
                        </SidebarMenuButton>
                      )}
                      </NavLink>
                    </SidebarMenuItem>
                  ),
                )}
                <SidebarMenuItem>
                  <SidebarMenuButton tooltip="GitHub" asChild>
                    <a
                      href={GITHUB_URL}
                      target="_blank"
                      rel="noopener noreferrer"
                    >
                      <GitHubMark />
                      <span>GitHub</span>
                    </a>
                  </SidebarMenuButton>
                </SidebarMenuItem>
              </SidebarMenu>
            </SidebarGroupContent>
          </SidebarGroup>
        </SidebarContent>
        <SidebarFooter>
          <UserMenu />
        </SidebarFooter>
      </Sidebar>
      <SidebarInset className="min-w-0">
        <header className="sticky top-0 z-10 flex h-14 shrink-0 items-center gap-2 border-b bg-background/80 px-4 backdrop-blur">
          <h1 className="text-sm font-medium">{pageTitle(pathname)}</h1>
          <div className="ml-auto flex items-center gap-3">
            <LiveIndicator />
            <MobileUserMenu />
            <ThemeToggle />
          </div>
        </header>
        <main className="min-w-0 flex-1 p-4 pb-24 sm:p-6 sm:pb-24 md:pb-6">
          <Outlet />
        </main>
      </SidebarInset>
      <nav
        aria-label="Mobile navigation"
        className="fixed inset-x-0 bottom-0 z-20 border-t bg-background/95 px-2 pb-[env(safe-area-inset-bottom)] backdrop-blur md:hidden"
      >
        <div className="flex overflow-x-auto">
          {NAV.filter((item) => !isAnonymousPublic() || item.public).map(
            ({ to, label, icon: Icon, end }) => (
              <NavLink
                key={to}
                to={to}
                end={end}
                className={({ isActive }) =>
                  cn(
                    "flex min-w-16 flex-1 flex-col items-center gap-1 rounded-md px-2 py-2 text-[11px] font-medium text-muted-foreground",
                    isActive && "bg-sidebar-accent text-sidebar-primary",
                  )
                }
              >
                {({ isActive }) => (
                  <>
                    <Icon
                      className={cn(
                        "size-5",
                        isActive && "text-sidebar-primary",
                      )}
                    />
                    <span>{label}</span>
                  </>
                )}
              </NavLink>
            ),
          )}
          <a
            href={GITHUB_URL}
            target="_blank"
            rel="noopener noreferrer"
            className="flex min-w-16 flex-1 flex-col items-center gap-1 rounded-md px-2 py-2 text-[11px] font-medium text-muted-foreground"
          >
            <GitHubMark className="size-5" />
            <span>GitHub</span>
          </a>
        </div>
      </nav>
    </SidebarProvider>
  );
}
