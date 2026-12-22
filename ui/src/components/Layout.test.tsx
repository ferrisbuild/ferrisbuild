import { type PropsWithChildren } from "react";
import indexHtml from "../../index.html?raw";
import { renderToStaticMarkup } from "react-dom/server";
import { MemoryRouter } from "react-router-dom";
import { beforeEach, describe, expect, it, vi } from "vitest";
import Layout, { installSidebarKeyboardGuard } from "./Layout";

const auth = vi.hoisted(() => ({ signedIn: false, anonymous: false }));

vi.mock("@/auth/oidc", () => ({
  isAnonymousPublic: () => auth.anonymous,
  isSignedIn: () => auth.signedIn,
  login: vi.fn(),
  logout: vi.fn(),
  profile: () =>
    auth.signedIn
      ? {
          name: "Ada Lovelace",
          preferred_username: "ada",
          email: "ada@example.test",
        }
      : undefined,
  signsIn: true,
}));

vi.mock("@/hooks/useLive", () => ({
  useLiveStatus: () => "live",
}));

vi.mock("@/components/theme", () => ({
  ThemeToggle: () => null,
}));

vi.mock("@/shadcn/ui/dropdown-menu", () => ({
  DropdownMenu: ({ children }: PropsWithChildren) => <>{children}</>,
  DropdownMenuContent: ({ children }: PropsWithChildren) => <>{children}</>,
  DropdownMenuItem: ({
    children,
    onClick,
  }: PropsWithChildren<{ onClick?: () => void }>) => (
    <button onClick={onClick}>{children}</button>
  ),
  DropdownMenuLabel: ({ children }: PropsWithChildren) => <>{children}</>,
  DropdownMenuSeparator: () => <hr />,
  DropdownMenuTrigger: ({ children }: PropsWithChildren) => <>{children}</>,
}));

function renderLayout(pathname: string) {
  return renderToStaticMarkup(
    <MemoryRouter initialEntries={[pathname]}>
      <Layout />
    </MemoryRouter>,
  );
}

describe("Layout navigation", () => {
  beforeEach(() => {
    auth.signedIn = false;
    auth.anonymous = false;
  });

  it("uses the official FerrisBuild SVG logo in the sidebar and favicon without an expansion trigger and keeps mobile navigation", () => {
    const html = renderLayout("/");

    expect(html).toContain('aria-label="FerrisBuild logo"');
    expect(html).toContain('viewBox="-36 -36 584 584"');
    expect(html).toContain('fill="#FF9B42"');
    expect(html).toContain('fill="#F54A00"');
    expect(html).toContain('fill="#B83200"');
    expect(html).toContain('fill="#7A1F00"');
    expect(html).not.toContain("🦀");
    expect(html).not.toContain("FerrisBuild crab");
    expect(html).not.toContain("lucide-zap");
    expect(html).not.toContain("bg-sidebar-primary text-sidebar-primary-foreground");
    expect(html).not.toContain('data-slot="sidebar-trigger"');
    expect(html).toContain('aria-label="Mobile navigation"');

    const iconMatch = indexHtml.match(/href="data:image\/svg\+xml,([^"]+)"/);
    expect(iconMatch).not.toBeNull();
    expect(iconMatch?.[1]).not.toContain("#");
    const decodedFavicon = decodeURIComponent(iconMatch?.[1] ?? "");
    expect(decodedFavicon).toContain("viewBox='-36 -36 584 584'");
    expect(decodedFavicon).toContain("fill='#FF9B42'");
    expect(decodedFavicon).toContain("fill='#F54A00'");
    expect(decodedFavicon).toContain("fill='#B83200'");
    expect(decodedFavicon).toContain("fill='#7A1F00'");
    expect(indexHtml).toContain('type="image/svg+xml"');
    expect(indexHtml).not.toContain("🦀");
    expect(indexHtml).toContain("<title>FerrisBuild</title>");
    expect(indexHtml).toContain(
      '<script id="env-config" type="application/json">{}</script>',
    );
    expect(indexHtml).not.toContain("M15.914");
  });

  it("marks the active desktop and mobile items on nested routes", () => {
    const html = renderLayout("/builds/example-run");

    expect(html.match(/aria-current="page"/g)).toHaveLength(2);
    expect(html).toContain("text-sidebar-primary");
  });

  it("stops native window bubble listeners for the keyboard shortcut", () => {
    const target = new EventTarget();
    const bubbleListener = vi.fn();
    const removeGuard = installSidebarKeyboardGuard(target);
    target.addEventListener("keydown", bubbleListener);
    const event = new Event("keydown", { cancelable: true });
    Object.assign(event, { key: "b", metaKey: true });

    target.dispatchEvent(event);
    removeGuard();

    expect(bubbleListener).not.toHaveBeenCalled();
    expect(event.defaultPrevented).toBe(true);
  });

  it("keeps sign-in available in the mobile header", () => {
    const html = renderLayout("/");

    expect(html).toContain('aria-label="Sign in"');
  });

  it("keeps the user menu and log out in the mobile header", () => {
    auth.signedIn = true;
    const html = renderLayout("/");

    expect(html).toContain('aria-label="User menu for Ada Lovelace"');
    expect(html).toContain("ada@example.test");
    expect(html).toContain("Log out");
  });

  it("renders the external GitHub link after Graph in desktop sidebar and mobile navigation", () => {
    const html = renderLayout("/graph");
    const githubLinks = html.match(
      /<a [^>]*href="https:\/\/github\.com\/ferrisbuild"[^>]*>/g,
    );
    expect(githubLinks).toHaveLength(2);
    for (const tag of githubLinks ?? []) {
      expect(tag).toContain('target="_blank"');
      expect(tag).toContain('rel="noopener noreferrer"');
      expect(tag).not.toContain('aria-current="page"');
    }

    const mobileSplit = html.indexOf('aria-label="Mobile navigation"');
    expect(mobileSplit).toBeGreaterThan(-1);
    const desktopHtml = html.slice(0, mobileSplit);
    const mobileHtml = html.slice(mobileSplit);

    expect(desktopHtml.indexOf("<span>Graph</span>")).toBeGreaterThan(-1);
    expect(desktopHtml.indexOf("<span>GitHub</span>")).toBeGreaterThan(
      desktopHtml.indexOf("<span>Graph</span>"),
    );
    expect(mobileHtml.indexOf("<span>Graph</span>")).toBeGreaterThan(-1);
    expect(mobileHtml.indexOf("<span>GitHub</span>")).toBeGreaterThan(
      mobileHtml.indexOf("<span>Graph</span>"),
    );
  });

  it("keeps the external GitHub link visible in anonymous public mode", () => {
    auth.anonymous = true;
    const html = renderLayout("/");

    expect(html).not.toContain("<span>Workers</span>");
    expect(html).not.toContain("<span>Externals</span>");
    const githubLinks = html.match(
      /<a [^>]*href="https:\/\/github\.com\/ferrisbuild"[^>]*>/g,
    );
    expect(githubLinks).toHaveLength(2);
    expect(html.indexOf("<span>GitHub</span>")).toBeGreaterThan(
      html.indexOf("<span>Graph</span>"),
    );
  });
});
