/** @vitest-environment jsdom */

import { cleanup, render } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ThemeProvider } from "@/components/theme";
import GraphCanvas from "./GraphCanvas";

const backgroundProps = vi.fn();

vi.mock("@xyflow/react", () => ({
  Background: (props: Record<string, unknown>) => {
    backgroundProps(props);
    return <div data-testid="rf-bg" />;
  },
  BackgroundVariant: { Dots: "dots" },
  Controls: () => null,
  MiniMap: () => null,
  Panel: ({ children }: { children?: React.ReactNode }) => <div>{children}</div>,
  ReactFlow: ({ children }: { children?: React.ReactNode }) => (
    <div data-testid="rf-root">{children}</div>
  ),
  ReactFlowProvider: ({ children }: { children?: React.ReactNode }) => (
    <>{children}</>
  ),
  useReactFlow: () => ({ fitView: vi.fn() }),
}));

function stubMatchMedia(dark: boolean) {
  vi.stubGlobal(
    "matchMedia",
    vi.fn().mockImplementation((query: string) => ({
      matches: dark && query === "(prefers-color-scheme: dark)",
      media: query,
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
    })),
  );
}

describe("GraphCanvas theme wiring", () => {
  beforeEach(() => {
    localStorage.clear();
    document.documentElement.className = "";
    document.documentElement.style.colorScheme = "";
    stubMatchMedia(true);
  });

  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    vi.unstubAllGlobals();
  });

  it("syncs document colorScheme for Light/Dark mode and binds Background to var(--background)", () => {
    localStorage.setItem("ferrisbuild-theme", "light");
    const { unmount } = render(
      <ThemeProvider>
        <GraphCanvas
          view="targets"
          focus={null}
          items={[]}
          total={0}
          offset={0}
          pageSize={50}
          direction="deps"
          externalHidden={false}
          loading={false}
          onSelectNode={() => {}}
          onPrevPage={() => {}}
          onNextPage={() => {}}
        />
      </ThemeProvider>,
    );

    expect(document.documentElement.classList.contains("dark")).toBe(false);
    expect(document.documentElement.style.colorScheme).toBe("light");
    expect(backgroundProps).toHaveBeenCalledWith(
      expect.objectContaining({
        bgColor: "var(--background)",
        color: "var(--border)",
      }),
    );
    unmount();

    localStorage.setItem("ferrisbuild-theme", "dark");
    render(
      <ThemeProvider>
        <GraphCanvas
          view="targets"
          focus={null}
          items={[]}
          total={0}
          offset={0}
          pageSize={50}
          direction="deps"
          externalHidden={false}
          loading={false}
          onSelectNode={() => {}}
          onPrevPage={() => {}}
          onNextPage={() => {}}
        />
      </ThemeProvider>,
    );

    expect(document.documentElement.classList.contains("dark")).toBe(true);
    expect(document.documentElement.style.colorScheme).toBe("dark");
  });
});
