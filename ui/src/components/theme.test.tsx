import { afterEach, describe, expect, it, vi } from "vitest";
import { renderToString } from "react-dom/server";
import {
  ThemeProvider,
  readStoredTheme,
  useTheme,
  writeStoredTheme,
} from "./theme";

function ThemeValue() {
  const { theme } = useTheme();
  return <span>{theme}</span>;
}

function memoryStorage(initial: Record<string, string> = {}) {
  const entries = new Map<string, string>(Object.entries(initial));
  return {
    getItem: (key: string) => entries.get(key) ?? null,
    setItem: (key: string, value: string) => {
      entries.set(key, value);
    },
    removeItem: (key: string) => {
      entries.delete(key);
    },
    snapshot: () => Object.fromEntries(entries),
  };
}

describe("theme storage helpers", () => {
  it("reads ferrisbuild-theme when present", () => {
    const storage = memoryStorage({ "ferrisbuild-theme": "dark" });
    expect(readStoredTheme(storage)).toBe("dark");
  });

  it("falls back to legacy ferrisrbe-theme when ferrisbuild-theme is absent", () => {
    const storage = memoryStorage({ "ferrisrbe-theme": "light" });
    expect(readStoredTheme(storage)).toBe("light");
  });

  it("prefers ferrisbuild-theme over legacy ferrisrbe-theme", () => {
    const storage = memoryStorage({
      "ferrisbuild-theme": "dark",
      "ferrisrbe-theme": "light",
    });
    expect(readStoredTheme(storage)).toBe("dark");
  });

  it("returns system for missing or invalid stored values", () => {
    expect(readStoredTheme(memoryStorage())).toBe("system");
    expect(
      readStoredTheme(memoryStorage({ "ferrisbuild-theme": "invalid" })),
    ).toBe("system");
  });

  it("migrates away from legacy ferrisrbe-theme when writing a theme", () => {
    const storage = memoryStorage({ "ferrisrbe-theme": "dark" });
    writeStoredTheme("light", storage);
    expect(storage.snapshot()).toEqual({ "ferrisbuild-theme": "light" });

    writeStoredTheme("system", storage);
    expect(storage.snapshot()).toEqual({});
  });
});

describe("ThemeProvider storage", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("reads the legacy FerrisRBE theme when no FerrisBuild theme exists", () => {
    vi.stubGlobal("localStorage", memoryStorage({ "ferrisrbe-theme": "dark" }));
    expect(
      renderToString(
        <ThemeProvider>
          <ThemeValue />
        </ThemeProvider>,
      ),
    ).toBe("<span>dark</span>");
  });

  it("prefers the FerrisBuild theme over the legacy value", () => {
    vi.stubGlobal(
      "localStorage",
      memoryStorage({
        "ferrisbuild-theme": "light",
        "ferrisrbe-theme": "dark",
      }),
    );
    expect(
      renderToString(
        <ThemeProvider>
          <ThemeValue />
        </ThemeProvider>,
      ),
    ).toBe("<span>light</span>");
  });
});
