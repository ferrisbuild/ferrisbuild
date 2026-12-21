/** @vitest-environment jsdom */

import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { login } from "@/auth/oidc";
import { useLiveBuild } from "@/hooks/useLive";
import BuildDetail from "./BuildDetail";

const session = vi.hoisted(() => ({ anonymous: true, signsIn: true }));

vi.mock("@/auth/oidc", () => ({
  isAnonymousPublic: () => session.anonymous,
  get signsIn() {
    return session.signsIn;
  },
  login: vi.fn(),
}));
vi.mock("@/hooks/useLive", () => ({
  useAnonymousPolling: vi.fn(),
  useLiveBuild: vi.fn(),
  useLiveBuilds: vi.fn(),
}));
vi.mock("./build/InputsTab", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./build/InputsTab")>();
  return { ...actual, useBuildInputs: () => ({ inputs: null, error: null }) };
});

function missingBuild() {
  vi.mocked(useLiveBuild).mockReturnValue({
    build: null,
    targets: [],
    events: [],
    failures: [],
    log: "",
    loading: false,
    error: "Request failed with status code 404",
    notFound: true,
    refreshSummary: vi.fn(),
    refreshFinal: vi.fn(),
  });
}

function renderDetail() {
  return render(
    <MemoryRouter initialEntries={["/builds/00000000-0000-0000-0000-000000000001"]}>
      <Routes>
        <Route path="/builds/:id" element={<BuildDetail />} />
      </Routes>
    </MemoryRouter>,
  );
}

describe("build detail of a build the caller cannot see", () => {
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
    session.anonymous = true;
    session.signsIn = true;
  });

  it("asks an anonymous visitor to sign in instead of showing the raw 404", () => {
    missingBuild();
    renderDetail();

    expect(screen.queryByText(/status code 404/)).toBeNull();
    expect(
      screen.getByText("This build is private or does not exist."),
    ).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Sign in" }));
    expect(login).toHaveBeenCalledOnce();
  });

  it("shows no sign-in button on a public host that cannot sign in", () => {
    session.signsIn = false;
    missingBuild();
    renderDetail();

    expect(
      screen.getByText("This build is private or does not exist."),
    ).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Sign in" })).toBeNull();
  });

  it("tells a signed-in user the build does not exist", () => {
    session.anonymous = false;
    missingBuild();
    renderDetail();

    expect(screen.queryByText(/status code 404/)).toBeNull();
    expect(screen.getByText("Build not found.")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Sign in" })).toBeNull();
  });
});
