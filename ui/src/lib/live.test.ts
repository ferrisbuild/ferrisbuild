/** @vitest-environment jsdom */

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { BUILD_SUBSCRIBE_RETRY_DELAYS_MS, LiveClient } from "./live";

let anonymous = false;

vi.mock("../auth/oidc", () => ({
  freshToken: async () => "test-token",
  isAnonymousPublic: () => anonymous,
}));

class FakeWebSocket {
  static readonly OPEN = 1;
  static readonly CLOSED = 3;
  static instances: FakeWebSocket[] = [];

  readyState = 0;
  sent: string[] = [];
  onopen: (() => void) | null = null;
  onclose: (() => void) | null = null;
  onerror: (() => void) | null = null;
  onmessage: ((event: { data: string }) => void) | null = null;

  constructor(public readonly url: string) {
    FakeWebSocket.instances.push(this);
  }

  send(payload: string) {
    this.sent.push(payload);
  }

  close() {
    this.readyState = FakeWebSocket.CLOSED;
    this.onclose?.();
  }

  emitOpen() {
    this.readyState = FakeWebSocket.OPEN;
    this.onopen?.();
  }

  emitMessage(data: unknown) {
    this.onmessage?.({ data: JSON.stringify(data) });
  }
}

async function flushMicrotasks() {
  await Promise.resolve();
  await Promise.resolve();
}

describe("LiveClient", () => {
  beforeEach(() => {
    anonymous = false;
    FakeWebSocket.instances = [];
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeWebSocket);
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.clearAllMocks();
  });

  it("never opens a WebSocket in anonymous public mode", async () => {
    anonymous = true;
    const client = new LiveClient();
    const unsubscribe = client.subscribe({ build: { id: "inv-1" } }, () => {});
    await flushMicrotasks();
    expect(FakeWebSocket.instances).toHaveLength(0);
    unsubscribe();
  });

  it("retries Topic::Build subscription on transient standby not found error with bounded attempts", async () => {
    const client = new LiveClient();
    const unsubscribe = client.subscribe({ build: { id: "inv-lag" } }, () => {});
    await flushMicrotasks();
    expect(FakeWebSocket.instances).toHaveLength(1);
    const socket = FakeWebSocket.instances[0];
    socket.emitOpen();

    expect(socket.sent).toHaveLength(1);
    expect(JSON.parse(socket.sent[0])).toEqual({
      subscribe: { build: { id: "inv-lag" } },
    });

    for (let i = 0; i < BUILD_SUBSCRIBE_RETRY_DELAYS_MS.length; i++) {
      socket.emitMessage({ type: "error", message: "not found" });
      vi.advanceTimersByTime(BUILD_SUBSCRIBE_RETRY_DELAYS_MS[i] - 1);
      expect(socket.sent).toHaveLength(i + 1);
      vi.advanceTimersByTime(1);
      expect(socket.sent).toHaveLength(i + 2);
    }

    socket.emitMessage({ type: "error", message: "not found" });
    vi.advanceTimersByTime(60_000);
    expect(socket.sent).toHaveLength(1 + BUILD_SUBSCRIBE_RETRY_DELAYS_MS.length);
    unsubscribe();
  });

  it("cancels pending standby retries once a build event arrives", async () => {
    const client = new LiveClient();
    const received: { type: string }[] = [];
    const unsubscribe = client.subscribe({ build: { id: "inv-ok" } }, (ev) => {
      received.push(ev);
    });
    await flushMicrotasks();
    const socket = FakeWebSocket.instances[0];
    socket.emitOpen();
    expect(socket.sent).toHaveLength(1);

    socket.emitMessage({ type: "error", message: "not found" });
    socket.emitMessage({
      type: "graph_delta",
      invocation_id: "inv-ok",
      seq: 3,
      deltas: [],
    });
    vi.advanceTimersByTime(10_000);
    expect(socket.sent).toHaveLength(1);
    expect(received.map((ev) => ev.type)).toEqual(["error", "graph_delta"]);

    socket.emitMessage({ type: "error", message: "not found" });
    vi.advanceTimersByTime(10_000);
    expect(socket.sent).toHaveLength(1);
    unsubscribe();
  });
});
