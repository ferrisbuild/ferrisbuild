import type { LiveEvent, LiveTopic } from "../types";
import { freshToken, isAnonymousPublic } from "../auth/oidc";

type Handler = (event: LiveEvent) => void;
type StatusHandler = (status: LiveStatus) => void;
export type LiveStatus = "connecting" | "live" | "reconnecting";

const MAX_BACKOFF_MS = 15_000;

/** Bounded retry delays for `Topic::Build` `"not found"` errors during standby journal lag. */
export const BUILD_SUBSCRIBE_RETRY_DELAYS_MS = [500, 1000, 2000, 4000, 4000];

function topicKey(topic: LiveTopic) {
  return typeof topic === "string" ? topic : `build:${topic.build.id}`;
}

function eventBuildId(event: LiveEvent): string | null {
  switch (event.type) {
    case "build_updated":
      return event.build.invocation_id;
    case "target_completed":
    case "targets_updated":
    case "log_appended":
    case "action_failed":
    case "graph_delta":
      return event.invocation_id;
    default:
      return null;
  }
}

interface BuildRetryState {
  attempts: number;
  confirmed: boolean;
  timer: ReturnType<typeof setTimeout> | null;
}

/**
 * One WebSocket per tab, multiplexing topic subscriptions. On reconnect it
 * resubscribes and emits a `resync` so hooks refetch their REST snapshot.
 * Build subscriptions rejected with `"not found"` during standby journal lag
 * retry with a short bounded backoff.
 */
export class LiveClient {
  private socket: WebSocket | null = null;
  private connecting = false;
  private handlers = new Map<string, { topic: LiveTopic; fns: Set<Handler> }>();
  private buildRetries = new Map<string, BuildRetryState>();
  private statusHandlers = new Set<StatusHandler>();
  private backoff = 500;
  private timer: ReturnType<typeof setTimeout> | null = null;
  status: LiveStatus = "connecting";

  private async url() {
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const fresh = await freshToken();
    const token = fresh ? `?token=${encodeURIComponent(fresh)}` : "";
    return `${proto}//${location.host}/api/ws${token}`;
  }

  private setStatus(status: LiveStatus) {
    this.status = status;
    this.statusHandlers.forEach((fn) => fn(status));
  }

  private clearBuildRetry(key: string) {
    const state = this.buildRetries.get(key);
    if (state?.timer) clearTimeout(state.timer);
    this.buildRetries.delete(key);
  }

  private clearAllBuildRetries() {
    this.buildRetries.forEach((state) => {
      if (state.timer) clearTimeout(state.timer);
    });
    this.buildRetries.clear();
  }

  private resetBuildRetriesForReconnect() {
    this.clearAllBuildRetries();
    this.handlers.forEach(({ topic }, key) => {
      if (typeof topic !== "string") {
        this.buildRetries.set(key, {
          attempts: 0,
          confirmed: false,
          timer: null,
        });
      }
    });
  }

  private handleNotFoundError() {
    this.handlers.forEach(({ topic }, key) => {
      if (typeof topic === "string") return;
      const state = this.buildRetries.get(key) ?? {
        attempts: 0,
        confirmed: false,
        timer: null,
      };
      this.buildRetries.set(key, state);
      if (
        state.confirmed ||
        state.timer !== null ||
        state.attempts >= BUILD_SUBSCRIBE_RETRY_DELAYS_MS.length
      ) {
        return;
      }
      const delay = BUILD_SUBSCRIBE_RETRY_DELAYS_MS[state.attempts];
      state.attempts += 1;
      state.timer = setTimeout(() => {
        const current = this.buildRetries.get(key);
        if (current) current.timer = null;
        if (!this.handlers.has(key)) return;
        this.send({ subscribe: topic });
      }, delay);
    });
  }

  /**
   * Called when the current socket dies or the token fetch fails. A socket
   * closed on purpose (no subscriptions left) is detached first, so its late
   * `close` never clears a newer socket nor counts as a reconnect.
   */
  private scheduleReconnect() {
    this.socket = null;
    this.connecting = false;
    this.clearAllBuildRetries();
    if (this.handlers.size === 0) return;
    this.setStatus("reconnecting");
    this.timer = setTimeout(() => this.connect(), this.backoff);
    this.backoff = Math.min(this.backoff * 2, MAX_BACKOFF_MS);
  }

  private connect() {
    if (
      isAnonymousPublic() ||
      this.socket ||
      this.connecting ||
      this.handlers.size === 0
    ) {
      return;
    }
    this.connecting = true;
    this.url()
      .then((url) => {
        if (this.handlers.size === 0) {
          this.connecting = false;
          return;
        }
        const socket = new WebSocket(url);
        this.socket = socket;
        socket.onopen = () => {
          if (this.socket !== socket) return;
          this.connecting = false;
          const wasReconnect = this.backoff > 500;
          this.backoff = 500;
          this.setStatus("live");
          this.resetBuildRetriesForReconnect();
          this.handlers.forEach(({ topic }) => this.send({ subscribe: topic }));
          if (wasReconnect) this.dispatch({ type: "resync" });
        };
        socket.onmessage = (msg) => {
          if (this.socket !== socket) return;
          try {
            const event = JSON.parse(msg.data as string) as LiveEvent;
            const buildId = eventBuildId(event);
            if (buildId) {
              const key = `build:${buildId}`;
              const state = this.buildRetries.get(key);
              if (state) {
                if (state.timer) clearTimeout(state.timer);
                state.timer = null;
                state.attempts = 0;
                state.confirmed = true;
              }
            }
            if (event.type === "error" && event.message === "not found") {
              this.handleNotFoundError();
            }
            this.dispatch(event);
          } catch {
            return;
          }
        };
        socket.onclose = () => {
          if (this.socket === socket) this.scheduleReconnect();
        };
        socket.onerror = () => socket.close();
      })
      .catch(() => this.scheduleReconnect());
  }

  private send(payload: unknown) {
    if (this.socket?.readyState === WebSocket.OPEN) {
      this.socket.send(JSON.stringify(payload));
    }
  }

  private dispatch(event: LiveEvent) {
    this.handlers.forEach(({ fns }) => fns.forEach((fn) => fn(event)));
  }

  subscribe(topic: LiveTopic, handler: Handler): () => void {
    const key = topicKey(topic);
    let entry = this.handlers.get(key);
    if (!entry) {
      entry = { topic, fns: new Set() };
      this.handlers.set(key, entry);
      if (typeof topic !== "string") {
        this.buildRetries.set(key, {
          attempts: 0,
          confirmed: false,
          timer: null,
        });
      }
      this.send({ subscribe: topic });
    }
    entry.fns.add(handler);
    this.connect();
    return () => {
      const current = this.handlers.get(key);
      if (!current) return;
      current.fns.delete(handler);
      if (current.fns.size === 0) {
        this.handlers.delete(key);
        this.clearBuildRetry(key);
        this.send({ unsubscribe: topic });
        if (this.handlers.size === 0) {
          if (this.timer) clearTimeout(this.timer);
          this.timer = null;
          this.clearAllBuildRetries();
          const socket = this.socket;
          if (socket) {
            this.socket = null;
            this.connecting = false;
            socket.onopen = null;
            socket.onmessage = null;
            socket.onclose = null;
            socket.onerror = null;
            socket.close();
          }
        }
      }
    };
  }

  onStatus(handler: StatusHandler): () => void {
    this.statusHandlers.add(handler);
    handler(this.status);
    return () => {
      this.statusHandlers.delete(handler);
    };
  }
}

export const live = new LiveClient();
