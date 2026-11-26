import type { Status } from "./types";

/** How the page's link to the coordinator stands. */
export type Link = "connecting" | "live" | "down" | "unauthorized";

/** What a plain `GET /api/status` says about the coordinator. */
export type Check = "ok" | "unauthorized" | "down";

export interface LiveOptions {
  /** The event stream's URL, with the token. */
  url: () => string;
  /** Asks the coordinator directly, since a failed stream doesn't say why. */
  check: () => Promise<Check>;
  onStatus: (status: Status) => void;
  onLink: (link: Link) => void;
  EventSource?: typeof EventSource;
  setTimeout?: (fn: () => void, ms: number) => unknown;
  clearTimeout?: (handle: unknown) => void;
}

export interface Live {
  /** Reconnects now, for example after a new token or a wake from sleep. */
  retry(): void;
  close(): void;
}

const MAX_BACKOFF_MS = 15_000;
const MIN_SILENCE_MS = 20_000;

/**
 * Keeps an event stream open to `/api/events`.
 *
 * `EventSource` retries by itself only after a network error. After an HTTP
 * error, such as the 502 Tailscale Serve answers while the coordinator
 * restarts, or a 401 after a token change, it closes for good and the page
 * would keep showing the last numbers. This reopens the stream with backoff
 * in that case, and also when no event arrives for several probe intervals.
 */
export function connectLive(opts: LiveOptions): Live {
  const ES = opts.EventSource ?? EventSource;
  const later = opts.setTimeout ?? ((fn, ms) => setTimeout(fn, ms));
  const cancel = opts.clearTimeout ?? ((h) => clearTimeout(h as number));
  let source: EventSource | null = null;
  let retryTimer: unknown = null;
  let silenceTimer: unknown = null;
  let failures = 0;
  let silenceMs = MIN_SILENCE_MS;
  let closed = false;

  const clearTimers = () => {
    if (retryTimer !== null) cancel(retryTimer);
    if (silenceTimer !== null) cancel(silenceTimer);
    retryTimer = silenceTimer = null;
  };

  const drop = () => {
    source?.close();
    source = null;
    clearTimers();
  };

  const armSilence = () => {
    if (silenceTimer !== null) cancel(silenceTimer);
    silenceTimer = later(() => {
      silenceTimer = null;
      reconnect();
    }, silenceMs);
  };

  const open = () => {
    drop();
    if (closed) return;
    opts.onLink("connecting");
    const es = new ES(opts.url());
    source = es;
    armSilence();
    es.addEventListener("status", (e) => {
      if (source !== es) return;
      failures = 0;
      const status = JSON.parse((e as MessageEvent<string>).data) as Status;
      silenceMs = Math.max(MIN_SILENCE_MS, 4 * status.probe_secs * 1000);
      armSilence();
      opts.onLink("live");
      opts.onStatus(status);
    });
    es.onerror = () => {
      if (source !== es) return;
      if (es.readyState === ES.CLOSED) reconnect();
      else opts.onLink("down"); // the browser is retrying on its own
    };
  };

  /** Drops the stream and opens a new one after a growing pause. */
  const reconnect = () => {
    drop();
    if (closed) return;
    opts.onLink("down");
    const delay = Math.min(1000 * 2 ** failures, MAX_BACKOFF_MS);
    failures += 1;
    retryTimer = later(async () => {
      retryTimer = null;
      const check = await opts.check();
      if (closed) return;
      if (check === "unauthorized") {
        opts.onLink("unauthorized");
      } else if (check === "down") {
        reconnect();
      } else {
        open();
      }
    }, delay);
  };

  open();
  return {
    retry() {
      failures = 0;
      open();
    },
    close() {
      closed = true;
      drop();
    },
  };
}
