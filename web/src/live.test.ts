import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";
import { connectLive, type Check, type Link } from "./live";
import type { Status } from "./types";

/** An EventSource the test drives by hand. */
class FakeSource {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSED = 2;
  static all: FakeSource[] = [];
  readyState = FakeSource.CONNECTING;
  onerror: (() => void) | null = null;
  private listeners: ((e: { data: string }) => void)[] = [];
  constructor(readonly url: string) {
    FakeSource.all.push(this);
  }
  addEventListener(_type: string, fn: (e: { data: string }) => void) {
    this.listeners.push(fn);
  }
  close() {
    this.readyState = FakeSource.CLOSED;
  }
  emit(status: Partial<Status>) {
    this.readyState = FakeSource.OPEN;
    const data = JSON.stringify({ now: 1, hosts: [], probe_secs: 5, ...status });
    for (const fn of this.listeners) fn({ data });
  }
  /** What a browser does when the response is not a 200 event stream. */
  failWithHttpError() {
    this.readyState = FakeSource.CLOSED;
    this.onerror?.();
  }
  /** What a browser does after a network error: it retries by itself. */
  failWithNetworkError() {
    this.readyState = FakeSource.CONNECTING;
    this.onerror?.();
  }
}

const latest = () => FakeSource.all[FakeSource.all.length - 1];

function start(check: () => Promise<Check> = async () => "ok") {
  const links: Link[] = [];
  const statuses: Status[] = [];
  const live = connectLive({
    url: () => "/api/events?token=t",
    check,
    onStatus: (s) => statuses.push(s),
    onLink: (l) => links.push(l),
    EventSource: FakeSource as unknown as typeof EventSource,
  });
  return { live, links, statuses };
}

beforeEach(() => {
  FakeSource.all = [];
  vi.useFakeTimers();
});
afterEach(() => vi.useRealTimers());

describe("connectLive", () => {
  it("reopens the stream after an HTTP error, such as a proxy's 502 during a restart", async () => {
    const { links, statuses } = start();
    latest().emit({ now: 10 });
    expect(links.at(-1)).toBe("live");

    latest().failWithHttpError();
    expect(links.at(-1)).toBe("down");
    expect(FakeSource.all).toHaveLength(1);

    await vi.advanceTimersByTimeAsync(1000);
    expect(FakeSource.all).toHaveLength(2);
    latest().emit({ now: 20 });
    expect(links.at(-1)).toBe("live");
    expect(statuses.map((s) => s.now)).toEqual([10, 20]);
  });

  it("backs off while the coordinator stays down, and resets once it answers", async () => {
    let check: Check = "down";
    start(async () => check);
    latest().failWithHttpError();
    await vi.advanceTimersByTimeAsync(1000); // check fails, next try in 2 s
    await vi.advanceTimersByTimeAsync(1999);
    expect(FakeSource.all).toHaveLength(1);
    check = "ok";
    await vi.advanceTimersByTimeAsync(1);
    expect(FakeSource.all).toHaveLength(2);
    latest().emit({});
    latest().failWithHttpError();
    await vi.advanceTimersByTimeAsync(1000);
    expect(FakeSource.all).toHaveLength(3);
  });

  it("leaves network errors to the browser's own retry", async () => {
    const { links } = start();
    latest().emit({});
    latest().failWithNetworkError();
    expect(links.at(-1)).toBe("down");
    await vi.advanceTimersByTimeAsync(5000);
    expect(FakeSource.all).toHaveLength(1);
    latest().emit({});
    expect(links.at(-1)).toBe("live");
  });

  it("reopens a stream that goes silent for four probe intervals", async () => {
    start();
    latest().emit({ probe_secs: 10 });
    await vi.advanceTimersByTimeAsync(39_999);
    expect(FakeSource.all).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(FakeSource.all[0].readyState).toBe(FakeSource.CLOSED);
    await vi.advanceTimersByTimeAsync(1000);
    expect(FakeSource.all).toHaveLength(2);
  });

  it("stops and asks for the token when the coordinator refuses it", async () => {
    const { live, links } = start(async () => "unauthorized");
    latest().failWithHttpError();
    await vi.advanceTimersByTimeAsync(1000);
    expect(links.at(-1)).toBe("unauthorized");
    await vi.advanceTimersByTimeAsync(60_000);
    expect(FakeSource.all).toHaveLength(1);
    live.retry();
    expect(FakeSource.all).toHaveLength(2);
  });

  it("ignores events from a stream it replaced", async () => {
    const { live, statuses } = start();
    const old = latest();
    live.retry();
    old.emit({ now: 99 });
    expect(statuses).toHaveLength(0);
  });
});
