import { describe, expect, it } from "vite-plus/test";
import { KEEP, fromApi, isStale, key, merge, record } from "./history";
import type { HostStatus, Status } from "./types";

function status(seenAt: number, util: number, error: string | null = null): Status {
  const host: HostStatus = {
    name: "box",
    tags: [],
    seen_at: seenAt,
    error,
    holders: [],
    gpus: [
      {
        index: 0,
        uuid: "GPU-1",
        name: "GPU",
        cap: "sm_120",
        mem_total_mib: 1000,
        mem_used_mib: 10,
        util_pct: util,
        power_w: 50,
        procs: [],
      },
    ],
  };
  return {
    now: seenAt,
    hosts: [host],
    queue: [],
    active: [],
    recent: [],
    probe_secs: 5,
    shell: false,
  };
}

describe("history", () => {
  it("adds one reading per probe, after what the API returned", () => {
    const h = fromApi([
      {
        host: "box",
        uuid: "GPU-1",
        samples: [{ at: 100, util_pct: 1, mem_used_mib: 1, power_w: 1 }],
      },
    ]);
    expect(record(h, status(100, 5))).toBe(false); // already known
    expect(record(h, status(105, 7))).toBe(true);
    expect(record(h, status(105, 7))).toBe(false); // the same probe, sent twice
    expect(h.get(key("box", "GPU-1"))!.map((s) => s.util_pct)).toEqual([1, 7]);
  });

  it("skips hosts whose last probe failed and caps the length", () => {
    const h = fromApi([]);
    expect(record(h, status(1, 1, "unreachable"))).toBe(false);
    for (let t = 1; t <= KEEP + 10; t++) record(h, status(t, t));
    const samples = h.get(key("box", "GPU-1"))!;
    expect(samples).toHaveLength(KEEP);
    expect(samples[0].at).toBe(11);
  });

  it("keeps the page's older readings when the coordinator restarts", () => {
    const h = fromApi([]);
    record(h, status(100, 1));
    record(h, status(105, 2));
    const sample = { at: 110, util_pct: 3, mem_used_mib: 1, power_w: 1 };
    const merged = merge(h, [{ host: "box", uuid: "GPU-1", samples: [sample] }]);
    expect(merged.get(key("box", "GPU-1"))!.map((s) => s.at)).toEqual([100, 105, 110]);
  });

  it("marks a host stale after three probe intervals", () => {
    expect(isStale(100, 115, 5)).toBe(false);
    expect(isStale(100, 116, 5)).toBe(true);
    expect(isStale(null, 0, 5)).toBe(true);
  });
});
