import type { GpuHistory, Sample, Status } from "./types";

/** Readings kept per GPU, as many as the coordinator keeps. */
export const KEEP = 360;

/** Recent readings by `host/uuid`, oldest first. */
export type History = Map<string, Sample[]>;

export const key = (host: string, uuid: string) => `${host}/${uuid}`;

/** Builds the history from `/api/history`. */
export function fromApi(list: GpuHistory[]): History {
  return merge(new Map(), list);
}

/**
 * Adds `/api/history` to what the page already has. The coordinator keeps
 * its history in memory, so after a restart the page's older readings stay.
 */
export function merge(history: History, list: GpuHistory[]): History {
  const out: History = new Map(history);
  for (const h of list) {
    const k = key(h.host, h.uuid);
    const first = h.samples[0]?.at ?? Infinity;
    const older = (history.get(k) ?? []).filter((s) => s.at < first);
    out.set(k, [...older, ...h.samples].slice(-KEEP));
  }
  return out;
}

/**
 * Appends the readings in `status` that are newer than the last one kept.
 * Returns true if anything was added.
 */
export function record(history: History, status: Status): boolean {
  let added = false;
  for (const h of status.hosts) {
    if (h.seen_at === null || h.error) continue;
    for (const g of h.gpus) {
      const k = key(h.name, g.uuid);
      const samples = history.get(k) ?? [];
      const last = samples[samples.length - 1];
      if (last && last.at >= h.seen_at) continue;
      samples.push({
        at: h.seen_at,
        util_pct: g.util_pct,
        mem_used_mib: g.mem_used_mib,
        power_w: g.power_w,
      });
      if (samples.length > KEEP) samples.splice(0, samples.length - KEEP);
      history.set(k, samples);
      added = true;
    }
  }
  return added;
}

/** True when a host's last probe is older than the coordinator allows. */
export function isStale(seenAt: number | null, now: number, probeSecs: number): boolean {
  return seenAt === null || now - seenAt > 3 * Math.max(1, probeSecs);
}
