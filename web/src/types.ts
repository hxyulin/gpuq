// Mirrors of the API types in src/model.rs.

export type Kind = "job" | "lease";
export type ItemState =
  | "queued"
  | "starting"
  | "running"
  | "exited"
  | "timed_out"
  | "cancelled"
  | "released"
  | "expired"
  | "lost"
  | "failed";

export interface Requirements {
  caps?: string[];
  min_mem_mib?: number;
  hosts?: string[];
}

export interface Item {
  id: number;
  kind: Kind;
  state: ItemState;
  label: string | null;
  agent: string | null;
  command: string | null;
  cwd: string | null;
  req: Requirements;
  priority: number;
  est_secs: number | null;
  limit_secs: number | null;
  lease_secs: number | null;
  lease_id: number | null;
  submitted_at: number;
  started_at: number | null;
  ended_at: number | null;
  expires_at: number | null;
  host: string | null;
  gpu_index: number | null;
  gpu_uuid: string | null;
  exit_code: number | null;
  error: string | null;
}

export interface QueueEntry extends Item {
  eligible: number;
  unplaceable: boolean;
}

export interface GpuProc {
  pid: number;
  name: string;
  mem_mib: number | null;
}

export interface Gpu {
  index: number;
  uuid: string;
  name: string;
  cap: string;
  mem_total_mib: number;
  mem_used_mib: number;
  util_pct: number | null;
  power_w: number | null;
  procs: GpuProc[];
}

export interface LockHolder {
  pid: number;
  cmd: string;
}

export interface HostStatus {
  name: string;
  tags: string[];
  seen_at: number | null;
  error: string | null;
  holders: LockHolder[];
  gpus: Gpu[];
  removed?: boolean;
}

export interface Status {
  now: number;
  hosts: HostStatus[];
  queue: QueueEntry[];
  active: Item[];
  recent: Item[];
  probe_secs: number;
  shell: boolean;
}

export interface Sample {
  at: number;
  util_pct: number | null;
  mem_used_mib: number;
  power_w: number | null;
}

export interface GpuHistory {
  host: string;
  uuid: string;
  samples: Sample[];
}
