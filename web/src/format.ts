export function dur(s: number): string {
  s = Math.max(0, Math.round(s));
  if (s < 60) return `${s}s`;
  if (s < 3600) return `${Math.floor(s / 60)}m`;
  if (s < 86400)
    return `${Math.floor(s / 3600)}h${String(Math.floor((s % 3600) / 60)).padStart(2, "0")}m`;
  return `${Math.floor(s / 86400)}d${Math.floor((s % 86400) / 3600)}h`;
}

export const gib = (mib: number) => (mib / 1024).toFixed(1);

/** "NVIDIA GeForce RTX 5090" → "RTX 5090". */
export const shortGpu = (name: string) => name.replace(/^NVIDIA\s+(GeForce\s+)?/, "");
