import type { Check } from "./live";
import { initToken, saveToken } from "./token";

let token = initToken();

export const getToken = () => token;

export function setToken(t: string) {
  token = t.trim();
  saveToken(token);
}

export const authHeaders = (): Record<string, string> =>
  token ? { authorization: `Bearer ${token}` } : {};

/** Appends the token for requests that cannot set headers. */
export const withToken = (path: string) =>
  token ? `${path}${path.includes("?") ? "&" : "?"}token=${encodeURIComponent(token)}` : path;

export async function check(): Promise<Check> {
  try {
    const r = await fetch("/api/status", { headers: authHeaders() });
    if (r.status === 401) return "unauthorized";
    return r.ok ? "ok" : "down";
  } catch {
    return "down";
  }
}

export async function getJson<T>(path: string): Promise<T | null> {
  try {
    const r = await fetch(path, { headers: authHeaders() });
    return r.ok ? ((await r.json()) as T) : null;
  } catch {
    return null;
  }
}

/** Posts a write; returns an error message, or null on success. */
export async function post(path: string, body: unknown = {}): Promise<string | null> {
  try {
    const r = await fetch(path, {
      method: "POST",
      headers: { "content-type": "application/json", ...authHeaders() },
      body: JSON.stringify(body),
    });
    if (r.ok) return null;
    if (r.status === 401) return "The token is missing or wrong.";
    const e = (await r.json().catch(() => ({}))) as { error?: string };
    return e.error ?? r.statusText;
  } catch (e) {
    return String(e);
  }
}
