import type { ComponentType } from "preact";
import { useEffect, useRef, useState } from "preact/hooks";
import { check, getJson, getToken, post, setToken, withToken } from "./api";
import { dur } from "./format";
import { merge, record, type History } from "./history";
import { Hosts } from "./hosts";
import { connectLive, type Link, type Live } from "./live";
import type { GpuHistory, Status } from "./types";
import { Work } from "./work";

type Theme = "auto" | "light" | "dark";
type ShellProps = { host: string; onClose: () => void };

function initialTheme(): Theme {
  try {
    const t = localStorage.getItem("gpuq-theme");
    return t === "light" || t === "dark" ? t : "auto";
  } catch {
    return "auto";
  }
}

function applyTheme(t: Theme) {
  if (t === "auto") delete document.documentElement.dataset.theme;
  else document.documentElement.dataset.theme = t;
  try {
    localStorage.setItem("gpuq-theme", t);
  } catch {
    // Storage may be blocked; the choice lasts for this page.
  }
}

export function App() {
  const [status, setStatus] = useState<Status | null>(null);
  const [link, setLink] = useState<Link>(getToken() ? "connecting" : "unauthorized");
  const [lastAt, setLastAt] = useState(0);
  const [, setTick] = useState(0);
  const [error, setError] = useState<string | null>(null);
  const [theme, setTheme] = useState<Theme>(initialTheme);
  const [shell, setShell] = useState<{ host: string; Panel: ComponentType<ShellProps> } | null>(
    null,
  );
  const history = useRef<History>(new Map());
  const live = useRef<Live | null>(null);
  const lastStatus = useRef<Status | null>(null);
  const lastAtRef = useRef(0);
  lastAtRef.current = lastAt;

  useEffect(() => applyTheme(theme), [theme]);

  useEffect(() => {
    let wasLive = false;
    const loadHistory = async () => {
      const list = await getJson<GpuHistory[]>("/api/history");
      if (!list) return;
      history.current = merge(history.current, list);
      if (lastStatus.current) record(history.current, lastStatus.current);
      setTick((n) => n + 1);
    };
    const l = connectLive({
      url: () => withToken("/api/events"),
      check,
      onLink: (k) => {
        setLink(k);
        // Reload the history after every gap in the stream.
        if (k === "live" && !wasLive) void loadHistory();
        wasLive = k === "live";
      },
      onStatus: (st) => {
        lastStatus.current = st;
        record(history.current, st);
        setStatus(st);
        setLastAt(Date.now());
      },
    });
    live.current = l;
    // A sleeping laptop or a backgrounded phone tab may hold a dead stream.
    const wake = () => {
      if (document.visibilityState === "visible" && Date.now() - lastAtRef.current > 10_000)
        l.retry();
    };
    document.addEventListener("visibilitychange", wake);
    window.addEventListener("online", wake);
    return () => {
      l.close();
      document.removeEventListener("visibilitychange", wake);
      window.removeEventListener("online", wake);
    };
  }, []);

  // While the stream is down, keep the "updated … ago" text moving.
  useEffect(() => {
    if (link === "live") return;
    const t = setInterval(() => setTick((n) => n + 1), 1000);
    return () => clearInterval(t);
  }, [link]);

  useEffect(() => {
    if (!error) return;
    const t = setTimeout(() => setError(null), 8000);
    return () => clearTimeout(t);
  }, [error]);

  const act = async (path: string, body?: unknown) => {
    const e = await post(path, body);
    if (e) setError(e);
  };

  const openShell = async (host: string) => {
    const m = await import("./shell");
    setShell({ host, Panel: m.ShellPanel });
  };

  const live_ = link === "live";
  return (
    <>
      <header class="top">
        <h1>gpuq</h1>
        <span class={`dot ${link}`} />
        {link === "unauthorized" ? (
          <TokenForm
            onSave={(t) => {
              setToken(t);
              live.current?.retry();
            }}
          />
        ) : !live_ && status ? (
          <span class="warn small">
            {link === "connecting" ? "connecting" : "reconnecting"} · updated{" "}
            {dur((Date.now() - lastAt) / 1000)} ago
          </span>
        ) : null}
        <span class="grow" />
        {error && <span class="err small">{error}</span>}
        {status && (
          <span class="counts small">
            <b>{status.active.length}</b> running · <b>{status.queue.length}</b> queued
          </span>
        )}
        <button
          class="ghost"
          title={`Theme: ${theme}`}
          onClick={() => setTheme(theme === "auto" ? "light" : theme === "light" ? "dark" : "auto")}
        >
          {theme === "auto" ? "◐" : theme === "light" ? "○" : "●"}
        </button>
      </header>
      {status && (
        <main class={live_ ? "" : "stale"}>
          <Hosts st={status} history={history.current} onShell={openShell} />
          <Work st={status} act={act} />
        </main>
      )}
      {shell && <shell.Panel host={shell.host} onClose={() => setShell(null)} />}
    </>
  );
}

function TokenForm({ onSave }: { onSave: (t: string) => void }) {
  const [v, setV] = useState("");
  return (
    <form
      class="token"
      onSubmit={(e) => {
        e.preventDefault();
        if (v.trim()) onSave(v);
      }}
    >
      <input
        type="password"
        placeholder="token from gpuq url"
        value={v}
        onInput={(e) => setV(e.currentTarget.value)}
        autocomplete="off"
      />
      <button type="submit">Save</button>
    </form>
  );
}
