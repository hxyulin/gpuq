import { FitAddon } from "@xterm/addon-fit";
import { Terminal } from "@xterm/xterm";
import "@xterm/xterm/css/xterm.css";
import { useEffect, useRef, useState } from "preact/hooks";
import { withToken } from "./api";

const css = (name: string) =>
  getComputedStyle(document.documentElement).getPropertyValue(name).trim();

/** A terminal on `host` over `/api/shell`. Loaded on first use. */
export function ShellPanel({ host, onClose }: { host: string; onClose: () => void }) {
  const box = useRef<HTMLDivElement>(null);
  const [state, setState] = useState("connecting");

  useEffect(() => {
    const term = new Terminal({
      cursorBlink: true,
      fontFamily: css("--mono"),
      fontSize: 13,
      theme: {
        background: css("--term-bg"),
        foreground: css("--term-fg"),
        cursor: css("--term-fg"),
      },
    });
    const fit = new FitAddon();
    term.loadAddon(fit);
    term.open(box.current!);
    fit.fit();

    const scheme = location.protocol === "https:" ? "wss:" : "ws:";
    const path = withToken(`/api/shell?host=${encodeURIComponent(host)}`);
    const ws = new WebSocket(`${scheme}//${location.host}${path}`);
    ws.binaryType = "arraybuffer";
    const enc = new TextEncoder();
    const sendSize = () => {
      if (ws.readyState === WebSocket.OPEN)
        ws.send(JSON.stringify({ cols: term.cols, rows: term.rows }));
    };
    ws.onopen = () => {
      setState("open");
      sendSize();
      term.focus();
    };
    ws.onmessage = (e) => term.write(new Uint8Array(e.data as ArrayBuffer));
    ws.onclose = (e) => {
      const why = e.reason || (e.code === 1006 ? "refused or dropped" : "closed");
      setState(why);
      term.write(`\r\n\x1b[2m[${why}]\x1b[0m\r\n`);
    };
    const input = term.onData((d) => {
      if (ws.readyState === WebSocket.OPEN) ws.send(enc.encode(d));
    });
    const resize = term.onResize(sendSize);
    const ro = new ResizeObserver(() => fit.fit());
    ro.observe(box.current!);
    return () => {
      input.dispose();
      resize.dispose();
      ro.disconnect();
      ws.close();
      term.dispose();
    };
  }, [host]);

  return (
    <div class="shell-backdrop">
      <section class="shell" role="dialog" aria-label={`shell on ${host}`}>
        <header>
          <b>{host}</b>
          <span class="warn">Not under the GPU lock. Don't benchmark here.</span>
          <span class="grow" />
          <span class="muted small">{state}</span>
          <button onClick={onClose}>Close</button>
        </header>
        <div class="term" ref={box} />
      </section>
    </div>
  );
}
