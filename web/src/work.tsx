import type { ComponentChildren } from "preact";
import { useEffect, useRef, useState } from "preact/hooks";
import { authHeaders } from "./api";
import { dur, gib } from "./format";
import type { Item, QueueEntry, Requirements, Status } from "./types";

type Act = (path: string, body?: unknown) => Promise<void>;

export function Work({ st, act }: { st: Status; act: Act }) {
  const [logs, setLogs] = useState<Set<number>>(new Set());
  const toggle = (id: number) =>
    setLogs((s) => {
      const n = new Set(s);
      if (!n.delete(id)) n.add(id);
      return n;
    });
  const logButton = (it: Item) =>
    it.kind === "job" && (
      <button class="ghost" onClick={() => toggle(it.id)}>
        {logs.has(it.id) ? "Hide" : "Log"}
      </button>
    );

  return (
    <>
      <h3>Running</h3>
      <Table empty={st.active.length === 0}>
        {st.active.map((it) => (
          <Rows key={it.id} it={it} log={logs.has(it.id)}>
            <td>
              {it.host}
              {it.gpu_index !== null && <span class="muted">:{it.gpu_index}</span>}
              {it.lease_id !== null && <span class="muted"> in #{it.lease_id}</span>}
            </td>
            <td class="num">
              {it.state === "starting" ? (
                <span class="warn">waiting for lock</span>
              ) : (
                dur(st.now - (it.started_at ?? it.submitted_at))
              )}
              {it.expires_at !== null && (
                <span class="muted"> · {dur(it.expires_at - st.now)} left</span>
              )}
            </td>
            <td class="acts">
              {logButton(it)}
              {it.kind === "lease" ? (
                <button class="stop" onClick={() => act(`/api/leases/${it.id}/release`)}>
                  Release
                </button>
              ) : (
                <CancelButton it={it} act={act} />
              )}
            </td>
          </Rows>
        ))}
      </Table>

      <h3>Queue</h3>
      <Table empty={st.queue.length === 0}>
        {st.queue.map((it) => (
          <Rows key={it.id} it={it} log={false}>
            <td>
              <Req r={it.req} />
              <Fits it={it} />
            </td>
            <td class="num">
              {dur(st.now - it.submitted_at)}
              {it.est_secs !== null && <span class="muted"> · ~{dur(it.est_secs)}</span>}
            </td>
            <td class="acts">
              <Priority it={it} act={act} />
              <CancelButton it={it} act={act} />
            </td>
          </Rows>
        ))}
      </Table>

      <h3>Recent</h3>
      <Table empty={st.recent.length === 0}>
        {st.recent.map((it) => (
          <Rows key={it.id} it={it} log={logs.has(it.id)}>
            <td>
              <Result it={it} /> <span class="muted">{it.host}</span>
            </td>
            <td class="num muted">{dur(st.now - (it.ended_at ?? it.submitted_at))} ago</td>
            <td class="acts">{logButton(it)}</td>
          </Rows>
        ))}
      </Table>
    </>
  );
}

function Table({ empty, children }: { empty: boolean; children: ComponentChildren }) {
  return (
    <div class="table">
      <table>
        <tbody>
          {empty ? (
            <tr>
              <td class="empty">–</td>
            </tr>
          ) : (
            children
          )}
        </tbody>
      </table>
    </div>
  );
}

/** An item's row, its id and description first, plus its log when open. */
function Rows({ it, log, children }: { it: Item; log: boolean; children: ComponentChildren }) {
  return (
    <>
      <tr>
        <td class="id">{it.id}</td>
        <td class="what">
          {it.label && <b>{it.label}</b>}
          <code title={it.command ?? undefined}>
            {it.kind === "lease" ? `lease ${dur(it.lease_secs ?? 0)}` : it.command}
          </code>
        </td>
        <td class="agent">{it.agent}</td>
        {children}
      </tr>
      {log && (
        <tr class="logrow">
          <td colSpan={6}>
            <LogPane id={it.id} />
          </td>
        </tr>
      )}
    </>
  );
}

function CancelButton({ it, act }: { it: Item; act: Act }) {
  return (
    <button
      class="stop"
      onClick={() => {
        if (confirm(`Cancel #${it.id}?`)) void act(`/api/items/${it.id}/cancel`);
      }}
    >
      Cancel
    </button>
  );
}

function Priority({ it, act }: { it: QueueEntry; act: Act }) {
  const [v, setV] = useState(String(it.priority));
  useEffect(() => setV(String(it.priority)), [it.priority]);
  const set = (p: number) => {
    if (Number.isInteger(p) && p !== it.priority)
      void act(`/api/items/${it.id}/priority`, { priority: p });
    else setV(String(it.priority));
  };
  return (
    <span class="prio">
      <button class="ghost" onClick={() => set(it.priority - 1)}>
        −
      </button>
      <input
        type="number"
        value={v}
        onInput={(e) => setV(e.currentTarget.value)}
        onKeyDown={(e) => e.key === "Enter" && e.currentTarget.blur()}
        onBlur={(e) => set(Number(e.currentTarget.value))}
        aria-label={`priority of #${it.id}`}
      />
      <button class="ghost" onClick={() => set(it.priority + 1)}>
        +
      </button>
    </span>
  );
}

function Req({ r }: { r: Requirements }) {
  const chips = [
    ...(r.caps ?? []),
    ...(r.min_mem_mib ? [`≥${gib(r.min_mem_mib)} GiB`] : []),
    ...(r.hosts ?? []),
  ];
  return (
    <>
      {chips.map((c) => (
        <span class="tag" key={c}>
          {c}
        </span>
      ))}
    </>
  );
}

function Fits({ it }: { it: QueueEntry }) {
  return it.unplaceable ? (
    <span class="err"> no host fits</span>
  ) : (
    <span class="muted"> fits {it.eligible}</span>
  );
}

function Result({ it }: { it: Item }) {
  const ok =
    (it.state === "exited" && it.exit_code === 0) ||
    it.state === "released" ||
    it.state === "expired";
  const text = it.state === "exited" ? `exit ${it.exit_code}` : it.state.replace("_", " ");
  return (
    <span class={ok ? "ok" : "err"} title={it.error ?? undefined}>
      {text}
    </span>
  );
}

/** Streams a log into a <pre>, following it while the item runs. */
function LogPane({ id }: { id: number }) {
  const pre = useRef<HTMLPreElement>(null);
  useEffect(() => {
    const ctl = new AbortController();
    void (async () => {
      const r = await fetch(`/api/items/${id}/log?follow=true`, {
        signal: ctl.signal,
        headers: authHeaders(),
      });
      if (!r.body) return;
      const reader = r.body.getReader();
      const dec = new TextDecoder();
      let text = "";
      let first = true;
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        text += dec.decode(value, { stream: true });
        if (text.length > 400_000) text = text.slice(-300_000);
        const el = pre.current;
        if (!el) break;
        const stick = first || el.scrollTop + el.clientHeight >= el.scrollHeight - 4;
        first = false;
        el.textContent = text;
        if (stick) el.scrollTop = el.scrollHeight;
      }
    })().catch(() => {});
    return () => ctl.abort();
  }, [id]);
  return <pre class="log" ref={pre} />;
}
