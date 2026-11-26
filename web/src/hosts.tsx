import type { ComponentChildren } from "preact";
import { dur, gib, shortGpu } from "./format";
import { isStale, key, type History } from "./history";
import { Spark } from "./spark";
import type { Gpu, HostStatus, Item, Sample, Status } from "./types";

interface Props {
  st: Status;
  history: History;
  onShell: (host: string) => void;
}

export function Hosts({ st, history, onShell }: Props) {
  if (st.hosts.length === 0) return <p class="empty">No hosts configured.</p>;
  return (
    <section class="hosts">
      {st.hosts.map((h) => (
        <HostCard key={h.name} h={h} st={st} history={history} onShell={onShell} />
      ))}
    </section>
  );
}

function label(it: Item) {
  return it.label ?? it.command ?? (it.kind === "lease" ? "lease" : "");
}

function HostCard({ h, st, history, onShell }: Props & { h: HostStatus }) {
  const stale = isStale(h.seen_at, st.now, st.probe_secs);
  const items = st.active.filter((i) => i.host === h.name);
  // An item of ours that took the lock shows as that item, not as its flock.
  const ours = (cmd: string) => items.some((i) => cmd.includes(`/jobs/${i.id}-`));
  const foreign = h.holders.filter((x) => !ours(x.cmd));
  const owner = items.find((i) => i.state === "running" && i.lease_id === null);
  const held = !!owner || foreign.length > 0;
  return (
    <article class={`host${h.error || stale ? " down" : ""}`}>
      <header>
        <h2>{h.name}</h2>
        {h.tags.map((t) => (
          <span class="tag" key={t}>
            {t}
          </span>
        ))}
        {h.removed && <span class="tag warn">removed</span>}
        <span class="grow" />
        <span class={held ? "lock held" : "lock"}>{held ? "locked" : "free"}</span>
        {st.shell && !h.removed && (
          <button class="ghost" onClick={() => onShell(h.name)}>
            Shell
          </button>
        )}
      </header>
      {h.error ? (
        <div class="note err">{h.error}</div>
      ) : stale ? (
        <div class="note warn">
          {h.seen_at === null ? "probing" : `last probe ${dur(st.now - h.seen_at)} ago`}
        </div>
      ) : null}
      {owner && (
        <div class="holder ours">
          <span class="id">#{owner.id}</span> {label(owner)}
          {owner.agent && <span class="tag">{owner.agent}</span>}
        </div>
      )}
      {foreign.map((x) => (
        <details class="holder" key={x.pid}>
          <summary>
            <span class="id">{x.pid}</span> {x.cmd}
          </summary>
          <pre>{x.cmd}</pre>
        </details>
      ))}
      {h.gpus.map((g) => (
        <GpuRow
          key={g.uuid}
          g={g}
          samples={history.get(key(h.name, g.uuid)) ?? []}
          items={items.filter(
            (i) => i.gpu_uuid === g.uuid || (i.gpu_uuid === null && i.gpu_index === g.index),
          )}
        />
      ))}
    </article>
  );
}

function GpuRow({ g, samples, items }: { g: Gpu; samples: Sample[]; items: Item[] }) {
  const power = samples.map((s) => s.power_w ?? 0);
  const powerMax = Math.max(100, ...power, g.power_w ?? 0) * 1.1;
  return (
    <div class="gpu">
      <div class="gpu-name">
        <span class="idx">{g.index}</span>
        <span class="model" title={g.name}>
          {shortGpu(g.name)}
        </span>
        <span class="cap">{g.cap}</span>
      </div>
      <Metric value={g.util_pct === null ? "–" : `${g.util_pct}%`} tone="util">
        <Spark values={samples.map((s) => s.util_pct ?? 0)} max={100} tone="util" />
      </Metric>
      <Metric value={`${gib(g.mem_used_mib)} / ${gib(g.mem_total_mib)} GiB`} tone="mem">
        <Spark values={samples.map((s) => s.mem_used_mib)} max={g.mem_total_mib} tone="mem" />
      </Metric>
      <Metric value={g.power_w === null ? "–" : `${Math.round(g.power_w)} W`} tone="power">
        <Spark values={power} max={powerMax} tone="power" />
      </Metric>
      {(items.length > 0 || g.procs.length > 0) && (
        <div class="gpu-extra">
          {items.map((i) => (
            <span class="work" key={i.id}>
              <span class="id">#{i.id}</span> {label(i)}
              {i.state === "starting" && <span class="warn"> · waiting for lock</span>}
            </span>
          ))}
          {g.procs.map((p) => (
            <span class="proc" key={p.pid} title={p.name}>
              {p.pid} {p.name.split(/\s/)[0].split("/").pop()}
              {p.mem_mib !== null && ` ${gib(p.mem_mib)} GiB`}
            </span>
          ))}
        </div>
      )}
    </div>
  );
}

function Metric({
  value,
  tone,
  children,
}: {
  value: string;
  tone: string;
  children: ComponentChildren;
}) {
  return (
    <div class={`metric ${tone}`}>
      <span class="val">{value}</span>
      {children}
    </div>
  );
}
