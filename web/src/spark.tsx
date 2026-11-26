import { KEEP } from "./history";

const H = 24;

/**
 * An area chart of `values` scaled to `max`, newest on the right. The x axis
 * spans the whole kept window, so a short history fills from the right.
 */
export function Spark({ values, max, tone }: { values: number[]; max: number; tone: string }) {
  const w = KEEP - 1;
  if (values.length === 0 || max <= 0) return <svg class="spark" viewBox={`0 0 ${w} ${H}`} />;
  const x0 = w - (values.length - 1);
  const pts = values.map(
    (v, i) => `${x0 + i},${(H - (Math.min(v, max) / max) * (H - 1)).toFixed(1)}`,
  );
  const line = `M${pts.join("L")}`;
  const area = `${line}L${w},${H}L${x0},${H}Z`;
  return (
    <svg class={`spark ${tone}`} viewBox={`0 0 ${w} ${H}`} preserveAspectRatio="none">
      <path class="area" d={area} />
      <path class="line" d={line} vector-effect="non-scaling-stroke" />
    </svg>
  );
}
