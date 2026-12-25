// What the television shows that no other page works out.
import type { History, Metric } from "../../shared/contract.ts";

/** The page of a list that no longer fits. The pages are about equally long. */
export function pageOf<T>(items: readonly T[], room: number, turn: number) {
  const pages = Math.max(1, Math.ceil(items.length / Math.max(1, room)));
  const length = Math.ceil(items.length / pages);
  const from = (turn % pages) * length;
  return { from, length, items: items.slice(from, from + length) };
}

/**
 * The last day of some metrics together: records in each of its 24 hours and
 * the average per minute, both only of the time that is known.
 */
export function dayOf({ from, step, series }: History, metrics: Metric[]) {
  const lines = series.filter((s) => metrics.includes(s.key as Metric));
  const length = Math.max(0, ...lines.map((s) => s.values.length));
  const hours: (number | null)[] = Array(24).fill(null);
  const end = from + length * step;
  let sum = 0;
  let known = 0;
  for (let i = 0; i < length; i++) {
    const values = lines.flatMap((s) => s.values[i] ?? []);
    if (!values.length) continue;
    const records = values.reduce((a, b) => a + b, 0);
    sum += records;
    known++;
    const hour = 23 - Math.floor((end - (from + (i + 0.5) * step)) / 3_600_000);
    if (hour >= 0) hours[hour] = (hours[hour] ?? 0) + records;
  }
  return { hours, usual: known ? sum / ((known * step) / 60_000) : null };
}

/** "12% above 24 h average", "3.4× the 24 h average" */
export function compared(perMinute: number | null, usual: number | null) {
  if (perMinute === null || !usual) return "";
  const times = perMinute / usual;
  if (times >= 2) return `${times.toFixed(1)}× the 24 h average`;
  const off = Math.round((times - 1) * 100);
  return Math.abs(off) < 5
    ? "At the 24 h average"
    : `${Math.abs(off)}% ${off > 0 ? "above" : "below"} 24 h average`;
}
