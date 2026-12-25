// Turns stored history into chart lines.
import type { History, Metric } from "../../shared/contract.ts";
import { COLORS, REST, type ChartData, type Line } from "@/components/chart";
import { api, useAsk, type HistoryQuestion } from "@/lib/api";

const MINUTE = 60_000;
export const RANGES = {
  "1h": ["1 h", 60 * MINUTE],
  "24h": ["24 h", 1440 * MINUTE],
  "7d": ["7 days", 7 * 1440 * MINUTE],
  "30d": ["30 days", 30 * 1440 * MINUTE],
  "1y": ["1 year", 365 * 1440 * MINUTE],
} as const;
export type Range = keyof typeof RANGES;
export const asRange = (text: string, or: Range): Range =>
  text in RANGES ? (text as Range) : or;

/** The history of the last `range`, asked again when it could look different. */
export function useHistory(
  range: Range,
  question: Omit<HistoryQuestion, "from" | "to">,
) {
  const key = JSON.stringify([range, question]);
  return useAsk(
    key,
    () => {
      const to = Date.now();
      return api.history({ ...question, from: to - RANGES[range][1], to });
    },
    Math.max(MINUTE, RANGES[range][1] / 300),
  );
}

/** Lines in the given order; keys without a style are left out. */
export function linesOf(
  history: History | undefined,
  styles: readonly (readonly [key: string, label: string, color: string])[],
): ChartData | undefined {
  if (!history) return undefined;
  const { from, step, series } = history;
  const byKey = new Map(series.map((s) => [s.key, s.values]));
  return {
    from,
    step,
    lines: styles.flatMap(([key, label, color]) => {
      const values = byKey.get(key);
      return values ? [{ key, label, color, values }] : [];
    }),
  };
}

const sum = (values: (number | null)[]) =>
  values.reduce<number>((a, v) => a + (v ?? 0), 0);

/**
 * The keys that get a colour of their own: the biggest seven over all the given
 * charts, so one county has one colour on the whole page.
 */
export function leaders(
  histories: (History | undefined)[],
  label: (key: string) => string,
): string[] {
  const weight = new Map<string, number>();
  for (const history of histories) {
    const sums = history?.series.map((s) => [s.key, sum(s.values)] as const);
    const all = sums?.reduce((a, [, n]) => a + n, 0) || 1;
    for (const [key, n] of sums ?? [])
      weight.set(key, (weight.get(key) ?? 0) + n / all);
  }
  const ranked = [...weight].toSorted((a, b) => b[1] - a[1]).map(([k]) => k);
  return ranked
    .slice(0, ranked.length <= 8 ? 8 : 7)
    .toSorted((a, b) => label(a).localeCompare(label(b)));
}

/** One line for each leader and everything smaller as one more. */
export function biggest(
  history: History | undefined,
  label: (key: string) => string,
  keys = leaders([history], label),
): ChartData | undefined {
  if (!history) return undefined;
  const { from, step, series } = history;
  const rest = series.filter((s) => !keys.includes(s.key));
  const lines: Line[] = keys.flatMap((key, i) => {
    const values = series.find((s) => s.key === key)?.values;
    return values
      ? [{ key, label: label(key), color: COLORS[i]!, values }]
      : [];
  });
  if (rest.length)
    lines.push({
      key: "rest",
      label: `${rest.length} more`,
      color: REST,
      values: rest[0]!.values.map((_, i) =>
        rest.every((s) => s.values[i] === null)
          ? null
          : sum(rest.map((s) => s.values[i]!)),
      ),
    });
  return { from, step, lines };
}

const BARS = 60;
/** What happened in a step, as a speed that means the same in every range. */
export function perHour(data: ChartData | undefined): ChartData | undefined {
  if (!data) return undefined;
  // Few wide bars: an upload is one moment, and as such only a needle.
  const length = data.lines[0]?.values.length ?? 0;
  const size = Math.max(1, Math.ceil(length / BARS));
  const step = data.step * size;
  return {
    from: data.from,
    step,
    lines: data.lines.map((line) => ({
      ...line,
      values: Array.from({ length: Math.ceil(length / size) }, (_, i) => {
        const part = line.values.slice(i * size, (i + 1) * size);
        return part.every((v) => v === null)
          ? null
          : (sum(part) * 3_600_000) / (part.length * data.step);
      }),
    })),
  };
}

/** How a transform ends. Status colours, because these are states. */
export const OUTCOMES = [
  ["done", "Done", "var(--success)"],
  ["skipped", "Nothing to publish", "var(--input)"],
  ["rejected", "Rejected", "var(--warning)"],
  ["invalid", "Failed validation", "var(--destructive)"],
  ["errored", "Errors", "var(--chart-5)"],
] as const satisfies readonly (readonly [Metric, string, string])[];
export const OUTCOME_METRICS: Metric[] = OUTCOMES.map(([metric]) => metric);

/** Share of finished records that were refused or failed, in percent. */
export function refusedShare(
  history: History | undefined,
  /** Nothing is told of the time before. */
  since = 0,
): ChartData | undefined {
  if (!history) return undefined;
  const of = (key: Metric) =>
    history.series.find((s) => s.key === key)?.values ?? [];
  const all = OUTCOME_METRICS.map(of);
  const bad = (["rejected", "invalid", "errored"] as const).map(of);
  const length = Math.max(...all.map((v) => v.length));
  return {
    from: history.from,
    step: history.step,
    lines: [
      {
        key: "refused",
        label: "Rejected or failed",
        color: "var(--warning)",
        values: Array.from({ length }, (_, i) => {
          const total = sum(all.map((v) => v[i] ?? null));
          return total && history.from + (i + 0.5) * history.step > since
            ? (sum(bad.map((v) => v[i] ?? null)) / total) * 100
            : null;
        }),
      },
    ],
  };
}

/** "sales_history" reads as "Sales history"; source ids stay as they are. */
export const partLabel = (key: string) => {
  const words = key.replaceAll("_", " ");
  return words.charAt(0).toUpperCase() + words.slice(1);
};
