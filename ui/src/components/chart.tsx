// Time charts: stacked areas, lines or bars over one shared set of moments.
import { TableIcon } from "lucide-react";
import { useId, useState, type ReactNode } from "react";
import { Toggle } from "@/components/ui/toggle";
import { date, hour, moment } from "@/lib/format";
import { useSize } from "@/lib/use-size";
import { cn } from "@/lib/utils";

export type Line = {
  key: string;
  label: string;
  /** A CSS colour: a chart slot, never a status colour for a mere series. */
  color: string;
  values: (number | null)[];
};
export type ChartData = { from: number; step: number; lines: Line[] };

/** The chart colours in the one order that keeps neighbours apart. */
export const COLORS = Array.from(
  { length: 8 },
  (_, i) => `var(--chart-${i + 1})`,
);
export const REST = "var(--input)";

const LEFT = 60;
const BOTTOM = 20;
const TOP = 8;
/** Of the legend and the plot together. */
const HEIGHT = 234;

/** Round steps: 1, 2 or 5 times a power of ten, three or four of them. */
function ticks(max: number) {
  const rough = max / 3;
  const power = 10 ** Math.floor(Math.log10(rough));
  const step = [1, 2, 5, 10].find((m) => m * power >= rough)! * power;
  return Array.from(
    { length: Math.floor(max / step + 1e-9) + 1 },
    (_, i) => i * step,
  );
}

const MINUTE = 60_000;
const DAY = 1440 * MINUTE;
const STEPS = [0.25, 0.5, 1, 5, 10, 15, 30, 60, 120, 180, 360, 720]
  .map((minutes) => minutes * MINUTE)
  .concat([1, 2, 7, 14, 30, 60].map((days) => days * DAY));

/** Round local times, at most `room` of them. Midnight shows its date. */
export function timeTicks(from: number, to: number, room: number) {
  const step =
    STEPS.find((s) => (to - from) / s <= Math.max(2, room)) ?? STEPS.at(-1)!;
  const at = new Date(from);
  at.setHours(0, 0, 0, 0);
  if (step < DAY) at.setTime(+at + Math.ceil((from - +at) / step) * step);
  const ticks: { at: number; label: string }[] = [];
  while (+at <= to) {
    const midnight = at.getHours() + at.getMinutes() + at.getSeconds() === 0;
    if (+at >= from)
      ticks.push({
        at: +at,
        label: midnight ? date(+at) : hour(+at, step < MINUTE),
      });
    // A day is not always 24 hours long.
    if (step >= DAY) at.setDate(at.getDate() + step / DAY);
    else at.setTime(+at + step);
  }
  return ticks;
}

type Shape = "stack" | "lines" | "bars";

/** SVG path parts of a line, broken where nothing is known. */
function path(
  values: (number | null)[],
  x: (i: number) => number,
  y: (v: number) => number,
  floor?: (i: number) => number,
) {
  // Alone it would be a line without a length.
  const half = Math.max(4, x(1) - x(0)) / 2;
  const runs: number[][] = [];
  values.forEach((v, i) => {
    if (v === null) return;
    if (i === 0 || values[i - 1] === null) runs.push([]);
    runs.at(-1)!.push(i);
  });
  return runs
    .map((run) => {
      const points =
        run.length > 1
          ? run.map((i) => ({ i, at: x(i) }))
          : [-half, half].map((by) => ({ i: run[0]!, at: x(run[0]!) + by }));
      const top = points
        .map(({ i, at }) => `${at.toFixed(1)},${y(values[i]!).toFixed(1)}`)
        .join("L");
      if (!floor) return `M${top}`;
      const back = points
        .toReversed()
        .map(({ i, at }) => `${at.toFixed(1)},${floor(i).toFixed(1)}`)
        .join("L");
      return `M${top}L${back}Z`;
    })
    .join("");
}

function Plot({
  data: { from, step, lines },
  shape,
  format,
  max: fixed,
  title,
}: {
  data: ChartData;
  shape: Shape;
  format: (value: number) => string;
  max?: number;
  title: string;
}) {
  const [ref, width, height] = useSize<HTMLDivElement>();
  const [at, setAt] = useState<number | null>(null);
  const clip = useId();
  const length = lines[0]?.values.length ?? 0;
  const stacked = shape !== "lines";

  // The top edge of every layer, bottom layer first.
  const tops: (number | null)[][] = [];
  if (stacked)
    for (const [k, line] of lines.entries())
      tops.push(
        line.values.map((v, i) => {
          const below = tops[k - 1]?.[i] ?? null;
          return v === null && below === null ? null : (v ?? 0) + (below ?? 0);
        }),
      );
  const highest = Math.max(
    ...(stacked ? (tops.at(-1) ?? []) : lines.flatMap((l) => l.values)).map(
      (v) => v ?? 0,
    ),
    0,
  );
  const max = fixed ?? (highest * 1.05 || 1);
  const right = Math.max(LEFT + 1, width - 4);
  const bottom = height - BOTTOM;
  const slot = (right - LEFT) / Math.max(1, length);
  const x = (i: number) =>
    shape === "bars"
      ? LEFT + i * slot
      : LEFT + (i / Math.max(1, length - 1)) * (right - LEFT);
  const y = (v: number) => bottom - (v / max) * (bottom - TOP);

  const time = (at: number) => x((at - from) / step);
  const until = from + (length - (shape === "bars" ? 0 : 1)) * step;
  const labels = timeTicks(from, until, (right - LEFT) / 80)
    .map(({ at, label }) => ({
      at,
      label,
      x: Math.min(time(at), right - 16),
    }))
    // The last one is moved in and may meet its neighbour.
    .filter((l, i, all) => i !== all.length - 2 || all[i + 1]!.x - l.x > 45);

  const seek = (clientX: number, box: DOMRect) =>
    setAt(
      Math.min(
        length - 1,
        Math.max(
          0,
          shape === "bars"
            ? Math.floor((clientX - box.left - LEFT) / slot)
            : Math.round(
                ((clientX - box.left - LEFT) / (right - LEFT)) * (length - 1),
              ),
        ),
      ),
    );

  return (
    <div
      ref={ref}
      className="relative h-full touch-pan-y rounded-sm focus-visible:ring-3 focus-visible:ring-ring/50 focus-visible:outline-none"
      role="group"
      aria-label={`${title}. Arrow keys read the values.`}
      tabIndex={0}
      onPointerMove={(e) =>
        seek(e.clientX, e.currentTarget.getBoundingClientRect())
      }
      onPointerDown={(e) =>
        seek(e.clientX, e.currentTarget.getBoundingClientRect())
      }
      // A finger is gone after every tap; the readout stays until the next one.
      onPointerLeave={(e) => e.pointerType === "touch" || setAt(null)}
      onBlur={() => setAt(null)}
      onKeyDown={(e) => {
        const move = { ArrowLeft: -1, ArrowRight: 1 }[e.key];
        if (!move) return;
        e.preventDefault();
        setAt((i) => Math.min(length - 1, Math.max(0, (i ?? length) + move)));
      }}
    >
      {width > 0 && length > 0 ? (
        <svg
          width={width}
          height={height}
          className="block overflow-visible"
          aria-hidden="true"
        >
          <clipPath id={clip}>
            <rect x={LEFT} y={0} width={right - LEFT} height={bottom} />
          </clipPath>
          {ticks(max).map((v) => (
            <g key={v}>
              <line
                x1={LEFT}
                x2={right}
                y1={y(v)}
                y2={y(v)}
                stroke="var(--border)"
              />
              <text
                x={LEFT - 8}
                y={y(v) + 4}
                textAnchor="end"
                className="fill-muted-foreground text-[11px]"
              >
                {format(v)}
              </text>
            </g>
          ))}
          {labels.map(({ at, label, x }) => (
            <text
              key={at}
              x={x}
              y={height - 4}
              textAnchor="middle"
              className="fill-muted-foreground text-[11px]"
            >
              {label}
            </text>
          ))}
          <g clipPath={`url(#${clip})`}>
            {shape === "lines"
              ? lines.map((line) => (
                  <path
                    key={line.key}
                    d={path(line.values, x, y)}
                    fill="none"
                    stroke={line.color}
                    strokeWidth="2"
                    strokeLinejoin="round"
                  />
                ))
              : shape === "stack"
                ? lines.map((line, k) => (
                    <path
                      key={line.key}
                      d={path(tops[k]!, x, y, (i) => y(tops[k - 1]?.[i] ?? 0))}
                      fill={line.color}
                      // A hair of ground between the layers.
                      stroke="var(--card)"
                      strokeWidth="1"
                    />
                  ))
                : lines.map((line, k) => (
                    <path
                      key={line.key}
                      fill={line.color}
                      d={line.values
                        .map((v, i) => {
                          if (!v) return "";
                          const low = tops[k - 1]?.[i] ?? 0;
                          const w = Math.max(1, slot - 1);
                          return `M${x(i).toFixed(1)},${y(low).toFixed(1)}v${(y(low + v) - y(low)).toFixed(1)}h${w.toFixed(1)}V${y(low).toFixed(1)}Z`;
                        })
                        .join("")}
                    />
                  ))}
          </g>
          {at !== null ? (
            <line
              x1={x(at) + (shape === "bars" ? slot / 2 : 0)}
              x2={x(at) + (shape === "bars" ? slot / 2 : 0)}
              y1={TOP}
              y2={bottom}
              stroke="var(--foreground)"
              strokeOpacity="0.5"
            />
          ) : null}
        </svg>
      ) : null}
      {at !== null ? (
        <div
          className="pointer-events-none absolute top-1 z-10 min-w-36 rounded-md border bg-popover px-2.5 py-1.5 text-xs shadow-md"
          style={
            x(at) > width / 2
              ? { right: width - x(at) + 12 }
              : { left: x(at) + 12 }
          }
          role="status"
        >
          <div className="mb-1 text-muted-foreground">
            {moment(from + at * step)}
          </div>
          {lines
            .toReversed()
            .filter((l) => lines.length < 7 || l.values[at])
            .map((line) => (
              <div key={line.key} className="flex items-center gap-1.5">
                <Swatch color={line.color} />
                <span className="mr-auto pr-3">{line.label}</span>
                <span className="font-medium">
                  {line.values[at] == null ? "–" : format(line.values[at])}
                </span>
              </div>
            ))}
          {stacked && lines.length > 1 && tops.at(-1)?.[at] != null ? (
            <div className="mt-1 flex justify-between border-t pt-1">
              <span>Total</span>
              <span className="font-medium">{format(tops.at(-1)![at]!)}</span>
            </div>
          ) : null}
        </div>
      ) : null}
    </div>
  );
}

const Swatch = ({ color }: { color: string }) => (
  <span
    aria-hidden="true"
    className="size-2.5 shrink-0 rounded-[2px]"
    style={{ background: color }}
  />
);

/**
 * A chart with its name, its legend and the same numbers as a table. It has its
 * height before it has its data; a long legend takes room from the plot.
 */
export function Chart({
  title,
  aside,
  data,
  shape = "stack",
  format,
  max,
  className,
}: {
  title: string;
  aside?: ReactNode;
  data: ChartData | undefined;
  shape?: Shape;
  format: (value: number) => string;
  max?: number;
  className?: string;
}) {
  const [table, setTable] = useState(false);
  const known = data?.lines.some((l) => l.values.some((v) => v !== null));
  return (
    <section
      aria-label={title}
      className={cn("min-w-0 rounded-lg border bg-card", className)}
    >
      <div className="flex min-h-11 items-center gap-x-4 pr-2 pl-4">
        <h2 className="font-semibold">{title}</h2>
        <div className="ml-auto flex items-center gap-2 text-xs text-muted-foreground">
          {aside}
          <Toggle
            size="sm"
            pressed={table}
            onPressedChange={setTable}
            aria-label={`${title} as a table`}
            title="Show as a table"
          >
            <TableIcon aria-hidden="true" />
          </Toggle>
        </div>
      </div>
      <div className="flex flex-col" style={{ height: HEIGHT }}>
        {data && data.lines.length > 1 ? (
          <ul className="-mt-1 flex flex-wrap gap-x-3 gap-y-0.5 px-4 pb-1.5 text-xs text-muted-foreground">
            {data.lines.map((line) => (
              <li key={line.key} className="flex items-center gap-1.5">
                <Swatch color={line.color} />
                {line.label}
              </li>
            ))}
          </ul>
        ) : null}
        <div className="min-h-0 flex-1 px-3 pt-1 pb-3">
          {!data || !known ? (
            <p className="grid h-full place-items-center text-muted-foreground">
              {data ? "Nothing was recorded in this time" : "Loading…"}
            </p>
          ) : table ? (
            <Numbers data={data} format={format} />
          ) : (
            <Plot
              title={title}
              data={data}
              shape={shape}
              format={format}
              max={max}
            />
          )}
        </div>
      </div>
    </section>
  );
}

function Numbers({
  data: { from, step, lines },
  format,
}: {
  data: ChartData;
  format: (value: number) => string;
}) {
  const rows = Array.from({ length: lines[0]?.values.length ?? 0 }, (_, i) => i)
    .filter((i) => lines.some((l) => l.values[i] !== null))
    .toReversed();
  return (
    <div className="h-full overflow-auto overscroll-contain">
      <table className="w-full text-xs">
        <thead className="sticky top-0 bg-card text-left">
          <tr>
            <th className="py-1 pr-3 font-medium">Time</th>
            {lines.map((l) => (
              <th key={l.key} className="px-2 py-1 text-right font-medium">
                {l.label}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((i) => (
            <tr key={i} className="border-t">
              <td className="py-1 pr-3 whitespace-nowrap">
                {moment(from + i * step)}
              </td>
              {lines.map((l) => (
                <td key={l.key} className="px-2 py-1 text-right">
                  {l.values[i] == null ? "–" : format(l.values[i])}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
