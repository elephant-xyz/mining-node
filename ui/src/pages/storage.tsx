import type { History, Storage, StoragePart } from "../../shared/contract.ts";
import {
  Breakdown,
  BY,
  measured,
  PARTS_OF_DISK,
  REMAINDER,
  total,
  type By,
} from "@/components/breakdown";
import { Chart } from "@/components/chart";
import { Choice } from "@/components/choice";
import { Panel } from "@/components/panel";
import { Page } from "@/components/shell";
import { Ago } from "@/components/time";
import { Skeleton } from "@/components/ui/skeleton";
import { bytes, count, percent } from "@/lib/format";
import { useLive } from "@/lib/live";
import { useParam } from "@/lib/router";
import { linesOf, useHistory } from "@/lib/series";

// How tall the page was last time, so that loading does not move its end.
const HEIGHT = "storage-height";
const remember = (page: HTMLElement | null) => {
  if (page) localStorage.setItem(HEIGHT, `${page.offsetHeight}px`);
};

export function StoragePage() {
  const storage = useLive("storage");
  return (
    <Page title="Storage">
      {storage ? (
        <Content storage={storage} />
      ) : (
        <div
          className="grid grid-rows-[8rem_1fr] gap-3"
          style={{ height: localStorage.getItem(HEIGHT) ?? "75rem" }}
          aria-busy="true"
        >
          <Skeleton />
          <Skeleton />
        </div>
      )}
    </Page>
  );
}

function Content({ storage }: { storage: Storage }) {
  const [text, setBy] = useParam("by", "county");
  const by = (BY.some(([key]) => key === text) ? text : "county") as By;
  const parts = measured(Object.values(storage.parts));
  const free = useHistory("30d", { metrics: ["diskFree"], by: "metric" });
  const used = useHistory("30d", { metrics: ["storage"], by: "part" });
  return (
    <div className="grid gap-3" ref={remember}>
      <Disk disk={storage.disk} parts={parts} />
      <Panel
        title="Use"
        aside={
          <>
            {parts.length ? (
              <span className="max-sm:hidden">
                Oldest measurement <Ago at={storage.measuredAt} />
              </span>
            ) : null}
            <Choice label="Group by" value={by} options={BY} onChange={setBy} />
          </>
        }
      >
        {storage.unmeasured ? (
          <p role="status" className="px-4 pb-2 text-muted-foreground">
            Still measuring{" "}
            {storage.unmeasured === 1
              ? "one folder"
              : `${count(storage.unmeasured)} folders`}
            . Until then they count as everything else.
          </p>
        ) : null}
        <Breakdown key={by} parts={parts} by={by} />
      </Panel>
      <div className="grid gap-3 md:grid-cols-2">
        <Chart
          title="Free Space"
          aside="30 days"
          shape="lines"
          data={linesOf(free.data, [["diskFree", "Free", "var(--chart-1)"]])}
          format={bytes}
        />
        <Chart
          title="Used by Mining"
          aside="30 days"
          data={linesOf(byStage(used.data, parts), PARTS_OF_DISK)}
          format={bytes}
        />
      </div>
    </div>
  );
}

/** The history knows what was stored; its stage is the one it has now. */
function byStage(history: History | undefined, parts: StoragePart[]) {
  if (!history) return undefined;
  const stages = new Map(parts.map((p) => [p.what, p.stage]));
  const groups = Map.groupBy(history.series, (s) => stages.get(s.key) ?? "");
  return {
    ...history,
    series: [...groups].map(([key, series]) => ({
      key,
      values: series[0]!.values.map((_, i) =>
        series.reduce<number | null>((sum, { values }) => {
          const value = values[i] ?? null;
          return value === null ? sum : (sum ?? 0) + value;
        }, null),
      ),
    })),
  };
}

/** The whole disk as one bar, free space at the end. */
function Disk({
  disk,
  parts,
}: {
  disk: Storage["disk"];
  parts: StoragePart[];
}) {
  const mining = total(parts);
  const segments = [
    ...PARTS_OF_DISK.map(([stage, name, color]) => ({
      name,
      color,
      size: total(parts.filter((p) => p.stage === stage)),
    })),
    {
      name: REMAINDER[0],
      color: REMAINDER[1],
      size: Math.max(0, disk.total - disk.free - mining),
    },
  ];
  // The bar fills towards the right, so a free-space limit is a place on it.
  const marks = [
    ["Cleans up", disk.lowAt],
    ["Stops", disk.stopAt],
  ] as const;
  return (
    <section
      aria-label="Disk"
      className="rounded-lg border bg-card px-4 pt-3 pb-4"
    >
      <p className="mb-3">
        <span className="text-xl font-semibold tracking-tight">
          {bytes(disk.free)}
        </span>{" "}
        <span className="text-muted-foreground">
          free of {bytes(disk.total)}
        </span>
      </p>
      <div className="relative">
        <div className="flex h-5 gap-0.5 overflow-hidden rounded-md bg-muted">
          {segments.map(({ name, color, size }) => (
            <div
              key={name}
              role="img"
              aria-label={`${name} ${bytes(size)}`}
              title={`${name}: ${bytes(size)}`}
              style={{
                width: `${(size / disk.total) * 100}%`,
                background: color,
              }}
            />
          ))}
        </div>
        {marks.map(([name, at]) =>
          at ? (
            <span
              key={name}
              aria-hidden="true"
              className="absolute -inset-y-1 w-0.5 bg-foreground ring-1 ring-card"
              style={{ left: `${100 - (at / disk.total) * 100}%` }}
            />
          ) : null,
        )}
      </div>
      <ul className="mt-3 flex flex-wrap gap-x-5 gap-y-1 text-xs">
        {segments.map(({ name, color, size }) => (
          <li key={name} className="flex items-center gap-1.5">
            <span
              aria-hidden="true"
              className="size-2.5 rounded-[2px]"
              style={{ background: color }}
            />
            {name}
            <span className="font-medium">{bytes(size)}</span>
            <span className="text-muted-foreground">
              {percent(size, disk.total)}
            </span>
          </li>
        ))}
        {marks.map(([name, at]) =>
          at ? (
            <li
              key={name}
              className="text-muted-foreground sm:first-of-type:ml-auto"
            >
              {name} below {bytes(at)}
            </li>
          ) : null,
        )}
      </ul>
    </section>
  );
}
