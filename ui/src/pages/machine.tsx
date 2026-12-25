import type { ReactNode } from "react";
import {
  COMPONENTS,
  type Component,
  type Machine,
} from "../../shared/contract.ts";
import { Chart, COLORS, REST, type ChartData } from "@/components/chart";
import { Choice } from "@/components/choice";
import { Page } from "@/components/shell";
import { byteRate, bytes, percent } from "@/lib/format";
import { useLive, useRecentMachine } from "@/lib/live";
import { useParam } from "@/lib/router";
import { linesOf, RANGES, useHistory, type Range } from "@/lib/series";
import { cn } from "@/lib/utils";

const NAMES: Record<Component, string> = {
  cli: "elephant-cli",
  node: "Mining node",
  restate: "Restate",
  browser: "Browsers",
  dashboard: "This dashboard",
  other: "Everything else",
};
const PARTS = COMPONENTS.map(
  (c, i) => [c, NAMES[c], c === "other" ? REST : COLORS[i]!] as const,
);
const NETWORK = [
  ["rx", "Received", COLORS[0]!],
  ["tx", "Sent", COLORS[1]!],
] as const;
const DISK = [
  ["read", "Read", COLORS[0]!],
  ["write", "Written", COLORS[1]!],
] as const;
const cores = (n: number) => n.toFixed(n < 10 ? 1 : 0);

type Charts = Record<
  "cpu" | "memory" | "network" | "disk",
  ChartData | undefined
>;

export function MachinePage() {
  const machine = useLive("machine");
  const [range, setRange] = useParam("range", "live");
  return (
    <Page
      title="Machine"
      actions={
        <Choice
          label="Time"
          value={range}
          options={[
            ["live", "Live"],
            ["1h", RANGES["1h"][0]],
            ["24h", RANGES["24h"][0]],
            ["7d", RANGES["7d"][0]],
            ["30d", RANGES["30d"][0]],
          ]}
          onChange={setRange}
        />
      }
    >
      <div className="grid gap-3">
        <Now machine={machine} />
        {range in RANGES ? (
          <Past range={range as Range} machine={machine} />
        ) : (
          <Recent machine={machine} />
        )}
      </div>
    </Page>
  );
}

/** Before the first numbers it already has its place, with "–" in it. */
function Now({ machine }: { machine: Machine | undefined }) {
  const memory = machine?.memory;
  return (
    <div className="grid gap-3 lg:grid-cols-[1fr_1.4fr]">
      <section
        aria-label="Cores"
        // The height of two kinds of cores, as most Macs have.
        className="flex min-h-56.5 flex-col gap-3 rounded-lg border bg-card p-4"
      >
        {machine?.clusters.map(({ name, cores: load }) => (
          <div key={name} className="flex flex-1 flex-col">
            <h2 className="mb-1.5 flex justify-between font-semibold">
              {load.length} {name} cores
              <span className="font-normal text-muted-foreground">
                {percent(
                  load.reduce((a, b) => a + b, 0),
                  load.length,
                )}
              </span>
            </h2>
            <div className="flex min-h-16 flex-1 gap-1">
              {load.map((busy, i) => (
                <div
                  key={i}
                  role="img"
                  aria-label={`Core ${i + 1}: ${percent(busy, 1)}`}
                  title={percent(busy, 1)}
                  className="relative flex-1 overflow-hidden rounded-sm bg-muted"
                >
                  <div
                    className={cn(
                      "absolute inset-0 origin-bottom bg-input transition-transform duration-1000 ease-linear motion-reduce:transition-none",
                    )}
                    style={{ transform: `scaleY(${busy})` }}
                  />
                </div>
              ))}
            </div>
          </div>
        ))}
      </section>
      <section
        aria-label="Use by program"
        className="relative overflow-x-auto rounded-lg border bg-card px-4 py-2"
      >
        <table className="w-full min-w-168 table-fixed whitespace-nowrap">
          <thead>
            <tr className="text-right text-xs text-muted-foreground">
              <th className="w-32 py-1.5 text-left font-normal">Program</th>
              <th className="px-2 font-normal">CPU cores</th>
              <th className="w-31 px-2 font-normal">Memory</th>
              <th className="px-2 font-normal">Received</th>
              <th className="px-2 font-normal">Sent</th>
              <th className="px-2 font-normal">Disk read</th>
              <th className="pl-2 font-normal">Disk written</th>
            </tr>
          </thead>
          <tbody>
            {PARTS.map(([c, name, color]) => (
              <Row
                key={c}
                name={
                  <span className="flex items-center gap-2">
                    <span
                      aria-hidden="true"
                      className="size-2.5 shrink-0 rounded-[2px]"
                      style={{ background: color }}
                    />
                    {name}
                  </span>
                }
                cells={[
                  machine?.cpu[c].toFixed(2) ?? "–",
                  bytes(memory?.parts[c]),
                  byteRate(machine?.network.parts[c].rx),
                  byteRate(machine?.network.parts[c].tx),
                  byteRate(machine?.disk.parts[c].read),
                  byteRate(machine?.disk.parts[c].write),
                ]}
              />
            ))}
          </tbody>
          <tfoot className="font-semibold">
            <Row
              name="Total"
              cells={[
                machine
                  ? COMPONENTS.reduce(
                      (sum, c) => sum + machine.cpu[c],
                      0,
                    ).toFixed(2)
                  : "–",
                memory
                  ? `${bytes(memory.used)} of ${bytes(memory.total)}`
                  : "–",
                byteRate(machine?.network.rx),
                byteRate(machine?.network.tx),
                byteRate(machine?.disk.read),
                byteRate(machine?.disk.write),
              ]}
            />
          </tfoot>
        </table>
        <p className="mt-1 mb-2 text-xs text-muted-foreground">
          The disk traffic of finished transforms counts as everything else.
          <span className="text-warning">
            {memory && memory.pressure !== "normal"
              ? ` Memory pressure is ${memory.pressure}.`
              : null}
            {memory?.swap ? ` ${bytes(memory.swap)} is swapped out.` : null}
          </span>
        </p>
      </section>
    </div>
  );
}
const Row = ({ name, cells }: { name: ReactNode; cells: string[] }) => (
  <tr className="border-t text-right">
    <th scope="row" className="py-1.5 text-left font-[inherit]">
      {name}
    </th>
    {cells.map((cell, i) => (
      <td key={i} className="px-2 last:pr-0">
        {cell}
      </td>
    ))}
  </tr>
);

/** The server measures this often. */
const SAMPLE = 2_000;
/** The samples this page has seen itself. */
function Recent({ machine }: { machine: Machine | undefined }) {
  const samples = useRecentMachine();
  // Grows from one minute to five, so a new page is not an empty chart.
  const window = Math.max(30, samples.length);
  const lines = (
    styles: readonly (readonly [string, string, string])[],
    of: (m: Machine, key: string) => number,
  ): ChartData | undefined =>
    samples.length > 1
      ? {
          from: samples.at(-1)!.at - (window - 1) * SAMPLE,
          step: SAMPLE,
          lines: styles.map(([key, label, color]) => ({
            key,
            label,
            color,
            // Fills from the right.
            values: Array.from({ length: window }, (_, i) => {
              const m = samples[i - window + samples.length];
              return m ? of(m, key) : null;
            }),
          })),
        }
      : undefined;
  return (
    <Four
      machine={machine}
      charts={{
        cpu: lines(PARTS, (m, c) => m.cpu[c as Component]),
        memory: lines(PARTS, (m, c) => m.memory.parts[c as Component]),
        network: lines(NETWORK, (m, k) => m.network[k as "rx" | "tx"]),
        disk: lines(DISK, (m, k) => m.disk[k as "read" | "write"]),
      }}
    />
  );
}

function Past({
  range,
  machine,
}: {
  range: Range;
  machine: Machine | undefined;
}) {
  const cpu = useHistory(range, { metrics: ["cpu"], by: "part" });
  const memory = useHistory(range, { metrics: ["memory"], by: "part" });
  const network = useHistory(range, { metrics: ["network"], by: "part" });
  const disk = useHistory(range, { metrics: ["diskIo"], by: "part" });
  return (
    <Four
      machine={machine}
      charts={{
        cpu: linesOf(cpu.data, PARTS),
        memory: linesOf(memory.data, PARTS),
        network: linesOf(network.data, NETWORK),
        disk: linesOf(disk.data, DISK),
      }}
    />
  );
}

function Four({
  charts,
  machine,
}: {
  charts: Charts;
  machine: Machine | undefined;
}) {
  const all = machine?.clusters.reduce((n, c) => n + c.cores.length, 0);
  return (
    <div className="grid gap-3 lg:grid-cols-2">
      <Chart
        title="CPU"
        aside={all ? `cores in use, of ${all}` : null}
        data={charts.cpu}
        format={cores}
        max={all}
      />
      <Chart title="Memory" data={charts.memory} format={bytes} />
      <Chart
        title="Network"
        data={charts.network}
        shape="lines"
        format={byteRate}
      />
      <Chart title="Disk" data={charts.disk} shape="lines" format={byteRate} />
    </div>
  );
}
