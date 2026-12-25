import { ChevronRightIcon } from "lucide-react";
import { useState } from "react";
import type { StoragePart } from "../../shared/contract.ts";
import { COLORS, REST } from "@/components/chart";
import { useTitles } from "@/components/county-select";
import { table } from "@/components/panel";
import { bytes, short } from "@/lib/format";
import { cn } from "@/lib/utils";

export const PARTS_OF_DISK = [
  ["prepare", "Prepare", COLORS[0]!],
  ["transform", "Transform", COLORS[1]!],
  ["upload", "Upload", COLORS[2]!],
  ["system", "System", COLORS[3]!],
] as const;
export const REMAINDER = ["Everything else", REST] as const;
/** The server's own word for what it has not looked at yet. */
export const measured = (parts: StoragePart[]) =>
  parts.filter((p) => p.what !== "Not measured");

export type By = "what" | "county" | "part" | "kind";
export const BY: readonly (readonly [By, string])[] = [
  ["county", "County"],
  ["what", "Content"],
  ["part", "Source or group"],
  ["kind", "File type"],
];
/** What a row opens into. */
const INSIDE: Record<By, By> = {
  what: "county",
  county: "part",
  part: "what",
  kind: "county",
};

export const total = (parts: StoragePart[]) =>
  parts.reduce((sum, p) => sum + p.bytes, 0);

function split(parts: StoragePart[], by: By) {
  return [...Map.groupBy(parts, (p) => p[by] ?? "").entries()]
    .map(([key, own]) => ({ key, parts: own, bytes: total(own) }))
    .toSorted((a, b) => b.bytes - a.bytes);
}

/** On a phone a long name must not push the numbers out of sight. */
const NAME = "text-left wrap-anywhere max-md:w-32 max-md:whitespace-normal";

/** Who uses the space, one column per stage. */
export function Breakdown({ parts, by }: { parts: StoragePart[]; by: By }) {
  const rows = split(parts, by);
  return (
    <div className={table.wrap}>
      <table className={cn(table.table, "whitespace-nowrap")}>
        <thead className={table.head}>
          <tr className="text-right">
            <th className="w-1/4 text-left">
              {BY.find(([k]) => k === by)![1]}
            </th>
            {/* The one that counts is in sight on a phone too. */}
            <th>Total</th>
            <th className="w-1/4 max-md:hidden">
              <span className="sr-only">Share</span>
            </th>
            {PARTS_OF_DISK.map(([stage, name]) => (
              <th key={stage}>{name}</th>
            ))}
            <th>Files</th>
          </tr>
        </thead>
        <tbody className={table.body}>
          {rows.map((row) => (
            <Row key={row.key} row={row} by={by} most={rows[0]!.bytes} />
          ))}
        </tbody>
      </table>
    </div>
  );
}

type RowData = ReturnType<typeof split>[number];

function Row({ row, by, most }: { row: RowData; by: By; most: number }) {
  const [open, setOpen] = useState(false);
  const name = useName(by);
  const inside = open ? split(row.parts, INSIDE[by]) : [];
  return (
    <>
      <tr className="hover:bg-muted/60">
        <th scope="row" className="py-0 pl-2 text-left font-medium">
          <button
            type="button"
            aria-expanded={open}
            onClick={() => setOpen(!open)}
            className="flex min-h-9 w-full items-center gap-1 pointer-coarse:min-h-11 rounded-md focus-visible:ring-3 focus-visible:ring-ring/50 focus-visible:outline-none"
          >
            <ChevronRightIcon
              aria-hidden="true"
              className={cn(
                "size-4 shrink-0 text-muted-foreground transition-transform motion-reduce:transition-none",
                open && "rotate-90",
              )}
            />
            <span className={NAME}>{name(row.key)}</span>
          </button>
        </th>
        <Numbers row={row} most={most} />
      </tr>
      {inside.map((part) => (
        <InsideRow key={part.key} row={part} by={INSIDE[by]} most={most} />
      ))}
    </>
  );
}

function InsideRow({ row, by, most }: { row: RowData; by: By; most: number }) {
  const name = useName(by);
  return (
    <tr className="bg-background">
      <th scope="row" className="py-1.5 pr-3 pl-7 text-left font-normal">
        <div className={NAME}>{name(row.key)}</div>
      </th>
      <Numbers row={row} most={most} />
    </tr>
  );
}

function Numbers({ row, most }: { row: RowData; most: number }) {
  const stages = PARTS_OF_DISK.map(
    ([stage, name, color]) =>
      [total(row.parts.filter((p) => p.stage === stage)), name, color] as const,
  );
  const files = row.parts.some((p) => p.files !== null)
    ? row.parts.reduce((sum, p) => sum + (p.files ?? 0), 0)
    : null;
  const estimated = row.parts.some((p) => p.estimated && p.bytes);
  return (
    <>
      <td className="text-right font-medium">
        {estimated ? (
          <span title="Counted from samples">
            <span aria-hidden="true">≈&thinsp;</span>
            <span className="sr-only">about </span>
          </span>
        ) : null}
        {bytes(row.bytes)}
      </td>
      <td className="max-md:hidden" aria-hidden="true">
        <span className="flex h-2 gap-0.5">
          {stages.map(([size, name, color]) =>
            size ? (
              <span
                key={name}
                className="h-full min-w-px last:rounded-r-sm"
                style={{
                  width: `${(size / most) * 100}%`,
                  background: color,
                }}
              />
            ) : null,
          )}
        </span>
      </td>
      {stages.map(([size, name]) => (
        <td key={name} className="text-right text-muted-foreground">
          {size ? bytes(size) : null}
        </td>
      ))}
      <td className="text-right text-muted-foreground">
        {files === null ? null : short(files)}
      </td>
    </>
  );
}

function useName(by: By) {
  const titles = useTitles();
  return (key: string) =>
    by === "county"
      ? key
        ? (titles.get(key) ?? key)
        : "Whole node"
      : key || "Everything else";
}
