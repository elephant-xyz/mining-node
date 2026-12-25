import { ChevronRightIcon } from "lucide-react";
import { useState } from "react";
import type { Reason } from "../../shared/contract.ts";
import { None } from "@/components/panel";
import { Clock } from "@/components/time";
import { useTitles } from "@/components/county-select";
import { api, useAsk } from "@/lib/api";
import { count, percent } from "@/lib/format";
import { causes, reasonName, type Cause } from "@/lib/reasons";
import { cn } from "@/lib/utils";

const BAR: Record<Reason["kind"], string> = {
  rejected: "bg-warning",
  invalid: "bg-destructive",
  errored: "bg-destructive",
  skipped: "bg-input",
};
const SHOWN = 15;

/** Why records did not come out, biggest cause first; each opens to its places. */
export function Causes({ reasons }: { reasons: Reason[] }) {
  const [all, setAll] = useState(false);
  const list = causes(reasons);
  const total = list.reduce((sum, c) => sum + c.count, 0);
  if (!list.length) return <None>No record was rejected</None>;
  return (
    <ul className="border-t">
      {(all ? list : list.slice(0, SHOWN)).map((cause) => (
        <Row
          key={cause.key}
          cause={cause}
          total={total}
          most={list[0]!.count}
        />
      ))}
      {list.length > SHOWN && !all ? (
        <li className="border-t">
          <button
            type="button"
            onClick={() => setAll(true)}
            className="h-9 w-full px-4 text-left pointer-coarse:h-11 font-medium text-muted-foreground hover:bg-muted hover:text-foreground"
          >
            Show {list.length - SHOWN} more
          </button>
        </li>
      ) : null}
    </ul>
  );
}

function Row({
  cause,
  total,
  most,
}: {
  cause: Cause;
  total: number;
  most: number;
}) {
  const [open, setOpen] = useState(false);
  return (
    <li className="border-t first:border-t-0">
      <button
        type="button"
        aria-expanded={open}
        onClick={() => setOpen(!open)}
        className="grid w-full grid-cols-[1rem_minmax(0,1fr)_5rem_3.5rem] items-center gap-x-3 px-4 py-2 text-left pointer-coarse:min-h-11 hover:bg-muted focus-visible:ring-3 focus-visible:ring-ring/50 focus-visible:outline-none focus-visible:ring-inset sm:grid-cols-[1rem_minmax(0,1fr)_minmax(0,1fr)_5rem_3.5rem]"
      >
        <ChevronRightIcon
          aria-hidden="true"
          className={cn(
            "size-4 text-muted-foreground transition-transform motion-reduce:transition-none",
            open && "rotate-90",
          )}
        />
        <span className="sm:truncate" title={cause.code}>
          {reasonName(cause.code)}
          {cause.kind === "skipped" ? (
            <span className="text-muted-foreground"> (nothing to publish)</span>
          ) : null}
        </span>
        <span aria-hidden="true" className="h-2 max-sm:hidden">
          <span
            className={cn("block h-full rounded-r-sm", BAR[cause.kind])}
            style={{ width: `${Math.max(0.5, (cause.count / most) * 100)}%` }}
          />
        </span>
        <span className="text-right font-medium">{count(cause.count)}</span>
        <span className="text-right text-muted-foreground">
          {percent(cause.count, total)}
        </span>
      </button>
      {open ? <Places places={cause.places} /> : null}
    </li>
  );
}

function Places({ places }: { places: Reason[] }) {
  const titles = useTitles();
  const key = (r: Reason) => `${r.county} ${r.group} ${r.transform}`;
  const [chosen, setChosen] = useState(key(places[0]!));
  const place = places.find((r) => key(r) === chosen) ?? places[0]!;
  return (
    <div className="grid gap-4 bg-background px-4 py-3 sm:pl-11 lg:grid-cols-[18rem_minmax(0,1fr)]">
      <ul className="max-h-72 overflow-y-auto overscroll-contain">
        {places.map((r) => (
          <li key={key(r)}>
            <button
              type="button"
              aria-pressed={r === place}
              onClick={() => setChosen(key(r))}
              className="flex w-full justify-between gap-3 rounded-md px-2 py-1 text-left pointer-coarse:py-3 hover:bg-muted aria-pressed:bg-accent aria-pressed:font-medium aria-pressed:text-accent-foreground"
            >
              <span className="truncate">
                {titles.get(r.county) ?? r.county}, {r.group}
              </span>
              <span>{count(r.count)}</span>
            </button>
          </li>
        ))}
      </ul>
      <Samples place={place} />
    </div>
  );
}

function Samples({ place }: { place: Reason }) {
  const { data, error } = useAsk(
    `samples ${JSON.stringify([place.county, place.transform, place.kind, place.code])}`,
    () => api.samples(place),
  );
  if (error) return <p className="text-muted-foreground">{error.message}</p>;
  if (!data) return <p className="text-muted-foreground">Loading…</p>;
  if (!data.length)
    return <p className="text-muted-foreground">No example is left</p>;
  return (
    <div className="max-h-72 overflow-auto overscroll-contain">
      <table className="w-full text-xs">
        <caption className="sr-only">Newest records with this reason</caption>
        <thead className="text-left text-muted-foreground">
          <tr>
            <th className="pr-4 pb-1 font-normal">Record</th>
            <th className="pr-4 pb-1 font-normal">Source</th>
            <th className="pr-4 pb-1 font-normal">When</th>
            <th className="pb-1 font-normal">Error</th>
          </tr>
        </thead>
        <tbody translate="no">
          {data.map((s, i) => (
            <tr key={i} className="align-top">
              <td className="py-0.5 pr-4 font-mono break-all">{s.record}</td>
              <td className="py-0.5 pr-4">{s.source}</td>
              <td className="py-0.5 pr-4 whitespace-nowrap">
                {s.at ? <Clock at={s.at} /> : null}
              </td>
              <td className="py-0.5 break-words">{s.error}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
