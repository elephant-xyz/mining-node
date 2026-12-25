import { ChevronRightIcon, CopyIcon } from "lucide-react";
import { useState } from "react";
import { toast } from "sonner";
import {
  REST,
  type FailureStep,
  type Found,
  type Reason,
  type Sample,
} from "../../shared/contract.ts";
import { None } from "@/components/panel";
import { Clock, Soon } from "@/components/time";
import { Button } from "@/components/ui/button";
import { useTitles } from "@/components/county-select";
import { api, useAsk } from "@/lib/api";
import { count, moment, percent } from "@/lib/format";
import {
  causes,
  reasonName,
  sameAs,
  stepOf,
  STEPS,
  type Cause,
} from "@/lib/reasons";
import { cn, copy } from "@/lib/utils";

const BAR: Record<Reason["kind"], string> = {
  rejected: "bg-warning",
  invalid: "bg-destructive",
  errored: "bg-destructive",
  skipped: "bg-input",
  // These may still work out.
  list: "bg-warning",
  download: "bg-warning",
  join: "bg-warning",
  retrying: "bg-warning",
  blocked: "bg-destructive",
  publish: "bg-warning",
};
const SHOWN = 15;
/** Beside other steps, so that all of them are in sight. */
const SHOWN_OF_MANY = 6;

/** What fails, by step in the order a record takes them. */
export function Failures({ reasons }: { reasons: Reason[] }) {
  const by = Map.groupBy(reasons, (r) => stepOf(r.kind));
  if (!reasons.length) return <None>Nothing fails here</None>;
  return (Object.keys(STEPS) as FailureStep[]).map((step) => {
    const own = by.get(step);
    return own ? (
      <section key={step} aria-label={STEPS[step].name}>
        <h3 className="border-t px-4 pt-4 pb-2 font-semibold">
          {STEPS[step].name}{" "}
          <span className="ml-1 text-xs font-normal text-muted-foreground">
            {STEPS[step].note}
          </span>
        </h3>
        <Causes
          // Another choice of steps starts with its own length.
          key={by.size}
          reasons={own}
          shown={by.size > 1 ? SHOWN_OF_MANY : SHOWN}
        />
      </section>
    ) : null;
  });
}

/** Biggest cause first; each opens to its places. */
function Causes({ reasons, shown }: { reasons: Reason[]; shown: number }) {
  const [all, setAll] = useState(false);
  const list = causes(reasons);
  const total = list.reduce((sum, c) => sum + c.count, 0);
  return (
    <ul className="border-t">
      {(all ? list : list.slice(0, shown)).map((cause) => (
        <Row
          key={cause.key}
          cause={cause}
          total={total}
          most={list[0]!.count}
        />
      ))}
      {list.length > shown && !all ? (
        <li className="border-t">
          <button
            type="button"
            onClick={() => setAll(true)}
            className="h-9 w-full px-4 text-left pointer-coarse:h-11 font-medium text-muted-foreground hover:bg-muted hover:text-foreground"
          >
            Show {list.length - shown} more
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
  const titles = useTitles();
  const { county, group } = cause.places[0]!;
  const where =
    cause.places.length === 1
      ? `${titles.get(county) ?? county}, ${group}`
      : `${cause.places.length} places`;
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
        <span
          className="flex min-w-0 gap-x-1.5 max-sm:flex-wrap"
          title={reasonName(cause.code)}
        >
          <span className="max-sm:wrap-anywhere sm:truncate">
            {cause.kind === "list" ? "Dates without a list: " : null}
            {cause.kind === "retrying" ? "Tried again: " : null}
            {cause.kind === "blocked" ? "Holds up the others: " : null}
            {reasonName(cause.code)}
          </span>
          {/* Long errors are cut, not where they happen. */}
          <span className="text-muted-foreground sm:shrink-0">
            {cause.kind === "skipped" ? "(nothing to publish) " : null}
            {where}
          </span>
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
  const alone =
    places.length > 1 && places.every((r) => r.county === place.county);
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
              <span className="min-w-0 wrap-break-word">
                {alone ? null : `${titles.get(r.county) ?? r.county}, `}
                {r.group}
                {places.some(
                  (p) =>
                    p !== r && p.county === r.county && p.group === r.group,
                )
                  ? `, ${r.transform}`
                  : null}
              </span>
              <span>{count(r.count)}</span>
            </button>
          </li>
        ))}
      </ul>
      {place.code === REST ? (
        <p className="text-muted-foreground">
          Too many different reasons to keep apart.
          {place.kind === "skipped"
            ? null
            : " A search in the county finds their records, too."}
        </p>
      ) : (
        <Samples place={place} />
      )}
    </div>
  );
}

function Samples({ place }: { place: Reason }) {
  const titles = useTitles();
  const { county, group, transform, code } = place;
  const { data, error } = useAsk(
    `samples ${JSON.stringify([county, group, transform, sameAs(place)])}`,
    (signal) => api.samples(place, signal),
  );
  return (
    <Records
      records={data}
      error={error}
      none="No example is left"
      title={`${titles.get(county) ?? county}, ${group}: ${reasonName(code)} (${count(place.count)})`}
    />
  );
}

/** Records with their errors, and a way to take them along. */
export function Records({
  records,
  error,
  none,
  title,
}: {
  records: (Sample & Partial<Found>)[] | undefined;
  error: Error | undefined;
  none: string;
  /** Leads the copied text. */
  title: string;
}) {
  if (!records)
    return (
      <p className="text-muted-foreground" role="status">
        {error?.message ?? "Loading…"}
      </p>
    );
  if (!records.length) return <p className="text-muted-foreground">{none}</p>;
  // A column that says nothing is left out.
  const has = (key: keyof Found) => records.some((r) => r[key] != null);
  // A rejected record has none: the reason above says it all.
  const errors = has("error") || has("full");
  const cell = "py-1 pr-4 whitespace-nowrap";
  return (
    <div className="min-w-0">
      <div className="mb-1 flex min-h-7 items-center justify-between gap-3 text-xs text-muted-foreground">
        {records.length < 50
          ? null
          : has("at") && !has("group")
            ? "The newest 50"
            : "The first 50"}
        <Button
          variant="outline"
          size="sm"
          className="ml-auto"
          onClick={() =>
            void copy(copied(title, records)).then((done) =>
              done
                ? toast.success(
                    `Copied ${records.length === 1 ? "one record" : `${records.length} records`}`,
                  )
                : toast.error("The browser does not allow copying"),
            )
          }
        >
          <CopyIcon aria-hidden="true" />
          Copy
        </Button>
      </div>
      <div className="max-h-80 overflow-auto overscroll-contain">
        <table className={cn("text-xs", errors && "w-full")}>
          <caption className="sr-only">{title}</caption>
          <thead className="text-left text-muted-foreground *:*:pr-4 *:*:pb-1 *:*:font-normal *:*:whitespace-nowrap">
            <tr>
              <th>Record</th>
              {has("group") ? <th>Where</th> : null}
              {has("source") ? <th>Source</th> : null}
              {has("at") ? <th>When</th> : null}
              {has("attempts") ? <th className="text-right">Tries</th> : null}
              {has("retryAt") ? <th>Next try</th> : null}
              {errors ? <th className="w-full">Error</th> : null}
            </tr>
          </thead>
          <tbody translate="no">
            {records.map((r, i) => (
              <tr key={i} className="align-top">
                <td className="py-1 pr-4 font-mono break-all max-sm:min-w-28 sm:min-w-36">
                  {r.record}
                </td>
                {has("group") ? (
                  <td className={cell}>
                    {r.group}, {STEPS[stepOf(r.kind!)].name.toLowerCase()}
                  </td>
                ) : null}
                {has("source") ? <td className={cell}>{r.source}</td> : null}
                {has("at") ? (
                  <td className={cell}>{r.at ? <Clock at={r.at} /> : null}</td>
                ) : null}
                {has("attempts") ? (
                  <td className={cn(cell, "text-right")}>
                    {r.attempts === null ? null : count(r.attempts)}
                  </td>
                ) : null}
                {has("retryAt") ? (
                  <td className={cell}>
                    {r.retryAt ? <Soon at={r.retryAt} /> : null}
                  </td>
                ) : null}
                {errors ? (
                  <td className="min-w-64 py-1 break-words">
                    <Told sample={r} />
                  </td>
                ) : null}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function Told({ sample: { error, full } }: { sample: Sample }) {
  const text = error ? reasonName(error) : full ? "Cause unknown" : null;
  return full ? (
    <details>
      <summary className="cursor-pointer pointer-coarse:py-2">{text}</summary>
      <pre className="my-1 rounded-md bg-muted p-2 font-mono wrap-anywhere whitespace-pre-wrap">
        {full}
      </pre>
    </details>
  ) : (
    text
  );
}

/** For a chat or an issue: everything that the page shows, as plain text. */
const copied = (title: string, records: (Sample & Partial<Found>)[]) =>
  [
    title,
    ...records.map((r) =>
      [
        r.record,
        r.group,
        r.source,
        r.at && moment(r.at),
        r.attempts && `${r.attempts} ${r.attempts === 1 ? "try" : "tries"}`,
        r.retryAt && `next try ${moment(r.retryAt)}`,
        r.full ?? r.error,
      ]
        .filter(Boolean)
        .join(" | "),
    ),
  ].join("\n");
