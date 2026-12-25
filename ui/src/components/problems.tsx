import { ChevronRightIcon, CopyIcon } from "lucide-react";
import { useState } from "react";
import { toast } from "sonner";
import {
  REST,
  type Found,
  type Reason,
  type Sample,
} from "../../shared/contract.ts";
import { useTitles } from "@/components/county-select";
import { SeverityMark } from "@/components/status";
import { Ago, Clock, Since, Soon, Until } from "@/components/time";
import { Button } from "@/components/ui/button";
import { api, useAsk } from "@/lib/api";
import { count, moment, readable } from "@/lib/format";
import { useLive } from "@/lib/live";
import { Link } from "@/lib/router";
import { partOfRow, STATES, type Row, type State } from "@/lib/problems";
import { reasonName, sameAs, stepOf, STEPS } from "@/lib/reasons";
import { cn, copy } from "@/lib/utils";

/** What the state of a problem means, in words beside its name. */
export const StateName = ({ state }: { state: State }) => (
  <span className="flex flex-wrap items-center gap-x-2">
    {state === "rejected" ? null : (
      <span aria-hidden="true">
        <SeverityMark severity={state === "stopped" ? "stop" : "slow"} />
      </span>
    )}
    <span className="font-semibold">{STATES[state].name}</span>
    <span className="text-xs font-normal text-muted-foreground">
      {STATES[state].note}
    </span>
  </span>
);

/** How many lines are in sight before somebody asks for more. */
const SHOWN = 8;

/** One line for each problem, which opens to what is known about it. */
export function ProblemRows({
  rows,
  all,
  opened = false,
}: {
  rows: Row[];
  all: boolean;
  /** Whether the first look is into the rows. */
  opened?: boolean;
}) {
  const [more, setMore] = useState(false);
  const shown = all || more ? rows : rows.slice(0, SHOWN);
  return (
    <ul className="border-t">
      {shown.map((row) => (
        <Line key={row.key} row={row} opened={opened} />
      ))}
      {shown.length < rows.length ? (
        <li className="border-t">
          <button
            type="button"
            onClick={() => setMore(true)}
            className="h-9 w-full rounded-b-lg px-4 text-left pointer-coarse:h-11 font-medium text-muted-foreground hover:bg-muted hover:text-foreground"
          >
            Show {rows.length - shown.length} more
          </button>
        </li>
      ) : null}
    </ul>
  );
}

const LINE =
  "grid w-full grid-cols-[1rem_minmax(0,1fr)_auto] items-baseline gap-x-3 px-4 py-2 text-left sm:grid-cols-[1rem_minmax(0,5fr)_minmax(0,6fr)_8rem]";

function Line({ row, opened }: { row: Row; opened: boolean }) {
  const [open, setOpen] = useState(opened);
  const stopped = row.state === "stopped";
  const opens =
    row.reasons.length > 0 ||
    !!row.detail ||
    (!!row.hint && row.why !== row.hint) ||
    isPace(row) ||
    row.counties.length === 1;
  const line = (
    <>
      {opens ? (
        <ChevronRightIcon
          aria-hidden="true"
          className={cn(
            "size-4 self-start text-muted-foreground transition-transform motion-reduce:transition-none mt-0.5",
            open && "rotate-90",
          )}
        />
      ) : (
        <span />
      )}
      <span
        className={cn("font-medium wrap-anywhere", stopped && "sm:col-span-2")}
      >
        {row.title}
      </span>
      <span
        className={cn(
          "text-muted-foreground max-sm:col-span-2 max-sm:col-start-2 max-sm:row-start-2",
          // Advice is read in full, an error is only recognised.
          stopped
            ? "max-w-[75ch] sm:col-span-2 sm:col-start-2 sm:row-start-2"
            : open
              ? "wrap-anywhere"
              : "max-sm:line-clamp-2 max-sm:wrap-anywhere sm:truncate",
        )}
        title={stopped ? undefined : (row.why ?? undefined)}
      >
        {row.why}
      </span>
      <span className="text-right whitespace-nowrap text-muted-foreground">
        {row.count !== null ? (
          <span className="font-medium text-foreground">
            {count(row.count)}
          </span>
        ) : row.retryAt ? (
          <>
            retry in <Until at={row.retryAt} />
          </>
        ) : row.since ? (
          <>
            for <Since at={row.since} />
          </>
        ) : null}
      </span>
    </>
  );
  return (
    <li className="border-t first:border-t-0">
      {opens ? (
        <button
          type="button"
          aria-expanded={open}
          onClick={() => setOpen(!open)}
          className={cn(
            LINE,
            "pointer-coarse:min-h-11 hover:bg-muted focus-visible:ring-3 focus-visible:ring-ring/50 focus-visible:outline-none focus-visible:ring-inset",
          )}
        >
          {line}
        </button>
      ) : (
        <div className={LINE}>{line}</div>
      )}
      {open && opens ? (
        <div className="grid gap-3 bg-background px-4 py-3 sm:pl-11">
          {row.hint && row.why !== row.hint ? (
            <p className="max-w-[75ch]">{row.hint}</p>
          ) : null}
          {row.since && row.retryAt ? (
            <p>
              Fails for <Since at={row.since} />
            </p>
          ) : null}
          {isPace(row) ? <LastStart /> : null}
          {row.counties.length === 1 ? (
            <CountyLink name={row.counties[0]!} />
          ) : null}
          {row.reasons.length ? <Behind reasons={row.reasons} /> : null}
          {row.detail && (!row.reasons.length || row.step === "download") ? (
            <p
              className="font-mono text-xs wrap-anywhere whitespace-pre-line text-muted-foreground"
              translate="no"
            >
              {readable(row.detail)}
            </p>
          ) : null}
        </div>
      ) : null}
    </li>
  );
}
const isPace = ({ key }: Row) => key.startsWith("pace:");

function CountyLink({ name }: { name: string }) {
  const titles = useTitles();
  return (
    <Link
      to={`/county/${name}`}
      className="w-fit underline underline-offset-3 pointer-coarse:-my-3 pointer-coarse:py-3"
    >
      Open {titles.get(name) ?? name}
    </Link>
  );
}

/** What happened last to the node may be why it is slow. */
function LastStart() {
  const node = useLive("node");
  return node?.startedAt ? (
    <p>
      The node last started <Ago at={node.startedAt} />
      {node.version ? `, version ${node.version}` : null}.
    </p>
  ) : null;
}

/** The records of a problem, one cause or one place at a time. */
function Behind({ reasons }: { reasons: Reason[] }) {
  const titles = useTitles();
  const [chosen, setChosen] = useState(partOfRow(reasons[0]!));
  const one = reasons.find((r) => partOfRow(r) === chosen) ?? reasons[0]!;
  const every = (key: "county" | "group" | "code" | "kind") =>
    reasons.every((r) => r[key] === one[key]);
  const label = (r: Reason) =>
    [
      every("county") ? null : (titles.get(r.county) ?? r.county),
      every("group") ? null : r.group,
      // Dates and records of one source.
      every("kind") ? null : r.kind === "list" ? "Dates" : "Records",
      // Two transforms can make records of one data group.
      reasons.some(
        (p) =>
          p !== r &&
          p.county === r.county &&
          p.group === r.group &&
          p.transform !== r.transform,
      )
        ? r.transform
        : null,
      every("code") || !every("county") || !every("group")
        ? null
        : reasonName(r.code),
    ]
      .filter(Boolean)
      .join(", ");
  const records =
    one.code === REST ? (
      <p className="text-muted-foreground">
        Too many different reasons to keep apart.
        {one.kind === "skipped"
          ? null
          : " A search in the county finds their records, too."}
      </p>
    ) : (
      <Samples place={one} />
    );
  if (reasons.length === 1) return records;
  return (
    <div className="grid gap-4 lg:grid-cols-[18rem_minmax(0,1fr)]">
      <ul className="max-h-72 overflow-y-auto overscroll-contain">
        {reasons.map((r) => (
          <li key={partOfRow(r)}>
            <button
              type="button"
              aria-pressed={r === one}
              onClick={() => setChosen(partOfRow(r))}
              className="flex w-full justify-between gap-3 rounded-md px-2 py-1 text-left pointer-coarse:py-3 hover:bg-muted aria-pressed:bg-accent aria-pressed:font-medium aria-pressed:text-accent-foreground"
            >
              <span className="min-w-0 wrap-anywhere">{label(r)}</span>
              {r.kind === "publish" ? null : <span>{count(r.count)}</span>}
            </button>
          </li>
        ))}
      </ul>
      {records}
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
                    {r.group}, {STEPS[stepOf(r.kind!)].toLowerCase()}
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
