import { ArrowLeftIcon, SettingsIcon } from "lucide-react";
import { ViewTransition, type ReactNode } from "react";
import type { County, Source, StoragePart } from "../../shared/contract.ts";
import { Breakdown, total } from "@/components/breakdown";
import { ProblemRows, StateName } from "@/components/problems";
import { Chart } from "@/components/chart";
import { StartStop } from "@/components/county-actions";
import { KnobsForm } from "@/components/knobs-form";
import { None, Panel, table } from "@/components/panel";
import { RangeChoice } from "@/components/range-choice";
import { PageTransition, Title } from "@/components/shell";
import { HealthMark } from "@/components/status";
import { Clock, Endless, Left, Roughly } from "@/components/time";
import { Track } from "@/components/track";
import { buttonVariants } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import { useSession } from "@/lib/api";
import {
  finished,
  JOINING,
  leftOut,
  refused,
  sourceShare,
  standing,
  whyEndless,
} from "@/lib/county";
import { bytes, count, percent, rate, short } from "@/lib/format";
import { useLive } from "@/lib/live";
import { problemRows, STATES } from "@/lib/problems";
import { problemsAt } from "@/lib/reasons";
import { Link, useParam } from "@/lib/router";
import {
  asRange,
  biggest,
  linesOf,
  OUTCOME_METRICS,
  OUTCOMES,
  partLabel,
  perHour,
  useHistory,
} from "@/lib/series";
import { cn } from "@/lib/utils";
import { GroupTable } from "@/pages/publishing";

export function CountyPage({ name }: { name: string }) {
  const pipeline = useLive("pipeline");
  const county = pipeline?.counties.find((c) => c.name === name);
  return (
    <PageTransition>
      <div className="mx-auto max-w-[100rem] px-4 pt-3 pb-6">
        <Link
          to="/"
          direction="nav-back"
          className="-ml-1 inline-flex h-7 items-center pointer-coarse:h-11 gap-1 rounded-md px-1 text-muted-foreground hover:text-foreground"
        >
          <ArrowLeftIcon className="size-3.5" aria-hidden="true" />
          Pipeline
        </Link>
        {county ? (
          <Content county={county} />
        ) : pipeline ? (
          <>
            <Title>County</Title>
            <h1 className="mt-1 text-lg font-semibold">
              This node has no county “{name}”
            </h1>
            <p className="mt-1 text-muted-foreground">
              A county appears here after its first start.
            </p>
          </>
        ) : (
          <Skeleton className="mt-3 h-dvh" />
        )}
      </div>
    </PageTransition>
  );
}

function Content({ county }: { county: County }) {
  const publishing = useLive("publishing")?.groups.filter(
    (g) => g.county === county.name,
  );
  const problems = useLive("problems");
  const disk = useLive("storage");
  const storage =
    disk && Object.values(disk.parts).filter((p) => p.county === county.name);
  const { canChange } = useSession();
  const { health, note } = standing(county, publishing ?? []);
  const without = leftOut(county);
  const rows = problems
    ? problemRows(
        {
          ...problems,
          reasons: problems.reasons.filter((r) => r.kind !== "skipped"),
        },
        [county],
        county.name,
        // A link to this page would lead nowhere new.
      ).map((r) => ({ ...r, counties: [] }))
    : [];
  return (
    <>
      <Title>{county.title}</Title>
      <div className="mt-1 mb-4 flex flex-wrap items-center justify-between gap-x-4 gap-y-2">
        <div className="flex min-w-0 items-center gap-x-2 max-sm:w-full max-sm:flex-wrap">
          <ViewTransition
            name={`county-${county.name}`}
            share="name"
            default="none"
          >
            <h1 className="w-fit shrink-0 text-lg font-semibold tracking-tight">
              {county.title}
            </h1>
          </ViewTransition>
          <HealthMark health={health} />
          <p className="text-muted-foreground max-sm:basis-full">
            {county.etaAt ? (
              <>
                <Left at={county.etaAt} />
                {without ? `, ${without}` : null}, estimated
                {note ? " · " : null}
              </>
            ) : null}
            {county.running ? note : "Stopped"}
          </p>
        </div>
        <div className="flex gap-2 pointer-coarse:gap-8">
          {canChange ? (
            <Link
              to={`/settings?file=${county.name}&view=raw`}
              className={cn(buttonVariants({ variant: "outline", size: "sm" }))}
            >
              <SettingsIcon aria-hidden="true" />
              Settings File
            </Link>
          ) : null}
          <StartStop county={county}>
            {county.running ? "Stop" : "Start"}
          </StartStop>
        </div>
      </div>
      <div className="grid gap-3">
        {rows.length || (problems && county.running) ? (
          <Panel
            title="Problems"
            aside={
              <Link
                to={problemsAt({ county: county.name })}
                className="underline underline-offset-3 pointer-coarse:-my-3 pointer-coarse:py-3 hover:text-foreground"
              >
                Search and Filter
              </Link>
            }
          >
            {rows.length ? null : (
              <None>
                {problems?.missing.includes(county.name)
                  ? "Not counted yet"
                  : "No problems"}
              </None>
            )}
            {[...Map.groupBy(rows, (r) => r.state)].map(([state, own]) => (
              <section key={state} aria-label={STATES[state].name}>
                <h3 className="border-t px-4 pt-3 pb-2">
                  <StateName state={state} />
                </h3>
                <ProblemRows rows={own} all={state === "stopped"} />
              </section>
            ))}
          </Panel>
        ) : null}
        {county.running ? (
          <>
            <Prepare county={county} />
            <Transform county={county} />
          </>
        ) : (
          <Kept parts={storage} />
        )}
        {publishing?.length ? (
          <Panel title="Upload and Publish">
            <GroupTable
              groups={publishing}
              name={(g) => <span className="font-medium">{g.group}</span>}
            />
          </Panel>
        ) : null}
        <Past county={county.name} />
        {canChange ? (
          <Panel title="Pacing">
            <KnobsForm name={county.name} sources={county.sources} />
          </Panel>
        ) : null}
        {storage?.length ? (
          <Panel title="Storage" aside={bytes(total(storage))}>
            <Breakdown parts={storage} by="part" />
          </Panel>
        ) : null}
      </div>
    </>
  );
}

/** The disk knows what a stopped county has: nobody asks its database. */
function Kept({ parts }: { parts: StoragePart[] | undefined }) {
  const files = (what: string) =>
    (parts ?? []).reduce(
      (sum, p) => (p.what === what ? sum + (p.files ?? 0) : sum),
      0,
    );
  return (
    <Panel title="Mining Is Stopped">
      <p className="px-4 pb-3">
        {parts
          ? `${count(files("Transformed records"))} transformed records are on the disk, and ${count(files("Downloads"))} downloads that are not cleaned up yet. After a start the county goes on from there.`
          : "Counting what is on the disk…"}
      </p>
    </Panel>
  );
}

function Prepare({ county: { sources, joins } }: { county: County }) {
  return (
    <Panel title="Data Sources and Prepare">
      <div className={table.wrap}>
        <table className={table.table}>
          <thead className={table.head}>
            <tr className="text-right">
              <th className="text-left">Source</th>
              <th>Known</th>
              <th>Prepared</th>
              <th className="min-w-48 text-left">Progress</th>
              <th>Rate</th>
              <th>At once</th>
              <th>Gap</th>
              <th>Today</th>
            </tr>
          </thead>
          <tbody className={table.body}>
            {sources.map((s) => (
              <SourceRow key={s.id} source={s} />
            ))}
            {joins.map((j) => (
              <tr key={j.id} className="align-top">
                <Named name={j.id} note={`Joins ${j.sources.join(", ")}`} />
                <td className="text-right">{count(j.total)}</td>
                <td className="text-right">{count(j.done)}</td>
                <td className={cn(j.error && "text-warning")} colSpan={5}>
                  {j.error ?? JOINING[j.state]}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {sources.length ? null : <None>No source has started yet</None>}
    </Panel>
  );
}

const Named = ({ name, note }: { name: string; note: ReactNode }) => (
  <th scope="row" className="py-1.5 pl-4 text-left font-normal">
    <div className="font-medium" translate="no">
      {name}
    </div>
    <div className="text-xs text-muted-foreground" translate="no">
      {note}
    </div>
  </th>
);

function SourceRow({ source: s }: { source: Source }) {
  const share = sourceShare(s);
  return (
    <tr className="align-top whitespace-nowrap">
      <Named name={s.id} note={s.host} />
      <td className="text-right">
        {s.dates
          ? `${s.dates.from} – ${s.dates.to}`
          : s.kind === "bulk"
            ? "One file"
            : count(s.total)}
      </td>
      <td className="text-right">{s.kind === "bulk" ? null : count(s.done)}</td>
      <td>
        <div className="flex h-5 items-center">
          <Track
            className="w-full rounded-full"
            parts={[{ value: share ?? 0, tone: "done" }]}
            total={1}
            label={share === null ? "Unknown" : percent(share, 1)}
          />
        </div>
        <div
          className={cn(
            "max-w-72 text-xs text-muted-foreground",
            s.error && "break-words whitespace-normal text-warning",
          )}
        >
          {s.pausedUntil ? (
            <>
              Paused until <Clock at={s.pausedUntil} />
            </>
          ) : s.complete ? (
            "Done"
          ) : (
            <>
              {s.dates
                ? `Back to ${s.dates.reached}`
                : share === null
                  ? null
                  : percent(share, 1)}
              {s.etaAt ? (
                <>
                  , <Roughly at={s.etaAt} /> left
                </>
              ) : null}
            </>
          )}
          {s.retrying ? ` · ${short(s.retrying)} retrying` : null}
          {s.unavailable ? ` · ${short(s.unavailable)} unavailable` : null}
          {s.dates?.failed ? ` · ${count(s.dates.failed)} dates fail` : null}
          {s.error ? ` · ${s.error}` : null}
        </div>
      </td>
      <td className="text-right">{s.complete ? "–" : rate(s.perMinute)}</td>
      <td className="text-right">
        {s.active} of {s.pace.concurrency}
      </td>
      <td className="text-right">
        {s.pace.gapMs === null ? "–" : `${count(s.pace.gapMs)} ms`}
      </td>
      <td className="text-right">
        {count(s.pace.today)}
        {s.pace.dailyCap ? ` of ${short(s.pace.dailyCap)}` : null}
      </td>
    </tr>
  );
}

function Transform({ county }: { county: County }) {
  return (
    <Panel title="Transform">
      <div className={table.wrap}>
        <table className={table.table}>
          <thead className={table.head}>
            <tr className="text-right">
              <th className="text-left">Data group</th>
              {/* What tells how it goes is in sight on a phone too. */}
              <th>Time left, estimated</th>
              <th>Rejected or failed</th>
              <th>Waiting</th>
              <th>Rate</th>
              <th>Done</th>
              <th>Nothing to publish</th>
              <th>Rejected</th>
              <th>Failed validation</th>
              <th>Errors</th>
            </tr>
          </thead>
          <tbody className={table.body}>
            {county.groups.map((group) => {
              const { key, name, sources, transform: t } = group;
              const why = whyEndless(group, county);
              const bad = refused(t);
              return (
                <tr key={key} className="text-right align-top">
                  <Named name={name} note={sources.join(", ")} />
                  <td className="whitespace-nowrap">
                    {t.etaAt ? (
                      <Roughly at={t.etaAt} />
                    ) : why ? (
                      <Endless why={why} />
                    ) : (
                      "–"
                    )}
                  </td>
                  <td
                    className={cn(
                      bad / finished(t) > 0.05 && "font-medium text-warning",
                    )}
                  >
                    {percent(bad, finished(t))}
                  </td>
                  <td>{count(t.waiting + t.retrying)}</td>
                  <td className="whitespace-nowrap">{rate(t.perMinute)}</td>
                  <td>{count(t.done)}</td>
                  <td>{count(t.skipped)}</td>
                  <td>{count(t.rejected)}</td>
                  <td>{count(t.invalid)}</td>
                  <td>{count(t.errored)}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </Panel>
  );
}

function Past({ county }: { county: string }) {
  const [text, setRange] = useParam("range", "24h");
  const range = asRange(text, "24h");
  const prepared = useHistory(range, {
    metrics: ["prepare"],
    by: "part",
    county,
  });
  const outcomes = useHistory(range, {
    metrics: OUTCOME_METRICS,
    by: "metric",
    county,
  });
  return (
    <section aria-label="History">
      <div className="mt-2 mb-2 flex justify-end">
        <RangeChoice value={range} onChange={setRange} />
      </div>
      <div className="grid gap-3 md:grid-cols-2">
        <Chart
          title="Prepared"
          aside="records per hour"
          shape="bars"
          data={perHour(biggest(prepared.data, partLabel))}
          format={short}
        />
        <Chart
          title="Transform Results"
          aside="records per hour"
          shape="bars"
          data={perHour(linesOf(outcomes.data, OUTCOMES))}
          format={short}
        />
      </div>
    </section>
  );
}
