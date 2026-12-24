import { ArrowLeftIcon, SettingsIcon } from "lucide-react";
import { ViewTransition, type ReactNode } from "react";
import type { County, Group, Source } from "../../shared/contract.ts";
import { Breakdown, total } from "@/components/breakdown";
import { Causes } from "@/components/causes";
import { Chart } from "@/components/chart";
import { StartStop } from "@/components/county-actions";
import { KnobsForm } from "@/components/knobs-form";
import { None, Panel, table } from "@/components/panel";
import { RangeChoice } from "@/components/range-choice";
import { PageTransition } from "@/components/shell";
import { HealthMark } from "@/components/status";
import { Clock, Until } from "@/components/time";
import { Track } from "@/components/track";
import { buttonVariants } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import { useSession } from "@/lib/api";
import { finished, refused, sourceShare, standing } from "@/lib/county";
import { bytes, count, percent, rate, short } from "@/lib/format";
import { useLive } from "@/lib/live";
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
import { ProblemItem } from "@/pages/problems";
import { GroupTable } from "@/pages/publishing";

export function CountyPage({ name }: { name: string }) {
  const pipeline = useLive("pipeline");
  const county = pipeline?.counties.find((c) => c.name === name);
  return (
    <PageTransition>
      <div className="mx-auto max-w-[100rem] px-4 pt-3 pb-16">
        <Link
          to="/"
          direction="nav-back"
          className="-ml-1 inline-flex h-7 items-center gap-1 rounded-md px-1 text-muted-foreground hover:text-foreground"
        >
          <ArrowLeftIcon className="size-3.5" aria-hidden="true" />
          Pipeline
        </Link>
        {county ? (
          <Content county={county} />
        ) : pipeline ? (
          <>
            <title>County · Mining Node</title>
            <h1 className="mt-1 text-lg font-semibold">
              This node has no county “{name}”
            </h1>
            <p className="mt-1 text-muted-foreground">
              A county appears here after its first start.
            </p>
          </>
        ) : (
          <Skeleton className="mt-3 h-96" />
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
  const storage = useLive("storage")?.parts.filter(
    (p) => p.county === county.name,
  );
  const { canChange } = useSession();
  const { health, note } = standing(county, publishing ?? []);
  const items =
    problems?.items.filter((p) => p.counties.includes(county.name)) ?? [];
  const reasons = problems?.reasons.filter(
    (r) => r.county === county.name && r.kind !== "skipped",
  );
  return (
    <>
      <title>{`${county.title} · Mining Node`}</title>
      <div className="mt-1 mb-4 flex flex-wrap items-center justify-between gap-x-4 gap-y-2">
        <div className="flex min-w-0 items-center gap-2">
          <ViewTransition
            name={`county-${county.name}`}
            share="name"
            default="none"
          >
            <h1 className="w-fit truncate text-lg font-semibold tracking-tight">
              {county.title}
            </h1>
          </ViewTransition>
          <HealthMark health={health} />
          <p className="truncate text-muted-foreground">
            {note ??
              (county.etaAt ? (
                <>
                  <Until at={county.etaAt} /> left
                </>
              ) : null)}
          </p>
        </div>
        <div className="flex gap-2">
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
        {items.length ? (
          <Panel title="Problems">
            <ul>
              {items.map((p) => (
                <ProblemItem key={p.id} problem={p} />
              ))}
            </ul>
          </Panel>
        ) : null}
        <Prepare county={county} />
        <Transform groups={county.groups} />
        {publishing?.length ? (
          <Panel title="Upload and Publish">
            <GroupTable
              groups={publishing}
              name={(g) => <span className="font-medium">{g.group}</span>}
            />
          </Panel>
        ) : null}
        <Past county={county.name} />
        {reasons ? (
          <Panel title="Why Records Are Rejected">
            <Causes reasons={reasons} />
          </Panel>
        ) : null}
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
                  {j.error ??
                    {
                      waiting: "Waits for its sources",
                      ready: "Next in line",
                      running: "Joining",
                      completed: "Done",
                      failed: "Failed",
                    }[j.state]}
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
        {s.dates ? `${s.dates.from} – ${s.dates.to}` : count(s.total)}
      </td>
      <td className="text-right">{count(s.done)}</td>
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
            "max-w-72 truncate text-xs text-muted-foreground",
            s.error && "text-warning",
          )}
          title={s.error ?? undefined}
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
                  , <Until at={s.etaAt} /> left
                </>
              ) : null}
            </>
          )}
          {s.retrying ? ` · ${short(s.retrying)} retrying` : null}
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

function Transform({ groups }: { groups: Group[] }) {
  return (
    <Panel title="Transform">
      <div className={table.wrap}>
        <table className={table.table}>
          <thead className={table.head}>
            <tr className="text-right">
              <th className="text-left">Data group</th>
              <th>Waiting</th>
              <th>Rate</th>
              <th>Done</th>
              <th>Nothing to publish</th>
              <th>Rejected</th>
              <th>Failed validation</th>
              <th>Errors</th>
              <th>Rejected or failed</th>
              <th>Left</th>
            </tr>
          </thead>
          <tbody className={table.body}>
            {groups.map(({ key, name, sources, transform: t }) => {
              const bad = refused(t);
              return (
                <tr key={key} className="text-right align-top">
                  <Named name={name} note={sources.join(", ")} />
                  <td>{count(t.waiting + t.retrying)}</td>
                  <td className="whitespace-nowrap">{rate(t.perMinute)}</td>
                  <td>{count(t.done)}</td>
                  <td>{count(t.skipped)}</td>
                  <td>{count(t.rejected)}</td>
                  <td>{count(t.invalid)}</td>
                  <td>{count(t.errored)}</td>
                  <td
                    className={cn(
                      bad / finished(t) > 0.05 && "font-medium text-warning",
                    )}
                  >
                    {percent(bad, finished(t))}
                  </td>
                  <td className="whitespace-nowrap">
                    {t.etaAt ? <Until at={t.etaAt} /> : "–"}
                  </td>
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
      <div className="grid gap-3 lg:grid-cols-2">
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
