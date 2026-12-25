import { ChevronRightIcon } from "lucide-react";
import { Fragment, memo, useMemo, ViewTransition, type ReactNode } from "react";
import {
  STAGES,
  type County,
  type Group,
  type Join,
  type Pipeline,
  type PublishGroup,
  type Source,
  type Stage,
  type Storage,
} from "../../shared/contract.ts";
import { StartStop } from "@/components/county-actions";
import { PageTransition, Title } from "@/components/shell";
import { Spark } from "@/components/spark";
import { HealthMark, PhaseMark, SeverityMark } from "@/components/status";
import { Ago, Clock, Roughly, Until } from "@/components/time";
import { Track } from "@/components/track";
import { Skeleton } from "@/components/ui/skeleton";
import {
  finished,
  isDone,
  isWorking,
  PHASE_NAMES,
  refused,
  sourceShare,
  standing,
  summarize,
} from "@/lib/county";
import { bytes, count, percent, rate, readable, short } from "@/lib/format";
import { useLive } from "@/lib/live";
import { Link, useParam } from "@/lib/router";
import { cn } from "@/lib/utils";

const NAMES: Record<Stage, string> = {
  source: "Data Source",
  prepare: "Prepare",
  transform: "Transform",
  upload: "Upload",
  publish: "Publish",
};

// One set of columns for the heads, the counties and what opens under them.
const COLUMNS =
  "lg:grid-cols-[minmax(10.5rem,1.15fr)_minmax(8rem,.8fr)_minmax(10.5rem,1.15fr)_minmax(12rem,1.35fr)_minmax(9.5rem,1fr)_minmax(9.5rem,1fr)_2.75rem]";
const ROW = "lg:col-span-full lg:grid lg:grid-cols-subgrid";
const NONE: PublishGroup[] = [];

export function PipelinePage() {
  const pipeline = useLive("pipeline");
  const publishing = useLive("publishing");
  const [open, setOpen] = useParam("open");
  const byCounty = useMemo(
    () => Map.groupBy(publishing?.groups ?? [], (g) => g.county),
    [publishing],
  );
  const opened = open.split(",").filter(Boolean);
  const running = pipeline?.counties.filter((c) => c.running) ?? [];
  const stopped = pipeline?.counties.filter((c) => !c.running) ?? [];
  return (
    <PageTransition>
      <Title>Pipeline</Title>
      <h1 className="sr-only">Pipeline</h1>
      <FirstProblems />
      <Slowdown />
      {pipeline ? (
        <div role="table" aria-label="Counties by stage">
          <div className={cn("lg:grid", COLUMNS)}>
            <Heads
              totals={pipeline.totals}
              counties={running}
              groups={publishing?.groups ?? NONE}
            />
            {running.map((county) => (
              <CountyRow
                key={county.name}
                county={county}
                publishing={byCounty.get(county.name) ?? NONE}
                open={opened.includes(county.name)}
                onToggle={setOpen}
                opened={open}
              />
            ))}
          </div>
          <Stopped counties={stopped} />
        </div>
      ) : (
        <Loading />
      )}
    </PageTransition>
  );
}

// ------------------------------------------------------------------- heads

function Heads({
  totals,
  counties,
  groups,
}: {
  totals: Pipeline["totals"];
  counties: County[];
  groups: PublishGroup[];
}) {
  const storage = useLive("storage");
  const sources = counties.flatMap((c) => c.sources);
  const inPhase = (...phases: PublishGroup["phase"][]) =>
    groups.filter((g) => !g.dryRun && phases.includes(g.phase)).length;
  const open = sources.filter((s) => !s.complete).length;
  const { prepare, transform, upload, publish } = totals;
  return (
    <div
      role="row"
      className={cn(
        "border-b bg-card max-lg:grid max-lg:grid-cols-2 min-[35rem]:max-lg:grid-cols-3 min-[56rem]:max-lg:grid-cols-[1.2fr_.85fr_1.1fr_1.15fr_.9fr_.95fr] lg:sticky lg:top-12 lg:z-20",
        ROW,
      )}
    >
      <WholeNode counties={counties} />
      <Head
        stage="source"
        figure={short(addTotals(sources))}
        unit="known"
        notes={[
          open
            ? `${open} of ${sources.length} open`
            : sources.length
              ? `${sources.length} sources, all done`
              : null,
        ]}
      />
      <Head
        stage="prepare"
        figure={rate(prepare.perMinute)}
        values={prepare.spark}
        notes={[`${short(prepare.waiting)} waiting`, space(storage, "prepare")]}
      />
      <Head
        stage="transform"
        figure={rate(transform.perMinute)}
        values={transform.spark}
        notes={[
          `${short(transform.waiting)} waiting`,
          space(storage, "transform"),
        ]}
      />
      <Head
        stage="upload"
        figure={short(upload.lastDay)}
        unit="in 24 h"
        notes={[
          `${inPhase("queued", "reading", "building", "upload-queued", "uploading")} in line`,
          space(storage, "upload"),
        ]}
      />
      <Head
        stage="publish"
        figure={short(publish.lastDay)}
        unit={
          <>
            <span className="min-[56rem]:max-xl:hidden">proposed </span>in 24 h
          </>
        }
        notes={[`${groups.filter((g) => g.pr).length} in review`]}
      />
      <span role="columnheader" className="max-lg:hidden">
        <span className="sr-only">Actions</span>
      </span>
    </div>
  );
}

const addTotals = (sources: Source[]) =>
  sources.reduce((sum, s) => sum + (s.total ?? s.done), 0);
const space = (storage: Storage | undefined, stage: string) =>
  storage
    ? bytes(
        Object.values(storage.parts).reduce(
          (sum, p) => (p.stage === stage ? sum + p.bytes : sum),
          0,
        ),
      )
    : null;

function Head({
  stage,
  figure,
  unit,
  values,
  notes,
}: {
  stage: Stage;
  figure: string;
  unit?: ReactNode;
  values?: number[];
  notes: (string | null)[];
}) {
  return (
    <div role="columnheader" className={HEAD}>
      <div className="font-semibold">{NAMES[stage]}</div>
      <div className="flex items-end justify-between gap-2">
        <Figure unit={unit}>{figure}</Figure>
        {values?.some((v) => v > 0) ? <Spark values={values} /> : null}
      </div>
      <Notes>
        {notes.map((note) => (note ? <span key={note}>{note}</span> : null))}
      </Notes>
    </div>
  );
}
const HEAD =
  "min-w-0 border-l px-3 py-3 [@media(max-height:30rem)]:py-1.5 max-lg:border-b lg:first:border-l-0 lg:first:pl-4";
const Figure = ({
  unit,
  children,
}: {
  unit?: ReactNode;
  children: ReactNode;
}) => (
  <div
    className={cn(
      "flex items-baseline gap-1 text-xl leading-7 font-semibold tracking-tight whitespace-nowrap",
      unit ? "min-w-0" : "shrink-0",
    )}
  >
    <span className="block first-letter:uppercase">{children}</span>
    {unit ? (
      <span className="truncate text-xs font-normal tracking-normal text-muted-foreground">
        {unit}
      </span>
    ) : null}
  </div>
);
/** A line of short facts. Each is cut on its own when there is no room. */
const Notes = ({ children }: { children: ReactNode }) => (
  <div className="flex h-4 items-center gap-x-3 text-xs leading-4 text-muted-foreground *:min-w-0 *:truncate">
    {children}
  </div>
);

/** When the last county would be through. */
function WholeNode({ counties }: { counties: County[] }) {
  const open = counties.filter((c) => !isDone(c));
  const ends = open.flatMap((c) => c.etaAt ?? []);
  const unknown = open.length - ends.length;
  return (
    <div
      role="columnheader"
      className={HEAD}
      title="An estimate at the speed of the last 24 hours, until every known record is transformed. Unknown: too little work in that time to tell."
    >
      <div className="font-semibold">County</div>
      {ends.length ? (
        <Figure unit="left, estimated">
          <Roughly at={Math.max(...ends)} />
        </Figure>
      ) : (
        <Figure unit={open.length ? "time left unknown" : undefined}>
          {open.length ? "–" : "All done"}
        </Figure>
      )}
      <Notes>
        <span>{counties.length} running</span>
        {ends.length && unknown ? <span>{unknown} unknown</span> : null}
      </Notes>
    </div>
  );
}

// ------------------------------------------------------------------ county

/** A cell stands on its stretch of the county's pipe. */
function Cell({
  stage,
  figure,
  aside,
  note,
  track,
  open,
}: {
  stage: Stage;
  /** A narrow window shows the stages only of an open county. */
  open: boolean;
  figure: ReactNode;
  aside?: ReactNode;
  note?: ReactNode;
  track: ReactNode;
}) {
  return (
    <div
      role="cell"
      className={cn(
        "flex min-w-0 flex-col justify-end gap-1.5 max-lg:grid max-lg:grid-cols-[6rem_1fr] max-lg:gap-y-1 max-lg:py-1",
        !open && "max-lg:hidden",
      )}
    >
      <span className="text-xs text-muted-foreground lg:hidden">
        {NAMES[stage]}
      </span>
      <div className="min-w-0 lg:px-3">
        <div className="flex justify-between gap-2 whitespace-nowrap">
          <span className="truncate font-medium">{figure}</span>
          {aside ? (
            <span className="text-muted-foreground">{aside}</span>
          ) : null}
        </div>
        <Notes>{note}</Notes>
      </div>
      <div className="max-lg:col-start-2">{track}</div>
    </div>
  );
}

const CountyRow = memo(function CountyRow({
  county,
  publishing,
  open,
  opened,
  onToggle,
}: {
  county: County;
  publishing: PublishGroup[];
  open: boolean;
  /** All open counties, as the address has them. */
  opened: string;
  onToggle: (opened: string) => void;
}) {
  const s = summarize(county, publishing);
  const t = s.transform;
  const all = finished(t) + t.waiting + t.retrying + (t.upstream ?? 0);
  const bad = refused(t);
  const { lead } = s;
  const { health, note } = standing(county, publishing);
  const id = `open-${county.name}`;
  // Not while it is counted, or while it moves to a new configuration.
  const known = county.sources.length > 0;
  const tracks: Record<Stage, ReactNode> = {
    source: (
      <Track
        className="lg:rounded-l-full"
        parts={[
          {
            value: county.sources.filter((x) => x.complete || x.total).length,
            tone: "done",
          },
        ]}
        total={county.sources.length}
        label="Sources whose records are known"
      />
    ),
    prepare: (
      <Track
        parts={[{ value: s.prepareShare ?? 0, tone: "done" }]}
        total={1}
        label={`${percent(s.prepareShare ?? 0, 1)} prepared`}
      />
    ),
    transform: <TransformTrack transform={t} total={all} />,
    upload: (
      <Track
        parts={[{ value: s.packed, tone: "done" }]}
        total={t.done}
        label={`${percent(s.packed, t.done)} packed for upload`}
      />
    ),
    publish: (
      <Track
        className="lg:rounded-r-full"
        parts={[{ value: s.published, tone: "done" }]}
        total={t.done}
        label={`${percent(s.published, t.done)} published`}
      />
    ),
  };
  return (
    <>
      <div
        role="row"
        className={cn(
          "border-b bg-card max-lg:relative max-lg:px-4 max-lg:py-3 lg:h-14",
          "has-[button[aria-expanded]:hover]:bg-muted/60",
          open && "lg:border-b-0",
          ROW,
        )}
      >
        <div
          role="rowheader"
          className="flex min-w-0 items-center gap-1 max-lg:pr-14 lg:pl-1.5"
        >
          <button
            type="button"
            aria-expanded={open}
            aria-controls={id}
            aria-label={`${open ? "Close" : "Open"} ${county.title}`}
            onClick={() => {
              const rest = opened
                .split(",")
                .filter((name) => name && name !== county.name);
              onToggle((open ? rest : [...rest, county.name]).join());
            }}
            className="grid size-8 shrink-0 place-items-center rounded-md pointer-coarse:-m-1.5 pointer-coarse:size-11 text-muted-foreground hover:text-foreground focus-visible:ring-3 focus-visible:ring-ring/50 focus-visible:outline-none"
          >
            <ChevronRightIcon
              aria-hidden="true"
              className={cn(
                "size-4 transition-transform motion-reduce:transition-none",
                open && "rotate-90",
              )}
            />
          </button>
          <div className="min-w-0">
            <div className="flex items-center gap-1.5">
              <ViewTransition
                name={`county-${county.name}`}
                share="name"
                default="none"
              >
                <Link
                  to={`/county/${county.name}`}
                  direction="nav-forward"
                  className="truncate font-semibold underline-offset-3 pointer-coarse:-my-3 pointer-coarse:py-3 hover:underline"
                >
                  {county.title}
                </Link>
              </ViewTransition>
              <HealthMark health={health} />
            </div>
            <div
              className="h-4 truncate text-xs leading-4 text-muted-foreground max-lg:h-auto max-lg:min-h-4 max-lg:whitespace-normal lg:pointer-coarse:line-clamp-2 lg:pointer-coarse:h-auto lg:pointer-coarse:whitespace-normal"
              title={note ?? undefined}
            >
              {county.etaAt ? (
                <>
                  <span className="inline-block first-letter:uppercase">
                    <Roughly at={county.etaAt} />
                  </span>{" "}
                  left{note ? " · " : null}
                </>
              ) : null}
              {note ??
                (!county.etaAt && isDone(county)
                  ? "Everything transformed"
                  : null)}
            </div>
          </div>
        </div>
        {open ? null : (
          <div role="cell" className="pt-2 lg:hidden">
            <div className="grid grid-cols-5 gap-px">
              {STAGES.map((stage) => (
                <Fragment key={stage}>{tracks[stage]}</Fragment>
              ))}
            </div>
            <div className="mt-1.5 flex gap-4 text-xs text-muted-foreground">
              <span>{rate(s.preparePerMinute)} prepared</span>
              <span>{rate(t.perMinute)} transformed</span>
            </div>
          </div>
        )}
        <Cell
          open={open}
          stage="source"
          figure={known ? sourceCount(county.sources) : count(null)}
          note={<span>{knownRecords(county.sources, s.total)}</span>}
          track={tracks.source}
        />
        <Cell
          open={open}
          stage="prepare"
          figure={count(s.prepared)}
          aside={s.preparePerMinute ? rate(s.preparePerMinute) : null}
          note={
            s.pausedUntil ? (
              <span>
                Paused until <Clock at={s.pausedUntil} />
              </span>
            ) : s.prepareShare === 1 ? (
              <span>Done</span>
            ) : s.prepareEtaAt ? (
              <span>
                {percent(s.prepareShare ?? 0, 1)},{" "}
                <Roughly at={s.prepareEtaAt} /> left
              </span>
            ) : s.prepareShare !== null ? (
              <span>{percent(s.prepareShare, 1)}</span>
            ) : null
          }
          track={tracks.prepare}
        />
        <Cell
          open={open}
          stage="transform"
          figure={count(known ? finished(t) : null)}
          aside={t.perMinute ? rate(t.perMinute) : null}
          note={
            known ? (
              <>
                <span>{short(t.waiting + t.retrying)} waiting</span>
                {bad > 0 ? <Refused part={bad} of={finished(t)} /> : null}
              </>
            ) : null
          }
          track={tracks.transform}
        />
        <Cell
          open={open}
          stage="upload"
          figure={
            s.newRecords
              ? `${count(s.newRecords)} new`
              : lead
                ? "Nothing new"
                : count(null)
          }
          note={lead ? <Phase group={lead} /> : null}
          track={tracks.upload}
        />
        <Cell
          open={open}
          stage="publish"
          figure={count(lead ? s.published : null)}
          note={<Review groups={publishing} />}
          track={tracks.publish}
        />
        <div
          role="cell"
          className="grid place-items-center max-lg:absolute max-lg:top-3 max-lg:right-4 max-lg:pointer-coarse:top-2"
        >
          <StartStop county={county} variant="ghost" size="icon-sm" />
        </div>
      </div>
      {open ? <Inside id={id} county={county} publishing={publishing} /> : null}
    </>
  );
});

/** A walk through dates finds its records on the way. */
function knownRecords(sources: Source[], total: number | null) {
  if (total !== null) return `${short(total)} records`;
  const open = sources.filter((s) => !s.complete).length;
  return open ? `${open} open` : sources.length ? "All done" : null;
}
const sourceCount = (sources: Source[]) =>
  `${sources.length} ${sources.length === 1 ? "source" : "sources"}`;

/** Loud only when the share is worth a look. */
function Refused({ part, of }: { part: number; of: number }) {
  return (
    <span className={part / of > 0.05 ? "text-warning" : undefined}>
      {percent(part, of)} rejected
    </span>
  );
}

function TransformTrack({
  transform: t,
  total,
}: {
  transform: Group["transform"];
  total: number;
}) {
  return (
    <Track
      parts={[
        { value: t.done + t.skipped, tone: "done" },
        { value: t.rejected, tone: "warning" },
        { value: t.invalid + t.errored, tone: "destructive" },
        { value: t.waiting + t.retrying, tone: "quiet" },
      ]}
      total={total}
      label={`${count(t.done)} done, ${count(t.skipped)} skipped, ${count(t.rejected)} rejected, ${count(t.invalid + t.errored)} failed, ${count(t.waiting + t.retrying)} waiting, of ${count(total)}`}
    />
  );
}

function Phase({ group }: { group: PublishGroup }) {
  const { phase, progress } = group;
  return (
    <span className="flex min-w-0 items-center gap-1">
      <PhaseMark phase={phase} />
      <span className="truncate">
        {isWorking(phase)
          ? `${PHASE_NAMES[phase]} ${group.group}`
          : phase === "blocked" || phase === "failed"
            ? `${group.group} ${phase}`
            : PHASE_NAMES[phase]}
        {progress ? ` ${percent(progress.done, progress.total)}` : null}
      </span>
    </span>
  );
}

function Review({ groups }: { groups: PublishGroup[] }) {
  const open = groups.filter((g) => g.pr);
  const last = Math.max(0, ...groups.map((g) => g.last?.at ?? 0));
  if (open.length) return <span>{open.length} in review</span>;
  if (groups.length && groups.every((g) => g.dryRun))
    return <span>Dry run</span>;
  return last ? (
    <span>
      Last <Clock at={last} />
    </span>
  ) : null;
}

// ----------------------------------------------------------- inside a county

/**
 * Sources stand under the left columns and data groups under the right ones,
 * because one source can feed several groups.
 */
function Inside({
  id,
  county,
  publishing,
}: {
  id: string;
  county: County;
  publishing: PublishGroup[];
}) {
  return (
    <div
      id={id}
      role="row"
      className={cn("border-b bg-background max-lg:px-4 max-lg:pb-4", ROW)}
    >
      <div
        role="cell"
        className="lg:col-span-3 lg:grid lg:grid-cols-subgrid lg:content-start lg:py-2"
      >
        {county.sources.map((s) => (
          <SourceLine key={s.id} source={s} />
        ))}
        {county.joins.map((j) => (
          <JoinLine key={j.id} join={j} />
        ))}
      </div>
      <div
        role="cell"
        className="lg:col-span-3 lg:grid lg:grid-cols-subgrid lg:content-start lg:py-2"
      >
        {county.groups.map((g) => (
          <GroupLine
            key={g.key}
            group={g}
            publishing={publishing.find((p) => p.group === g.name)}
          />
        ))}
      </div>
    </div>
  );
}

// A finger cannot ask for the title, so there the whole error is shown.
const ERROR =
  "text-warning pointer-coarse:break-words pointer-coarse:whitespace-normal";
const LINE = "py-1.5 lg:col-span-full lg:grid lg:grid-cols-subgrid";

/** On a narrow window the stage is named here, for there are no columns. */
const Part = ({ stage, children }: { stage: Stage; children: ReactNode }) => (
  <div className="min-w-0 max-lg:grid max-lg:grid-cols-[6rem_1fr] max-lg:gap-x-1.5 max-lg:py-0.5 lg:px-3">
    <span className="text-xs leading-5 text-muted-foreground lg:hidden">
      {NAMES[stage]}
    </span>
    <div className="min-w-0">{children}</div>
  </div>
);

function SourceLine({ source: s }: { source: Source }) {
  const share = sourceShare(s);
  return (
    <div className={LINE}>
      <div className="min-w-0 lg:pl-11">
        <div className="truncate font-medium" translate="no">
          {s.id}
        </div>
        <div className="truncate text-xs text-muted-foreground" translate="no">
          {s.host}
        </div>
      </div>
      <Part stage="source">
        <div className="truncate">
          {s.dates ? (
            <>
              <span className="lg:max-xl:hidden">Back to </span>
              {s.dates.reached}
            </>
          ) : (
            `${short(s.total)} ${s.total === 1 ? "record" : "records"}`
          )}
        </div>
        <div className="truncate text-xs text-muted-foreground">
          {s.dates?.failed ? (
            <span className="text-warning">
              {count(s.dates.failed)} dates fail
            </span>
          ) : (
            { list: "List", dates: `until ${s.dates?.to}`, bulk: "One file" }[
              s.kind
            ]
          )}
        </div>
      </Part>
      <Part stage="prepare">
        <div className="flex justify-between gap-2 whitespace-nowrap">
          <span>{count(s.done)}</span>
          {s.perMinute ? (
            <span className="text-muted-foreground">{rate(s.perMinute)}</span>
          ) : null}
        </div>
        <div
          className={cn(
            "truncate text-xs text-muted-foreground",
            s.error && !s.pausedUntil && ERROR,
          )}
          title={s.error ?? undefined}
        >
          {s.pausedUntil ? (
            <>
              Paused until <Clock at={s.pausedUntil} />
            </>
          ) : s.error ? (
            s.error
          ) : s.complete ? (
            "Done"
          ) : (
            <>
              {share === null ? null : percent(share, 1)}
              {s.etaAt ? (
                <>
                  , <Roughly at={s.etaAt} /> left
                </>
              ) : null}
              {s.retrying ? ` · ${short(s.retrying)} retrying` : null}
            </>
          )}
        </div>
      </Part>
    </div>
  );
}

function JoinLine({ join: j }: { join: Join }) {
  const state = {
    waiting: "Waits for its sources",
    ready: "Next in line",
    running: "Joining",
    completed: "Done",
    failed: "Failed",
  }[j.state];
  return (
    <div className={LINE}>
      <div className="min-w-0 lg:col-span-2 lg:pl-11">
        <div className="truncate font-medium" translate="no">
          {j.id}
        </div>
        <div className="truncate text-xs text-muted-foreground" translate="no">
          Joins {j.sources.join(", ")}
        </div>
      </div>
      <Part stage="prepare">
        <div>{count(j.done)}</div>
        <div
          className={cn(
            "truncate text-xs text-muted-foreground",
            j.error && ERROR,
          )}
          title={j.error ?? undefined}
        >
          {j.state === "running" && j.total
            ? `${state} ${percent(j.done, j.total)}`
            : (j.error ?? state)}
        </div>
      </Part>
    </div>
  );
}

function GroupLine({
  group: g,
  publishing: p,
}: {
  group: Group;
  publishing: PublishGroup | undefined;
}) {
  const t = g.transform;
  const bad = refused(t);
  return (
    <div className={LINE}>
      <div className="font-medium lg:hidden">{g.name}</div>
      <Part stage="transform">
        <div className="flex justify-between gap-2 whitespace-nowrap">
          <span className="truncate font-medium max-lg:hidden">{g.name}</span>
          <span>{count(finished(t))}</span>
        </div>
        <div className="flex justify-between gap-2 truncate text-xs text-muted-foreground">
          <span className="truncate">
            {t.waiting + t.retrying > 0
              ? `${short(t.waiting + t.retrying)} waiting`
              : t.upstream
                ? "Waits for records"
                : "Done"}
            {bad > 0 ? (
              <>
                {" · "}
                <Refused part={bad} of={finished(t)} />
              </>
            ) : null}
          </span>
          {t.perMinute ? <span>{rate(t.perMinute)}</span> : null}
        </div>
      </Part>
      <Part stage="upload">
        <div className="truncate">
          {p?.newRecords ? `${count(p.newRecords)} new` : "Nothing new"}
        </div>
        {p ? (
          <div
            className="flex items-center gap-1 truncate text-xs text-muted-foreground"
            title={p.error ?? p.detail ?? undefined}
          >
            <PhaseMark phase={p.phase} />
            <span className="truncate">
              {PHASE_NAMES[p.phase]}
              {p.progress
                ? ` ${percent(p.progress.done, p.progress.total)}`
                : null}
              {p.phase === "waiting" && p.nextAt ? (
                <>
                  , next in <Until at={p.nextAt} />
                </>
              ) : null}
            </span>
          </div>
        ) : null}
        {p?.error ? (
          <div className={cn("hidden text-xs pointer-coarse:block", ERROR)}>
            {readable(p.error)}
          </div>
        ) : null}
      </Part>
      <Part stage="publish">
        <div>{count(p?.published)}</div>
        <div className="truncate text-xs text-muted-foreground">
          {p?.pr ? (
            <a
              href={p.pr.url}
              target="_blank"
              rel="noreferrer"
              className="underline underline-offset-3 hover:text-foreground"
            >
              #{p.pr.number} in review
            </a>
          ) : p?.dryRun ? (
            "Dry run"
          ) : p?.last ? (
            <Clock at={p.last.at} />
          ) : p ? (
            "Never published"
          ) : null}
        </div>
      </Part>
    </div>
  );
}

// ------------------------------------------------------------------ around

/** What only a person can fix, before anything else. */
function FirstProblems() {
  const stops =
    useLive("problems")?.items.filter((p) => p.severity === "stop") ?? [];
  const [first] = stops;
  return first ? (
    <Link
      to="/problems"
      className="flex items-center gap-2 border-b bg-destructive-soft px-4 py-2 font-medium text-destructive pointer-coarse:py-3 hover:underline"
    >
      <SeverityMark severity="stop" />
      <span className="truncate">{first.title}</span>
      {stops.length > 1 ? (
        <span className="shrink-0">and {stops.length - 1} more</span>
      ) : null}
    </Link>
  ) : null;
}

/** Everything looks fine, but it takes much longer than usual. */
function Slowdown() {
  const slow = useLive("problems")?.items.find((p) => p.id.startsWith("pace:"));
  const node = useLive("node");
  return slow ? (
    <Link
      to="/problems"
      className="flex items-center gap-2 border-b bg-card px-4 py-2 pointer-coarse:py-3 hover:underline"
    >
      <SeverityMark severity="slow" />
      <span className="truncate">
        {slow.title}
        <span className="text-muted-foreground">
          {slow.hint ? ` · ${slow.hint}` : null}
          {node?.startedAt ? (
            <>
              {" "}
              · Node started <Ago at={node.startedAt} />
              {node.version ? `, version ${node.version}` : null}
            </>
          ) : null}
        </span>
      </span>
    </Link>
  ) : null;
}

function Stopped({ counties }: { counties: County[] }) {
  const parts = Object.values(useLive("storage")?.parts ?? {});
  if (!counties.length) return null;
  const used = (name: string) =>
    parts.reduce((sum, p) => (p.county === name ? sum + p.bytes : sum), 0);
  return (
    <details className="group px-4 py-3">
      <summary className="flex w-fit pointer-coarse:min-h-11 cursor-pointer list-none items-center gap-1 rounded-md font-medium text-muted-foreground hover:text-foreground">
        <ChevronRightIcon
          aria-hidden="true"
          className="size-4 transition-transform group-open:rotate-90 motion-reduce:transition-none"
        />
        {counties.length} stopped
      </summary>
      <ul className="mt-2 grid gap-x-6 sm:grid-cols-2 lg:grid-cols-4">
        {counties.map((c) => (
          <li
            key={c.name}
            className="flex h-9 items-center justify-between pointer-coarse:h-12"
          >
            <Link
              to={`/county/${c.name}`}
              direction="nav-forward"
              className="truncate underline-offset-3 pointer-coarse:py-3 hover:underline"
            >
              {c.title}
            </Link>
            <span className="ml-auto pr-1 pl-2 text-xs whitespace-nowrap text-muted-foreground">
              {used(c.name) ? bytes(used(c.name)) : null}
            </span>
            <StartStop county={c} variant="ghost" size="icon-sm" />
          </li>
        ))}
      </ul>
    </details>
  );
}

function Loading() {
  return (
    // Taller than the window: the footer must not show up and leave again.
    <div
      className="grid min-h-dvh content-start gap-px"
      aria-busy="true"
      aria-label="Loading…"
    >
      <Skeleton className="h-24 rounded-none" />
      {Array.from({ length: 8 }, (_, i) => (
        <Skeleton key={i} className="h-14 rounded-none opacity-60" />
      ))}
    </div>
  );
}
