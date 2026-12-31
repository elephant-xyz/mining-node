import { ArrowRightIcon, ChevronRightIcon } from "lucide-react";
import {
  Fragment,
  memo,
  useMemo,
  ViewTransition,
  type MouseEvent,
  type ReactNode,
} from "react";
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
import { Ago, Clock, Endless, Left, Roughly, Until } from "@/components/time";
import { Track } from "@/components/track";
import { Skeleton } from "@/components/ui/skeleton";
import {
  isCapped,
  isDone,
  isEndless,
  isMoving,
  isWalked,
  isWorking,
  JOINING,
  leftOut,
  partOf,
  PHASE_NAMES,
  refused,
  shareOf,
  sourceShare,
  standing,
  summarize,
  whyEndless,
  type Summary,
} from "@/lib/county";
import { bytes, count, percent, rate, readable, short } from "@/lib/format";
import { useLive } from "@/lib/live";
import { problemsAt } from "@/lib/reasons";
import { Link, useParam } from "@/lib/router";
import { cn } from "@/lib/utils";

const NAMES: Record<Stage, string> = {
  source: "Data Source",
  prepare: "Prepare",
  transform: "Transform",
  upload: "Upload",
  publish: "Publish",
};
/** What the number in a column counts, after the word "records". */
const COUNTED: Record<Stage, string> = {
  source: "",
  prepare: "ready",
  transform: "done",
  upload: "packed",
  publish: "on Atlas",
};

// One set of columns for the heads, the counties and what opens under them.
const COLUMNS =
  "lg:grid-cols-[minmax(10.5rem,1.15fr)_minmax(8rem,.85fr)_minmax(10.5rem,1.15fr)_minmax(12rem,1.35fr)_minmax(9.5rem,1fr)_minmax(9.5rem,1fr)_2.75rem]";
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
  const inLine = groups.filter((g) => !g.dryRun && isMoving(g)).length;
  const open = sources.filter((s) => !s.complete).length;
  const lines = counties.map((c) => summarize(c, NONE)).filter((s) => s.read);
  const known = lines.reduce((sum, s) => sum + s.known, 0);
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
        figure={
          lines.length
            ? atLeast(
                known,
                lines.length < counties.length || lines.some((s) => s.more),
              )
            : "–"
        }
        unit={<span className="lg:hidden">records</span>}
        notes={[
          open
            ? `${open} of ${sources.length} sources open`
            : sources.length
              ? `${sourceCount(sources)}, all done`
              : null,
        ]}
      />
      <Head
        stage="prepare"
        figure={rate(prepare.perMinute)}
        values={prepare.spark}
        notes={[
          prepare.waiting ? `${short(prepare.waiting)} to fetch` : null,
          space(storage, "prepare"),
        ]}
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
        notes={[`${inLine} in line`, space(storage, "upload")]}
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

/** A plus: there will be more, and nobody can tell how many. */
const atLeast = (known: number, more: boolean) =>
  `${short(known)}${more ? "+" : ""}`;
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
      <div className="truncate font-semibold">
        {NAMES[stage]}{" "}
        <span className="text-xs font-normal text-muted-foreground max-lg:hidden">
          <span className="lg:max-xl:hidden">records </span>
          {COUNTED[stage]}
        </span>
      </div>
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
  <div className="flex h-4 items-center gap-x-3 lg:max-xl:gap-x-1.5 text-xs leading-4 text-muted-foreground *:min-w-0 *:truncate">
    {children}
  </div>
);

/** When the last county would be through. */
function WholeNode({ counties }: { counties: County[] }) {
  const open = counties.filter((c) => !isDone(c));
  const ends = open.flatMap((c) => c.etaAt ?? []);
  const unknown = open.filter(isEndless);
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
        {ends.length && unknown.length ? <Unknown counties={unknown} /> : null}
      </Notes>
    </div>
  );
}

/** How many have work without a known end, and on request which. */
function Unknown({ counties }: { counties: County[] }) {
  return (
    <>
      <button
        type="button"
        popoverTarget="unknown"
        className="shrink-0 underline decoration-input underline-offset-3 pointer-coarse:-my-3 pointer-coarse:py-3 hover:text-foreground hover:decoration-current [anchor-name:--unknown]"
        title={counties.map(({ title }) => title).join("; ")}
      >
        {counties.length} unknown
      </button>
      <div
        id="unknown"
        popover="auto"
        className="max-h-[70dvh] w-80 max-w-[calc(100vw-2rem)] overflow-y-auto! rounded-lg bg-popover p-3 whitespace-normal! text-popover-foreground shadow-md ring-1 ring-foreground/10 not-supports-[top:anchor(bottom)]:m-auto supports-[top:anchor(bottom)]:inset-auto supports-[top:anchor(bottom)]:top-[calc(anchor(bottom)+0.25rem)] supports-[top:anchor(bottom)]:left-4 [position-anchor:--unknown]"
      >
        <p>The time left does not count these. Too little is known to tell.</p>
        <ul className="mt-2 grid gap-1">
          {counties.map((c) => (
            <li key={c.name}>
              <span className="font-medium">{c.title}</span>{" "}
              <span className="text-muted-foreground">
                {c.endless.join(", ")}
              </span>
            </li>
          ))}
        </ul>
      </div>
    </>
  );
}

// ------------------------------------------------------------------ county

/** One number under the head of its stage, and how far that is. */
function Cell({
  stage,
  figure,
  share,
  aside,
  note,
  track,
  open,
}: {
  stage: Stage;
  /** A narrow window shows the stages only of an open county. */
  open: boolean;
  figure: ReactNode;
  share?: string | null;
  aside?: ReactNode;
  note?: ReactNode;
  track?: ReactNode;
}) {
  return (
    <div
      role="cell"
      className={cn(
        "min-w-0 max-lg:grid max-lg:grid-cols-[6.5rem_1fr] max-lg:py-1.5 lg:px-3 lg:py-1.5",
        !open && "max-lg:hidden",
      )}
    >
      <div className="lg:hidden">
        {NAMES[stage]}
        <div className="text-xs text-muted-foreground">
          records {COUNTED[stage]}
        </div>
      </div>
      <div className="min-w-0">
        <div className="flex justify-between gap-2 whitespace-nowrap">
          <span className="flex min-w-0">
            <span className="font-medium">{figure}</span>
            {share ? (
              <span className="ml-1.5 text-muted-foreground lg:max-xl:hidden">
                {share}
              </span>
            ) : null}
          </span>
          {aside ? (
            <span className="text-muted-foreground">{aside}</span>
          ) : null}
        </div>
        <Notes>{note}</Notes>
        {track ? <div className="mt-1.5">{track}</div> : null}
      </div>
    </div>
  );
}

const ON_THE_WAY = STAGES.filter((stage) => stage !== "source");

/** How much of all known records got through a stage. */
function StageTrack({
  stage,
  of: { total, more, dates, through, has, transform: t },
}: {
  stage: Exclude<Stage, "source">;
  of: Summary;
}) {
  const bad = stage === "transform" ? refused(t) : 0;
  // Of a walk through dates only the way is known, not what it will bring.
  if (total === null && stage === "prepare" && dates !== null)
    return (
      <Track
        className="rounded-full"
        parts={[{ value: dates, tone: "done" }]}
        total={1}
        label={`${NAMES[stage]}: ${percent(dates, 1)} of all dates`}
      />
    );
  return (
    <Track
      className="rounded-full"
      parts={[
        { value: through[stage] - bad, tone: "done" },
        { value: bad, tone: "warning" },
      ]}
      total={total}
      more={more}
      label={`${NAMES[stage]}: ${has[stage] === null ? "unknown" : count(through[stage])} of ${total ? count(total) : "an unknown number of"}${more && total ? " known" : ""} records${bad ? `, ${count(bad)} of them rejected or failed` : ""}`}
    />
  );
}

/**
 * The five cells of a county, and just the same of one data group. Its sources
 * are named only for a group.
 */
function Stages({
  county,
  part,
  summary: s,
  publishing,
  open,
  names,
}: {
  county: County;
  summary: Summary;
  publishing: PublishGroup[];
  open: boolean;
  names?: string;
  /** The data group, when it is only one. */
  part?: string;
}) {
  const { read, known, through, has, transform: t, lead } = s;
  const bad = refused(t);
  const share = (stage: keyof typeof has) => shareOf(s, stage);
  return (
    <>
      <Cell
        open={open}
        stage="source"
        figure={read && (known || !s.more) ? atLeast(known, s.more) : "–"}
        note={
          <>
            {names ? (
              <span translate="no" title={names}>
                {names}
              </span>
            ) : read ? (
              <span>{sourceCount(county.sources)}</span>
            ) : null}
            {s.more ? (
              <span className="shrink-0 lg:max-xl:hidden">More to come</span>
            ) : null}
          </>
        }
      />
      <Cell
        open={open}
        stage="prepare"
        figure={count(has.prepare)}
        share={share("prepare")}
        aside={
          s.preparePerMinute && !names ? rate(s.preparePerMinute) : undefined
        }
        note={<Prepared of={s} county={county} />}
        track={<StageTrack stage="prepare" of={s} />}
      />
      <Cell
        open={open}
        stage="transform"
        figure={count(has.transform)}
        share={share("transform")}
        aside={t.perMinute ? rate(t.perMinute) : null}
        note={
          read ? (
            <>
              {t.waiting + t.retrying > 0 ? (
                <span>{short(t.waiting + t.retrying)} waiting</span>
              ) : (
                <span>
                  {t.upstream === 0 && !s.more ? "Done" : "Waits for records"}
                </span>
              )}
              {bad > 0 ? (
                <Refused
                  part={bad}
                  of={through.transform}
                  at={{ county: county.name, ...(part && { part }) }}
                />
              ) : null}
            </>
          ) : null
        }
        track={<StageTrack stage="transform" of={s} />}
      />
      <Cell
        open={open}
        stage="upload"
        figure={count(has.upload)}
        share={share("upload")}
        aside={
          s.newRecords ? (
            <>
              +{short(s.newRecords)}
              <span className="lg:max-xl:sr-only"> new</span>
            </>
          ) : null
        }
        note={lead ? <Phase group={lead} alone={!!names} /> : null}
        track={<StageTrack stage="upload" of={s} />}
      />
      <Cell
        open={open}
        stage="publish"
        figure={count(has.publish)}
        share={share("publish")}
        note={<Review groups={publishing} />}
        track={<StageTrack stage="publish" of={s} />}
      />
    </>
  );
}

/** The stages of a narrow window: how far each is, and what else matters. */
function Strip({ of: s, children }: { of: Summary; children?: ReactNode }) {
  return (
    <div role="cell" className="pt-2 text-xs lg:hidden">
      <div className="grid grid-cols-4 gap-x-2">
        {ON_THE_WAY.map((stage) => (
          <div key={stage}>
            <StageTrack stage={stage} of={s} />
            <div className="mt-1.5 text-muted-foreground">{NAMES[stage]}</div>
            <div className="font-medium">
              {s.total && s.has[stage] !== null
                ? percent(s.through[stage], s.total)
                : stage === "prepare" && s.dates !== null
                  ? `${percent(s.dates, 1)} of dates`
                  : short(s.has[stage])}
            </div>
          </div>
        ))}
      </div>
      {children ? (
        <div className="mt-1.5 flex flex-wrap gap-x-4 gap-y-1 text-muted-foreground">
          {children}
        </div>
      ) : null}
    </div>
  );
}

/** Until when nothing is downloaded. */
const Paused = ({ source }: { source: Source }) => (
  <>
    {isCapped(source) ? "Daily limit" : "Paused"} until{" "}
    <Clock at={source.pausedUntil!} />
  </>
);

/** What the downloads wait for, or when they end. */
function Prepared({
  of: s,
  county: { name: county, sources, joins },
}: {
  of: Summary;
  county: County;
}) {
  const failing = sources.reduce((sum, x) => sum + (x.dates?.failed ?? 0), 0);
  const retrying = sources.reduce((sum, x) => sum + x.retrying, 0);
  const joining = joins.find((j) => j.state === "running");
  if (joins.some((j) => j.state === "failed"))
    return (
      <Why at={{ county, step: "join" }} className="text-warning">
        Joining failed
      </Why>
    );
  if (s.paused)
    return (
      <span>
        <Paused source={s.paused} />
      </span>
    );
  if (s.prepareDone) return <span>Done</span>;
  if (s.prepareEtaAt) return <Left at={s.prepareEtaAt} />;
  if (failing || retrying)
    return (
      <Why at={{ county, step: "download" }}>
        {failing
          ? `${count(failing)} dates fail`
          : `${count(retrying)} retrying`}
      </Why>
    );
  return joining ? (
    <span>
      Joining
      {joining.total ? ` ${percent(joining.done, joining.total)}` : null}
    </span>
  ) : null;
}

/**
 * A click anywhere on a county's line follows the link on its name. The other
 * links and buttons on it do their own work.
 */
function toCounty(e: MouseEvent<HTMLElement>) {
  const { ctrlKey, metaKey, shiftKey, currentTarget: row } = e;
  const target = e.target as Element;
  // A dialog of the line is elsewhere on the page.
  if (!row.contains(target)) return;
  // A second click on Stop meets a disabled button, which lets it through.
  if (target.closest("a, button, [data-actions]")) return;
  // Whoever marks a number wants to copy it.
  if (getSelection()?.toString()) return;
  row.querySelector("[role=rowheader] a")!.dispatchEvent(
    new window.MouseEvent("click", {
      bubbles: true,
      cancelable: true,
      ctrlKey,
      metaKey,
      shiftKey,
    }),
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
  const { health, note } = standing(county, publishing);
  const without = leftOut(county);
  const id = `open-${county.name}`;
  return (
    <>
      <div
        role="row"
        onClick={toCounty}
        className={cn(
          "group/county cursor-pointer border-b bg-card max-lg:relative max-lg:px-4 max-lg:py-3 lg:min-h-14",
          "hover:bg-muted/60",
          open && "lg:border-b-0",
          ROW,
        )}
      >
        <div
          role="rowheader"
          className="flex min-w-0 items-center gap-1 max-lg:pr-14 lg:self-start lg:py-1.5 lg:pl-1.5"
        >
          <button
            type="button"
            aria-expanded={open}
            aria-controls={id}
            aria-label={`${open ? "Hide" : "Show"} data groups of ${county.title}`}
            title={`${open ? "Hide" : "Show"} data groups`}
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
                  className="truncate font-semibold underline decoration-input underline-offset-3 pointer-coarse:-my-3 pointer-coarse:py-3 group-hover/county:decoration-current"
                >
                  {county.title}
                </Link>
              </ViewTransition>
              <HealthMark health={health} />
            </div>
            <div
              className="h-4 truncate text-xs leading-4 text-muted-foreground max-lg:h-auto max-lg:min-h-4 max-lg:whitespace-normal lg:pointer-coarse:line-clamp-2 lg:pointer-coarse:h-auto lg:pointer-coarse:wrap-anywhere lg:pointer-coarse:whitespace-normal"
              title={
                [
                  county.endless.length &&
                    `No end known: ${county.endless.join(", ")}`,
                  note,
                ]
                  .filter(Boolean)
                  .join(". ") || undefined
              }
            >
              {county.etaAt ? (
                <>
                  <Left at={county.etaAt} />
                  {without ? `, ${without}` : null}
                  {note ? " · " : null}
                </>
              ) : null}
              {note ??
                (!county.etaAt && isDone(county)
                  ? "Everything transformed"
                  : null)}
            </div>
          </div>
        </div>
        {open ? null : <Strip of={s} />}
        <Stages
          county={county}
          summary={s}
          publishing={publishing}
          open={open}
        />
        <div
          role="cell"
          data-actions
          className="grid cursor-default place-items-center max-lg:absolute max-lg:top-3 max-lg:right-4 max-lg:pointer-coarse:top-2"
        >
          <StartStop county={county} variant="ghost" size="icon-sm" />
        </div>
      </div>
      {open ? <Inside id={id} county={county} publishing={publishing} /> : null}
    </>
  );
});

const sourceCount = (sources: Source[]) =>
  `${sources.length} ${sources.length === 1 ? "source" : "sources"}`;

/** Loud only when the share is worth a look. */
function Refused({
  part,
  of,
  at,
}: {
  part: number;
  of: number;
  at: Parameters<typeof problemsAt>[0];
}) {
  return (
    <Why
      at={{ ...at, step: "transform" }}
      className={cn("shrink-0", part / of > 0.05 && "text-warning")}
    >
      {/* The colour of that part of the bar. */}
      <span
        aria-hidden="true"
        className="mr-1 inline-block h-1 w-2 rounded-full bg-warning align-middle lg:max-xl:hidden"
      />
      {percent(part, of)} rejected
    </Why>
  );
}

/** A short word on a failure, which leads to the records and their errors. */
const Why = ({
  at,
  className,
  children,
}: {
  at: Parameters<typeof problemsAt>[0];
  className?: string;
  children: ReactNode;
}) => (
  <Link
    to={problemsAt(at)}
    className={cn(
      "underline decoration-input underline-offset-3 pointer-coarse:-my-3 pointer-coarse:py-3 hover:decoration-current",
      className,
    )}
  >
    {children}
  </Link>
);

function Phase({
  group,
  alone,
}: {
  group: PublishGroup;
  /** Its line has the name already. */
  alone: boolean;
}) {
  const { phase, progress } = group;
  if (phase === "blocked" || phase === "failed")
    return (
      <span
        className="flex min-w-0 items-center gap-1"
        title={group.error ?? undefined}
      >
        <PhaseMark phase={phase} />
        <Why
          at={{ county: group.county, step: "publish", part: group.group }}
          className="truncate"
        >
          {alone ? PHASE_NAMES[phase] : `${group.group} ${phase}`}
        </Why>
      </span>
    );
  return (
    <span
      className="flex min-w-0 items-center gap-1"
      title={group.error ?? group.detail ?? undefined}
    >
      <PhaseMark phase={phase} />
      <span className="truncate">
        {alone
          ? PHASE_NAMES[phase]
          : isWorking(phase)
            ? `${PHASE_NAMES[phase]} ${group.group}`
            : PHASE_NAMES[phase]}
        {progress ? ` ${percent(progress.done, progress.total)}` : null}
        {alone && phase === "waiting" && group.nextAt ? (
          <>
            , next in <Until at={group.nextAt} />
          </>
        ) : null}
      </span>
    </span>
  );
}

function Review({ groups }: { groups: PublishGroup[] }) {
  const open = groups.filter((g) => g.pr);
  const last = Math.max(0, ...groups.map((g) => g.last?.at ?? 0));
  if (groups.length === 1 && open[0]?.pr)
    return (
      <a
        href={open[0].pr.url}
        target="_blank"
        rel="noreferrer"
        className="underline underline-offset-3 pointer-coarse:-my-3 pointer-coarse:py-3 hover:text-foreground"
      >
        #{open[0].pr.number} in review
      </a>
    );
  if (open.length) return <span>{open.length} in review</span>;
  if (groups.length && groups.every((g) => g.dryRun))
    return <span>Dry run</span>;
  return last ? (
    <span>
      Last <Clock at={last} />
    </span>
  ) : groups.length ? (
    <span>Never published</span>
  ) : null;
}

// ----------------------------------------------------------- inside a county

/**
 * Each data group is one line through the same stages as its county. The
 * sources have a list of their own below, because one can feed several groups:
 * side by side they would look like pairs.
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
  // A file that is only taken apart into its records is one line with them.
  const opened = new Map(
    county.sources.flatMap((s) => {
      const joins = county.joins.filter((j) => j.sources.includes(s.id));
      return s.kind === "bulk" &&
        joins.length === 1 &&
        joins[0]!.sources.length === 1
        ? [[s.id, joins[0]!]]
        : [];
    }),
  );
  return (
    <div id={id} role="rowgroup" className={cn("border-b bg-background", ROW)}>
      <div role="row" className="lg:col-span-full">
        <div
          role="cell"
          aria-colspan={7}
          className="px-4 pt-3 pb-1.5 max-lg:border-b max-lg:pb-3 lg:pl-11"
        >
          <Link
            to={`/county/${county.name}`}
            direction="nav-forward"
            className="group/open inline-flex flex-wrap items-center gap-x-2 pointer-coarse:-my-3 pointer-coarse:py-3"
          >
            <span className="inline-flex items-center gap-1 font-medium">
              <span className="underline decoration-input underline-offset-3 group-hover/open:decoration-current">
                Open {county.title}
              </span>
              <ArrowRightIcon aria-hidden="true" className="size-3.5" />
            </span>
            <span className="text-xs text-muted-foreground">
              Problems, charts and storage
            </span>
          </Link>
        </div>
      </div>
      {county.groups.map((g) => (
        <GroupRow
          key={g.key}
          county={partOf(county, g)}
          group={g}
          publishing={publishing.filter((p) => p.group === g.name)}
        />
      ))}
      <div role="row" className="lg:col-span-full">
        <div role="cell" aria-colspan={7} className="px-4 pt-3 pb-4 lg:pl-11">
          <h2 className="font-semibold">Sources of {county.title}</h2>
          <ul className="mt-1 lg:grid lg:grid-cols-[minmax(0,1.4fr)_minmax(0,1.1fr)_minmax(0,1.9fr)_minmax(0,1.2fr)] lg:gap-x-6">
            {county.sources.map((s) => (
              <SourceLine
                key={s.id}
                county={county.name}
                source={s}
                join={opened.get(s.id)}
                groups={county.groups.filter((g) => g.sources.includes(s.id))}
              />
            ))}
            {county.joins
              .filter((j) => !opened.has(j.sources[0]!))
              .map((j) => (
                <JoinLine key={j.id} join={j} />
              ))}
          </ul>
        </div>
      </div>
    </div>
  );
}

function GroupRow({
  county,
  group,
  publishing,
}: {
  county: County;
  group: Group;
  publishing: PublishGroup[];
}) {
  const { etaAt } = group.transform;
  const why = whyEndless(group, county);
  const s = summarize(county, publishing);
  const bad = refused(s.transform);
  const error = publishing[0]?.error;
  return (
    <div
      role="row"
      className={cn("max-lg:border-b max-lg:px-4 max-lg:py-3", ROW)}
    >
      <div role="rowheader" className="min-w-0 max-lg:pb-1 lg:py-1.5 lg:pl-11">
        <div className="truncate font-medium">{group.name}</div>
        <div
          className={cn(
            "text-xs text-muted-foreground",
            why && !error ? "line-clamp-2" : "truncate",
            error && ERROR,
          )}
          title={error ?? (why?.after.join(", ") || undefined)}
        >
          {error ? (
            readable(error)
          ) : etaAt ? (
            <Left at={etaAt} />
          ) : (
            <Endless why={why} />
          )}
        </div>
      </div>
      <Strip of={s}>
        {group.sources.length ? (
          <span translate="no">From {group.sources.join(", ")}</span>
        ) : null}
        {s.lead && s.lead.phase !== "review" ? (
          <Phase group={s.lead} alone />
        ) : null}
        <Review groups={publishing} />
        {bad > 0 ? (
          <Refused
            part={bad}
            of={s.through.transform}
            at={{ county: county.name, part: group.name }}
          />
        ) : null}
      </Strip>
      <Stages
        open={false}
        county={county}
        summary={s}
        publishing={publishing}
        part={group.name}
        names={group.sources.join(", ")}
      />
    </div>
  );
}

// A finger cannot ask for the title, so there the whole error is shown.
const ERROR =
  "text-warning pointer-coarse:line-clamp-4 pointer-coarse:break-words pointer-coarse:whitespace-normal";

/** One line of the list: what it is, how much it has, how it goes, who needs it. */
function Feed({
  name,
  from,
  amount,
  share,
  state,
  error,
  groups,
}: {
  name: string;
  from: string | null;
  amount: string;
  /** 0 to 1, or null when nobody knows the end. */
  share: number | null;
  state: ReactNode;
  error: string | null;
  groups: string[];
}) {
  return (
    <li className="py-1.5 max-lg:flex max-lg:flex-wrap max-lg:gap-x-4 max-lg:gap-y-0.5 max-lg:border-t max-lg:py-2.5 max-lg:first:border-t-0 lg:col-span-full lg:grid lg:grid-cols-subgrid">
      <div className="truncate max-lg:basis-full" translate="no">
        <span className="font-medium">{name}</span>{" "}
        <span className="text-xs text-muted-foreground">{from}</span>
      </div>
      <div className="truncate">{amount}</div>
      <div className="flex min-w-0 items-center gap-3">
        <Track
          className="w-16 shrink-0 rounded-full max-md:hidden"
          parts={[{ value: share ?? 0, tone: "done" }]}
          total={1}
          label={share === null ? "Unknown" : percent(share, 1)}
        />
        <span
          className={cn(
            "truncate text-muted-foreground max-lg:whitespace-normal",
            error && ERROR,
          )}
          title={error ?? undefined}
        >
          {state}
        </span>
      </div>
      <div
        className="truncate text-muted-foreground max-lg:basis-full"
        title={groups.join(", ")}
      >
        {groups.length ? `For ${groups.join(", ")}` : null}
      </div>
    </li>
  );
}

function SourceLine({
  county,
  source: s,
  join,
  groups,
}: {
  county: string;
  source: Source;
  /** What takes its one file apart. */
  join: Join | undefined;
  groups: Group[];
}) {
  const share = join && s.complete ? joinShare(join) : sourceShare(s);
  const failing = s.dates?.failed
    ? `${count(s.dates.failed)} dates fail`
    : null;
  const error = s.error ?? join?.error ?? null;
  const why = (words: string) => (
    <Why at={{ county, step: "download", part: s.id }}>{words}</Why>
  );
  const facts: ReactNode[] = [
    error,
    s.pausedUntil ? (
      <>
        <Paused source={s} />
        {error || isCapped(s) ? null : ", the site asked us to slow down"}
      </>
    ) : error ? null : s.complete ? (
      join ? (
        JOINING[join.state]
      ) : (
        "Done"
      )
    ) : s.etaAt ? (
      <Left at={s.etaAt} />
    ) : null,
    failing && why(failing),
    share !== null && share < 1 ? percent(share, 1) : null,
    s.perMinute ? rate(s.perMinute) : null,
    s.dates && !isWalked(s)
      ? `At ${s.dates.reached}, going back to ${s.dates.to}`
      : null,
    s.retrying ? why(`${short(s.retrying)} retrying`) : null,
    s.unavailable ? why(`${short(s.unavailable)} unavailable`) : null,
  ].filter(Boolean);
  return (
    <Feed
      name={s.id}
      from={s.host}
      amount={
        s.kind === "bulk"
          ? `One file${join ? `, ${joined(join)}` : ""}`
          : s.total !== null && !s.complete
            ? `${count(s.done)} of ${count(s.total)} downloads`
            : `${count(s.done)} downloads`
      }
      share={share}
      error={error ?? (s.pausedUntil ? null : failing)}
      state={facts.map((fact, i) => (
        <Fragment key={i}>
          {i ? " · " : null}
          {fact}
        </Fragment>
      ))}
      groups={groups.map((g) => g.name)}
    />
  );
}

const joinShare = ({ state, done, total }: Join) =>
  state === "completed" ? 1 : total ? done / total : null;
const joined = ({ state, done, total }: Join) =>
  total !== null && state !== "completed"
    ? `${count(done)} of ${count(total)} records`
    : `${count(done)} records`;

function JoinLine({ join: j }: { join: Join }) {
  return (
    <Feed
      name={j.id}
      from={`Joined from ${j.sources.join(", ")}`}
      amount={joined(j)}
      share={joinShare(j)}
      error={j.error}
      state={j.error ?? JOINING[j.state]}
      groups={j.groups}
    />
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
              className="truncate underline decoration-input underline-offset-3 pointer-coarse:py-3 hover:decoration-current"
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
