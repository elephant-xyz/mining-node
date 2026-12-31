import type { ReactNode } from "react";
import type {
  PublishEvent,
  PublishGroup,
  Publishing,
} from "../../shared/contract.ts";
import { Choice } from "@/components/choice";
import { None, Panel, table } from "@/components/panel";
import { Page } from "@/components/shell";
import { PhaseMark } from "@/components/status";
import { Ago, Clock, Roughly, Since, Until } from "@/components/time";
import { Track } from "@/components/track";
import { Skeleton } from "@/components/ui/skeleton";
import { isMoving, PHASE_NAMES, PHASES } from "@/lib/county";
import {
  byteRate,
  bytes,
  count,
  duration,
  percent,
  readable,
} from "@/lib/format";
import { useLive } from "@/lib/live";
import { Link, useParam } from "@/lib/router";
import { cn } from "@/lib/utils";

type Filter = "all" | "moving" | "review" | "stuck";
const FILTERS: Record<Filter, (g: PublishGroup) => boolean> = {
  all: () => true,
  moving: isMoving,
  review: (g) => g.pr !== null,
  stuck: (g) => g.phase === "blocked" || g.phase === "failed",
};

export function PublishingPage() {
  const publishing = useLive("publishing");
  return (
    <Page title="Publishing">
      {publishing ? <Content publishing={publishing} /> : <Loading />}
    </Page>
  );
}

function Content({ publishing }: { publishing: Publishing }) {
  const { groups, slots, recent, builtAt } = publishing;
  const queue = (...phases: PublishGroup["phase"][]) =>
    groups
      .filter((g) => phases.includes(g.phase))
      .toSorted((a, b) => (a.position ?? 0) - (b.position ?? 0));
  return (
    <div className="grid gap-3 md:grid-cols-2">
      <Lane
        title="Build"
        aside={
          <span className="text-muted-foreground">
            {slots ? `${slots} at a time` : null}
            {slots && builtAt ? " · " : null}
            {builtAt ? (
              <span title="An estimate from the builds of the last days">
                all built in about <Roughly at={builtAt} />
              </span>
            ) : null}
          </span>
        }
        active={[...queue("building", "reading"), ...queue("clearing")]}
        waiting={queue("queued", "failed").filter(
          (g) => g.phase === "queued" || g.position !== null,
        )}
        empty="Nothing is being built"
      />
      <Lane
        title="Upload"
        active={queue("uploading", "proposing")}
        waiting={queue("upload-queued")}
        empty="Nothing is being uploaded"
      />
      <Groups groups={groups} />
      <Recent events={recent} />
    </div>
  );
}

const Name = ({ group }: { group: PublishGroup | PublishEvent }) => (
  <span className="min-w-0 truncate">
    <Link
      to={`/county/${group.id.split("/")[0]}`}
      direction="nav-forward"
      className="font-medium underline decoration-input underline-offset-3 hover:decoration-current"
    >
      {group.countyTitle}
    </Link>{" "}
    <span>{group.group}</span>
  </span>
);

const NEXT = 6;
function Lane({
  title,
  aside,
  active,
  waiting,
  empty,
}: {
  title: string;
  aside?: ReactNode;
  active: PublishGroup[];
  waiting: PublishGroup[];
  empty: string;
}) {
  return (
    <Panel title={title} aside={aside}>
      {active.length ? (
        <ul>
          {active.map((g) => (
            <Working key={g.id} group={g} />
          ))}
        </ul>
      ) : (
        <None>{empty}</None>
      )}
      {waiting.length ? (
        <ol className="border-t py-2">
          {waiting.slice(0, NEXT).map((g) => (
            <li key={g.id} className="flex items-baseline gap-2 px-4 py-1">
              <span className="w-5 shrink-0 text-muted-foreground">
                {g.position}
              </span>
              <Name group={g} />
              <span className="ml-auto shrink-0 text-muted-foreground">
                {/* It has left the line and is about to build. */}
                {g.position === null
                  ? "Getting ready"
                  : g.newRecords
                    ? `${count(g.newRecords)} new`
                    : "Nothing new"}
              </span>
            </li>
          ))}
          {waiting.length > NEXT ? (
            <li className="px-4 py-1 pl-11 text-muted-foreground">
              and {waiting.length - NEXT} more
            </li>
          ) : null}
        </ol>
      ) : null}
    </Panel>
  );
}

function Working({ group: g }: { group: PublishGroup }) {
  const { progress, since } = g;
  const elapsed = since ? Date.now() - since : 0;
  // An upload tells its speed; other work gets the average since its start.
  const speed =
    g.speed !== null
      ? g.speed / 1000
      : progress && elapsed > 0
        ? progress.done / elapsed
        : 0;
  const left =
    progress && speed > 0 ? (progress.total - progress.done) / speed : null;
  return (
    <li className="border-t px-4 py-3">
      <div className="flex items-center gap-2">
        <PhaseMark phase={g.phase} />
        <Name group={g} />
        <span className="ml-auto shrink-0 text-muted-foreground">
          {since ? <Since at={since} /> : null}
        </span>
      </div>
      <div className="mt-1 flex flex-wrap justify-between gap-x-4 text-xs text-muted-foreground">
        <span>{g.detail ?? PHASE_NAMES[g.phase]}</span>
        {progress ? (
          <span>
            {percent(progress.done, progress.total)} of{" "}
            {progress.unit === "bytes"
              ? `${bytes(progress.total)}${g.speed === null ? "" : `, ${byteRate(g.speed)}`}`
              : count(progress.total)}
            {left ? `, ${duration(left)} left` : null}
          </span>
        ) : g.speed !== null ? (
          <span>{byteRate(g.speed)}</span>
        ) : null}
      </div>
      {progress ? (
        <Track
          className="mt-2 rounded-full"
          parts={[{ value: progress.done, tone: "done" }]}
          total={progress.total}
          label={percent(progress.done, progress.total)}
        />
      ) : null}
    </li>
  );
}

function Groups({ groups }: { groups: PublishGroup[] }) {
  const [filter, setFilter] = useParam("show", "all");
  const chosen = (filter in FILTERS ? filter : "all") as Filter;
  const shown = groups
    .filter(FILTERS[chosen])
    .toSorted(
      (a, b) =>
        PHASES.indexOf(a.phase) - PHASES.indexOf(b.phase) ||
        b.newRecords - a.newRecords,
    );
  const named = (key: Filter, name: string) =>
    [key, `${name} ${groups.filter(FILTERS[key]).length}`] as const;
  return (
    <Panel
      title="Data Groups"
      className="md:col-span-2"
      aside={
        <Choice
          label="Show"
          value={chosen}
          options={[
            named("all", "All"),
            named("moving", "Moving"),
            named("review", "In review"),
            named("stuck", "Stuck"),
          ]}
          onChange={setFilter}
        />
      }
    >
      {shown.length ? (
        <GroupTable groups={shown} />
      ) : (
        <None>
          {chosen === "stuck" ? "Nothing is stuck" : "Nothing to show"}
        </None>
      )}
    </Panel>
  );
}

/** On a phone every row is a card, and the numbers say what they are. */
const CARDS =
  "max-md:block max-md:[&_td]:p-0! max-md:[&_td:nth-child(n+3)]:text-xs max-md:[&_td:nth-child(n+3)]:text-muted-foreground max-md:[&_tr]:flex max-md:[&_tr]:flex-wrap max-md:[&_tr]:gap-x-4 max-md:[&_tr]:gap-y-0.5 max-md:[&_tr]:px-4 max-md:[&_tr]:py-2.5";
const Word = ({ children }: { children: string }) => (
  <span className="md:hidden">{children}</span>
);

export function GroupTable({
  groups,
  name = (g) => <Name group={g} />,
}: {
  groups: PublishGroup[];
  name?: (group: PublishGroup) => ReactNode;
}) {
  return (
    <div className={table.wrap}>
      <table className={cn(table.table, "max-md:block")}>
        <thead className={cn(table.head, "max-md:hidden")}>
          <tr className="text-right">
            <th className="text-left">Data group</th>
            <th className="text-left">State</th>
            <th>New records</th>
            <th>Published</th>
            <th>File</th>
            <th className="text-left">Last published</th>
            <th className="text-left">Next</th>
          </tr>
        </thead>
        <tbody className={cn(table.body, CARDS)}>
          {groups.map((g) => (
            <tr key={g.id} className="align-top">
              <td className="max-w-80 whitespace-nowrap max-md:basis-full">
                {name(g)}
              </td>
              <td className="min-w-52 max-md:basis-full">
                <span className="flex items-center gap-1.5 whitespace-nowrap">
                  <PhaseMark phase={g.phase} />
                  {g.pr && g.phase === "review" ? (
                    <PullRequest pr={g.pr} />
                  ) : (
                    PHASE_NAMES[g.phase]
                  )}
                  {g.progress
                    ? ` ${percent(g.progress.done, g.progress.total)}`
                    : null}
                  {g.phase === "failed" && g.attempt > 1
                    ? ` ${g.attempt} times`
                    : null}
                  {g.dryRun ? (
                    <span className="text-muted-foreground">
                      · dry run, sends nothing
                    </span>
                  ) : null}
                </span>
                {g.error ? (
                  <span
                    className="mt-0.5 line-clamp-2 max-w-md pointer-coarse:line-clamp-none text-xs break-words text-muted-foreground"
                    title={g.error}
                  >
                    {readable(g.error)}
                  </span>
                ) : null}
              </td>
              <td className="text-right">
                {count(g.newRecords)}
                <Word> new</Word>
              </td>
              <td className="text-right">
                {count(g.published)}
                <Word> published</Word>
              </td>
              <td
                className={cn(
                  "text-right whitespace-nowrap",
                  !g.car && "max-md:hidden",
                )}
              >
                {bytes(g.car?.bytes)}
              </td>
              <td className="whitespace-nowrap">
                <Word>Last: </Word>
                {g.last ? (
                  g.last.url ? (
                    <a
                      href={g.last.url}
                      target="_blank"
                      rel="noreferrer"
                      className="underline-offset-3 hover:underline"
                    >
                      <Clock at={g.last.at} />
                    </a>
                  ) : (
                    <Clock at={g.last.at} />
                  )
                ) : (
                  "Never"
                )}
              </td>
              <td className="whitespace-nowrap">
                <Word>Next: </Word>
                <Next group={g} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

const PullRequest = ({ pr }: { pr: NonNullable<PublishGroup["pr"]> }) => (
  <a
    href={pr.url}
    target="_blank"
    rel="noreferrer"
    className="underline underline-offset-3"
  >
    #{pr.number} in review
    {pr.openedAt ? (
      <>
        {" "}
        for <Since at={pr.openedAt} />
      </>
    ) : null}
  </a>
);

function Next({ group: g }: { group: PublishGroup }) {
  if (g.phase === "failed" && g.retryAt)
    return (
      <>
        Retry in <Until at={g.retryAt} />
      </>
    );
  if (g.position) return <>Place {g.position} in line</>;
  if (g.phase === "blocked") return <>Needs you</>;
  if (g.nextAt && g.newRecords > 0)
    return (
      <>
        In <Until at={g.nextAt} />
      </>
    );
  return <span className="text-muted-foreground">–</span>;
}

const KINDS: Record<PublishEvent["kind"], string> = {
  built: "Built",
  uploaded: "Uploaded",
  proposed: "Proposed",
  merged: "Published",
  failed: "Failed",
};
function Recent({ events }: { events: PublishEvent[] }) {
  return (
    <Panel title="Finished" className="md:col-span-2">
      {events.length ? (
        <div className={`${table.wrap} max-h-120 overflow-y-auto`}>
          <table className={table.table}>
            <thead className="sr-only">
              <tr>
                <th>When</th>
                <th>What</th>
                <th>Where</th>
                <th>Records</th>
                <th>Size</th>
                <th>Took</th>
              </tr>
            </thead>
            <tbody className={table.body}>
              {events.map((e) => (
                <tr
                  key={`${e.at} ${e.id} ${e.kind}`}
                  className="whitespace-nowrap first:border-t-0"
                >
                  <td className="w-28 text-muted-foreground">
                    <Ago at={e.at} />
                  </td>
                  <td className="w-24 font-medium">
                    {e.url && e.kind !== "failed" ? (
                      <a
                        href={e.url}
                        target="_blank"
                        rel="noreferrer"
                        className="underline underline-offset-3"
                      >
                        {KINDS[e.kind]}
                      </a>
                    ) : e.kind === "failed" ? (
                      <span className="flex items-center gap-1.5 text-warning">
                        <PhaseMark phase="failed" />
                        {KINDS.failed}
                      </span>
                    ) : (
                      KINDS[e.kind]
                    )}
                  </td>
                  <td>
                    <Name group={e} />
                  </td>
                  <td className="text-right">
                    {e.records === null
                      ? null
                      : `${count(e.records)} ${e.records === 1 ? "record" : "records"}`}
                  </td>
                  <td className="text-right">
                    {e.bytes === null ? null : bytes(e.bytes)}
                  </td>
                  <td className="text-right text-muted-foreground">
                    {e.ms === null ? null : duration(e.ms)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <None>Finished builds and uploads appear here</None>
      )}
    </Panel>
  );
}

function Loading() {
  return (
    <div
      className="grid min-h-dvh content-start gap-3 md:grid-cols-2"
      aria-busy="true"
    >
      <Skeleton className="h-40" />
      <Skeleton className="h-40" />
      <Skeleton className="h-96 md:col-span-2" />
    </div>
  );
}
