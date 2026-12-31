// What one line of the pipeline table says about a county.
import type {
  County,
  Group,
  Join,
  NodeState,
  PublishGroup,
  PublishPhase,
  Source,
} from "../../shared/contract.ts";
import { percent } from "./format.ts";

const add = <T>(items: T[], of: (item: T) => number | null) =>
  items.reduce((sum, item) => sum + (of(item) ?? 0), 0);
/** Null when no part has been measured, which is not the same as zero. */
const addKnown = <T>(items: T[], of: (item: T) => number | null) =>
  items.some((item) => of(item) !== null) ? add(items, of) : null;

/** The last end, or null when one of them cannot be told. */
const latest = (ends: (number | null)[]) =>
  ends.reduce<number | null>(
    (last, at) => (last === null || at === null ? null : Math.max(last, at)),
    ends.length ? 0 : null,
  );

const DAY = 86_400_000;
/** How much of its work a source has done, 0 to 1, or null when unknowable. */
export function sourceShare(s: Source): number | null {
  if (s.complete) return 1;
  if (s.dates) {
    const { from, to, reached, failed } = s.dates;
    const [start, end, at] = [from, to, reached].map((d) => Date.parse(d));
    const all = Math.abs(end! - start!) + DAY;
    // The day it has reached is not walked yet, and a failed one brought nothing.
    const walked = Math.abs(at! - start!) - failed * DAY;
    return Math.min(1, Math.max(0, walked / all));
  }
  return s.total ? Math.min(1, (s.done + s.unavailable) / s.total) : null;
}

/** Through all of its dates: only failed ones are tried again. */
export const isWalked = ({ dates }: Source) =>
  !!dates && dates.reached <= dates.to;

/** Everything that left the transform, with or without a result. */
export const finished = (t: Group["transform"]) =>
  t.done + t.skipped + t.rejected + t.invalid + t.errored;
/** Refused or failed. Skipped records are fine: they had nothing to publish. */
export const refused = (
  t: Pick<Group["transform"], "rejected" | "invalid" | "errored">,
) => t.rejected + t.invalid + t.errored;

function sumTransforms(groups: Group[]) {
  const of = (
    key: "rejected" | "invalid" | "errored" | "waiting" | "retrying",
  ) => add(groups, (g) => g.transform[key]);
  return {
    rejected: of("rejected"),
    invalid: of("invalid"),
    errored: of("errored"),
    waiting: of("waiting"),
    retrying: of("retrying"),
    upstream: addKnown(groups, (g) => g.transform.upstream),
    perMinute: addKnown(groups, (g) => g.transform.perMinute),
  };
}

/** Its end is not known, or only that of some of its data groups. */
export const isEndless = (county: County) =>
  !isDone(county) && (county.etaAt === null || county.endless.length > 0);

/** "without Tax and 1 more": what the time left of a county leaves out. */
export const leftOut = ({ etaAt, endless: [first, ...more] }: County) =>
  etaAt && first
    ? `without ${first}${more.length ? ` and ${more.length} more` : ""}`
    : null;

/** Why nobody can tell the end of a data group, or null when that is known. */
export function whyEndless({ name }: Group, county: County) {
  if (!county.endless.includes(name)) return null;
  const join = county.joins.find(
    (j) => j.groups.includes(name) && j.state !== "completed",
  );
  // It has never run, so it has no speed yet.
  const open = county.sources.filter(
    (s) => join?.sources.includes(s.id) && !s.complete,
  );
  if (join?.state !== "waiting" || !open.length)
    return {
      after: [],
      at: null,
      text: join?.state === "failed" ? "Joining failed" : "End unknown",
    };
  return {
    after: open.map((s) => s.id),
    at: latest(open.map((s) => s.etaAt)),
    text: null,
  };
}

/** One data group with the sources and joins that feed it, as if it were all. */
export const partOf = (county: County, group: Group): County => ({
  ...county,
  sources: county.sources.filter((s) => group.sources.includes(s.id)),
  joins: county.joins.filter((j) => j.groups.includes(group.name)),
  groups: [group],
});

export function summarize(
  { sources, joins, groups }: County,
  publishing: PublishGroup[],
) {
  const transform = sumTransforms(groups);
  const lines = groups.map(({ name, transform: t }) => {
    const p = publishing.find(({ group }) => group === name);
    const published = p?.published ?? 0;
    return {
      ready: finished(t) + t.waiting + t.retrying,
      transformed: finished(t),
      packed: Math.max(published, p?.car?.records ?? 0),
      published,
      open: t.upstream === null,
    };
  });
  const sum = (of: (line: (typeof lines)[number]) => number) => add(lines, of);
  const ready = sum((l) => l.ready);
  const known = ready + (transform.upstream ?? 0);
  /** The data groups whose end nobody can tell. */
  const open = lines.filter((l) => l.open);
  const walks = sources.filter((x) => x.dates && !x.complete);
  return {
    /** False while nothing about the county can be read. */
    read: sources.length > 0,
    /** All records known to come, one for each data group a property is in. */
    known,
    /** There will be more than that, and nobody can tell how many. */
    more: open.length > 0,
    /**
     * What every stage is measured against, so none seems ahead of the one
     * before. Null when half of the groups or of the records have no known end.
     */
    total:
      known > 0 &&
      open.length < lines.length / 2 &&
      add(open, (l) => l.ready) < known / 2
        ? known
        : null,
    /**
     * How far the slowest walk through dates is, 0 to 1, when only that is
     * known about the end. Null otherwise.
     */
    dates:
      open.length === lines.length && walks.length
        ? Math.min(...walks.map((x) => sourceShare(x)!))
        : null,
    /**
     * How many of them got through each stage. Files and Atlas can hold more:
     * older versions of records that are being made again.
     */
    through: {
      prepare: ready,
      transform: sum((l) => l.transformed),
      upload: sum((l) => Math.min(l.transformed, l.packed)),
      publish: sum((l) => Math.min(l.transformed, l.published)),
    },
    /** What each stage has, old versions too. Null when that is not known. */
    has: {
      prepare: sources.length ? ready : null,
      transform: sources.length ? sum((l) => l.transformed) : null,
      upload: publishing.length ? sum((l) => l.packed) : null,
      publish: publishing.length ? sum((l) => l.published) : null,
    },
    prepareDone:
      isPrepared(sources) && joins.every((j) => j.state === "completed"),
    /** Downloads, not records: one can bring a record for several groups. */
    preparePerMinute: addKnown(sources, (s) => s.perMinute),
    prepareEtaAt: latest(
      sources.filter((s) => !s.complete && !isWalked(s)).map((s) => s.etaAt),
    ),
    /** The source that goes on first, when every unfinished one is paused. */
    paused: pausedFirst(sources),
    transform,
    newRecords: add(publishing, (p) => p.newRecords),
    lead: publishing.toSorted((a, b) => order(a) - order(b))[0],
  };
}
export type Summary = ReturnType<typeof summarize>;

/** The words beside the number of a stage, or null when there are none. */
export function shareOf(
  { has, through, total, more, dates }: Summary,
  stage: keyof Summary["has"],
) {
  const records = has[stage];
  if (records === null) return null;
  // More than was transformed: most are older versions, not progress.
  if (records > Math.max(through[stage], through.transform))
    return "from before";
  if (total !== null)
    return `${percent(through[stage], total)}${
      // The later columns have no room for it, and their bars show it.
      more && (stage === "prepare" || stage === "transform") ? " of known" : ""
    }`;
  return stage === "prepare" && dates !== null
    ? `${percent(dates, 1)} of dates`
    : null;
}

/** A county that runs well but cannot publish needs attention too. */
export function standing(
  county: County,
  publishing: PublishGroup[],
): { health: County["health"] | "done"; note: string | null } {
  const { health, note } = county;
  if (health !== "ok") return { health, note };
  const stuck = publishing.find(
    (p) => p.phase === "blocked" || p.phase === "failed",
  );
  return stuck
    ? {
        health: "attention",
        note: `Publishing ${stuck.phase}: ${stuck.group}`,
      }
    : { health: isDone(county) ? "done" : "ok", note };
}

/** Why the node starts nothing new, or null. */
export const updateNote = (node: NodeState | undefined) =>
  node?.draining
    ? "The node finishes its work and then restarts into a new release."
    : node?.update
      ? `Version ${node.update.version} is ready. The node finishes its uploads first and builds nothing new until it has restarted.`
      : null;

const isPrepared = (sources: Source[]) =>
  sources.length > 0 && sources.every((s) => s.complete);
export const JOINING: Record<Join["state"], string> = {
  waiting: "Waits for its sources",
  ready: "Next in line",
  running: "Joining",
  completed: "Done",
  failed: "Failed",
};

/** Every known record went through the transform. */
export const isDone = ({ sources, joins, groups }: County) =>
  isPrepared(sources) &&
  joins.every((j) => j.state === "completed") &&
  groups.every(({ transform: t }) => t.waiting + t.retrying === 0);

function pausedFirst(sources: Source[]) {
  const open = sources.filter((s) => !s.complete);
  return open.every((s) => s.pausedUntil !== null)
    ? open.toSorted((a, b) => a.pausedUntil! - b.pausedUntil!)[0]
    : undefined;
}
/** Why it is paused: our own limit, or the site. */
export const isCapped = ({ pace: { dailyCap, today } }: Source) =>
  dailyCap !== null && today !== null && today >= dailyCap;

/** The phases by how much they deserve to be seen first. */
export const PHASES: PublishPhase[] = [
  "blocked",
  "failed",
  "uploading",
  "building",
  "proposing",
  "reading",
  "clearing",
  "upload-queued",
  "queued",
  "waiting",
  "review",
  "paused",
  "idle",
];
const order = (p: PublishGroup) => PHASES.indexOf(p.phase);

export const PHASE_NAMES: Record<PublishPhase, string> = {
  uploading: "Uploading",
  building: "Building",
  proposing: "Proposing",
  reading: "Reading",
  clearing: "Cleaning up",
  "upload-queued": "Waiting to upload",
  blocked: "Blocked",
  failed: "Failed",
  queued: "Waiting to build",
  waiting: "New records",
  review: "In review",
  paused: "Paused",
  idle: "Up to date",
};
/** Work is going on right now. */
export const isWorking = (phase: PublishPhase) =>
  ["uploading", "building", "proposing", "reading", "clearing"].includes(phase);
/** Being published or in a line for it. A failed one may be in line again. */
export const isMoving = ({
  phase,
  position,
}: Pick<PublishGroup, "phase" | "position">) =>
  isWorking(phase) ||
  phase === "queued" ||
  phase === "upload-queued" ||
  position !== null;
