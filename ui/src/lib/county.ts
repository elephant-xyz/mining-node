// What one line of the pipeline table says about a county.
import type {
  County,
  Group,
  NodeState,
  PublishGroup,
  PublishPhase,
  Source,
} from "../../shared/contract.ts";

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
    const { from, to, reached } = s.dates;
    const [start, end, at] = [from, to, reached].map((d) => Date.parse(d));
    const all = Math.abs(end! - start!) + DAY;
    // The day it has reached is not walked yet.
    return Math.min(1, Math.max(0, Math.abs(at! - start!) / all));
  }
  return s.total ? Math.min(1, s.done / s.total) : null;
}

/** Everything that left the transform, with or without a result. */
export const finished = (t: Group["transform"]) =>
  t.done + t.skipped + t.rejected + t.invalid + t.errored;
/** Refused or failed. Skipped records are fine: they had nothing to publish. */
export const refused = (t: Group["transform"]) =>
  t.rejected + t.invalid + t.errored;

export function sumTransforms(groups: Group[]): Group["transform"] {
  const of = (key: Exclude<keyof Group["transform"], "etaAt">) =>
    add(groups, (g) => g.transform[key]);
  return {
    done: of("done"),
    skipped: of("skipped"),
    rejected: of("rejected"),
    invalid: of("invalid"),
    errored: of("errored"),
    waiting: of("waiting"),
    retrying: of("retrying"),
    active: of("active"),
    upstream: addKnown(groups, (g) => g.transform.upstream),
    perMinute: addKnown(groups, (g) => g.transform.perMinute),
    etaAt: latest(
      groups
        .filter(({ transform: t }) => t.waiting > 0 || t.etaAt !== null)
        .map((g) => g.transform.etaAt),
    ),
  };
}

export function summarize(county: County, publishing: PublishGroup[]) {
  const { sources, groups } = county;
  const lists = sources.filter((s) => s.total !== null);
  const shares = sources.map(sourceShare);
  const transform = sumTransforms(groups);
  const published = add(publishing, (p) => p.published);
  const built = add(publishing, (p) => p.car?.records ?? null);
  return {
    /** Null while nothing about the county can be read. */
    prepared: sources.length ? add(sources, (s) => s.done) : null,
    /** Null when a source walks through dates and nobody knows the end. */
    total:
      sources.length && lists.length === sources.length
        ? add(lists, (s) => s.total)
        : null,
    /** One of unknown size counts only when it is complete. */
    prepareShare: shares.some((s) => s !== null)
      ? add(shares, (s) => s) / shares.length
      : null,
    prepareDone: isPrepared(sources),
    preparePerMinute: addKnown(sources, (s) => s.perMinute),
    prepareEtaAt: latest(
      sources.filter((s) => !s.complete).map((s) => s.etaAt),
    ),
    retrying: add(sources, (s) => s.retrying),
    active: add(sources, (s) => s.active),
    /** Set when every unfinished source is paused: nothing can move. */
    pausedUntil: pausedUntil(sources),
    transform,
    /**
     * All records the county is expected to have. The transform, the upload and
     * the publish are all measured against it, so none seems ahead of the one
     * before it.
     */
    expected:
      finished(transform) +
      transform.waiting +
      transform.retrying +
      (transform.upstream ?? 0),
    /**
     * How many of them are in the newest files, and on Atlas. Both can hold
     * older versions of records that are being made again.
     */
    packed: Math.min(transform.done, Math.max(built, published)),
    onAtlas: Math.min(transform.done, published),
    newRecords: add(publishing, (p) => p.newRecords),
    published,
    lead: publishing.toSorted((a, b) => order(a) - order(b))[0],
  };
}
export type Summary = ReturnType<typeof summarize>;

/** A county that runs well but cannot publish needs attention too. */
export function standing(
  { health, note }: County,
  publishing: PublishGroup[],
): Pick<County, "health" | "note"> {
  const stuck = publishing.find(
    (p) => p.phase === "blocked" || p.phase === "failed",
  );
  return health === "ok" && stuck
    ? {
        health: "attention",
        note: `Publishing ${stuck.phase}: ${stuck.group}`,
      }
    : { health, note };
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
/** Every known record went through the transform. */
export const isDone = ({ sources, joins, groups }: County) =>
  isPrepared(sources) &&
  joins.every((j) => j.state === "completed") &&
  groups.every(({ transform: t }) => t.waiting + t.retrying === 0);

function pausedUntil(sources: Source[]) {
  const open = sources.filter((s) => !s.complete);
  if (!open.length || open.some((s) => s.pausedUntil === null)) return null;
  return Math.min(...open.map((s) => s.pausedUntil!));
}

/** The phases by how much they deserve to be seen first. */
export const PHASES: PublishPhase[] = [
  "blocked",
  "failed",
  "uploading",
  "building",
  "proposing",
  "reading",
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
  ["uploading", "building", "proposing", "reading"].includes(phase);
/** Being published or in a line for it. A failed one may be in line again. */
export const isMoving = ({
  phase,
  position,
}: Pick<PublishGroup, "phase" | "position">) =>
  isWorking(phase) ||
  phase === "queued" ||
  phase === "upload-queued" ||
  position !== null;
