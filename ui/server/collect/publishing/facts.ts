// What the node tells about its publishers: their state, and the journal of
// what one run did, step by step.
import { Option, Schema } from "effect";
import type { Finished } from "../../history.ts";

const maybe = Schema.optional;
const Pending = Schema.Struct({
  pr: Schema.String,
  cid: Schema.String,
  slotCount: Schema.Number,
  changedCount: Schema.Number,
  proposedAt: Schema.Number,
});
/** SharedPublisher's state, the part that is read here. */
const Status = Schema.Struct({
  stage: Schema.String,
  /** Records taken from the county's list so far. */
  pinCursor: Schema.Number,
  activePin: maybe(Schema.String),
  armedAt: maybe(Schema.Number),
  lastAttempt: maybe(Schema.Number),
  error: maybe(Schema.String),
  failingSince: maybe(Schema.Number),
  retryAttempt: maybe(Schema.Number),
  nextRetryAt: maybe(Schema.Number),
  /** Reads its whole list again, after a change of the settings. */
  rereading: maybe(Schema.Boolean),
  /** It reads a few thousand records at a turn. */
  inFlightIngest: maybe(Schema.Struct({ targetOffset: Schema.Number })),
  /** Proposed on Atlas, and not merged as far as the node knows. */
  pending: maybe(Pending),
  /** Merged. */
  last: maybe(
    Schema.Struct({
      pr: maybe(Schema.String),
      cid: Schema.String,
      slotCount: Schema.Number,
      publishedAt: Schema.Number,
    }),
  ),
  lastBuild: maybe(
    Schema.Struct({
      cid: Schema.String,
      slots: Schema.Number,
      at: Schema.Number,
      pinCursor: Schema.Number,
    }),
  ),
  lastUpload: maybe(
    Schema.Struct({ cid: Schema.String, slots: Schema.Number }),
  ),
});
export type Status = typeof Status.Type;
const decodeStatus = Schema.decodeUnknownOption(Schema.fromJsonString(Status));
export const parseStatus = (text: string): Status | null =>
  Option.getOrNull(decodeStatus(text));

// ----------------------------------------------------------------- journal

/** A row of Restate's sys_journal: a command, or the answer to it. */
export type Entry = {
  index: number;
  name?: string;
  entry_type: string;
  appended_at: string;
  entry_json?: string | null;
};
export type Step = {
  name: string;
  start: number;
  /** null while it runs. */
  end: number | null;
  result: unknown;
};

/** Restate gives the answer as a list of bytes. */
function resultOf(json: string | null | undefined): unknown {
  try {
    const { Notification } = JSON.parse(json!);
    return JSON.parse(
      Buffer.from(Notification.Completion.Run.result.Success).toString(),
    );
  } catch {
    return null; // A step without a result.
  }
}

/** A publisher runs its steps one after another. */
export function stepsOf(entries: readonly Entry[]): Step[] {
  const steps: Step[] = [];
  for (const entry of entries) {
    const at = Date.parse(entry.appended_at);
    if (entry.entry_type === "Command: Run")
      steps.push({
        name: entry.name ?? "",
        start: at,
        end: null,
        result: null,
      });
    else if (entry.entry_type === "Notification: Run" && steps.length)
      Object.assign(steps.at(-1)!, {
        end: at,
        result: resultOf(entry.entry_json),
      });
  }
  return steps;
}

const Built = Schema.Struct({
  action: Schema.String,
  cid: maybe(Schema.String),
  records: maybe(Schema.Number),
  changedCount: maybe(Schema.Number),
  builtAt: maybe(Schema.Number),
});
const Outcome = Schema.Struct({
  ok: Schema.Boolean,
  kind: maybe(Schema.String),
  ...Built.fields,
  action: maybe(Schema.String),
  /** An upload that waited long builds its file once more. */
  update: maybe(Built),
  pending: maybe(Pending),
});
const decodeOutcome = Schema.decodeUnknownOption(Outcome);

/** What is only needed to work out numbers from an event. */
export type Event = Finished & {
  /** When the step began, waiting included. */
  from?: number;
  /** Records that Atlas does not have yet. */
  changed?: number;
};
const event = (
  kind: Event["kind"],
  id: string,
  cid: string,
  at: number,
  rest: Partial<Event> = {},
): Event => ({
  kind,
  id,
  cid,
  at,
  records: null,
  bytes: null,
  ms: null,
  url: null,
  ...rest,
});

/** What a run has finished so far. */
export function eventsOfRun(id: string, steps: readonly Step[]): Event[] {
  const events: Event[] = [];
  let file: typeof Built.Type | undefined;
  for (const [i, { name, start, end, result }] of steps.entries()) {
    const outcome = Option.getOrNull(decodeOutcome(result));
    if (end === null || !outcome) continue;
    const time = { ms: end - start, from: start };
    const known = () => ({
      records: file!.records,
      changed: file!.changedCount,
    });
    if (name === "build-snapshot" && outcome.action === "ready-to-upload") {
      file = outcome as typeof Built.Type;
      events.push(event("built", id, file.cid!, end, { ...time, ...known() }));
    }
    if (name === "upload-artifacts") {
      if (outcome.update) {
        file = outcome.update;
        if (file.action === "ready-to-upload")
          events.push(event("built", id, file.cid!, file.builtAt!, known()));
      }
      if (outcome.ok && file?.action === "ready-to-upload")
        events.push(
          event("uploaded", id, file.cid!, end, { ...time, ...known() }),
        );
    }
    if (name === "propose-pr" && outcome.action === "proposed") {
      const { cid, slotCount, changedCount, pr } = outcome.pending!;
      events.push(
        event("proposed", id, cid, end, {
          ...time,
          records: slotCount,
          changed: changedCount,
          url: pr,
        }),
      );
    }
    if (!outcome.ok && outcome.kind !== "aborted") {
      // The node dates a failure with the clock it reads after a long step,
      // or read at the start of the run. Its state has the same date.
      const long = ["build-snapshot", "upload-artifacts", "propose-pr"];
      const clock = steps.find(
        (s, j) =>
          !s.name &&
          typeof s.result === "number" &&
          (j > i || !long.includes(name)),
      );
      if (clock)
        events.push(
          event("failed", id, String(clock.result), clock.result as number),
        );
    }
  }
  return events;
}

/** What the state says was finished last, for when nobody was watching. */
export function eventsOfStatus(id: string, s: Status): Event[] {
  const events: Event[] = [];
  const { lastBuild, lastUpload, pending, last, lastAttempt } = s;
  if (last?.pr)
    events.push(
      event("merged", id, last.cid, last.publishedAt, {
        records: last.slotCount,
        url: last.pr,
      }),
    );
  // A check that found nothing new also counts as a build there.
  if (lastBuild && lastBuild.at !== lastAttempt)
    events.push(
      event("built", id, lastBuild.cid, lastBuild.at, {
        records: lastBuild.slots,
      }),
    );
  if (pending) {
    const about = { records: pending.slotCount, changed: pending.changedCount };
    if (lastUpload?.cid === pending.cid)
      events.push(
        event("uploaded", id, pending.cid, pending.proposedAt, about),
      );
    events.push(
      event("proposed", id, pending.cid, pending.proposedAt, {
        ...about,
        url: pending.pr,
      }),
    );
  }
  if ((s.stage === "failed" || s.stage === "blocked") && lastAttempt)
    events.push(event("failed", id, String(lastAttempt), lastAttempt));
  return events;
}

/**
 * Builds and uploads wait inside their step until others are done. When
 * another one ended meanwhile, how long this one took itself is not known.
 */
export const withoutWaiting = (
  events: readonly Event[],
  others: readonly Finished[],
): Event[] =>
  events.map((e) =>
    (e.kind === "built" || e.kind === "uploaded") &&
    others.some(
      (o) =>
        o.kind === e.kind && o.id !== e.id && o.at > e.from! && o.at < e.at,
    )
      ? { ...e, ms: null }
      : e,
  );

// ----------------------------------------------------------------- GitHub

const Pulls = Schema.Struct({
  items: Schema.Array(
    Schema.Struct({
      html_url: Schema.String,
      state: Schema.String,
      created_at: Schema.String,
      closed_at: Schema.NullOr(Schema.String),
      pull_request: Schema.Struct({
        merged_at: maybe(Schema.NullOr(Schema.String)),
      }),
    }),
  ),
});
export type Pull = {
  openedAt: number;
  mergedAt: number | null;
  /** Closed without a merge. */
  refused: boolean;
};
/** Pull requests by address, from GitHub's search. */
export const parsePulls = (json: unknown) =>
  new Map<string, Pull>(
    Schema.decodeUnknownSync(Pulls)(json).items.map((item) => {
      const merged = item.pull_request.merged_at;
      return [
        item.html_url,
        {
          openedAt: Date.parse(item.created_at),
          mergedAt: merged ? Date.parse(merged) : null,
          refused: item.state === "closed" && !merged,
        },
      ];
    }),
  );
