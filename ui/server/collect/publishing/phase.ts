// Works out what each publisher is doing. The node only says "building" for
// the whole way from the first record to the pull request, so the rest comes
// from the journal of the run, the files it writes and the program it started.
import { Cron } from "effect";
import type {
  PublishEvent,
  PublishGroup,
  PublishPhase,
} from "../../../shared/contract.ts";
import type { CountySettings } from "../../fleet.ts";
import { MINUTE, type Finished } from "../../history.ts";
import type { Pull, Status, Step } from "./facts.ts";
import type { Sent } from "./sent.ts";

/** The folder of a publisher at work. Times are null for what is not there. */
export type Files = {
  /** Held while the publisher works, not while it waits its turn. */
  lockAt: number | null;
  /** The folder for the new file, made when the build itself starts. */
  outAt: number | null;
  /** Records gathered for the build, or null when they cannot be counted. */
  gathered: number | null;
  tablesAt: number | null;
  /** What the file holds, not what it takes when it is compressed. */
  carBytes: number | null;
  tableBytes: number | null;
};
/** The elephant-cli process that works in the folder. */
export type Command = { pid: number; verb: string; target: string };

export type Doing = {
  phase: PublishPhase;
  detail: string | null;
  since: number;
  progress: PublishGroup["progress"];
  /** Bytes in a second. */
  speed: number | null;
  /** What it waits for inside its step, or the upload lane it holds. */
  lane: "build" | "large upload" | "small upload" | null;
};

const LARGE = 5e9; // The node uploads one file above and one below at a time.
const laneOf = (bytes: number | null) =>
  (bytes ?? 0) >= LARGE ? "large upload" : "small upload";
const number = (n: number) => n.toLocaleString("en-US");

export function parseCommands(ps: string): Map<string, Command> {
  const commands = new Map<string, Command>();
  for (const line of ps.split("\n")) {
    const m =
      /^\s*(\d+) .*elephant-cli.* --json (\S+) (.*publish-shared\/(\d{5})\/([a-z0-9_]+)\/.*)$/.exec(
        line,
      );
    if (m)
      commands.set(`${m[4]}~${m[5]}`, {
        pid: Number(m[1]),
        verb: m[2]!,
        target: m[3]!.split(" ")[0]!,
      });
  }
  return commands;
}

/** What a run is doing, or null when it only looks around. */
export function doing(
  steps: readonly Step[],
  startedAt: number,
  files: Files | null,
  command: Command | null,
  sent: Sent | null,
  /** The record to start from, and where the list ends. */
  list: { from: number; to: number },
): Doing | null {
  // The clock is read in steps without a name.
  const step = steps.findLast((s) => s.name);
  if (!step || steps.some((s) => s.name === "fence-config:compact"))
    return null;
  const at = (
    phase: PublishPhase,
    detail: string,
    since: number,
    rest: Partial<Doing> = {},
  ): Doing => ({
    phase,
    detail,
    since,
    progress: null,
    speed: null,
    lane: null,
    ...rest,
  });

  const page = /^ingest-page:(\d+)$/.exec(step.name);
  if (page) {
    const total = list.to - list.from;
    const done = Number(page[1]) - list.from;
    return at("reading", "Reading new records", startedAt, {
      progress:
        total > 0 && done >= 0
          ? { done: Math.min(done, total), total, unit: "records" }
          : null,
    });
  }
  if (step.name === "check-pending-pr")
    return at("reading", "Checking the open pull request", startedAt);
  if (step.name === "switch-pin")
    return at("reading", "Switching to the new settings", startedAt);
  if (step.name === "count-outputs")
    return at("reading", "Checking the records it has", startedAt);

  const lockAt = files?.lockAt ?? null;
  const building = (since: number): Doing => {
    // Files from before the lock are left over from the last build.
    const fresh = files!.outAt !== null && files!.outAt >= since;
    const { gathered, tablesAt } = files!;
    // From here on the node lets the next one build.
    if (!command && fresh && tablesAt !== null && tablesAt >= since)
      return at("clearing", "Built, removing old files", tablesAt);
    const records =
      gathered === null || !fresh
        ? "the records"
        : `${number(gathered)} records`;
    return at(
      "building",
      command?.verb === "hash"
        ? `Hashing ${records}`
        : command?.verb === "validate"
          ? fresh
            ? "Checking the new file"
            : "Checking the last file"
          : command?.verb === "export-tables"
            ? "Writing the tables"
            : !fresh
              ? "Getting ready to build"
              : `Gathering ${records}`,
      since,
    );
  };

  if (step.name === "build-snapshot" && step.end === null) {
    if (lockAt === null)
      return at("queued", "Waits for a build slot", step.start, {
        lane: "build",
      });
    // Before it asks for a slot it tidies up, in the first moments of the step.
    if (lockAt - step.start < 10_000 && !((files!.outAt ?? 0) >= lockAt))
      return at("queued", "Getting ready to build", step.start);
    return building(lockAt);
  }
  if (
    /^(build-snapshot|fence-config:pre-upload|upload-artifacts)$/.test(
      step.name,
    )
  ) {
    if (
      step.end !== null ||
      step.name !== "upload-artifacts" ||
      lockAt === null
    ) {
      // Done with the upload: the pull request is next.
      if (step.name === "upload-artifacts" && step.end !== null)
        return at("proposing", "Opening the pull request", step.end);
      return at(
        "upload-queued",
        "Waits for its upload",
        step.name === "build-snapshot" ? step.end! : step.start,
        { lane: laneOf(files?.carBytes ?? null) },
      );
    }
    // A file that waited for an hour first takes in the newest records.
    if (command?.verb !== "upload" && (files!.outAt ?? 0) >= lockAt)
      return { ...building(lockAt), lane: laneOf(files!.carBytes) };
    const { carBytes, tableBytes } = files!;
    const lane = laneOf(carBytes);
    const tables =
      command?.verb === "upload" && !command.target.endsWith(".car");
    return at(
      "uploading",
      !command
        ? "Getting ready to upload"
        : tables
          ? "Uploading the tables"
          : "Uploading the records",
      lockAt,
      {
        progress:
          carBytes === null || sent === null || sent.bytes === null
            ? null
            : {
                done: tables
                  ? carBytes + Math.min(sent.bytes, tableBytes ?? 0)
                  : Math.min(sent.bytes, carBytes),
                total: carBytes + (tableBytes ?? 0),
                unit: "bytes",
              },
        speed: sent?.speed ?? null,
        lane,
      },
    );
  }
  if (/^(fence-config:pre-propose|propose-pr)$/.test(step.name))
    return at("proposing", "Opening the pull request", step.start);
  return null;
}

// ---------------------------------------------------------------- schedule

type Schedule = NonNullable<CountySettings["publish"]>["schedule"];
const DAYS = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

/** The latest and the next time a publish may start. */
export function slotsOf(schedule: Schedule, now: number) {
  if (!schedule) return { last: null, next: null };
  try {
    const [hour, minute] =
      "runAt" in schedule ? schedule.runAt.split(":").map(Number) : [];
    const cron = Cron.parseUnsafe(
      "cron" in schedule
        ? schedule.cron
        : `${minute} ${hour} * * ${DAYS.indexOf(schedule.weekday)}`,
      schedule.timeZone,
    );
    return {
      last: Cron.prev(cron, now).getTime(),
      next: Cron.next(cron, now).getTime(),
    };
  } catch {
    return { last: null, next: null }; // Never, or not readable.
  }
}

// ---------------------------------------------------------------- together

/** All that is known about one publisher. */
export type Known = {
  /** "<fips>~<group key>", the node's name for it. */
  key: string;
  id: string;
  county: string;
  countyTitle: string;
  group: string;
  dryRun: boolean;
  /** By the settings: the node does nothing for it. */
  paused: boolean;
  schedule: Schedule;
  status: Status | null;
  /** Records in the county's list, or null while its database is closed. */
  outputs: number | null;
  doing: Doing | null;
  carBytes: number | null;
};

const full = (g: Pick<Known, "countyTitle" | "group">) =>
  `${g.countyTitle}, ${g.group}`;

/** Where in the county's list the records begin that are read now. */
export const startOf = (s: Status | null) =>
  s?.rereading ? 0 : (s?.lastBuild?.pinCursor ?? 0);

export function groupsOf({
  known,
  cursor,
  slots,
  draining,
  pulls,
  finished,
  now,
}: {
  known: readonly Known[];
  /** Where the node's round through the groups stands. */
  cursor: string | null;
  slots: number | null;
  /** The node starts nothing new. */
  draining: boolean;
  pulls: ReadonlyMap<string, Pull>;
  /** Newest first. */
  finished: readonly Finished[];
  now: number;
}): PublishGroup[] {
  const found = (kind: PublishEvent["kind"], id: string, cid?: string) =>
    finished.find((e) => e.kind === kind && e.id === id && e.cid === cid);
  const groups = known.map((k) => {
    const s = k.status;
    const { last: slot, next: nextAt } = slotsOf(k.schedule, now);
    const due =
      !k.paused &&
      s !== null &&
      slot !== null &&
      slot > Math.max(s.armedAt ?? now, s.lastAttempt ?? 0);
    // Such a group does not wait for its schedule.
    const again =
      !k.paused &&
      (s?.stage === "failed" || s?.stage === "building") &&
      (s.nextRetryAt ?? Infinity) <= now;
    const half = k.paused ? undefined : s?.inFlightIngest;
    const read = (s?.pinCursor ?? 0) - startOf(s);

    // The node looks at a pull request rarely; GitHub or an earlier look here
    // may already know that it was merged.
    const pull = s?.pending && pulls.get(s.pending.pr);
    const mergedAt =
      pull?.mergedAt ?? found("merged", k.id, s?.pending?.cid)?.at ?? null;
    const pending = mergedAt === null ? s?.pending : undefined;
    const current =
      s?.pending && mergedAt !== null
        ? {
            at: mergedAt,
            records: s.pending.slotCount,
            url: s.pending.pr as string | null,
          }
        : s?.last
          ? {
              at: found("merged", k.id, s.last.cid)?.at ?? s.last.publishedAt,
              records: s.last.slotCount,
              url: s.last.pr ?? null,
            }
          : null;

    // A file that waited can name 0 here; then what was read is the best guess.
    const packed = s?.lastBuild ? s.lastBuild.pinCursor || s.pinCursor : 0;
    const newRecords = Math.max(0, (k.outputs ?? s?.pinCursor ?? 0) - packed);
    const idle: [PublishPhase, string | null, number | null] = k.paused
      ? ["paused", null, null]
      : s?.stage === "blocked"
        ? ["blocked", null, s.failingSince ?? null]
        : s?.stage === "failed"
          ? ["failed", null, s.failingSince ?? null]
          : due || half || again
            ? [
                "queued",
                half && read > 0
                  ? `Has read ${number(read)} of ${number(half.targetOffset - startOf(s))} records`
                  : newRecords
                    ? "Waits for its turn"
                    : "Waits for its turn, nothing new so far",
                due ? slot : (s?.lastAttempt ?? null),
              ]
            : pending
              ? [
                  "review",
                  pull?.refused
                    ? "The pull request was closed without a merge"
                    : null,
                  pending.proposedAt,
                ]
              : [newRecords ? "waiting" : "idle", null, s?.lastAttempt ?? null];
    const [phase, detail, since] = k.doing
      ? [k.doing.phase, k.doing.detail, k.doing.since]
      : idle;
    const failing = phase === "failed" || phase === "blocked";
    const built = found("built", k.id, s?.lastBuild?.cid);
    const group: PublishGroup = {
      id: k.id,
      county: k.county,
      countyTitle: k.countyTitle,
      group: k.group,
      phase,
      dryRun: k.dryRun,
      detail,
      since,
      progress: k.doing?.progress ?? null,
      speed: k.doing?.speed ?? null,
      position: null,
      newRecords,
      published: current?.records ?? 0,
      nextAt: phase === "paused" ? null : nextAt,
      error: failing ? (s?.error ?? null) : null,
      retryAt: phase === "failed" ? (s?.nextRetryAt ?? null) : null,
      attempt: s?.retryAttempt ?? 0,
      pr: pending
        ? {
            url: pending.pr,
            number: Number(pending.pr.split("/").at(-1)),
            openedAt:
              pull?.openedAt ??
              finished.findLast(
                (e) => e.kind === "proposed" && e.url === pending.pr,
              )?.at ??
              pending.proposedAt,
          }
        : null,
      last: current,
      car: s?.lastBuild
        ? {
            // The node may have compressed the file since then.
            bytes: k.carBytes ?? built?.bytes ?? null,
            records: s.lastBuild.slots,
            at: built?.at ?? s.lastBuild.at,
          }
        : null,
    };
    return { ...k, due: due || !!half || again, result: group };
  });

  // Those that wait inside their step go first, then the node's round.
  const turn = groups.findIndex((g) => g.key === cursor) + 1;
  const round = [...groups.slice(turn), ...groups.slice(0, turn)];
  const inLane = (lane: Doing["lane"]) =>
    groups
      .filter((g) => g.doing?.lane === lane)
      .toSorted((a, b) => a.doing!.since - b.doing!.since);
  const waits = (g: (typeof groups)[number]) =>
    g.result.phase === "upload-queued";
  const enqueue = (queue: typeof groups, busy: typeof groups) =>
    queue.forEach(({ result, doing }, i) => {
      result.position = i + 1;
      if (i === 0 && result.phase !== "failed")
        result.detail = busy[0]
          ? `Waits for ${full(busy[0])}`
          : draining && !doing
            ? "Waits until the node has updated itself"
            : "Starts next";
    });
  const builders = groups.filter(
    (g) => g.result.phase === "building" && !g.doing!.lane,
  );
  enqueue(
    [
      ...inLane("build"),
      ...round.filter(
        (g) => !g.doing && g.due && g.status!.stage !== "blocked",
      ),
    ],
    slots !== null && builders.length >= slots ? builders : [],
  );
  for (const lane of ["large upload", "small upload"] as const) {
    const all = inLane(lane);
    enqueue(
      all.filter(waits),
      all.filter((g) => !waits(g)),
    );
  }
  return groups.map((g) => g.result);
}

/** A failed group keeps its place, too. */
const inBuildLine = (g: PublishGroup) =>
  g.phase === "queued" || (g.phase === "failed" && g.position !== null);
/**
 * When the last file in line would be built, if each takes as long as the last
 * one of its group. null: nothing waits, or no build has been timed yet.
 */
export function buildsEnd(
  groups: readonly PublishGroup[],
  finished: readonly Finished[],
  slots: number | null,
  now: number,
): number | null {
  const took = new Map<string, number>();
  for (const { kind, id, ms } of finished)
    if (kind === "built" && ms !== null && !took.has(id)) took.set(id, ms);
  // Without new records a group only looks and lets the next one go.
  const waiting = groups.filter((g) => inBuildLine(g) && g.newRecords);
  if (!waiting.length || !took.size) return null;
  const all = [...took.values()].toSorted((a, b) => a - b);
  const of = (g: PublishGroup) => took.get(g.id) ?? all[all.length >> 1]!;
  const busy = groups
    .filter((g) => g.phase === "building")
    .map((g) => Math.max(0, of(g) - (now - g.since!)))
    .toSorted((a, b) => b - a);
  // When each slot is free. The next in line takes the first. With fewer slots
  // than builds, which happens after a change, the first to end free none.
  const jobs = busy.length + waiting.length;
  const free = Array.from(
    { length: Math.max(1, Math.min(jobs, slots ?? jobs)) },
    (_, i) => busy[i] ?? 0,
  );
  for (const g of waiting.toSorted((a, b) => a.position! - b.position!)) {
    free.sort((a, b) => a - b);
    free[0]! += of(g);
  }
  return Math.ceil((now + Math.max(...free)) / MINUTE) * MINUTE;
}

const STEPS: PublishEvent["kind"][] = [
  "built",
  "uploaded",
  "proposed",
  "merged",
];
/** Each file once, with its last step and all that is known; failures stay. */
export function filesOf(finished: readonly Finished[]): Finished[] {
  const files = Map.groupBy(finished, (e) =>
    e.kind === "failed" ? e : `${e.id} ${e.cid}`,
  );
  return [...files.values()]
    .map((steps) => {
      const last = steps.reduce((a, b) =>
        STEPS.indexOf(b.kind) > STEPS.indexOf(a.kind) ? b : a,
      );
      const some = <K extends "records" | "bytes" | "url">(key: K) =>
        last[key] ?? steps.find((e) => e[key] !== null)?.[key] ?? null;
      const work = steps.flatMap((e) =>
        e.ms !== null && (e.kind === "built" || e.kind === "uploaded")
          ? e.ms
          : [],
      );
      return {
        ...last,
        records: some("records"),
        bytes: some("bytes"),
        url: some("url"),
        ms: work.length ? work.reduce((a, b) => a + b, 0) : null,
      };
    })
    .toSorted((a, b) => b.at - a.at);
}
