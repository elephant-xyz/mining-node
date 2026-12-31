// The records behind one reason, for the page to show on request.
import { Effect } from "effect";
import type { DatabaseSync } from "node:sqlite";
import { redact } from "../../../../src/redact.ts";
import {
  alike,
  NO_CAUSE,
  type Found,
  type Reason,
  type Sample,
} from "../../../shared/contract.ts";
import { Fleet } from "../../fleet.ts";
import { Live } from "../../live.ts";
import { throughOf } from "../pipeline/facts.ts";
import {
  consumers,
  failedDownloads,
  failingRuns,
  kindOf,
  NO_CODE,
  retriesOf,
  type Failed,
} from "./facts.ts";
import { cause, causeName } from "./texts.ts";

const LIMIT = 50;
/** What people call the record, best first. The node's own key is a hash. */
const NAMES = [
  "permit_number",
  "permit_no",
  "tracking_id",
  "instrumentNumber",
  "instrument",
  "parcel_id",
  "request_identifier",
];

export function recordName(key: string, row: string | null): string {
  try {
    const fields = JSON.parse(row ?? "null") ?? {};
    for (const name of NAMES) {
      const value = fields[name];
      if (value && /^(string|number)$/.test(typeof value)) return String(value);
    }
  } catch {
    // Not a row we know: the key always works.
  }
  return key;
}

type Question = Pick<Reason, "group" | "transform" | "kind" | "code">;

/** What a page gets to see of an error: the cause, and the rest on request. */
export function told(text: string | null): Pick<Sample, "error" | "full"> {
  const full = text && redact(text);
  const error = cause(full);
  return { error, full: full === error ? null : full };
}

type Row = {
  key: string;
  row: string | null;
  source: string | null;
  at: number | null;
  error: string | null;
  attempts: number | null;
  retryAt: number | null;
};
const sample = (r: Row): Sample => ({
  record: recordName(r.key, r.row),
  source: r.source,
  at: r.at,
  ...told(r.error),
  attempts: r.attempts,
  retryAt: r.retryAt,
});
const failureOf = ({ gaveUp }: Failed) =>
  gaveUp === null ? "download" : "unavailable";
const download = (r: Failed): Sample =>
  sample({ ...r, source: null, at: null, retryAt: r.at });

const STEP = `record_key AS key, row, source_id AS source, last_error AS error,
    steps.updated_at AS at, attempts, next_retry_at AS retryAt
  FROM steps JOIN records USING (archive_id)`;
const step = (r: Row): Sample =>
  sample({ ...r, attempts: r.retryAt === null ? null : r.attempts });

/** Newest first needs a look at every record of this kind. */
function* finished(
  db: DatabaseSync,
  commit: string,
  { transform, kind, code }: Question,
): Generator<void, Sample[]> {
  // The index knows when a step was created, not when it was finished.
  const page = db.prepare(
    `SELECT rowid AS id, updated_at AS at,
            coalesce(reason, '${NO_CODE}') AS reason FROM steps
     WHERE config_commit = ? AND consumer_id = ? AND status = ?
       AND next_retry_at IS NULL AND rowid > ? ORDER BY rowid LIMIT 5000`,
  );
  const status = kind === "skipped" ? "skipped" : "rejected";
  // The page got the code without what must not leave the machine.
  const hidden = /\[(redacted|token|ip)\]|~/.test(code);
  const wanted = (reason: string) =>
    reason === code || (hidden && redact(reason) === code);
  let newest: { id: number; at: number }[] = [];
  for (const consumer of consumers(db, commit)) {
    if (!consumer.endsWith(`:${transform}`)) continue;
    for (let last = 0; ;) {
      const rows = page.all(commit, consumer, status, last) as {
        id: number;
        at: number;
        reason: string;
      }[];
      yield;
      newest = [...newest, ...rows.filter((r) => wanted(r.reason))]
        .toSorted((a, b) => b.at - a.at)
        .slice(0, LIMIT);
      if (rows.length < 5000) break;
      last = rows.at(-1)!.id;
    }
  }
  const one = db.prepare(`SELECT ${STEP} WHERE steps.rowid = ?`);
  return newest.flatMap(({ id }) => {
    const row = one.get(id) as Row | undefined;
    return row ? step(row) : [];
  });
}

function* unfinished(
  db: DatabaseSync,
  commit: string,
  { transform, kind }: Question,
): Generator<void, Sample[]> {
  const some = db.prepare(
    `SELECT ${STEP} WHERE steps.config_commit = ? AND consumer_id = ? AND status = ? LIMIT ${LIMIT}`,
  );
  const found: Sample[] = [];
  for (const consumer of consumers(db, commit)) {
    if (!consumer.endsWith(`:${transform}`)) continue;
    const status = kind === "blocked" ? "blocked" : "failed";
    found.push(...(some.all(commit, consumer, status) as Row[]).map(step));
    yield;
  }
  return found.slice(0, LIMIT);
}

function* downloads(
  db: DatabaseSync,
  commit: string,
  { group: source, kind, code }: Question,
  through: string,
): Generator<void, Sample[]> {
  const found: Sample[] = [];
  const wanted = alike(code);
  for (const run of failingRuns(db, commit, source, through)) {
    yield;
    if (run === null) continue;
    for (const rows of failedDownloads(db, commit, source, run)) {
      for (const r of rows)
        if (
          failureOf(r) === kind &&
          alike(causeName(r.error) ?? NO_CAUSE) === wanted
        )
          found.push(download(r));
      if (found.length >= LIMIT) return found.slice(0, LIMIT);
      yield;
    }
  }
  return found;
}

/** Dates the site showed no list for. Those with failed downloads are not it. */
function* dates(
  db: DatabaseSync,
  commit: string,
  { group: source, code }: Question,
  through: string,
): Generator<void, Sample[]> {
  const runs = new Set<string | null>();
  for (const run of failingRuns(db, commit, source, through)) {
    runs.add(run);
    yield;
  }
  return retriesOf(db, commit, source)
    .filter(
      ({ date, run }) =>
        !runs.has(run) && !(date < through && run.includes("-backfill-")),
    )
    .slice(0, LIMIT)
    .map(({ date, due, attempt }) => ({
      record: date,
      source: null,
      at: null,
      // The node keeps one error for all of them, and only in its log.
      error: code === NO_CAUSE ? null : redact(code),
      full: null,
      attempts: attempt,
      retryAt: due,
    }));
}

const joins = (db: DatabaseSync, commit: string, { group }: Question) =>
  (
    db
      .prepare(
        `SELECT dataset_id AS key, NULL AS row, NULL AS source, updated_at AS at,
                last_error AS error, attempts, job ->> 'blockedUntil' AS retryAt
         FROM datasets WHERE config_commit = ? AND dataset_id = ? AND status = 'failed'`,
      )
      .all(commit, group) as Row[]
  ).map(sample);

export function* readSamples(
  db: DatabaseSync,
  commit: string,
  question: Question,
  /** The oldest date that is wanted from the source, or "". */
  through = "",
): Generator<void, Sample[]> {
  switch (question.kind) {
    case "list":
      return yield* dates(db, commit, question, through);
    case "download":
    case "unavailable":
      return yield* downloads(db, commit, question, through);
    case "join":
      return joins(db, commit, question);
    case "retrying":
    case "blocked":
      return yield* unfinished(db, commit, question);
    default:
      return yield* finished(db, commit, question);
  }
}

/** Failing records of one county with a text in them, such as a parcel number. */
export function* findFailing(
  db: DatabaseSync,
  commit: string,
  sources: readonly string[],
  text: string,
  throughOf: (source: string) => string = () => "",
): Generator<void, Found[]> {
  const found: Found[] = [];
  const wanted = text.toLowerCase();
  for (const group of sources)
    for (const run of failingRuns(db, commit, group, throughOf(group))) {
      yield;
      if (run === null) continue;
      for (const rows of failedDownloads(db, commit, group, run)) {
        for (const r of rows)
          if (`${r.key} ${r.row}`.toLowerCase().includes(wanted))
            found.push({ ...download(r), group, kind: failureOf(r) });
        if (found.length >= LIMIT) return found.slice(0, LIMIT);
        yield;
      }
    }
  // Small pages: every record is read from another place of the disk.
  const page = (after: string, order: string) =>
    db.prepare(
      `SELECT s.*, record_key AS key, row, source_id AS source FROM (
         SELECT rowid AS id, archive_id, publication_group AS "group", status, reason,
                last_error AS error, updated_at AS at, attempts, next_retry_at AS retryAt
         FROM steps WHERE config_commit = ? AND consumer_id = ? AND status = ?
           AND ${after} ORDER BY ${order} LIMIT 500) s
       LEFT JOIN records USING (archive_id) ORDER BY retryAt, id`,
    );
  // With a time for the next try, and without one: the index has both in order.
  const due = page("(next_retry_at, rowid) > (?, ?)", "next_retry_at, rowid");
  const still = page("next_retry_at IS NULL AND rowid > ?", "rowid");
  type Step = Row & {
    id: number;
    group: string;
    status: string;
    reason: string | null;
  };
  const matches = (rows: Step[]) =>
    rows
      .filter((r) => `${r.key} ${r.row}`.toLowerCase().includes(wanted))
      .map((r) => {
        const seen = step(r);
        return {
          ...seen,
          error: seen.error ?? (r.reason && redact(r.reason)),
          group: r.group,
          kind:
            r.status === "blocked"
              ? ("blocked" as const)
              : r.status === "failed"
                ? ("retrying" as const)
                : kindOf(r.status, r.reason ?? NO_CODE),
        };
      });
  for (const consumer of consumers(db, commit))
    for (const status of ["failed", "blocked", "rejected"])
      for (const next of [due, still]) {
        let after = next === due ? [-1, 0] : [0];
        for (;;) {
          yield;
          const rows = next.all(commit, consumer, status, ...after) as Step[];
          found.push(...matches(rows));
          if (found.length >= LIMIT) return found.slice(0, LIMIT);
          if (rows.length < 500) break;
          const { id, retryAt } = rows.at(-1)!;
          after = next === due ? [retryAt!, id] : [id];
        }
      }
  return found;
}

/** Runs a reader, letting the server answer others every few milliseconds. */
export const politely = Effect.fnUntraced(function* <A>(
  work: Generator<void, A>,
) {
  for (let since = performance.now(); ;) {
    const step = work.next();
    if (step.done) return step.value;
    if (performance.now() - since < 10) continue;
    yield* Effect.yieldNow;
    since = performance.now();
  }
});

const place = Effect.fnUntraced(function* (name: string) {
  const fleet = yield* Fleet;
  const county = (yield* fleet.settings).counties.find((c) => c.name === name);
  const db = county && (yield* fleet.db(county));
  const commit = county && (yield* fleet.commit(county));
  if (db && commit) return { county, db, commit };
  return yield* Effect.fail(new Error(`${name} has no open database`));
});

export const samples = Effect.fn("samples")(function* (
  name: string,
  question: Question,
) {
  if (question.kind === "publish") {
    const groups = (yield* Live).get("publishing")?.groups ?? [];
    return groups
      .filter((g) => g.county === name && g.group === question.group && g.error)
      .map((g): Sample => ({
        record: g.group,
        source: null,
        at: g.since,
        ...told(g.error),
        attempts: g.attempt,
        retryAt: g.retryAt,
      }));
  }
  const at = yield* place(name);
  return yield* politely(
    readSamples(
      at.db,
      at.commit,
      question,
      throughOf(at.county, question.group),
    ),
  );
});

export const find = Effect.fn("find")(function* (name: string, text: string) {
  const { county, db, commit } = yield* place(name);
  const sources = db
    .prepare("SELECT source_id AS id FROM sources WHERE config_commit = ?")
    .all(commit) as { id: string }[];
  return yield* politely(
    findFailing(
      db,
      commit,
      sources.map(({ id }) => id),
      text,
      (id) => throughOf(county, id),
    ),
  );
});
