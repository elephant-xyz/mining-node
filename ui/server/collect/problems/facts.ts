// What a county's database says about failures. Read in short statements: the
// caller lets other work run at every `yield`.
import type { DatabaseSync } from "node:sqlite";
import { redact } from "../../../../src/redact.ts";
import {
  alike,
  NO_CAUSE,
  REST,
  type Reason,
} from "../../../shared/contract.ts";
import { cause, causeName, commonest } from "./texts.ts";

export type Facts = {
  reasons: Omit<Reason, "county">[];
  /** Downloads that failed at least once, by source. */
  downloads: {
    source: string;
    /** Dates with such downloads among those the node tries again. */
    runs: number;
    /** The most frequent first, those that differ only in numbers as one. */
    errors: { text: string | null; count: number }[];
    /** The same of those that the node gave up. */
    gaveUp: { text: string | null; count: number }[];
  }[];
  /** Transforms that are tried again, or held up by one record. */
  steps: {
    group: string;
    transform: string;
    status: "failed" | "blocked";
    count: number;
    error: string | null;
  }[];
  joins: { id: string; error: string | null; retryAt: number | null }[];
};

const PAGE = 2000;
const CODES = 200;
export const NO_CODE = "UNKNOWN";

export function* consumers(db: DatabaseSync, commit: string) {
  const next = db.prepare(
    "SELECT min(consumer_id) AS id FROM steps WHERE config_commit = ? AND consumer_id > ?",
  );
  // Only transforms: "assemble:…" sorts before them.
  for (let id = "transform:"; ;) {
    const row = next.get(commit, id) as { id: string | null };
    if (!row.id?.startsWith("transform:")) return;
    yield (id = row.id);
  }
}

export const kindOf = (status: string, code: string): Reason["kind"] =>
  status === "skipped"
    ? "skipped"
    : code === "VALIDATION_FAILED"
      ? "invalid"
      : code === "RETRY_EXHAUSTED"
        ? "errored"
        : "rejected";

function* readReasons(
  db: DatabaseSync,
  commit: string,
): Generator<void, Facts["reasons"]> {
  // Finished steps have no retry time, so the index holds them in rowid order
  // and a page costs one seek.
  const page = db.prepare(
    `SELECT coalesce(reason, '${NO_CODE}') AS code, transform_id AS transform,
            publication_group AS "group", count(*) AS n, max(id) AS last
     FROM (SELECT rowid AS id, reason, transform_id, publication_group FROM steps
           WHERE config_commit = ? AND consumer_id = ? AND status = ?
             AND next_retry_at IS NULL AND rowid > ?
           ORDER BY rowid LIMIT ${PAGE})
     GROUP BY 1`,
  );
  const reasons: Facts["reasons"] = [];
  for (const consumer of consumers(db, commit))
    for (const status of ["rejected", "skipped"]) {
      const counts = new Map<string, Facts["reasons"][number]>();
      for (let last = 0, full = true; full;) {
        const rows = page.all(commit, consumer, status, last) as {
          code: string;
          transform: string;
          group: string;
          n: number;
          last: number;
        }[];
        yield;
        let read = 0;
        for (const { code: raw, transform, group, n, last: id } of rows) {
          const own = redact(raw);
          // A script that puts record numbers into its codes has millions.
          const code =
            counts.has(own) ||
            counts.size < CODES ||
            kindOf(status, own) !== kindOf(status, REST)
              ? own
              : REST;
          read += n;
          last = Math.max(last, id);
          const known = counts.get(code);
          if (known) known.count += n;
          else
            counts.set(code, {
              group,
              transform,
              kind: kindOf(status, code),
              code,
              count: n,
            });
        }
        full = read === PAGE;
      }
      for (const reason of counts.values()) reasons.push(reason);
    }
  return reasons.toSorted((a, b) => b.count - a.count);
}

/** The dates or lists with downloads that failed and still count; null for others. */
export function* failingRuns(
  db: DatabaseSync,
  commit: string,
  source: string,
  through: string,
): Generator<string | null> {
  const next = db.prepare(
    `SELECT min(run_id) AS id FROM requests
     WHERE source_id = ? AND config_commit = ? AND run_id > ?`,
  );
  const failing = db.prepare(
    `SELECT 1 FROM requests WHERE source_id = ? AND config_commit = ?
       AND run_id = ? AND next_retry_at IS NOT NULL LIMIT 1`,
  );
  for (let run = ""; ;) {
    const { id } = next.get(source, commit, run) as { id: string | null };
    if (id === null) return;
    run = id;
    const counts =
      // Old records whose file is fetched again for a new reader.
      run !== "catch-up" &&
      // A date before the end of the walk: the node leaves it alone.
      !(run < through && run.includes("-backfill-")) &&
      failing.get(source, commit, run);
    yield counts ? run : null;
  }
}

export type Failed = {
  key: string;
  row: string;
  attempts: number;
  at: number;
  index: number;
  error: string | null;
  gaveUp: number | null;
};
/** False for the database of a node that is older than this dashboard. */
export const keepsGivenUp = (db: DatabaseSync) =>
  !!db
    .prepare(
      "SELECT 1 FROM pragma_table_info('requests') WHERE name = 'gave_up_at'",
    )
    .get();

/** Failed downloads of one run in pages, the next to be tried first. */
export function* failedDownloads(
  db: DatabaseSync,
  commit: string,
  source: string,
  run: string,
): Generator<Failed[]> {
  const page = db.prepare(
    `SELECT record_key AS key, row, attempts, next_retry_at AS at,
            record_index AS "index", last_error AS error,
            ${keepsGivenUp(db) ? "gave_up_at" : "NULL"} AS gaveUp
     FROM requests WHERE source_id = ? AND config_commit = ? AND run_id = ?
       AND (next_retry_at, record_index) > (?, ?)
     ORDER BY next_retry_at, record_index LIMIT ${PAGE}`,
  );
  for (let at = -1, index = -1; ;) {
    const rows = page.all(source, commit, run, at, index) as Failed[];
    if (rows.length) yield rows;
    if (rows.length < PAGE) return;
    ({ at, index } = rows.at(-1)!);
  }
}

/** The dates a source tries again, the ones it could not list among them. */
export function retriesOf(db: DatabaseSync, commit: string, source: string) {
  const row = db
    .prepare(
      `SELECT progress -> '$.retries' AS retries FROM sources
       WHERE source_id = ? AND config_commit = ?`,
    )
    .get(source, commit) as { retries: string | null } | undefined;
  return JSON.parse(row?.retries ?? "[]") as {
    date: string;
    run: string;
    due: number;
    attempt: number;
  }[];
}

function* readDownloads(
  db: DatabaseSync,
  commit: string,
  throughOf: (source: string) => string,
): Generator<void, Facts["downloads"]> {
  const sources = db
    .prepare("SELECT source_id AS id FROM sources WHERE config_commit = ?")
    .all(commit) as { id: string }[];
  const found: Facts["downloads"] = [];
  for (const { id: source } of sources) {
    const one = { source, runs: 0 };
    type Errors = Map<string, { text: string | null; count: number }>;
    const waiting: Errors = new Map();
    const over: Errors = new Map();
    const retries = new Set(
      retriesOf(db, commit, source).map(({ run }) => run),
    );
    for (const run of failingRuns(db, commit, source, throughOf(source))) {
      yield;
      if (run === null) continue;
      // The date that is walked now is not among them yet.
      if (retries.has(run)) one.runs++;
      for (const rows of failedDownloads(db, commit, source, run)) {
        for (const { error, gaveUp } of rows) {
          const errors = gaveUp === null ? waiting : over;
          const text = causeName(error);
          const key = text === null ? "" : alike(text);
          const known = errors.get(key);
          if (known) known.count++;
          // A script may put a name into every error.
          else if (errors.size < CODES) errors.set(key, { text, count: 1 });
          else {
            const rest = errors.get(REST) ?? { text: REST, count: 0 };
            rest.count++;
            errors.set(REST, rest);
          }
        }
        yield;
      }
    }
    if (!waiting.size && !over.size) continue;
    const sorted = (errors: Errors) =>
      [...errors.values()].toSorted((a, b) => b.count - a.count);
    found.push({ ...one, errors: sorted(waiting), gaveUp: sorted(over) });
  }
  return found;
}

function* readSteps(
  db: DatabaseSync,
  commit: string,
): Generator<void, Facts["steps"]> {
  const where = "config_commit = ? AND consumer_id = ? AND status = ?";
  const count = db.prepare(`SELECT count(*) AS n FROM steps WHERE ${where}`);
  const some = db.prepare(
    `SELECT publication_group AS "group", transform_id AS transform, last_error AS error
     FROM steps WHERE ${where} LIMIT 200`,
  );
  const found: Facts["steps"] = [];
  for (const consumer of consumers(db, commit))
    for (const status of ["failed", "blocked"] as const) {
      const { n } = count.get(commit, consumer, status) as { n: number };
      yield;
      if (!n) continue;
      const rows = some.all(commit, consumer, status) as {
        group: string;
        transform: string;
        error: string | null;
      }[];
      const { group, transform } = rows[0]!;
      found.push({
        group,
        transform,
        status,
        count: n,
        error: commonest(rows.map((r) => cause(r.error))),
      });
    }
  return found;
}

const readJoins = (db: DatabaseSync, commit: string) =>
  db
    .prepare(
      `SELECT dataset_id AS id, last_error AS error, job ->> 'blockedUntil' AS retryAt
       FROM datasets WHERE config_commit = ? AND status = 'failed'`,
    )
    .all(commit) as Facts["joins"];

export function* readFacts(
  db: DatabaseSync,
  commit: string,
  /** The oldest date that is wanted from a source, or "". */
  throughOf: (source: string) => string = () => "",
): Generator<void, Facts> {
  return {
    reasons: yield* readReasons(db, commit),
    downloads: yield* readDownloads(db, commit, throughOf),
    steps: yield* readSteps(db, commit),
    joins: readJoins(db, commit),
  };
}

/** What waits for another try, said the same way as why records are refused. */
export function failuresOf({
  downloads,
  steps,
  joins,
}: Pick<Facts, "downloads" | "steps" | "joins">): Omit<Reason, "county">[] {
  return [
    ...downloads.flatMap(({ source, errors, gaveUp }) =>
      (["download", "unavailable"] as const).flatMap((kind) =>
        (kind === "download" ? errors : gaveUp).map(({ text, count }) => ({
          group: source,
          transform: "",
          kind,
          code: text ?? NO_CAUSE,
          count,
        })),
      ),
    ),
    ...joins.map(({ id, error }) => ({
      group: id,
      transform: "",
      kind: "join" as const,
      code: causeName(error) ?? NO_CAUSE,
      count: 1,
    })),
    ...steps.map(({ group, transform, status, count, error }) => ({
      group,
      transform,
      kind: status === "blocked" ? status : ("retrying" as const),
      code: causeName(error) ?? NO_CAUSE,
      count,
    })),
  ];
}
