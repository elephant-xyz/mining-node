// What a county's database says about failures. Read in short statements: the
// caller lets other work run at every `yield`.
import type { DatabaseSync } from "node:sqlite";
import type { Reason } from "../../../shared/contract.ts";
import { cause, commonest } from "./texts.ts";

export type Facts = {
  reasons: Omit<Reason, "county">[];
  /** Downloads that failed at least once, by source. */
  downloads: {
    source: string;
    /** Dates or lists with such downloads. */
    runs: number;
    /** Failed at least PATIENCE times. */
    stubborn: number;
    error: string | null;
  }[];
  /** Transforms that are tried again, or held up by one record. */
  steps: {
    group: string;
    transform: string;
    status: "failed" | "blocked";
    count: number;
    error: string | null;
    retryAt: number | null;
  }[];
  joins: { id: string; error: string | null; retryAt: number | null }[];
};

const PAGE = 2000;
/** Failures of one download: half an hour of trying. */
export const PATIENCE = 5;
const CODES = 200;
const REST = "Other reasons";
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
        for (const { code: own, transform, group, n, last: id } of rows) {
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

function* readDownloads(
  db: DatabaseSync,
  commit: string,
  throughOf: (source: string) => string,
): Generator<void, Facts["downloads"]> {
  const sources = db
    .prepare("SELECT source_id AS id FROM sources WHERE config_commit = ?")
    .all(commit) as { id: string }[];
  const nextRun = db.prepare(
    "SELECT min(run_id) AS id FROM requests WHERE source_id = ? AND config_commit = ? AND run_id > ?",
  );
  // ponytail: looks at 10,000 failures of a run at most, enough to call it one.
  const count = db.prepare(
    `SELECT count(*) AS n, sum(attempts >= ${PATIENCE}) AS stubborn
     FROM (SELECT attempts FROM requests WHERE source_id = ? AND config_commit = ?
             AND run_id = ? AND next_retry_at IS NOT NULL
           ORDER BY next_retry_at DESC LIMIT 10000)`,
  );
  const errors = db.prepare(
    `SELECT last_error AS error FROM requests WHERE source_id = ? AND config_commit = ?
       AND run_id = ? AND next_retry_at IS NOT NULL ORDER BY next_retry_at DESC LIMIT 50`,
  );
  const found: Facts["downloads"] = [];
  for (const { id: source } of sources) {
    const one = { source, runs: 0, stubborn: 0 };
    const texts: (string | null)[] = [];
    for (let run = ""; ;) {
      const next = nextRun.get(source, commit, run) as { id: string | null };
      yield;
      if (next.id === null) break;
      run = next.id;
      // Old records whose file is fetched again for a new reader.
      if (run === "catch-up") continue;
      // A date before the end of the walk: the node leaves it alone.
      if (run < throughOf(source) && run.includes("-backfill-")) continue;
      const { n, stubborn } = count.get(source, commit, run) as {
        n: number;
        stubborn: number | null;
      };
      if (!n) continue;
      one.runs++;
      one.stubborn += stubborn ?? 0;
      if (texts.length < 500)
        for (const { error } of errors.all(source, commit, run))
          texts.push(cause(error as string | null));
    }
    if (one.runs) found.push({ ...one, error: commonest(texts) });
  }
  return found;
}

function* readSteps(
  db: DatabaseSync,
  commit: string,
): Generator<void, Facts["steps"]> {
  const where = "config_commit = ? AND consumer_id = ? AND status = ?";
  const count = db.prepare(
    `SELECT count(*) AS n, min(next_retry_at) AS at FROM steps WHERE ${where}`,
  );
  const some = db.prepare(
    `SELECT publication_group AS "group", transform_id AS transform, last_error AS error
     FROM steps WHERE ${where} LIMIT 200`,
  );
  const found: Facts["steps"] = [];
  for (const consumer of consumers(db, commit))
    for (const status of ["failed", "blocked"] as const) {
      const { n, at } = count.get(commit, consumer, status) as {
        n: number;
        at: number | null;
      };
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
        retryAt: at,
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
