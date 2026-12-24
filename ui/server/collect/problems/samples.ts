// The records behind one reason, for the page to show on request.
import { Effect } from "effect";
import type { DatabaseSync } from "node:sqlite";
import { redact } from "../../../../src/redact.ts";
import type { Reason, Sample } from "../../../shared/contract.ts";
import { Fleet } from "../../fleet.ts";
import { consumers, NO_CODE } from "./facts.ts";
import { cause } from "./texts.ts";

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

export function* readSamples(
  db: DatabaseSync,
  commit: string,
  transform: string,
  kind: Reason["kind"],
  code: string,
): Generator<void, Sample[]> {
  // Newest first needs a look at every record of this kind: the index knows
  // when a step was created, not when it was finished.
  const page = db.prepare(
    `SELECT rowid AS id, updated_at AS at,
            coalesce(reason, '${NO_CODE}') = ? AS wanted FROM steps
     WHERE config_commit = ? AND consumer_id = ? AND status = ?
       AND next_retry_at IS NULL AND rowid > ? ORDER BY rowid LIMIT 5000`,
  );
  const status = kind === "skipped" ? "skipped" : "rejected";
  let newest: { id: number; at: number }[] = [];
  for (const consumer of consumers(db, commit)) {
    if (!consumer.endsWith(`:${transform}`)) continue;
    for (let last = 0; ;) {
      const rows = page.all(code, commit, consumer, status, last) as {
        id: number;
        at: number;
        wanted: number;
      }[];
      yield;
      newest = [...newest, ...rows.filter((r) => r.wanted)]
        .toSorted((a, b) => b.at - a.at)
        .slice(0, LIMIT);
      if (rows.length < 5000) break;
      last = rows.at(-1)!.id;
    }
  }
  const one = db.prepare(
    `SELECT record_key AS key, row, source_id AS source, last_error AS error
     FROM steps JOIN records USING (archive_id) WHERE steps.rowid = ?`,
  );
  return newest.flatMap(({ id, at }) => {
    const row = one.get(id) as
      | { key: string; row: string; source: string | null; error: string }
      | undefined;
    return row
      ? {
          record: recordName(row.key, row.row),
          source: row.source,
          at,
          error: cause(row.error && redact(row.error)),
        }
      : [];
  });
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

export const samples = Effect.fn("samples")(function* (
  county: string,
  transformId: string,
  kind: Reason["kind"],
  code: string,
) {
  const fleet = yield* Fleet;
  const { counties } = yield* fleet.settings;
  const info = counties.find((c) => c.name === county);
  const db = info && (yield* fleet.db(info));
  const commit = info && (yield* fleet.commit(info));
  if (!db || !commit) return [];
  return yield* politely(readSamples(db, commit, transformId, kind, code));
});
