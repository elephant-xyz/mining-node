// Fetches records again whose input ZIP was cleaned up, into the same record.
// Whoever needs the ZIP leaves a pending step on the record and calls
// updateCatchUp. The source worker fetches these requests after everything it
// has never fetched, and once the ZIP is back only the waiting steps run.
import {
  and,
  eq,
  exists,
  inArray,
  isNotNull,
  max,
  not,
  or,
  sql,
  type SQLWrapper,
} from "drizzle-orm";
import type { CountyDb } from "./county-db.ts";
import { records, redos, requests, steps } from "./county-schema.ts";
import {
  storedCommit,
  type SourceArtifactParams,
  type StorageArchiveRef,
} from "./input-state.ts";

export type Tx = Parameters<Parameters<CountyDb["transaction"]>[0]>[0];

/** The run that holds a source's catch-up requests. */
export const CATCH_UP_RUN = "catch-up";

/** For use in a query with thousands of values, more than it may have parameters. */
export const oneOf = (column: SQLWrapper, values: string[]) =>
  inArray(
    column,
    sql`(SELECT value FROM json_each(${JSON.stringify(values)}))`,
  );

/**
 * Brings the open catch-up requests of these records in line with their steps:
 * adds the ones a pending step waits for, drops the ones nobody waits for.
 */
export function updateCatchUp(
  tx: Tx,
  configCommit: string,
  archiveIds: string[],
) {
  const isAwaited = (archiveId: SQLWrapper) =>
    or(
      exists(
        tx
          .select({ one: sql`1` })
          .from(redos)
          .where(
            and(eq(redos.archiveId, archiveId), eq(redos.status, "pending")),
          ),
      ),
      exists(
        tx
          .select({ one: sql`1` })
          .from(steps)
          .where(
            and(
              eq(steps.archiveId, archiveId),
              // The + keeps SQLite off steps_progress: it would read all the
              // steps of this version for every record.
              sql`+${steps.configCommit} = ${configCommit}`,
              eq(steps.status, "pending"),
            ),
          ),
      ),
    )!;
  tx.delete(requests)
    .where(
      and(
        oneOf(requests.archiveId, archiveIds),
        not(isAwaited(requests.archiveId)),
      ),
    )
    .run();
  // Numbered across all versions, so that a config change can move them.
  const last = tx
    .select({ index: max(requests.recordIndex) })
    .from(requests)
    .where(isNotNull(requests.archiveId))
    .get()?.index;
  tx.run(sql`
    INSERT INTO requests (source_id, config_commit, run_id, record_index, record_key, row, archive_id)
    SELECT source_id, ${configCommit}, ${CATCH_UP_RUN}, ${last ?? 0} + row_number() OVER (), record_key, row, archive_id
    FROM ${records}
    WHERE ${oneOf(records.archiveId, archiveIds)} AND ${records.kind} = 'source'
      AND ${records.cleanupPhase} IS NOT NULL AND ${isAwaited(records.archiveId)}
    ON CONFLICT (archive_id) WHERE archive_id IS NOT NULL DO NOTHING`);
}

/** Limits catch-up requests to those whose old ZIP is out of the way. */
export const oldZipDeleted = (db: CountyDb) =>
  exists(
    db
      .select({ one: sql`1` })
      .from(records)
      .where(
        and(
          eq(records.archiveId, requests.archiveId),
          eq(records.cleanupPhase, "deleted"),
        ),
      ),
  );

function readDeleted(db: CountyDb | Tx, archiveId: string) {
  const record = db
    .select()
    .from(records)
    .where(eq(records.archiveId, archiveId))
    .get();
  // Storing the new ZIP would clash with the old one, or be deleted with it.
  if (record?.cleanupPhase !== "deleted")
    throw Error(`The old ZIP of ${archiveId} is not deleted yet`);
  return record;
}

/** Where the new ZIP of a record goes: the place of the deleted one. */
export function catchUpTarget(
  db: CountyDb,
  fips: string,
  archiveId: string,
): SourceArtifactParams {
  const { sourceId, runId, recordIndex, location } = readDeleted(db, archiveId);
  return {
    fips,
    configCommit: storedCommit(location),
    sourceId: sourceId!,
    runId,
    recordIndex: recordIndex!,
  };
}

/** Ends a catch-up request: the record has a ZIP again, its waiting steps can run. */
export function storeCatchUp(
  tx: Tx,
  archiveId: string,
  { location, sha256, bytes }: StorageArchiveRef,
  now: number,
) {
  if (readDeleted(tx, archiveId).location !== location)
    throw Error(`The new ZIP of ${archiveId} is in another place`);
  tx.update(records)
    .set({
      sha256,
      bytes,
      fetchedCommit: sql`${records.configCommit}`,
      // A transform that still works on the old ZIP must not count for this one.
      runs: sql`${records.runs} + 1`,
      cleanupPhase: null,
      cleanupAttempt: null,
      cleanupAlreadyMissing: null,
      cleanupError: null,
      cleanupRetryAt: null,
      cleanupUpdatedAt: null,
    })
    .where(eq(records.archiveId, archiveId))
    .run();
  // Joins read their inputs once the source is complete, so theirs stay pending.
  tx.update(steps)
    .set({ status: "ready", updatedAt: now })
    .where(
      and(
        eq(steps.archiveId, archiveId),
        eq(steps.kind, "transform"),
        eq(steps.status, "pending"),
      ),
    )
    .run();
  tx.update(redos)
    .set({ status: "ready", updatedAt: now })
    .where(and(eq(redos.archiveId, archiveId), eq(redos.status, "pending")))
    .run();
  tx.delete(requests).where(eq(requests.archiveId, archiveId)).run();
}
