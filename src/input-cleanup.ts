import * as r from "@restatedev/restate-sdk";
import { and, eq, inArray, isNull, lte, notInArray, or } from "drizzle-orm";
import type { ArtifactStore } from "./artifact-store.ts";
import { syncCountyDb, type CountyDb } from "./county-db.ts";
import type { CountyJob } from "./county-jobs.ts";
import { records, redos, steps } from "./county-schema.ts";
import { backoff, errText } from "./dataset-dispatch.ts";
import {
  expectedArchiveIdentity,
  storedCommit,
  type StorageArchiveRef,
} from "./input-state.ts";

export type InputCleanupRequest = {
  countyName: string;
  owner: string;
  generation: number;
  verificationSubset?: string;
  configCommit: string;
  archiveId: string;
  expectedLocation: string;
  expectedSha256: string;
  expectedBytes: number;
  retryMs: number;
};

export type Tx = Parameters<Parameters<CountyDb["transaction"]>[0]>[0];

export const archiveRef = ({
  location,
  sha256,
  bytes,
}: typeof records.$inferSelect): StorageArchiveRef => ({
  kind: "storage",
  location,
  sha256,
  bytes,
});

/**
 * A ZIP without any known reader stays: nothing proves it was used. One that is
 * marked goes even if a new config version added a reader since: that reader
 * waits for the record to be fetched again, which needs the old ZIP gone.
 */
function isRead(tx: Tx, archiveId: string) {
  const readers = tx
    .select({ status: steps.status })
    .from(steps)
    .where(eq(steps.archiveId, archiveId))
    .all();
  // A pending redo waits for the next ZIP, the others may need this one.
  const redoing = tx
    .$count(
      redos,
      and(
        eq(redos.archiveId, archiveId),
        notInArray(redos.status, ["pending", "skipped"]),
      ),
    )
    .sync();
  const marked = tx
    .$count(
      records,
      and(
        eq(records.archiveId, archiveId),
        eq(records.cleanupPhase, "deleting"),
      ),
    )
    .sync();
  return (
    marked > 0 ||
    (readers.length > 0 &&
      !redoing &&
      readers.every((s) => s.status === "completed" || s.status === "skipped"))
  );
}

/**
 * Marks an input ZIP for deletion if every reader has completed or skipped it.
 * Call it in the transaction that finishes a reader: from then on the record
 * takes no new readers, and RecordFeeder deletes the ZIP if nobody else does.
 */
export function releaseInput(tx: Tx, archiveId: string, now: number) {
  if (!isRead(tx, archiveId)) return false;
  tx.update(records)
    .set({ cleanupPhase: "deleting", cleanupUpdatedAt: now })
    .where(and(eq(records.archiveId, archiveId), isNull(records.cleanupPhase)))
    .run();
  return true;
}

type Deletion = { archiveId: string; attempt: number } & (
  | { alreadyMissing: boolean }
  | { error: string }
);

/** Those of the inputs that were released and may be tried now. */
export const releasedInputs = (
  db: CountyDb,
  archiveIds: string[],
  now: number,
) =>
  db
    .select()
    .from(records)
    .where(
      and(
        inArray(records.archiveId, archiveIds),
        eq(records.cleanupPhase, "deleting"),
        or(isNull(records.cleanupRetryAt), lte(records.cleanupRetryAt, now)),
      ),
    )
    .all();

export const saveDeletions = (
  db: CountyDb,
  deletions: Deletion[],
  retryMs: number,
  now: number,
) =>
  db.transaction(
    (tx) => {
      for (const { archiveId, attempt, ...result } of deletions)
        tx.update(records)
          .set({
            cleanupAttempt: attempt,
            cleanupUpdatedAt: now,
            ...("error" in result
              ? {
                  cleanupError: result.error,
                  cleanupRetryAt: now + backoff(retryMs, attempt),
                }
              : {
                  cleanupPhase: "deleted" as const,
                  cleanupAlreadyMissing: result.alreadyMissing,
                  cleanupError: null,
                  cleanupRetryAt: null,
                }),
          })
          .where(
            and(
              eq(records.archiveId, archiveId),
              eq(records.cleanupPhase, "deleting"),
            ),
          )
          .run();
    },
    { behavior: "immediate" },
  );

class OwnerChanged extends Error {}

type CleanupDeps = {
  db: CountyDb;
  job: CountyJob;
  fips: string;
  artifacts: ArtifactStore;
  /** Throws when this node no longer owns the county. */
  verify: () => Promise<void>;
};

const DELETE_CONCURRENCY = 16;
const lastCleanup = new WeakMap<object, Promise<void>>();

/**
 * Syncs the county database, then deletes those of the inputs that were
 * released before the sync. One call at a time for a county: a ZIP that another
 * one deletes can be fetched and released again, which this sync would miss.
 * If the node stops before the results are saved, the next call finds the ZIPs
 * missing.
 */
export function deleteInputs(
  deps: CleanupDeps,
  archiveIds: string[],
  retryMs: number,
  now: () => number,
) {
  const { db, job, fips } = deps;
  const run = async () => {
    const released = (
      await job("releasedInputs", fips, archiveIds, now())
    ).values();
    await syncCountyDb(db);
    const deletions: Deletion[] = [];
    await Promise.all(
      Array.from({ length: DELETE_CONCURRENCY }, async () => {
        for (const record of released) {
          const deletion = await deleteInput(deps, record);
          if (deletion) deletions.push(deletion);
        }
      }),
    );
    if (deletions.length)
      await job("saveDeletions", fips, deletions, retryMs, now());
  };
  const cleanup = (lastCleanup.get(db.$client) ?? Promise.resolve()).then(
    run,
    run,
  );
  lastCleanup.set(db.$client, cleanup);
  return cleanup;
}

/** Deletes one input ZIP, unless the county has another owner by now. */
async function deleteInput(
  deps: CleanupDeps,
  record: typeof records.$inferSelect,
): Promise<Deletion | undefined> {
  const { archiveId } = record;
  const checkOwner = () =>
    deps.verify().catch(() => {
      throw new OwnerChanged("Assignment changed");
    });
  const attempt = (record.cleanupAttempt ?? 0) + 1;
  try {
    await checkOwner();
    const { expectedKey, expectedLocation } = expectedArchiveIdentity({
      kind: record.kind,
      county: { fips: deps.fips },
      configCommit: storedCommit(record.location),
      sourceId: record.sourceId ?? undefined,
      datasetId: record.datasetId ?? undefined,
      runId: record.runId,
      recordIndex: record.recordIndex ?? undefined,
      recordKey: record.recordKey,
    });
    if (expectedKey !== archiveId)
      throw Error("Input archive identity mismatch: " + archiveId);
    const { alreadyMissing } = await deps.artifacts.deleteInputArchive(
      archiveRef(record),
      expectedLocation,
      checkOwner,
    );
    return { archiveId, attempt, alreadyMissing };
  } catch (e) {
    if (e instanceof OwnerChanged) return;
    return { archiveId, attempt, error: errText(e) };
  }
}

/** Kept for calls queued by older releases: RecordFeeder deletes inputs now. */
export const inputCleanup = r.object({
  name: "InputCleanup",
  handlers: {
    cleanup: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (_ctx: r.ObjectContext, _req: InputCleanupRequest) => ({
        outcome: "retained" as const,
      }),
    ),
  },
});
