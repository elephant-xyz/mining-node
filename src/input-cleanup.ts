import * as r from "@restatedev/restate-sdk";
import { and, eq, inArray, isNull, notInArray } from "drizzle-orm";
import type { ArtifactStore } from "./artifact-store.ts";
import { syncCountyDb, type CountyDb } from "./county-db.ts";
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

export type InputCleanupOutcomeKind =
  | "deleted"
  | "already_missing"
  | "already_deleted"
  | "retained"
  | "missing"
  | "owner_changed"
  | "backoff"
  | "retry_scheduled";

export type InputCleanupOutcome = {
  outcome: InputCleanupOutcomeKind;
  attempt?: number;
  retainedBy?: string[];
  nextRetryAt?: number;
  error?: string;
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
function readersOf(db: CountyDb | Tx, archiveId: string) {
  const readers = db
    .select({ consumerId: steps.consumerId, status: steps.status })
    .from(steps)
    .where(eq(steps.archiveId, archiveId))
    .all();
  // A pending redo waits for the next ZIP, the others may need this one.
  const redoing = db
    .select({ consumerId: redos.consumerId })
    .from(redos)
    .where(
      and(
        eq(redos.archiveId, archiveId),
        notInArray(redos.status, ["pending", "skipped"]),
      ),
    )
    .all();
  const unfinished = readers.filter(
    (s) => s.status !== "completed" && s.status !== "skipped",
  );
  const retainedBy = [...unfinished, ...redoing].map((s) => s.consumerId);
  const marked = db
    .$count(
      records,
      and(
        eq(records.archiveId, archiveId),
        eq(records.cleanupPhase, "deleting"),
      ),
    )
    .sync();
  return {
    retainedBy,
    done: marked > 0 || (readers.length > 0 && !retainedBy.length),
  };
}

/**
 * Marks an input ZIP for deletion if every reader has completed or skipped it.
 * Call it in the transaction that finishes a reader: from then on the record
 * takes no new readers, and RecordFeeder deletes the ZIP if nobody else does.
 */
export function releaseInput(tx: Tx, archiveId: string, now: number) {
  if (!readersOf(tx, archiveId).done) return false;
  tx.update(records)
    .set({ cleanupPhase: "deleting", cleanupUpdatedAt: now })
    .where(and(eq(records.archiveId, archiveId), isNull(records.cleanupPhase)))
    .run();
  return true;
}

class OwnerChanged extends Error {}

type CleanupDeps = {
  db: CountyDb;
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
 */
export function deleteInputs(
  deps: CleanupDeps,
  archiveIds: string[],
  retryMs: number,
  now: () => number,
) {
  const { db } = deps;
  const run = async () => {
    const released = db
      .select({ id: records.archiveId })
      .from(records)
      .where(
        and(
          inArray(records.archiveId, archiveIds),
          eq(records.cleanupPhase, "deleting"),
        ),
      )
      .all()
      .values();
    await syncCountyDb(db);
    // Not Promise.all: a retry must not start while deletions still run.
    const done = await Promise.allSettled(
      Array.from({ length: DELETE_CONCURRENCY }, async () => {
        for (const { id } of released)
          await deleteInput(deps, id, retryMs, now());
      }),
    );
    const failed = done.find((d) => d.status === "rejected");
    if (failed) throw failed.reason;
  };
  const cleanup = (lastCleanup.get(db.$client) ?? Promise.resolve()).then(
    run,
    run,
  );
  lastCleanup.set(db.$client, cleanup);
  return cleanup;
}

/**
 * Deletes one input ZIP that nobody needs any more, or says why it stays. Only
 * for `deleteInputs`, which makes that safe.
 */
export async function deleteInput(
  deps: CleanupDeps,
  archiveId: string,
  retryMs: number,
  now: number,
): Promise<InputCleanupOutcome> {
  const { db } = deps;
  const byId = eq(records.archiveId, archiveId);
  const record = db.select().from(records).where(byId).get();
  if (!record) return { outcome: "missing" };
  if (record.cleanupPhase === "deleted") return { outcome: "already_deleted" };
  const { retainedBy, done } = readersOf(db, archiveId);
  if (!done) return { outcome: "retained", retainedBy };
  if (record.cleanupRetryAt !== null && record.cleanupRetryAt > now)
    return { outcome: "backoff", nextRetryAt: record.cleanupRetryAt };

  const checkOwner = () =>
    deps.verify().catch(() => {
      throw new OwnerChanged("Assignment changed");
    });
  const attempt = (record.cleanupAttempt ?? 0) + 1;
  const save = (values: Partial<typeof records.$inferInsert>) =>
    db
      .update(records)
      .set({
        cleanupPhase: "deleting",
        cleanupAttempt: attempt,
        cleanupError: null,
        cleanupRetryAt: null,
        cleanupUpdatedAt: now,
        ...values,
      })
      .where(byId)
      .run();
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
    save({ cleanupPhase: "deleted", cleanupAlreadyMissing: alreadyMissing });
    return { outcome: alreadyMissing ? "already_missing" : "deleted", attempt };
  } catch (e) {
    if (e instanceof OwnerChanged) return { outcome: "owner_changed" };
    const error = errText(e);
    const nextRetryAt = now + backoff(retryMs, attempt);
    save({ cleanupError: error, cleanupRetryAt: nextRetryAt });
    return { outcome: "retry_scheduled", attempt, nextRetryAt, error };
  }
}

/** Kept for calls queued by older releases: RecordFeeder deletes inputs now. */
export const inputCleanup = r.object({
  name: "InputCleanup",
  handlers: {
    cleanup: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        _ctx: r.ObjectContext,
        _req: InputCleanupRequest,
      ): Promise<InputCleanupOutcome> => ({ outcome: "retained" }),
    ),
  },
});
