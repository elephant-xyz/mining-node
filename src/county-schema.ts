import { sql } from "drizzle-orm";
import {
  index,
  integer,
  primaryKey,
  sqliteTable,
  text,
  uniqueIndex,
} from "drizzle-orm/sqlite-core";
import type { AssemblyJobState } from "./dataset-assembler.ts";
import type {
  AssemblyStatus,
  ConsumerStatus,
  InputArchiveCleanupPhase,
  PlannedTransformTarget,
} from "./input-state.ts";
import type { ValidatedOutputLineage } from "./publication-handoff.ts";
import type { SourceProgress } from "./source-worker.ts";

// One database per county. ZIPs stay on disk; these tables say what exists,
// what was done with it and what is left. After editing this file run
// `npm run db:generate` and commit the result. A release may only add tables,
// columns and indexes: the previous release must still run on this database.

/** Exactly one row: the county this database belongs to. */
export const county = sqliteTable("county", {
  fips: text().primaryKey(),
  state: text().notNull(),
  county: text().notNull(),
  scriptCounty: text("script_county").notNull(),
  /** Set once the old progress has been copied and checked. */
  migratedAt: integer("migrated_at"),
  /** The config version being adopted. Work for any other must do nothing. */
  configCommit: text("config_commit"),
});

/** Where each source's download stands, per config version. */
export const sources = sqliteTable(
  "sources",
  {
    sourceId: text("source_id").notNull(),
    configCommit: text("config_commit").notNull(),
    progress: text({ mode: "json" }).$type<SourceProgress>().notNull(),
  },
  (t) => [primaryKey({ columns: [t.sourceId, t.configCommit] })],
);

/** Rows still to be fetched. A fetched row moves to `records`. */
export const requests = sqliteTable(
  "requests",
  {
    sourceId: text("source_id").notNull(),
    configCommit: text("config_commit").notNull(),
    runId: text("run_id").notNull(),
    recordIndex: integer("record_index").notNull(),
    recordKey: text("record_key").notNull(),
    row: text().notNull(),
    attempts: integer().notNull().default(0),
    nextRetryAt: integer("next_retry_at"),
    lastError: text("last_error"),
    /** Nothing waits for it any more, see src/give-up.ts. */
    gaveUpAt: integer("gave_up_at"),
    /** Set to fetch this existing record again, see src/catch-up.ts. */
    archiveId: text("archive_id"),
  },
  (t) => [
    primaryKey({
      columns: [t.sourceId, t.configCommit, t.runId, t.recordIndex],
    }),
    uniqueIndex("requests_archive")
      .on(t.archiveId)
      .where(sql`${t.archiveId} IS NOT NULL`),
    uniqueIndex("requests_catch_up")
      .on(t.recordIndex)
      .where(sql`${t.archiveId} IS NOT NULL`),
    // New rows have no retry time, which sorts them before every retry.
    index("requests_next").on(
      t.sourceId,
      t.configCommit,
      t.runId,
      t.nextRetryAt,
      t.recordIndex,
    ),
    index("requests_given_up")
      .on(t.sourceId, t.configCommit, t.nextRetryAt)
      .where(sql`${t.gaveUpAt} IS NOT NULL`),
  ],
);

/** Every input ZIP: fetched from a source, or assembled from several. */
export const records = sqliteTable(
  "records",
  {
    archiveId: text("archive_id").primaryKey(),
    kind: text().$type<"source" | "assembled">().notNull(),
    configCommit: text("config_commit").notNull(),
    sourceId: text("source_id"),
    datasetId: text("dataset_id"),
    runId: text("run_id").notNull(),
    recordIndex: integer("record_index"),
    recordKey: text("record_key").notNull(),
    row: text(),
    location: text().notNull(),
    sha256: text().notNull(),
    bytes: integer().notNull(),
    registeredAt: integer("registered_at").notNull(),
    /** Finished workflow runs, so a retry gets a fresh workflow key. */
    runs: integer().notNull().default(0),
    /** Config version of the latest download, if its place names another. */
    fetchedCommit: text("fetched_commit"),
    cleanupPhase:
      text("cleanup_phase").$type<
        Extract<InputArchiveCleanupPhase, "deleting" | "deleted">
      >(),
    cleanupAttempt: integer("cleanup_attempt"),
    cleanupAlreadyMissing: integer("cleanup_already_missing", {
      mode: "boolean",
    }),
    cleanupError: text("cleanup_error"),
    cleanupRetryAt: integer("cleanup_retry_at"),
    cleanupUpdatedAt: integer("cleanup_updated_at"),
  },
  (t) => [
    index("records_source").on(t.sourceId, t.configCommit, t.recordKey),
    index("records_run").on(t.sourceId, t.configCommit, t.runId),
    index("records_delivery").on(
      t.sourceId,
      t.configCommit,
      t.registeredAt,
      t.archiveId,
    ),
    index("records_dataset").on(t.datasetId, t.configCommit, t.recordKey),
    index("records_cleanup")
      .on(t.cleanupRetryAt)
      .where(sql`${t.cleanupPhase} = 'deleting'`),
  ],
);

/** What each record still has to go through: one row per planned reader. */
export const steps = sqliteTable(
  "steps",
  {
    archiveId: text("archive_id").notNull(),
    /** Copied from the record so counts for one version need no join. */
    configCommit: text("config_commit").notNull(),
    consumerId: text("consumer_id").notNull(),
    kind: text().$type<"transform" | "assemble">().notNull(),
    datasetId: text("dataset_id").notNull(),
    transformId: text("transform_id"),
    publicationGroup: text("publication_group"),
    assembler: text(),
    status: text().$type<ConsumerStatus>().notNull(),
    attempts: integer().notNull(),
    unknownAttempts: integer("unknown_attempts"),
    reason: text(),
    lastError: text("last_error"),
    retryAttempt: integer("retry_attempt"),
    nextRetryAt: integer("next_retry_at"),
    reprocessCount: integer("reprocess_count"),
    reprocessedAt: integer("reprocessed_at"),
    updatedAt: integer("updated_at").notNull(),
    completedAt: integer("completed_at"),
    /** Config version that finished this step, if not `configCommit`. */
    madeCommit: text("made_commit"),
  },
  (t) => [
    primaryKey({ columns: [t.archiveId, t.consumerId] }),
    index("steps_progress").on(
      t.configCommit,
      t.consumerId,
      t.status,
      t.nextRetryAt,
    ),
    // Without the status column SQLite would use steps_progress instead.
    index("steps_new")
      .on(t.configCommit, t.consumerId, t.status)
      .where(
        sql`${t.status} = 'ready' AND (${t.attempts} = 0 OR ${t.reprocessedAt} = ${t.updatedAt})`,
      ),
  ],
);

/**
 * Finished steps an operator wants made again, see src/record-redo.ts. The
 * step itself stays finished until its new result replaces the old one.
 * A row goes away once that happens; what could not be redone stays here.
 */
export const redos = sqliteTable(
  "redos",
  {
    archiveId: text("archive_id").notNull(),
    consumerId: text("consumer_id").notNull(),
    /** Pending: waits until the record has been downloaded again. */
    status: text()
      .$type<Exclude<ConsumerStatus, "running" | "completed">>()
      .notNull(),
    attempts: integer().notNull().default(0),
    unknownAttempts: integer("unknown_attempts"),
    reason: text(),
    lastError: text("last_error"),
    retryAttempt: integer("retry_attempt"),
    nextRetryAt: integer("next_retry_at"),
    updatedAt: integer("updated_at").notNull(),
  },
  (t) => [
    primaryKey({ columns: [t.archiveId, t.consumerId] }),
    index("redos_progress").on(t.consumerId, t.status, t.nextRetryAt),
  ],
);

/** Joined datasets wait here until every source has delivered. */
export const datasets = sqliteTable(
  "datasets",
  {
    datasetId: text("dataset_id").notNull(),
    configCommit: text("config_commit").notNull(),
    sources: text({ mode: "json" }).$type<string[]>().notNull(),
    transforms: text({ mode: "json" })
      .$type<PlannedTransformTarget[]>()
      .notNull(),
    /** Completion time per finished source. */
    completedSources: text("completed_sources", { mode: "json" })
      .$type<Record<string, number>>()
      .notNull(),
    assembler: text(),
    status: text().$type<AssemblyStatus>(),
    attempts: integer(),
    lastError: text("last_error"),
    snapshotCounts: text("snapshot_counts", { mode: "json" }).$type<
      Record<string, number>
    >(),
    updatedAt: integer("updated_at"),
    completedAt: integer("completed_at"),
    job: text({ mode: "json" }).$type<AssemblyJobState>(),
  },
  (t) => [primaryKey({ columns: [t.datasetId, t.configCommit] })],
);

/** Validated outputs, in the order they are listed for the publisher. */
export const publications = sqliteTable(
  "publications",
  {
    workId: text("work_id").primaryKey(),
    slotId: text("slot_id").notNull(),
    publicationGroup: text("publication_group").notNull(),
    /** The version that made this output: part of its id, never changed. */
    configCommit: text("config_commit").notNull(),
    /** The version it counts for now, see src/config-change.ts. */
    listedUnder: text("listed_under").notNull(),
    /** From 0 without gaps per group and `listedUnder`. */
    position: integer().notNull(),
    datasetId: text("dataset_id").notNull(),
    transformId: text("transform_id").notNull(),
    scriptPath: text("script_path").notNull(),
    scriptSha256: text("script_sha256").notNull(),
    location: text().notNull(),
    sha256: text().notNull(),
    bytes: integer().notNull(),
    lineage: text({ mode: "json" }).$type<ValidatedOutputLineage>().notNull(),
    owner: text().notNull(),
    generation: integer().notNull(),
    cliVersion: text("cli_version").notNull(),
    recordedAt: integer("recorded_at").notNull(),
  },
  (t) => [
    uniqueIndex("publications_order").on(
      t.publicationGroup,
      t.listedUnder,
      t.position,
    ),
    index("publications_slot").on(t.slotId),
    index("publications_redone")
      .on(t.publicationGroup, t.listedUnder, t.position)
      .where(sql`${t.lineage} ->> 'redoRun' IS NOT NULL`),
  ],
);
