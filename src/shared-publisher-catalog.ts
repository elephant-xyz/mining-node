import { rmSync } from "node:fs";
import { createHash } from "node:crypto";
import { lstat, mkdir, stat } from "node:fs/promises";
import { join } from "node:path";
import { DatabaseSync, type SQLInputValue } from "node:sqlite";
import {
  isMainThread,
  parentPort,
  Worker,
  workerData,
} from "node:worker_threads";
import { drizzle } from "drizzle-orm/node-sqlite";
import {
  ArtifactIntegrityError,
  MissingArtifact,
  retireAdoptedZip,
} from "./artifact-store.ts";
import { answerOf, DURABLE, rowsAside } from "./county-db.ts";
import type { CountyPlan } from "./county-plan.ts";
import type { CanonicalCounty } from "./input-state.ts";
import { Blocked, NoSpace } from "./mortgage-publish.ts";
import type { ValidatedOutputRecord } from "./publication-handoff.ts";
import { isPlannedProducer, readOutputs } from "./publication-list.ts";
import {
  gatherZips,
  keepDamaged,
  MATERIALIZE_CONCURRENCY,
  retireZip,
  verifySlotBinding,
  zipStore,
  type GatherInput,
  type PublicationZips,
} from "./publication-zips.ts";

export type CatalogWork = Omit<ValidatedOutputRecord, "owner" | "generation">;

export type CatalogLegacyRecord = {
  sha256: string;
  bytes: number;
};

export type CatalogPendingMeta = {
  pr: string;
  cid: string;
  snapshotHash: string;
  configCommit?: string;
  // The whole publication, with inherited records and earlier config versions.
  slotCount: number;
  changedCount: number;
  proposedAt: number;
};

export type CatalogLastMeta = {
  pr?: string;
  cid: string;
  snapshotHash: string;
  configCommit?: string;
  slotCount: number;
  publishedAt: number;
};

export type CatalogLegacyAdoption = {
  checked: boolean;
  adopted?: {
    sourceWorkDir: string;
    recordCount: number;
    adoptedAt: number;
  };
};

export type CatalogRetainedWork = CatalogWork & {
  states: ("staged" | "pending" | "published")[];
};

export type CatalogRetainedPage = {
  items: CatalogRetainedWork[];
  nextOffset: number | null;
  total: number;
};

export type CatalogMeta = {
  activePin?: string;
  pinCursor: number;
  ingestedWorks: number;
  activeSlots: number;
  legacyAdoption?: CatalogLegacyAdoption;
  pending?: CatalogPendingMeta;
  last?: CatalogLastMeta;
};

// Only records this node mined under the active pin, each counted once.
export type CatalogMinedCounts = {
  records: number;
  // Those whose current output is in the open or the merged proposal. While a
  // redone output waits for the next one, the output it replaces counts.
  published: number;
  // How many outputs of the pin these counts cover.
  pinCursor: number;
};

export type CatalogSnapshotSummary = {
  slotCount: number;
  totalRecords: number;
  changedCount: number;
  snapshotHash: string;
};

export type AttemptMeta = {
  cid: string;
  snapshotHash: string;
  configCommit?: string;
  slotCount: number;
  changedCount: number;
};

const CURRENT =
  "COALESCE(s.staged_work_id, s.pending_work_id, s.published_work_id)";
const REPLACED = `s.published_work_id <> ${CURRENT}`;

/**
 * Which inputs: all, those the next CAR takes, the others, the published, or
 * the published that have a newer version.
 */
export type InputMode =
  | "effective"
  | "changes"
  | "unchanged"
  | "published"
  | "replaced";

/** The CAR that holds every record taken so far. The next one starts from it. */
export type NewestCar = {
  cid: string;
  records: number;
  /** The group on Atlas that the first of these CARs started from. */
  atlasCid: string | null;
  uploadStarted: number;
};

export type ExpectedCatalogProgress = {
  legacyChecked?: boolean;
  activePin?: string;
  pinCursor?: number;
  ingestedWorks?: number;
  pendingPr?: string;
  hasLast?: boolean;
  publishedSlots?: number;
  legacyRecords?: number;
  allowClearedPending?: boolean;
};

type SlotColumn = "published_work_id" | "pending_work_id" | "staged_work_id";

type CatalogOp =
  | { kind: "switch-pin"; targetPin: string; keepCursor?: boolean }
  | { kind: "clear-pending" }
  | {
      kind: "promote-pending";
      phase: 1 | 2 | 3;
      pr?: string;
      publishedAt: number;
      keepAttemptCid?: string;
    }
  | {
      kind: "promote-attempt";
      phase: 1 | 2 | 3;
      cid: string;
      pr?: string;
      publishedAt: number;
      afterSlot?: string;
      keepAttemptCid?: string;
    }
  | {
      kind: "commit-attempt-pending";
      phase: 1 | 2 | 3;
      cid: string;
      pr: string;
      proposedAt: number;
      afterSlot?: string;
    }
  | {
      kind: "snapshot-attempt";
      /** Without a count, that of the listed records is taken. */
      meta: Omit<AttemptMeta, "slotCount"> & { slotCount: number | null };
      createdAt: number;
      /** The attempt whose records are in this CAR too. */
      inherit?: string;
      afterSlot?: string;
    }
  | {
      kind: "update-pending-effective";
      snapshotHash: string;
      slotCount: number;
      changedCount: number;
      afterSlot?: string;
    }
  | {
      kind: "recover-published-effective";
      cid: string;
      pr?: string;
      snapshotHash: string;
      configCommit?: string;
      slotCount: number;
      publishedAt: number;
      afterSlot?: string;
    };

type MetaRow = {
  active_pin: string | null;
  pin_cursor: number;
  ingested_works: number;
  active_slots: number;
  legacy_adoption_json: string | null;
  pending_json: string | null;
  last_json: string | null;
  op_json: string | null;
};

const SCHEMA_VERSION = 1;
// The newest CAR has replaced its ZIPs. Versions that build from the ZIPs know
// only version 1, so they refuse this catalog instead of publishing the rest.
export const NEWEST_CAR_VERSION = 2;
// A pass changes much of the catalog, more than the default cache of 2 MB holds.
// Moving the log into the file less often does not change what a commit syncs.
const BULK = "PRAGMA cache_size = -65536; PRAGMA wal_autocheckpoint = 10000;";
const READ_CHUNK_SIZE = 5000;
const RETIRE_CHUNK_SIZE = 500;
export const INGEST_PAGE_SIZE = 1000;
const MUTATE_CHUNK_SIZE = 2000;
const COUNT_CHUNK_SIZE = 20_000;
const MAX_RETAINED_ATTEMPTS = 5;

const yieldEventLoop = () =>
  new Promise<void>((resolve) => setImmediate(resolve));

async function runBounded<T>(
  items: readonly T[],
  concurrency: number,
  fn: (item: T) => Promise<void>,
): Promise<void> {
  for (let i = 0; i < items.length; i += concurrency) {
    const settled = await Promise.allSettled(
      items.slice(i, i + concurrency).map(async (item) => fn(item)),
    );
    const failed = settled.find((s) => s.status === "rejected");
    if (failed) throw failed.reason;
  }
}

/** A catalog of 0.1.655 to 0.1.663 can also have `reading`, `read` or `kept`. */
type YearState = "failed" | "dropping" | "dropped";

export type PackagedYear = {
  year: string;
  root: string;
  records: number;
  /** When a list first had this package of the year. */
  since: number;
  mark?: { root: string; state: YearState; at: number };
};

const hasTable = (db: DatabaseSync, name: string) =>
  Boolean(db.prepare("SELECT 1 FROM sqlite_master WHERE name = ?").get(name));

const missingYearsIn = (db: DatabaseSync) =>
  hasTable(db, "dropped_years")
    ? db
        .prepare(
          "SELECT year FROM dropped_years WHERE missing = 1 ORDER BY year",
        )
        .all()
        .map((row) => String(row.year))
    : [];

/** The same as `missingYears`, for a reader that opens no catalog. */
export async function readMissingYears(work: string): Promise<string[]> {
  const path = catalogDbPath(work);
  if (!(await lstat(path).catch(() => null))) return [];
  const db = new DatabaseSync(path, { readOnly: true });
  try {
    db.exec("PRAGMA busy_timeout = 5000");
    return missingYearsIn(db);
  } finally {
    db.close();
  }
}

export function catalogDbPath(work: string): string {
  return join(work, "catalog.sqlite");
}

export function hasExpectedProgress(
  expected?: ExpectedCatalogProgress,
): boolean {
  if (!expected) return false;
  return Boolean(
    expected.legacyChecked ||
    expected.activePin !== undefined ||
    (expected.pinCursor ?? 0) > 0 ||
    (expected.ingestedWorks ?? 0) > 0 ||
    expected.pendingPr ||
    expected.hasLast ||
    (expected.publishedSlots ?? 0) > 0 ||
    (expected.legacyRecords ?? 0) > 0,
  );
}

function isCorruptionError(e: unknown): boolean {
  const err = e as { code?: string; errcode?: number; message?: string };
  if (err?.code !== "ERR_SQLITE_ERROR") return false;
  // SQLITE_CORRUPT (11), SQLITE_FORMAT (24), SQLITE_NOTADB (26)
  if (err.errcode === 11 || err.errcode === 24 || err.errcode === 26)
    return true;
  return /malformed|not a database|corrupt/i.test(err.message ?? "");
}

function wrapSqliteError(e: unknown): never {
  if (e instanceof Blocked) throw e;
  if (isCorruptionError(e))
    throw new Blocked(
      `Publisher catalog is corrupted: ${e instanceof Error ? e.message : String(e)}`,
    );
  throw e;
}

const SCHEMA_SQL = `
  CREATE TABLE IF NOT EXISTS meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    schema_version INTEGER NOT NULL,
    active_pin TEXT,
    pin_cursor INTEGER NOT NULL DEFAULT 0,
    ingested_works INTEGER NOT NULL DEFAULT 0,
    active_slots INTEGER NOT NULL DEFAULT 0,
    legacy_adoption_json TEXT,
    pending_json TEXT,
    last_json TEXT,
    op_json TEXT
  );

  CREATE TABLE IF NOT EXISTS works (
    work_id TEXT PRIMARY KEY,
    archive_sha256 TEXT NOT NULL,
    archive_bytes INTEGER NOT NULL,
    record_json TEXT NOT NULL
  );

  CREATE TABLE IF NOT EXISTS slots (
    slot_id TEXT PRIMARY KEY,
    published_work_id TEXT,
    pending_work_id TEXT,
    staged_work_id TEXT
  ) WITHOUT ROWID;

  CREATE INDEX IF NOT EXISTS idx_slots_published_work
    ON slots(published_work_id) WHERE published_work_id IS NOT NULL;
  CREATE INDEX IF NOT EXISTS idx_slots_pending_work
    ON slots(pending_work_id) WHERE pending_work_id IS NOT NULL;
  CREATE INDEX IF NOT EXISTS idx_slots_staged_work
    ON slots(staged_work_id) WHERE staged_work_id IS NOT NULL;

  CREATE TABLE IF NOT EXISTS legacy_records (
    name TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    is_published INTEGER NOT NULL DEFAULT 0,
    is_pending INTEGER NOT NULL DEFAULT 0
  ) WITHOUT ROWID;

  CREATE TABLE IF NOT EXISTS cids (
    cid TEXT PRIMARY KEY
  ) WITHOUT ROWID;

  CREATE TABLE IF NOT EXISTS attempts (
    cid TEXT PRIMARY KEY,
    snapshot_hash TEXT NOT NULL,
    config_commit TEXT,
    slot_count INTEGER NOT NULL,
    changed_count INTEGER NOT NULL,
    created_at INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS attempt_slots (
    cid TEXT NOT NULL,
    slot_id TEXT NOT NULL,
    work_id TEXT NOT NULL,
    PRIMARY KEY (cid, slot_id)
  ) WITHOUT ROWID;

  CREATE INDEX IF NOT EXISTS idx_attempt_slots_work
    ON attempt_slots(work_id);

  CREATE TABLE IF NOT EXISTS attempt_legacy (
    cid TEXT NOT NULL,
    name TEXT NOT NULL,
    PRIMARY KEY (cid, name)
  ) WITHOUT ROWID;
`;

type WorkRow = {
  work_id: string;
  archive_sha256: string;
  archive_bytes: number;
  record_json: string;
};

function parseWork(row: WorkRow): CatalogWork {
  const work = JSON.parse(row.record_json) as CatalogWork;
  if (
    work.workId !== row.work_id ||
    work.archive.sha256 !== row.archive_sha256 ||
    work.archive.bytes !== row.archive_bytes
  )
    throw new Blocked("Inconsistent catalog work " + row.work_id);
  return work;
}

/**
 * All that writes, or handles every ZIP of a build. On the main thread these
 * methods hand their work to a thread that the open catalog has for itself:
 * each commit waits for the disk, and moving the log into the file takes
 * seconds. Arguments and results are copied.
 */
const WRITES = [
  "clearAttempts",
  "clearReplaced",
  "commitNewestCar",
  "finishBuild",
  "gatherZips",
  "ingestOutputs",
  "ingestPage",
  "insertCid",
  "insertPackaged",
  "markYear",
  "recordBuild",
  "recoverPendingOp",
  "retireTakenPage",
  "saveLegacyAdoption",
  "startOp",
  "startUpload",
] as const;

// What a caller tells apart. The first match counts, and NoSpace is a Blocked.
const ERRORS = [NoSpace, Blocked, MissingArtifact, ArtifactIntegrityError];

type WriteCall = {
  work: string;
  newer?: Record<string, string>;
  method: (typeof WRITES)[number] | "close";
  args: unknown[];
};
type WriteReply = { result?: unknown; error?: Error; kind?: number };

// A publish pass opens the catalog about ten times, and a new thread takes up
// to a second on a busy machine. So two of them stay, with about 90 MiB each.
const IDLE_WRITERS = 2;
const idleWriters: ReturnType<typeof startWriter>[] = [];

/** A thread that answers one message at a time. */
function startWriter() {
  const worker = new Worker(new URL(import.meta.url), {
    workerData: { catalogWriter: true },
  });
  let asked: PromiseWithResolvers<WriteReply> | undefined;
  let stopped: Error | undefined;
  let cause: unknown;
  worker.on("message", (reply: WriteReply) => asked?.resolve(reply));
  worker.on("error", (e) => (cause = e));
  worker.on("exit", () => {
    stopped = Error("The catalog thread stopped", { cause });
    const idle = idleWriters.indexOf(writer);
    if (idle >= 0) idleWriters.splice(idle, 1);
    asked?.reject(stopped);
  });
  const writer = {
    worker,
    /** `null` ends the thread, which is no answer: it always rejects. */
    async ask(message: WriteCall | null) {
      if (stopped) throw stopped;
      worker.ref();
      try {
        worker.postMessage(message);
        asked = Promise.withResolvers();
        return await asked.promise;
      } finally {
        asked = undefined;
        worker.unref();
      }
    },
  };
  return writer;
}

/**
 * One caller at a time, as before: it holds the lock of the work directory and
 * waits for each write, so the two connections never write at the same time.
 */
export class SharedPublisherCatalog {
  private readonly work: string;
  private readonly db: DatabaseSync;
  private readonly newer: Record<string, string>;
  private thread?: ReturnType<typeof startWriter>;
  /** The thread has the catalog open, and with it `newer`, which can be long. */
  private threadHasIt = false;
  private writing?: Promise<WriteReply>;

  private constructor(
    work: string,
    db: DatabaseSync,
    newer: Record<string, string>,
  ) {
    this.work = work;
    this.db = db;
    this.newer = newer;
    if (isMainThread)
      for (const method of WRITES)
        Object.assign(this, {
          [method]: (...args: unknown[]) => this.inThread(method, args),
        });
  }

  private async inThread(method: WriteCall["method"], args: unknown[]) {
    // The thread's next message would answer both.
    if (this.writing) throw Error("The catalog is still writing");
    // Its thread may work for another catalog by now.
    if (!this.db.isOpen) throw Error("The catalog is closed");
    this.thread ??= idleWriters.pop() ?? startWriter();
    const { work } = this;
    const newer = this.threadHasIt ? undefined : this.newer;
    this.writing = this.thread.ask({ work, newer, method, args });
    try {
      const { result, error, kind = -1 } = await this.writing;
      // The copy of an error has lost its class.
      if (error && ERRORS[kind])
        Object.setPrototypeOf(error, ERRORS[kind].prototype);
      if (error) throw error;
      this.threadHasIt = true;
      return result;
    } finally {
      this.writing = undefined;
    }
  }

  static async open(
    work: string,
    options?: {
      createIfMissing?: boolean;
      expected?: ExpectedCatalogProgress;
      /** The slot of the newer version of an adopted ZIP, by the ZIP's name. */
      newer?: Record<string, string>;
    },
  ): Promise<SharedPublisherCatalog | null> {
    const createIfMissing = options?.createIfMissing ?? true;
    const expected = options?.expected;
    const priorProgress = hasExpectedProgress(expected);
    const dbPath = catalogDbPath(work);
    const info = await stat(dbPath).catch((e: NodeJS.ErrnoException) => {
      if (e.code === "ENOENT") return null;
      throw e;
    });

    if (!info) {
      if (priorProgress)
        throw new Blocked(
          "Publisher catalog is missing while Restate has prior progress; restore work directory before continuing",
        );
      if (!createIfMissing) return null;
      await mkdir(work, { recursive: true });
    } else if (!info.isFile()) {
      throw new Blocked(
        "Publisher catalog is not a regular file; restore work directory before continuing",
      );
    } else if (info.size === 0 && (priorProgress || !createIfMissing)) {
      throw new Blocked(
        "Publisher catalog is empty or truncated; restore work directory before continuing",
      );
    }

    let db: DatabaseSync | undefined;
    try {
      // Closing last moves the log into the file, so a reader on the main
      // thread must not be able to.
      db = new DatabaseSync(dbPath, {
        timeout: 5000,
        readOnly: isMainThread && !createIfMissing,
      });
      const initSchema = () => {
        db!.exec("BEGIN IMMEDIATE;");
        try {
          db!.exec(SCHEMA_SQL);
          db!
            .prepare(
              "INSERT OR IGNORE INTO meta (id, schema_version) VALUES (1, ?)",
            )
            .run(SCHEMA_VERSION);
          db!.exec("COMMIT;");
        } catch (e) {
          db!.exec("ROLLBACK;");
          throw e;
        }
      };

      // Restate remembers what was committed here, so a power cut must not
      // undo it. A publish pass commits rarely enough for full syncs. A reader
      // needs them too, if it may move the log.
      db.exec(createIfMissing ? DURABLE + BULK : "PRAGMA fullfsync = ON;");

      if (!info || info.size === 0) {
        initSchema();
      } else {
        const table = db
          .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'meta'",
          )
          .get() as { name: string } | undefined;
        if (!table) {
          const anyTable = db
            .prepare("SELECT 1 FROM sqlite_master LIMIT 1")
            .get();
          if (!anyTable && createIfMissing && !priorProgress) {
            initSchema();
          } else {
            throw new Blocked(
              "Publisher catalog is incomplete or corrupted; restore work directory before continuing",
            );
          }
        } else {
          const metaRow = db
            .prepare("SELECT schema_version FROM meta WHERE id = 1")
            .get() as { schema_version: number } | undefined;
          if (
            metaRow?.schema_version !== SCHEMA_VERSION &&
            metaRow?.schema_version !== NEWEST_CAR_VERSION
          )
            throw new Blocked(
              `Publisher catalog has invalid schema metadata (${metaRow?.schema_version ?? "missing"}); restore work directory before continuing`,
            );
        }
      }
    } catch (e) {
      try {
        db?.close();
      } catch {}
      wrapSqliteError(e);
    }

    const catalog = new SharedPublisherCatalog(work, db, options?.newer ?? {});
    try {
      if (createIfMissing && catalog.rawMeta().op_json)
        await catalog.recoverPendingOp();
      if (expected) catalog.verifyExpectedProgress(expected);
    } catch (e) {
      await catalog.close();
      wrapSqliteError(e);
    }
    return catalog;
  }

  /** The thread closes last, as that moves the log into the file. */
  async close() {
    this.db.close();
    const { thread, work } = this;
    if (!thread) return;
    await this.writing?.catch(() => {});
    try {
      const { error } = await thread.ask({ work, method: "close", args: [] });
      if (!error && idleWriters.length < IDLE_WRITERS)
        return void idleWriters.push(thread);
    } catch {}
    await thread.ask(null).catch(() => {});
  }

  // A successful identity-aware build is the proof needed to compact its
  // exact input snapshot after Atlas confirms the same CID. Older catalog
  // entries and unconfirmed attempts alone cannot authorize deletion.
  carBuilds(scope: string | undefined) {
    this.db.exec(`CREATE TABLE IF NOT EXISTS car_builds (
      cid TEXT NOT NULL, snapshot_hash TEXT NOT NULL, scope TEXT NOT NULL,
      compacted INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(cid,snapshot_hash)
    ) WITHOUT ROWID`);
    // Whether the CAR has all inputs of its snapshot. Releases up to v0.1.281
    // did not check that and did not set it.
    if (
      !this.hasRow(
        "SELECT 1 FROM pragma_table_info('car_builds') WHERE name = 'accounted'",
      )
    )
      this.db.exec(
        "ALTER TABLE car_builds ADD COLUMN accounted INTEGER NOT NULL DEFAULT 0",
      );
    // The published outputs that were in the base of the CAR `cid` and have a
    // newer version in it.
    this.db.exec(`CREATE TABLE IF NOT EXISTS replaced_works (
      cid TEXT NOT NULL, work_id TEXT NOT NULL, archive_sha256 TEXT NOT NULL,
      archive_bytes INTEGER NOT NULL, record_json TEXT NOT NULL,
      PRIMARY KEY(cid,work_id)
    ) WITHOUT ROWID`);
    const first = this.db.prepare("SELECT scope FROM car_builds LIMIT 1").get();
    if (first && first.scope !== scope)
      throw new Blocked(
        "CAR identity or Atlas destination changed. Restore the original publication settings.",
      );
    return {
      record: async (
        cid: string,
        snapshot: string,
        accounted: boolean,
        baseChecked = true,
      ) => {
        if (!scope) throw new Blocked("Missing CAR identity");
        await this.recordBuild(cid, snapshot, scope, accounted, baseChecked);
      },
      // A full build holds exactly its input snapshot. A build with record
      // keys can also hold records of the CAR it started from.
      isFull: (cid: string) =>
        !this.db.prepare("SELECT 1 FROM car_builds WHERE cid=?").get(cid),
      /** Whether ZIPs that are still there may be missing in this CAR. */
      isUnchecked: (last: CatalogLastMeta) =>
        Boolean(
          this.db
            .prepare(
              `SELECT 1 FROM car_builds WHERE cid = ? AND NOT EXISTS (
                 SELECT 1 FROM car_builds WHERE cid = ? AND snapshot_hash = ?
                 AND (compacted = 1 OR accounted = 1))`,
            )
            .get(last.cid, last.cid, last.snapshotHash),
        ),
      needsCompaction: (last: CatalogLastMeta) =>
        Boolean(
          this.db
            .prepare(
              "SELECT 1 FROM car_builds WHERE cid=? AND snapshot_hash=? AND compacted=0",
            )
            .get(last.cid, last.snapshotHash),
        ),
      finish: (last: CatalogLastMeta) => this.finishBuild(last),
      attempts: () =>
        this.db
          .prepare("SELECT cid FROM attempts")
          .all()
          .map((r) => String(r.cid)),
    };
  }

  private async recordBuild(
    cid: string,
    snapshot: string,
    scope: string,
    accounted: boolean,
    baseChecked: boolean,
  ) {
    this.tx(() => {
      this.db
        .prepare(
          `INSERT INTO car_builds(cid,snapshot_hash,scope,accounted) VALUES(?,?,?,?)
           ON CONFLICT DO UPDATE SET accounted = MAX(accounted, excluded.accounted)`,
        )
        .run(cid, snapshot, scope, Number(accounted));
      // Outputs replaced in a CAR may only go if the CAR before had them.
      // Once there is a newest CAR, it lists what may go.
      if (!baseChecked || this.newestCar()) return;
      this.db
        .prepare(
          `INSERT OR IGNORE INTO replaced_works
           SELECT ?, w.* FROM slots s JOIN works w ON w.work_id = s.published_work_id
           WHERE ${REPLACED}`,
        )
        .run(cid);
    });
  }

  private async finishBuild(last: CatalogLastMeta) {
    this.db
      .prepare(
        "UPDATE car_builds SET compacted=1 WHERE cid=? AND snapshot_hash=?",
      )
      .run(last.cid, last.snapshotHash);
  }

  newestCar(): NewestCar | null {
    if (
      !this.hasRow(
        `SELECT 1 FROM meta WHERE schema_version = ${NEWEST_CAR_VERSION}`,
      )
    )
      return null;
    return this.db
      .prepare(
        `SELECT cid, records, atlas_cid AS atlasCid,
                upload_started AS uploadStarted FROM newest_car`,
      )
      .get() as NewestCar;
  }

  private inputsOf(mode: InputMode) {
    const { slot, legacy } = this.changed();
    return {
      effective: { slot: "1", legacy: "1" },
      changes: { slot, legacy },
      unchanged: { slot: `NOT (${slot})`, legacy: `NOT (${legacy})` },
      published: { slot: "1", legacy: "is_published = 1" },
      replaced: { slot: REPLACED, legacy: "0" },
    }[mode];
  }

  // The next CAR takes what the one it starts from lacks. That is the newest
  // CAR, or before the first of those the published one. A published output is
  // current again if a new configuration does not make its successor. But if
  // the newest CAR has that successor, the old one must not replace it.
  private changed() {
    const lacks = (id: string) =>
      `NOT EXISTS (SELECT 1 FROM car_inputs c WHERE c.id = ${id})`;
    return this.newestCar()
      ? {
          slot: `(${lacks(CURRENT)} AND NOT (${CURRENT} = s.published_work_id
            AND EXISTS (SELECT 1 FROM attempt_slots a
              WHERE a.cid = (SELECT cid FROM newest_car) AND a.slot_id = s.slot_id
                AND a.work_id <> s.published_work_id)))`,
          legacy: lacks("'legacy/' || name"),
        }
      : {
          slot: `${CURRENT} IS NOT s.published_work_id`,
          legacy: "is_published = 0",
        };
  }

  /** How many ZIPs the next CAR takes. */
  async changedInputs(): Promise<number> {
    const { slot, legacy } = this.changed();
    let changed = 0;
    for (const page of [
      `SELECT s.slot_id AS id, ${slot} AS changed FROM slots s
       WHERE s.slot_id > ? ORDER BY s.slot_id LIMIT ?`,
      `SELECT name AS id, ${legacy} AS changed FROM legacy_records
       WHERE name > ? ORDER BY name LIMIT ?`,
    ])
      await this.forEachKeysetChunk<{ id: string; changed: number }>(
        page,
        "",
        READ_CHUNK_SIZE,
        (row) => row.id,
        (rows) => {
          for (const row of rows) changed += row.changed;
        },
      );
    return changed;
  }

  /**
   * The input archives of what the next CAR takes, or "" for an output that
   * does not name one, like an adopted record.
   */
  async changedSources(): Promise<string[]> {
    const { slot, legacy } = this.changed();
    const sources = new Set<string>();
    await this.forEachKeysetChunk<{ id: string; source: string | null }>(
      `SELECT s.slot_id AS id,
              w.record_json ->> '$.lineage.inputArchiveId' AS source
       FROM slots s LEFT JOIN works w ON w.work_id = ${CURRENT}
       WHERE s.slot_id > ? AND ${slot} ORDER BY s.slot_id LIMIT ?`,
      "",
      READ_CHUNK_SIZE,
      (row) => row.id,
      (rows) => {
        for (const { source } of rows) sources.add(source ?? "");
      },
    );
    if (
      this.db
        .prepare(`SELECT 1 FROM legacy_records WHERE ${legacy} LIMIT 1`)
        .get()
    )
      sources.add("");
    return [...sources];
  }

  /**
   * The outputs that do not fit into `bytes`. Those that came first go in first,
   * so a later one replaces an earlier one, as between two builds. The order of
   * adopted records is not known, so all of them go in at once. One input
   * always fits. Of the outputs of one document, by work id in `documents`, a
   * build takes only the first: the CLI refuses two that differ, but the next
   * build replaces the older one.
   */
  async worksBeyond(
    bytes: number,
    mode: "changes" | "effective",
    documents: ReadonlyMap<string, string> = new Map(),
  ): Promise<ReadonlySet<string>> {
    const beyond = new Set<string>();
    if (bytes === Infinity && !documents.size) return beyond;
    const { slot, legacy } = this.inputsOf(mode);
    let taken = this.db
      .prepare(
        `SELECT TOTAL(bytes) AS bytes FROM legacy_records WHERE ${legacy}`,
      )
      .get()!.bytes as number;
    const works: { id: string; bytes: number; age: number }[] = [];
    await this.forEachKeysetChunk<(typeof works)[number] & { slot_id: string }>(
      `SELECT s.slot_id, w.work_id AS id, w.archive_bytes AS bytes, w.rowid AS age
       FROM slots s JOIN works w ON w.work_id = ${CURRENT}
       WHERE s.slot_id > ? AND ${slot} ORDER BY s.slot_id LIMIT ?`,
      "",
      READ_CHUNK_SIZE,
      (row) => row.slot_id,
      (rows) => {
        works.push(...rows);
      },
    );
    const seen = new Set<string>();
    for (const work of works.sort((a, b) => a.age - b.age)) {
      const document = documents.get(work.id);
      if (document !== undefined && seen.has(document)) {
        beyond.add(work.id);
        continue;
      }
      if (document !== undefined) seen.add(document);
      if (taken && taken + work.bytes > bytes) beyond.add(work.id);
      taken += work.bytes;
    }
    return beyond;
  }

  /**
   * Makes a checked CAR on disk the original of all current records, except
   * the `missing` ones. From then on their ZIPs may go, and only this lists
   * what the CAR contains. The ZIPs of the `unproven` ones stay, as the CAR may
   * lack them. Returns the number of records in its attempt.
   */
  async commitNewestCar(
    car: Omit<NewestCar, "uploadStarted">,
    snapshot: Omit<AttemptMeta, "cid" | "slotCount"> & {
      slotCount: number | null;
    },
    createdAt: number,
    missing: ReadonlySet<string> = new Set(),
    unproven: ReadonlySet<string> = new Set(),
  ): Promise<number> {
    const inherit = this.newestCar()?.cid;
    const before = inherit && this.readAttempt(inherit);
    const lacked = inherit ? this.changed().slot : "1";
    const attempt: CatalogOp & { kind: "snapshot-attempt" } = {
      kind: "snapshot-attempt",
      meta: { cid: car.cid, ...snapshot },
      createdAt,
      inherit,
    };
    if (inherit !== car.cid) await this.clearAttempts({ cid: car.cid });
    // No other connection writes, and all of it must appear at once. Pages,
    // as one statement for a million records stops the node for 13 seconds.
    this.db.exec("BEGIN IMMEDIATE");
    try {
      this.db.exec(`
        CREATE TABLE IF NOT EXISTS car_inputs (
          id TEXT PRIMARY KEY, has_zip INTEGER NOT NULL DEFAULT 1
        ) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS idx_car_inputs_zip
          ON car_inputs(id) WHERE has_zip = 1;
        CREATE TABLE IF NOT EXISTS newest_car (
          id INTEGER PRIMARY KEY CHECK (id = 1), cid TEXT NOT NULL,
          records INTEGER NOT NULL, atlas_cid TEXT,
          upload_started INTEGER NOT NULL DEFAULT 0
        );`);
      const take = this.db.prepare(
        "INSERT OR IGNORE INTO car_inputs (id) VALUES (?)",
      );
      const list = this.db.prepare(
        "INSERT OR REPLACE INTO attempt_slots (cid, slot_id, work_id) VALUES (?, ?, ?)",
      );
      await this.forEachKeysetChunk<{
        slot_id: string;
        work_id: string | null;
        published_work_id: string | null;
        lacked: number;
      }>(
        `SELECT s.slot_id, s.published_work_id, ${CURRENT} AS work_id,
                ${lacked} AS lacked
         FROM slots s WHERE s.slot_id > ? ORDER BY s.slot_id LIMIT ?`,
        "",
        MUTATE_CHUNK_SIZE,
        (r) => r.slot_id,
        (rows) => {
          for (const { slot_id, work_id, published_work_id, lacked } of rows) {
            const deferred = work_id !== null && missing.has(work_id);
            const isNew = work_id && lacked && !deferred;
            if (isNew) take.run(work_id);
            // The first newest CAR has the published records from its base.
            // Later ones cannot tell that of an output that was missing then.
            if (
              !inherit &&
              published_work_id &&
              !missing.has(published_work_id)
            )
              take.run(published_work_id);
            // The rest of the list is that of the CAR before.
            const listed =
              isNew || !before
                ? deferred
                  ? published_work_id
                  : work_id
                : null;
            if (listed) list.run(car.cid, slot_id, listed);
            attempt.afterSlot = slot_id;
          }
        },
      );
      this.db.exec(
        "INSERT OR IGNORE INTO car_inputs (id) SELECT 'legacy/' || name FROM legacy_records",
      );
      const keep = this.db.prepare(
        "UPDATE car_inputs SET has_zip = 0 WHERE id = ?",
      );
      for (const id of unproven) keep.run(id);
      this.db
        .prepare(
          `INSERT INTO newest_car (id, cid, records, atlas_cid) VALUES (1, ?, ?, ?)
           ON CONFLICT(id) DO UPDATE SET
             cid = excluded.cid, records = excluded.records, upload_started = 0`,
        )
        .run(car.cid, car.records, car.atlasCid);
      this.db.exec("DELETE FROM replaced_works");
      this.db.exec(`UPDATE meta SET schema_version = ${NEWEST_CAR_VERSION}`);
      this.setOp(attempt);
      this.db.exec("COMMIT");
    } catch (e) {
      try {
        this.db.exec("ROLLBACK");
      } catch {}
      wrapSqliteError(e);
    }
    await this.runOp(attempt);
    return this.readAttempt(car.cid)!.slotCount;
  }

  /** From now until its proposal the newest CAR goes out as it is. */
  async startUpload(cid: string) {
    this.db
      .prepare("UPDATE newest_car SET upload_started = 1 WHERE cid = ?")
      .run(cid);
  }

  /** Whether ZIPs may be left of records that are in the newest CAR. */
  hasTakenZips(): boolean {
    return this.hasRow("SELECT 1 FROM car_inputs WHERE has_zip = 1");
  }

  async retireTakenZips(
    zips: PublicationZips,
    beforePage: () => Promise<void>,
  ) {
    do await beforePage();
    while (await this.retireTakenPage(zips));
  }

  /** Whether there may be more. */
  private async retireTakenPage(zips: PublicationZips) {
    const rows = this.db
      .prepare(
        `SELECT c.id, w.*, l.name, l.sha256, l.bytes FROM car_inputs c
         LEFT JOIN works w ON w.work_id = c.id
         LEFT JOIN legacy_records l
           ON l.name = CASE WHEN c.id LIKE 'legacy/%' THEN substr(c.id, 8) END
         WHERE c.has_zip = 1 LIMIT ?`,
      )
      .all(RETIRE_CHUNK_SIZE) as (WorkRow & {
      id: string;
      name: string | null;
      sha256: string;
      bytes: number;
    })[];
    const artifacts = zipStore(zips);
    await runBounded(rows, MATERIALIZE_CONCURRENCY, async (row) => {
      if (row.name)
        await retireAdoptedZip(this.work, row.name, row).catch(keepDamaged);
      else if (row.work_id)
        await retireZip(artifacts, zips, parseWork(row)).catch(keepDamaged);
    });
    const ids = rows.map((row) => row.id);
    const done = this.db.prepare(
      "UPDATE car_inputs SET has_zip = 0 WHERE id = ?",
    );
    this.tx(() => {
      for (const id of ids) done.run(id);
      this.pruneWorkIds(ids);
    });
    return rows.length === RETIRE_CHUNK_SIZE;
  }

  private tx<T>(fn: () => T): T {
    this.db.exec("BEGIN IMMEDIATE;");
    try {
      const result = fn();
      this.db.exec("COMMIT;");
      return result;
    } catch (e) {
      try {
        this.db.exec("ROLLBACK;");
      } catch {}
      wrapSqliteError(e);
    }
  }

  private count(sql: string): number {
    return Number((this.db.prepare(sql).get() as { c: number }).c);
  }

  private hasRow(sql: string): boolean {
    return Boolean(this.db.prepare(sql).get());
  }

  /**
   * Reads each page in a thread of its own: from a busy disk that takes long,
   * and the downloads wait for the main thread. The thread that writes reads
   * them itself: only its connection sees what its transaction has changed.
   */
  private async forEachKeysetChunk<Row>(
    sql: string,
    startAfter: string,
    chunkSize: number,
    keyOf: (row: Row) => string,
    onChunk: (rows: Row[], lastKey: string) => void | Promise<void>,
    params: SQLInputValue[] = [],
  ): Promise<void> {
    let after = startAfter;
    while (true) {
      const page = [...params, after, chunkSize];
      const rows = isMainThread
        ? await rowsAside<Row>(this.db, sql, page)
        : (this.db.prepare(sql).all(...page) as Row[]);
      if (!rows.length) break;
      const lastKey = keyOf(rows[rows.length - 1]);
      await onChunk(rows, lastKey);
      if (rows.length < chunkSize) break;
      after = lastKey;
      await yieldEventLoop();
    }
  }

  private rawMeta(): MetaRow {
    const row = this.db
      .prepare(
        `SELECT active_pin, pin_cursor, ingested_works, active_slots,
                legacy_adoption_json, pending_json, last_json, op_json
         FROM meta WHERE id = 1`,
      )
      .get() as MetaRow | undefined;
    if (!row)
      throw new Blocked(
        "Publisher catalog metadata row is missing; restore work directory before continuing",
      );
    return row;
  }

  readMeta(): CatalogMeta {
    const row = this.rawMeta();
    const parse = <T>(j: string | null): T | undefined =>
      j ? (JSON.parse(j) as T) : undefined;
    return {
      activePin: row.active_pin ?? undefined,
      pinCursor: row.pin_cursor,
      ingestedWorks: row.ingested_works,
      activeSlots: row.active_slots,
      legacyAdoption: parse<CatalogLegacyAdoption>(row.legacy_adoption_json),
      pending: parse<CatalogPendingMeta>(row.pending_json),
      last: parse<CatalogLastMeta>(row.last_json),
    };
  }

  publishedSlotsCount(): number {
    return this.count(
      "SELECT COUNT(*) AS c FROM slots WHERE published_work_id IS NOT NULL",
    );
  }

  async minedCounts(): Promise<CatalogMinedCounts> {
    const page = this.db.prepare(
      `SELECT MAX(slot_id) AS last,
              COUNT(staged_work_id) AS records,
              COUNT(CASE WHEN staged_work_id = pending_work_id
                           OR staged_work_id = published_work_id
                           OR (COALESCE(pending_work_id, published_work_id) IS NOT NULL
                             AND (SELECT record_json ->> '$.lineage.redoRun' FROM works
                                  WHERE work_id = staged_work_id) IS NOT NULL)
                         THEN 1 END) AS published
       FROM (SELECT * FROM slots WHERE slot_id > ? ORDER BY slot_id LIMIT ?)`,
    );
    // One read transaction, so all pages and the cursor belong together.
    this.db.exec("BEGIN");
    try {
      const { pinCursor } = this.readMeta();
      const mined = { records: 0, published: 0, pinCursor };
      for (let after: string | null = ""; after !== null;) {
        const row = page.get(after, COUNT_CHUNK_SIZE) as {
          last: string | null;
          records: number;
          published: number;
        };
        mined.records += row.records;
        mined.published += row.published;
        after = row.last;
        await yieldEventLoop();
      }
      return mined;
    } finally {
      this.db.exec("COMMIT");
    }
  }

  /** How many records mined under the active pin an attempt contains. */
  minedInAttempt(cid: string): number {
    return Number(
      this.db
        .prepare(
          `SELECT COUNT(*) AS c FROM attempt_slots a JOIN slots s USING (slot_id)
           WHERE a.cid = ? AND s.staged_work_id IS NOT NULL`,
        )
        .get(cid)!.c,
    );
  }

  /**
   * Compares the first `cursor` outputs of a list with what was taken from it.
   * Each one of `producers` must be the output taken last for its slot, or have
   * a later one. Returns how many there are, the first that was not taken, and
   * if all that was taken is among them.
   */
  async checkTaken(
    county: DatabaseSync,
    group: string,
    listedUnder: string,
    cursor: number,
    producers: [datasetId: string, transformId: string][],
  ) {
    // Without the hint SQLite reads the rest of the list for every output.
    const [row] = await rowsAside<{
      kept: number;
      lost: number | null;
      complete: number;
    }>(
      this.db,
      `WITH planned AS MATERIALIZED
         (SELECT value ->> 0 AS dataset, value ->> 1 AS transform FROM json_each(?))
       SELECT COUNT(*) AS kept,
         COUNT(CASE WHEN s.staged_work_id = p.work_id
           AND (p.dataset_id, p.transform_id) IN planned THEN 1 END)
           = (SELECT COUNT(staged_work_id) FROM slots) AS complete,
         MIN(CASE
         WHEN s.staged_work_id IS NOT p.work_id
           AND (p.dataset_id, p.transform_id) IN planned
           AND NOT EXISTS (
             SELECT 1 FROM other.publications l INDEXED BY publications_slot
             WHERE l.slot_id = p.slot_id
               AND l.publication_group = p.publication_group
               AND l.listed_under = p.listed_under
               AND l.position > p.position AND l.position < ?)
         THEN p.position END) AS lost
       FROM other.publications p INDEXED BY publications_order
       LEFT JOIN slots s ON s.slot_id = p.slot_id
       WHERE p.publication_group = ? AND p.listed_under = ? AND p.position < ?`,
      [JSON.stringify(producers), cursor, group, listedUnder, cursor],
      false,
      undefined,
      county,
    );
    return row;
  }

  legacyRecordsCount(): number {
    return this.count("SELECT COUNT(*) AS c FROM legacy_records");
  }

  /**
   * The adopted ZIPs that the next CAR leaves out: Atlas has a newer version.
   * They still count as published. Otherwise a later merge into a CAR would
   * take them as new and put the old version back.
   */
  private replacedLegacy() {
    const isPublished = this.db.prepare(
      "SELECT 1 FROM slots WHERE slot_id = ? AND published_work_id IS NOT NULL",
    );
    return new Set(
      Object.keys(this.newer).filter((name) =>
        isPublished.get(this.newer[name]),
      ),
    );
  }

  private verifyExpectedProgress(expected: ExpectedCatalogProgress) {
    const meta = this.readMeta();
    if (expected.legacyChecked && !meta.legacyAdoption?.checked)
      throw new Blocked(
        "Publisher catalog is behind Restate legacy adoption state; work directory may be missing or stale",
      );
    if (expected.activePin && !meta.activePin)
      throw new Blocked(
        `Publisher catalog has no active pin while Restate tracks ${expected.activePin}; work directory may be missing or stale`,
      );
    if (
      expected.activePin &&
      meta.activePin === expected.activePin &&
      expected.pinCursor !== undefined &&
      meta.pinCursor < expected.pinCursor
    )
      throw new Blocked(
        `Catalog cursor ${meta.pinCursor} is behind Restate cursor ${expected.pinCursor}; work directory may be missing or stale`,
      );
    if (
      expected.ingestedWorks !== undefined &&
      meta.ingestedWorks < expected.ingestedWorks
    )
      throw new Blocked(
        `Catalog ingested count ${meta.ingestedWorks} is behind Restate count ${expected.ingestedWorks}; work directory may be missing or stale`,
      );
    if (
      expected.pendingPr &&
      !expected.allowClearedPending &&
      !meta.pending &&
      // A build notes a merge here before Restate knows of it.
      meta.last?.pr !== expected.pendingPr
    )
      throw new Blocked(
        "Publisher catalog lost pending PR state tracked by Restate; restore work directory before continuing",
      );
    if (expected.hasLast && !meta.last)
      throw new Blocked(
        "Publisher catalog lost published state tracked by Restate; restore work directory before continuing",
      );
    if (
      (expected.publishedSlots ?? 0) > 0 &&
      !this.hasRow(
        "SELECT 1 FROM slots WHERE published_work_id IS NOT NULL LIMIT 1",
      )
    )
      throw new Blocked(
        "Publisher catalog lost published slots tracked by Restate; restore work directory before continuing",
      );
    if (
      (expected.legacyRecords ?? 0) > 0 &&
      !this.hasRow("SELECT 1 FROM legacy_records LIMIT 1")
    )
      throw new Blocked(
        "Publisher catalog lost adopted legacy records tracked by Restate; restore work directory before continuing",
      );
  }

  private setOp(op: CatalogOp | null) {
    this.db
      .prepare("UPDATE meta SET op_json = ? WHERE id = 1")
      .run(op ? JSON.stringify(op) : null);
  }

  private async startOp(op: CatalogOp) {
    this.tx(() => this.setOp(op));
    await this.runOp(op);
  }

  private async drain(step: () => number) {
    while (this.tx(step) === MUTATE_CHUNK_SIZE) await yieldEventLoop();
  }

  private syncActiveSlotsCount() {
    this.db.exec(
      "UPDATE meta SET active_slots = (SELECT COUNT(*) FROM slots) WHERE id = 1;",
    );
  }

  async insertCid(cid: string) {
    this.addCid(cid);
  }

  /** Before the proposal, so that a merge can always be told as our own. */
  async insertPackaged(
    list: string,
    cid: string,
    years: Record<string, { root: string; records: number }>,
    now: number,
  ) {
    // Atlas names the list of the packages of such a CAR, not the CAR.
    this.db.exec(
      "CREATE TABLE IF NOT EXISTS packaged (list TEXT PRIMARY KEY, cid TEXT NOT NULL)",
    );
    this.db
      .prepare("INSERT OR REPLACE INTO packaged (list, cid) VALUES (?, ?)")
      .run(list, cid);
    this.db.exec(
      `CREATE TABLE IF NOT EXISTS packaged_years (
         list TEXT NOT NULL, year TEXT NOT NULL, root TEXT NOT NULL,
         records INTEGER NOT NULL, at INTEGER NOT NULL,
         PRIMARY KEY (list, year)) WITHOUT ROWID`,
    );
    const insert = this.db.prepare(
      "INSERT OR IGNORE INTO packaged_years VALUES (?, ?, ?, ?, ?)",
    );
    for (const [year, { root, records }] of Object.entries(years))
      insert.run(list, year, root, records, now);
  }

  /**
   * Where the package `root` of a year stands on the way to being only on IPFS.
   * Once a year was `dropping`, the CAR may lack source archives of it for good.
   */
  async markYear(year: string, root: string, state: YearState, now: number) {
    this.db.exec(
      `CREATE TABLE IF NOT EXISTS dropped_years (
         year TEXT PRIMARY KEY, root TEXT NOT NULL, state TEXT NOT NULL,
         at INTEGER NOT NULL, missing INTEGER NOT NULL)`,
    );
    this.db
      .prepare(
        `INSERT INTO dropped_years VALUES (?, ?, ?, ?, ?)
         ON CONFLICT (year) DO UPDATE SET root = excluded.root,
           state = excluded.state, at = excluded.at,
           missing = MAX(missing, excluded.missing)`,
      )
      .run(year, root, state, now, state === "dropping" ? 1 : 0);
  }

  private addCid(cid: string) {
    this.db.prepare("INSERT OR IGNORE INTO cids (cid) VALUES (?)").run(cid);
  }

  private pruneWorkIds(workIds: Iterable<string>) {
    const delWork = this.db.prepare(
      `DELETE FROM works
       WHERE work_id = ?
         AND NOT EXISTS (SELECT 1 FROM slots WHERE published_work_id = ?)
         AND NOT EXISTS (SELECT 1 FROM slots WHERE pending_work_id = ?)
         AND NOT EXISTS (SELECT 1 FROM slots WHERE staged_work_id = ?)
         AND NOT EXISTS (SELECT 1 FROM attempt_slots WHERE work_id = ?)
         ${
           this.newestCar()
             ? "AND NOT EXISTS (SELECT 1 FROM car_inputs c WHERE c.id = works.work_id AND c.has_zip = 1)"
             : ""
         }`,
    );
    for (const id of new Set(workIds)) delWork.run(id, id, id, id, id);
  }

  /** The outputs that the confirmed CAR replaced, unless in use again. */
  async retireReplaced(
    cid: string,
    retire: (work: CatalogWork) => Promise<void>,
    concurrency = 1,
  ) {
    await this.forEachKeysetChunk<WorkRow>(
      `SELECT * FROM replaced_works r
       WHERE cid = ? AND work_id > ?
         AND NOT EXISTS (SELECT 1 FROM works w WHERE w.work_id = r.work_id)
       ORDER BY work_id LIMIT ?`,
      "",
      READ_CHUNK_SIZE,
      (r) => r.work_id,
      (rows) => runBounded(rows.map(parseWork), concurrency, retire),
      [cid],
    );
    // No proposal is open here, so the other CARs were never merged.
    if (this.hasRow("SELECT 1 FROM replaced_works")) await this.clearReplaced();
  }

  private async clearReplaced() {
    this.db.exec("DELETE FROM replaced_works");
  }

  private async clearColumnWhere(
    col: SlotColumn,
    extraWhere = "",
    ...params: SQLInputValue[]
  ) {
    const selectChunk = this.db.prepare(
      `SELECT s.slot_id, s.${col} AS work_id FROM slots s WHERE s.${col} IS NOT NULL ${extraWhere} LIMIT ?`,
    );
    const clearRow = this.db.prepare(
      `UPDATE slots SET ${col} = NULL WHERE slot_id = ?`,
    );
    const deleteEmpty = this.db.prepare(
      `DELETE FROM slots
       WHERE slot_id = ?
         AND published_work_id IS NULL
         AND pending_work_id IS NULL
         AND staged_work_id IS NULL`,
    );
    await this.drain(() => {
      const rows = selectChunk.all(...params, MUTATE_CHUNK_SIZE) as {
        slot_id: string;
        work_id: string;
      }[];
      for (const row of rows) {
        clearRow.run(row.slot_id);
        deleteEmpty.run(row.slot_id);
      }
      this.pruneWorkIds(rows.map((r) => r.work_id));
      return rows.length;
    });
  }

  private async clearAttempts(options?: { cid?: string; exceptCid?: string }) {
    const filter = options?.cid ?? options?.exceptCid ?? null;
    const pred = options?.cid ? "cid = ?" : "cid IS NOT ?";
    // Delete attempt metadata first so a crash mid-clear can never expose a truncated attempt.
    this.tx(() => {
      this.db.prepare(`DELETE FROM attempt_legacy WHERE ${pred}`).run(filter);
      this.db.prepare(`DELETE FROM attempts WHERE ${pred}`).run(filter);
    });
    const selectChunk = this.db.prepare(
      `SELECT cid, slot_id, work_id FROM attempt_slots WHERE ${pred} LIMIT ?`,
    );
    const delSlot = this.db.prepare(
      "DELETE FROM attempt_slots WHERE cid = ? AND slot_id = ?",
    );
    await this.drain(() => {
      const rows = selectChunk.all(filter, MUTATE_CHUNK_SIZE) as {
        cid: string;
        slot_id: string;
        work_id: string;
      }[];
      for (const row of rows) delSlot.run(row.cid, row.slot_id);
      this.pruneWorkIds(rows.map((r) => r.work_id));
      return rows.length;
    });
  }

  // Atlas can name an uploaded CAR at any time. So the others, such as the
  // parts of a large build, must not push it out.
  private async pruneExcessAttempts() {
    const old = this.db
      .prepare(
        `SELECT cid FROM (
           SELECT cid, ROW_NUMBER() OVER (
             PARTITION BY cid IN (SELECT cid FROM cids)
             ORDER BY created_at DESC, rowid DESC) AS age FROM attempts
         ) WHERE age > ? AND cid IS NOT ?`,
      )
      .all(MAX_RETAINED_ATTEMPTS, this.newestCar()?.cid ?? null) as {
      cid: string;
    }[];
    for (const { cid } of old) await this.clearAttempts({ cid });
  }

  private async copyAttemptSlotsToColumn(
    cid: string,
    targetCol: "published_work_id" | "pending_work_id",
    startAfter: string,
    saveCursor: (afterSlot: string) => void,
  ) {
    const upsert = this.db.prepare(
      `INSERT INTO slots (slot_id, ${targetCol}) VALUES (?, ?)
       ON CONFLICT(slot_id) DO UPDATE SET ${targetCol} = excluded.${targetCol}`,
    );
    await this.forEachKeysetChunk<{
      slot_id: string;
      work_id: string;
      prev_work_id: string | null;
    }>(
      `SELECT a.slot_id, a.work_id, s.${targetCol} AS prev_work_id
       FROM attempt_slots a
       LEFT JOIN slots s ON s.slot_id = a.slot_id
       WHERE a.cid = ? AND a.slot_id > ?
       ORDER BY a.slot_id ASC
       LIMIT ?`,
      startAfter,
      MUTATE_CHUNK_SIZE,
      (r) => r.slot_id,
      (rows, lastSlot) => {
        this.tx(() => {
          const displaced: string[] = [];
          for (const row of rows) {
            upsert.run(row.slot_id, row.work_id);
            if (row.prev_work_id && row.prev_work_id !== row.work_id)
              displaced.push(row.prev_work_id);
          }
          if (displaced.length) this.pruneWorkIds(displaced);
          saveCursor(lastSlot);
        });
      },
      [cid],
    );
  }

  private async copyEffectiveToColumn(
    targetCol: "published_work_id" | "pending_work_id",
    startAfter: string,
    saveCursor: (afterSlot: string) => void,
  ) {
    const update = this.db.prepare(
      `UPDATE slots SET ${targetCol} = ? WHERE slot_id = ?`,
    );
    await this.forEachKeysetChunk<{
      slot_id: string;
      eff_work_id: string | null;
      prev_work_id: string | null;
    }>(
      `SELECT slot_id,
              COALESCE(staged_work_id, pending_work_id, published_work_id) AS eff_work_id,
              ${targetCol} AS prev_work_id
       FROM slots
       WHERE slot_id > ?
       ORDER BY slot_id ASC
       LIMIT ?`,
      startAfter,
      MUTATE_CHUNK_SIZE,
      (r) => r.slot_id,
      (rows, lastSlot) => {
        this.tx(() => {
          const displaced: string[] = [];
          for (const row of rows) {
            if (!row.eff_work_id) continue;
            if (row.prev_work_id !== row.eff_work_id) {
              update.run(row.eff_work_id, row.slot_id);
              if (row.prev_work_id) displaced.push(row.prev_work_id);
            }
          }
          if (displaced.length) this.pruneWorkIds(displaced);
          saveCursor(lastSlot);
        });
      },
    );
  }

  async recoverPendingOp(): Promise<void> {
    const opJson = this.rawMeta().op_json;
    if (!opJson) return;
    await this.runOp(JSON.parse(opJson) as CatalogOp);
  }

  private async runOp(op: CatalogOp): Promise<void> {
    switch (op.kind) {
      case "switch-pin": {
        if (!op.keepCursor) await this.clearColumnWhere("staged_work_id");
        this.tx(() => {
          this.db
            .prepare(
              `UPDATE meta SET active_pin = ?, op_json = NULL,
                 pin_cursor = iif(?, pin_cursor, 0) WHERE id = 1`,
            )
            .run(op.targetPin, Number(op.keepCursor ?? false));
          this.syncActiveSlotsCount();
        });
        return;
      }

      case "clear-pending": {
        await this.clearColumnWhere("pending_work_id");
        await this.clearAttempts({ exceptCid: this.newestCar()?.cid });
        this.tx(() => {
          this.db.exec("UPDATE legacy_records SET is_pending = 0;");
          this.db.exec(
            "UPDATE meta SET pending_json = NULL, op_json = NULL WHERE id = 1;",
          );
          this.syncActiveSlotsCount();
        });
        return;
      }

      case "promote-pending": {
        let phase = op.phase;
        if (phase === 1) {
          await this.clearColumnWhere(
            "published_work_id",
            "AND s.pending_work_id IS NULL",
          );
          phase = 2;
          this.tx(() => this.setOp({ ...op, phase: 2 }));
        }
        if (phase === 2) {
          const sel = this.db.prepare(
            `SELECT slot_id, pending_work_id, published_work_id
             FROM slots
             WHERE pending_work_id IS NOT NULL
             LIMIT ?`,
          );
          const promote = this.db.prepare(
            "UPDATE slots SET published_work_id = ?, pending_work_id = NULL WHERE slot_id = ?",
          );
          await this.drain(() => {
            const rows = sel.all(MUTATE_CHUNK_SIZE) as {
              slot_id: string;
              pending_work_id: string;
              published_work_id: string | null;
            }[];
            const displaced: string[] = [];
            for (const row of rows) {
              promote.run(row.pending_work_id, row.slot_id);
              if (
                row.published_work_id &&
                row.published_work_id !== row.pending_work_id
              )
                displaced.push(row.published_work_id);
            }
            if (displaced.length) this.pruneWorkIds(displaced);
            return rows.length;
          });
          phase = 3;
          this.tx(() => this.setOp({ ...op, phase: 3 }));
        }
        await this.clearAttempts({
          exceptCid: op.keepAttemptCid ?? this.newestCar()?.cid,
        });
        this.tx(() => {
          const pending = this.readMeta().pending;
          this.db.exec(
            "UPDATE legacy_records SET is_published = is_pending, is_pending = 0;",
          );
          if (pending) {
            this.addCid(pending.cid);
            const last: CatalogLastMeta = {
              pr: op.pr ?? pending.pr,
              cid: pending.cid,
              snapshotHash: pending.snapshotHash,
              configCommit: pending.configCommit,
              slotCount: pending.slotCount,
              publishedAt: op.publishedAt,
            };
            this.db
              .prepare(
                "UPDATE meta SET last_json = ?, pending_json = NULL, op_json = NULL WHERE id = 1",
              )
              .run(JSON.stringify(last));
          } else {
            this.db.exec(
              "UPDATE meta SET pending_json = NULL, op_json = NULL WHERE id = 1;",
            );
          }
          this.syncActiveSlotsCount();
        });
        return;
      }

      case "promote-attempt": {
        let phase = op.phase;
        if (phase === 1) {
          await this.clearColumnWhere("pending_work_id");
          await this.clearColumnWhere(
            "published_work_id",
            `AND NOT EXISTS (
               SELECT 1 FROM attempt_slots a WHERE a.cid = ? AND a.slot_id = s.slot_id
             )`,
            op.cid,
          );
          phase = 2;
          this.tx(() => this.setOp({ ...op, phase: 2 }));
        }
        if (phase === 2) {
          await this.copyAttemptSlotsToColumn(
            op.cid,
            "published_work_id",
            op.afterSlot ?? "",
            (afterSlot) => this.setOp({ ...op, phase: 2, afterSlot }),
          );
          phase = 3;
          this.tx(() => this.setOp({ ...op, phase: 3 }));
        }
        const attempt = this.readAttempt(op.cid);
        this.tx(() => {
          if (attempt) {
            this.db
              .prepare(
                `UPDATE legacy_records
                 SET is_published = CASE
                   WHEN name IN (SELECT name FROM attempt_legacy WHERE cid = ?) THEN 1
                   ELSE 0
                 END,
                 is_pending = 0`,
              )
              .run(op.cid);
            this.addCid(attempt.cid);
            const last: CatalogLastMeta = {
              pr: op.pr,
              cid: attempt.cid,
              snapshotHash: attempt.snapshotHash,
              configCommit: attempt.configCommit,
              slotCount: attempt.slotCount,
              publishedAt: op.publishedAt,
            };
            this.db
              .prepare(
                "UPDATE meta SET last_json = ?, pending_json = NULL WHERE id = 1",
              )
              .run(JSON.stringify(last));
          } else {
            this.db.exec("UPDATE meta SET pending_json = NULL WHERE id = 1;");
          }
        });
        await this.clearAttempts({
          exceptCid: op.keepAttemptCid ?? this.newestCar()?.cid,
        });
        this.tx(() => {
          this.setOp(null);
          this.syncActiveSlotsCount();
        });
        return;
      }

      case "snapshot-attempt": {
        const insAttemptSlot = this.db.prepare(
          "INSERT OR REPLACE INTO attempt_slots (cid, slot_id, work_id) VALUES (?, ?, ?)",
        );
        await this.forEachKeysetChunk<{
          slot_id: string;
          work_id: string | null;
        }>(
          `SELECT slot_id,
                  COALESCE(staged_work_id, pending_work_id, published_work_id) AS work_id
           FROM slots
           WHERE slot_id > ?
           ORDER BY slot_id ASC
           LIMIT ?`,
          op.afterSlot ?? "",
          MUTATE_CHUNK_SIZE,
          (r) => r.slot_id,
          (rows, lastSlot) => {
            this.tx(() => {
              for (const row of rows)
                if (row.work_id)
                  insAttemptSlot.run(op.meta.cid, row.slot_id, row.work_id);
              this.setOp({ ...op, afterSlot: lastSlot });
            });
          },
        );
        if (op.inherit && op.inherit !== op.meta.cid) {
          const keep = this.db.prepare(
            "INSERT OR IGNORE INTO attempt_slots (cid, slot_id, work_id) VALUES (?, ?, ?)",
          );
          await this.forEachKeysetChunk<{ slot_id: string; work_id: string }>(
            `SELECT slot_id, work_id FROM attempt_slots
             WHERE cid = ? AND slot_id > ? ORDER BY slot_id LIMIT ?`,
            "",
            MUTATE_CHUNK_SIZE,
            (r) => r.slot_id,
            (rows) =>
              this.tx(() => {
                for (const row of rows)
                  keep.run(op.meta.cid, row.slot_id, row.work_id);
              }),
            [op.inherit],
          );
        }
        this.tx(() => {
          this.db
            .prepare("DELETE FROM attempt_legacy WHERE cid = ?")
            .run(op.meta.cid);
          this.db
            .prepare(
              "INSERT INTO attempt_legacy (cid, name) SELECT ?, name FROM legacy_records",
            )
            .run(op.meta.cid);
          this.db
            .prepare(
              `INSERT OR REPLACE INTO attempts
                 (cid, snapshot_hash, config_commit, slot_count, changed_count, created_at)
               SELECT ?1, ?2, ?3, COALESCE(?6,
                 (SELECT COUNT(*) FROM attempt_slots WHERE cid = ?1) +
                 (SELECT COUNT(*) FROM attempt_legacy WHERE cid = ?1)), ?4, ?5`,
            )
            .run(
              op.meta.cid,
              op.meta.snapshotHash,
              op.meta.configCommit ?? null,
              op.meta.changedCount,
              op.createdAt,
              // Without the replaced adopted ZIPs, but also without what the
              // new CAR inherits.
              op.inherit ? null : op.meta.slotCount,
            );
          this.setOp(null);
        });
        await this.pruneExcessAttempts();
        return;
      }

      case "commit-attempt-pending": {
        let phase = op.phase;
        if (phase === 1) {
          await this.clearColumnWhere(
            "pending_work_id",
            `AND NOT EXISTS (
               SELECT 1 FROM attempt_slots a WHERE a.cid = ? AND a.slot_id = s.slot_id
             )`,
            op.cid,
          );
          phase = 2;
          this.tx(() => this.setOp({ ...op, phase: 2 }));
        }
        if (phase === 2) {
          await this.copyAttemptSlotsToColumn(
            op.cid,
            "pending_work_id",
            op.afterSlot ?? "",
            (afterSlot) => this.setOp({ ...op, phase: 2, afterSlot }),
          );
          phase = 3;
          this.tx(() => this.setOp({ ...op, phase: 3 }));
        }
        const attempt = this.readAttempt(op.cid);
        this.tx(() => {
          if (attempt) {
            this.db
              .prepare(
                `UPDATE legacy_records
                 SET is_pending = CASE
                   WHEN name IN (SELECT name FROM attempt_legacy WHERE cid = ?) THEN 1
                   ELSE 0
                 END`,
              )
              .run(op.cid);
            this.addCid(attempt.cid);
            const pending: CatalogPendingMeta = {
              pr: op.pr,
              cid: attempt.cid,
              snapshotHash: attempt.snapshotHash,
              configCommit: attempt.configCommit,
              slotCount: attempt.slotCount,
              changedCount: attempt.changedCount,
              proposedAt: op.proposedAt,
            };
            this.db
              .prepare("UPDATE meta SET pending_json = ? WHERE id = 1")
              .run(JSON.stringify(pending));
          }
        });
        // The newest CAR may be proposed again under another configuration.
        const newest = this.newestCar()?.cid;
        await this.clearAttempts({ exceptCid: newest });
        this.tx(() => {
          if (newest === op.cid)
            this.db.exec("UPDATE newest_car SET upload_started = 0");
          this.setOp(null);
          this.syncActiveSlotsCount();
        });
        return;
      }

      case "update-pending-effective": {
        await this.copyEffectiveToColumn(
          "pending_work_id",
          op.afterSlot ?? "",
          (afterSlot) => this.setOp({ ...op, afterSlot }),
        );
        this.tx(() => {
          this.db.exec("UPDATE legacy_records SET is_pending = 1;");
          const pending = this.readMeta().pending;
          if (pending) {
            const updated: CatalogPendingMeta = {
              ...pending,
              snapshotHash: op.snapshotHash,
              slotCount: op.slotCount,
              changedCount: op.changedCount,
            };
            this.db
              .prepare(
                "UPDATE meta SET pending_json = ?, op_json = NULL WHERE id = 1",
              )
              .run(JSON.stringify(updated));
          } else {
            this.setOp(null);
          }
          this.syncActiveSlotsCount();
        });
        return;
      }

      case "recover-published-effective": {
        await this.copyEffectiveToColumn(
          "published_work_id",
          op.afterSlot ?? "",
          (afterSlot) => this.setOp({ ...op, afterSlot }),
        );
        await this.clearAttempts();
        this.tx(() => {
          this.db.exec(
            "UPDATE legacy_records SET is_published = 1, is_pending = 0;",
          );
          this.addCid(op.cid);
          const last: CatalogLastMeta = {
            pr: op.pr,
            cid: op.cid,
            snapshotHash: op.snapshotHash,
            configCommit: op.configCommit,
            slotCount: op.slotCount,
            publishedAt: op.publishedAt,
          };
          this.db
            .prepare(
              "UPDATE meta SET last_json = ?, op_json = NULL WHERE id = 1",
            )
            .run(JSON.stringify(last));
          this.syncActiveSlotsCount();
        });
        return;
      }
    }
  }

  hasCid(cid: string): boolean {
    return Boolean(
      this.db.prepare("SELECT 1 FROM cids WHERE cid = ? LIMIT 1").get(cid),
    );
  }

  private hasPackaged() {
    return this.hasRow("SELECT 1 FROM sqlite_master WHERE name = 'packaged'");
  }

  /** The CAR behind what Atlas lists for this group. */
  carOf(listed: string): string;
  carOf(listed: string | undefined): string | undefined;
  carOf(listed: string | undefined) {
    if (listed === undefined || !this.hasPackaged()) return listed;
    const row = this.db
      .prepare("SELECT cid FROM packaged WHERE list = ?")
      .get(listed) as { cid: string } | undefined;
    return row?.cid ?? listed;
  }

  /** The years whose source archives the CARs of this group may lack. */
  missingYears(): string[] {
    return missingYearsIn(this.db);
  }

  /** The packages of a list, from the oldest year on. */
  yearsOf(list: string): PackagedYear[] {
    if (!hasTable(this.db, "packaged_years")) return [];
    const rows = this.db
      .prepare(
        `SELECT year, root, records,
           (SELECT MIN(at) FROM packaged_years p
            WHERE p.year = y.year AND p.root = y.root) AS since
         FROM packaged_years y WHERE list = ? ORDER BY year`,
      )
      .all(list) as Omit<PackagedYear, "mark">[];
    const mark = hasTable(this.db, "dropped_years")
      ? this.db.prepare(
          "SELECT root, state, at FROM dropped_years WHERE year = ?",
        )
      : undefined;
    return rows.map((row) => ({
      ...row,
      mark: mark?.get(row.year) as PackagedYear["mark"],
    }));
  }

  /** The list under which Atlas has a CAR that went out as packages. */
  packagedAs(cid: string): string | undefined {
    if (!this.hasPackaged()) return undefined;
    const row = this.db
      .prepare(
        "SELECT list FROM packaged WHERE cid = ? ORDER BY rowid DESC LIMIT 1",
      )
      .get(cid) as { list: string } | undefined;
    return row?.list;
  }

  readAttempt(cid: string): AttemptMeta | null {
    const row = this.db
      .prepare(
        `SELECT cid, snapshot_hash, config_commit, slot_count, changed_count
         FROM attempts WHERE cid = ?`,
      )
      .get(cid) as
      | {
          cid: string;
          snapshot_hash: string;
          config_commit: string | null;
          slot_count: number;
          changed_count: number;
        }
      | undefined;
    if (!row) return null;
    return {
      cid: row.cid,
      snapshotHash: row.snapshot_hash,
      ...(row.config_commit ? { configCommit: row.config_commit } : {}),
      slotCount: row.slot_count,
      changedCount: row.changed_count,
    };
  }

  async saveLegacyAdoption(input: {
    adoption: CatalogLegacyAdoption;
    legacyRecords?: Record<string, CatalogLegacyRecord>;
    publishedLegacyNames?: readonly string[];
    pendingLegacyNames?: readonly string[];
    cids?: readonly (string | undefined)[];
    last?: CatalogLastMeta;
    pending?: CatalogPendingMeta;
  }) {
    this.tx(() => {
      const publishedSet = new Set(input.publishedLegacyNames ?? []);
      const pendingSet = new Set(input.pendingLegacyNames ?? []);
      if (input.legacyRecords) {
        const ins = this.db.prepare(
          `INSERT OR REPLACE INTO legacy_records
             (name, sha256, bytes, is_published, is_pending)
           VALUES (?, ?, ?, ?, ?)`,
        );
        for (const [name, rec] of Object.entries(input.legacyRecords)) {
          ins.run(
            name,
            rec.sha256,
            rec.bytes,
            publishedSet.has(name) ? 1 : 0,
            pendingSet.has(name) ? 1 : 0,
          );
        }
      }
      if (input.cids) for (const cid of input.cids) if (cid) this.addCid(cid);
      this.db
        .prepare(
          `UPDATE meta
           SET legacy_adoption_json = ?,
               last_json = COALESCE(?, last_json),
               pending_json = COALESCE(?, pending_json)
           WHERE id = 1`,
        )
        .run(
          JSON.stringify(input.adoption),
          input.last ? JSON.stringify(input.last) : null,
          input.pending ? JSON.stringify(input.pending) : null,
        );
    });
  }

  /** Forgets what was taken, unless the new list starts with the same outputs. */
  async switchPin(targetPin: string, keepCursor = false): Promise<CatalogMeta> {
    const current = this.readMeta();
    if (current.activePin === targetPin) return current;
    await this.startOp({ kind: "switch-pin", targetPin, keepCursor });
    return this.readMeta();
  }

  /** Takes these outputs of the county's list, page by page. */
  async ingestOutputs({
    countyDb,
    key,
    county,
    publicationGroup,
    plan,
    from,
    to,
  }: {
    countyDb: string;
    /** Of the publisher. */
    key: string;
    county: CanonicalCounty;
    publicationGroup: string;
    plan: CountyPlan;
    from: number;
    to: number;
  }) {
    const client = new DatabaseSync(countyDb, {
      readOnly: true,
      timeout: 5000,
    });
    try {
      const db = drizzle({ client });
      for (let at = from; ;) {
        const page = readOutputs(
          () => db,
          county,
          publicationGroup,
          plan.configCommit,
          at,
          Math.min(at + INGEST_PAGE_SIZE, to),
        );
        const items: { idx: number; slot: CatalogWork }[] = [];
        for (const [i, slot] of page.entries()) {
          verifySlotBinding(key, slot, county);
          if (isPlannedProducer(plan, publicationGroup, slot.producer))
            items.push({ idx: at + i, slot });
        }
        const taken = await this.ingestPage({
          pageOffset: at,
          pageLength: page.length,
          items,
        });
        if (taken.nextCursor >= to) return taken;
        at = taken.nextCursor;
      }
    } finally {
      client.close();
    }
  }

  async ingestPage(input: {
    pageOffset: number;
    pageLength: number;
    items: readonly { idx: number; slot: CatalogWork }[];
  }): Promise<{
    nextCursor: number;
    ingestedWorks: number;
    activeSlots: number;
  }> {
    return this.tx(() => {
      const meta = this.rawMeta();
      const already = meta.pin_cursor;
      if (input.pageOffset > already)
        throw new Blocked(
          `Catalog cursor ${already} is behind Restate cursor ${input.pageOffset}; work directory may be missing or stale`,
        );

      const getSlot = this.db.prepare(
        "SELECT staged_work_id FROM slots WHERE slot_id = ?",
      );
      const insWork = this.db.prepare(
        `INSERT OR REPLACE INTO works
           (work_id, archive_sha256, archive_bytes, record_json)
         VALUES (?, ?, ?, ?)`,
      );
      const upsertSlot = this.db.prepare(
        `INSERT INTO slots (slot_id, staged_work_id) VALUES (?, ?)
         ON CONFLICT(slot_id) DO UPDATE SET staged_work_id = excluded.staged_work_id`,
      );

      let ingestedWorks = meta.ingested_works;
      let activeSlots = meta.active_slots;
      const displaced: string[] = [];

      for (const item of input.items) {
        if (item.idx < already) continue;
        const { slot } = item;
        const existing = getSlot.get(slot.slotId) as
          | { staged_work_id: string | null }
          | undefined;
        insWork.run(
          slot.workId,
          slot.archive.sha256,
          slot.archive.bytes,
          JSON.stringify(slot),
        );
        upsertSlot.run(slot.slotId, slot.workId);
        if (!existing) activeSlots++;
        else if (
          existing.staged_work_id &&
          existing.staged_work_id !== slot.workId
        )
          displaced.push(existing.staged_work_id);
        ingestedWorks++;
      }

      if (displaced.length) this.pruneWorkIds(displaced);
      const nextCursor = Math.max(already, input.pageOffset + input.pageLength);
      this.db
        .prepare(
          "UPDATE meta SET pin_cursor = ?, ingested_works = ?, active_slots = ? WHERE id = 1",
        )
        .run(nextCursor, ingestedWorks, activeSlots);

      return { nextCursor, ingestedWorks, activeSlots };
    });
  }

  async computeSnapshotSummary(
    publishedOnly = false,
    previous?: ReadonlyMap<
      string,
      { workId: string; sha256: string; bytes: number } | undefined
    >,
  ): Promise<CatalogSnapshotSummary> {
    const id = publishedOnly ? "s.published_work_id" : CURRENT;
    const hash = createHash("sha256");
    let slotCount = 0;
    let legacyCount = 0;
    let changedCount = 0;

    await this.forEachKeysetChunk<{
      slot_id: string;
      work_id: string | null;
      published_work_id: string | null;
      archive_sha256: string | null;
      archive_bytes: number | null;
    }>(
      `SELECT s.slot_id,
              ${id} AS work_id,
              s.published_work_id,
              w.archive_sha256,
              w.archive_bytes
       FROM slots s
       LEFT JOIN works w
         ON w.work_id = ${id}
       WHERE s.slot_id > ?
       ORDER BY s.slot_id ASC
       LIMIT ?`,
      "",
      READ_CHUNK_SIZE,
      (r) => r.slot_id,
      (rows) => {
        for (const row of rows) {
          if (!row.work_id) continue;
          if (row.archive_sha256 === null || row.archive_bytes === null)
            throw new Blocked(
              `Missing catalog work ${row.work_id} for ${row.slot_id}`,
            );
          // Project only slots still covered by this build back to an earlier cursor.
          const old = previous?.get(row.slot_id);
          if (!old && previous?.has(row.slot_id)) continue;
          hash.update(
            JSON.stringify([
              "slot",
              row.slot_id,
              old?.workId ?? row.work_id,
              old?.sha256 ?? row.archive_sha256,
              old?.bytes ?? row.archive_bytes,
            ]) + "\n",
          );
          slotCount++;
          if (row.published_work_id !== row.work_id) changedCount++;
        }
      },
    );

    const replaced = this.replacedLegacy();
    await this.forEachKeysetChunk<{
      name: string;
      sha256: string;
      bytes: number;
      is_published: number;
    }>(
      `SELECT name, sha256, bytes, is_published
       FROM legacy_records
       WHERE name > ? ${publishedOnly ? "AND is_published=1" : ""}
       ORDER BY name ASC
       LIMIT ?`,
      "",
      READ_CHUNK_SIZE,
      (r) => r.name,
      (rows) => {
        for (const row of rows) {
          if (replaced.has(row.name)) continue;
          hash.update(
            JSON.stringify(["legacy", row.name, row.sha256, row.bytes]) + "\n",
          );
          legacyCount++;
          if (!row.is_published) changedCount++;
        }
      },
    );

    return {
      slotCount,
      totalRecords: slotCount + legacyCount,
      changedCount,
      snapshotHash: hash.digest("hex"),
    };
  }

  async gatherZips(input: GatherInput) {
    return gatherZips(this, this.work, input).catch((e) => {
      // On a full disk the next try needs its space.
      rmSync(input.list, { force: true });
      throw e;
    });
  }

  async forEachSlot(
    fn: (slotId: string, entry: CatalogWork) => Promise<void>,
    mode: InputMode = "effective",
    concurrency = 1,
  ): Promise<void> {
    const id =
      mode === "published" || mode === "replaced"
        ? "s.published_work_id"
        : CURRENT;
    await this.forEachKeysetChunk<WorkRow & { slot_id: string }>(
      `SELECT s.slot_id,
              ${id} AS work_id, w.archive_bytes,w.archive_sha256,w.record_json
       FROM slots s
       LEFT JOIN works w
         ON w.work_id = ${id}
       WHERE s.slot_id > ? AND ${this.inputsOf(mode).slot}
       ORDER BY s.slot_id ASC
       LIMIT ?`,
      "",
      READ_CHUNK_SIZE,
      (r) => r.slot_id,
      async (rows) => {
        const parsed: { slotId: string; work: CatalogWork }[] = [];
        for (const row of rows) {
          if (!row.work_id) continue;
          if (!row.record_json)
            throw new Blocked(
              `Missing catalog work ${row.work_id} for ${row.slot_id}`,
            );
          const work = parseWork(row);
          if (work.slotId !== row.slot_id)
            throw new Blocked(
              "Inconsistent catalog work for slot " + row.slot_id,
            );
          parsed.push({ slotId: row.slot_id, work });
        }
        await runBounded(parsed, concurrency, ({ slotId, work }) =>
          fn(slotId, work),
        );
      },
    );
  }

  async forEachLegacyRecord(
    fn: (name: string, rec: CatalogLegacyRecord) => Promise<void>,
    mode: InputMode = "effective",
    concurrency = 1,
  ): Promise<void> {
    const replaced = this.replacedLegacy();
    await this.forEachKeysetChunk<{
      name: string;
      sha256: string;
      bytes: number;
    }>(
      `SELECT name, sha256, bytes
       FROM legacy_records
       WHERE name > ? AND ${this.inputsOf(mode).legacy}
       ORDER BY name ASC
       LIMIT ?`,
      "",
      READ_CHUNK_SIZE,
      (r) => r.name,
      async (rows) => {
        const kept = rows.filter((row) => !replaced.has(row.name));
        await runBounded(kept, concurrency, (row) =>
          fn(row.name, { sha256: row.sha256, bytes: row.bytes }),
        );
      },
    );
  }

  async recordAttemptFromEffective(meta: AttemptMeta, createdAt: number) {
    await this.clearAttempts({ cid: meta.cid });
    await this.startOp({ kind: "snapshot-attempt", meta, createdAt });
  }

  async commitAttemptToPending(
    cid: string,
    pr: string,
    proposedAt: number,
  ): Promise<CatalogPendingMeta> {
    await this.startOp({
      kind: "commit-attempt-pending",
      phase: 1,
      cid,
      pr,
      proposedAt,
    });
    const pending = this.readMeta().pending;
    if (!pending)
      throw new Blocked(`Missing attempt snapshot ${cid} when recording PR`);
    return pending;
  }

  async clearPending(): Promise<void> {
    await this.startOp({ kind: "clear-pending" });
  }

  async promotePendingToPublished(
    publishedAt: number,
    pr?: string,
    keepAttemptCid?: string,
  ): Promise<{ last?: CatalogLastMeta; publishedSlots: number }> {
    await this.startOp({
      kind: "promote-pending",
      phase: 1,
      pr,
      keepAttemptCid,
      publishedAt,
    });
    return {
      last: this.readMeta().last,
      publishedSlots: this.publishedSlotsCount(),
    };
  }

  async promoteAttemptToPublished(
    cid: string,
    publishedAt: number,
    pr?: string,
    keepAttemptCid?: string,
  ): Promise<{ last?: CatalogLastMeta; publishedSlots: number }> {
    await this.startOp({
      kind: "promote-attempt",
      phase: 1,
      cid,
      pr,
      keepAttemptCid,
      publishedAt,
    });
    return {
      last: this.readMeta().last,
      publishedSlots: this.publishedSlotsCount(),
    };
  }

  async updatePendingFromEffective(
    snapshotHash: string,
    slotCount: number,
    changedCount: number,
  ): Promise<CatalogPendingMeta | undefined> {
    await this.startOp({
      kind: "update-pending-effective",
      snapshotHash,
      slotCount,
      changedCount,
    });
    return this.readMeta().pending;
  }

  async recoverPublishedFromEffective(input: {
    cid: string;
    pr?: string;
    snapshotHash: string;
    configCommit?: string;
    slotCount: number;
    publishedAt: number;
  }): Promise<{ last: CatalogLastMeta; publishedSlots: number }> {
    await this.startOp({ kind: "recover-published-effective", ...input });
    return {
      last: this.readMeta().last!,
      publishedSlots: this.publishedSlotsCount(),
    };
  }

  listRetainedWorks(start: number, count: number): CatalogRetainedPage {
    // One read transaction, so the count belongs to the page.
    this.db.exec("BEGIN");
    try {
      return this.retainedPage(start, count);
    } finally {
      this.db.exec("COMMIT");
    }
  }

  private retainedPage(start: number, count: number): CatalogRetainedPage {
    const total = this.count("SELECT COUNT(*) AS c FROM works");
    if (start >= total) return { items: [], nextOffset: null, total };

    const rows = this.db
      .prepare(
        `SELECT w.record_json,
                EXISTS(SELECT 1 FROM slots s WHERE s.published_work_id = w.work_id) AS is_published,
                (
                  EXISTS(SELECT 1 FROM slots s WHERE s.pending_work_id = w.work_id)
                  OR EXISTS(SELECT 1 FROM attempt_slots a WHERE a.work_id = w.work_id)
                ) AS is_pending,
                EXISTS(SELECT 1 FROM slots s WHERE s.staged_work_id = w.work_id) AS is_staged
         FROM works w
         ORDER BY w.work_id ASC
         LIMIT ? OFFSET ?`,
      )
      .all(count, start) as {
      record_json: string;
      is_published: number;
      is_pending: number;
      is_staged: number;
    }[];

    const items: CatalogRetainedWork[] = rows.map((row) => ({
      ...(JSON.parse(row.record_json) as CatalogWork),
      states: [
        ...(row.is_published ? (["published"] as const) : []),
        ...(row.is_pending ? (["pending"] as const) : []),
        ...(row.is_staged ? (["staged"] as const) : []),
      ],
    }));

    const end = start + items.length;
    return {
      items,
      nextOffset: end < total ? end : null,
      total,
    };
  }
}

type CountInput = { work: string; expected: ExpectedCatalogProgress };

let lastCount: Promise<unknown> = Promise.resolve();

/**
 * `minedCounts` in a thread of its own. It reads all slots, and every heartbeat
 * asks for every group: on the main thread that held up the downloads.
 * One count at a time, because each thread takes about 90 MiB. Only one that
 * ran out of time can still be ending while the next starts.
 */
export function countMined(work: string, expected: ExpectedCatalogProgress) {
  const countMined: CountInput = { work, expected };
  const count = lastCount.then(() =>
    answerOf<CatalogMinedCounts | undefined>(
      new Worker(new URL(import.meta.url), { workerData: { countMined } }),
    ),
  );
  lastCount = count.catch(() => {});
  return count;
}

if (!isMainThread && workerData?.countMined) {
  const { work, expected }: CountInput = workerData.countMined;
  const catalog = await SharedPublisherCatalog.open(work, {
    createIfMissing: false,
    expected,
  });
  let counts: CatalogMinedCounts | undefined;
  try {
    counts = await catalog?.minedCounts();
  } finally {
    await catalog?.close();
  }
  parentPort!.postMessage(counts);
}

if (!isMainThread && workerData?.catalogWriter) {
  let catalog: SharedPublisherCatalog | undefined;
  parentPort!.on("message", async (call: WriteCall | null) => {
    if (!call) {
      await catalog?.close();
      return parentPort!.close();
    }
    let reply: WriteReply;
    try {
      if (call.method === "close") {
        await catalog?.close();
        catalog = undefined;
        return parentPort!.postMessage({});
      }
      catalog ??= (await SharedPublisherCatalog.open(call.work, {
        newer: call.newer,
      }))!;
      const write = catalog[call.method] as (...args: unknown[]) => unknown;
      reply = { result: await Reflect.apply(write, catalog, call.args) };
    } catch (e) {
      const kind = ERRORS.findIndex((known) => e instanceof known);
      reply = { error: e as Error, kind };
    }
    parentPort!.postMessage(reply);
  });
}
