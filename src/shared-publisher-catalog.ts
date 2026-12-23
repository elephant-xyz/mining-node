import { createHash } from "node:crypto";
import { mkdir, stat } from "node:fs/promises";
import { join } from "node:path";
import { DatabaseSync, type SQLInputValue } from "node:sqlite";
import { Blocked } from "./mortgage-publish.ts";
import type { ValidatedOutputRecord } from "./publication-handoff.ts";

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
  // Left out of both, as a preferred transform has their records.
  withheld?: number;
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

export type ExpectedCatalogProgress = {
  legacyChecked?: boolean;
  activePin?: string;
  pinCursor?: number;
  ingestedWorks?: number;
  hasPending?: boolean;
  hasLast?: boolean;
  publishedSlots?: number;
  legacyRecords?: number;
  allowClearedPending?: boolean;
};

type SlotColumn = "published_work_id" | "pending_work_id" | "staged_work_id";

type CatalogOp =
  | { kind: "switch-pin"; targetPin: string }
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
      meta: AttemptMeta;
      createdAt: number;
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
const READ_CHUNK_SIZE = 500;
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
      items.slice(i, i + concurrency).map((item) => fn(item)),
    );
    const failed = settled.find((s) => s.status === "rejected");
    if (failed) throw failed.reason;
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
    expected.hasPending ||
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

// Added after the first version. The previous release ignores these tables.
const PRIORITY_SQL = `
  -- The order of transforms and the identity fields everything below is for.
  CREATE TABLE IF NOT EXISTS priority (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    transforms TEXT NOT NULL,
    fields TEXT NOT NULL
  );

  -- Kept for good: an output can be listed again once its ZIP is gone. The
  -- identity is NULL if the ZIP was gone before it could be read.
  CREATE TABLE IF NOT EXISTS identities (
    work_id TEXT PRIMARY KEY,
    transform_id TEXT NOT NULL,
    identity TEXT
  ) WITHOUT ROWID;
  CREATE INDEX IF NOT EXISTS idx_identities ON identities(identity, transform_id);

  -- Whose record the CAR on Atlas has for each identity, NULL if unknown.
  CREATE TABLE IF NOT EXISTS baseline (
    identity TEXT PRIMARY KEY,
    transform_id TEXT
  ) WITHOUT ROWID;

  -- The CARs whose every record is in the table above once they are merged.
  CREATE TABLE IF NOT EXISTS baseline_cars (
    cid TEXT PRIMARY KEY
  ) WITHOUT ROWID;

  -- Slots left out of the publication in favour of a preferred transform.
  CREATE TABLE IF NOT EXISTS withheld (
    slot_id TEXT PRIMARY KEY
  ) WITHOUT ROWID;
`;

const LATEST =
  "COALESCE(s.staged_work_id, s.pending_work_id, s.published_work_id)";
/** The output of slot `s` that belongs in the publication, if any. */
const EFFECTIVE = `CASE WHEN EXISTS (
    SELECT 1 FROM withheld h WHERE h.slot_id = s.slot_id
  ) THEN NULL ELSE ${LATEST} END`;

export class SharedPublisherCatalog {
  private readonly db: DatabaseSync;
  /** Transform IDs, the preferred first. */
  private order: string[] = [];

  private constructor(db: DatabaseSync) {
    this.db = db;
    if (
      !this.hasRow(
        "SELECT 1 FROM sqlite_master WHERE name = 'withheld' LIMIT 1",
      )
    )
      db.exec(`BEGIN IMMEDIATE; ${PRIORITY_SQL} COMMIT;`);
    this.order = this.savedPriority()?.order ?? [];
    // An unknown producer counts as the preferred one, so only that one can
    // replace its record.
    db.function("producer_rank", (id) =>
      Math.max(0, this.order.indexOf(String(id))),
    );
  }

  static async open(
    work: string,
    options?: {
      createIfMissing?: boolean;
      expected?: ExpectedCatalogProgress;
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
      db = new DatabaseSync(dbPath, { timeout: 5000 });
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

      if (createIfMissing)
        db.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;");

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
          if (!metaRow || metaRow.schema_version !== SCHEMA_VERSION)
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

    const catalog = new SharedPublisherCatalog(db);
    try {
      if (createIfMissing) await catalog.recoverPendingOp();
      if (expected) catalog.verifyExpectedProgress(expected);
    } catch (e) {
      catalog.close();
      wrapSqliteError(e);
    }
    return catalog;
  }

  close() {
    this.db.close();
  }

  // A successful identity-aware build is the proof needed to compact its
  // exact input snapshot after Atlas confirms the same CID. Older catalog
  // entries and unconfirmed attempts alone cannot authorize deletion.
  carBuilds(scope: string | undefined) {
    this.db.exec(`CREATE TABLE IF NOT EXISTS car_builds (
      cid TEXT NOT NULL, snapshot_hash TEXT NOT NULL, scope TEXT NOT NULL,
      compacted INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(cid,snapshot_hash)
    ) WITHOUT ROWID`);
    const first = this.db.prepare("SELECT scope FROM car_builds LIMIT 1").get();
    if (first && first.scope !== scope)
      throw new Blocked(
        "CAR identity or Atlas destination changed. Restore the original publication settings.",
      );
    return {
      record: (cid: string, snapshot: string) => {
        if (!scope) throw new Blocked("Missing CAR identity");
        this.db
          .prepare(
            "INSERT OR IGNORE INTO car_builds(cid,snapshot_hash,scope) VALUES(?,?,?)",
          )
          .run(cid, snapshot, scope);
      },
      needsCompaction: (last: CatalogLastMeta) =>
        Boolean(
          this.db
            .prepare(
              "SELECT 1 FROM car_builds WHERE cid=? AND snapshot_hash=? AND compacted=0",
            )
            .get(last.cid, last.snapshotHash),
        ),
      finish: (last: CatalogLastMeta) =>
        this.db
          .prepare(
            "UPDATE car_builds SET compacted=1 WHERE cid=? AND snapshot_hash=?",
          )
          .run(last.cid, last.snapshotHash),
      attempts: () =>
        this.db
          .prepare("SELECT cid FROM attempts")
          .all()
          .map((r) => String(r.cid)),
    };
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

  private async forEachKeysetChunk<Row>(
    sql: string,
    startAfter: string,
    chunkSize: number,
    keyOf: (row: Row) => string,
    onChunk: (rows: Row[], lastKey: string) => void | Promise<void>,
    params: SQLInputValue[] = [],
  ): Promise<void> {
    const stmt = this.db.prepare(sql);
    let after = startAfter;
    while (true) {
      const rows = stmt.all(...params, after, chunkSize) as Row[];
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
              COUNT(CASE WHEN held IS NULL THEN staged_work_id END) AS records,
              COUNT(CASE WHEN held IS NOT NULL THEN staged_work_id END) AS withheld,
              COUNT(CASE WHEN held IS NOT NULL THEN NULL
                         WHEN staged_work_id = pending_work_id
                           OR staged_work_id = published_work_id
                           OR (COALESCE(pending_work_id, published_work_id) IS NOT NULL
                             AND (SELECT record_json ->> '$.lineage.redoRun' FROM works
                                  WHERE work_id = staged_work_id) IS NOT NULL)
                         THEN 1 END) AS published
       FROM (SELECT s.*, h.slot_id AS held
             FROM slots s LEFT JOIN withheld h USING (slot_id)
             WHERE s.slot_id > ? ORDER BY s.slot_id LIMIT ?)`,
    );
    // One read transaction, so all pages and the cursor belong together.
    this.db.exec("BEGIN");
    try {
      const { pinCursor } = this.readMeta();
      const mined: CatalogMinedCounts = { records: 0, published: 0, pinCursor };
      for (let after: string | null = ""; after !== null;) {
        const row = page.get(after, COUNT_CHUNK_SIZE) as {
          last: string | null;
          records: number;
          published: number;
          withheld: number;
        };
        mined.records += row.records;
        mined.published += row.published;
        if (row.withheld) mined.withheld = (mined.withheld ?? 0) + row.withheld;
        after = row.last;
        await yieldEventLoop();
      }
      return mined;
    } finally {
      this.db.exec("COMMIT");
    }
  }

  legacyRecordsCount(): number {
    return this.count("SELECT COUNT(*) AS c FROM legacy_records");
  }

  hasUnpublishedLegacyRecords() {
    return this.hasRow(
      "SELECT 1 FROM legacy_records WHERE is_published = 0 LIMIT 1",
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
    if (expected.hasPending && !expected.allowClearedPending && !meta.pending)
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

  insertCid(cid: string) {
    this.db.prepare("INSERT OR IGNORE INTO cids (cid) VALUES (?)").run(cid);
  }

  private pruneWorkIds(workIds: Iterable<string>) {
    const delWork = this.db.prepare(
      `DELETE FROM works
       WHERE work_id = ?
         AND NOT EXISTS (SELECT 1 FROM slots WHERE published_work_id = ?)
         AND NOT EXISTS (SELECT 1 FROM slots WHERE pending_work_id = ?)
         AND NOT EXISTS (SELECT 1 FROM slots WHERE staged_work_id = ?)
         AND NOT EXISTS (SELECT 1 FROM attempt_slots WHERE work_id = ?)`,
    );
    for (const id of new Set(workIds)) delWork.run(id, id, id, id, id);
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

  private async pruneExcessAttempts() {
    const old = this.db
      .prepare(
        "SELECT cid FROM attempts ORDER BY created_at DESC LIMIT -1 OFFSET ?",
      )
      .all(MAX_RETAINED_ATTEMPTS) as { cid: string }[];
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
      `SELECT s.slot_id,
              ${EFFECTIVE} AS eff_work_id,
              s.${targetCol} AS prev_work_id
       FROM slots s
       WHERE s.slot_id > ?
       ORDER BY s.slot_id ASC
       LIMIT ?`,
      startAfter,
      MUTATE_CHUNK_SIZE,
      (r) => r.slot_id,
      (rows, lastSlot) => {
        this.tx(() => {
          const displaced: string[] = [];
          for (const row of rows) {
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
        await this.clearColumnWhere("staged_work_id");
        this.tx(() => {
          this.db
            .prepare(
              "UPDATE meta SET active_pin = ?, pin_cursor = 0, op_json = NULL WHERE id = 1",
            )
            .run(op.targetPin);
          this.syncActiveSlotsCount();
        });
        return;
      }

      case "clear-pending": {
        await this.clearColumnWhere("pending_work_id");
        await this.clearAttempts();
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
        await this.clearAttempts({ exceptCid: op.keepAttemptCid });
        await this.recordProducers();
        this.tx(() => {
          const pending = this.readMeta().pending;
          this.db.exec(
            "UPDATE legacy_records SET is_published = is_pending, is_pending = 0;",
          );
          if (pending) {
            this.insertCid(pending.cid);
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
        await this.recordProducers();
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
            this.insertCid(attempt.cid);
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
        await this.clearAttempts({ exceptCid: op.keepAttemptCid });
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
          `SELECT s.slot_id,
                  ${EFFECTIVE} AS work_id
           FROM slots s
           WHERE s.slot_id > ?
           ORDER BY s.slot_id ASC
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
               VALUES (?, ?, ?, ?, ?, ?)`,
            )
            .run(
              op.meta.cid,
              op.meta.snapshotHash,
              op.meta.configCommit ?? null,
              op.meta.slotCount,
              op.meta.changedCount,
              op.createdAt,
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
            this.insertCid(attempt.cid);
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
        await this.clearAttempts();
        this.tx(() => {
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
        await this.recordProducers();
        this.tx(() => {
          this.db.exec(
            "UPDATE legacy_records SET is_published = 1, is_pending = 0;",
          );
          this.insertCid(op.cid);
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

  private savedPriority() {
    const row = this.db
      .prepare("SELECT transforms, fields FROM priority")
      .get() as { transforms: string; fields: string } | undefined;
    return (
      row && {
        order: JSON.parse(row.transforms) as string[],
        fields: JSON.parse(row.fields) as string[],
      }
    );
  }

  /** Remembers whose records are on Atlas, also after their slots move on. */
  private async recordProducers() {
    if (!this.order.length) return;
    const save = this.db.prepare(
      `INSERT INTO baseline (identity, transform_id) VALUES (?, ?)
       ON CONFLICT(identity) DO UPDATE SET transform_id = excluded.transform_id
       WHERE baseline.transform_id IS NULL
          OR producer_rank(excluded.transform_id) < producer_rank(baseline.transform_id)`,
    );
    // A record published before its identity was read came from its slot's
    // transform, unless another transform may have replaced it since.
    const { sole } = this.db
      .prepare(
        `SELECT CASE WHEN
           (SELECT MIN(transform_id) FROM identities WHERE identity IS NULL) =
           (SELECT MAX(transform_id) FROM identities WHERE identity IS NULL)
         THEN 1 END AS sole`,
      )
      .get() as { sole: 1 | null };
    const infer = this.db.prepare(
      "UPDATE baseline SET transform_id = ? WHERE identity = ? AND transform_id IS NULL",
    );
    await this.forEachKeysetChunk<{
      slot_id: string;
      transform_id: string | null;
      identity: string | null;
      next: string | null;
    }>(
      `SELECT s.slot_id, p.transform_id, p.identity, l.identity AS next
       FROM slots s
       LEFT JOIN identities p ON p.work_id = s.published_work_id
       LEFT JOIN identities l ON l.work_id = ${LATEST}
       WHERE s.slot_id > ?
       ORDER BY s.slot_id
       LIMIT ?`,
      "",
      MUTATE_CHUNK_SIZE,
      (row) => row.slot_id,
      (rows) =>
        this.tx(() => {
          for (const { transform_id, identity, next } of rows) {
            if (transform_id === null) continue;
            if (identity !== null) save.run(identity, transform_id);
            else if (sole && next !== null) infer.run(transform_id, next);
          }
        }),
    );
  }

  /**
   * Takes the identities in the CAR on Atlas, unless it was built from known
   * ones. Its records come from an unknown producer, except those in our slots.
   */
  async learnBaseline(cid: string, identities: AsyncIterable<string>) {
    if (this.isBaselineKnown(cid)) return;
    this.db.exec("DELETE FROM baseline");
    const save = this.db.prepare(
      "INSERT OR IGNORE INTO baseline (identity, transform_id) VALUES (?, NULL)",
    );
    let chunk: string[] = [];
    const flush = () => {
      this.tx(() => {
        for (const identity of chunk) save.run(identity);
      });
      chunk = [];
    };
    for await (const identity of identities)
      if (chunk.push(identity) === MUTATE_CHUNK_SIZE) flush();
    flush();
    await this.recordProducers();
    this.baselineKnown(cid);
  }

  isBaselineKnown(cid: string) {
    return Boolean(
      this.db.prepare("SELECT 1 FROM baseline_cars WHERE cid = ?").get(cid),
    );
  }

  /** Call for a CAR built on a known baseline from identified outputs. */
  baselineKnown(cid: string) {
    this.db
      .prepare("INSERT OR IGNORE INTO baseline_cars (cid) VALUES (?)")
      .run(cid);
  }

  /**
   * Leaves an output out of the publication while a preferred transform has a
   * record with the same identity, here or on Atlas. It stays staged, so it
   * comes back if that ever changes. Runs before each build, because any new
   * output can change the outcome. `read` gives null if the ZIP is gone.
   */
  async prioritize(
    order: string[] | undefined,
    fields: string[] | undefined,
    read: (work: CatalogWork) => Promise<string | null>,
    concurrency = 1,
  ) {
    const saved = this.savedPriority();
    const next = {
      order: order ?? saved?.order,
      fields: fields ?? saved?.fields,
    };
    if (!next.order || !next.fields) return;
    this.order = next.order;
    this.tx(() => {
      if (saved && JSON.stringify(saved.fields) !== JSON.stringify(next.fields))
        this.db.exec(
          "DELETE FROM identities; DELETE FROM baseline; DELETE FROM baseline_cars;",
        );
      this.db
        .prepare(
          "INSERT OR REPLACE INTO priority (id, transforms, fields) VALUES (1, ?, ?)",
        )
        .run(JSON.stringify(next.order), JSON.stringify(next.fields));
    });

    const save = this.db.prepare(
      "INSERT INTO identities (work_id, transform_id, identity) VALUES (?, ?, ?)",
    );
    const isPublished = this.db.prepare(
      "SELECT 1 FROM slots WHERE published_work_id = ?",
    );
    await this.forEachKeysetChunk<{
      work_id: string;
      record_json: string | null;
    }>(
      `SELECT w.work_id,
              CASE WHEN i.work_id IS NULL THEN w.record_json END AS record_json
       FROM works w LEFT JOIN identities i ON i.work_id = w.work_id
       WHERE w.work_id > ?
       ORDER BY w.work_id
       LIMIT ?`,
      "",
      READ_CHUNK_SIZE,
      (row) => row.work_id,
      async (rows) => {
        const found: [string, string, string | null][] = [];
        await runBounded(rows, concurrency, async (row) => {
          if (row.record_json === null) return;
          const work = JSON.parse(row.record_json) as CatalogWork;
          const identity = await read(work);
          // Without its ZIP, an output that is not on Atlas stops the build.
          if (identity !== null || isPublished.get(row.work_id))
            found.push([row.work_id, work.producer.transformId, identity]);
        });
        this.tx(() => {
          for (const row of found) save.run(...row);
        });
      },
    );
    await this.recordProducers();
    await this.withhold();

    if (order) return;
    const left = this.withheldCount();
    if (left)
      throw new Blocked(
        `publish.priority was removed, but ${left} outputs are held back by it and would replace preferred records. Restore it, or first stop publishing the other transform in the county manifest`,
      );
    this.order = [];
    this.tx(() =>
      this.db.exec(
        "DELETE FROM priority; DELETE FROM withheld; DELETE FROM baseline; DELETE FROM baseline_cars;",
      ),
    );
  }

  private async withhold() {
    const add = this.db.prepare(
      "INSERT OR IGNORE INTO withheld (slot_id) VALUES (?)",
    );
    const remove = this.db.prepare("DELETE FROM withheld WHERE slot_id = ?");
    await this.forEachKeysetChunk<{ slot_id: string; outranked: number }>(
      `SELECT s.slot_id,
              i.identity IS NOT NULL AND (
                EXISTS (
                  SELECT 1 FROM baseline b
                  WHERE b.identity = i.identity
                    AND producer_rank(b.transform_id) < producer_rank(i.transform_id)
                ) OR EXISTS (
                  SELECT 1 FROM identities other
                  WHERE other.identity = i.identity
                    AND producer_rank(other.transform_id) < producer_rank(i.transform_id)
                    AND EXISTS (
                      SELECT 1 FROM slots s
                      WHERE (s.staged_work_id = other.work_id
                             OR s.pending_work_id = other.work_id
                             OR s.published_work_id = other.work_id)
                        AND ${LATEST} = other.work_id
                    )
                )
              ) AS outranked
       FROM slots s
       LEFT JOIN identities i ON i.work_id = ${LATEST}
       WHERE s.slot_id > ?
       ORDER BY s.slot_id
       LIMIT ?`,
      "",
      MUTATE_CHUNK_SIZE,
      (row) => row.slot_id,
      (rows) =>
        this.tx(() => {
          for (const row of rows)
            (row.outranked ? add : remove).run(row.slot_id);
        }),
    );
  }

  withheldCount() {
    return this.count(
      "SELECT COUNT(*) AS c FROM withheld JOIN slots USING (slot_id)",
    );
  }

  hasCid(cid: string): boolean {
    return Boolean(
      this.db.prepare("SELECT 1 FROM cids WHERE cid = ? LIMIT 1").get(cid),
    );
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

  saveLegacyAdoption(input: {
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
      if (input.cids)
        for (const cid of input.cids) if (cid) this.insertCid(cid);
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

  async switchPin(targetPin: string): Promise<CatalogMeta> {
    const current = this.readMeta();
    if (current.activePin === targetPin) return current;
    await this.startOp({ kind: "switch-pin", targetPin });
    return this.readMeta();
  }

  ingestPage(input: {
    pageOffset: number;
    pageLength: number;
    items: readonly { idx: number; slot: CatalogWork }[];
  }): {
    nextCursor: number;
    ingestedWorks: number;
    activeSlots: number;
  } {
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
  ): Promise<CatalogSnapshotSummary> {
    const id = publishedOnly ? "s.published_work_id" : EFFECTIVE;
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
          hash.update(
            JSON.stringify([
              "slot",
              row.slot_id,
              row.work_id,
              row.archive_sha256,
              row.archive_bytes,
            ]) + "\n",
          );
          slotCount++;
          if (row.published_work_id !== row.work_id) changedCount++;
        }
      },
    );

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

  buildInputBytes(deltaOnly: boolean) {
    const filter = deltaOnly
      ? " WHERE w.work_id IS NOT s.published_work_id"
      : "";
    const inputs = this.db
      .prepare(`SELECT SUM(w.archive_bytes) AS bytes FROM slots s JOIN works w
      ON w.work_id=${EFFECTIVE}${filter}`)
      .get()!;
    const legacy = this.db
      .prepare(
        "SELECT SUM(bytes) AS bytes FROM legacy_records" +
          (deltaOnly ? " WHERE is_published=0" : ""),
      )
      .get()!;
    return Number(inputs.bytes) + Number(legacy.bytes);
  }

  async forEachSlot(
    fn: (slotId: string, entry: CatalogWork) => Promise<void>,
    mode: "effective" | "changes" | "published" = "effective",
    concurrency = 1,
  ): Promise<void> {
    const id = mode === "published" ? "s.published_work_id" : EFFECTIVE;
    await this.forEachKeysetChunk<{
      slot_id: string;
      work_id: string | null;
      archive_bytes: number;
      archive_sha256: string;
      record_json: string | null;
    }>(
      `SELECT s.slot_id,
              ${id} AS work_id, w.archive_bytes,w.archive_sha256,w.record_json
       FROM slots s
       LEFT JOIN works w
         ON w.work_id = ${id}
       WHERE s.slot_id > ? ${mode === "changes" ? "AND w.work_id IS NOT s.published_work_id" : ""}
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
          const work = JSON.parse(row.record_json) as CatalogWork;
          if (
            work.workId !== row.work_id ||
            work.slotId !== row.slot_id ||
            work.archive.sha256 !== row.archive_sha256 ||
            work.archive.bytes !== row.archive_bytes
          )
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
    mode: "effective" | "changes" | "published" = "effective",
    concurrency = 1,
  ): Promise<void> {
    await this.forEachKeysetChunk<{
      name: string;
      sha256: string;
      bytes: number;
    }>(
      `SELECT name, sha256, bytes
       FROM legacy_records
       WHERE name > ? ${mode === "effective" ? "" : mode === "changes" ? "AND is_published=0" : "AND is_published=1"}
       ORDER BY name ASC
       LIMIT ?`,
      "",
      READ_CHUNK_SIZE,
      (r) => r.name,
      async (rows) => {
        await runBounded(rows, concurrency, (row) =>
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
