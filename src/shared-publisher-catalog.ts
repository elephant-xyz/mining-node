import { createHash } from "node:crypto";
import { mkdir, stat } from "node:fs/promises";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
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

export type CatalogCounts = {
  ingestedWorks: number;
  activeSlots: number;
  publishedSlots: number;
  pendingSlots: number;
  legacyRecords: number;
};

export type CatalogSnapshotSummary = {
  slotCount: number;
  legacyCount: number;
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
  schema_version: number;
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
const MAX_RETAINED_ATTEMPTS = 5;

const yieldEventLoop = () =>
  new Promise<void>((resolve) => setImmediate(resolve));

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
  // SQLITE_CORRUPT (11), SQLITE_NOTADB (26), SQLITE_FORMAT (24), SQLITE_CANTOPEN (14)
  if (
    err.errcode === 11 ||
    err.errcode === 24 ||
    err.errcode === 26 ||
    err.errcode === 14
  )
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
    slot_id TEXT NOT NULL,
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

export class SharedPublisherCatalog {
  private readonly db: DatabaseSync;
  private closed = false;

  private constructor(db: DatabaseSync) {
    this.db = db;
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
    const dbPath = catalogDbPath(work);
    const info = await stat(dbPath).catch((e: NodeJS.ErrnoException) => {
      if (e.code === "ENOENT") return null;
      throw e;
    });

    if (!info) {
      if (hasExpectedProgress(expected))
        throw new Blocked(
          "Publisher catalog is missing while Restate has prior progress; restore work directory before continuing",
        );
      if (!createIfMissing) return null;
      await mkdir(work, { recursive: true });
    } else if (!info.isFile() || info.size === 0) {
      throw new Blocked(
        "Publisher catalog is empty or truncated; restore work directory before continuing",
      );
    }

    let db: DatabaseSync | undefined;
    try {
      db = new DatabaseSync(dbPath, { timeout: 5000 });
      db.exec("PRAGMA busy_timeout = 5000;");
      if (!info) {
        db.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;");
        db.exec("BEGIN IMMEDIATE;");
        try {
          db.exec(SCHEMA_SQL);
          db.prepare(
            "INSERT OR IGNORE INTO meta (id, schema_version) VALUES (1, ?)",
          ).run(SCHEMA_VERSION);
          db.exec("COMMIT;");
        } catch (e) {
          db.exec("ROLLBACK;");
          throw e;
        }
      } else {
        const table = db
          .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'meta'",
          )
          .get() as { name: string } | undefined;
        if (!table)
          throw new Blocked(
            "Publisher catalog is incomplete or corrupted; restore work directory before continuing",
          );
        const metaRow = db
          .prepare("SELECT schema_version FROM meta WHERE id = 1")
          .get() as { schema_version: number } | undefined;
        if (!metaRow || metaRow.schema_version !== SCHEMA_VERSION)
          throw new Blocked(
            `Publisher catalog has invalid schema metadata (${metaRow?.schema_version ?? "missing"}); restore work directory before continuing`,
          );
        if (createIfMissing)
          db.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;");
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
    if (this.closed) return;
    this.closed = true;
    this.db.close();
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

  private rawMeta(): MetaRow {
    const row = this.db
      .prepare(
        `SELECT schema_version, active_pin, pin_cursor, ingested_works, active_slots,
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
    return {
      ...(row.active_pin !== null ? { activePin: row.active_pin } : {}),
      pinCursor: row.pin_cursor,
      ingestedWorks: row.ingested_works,
      activeSlots: row.active_slots,
      ...(row.legacy_adoption_json
        ? {
            legacyAdoption: JSON.parse(
              row.legacy_adoption_json,
            ) as CatalogLegacyAdoption,
          }
        : {}),
      ...(row.pending_json
        ? { pending: JSON.parse(row.pending_json) as CatalogPendingMeta }
        : {}),
      ...(row.last_json
        ? { last: JSON.parse(row.last_json) as CatalogLastMeta }
        : {}),
    };
  }

  readCounts(): CatalogCounts {
    const row = this.rawMeta();
    const publishedSlots = Number(
      (
        this.db
          .prepare(
            "SELECT COUNT(*) AS c FROM slots WHERE published_work_id IS NOT NULL",
          )
          .get() as { c: number }
      ).c,
    );
    const pendingSlots = Number(
      (
        this.db
          .prepare(
            "SELECT COUNT(*) AS c FROM slots WHERE pending_work_id IS NOT NULL",
          )
          .get() as { c: number }
      ).c,
    );
    const legacyRecords = Number(
      (
        this.db.prepare("SELECT COUNT(*) AS c FROM legacy_records").get() as {
          c: number;
        }
      ).c,
    );
    return {
      ingestedWorks: row.ingested_works,
      activeSlots: row.active_slots,
      publishedSlots,
      pendingSlots,
      legacyRecords,
    };
  }

  private verifyExpectedProgress(expected: ExpectedCatalogProgress) {
    const meta = this.readMeta();
    const counts = this.readCounts();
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
    if ((expected.publishedSlots ?? 0) > 0 && counts.publishedSlots === 0)
      throw new Blocked(
        "Publisher catalog lost published slots tracked by Restate; restore work directory before continuing",
      );
    if ((expected.legacyRecords ?? 0) > 0 && counts.legacyRecords === 0)
      throw new Blocked(
        "Publisher catalog lost adopted legacy records tracked by Restate; restore work directory before continuing",
      );
  }

  private setOp(op: CatalogOp | null) {
    this.db
      .prepare("UPDATE meta SET op_json = ? WHERE id = 1")
      .run(op ? JSON.stringify(op) : null);
  }

  private syncActiveSlotsCount() {
    const active = Number(
      (
        this.db.prepare("SELECT COUNT(*) AS c FROM slots").get() as {
          c: number;
        }
      ).c,
    );
    this.db
      .prepare("UPDATE meta SET active_slots = ? WHERE id = 1")
      .run(active);
    return active;
  }

  private pruneWorkIds(workIds: Iterable<string>) {
    const checkPub = this.db.prepare(
      "SELECT 1 FROM slots WHERE published_work_id = ? LIMIT 1",
    );
    const checkPend = this.db.prepare(
      "SELECT 1 FROM slots WHERE pending_work_id = ? LIMIT 1",
    );
    const checkStg = this.db.prepare(
      "SELECT 1 FROM slots WHERE staged_work_id = ? LIMIT 1",
    );
    const checkAtt = this.db.prepare(
      "SELECT 1 FROM attempt_slots WHERE work_id = ? LIMIT 1",
    );
    const delWork = this.db.prepare("DELETE FROM works WHERE work_id = ?");
    for (const id of new Set(workIds)) {
      if (
        !checkPub.get(id) &&
        !checkPend.get(id) &&
        !checkStg.get(id) &&
        !checkAtt.get(id)
      )
        delWork.run(id);
    }
  }

  private async clearSlotColumn(col: "staged_work_id" | "pending_work_id") {
    const selectChunk = this.db.prepare(
      `SELECT slot_id, ${col} AS work_id FROM slots WHERE ${col} IS NOT NULL LIMIT ?`,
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
    while (true) {
      const processed = this.tx(() => {
        const rows = selectChunk.all(MUTATE_CHUNK_SIZE) as {
          slot_id: string;
          work_id: string;
        }[];
        if (!rows.length) return 0;
        const displaced: string[] = [];
        for (const row of rows) {
          clearRow.run(row.slot_id);
          deleteEmpty.run(row.slot_id);
          displaced.push(row.work_id);
        }
        this.pruneWorkIds(displaced);
        return rows.length;
      });
      if (processed < MUTATE_CHUNK_SIZE) break;
      await yieldEventLoop();
    }
  }

  private async clearAttemptSlots(options?: {
    cid?: string;
    exceptCid?: string;
  }) {
    const cid = options?.cid;
    const exceptCid = options?.exceptCid;
    const selectChunk = cid
      ? this.db.prepare(
          "SELECT cid, slot_id, work_id FROM attempt_slots WHERE cid = ? LIMIT ?",
        )
      : exceptCid
        ? this.db.prepare(
            "SELECT cid, slot_id, work_id FROM attempt_slots WHERE cid != ? LIMIT ?",
          )
        : this.db.prepare(
            "SELECT cid, slot_id, work_id FROM attempt_slots LIMIT ?",
          );
    const delSlot = this.db.prepare(
      "DELETE FROM attempt_slots WHERE cid = ? AND slot_id = ?",
    );
    while (true) {
      const processed = this.tx(() => {
        const rows = (
          cid
            ? selectChunk.all(cid, MUTATE_CHUNK_SIZE)
            : exceptCid
              ? selectChunk.all(exceptCid, MUTATE_CHUNK_SIZE)
              : selectChunk.all(MUTATE_CHUNK_SIZE)
        ) as { cid: string; slot_id: string; work_id: string }[];
        if (!rows.length) return 0;
        const displaced: string[] = [];
        for (const row of rows) {
          delSlot.run(row.cid, row.slot_id);
          displaced.push(row.work_id);
        }
        this.pruneWorkIds(displaced);
        return rows.length;
      });
      if (processed < MUTATE_CHUNK_SIZE) break;
      await yieldEventLoop();
    }
  }

  private async clearAllAttempts(exceptCid?: string) {
    await this.clearAttemptSlots(exceptCid ? { exceptCid } : undefined);
    this.tx(() => {
      if (exceptCid) {
        this.db
          .prepare("DELETE FROM attempt_legacy WHERE cid != ?")
          .run(exceptCid);
        this.db.prepare("DELETE FROM attempts WHERE cid != ?").run(exceptCid);
      } else {
        this.db.exec("DELETE FROM attempt_legacy; DELETE FROM attempts;");
      }
    });
  }

  private async pruneExcessAttempts() {
    const old = this.db
      .prepare(
        "SELECT cid FROM attempts ORDER BY created_at DESC LIMIT -1 OFFSET ?",
      )
      .all(MAX_RETAINED_ATTEMPTS) as { cid: string }[];
    for (const { cid } of old) {
      await this.clearAttemptSlots({ cid });
      this.tx(() => {
        this.db.prepare("DELETE FROM attempt_legacy WHERE cid = ?").run(cid);
        this.db.prepare("DELETE FROM attempts WHERE cid = ?").run(cid);
      });
    }
  }

  private async clearUnmatchedTargetColumn(
    targetCol: "published_work_id" | "pending_work_id",
    cid: string,
  ) {
    const selectChunk = this.db.prepare(
      `SELECT s.slot_id, s.${targetCol} AS work_id
       FROM slots s
       WHERE s.${targetCol} IS NOT NULL
         AND NOT EXISTS (
           SELECT 1 FROM attempt_slots a
           WHERE a.cid = ? AND a.slot_id = s.slot_id
         )
       LIMIT ?`,
    );
    const clearRow = this.db.prepare(
      `UPDATE slots SET ${targetCol} = NULL WHERE slot_id = ?`,
    );
    const deleteEmpty = this.db.prepare(
      `DELETE FROM slots
       WHERE slot_id = ?
         AND published_work_id IS NULL
         AND pending_work_id IS NULL
         AND staged_work_id IS NULL`,
    );
    while (true) {
      const processed = this.tx(() => {
        const rows = selectChunk.all(cid, MUTATE_CHUNK_SIZE) as {
          slot_id: string;
          work_id: string;
        }[];
        if (!rows.length) return 0;
        const displaced: string[] = [];
        for (const row of rows) {
          clearRow.run(row.slot_id);
          deleteEmpty.run(row.slot_id);
          displaced.push(row.work_id);
        }
        this.pruneWorkIds(displaced);
        return rows.length;
      });
      if (processed < MUTATE_CHUNK_SIZE) break;
      await yieldEventLoop();
    }
  }

  private async copyAttemptSlotsToColumn(
    cid: string,
    targetCol: "published_work_id" | "pending_work_id",
    startAfter: string,
    saveCursor: (afterSlot: string) => void,
  ) {
    const selectChunk = this.db.prepare(
      `SELECT a.slot_id, a.work_id, s.${targetCol} AS prev_work_id
       FROM attempt_slots a
       LEFT JOIN slots s ON s.slot_id = a.slot_id
       WHERE a.cid = ? AND a.slot_id > ?
       ORDER BY a.slot_id ASC
       LIMIT ?`,
    );
    const upsert = this.db.prepare(
      `INSERT INTO slots (slot_id, ${targetCol}) VALUES (?, ?)
       ON CONFLICT(slot_id) DO UPDATE SET ${targetCol} = excluded.${targetCol}`,
    );
    let after = startAfter;
    while (true) {
      const next = this.tx(() => {
        const rows = selectChunk.all(cid, after, MUTATE_CHUNK_SIZE) as {
          slot_id: string;
          work_id: string;
          prev_work_id: string | null;
        }[];
        if (!rows.length) return null;
        const displaced: string[] = [];
        for (const row of rows) {
          upsert.run(row.slot_id, row.work_id);
          if (row.prev_work_id && row.prev_work_id !== row.work_id)
            displaced.push(row.prev_work_id);
        }
        if (displaced.length) this.pruneWorkIds(displaced);
        const lastSlot = rows[rows.length - 1].slot_id;
        saveCursor(lastSlot);
        return { count: rows.length, lastSlot };
      });
      if (!next || next.count < MUTATE_CHUNK_SIZE) break;
      after = next.lastSlot;
      await yieldEventLoop();
    }
  }

  private async copyEffectiveToColumn(
    targetCol: "published_work_id" | "pending_work_id",
    startAfter: string,
    saveCursor: (afterSlot: string) => void,
  ) {
    const selectChunk = this.db.prepare(
      `SELECT slot_id,
              COALESCE(staged_work_id, pending_work_id, published_work_id) AS eff_work_id,
              ${targetCol} AS prev_work_id
       FROM slots
       WHERE slot_id > ?
       ORDER BY slot_id ASC
       LIMIT ?`,
    );
    const update = this.db.prepare(
      `UPDATE slots SET ${targetCol} = ? WHERE slot_id = ?`,
    );
    let after = startAfter;
    while (true) {
      const next = this.tx(() => {
        const rows = selectChunk.all(after, MUTATE_CHUNK_SIZE) as {
          slot_id: string;
          eff_work_id: string | null;
          prev_work_id: string | null;
        }[];
        if (!rows.length) return null;
        const displaced: string[] = [];
        for (const row of rows) {
          if (!row.eff_work_id) continue;
          if (row.prev_work_id !== row.eff_work_id) {
            update.run(row.eff_work_id, row.slot_id);
            if (row.prev_work_id) displaced.push(row.prev_work_id);
          }
        }
        if (displaced.length) this.pruneWorkIds(displaced);
        const lastSlot = rows[rows.length - 1].slot_id;
        saveCursor(lastSlot);
        return { count: rows.length, lastSlot };
      });
      if (!next || next.count < MUTATE_CHUNK_SIZE) break;
      after = next.lastSlot;
      await yieldEventLoop();
    }
  }

  async recoverPendingOp(): Promise<void> {
    const opJson = this.rawMeta().op_json;
    if (!opJson) return;
    await this.runOp(JSON.parse(opJson) as CatalogOp);
  }

  private async runOp(op: CatalogOp): Promise<void> {
    switch (op.kind) {
      case "switch-pin": {
        await this.clearSlotColumn("staged_work_id");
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
        await this.clearSlotColumn("pending_work_id");
        await this.clearAllAttempts();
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
          const sel = this.db.prepare(
            `SELECT slot_id, published_work_id AS work_id
             FROM slots
             WHERE published_work_id IS NOT NULL AND pending_work_id IS NULL
             LIMIT ?`,
          );
          const clear = this.db.prepare(
            "UPDATE slots SET published_work_id = NULL WHERE slot_id = ?",
          );
          const delEmpty = this.db.prepare(
            `DELETE FROM slots
             WHERE slot_id = ?
               AND published_work_id IS NULL
               AND pending_work_id IS NULL
               AND staged_work_id IS NULL`,
          );
          while (true) {
            const processed = this.tx(() => {
              const rows = sel.all(MUTATE_CHUNK_SIZE) as {
                slot_id: string;
                work_id: string;
              }[];
              if (!rows.length) return 0;
              const displaced: string[] = [];
              for (const row of rows) {
                clear.run(row.slot_id);
                delEmpty.run(row.slot_id);
                displaced.push(row.work_id);
              }
              this.pruneWorkIds(displaced);
              return rows.length;
            });
            if (processed < MUTATE_CHUNK_SIZE) break;
            await yieldEventLoop();
          }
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
          while (true) {
            const processed = this.tx(() => {
              const rows = sel.all(MUTATE_CHUNK_SIZE) as {
                slot_id: string;
                pending_work_id: string;
                published_work_id: string | null;
              }[];
              if (!rows.length) return 0;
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
            if (processed < MUTATE_CHUNK_SIZE) break;
            await yieldEventLoop();
          }
          phase = 3;
          this.tx(() => this.setOp({ ...op, phase: 3 }));
        }
        await this.clearAllAttempts(op.keepAttemptCid);
        this.tx(() => {
          const pending = this.readMeta().pending;
          this.db.exec(
            "UPDATE legacy_records SET is_published = is_pending, is_pending = 0;",
          );
          if (pending) {
            this.db
              .prepare("INSERT OR IGNORE INTO cids (cid) VALUES (?)")
              .run(pending.cid);
            const last: CatalogLastMeta = {
              pr: op.pr ?? pending.pr,
              cid: pending.cid,
              snapshotHash: pending.snapshotHash,
              ...(pending.configCommit
                ? { configCommit: pending.configCommit }
                : {}),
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
          await this.clearSlotColumn("pending_work_id");
          await this.clearUnmatchedTargetColumn("published_work_id", op.cid);
          phase = 2;
          this.tx(() => this.setOp({ ...op, phase: 2, afterSlot: "" }));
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
          if (attempt) {
            this.db
              .prepare("INSERT OR IGNORE INTO cids (cid) VALUES (?)")
              .run(attempt.cid);
            const last: CatalogLastMeta = {
              ...(op.pr ? { pr: op.pr } : {}),
              cid: attempt.cid,
              snapshotHash: attempt.snapshotHash,
              ...(attempt.configCommit
                ? { configCommit: attempt.configCommit }
                : {}),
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
        await this.clearAllAttempts(op.keepAttemptCid);
        this.tx(() => {
          this.setOp(null);
          this.syncActiveSlotsCount();
        });
        return;
      }

      case "snapshot-attempt": {
        const selectChunk = this.db.prepare(
          `SELECT slot_id,
                  COALESCE(staged_work_id, pending_work_id, published_work_id) AS work_id
           FROM slots
           WHERE slot_id > ?
           ORDER BY slot_id ASC
           LIMIT ?`,
        );
        const insAttemptSlot = this.db.prepare(
          "INSERT OR REPLACE INTO attempt_slots (cid, slot_id, work_id) VALUES (?, ?, ?)",
        );
        let after = op.afterSlot ?? "";
        while (true) {
          const next = this.tx(() => {
            const rows = selectChunk.all(after, MUTATE_CHUNK_SIZE) as {
              slot_id: string;
              work_id: string | null;
            }[];
            if (!rows.length) return null;
            for (const row of rows)
              if (row.work_id)
                insAttemptSlot.run(op.meta.cid, row.slot_id, row.work_id);
            const lastSlot = rows[rows.length - 1].slot_id;
            this.setOp({ ...op, afterSlot: lastSlot });
            return { count: rows.length, lastSlot };
          });
          if (!next || next.count < MUTATE_CHUNK_SIZE) break;
          after = next.lastSlot;
          await yieldEventLoop();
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
          await this.clearUnmatchedTargetColumn("pending_work_id", op.cid);
          phase = 2;
          this.tx(() => this.setOp({ ...op, phase: 2, afterSlot: "" }));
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
          this.db
            .prepare(
              `UPDATE legacy_records
               SET is_pending = CASE
                 WHEN name IN (SELECT name FROM attempt_legacy WHERE cid = ?) THEN 1
                 ELSE 0
               END`,
            )
            .run(op.cid);
          if (attempt) {
            this.db
              .prepare("INSERT OR IGNORE INTO cids (cid) VALUES (?)")
              .run(attempt.cid);
            const pending: CatalogPendingMeta = {
              pr: op.pr,
              cid: attempt.cid,
              snapshotHash: attempt.snapshotHash,
              ...(attempt.configCommit
                ? { configCommit: attempt.configCommit }
                : {}),
              slotCount: attempt.slotCount,
              changedCount: attempt.changedCount,
              proposedAt: op.proposedAt,
            };
            this.db
              .prepare("UPDATE meta SET pending_json = ? WHERE id = 1")
              .run(JSON.stringify(pending));
          }
        });
        await this.clearAllAttempts();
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
        await this.clearAllAttempts();
        this.tx(() => {
          this.db.exec(
            "UPDATE legacy_records SET is_published = 1, is_pending = 0;",
          );
          this.db
            .prepare("INSERT OR IGNORE INTO cids (cid) VALUES (?)")
            .run(op.cid);
          const last: CatalogLastMeta = {
            ...(op.pr ? { pr: op.pr } : {}),
            cid: op.cid,
            snapshotHash: op.snapshotHash,
            ...(op.configCommit ? { configCommit: op.configCommit } : {}),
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

  addCids(cids: readonly (string | undefined)[]) {
    this.tx(() => {
      const ins = this.db.prepare(
        "INSERT OR IGNORE INTO cids (cid) VALUES (?)",
      );
      for (const cid of cids) if (cid) ins.run(cid);
    });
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
      if (input.cids) {
        const insCid = this.db.prepare(
          "INSERT OR IGNORE INTO cids (cid) VALUES (?)",
        );
        for (const cid of input.cids) if (cid) insCid.run(cid);
      }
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
    const op: CatalogOp = { kind: "switch-pin", targetPin };
    this.tx(() => this.setOp(op));
    await this.runOp(op);
    return this.readMeta();
  }

  ingestPage(input: {
    pageOffset: number;
    pageLength: number;
    items: readonly { idx: number; eligible: boolean; slot: CatalogWork }[];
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
           (work_id, slot_id, archive_sha256, archive_bytes, record_json)
         VALUES (?, ?, ?, ?, ?)`,
      );
      const upsertSlot = this.db.prepare(
        `INSERT INTO slots (slot_id, staged_work_id) VALUES (?, ?)
         ON CONFLICT(slot_id) DO UPDATE SET staged_work_id = excluded.staged_work_id`,
      );

      let ingestedWorks = meta.ingested_works;
      let activeSlots = meta.active_slots;
      const displaced: string[] = [];

      for (const item of input.items) {
        if (item.idx < already || !item.eligible) continue;
        const { slot } = item;
        const existing = getSlot.get(slot.slotId) as
          | { staged_work_id: string | null }
          | undefined;
        insWork.run(
          slot.workId,
          slot.slotId,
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

  async computeSnapshotSummary(): Promise<CatalogSnapshotSummary> {
    const hash = createHash("sha256");
    let slotCount = 0;
    let changedCount = 0;
    let afterSlot = "";

    const slotStmt = this.db.prepare(
      `SELECT s.slot_id,
              COALESCE(s.staged_work_id, s.pending_work_id, s.published_work_id) AS work_id,
              s.published_work_id,
              w.archive_sha256,
              w.archive_bytes
       FROM slots s
       LEFT JOIN works w
         ON w.work_id = COALESCE(s.staged_work_id, s.pending_work_id, s.published_work_id)
       WHERE s.slot_id > ?
       ORDER BY s.slot_id ASC
       LIMIT ?`,
    );

    while (true) {
      const rows = slotStmt.all(afterSlot, READ_CHUNK_SIZE) as {
        slot_id: string;
        work_id: string | null;
        published_work_id: string | null;
        archive_sha256: string | null;
        archive_bytes: number | null;
      }[];
      if (!rows.length) break;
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
      afterSlot = rows[rows.length - 1].slot_id;
      if (rows.length < READ_CHUNK_SIZE) break;
      await yieldEventLoop();
    }

    let legacyCount = 0;
    let afterLegacy = "";
    const legacyStmt = this.db.prepare(
      `SELECT name, sha256, bytes, is_published
       FROM legacy_records
       WHERE name > ?
       ORDER BY name ASC
       LIMIT ?`,
    );

    while (true) {
      const rows = legacyStmt.all(afterLegacy, READ_CHUNK_SIZE) as {
        name: string;
        sha256: string;
        bytes: number;
        is_published: number;
      }[];
      if (!rows.length) break;
      for (const row of rows) {
        hash.update(
          JSON.stringify(["legacy", row.name, row.sha256, row.bytes]) + "\n",
        );
        legacyCount++;
        if (!row.is_published) changedCount++;
      }
      afterLegacy = rows[rows.length - 1].name;
      if (rows.length < READ_CHUNK_SIZE) break;
      await yieldEventLoop();
    }

    return {
      slotCount,
      legacyCount,
      totalRecords: slotCount + legacyCount,
      changedCount,
      snapshotHash: hash.digest("hex"),
    };
  }

  async forEachEffectiveSlot(
    fn: (slotId: string, entry: CatalogWork) => Promise<void>,
  ): Promise<void> {
    const stmt = this.db.prepare(
      `SELECT s.slot_id,
              COALESCE(s.staged_work_id, s.pending_work_id, s.published_work_id) AS work_id,
              w.record_json
       FROM slots s
       LEFT JOIN works w
         ON w.work_id = COALESCE(s.staged_work_id, s.pending_work_id, s.published_work_id)
       WHERE s.slot_id > ?
       ORDER BY s.slot_id ASC
       LIMIT ?`,
    );
    let after = "";
    while (true) {
      const rows = stmt.all(after, READ_CHUNK_SIZE) as {
        slot_id: string;
        work_id: string | null;
        record_json: string | null;
      }[];
      if (!rows.length) break;
      for (const row of rows) {
        if (!row.work_id) continue;
        if (!row.record_json)
          throw new Blocked(
            `Missing catalog work ${row.work_id} for ${row.slot_id}`,
          );
        await fn(row.slot_id, JSON.parse(row.record_json) as CatalogWork);
      }
      after = rows[rows.length - 1].slot_id;
      if (rows.length < READ_CHUNK_SIZE) break;
      await yieldEventLoop();
    }
  }

  async forEachLegacyRecord(
    fn: (name: string, rec: CatalogLegacyRecord) => Promise<void>,
  ): Promise<void> {
    const stmt = this.db.prepare(
      `SELECT name, sha256, bytes
       FROM legacy_records
       WHERE name > ?
       ORDER BY name ASC
       LIMIT ?`,
    );
    let after = "";
    while (true) {
      const rows = stmt.all(after, READ_CHUNK_SIZE) as {
        name: string;
        sha256: string;
        bytes: number;
      }[];
      if (!rows.length) break;
      for (const row of rows)
        await fn(row.name, { sha256: row.sha256, bytes: row.bytes });
      after = rows[rows.length - 1].name;
      if (rows.length < READ_CHUNK_SIZE) break;
      await yieldEventLoop();
    }
  }

  async recordAttemptFromEffective(meta: AttemptMeta, createdAt: number) {
    // Clear any prior rows for this same CID before repopulating.
    await this.clearAttemptSlots({ cid: meta.cid });
    const op: CatalogOp = {
      kind: "snapshot-attempt",
      meta,
      createdAt,
      afterSlot: "",
    };
    this.tx(() => this.setOp(op));
    await this.runOp(op);
  }

  async commitAttemptToPending(
    cid: string,
    pr: string,
    proposedAt: number,
  ): Promise<CatalogPendingMeta> {
    const op: CatalogOp = {
      kind: "commit-attempt-pending",
      phase: 1,
      cid,
      pr,
      proposedAt,
      afterSlot: "",
    };
    this.tx(() => this.setOp(op));
    await this.runOp(op);
    const pending = this.readMeta().pending;
    if (!pending)
      throw new Blocked(`Missing attempt snapshot ${cid} when recording PR`);
    return pending;
  }

  async clearPending(): Promise<void> {
    const op: CatalogOp = { kind: "clear-pending" };
    this.tx(() => this.setOp(op));
    await this.runOp(op);
  }

  async promotePendingToPublished(
    publishedAt: number,
    pr?: string,
    keepAttemptCid?: string,
  ): Promise<{ last?: CatalogLastMeta; publishedSlots: number }> {
    const op: CatalogOp = {
      kind: "promote-pending",
      phase: 1,
      ...(pr ? { pr } : {}),
      ...(keepAttemptCid ? { keepAttemptCid } : {}),
      publishedAt,
    };
    this.tx(() => this.setOp(op));
    await this.runOp(op);
    return {
      last: this.readMeta().last,
      publishedSlots: this.readCounts().publishedSlots,
    };
  }

  async promoteAttemptToPublished(
    cid: string,
    publishedAt: number,
    pr?: string,
    keepAttemptCid?: string,
  ): Promise<{ last?: CatalogLastMeta; publishedSlots: number }> {
    const op: CatalogOp = {
      kind: "promote-attempt",
      phase: 1,
      cid,
      ...(pr ? { pr } : {}),
      ...(keepAttemptCid ? { keepAttemptCid } : {}),
      publishedAt,
      afterSlot: "",
    };
    this.tx(() => this.setOp(op));
    await this.runOp(op);
    return {
      last: this.readMeta().last,
      publishedSlots: this.readCounts().publishedSlots,
    };
  }

  async updatePendingFromEffective(
    snapshotHash: string,
    slotCount: number,
    changedCount: number,
  ): Promise<CatalogPendingMeta | undefined> {
    const op: CatalogOp = {
      kind: "update-pending-effective",
      snapshotHash,
      slotCount,
      changedCount,
      afterSlot: "",
    };
    this.tx(() => this.setOp(op));
    await this.runOp(op);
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
    const op: CatalogOp = {
      kind: "recover-published-effective",
      ...input,
      afterSlot: "",
    };
    this.tx(() => this.setOp(op));
    await this.runOp(op);
    return {
      last: this.readMeta().last!,
      publishedSlots: this.readCounts().publishedSlots,
    };
  }

  listRetainedWorks(start: number, count: number): CatalogRetainedPage {
    const total = Number(
      (
        this.db.prepare("SELECT COUNT(*) AS c FROM works").get() as {
          c: number;
        }
      ).c,
    );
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
