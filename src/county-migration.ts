// Moves a county's progress, once, from the previous release's Restate objects
// and files into the county database. The old copies are only read and stay
// where they are. The county does no other work until this has succeeded.
import {
  closeSync,
  existsSync,
  openSync,
  readdirSync,
  readFileSync,
  readSync,
  statSync,
} from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { StringDecoder } from "node:string_decoder";
import { setTimeout as sleep } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import {
  isMainThread,
  parentPort,
  Worker,
  workerData,
} from "node:worker_threads";
import * as r from "@restatedev/restate-sdk";
import { getColumns, type InferInsertModel } from "drizzle-orm";
import { getTableConfig, type SQLiteTable } from "drizzle-orm/sqlite-core";
import {
  createArtifactStore,
  MissingArtifact,
  type ArtifactIntegrity,
} from "./artifact-store.ts";
import type { Config } from "./config.ts";
import { openCountyDb } from "./county-db.ts";
import type { CountyPlan, PinnedCountyPlan } from "./county-plan.ts";
import * as tables from "./county-schema.ts";
import { errText, type AssemblyJobState } from "./dataset-dispatch.ts";
import {
  assembleConsumerId,
  buildConsumer,
  assertArchiveRef,
  normalizeTransformCounts,
  sourceArchiveKey,
  sourceArtifactKey,
  sourceConsumersFromPlan,
  sourceRecordKey,
  transformConsumerId,
  type ArchiveConsumerSpec,
  type AssemblyState,
  type CanonicalCounty,
  type DatasetCounts,
  type DatasetMeta,
  type InputArchiveRecord,
  type SourcePrerequisiteState,
  type StorageArchiveRef,
  type TransformStatus,
} from "./input-state.ts";
import { groupKey } from "./mortgage-publish.ts";
import type {
  PublicationHandoffStatus,
  ValidatedOutputRecord,
} from "./publication-handoff.ts";
import type { SourceProgress } from "./source-worker.ts";

export type MigrationInput = {
  admin: string;
  root: string;
  storage: Config["storage"];
  county: CanonicalCounty;
  /** Its present name in the configuration. */
  name?: string;
};

/** Where the old progress and the database disagree: ids and field names only. */
export type Difference = { store: string; id: string; problem: string };

export type MigrationResult = {
  state: "migrated" | "waiting" | "failed";
  reason?: string;
  differences?: number;
  /** The first few differences. */
  samples?: Difference[];
  /** Rows per table. */
  counts?: Record<string, number>;
};

const SAMPLES = 20;
const TABLES = [
  tables.county,
  tables.sources,
  tables.requests,
  tables.records,
  tables.steps,
  tables.datasets,
  tables.publications,
];

export async function migrateCounty(
  o: MigrationInput,
): Promise<MigrationResult> {
  const { $client: client } = openCountyDb(o.root, o.county.fips);
  try {
    // Migration builds temporary copies of all county tables and indexes.
    client.exec("PRAGMA temp_store = FILE;");
    // Nothing below may touch a county that already works from its database.
    if (
      client.prepare("SELECT 1 FROM county WHERE migrated_at IS NOT NULL").get()
    )
      return { state: "migrated" };

    const busy = await stopOldWork(o);
    if (busy.waiting) return { state: "waiting", reason: busy.waiting };

    await transaction(client, async () => {
      for (const table of TABLES)
        client.exec(`DELETE FROM ${getTableConfig(table).name}`);
      await readOldStores(o, client, () => {});
    });

    // Read everything a second time, into temporary tables of the same names,
    // and compare those with what was saved.
    let differences = 0;
    const samples: Difference[] = [];
    const report: Report = (store, id, problem) => {
      if (differences++ < SAMPLES) samples.push({ store, id, problem });
    };
    createTemporaryTables(client);
    await transaction(client, async () => {
      await readOldStores(o, client, report);
      checkZips(o, client, report);
      for (const table of TABLES) compareTable(client, table, report);
    });
    const counts = Object.fromEntries(
      TABLES.map((table) => {
        const { name } = getTableConfig(table);
        const { n } = client
          .prepare(`SELECT count(*) AS n FROM main.${name}`)
          .get()!;
        return [name, Number(n)];
      }),
    );
    if (differences)
      return {
        state: "failed",
        reason: "The database does not match the old progress",
        differences,
        samples,
        counts,
      };
    const late = await stopOldWork(o);
    if (late.waiting || late.stopped)
      return {
        state: "waiting",
        reason: late.waiting ?? "Old work was still arriving during the copy",
      };
    client.prepare("UPDATE main.county SET migrated_at = ?").run(Date.now());
    return { state: "migrated", counts };
  } finally {
    client.close();
  }
}

// Saving rows blocks this thread for longer than Restate keeps an idle
// connection, and a request on a closed one fails.
const FRESH = { connection: "close" };

/** Ends the county's unfinished calls from the previous release. */
async function stopOldWork(o: MigrationInput) {
  const ofCounty = keyStartsWith(o.county.fips + "~", "target_service_key");
  const sources = [...(await countyPlans(o)).keys()].map((name) =>
    keyStartsWith(name + "~", "target_service_key"),
  );
  // These are keyed by archive, so the record tells the county.
  const archives = `target_service_key IN (SELECT service_key FROM state
    WHERE service_name = 'InputArchive' AND ${recordOf(o.county.fips)})`;
  const unfinished = `SELECT id, target_service_name AS service, status,
      last_failure_error_code AS failure FROM sys_invocation
    WHERE status <> 'completed'
      AND target_handler_name NOT IN ('status', 'lookupSlot')
      AND target_handler_name NOT LIKE 'list%'
      AND ((target_service_name IN ('TransformWorker', 'DatasetAssembler',
            'DatasetTracker', 'PublicationHandoff', 'SharedPublisher') AND ${ofCounty})
        OR (target_service_name IN ('InputCleanup', 'InputArchive') AND ${archives})
        ${sources.map((s) => `OR (target_service_name = 'SourceWorker' AND ${s})`).join(" ")})`;
  let stopped = 0;
  const idleLooks = new Map<string, number>();
  for (let round = 0; round < 50; round++) {
    const stop: string[] = [];
    let publishing = false;
    for await (const call of query<{
      id: string;
      service: string;
      status: string;
      failure?: string | null;
    }>(o.admin, unfinished)) {
      // A publisher that has begun may be uploading or opening a pull request:
      // then it says "running". One begun by the old code (RT0016) cannot go on
      // in this version. After a few failures Restate forgets the reason and
      // only says "ready", which one about to start also says for a moment.
      const idle = ["ready", "paused"].includes(call.status)
        ? (idleLooks.get(call.id) ?? 0) + 1
        : 0;
      idleLooks.set(call.id, idle);
      const begun =
        call.service === "SharedPublisher" &&
        call.status !== "pending" &&
        call.status !== "scheduled" &&
        call.failure !== "RT0016" &&
        idle < 5;
      if (begun) publishing = true;
      else stop.push(call.id);
    }
    // Look for about a second before saying that a publisher is at work.
    if (!stop.length && !(publishing && round < 5))
      return {
        stopped,
        waiting: publishing ? "Waiting for a publisher to finish" : undefined,
      };
    for (let i = 0; i < stop.length; i += 20)
      await Promise.all(
        stop.slice(i, i + 20).map(async (id) => {
          const res = await fetch(`${o.admin}/invocations/${id}/kill`, {
            method: "PATCH",
            headers: FRESH,
          });
          // It ended by itself, just now (409) or longer ago (404).
          if (!res.ok && res.status !== 404 && res.status !== 409)
            throw Error("A call could not be stopped: HTTP " + res.status);
        }),
      );
    stopped += stop.length;
    if (round) await sleep(200);
  }
  throw Error("The county's old work keeps coming back");
}

type Report = (store: string, id: string, problem: string) => void;

async function transaction(client: DatabaseSync, work: () => Promise<void>) {
  client.exec("BEGIN IMMEDIATE");
  try {
    await work();
    client.exec("COMMIT");
  } catch (e) {
    client.exec("ROLLBACK");
    throw e;
  }
}

/** Once these exist, a plain table name means the temporary table. */
function createTemporaryTables(client: DatabaseSync) {
  const created = client.prepare(
    "SELECT sql FROM main.sqlite_master WHERE sql IS NOT NULL AND tbl_name = ? ORDER BY type DESC",
  );
  for (const table of TABLES)
    for (const { sql } of created.all(getTableConfig(table).name))
      client.exec(
        String(sql)
          .replace("CREATE TABLE ", "CREATE TABLE temp.")
          .replace("INDEX ", "INDEX temp."),
      );
}

function compareTable(
  client: DatabaseSync,
  table: SQLiteTable,
  report: Report,
) {
  const { name, columns, primaryKeys } = getTableConfig(table);
  const keys = primaryKeys[0]?.columns ?? columns.filter((c) => c.primary);
  const others = columns.filter((c) => !keys.includes(c));
  const id = (side: string) =>
    keys.map((k) => `${side}.${k.name}`).join(" || '~' || ");
  const join = (from: string, to: string) =>
    `FROM ${from}.${name} a LEFT JOIN ${to}.${name} b ON ${keys
      .map((k) => `a.${k.name} = b.${k.name}`)
      .join(" AND ")}`;
  const missing = (from: string, to: string, problem: string) => {
    for (const row of client
      .prepare(
        `SELECT ${id("a")} AS id ${join(from, to)} WHERE b.${keys[0].name} IS NULL`,
      )
      .iterate())
      report(name, String(row.id), problem);
  };
  missing("temp", "main", "missing from the database");
  missing("main", "temp", "not in the old progress");
  const differs = others.map((c) => `a.${c.name} IS NOT b.${c.name}`);
  for (const row of client
    .prepare(
      `SELECT ${id("a")} AS id, ${differs.map((d, i) => `${d} AS d${i}`).join(", ")}
        ${join("temp", "main")} WHERE b.${keys[0].name} IS NOT NULL AND (${differs.join(" OR ")})`,
    )
    .iterate())
    report(
      name,
      String(row.id),
      "differs in " +
        others
          .filter((_, i) => row["d" + i])
          .map((c) => c.name)
          .join(", "),
    );
}

/** Streams the rows of a Restate admin query, whatever their number. */
async function* query<T>(admin: string, sql: string): AsyncGenerator<T> {
  const res = await fetch(admin + "/query", {
    method: "POST",
    headers: {
      ...FRESH,
      accept: "application/json",
      "content-type": "application/json",
    },
    body: JSON.stringify({ query: sql }),
  });
  if (!res.ok || !res.body)
    throw Error("Restate could not be read: HTTP " + res.status);
  // The answer is {"rows":[{…},{…}]}. A quote inside a value is escaped, so
  // },{" can only be the border between two rows.
  const head = '{"rows":[';
  let text = "";
  let started = false;
  for await (const chunk of res.body.pipeThrough(new TextDecoderStream())) {
    text += chunk;
    if (!started) {
      if (text.length < head.length) continue;
      if (!text.startsWith(head)) throw Error("Unexpected answer from Restate");
      text = text.slice(head.length);
      started = true;
    }
    let from = 0;
    for (let at; (at = text.indexOf('},{"', from)) >= 0; from = at + 2)
      yield parse<T>(text.slice(from, at + 1), "Restate answer");
    text = text.slice(from);
  }
  if (!started || !text.endsWith("]}"))
    throw Error("The answer from Restate was cut off");
  if (text !== "]}") yield parse<T>(text.slice(0, -2), "Restate answer");
}

// The parser's own message quotes the text, which can hold personal data.
function parse<T>(text: string, what: string): T {
  try {
    return JSON.parse(text);
  } catch {
    throw Error("Invalid JSON in " + what);
  }
}

const quote = (text: string) => `'${text.replaceAll("'", "''")}'`;
const keyStartsWith = (prefix: string, column = "service_key") =>
  `substr(${column}, 1, ${prefix.length}) = ${quote(prefix)}`;

// Quotes are escaped inside text, so this only finds the record's own county.
const recordOf = (fips: string) =>
  `key = 'record' AND value_utf8 LIKE '%"fips":"${fips}"%'`;

async function* oldState(admin: string, service: string, where: string) {
  for await (const row of query<{
    service_key: string;
    key: string;
    value_utf8?: string | null;
  }>(
    admin,
    `SELECT service_key, key, value_utf8 FROM state WHERE service_name = '${service}' AND ${where}`,
  )) {
    const place = `${service}/${row.service_key} ${row.key}`;
    if (row.value_utf8 == null) throw Error("Unreadable value at " + place);
    yield {
      key: row.service_key,
      name: row.key,
      // The caller knows which type the old release stored there.
      value: parse<unknown>(row.value_utf8, place),
    };
  }
}

/** The county's names in the configuration, with the plan pinned for each. */
async function countyPlans(o: MigrationInput) {
  const plans = new Map<string, CountyPlan>();
  for await (const { name, value } of oldState(
    o.admin,
    "HarvestFleet",
    keyStartsWith("plan:", "key"),
  )) {
    const { plan } = value as PinnedCountyPlan;
    if (plan.fips === o.county.fips) plans.set(name.slice(5), plan);
  }
  return plans;
}

function inserter(client: DatabaseSync) {
  const prepared = new Map<SQLiteTable, (row: object) => void>();
  return <T extends SQLiteTable>(table: T, row: InferInsertModel<T>) => {
    let run = prepared.get(table);
    if (!run) {
      const columns = Object.entries(getColumns(table));
      const insert = client.prepare(
        `INSERT INTO ${getTableConfig(table).name} (${columns.map(([, c]) => c.name).join(", ")})
          VALUES (${columns.map(() => "?").join(", ")})`,
      );
      run = (values) => {
        const given = values as Record<string, unknown>;
        insert.run(
          ...columns.map(([key, column]) => {
            const value = given[key] ?? column.default ?? null;
            return value === null
              ? null
              : (column.mapToDriverValue(value) as string | number);
          }),
        );
      };
      prepared.set(table, run);
    }
    run(row as object);
  };
}

/** Numbered entries, such as rec:0, rec:1: complete when none is skipped. */
class Numbered {
  count = 0;
  last = -1;
  add(index: number) {
    this.count++;
    this.last = Math.max(this.last, index);
  }
  // An entry is written before the total, so a stopped handler can leave one
  // entry more than the total says.
  matches(total: number) {
    return (
      this.count === this.last + 1 &&
      (this.count === total || this.count === total + 1)
    );
  }
}

const entry = <K, V>(map: Map<K, V>, key: K, create: () => V): V => {
  let value = map.get(key);
  if (value === undefined) map.set(key, (value = create()));
  return value;
};

// A step in progress was stopped, so it is ready to run again.
const stopped = <T extends string>(status: T) =>
  status === "running" ? "ready" : (status as Exclude<T, "running">);

/** Fills the county's tables from the old stores. */
async function readOldStores(
  o: MigrationInput,
  client: DatabaseSync,
  report: Report,
) {
  const { fips } = o.county;
  const insert = inserter(client);
  const ofCounty = keyStartsWith(fips + "~");
  /** Every field must have a column in the table, or be one of `others`. */
  const allKnown = (
    store: string,
    id: string,
    value: object,
    table: SQLiteTable,
    ...others: string[]
  ) => {
    const known = [...Object.keys(getColumns(table)), ...others];
    const unknown = Object.keys(value).filter((name) => !known.includes(name));
    if (unknown.length)
      report(store, id, "unknown field " + unknown.join(", "));
  };
  const sameCounty = (store: string, id: string, county: CanonicalCounty) => {
    if (!isDeepStrictEqual(county, o.county))
      report(store, id, "differs in county");
  };
  client.exec(`DROP TABLE IF EXISTS temp.pins;
    DROP TABLE IF EXISTS temp.outputs;
    CREATE TEMP TABLE pins (work_id TEXT PRIMARY KEY, publication_group TEXT, config_commit TEXT, position INTEGER);
    CREATE TEMP TABLE outputs (archive_id TEXT, consumer_id TEXT, recorded_at INTEGER, PRIMARY KEY (archive_id, consumer_id));`);

  insert(tables.county, o.county);
  await readRecords();
  const metas = await readTrackers();
  await readTransformWorkers();
  await readPublications();
  await readSources(metas);
  settle();

  async function readRecords() {
    for await (const { key, value } of oldState(
      o.admin,
      "InputArchive",
      // One that cannot be read may belong to this county, so it is reported.
      `(${recordOf(fips)} OR value_utf8 IS NULL)`,
    )) {
      const { archiveId, county, archive, consumers, cleanup, ...record } =
        value as InputArchiveRecord;
      allKnown("InputArchive", key, record, tables.records);
      sameCounty("InputArchive", key, county);
      if (archiveId !== key) report("InputArchive", key, "differs in id");
      if (archive.kind !== "storage")
        throw Error("Not a stored archive: " + key);
      assertArchiveRef(archive);
      insert(tables.records, {
        archiveId: key,
        ...record,
        location: archive.location,
        sha256: archive.sha256,
        bytes: archive.bytes,
        ...oldCleanup(key, archive, cleanup),
      });
      for (const [consumerId, consumer] of Object.entries(consumers)) {
        const { status, ...step } = consumer;
        allKnown("InputArchive", `${key} ${consumerId}`, step, tables.steps);
        if (step.consumerId !== consumerId)
          report("InputArchive", `${key} ${consumerId}`, "differs in id");
        insert(tables.steps, {
          ...step,
          archiveId: key,
          configCommit: record.configCommit,
          status: stopped(status),
        });
      }
    }
  }

  function oldCleanup(
    key: string,
    archive: StorageArchiveRef,
    cleanup: InputArchiveRecord["cleanup"],
  ) {
    if (!cleanup) return {};
    const {
      phase,
      attempt,
      alreadyMissing,
      lastError,
      nextRetryAt,
      updatedAt,
      ...rest
    } = cleanup;
    allKnown("InputArchive", key, rest, tables.records);
    const common = { cleanupAttempt: attempt, cleanupUpdatedAt: updatedAt };
    // Stopped between deleting the ZIP and noting it.
    if (
      phase === "deleting" &&
      !existsSync(join(o.storage.root, archive.location))
    )
      return {
        ...common,
        cleanupPhase: "deleted" as const,
        cleanupAlreadyMissing: true,
      };
    return {
      ...common,
      cleanupPhase: phase,
      cleanupAlreadyMissing: alreadyMissing,
      cleanupError: lastError,
      cleanupRetryAt: nextRetryAt,
    };
  }

  /** The old index of records per dataset: a second opinion on the records. */
  async function readTrackers() {
    type Tracker = {
      meta?: DatasetMeta;
      counts?: DatasetCounts;
      assembly?: AssemblyState;
      sources: Map<string, SourcePrerequisiteState>;
      records: Numbered;
      states: number;
      tallies: Map<string, Record<TransformStatus, number>>;
      behind: number;
      inputs: Map<string, Numbered>;
      seenInputs: Map<string, number>;
    };
    const jobs = new Map<string, AssemblyJobState>();
    for await (const { key, name, value } of oldState(
      o.admin,
      "DatasetAssembler",
      ofCounty,
    )) {
      if (name === "job") jobs.set(key, value as AssemblyJobState);
      else report("DatasetAssembler", key, "unknown entry");
    }
    const stepStatus = client.prepare(
      "SELECT status FROM steps WHERE archive_id = ? AND consumer_id = ?",
    );
    const trackers = new Map<string, Tracker>();
    for await (const { key, name, value } of oldState(
      o.admin,
      "DatasetTracker",
      ofCounty,
    )) {
      const tracker = entry(trackers, key, (): Tracker => ({
        sources: new Map(),
        records: new Numbered(),
        states: 0,
        tallies: new Map(),
        behind: 0,
        inputs: new Map(),
        seenInputs: new Map(),
      }));
      const datasetId = key.split("~")[1];
      const [family, first, second] = name.split(":");
      if (name === "meta") tracker.meta = value as DatasetMeta;
      else if (name === "counts") tracker.counts = value as DatasetCounts;
      else if (name === "assembly") tracker.assembly = value as AssemblyState;
      else if (family === "src")
        tracker.sources.set(first, value as SourcePrerequisiteState);
      else if (family === "rec") tracker.records.add(Number(first));
      else if (family === "recState") {
        tracker.states++;
        for (const [transformId, status] of Object.entries(
          value as Record<string, TransformStatus>,
        )) {
          entry(tracker.tallies, transformId, normalizeTransformCounts)[
            status
          ]++;
          const step = stepStatus.get(
            first,
            transformConsumerId(datasetId, transformId),
          );
          if (!step)
            report("DatasetTracker", `${key} ${first}`, "has no record");
          else if (step.status !== stopped(status)) {
            // The record is written first, so only the index can be behind.
            if (status === "completed" || status === "skipped")
              report("DatasetTracker", `${key} ${first}`, "differs in status");
            else tracker.behind++;
          }
        }
      } else if (family === "srcRef") {
        entry(tracker.inputs, first, () => new Numbered()).add(Number(second));
        const archiveId = String(value);
        if (!stepStatus.get(archiveId, assembleConsumerId(datasetId)))
          report("DatasetTracker", `${key} ${archiveId}`, "has no record");
      } else if (family === "hasSrcRef")
        tracker.seenInputs.set(first, (tracker.seenInputs.get(first) ?? 0) + 1);
      // recReason only repeats the reason on the record.
      else if (family !== "recReason")
        report("DatasetTracker", key, "unknown entry");
    }

    const metas: DatasetMeta[] = [];
    for (const [key, tracker] of trackers) {
      const wrong = (problem: string) => report("DatasetTracker", key, problem);
      const { meta, counts, assembly } = tracker;
      if (!meta || !counts) {
        wrong("missing meta or counts");
        continue;
      }
      metas.push(meta);
      sameCounty("DatasetTracker", key, meta.county);
      // Stopping one call can let the next one start and be stopped as well.
      if (tracker.behind > tracker.tallies.size) wrong("differs in status");
      if (
        !tracker.records.matches(counts.readyRecords) ||
        tracker.states < counts.readyRecords ||
        tracker.states > tracker.records.count
      )
        wrong("differs in number of records");
      let off = 0;
      for (const id of new Set([
        ...tracker.tallies.keys(),
        ...Object.keys(counts.transforms),
      ])) {
        const tally = normalizeTransformCounts(tracker.tallies.get(id));
        const total = normalizeTransformCounts(counts.transforms[id]);
        for (const status of Object.keys(tally) as TransformStatus[])
          off += Math.abs(tally[status] - total[status]);
      }
      // One status change, or one new record, can be missing from the totals.
      if (
        off > (tracker.states > counts.readyRecords ? tracker.tallies.size : 2)
      )
        wrong("differs in totals");

      if (!meta.assemble) continue;
      const completedSources: Record<string, number> = {};
      for (const sourceId of meta.sources) {
        const source = tracker.sources.get(sourceId);
        const inputs = tracker.inputs.get(sourceId) ?? new Numbered();
        const seen = tracker.seenInputs.get(sourceId) ?? 0;
        if (
          !source ||
          !inputs.matches(source.recordCount) ||
          seen < inputs.count ||
          seen > inputs.count + 1
        )
          wrong("differs in number of inputs from " + sourceId);
        if (source?.sourceComplete)
          completedSources[sourceId] = source.completedAt!;
      }
      if (!assembly) {
        wrong("missing assembly");
        continue;
      }
      allKnown("DatasetTracker", key, assembly, tables.datasets);
      insert(tables.datasets, {
        datasetId: meta.datasetId,
        configCommit: meta.configCommit,
        sources: meta.sources,
        transforms: meta.transforms,
        completedSources,
        ...assembly,
        job: jobs.get(key),
      });
      jobs.delete(key);
    }
    for (const key of jobs.keys())
      report("DatasetAssembler", key, "has no dataset");

    // The other way round: only the record being added when work was stopped
    // may be missing from the index.
    for (const row of client
      .prepare(
        `SELECT steps.dataset_id, steps.config_commit, steps.kind, count(*) AS steps,
          count(DISTINCT CASE steps.kind WHEN 'transform' THEN consumer_id ELSE source_id END) AS one_each
          FROM steps JOIN records USING (archive_id) GROUP BY 1, 2, 3`,
      )
      .all()) {
      const key = `${fips}~${row.dataset_id}~${row.config_commit}`;
      const tracker = trackers.get(key);
      let known = 0;
      if (row.kind === "transform")
        for (const tally of tracker?.tallies.values() ?? [])
          for (const n of Object.values(tally)) known += n;
      else
        for (const { count } of tracker?.inputs.values() ?? []) known += count;
      if (Number(row.steps) - known > Number(row.one_each))
        report("DatasetTracker", key, `does not list every ${row.kind} step`);
    }
    return metas;
  }

  /** When failed steps are due again. */
  async function readTransformWorkers() {
    const retry = client.prepare(
      `UPDATE steps SET retry_attempt = ?, next_retry_at = ?
        WHERE archive_id = ? AND consumer_id = ? AND status IN ('ready', 'failed')`,
    );
    const exists = client.prepare(
      "SELECT 1 FROM steps WHERE archive_id = ? AND consumer_id = ?",
    );
    // The worker listed 50 retries; the rest shared one timer.
    const retryOthers = client.prepare(
      `UPDATE steps SET retry_attempt = ?, next_retry_at = ?
        WHERE config_commit = ? AND consumer_id = ? AND status = 'failed' AND retry_attempt IS NULL`,
    );
    for await (const { key, name, value } of oldState(
      o.admin,
      "TransformWorker",
      ofCounty,
    )) {
      // These answer a repeated operator request and stay where they are.
      if (name.startsWith("reprocessReq:")) continue;
      if (name !== "state") {
        report("TransformWorker", key, "unknown entry");
        continue;
      }
      const { retries, retryOverflow, overflowDue, overflowAttempt } =
        value as {
          retries: { archiveId: string; attempt: number; due: number }[];
          retryOverflow?: boolean;
          overflowDue?: number;
          overflowAttempt?: number;
        };
      const [, datasetId, transformId, commit] = key.split("~");
      const consumerId = transformConsumerId(datasetId, transformId);
      for (const { archiveId, attempt, due } of retries) {
        retry.run(attempt, due, archiveId, consumerId);
        if (!exists.get(archiveId, consumerId))
          report("TransformWorker", `${key} ${archiveId}`, "has no record");
      }
      if (retryOverflow)
        retryOthers.run(
          overflowAttempt ?? null,
          overflowDue ?? null,
          commit,
          consumerId,
        );
    }
  }

  async function readPublications() {
    type Handoff = {
      meta?: PublicationHandoffStatus;
      totals: Map<string, number>;
      pins: Map<string, Numbered>;
      works: Map<string, number>;
      slots: number;
      slotIndex: Numbered;
    };
    const handoffs = new Map<string, Handoff>();
    const handoff = (key: string) =>
      entry(handoffs, key, (): Handoff => ({
        totals: new Map(),
        pins: new Map(),
        works: new Map(),
        slots: 0,
        slotIndex: new Numbered(),
      }));
    const addPin = client.prepare("INSERT INTO pins VALUES (?, ?, ?, ?)");
    for await (const { key, name, value } of oldState(
      o.admin,
      "PublicationHandoff",
      `${ofCounty} AND ${keyStartsWith("pinWork:", "key")}`,
    )) {
      const [, commit, position] = name.split(":");
      addPin.run(String(value), key, commit, Number(position));
      entry(handoff(key).pins, commit, () => new Numbered()).add(
        Number(position),
      );
    }
    const pinOf = client.prepare("SELECT position FROM pins WHERE work_id = ?");
    const addOutput = client.prepare("INSERT INTO outputs VALUES (?, ?, ?)");
    for await (const { key, name, value } of oldState(
      o.admin,
      "PublicationHandoff",
      `${ofCounty} AND NOT ${keyStartsWith("pinWork:", "key")}`,
    )) {
      const group = handoff(key);
      const [family, id] = name.split(":");
      if (name === "meta") group.meta = value as PublicationHandoffStatus;
      else if (family === "pinCount") group.totals.set(id, Number(value));
      else if (family === "slotIdx") group.slotIndex.add(Number(id));
      else if (family === "slot") group.slots++;
      else if (family === "work") {
        const { county, archive, producer, ...work } =
          value as ValidatedOutputRecord;
        const { workId, configCommit, lineage } = work;
        const fields = { ...work, ...producer };
        allKnown("PublicationHandoff", id, fields, tables.publications);
        sameCounty("PublicationHandoff", id, county);
        assertArchiveRef(archive);
        group.works.set(configCommit, (group.works.get(configCommit) ?? 0) + 1);
        // Stopped before the output got its place: it becomes the last one.
        const position =
          pinOf.get(workId)?.position ??
          (group.pins.get(configCommit)?.last ?? -1) + 1;
        insert(tables.publications, {
          ...fields,
          listedUnder: configCommit,
          position: Number(position),
          location: archive.location,
          sha256: archive.sha256,
          bytes: archive.bytes,
        });
        addOutput.run(
          lineage.inputArchiveId,
          transformConsumerId(producer.datasetId, producer.transformId),
          work.recordedAt,
        );
      } else if (family !== "pinSlot" && family !== "pinSlotIndexed")
        report("PublicationHandoff", key, "unknown entry");
    }
    for (const row of client
      .prepare(
        "SELECT work_id FROM pins LEFT JOIN publications USING (work_id) WHERE publications.work_id IS NULL",
      )
      .iterate())
      report("PublicationHandoff", String(row.work_id), "has no output");
    for (const [key, group] of handoffs) {
      const { meta, totals, pins, works, slots, slotIndex } = group;
      let all = 0;
      let complete = !!meta;
      for (const [commit, count] of works) {
        all += count;
        const pinned = pins.get(commit) ?? new Numbered();
        complete &&=
          pinned.matches(totals.get(commit) ?? 0) &&
          (count === pinned.count || count === pinned.count + 1);
      }
      if (
        !complete ||
        !meta ||
        (all !== meta.totalWorks && all !== meta.totalWorks + 1) ||
        !slotIndex.matches(meta.slotCount) ||
        slots < meta.slotCount ||
        slots > slotIndex.count
      )
        report("PublicationHandoff", key, "differs in totals");
    }
  }

  async function readSources(metas: DatasetMeta[]) {
    const store = createArtifactStore(o.storage);
    const hasRecord = client.prepare(
      "SELECT 1 FROM records WHERE archive_id = ?",
    );
    const hasRow = client.prepare(
      `SELECT 1 FROM records WHERE source_id = ? AND record_key = ?
        AND config_commit IN (SELECT value FROM json_each(?))
        AND (? OR (run_id = ? AND record_index = ?)) LIMIT 1`,
    );
    const commits = new Set(
      client
        .prepare("SELECT DISTINCT config_commit FROM records")
        .all()
        .map((row) => String(row.config_commit)),
    );
    // A renamed county began again under its present name, with the same files.
    const isPresent = ([name]: [string, unknown]) => Number(name === o.name);
    const plans = [...(await countyPlans(o))].sort(
      (a, b) => isPresent(b) - isPresent(a),
    );
    const read = new Set<string>();
    for (const [county, plan] of plans) {
      const versions = new Map<string, Map<string, SourceProgress>>();
      const ofSource = (sourceId: string) =>
        entry(versions, sourceId, () => new Map<string, SourceProgress>());
      for await (const { key, name, value } of oldState(
        o.admin,
        "SourceWorker",
        keyStartsWith(county + "~"),
      )) {
        if (name === "status") continue; // A copy of the latest revision.
        const sourceId = key.slice(county.length + 1);
        if (!name.startsWith("rev:")) {
          report("SourceWorker", key, "unknown entry");
          continue;
        }
        const configCommit = name.slice(4);
        if (read.has(`${sourceId}~${configCommit}`)) continue;
        const { running: _running, ...progress } = value as SourceProgress;
        ofSource(sourceId).set(configCommit, progress);
        insert(tables.sources, { sourceId, configCommit, progress });
      }
      const dir = join(o.root, "prepare-sources", county);
      for (const sourceId of folders(dir)) ofSource(sourceId);
      for (const [sourceId, progress] of versions) {
        // After a switch by hand both versions have the same files. The rows
        // still to fetch are taken from the version in use, if it has begun.
        const begun =
          progress.has(plan.configCommit) ||
          read.has(`${sourceId}~${plan.configCommit}`);
        const all = new Set([
          ...(begun ? [plan.configCommit] : []),
          ...progress.keys(),
          ...folders(join(dir, sourceId)),
        ]);
        for (const configCommit of all) {
          const id = `${sourceId}~${configCommit}`;
          if (read.has(id)) continue;
          read.add(id);
          if (!progress.size) {
            report("SourceWorker", id, "missing progress");
            continue;
          }
          commits.add(configCommit);
          await readSourceFiles({
            dir: join(dir, sourceId, configCommit),
            sourceId,
            configCommit,
            progress: progress.get(configCommit) ?? {},
            readers: readersOf(sourceId, configCommit, plan),
            replaced: begun
              ? configCommit !== plan.configCommit
              : !progress.has(configCommit),
          });
        }
      }
    }

    function readersOf(
      sourceId: string,
      commit: string,
      plan: CountyPlan,
    ): ArchiveConsumerSpec[] {
      if (plan.configCommit === commit)
        return sourceConsumersFromPlan(plan, sourceId);
      return metas
        .filter(
          (m) => m.configCommit === commit && m.sources.includes(sourceId),
        )
        .flatMap<ArchiveConsumerSpec>(({ datasetId, assemble, transforms }) =>
          assemble
            ? [{ kind: "assemble", datasetId, assembler: assemble }]
            : transforms.map((t) => ({ kind: "transform", datasetId, ...t })),
        );
    }

    /** What the old release kept per run, in progress.json. */
    type Progress = {
      list: { count: number };
      next: number;
      ready?: number;
      failed: { record: number; error: string }[];
    };
    type SourceDir = {
      dir: string;
      sourceId: string;
      configCommit: string;
      progress: SourceProgress;
      readers: ArchiveConsumerSpec[];
      /** Another version goes on with this one's rows. */
      replaced: boolean;
    };
    type Fetched = {
      runId: string;
      recordIndex: number;
      row: string;
      expected?: ArtifactIntegrity;
      archive?: StorageArchiveRef;
    };

    async function readSourceFiles(s: SourceDir) {
      const { dir, sourceId, configCommit, progress, replaced } = s;
      const isRequested = client.prepare(
        "SELECT 1 FROM requests WHERE source_id = ? AND record_key = ?",
      );
      const keyOf = (row: string) => sourceRecordKey({ sourceId, row });
      const request = (
        { runId, recordIndex, row }: Fetched,
        failure?: { attempts: number; nextRetryAt?: number; lastError: string },
      ) =>
        insert(tables.requests, {
          sourceId,
          configCommit,
          runId,
          recordIndex,
          recordKey: keyOf(row),
          row,
          ...failure,
        });
      const requested = new Set<string>();

      // Fetched, but stopped before the record was saved.
      for (const fetched of readJson<Fetched[]>(
        join(dir, "pending-handoff.json"),
      ) ?? [])
        if (!(await addFetched(s, fetched))) {
          if (!replaced || !isRequested.get(sourceId, keyOf(fetched.row)))
            request(fetched);
          requested.add(`${fetched.runId}~${fetched.recordIndex}`);
        }

      for (const [runId, retry] of openRuns(progress, configCommit)) {
        const run = join(dir, runId);
        const state = readJson<Progress>(join(run, "progress.json"));
        if (!state || existsSync(join(dir, ".completed", runId + ".json")))
          continue;
        const failed = new Map(state.failed.map((f) => [f.record, f.error]));
        let recordIndex = 0;
        for (const row of lines(join(run, "rows.jsonl"))) {
          if (!row.trim()) continue;
          recordIndex++;
          const id = `${runId}~${recordIndex}`;
          const fetched = { runId, recordIndex, row };
          if (requested.has(id) || isFetched(s, fetched)) continue;
          const isReady = recordIndex === state.ready;
          if (isReady && (await addFetched(s, fetched))) continue;
          const lastError = failed.get(recordIndex);
          if (lastError === undefined && !isReady && recordIndex <= state.next)
            report("prepare-sources", `${sourceId}~${id}`, "has no record");
          else if (!replaced)
            request(
              fetched,
              lastError === undefined
                ? undefined
                : {
                    attempts: Math.max(1, retry?.attempt ?? 0),
                    nextRetryAt: retry?.due,
                    lastError,
                  },
            );
        }
        if (recordIndex !== state.list.count)
          report("prepare-sources", `${sourceId}~${runId}`, "lost rows");
      }

      const listed = join(dir, ".completed", "list-fetched.jsonl");
      if (existsSync(listed))
        for (const row of lines(listed)) {
          if (!row) continue;
          const key = keyOf(row);
          if (!hasKey(sourceId, key) && !isRequested.get(sourceId, key))
            report("prepare-sources", `${sourceId}~${key}`, "has no record");
        }
    }

    /** Under any version: a switch by hand leaves the records where they were. */
    function hasKey(sourceId: string, key: string, run?: [string, number]) {
      const versions = JSON.stringify([...commits]);
      return !!hasRow.get(
        sourceId,
        key,
        versions,
        run ? 0 : 1,
        ...(run ?? ["", 0]),
      );
    }

    function isFetched(
      { sourceId, configCommit }: SourceDir,
      { runId, recordIndex, row }: Fetched,
    ) {
      const place = { fips, configCommit, sourceId, runId, recordIndex };
      return (
        !!hasRecord.get(sourceArchiveKey(place)) ||
        hasKey(
          sourceId,
          sourceRecordKey({ sourceId, row }),
          // An edited list never fetches the same row twice, a window may.
          /^(list|bulk)-/.test(runId) ? undefined : [runId, recordIndex],
        )
      );
    }

    /** Saves a fetched ZIP as a record, or returns false if it is gone. */
    async function addFetched(s: SourceDir, fetched: Fetched) {
      const { sourceId, configCommit, dir, readers } = s;
      const { runId, recordIndex, row, expected } = fetched;
      const place = { fips, configCommit, sourceId, runId, recordIndex };
      const archiveId = sourceArchiveKey(place);
      if (isFetched(s, fetched)) return true;
      if (!readers.length) return false;
      const location = sourceArtifactKey(place);
      const saved =
        fetched.archive ??
        (expected && { kind: "storage" as const, location, ...expected });
      const zip = ["prepared", "records"]
        .map((sub) =>
          join(dir, runId, sub, String(recordIndex).padStart(4, "0") + ".zip"),
        )
        .find((path) => existsSync(path));
      let archive: StorageArchiveRef;
      try {
        if (zip && !fetched.archive)
          ({ archive } = await store.putSourceArchive(place, zip, expected));
        else if (saved) {
          assertArchiveRef(saved, location);
          archive = await store.verifyArchive(saved);
        } else return false;
      } catch (e) {
        if (e instanceof MissingArtifact) return false;
        throw e;
      }
      // The same on every reading.
      const registeredAt = Math.floor(
        statSync(join(o.storage.root, location)).mtimeMs,
      );
      insert(tables.records, {
        archiveId,
        kind: "source",
        configCommit,
        sourceId,
        runId,
        recordIndex,
        recordKey: sourceRecordKey({ sourceId, row }),
        row,
        location,
        sha256: archive.sha256,
        bytes: archive.bytes,
        registeredAt,
      });
      for (const reader of readers)
        insert(tables.steps, {
          ...buildConsumer(reader, registeredAt),
          archiveId,
          configCommit,
        });
      return true;
    }
  }

  /** Brings steps in line with their outputs, and finds ZIPs to delete. */
  function settle() {
    // The output was saved, but the work was stopped before the step was.
    client.exec(`UPDATE steps SET status = 'completed', completed_at = recorded_at,
        updated_at = recorded_at, reason = NULL, last_error = NULL,
        retry_attempt = NULL, next_retry_at = NULL
      FROM outputs WHERE outputs.archive_id = steps.archive_id
        AND outputs.consumer_id = steps.consumer_id AND status IN ('ready', 'failed')`);
    for (const row of client
      .prepare(
        `SELECT outputs.archive_id || ' ' || outputs.consumer_id AS id FROM outputs
          LEFT JOIN steps USING (archive_id, consumer_id) WHERE status IS NOT 'completed'`,
      )
      .iterate())
      report("PublicationHandoff", String(row.id), "has no completed step");
    for (const row of client
      .prepare(
        `SELECT steps.archive_id || ' ' || steps.consumer_id AS id FROM steps
          LEFT JOIN outputs USING (archive_id, consumer_id)
          WHERE kind = 'transform' AND status = 'completed' AND recorded_at IS NULL`,
      )
      .iterate())
      report("InputArchive", String(row.id), "has no output");
    // Every reader is done, so the feeder may delete the ZIP.
    client.exec(`UPDATE records SET cleanup_phase = 'deleting'
      WHERE cleanup_phase IS NULL AND NOT EXISTS (SELECT 1 FROM steps
        WHERE steps.archive_id = records.archive_id AND status NOT IN ('completed', 'skipped'))`);
  }
}

/** The runs the old worker would have continued, with their retry if waiting. */
function openRuns(p: SourceProgress, configCommit: string) {
  const runs = new Map<string, { attempt: number; due: number } | undefined>();
  if (p.list && !p.listDone) runs.set(p.list, undefined);
  if (p.mode === "bulk" && !p.bulkDone)
    runs.set("bulk-" + configCommit, undefined);
  if (p.recent)
    runs.set(`${p.recent.to}-recent-${p.recent.through}`, undefined);
  if (p.cursor) runs.set(`${p.cursor}-backfill-${p.pass}`, undefined);
  for (const retry of p.retries ?? []) runs.set(retry.run, retry);
  return runs;
}

const folders = (dir: string) =>
  existsSync(dir)
    ? readdirSync(dir, { withFileTypes: true })
        .filter((e) => e.isDirectory())
        .map((e) => e.name)
    : [];

function readJson<T>(path: string): T | undefined {
  if (existsSync(path)) return parse<T>(readFileSync(path, "utf8"), path);
}

/** Splits on newlines only, as the old release did. */
function* lines(path: string) {
  const file = openSync(path, "r");
  try {
    const decoder = new StringDecoder("utf8");
    const buffer = Buffer.alloc(1 << 20);
    let rest = "";
    for (let n; (n = readSync(file, buffer)) > 0;) {
      const parts = (rest + decoder.write(buffer.subarray(0, n))).split("\n");
      rest = parts.pop()!;
      yield* parts;
    }
    rest += decoder.end();
    if (rest) yield rest;
  } finally {
    closeSync(file);
  }
}

/** Every ZIP the database counts on must be on disk with its recorded size. */
function checkZips(o: MigrationInput, client: DatabaseSync, report: Report) {
  const size = (location: unknown) =>
    statSync(join(o.storage.root, String(location)), { throwIfNoEntry: false })
      ?.size;
  for (const row of client
    .prepare(
      "SELECT archive_id, location, bytes FROM records WHERE cleanup_phase IS NOT 'deleted'",
    )
    .iterate()) {
    const bytes = size(row.location);
    if (bytes !== row.bytes)
      report(
        "ZIP",
        String(row.archive_id),
        bytes === undefined ? "missing" : "differs in size",
      );
  }
  const wasPublished = publishedOutputs(o, client);
  try {
    for (const row of client
      .prepare(
        "SELECT work_id, slot_id, publication_group, recorded_at, location, bytes FROM publications",
      )
      .iterate()) {
      const bytes = size(row.location);
      if (bytes === row.bytes) continue;
      if (bytes !== undefined)
        report("ZIP", String(row.work_id), "differs in size");
      else if (!wasPublished(row))
        report("ZIP", String(row.work_id), "missing");
    }
  } finally {
    wasPublished.close();
  }
}

/**
 * The publisher deletes an output once Atlas has it. Its catalog proves that:
 * the output's place holds this output, or a newer one, as published.
 */
function publishedOutputs(o: MigrationInput, client: DatabaseSync) {
  const catalogs = new Map<string, DatabaseSync | null>();
  const recordedAt = client.prepare(
    "SELECT recorded_at FROM publications WHERE work_id = ?",
  );
  const wasPublished = (work: Record<string, unknown>) => {
    const group = groupKey(String(work.publication_group));
    const catalog = entry(catalogs, group, () => {
      const path = join(
        o.root,
        "publish-shared",
        o.county.fips,
        group,
        "catalog.sqlite",
      );
      if (!existsSync(path)) return null;
      const db = new DatabaseSync(path, { readOnly: true, timeout: 5000 });
      const built = db
        .prepare("SELECT 1 FROM sqlite_master WHERE name = 'car_builds'")
        .get();
      if (built && db.prepare("SELECT 1 FROM car_builds").get()) return db;
      db.close();
      return null;
    });
    const slot = catalog
      ?.prepare("SELECT published_work_id AS id FROM slots WHERE slot_id = ?")
      .get(String(work.slot_id));
    if (!slot?.id) return false;
    const published = recordedAt.get(String(slot.id));
    return (
      !!published && Number(published.recorded_at) >= Number(work.recorded_at)
    );
  };
  return Object.assign(wasPublished, {
    close: () => catalogs.forEach((db) => db?.close()),
  });
}

export type MigrationStatus = Partial<MigrationResult> & {
  state: MigrationResult["state"] | "running";
  startedAt: number;
  finishedAt?: number;
};

const RETRY_MS = 60000;

/** One object per county, keyed by FIPS. */
export function countyDatabase(deps: {
  admin?: string;
  root: string;
  storage: Config["storage"];
  migrated: (ctx: r.ObjectContext) => void;
}) {
  let last: Promise<unknown> = Promise.resolve();
  let worker: Worker | undefined;
  // Copying a large county takes minutes of synchronous work, so it gets its
  // own thread. One county at a time.
  const inThread = (county: CanonicalCounty, name?: string) => {
    const run = last.then(
      () =>
        new Promise<MigrationResult>((resolve, reject) => {
          const { admin, root, storage } = deps;
          if (!admin) throw Error("No Restate admin address");
          const migrateCounty: MigrationInput = {
            admin,
            root,
            storage,
            county,
            name,
          };
          worker = new Worker(new URL(import.meta.url), {
            workerData: { migrateCounty },
          });
          worker.once("message", resolve);
          worker.once("error", reject);
          worker.once("exit", () => reject(Error("The migration was stopped")));
        }),
    );
    last = run.catch(() => {});
    return run;
  };
  const definition = r.object({
    name: "CountyDatabase",
    options: { inactivityTimeout: { minutes: 30 }, abortTimeout: { hours: 2 } },
    handlers: {
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
        ctx.get<MigrationStatus>("status"),
      ),
      migrate: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          input: {
            county: CanonicalCounty;
            name?: string;
            requestedAt: number;
          },
        ): Promise<void> => {
          const prior = await ctx.get<MigrationStatus>("status");
          // Every fleet pass asks; skip what was asked during the last attempt.
          if (
            prior?.finishedAt &&
            input.requestedAt < prior.finishedAt + RETRY_MS
          )
            return;
          const startedAt = await ctx.date.now();
          ctx.set("status", { state: "running", startedAt });
          const result = await ctx.run("migrate", () =>
            inThread(input.county, input.name).catch((e): MigrationResult => ({
              state: "failed",
              reason: errText(e),
            })),
          );
          const finishedAt = await ctx.date.now();
          ctx.set("status", { ...result, startedAt, finishedAt });
          if (result.state === "migrated") deps.migrated(ctx);
          else
            console.warn("Migration of", ctx.key, result.state, result.reason);
        },
      ),
    },
  });
  return { definition, close: async () => void (await worker?.terminate()) };
}

if (!isMainThread && workerData?.migrateCounty)
  parentPort!.postMessage(await migrateCounty(workerData.migrateCounty));
