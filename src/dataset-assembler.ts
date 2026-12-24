import { createHash } from "node:crypto";
import { constants as fsConstants, createReadStream } from "node:fs";
import { lstat, mkdir, open, readdir, readFile, rm } from "node:fs/promises";
import { basename, join } from "node:path";
import { setImmediate as breathe } from "node:timers/promises";
import * as r from "@restatedev/restate-sdk";
import { and, eq as is, exists, inArray, sql, type SQL } from "drizzle-orm";
import {
  ArtifactIntegrityError,
  hashStream,
  inspectArtifactFile,
  StagedArtifactError,
  type ArtifactStore,
} from "./artifact-store.ts";
import { resolveAssemblyConfig } from "./config.ts";
import {
  countyMigrated,
  isCurrentVersion,
  syncCountyDb,
  type CountyDb,
} from "./county-db.ts";
import { pinnedCli, type CountyPlan } from "./county-plan.ts";
import { datasets, records, steps } from "./county-schema.ts";
import { deleteInput, releaseInput } from "./input-cleanup.ts";
import {
  asRecord,
  AssignmentAborted,
  assertCanonicalReportCounty,
  backoff,
  checkNoReportError,
  eq,
  errText,
  guardedRun,
  isOwner,
} from "./dataset-dispatch.ts";
import {
  assembleConsumerId,
  assembledArchiveKey,
  buildConsumer,
  datasetTrackerKey,
  SHA256_HEX_RE,
  type DatasetMeta,
  type StorageArchiveRef,
} from "./input-state.ts";
import { readJson, short, writeJson } from "./mortgage-publish.ts";
import type { ResolveCli } from "./publish-run.ts";
import type { SharedCounty } from "./source-worker.ts";

const PAGE_SIZE = 25;
const MAX_INDEX_LINE_BYTES = 16 * 1024 * 1024;
const SINGLE_LINE_CONTROL_RE = /[\r\n\0]/;

export type AssemblyRunInput = {
  c: SharedCounty;
  plan: CountyPlan;
  datasetId: string;
};

export type AssemblyJobPhase =
  | "stage"
  | "assemble"
  | "commit"
  | "ack"
  | "done"
  | "failed";

export type AssemblyJobState = {
  runId?: string;
  /** The version that joined, when a newer one stores and deletes the rest. */
  joinedBy?: string;
  phase?: AssemblyJobPhase;
  attempts: number;
  sourceIdx: number;
  sourceOffset: number;
  snapshotCounts?: Record<string, number>;
  declaredCount?: number;
  indexSha256?: string;
  indexBytes?: number;
  rebuildAttempts?: number;
  scratchFailed?: boolean;
  commitOffset: number;
  committedRecords: number;
  commitRetries?: number;
  ackSourceIdx: number;
  ackOffset: number;
  blockedUntil?: number;
  lastError?: string;
  updatedAt?: number;
};

export type ManifestInputEntry = {
  source_id: string;
  key: string;
  archive: string;
  ref?: string;
  sha256: string;
};

type AssemblyIndexRecord = {
  record_key: string;
  archive: string;
  archive_sha256: string;
  captures: number;
  sources: {
    source_id: string;
    key: string;
    ref: string | null;
    sha256: string;
  }[];
};

export function validateAssemblyReport(
  raw: unknown,
  plan: CountyPlan,
  meta: Pick<DatasetMeta, "datasetId" | "assemble" | "sources">,
  snapshotCounts: Record<string, number>,
): { count: number } {
  const report = asRecord(raw, "prepare assemble report");
  checkNoReportError(report, "prepare assemble");
  eq("assembly report command", report.command, "prepare");
  eq("assembly report operation", report.operation, "assemble");
  eq("assembly report config_commit", report.config_commit, plan.configCommit);
  const input = asRecord(report.input, "assembly report input");
  eq("assembly report dataset", input.dataset, meta.datasetId);
  assertCanonicalReportCounty(
    input.state,
    input.county,
    plan,
    "assembly input",
  );
  const script = asRecord(report.script, "assembly report script");
  eq("assembly report assembler", script.assembler, meta.assemble);
  eq("assembly script step", script.step, "assemble");
  eq("assembly script commit", script.commit, plan.configCommit);
  assertCanonicalReportCounty(
    script.state,
    script.county,
    plan,
    "assembly script",
  );
  if (
    typeof report.count !== "number" ||
    !Number.isSafeInteger(report.count) ||
    report.count < 0
  )
    throw Error("Invalid assembly report count: " + String(report.count));
  const reportedSources = asRecord(report.sources, "assembly report sources");
  if (
    Object.keys(reportedSources).length !== meta.sources.length ||
    meta.sources.some(
      (s) =>
        !Object.hasOwn(reportedSources, s) ||
        reportedSources[s] !== snapshotCounts[s],
    )
  )
    throw Error("Assembly report source counts do not match snapshot");
  return { count: report.count };
}

function assertAssemblyArchivePath({
  record_key,
  archive,
}: Pick<AssemblyIndexRecord, "record_key" | "archive">): string[] {
  const digest = createHash("sha256").update(record_key).digest("hex");
  const segments = ["records", digest.slice(0, 2), digest + ".zip"];
  if (archive !== segments.join("/"))
    throw Error("Assembly archive path does not match record key: " + archive);
  return segments;
}

async function resolveConfinedAssemblyFile(
  outDir: string,
  rec: AssemblyIndexRecord,
): Promise<{ path: string; bytes: number }> {
  const segments = assertAssemblyArchivePath(rec);
  const baseStat = await lstat(outDir);
  if (baseStat.isSymbolicLink() || !baseStat.isDirectory())
    throw Error("Assembly output directory is not a regular directory");
  let cur = outDir;
  let bytes = 0;
  for (let i = 0; i < segments.length; i++) {
    cur = join(cur, segments[i]);
    const st = await lstat(cur);
    if (st.isSymbolicLink())
      throw Error("Symlink rejected inside assembly output: " + rec.archive);
    if (i < segments.length - 1) {
      if (!st.isDirectory())
        throw Error("Non-directory segment in assembly output: " + rec.archive);
    } else if (!st.isFile() || st.size <= 0) {
      throw Error("Missing or empty assembly archive file: " + rec.archive);
    } else {
      bytes = st.size;
    }
  }
  return { path: cur, bytes };
}

function parseAssemblyIndexLine(rawLine: string): AssemblyIndexRecord {
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawLine);
  } catch {
    throw Error("Malformed JSON line in assembly index.jsonl");
  }
  const obj = asRecord(parsed, "assembly index line");
  if (
    typeof obj.record_key !== "string" ||
    !obj.record_key ||
    SINGLE_LINE_CONTROL_RE.test(obj.record_key)
  )
    throw Error("Invalid record_key in assembly index.jsonl");
  if (typeof obj.archive !== "string" || !obj.archive)
    throw Error("Invalid archive path in assembly index.jsonl");
  if (
    typeof obj.archive_sha256 !== "string" ||
    !SHA256_HEX_RE.test(obj.archive_sha256)
  )
    throw Error("Invalid archive_sha256 in assembly index.jsonl");
  if (
    typeof obj.captures !== "number" ||
    !Number.isSafeInteger(obj.captures) ||
    obj.captures < 1
  )
    throw Error("Invalid captures count in assembly index.jsonl");
  if (!Array.isArray(obj.sources) || obj.sources.length === 0)
    throw Error("Missing contributing sources in assembly index.jsonl");
  const sources: AssemblyIndexRecord["sources"] = [];
  for (const s of obj.sources) {
    const src = asRecord(s, "assembly index source");
    if (
      typeof src.source_id !== "string" ||
      !src.source_id ||
      typeof src.key !== "string" ||
      !src.key ||
      SINGLE_LINE_CONTROL_RE.test(src.key) ||
      (src.ref !== null &&
        src.ref !== undefined &&
        (typeof src.ref !== "string" ||
          !src.ref ||
          SINGLE_LINE_CONTROL_RE.test(src.ref))) ||
      typeof src.sha256 !== "string" ||
      !SHA256_HEX_RE.test(src.sha256)
    )
      throw Error("Invalid contributing source entry in assembly index.jsonl");
    sources.push({
      source_id: src.source_id,
      key: src.key,
      ref: src.ref ?? null,
      sha256: src.sha256,
    });
  }
  return {
    record_key: obj.record_key,
    archive: obj.archive,
    archive_sha256: obj.archive_sha256,
    captures: obj.captures,
    sources,
  };
}

async function readIndexLinesPage(
  indexPath: string,
  start: number,
  limit: number,
  verify?: { bytes?: number; sha256?: string },
): Promise<{
  records: AssemblyIndexRecord[];
  nextByteOffset: number;
  eof: boolean;
}> {
  let fh;
  try {
    fh = await open(
      indexPath,
      fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW | fsConstants.O_NONBLOCK,
    );
  } catch (e) {
    const code = (e as NodeJS.ErrnoException).code;
    if (code === "ENOENT" || code === "ELOOP")
      throw Error("Missing or unsafe assembly index.jsonl");
    throw e;
  }
  const hash = verify?.sha256 ? createHash("sha256") : null;
  const stream = createReadStream(indexPath, {
    fd: fh,
    autoClose: false,
    start: hash ? 0 : start,
  });
  try {
    const st = await fh.stat();
    if (!st.isFile()) throw Error("Missing or unsafe assembly index.jsonl");
    if (verify?.bytes !== undefined && st.size !== verify.bytes)
      throw Error(
        `Assembly index.jsonl size mismatch: expected ${verify.bytes}, got ${st.size}`,
      );
    const size = st.size;
    if (!hash && start >= size)
      return { records: [], nextByteOffset: size, eof: true };
    const rawLines: string[] = [];
    let pos = hash ? 0 : start;
    let consumed = start;
    let carry: Buffer<ArrayBufferLike> = Buffer.alloc(0);
    for await (const raw of stream) {
      const chunk = raw as Buffer;
      if (hash) hash.update(chunk);
      const chunkEnd = pos + chunk.length;
      if (rawLines.length < limit && chunkEnd > start) {
        const slice = pos < start ? chunk.subarray(start - pos) : chunk;
        const buf = carry.length ? Buffer.concat([carry, slice]) : slice;
        let off = 0;
        for (
          let nl: number;
          rawLines.length < limit && (nl = buf.indexOf(0x0a, off)) !== -1;
          off = nl + 1
        ) {
          rawLines.push(buf.subarray(off, nl).toString("utf8"));
          consumed += nl - off + 1;
        }
        if (rawLines.length >= limit) {
          carry = Buffer.alloc(0);
          if (!hash) break;
        } else {
          carry = Buffer.from(buf.subarray(off));
          if (carry.length > MAX_INDEX_LINE_BYTES)
            throw Error("Assembly index.jsonl line exceeds maximum length");
        }
      }
      pos = chunkEnd;
    }
    if (hash) {
      if (verify?.bytes !== undefined && pos !== verify.bytes)
        throw Error(
          `Assembly index.jsonl size mismatch: expected ${verify.bytes}, got ${pos}`,
        );
      if (hash.digest("hex") !== verify!.sha256)
        throw Error("Assembly index.jsonl digest mismatch before commit");
    }
    if (start >= pos) return { records: [], nextByteOffset: pos, eof: true };
    if (rawLines.length < limit && carry.length) {
      rawLines.push(carry.toString("utf8"));
      consumed = pos;
    }
    const nextByteOffset = rawLines.length >= limit ? consumed : pos;
    return {
      records: rawLines.map(parseAssemblyIndexLine),
      nextByteOffset,
      eof: nextByteOffset >= pos,
    };
  } finally {
    stream.destroy();
    await fh.close();
  }
}

async function verifyAssembledIndex(
  outDir: string,
  declaredCount: number,
  stagedBySourceKey: Map<string, { ref: string | null; sha256: string }>,
): Promise<{ sha256: string; bytes: number }> {
  const indexPath = join(outDir, "index.jsonl");
  const idxStat = await lstat(indexPath).catch(() => null);
  if (!idxStat || idxStat.isSymbolicLink() || !idxStat.isFile())
    throw Error("Missing or unsafe assembly index.jsonl");
  const indexIntegrity = await hashStream(createReadStream(indexPath));

  const seenKeys = new Set<string>();
  let offset = 0;
  let total = 0;
  while (true) {
    const page = await readIndexLinesPage(indexPath, offset, 100);
    for (const rec of page.records) {
      if (seenKeys.has(rec.record_key))
        throw Error(
          "Duplicate record_key in assembly index: " + rec.record_key,
        );
      seenKeys.add(rec.record_key);
      for (const src of rec.sources) {
        const expected = stagedBySourceKey.get(`${src.source_id}\0${src.key}`);
        if (
          !expected ||
          expected.sha256 !== src.sha256 ||
          expected.ref !== src.ref
        )
          throw Error(
            `Contributing source mismatch in assembly index: ${src.source_id}/${src.key}`,
          );
      }
      const { path: abs } = await resolveConfinedAssemblyFile(outDir, rec);
      const actual = await inspectArtifactFile(abs);
      if (actual.sha256 !== rec.archive_sha256)
        throw Error("Assembly archive SHA-256 mismatch for " + rec.archive);
      total++;
    }
    offset = page.nextByteOffset;
    if (page.eof) break;
  }
  if (total !== declaredCount)
    throw Error(
      `Assembly index count mismatch: declared ${declaredCount}, found ${total}`,
    );
  return indexIntegrity;
}

async function writeAssemblyManifestFromPages(
  pagesDir: string,
  manifestPath: string,
  configCommit: string,
  expectedSources: readonly string[],
  snapshotCounts: Record<string, number>,
): Promise<number> {
  const files = (await readdir(pagesDir))
    .filter((f) => f.endsWith(".json"))
    .sort();
  const inputs = (
    await Promise.all(
      files.map((f) => readJson<ManifestInputEntry[]>(join(pagesDir, f), [])),
    )
  ).flat();
  // The previous release could order records of the same moment differently, so
  // a page continued from its last one can repeat a record and miss another.
  if (new Set(inputs.map((entry) => entry.archive)).size !== inputs.length)
    throw Error("An input was staged twice");
  const counts: Record<string, number> = Object.fromEntries(
    expectedSources.map((s) => [s, 0]),
  );
  for (const entry of inputs)
    counts[entry.source_id] = (counts[entry.source_id] ?? 0) + 1;
  for (const s of expectedSources) {
    if ((counts[s] ?? 0) !== snapshotCounts[s])
      throw Error(
        `Staged input count mismatch for ${s}: expected ${snapshotCounts[s]}, got ${counts[s] ?? 0}`,
      );
    if (counts[s] <= 0)
      throw Error(`No staged inputs available for source ${s}`);
  }
  await writeJson(manifestPath, {
    version: 1,
    config_commit: configCommit,
    inputs,
  });
  return inputs.length;
}

async function loadStagedManifestMap(
  manifestPath: string,
): Promise<Map<string, { ref: string | null; sha256: string }>> {
  const { inputs } = await readJson<{ inputs: ManifestInputEntry[] }>(
    manifestPath,
    { inputs: [] },
  );
  return new Map(
    inputs.map((item) => [
      `${item.source_id}\0${item.key}`,
      { ref: item.ref ?? null, sha256: item.sha256 },
    ]),
  );
}

function freshJob(
  attempts: number,
  extra?: Partial<AssemblyJobState>,
): AssemblyJobState {
  return {
    attempts,
    sourceIdx: 0,
    sourceOffset: 0,
    commitOffset: 0,
    committedRecords: 0,
    ackSourceIdx: 0,
    ackOffset: 0,
    ...extra,
  };
}

const datasetRow = (datasetId: string, configCommit: string) =>
  and(
    is(datasets.datasetId, datasetId),
    is(datasets.configCommit, configCommit),
  );

/** Records of one source that this dataset reads. */
function inputsOf(
  db: CountyDb,
  datasetId: string,
  sourceId: string,
  configCommit: string,
): SQL | undefined {
  return and(
    is(records.sourceId, sourceId),
    is(records.configCommit, configCommit),
    exists(
      db
        .select({ one: sql`1` })
        .from(steps)
        .where(
          and(
            is(steps.archiveId, records.archiveId),
            is(steps.consumerId, assembleConsumerId(datasetId)),
          ),
        ),
    ),
  );
}

/** Records that were stored later than this one, by its archive id. */
const after = (last: string | undefined) =>
  last
    ? sql`(${records.registeredAt}, ${records.archiveId}) > (select registered_at, archive_id from ${records} where archive_id = ${last})`
    : undefined;

/** In slices: counting a large source at once stops the node for seconds. */
export async function countInputs(
  db: CountyDb,
  inputs: SQL | undefined,
  slice = 5000,
) {
  let count = 0;
  let last: string | undefined;
  for (;;) {
    const page = db
      .select({ archiveId: records.archiveId })
      .from(records)
      .where(and(inputs, after(last)))
      .orderBy(records.registeredAt, records.archiveId)
      .limit(slice)
      .all();
    count += page.length;
    if (page.length < slice) return count;
    last = page.at(-1)!.archiveId;
    await breathe();
  }
}

export function datasetAssembler(deps: {
  root: string;
  artifacts: ArtifactStore;
  verify: (c: SharedCounty) => Promise<void>;
  resolve: ResolveCli;
  countyDb: (fips: string) => CountyDb;
  feedRecords: (
    ctx: r.ObjectContext,
    msg: { c: SharedCounty; plan: CountyPlan },
    now?: number,
  ) => void;
}) {
  const self: r.VirtualObjectDefinition<
    "DatasetAssembler",
    {
      status: (ctx: r.ObjectSharedContext) => Promise<AssemblyJobState | null>;
      run: (ctx: r.ObjectContext, input: AssemblyRunInput) => Promise<void>;
    }
  > = r.object({
    name: "DatasetAssembler",
    options: { inactivityTimeout: { hours: 3 }, abortTimeout: { hours: 4 } },
    handlers: {
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) => {
        const [fips, datasetId, configCommit] = ctx.key.split("~");
        datasetTrackerKey(fips, datasetId, configCommit);
        // The migration reads the job of the previous release here. Always read
        // it, so a call repeated after the migration takes the same steps.
        const old = await ctx.get<AssemblyJobState>("job");
        if (!countyMigrated(deps.root, fips)) return old;
        return (
          deps
            .countyDb(fips)
            .select({ job: datasets.job })
            .from(datasets)
            .where(datasetRow(datasetId, configCommit))
            .get()?.job ?? null
        );
      }),
      run: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          input: AssemblyRunInput,
        ): Promise<void> => {
          const { c, plan, datasetId } = input;
          const expectedKey = datasetTrackerKey(
            plan.fips,
            datasetId,
            plan.configCommit,
          );
          if (ctx.key !== expectedKey)
            throw new r.TerminalError(
              `DatasetAssembler key mismatch: expected ${expectedKey}, got ${ctx.key}`,
            );
          const plannedDataset = Object.hasOwn(plan.datasets, datasetId)
            ? plan.datasets[datasetId]
            : undefined;
          if (!plannedDataset?.assemble) return;

          // Calls of the previous release can arrive before the migration ran,
          // and calls with an old plan after the county got another one.
          if (
            !(await ctx.run(
              "check-migrated",
              async () =>
                countyMigrated(deps.root, plan.fips) &&
                isCurrentVersion(deps.countyDb(plan.fips), plan.configCommit),
            ))
          )
            return;

          const verifyOwner = () => deps.verify(c);
          if (!(await isOwner(ctx, verifyOwner))) return;

          const now = await ctx.date.now();
          const db = deps.countyDb(plan.fips);
          const thisDataset = datasetRow(datasetId, plan.configCommit);
          const row = await ctx.run(
            "load-job",
            () => db.select().from(datasets).where(thisDataset).get() ?? null,
          );
          if (!row) return;
          let job = row.job;
          if (job?.phase === "done" || job?.phase === "failed") return;
          if ((job?.blockedUntil ?? 0) > now) return;
          const { sources, assemble } = plannedDataset;
          if (
            row.assembler !== assemble ||
            JSON.stringify(row.sources) !== JSON.stringify(sources)
          )
            throw new r.TerminalError(
              `Conflicting dataset metadata for ${ctx.key}`,
            );
          const save = (
            next: AssemblyJobState,
            fields?: Partial<typeof datasets.$inferInsert>,
          ) =>
            ctx.run("save-job", () => {
              db.update(datasets)
                .set({ job: next, updatedAt: next.updatedAt, ...fields })
                .where(thisDataset)
                .run();
            });

          if (row.status === "completed") {
            if (!job) return;
          } else if (
            !job?.phase ||
            !job.runId ||
            (row.status !== "running" && job.committedRecords === 0)
          ) {
            if (!sources.every((id) => Object.hasOwn(row.completedSources, id)))
              return;
            // A start that was cut short keeps its number and its snapshot.
            const resumed = row.status === "running";
            const attempts = (row.attempts ?? 0) + (resumed ? 0 : 1);
            const snapshotCounts =
              (resumed && row.snapshotCounts) ||
              (await ctx.run("snapshot-inputs", async () => {
                const counts: Record<string, number> = {};
                for (const id of sources)
                  counts[id] = await countInputs(
                    db,
                    inputsOf(db, datasetId, id, plan.configCommit),
                  );
                return counts;
              }));
            // What a join left behind that an older version did not finish.
            await ctx.run("cleanup-old-scratch", async () => {
              const work = join(deps.root, "assembly-work", plan.fips);
              for (const commit of await readdir(work).catch(() => []))
                if (commit !== plan.configCommit)
                  await rm(join(work, commit, datasetId), {
                    recursive: true,
                    force: true,
                  }).catch(() => {});
            });
            job = freshJob(attempts, {
              runId: "asm-" + attempts,
              phase: "stage",
              snapshotCounts,
              updatedAt: now,
            });
            await save(job, {
              status: "running",
              attempts,
              snapshotCounts,
              lastError: null,
            });
          }

          const snapshotCounts = job.snapshotCounts ?? row.snapshotCounts;
          if (!snapshotCounts)
            throw new r.TerminalError("Missing immutable assembly snapshot");
          const runId = job.runId!;
          const joinedBy = job.joinedBy ?? plan.configCommit;
          const runDir = join(
            deps.root,
            "assembly-work",
            plan.fips,
            joinedBy,
            datasetId,
            runId,
          );
          const pagesDir = join(runDir, "manifest-pages");
          const manifestPath = join(runDir, "inputs.json");
          const outDir = join(runDir, "output");

          const cleanup = () =>
            ctx.run("cleanup-assembly-scratch", () =>
              rm(runDir, { recursive: true, force: true }).catch(() => {}),
            );

          const park = async (
            error: string,
            attempt: number,
            nextJob: AssemblyJobState = job!,
            fields?: Partial<typeof datasets.$inferInsert>,
          ) => {
            const at = await ctx.date.now();
            const delay = backoff(c.retryMs, attempt);
            nextJob.blockedUntil = at + delay;
            nextJob.lastError = error;
            nextJob.updatedAt = at;
            await save(nextJob, fields);
            ctx
              .objectSendClient(self, ctx.key)
              .run(input, r.rpc.sendOpts({ delay }));
          };

          const failAttempt = async (error: string) => {
            await cleanup();
            await park(error, job!.attempts, freshJob(job!.attempts), {
              status: "failed",
              lastError: error,
            });
          };

          const next = async () => {
            delete job!.commitRetries;
            delete job!.blockedUntil;
            delete job!.lastError;
            job!.updatedAt = await ctx.date.now();
            await save(job!);
            ctx.objectSendClient(self, ctx.key).run(input);
          };

          const retryPage = async (error: string) => {
            job!.commitRetries = (job!.commitRetries ?? 0) + 1;
            await park(error, job!.commitRetries);
          };

          // ponytail: a late record that sorts early makes the rebuild differ, and
          // the job then fails closed. Store the snapshot's ids if that happens.
          const retryRebuild = async (error: string) => {
            await cleanup();
            job!.phase = "stage";
            job!.rebuildAttempts = (job!.rebuildAttempts ?? 0) + 1;
            job!.sourceIdx = 0;
            job!.sourceOffset = 0;
            delete job!.scratchFailed;
            await park(error, job!.rebuildAttempts);
          };

          // ponytail: terminal for this configCommit so diverged rebuild output
          // can never mix with already-registered partial results; recovery needs a new pin.
          const failClosed = async (error: string) => {
            await cleanup();
            job!.phase = "failed";
            delete job!.blockedUntil;
            job!.lastError = error;
            job!.updatedAt = await ctx.date.now();
            await save(job!, { status: "failed", lastError: error });
          };

          const pagePath = (sourceIdx: number, offset: number) =>
            join(
              pagesDir,
              `${String(sourceIdx).padStart(4, "0")}-${String(offset).padStart(9, "0")}.json`,
            );
          /** Archive ids of one staged page: what the join really read. */
          const stagedPage = async (sourceIdx: number, offset: number) =>
            (
              JSON.parse(
                await readFile(pagePath(sourceIdx, offset), "utf8"),
              ) as ManifestInputEntry[]
            ).map((entry) => basename(entry.archive, ".zip"));

          const failStageOrAssemble = (error: string) =>
            job!.rebuildAttempts ? retryRebuild(error) : failAttempt(error);

          if (job.phase === "stage") {
            if (job.sourceIdx < sources.length) {
              const sourceId = sources[job.sourceIdx];
              const stageRes = await guardedRun(
                ctx,
                "stage-page",
                verifyOwner,
                async () => {
                  await mkdir(pagesDir, { recursive: true });
                  const offset = job!.sourceOffset;
                  const last = offset
                    ? (await stagedPage(job!.sourceIdx, offset - PAGE_SIZE)).at(
                        -1,
                      )
                    : undefined;
                  const inputs = db
                    .select({
                      archiveId: records.archiveId,
                      recordKey: records.recordKey,
                      location: records.location,
                      sha256: records.sha256,
                      bytes: records.bytes,
                    })
                    .from(records)
                    .where(
                      and(
                        inputsOf(db, datasetId, sourceId, plan.configCommit),
                        after(last),
                      ),
                    )
                    .orderBy(records.registeredAt, records.archiveId)
                    .limit(
                      Math.min(PAGE_SIZE, snapshotCounts[sourceId] - offset),
                    )
                    .all();
                  const entries: ManifestInputEntry[] = [];
                  for (const item of inputs) {
                    const relArchive = `inputs/${sourceId}/${item.archiveId}.zip`;
                    const mat = await deps.artifacts.materialize(
                      { kind: "storage", ...item },
                      join(runDir, relArchive),
                    );
                    entries.push({
                      source_id: sourceId,
                      key: item.recordKey,
                      archive: relArchive,
                      ref: item.location,
                      sha256: mat.sha256,
                    });
                  }
                  await writeJson(pagePath(job!.sourceIdx, offset), entries);
                },
              );
              if (stageRes.outcome === "aborted") return;
              if (stageRes.outcome === "failed")
                return void (await failStageOrAssemble(stageRes.error));

              job.sourceOffset += PAGE_SIZE;
              if (job.sourceOffset >= snapshotCounts[sourceId]) {
                job.sourceIdx++;
                job.sourceOffset = 0;
              }
              return void (await next());
            }

            const manifestRes = await guardedRun(
              ctx,
              "write-manifest",
              verifyOwner,
              () =>
                writeAssemblyManifestFromPages(
                  pagesDir,
                  manifestPath,
                  plan.configCommit,
                  sources,
                  snapshotCounts,
                ),
            );
            if (manifestRes.outcome === "aborted") return;
            if (manifestRes.outcome === "failed")
              return void (await failStageOrAssemble(manifestRes.error));

            job.phase = "assemble";
            return void (await next());
          }

          if (job.phase === "assemble") {
            const asmRes = await guardedRun(
              ctx,
              "prepare-assemble",
              verifyOwner,
              async () => {
                const { cli } = await deps.resolve();
                const pinned = pinnedCli(cli, plan.configCommit);
                const { params: asmParams, timeoutMs } = resolveAssemblyConfig(
                  c,
                  datasetId,
                );
                const args = [
                  "prepare",
                  "assemble",
                  "--state",
                  plan.state,
                  "--county",
                  plan.scriptCounty,
                  "--dataset",
                  datasetId,
                  "--inputs",
                  manifestPath,
                  "--output",
                  outDir,
                  "--timeout-ms",
                  String(timeoutMs),
                ];
                if (Object.keys(asmParams).length > 0) {
                  const paramsPath = join(runDir, "params.json");
                  await writeJson(paramsPath, asmParams);
                  args.push("--params", paramsPath);
                }
                await rm(outDir, { recursive: true, force: true });
                const res = await pinned(args, timeoutMs + 60000);
                if (!res.ok)
                  throw Error("prepare assemble failed: " + short(res.report));
                const { count } = validateAssemblyReport(
                  res.report,
                  plan,
                  { datasetId, assemble, sources },
                  snapshotCounts,
                );
                const indexIntegrity = await verifyAssembledIndex(
                  outDir,
                  count,
                  await loadStagedManifestMap(manifestPath),
                );
                return {
                  count,
                  indexSha256: indexIntegrity.sha256,
                  indexBytes: indexIntegrity.bytes,
                };
              },
            );
            if (asmRes.outcome === "aborted") return;
            if (asmRes.outcome === "failed")
              return void (await failStageOrAssemble(asmRes.error));

            if (
              job.rebuildAttempts &&
              (asmRes.value.count !== job.declaredCount ||
                asmRes.value.indexSha256 !== job.indexSha256)
            )
              return void (await failClosed(
                `Assembly rebuild diverged from original run ${runId}: count ${asmRes.value.count}/${job.declaredCount}, index ${asmRes.value.indexSha256.slice(0, 12)}/${job.indexSha256?.slice(0, 12) ?? "missing"}`,
              ));
            job.declaredCount = asmRes.value.count;
            job.indexSha256 = asmRes.value.indexSha256;
            job.indexBytes = asmRes.value.indexBytes;
            job.phase = "commit";
            return void (await next());
          }

          if (job.phase === "commit") {
            const storedAt = await ctx.date.now();
            const commitRes = await guardedRun(
              ctx,
              "commit-page",
              verifyOwner,
              async (checkOwner) => {
                type StagedCommitItem =
                  | {
                      rec: AssemblyIndexRecord;
                      kind: "stored";
                      archive: StorageArchiveRef;
                    }
                  | {
                      rec: AssemblyIndexRecord;
                      kind: "file";
                      abs: string;
                      bytes: number;
                    };
                let page: Awaited<ReturnType<typeof readIndexLinesPage>>;
                const staged: StagedCommitItem[] = [];
                try {
                  page = await readIndexLinesPage(
                    join(outDir, "index.jsonl"),
                    job!.commitOffset,
                    PAGE_SIZE,
                    { bytes: job!.indexBytes, sha256: job!.indexSha256 },
                  );
                  if (
                    page.eof &&
                    job!.committedRecords + page.records.length !==
                      job!.declaredCount
                  )
                    throw Error(
                      `Committed record count ${job!.committedRecords + page.records.length} does not match declared ${job!.declaredCount}`,
                    );
                  for (const rec of page.records) {
                    // Stored before a crash or by an older version. Its
                    // transforms may have finished and deleted the ZIP since,
                    // so skip without bringing the ZIP back.
                    if (
                      db
                        .$count(
                          records,
                          and(
                            is(records.datasetId, datasetId),
                            is(records.configCommit, plan.configCommit),
                            is(records.recordKey, rec.record_key),
                          ),
                        )
                        .sync()
                    ) {
                      assertAssemblyArchivePath(rec);
                      continue;
                    }
                    try {
                      const { path: abs, bytes } =
                        await resolveConfinedAssemblyFile(outDir, rec);
                      staged.push({ rec, kind: "file", abs, bytes });
                    } catch (e) {
                      if ((e as NodeJS.ErrnoException).code !== "ENOENT")
                        throw e;
                      // An interrupted attempt of this page may already have
                      // consumed the scratch ZIP into permanent storage before
                      // the DB transaction committed.
                      const stored =
                        await deps.artifacts.storedAssembledArchive({
                          fips: plan.fips,
                          configCommit: joinedBy,
                          datasetId,
                          runId,
                          recordKey: rec.record_key,
                        });
                      if (!stored) throw e;
                      if (stored.sha256 !== rec.archive_sha256)
                        return {
                          permanentError:
                            "Stored assembly archive SHA-256 mismatch for " +
                            rec.archive,
                        };
                      staged.push({ rec, kind: "stored", archive: stored });
                    }
                  }
                } catch (e) {
                  if (e instanceof ArtifactIntegrityError)
                    return { permanentError: errText(e) };
                  return {
                    scratchError: errText(e),
                    consumed: staged.some((item) => item.kind === "stored"),
                  };
                }

                const joined: (typeof records.$inferInsert)[] = [];
                let consumed = staged.some((item) => item.kind === "stored");
                for (const item of staged) {
                  await checkOwner();
                  const { rec } = item;
                  const identity = {
                    configCommit: joinedBy,
                    datasetId,
                    runId,
                    recordKey: rec.record_key,
                  };
                  let archive: StorageArchiveRef;
                  if (item.kind === "stored") {
                    archive = item.archive;
                  } else {
                    try {
                      ({ archive } = await deps.artifacts.putAssembledArchive(
                        { fips: plan.fips, ...identity },
                        item.abs,
                        { sha256: rec.archive_sha256, bytes: item.bytes },
                        { consume: true, label: "assembled archive" },
                      ));
                      consumed = true;
                    } catch (e) {
                      if (e instanceof StagedArtifactError)
                        return { scratchError: errText(e), consumed };
                      if (e instanceof ArtifactIntegrityError)
                        return { permanentError: errText(e) };
                      return { storageError: errText(e), consumed };
                    }
                  }
                  joined.push({
                    archiveId: assembledArchiveKey({
                      fips: plan.fips,
                      ...identity,
                    }),
                    kind: "assembled",
                    ...identity,
                    configCommit: plan.configCommit,
                    location: archive.location,
                    sha256: archive.sha256,
                    bytes: archive.bytes,
                    registeredAt: storedAt,
                  });
                }
                await checkOwner();
                const {
                  rebuildAttempts: _rebuilds,
                  scratchFailed: _scratch,
                  commitRetries: _retries,
                  blockedUntil: _blocked,
                  lastError: _error,
                  ...rest
                } = job!;
                try {
                  db.transaction((tx) => {
                    if (!isCurrentVersion(tx, plan.configCommit))
                      throw new AssignmentAborted("Configuration changed");
                    // Read again: the county may have got more of them.
                    const { transforms } = tx
                      .select({ transforms: datasets.transforms })
                      .from(datasets)
                      .where(thisDataset)
                      .get()!;
                    for (const record of joined) {
                      tx.insert(records).values(record).run();
                      for (const target of transforms)
                        tx.insert(steps)
                          .values({
                            archiveId: record.archiveId,
                            configCommit: plan.configCommit,
                            ...buildConsumer(
                              { kind: "transform", datasetId, ...target },
                              storedAt,
                            ),
                          })
                          .run();
                    }
                    tx.update(datasets)
                      .set({
                        job: {
                          ...rest,
                          phase: page.eof ? "ack" : "commit",
                          commitOffset: page.nextByteOffset,
                          committedRecords:
                            rest.committedRecords + page.records.length,
                          updatedAt: storedAt,
                        },
                        updatedAt: storedAt,
                        ...(page.eof && {
                          status: "completed" as const,
                          lastError: null,
                          completedAt: storedAt,
                        }),
                      })
                      .where(thisDataset)
                      .run();
                  });
                  // Restate goes on from this page even if a power cut undoes it
                  // here. Its records would be lost once the inputs are deleted.
                  syncCountyDb(db);
                } catch (e) {
                  if (e instanceof AssignmentAborted) throw e;
                  return { storageError: errText(e), consumed };
                }
                return { stored: page.records.length };
              },
            );
            if (commitRes.outcome === "aborted") return;
            if (
              commitRes.outcome === "ok" &&
              commitRes.value.permanentError !== undefined
            )
              return void (await failClosed(commitRes.value.permanentError));
            const storageErr =
              commitRes.outcome === "failed"
                ? commitRes.error
                : commitRes.value.storageError;
            const err =
              storageErr ??
              (commitRes.outcome === "ok"
                ? commitRes.value.scratchError
                : undefined);
            if (err !== undefined) {
              const consumed =
                commitRes.outcome === "ok" && Boolean(commitRes.value.consumed);
              // Ask the table and permanent storage: a crash or rollback after
              // consuming ZIPs can leave stored files with zero DB rows yet.
              const anyStored = await ctx.run("any-stored", async () => {
                if (consumed) return 1;
                if (
                  db
                    .$count(
                      records,
                      and(
                        is(records.datasetId, datasetId),
                        is(records.configCommit, plan.configCommit),
                        is(records.runId, runId),
                      ),
                    )
                    .sync() > 0
                )
                  return 1;
                return (await deps.artifacts.hasAssembledArchives({
                  fips: plan.fips,
                  configCommit: joinedBy,
                  datasetId,
                }))
                  ? 1
                  : 0;
              });
              if (!anyStored) return void (await failAttempt(err));
              if (storageErr !== undefined) return void (await retryPage(err));
              if (!job.scratchFailed) {
                job.scratchFailed = true;
                return void (await retryPage(err));
              }
              // Another version cannot make the same files again. A new run
              // skips the parcels that are stored.
              return void (await (job.joinedBy
                ? failAttempt(err)
                : retryRebuild(err)));
            }

            if (commitRes.outcome === "ok" && commitRes.value.stored)
              deps.feedRecords(ctx, { c, plan }, storedAt);
            ctx.objectSendClient(self, ctx.key).run(input);
            return;
          }

          if (job.phase === "ack") {
            // What was read, which a newer plan may list differently.
            const sourcesRead = Object.keys(snapshotCounts);
            if (job.ackSourceIdx < sourcesRead.length) {
              const sourceId = sourcesRead[job.ackSourceIdx];
              const ackedAt = await ctx.date.now();
              const acked = { ...job, ackOffset: job.ackOffset + PAGE_SIZE };
              if (acked.ackOffset >= snapshotCounts[sourceId]) {
                acked.ackSourceIdx++;
                acked.ackOffset = 0;
              }
              const ackRes = await guardedRun(
                ctx,
                "acknowledge-page",
                verifyOwner,
                async (checkOwner) => {
                  const ids = await stagedPage(
                    job!.ackSourceIdx,
                    job!.ackOffset,
                  );
                  // One transaction, so a ZIP without readers is always marked:
                  // RecordFeeder deletes it if this node stops before it does.
                  const unread = db.transaction(
                    (tx) => {
                      tx.update(steps)
                        .set({
                          status: "completed",
                          lastError: null,
                          updatedAt: ackedAt,
                          completedAt: ackedAt,
                        })
                        .where(
                          and(
                            inArray(steps.archiveId, ids),
                            is(steps.consumerId, assembleConsumerId(datasetId)),
                          ),
                        )
                        .run();
                      // Synced with the page: once the scratch files are gone,
                      // the job must never come back to it.
                      tx.update(datasets)
                        .set({ job: acked })
                        .where(thisDataset)
                        .run();
                      return ids.filter((id) => releaseInput(tx, id, ackedAt));
                    },
                    { behavior: "immediate" },
                  );
                  syncCountyDb(db);
                  for (const archiveId of unread)
                    await deleteInput(
                      {
                        db,
                        fips: plan.fips,
                        artifacts: deps.artifacts,
                        verify: checkOwner,
                      },
                      archiveId,
                      c.retryMs,
                      ackedAt,
                    );
                },
              );
              if (ackRes.outcome === "aborted") return;
              if (ackRes.outcome === "failed")
                return void (await retryPage(ackRes.error));
              job = acked;
              return void (await next());
            }
            await cleanup();
            job.phase = "done";
            job.updatedAt = await ctx.date.now();
            await save(job);
          }
        },
      ),
    },
  });
  return self;
}
