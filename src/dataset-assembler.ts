import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { lstat, mkdir, readdir, rm, stat } from "node:fs/promises";
import { join } from "node:path";
import * as r from "@restatedev/restate-sdk";
import {
  hashStream,
  inspectArtifactFile,
  type ArtifactStore,
} from "./artifact-store.ts";
import { resolveAssemblyConfig } from "./config.ts";
import { pinnedCli, type CountyPlan } from "./county-plan.ts";
import {
  asRecord,
  assertCanonicalReportCounty,
  backoff,
  checkNoReportError,
  cleanupRequest,
  eq,
  errText,
  guardedRun,
  isOwner,
  PAGE_SIZE,
  type TransformWakeInput,
} from "./dataset-dispatch.ts";
import {
  datasetTracker,
  datasetTrackerKey,
  inputArchive,
  SHA256_HEX_RE,
  type ArchiveRef,
  type DatasetMeta,
  type StorageArchiveRef,
} from "./input-state.ts";
import type { InputCleanupRequest } from "./input-cleanup.ts";
import { readJson, short, writeJson } from "./mortgage-publish.ts";
import type { ResolveCli } from "./publish-run.ts";
import type { SharedCounty } from "./source-worker.ts";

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

type ManifestInputEntry = {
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
  meta: DatasetMeta,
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

async function resolveConfinedAssemblyFile(
  outDir: string,
  { record_key, archive }: AssemblyIndexRecord,
): Promise<string> {
  const digest = createHash("sha256").update(record_key).digest("hex");
  const segments = ["records", digest.slice(0, 2), digest + ".zip"];
  if (archive !== segments.join("/"))
    throw Error("Assembly archive path does not match record key: " + archive);
  const baseStat = await lstat(outDir);
  if (baseStat.isSymbolicLink() || !baseStat.isDirectory())
    throw Error("Assembly output directory is not a regular directory");
  let cur = outDir;
  for (let i = 0; i < segments.length; i++) {
    cur = join(cur, segments[i]);
    const st = await lstat(cur);
    if (st.isSymbolicLink())
      throw Error("Symlink rejected inside assembly output: " + archive);
    if (i < segments.length - 1) {
      if (!st.isDirectory())
        throw Error("Non-directory segment in assembly output: " + archive);
    } else if (!st.isFile() || st.size <= 0) {
      throw Error("Missing or empty assembly archive file: " + archive);
    }
  }
  return cur;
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
): Promise<{
  records: AssemblyIndexRecord[];
  nextByteOffset: number;
  eof: boolean;
}> {
  const { size } = await stat(indexPath);
  if (start >= size) return { records: [], nextByteOffset: size, eof: true };
  const records: AssemblyIndexRecord[] = [];
  let consumed = start;
  let carry: Buffer<ArrayBufferLike> = Buffer.alloc(0);
  const stream = createReadStream(indexPath, { start });
  try {
    for await (const raw of stream) {
      const chunk = raw as Buffer;
      const buf = carry.length ? Buffer.concat([carry, chunk]) : chunk;
      let off = 0;
      for (
        let nl: number;
        records.length < limit && (nl = buf.indexOf(0x0a, off)) !== -1;
        off = nl + 1
      ) {
        records.push(
          parseAssemblyIndexLine(buf.subarray(off, nl).toString("utf8")),
        );
        consumed += nl - off + 1;
      }
      if (records.length >= limit)
        return { records, nextByteOffset: consumed, eof: consumed >= size };
      carry = Buffer.from(buf.subarray(off));
      if (carry.length > MAX_INDEX_LINE_BYTES)
        throw Error("Assembly index.jsonl line exceeds maximum length");
    }
    if (carry.length)
      records.push(parseAssemblyIndexLine(carry.toString("utf8")));
    return { records, nextByteOffset: size, eof: true };
  } finally {
    stream.destroy();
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
      const abs = await resolveConfinedAssemblyFile(outDir, rec);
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

export function datasetAssembler(deps: {
  root: string;
  artifacts: ArtifactStore;
  verify: (c: SharedCounty) => Promise<void>;
  resolve: ResolveCli;
  dispatchTransform: (ctx: r.ObjectContext, msg: TransformWakeInput) => void;
  dispatchCleanup: (ctx: r.ObjectContext, msg: InputCleanupRequest) => void;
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
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
        ctx.get<AssemblyJobState>("job"),
      ),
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

          const verifyOwner = () => deps.verify(c);
          if (!(await isOwner(ctx, verifyOwner))) return;

          const now = await ctx.date.now();
          let job = await ctx.get<AssemblyJobState>("job");
          if (job?.phase === "done" || job?.phase === "failed") return;
          if ((job?.blockedUntil ?? 0) > now) return;

          const tracker = ctx.objectClient(datasetTracker, ctx.key);
          const status = await tracker.status();
          if (!status || !status.meta.assemble) return;
          if (
            status.meta.configCommit !== plan.configCommit ||
            status.meta.county.fips !== plan.fips ||
            status.meta.datasetId !== datasetId
          )
            throw new r.TerminalError(
              `DatasetTracker metadata mismatch on ${ctx.key}`,
            );
          if (!status.assemblyReady) return;
          if (status.assembly?.status === "completed") {
            if (!job) return;
          } else if (
            !job?.phase ||
            !job.runId ||
            ((status.assembly?.status === "ready" ||
              status.assembly?.status === "failed") &&
              job.committedRecords === 0)
          ) {
            const asm = await tracker.setAssemblyStatus({ status: "running" });
            job = freshJob(asm.attempts, {
              runId: "asm-" + asm.attempts,
              phase: "stage",
              snapshotCounts: asm.snapshotCounts,
              updatedAt: now,
            });
          }

          const meta = status.meta;
          const snapshotCounts =
            job.snapshotCounts ?? status.assembly?.snapshotCounts;
          if (!snapshotCounts)
            throw new r.TerminalError("Missing immutable assembly snapshot");
          const runId = job.runId!;
          const runDir = join(
            deps.root,
            "assembly-work",
            plan.fips,
            plan.configCommit,
            datasetId,
            runId,
          );
          const pagesDir = join(runDir, "manifest-pages");
          const manifestPath = join(runDir, "inputs.json");
          const outDir = join(runDir, "output");

          const cleanup = () =>
            ctx.run("cleanup-failed-assembly", () =>
              rm(runDir, { recursive: true, force: true }).catch(() => {}),
            );

          const park = async (
            error: string,
            attempt: number,
            nextJob: AssemblyJobState = job!,
          ) => {
            const at = await ctx.date.now();
            const delay = backoff(c.retryMs, attempt);
            nextJob.blockedUntil = at + delay;
            nextJob.lastError = error;
            nextJob.updatedAt = at;
            ctx.set("job", nextJob);
            ctx
              .objectSendClient(self, ctx.key)
              .run(input, r.rpc.sendOpts({ delay }));
          };

          const failAttempt = async (error: string) => {
            await cleanup();
            await tracker.setAssemblyStatus({ status: "failed", error });
            await park(error, job!.attempts, freshJob(job!.attempts));
          };

          const next = async () => {
            job!.updatedAt = await ctx.date.now();
            ctx.set("job", job!);
            ctx.objectSendClient(self, ctx.key).run(input);
          };

          const retryCommitPage = async (error: string) => {
            job!.commitRetries = (job!.commitRetries ?? 0) + 1;
            await park(error, job!.commitRetries);
          };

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
            await tracker.setAssemblyStatus({ status: "failed", error });
            job!.phase = "failed";
            delete job!.blockedUntil;
            job!.lastError = error;
            job!.updatedAt = await ctx.date.now();
            ctx.set("job", job!);
          };

          const failStageOrAssemble = (error: string) =>
            job!.rebuildAttempts ? retryRebuild(error) : failAttempt(error);

          if (job.phase === "stage") {
            if (job.sourceIdx < meta.sources.length) {
              const sourceId = meta.sources[job.sourceIdx];
              const page = await tracker.listSourceInputs({
                sourceId,
                offset: job.sourceOffset,
                limit: PAGE_SIZE,
              });
              const stageItems: {
                archiveId: string;
                recordKey: string;
                archive: ArchiveRef;
              }[] = [];
              for (const archiveId of page.archiveIds) {
                const rec = await ctx
                  .objectClient(inputArchive, archiveId)
                  .status();
                if (!rec)
                  return void (await failStageOrAssemble(
                    "Missing source InputArchive: " + archiveId,
                  ));
                if (
                  rec.kind !== "source" ||
                  rec.configCommit !== plan.configCommit ||
                  rec.county.fips !== plan.fips ||
                  rec.sourceId !== sourceId
                )
                  return void (await failStageOrAssemble(
                    `Cross-pin/source InputArchive ${archiveId} rejected for ${sourceId}`,
                  ));
                stageItems.push({
                  archiveId,
                  recordKey: rec.recordKey,
                  archive: rec.archive,
                });
              }

              const stageRes = await guardedRun(
                ctx,
                "stage-page",
                verifyOwner,
                async () => {
                  await mkdir(pagesDir, { recursive: true });
                  const entries: ManifestInputEntry[] = [];
                  for (const item of stageItems) {
                    const relArchive = `inputs/${sourceId}/${item.archiveId}.zip`;
                    const mat = await deps.artifacts.materialize(
                      item.archive,
                      join(runDir, relArchive),
                    );
                    entries.push({
                      source_id: sourceId,
                      key: item.recordKey,
                      archive: relArchive,
                      ref: item.archive.location,
                      sha256: mat.sha256,
                    });
                  }
                  await writeJson(
                    join(
                      pagesDir,
                      `${String(job!.sourceIdx).padStart(4, "0")}-${String(job!.sourceOffset).padStart(9, "0")}.json`,
                    ),
                    entries,
                  );
                },
              );
              if (stageRes.outcome === "aborted") return;
              if (stageRes.outcome === "failed")
                return void (await failStageOrAssemble(stageRes.error));

              if (page.nextOffset !== null) {
                job.sourceOffset = page.nextOffset;
              } else {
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
                  meta.sources,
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
                  meta,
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
            delete job.commitRetries;
            job.declaredCount = asmRes.value.count;
            job.indexSha256 = asmRes.value.indexSha256;
            job.indexBytes = asmRes.value.indexBytes;
            job.phase = "commit";
            return void (await next());
          }

          if (job.phase === "commit") {
            const commitRes = await guardedRun(
              ctx,
              "commit-page",
              verifyOwner,
              async (checkOwner) => {
                let page: Awaited<ReturnType<typeof readIndexLinesPage>>;
                const staged: {
                  rec: AssemblyIndexRecord;
                  abs: string;
                  expected: { sha256: string; bytes: number };
                }[] = [];
                try {
                  const indexPath = join(outDir, "index.jsonl");
                  const idxStat = await lstat(indexPath).catch(() => null);
                  if (!idxStat || idxStat.isSymbolicLink() || !idxStat.isFile())
                    throw Error("Missing or unsafe assembly index.jsonl");
                  if (
                    job!.indexBytes !== undefined &&
                    idxStat.size !== job!.indexBytes
                  )
                    throw Error(
                      `Assembly index.jsonl size mismatch: expected ${job!.indexBytes}, got ${idxStat.size}`,
                    );
                  if (job!.scratchFailed && job!.indexSha256) {
                    const actualIdx = await hashStream(
                      createReadStream(indexPath),
                    );
                    if (actualIdx.sha256 !== job!.indexSha256)
                      throw Error(
                        "Assembly index.jsonl digest mismatch before commit",
                      );
                  }
                  page = await readIndexLinesPage(
                    indexPath,
                    job!.commitOffset,
                    PAGE_SIZE,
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
                    const abs = await resolveConfinedAssemblyFile(outDir, rec);
                    const expected = await inspectArtifactFile(abs);
                    if (expected.sha256 !== rec.archive_sha256)
                      throw Error(
                        "Assembly archive changed before commit: " +
                          rec.archive,
                      );
                    staged.push({ rec, abs, expected });
                  }
                } catch (e) {
                  return { scratchError: errText(e) };
                }

                const entries: {
                  recordKey: string;
                  archive: StorageArchiveRef;
                }[] = [];
                for (const { rec, abs, expected } of staged) {
                  await checkOwner();
                  const committed = await deps.artifacts.putAssembledArchive(
                    {
                      fips: plan.fips,
                      configCommit: plan.configCommit,
                      datasetId,
                      runId,
                      recordKey: rec.record_key,
                    },
                    abs,
                    expected,
                  );
                  entries.push({
                    recordKey: rec.record_key,
                    archive: committed.archive,
                  });
                }
                return {
                  entries,
                  nextByteOffset: page.nextByteOffset,
                  eof: page.eof,
                };
              },
            );
            if (commitRes.outcome === "aborted") return;
            if (commitRes.outcome === "failed") {
              return void (await (job.committedRecords > 0
                ? retryCommitPage(commitRes.error)
                : failAttempt(commitRes.error)));
            }
            if (commitRes.value.scratchError !== undefined) {
              const err = commitRes.value.scratchError;
              if (job.committedRecords === 0)
                return void (await failAttempt(err));
              if (!job.scratchFailed) {
                job.scratchFailed = true;
                return void (await retryCommitPage(err));
              }
              return void (await retryRebuild(err));
            }

            const { entries, nextByteOffset, eof } = commitRes.value;
            for (const entry of entries) {
              await tracker.registerAssembledRecord({
                runId,
                recordKey: entry.recordKey,
                archive: entry.archive,
              });
            }
            if (entries.length > 0) {
              for (const t of meta.transforms) {
                deps.dispatchTransform(ctx, {
                  c,
                  plan,
                  datasetId,
                  transformId: t.transformId,
                  publicationGroup: t.publicationGroup,
                });
              }
            }

            job.commitOffset = nextByteOffset;
            job.committedRecords += entries.length;
            if (eof) {
              await tracker.setAssemblyStatus({ status: "completed" });
              job.phase = "ack";
            }
            delete job.rebuildAttempts;
            delete job.scratchFailed;
            delete job.commitRetries;
            delete job.blockedUntil;
            delete job.lastError;
            return void (await next());
          }

          if (job.phase === "ack") {
            if (job.ackSourceIdx < meta.sources.length) {
              const sourceId = meta.sources[job.ackSourceIdx];
              const ack = await tracker.acknowledgeSourceInputs({
                sourceId,
                offset: job.ackOffset,
                limit: PAGE_SIZE,
              });
              for (const item of ack.eligible) {
                deps.dispatchCleanup(
                  ctx,
                  cleanupRequest(
                    c,
                    plan.configCommit,
                    item.archiveId,
                    item.archive,
                  ),
                );
              }
              if (ack.nextOffset !== null) {
                job.ackOffset = ack.nextOffset;
              } else {
                job.ackSourceIdx++;
                job.ackOffset = 0;
              }
              return void (await next());
            }
            await ctx.run("cleanup-assembly-scratch", () =>
              rm(runDir, { recursive: true, force: true }).catch(() => {}),
            );
            job.phase = "done";
            delete job.lastError;
            delete job.blockedUntil;
            job.updatedAt = await ctx.date.now();
            ctx.set("job", job);
          }
        },
      ),
    },
  });
  return self;
}
