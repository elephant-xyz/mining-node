import { randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import {
  lstat,
  mkdir,
  open,
  readdir,
  readFile,
  rm,
  stat,
} from "node:fs/promises";
import { join, resolve, sep } from "node:path";
import * as r from "@restatedev/restate-sdk";
import { inspectArtifactFile, type ArtifactStore } from "./artifact-store.ts";
import { pinnedCli, type CountyPlan } from "./county-plan.ts";
import { resolveStateCounty } from "./fips.ts";
import {
  assertFips,
  assertFullCommit,
  assertLogicalId,
  datasetTracker,
  datasetTrackerKey,
  inputArchive,
  SHA256_HEX_RE,
  transformConsumerId,
  type ArchiveRef,
  type DatasetMeta,
  type InputArchiveStatus,
  type StorageArchiveRef,
} from "./input-state.ts";
import { readJson, short, writeJson } from "./mortgage-publish.ts";
import {
  publicationHandoff,
  publicationHandoffKey,
} from "./publication-handoff.ts";
import type { ResolveCli } from "./publish-run.ts";
import type { SharedCounty } from "./source-worker.ts";

const PAGE_SIZE = 25;
const MAX_TRACKED_RETRIES = 50;
const MAX_BACKOFF_MS = 86400000;
const MAX_INDEX_LINE_BYTES = 16 * 1024 * 1024;
const SINGLE_LINE_CONTROL_RE = /[\r\n\0]/;

export type AssemblyRunInput = {
  c: SharedCounty;
  plan: CountyPlan;
  datasetId: string;
};

export type AssemblyJobPhase = "stage" | "assemble" | "commit" | "ack" | "done";

export type AssemblyJobState = {
  runId?: string;
  phase?: AssemblyJobPhase;
  attempts: number;
  sourceIdx: number;
  sourceOffset: number;
  snapshotCounts?: Record<string, number>;
  declaredCount?: number;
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

export type TransformWakeInput = {
  c: SharedCounty;
  plan: CountyPlan;
  datasetId: string;
  transformId: string;
  publicationGroup: string;
};

type TransformRetry = {
  archiveId: string;
  attempt: number;
  due: number;
};

type TransformWorkerState = {
  scanOffset: number;
  retries: TransformRetry[];
  retryOverflow?: boolean;
  retrySweepOffset?: number;
  scheduledWakeAt?: number;
  lastError?: string;
  updatedAt?: number;
};

export type TransformWorkerStatus = {
  pendingRetries: number;
  nextRetryAt?: number;
  lastError?: string;
  updatedAt?: number;
};

class AssignmentAborted extends Error {}

type GuardedOutcome<T> =
  | { outcome: "ok"; value: T }
  | { outcome: "aborted" }
  | { outcome: "failed"; error: string };

export function transformWorkerKey(
  fips: string,
  datasetId: string,
  transformId: string,
  configCommit: string,
): string {
  assertFips(fips);
  assertLogicalId(datasetId, "datasetId");
  assertLogicalId(transformId, "transformId");
  assertFullCommit(configCommit);
  return `${fips}~${datasetId}~${transformId}~${configCommit}`;
}

function eq(label: string, got: unknown, want: unknown) {
  if (got !== want)
    throw Error(
      `${label} mismatch: expected ${String(want)}, got ${String(got)}`,
    );
}

function asRecord(value: unknown, label: string): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value))
    throw Error(`Malformed ${label}: expected JSON object`);
  return value as Record<string, unknown>;
}

function checkNoReportError(report: Record<string, unknown>, label: string) {
  if (
    report.ok === false ||
    report.passed === false ||
    report.error != null ||
    report.error_kind != null
  )
    throw Error(`${label} reported failure: ${short(report)}`);
}

function assertCanonicalReportCounty(
  state: unknown,
  county: unknown,
  plan: CountyPlan,
  label: string,
) {
  if (state !== plan.state || typeof county !== "string" || !county.trim())
    throw Error(`${label} state/county mismatch`);
  const resolved = resolveStateCounty(plan.state, county);
  const expected = resolveStateCounty(plan.state, plan.county);
  if (
    !resolved ||
    resolved.fips !== plan.fips ||
    (expected && resolved.county !== expected.county)
  )
    throw Error(
      `${label} county ${county} does not match ${plan.county} (${plan.fips})`,
    );
}

async function guardedRun<T>(
  ctx: r.ObjectContext,
  name: string,
  verify: () => Promise<void>,
  fn: (checkOwner: () => Promise<void>) => Promise<T>,
): Promise<GuardedOutcome<T>> {
  return ctx.run<GuardedOutcome<T>>(name, async () => {
    const checkOwner = async () => {
      try {
        await verify();
      } catch {
        throw new AssignmentAborted("Assignment changed");
      }
    };
    try {
      await checkOwner();
      return { outcome: "ok", value: await fn(checkOwner) };
    } catch (e) {
      if (e instanceof AssignmentAborted) return { outcome: "aborted" };
      return {
        outcome: "failed",
        error: (e instanceof Error ? e.message : String(e)).slice(0, 300),
      };
    }
  });
}

export function validateTransformReport(
  raw: unknown,
  plan: CountyPlan,
  datasetId: string,
  transformId: string,
  publicationGroup: string,
): { scriptPath: string; scriptSha256: string } {
  const report = asRecord(raw, "transform report");
  checkNoReportError(report, "transform");
  eq("transform report command", report.command, "transform");
  const script = asRecord(report.script, "transform report script");
  eq("transform provenance commit", script.commit, plan.configCommit);
  eq("transform provenance id", script.transform, transformId);
  eq("transform provenance dataset", script.dataset, datasetId);
  eq("transform provenance data_group", script.data_group, publicationGroup);
  eq("transform script step", script.step, "transform");
  assertCanonicalReportCounty(
    script.state,
    script.county,
    plan,
    "transform provenance",
  );
  if (typeof script.path !== "string" || !script.path.trim())
    throw Error("Missing transform script path");
  if (typeof script.sha256 !== "string" || !SHA256_HEX_RE.test(script.sha256))
    throw Error("Invalid transform script sha256");
  return { scriptPath: script.path, scriptSha256: script.sha256 };
}

export function validateValidationReport(raw: unknown): void {
  const report = asRecord(raw, "validate report");
  checkNoReportError(report, "validate");
  eq("validate report command", report.command, "validate");
  if (report.valid !== true || report.error_count !== 0)
    throw Error("Validation failed: " + short(report));
  if (
    typeof report.data_groups !== "number" ||
    !Number.isInteger(report.data_groups) ||
    report.data_groups < 1
  )
    throw Error("Validation reported no valid data groups");
}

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
  relPath: string,
): Promise<string> {
  if (
    typeof relPath !== "string" ||
    !relPath ||
    relPath.startsWith("/") ||
    relPath.includes("\\") ||
    relPath.includes("\0")
  )
    throw Error("Unsafe assembly archive path: " + String(relPath));
  const segments = relPath.split("/");
  if (
    segments.length < 2 ||
    segments[0] !== "records" ||
    segments.some((s) => !s || s === "." || s === "..")
  )
    throw Error("Assembly archive path escapes records/: " + relPath);
  const base = resolve(outDir);
  const full = resolve(base, ...segments);
  if (!full.startsWith(base + sep))
    throw Error("Assembly archive path escapes output directory: " + relPath);
  const baseStat = await lstat(base);
  if (baseStat.isSymbolicLink() || !baseStat.isDirectory())
    throw Error("Assembly output directory is not a regular directory");
  let cur = base;
  for (let i = 0; i < segments.length; i++) {
    cur = join(cur, segments[i]);
    const st = await lstat(cur);
    if (st.isSymbolicLink())
      throw Error("Symlink rejected inside assembly output: " + relPath);
    if (i < segments.length - 1) {
      if (!st.isDirectory())
        throw Error("Non-directory segment in assembly output: " + relPath);
    } else if (!st.isFile() || st.size <= 0) {
      throw Error("Missing or empty assembly archive file: " + relPath);
    }
  }
  return full;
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
        const slice = buf.subarray(off, nl);
        if (slice.length > MAX_INDEX_LINE_BYTES)
          throw Error("Assembly index.jsonl line exceeds maximum length");
        records.push(parseAssemblyIndexLine(slice.toString("utf8")));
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
  meta: DatasetMeta,
  stagedBySourceKey: Map<string, { ref: string | null; sha256: string }>,
): Promise<void> {
  const indexPath = join(outDir, "index.jsonl");
  const idxStat = await lstat(indexPath).catch(() => null);
  if (!idxStat || idxStat.isSymbolicLink() || !idxStat.isFile())
    throw Error("Missing or unsafe assembly index.jsonl");

  const declaredSources = new Set(meta.sources);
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
        if (!declaredSources.has(src.source_id))
          throw Error(
            "Undeclared contributing source in assembly index: " +
              src.source_id,
          );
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
      const abs = await resolveConfinedAssemblyFile(outDir, rec.archive);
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
  const counts: Record<string, number> = Object.fromEntries(
    expectedSources.map((s) => [s, 0]),
  );
  const fh = await open(manifestPath, "w");
  let total = 0;
  try {
    await fh.write(
      `{"version":1,"config_commit":${JSON.stringify(configCommit)},"inputs":[`,
    );
    for (const file of files) {
      const page = await readJson<ManifestInputEntry[]>(
        join(pagesDir, file),
        [],
      );
      for (const entry of page) {
        await fh.write((total > 0 ? "," : "") + JSON.stringify(entry));
        counts[entry.source_id] = (counts[entry.source_id] ?? 0) + 1;
        total++;
      }
    }
    await fh.write("]}\n");
    await fh.sync();
  } finally {
    await fh.close();
  }
  for (const s of expectedSources) {
    if ((counts[s] ?? 0) !== snapshotCounts[s])
      throw Error(
        `Staged input count mismatch for ${s}: expected ${snapshotCounts[s]}, got ${counts[s] ?? 0}`,
      );
    if (counts[s] <= 0)
      throw Error(`No staged inputs available for source ${s}`);
  }
  return total;
}

async function loadStagedManifestMap(
  manifestPath: string,
): Promise<Map<string, { ref: string | null; sha256: string }>> {
  const raw = JSON.parse(await readFile(manifestPath, "utf8")) as {
    inputs: ManifestInputEntry[];
  };
  return new Map(
    raw.inputs.map((item) => [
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
}) {
  const self: r.VirtualObjectDefinition<
    "DatasetAssembler",
    {
      status: (ctx: r.ObjectSharedContext) => Promise<AssemblyJobState | null>;
      run: (ctx: r.ObjectContext, input: AssemblyRunInput) => Promise<void>;
    }
  > = r.object({
    name: "DatasetAssembler",
    options: { inactivityTimeout: { minutes: 30 }, abortTimeout: { hours: 2 } },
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
          const owned = await ctx.run("verify-owner", () =>
            verifyOwner().then(
              () => true,
              () => false,
            ),
          );
          if (!owned) return;

          const now = await ctx.date.now();
          let job = await ctx.get<AssemblyJobState>("job");
          if (job?.phase === "done") return;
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
            status.assembly?.status === "ready" ||
            status.assembly?.status === "failed"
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

          const failAttempt = async (error: string) => {
            const at = await ctx.date.now();
            await ctx.run("cleanup-failed-assembly", () =>
              rm(runDir, { recursive: true, force: true }).catch(() => {}),
            );
            await tracker.setAssemblyStatus({ status: "failed", error });
            const delay = Math.min(
              MAX_BACKOFF_MS,
              c.retryMs * 2 ** Math.max(0, job!.attempts - 1),
            );
            ctx.set(
              "job",
              freshJob(job!.attempts, {
                blockedUntil: at + delay,
                lastError: error,
                updatedAt: at,
              }),
            );
            ctx
              .objectSendClient(self, ctx.key)
              .run(input, r.rpc.sendOpts({ delay }));
          };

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
                  return void (await failAttempt(
                    "Missing source InputArchive: " + archiveId,
                  ));
                if (
                  rec.kind !== "source" ||
                  rec.configCommit !== plan.configCommit ||
                  rec.county.fips !== plan.fips ||
                  rec.sourceId !== sourceId
                )
                  return void (await failAttempt(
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
                return void (await failAttempt(stageRes.error));

              if (page.nextOffset !== null) {
                job.sourceOffset = page.nextOffset;
              } else {
                job.sourceIdx++;
                job.sourceOffset = 0;
              }
              job.updatedAt = await ctx.date.now();
              ctx.set("job", job);
              ctx.objectSendClient(self, ctx.key).run(input);
              return;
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
              return void (await failAttempt(manifestRes.error));

            job.phase = "assemble";
            job.updatedAt = await ctx.date.now();
            ctx.set("job", job);
            ctx.objectSendClient(self, ctx.key).run(input);
            return;
          }

          if (job.phase === "assemble") {
            const asmRes = await guardedRun(
              ctx,
              "prepare-assemble",
              verifyOwner,
              async () => {
                const { cli } = await deps.resolve();
                const pinned = pinnedCli(cli, plan.configCommit);
                const timeoutMs = c.publish?.timeoutMs ?? 300000;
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
                if (Object.keys(c.params).length > 0) {
                  const paramsPath = join(runDir, "params.json");
                  await writeJson(paramsPath, c.params);
                  args.push("--params", paramsPath);
                }
                const res = await pinned(args, timeoutMs);
                if (!res.ok)
                  throw Error("prepare assemble failed: " + short(res.report));
                const { count } = validateAssemblyReport(
                  res.report,
                  plan,
                  meta,
                  snapshotCounts,
                );
                await verifyAssembledIndex(
                  outDir,
                  count,
                  meta,
                  await loadStagedManifestMap(manifestPath),
                );
                return count;
              },
            );
            if (asmRes.outcome === "aborted") return;
            if (asmRes.outcome === "failed")
              return void (await failAttempt(asmRes.error));

            job.declaredCount = asmRes.value;
            job.phase = "commit";
            job.commitOffset = 0;
            job.committedRecords = 0;
            job.updatedAt = await ctx.date.now();
            ctx.set("job", job);
            ctx.objectSendClient(self, ctx.key).run(input);
            return;
          }

          if (job.phase === "commit") {
            const commitRes = await guardedRun(
              ctx,
              "commit-page",
              verifyOwner,
              async (checkOwner) => {
                const page = await readIndexLinesPage(
                  join(outDir, "index.jsonl"),
                  job!.commitOffset,
                  PAGE_SIZE,
                );
                const entries: {
                  recordKey: string;
                  archive: StorageArchiveRef;
                }[] = [];
                for (const rec of page.records) {
                  const abs = await resolveConfinedAssemblyFile(
                    outDir,
                    rec.archive,
                  );
                  const expected = await inspectArtifactFile(abs);
                  if (expected.sha256 !== rec.archive_sha256)
                    throw Error(
                      "Assembly archive changed before commit: " + rec.archive,
                    );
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
              // Once any earlier page has been registered under runId, retry this
              // same commit page with backoff rather than restarting under a new runId.
              if (job.committedRecords > 0) {
                const at = await ctx.date.now();
                const attempt = (job.commitRetries ?? 0) + 1;
                const delay = Math.min(
                  MAX_BACKOFF_MS,
                  c.retryMs * 2 ** (attempt - 1),
                );
                job.commitRetries = attempt;
                job.blockedUntil = at + delay;
                job.lastError = commitRes.error;
                job.updatedAt = at;
                ctx.set("job", job);
                ctx
                  .objectSendClient(self, ctx.key)
                  .run(input, r.rpc.sendOpts({ delay }));
                return;
              }
              return void (await failAttempt(commitRes.error));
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

            delete job.commitRetries;
            delete job.blockedUntil;
            delete job.lastError;
            job.commitOffset = nextByteOffset;
            job.committedRecords += entries.length;
            if (eof) {
              if (job.committedRecords !== job.declaredCount) {
                return void (await failAttempt(
                  `Committed record count ${job.committedRecords} does not match declared ${job.declaredCount}`,
                ));
              }
              await tracker.setAssemblyStatus({ status: "completed" });
              job.phase = "ack";
              job.ackSourceIdx = 0;
              job.ackOffset = 0;
            }
            job.updatedAt = await ctx.date.now();
            ctx.set("job", job);
            ctx.objectSendClient(self, ctx.key).run(input);
            return;
          }

          if (job.phase === "ack") {
            if (job.ackSourceIdx < meta.sources.length) {
              const sourceId = meta.sources[job.ackSourceIdx];
              const ack = await tracker.acknowledgeSourceInputs({
                sourceId,
                offset: job.ackOffset,
                limit: PAGE_SIZE,
              });
              if (ack.nextOffset !== null) {
                job.ackOffset = ack.nextOffset;
              } else {
                job.ackSourceIdx++;
                job.ackOffset = 0;
              }
              job.updatedAt = await ctx.date.now();
              ctx.set("job", job);
              ctx.objectSendClient(self, ctx.key).run(input);
              return;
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

const earliestRetryDue = (retries: readonly TransformRetry[]) =>
  retries.length ? Math.min(...retries.map((x) => x.due)) : undefined;

function planMatchesBranch(
  plan: CountyPlan,
  datasetId: string,
  transformId: string,
  publicationGroup: string,
) {
  const tx = Object.hasOwn(plan.transforms, transformId)
    ? plan.transforms[transformId]
    : undefined;
  const pub = Object.hasOwn(plan.publications, publicationGroup)
    ? plan.publications[publicationGroup]
    : undefined;
  return (
    tx?.dataset === datasetId &&
    Object.hasOwn(plan.datasets, datasetId) &&
    !!pub?.includes(transformId)
  );
}

export function transformWorker(deps: {
  root: string;
  artifacts: ArtifactStore;
  verify: (c: SharedCounty) => Promise<void>;
  resolve: ResolveCli;
}) {
  const self: r.VirtualObjectDefinition<
    "TransformWorker",
    {
      status: (
        ctx: r.ObjectSharedContext,
      ) => Promise<TransformWorkerStatus | null>;
      wake: (ctx: r.ObjectContext, input: TransformWakeInput) => Promise<void>;
    }
  > = r.object({
    name: "TransformWorker",
    options: { inactivityTimeout: { minutes: 30 }, abortTimeout: { hours: 2 } },
    handlers: {
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) => {
        const state = await ctx.get<TransformWorkerState>("state");
        if (!state) return null;
        return {
          pendingRetries: state.retries.length,
          nextRetryAt: earliestRetryDue(state.retries),
          lastError: state.lastError,
          updatedAt: state.updatedAt,
        };
      }),
      wake: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          input: TransformWakeInput,
        ): Promise<void> => {
          const { c, plan, datasetId, transformId, publicationGroup } = input;
          const expectedKey = transformWorkerKey(
            plan.fips,
            datasetId,
            transformId,
            plan.configCommit,
          );
          if (ctx.key !== expectedKey)
            throw new r.TerminalError(
              `TransformWorker key mismatch: expected ${expectedKey}, got ${ctx.key}`,
            );
          if (
            !planMatchesBranch(plan, datasetId, transformId, publicationGroup)
          )
            throw new r.TerminalError(
              `Transform branch ${datasetId}/${transformId}/${publicationGroup} not in plan`,
            );

          const verifyOwner = () => deps.verify(c);
          const owned = await ctx.run("verify-owner", () =>
            verifyOwner().then(
              () => true,
              () => false,
            ),
          );
          if (!owned) return;

          const now = await ctx.date.now();
          const state: TransformWorkerState =
            (await ctx.get<TransformWorkerState>("state")) ?? {
              scanOffset: 0,
              retries: [],
            };
          if (
            state.scheduledWakeAt !== undefined &&
            state.scheduledWakeAt <= now
          )
            delete state.scheduledWakeAt;

          const trackerKey = datasetTrackerKey(
            plan.fips,
            datasetId,
            plan.configCommit,
          );
          const tracker = ctx.objectClient(datasetTracker, trackerKey);
          const trackedRetryIds = new Set(
            state.retries.map((x) => x.archiveId),
          );

          let targetArchiveId: string | undefined;
          let retryEntry: TransformRetry | undefined;
          let hasMoreReady = false;
          let advanceScanTo: number | undefined;

          // 1. Check due retries first (bounded exponential backoff).
          const dueIndex = state.retries.findIndex((x) => x.due <= now);
          if (dueIndex >= 0) {
            retryEntry = state.retries[dueIndex];
            targetArchiveId = retryEntry.archiveId;
          }

          // 2. Otherwise scan DatasetTracker from scanOffset for ready/orphaned items.
          // Failed items are owned by state.retries and the overflow sweep so they
          // never spin in a hot loop without backoff.
          if (!targetArchiveId) {
            for (let scans = 0; scans < 4; scans++) {
              const page = await tracker.listTransformWork({
                transformId,
                offset: state.scanOffset,
                limit: PAGE_SIZE,
              });
              const actionable = page.items.filter(
                (item) =>
                  item.status !== "completed" &&
                  item.status !== "failed" &&
                  !trackedRetryIds.has(item.archiveId),
              );
              const pageEnd = page.nextOffset ?? page.total;
              if (actionable.length > 0) {
                targetArchiveId = actionable[0].archiveId;
                if (actionable.length > 1 || page.nextOffset !== null)
                  hasMoreReady = true;
                if (actionable.length === 1) advanceScanTo = pageEnd;
                break;
              }
              state.scanOffset = pageEnd;
              if (page.nextOffset === null) break;
            }
          }

          // 3. If retry list had overflowed previously and now has room, sweep failed items.
          if (
            !targetArchiveId &&
            state.retryOverflow &&
            state.retries.length < MAX_TRACKED_RETRIES
          ) {
            const sweepOffset = state.retrySweepOffset ?? 0;
            const page = await tracker.listTransformWork({
              transformId,
              statuses: ["failed"],
              offset: sweepOffset,
              limit: PAGE_SIZE,
            });
            const candidate = page.items.find(
              (item) => !trackedRetryIds.has(item.archiveId),
            );
            if (candidate) {
              targetArchiveId = candidate.archiveId;
              hasMoreReady = true;
            } else if (page.nextOffset !== null) {
              state.retrySweepOffset = page.nextOffset;
              hasMoreReady = true;
            } else {
              state.retryOverflow = false;
              delete state.retrySweepOffset;
            }
          }

          const scheduleNext = (atNow: number) => {
            if (
              hasMoreReady ||
              (state.retryOverflow &&
                state.retries.length < MAX_TRACKED_RETRIES)
            ) {
              delete state.scheduledWakeAt;
              ctx.objectSendClient(self, ctx.key).wake(input);
              return;
            }
            const nextDue = earliestRetryDue(state.retries);
            if (nextDue === undefined) return;
            if (nextDue <= atNow) {
              delete state.scheduledWakeAt;
              ctx.objectSendClient(self, ctx.key).wake(input);
              return;
            }
            if (
              state.scheduledWakeAt === undefined ||
              nextDue < state.scheduledWakeAt
            ) {
              state.scheduledWakeAt = nextDue;
              ctx
                .objectSendClient(self, ctx.key)
                .wake(
                  input,
                  r.rpc.sendOpts({ delay: Math.max(1, nextDue - atNow) }),
                );
            }
          };

          if (!targetArchiveId) {
            state.updatedAt = now;
            scheduleNext(now);
            ctx.set("state", state);
            return;
          }

          const archiveId = targetArchiveId;
          const record: InputArchiveStatus | null = await ctx
            .objectClient(inputArchive, archiveId)
            .status();
          if (!record)
            throw new r.TerminalError("Missing InputArchive: " + archiveId);
          if (
            record.configCommit !== plan.configCommit ||
            record.county.fips !== plan.fips
          )
            throw new r.TerminalError(
              `Cross-pin/county InputArchive ${archiveId} rejected for ${ctx.key}`,
            );

          const consumerId = transformConsumerId(datasetId, transformId);
          const consumer = record.consumers[consumerId];
          if (
            !consumer ||
            consumer.kind !== "transform" ||
            consumer.publicationGroup !== publicationGroup
          )
            throw new r.TerminalError(
              `InputArchive ${archiveId} missing consumer ${consumerId} (${publicationGroup})`,
            );

          const removeRetry = () => {
            const idx = state.retries.findIndex(
              (x) => x.archiveId === archiveId,
            );
            if (idx >= 0) state.retries.splice(idx, 1);
          };

          if (consumer.status === "completed") {
            removeRetry();
            if (advanceScanTo !== undefined) state.scanOffset = advanceScanTo;
            state.updatedAt = now;
            scheduleNext(now);
            ctx.set("state", state);
            return;
          }

          await tracker.setTransformStatus({
            archiveId,
            transformId,
            status: "running",
          });

          const stepResult = await guardedRun(
            ctx,
            "transform-validate-commit",
            verifyOwner,
            async (checkOwner) => {
              const workDir = join(
                deps.root,
                "transform-work",
                plan.fips,
                plan.configCommit,
                datasetId,
                transformId,
                archiveId + "-" + randomUUID(),
              );
              try {
                await mkdir(workDir, { recursive: true });
                const inputZip = join(workDir, "input.zip");
                const outputZip = join(workDir, "output.zip");
                const validateCsv = join(workDir, "validate.csv");

                await deps.artifacts.materialize(record.archive, inputZip);

                const { cli, version } = await deps.resolve();
                const pinned = pinnedCli(cli, plan.configCommit);
                const timeoutMs = c.publish?.timeoutMs ?? 300000;

                const t = await pinned(
                  [
                    "transform",
                    "--state",
                    plan.state,
                    "--county",
                    plan.scriptCounty,
                    "--transform",
                    transformId,
                    "--input-zip",
                    inputZip,
                    "--output-zip",
                    outputZip,
                    "--embed-captures",
                  ],
                  timeoutMs,
                );
                if (!t.ok) throw Error("transform failed: " + short(t.report));
                const { scriptPath, scriptSha256 } = validateTransformReport(
                  t.report,
                  plan,
                  datasetId,
                  transformId,
                  publicationGroup,
                );
                const st = await lstat(outputZip).catch(() => null);
                if (!st?.isFile() || st.size <= 0)
                  throw Error("transform produced missing or empty output zip");

                const v = await pinned(
                  ["validate", outputZip, "--output-csv", validateCsv],
                  timeoutMs,
                );
                if (!v.ok) throw Error("validate failed: " + short(v.report));
                validateValidationReport(v.report);

                await checkOwner();
                const committed = await deps.artifacts.putTransformOutput(
                  {
                    fips: plan.fips,
                    configCommit: plan.configCommit,
                    datasetId,
                    transformId,
                    publicationGroup,
                    inputArchiveId: archiveId,
                  },
                  outputZip,
                );
                return {
                  archive: committed.archive,
                  scriptPath,
                  scriptSha256,
                  cliVersion: version,
                };
              } finally {
                await rm(workDir, { recursive: true, force: true }).catch(
                  () => {},
                );
              }
            },
          );

          const finishedAt = await ctx.date.now();
          if (stepResult.outcome === "aborted") return;

          if (stepResult.outcome === "failed") {
            await tracker.setTransformStatus({
              archiveId,
              transformId,
              status: "failed",
              error: stepResult.error,
            });
            const attempt = (retryEntry?.attempt ?? 0) + 1;
            const delay = Math.min(
              MAX_BACKOFF_MS,
              c.retryMs * 2 ** (attempt - 1),
            );
            removeRetry();
            if (state.retries.length < MAX_TRACKED_RETRIES) {
              state.retries.push({
                archiveId,
                attempt,
                due: finishedAt + delay,
              });
            } else {
              state.retryOverflow = true;
            }
            if (advanceScanTo !== undefined) state.scanOffset = advanceScanTo;
            state.lastError = stepResult.error;
            state.updatedAt = finishedAt;
            scheduleNext(finishedAt);
            ctx.set("state", state);
            return;
          }

          const { archive, scriptPath, scriptSha256, cliVersion } =
            stepResult.value;
          // Durable handoff to slice 3.6 MUST succeed before marking transform completed!
          const handoffKey = publicationHandoffKey(plan.fips, publicationGroup);
          const assembler = plan.datasets[datasetId]?.assemble;
          await ctx.objectClient(publicationHandoff, handoffKey).recordOutput({
            county: record.county,
            publicationGroup,
            configCommit: plan.configCommit,
            owner: c.owner,
            generation: c.generation,
            archive,
            producer: {
              datasetId,
              transformId,
              scriptPath,
              scriptSha256,
            },
            lineage: {
              inputArchiveId: archiveId,
              inputKind: record.kind,
              ...(record.sourceId ? { sourceId: record.sourceId } : {}),
              ...(assembler ? { assembler } : {}),
              runId: record.runId,
              recordKey: record.recordKey,
              ...(record.recordIndex !== undefined
                ? { recordIndex: record.recordIndex }
                : {}),
              ...(record.archive.sha256
                ? { inputSha256: record.archive.sha256 }
                : {}),
            },
            cliVersion,
          });

          await tracker.setTransformStatus({
            archiveId,
            transformId,
            status: "completed",
          });

          removeRetry();
          if (advanceScanTo !== undefined) state.scanOffset = advanceScanTo;
          delete state.lastError;
          state.updatedAt = finishedAt;
          scheduleNext(finishedAt);
          ctx.set("state", state);
        },
      ),
    },
  });
  return self;
}
