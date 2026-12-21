import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { lstat, mkdir, readdir, rm, stat } from "node:fs/promises";
import { join } from "node:path";
import * as r from "@restatedev/restate-sdk";
import { and, eq as equals, sql } from "drizzle-orm";
import { z } from "zod";
import {
  hashStream,
  inspectArtifactFile,
  type ArtifactStore,
} from "./artifact-store.ts";
import { resolveAssemblyConfig, verificationSubsetDigest } from "./config.ts";
import {
  FULL_COMMIT_SHA,
  pinnedCli,
  type CountyPlan,
  type PinnedCountyPlan,
} from "./county-plan.ts";
import { resolveStateCounty } from "./fips.ts";
import {
  assertFips,
  assertFullCommit,
  assertLogicalId,
  datasetTracker,
  datasetTrackerKey,
  fail,
  INPUT_ARCHIVE_ID_RE,
  inputArchive,
  REPROCESS_REQUEST_ID_RE,
  SHA256_HEX_RE,
  TRANSFORM_REASON_RE,
  transformConsumerId,
  type ArchiveRef,
  type DatasetMeta,
  type ReprocessableTransformStatus,
  type StorageArchiveRef,
} from "./input-state.ts";
import type { InputCleanupRequest } from "./input-cleanup.ts";
import { groupKey, readJson, short, writeJson } from "./mortgage-publish.ts";
import { publicationSlotKey } from "./publication-handoff.ts";
import type { ResolveCli } from "./publish-run.ts";
import { countyMigrated, type CountyDb } from "./county-db.ts";
import { publications, records, steps } from "./county-schema.ts";
import {
  inactive,
  resolveLiveConfig,
  type LiveConfigDeps,
} from "./shared-publisher.ts";
import type { SharedCounty } from "./source-worker.ts";

const PAGE_SIZE = 25;
export const MAX_UNKNOWN_TRANSFORM_ATTEMPTS = 3;
const MAX_BACKOFF_MS = 86400000;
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

export type TransformBranchBlock = {
  reason: string;
  archiveId: string;
  blockedAt: number;
};

const reprocessRequestSchema = z.strictObject({
  requestId: z.string().regex(REPROCESS_REQUEST_ID_RE),
  county: z.string().min(1),
  owner: z.string().min(1),
  generation: z.int().min(1),
  configCommit: z.string().regex(FULL_COMMIT_SHA),
  archiveId: z.string().regex(INPUT_ARCHIVE_ID_RE),
  expectedStatus: z.enum(["rejected", "blocked"]),
  expectedReason: z.string().regex(TRANSFORM_REASON_RE).optional(),
});

export type TransformReprocessRequest = z.infer<typeof reprocessRequestSchema>;

export type TransformReprocessResult = {
  duplicate: boolean;
  requestId: string;
  archiveId: string;
  datasetId: string;
  transformId: string;
  publicationGroup: string;
  configCommit: string;
  previousStatus: ReprocessableTransformStatus;
  previousReason?: string;
  branchResumed: boolean;
  woken: boolean;
  reprocessedAt: number;
};

type RecordedReprocess = {
  fingerprint: string;
  result: TransformReprocessResult;
};

/** Left by older releases and only read now. */
type TransformWorkerState = {
  retries: TransformRetry[];
  retryOverflow?: boolean;
  overflowDue?: number;
  blocked?: TransformBranchBlock;
  lastError?: string;
  updatedAt?: number;
};

export type TransformWorkerStatus = {
  blocked?: TransformBranchBlock;
  pendingRetries: number;
  retryOverflow?: boolean;
  nextRetryAt?: number;
  lastError?: string;
  updatedAt?: number;
};

class AssignmentAborted extends Error {}

export type GuardedOutcome<T> =
  | { outcome: "ok"; value: T }
  | { outcome: "aborted" }
  | { outcome: "failed"; error: string; transient?: boolean };

const TRANSIENT_INFRA_CODES = new Set([
  "EAGAIN",
  "EBUSY",
  "EMFILE",
  "ENFILE",
  "ETIMEDOUT",
  "ECONNRESET",
  "ECONNREFUSED",
  "ECONNABORTED",
  "EPIPE",
  "EHOSTUNREACH",
  "ENETUNREACH",
  "EAI_AGAIN",
]);

const TRANSIENT_HTTP_STATUSES = new Set([408, 429, 500, 502, 503, 504]);

function isTransientInfraError(err: unknown): boolean {
  let cur: unknown = err;
  for (let depth = 0; cur && typeof cur === "object" && depth < 6; depth++) {
    const e = cur as Record<string, unknown>;
    if (
      TRANSIENT_INFRA_CODES.has(e.code as string) ||
      (e.$retryable && typeof e.$retryable === "object") ||
      TRANSIENT_HTTP_STATUSES.has(
        (e.$metadata as { httpStatusCode?: number } | undefined)
          ?.httpStatusCode as number,
      )
    )
      return true;
    cur = e.cause;
  }
  return false;
}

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

export const errText = (e: unknown) =>
  (e instanceof Error ? e.message : String(e)).slice(0, 300);

export function guardedRun<T>(
  ctx: r.Context,
  name: string,
  verify: () => Promise<void>,
  fn: (checkOwner: () => Promise<void>) => Promise<T>,
): r.RestatePromise<GuardedOutcome<T>> {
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
        error: errText(e),
        transient: isTransientInfraError(e),
      };
    }
  });
}

const CONFIG_REPOSITORY = "elephant-xyz/cli-configurations";
const OUTCOME_SCRIPT_KEYS = new Set([
  "transform",
  "dataset",
  "data_group",
  "step",
  "state",
  "county",
  "repository",
  "commit",
  "path",
  "sha256",
]);

function validateTransformProvenance(
  rawScript: unknown,
  plan: CountyPlan,
  datasetId: string,
  transformId: string,
  publicationGroup: string,
  strictManifest = false,
): { scriptPath: string; scriptSha256: string } {
  const script = asRecord(rawScript, "transform report script");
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
  const scriptCounty = script.county as string;
  if (strictManifest) {
    for (const key of Object.keys(script)) {
      if (!OUTCOME_SCRIPT_KEYS.has(key))
        throw Error("Unexpected field in transform script provenance: " + key);
    }
    eq("transform script repository", script.repository, CONFIG_REPOSITORY);
    if (
      scriptCounty.toLowerCase() !==
      plan.scriptCounty.trim().replaceAll(" ", "_").toLowerCase()
    )
      throw Error("Invalid transform script county directory");
    eq(
      "transform script path",
      script.path,
      `states/${plan.state}/${scriptCounty}/transforms/${transformId}/handler.js`,
    );
  } else if (typeof script.path !== "string" || !script.path.trim()) {
    throw Error("Missing transform script path");
  }
  if (typeof script.sha256 !== "string" || !SHA256_HEX_RE.test(script.sha256))
    throw Error("Invalid transform script sha256");
  return { scriptPath: script.path as string, scriptSha256: script.sha256 };
}

export function validateTransformReport(
  raw: unknown,
  plan: CountyPlan,
  datasetId: string,
  transformId: string,
  publicationGroup: string,
  expected: { inputZip: string; outputZip: string },
): { scriptPath: string; scriptSha256: string } {
  const report = asRecord(raw, "transform report");
  checkNoReportError(report, "transform");
  if (Object.hasOwn(report, "outcome") || Object.hasOwn(report, "reason"))
    throw Error("Successful transform report must not carry outcome or reason");
  eq("transform report command", report.command, "transform");
  if (report.mode !== undefined)
    eq("transform report mode", report.mode, "handler");
  if (report.input_zip !== undefined)
    eq("transform report input_zip", report.input_zip, expected.inputZip);
  if (report.output_zip !== undefined)
    eq("transform report output_zip", report.output_zip, expected.outputZip);
  return validateTransformProvenance(
    report.script,
    plan,
    datasetId,
    transformId,
    publicationGroup,
  );
}

const OUTCOME_REPORT_KEYS = new Set([
  "command",
  "mode",
  "input_zip",
  "script",
  "outcome",
  "reason",
]);

export type TransformNonProducingOutcome =
  | "skipped"
  | "rejected"
  | "blocked"
  | "retryable";

export function validateTransformOutcomeReport(
  raw: unknown,
  plan: CountyPlan,
  datasetId: string,
  transformId: string,
  publicationGroup: string,
  expectedInputZip: string,
): { outcome: TransformNonProducingOutcome; reason: string } | null {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const report = raw as Record<string, unknown>;
  if (!Object.hasOwn(report, "outcome")) return null;
  for (const key of Object.keys(report)) {
    if (!OUTCOME_REPORT_KEYS.has(key))
      throw Error("Unexpected field in transform outcome report: " + key);
  }
  eq("transform outcome command", report.command, "transform");
  eq("transform outcome mode", report.mode, "handler");
  eq("transform outcome input_zip", report.input_zip, expectedInputZip);
  const outcome = report.outcome;
  if (
    outcome !== "skipped" &&
    outcome !== "rejected" &&
    outcome !== "blocked" &&
    outcome !== "retryable"
  )
    throw Error("Invalid transform outcome");
  if (
    typeof report.reason !== "string" ||
    !TRANSFORM_REASON_RE.test(report.reason)
  )
    throw Error("Invalid transform outcome reason");
  validateTransformProvenance(
    report.script,
    plan,
    datasetId,
    transformId,
    publicationGroup,
    true,
  );
  return { outcome, reason: report.reason };
}

export function validateValidationReport(
  raw: unknown,
  expectedInput: string,
): void {
  const report = asRecord(raw, "validate report");
  checkNoReportError(report, "validate");
  eq("validate report command", report.command, "validate");
  if (report.input !== undefined)
    eq("validate report input", report.input, expectedInput);
  if (report.valid !== true || report.error_count !== 0)
    throw Error("Validation failed: " + short(report));
  if (
    !Number.isInteger(report.data_groups) ||
    (report.data_groups as number) < 1
  )
    throw Error("Validation reported no valid data groups");
}

export function isGenuineValidationFailure(
  raw: unknown,
  expectedInput: string,
): boolean {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return false;
  const r = raw as Record<string, unknown>;
  return (
    !Object.hasOwn(r, "error") &&
    !Object.hasOwn(r, "error_kind") &&
    r.ok !== true &&
    r.passed !== true &&
    r.command === "validate" &&
    r.valid === false &&
    Number.isInteger(r.error_count) &&
    (r.error_count as number) >= 1 &&
    Number.isInteger(r.data_groups) &&
    (r.data_groups as number) >= 0 &&
    (r.input === undefined || r.input === expectedInput)
  );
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

export const backoff = (retryMs: number, attempt: number) =>
  Math.min(MAX_BACKOFF_MS, retryMs * 2 ** (attempt - 1));

function cleanupRequest(
  c: SharedCounty,
  configCommit: string,
  archiveId: string,
  archive: StorageArchiveRef,
): InputCleanupRequest {
  const verificationSubset = verificationSubsetDigest(c, c.county);
  return {
    countyName: c.county,
    owner: c.owner,
    generation: c.generation,
    ...(verificationSubset ? { verificationSubset } : {}),
    configCommit,
    archiveId,
    expectedLocation: archive.location,
    expectedSha256: archive.sha256,
    expectedBytes: archive.bytes,
    retryMs: c.retryMs,
  };
}

export const isOwner = (ctx: r.Context, verify: () => Promise<void>) =>
  ctx.run("verify-owner", () =>
    verify().then(
      () => true,
      () => false,
    ),
  );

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

const nextWorkerRetryAt = (state: TransformWorkerState): number | undefined => {
  const dues = state.retries.map((x) => x.due);
  if (state.retryOverflow) dues.push(state.overflowDue ?? 0);
  return dues.length ? Math.min(...dues) : undefined;
};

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

function parseTransformWorkerKey(key: string) {
  const parts = key.split("~");
  if (parts.length !== 4) fail("Invalid TransformWorker key: " + key, 400);
  const [fips, datasetId, transformId, configCommit] = parts;
  try {
    transformWorkerKey(fips, datasetId, transformId, configCommit);
  } catch {
    fail("Invalid TransformWorker key: " + key, 400);
  }
  return { fips, datasetId, transformId, configCommit };
}

function parseReprocessRequest(
  raw: unknown,
  expectedCommit: string,
): TransformReprocessRequest {
  const parsed = reprocessRequestSchema.safeParse(raw);
  if (!parsed.success)
    fail("Invalid reprocess request: " + parsed.error.issues[0]?.message, 400);
  if (parsed.data.configCommit !== expectedCommit)
    fail(
      `Reprocess configCommit ${parsed.data.configCommit} does not match worker key pin ${expectedCommit}`,
      400,
    );
  return parsed.data;
}

export function transformWorker(
  deps: LiveConfigDeps & {
    root: string;
    db: (fips: string) => CountyDb;
    verify: (c: SharedCounty) => Promise<void>;
    dispatchRecords: (
      ctx: r.ObjectContext,
      msg: { c: SharedCounty; plan: CountyPlan },
    ) => void;
    readPinnedPlan: (
      ctx: r.ObjectContext,
      countyName: string,
    ) => Promise<PinnedCountyPlan | null>;
  },
) {
  const self: r.VirtualObjectDefinition<
    "TransformWorker",
    {
      status: (
        ctx: r.ObjectSharedContext,
      ) => Promise<TransformWorkerStatus | null>;
      wake: (ctx: r.ObjectContext, input: TransformWakeInput) => Promise<void>;
      reprocess: (
        ctx: r.ObjectContext,
        input: TransformReprocessRequest,
      ) => Promise<TransformReprocessResult>;
    }
  > = r.object({
    name: "TransformWorker",
    options: {
      state: { preload: ["state"] },
    },
    handlers: {
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) => {
        const state = await ctx.get<TransformWorkerState>("state");
        if (!state) return null;
        return {
          ...(state.blocked ? { blocked: state.blocked } : {}),
          pendingRetries: state.retries.length,
          ...(state.retryOverflow ? { retryOverflow: true } : {}),
          nextRetryAt: state.blocked ? undefined : nextWorkerRetryAt(state),
          lastError: state.lastError,
          updatedAt: state.updatedAt,
        };
      }),
      // Kept for calls queued by older releases: RecordFeeder does this now.
      wake: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          _ctx: r.ObjectContext,
          _input: TransformWakeInput,
        ): Promise<void> => {},
      ),
      reprocess: r.handlers.object.exclusive(
        async (
          ctx: r.ObjectContext,
          rawInput: TransformReprocessRequest,
        ): Promise<TransformReprocessResult> => {
          const { fips, datasetId, transformId, configCommit } =
            parseTransformWorkerKey(ctx.key);
          const request = parseReprocessRequest(rawInput, configCommit);
          const migrated = await ctx.run("is-migrated", async () =>
            countyMigrated(deps.root, fips),
          );
          if (!migrated)
            fail(`County ${fips} is still being moved to its database`, 503);

          const pinned = await deps.readPinnedPlan(ctx, request.county);
          if (!pinned)
            fail(`Active pinned plan missing for ${request.county}`, 409);
          const { plan } = pinned;
          if (plan.configCommit !== configCommit)
            fail(
              `Active pinned plan commit ${plan.configCommit} does not match requested pin ${configCommit}`,
              409,
            );
          const publicationGroup = Object.keys(plan.publications).find((g) =>
            planMatchesBranch(plan, datasetId, transformId, g),
          );
          if (!publicationGroup)
            fail(
              `Transform branch ${datasetId}/${transformId} is not active in pinned plan`,
              409,
            );

          const live = await ctx.run("fence-reprocess-config", () =>
            resolveLiveConfig(deps, fips, groupKey(publicationGroup)).catch(
              () => inactive("Invalid node configuration"),
            ),
          );
          if (!live.ok) fail(live.reason, 403);
          const { match } = live;
          if (match.entryName !== request.county)
            fail(
              `County ${request.county} does not own ${fips}/${publicationGroup}`,
              403,
            );
          if (match.config.owner !== request.owner)
            fail("County owner mismatch", 403);
          if (match.config.generation !== request.generation)
            fail("County generation mismatch", 403);
          if (pinned.fingerprint !== match.fingerprint)
            fail(`Active pinned plan stale for ${request.county}`, 409);
          if (
            plan.fips !== fips ||
            plan.state !== match.county.state ||
            plan.county !== match.county.county
          )
            fail(
              `Active plan does not match canonical county ${match.county.state}/${match.county.county} (${fips})`,
              409,
            );
          const liveCounty: SharedCounty = {
            ...match.config,
            county: match.entryName,
          };

          // ponytail: reprocessReq:* stays in lazy Restate state (excluded from
          // state.preload) for operator-scale idempotency on this pin.
          const reqFingerprint = JSON.stringify(request);
          const reqKey = "reprocessReq:" + request.requestId;
          const recorded = await ctx.get<RecordedReprocess>(reqKey);
          if (recorded) {
            if (recorded.fingerprint !== reqFingerprint)
              fail(
                "Conflicting reuse of reprocess requestId: " +
                  request.requestId,
                409,
              );
            return { ...recorded.result, duplicate: true };
          }

          const db = deps.db(fips);
          const consumerId = transformConsumerId(datasetId, transformId);
          const stepRow = and(
            equals(steps.archiveId, request.archiveId),
            equals(steps.consumerId, consumerId),
          );
          const previousReason = await ctx.run("check-step", async () => {
            const record = db
              .select()
              .from(records)
              .where(equals(records.archiveId, request.archiveId))
              .get();
            if (!record) fail("Unknown input: " + request.archiveId, 404);
            if (
              record.configCommit !== configCommit ||
              (record.kind === "assembled" && record.datasetId !== datasetId)
            )
              fail(
                `Input ${request.archiveId} does not belong to ${ctx.key}`,
                409,
              );
            if (record.cleanupPhase)
              fail(
                `Cannot reprocess archive ${request.archiveId}: input archive cleanup is ${record.cleanupPhase}`,
                409,
              );
            const step = db.select().from(steps).where(stepRow).get();
            if (step?.publicationGroup !== publicationGroup)
              fail(
                `Input ${request.archiveId} missing transform consumer ${consumerId} (${publicationGroup})`,
                404,
              );
            const slotId = publicationSlotKey({
              fips,
              publicationGroup,
              datasetId,
              transformId,
              recordKey: record.recordKey,
            });
            const output = db
              .select({ workId: publications.workId })
              .from(publications)
              .where(
                and(
                  equals(publications.slotId, slotId),
                  equals(publications.configCommit, configCommit),
                ),
              )
              .get();
            if (output)
              fail(
                `Validated output already exists for slot ${slotId} on pin ${configCommit}`,
                409,
              );
            if (step.status !== request.expectedStatus)
              fail(
                `Consumer ${consumerId} on ${request.archiveId} is ${step.status}, expected ${request.expectedStatus}`,
                412,
              );
            if (
              request.expectedReason !== undefined &&
              step.reason !== request.expectedReason
            )
              fail(
                `Consumer ${consumerId} on ${request.archiveId} has reason ${step.reason ?? "none"}, expected ${request.expectedReason}`,
                412,
              );
            return step.reason;
          });

          if (!(await isOwner(ctx, () => deps.verify(liveCounty))))
            fail("Assignment changed", 403);

          const now = await ctx.date.now();
          // Nothing else changes a rejected or blocked step, so the checks above
          // still hold.
          const remainingBlocked = await ctx.run("reprocess-step", async () => {
            db.update(steps)
              .set({
                status: "ready",
                unknownAttempts: null,
                reason: null,
                lastError: null,
                completedAt: null,
                retryAttempt: null,
                nextRetryAt: null,
                reprocessCount: sql`coalesce(${steps.reprocessCount}, 0) + 1`,
                reprocessedAt: now,
                updatedAt: now,
              })
              .where(and(stepRow, equals(steps.status, request.expectedStatus)))
              .run();
            return db.$count(
              steps,
              and(
                equals(steps.configCommit, configCommit),
                equals(steps.consumerId, consumerId),
                equals(steps.status, "blocked"),
              ),
            );
          });

          const branchResumed =
            request.expectedStatus === "blocked" && remainingBlocked === 0;
          const woken = remainingBlocked === 0;
          const result: TransformReprocessResult = {
            duplicate: false,
            requestId: request.requestId,
            archiveId: request.archiveId,
            datasetId,
            transformId,
            publicationGroup,
            configCommit,
            previousStatus: request.expectedStatus,
            ...(previousReason ? { previousReason } : {}),
            branchResumed,
            woken,
            reprocessedAt: now,
          };
          ctx.set(reqKey, {
            fingerprint: reqFingerprint,
            result,
          } satisfies RecordedReprocess);
          if (woken) deps.dispatchRecords(ctx, { c: liveCounty, plan });
          return result;
        },
      ),
    },
  });
  return self;
}
