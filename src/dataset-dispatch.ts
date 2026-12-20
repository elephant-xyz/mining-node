import { createHash, randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import { lstat, mkdir, readdir, rm, stat } from "node:fs/promises";
import { join } from "node:path";
import * as r from "@restatedev/restate-sdk";
import {
  hashStream,
  inspectArtifactFile,
  type ArtifactStore,
} from "./artifact-store.ts";
import {
  isSharedInputCounty,
  resolveAssemblyConfig,
  type Config,
  type SharedInputCountyConfig,
} from "./config.ts";
import {
  FULL_COMMIT_SHA,
  pinnedCli,
  planFingerprint,
  type CountyPlan,
  type PinnedCountyPlan,
} from "./county-plan.ts";
import { canonicalCounty, resolveCounty, resolveStateCounty } from "./fips.ts";
import {
  assertFips,
  assertFullCommit,
  assertLogicalId,
  datasetTracker,
  datasetTrackerKey,
  INPUT_ARCHIVE_ID_RE,
  inputArchive,
  isEligibleStorageArchive,
  isNonRetryingTransformStatus,
  REPROCESS_REQUEST_ID_RE,
  RETRY_EXHAUSTED_REASON,
  SHA256_HEX_RE,
  sha256Hex,
  TRANSFORM_REASON_RE,
  transformConsumerId,
  transformOutputKey,
  VALIDATION_FAILED_REASON,
  type ArchiveRef,
  type DatasetMeta,
  type InputArchiveStatus,
  type ReprocessableTransformStatus,
  type StorageArchiveRef,
} from "./input-state.ts";
import type { InputCleanupRequest } from "./input-cleanup.ts";
import { groupKey, readJson, short, writeJson } from "./mortgage-publish.ts";
import {
  publicationHandoff,
  publicationHandoffKey,
  publicationSlotKey,
} from "./publication-handoff.ts";
import type { ResolveCli } from "./publish-run.ts";
import { ownerKey, ownerMarker } from "./shared-publisher.ts";
import type { SharedCounty } from "./source-worker.ts";

const PAGE_SIZE = 25;
const MAX_SCAN_PAGES = 4;
const MAX_TRACKED_RETRIES = 50;
const MAX_UNKNOWN_TRANSFORM_ATTEMPTS = 3;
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

export type TransformLastReprocess = {
  requestId: string;
  archiveId: string;
  fromStatus: ReprocessableTransformStatus;
  fromReason?: string;
  at: number;
};

export type TransformReprocessRequest = {
  requestId: string;
  county: string;
  owner: string;
  generation: number;
  configCommit: string;
  archiveId: string;
  expectedStatus: ReprocessableTransformStatus;
  expectedReason?: string;
};

export type TransformReprocessResult = {
  outcome: "reprocessed";
  duplicate: boolean;
  requestId: string;
  archiveId: string;
  datasetId: string;
  transformId: string;
  publicationGroup: string;
  configCommit: string;
  previousStatus: ReprocessableTransformStatus;
  previousReason?: string;
  status: "ready";
  branchResumed: boolean;
  branchPaused: boolean;
  woken: boolean;
  reprocessedAt: number;
};

type RecordedReprocess = {
  fingerprint: string;
  result: TransformReprocessResult;
};

type TransformWorkerState = {
  scanOffset: number;
  retries: TransformRetry[];
  retryOverflow?: boolean;
  retrySweepOffset?: number;
  overflowDue?: number;
  overflowAttempt?: number;
  overflowSawFailure?: boolean;
  scheduledWakeAt?: number;
  blocked?: TransformBranchBlock;
  lastReprocess?: TransformLastReprocess;
  lastError?: string;
  updatedAt?: number;
};

export type TransformWorkerStatus = {
  blocked?: TransformBranchBlock;
  lastReprocess?: TransformLastReprocess;
  pendingRetries: number;
  nextRetryAt?: number;
  lastError?: string;
  updatedAt?: number;
};

class AssignmentAborted extends Error {}

type GuardedOutcome<T> =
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

type TransformNonProducingOutcome =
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
  return {
    countyName: c.county,
    owner: c.owner,
    generation: c.generation,
    configCommit,
    archiveId,
    expectedLocation: archive.location,
    expectedSha256: archive.sha256,
    expectedBytes: archive.bytes,
    retryMs: c.retryMs,
  };
}

const isOwner = (ctx: r.ObjectContext, verify: () => Promise<void>) =>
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

const REPROCESS_REQUEST_KEYS = new Set([
  "requestId",
  "county",
  "owner",
  "generation",
  "configCommit",
  "archiveId",
  "expectedStatus",
  "expectedReason",
]);

function terminal(message: string, errorCode: number): never {
  throw new r.TerminalError(message, { errorCode });
}

function parseTransformWorkerKey(key: string) {
  const parts = key.split("~");
  if (parts.length !== 4) terminal("Invalid TransformWorker key: " + key, 400);
  const [fips, datasetId, transformId, configCommit] = parts;
  try {
    transformWorkerKey(fips, datasetId, transformId, configCommit);
  } catch {
    terminal("Invalid TransformWorker key: " + key, 400);
  }
  return { fips, datasetId, transformId, configCommit };
}

function parseReprocessRequest(
  raw: unknown,
  expectedCommit: string,
): TransformReprocessRequest {
  if (!raw || typeof raw !== "object" || Array.isArray(raw))
    terminal("Invalid reprocess request: expected JSON object", 400);
  const obj = raw as Record<string, unknown>;
  for (const key of Object.keys(obj))
    if (!REPROCESS_REQUEST_KEYS.has(key))
      terminal("Unexpected field in reprocess request: " + key, 400);
  if (
    typeof obj.requestId !== "string" ||
    !REPROCESS_REQUEST_ID_RE.test(obj.requestId)
  )
    terminal("Invalid reprocess requestId", 400);
  if (
    typeof obj.county !== "string" ||
    !obj.county.trim() ||
    obj.county !== obj.county.trim()
  )
    terminal("Invalid reprocess county", 400);
  if (
    typeof obj.owner !== "string" ||
    !obj.owner.trim() ||
    obj.owner !== obj.owner.trim()
  )
    terminal("Invalid reprocess owner", 400);
  if (
    typeof obj.generation !== "number" ||
    !Number.isInteger(obj.generation) ||
    obj.generation < 1
  )
    terminal("Invalid reprocess generation", 400);
  if (
    typeof obj.configCommit !== "string" ||
    !FULL_COMMIT_SHA.test(obj.configCommit)
  )
    terminal("Invalid reprocess configCommit", 400);
  if (obj.configCommit !== expectedCommit)
    terminal(
      `Reprocess configCommit ${obj.configCommit} does not match worker key pin ${expectedCommit}`,
      400,
    );
  if (
    typeof obj.archiveId !== "string" ||
    !INPUT_ARCHIVE_ID_RE.test(obj.archiveId)
  )
    terminal("Invalid reprocess archiveId", 400);
  if (obj.expectedStatus !== "rejected" && obj.expectedStatus !== "blocked")
    terminal("Reprocess expectedStatus must be rejected or blocked", 400);
  if (
    obj.expectedReason !== undefined &&
    (typeof obj.expectedReason !== "string" ||
      !TRANSFORM_REASON_RE.test(obj.expectedReason))
  )
    terminal("Invalid reprocess expectedReason", 400);
  return {
    requestId: obj.requestId,
    county: obj.county,
    owner: obj.owner,
    generation: obj.generation,
    configCommit: obj.configCommit,
    archiveId: obj.archiveId,
    expectedStatus: obj.expectedStatus,
    ...(obj.expectedReason !== undefined
      ? { expectedReason: obj.expectedReason }
      : {}),
  };
}

function publicationGroupForTransform(
  plan: CountyPlan,
  datasetId: string,
  transformId: string,
): string | null {
  const tx = Object.hasOwn(plan.transforms, transformId)
    ? plan.transforms[transformId]
    : undefined;
  if (
    !tx ||
    tx.dataset !== datasetId ||
    !Object.hasOwn(plan.datasets, datasetId)
  )
    return null;
  for (const [group, ids] of Object.entries(plan.publications)) {
    if (ids.includes(transformId)) return group;
  }
  return null;
}

export function transformWorker(deps: {
  root: string;
  artifacts: ArtifactStore;
  verify: (c: SharedCounty) => Promise<void>;
  resolve: ResolveCli;
  dispatchCleanup: (ctx: r.ObjectContext, msg: InputCleanupRequest) => void;
  nodeId: string;
  storage: Config["storage"];
  archive: { get(key: string): Promise<Buffer | null> };
  load: () => Promise<Config>;
  readPinnedPlan: (
    ctx: r.ObjectContext,
    countyName: string,
  ) => Promise<PinnedCountyPlan | null>;
}) {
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
    options: { inactivityTimeout: { minutes: 30 }, abortTimeout: { hours: 2 } },
    handlers: {
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) => {
        const state = await ctx.get<TransformWorkerState>("state");
        if (!state) return null;
        return {
          ...(state.blocked ? { blocked: state.blocked } : {}),
          ...(state.lastReprocess
            ? { lastReprocess: state.lastReprocess }
            : {}),
          pendingRetries: state.retries.length,
          nextRetryAt: state.blocked ? undefined : nextWorkerRetryAt(state),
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
          if (!(await isOwner(ctx, verifyOwner))) return;

          const now = await ctx.date.now();
          const state: TransformWorkerState =
            (await ctx.get<TransformWorkerState>("state")) ?? {
              scanOffset: 0,
              retries: [],
            };
          if (state.blocked) return;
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
          let advanceSweepTo: number | undefined;

          const completeOverflowPass = (at: number) => {
            if (state.overflowSawFailure) {
              state.overflowAttempt = (state.overflowAttempt ?? 1) + 1;
              state.overflowDue =
                at + backoff(c.retryMs, state.overflowAttempt);
            } else {
              state.retryOverflow = false;
              delete state.overflowAttempt;
              delete state.overflowDue;
            }
            delete state.retrySweepOffset;
            delete state.overflowSawFailure;
          };

          // 1. Scan DatasetTracker from scanOffset for ready/orphaned items first so
          // new ready records are never blocked behind tracked or overflow retries.
          for (let scans = 0; scans < MAX_SCAN_PAGES; scans++) {
            const page = await tracker.listTransformWork({
              transformId,
              offset: state.scanOffset,
              limit: PAGE_SIZE,
            });
            if ((page.blocked ?? 0) > 0) return;
            const actionable = page.items.filter(
              (item) =>
                (item.status === "ready" || item.status === "running") &&
                !trackedRetryIds.has(item.archiveId),
            );
            const pageEnd = page.nextOffset ?? page.total;
            if (actionable.length > 0) {
              targetArchiveId = actionable[0].archiveId;
              if (actionable.length > 1 || page.nextOffset !== null)
                hasMoreReady = true;
              advanceScanTo =
                actionable.length === 1 ? pageEnd : actionable[0].index + 1;
              break;
            }
            state.scanOffset = pageEnd;
            if (page.nextOffset === null) break;
            if (scans === MAX_SCAN_PAGES - 1) hasMoreReady = true;
          }

          // 2. Check due tracked retries (bounded to MAX_TRACKED_RETRIES slots).
          if (!targetArchiveId) {
            const dueIndex = state.retries.findIndex((x) => x.due <= now);
            if (dueIndex >= 0) {
              retryEntry = state.retries[dueIndex];
              targetArchiveId = retryEntry.archiveId;
            }
          }

          // 3. Bounded, fair overflow sweep on its own backoff schedule so permanent
          // tracked failures never starve overflowed failures or running orphans.
          // ponytail: walks the record index at <= 100 records/wake with shared pass
          // backoff (<= 24h) to keep TransformWorker state O(MAX_TRACKED_RETRIES).
          if (
            !targetArchiveId &&
            state.retryOverflow &&
            (state.overflowDue ?? 0) <= now
          ) {
            state.retrySweepOffset ??= 0;
            for (let scans = 0; scans < MAX_SCAN_PAGES; scans++) {
              const page = await tracker.listTransformWork({
                transformId,
                statuses: ["failed", "running"],
                offset: state.retrySweepOffset,
                limit: PAGE_SIZE,
              });
              const pageEnd = page.nextOffset ?? page.total;
              const candidates = page.items.filter(
                (item) => !trackedRetryIds.has(item.archiveId),
              );
              if (candidates.length > 0) {
                targetArchiveId = candidates[0].archiveId;
                advanceSweepTo =
                  candidates.length === 1 ? pageEnd : candidates[0].index + 1;
                hasMoreReady = true;
                break;
              }
              state.retrySweepOffset = pageEnd;
              if (page.nextOffset === null) {
                completeOverflowPass(now);
                break;
              }
              if (scans === MAX_SCAN_PAGES - 1) hasMoreReady = true;
            }
          }

          const finish = (at: number) => {
            if (advanceScanTo !== undefined) state.scanOffset = advanceScanTo;
            if (advanceSweepTo !== undefined)
              state.retrySweepOffset = advanceSweepTo;
            state.updatedAt = at;
            const nextDue = nextWorkerRetryAt(state);
            if (hasMoreReady || (nextDue !== undefined && nextDue <= at)) {
              delete state.scheduledWakeAt;
              ctx.objectSendClient(self, ctx.key).wake(input);
            } else if (
              nextDue !== undefined &&
              (state.scheduledWakeAt === undefined ||
                nextDue < state.scheduledWakeAt)
            ) {
              state.scheduledWakeAt = nextDue;
              ctx
                .objectSendClient(self, ctx.key)
                .wake(
                  input,
                  r.rpc.sendOpts({ delay: Math.max(1, nextDue - at) }),
                );
            }
            ctx.set("state", state);
          };

          if (!targetArchiveId) return finish(now);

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
            state.retries = state.retries.filter(
              (x) => x.archiveId !== archiveId,
            );
          };

          const maybeDispatchCleanup = (updated: InputArchiveStatus) => {
            if (!isEligibleStorageArchive(updated)) return;
            deps.dispatchCleanup(
              ctx,
              cleanupRequest(
                c,
                plan.configCommit,
                updated.archiveId,
                updated.archive,
              ),
            );
          };

          const pauseBlocked = (
            reason: string,
            blockedAt: number,
            updatedAt: number,
          ) => {
            removeRetry();
            state.blocked = { reason, archiveId, blockedAt };
            state.lastError = "blocked: " + reason;
            state.updatedAt = updatedAt;
            ctx.set("state", state);
          };

          if (isNonRetryingTransformStatus(consumer.status)) {
            const updated = await tracker.setTransformStatus({
              archiveId,
              transformId,
              status: consumer.status,
              reason: consumer.reason,
            });
            if (consumer.status === "blocked") {
              pauseBlocked(consumer.reason!, consumer.updatedAt, now);
              return;
            }
            maybeDispatchCleanup(updated);
            removeRetry();
            return finish(now);
          }

          await tracker.setTransformStatus({
            archiveId,
            transformId,
            status: "running",
          });

          type TransformStepValue =
            | {
                kind: "completed";
                archive: StorageArchiveRef;
                scriptPath: string;
                scriptSha256: string;
                cliVersion: string;
              }
            | {
                kind: TransformNonProducingOutcome;
                reason: string;
                diagnostics?: string;
              };

          const stepResult = await guardedRun<TransformStepValue>(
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
                if (!t.ok) {
                  const classified = validateTransformOutcomeReport(
                    t.report,
                    plan,
                    datasetId,
                    transformId,
                    publicationGroup,
                    inputZip,
                  );
                  if (classified) {
                    if (
                      await lstat(outputZip).catch(
                        (e: NodeJS.ErrnoException) => {
                          if (e.code !== "ENOENT") throw e;
                        },
                      )
                    )
                      throw Error(
                        "transform wrote output zip alongside non-producing outcome",
                      );
                    return {
                      kind: classified.outcome,
                      reason: classified.reason,
                    };
                  }
                  throw Error("transform failed: " + short(t.report));
                }
                const { scriptPath, scriptSha256 } = validateTransformReport(
                  t.report,
                  plan,
                  datasetId,
                  transformId,
                  publicationGroup,
                  { inputZip, outputZip },
                );
                const st = await lstat(outputZip).catch(() => null);
                if (!st?.isFile() || st.size <= 0)
                  throw Error("transform produced missing or empty output zip");

                const v = await pinned(
                  ["validate", outputZip, "--output-csv", validateCsv],
                  timeoutMs,
                );
                if (!v.ok) {
                  if (isGenuineValidationFailure(v.report, outputZip)) {
                    const vr = v.report as Record<string, unknown>;
                    return {
                      kind: "rejected",
                      reason: VALIDATION_FAILED_REASON,
                      diagnostics: `validate failed: valid=false error_count=${vr.error_count} data_groups=${vr.data_groups}`,
                    };
                  }
                  throw Error("validate failed: " + short(v.report));
                }
                validateValidationReport(v.report, outputZip);

                await checkOwner();
                // ponytail: transformArtifactKey is deterministic without runId,
                // relying on deterministic CLI ZIP output across crash-replay retries.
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
                  kind: "completed",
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
          if (!(await isOwner(ctx, verifyOwner))) return;

          const scheduleRetry = (error: string) => {
            const attempt =
              (retryEntry?.attempt ??
                (advanceSweepTo !== undefined
                  ? (state.overflowAttempt ?? 1)
                  : 0)) + 1;
            removeRetry();
            if (state.retries.length < MAX_TRACKED_RETRIES) {
              state.retries.push({
                archiveId,
                attempt,
                due: finishedAt + backoff(c.retryMs, attempt),
              });
            } else {
              state.retryOverflow = true;
              state.overflowAttempt ??= 1;
              state.overflowDue ??= finishedAt + backoff(c.retryMs, 1);
              if (state.retrySweepOffset !== undefined)
                state.overflowSawFailure = true;
            }
            state.lastError = error;
            return finish(finishedAt);
          };

          const settle = async (
            status: "skipped" | "rejected",
            reason: string,
            extra?: { error?: string; unknownAttempts?: number },
          ) => {
            const updated = await tracker.setTransformStatus({
              archiveId,
              transformId,
              status,
              reason,
              ...extra,
            });
            maybeDispatchCleanup(updated);
            removeRetry();
            delete state.lastError;
            return finish(finishedAt);
          };

          if (stepResult.outcome === "failed") {
            const unknownAttempts = stepResult.transient
              ? undefined
              : (consumer.unknownAttempts ?? 0) + 1;
            if ((unknownAttempts ?? 0) >= MAX_UNKNOWN_TRANSFORM_ATTEMPTS)
              return settle("rejected", RETRY_EXHAUSTED_REASON, {
                error: stepResult.error,
                unknownAttempts,
              });
            await tracker.setTransformStatus({
              archiveId,
              transformId,
              status: "failed",
              error: stepResult.error,
              unknownAttempts,
            });
            return scheduleRetry(stepResult.error);
          }

          if (stepResult.value.kind !== "completed") {
            if (stepResult.value.kind === "retryable") {
              const error = "retryable: " + stepResult.value.reason;
              await tracker.setTransformStatus({
                archiveId,
                transformId,
                status: "failed",
                reason: stepResult.value.reason,
                error,
              });
              return scheduleRetry(error);
            }
            if (stepResult.value.kind === "blocked") {
              await tracker.setTransformStatus({
                archiveId,
                transformId,
                status: "blocked",
                reason: stepResult.value.reason,
              });
              pauseBlocked(stepResult.value.reason, finishedAt, finishedAt);
              return;
            }
            return settle(stepResult.value.kind, stepResult.value.reason, {
              error: stepResult.value.diagnostics,
            });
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

          const updated = await tracker.setTransformStatus({
            archiveId,
            transformId,
            status: "completed",
          });
          maybeDispatchCleanup(updated);

          removeRetry();
          delete state.lastError;
          finish(finishedAt);
        },
      ),
      reprocess: r.handlers.object.exclusive(
        async (
          ctx: r.ObjectContext,
          rawInput: TransformReprocessRequest,
        ): Promise<TransformReprocessResult> => {
          const { fips, datasetId, transformId, configCommit } =
            parseTransformWorkerKey(ctx.key);
          const request = parseReprocessRequest(rawInput, configCommit);

          type LiveFenceResult =
            | {
                ok: true;
                county: SharedCounty;
                canonical: { state: string; county: string; fips: string };
                fingerprint: string;
                legacyGroups: string[];
              }
            | { ok: false; errorCode: number; reason: string };

          const live = await ctx.run<LiveFenceResult>(
            "fence-reprocess-config",
            async () => {
              let cfg: Config;
              try {
                cfg = await deps.load();
              } catch {
                return {
                  ok: false,
                  errorCode: 403,
                  reason: "Invalid node configuration",
                };
              }
              if (
                cfg.nodeId !== deps.nodeId ||
                JSON.stringify(cfg.storage) !== JSON.stringify(deps.storage)
              )
                return {
                  ok: false,
                  errorCode: 403,
                  reason: "Node identity or storage changed",
                };
              const current = Object.hasOwn(cfg.counties, request.county)
                ? cfg.counties[request.county]
                : undefined;
              if (!current?.enabled || !isSharedInputCounty(current))
                return {
                  ok: false,
                  errorCode: 403,
                  reason: `County ${request.county} is not an enabled shared-input county`,
                };
              if (
                current.owner !== cfg.nodeId ||
                current.owner !== request.owner
              )
                return {
                  ok: false,
                  errorCode: 403,
                  reason: "County owner mismatch",
                };
              if (current.generation !== request.generation)
                return {
                  ok: false,
                  errorCode: 403,
                  reason: "County generation mismatch",
                };
              let canonical: ReturnType<typeof canonicalCounty>;
              try {
                canonical = canonicalCounty(request.county, current);
              } catch (e) {
                return {
                  ok: false,
                  errorCode: 403,
                  reason: errText(e),
                };
              }
              if (canonical.fips !== fips)
                return {
                  ok: false,
                  errorCode: 403,
                  reason: `County ${request.county} FIPS ${canonical.fips} does not match ${fips}`,
                };
              const legacyGroups: string[] = [];
              for (const [otherName, other] of Object.entries(cfg.counties)) {
                if (otherName === request.county || !other.enabled) continue;
                if (isSharedInputCounty(other)) {
                  let otherFips: string | undefined;
                  try {
                    otherFips = canonicalCounty(otherName, other).fips;
                  } catch {}
                  if (otherFips === fips)
                    return {
                      ok: false,
                      errorCode: 403,
                      reason: `Ambiguous concurrent ownership for ${fips}: ${request.county} conflicts with ${otherName}`,
                    };
                } else {
                  const otherResolved = resolveCounty(otherName, other);
                  if (otherResolved.fips === fips)
                    legacyGroups.push(groupKey(other.dataGroup));
                }
              }
              const storedOwner = await deps.archive.get(
                ownerKey(request.county),
              );
              if (!storedOwner?.equals(ownerMarker(current)))
                return {
                  ok: false,
                  errorCode: 403,
                  reason: "Storage ownership marker mismatch",
                };
              return {
                ok: true,
                county: {
                  ...(current as SharedInputCountyConfig),
                  county: request.county,
                },
                canonical: {
                  state: current.state,
                  county: canonical.county,
                  fips: canonical.fips,
                },
                fingerprint: planFingerprint(request.county, current),
                legacyGroups,
              };
            },
          );
          if (!live.ok) terminal(live.reason, live.errorCode);

          const pinned = await deps.readPinnedPlan(ctx, request.county);
          if (!pinned || pinned.fingerprint !== live.fingerprint)
            terminal(
              `Active pinned plan missing or stale for ${request.county}`,
              409,
            );
          const { plan } = pinned;
          if (plan.configCommit !== configCommit)
            terminal(
              `Active pinned plan commit ${plan.configCommit} does not match requested pin ${configCommit}`,
              409,
            );
          if (
            plan.fips !== fips ||
            plan.state !== live.canonical.state ||
            plan.county !== live.canonical.county
          )
            terminal(
              `Active plan does not match canonical county ${live.canonical.state}/${live.canonical.county} (${fips})`,
              409,
            );
          const publicationGroup = publicationGroupForTransform(
            plan,
            datasetId,
            transformId,
          );
          if (
            !publicationGroup ||
            !planMatchesBranch(
              plan,
              datasetId,
              transformId,
              publicationGroup,
            ) ||
            !live.county.dataGroups.includes(publicationGroup)
          )
            terminal(
              `Transform branch ${datasetId}/${transformId} is not active in pinned plan`,
              409,
            );
          if (live.legacyGroups.includes(groupKey(publicationGroup)))
            terminal(
              `Ambiguous concurrent ownership for ${fips}/${groupKey(publicationGroup)}`,
              403,
            );

          const reqFingerprint = sha256Hex([
            request.county,
            request.owner,
            String(request.generation),
            request.configCommit,
            request.archiveId,
            request.expectedStatus,
            request.expectedReason ?? "",
          ]);
          const reqKey = "reprocessReq:" + request.requestId;
          const recorded = await ctx.get<RecordedReprocess>(reqKey);
          if (recorded) {
            if (recorded.fingerprint !== reqFingerprint)
              terminal(
                "Conflicting reuse of reprocess requestId: " +
                  request.requestId,
                409,
              );
            return { ...recorded.result, duplicate: true };
          }

          const record = await ctx
            .objectClient(inputArchive, request.archiveId)
            .status();
          if (!record)
            terminal("Unknown InputArchive: " + request.archiveId, 404);
          if (
            record.configCommit !== configCommit ||
            record.county.fips !== fips ||
            (record.kind === "assembled" && record.datasetId !== datasetId)
          )
            terminal(
              `InputArchive ${request.archiveId} does not belong to ${ctx.key}`,
              409,
            );
          if (
            record.cleanup.phase === "deleting" ||
            record.cleanup.phase === "deleted"
          )
            terminal(
              `Cannot reprocess archive ${request.archiveId}: input archive cleanup is ${record.cleanup.phase}`,
              409,
            );
          if (record.cleanupEligible)
            terminal(
              `Cannot reprocess archive ${request.archiveId}: input archive is eligible for cleanup`,
              409,
            );
          const consumerId = transformConsumerId(datasetId, transformId);
          const consumer = Object.hasOwn(record.consumers, consumerId)
            ? record.consumers[consumerId]
            : undefined;
          if (
            !consumer ||
            consumer.kind !== "transform" ||
            consumer.publicationGroup !== publicationGroup
          )
            terminal(
              `InputArchive ${request.archiveId} missing transform consumer ${consumerId} (${publicationGroup})`,
              404,
            );
          if (consumer.status !== request.expectedStatus)
            terminal(
              `Transform ${transformId} on ${request.archiveId} is ${consumer.status}, expected ${request.expectedStatus}`,
              412,
            );
          if (
            request.expectedReason !== undefined &&
            consumer.reason !== request.expectedReason
          )
            terminal(
              `Transform ${transformId} on ${request.archiveId} has reason ${consumer.reason ?? "none"}, expected ${request.expectedReason}`,
              412,
            );

          const workId = transformOutputKey({
            fips,
            configCommit,
            datasetId,
            transformId,
            publicationGroup,
            inputArchiveId: request.archiveId,
          });
          const slotId = publicationSlotKey({
            fips,
            publicationGroup,
            datasetId,
            transformId,
            recordKey: record.recordKey,
          });
          const handoffKey = publicationHandoffKey(fips, publicationGroup);
          const existingOutput = await ctx
            .objectClient(publicationHandoff, handoffKey)
            .lookupOutput({ workId, slotId });
          if (existingOutput.work)
            terminal(
              `Validated output ${workId} already exists for archive ${request.archiveId}`,
              409,
            );
          if (existingOutput.slot?.configCommit === configCommit)
            terminal(
              `Validated output already exists for slot ${slotId} on pin ${configCommit}`,
              409,
            );

          if (!(await isOwner(ctx, () => deps.verify(live.county))))
            terminal("Assignment changed", 403);

          const trackerKey = datasetTrackerKey(fips, datasetId, configCommit);
          const tracker = ctx.objectClient(datasetTracker, trackerKey);
          const reprocessed = await tracker.reprocessTransform({
            archiveId: request.archiveId,
            transformId,
            requestId: request.requestId,
            expectedStatus: request.expectedStatus,
            expectedReason: request.expectedReason,
          });

          const state: TransformWorkerState =
            (await ctx.get<TransformWorkerState>("state")) ?? {
              scanOffset: 0,
              retries: [],
            };
          state.retries = state.retries.filter(
            (x) => x.archiveId !== request.archiveId,
          );
          state.scanOffset = Math.min(
            state.scanOffset,
            reprocessed.recordIndex ?? 0,
          );

          let branchResumed = false;
          if (request.expectedStatus === "blocked") {
            if (reprocessed.remainingBlocked === 0) {
              delete state.blocked;
              branchResumed = true;
              if (state.lastError?.startsWith("blocked: "))
                delete state.lastError;
            } else if (state.blocked?.archiveId === request.archiveId) {
              let offset: number | null = 0;
              let nextBlockedId: string | undefined;
              for (let pageNo = 0; pageNo < 100 && offset !== null; pageNo++) {
                const page = await tracker.listTransformWork({
                  transformId,
                  statuses: ["blocked"],
                  offset,
                  limit: 100,
                });
                if (page.items.length > 0) {
                  nextBlockedId = page.items[0].archiveId;
                  break;
                }
                offset = page.nextOffset;
              }
              if (nextBlockedId) {
                const nextRec = await ctx
                  .objectClient(inputArchive, nextBlockedId)
                  .status();
                const nextConsumer = nextRec?.consumers[consumerId];
                state.blocked = {
                  reason: nextConsumer?.reason ?? state.blocked.reason,
                  archiveId: nextBlockedId,
                  blockedAt: nextConsumer?.updatedAt ?? state.blocked.blockedAt,
                };
                state.lastError = "blocked: " + state.blocked.reason;
              }
            }
          }

          const now = await ctx.date.now();
          const branchPaused =
            Boolean(state.blocked) || reprocessed.remainingBlocked > 0;
          const woken = !branchPaused;
          const result: TransformReprocessResult = {
            outcome: "reprocessed",
            duplicate: false,
            requestId: request.requestId,
            archiveId: request.archiveId,
            datasetId,
            transformId,
            publicationGroup,
            configCommit,
            previousStatus: reprocessed.previousStatus,
            ...(reprocessed.previousReason !== undefined
              ? { previousReason: reprocessed.previousReason }
              : {}),
            status: "ready",
            branchResumed,
            branchPaused,
            woken,
            reprocessedAt: now,
          };
          state.lastReprocess = {
            requestId: request.requestId,
            archiveId: request.archiveId,
            fromStatus: reprocessed.previousStatus,
            ...(reprocessed.previousReason !== undefined
              ? { fromReason: reprocessed.previousReason }
              : {}),
            at: now,
          };
          state.updatedAt = now;
          if (woken) delete state.scheduledWakeAt;
          ctx.set("state", state);
          ctx.set(reqKey, {
            fingerprint: reqFingerprint,
            result,
          } satisfies RecordedReprocess);
          if (woken) {
            ctx.objectSendClient(self, ctx.key).wake({
              c: live.county,
              plan,
              datasetId,
              transformId,
              publicationGroup,
            });
          }
          return result;
        },
      ),
    },
  });
  return self;
}
