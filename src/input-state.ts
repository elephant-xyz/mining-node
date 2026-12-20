import { createHash } from "node:crypto";
import * as r from "@restatedev/restate-sdk";
import { logicalIdPattern } from "./config.ts";
import { FULL_COMMIT_SHA, type CountyPlan } from "./county-plan.ts";

const FIPS_RE = /^\d{5}$/;
const STATE_RE = /^[A-Z]{2}$/;
export const SHA256_HEX_RE = /^[0-9a-f]{64}$/;
export const INPUT_ARCHIVE_ID_RE = /^[sa]-[0-9a-f]{64}$/;
export const REPROCESS_REQUEST_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const ARTIFACT_SEGMENT_RE = /^[a-z0-9][a-z0-9._-]{0,127}$/;
const MAX_PAGE_LIMIT = 100;
const DEFAULT_PAGE_LIMIT = 50;

export const ARTIFACT_STORAGE_PREFIX = "artifacts/v1/";

const SOURCE_ARCHIVE_FILE_RE = /^s-[0-9a-f]{64}\.zip$/;
const ASSEMBLED_ARCHIVE_FILE_RE = /^a-[0-9a-f]{64}\.zip$/;

export function isSafeStorageKey(key: unknown): key is string {
  if (typeof key !== "string" || !key.startsWith(ARTIFACT_STORAGE_PREFIX))
    return false;
  const segments = key.split("/");
  return (
    segments.length >= 4 && segments.every((s) => ARTIFACT_SEGMENT_RE.test(s))
  );
}

export function isInputArtifactKey(key: unknown): key is string {
  if (!isSafeStorageKey(key)) return false;
  const segments = key.split("/");
  if (
    segments.length !== 7 ||
    !FIPS_RE.test(segments[2]) ||
    !FULL_COMMIT_SHA.test(segments[3]) ||
    !logicalIdPattern.test(segments[5])
  )
    return false;
  return (
    (segments[4] === "sources" && SOURCE_ARCHIVE_FILE_RE.test(segments[6])) ||
    (segments[4] === "datasets" && ASSEMBLED_ARCHIVE_FILE_RE.test(segments[6]))
  );
}

export type LocalArchiveRef = {
  kind: "local";
  location: string;
  sha256?: undefined;
  bytes?: undefined;
};

export type StorageArchiveRef = {
  kind: "storage";
  location: string;
  sha256: string;
  bytes: number;
};

export type ArchiveRef = LocalArchiveRef | StorageArchiveRef;

export type CanonicalCounty = {
  state: string;
  county: string;
  scriptCounty: string;
  fips: string;
};

export const TRANSFORM_REASON_RE = /^[A-Z][A-Z0-9_]{0,63}$/;
export const RETRY_EXHAUSTED_REASON = "RETRY_EXHAUSTED";
export const VALIDATION_FAILED_REASON = "VALIDATION_FAILED";

export type AssemblyStatus =
  | "waiting"
  | "ready"
  | "running"
  | "failed"
  | "completed";
export type TransformStatus =
  | "ready"
  | "running"
  | "failed"
  | "completed"
  | "skipped"
  | "rejected"
  | "blocked";
export type ReprocessableTransformStatus = "rejected" | "blocked";
export type ConsumerStatus = "pending" | TransformStatus;

export type ArchiveConsumerSpec =
  | {
      kind: "transform";
      datasetId: string;
      transformId: string;
      publicationGroup: string;
    }
  | {
      kind: "assemble";
      datasetId: string;
      assembler: string;
    };

export type ArchiveConsumer = ArchiveConsumerSpec & {
  consumerId: string;
  status: ConsumerStatus;
  attempts: number;
  unknownAttempts?: number;
  reason?: string;
  lastError?: string;
  reprocessCount?: number;
  lastReprocessId?: string;
  reprocessedAt?: number;
  updatedAt: number;
  completedAt?: number;
};

export type InputArchiveCleanupPhase =
  | "retained"
  | "eligible"
  | "local"
  | "deleting"
  | "deleted";

export type InputArchiveCleanupStatus = {
  phase: InputArchiveCleanupPhase;
  attempt: number;
  alreadyMissing?: boolean;
  lastError?: string;
  nextRetryAt?: number;
  updatedAt?: number;
};

export type InputArchiveCleanupRecord = InputArchiveCleanupStatus & {
  phase: "deleting" | "deleted";
  updatedAt: number;
};

export type ClaimCleanupInput = {
  configCommit: string;
  expectedLocation: string;
  expectedSha256: string;
  expectedBytes: number;
};

export type ClaimCleanupResult =
  | {
      outcome: "claimed";
      attempt: number;
      archive: StorageArchiveRef;
    }
  | { outcome: "retained"; retainedBy: string[] }
  | { outcome: "backoff"; attempt: number; nextRetryAt: number }
  | {
      outcome:
        | "missing"
        | "not_storage"
        | "reference_mismatch"
        | "already_deleted";
    };

export type CompleteCleanupInput = {
  attempt: number;
  alreadyMissing: boolean;
};

export type FailCleanupInput = {
  attempt: number;
  error: string;
  nextRetryAt?: number;
};

export type InputArchiveRecord = {
  archiveId: string;
  kind: "source" | "assembled";
  configCommit: string;
  county: CanonicalCounty;
  sourceId?: string;
  datasetId?: string;
  runId: string;
  recordIndex?: number;
  recordKey: string;
  row?: string;
  archive: ArchiveRef;
  consumers: Record<string, ArchiveConsumer>;
  registeredAt: number;
  cleanup?: InputArchiveCleanupRecord;
};

export type InputArchiveStatus = Omit<InputArchiveRecord, "cleanup"> & {
  cleanupEligible: boolean;
  retainedBy: string[];
  cleanup: InputArchiveCleanupStatus;
};

export type RegisterArchiveInput = Omit<
  InputArchiveRecord,
  "archiveId" | "consumers" | "registeredAt" | "cleanup"
> & {
  consumers: ArchiveConsumerSpec[];
};

export type SetConsumerStatusInput = {
  consumerId: string;
  status: TransformStatus;
  reason?: string;
  error?: string;
  unknownAttempts?: number;
};

export type ReprocessConsumerInput = {
  consumerId: string;
  requestId: string;
  expectedStatus: ReprocessableTransformStatus;
  expectedReason?: string;
};

export type ReprocessConsumerResult = {
  status: InputArchiveStatus;
  previousStatus: ReprocessableTransformStatus;
  previousReason?: string;
};

export type ReprocessTransformInput = {
  archiveId: string;
  transformId: string;
  requestId: string;
  expectedStatus: ReprocessableTransformStatus;
  expectedReason?: string;
};

export type ReprocessTransformResult = {
  archive: InputArchiveStatus;
  previousStatus: ReprocessableTransformStatus;
  previousReason?: string;
  recordIndex?: number;
  remainingBlocked: number;
};

export type PlannedTransformTarget = {
  transformId: string;
  publicationGroup: string;
};

export type DatasetMeta = {
  county: CanonicalCounty;
  datasetId: string;
  configCommit: string;
  sources: string[];
  assemble?: string;
  transforms: PlannedTransformTarget[];
};

export type TransformCounts = Record<TransformStatus, number>;

export type DatasetCounts = {
  readyRecords: number;
  transforms: Record<string, TransformCounts>;
};

export type SourcePrerequisiteState = {
  recordCount: number;
  sourceComplete: boolean;
  completedAt?: number;
};

export type AssemblyState = {
  assembler: string;
  status: AssemblyStatus;
  attempts: number;
  lastError?: string;
  snapshotCounts?: Record<string, number>;
  updatedAt: number;
  completedAt?: number;
};

export type DatasetTrackerStatus = {
  meta: DatasetMeta;
  counts: DatasetCounts;
  assembly?: AssemblyState;
  sources?: Record<string, SourcePrerequisiteState>;
  assemblyReady: boolean;
  missingSources: string[];
};

export type RecordPage = {
  archiveIds: string[];
  nextOffset: number | null;
  total: number;
};

export type SourceInputPage = RecordPage & {
  sourceComplete: boolean;
};

export type TransformWorkItem = {
  archiveId: string;
  status: TransformStatus;
  index: number;
};

export type TransformWorkPage = {
  items: TransformWorkItem[];
  nextOffset: number | null;
  total: number;
  blocked?: number;
};

function assertTransformReason(value: unknown): asserts value is string {
  if (typeof value !== "string" || !TRANSFORM_REASON_RE.test(value))
    fail("Invalid transform reason");
}

function isReasonRequiredStatus(
  status: ConsumerStatus,
): status is "skipped" | "rejected" | "blocked" {
  return status === "skipped" || status === "rejected" || status === "blocked";
}

export function isNonRetryingTransformStatus(
  status: ConsumerStatus,
): status is "completed" | "skipped" | "rejected" | "blocked" {
  return status === "completed" || isReasonRequiredStatus(status);
}

export function normalizeTransformCounts(
  raw?: Partial<TransformCounts>,
): TransformCounts {
  return {
    ready: raw?.ready ?? 0,
    running: raw?.running ?? 0,
    failed: raw?.failed ?? 0,
    completed: raw?.completed ?? 0,
    skipped: raw?.skipped ?? 0,
    rejected: raw?.rejected ?? 0,
    blocked: raw?.blocked ?? 0,
  };
}

function normalizeDatasetCounts(raw: DatasetCounts): DatasetCounts {
  return {
    readyRecords: raw.readyRecords,
    transforms: Object.fromEntries(
      Object.entries(raw.transforms).map(([id, tc]) => [
        id,
        normalizeTransformCounts(tc),
      ]),
    ),
  };
}

function fail(message: string, errorCode?: number): never {
  throw new r.TerminalError(
    message,
    errorCode !== undefined ? { errorCode } : undefined,
  );
}

export function assertFullCommit(commit: string) {
  if (typeof commit !== "string" || !FULL_COMMIT_SHA.test(commit))
    fail("Invalid pinned config commit: " + String(commit));
}

export function assertFips(fips: string) {
  if (typeof fips !== "string" || !FIPS_RE.test(fips))
    fail("Invalid canonical FIPS: " + String(fips));
}

export function assertLogicalId(id: string, label: string) {
  if (typeof id !== "string" || !logicalIdPattern.test(id))
    fail(`Invalid ${label}: ${String(id)}`);
}

export function assertNonEmptyString(
  value: unknown,
  label: string,
): asserts value is string {
  if (typeof value !== "string" || !value.trim())
    fail(`Invalid ${label}: expected non-empty string`);
}

function assertPositiveInt(
  value: unknown,
  label: string,
): asserts value is number {
  if (typeof value !== "number" || !Number.isInteger(value) || value < 1)
    fail(`Invalid ${label}: expected positive integer`);
}

export function assertCounty(county: CanonicalCounty) {
  if (!county || typeof county !== "object") fail("Missing canonical county");
  if (typeof county.state !== "string" || !STATE_RE.test(county.state))
    fail("Invalid county state: " + String(county.state));
  assertNonEmptyString(county.county, "county.county");
  assertNonEmptyString(county.scriptCounty, "county.scriptCounty");
  assertFips(county.fips);
}

export function assertArchiveRef(
  archive: ArchiveRef,
  expectedLocation?: string,
) {
  if (!archive || typeof archive !== "object")
    fail("Invalid archive reference");
  if (archive.kind === "storage") {
    if (
      !isSafeStorageKey(archive.location) ||
      typeof archive.sha256 !== "string" ||
      !SHA256_HEX_RE.test(archive.sha256) ||
      !Number.isSafeInteger(archive.bytes) ||
      archive.bytes <= 0
    )
      fail("Invalid storage archive reference");
    if (expectedLocation !== undefined && archive.location !== expectedLocation)
      fail(
        `Storage archive location mismatch: expected ${expectedLocation}, got ${archive.location}`,
      );
    return;
  }
  if (archive.kind === "local") {
    if (typeof archive.location !== "string" || !archive.location.trim())
      fail("Invalid local archive reference");
    return;
  }
  fail("Invalid archive reference");
}

export function sha256Hex(parts: readonly string[]) {
  return createHash("sha256").update(JSON.stringify(parts)).digest("hex");
}

export function clampPage(offset?: number, limit?: number) {
  const start =
    typeof offset === "number" && Number.isInteger(offset) && offset >= 0
      ? offset
      : 0;
  const count =
    typeof limit === "number" && Number.isInteger(limit) && limit >= 1
      ? Math.min(limit, MAX_PAGE_LIMIT)
      : DEFAULT_PAGE_LIMIT;
  return { start, count };
}

export function datasetTrackerKey(
  fips: string,
  datasetId: string,
  configCommit: string,
): string {
  assertFips(fips);
  assertLogicalId(datasetId, "datasetId");
  assertFullCommit(configCommit);
  return `${fips}~${datasetId}~${configCommit}`;
}

export function sourceRecordKey(params: {
  sourceId: string;
  row: string;
}): string {
  assertLogicalId(params.sourceId, "sourceId");
  assertNonEmptyString(params.row, "row");
  return "r-" + sha256Hex(["source-record", params.sourceId, params.row]);
}

export function sourceArchiveKey(params: {
  fips: string;
  configCommit: string;
  sourceId: string;
  runId: string;
  recordIndex: number;
}): string {
  assertFips(params.fips);
  assertFullCommit(params.configCommit);
  assertLogicalId(params.sourceId, "sourceId");
  assertNonEmptyString(params.runId, "runId");
  assertPositiveInt(params.recordIndex, "recordIndex");
  return (
    "s-" +
    sha256Hex([
      "source",
      params.fips,
      params.configCommit,
      params.sourceId,
      params.runId,
      String(params.recordIndex),
    ])
  );
}

export function assembledArchiveKey(params: {
  fips: string;
  configCommit: string;
  datasetId: string;
  runId: string;
  recordKey: string;
}): string {
  assertFips(params.fips);
  assertFullCommit(params.configCommit);
  assertLogicalId(params.datasetId, "datasetId");
  assertNonEmptyString(params.runId, "runId");
  assertNonEmptyString(params.recordKey, "recordKey");
  return (
    "a-" +
    sha256Hex([
      "assembled",
      params.fips,
      params.configCommit,
      params.datasetId,
      params.runId,
      params.recordKey,
    ])
  );
}

export function transformOutputKey(params: {
  fips: string;
  configCommit: string;
  datasetId: string;
  transformId: string;
  publicationGroup: string;
  inputArchiveId: string;
}): string {
  assertFips(params.fips);
  assertFullCommit(params.configCommit);
  assertLogicalId(params.datasetId, "datasetId");
  assertLogicalId(params.transformId, "transformId");
  assertNonEmptyString(params.publicationGroup, "publicationGroup");
  if (
    typeof params.inputArchiveId !== "string" ||
    !INPUT_ARCHIVE_ID_RE.test(params.inputArchiveId)
  )
    fail("Invalid inputArchiveId: " + String(params.inputArchiveId));
  return (
    "t-" +
    sha256Hex([
      "transform",
      params.fips,
      params.configCommit,
      params.datasetId,
      params.transformId,
      params.publicationGroup,
      params.inputArchiveId,
    ])
  );
}

export type SourceArtifactParams = Parameters<typeof sourceArchiveKey>[0];
export type AssembledArtifactParams = Parameters<typeof assembledArchiveKey>[0];
export type TransformArtifactParams = Parameters<typeof transformOutputKey>[0];

export const sourceArtifactKey = (p: SourceArtifactParams) =>
  `${ARTIFACT_STORAGE_PREFIX}${p.fips}/${p.configCommit}/sources/${p.sourceId}/${sourceArchiveKey(p)}.zip`;

export const assembledArtifactKey = (p: AssembledArtifactParams) =>
  `${ARTIFACT_STORAGE_PREFIX}${p.fips}/${p.configCommit}/datasets/${p.datasetId}/${assembledArchiveKey(p)}.zip`;

export const transformArtifactKey = (p: TransformArtifactParams) =>
  `${ARTIFACT_STORAGE_PREFIX}${p.fips}/${p.configCommit}/transforms/${p.datasetId}/${p.transformId}/${transformOutputKey(p)}.zip`;

export function transformConsumerId(datasetId: string, transformId: string) {
  return `transform:${datasetId}:${transformId}`;
}

export function assembleConsumerId(datasetId: string) {
  return `assemble:${datasetId}`;
}

export function countyFromPlan(plan: CountyPlan): CanonicalCounty {
  return {
    state: plan.state,
    county: plan.county,
    scriptCounty: plan.scriptCounty,
    fips: plan.fips,
  };
}

export function datasetsForSource(
  plan: CountyPlan,
  sourceId: string,
): DatasetMeta[] {
  const groups = new Map<string, string>();
  for (const [group, transforms] of Object.entries(plan.publications))
    for (const transformId of transforms) groups.set(transformId, group);
  const county = countyFromPlan(plan);
  const result: DatasetMeta[] = [];
  for (const [datasetId, dataset] of Object.entries(plan.datasets)) {
    if (!dataset.sources.includes(sourceId)) continue;
    const transforms: PlannedTransformTarget[] = [];
    for (const [transformId, transform] of Object.entries(plan.transforms)) {
      if (transform.dataset !== datasetId) continue;
      const publicationGroup = groups.get(transformId);
      if (!publicationGroup)
        fail("Transform missing publication group in plan: " + transformId);
      transforms.push({ transformId, publicationGroup });
    }
    result.push({
      county,
      datasetId,
      configCommit: plan.configCommit,
      sources: [...dataset.sources],
      ...(dataset.assemble ? { assemble: dataset.assemble } : {}),
      transforms,
    });
  }
  return result;
}

export function sourceConsumersFromPlan(
  plan: CountyPlan,
  sourceId: string,
): ArchiveConsumerSpec[] {
  return datasetsForSource(plan, sourceId).flatMap<ArchiveConsumerSpec>(
    ({ datasetId, assemble, transforms }) =>
      assemble
        ? [{ kind: "assemble", datasetId, assembler: assemble }]
        : transforms.map((t) => ({ kind: "transform", datasetId, ...t })),
  );
}

export function isEligibleStorageArchive(
  status: InputArchiveStatus,
): status is InputArchiveStatus & { archive: StorageArchiveRef } {
  return (
    status.cleanupEligible &&
    status.archive.kind === "storage" &&
    status.cleanup.phase !== "deleted"
  );
}

function withCleanup(record: InputArchiveRecord): InputArchiveStatus {
  const all = Object.values(record.consumers);
  const retainedBy = all
    .filter((c) => c.status !== "completed" && c.status !== "skipped")
    .map((c) => c.consumerId);
  const cleanupEligible = all.length > 0 && retainedBy.length === 0;
  return {
    ...record,
    cleanupEligible,
    retainedBy,
    cleanup: record.cleanup ?? {
      phase: !cleanupEligible
        ? "retained"
        : record.archive.kind === "local"
          ? "local"
          : "eligible",
      attempt: 0,
    },
  };
}

async function loadClaimedCleanup(
  ctx: r.ObjectContext,
  attempt: number,
  label: string,
): Promise<
  | { done: true; status: InputArchiveStatus }
  | {
      done: false;
      record: InputArchiveRecord;
      cleanup: InputArchiveCleanupRecord;
    }
> {
  const record = await ctx.get<InputArchiveRecord>("record");
  if (!record) fail("Unknown InputArchive: " + ctx.key);
  if (record.cleanup?.phase === "deleted")
    return { done: true, status: withCleanup(record) };
  if (!record.cleanup || record.cleanup.phase !== "deleting")
    fail("InputArchive cleanup is not claimed: " + ctx.key);
  if (record.cleanup.attempt !== attempt)
    fail(
      `Stale cleanup ${label} attempt ${attempt} on ${ctx.key} (expected ${record.cleanup.attempt})`,
    );
  return { done: false, record, cleanup: record.cleanup };
}

function expectedArchiveIdentity(
  input: Pick<
    InputArchiveRecord,
    | "kind"
    | "county"
    | "configCommit"
    | "sourceId"
    | "datasetId"
    | "runId"
    | "recordIndex"
    | "recordKey"
  >,
) {
  if (input.kind === "source") {
    const params = {
      fips: input.county.fips,
      configCommit: input.configCommit,
      sourceId: input.sourceId!,
      runId: input.runId,
      recordIndex: input.recordIndex!,
    };
    return {
      expectedKey: sourceArchiveKey(params),
      expectedLocation: sourceArtifactKey(params),
    };
  }
  const params = {
    fips: input.county.fips,
    configCommit: input.configCommit,
    datasetId: input.datasetId!,
    runId: input.runId,
    recordKey: input.recordKey,
  };
  return {
    expectedKey: assembledArchiveKey(params),
    expectedLocation: assembledArtifactKey(params),
  };
}

function buildConsumer(
  spec: ArchiveConsumerSpec,
  now: number,
): ArchiveConsumer {
  assertLogicalId(spec.datasetId, "datasetId");
  const isTransform = spec.kind === "transform";
  if (isTransform) {
    assertLogicalId(spec.transformId, "transformId");
    assertNonEmptyString(spec.publicationGroup, "publicationGroup");
  } else {
    assertLogicalId(spec.assembler, "assembler");
  }
  return {
    ...spec,
    consumerId: isTransform
      ? transformConsumerId(spec.datasetId, spec.transformId)
      : assembleConsumerId(spec.datasetId),
    status: isTransform ? "ready" : "pending",
    attempts: 0,
    updatedAt: now,
  };
}

function assertSourceInMeta(meta: DatasetMeta, sourceId: string) {
  assertLogicalId(sourceId, "sourceId");
  if (!meta.sources.includes(sourceId))
    fail(
      `Source ${sourceId} is not a prerequisite of dataset ${meta.datasetId}`,
    );
}

const consumerDetail = (c: ArchiveConsumer) =>
  c.kind === "transform" ? c.publicationGroup : c.assembler;

export const inputArchive = r.object({
  name: "InputArchive",
  handlers: {
    register: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: RegisterArchiveInput,
      ): Promise<{ created: boolean; status: InputArchiveStatus }> => {
        assertCounty(input.county);
        assertNonEmptyString(input.recordKey, "recordKey");
        if (!Array.isArray(input.consumers) || !input.consumers.length)
          fail("Archive registration requires at least one consumer");
        if (input.kind === "source") {
          if (input.datasetId !== undefined)
            fail("Source archive registration must not set datasetId");
        } else if (input.kind === "assembled") {
          if (input.sourceId !== undefined || input.recordIndex !== undefined)
            fail(
              "Assembled archive registration must not set sourceId or recordIndex",
            );
        } else {
          fail("Invalid archive kind: " + String(input.kind));
        }
        const { expectedKey, expectedLocation } =
          expectedArchiveIdentity(input);
        if (ctx.key !== expectedKey)
          fail(
            `InputArchive key mismatch: expected ${expectedKey}, got ${ctx.key}`,
          );
        assertArchiveRef(input.archive, expectedLocation);
        const now = await ctx.date.now();
        const consumers: Record<string, ArchiveConsumer> = {};
        for (const spec of input.consumers) {
          const consumer = buildConsumer(spec, now);
          consumers[consumer.consumerId] = consumer;
        }
        const existing = await ctx.get<InputArchiveRecord>("record");
        if (existing) {
          if (
            existing.recordKey !== input.recordKey ||
            existing.row !== input.row ||
            existing.archive.kind !== input.archive.kind ||
            existing.archive.location !== input.archive.location ||
            existing.archive.sha256 !== input.archive.sha256 ||
            existing.archive.bytes !== input.archive.bytes
          )
            fail("Conflicting re-registration for archive " + ctx.key);
          let changed = false;
          for (const [id, consumer] of Object.entries(consumers)) {
            const prior = existing.consumers[id];
            if (!prior) {
              if (existing.cleanup)
                fail(
                  `Cannot add consumer ${id} to archive ${ctx.key}: input archive is ${existing.cleanup.phase}`,
                );
              existing.consumers[id] = consumer;
              changed = true;
            } else if (consumerDetail(prior) !== consumerDetail(consumer)) {
              fail("Conflicting re-registration for archive " + ctx.key);
            }
          }
          if (changed) ctx.set("record", existing);
          return { created: false, status: withCleanup(existing) };
        }
        const { consumers: _specs, ...identity } = input;
        const record: InputArchiveRecord = {
          ...identity,
          archiveId: ctx.key,
          consumers,
          registeredAt: now,
        };
        ctx.set("record", record);
        return { created: true, status: withCleanup(record) };
      },
    ),
    setConsumerStatus: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: SetConsumerStatusInput,
      ): Promise<InputArchiveStatus> => {
        const record = await ctx.get<InputArchiveRecord>("record");
        if (!record) fail("Unknown InputArchive: " + ctx.key);
        const consumer = Object.hasOwn(record.consumers, input.consumerId)
          ? record.consumers[input.consumerId]
          : undefined;
        if (!consumer)
          fail(`Unknown consumer ${input.consumerId} on archive ${ctx.key}`);
        if (isReasonRequiredStatus(input.status) || input.reason !== undefined)
          assertTransformReason(input.reason);
        if (isNonRetryingTransformStatus(consumer.status)) {
          if (
            input.status === consumer.status &&
            (input.status === "completed" || input.reason === consumer.reason)
          )
            return withCleanup(record);
          const label =
            consumer.status[0].toUpperCase() + consumer.status.slice(1);
          fail(
            `${label} consumer ${input.consumerId} cannot transition to ${input.status}`,
          );
        }
        const now = await ctx.date.now();
        if (input.status === "running" && consumer.status !== "running")
          consumer.attempts++;
        consumer.status = input.status;
        if (input.unknownAttempts !== undefined)
          consumer.unknownAttempts = input.unknownAttempts;
        if (input.reason !== undefined) consumer.reason = input.reason;
        else if (input.status !== "ready") delete consumer.reason;
        if (input.status === "failed")
          consumer.lastError = input.error ?? input.reason ?? "failed";
        else if (input.status === "rejected" || input.status === "blocked") {
          if (input.error !== undefined) consumer.lastError = input.error;
          else delete consumer.lastError;
        } else if (input.status !== "ready") delete consumer.lastError;
        if (input.status === "completed" || input.status === "skipped")
          consumer.completedAt = now;
        consumer.updatedAt = now;
        ctx.set("record", record);
        return withCleanup(record);
      },
    ),
    reprocessConsumer: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: ReprocessConsumerInput,
      ): Promise<ReprocessConsumerResult> => {
        if (
          !input ||
          typeof input.requestId !== "string" ||
          !REPROCESS_REQUEST_ID_RE.test(input.requestId)
        )
          fail("Invalid reprocess requestId", 400);
        if (
          input.expectedStatus !== "rejected" &&
          input.expectedStatus !== "blocked"
        )
          fail(
            `Reprocess requires expectedStatus rejected or blocked, got ${String(input.expectedStatus)}`,
            400,
          );
        if (input.expectedReason !== undefined)
          assertTransformReason(input.expectedReason);

        const record = await ctx.get<InputArchiveRecord>("record");
        if (!record) fail("Unknown InputArchive: " + ctx.key, 404);
        if (record.cleanup)
          fail(
            `Cannot reprocess archive ${ctx.key}: input archive cleanup is ${record.cleanup.phase}`,
            409,
          );
        if (withCleanup(record).cleanupEligible)
          fail(
            `Cannot reprocess archive ${ctx.key}: input archive is eligible for cleanup`,
            409,
          );
        const consumer = Object.hasOwn(record.consumers, input.consumerId)
          ? record.consumers[input.consumerId]
          : undefined;
        if (!consumer || consumer.kind !== "transform")
          fail(
            `Unknown transform consumer ${input.consumerId} on archive ${ctx.key}`,
            404,
          );
        if (consumer.lastReprocessId === input.requestId)
          fail(
            `Duplicate reprocess request ${input.requestId} on archive ${ctx.key}`,
            409,
          );
        if (consumer.status !== input.expectedStatus)
          fail(
            `Consumer ${input.consumerId} on ${ctx.key} is ${consumer.status}, expected ${input.expectedStatus}`,
            412,
          );
        if (
          input.expectedReason !== undefined &&
          consumer.reason !== input.expectedReason
        )
          fail(
            `Consumer ${input.consumerId} on ${ctx.key} has reason ${consumer.reason ?? "none"}, expected ${input.expectedReason}`,
            412,
          );

        const now = await ctx.date.now();
        const previousReason = consumer.reason;
        consumer.status = "ready";
        delete consumer.unknownAttempts;
        delete consumer.reason;
        delete consumer.lastError;
        delete consumer.completedAt;
        consumer.reprocessCount = (consumer.reprocessCount ?? 0) + 1;
        consumer.lastReprocessId = input.requestId;
        consumer.reprocessedAt = now;
        consumer.updatedAt = now;
        ctx.set("record", record);
        return {
          status: withCleanup(record),
          previousStatus: input.expectedStatus,
          ...(previousReason !== undefined ? { previousReason } : {}),
        };
      },
    ),
    claimCleanup: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: ClaimCleanupInput,
      ): Promise<ClaimCleanupResult> => {
        const record = await ctx.get<InputArchiveRecord>("record");
        if (!record) return { outcome: "missing" };
        if (record.archive.kind !== "storage")
          return { outcome: "not_storage" };
        const { expectedKey, expectedLocation } =
          expectedArchiveIdentity(record);
        if (
          record.archiveId !== ctx.key ||
          expectedKey !== ctx.key ||
          !isInputArtifactKey(expectedLocation) ||
          record.archive.location !== expectedLocation ||
          record.configCommit !== input.configCommit ||
          record.archive.location !== input.expectedLocation ||
          record.archive.sha256 !== input.expectedSha256 ||
          record.archive.bytes !== input.expectedBytes
        )
          return { outcome: "reference_mismatch" };
        if (record.cleanup?.phase === "deleted")
          return { outcome: "already_deleted" };
        const { cleanupEligible, retainedBy } = withCleanup(record);
        if (!cleanupEligible) return { outcome: "retained", retainedBy };
        const now = await ctx.date.now();
        if (
          record.cleanup?.phase === "deleting" &&
          record.cleanup.nextRetryAt !== undefined &&
          record.cleanup.nextRetryAt > now
        )
          return {
            outcome: "backoff",
            attempt: record.cleanup.attempt,
            nextRetryAt: record.cleanup.nextRetryAt,
          };
        const attempt = (record.cleanup?.attempt ?? 0) + 1;
        record.cleanup = {
          phase: "deleting",
          attempt,
          updatedAt: now,
          ...(record.cleanup?.lastError !== undefined
            ? { lastError: record.cleanup.lastError }
            : {}),
        };
        ctx.set("record", record);
        return {
          outcome: "claimed",
          attempt,
          archive: record.archive,
        };
      },
    ),
    completeCleanup: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: CompleteCleanupInput,
      ): Promise<InputArchiveStatus> => {
        const loaded = await loadClaimedCleanup(
          ctx,
          input.attempt,
          "completion",
        );
        if (loaded.done) return loaded.status;
        const { record, cleanup } = loaded;
        record.cleanup = {
          phase: "deleted",
          attempt: cleanup.attempt,
          alreadyMissing: input.alreadyMissing,
          updatedAt: await ctx.date.now(),
        };
        ctx.set("record", record);
        return withCleanup(record);
      },
    ),
    failCleanup: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: FailCleanupInput,
      ): Promise<InputArchiveStatus> => {
        const loaded = await loadClaimedCleanup(ctx, input.attempt, "failure");
        if (loaded.done) return loaded.status;
        const { record, cleanup } = loaded;
        const { nextRetryAt: _prevNextRetryAt, ...base } = cleanup;
        record.cleanup = {
          ...base,
          lastError: input.error.slice(0, 300),
          ...(input.nextRetryAt !== undefined
            ? { nextRetryAt: input.nextRetryAt }
            : {}),
          updatedAt: await ctx.date.now(),
        };
        ctx.set("record", record);
        return withCleanup(record);
      },
    ),
    status: r.handlers.object.shared(
      async (
        ctx: r.ObjectSharedContext,
      ): Promise<InputArchiveStatus | null> => {
        const record = await ctx.get<InputArchiveRecord>("record");
        return record ? withCleanup(record) : null;
      },
    ),
  },
});

function validateMeta(key: string, meta: DatasetMeta) {
  assertCounty(meta.county);
  if (
    datasetTrackerKey(meta.county.fips, meta.datasetId, meta.configCommit) !==
    key
  )
    fail("DatasetTracker key mismatch for " + key);
  if (!Array.isArray(meta.sources) || !meta.sources.length)
    fail("Dataset requires at least one source");
  if (new Set(meta.sources).size !== meta.sources.length)
    fail("Dataset lists duplicate sources");
  for (const s of meta.sources) assertLogicalId(s, "sourceId");
  if (meta.assemble !== undefined) assertLogicalId(meta.assemble, "assemble");
  if (meta.sources.length > 1 && !meta.assemble)
    fail("Multi-source dataset requires an explicit assembler");
  if (!Array.isArray(meta.transforms) || !meta.transforms.length)
    fail("Dataset requires at least one planned transform");
  if (
    new Set(meta.transforms.map((t) => t.transformId)).size !==
    meta.transforms.length
  )
    fail("Dataset lists duplicate transforms");
  for (const t of meta.transforms) {
    assertLogicalId(t.transformId, "transformId");
    assertNonEmptyString(t.publicationGroup, "publicationGroup");
  }
}

// ponytail: expanding/narrowing dataGroups at an unchanged configCommit adds
// newly selected transforms to meta/counts for subsequent records without
// wedging SourceWorker; already-acquired records keep their original registered
// consumers (full backfill for added groups requires a new generation/commit).
async function ensureDatasetMeta(
  ctx: r.ObjectContext,
  incoming: DatasetMeta,
): Promise<{ meta: DatasetMeta; counts: DatasetCounts }> {
  validateMeta(ctx.key, incoming);
  const existing = await ctx.get<DatasetMeta>("meta");
  if (
    existing &&
    (existing.assemble !== incoming.assemble ||
      JSON.stringify(existing.sources) !== JSON.stringify(incoming.sources))
  )
    fail("Conflicting dataset metadata for " + ctx.key);
  const meta: DatasetMeta = existing ?? { ...incoming, transforms: [] };
  const counts: DatasetCounts = (await ctx.get<DatasetCounts>("counts")) ?? {
    readyRecords: 0,
    transforms: {},
  };
  let changed = !existing;
  for (const t of incoming.transforms) {
    const prior = meta.transforms.find((x) => x.transformId === t.transformId);
    if (!prior) {
      meta.transforms.push(t);
      counts.transforms[t.transformId] = normalizeTransformCounts();
      changed = true;
    } else if (prior.publicationGroup !== t.publicationGroup) {
      fail("Conflicting dataset metadata for " + ctx.key);
    }
  }
  if (!existing && incoming.assemble) {
    const assembly: AssemblyState = {
      assembler: incoming.assemble,
      status: "waiting",
      attempts: 0,
      updatedAt: await ctx.date.now(),
    };
    ctx.set("assembly", assembly);
    for (const sourceId of incoming.sources)
      ctx.set("src:" + sourceId, { recordCount: 0, sourceComplete: false });
  }
  if (changed) {
    ctx.set("meta", meta);
    ctx.set("counts", counts);
  }
  return { meta, counts };
}

async function readSourceStates(
  ctx: r.ObjectSharedContext,
  sources: readonly string[],
): Promise<Record<string, SourcePrerequisiteState>> {
  const reads = sources.map((sourceId) =>
    ctx.get<SourcePrerequisiteState>("src:" + sourceId),
  );
  const out: Record<string, SourcePrerequisiteState> = {};
  for (let i = 0; i < sources.length; i++) out[sources[i]] = (await reads[i])!;
  return out;
}

async function requireAssembled(ctx: r.ObjectContext) {
  const meta = await ctx.get<DatasetMeta>("meta");
  const counts = await ctx.get<DatasetCounts>("counts");
  const assembly = await ctx.get<AssemblyState>("assembly");
  if (!meta || !counts || !meta.assemble || !assembly)
    fail("Dataset is not an explicitly assembled dataset: " + ctx.key);
  return { meta, counts, assembly };
}

function indexReadyRecord(
  ctx: r.ObjectContext,
  transforms: readonly PlannedTransformTarget[],
  counts: DatasetCounts,
  archiveId: string,
  prior: Record<string, TransformStatus> | null,
) {
  const state = prior ?? {};
  let changed = !prior;
  if (!prior) {
    ctx.set("rec:" + counts.readyRecords, archiveId);
    ctx.set("recIdx:" + archiveId, counts.readyRecords);
    counts.readyRecords++;
  }
  for (const t of transforms) {
    if (Object.hasOwn(state, t.transformId)) continue;
    state[t.transformId] = "ready";
    counts.transforms[t.transformId].ready++;
    changed = true;
  }
  if (changed) {
    ctx.set("recState:" + archiveId, state);
    ctx.set("counts", counts);
  }
}

async function readIndexed(
  ctx: r.ObjectSharedContext,
  prefix: string,
  total: number,
  offset?: number,
  limit?: number,
): Promise<RecordPage> {
  const { start, count } = clampPage(offset, limit);
  const end = Math.min(total, start + count);
  const reads: Promise<string | null>[] = [];
  for (let i = start; i < end; i++) reads.push(ctx.get<string>(prefix + i));
  const archiveIds: string[] = [];
  for (const read of reads) {
    const id = await read;
    if (id === null) fail("Missing indexed entry under " + prefix);
    archiveIds.push(id);
  }
  return { archiveIds, nextOffset: end < total ? end : null, total };
}

export const datasetTracker = r.object({
  name: "DatasetTracker",
  options: { state: { preload: ["meta", "counts", "assembly"] } },
  handlers: {
    recordPassThrough: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: { meta: DatasetMeta; archiveId: string },
      ): Promise<{ created: boolean; readyRecords: number }> => {
        if (input.meta.assemble || input.meta.sources.length !== 1)
          fail(
            "recordPassThrough requires a single-source pass-through dataset",
          );
        assertNonEmptyString(input.archiveId, "archiveId");
        const { counts } = await ensureDatasetMeta(ctx, input.meta);
        const prior = await ctx.get<Record<string, TransformStatus>>(
          "recState:" + input.archiveId,
        );
        indexReadyRecord(
          ctx,
          input.meta.transforms,
          counts,
          input.archiveId,
          prior,
        );
        return { created: !prior, readyRecords: counts.readyRecords };
      },
    ),
    recordSourceInput: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: { meta: DatasetMeta; sourceId: string; archiveId: string },
      ): Promise<void> => {
        if (!input.meta.assemble)
          fail("recordSourceInput requires an explicitly assembled dataset");
        assertNonEmptyString(input.archiveId, "archiveId");
        const { meta } = await ensureDatasetMeta(ctx, input.meta);
        assertSourceInMeta(meta, input.sourceId);
        const dedupeKey = `hasSrcRef:${input.sourceId}:${input.archiveId}`;
        if (await ctx.get<boolean>(dedupeKey)) return;
        const srcKey = "src:" + input.sourceId;
        const src = (await ctx.get<SourcePrerequisiteState>(srcKey))!;
        ctx.set(dedupeKey, true);
        ctx.set(`srcRef:${input.sourceId}:${src.recordCount}`, input.archiveId);
        src.recordCount++;
        ctx.set(srcKey, src);
      },
    ),
    markSourceComplete: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: { meta: DatasetMeta; sourceId: string },
      ): Promise<{ assemblyReady: boolean; status: AssemblyStatus }> => {
        if (!input.meta.assemble)
          fail("markSourceComplete requires an explicitly assembled dataset");
        const { meta } = await ensureDatasetMeta(ctx, input.meta);
        assertSourceInMeta(meta, input.sourceId);
        const now = await ctx.date.now();
        const sources = await readSourceStates(ctx, meta.sources);
        const src = sources[input.sourceId];
        src.sourceComplete = true;
        src.completedAt ??= now;
        ctx.set("src:" + input.sourceId, src);
        const assemblyReady = meta.sources.every(
          (id) => sources[id].sourceComplete,
        );
        const assembly = (await ctx.get<AssemblyState>("assembly"))!;
        if (assemblyReady && assembly.status === "waiting") {
          assembly.status = "ready";
          assembly.updatedAt = now;
          ctx.set("assembly", assembly);
        }
        return { assemblyReady, status: assembly.status };
      },
    ),
    setAssemblyStatus: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: { status: "running" | "failed" | "completed"; error?: string },
      ): Promise<AssemblyState> => {
        const { meta, assembly } = await requireAssembled(ctx);
        const now = await ctx.date.now();
        if (input.status === "running") {
          if (assembly.status === "waiting")
            fail("Assembly prerequisites are not complete yet");
          if (assembly.status === "completed")
            fail("Completed assembly cannot be restarted");
          if (assembly.status !== "running") {
            assembly.attempts++;
            const sources = await readSourceStates(ctx, meta.sources);
            assembly.snapshotCounts = Object.fromEntries(
              meta.sources.map((id) => [id, sources[id].recordCount]),
            );
          }
          assembly.status = "running";
          delete assembly.lastError;
        } else if (input.status === "failed") {
          if (assembly.status === "completed" || assembly.status === "waiting")
            fail(`Cannot fail assembly while status is ${assembly.status}`);
          assembly.status = "failed";
          assembly.lastError = input.error || "failed";
        } else if (input.status === "completed") {
          if (assembly.status === "completed") return assembly;
          if (assembly.status !== "running")
            fail(`Cannot complete assembly while status is ${assembly.status}`);
          assembly.status = "completed";
          assembly.completedAt = now;
          delete assembly.lastError;
        }
        assembly.updatedAt = now;
        ctx.set("assembly", assembly);
        return assembly;
      },
    ),
    registerAssembledRecord: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: { runId: string; recordKey: string; archive: ArchiveRef },
      ): Promise<{ archiveId: string; created: boolean }> => {
        const { meta, counts, assembly } = await requireAssembled(ctx);
        if (assembly.status !== "running" && assembly.status !== "completed")
          fail(
            `Cannot register assembled record while assembly is ${assembly.status}`,
          );
        const archiveParams = {
          fips: meta.county.fips,
          configCommit: meta.configCommit,
          datasetId: meta.datasetId,
          runId: input.runId,
          recordKey: input.recordKey,
        };
        const archiveId = assembledArchiveKey(archiveParams);
        assertArchiveRef(input.archive, assembledArtifactKey(archiveParams));
        const existing = await ctx.get<Record<string, TransformStatus>>(
          "recState:" + archiveId,
        );
        if (assembly.status === "completed" && !existing)
          fail("Cannot register new assembled record after assembly completed");
        await ctx.objectClient(inputArchive, archiveId).register({
          kind: "assembled",
          configCommit: meta.configCommit,
          county: meta.county,
          datasetId: meta.datasetId,
          runId: input.runId,
          recordKey: input.recordKey,
          archive: input.archive,
          consumers: meta.transforms.map((t) => ({
            kind: "transform",
            datasetId: meta.datasetId,
            ...t,
          })),
        });
        indexReadyRecord(ctx, meta.transforms, counts, archiveId, existing);
        return { archiveId, created: !existing };
      },
    ),
    // ponytail: bounded by snapshotCounts taken at assembly start; late source
    // inputs arriving after assembly starts stay retained with no incremental
    // re-assembly path in slice 3.3.
    acknowledgeSourceInputs: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: { sourceId: string; offset?: number; limit?: number },
      ): Promise<{
        acknowledged: number;
        nextOffset: number | null;
        eligible: { archiveId: string; archive: StorageArchiveRef }[];
      }> => {
        const { meta, assembly } = await requireAssembled(ctx);
        if (assembly.status !== "completed")
          fail("Cannot acknowledge source inputs before assembly is completed");
        assertSourceInMeta(meta, input.sourceId);
        const bound = assembly.snapshotCounts?.[input.sourceId] ?? 0;
        const page = await readIndexed(
          ctx,
          `srcRef:${input.sourceId}:`,
          bound,
          input.offset,
          input.limit,
        );
        const consumerId = assembleConsumerId(meta.datasetId);
        const eligible: { archiveId: string; archive: StorageArchiveRef }[] =
          [];
        for (const archiveId of page.archiveIds) {
          const updated = await ctx
            .objectClient(inputArchive, archiveId)
            .setConsumerStatus({ consumerId, status: "completed" });
          if (isEligibleStorageArchive(updated))
            eligible.push({ archiveId, archive: updated.archive });
        }
        return {
          acknowledged: page.archiveIds.length,
          nextOffset: page.nextOffset,
          eligible,
        };
      },
    ),
    // ponytail: per-dataset transform transitions serialize on the dataset key
    // and perform one nested leaf call to InputArchive (acyclic: SourceWorker
    // -> {InputArchive, DatasetTracker} -> InputArchive). If high-throughput
    // parallel writes per dataset ever bottleneck, slice 3.5 can batch/shard.
    setTransformStatus: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: {
          archiveId: string;
          transformId: string;
          status: TransformStatus;
          reason?: string;
          error?: string;
          unknownAttempts?: number;
        },
      ): Promise<InputArchiveStatus> => {
        const meta = await ctx.get<DatasetMeta>("meta");
        const rawCounts = await ctx.get<DatasetCounts>("counts");
        if (!meta || !rawCounts) fail("Unknown DatasetTracker: " + ctx.key);
        const counts = normalizeDatasetCounts(rawCounts);
        if (!Object.hasOwn(counts.transforms, input.transformId))
          fail(
            `Unknown transform ${input.transformId} on dataset ${meta.datasetId}`,
          );
        const recState = await ctx.get<Record<string, TransformStatus>>(
          "recState:" + input.archiveId,
        );
        if (!recState || !Object.hasOwn(recState, input.transformId))
          fail(
            `Record ${input.archiveId} is not tracked for transform ${input.transformId}`,
          );
        const prev = recState[input.transformId];
        if (input.status === "ready" && prev !== "failed")
          fail(
            `Transform ${input.transformId} on ${input.archiveId} is not in failed state`,
          );
        const updated = await ctx
          .objectClient(inputArchive, input.archiveId)
          .setConsumerStatus({
            consumerId: transformConsumerId(meta.datasetId, input.transformId),
            status: input.status,
            reason: input.reason,
            error: input.error,
            unknownAttempts: input.unknownAttempts,
          });
        if (prev !== input.status) {
          counts.transforms[input.transformId][prev]--;
          counts.transforms[input.transformId][input.status]++;
          recState[input.transformId] = input.status;
          ctx.set("recState:" + input.archiveId, recState);
          ctx.set("counts", counts);
        }
        return updated;
      },
    ),
    reprocessTransform: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: ReprocessTransformInput,
      ): Promise<ReprocessTransformResult> => {
        if (
          input.expectedStatus !== "rejected" &&
          input.expectedStatus !== "blocked"
        )
          fail(
            `Reprocess requires expectedStatus rejected or blocked, got ${String(input.expectedStatus)}`,
            400,
          );
        const meta = await ctx.get<DatasetMeta>("meta");
        const rawCounts = await ctx.get<DatasetCounts>("counts");
        if (!meta || !rawCounts)
          fail("Unknown DatasetTracker: " + ctx.key, 404);
        const counts = normalizeDatasetCounts(rawCounts);
        if (!Object.hasOwn(counts.transforms, input.transformId))
          fail(
            `Unknown transform ${input.transformId} on dataset ${meta.datasetId}`,
            404,
          );
        const recState = await ctx.get<Record<string, TransformStatus>>(
          "recState:" + input.archiveId,
        );
        if (!recState || !Object.hasOwn(recState, input.transformId))
          fail(
            `Record ${input.archiveId} is not tracked for transform ${input.transformId}`,
            404,
          );
        const prev = recState[input.transformId];
        if (prev !== input.expectedStatus)
          fail(
            `Transform ${input.transformId} on ${input.archiveId} is ${prev}, expected ${input.expectedStatus}`,
            412,
          );
        const updated = await ctx
          .objectClient(inputArchive, input.archiveId)
          .reprocessConsumer({
            consumerId: transformConsumerId(meta.datasetId, input.transformId),
            requestId: input.requestId,
            expectedStatus: input.expectedStatus,
            expectedReason: input.expectedReason,
          });
        counts.transforms[input.transformId][prev]--;
        counts.transforms[input.transformId].ready++;
        recState[input.transformId] = "ready";
        ctx.set("recState:" + input.archiveId, recState);
        ctx.set("counts", counts);
        const recordIndex = await ctx.get<number>("recIdx:" + input.archiveId);
        return {
          archive: updated.status,
          previousStatus: updated.previousStatus,
          ...(updated.previousReason !== undefined
            ? { previousReason: updated.previousReason }
            : {}),
          ...(recordIndex !== null ? { recordIndex } : {}),
          remainingBlocked: counts.transforms[input.transformId].blocked,
        };
      },
    ),
    status: r.handlers.object.shared(
      async (
        ctx: r.ObjectSharedContext,
      ): Promise<DatasetTrackerStatus | null> => {
        const meta = await ctx.get<DatasetMeta>("meta");
        const rawCounts = await ctx.get<DatasetCounts>("counts");
        if (!meta || !rawCounts) return null;
        const counts = normalizeDatasetCounts(rawCounts);
        if (!meta.assemble)
          return { meta, counts, assemblyReady: false, missingSources: [] };
        const assembly =
          (await ctx.get<AssemblyState>("assembly")) ?? undefined;
        const sources = await readSourceStates(ctx, meta.sources);
        const missingSources = meta.sources.filter(
          (id) => !sources[id].sourceComplete,
        );
        return {
          meta,
          counts,
          assembly,
          sources,
          assemblyReady: missingSources.length === 0,
          missingSources,
        };
      },
    ),
    listSourceInputs: r.handlers.object.shared(
      async (
        ctx: r.ObjectSharedContext,
        input: { sourceId: string; offset?: number; limit?: number },
      ): Promise<SourceInputPage> => {
        const meta = await ctx.get<DatasetMeta>("meta");
        if (!meta?.assemble)
          fail("listSourceInputs requires an explicitly assembled dataset");
        assertSourceInMeta(meta, input.sourceId);
        const [src, assembly] = await Promise.all([
          ctx.get<SourcePrerequisiteState>("src:" + input.sourceId),
          ctx.get<AssemblyState>("assembly"),
        ]);
        const bound =
          assembly?.status === "running" || assembly?.status === "completed"
            ? (assembly.snapshotCounts?.[input.sourceId] ?? src!.recordCount)
            : src!.recordCount;
        const page = await readIndexed(
          ctx,
          `srcRef:${input.sourceId}:`,
          bound,
          input.offset,
          input.limit,
        );
        return { ...page, sourceComplete: src!.sourceComplete };
      },
    ),
    // ponytail: filters by status after bounded offset/limit paging; if large
    // counties need O(1) seek for ready/failed transform items, slice 3.5 can
    // maintain per-transform work queues.
    listTransformWork: r.handlers.object.shared(
      async (
        ctx: r.ObjectSharedContext,
        input: {
          transformId: string;
          statuses?: TransformStatus[];
          offset?: number;
          limit?: number;
        },
      ): Promise<TransformWorkPage> => {
        const counts = await ctx.get<DatasetCounts>("counts");
        if (!counts) return { items: [], nextOffset: null, total: 0 };
        if (!Object.hasOwn(counts.transforms, input.transformId))
          fail("Unknown transform: " + input.transformId);
        const { start } = clampPage(input.offset, input.limit);
        const page = await readIndexed(
          ctx,
          "rec:",
          counts.readyRecords,
          input.offset,
          input.limit,
        );
        const wanted = input.statuses?.length ? new Set(input.statuses) : null;
        const states = page.archiveIds.map((id) =>
          ctx.get<Record<string, TransformStatus>>("recState:" + id),
        );
        const items: TransformWorkItem[] = [];
        for (let i = 0; i < page.archiveIds.length; i++) {
          const status = (await states[i])?.[input.transformId];
          if (!status || (wanted && !wanted.has(status))) continue;
          items.push({
            archiveId: page.archiveIds[i],
            status,
            index: start + i,
          });
        }
        return {
          items,
          nextOffset: page.nextOffset,
          total: page.total,
          blocked: counts.transforms[input.transformId].blocked ?? 0,
        };
      },
    ),
  },
});
