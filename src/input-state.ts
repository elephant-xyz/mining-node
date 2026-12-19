import { createHash } from "node:crypto";
import * as r from "@restatedev/restate-sdk";
import { logicalIdPattern } from "./config.ts";
import { FULL_COMMIT_SHA, type CountyPlan } from "./county-plan.ts";

const FIPS_RE = /^\d{5}$/;
const STATE_RE = /^[A-Z]{2}$/;
const MAX_PAGE_LIMIT = 100;
const DEFAULT_PAGE_LIMIT = 50;

export type ArchiveRef = {
  kind: "local" | "storage";
  location: string;
};

export type CanonicalCounty = {
  state: string;
  county: string;
  scriptCounty: string;
  fips: string;
};

export type TransformStatus = "ready" | "running" | "failed" | "completed";
export type ConsumerStatus = "pending" | TransformStatus;

export type TransformConsumerSpec = {
  kind: "transform";
  datasetId: string;
  transformId: string;
  publicationGroup: string;
};

export type AssembleConsumerSpec = {
  kind: "assemble";
  datasetId: string;
  assembler: string;
};

export type ArchiveConsumerSpec = TransformConsumerSpec | AssembleConsumerSpec;

export type TransformConsumer = TransformConsumerSpec & {
  consumerId: string;
  workId: string;
  status: TransformStatus;
  attempts: number;
  lastError?: string;
  updatedAt: number;
  completedAt?: number;
};

export type AssembleConsumer = AssembleConsumerSpec & {
  consumerId: string;
  status: ConsumerStatus;
  attempts: number;
  lastError?: string;
  updatedAt: number;
  completedAt?: number;
};

export type ArchiveConsumer = TransformConsumer | AssembleConsumer;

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
};

export type InputArchiveStatus = InputArchiveRecord & {
  cleanupEligible: boolean;
  retainedBy: string[];
};

export type CleanupEligibility = {
  archiveId: string;
  eligible: boolean;
  retainedBy: string[];
  archive: ArchiveRef;
};

export type RegisterArchiveInput = {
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
  consumers: ArchiveConsumerSpec[];
};

export type SetConsumerStatusInput = {
  consumerId: string;
  status: TransformStatus;
  error?: string;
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

export type TransformCounts = {
  ready: number;
  running: number;
  failed: number;
  completed: number;
};

export type DatasetCounts = {
  readyRecords: number;
  transforms: Record<string, TransformCounts>;
};

export type SourcePrerequisiteState = {
  sourceId: string;
  recordCount: number;
  completedRunCount: number;
  sourceComplete: boolean;
  latestRunId?: string;
  completedAt?: number;
};

export type AssemblyStatus =
  | "waiting"
  | "ready"
  | "running"
  | "failed"
  | "completed";

export type AssemblyState = {
  assembler: string;
  status: AssemblyStatus;
  attempts: number;
  lastError?: string;
  assembledCount: number;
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
  index: number;
  archiveId: string;
  status: TransformStatus;
};

export type TransformWorkPage = {
  items: TransformWorkItem[];
  nextOffset: number | null;
  total: number;
};

function fail(message: string): never {
  throw new r.TerminalError(message);
}

function assertFullCommit(commit: string) {
  if (typeof commit !== "string" || !FULL_COMMIT_SHA.test(commit))
    fail("Invalid pinned config commit: " + String(commit));
}

function assertFips(fips: string) {
  if (typeof fips !== "string" || !FIPS_RE.test(fips))
    fail("Invalid canonical FIPS: " + String(fips));
}

function assertLogicalId(id: string, label: string) {
  if (typeof id !== "string" || !logicalIdPattern.test(id))
    fail(`Invalid ${label}: ${String(id)}`);
}

function assertNonEmptyString(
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

function assertCounty(county: CanonicalCounty) {
  if (!county || typeof county !== "object") fail("Missing canonical county");
  if (typeof county.state !== "string" || !STATE_RE.test(county.state))
    fail("Invalid county state: " + String(county.state));
  assertNonEmptyString(county.county, "county.county");
  assertNonEmptyString(county.scriptCounty, "county.scriptCounty");
  assertFips(county.fips);
}

function assertArchiveRef(archive: ArchiveRef) {
  if (
    !archive ||
    (archive.kind !== "local" && archive.kind !== "storage") ||
    typeof archive.location !== "string" ||
    !archive.location.trim()
  )
    fail("Invalid archive reference");
}

function sha256Hex(parts: readonly string[]) {
  return createHash("sha256").update(JSON.stringify(parts)).digest("hex");
}

function clampPage(offset?: number, limit?: number) {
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

export function transformConsumerId(datasetId: string, transformId: string) {
  return `transform:${datasetId}:${transformId}`;
}

export function assembleConsumerId(datasetId: string) {
  return `assemble:${datasetId}`;
}

export function transformWorkId(
  archiveId: string,
  datasetId: string,
  transformId: string,
) {
  return `${archiveId}~${datasetId}~${transformId}`;
}

export function countyFromPlan(plan: CountyPlan): CanonicalCounty {
  return {
    state: plan.state,
    county: plan.county,
    scriptCounty: plan.scriptCounty,
    fips: plan.fips,
  };
}

function publicationGroupByTransform(plan: CountyPlan) {
  const byTransform = new Map<string, string>();
  for (const [group, transforms] of Object.entries(plan.publications))
    for (const transformId of transforms) byTransform.set(transformId, group);
  return byTransform;
}

export function datasetMetaFromPlan(
  plan: CountyPlan,
  datasetId: string,
): DatasetMeta {
  const dataset = Object.hasOwn(plan.datasets, datasetId)
    ? plan.datasets[datasetId]
    : undefined;
  if (!dataset) fail("Unknown dataset in plan: " + datasetId);
  const groups = publicationGroupByTransform(plan);
  const transforms: PlannedTransformTarget[] = [];
  for (const [transformId, transform] of Object.entries(plan.transforms)) {
    if (transform.dataset !== datasetId) continue;
    const publicationGroup = groups.get(transformId);
    if (!publicationGroup)
      fail("Transform missing publication group in plan: " + transformId);
    transforms.push({ transformId, publicationGroup });
  }
  return {
    county: countyFromPlan(plan),
    datasetId,
    configCommit: plan.configCommit,
    sources: [...dataset.sources],
    ...(dataset.assemble ? { assemble: dataset.assemble } : {}),
    transforms,
  };
}

export function datasetsForSource(plan: CountyPlan, sourceId: string) {
  const result: DatasetMeta[] = [];
  for (const [datasetId, dataset] of Object.entries(plan.datasets))
    if (dataset.sources.includes(sourceId))
      result.push(datasetMetaFromPlan(plan, datasetId));
  return result;
}

export function sourceConsumersFromPlan(
  plan: CountyPlan,
  sourceId: string,
): ArchiveConsumerSpec[] {
  const consumers: ArchiveConsumerSpec[] = [];
  for (const meta of datasetsForSource(plan, sourceId)) {
    if (meta.assemble) {
      consumers.push({
        kind: "assemble",
        datasetId: meta.datasetId,
        assembler: meta.assemble,
      });
    } else {
      for (const t of meta.transforms)
        consumers.push({
          kind: "transform",
          datasetId: meta.datasetId,
          transformId: t.transformId,
          publicationGroup: t.publicationGroup,
        });
    }
  }
  return consumers;
}

function withCleanup(record: InputArchiveRecord): InputArchiveStatus {
  const all = Object.values(record.consumers);
  const retainedBy = all
    .filter((c) => c.status !== "completed")
    .map((c) => c.consumerId);
  return {
    ...record,
    cleanupEligible: all.length > 0 && retainedBy.length === 0,
    retainedBy,
  };
}

function buildConsumer(
  archiveId: string,
  spec: ArchiveConsumerSpec,
  now: number,
): ArchiveConsumer {
  if (spec.kind === "transform") {
    assertLogicalId(spec.datasetId, "datasetId");
    assertLogicalId(spec.transformId, "transformId");
    assertNonEmptyString(spec.publicationGroup, "publicationGroup");
    const consumerId = transformConsumerId(spec.datasetId, spec.transformId);
    return {
      ...spec,
      consumerId,
      workId: transformWorkId(archiveId, spec.datasetId, spec.transformId),
      status: "ready",
      attempts: 0,
      updatedAt: now,
    };
  }
  assertLogicalId(spec.datasetId, "datasetId");
  assertLogicalId(spec.assembler, "assembler");
  return {
    ...spec,
    consumerId: assembleConsumerId(spec.datasetId),
    status: "pending",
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

function sameIdentity(a: InputArchiveRecord, b: RegisterArchiveInput) {
  return (
    a.kind === b.kind &&
    a.configCommit === b.configCommit &&
    a.county.state === b.county.state &&
    a.county.fips === b.county.fips &&
    a.sourceId === b.sourceId &&
    a.datasetId === b.datasetId &&
    a.runId === b.runId &&
    a.recordIndex === b.recordIndex &&
    a.recordKey === b.recordKey &&
    a.row === b.row &&
    a.archive.kind === b.archive.kind &&
    a.archive.location === b.archive.location
  );
}

export const inputArchive = r.object({
  name: "InputArchive",
  handlers: {
    register: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: RegisterArchiveInput,
      ): Promise<{ created: boolean; status: InputArchiveStatus }> => {
        assertFullCommit(input.configCommit);
        assertCounty(input.county);
        assertNonEmptyString(input.runId, "runId");
        assertNonEmptyString(input.recordKey, "recordKey");
        assertArchiveRef(input.archive);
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
        const expectedKey =
          input.kind === "source"
            ? sourceArchiveKey({
                fips: input.county.fips,
                configCommit: input.configCommit,
                sourceId: input.sourceId!,
                runId: input.runId,
                recordIndex: input.recordIndex!,
              })
            : assembledArchiveKey({
                fips: input.county.fips,
                configCommit: input.configCommit,
                datasetId: input.datasetId!,
                runId: input.runId,
                recordKey: input.recordKey,
              });
        if (ctx.key !== expectedKey)
          fail(
            `InputArchive key mismatch: expected ${expectedKey}, got ${ctx.key}`,
          );
        const now = await ctx.date.now();
        const existing = await ctx.get<InputArchiveRecord>("record");
        if (existing) {
          if (!sameIdentity(existing, input))
            fail("Conflicting re-registration for archive " + ctx.key);
          let changed = false;
          for (const spec of input.consumers) {
            const consumer = buildConsumer(ctx.key, spec, now);
            if (!Object.hasOwn(existing.consumers, consumer.consumerId)) {
              existing.consumers[consumer.consumerId] = consumer;
              changed = true;
            }
          }
          if (changed) ctx.set("record", existing);
          return { created: false, status: withCleanup(existing) };
        }
        const consumers: Record<string, ArchiveConsumer> = {};
        for (const spec of input.consumers) {
          const consumer = buildConsumer(ctx.key, spec, now);
          consumers[consumer.consumerId] = consumer;
        }
        const record: InputArchiveRecord = {
          archiveId: ctx.key,
          kind: input.kind,
          configCommit: input.configCommit,
          county: input.county,
          ...(input.sourceId ? { sourceId: input.sourceId } : {}),
          ...(input.datasetId ? { datasetId: input.datasetId } : {}),
          runId: input.runId,
          ...(input.recordIndex !== undefined
            ? { recordIndex: input.recordIndex }
            : {}),
          recordKey: input.recordKey,
          ...(input.row !== undefined ? { row: input.row } : {}),
          archive: input.archive,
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
        if (consumer.status === "completed") {
          if (input.status === "completed") return withCleanup(record);
          fail(
            `Completed consumer ${input.consumerId} cannot transition to ${input.status}`,
          );
        }
        const now = await ctx.date.now();
        if (input.status === "running") {
          if (consumer.status !== "running") consumer.attempts++;
          consumer.status = "running";
          delete consumer.lastError;
        } else if (input.status === "failed") {
          consumer.status = "failed";
          consumer.lastError = input.error ?? "failed";
        } else if (input.status === "ready") {
          if (consumer.status === "running")
            fail(
              `Running consumer ${input.consumerId} cannot transition directly to ready`,
            );
          consumer.status = "ready";
        } else if (input.status === "completed") {
          consumer.status = "completed";
          consumer.completedAt = now;
          delete consumer.lastError;
        }
        consumer.updatedAt = now;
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
    cleanupEligibility: r.handlers.object.shared(
      async (
        ctx: r.ObjectSharedContext,
      ): Promise<CleanupEligibility | null> => {
        const record = await ctx.get<InputArchiveRecord>("record");
        if (!record) return null;
        const status = withCleanup(record);
        return {
          archiveId: status.archiveId,
          eligible: status.cleanupEligible,
          retainedBy: status.retainedBy,
          archive: status.archive,
        };
      },
    ),
  },
});

const emptyTransformCounts = (): TransformCounts => ({
  ready: 0,
  running: 0,
  failed: 0,
  completed: 0,
});

function validateMeta(key: string, meta: DatasetMeta) {
  assertCounty(meta.county);
  assertLogicalId(meta.datasetId, "datasetId");
  assertFullCommit(meta.configCommit);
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

async function ensureDatasetMeta(
  ctx: r.ObjectContext,
  incoming: DatasetMeta,
): Promise<{ meta: DatasetMeta; counts: DatasetCounts }> {
  validateMeta(ctx.key, incoming);
  const existing = await ctx.get<DatasetMeta>("meta");
  const counts = (await ctx.get<DatasetCounts>("counts")) ?? {
    readyRecords: 0,
    transforms: Object.fromEntries(
      incoming.transforms.map((t) => [t.transformId, emptyTransformCounts()]),
    ),
  };
  if (!existing) {
    ctx.set("meta", incoming);
    ctx.set("counts", counts);
    if (incoming.assemble) {
      const now = await ctx.date.now();
      const assembly: AssemblyState = {
        assembler: incoming.assemble,
        status: "waiting",
        attempts: 0,
        assembledCount: 0,
        updatedAt: now,
      };
      ctx.set("assembly", assembly);
      for (const sourceId of incoming.sources) {
        const src: SourcePrerequisiteState = {
          sourceId,
          recordCount: 0,
          completedRunCount: 0,
          sourceComplete: false,
        };
        ctx.set("src:" + sourceId, src);
      }
    }
    return { meta: incoming, counts };
  }
  if (
    existing.county.fips !== incoming.county.fips ||
    existing.county.state !== incoming.county.state ||
    existing.datasetId !== incoming.datasetId ||
    existing.configCommit !== incoming.configCommit ||
    existing.assemble !== incoming.assemble ||
    JSON.stringify(existing.sources) !== JSON.stringify(incoming.sources)
  )
    fail("Conflicting dataset metadata for " + ctx.key);
  let changed = false;
  for (const t of incoming.transforms) {
    if (!existing.transforms.some((x) => x.transformId === t.transformId)) {
      existing.transforms.push(t);
      counts.transforms[t.transformId] ??= emptyTransformCounts();
      changed = true;
    }
  }
  if (changed) {
    ctx.set("meta", existing);
    ctx.set("counts", counts);
  }
  return { meta: existing, counts };
}

async function readSourceStates(
  ctx: r.ObjectSharedContext,
  sources: readonly string[],
): Promise<Record<string, SourcePrerequisiteState>> {
  const reads = sources.map((sourceId) =>
    ctx.get<SourcePrerequisiteState>("src:" + sourceId),
  );
  const out: Record<string, SourcePrerequisiteState> = {};
  for (let i = 0; i < sources.length; i++) {
    const sourceId = sources[i];
    out[sourceId] = (await reads[i]) ?? {
      sourceId,
      recordCount: 0,
      completedRunCount: 0,
      sourceComplete: false,
    };
  }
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
  meta: DatasetMeta,
  counts: DatasetCounts,
  archiveId: string,
) {
  const state: Record<string, TransformStatus> = {};
  for (const t of meta.transforms) {
    state[t.transformId] = "ready";
    counts.transforms[t.transformId].ready++;
  }
  ctx.set("rec:" + counts.readyRecords, archiveId);
  counts.readyRecords++;
  ctx.set("recState:" + archiveId, state);
  ctx.set("counts", counts);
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
  return {
    archiveIds,
    nextOffset: end < total ? end : null,
    total,
  };
}

async function transitionTransform(
  ctx: r.ObjectContext,
  input: {
    archiveId: string;
    transformId: string;
    status: TransformStatus;
    error?: string;
  },
): Promise<InputArchiveStatus> {
  const meta = await ctx.get<DatasetMeta>("meta");
  const counts = await ctx.get<DatasetCounts>("counts");
  if (!meta || !counts) fail("Unknown DatasetTracker: " + ctx.key);
  if (!Object.hasOwn(counts.transforms, input.transformId))
    fail(`Unknown transform ${input.transformId} on dataset ${meta.datasetId}`);
  const recState = await ctx.get<Record<string, TransformStatus>>(
    "recState:" + input.archiveId,
  );
  if (!recState || !Object.hasOwn(recState, input.transformId))
    fail(
      `Record ${input.archiveId} is not tracked for transform ${input.transformId}`,
    );
  const prev = recState[input.transformId];
  const updated = await ctx
    .objectClient(inputArchive, input.archiveId)
    .setConsumerStatus({
      consumerId: transformConsumerId(meta.datasetId, input.transformId),
      status: input.status,
      ...(input.error !== undefined ? { error: input.error } : {}),
    });
  if (prev !== input.status) {
    counts.transforms[input.transformId][prev]--;
    counts.transforms[input.transformId][input.status]++;
    recState[input.transformId] = input.status;
    ctx.set("recState:" + input.archiveId, recState);
    ctx.set("counts", counts);
  }
  return updated;
}

export const datasetTracker = r.object({
  name: "DatasetTracker",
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
        const { meta, counts } = await ensureDatasetMeta(ctx, input.meta);
        const existing = await ctx.get<Record<string, TransformStatus>>(
          "recState:" + input.archiveId,
        );
        if (existing)
          return { created: false, readyRecords: counts.readyRecords };
        indexReadyRecord(ctx, meta, counts, input.archiveId);
        return { created: true, readyRecords: counts.readyRecords };
      },
    ),
    recordSourceInput: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: { meta: DatasetMeta; sourceId: string; archiveId: string },
      ): Promise<{ created: boolean; recordCount: number }> => {
        if (!input.meta.assemble)
          fail("recordSourceInput requires an explicitly assembled dataset");
        assertNonEmptyString(input.archiveId, "archiveId");
        const { meta } = await ensureDatasetMeta(ctx, input.meta);
        assertSourceInMeta(meta, input.sourceId);
        const dedupeKey = `hasSrcRef:${input.sourceId}:${input.archiveId}`;
        const srcKey = "src:" + input.sourceId;
        const src = (await ctx.get<SourcePrerequisiteState>(srcKey))!;
        if (await ctx.get<boolean>(dedupeKey))
          return { created: false, recordCount: src.recordCount };
        ctx.set(dedupeKey, true);
        ctx.set(`srcRef:${input.sourceId}:${src.recordCount}`, input.archiveId);
        src.recordCount++;
        ctx.set(srcKey, src);
        return { created: true, recordCount: src.recordCount };
      },
    ),
    markSourceComplete: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: {
          meta: DatasetMeta;
          sourceId: string;
          runId: string;
          sourceComplete: boolean;
        },
      ): Promise<{ assemblyReady: boolean; missingSources: string[] }> => {
        if (!input.meta.assemble)
          fail("markSourceComplete requires an explicitly assembled dataset");
        assertNonEmptyString(input.runId, "runId");
        const { meta } = await ensureDatasetMeta(ctx, input.meta);
        assertSourceInMeta(meta, input.sourceId);
        const now = await ctx.date.now();
        const srcKey = "src:" + input.sourceId;
        const src = (await ctx.get<SourcePrerequisiteState>(srcKey))!;
        const runDedupeKey = `srcRun:${input.sourceId}:${sha256Hex([input.runId])}`;
        if (!(await ctx.get<boolean>(runDedupeKey))) {
          ctx.set(runDedupeKey, true);
          src.completedRunCount++;
          src.latestRunId = input.runId;
        }
        if (input.sourceComplete) {
          src.sourceComplete = true;
          src.completedAt ??= now;
        }
        ctx.set(srcKey, src);
        const sources = await readSourceStates(ctx, meta.sources);
        sources[input.sourceId] = src;
        const missingSources = meta.sources.filter(
          (id) => !sources[id].sourceComplete,
        );
        const assemblyReady = missingSources.length === 0;
        const assembly = (await ctx.get<AssemblyState>("assembly"))!;
        if (assemblyReady && assembly.status === "waiting") {
          assembly.status = "ready";
          assembly.updatedAt = now;
          ctx.set("assembly", assembly);
        }
        return { assemblyReady, missingSources };
      },
    ),
    startAssembly: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (ctx: r.ObjectContext): Promise<AssemblyState> => {
        const { assembly } = await requireAssembled(ctx);
        if (assembly.status === "waiting")
          fail("Assembly prerequisites are not complete yet");
        if (assembly.status === "completed")
          fail("Completed assembly cannot be restarted");
        const now = await ctx.date.now();
        if (assembly.status !== "running") assembly.attempts++;
        assembly.status = "running";
        delete assembly.lastError;
        assembly.updatedAt = now;
        ctx.set("assembly", assembly);
        return assembly;
      },
    ),
    failAssembly: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: { error: string },
      ): Promise<AssemblyState> => {
        const { assembly } = await requireAssembled(ctx);
        if (assembly.status === "completed")
          fail("Completed assembly cannot transition to failed");
        assembly.status = "failed";
        assembly.lastError = input?.error || "failed";
        assembly.updatedAt = await ctx.date.now();
        ctx.set("assembly", assembly);
        return assembly;
      },
    ),
    registerAssembledRecord: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: { runId: string; recordKey: string; archive: ArchiveRef },
      ): Promise<{
        archiveId: string;
        created: boolean;
        recordKey: string;
      }> => {
        const { meta, counts, assembly } = await requireAssembled(ctx);
        if (assembly.status === "waiting" || assembly.status === "failed")
          fail(
            `Cannot register assembled record while assembly is ${assembly.status}`,
          );
        assertNonEmptyString(input.runId, "runId");
        assertNonEmptyString(input.recordKey, "recordKey");
        assertArchiveRef(input.archive);
        const archiveId = assembledArchiveKey({
          fips: meta.county.fips,
          configCommit: meta.configCommit,
          datasetId: meta.datasetId,
          runId: input.runId,
          recordKey: input.recordKey,
        });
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
            transformId: t.transformId,
            publicationGroup: t.publicationGroup,
          })),
        });
        const existing = await ctx.get<Record<string, TransformStatus>>(
          "recState:" + archiveId,
        );
        if (existing)
          return { archiveId, created: false, recordKey: input.recordKey };
        indexReadyRecord(ctx, meta, counts, archiveId);
        assembly.assembledCount++;
        assembly.updatedAt = await ctx.date.now();
        ctx.set("assembly", assembly);
        return { archiveId, created: true, recordKey: input.recordKey };
      },
    ),
    completeAssembly: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (ctx: r.ObjectContext): Promise<AssemblyState> => {
        const { assembly } = await requireAssembled(ctx);
        if (assembly.status === "waiting" || assembly.status === "failed")
          fail(`Cannot complete assembly while status is ${assembly.status}`);
        const now = await ctx.date.now();
        assembly.status = "completed";
        assembly.completedAt ??= now;
        delete assembly.lastError;
        assembly.updatedAt = now;
        ctx.set("assembly", assembly);
        return assembly;
      },
    ),
    acknowledgeSourceInputs: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: { sourceId: string; offset?: number; limit?: number },
      ): Promise<{
        acknowledged: number;
        nextOffset: number | null;
        done: boolean;
      }> => {
        const { meta, assembly } = await requireAssembled(ctx);
        if (assembly.status !== "completed")
          fail("Cannot acknowledge source inputs before assembly is completed");
        assertSourceInMeta(meta, input.sourceId);
        const src = (await ctx.get<SourcePrerequisiteState>(
          "src:" + input.sourceId,
        ))!;
        const page = await readIndexed(
          ctx,
          `srcRef:${input.sourceId}:`,
          src.recordCount,
          input.offset,
          input.limit,
        );
        const consumerId = assembleConsumerId(meta.datasetId);
        for (const archiveId of page.archiveIds) {
          await ctx
            .objectClient(inputArchive, archiveId)
            .setConsumerStatus({ consumerId, status: "completed" });
        }
        return {
          acknowledged: page.archiveIds.length,
          nextOffset: page.nextOffset,
          done: page.nextOffset === null,
        };
      },
    ),
    startTransform: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: { archiveId: string; transformId: string },
      ) => transitionTransform(ctx, { ...input, status: "running" }),
    ),
    failTransform: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: { archiveId: string; transformId: string; error: string },
      ) => transitionTransform(ctx, { ...input, status: "failed" }),
    ),
    completeTransform: r.handlers.object.exclusive(
      { ingressPrivate: true },
      async (
        ctx: r.ObjectContext,
        input: { archiveId: string; transformId: string },
      ) => transitionTransform(ctx, { ...input, status: "completed" }),
    ),
    retryTransform: r.handlers.object.exclusive(
      async (
        ctx: r.ObjectContext,
        input: { archiveId: string; transformId: string },
      ) => {
        const recState = await ctx.get<Record<string, TransformStatus>>(
          "recState:" + input.archiveId,
        );
        if (!recState || recState[input.transformId] !== "failed")
          fail(
            `Transform ${input.transformId} on ${input.archiveId} is not in failed state`,
          );
        return transitionTransform(ctx, { ...input, status: "ready" });
      },
    ),
    status: r.handlers.object.shared(
      async (
        ctx: r.ObjectSharedContext,
      ): Promise<DatasetTrackerStatus | null> => {
        const meta = await ctx.get<DatasetMeta>("meta");
        const counts = await ctx.get<DatasetCounts>("counts");
        if (!meta || !counts) return null;
        if (!meta.assemble)
          return {
            meta,
            counts,
            assemblyReady: false,
            missingSources: [],
          };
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
        const src = (await ctx.get<SourcePrerequisiteState>(
          "src:" + input.sourceId,
        )) ?? {
          sourceId: input.sourceId,
          recordCount: 0,
          completedRunCount: 0,
          sourceComplete: false,
        };
        const page = await readIndexed(
          ctx,
          `srcRef:${input.sourceId}:`,
          src.recordCount,
          input.offset,
          input.limit,
        );
        return { ...page, sourceComplete: src.sourceComplete };
      },
    ),
    listRecords: r.handlers.object.shared(
      async (
        ctx: r.ObjectSharedContext,
        input?: { offset?: number; limit?: number },
      ): Promise<RecordPage> => {
        const counts = await ctx.get<DatasetCounts>("counts");
        if (!counts) return { archiveIds: [], nextOffset: null, total: 0 };
        return readIndexed(
          ctx,
          "rec:",
          counts.readyRecords,
          input?.offset,
          input?.limit,
        );
      },
    ),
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
        const page = await readIndexed(
          ctx,
          "rec:",
          counts.readyRecords,
          input.offset,
          input.limit,
        );
        const { start } = clampPage(input.offset, input.limit);
        const wanted = input.statuses?.length ? new Set(input.statuses) : null;
        const states = page.archiveIds.map((id) =>
          ctx.get<Record<string, TransformStatus>>("recState:" + id),
        );
        const items: TransformWorkItem[] = [];
        for (let i = 0; i < page.archiveIds.length; i++) {
          const state = await states[i];
          const status = state?.[input.transformId];
          if (!status) continue;
          if (wanted && !wanted.has(status)) continue;
          items.push({
            index: start + i,
            archiveId: page.archiveIds[i],
            status,
          });
        }
        return {
          items,
          nextOffset: page.nextOffset,
          total: page.total,
        };
      },
    ),
  },
});
