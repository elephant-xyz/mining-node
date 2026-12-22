import { randomUUID } from "node:crypto";
import { lstat, rm } from "node:fs/promises";
import { join } from "node:path";
import * as r from "@restatedev/restate-sdk";
import { z } from "zod";
import type { ArtifactStore } from "./artifact-store.ts";
import { verificationSubsetDigest } from "./config.ts";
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
  isEligibleStorageArchive,
  isNonRetryingTransformStatus,
  REPROCESS_REQUEST_ID_RE,
  RETRY_EXHAUSTED_REASON,
  SHA256_HEX_RE,
  TRANSFORM_REASON_RE,
  transformConsumerId,
  VALIDATION_FAILED_REASON,
  type InputArchiveStatus,
  type ReprocessableTransformStatus,
  type StorageArchiveRef,
} from "./input-state.ts";
import type { InputCleanupRequest } from "./input-cleanup.ts";
import { groupKey, lock, short } from "./mortgage-publish.ts";
import {
  publicationHandoff,
  publicationHandoffKey,
  publicationSlotKey,
} from "./publication-handoff.ts";
import type { ResolveCli } from "./publish-run.ts";
import {
  inactive,
  resolveLiveConfig,
  type LiveConfigDeps,
} from "./shared-publisher.ts";
import type { SharedCounty } from "./source-worker.ts";

// Heartbeat and SourceWorker still import these from here.
export type {
  AssemblyJobState,
  AssemblyRunInput,
} from "./dataset-assembler.ts";

export const PAGE_SIZE = 25;
const MAX_SCAN_PAGES = 4;
const MAX_TRACKED_RETRIES = 50;
const MAX_UNKNOWN_TRANSFORM_ATTEMPTS = 3;
const MAX_BACKOFF_MS = 86400000;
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

export class AssignmentAborted extends Error {}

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

export function eq(label: string, got: unknown, want: unknown) {
  if (got !== want)
    throw Error(
      `${label} mismatch: expected ${String(want)}, got ${String(got)}`,
    );
}

export function asRecord(
  value: unknown,
  label: string,
): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value))
    throw Error(`Malformed ${label}: expected JSON object`);
  return value as Record<string, unknown>;
}

export function checkNoReportError(
  report: Record<string, unknown>,
  label: string,
) {
  if (
    report.ok === false ||
    report.passed === false ||
    report.error != null ||
    report.error_kind != null
  )
    throw Error(`${label} reported failure: ${short(report)}`);
}

export function assertCanonicalReportCounty(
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

export async function guardedRun<T>(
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

export const isOwner = (ctx: r.ObjectContext, verify: () => Promise<void>) =>
  ctx.run("verify-owner", () =>
    verify().then(
      () => true,
      () => false,
    ),
  );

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
    artifacts: ArtifactStore;
    verify: (c: SharedCounty) => Promise<void>;
    resolve: ResolveCli;
    dispatchCleanup: (ctx: r.ObjectContext, msg: InputCleanupRequest) => void;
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
      inactivityTimeout: { minutes: 30 },
      abortTimeout: { hours: 2 },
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
              statuses: ["ready", "running"],
              offset: state.scanOffset,
              limit: PAGE_SIZE,
            });
            if ((page.blocked ?? 0) > 0) return;
            const actionable = page.items.filter(
              (item) => !trackedRetryIds.has(item.archiveId),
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
            if (state.retries.length === 0 && !state.retryOverflow)
              delete state.lastError;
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
              let releaseWorkLock: (() => Promise<void>) | undefined;
              try {
                releaseWorkLock = await lock(workDir);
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
                await releaseWorkLock?.().catch(() => {});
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

          const record = await ctx
            .objectClient(inputArchive, request.archiveId)
            .status();
          if (!record) fail("Unknown InputArchive: " + request.archiveId, 404);
          if (
            record.configCommit !== configCommit ||
            record.county.fips !== fips ||
            (record.kind === "assembled" && record.datasetId !== datasetId)
          )
            fail(
              `InputArchive ${request.archiveId} does not belong to ${ctx.key}`,
              409,
            );
          if (
            record.cleanup.phase === "deleting" ||
            record.cleanup.phase === "deleted"
          )
            fail(
              `Cannot reprocess archive ${request.archiveId}: input archive cleanup is ${record.cleanup.phase}`,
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
            fail(
              `InputArchive ${request.archiveId} missing transform consumer ${consumerId} (${publicationGroup})`,
              404,
            );

          const slotId = publicationSlotKey({
            fips,
            publicationGroup,
            datasetId,
            transformId,
            recordKey: record.recordKey,
          });
          const slotLookup = await ctx
            .objectClient(
              publicationHandoff,
              publicationHandoffKey(fips, publicationGroup),
            )
            .lookupSlot({ configCommit, slotId });
          if (slotLookup === "present")
            fail(
              `Validated output already exists for slot ${slotId} on pin ${configCommit}`,
              409,
            );
          if (slotLookup === "unknown")
            fail(
              `Cannot verify absence of validated output for slot ${slotId} on pre-index pin ${configCommit}`,
              409,
            );

          if (!(await isOwner(ctx, () => deps.verify(liveCounty))))
            fail("Assignment changed", 403);

          const trackerKey = datasetTrackerKey(fips, datasetId, configCommit);
          const remainingBlocked = await ctx
            .objectClient(datasetTracker, trackerKey)
            .reprocessTransform({
              archiveId: request.archiveId,
              transformId,
              expectedStatus: request.expectedStatus,
              expectedReason: request.expectedReason,
            });

          const state: TransformWorkerState =
            (await ctx.get<TransformWorkerState>("state")) ?? {
              scanOffset: 0,
              retries: [],
            };
          // ponytail: rewinds scanOffset to 0 so rare operator recoveries find any
          // record at <= 100 items/wake without storing a per-record reverse index.
          state.scanOffset = 0;

          const branchResumed =
            request.expectedStatus === "blocked" && remainingBlocked === 0;
          if (branchResumed) {
            delete state.blocked;
            if (state.lastError?.startsWith("blocked: "))
              delete state.lastError;
          }

          const now = await ctx.date.now();
          const woken = !state.blocked && remainingBlocked === 0;
          const result: TransformReprocessResult = {
            duplicate: false,
            requestId: request.requestId,
            archiveId: request.archiveId,
            datasetId,
            transformId,
            publicationGroup,
            configCommit,
            previousStatus: request.expectedStatus,
            previousReason: consumer.reason,
            branchResumed,
            woken,
            reprocessedAt: now,
          };
          state.updatedAt = now;
          ctx.set("state", state);
          ctx.set(reqKey, {
            fingerprint: reqFingerprint,
            result,
          } satisfies RecordedReprocess);
          if (woken) {
            ctx.objectSendClient(self, ctx.key).wake({
              c: liveCounty,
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
