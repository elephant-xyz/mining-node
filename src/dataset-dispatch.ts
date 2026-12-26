import * as r from "@restatedev/restate-sdk";
import { and, eq as equals, sql } from "drizzle-orm";
import { z } from "zod";
import { CliTransportError, shortReport } from "./cli-serve.ts";
import {
  FULL_COMMIT_SHA,
  scriptsOf,
  type CountyPlan,
  type PinnedCountyPlan,
} from "./county-plan.ts";
import { resolveStateCounty } from "./fips.ts";
import {
  assertFips,
  assertFullCommit,
  assertLogicalId,
  fail,
  INPUT_ARCHIVE_ID_RE,
  REPROCESS_REQUEST_ID_RE,
  SHA256_HEX_RE,
  TRANSFORM_REASON_RE,
  transformConsumerId,
  type ReprocessableTransformStatus,
} from "./input-state.ts";
import { groupKey } from "./mortgage-publish.ts";
import { publicationSlotKey } from "./publication-handoff.ts";
import { countyMigrated, type CountyDb } from "./county-db.ts";
import { publications, records, steps } from "./county-schema.ts";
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

export const MAX_UNKNOWN_TRANSFORM_ATTEMPTS = 3;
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

export class AssignmentAborted extends Error {}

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
    if (cur instanceof CliTransportError) return true;
    const e = cur as Record<string, unknown>;
    if (
      e.errorKind === "dependency_unavailable" ||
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
    throw Error(`${label} reported failure: ${shortReport(report)}`);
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

export async function runGuarded<T>(
  verify: () => Promise<void>,
  fn: (checkOwner: () => Promise<void>) => Promise<T>,
): Promise<GuardedOutcome<T>> {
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
}

export function guardedRun<T>(
  ctx: r.Context,
  name: string,
  verify: () => Promise<void>,
  fn: (checkOwner: () => Promise<void>) => Promise<T>,
): r.RestatePromise<GuardedOutcome<T>> {
  return ctx.run<GuardedOutcome<T>>(name, () => runGuarded(verify, fn));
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
  eq("transform provenance commit", script.commit, scriptsOf(plan));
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
  expected: { inputZip: string; outputZip: string; validate?: boolean },
): { scriptPath: string; scriptSha256: string } {
  const report = asRecord(raw, "transform report");
  checkNoReportError(report, "transform");
  if (Object.hasOwn(report, "outcome") || Object.hasOwn(report, "reason"))
    throw Error("Successful transform report must not carry outcome or reason");
  eq("transform report command", report.command, "transform");
  if (expected.validate || report.mode !== undefined)
    eq("transform report mode", report.mode, "handler");
  if (expected.validate || report.input_zip !== undefined)
    eq("transform report input_zip", report.input_zip, expected.inputZip);
  if (expected.validate || report.output_zip !== undefined)
    eq("transform report output_zip", report.output_zip, expected.outputZip);
  if (expected.validate) {
    validateValidationFields(
      asRecord(report.validation, "transform validation report"),
    );
  }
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

function validateValidationFields(report: Record<string, unknown>): void {
  checkNoReportError(report, "validate");
  if (report.valid !== true || report.error_count !== 0)
    throw Error(
      `Validation failed: valid=${String(report.valid)} error_count=${String(report.error_count)}`,
    );
  if (
    !Number.isInteger(report.data_groups) ||
    (report.data_groups as number) < 1
  )
    throw Error("Validation reported no valid data groups");
}

export function validateValidationReport(
  raw: unknown,
  expectedInput: string,
): void {
  const report = asRecord(raw, "validate report");
  validateValidationFields(report);
  eq("validate report command", report.command, "validate");
  if (report.input !== undefined)
    eq("validate report input", report.input, expectedInput);
}

function isValidationFailureFields(
  raw: unknown,
): raw is { error_count: number; data_groups: number } {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return false;
  const r = raw as Record<string, unknown>;
  return (
    !Object.hasOwn(r, "error") &&
    !Object.hasOwn(r, "error_kind") &&
    r.ok !== true &&
    r.passed !== true &&
    r.valid === false &&
    Number.isInteger(r.error_count) &&
    (r.error_count as number) >= 1 &&
    Number.isInteger(r.data_groups) &&
    (r.data_groups as number) >= 0
  );
}

export function isGenuineValidationFailure(
  raw: unknown,
  expectedInput: string,
): raw is { error_count: number; data_groups: number } {
  if (!isValidationFailureFields(raw)) return false;
  const r = raw as Record<string, unknown>;
  return (
    r.command === "validate" &&
    (r.input === undefined || r.input === expectedInput)
  );
}

export function parseTransformValidationFailure(
  raw: unknown,
  plan: CountyPlan,
  datasetId: string,
  transformId: string,
  publicationGroup: string,
  expectedInputZip: string,
): { error_count: number; data_groups: number } | null {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const r = raw as Record<string, unknown>;
  if (
    Object.hasOwn(r, "error") ||
    Object.hasOwn(r, "error_kind") ||
    Object.hasOwn(r, "outcome") ||
    Object.hasOwn(r, "reason") ||
    Object.hasOwn(r, "output_zip") ||
    Object.hasOwn(r, "files") ||
    r.ok === true ||
    r.passed === true ||
    r.command !== "transform" ||
    r.mode !== "handler" ||
    r.input_zip !== expectedInputZip ||
    !isValidationFailureFields(r.validation)
  )
    return null;
  validateTransformProvenance(
    r.script,
    plan,
    datasetId,
    transformId,
    publicationGroup,
  );
  return r.validation;
}

export const backoff = (retryMs: number, attempt: number) =>
  Math.min(MAX_BACKOFF_MS, retryMs * 2 ** (attempt - 1));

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
                  equals(publications.listedUnder, configCommit),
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
