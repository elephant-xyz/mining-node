import * as r from "@restatedev/restate-sdk";
import type { ArtifactStore } from "./artifact-store.ts";
import {
  inputArchive,
  isInputArtifactKey,
  type InputArchiveStatus,
  type StorageArchiveRef,
} from "./input-state.ts";
import type { SharedCounty } from "./source-worker.ts";

const DEFAULT_RETRY_MS = 60000;
const MAX_BACKOFF_MS = 86400000;

export type InputCleanupRequest = {
  countyName: string;
  owner: string;
  generation: number;
  configCommit: string;
  archiveId: string;
  expectedLocation: string;
  expectedSha256: string;
  expectedBytes: number;
  retryMs?: number;
  scheduledFor?: number;
};

export type InputCleanupOutcomeKind =
  | "deleted"
  | "already_missing"
  | "already_deleted"
  | "retained"
  | "missing"
  | "not_storage"
  | "reference_mismatch"
  | "owner_changed"
  | "backoff"
  | "retry_scheduled";

export type InputCleanupOutcome = {
  outcome: InputCleanupOutcomeKind;
  attempt?: number;
  nextRetryAt?: number;
  error?: string;
};

export type InputCleanupStatus = {
  archiveId: string;
  outcome: InputCleanupOutcomeKind;
  attempt: number;
  location?: string;
  deletedBytes?: number;
  alreadyMissing?: boolean;
  lastError?: string;
  nextRetryAt?: number;
  updatedAt: number;
};

type InputCleanupState = InputCleanupStatus & {
  scheduledRetryAt?: number;
};

export type CleanupOwnerCheck = {
  countyName: string;
  owner: string;
  generation: number;
  expectedFips?: string;
};

export function cleanupRequestForArchive(
  c: Pick<SharedCounty, "county" | "owner" | "generation" | "retryMs">,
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

export function isEligibleStorageArchive(
  status: InputArchiveStatus,
): status is InputArchiveStatus & { archive: StorageArchiveRef } {
  return (
    status.cleanupEligible &&
    status.archive.kind === "storage" &&
    status.cleanup.phase !== "deleted"
  );
}

const backoffMs = (retryMs: number, attempt: number) =>
  Math.min(
    MAX_BACKOFF_MS,
    Math.max(1, retryMs) * 2 ** Math.max(0, attempt - 1),
  );

const errText = (e: unknown) =>
  (e instanceof Error ? e.message : String(e)).slice(0, 300);

export function inputCleanup(deps: {
  artifacts: ArtifactStore;
  verifyOwner: (check: CleanupOwnerCheck) => Promise<boolean>;
}) {
  const self: r.VirtualObjectDefinition<
    "InputCleanup",
    {
      status: (
        ctx: r.ObjectSharedContext,
      ) => Promise<InputCleanupStatus | null>;
      cleanup: (
        ctx: r.ObjectContext,
        req: InputCleanupRequest,
      ) => Promise<InputCleanupOutcome>;
    }
  > = r.object({
    name: "InputCleanup",
    options: {
      inactivityTimeout: { minutes: 10 },
      abortTimeout: { minutes: 30 },
    },
    handlers: {
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) => {
        const state = await ctx.get<InputCleanupState>("status");
        if (!state) return null;
        const { scheduledRetryAt: _scheduledRetryAt, ...publicStatus } = state;
        return publicStatus;
      }),
      cleanup: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          req: InputCleanupRequest,
        ): Promise<InputCleanupOutcome> => {
          const priorState = await ctx.get<InputCleanupState>("status");
          const currentNow = await ctx.date.now();
          let scheduledRetryAt = priorState?.scheduledRetryAt;
          if (
            scheduledRetryAt !== undefined &&
            (scheduledRetryAt <= currentNow ||
              req?.scheduledFor === scheduledRetryAt)
          ) {
            scheduledRetryAt = undefined;
          }

          const save = async (
            outcome: InputCleanupOutcomeKind,
            fields: Partial<
              Omit<InputCleanupState, "archiveId" | "outcome" | "updatedAt">
            > = {},
          ): Promise<InputCleanupOutcome> => {
            const now = await ctx.date.now();
            const attempt = fields.attempt ?? priorState?.attempt ?? 0;
            const nextScheduled =
              "scheduledRetryAt" in fields
                ? fields.scheduledRetryAt
                : scheduledRetryAt;
            const next: InputCleanupState = {
              archiveId: ctx.key,
              outcome,
              attempt,
              ...(fields.location !== undefined
                ? { location: fields.location }
                : priorState?.location !== undefined
                  ? { location: priorState.location }
                  : {}),
              ...(fields.deletedBytes !== undefined
                ? { deletedBytes: fields.deletedBytes }
                : {}),
              ...(fields.alreadyMissing !== undefined
                ? { alreadyMissing: fields.alreadyMissing }
                : {}),
              ...(fields.lastError !== undefined
                ? { lastError: fields.lastError }
                : {}),
              ...(fields.nextRetryAt !== undefined
                ? { nextRetryAt: fields.nextRetryAt }
                : {}),
              ...(nextScheduled !== undefined
                ? { scheduledRetryAt: nextScheduled }
                : {}),
              updatedAt: now,
            };
            ctx.set("status", next);
            return {
              outcome,
              ...(attempt > 0 ? { attempt } : {}),
              ...(fields.nextRetryAt !== undefined
                ? { nextRetryAt: fields.nextRetryAt }
                : {}),
              ...(fields.lastError !== undefined
                ? { error: fields.lastError }
                : {}),
            };
          };

          if (
            !req ||
            req.archiveId !== ctx.key ||
            !isInputArtifactKey(req.expectedLocation)
          ) {
            return save("reference_mismatch");
          }

          const ownerOk = await ctx.run("verify-owner", () =>
            deps.verifyOwner({
              countyName: req.countyName,
              owner: req.owner,
              generation: req.generation,
            }),
          );
          if (!ownerOk)
            return save("owner_changed", { scheduledRetryAt: undefined });

          const archiveClient = ctx.objectClient(inputArchive, ctx.key);
          const claimed = await archiveClient.claimCleanup({
            configCommit: req.configCommit,
            expectedLocation: req.expectedLocation,
            expectedSha256: req.expectedSha256,
            expectedBytes: req.expectedBytes,
          });
          if (claimed.outcome !== "claimed") {
            if (claimed.outcome === "backoff") {
              const now = await ctx.date.now();
              if (
                scheduledRetryAt === undefined ||
                claimed.nextRetryAt < scheduledRetryAt
              ) {
                const delay = Math.max(1, claimed.nextRetryAt - now);
                scheduledRetryAt = claimed.nextRetryAt;
                ctx
                  .objectSendClient(self, ctx.key)
                  .cleanup(
                    { ...req, scheduledFor: claimed.nextRetryAt },
                    r.rpc.sendOpts({ delay }),
                  );
              }
              return save("backoff", {
                attempt: claimed.attempt,
                nextRetryAt: claimed.nextRetryAt,
                scheduledRetryAt,
              });
            }
            return save(claimed.outcome, { scheduledRetryAt: undefined });
          }

          type DeleteRun =
            | { outcome: "ok"; alreadyMissing: boolean }
            | { outcome: "aborted" }
            | { outcome: "failed"; error: string };

          const delRes = await ctx.run<DeleteRun>(
            "delete-input-archive",
            async () => {
              const stillOwner = await deps.verifyOwner({
                countyName: req.countyName,
                owner: req.owner,
                generation: req.generation,
                expectedFips: claimed.county.fips,
              });
              if (!stillOwner) return { outcome: "aborted" };
              try {
                const res = await deps.artifacts.deleteInputArchive(
                  claimed.archive,
                  claimed.expectedLocation,
                );
                return { outcome: "ok", alreadyMissing: res.alreadyMissing };
              } catch (e) {
                return { outcome: "failed", error: errText(e) };
              }
            },
          );

          if (delRes.outcome === "aborted") {
            await archiveClient.failCleanup({
              attempt: claimed.attempt,
              error: "Assignment changed",
            });
            return save("owner_changed", {
              attempt: claimed.attempt,
              location: claimed.expectedLocation,
              lastError: "Assignment changed",
              scheduledRetryAt: undefined,
            });
          }

          if (delRes.outcome === "ok") {
            await archiveClient.completeCleanup({
              attempt: claimed.attempt,
              alreadyMissing: delRes.alreadyMissing,
            });
            return save(delRes.alreadyMissing ? "already_missing" : "deleted", {
              attempt: claimed.attempt,
              location: claimed.expectedLocation,
              deletedBytes: claimed.archive.bytes,
              alreadyMissing: delRes.alreadyMissing,
              scheduledRetryAt: undefined,
            });
          }

          const now = await ctx.date.now();
          const retryMs =
            typeof req.retryMs === "number" && req.retryMs > 0
              ? req.retryMs
              : DEFAULT_RETRY_MS;
          const delay = backoffMs(retryMs, claimed.attempt);
          const nextRetryAt = now + delay;
          await archiveClient.failCleanup({
            attempt: claimed.attempt,
            error: delRes.error,
            nextRetryAt,
          });
          ctx
            .objectSendClient(self, ctx.key)
            .cleanup(
              { ...req, scheduledFor: nextRetryAt },
              r.rpc.sendOpts({ delay }),
            );
          return save("retry_scheduled", {
            attempt: claimed.attempt,
            location: claimed.expectedLocation,
            lastError: delRes.error,
            nextRetryAt,
            scheduledRetryAt: nextRetryAt,
          });
        },
      ),
    },
  });
  return self;
}
