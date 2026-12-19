import * as r from "@restatedev/restate-sdk";
import type { ArtifactStore } from "./artifact-store.ts";
import { backoff, errText } from "./dataset-dispatch.ts";
import { inputArchive, isInputArtifactKey } from "./input-state.ts";

export type InputCleanupRequest = {
  countyName: string;
  owner: string;
  generation: number;
  configCommit: string;
  archiveId: string;
  expectedLocation: string;
  expectedSha256: string;
  expectedBytes: number;
  retryMs: number;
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

export type CleanupOwnerCheck = {
  countyName: string;
  owner: string;
  generation: number;
  expectedFips?: string;
};

export function inputCleanup(deps: {
  artifacts: ArtifactStore;
  verifyOwner: (check: CleanupOwnerCheck) => Promise<boolean>;
}) {
  const self: r.VirtualObjectDefinition<
    "InputCleanup",
    {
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
      cleanup: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          req: InputCleanupRequest,
        ): Promise<InputCleanupOutcome> => {
          if (
            !req ||
            req.archiveId !== ctx.key ||
            !isInputArtifactKey(req.expectedLocation)
          ) {
            return { outcome: "reference_mismatch" };
          }

          const ownerOk = await ctx.run("verify-owner", () =>
            deps.verifyOwner(req),
          );
          if (!ownerOk) return { outcome: "owner_changed" };

          const archiveClient = ctx.objectClient(inputArchive, ctx.key);
          const claimed = await archiveClient.claimCleanup({
            configCommit: req.configCommit,
            expectedLocation: req.expectedLocation,
            expectedSha256: req.expectedSha256,
            expectedBytes: req.expectedBytes,
          });
          if (claimed.outcome !== "claimed") {
            // ponytail: backoff relies on the retry armed with failCleanup; re-arm here if clocks can step back
            return claimed.outcome === "backoff"
              ? {
                  outcome: "backoff",
                  attempt: claimed.attempt,
                  nextRetryAt: claimed.nextRetryAt,
                }
              : { outcome: claimed.outcome };
          }

          type DeleteRun =
            | { outcome: "ok"; alreadyMissing: boolean }
            | { outcome: "aborted" }
            | { outcome: "failed"; error: string };

          const delRes = await ctx.run<DeleteRun>(
            "delete-input-archive",
            async () => {
              const stillOwner = await deps.verifyOwner({
                ...req,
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
            return {
              outcome: "owner_changed",
              attempt: claimed.attempt,
              error: "Assignment changed",
            };
          }

          if (delRes.outcome === "ok") {
            await archiveClient.completeCleanup({
              attempt: claimed.attempt,
              alreadyMissing: delRes.alreadyMissing,
            });
            return {
              outcome: delRes.alreadyMissing ? "already_missing" : "deleted",
              attempt: claimed.attempt,
            };
          }

          const now = await ctx.date.now();
          const delay = backoff(req.retryMs, claimed.attempt);
          const nextRetryAt = now + delay;
          await archiveClient.failCleanup({
            attempt: claimed.attempt,
            error: delRes.error,
            nextRetryAt,
          });
          ctx
            .objectSendClient(self, ctx.key)
            .cleanup(req, r.rpc.sendOpts({ delay }));
          return {
            outcome: "retry_scheduled",
            attempt: claimed.attempt,
            nextRetryAt,
            error: delRes.error,
          };
        },
      ),
    },
  });
  return self;
}
