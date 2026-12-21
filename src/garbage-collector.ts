import * as r from "@restatedev/restate-sdk";
import {
  garbageCollectionConfig,
  type Config,
  type GarbageCollectionConfig,
} from "./config.ts";
import {
  checkDiskPressure,
  evaluateDiskPressure,
  type DiskPressureLevel,
  type DiskProbe,
  type VolumeSpace,
} from "./disk-pressure.ts";
import { collectGarbage } from "./garbage-files.ts";
import { previousRun } from "./publish-schedule.ts";

const SWEEP_LEASE_MS = 3_600_000;

export type GarbageCollectionResult = {
  scanned: number;
  eligible: number;
  deleted: number;
  bytesEligible: number;
  bytesDeleted: number;
  skipped: number;
  errors: string[];
};

export type CollectGarbageFn = (input: {
  root: string;
  config: GarbageCollectionConfig;
  now: number;
}) => Promise<GarbageCollectionResult>;

export type GarbageSweepReason = "schedule" | "pressure";

export type GarbageCollectorDiskStatus = {
  enabled: boolean;
  checkedAt: number;
  level: DiskPressureLevel;
  paused: boolean;
  triggerGc: boolean;
  minAvailableBytes?: number;
  minAvailableGB?: number;
  volumes: VolumeSpace[];
  error?: string;
};

export type GarbageCollectorRunSummary = {
  runId: string;
  reason: GarbageSweepReason;
  dryRun: boolean;
  startedAt: number;
  finishedAt: number;
  result?: GarbageCollectionResult;
  error?: string;
  skippedDisabled?: boolean;
};

export type GarbageCollectorStatus = {
  enabled: boolean;
  dryRun: boolean;
  schedule: string;
  acquisitionsPaused: boolean;
  armedAt?: number;
  checkedAt: number;
  lastScheduledSlot?: number;
  lastPressureSweepAt?: number;
  running?: {
    runId: string;
    reason: GarbageSweepReason;
    dryRun: boolean;
    startedAt: number;
  };
  diskPressure?: GarbageCollectorDiskStatus;
  lastRun?: GarbageCollectorRunSummary;
};

export type GarbageCollectorAdmission = {
  acquisitionsPaused: boolean;
  level: DiskPressureLevel;
  checkedAt: number;
};

type SweepRequest = {
  nodeId: string;
  runId: string;
  reason: GarbageSweepReason;
  startedAt: number;
};

type SweepCompletion = {
  runId: string;
  reason: GarbageSweepReason;
  dryRun: boolean;
  startedAt: number;
  finishedAt: number;
  result?: GarbageCollectionResult;
  error?: string;
  skippedDisabled?: boolean;
};

function disabledDiskStatus(now: number): GarbageCollectorDiskStatus {
  return {
    enabled: false,
    checkedAt: now,
    level: "normal",
    paused: false,
    triggerGc: false,
    volumes: [],
  };
}

function errorMessage(error: unknown): string {
  return (error instanceof Error ? error.message : String(error)).slice(0, 300);
}

export function garbageCollector(deps: {
  nodeId: string;
  archiveRoot: string;
  workRoot: string;
  load: () => Promise<Config>;
  probe?: DiskProbe;
  collect?: CollectGarbageFn;
}) {
  const collectFn: CollectGarbageFn = deps.collect ?? collectGarbage;

  async function readNodeConfig(ctx: r.ObjectContext): Promise<Config | null> {
    const cfg = await ctx.run("read-config", async () =>
      deps.load().catch(() => null),
    );
    if (!cfg) return null;
    if (cfg.nodeId !== deps.nodeId || cfg.storage.root !== deps.archiveRoot)
      throw new r.TerminalError(
        "Restart needed for storage or identity change",
      );
    return cfg;
  }

  async function measureDisk(
    ctx: r.ObjectContext,
    stepName: string,
    gc: GarbageCollectionConfig,
    previouslyPaused: boolean,
    now: number,
  ): Promise<
    | { ok: true; status: GarbageCollectorDiskStatus }
    | { ok: false; error: string }
  > {
    return ctx.run(stepName, async () => {
      try {
        const evalResult = await checkDiskPressure({
          archiveRoot: deps.archiveRoot,
          workRoot: deps.workRoot,
          config: gc.diskPressure,
          previouslyPaused,
          now,
          probe: deps.probe,
        });
        return {
          ok: true as const,
          status: {
            enabled: true,
            checkedAt: evalResult.checkedAt,
            level: evalResult.level,
            paused: evalResult.paused,
            triggerGc: evalResult.triggerGc,
            minAvailableBytes: evalResult.minAvailableBytes,
            minAvailableGB: evalResult.minAvailableGB,
            volumes: evalResult.volumes,
          },
        };
      } catch (error) {
        return { ok: false as const, error: errorMessage(error) };
      }
    });
  }

  function save(ctx: r.ObjectContext, status: GarbageCollectorStatus) {
    ctx.set("status", status);
  }

  const sweep = r.object({
    name: "GarbageSweep",
    handlers: {
      run: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (ctx: r.ObjectContext, input: SweepRequest): Promise<void> => {
          let dryRun = false;
          let result: GarbageCollectionResult | undefined;
          let error: string | undefined;
          let skippedDisabled = false;
          try {
            const cfg = await readNodeConfig(ctx);
            if (!cfg) {
              error = "Invalid configuration";
              return;
            }
            const gc = garbageCollectionConfig(cfg);
            dryRun = gc.dryRun;
            if (!gc.enabled) {
              skippedDisabled = true;
              return;
            }
            const sweepNow = await ctx.date.now();
            const outcome = await ctx.run("collect-garbage", async () => {
              try {
                return {
                  ok: true as const,
                  result: await collectFn({
                    root: deps.workRoot,
                    config: gc,
                    now: sweepNow,
                  }),
                };
              } catch (e) {
                return { ok: false as const, error: errorMessage(e) };
              }
            });
            if (outcome.ok) result = outcome.result;
            else error = outcome.error;
          } catch (e) {
            error = errorMessage(e);
          } finally {
            const finishedAt = await ctx.date.now();
            ctx.objectSendClient(collector, input.nodeId).complete({
              runId: input.runId,
              reason: input.reason,
              dryRun,
              startedAt: input.startedAt,
              finishedAt,
              ...(result ? { result } : {}),
              ...(error ? { error } : {}),
              ...(skippedDisabled ? { skippedDisabled: true } : {}),
            });
          }
        },
      ),
    },
  });

  const collector = r.object({
    name: "GarbageCollector",
    handlers: {
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
        ctx.get<GarbageCollectorStatus>("status"),
      ),
      check: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (ctx: r.ObjectContext): Promise<GarbageCollectorAdmission> => {
          if (ctx.key !== deps.nodeId)
            throw new r.TerminalError(
              "Restart needed for storage or identity change",
            );
          const now = await ctx.date.now();
          const prev =
            (await ctx.get<GarbageCollectorStatus>("status")) ?? null;
          const cfg = await readNodeConfig(ctx);
          if (!cfg) {
            return {
              acquisitionsPaused: prev?.acquisitionsPaused ?? false,
              level: prev?.diskPressure?.level ?? "normal",
              checkedAt: prev?.checkedAt ?? now,
            };
          }
          const gc = garbageCollectionConfig(cfg);
          const state: GarbageCollectorStatus = prev
            ? { ...prev }
            : {
                enabled: gc.enabled,
                dryRun: gc.dryRun,
                schedule: gc.schedule,
                acquisitionsPaused: false,
                checkedAt: now,
              };
          state.enabled = gc.enabled;
          state.dryRun = gc.dryRun;
          state.schedule = gc.schedule;
          state.checkedAt = now;

          if (!gc.enabled) {
            state.acquisitionsPaused = false;
            delete state.armedAt;
            state.diskPressure = disabledDiskStatus(now);
            save(ctx, state);
            return {
              acquisitionsPaused: false,
              level: "normal",
              checkedAt: now,
            };
          }

          if (!gc.diskPressure.enabled) {
            state.acquisitionsPaused = false;
            state.diskPressure = disabledDiskStatus(now);
          } else {
            const checkIntervalMs =
              gc.diskPressure.checkIntervalMinutes * 60_000;
            const priorDisk = state.diskPressure;
            const previouslyPaused = state.acquisitionsPaused;
            const shouldProbe =
              !priorDisk?.enabled ||
              priorDisk.minAvailableBytes === undefined ||
              now - priorDisk.checkedAt >= checkIntervalMs;
            if (shouldProbe) {
              const measured = await measureDisk(
                ctx,
                "disk-pressure",
                gc,
                previouslyPaused,
                now,
              );
              if (measured.ok) {
                state.diskPressure = measured.status;
                state.acquisitionsPaused = measured.status.paused;
              } else {
                state.diskPressure = {
                  enabled: true,
                  checkedAt: now,
                  level: priorDisk?.level ?? "normal",
                  paused: previouslyPaused,
                  triggerGc: false,
                  ...(priorDisk?.minAvailableBytes !== undefined
                    ? {
                        minAvailableBytes: priorDisk.minAvailableBytes,
                        minAvailableGB: priorDisk.minAvailableGB,
                      }
                    : {}),
                  volumes: priorDisk?.volumes ?? [],
                  error: measured.error,
                };
              }
            } else {
              // Re-evaluate cached bytes against live watermarks so hot reload takes effect immediately.
              const decision = evaluateDiskPressure({
                availableBytes: priorDisk.minAvailableBytes!,
                config: gc.diskPressure,
                previouslyPaused,
              });
              state.diskPressure = { ...priorDisk, ...decision };
              state.acquisitionsPaused = decision.paused;
            }
          }

          if (state.running && now - state.running.startedAt >= SWEEP_LEASE_MS)
            delete state.running;

          state.armedAt ??= now;

          if (!state.running) {
            const lastSlot = previousRun(
              { cron: gc.schedule, timeZone: "UTC" },
              now,
            );
            const since = Math.max(state.armedAt, state.lastScheduledSlot ?? 0);
            const scheduleDue = lastSlot !== null && lastSlot > since;
            const pressureIntervalMs =
              gc.diskPressure.checkIntervalMinutes * 60_000;
            const pressureDue =
              gc.diskPressure.enabled &&
              Boolean(state.diskPressure?.triggerGc) &&
              (state.lastPressureSweepAt === undefined ||
                now - state.lastPressureSweepAt >= pressureIntervalMs);

            if (scheduleDue || pressureDue) {
              const reason: GarbageSweepReason = pressureDue
                ? "pressure"
                : "schedule";
              const nextSeq = ((await ctx.get<number>("runSeq")) ?? 0) + 1;
              ctx.set("runSeq", nextSeq);
              const runId = `${ctx.key}-${nextSeq}`;
              if (scheduleDue && lastSlot !== null)
                state.lastScheduledSlot = lastSlot;
              if (pressureDue) state.lastPressureSweepAt = now;
              state.running = {
                runId,
                reason,
                dryRun: gc.dryRun,
                startedAt: now,
              };
              ctx.objectSendClient(sweep, ctx.key).run({
                nodeId: ctx.key,
                runId,
                reason,
                startedAt: now,
              });
            }
          }

          save(ctx, state);
          return {
            acquisitionsPaused: state.acquisitionsPaused,
            level: state.diskPressure?.level ?? "normal",
            checkedAt: now,
          };
        },
      ),
      complete: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (ctx: r.ObjectContext, input: SweepCompletion): Promise<void> => {
          const state = await ctx.get<GarbageCollectorStatus>("status");
          if (!state || state.running?.runId !== input.runId) return;
          delete state.running;
          if (input.reason === "pressure")
            state.lastPressureSweepAt = Math.max(
              state.lastPressureSweepAt ?? 0,
              input.finishedAt,
            );
          state.lastRun = {
            runId: input.runId,
            reason: input.reason,
            dryRun: input.dryRun,
            startedAt: input.startedAt,
            finishedAt: input.finishedAt,
            ...(input.result ? { result: input.result } : {}),
            ...(input.error ? { error: input.error } : {}),
            ...(input.skippedDisabled ? { skippedDisabled: true } : {}),
          };
          save(ctx, state);

          if (
            !input.dryRun &&
            !input.skippedDisabled &&
            ((input.result?.bytesDeleted ?? 0) > 0 || state.acquisitionsPaused)
          ) {
            const cfg = await readNodeConfig(ctx).catch(() => null);
            if (cfg) {
              const gc = garbageCollectionConfig(cfg);
              if (gc.enabled && gc.diskPressure.enabled) {
                const now = await ctx.date.now();
                const measured = await measureDisk(
                  ctx,
                  "disk-pressure-after-gc",
                  gc,
                  state.acquisitionsPaused,
                  now,
                );
                if (measured.ok) {
                  state.diskPressure = measured.status;
                  state.acquisitionsPaused = measured.status.paused;
                  save(ctx, state);
                }
              }
            }
          }
        },
      ),
    },
  });

  return { collector, sweep };
}
