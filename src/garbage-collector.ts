import * as r from "@restatedev/restate-sdk";
import {
  garbageCollectionConfig,
  type Config,
  type GarbageCollectionConfig,
} from "./config.ts";
import { errText } from "./dataset-dispatch.ts";
import {
  checkDiskPressure,
  type DiskPressureLevel,
  type DiskProbe,
  type VolumeSpace,
} from "./disk-pressure.ts";
import {
  collectGarbage,
  type GarbageCollectionInput,
} from "./garbage-files.ts";
import { previousRun } from "./publish-schedule.ts";

const SWEEP_LEASE_MS = 5_400_000;
const IDLE_PRESSURE_BACKOFF_MS = 3_600_000;

export type CollectGarbageFn = typeof collectGarbage;
export type GarbageCollectionResult = Awaited<ReturnType<CollectGarbageFn>>;
export type GarbageSweepReason = "schedule" | "pressure";

export type GarbageCollectorDiskStatus = {
  checkedAt: number;
  level: DiskPressureLevel;
  minAvailableBytes?: number;
  volumes: VolumeSpace[];
  error?: string;
};

type SweepRequest = {
  runId: string;
  reason: GarbageSweepReason;
  startedAt: number;
};

export type GarbageCollectorRunSummary = SweepRequest & {
  dryRun: boolean;
  finishedAt: number;
  result?: GarbageCollectionResult;
  error?: string;
  skippedDisabled?: boolean;
};

export type GarbageCollectorStatus = {
  enabled: boolean;
  dryRun: boolean;
  schedule: string;
  armedAt?: number;
  checkedAt: number;
  lastScheduledSlot?: number;
  nextPressureSweepAt?: number;
  running?: SweepRequest & { dryRun: boolean };
  diskPressure?: GarbageCollectorDiskStatus;
  lastRun?: GarbageCollectorRunSummary;
};

export function garbageCollector(deps: {
  nodeId: string;
  archiveRoot: string;
  workRoot: string;
  load: () => Promise<Config>;
  probe?: DiskProbe;
  collect?: CollectGarbageFn;
  carIntact?: GarbageCollectionInput["carIntact"];
}) {
  const collectFn: CollectGarbageFn = deps.collect ?? collectGarbage;

  const sweep = r.object({
    name: "GarbageSweep",
    options: {
      inactivityTimeout: { minutes: 30 },
      abortTimeout: { hours: 1 },
    },
    handlers: {
      run: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (ctx: r.ObjectContext, input: SweepRequest): Promise<void> => {
          let dryRun = false;
          let result: GarbageCollectionResult | undefined;
          let error: string | undefined;
          let skippedDisabled = false;
          try {
            const cfg = await ctx.run("read-config", deps.load);
            if (
              cfg.nodeId !== deps.nodeId ||
              cfg.storage.root !== deps.archiveRoot
            )
              throw new r.TerminalError(
                "Restart needed for storage or identity change",
              );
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
                    carIntact: deps.carIntact,
                    loadCounties: async () => {
                      const latest = await deps.load();
                      const latestGc = garbageCollectionConfig(latest);
                      if (
                        latest.nodeId !== deps.nodeId ||
                        latest.storage.root !== deps.archiveRoot ||
                        !latestGc.enabled ||
                        (!gc.dryRun && latestGc.dryRun) ||
                        latestGc.retention.adoptedLegacyHours !==
                          gc.retention.adoptedLegacyHours
                      )
                        throw Error("Garbage collection settings changed");
                      return latest.counties;
                    },
                  }),
                };
              } catch (e) {
                return { ok: false as const, error: errText(e) };
              }
            });
            if (outcome.ok) result = outcome.result;
            else error = outcome.error;
          } catch (e) {
            error = errText(e);
          } finally {
            const finishedAt = await ctx.date.now();
            ctx.objectSendClient(collector, ctx.key).complete({
              ...input,
              dryRun,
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
        async (
          ctx: r.ObjectContext,
          gc: GarbageCollectionConfig,
        ): Promise<boolean> => {
          const now = await ctx.date.now();
          const prev = await ctx.get<GarbageCollectorStatus>("status");
          const state: GarbageCollectorStatus = {
            ...prev,
            enabled: gc.enabled,
            dryRun: gc.dryRun,
            schedule: gc.schedule,
            checkedAt: now,
          };

          if (!gc.enabled) {
            delete state.armedAt;
            delete state.nextPressureSweepAt;
            delete state.diskPressure;
            ctx.set("status", state);
            return false;
          }

          const checkIntervalMs = gc.diskPressure.checkIntervalMinutes * 60_000;
          const priorDisk = prev?.diskPressure;
          if (!gc.diskPressure.enabled) {
            delete state.nextPressureSweepAt;
            delete state.diskPressure;
          } else if (
            !priorDisk ||
            (state.lastRun &&
              state.lastRun.finishedAt >= priorDisk.checkedAt) ||
            now - priorDisk.checkedAt >= checkIntervalMs
          ) {
            const previouslyPaused = priorDisk?.level === "critical";
            const measured = await ctx.run("disk-pressure", async () => {
              try {
                return {
                  ok: true as const,
                  status: {
                    checkedAt: now,
                    ...(await checkDiskPressure({
                      archiveRoot: deps.archiveRoot,
                      workRoot: deps.workRoot,
                      config: gc.diskPressure,
                      previouslyPaused,
                      probe: deps.probe,
                    })),
                  },
                };
              } catch (error) {
                return { ok: false as const, error: errText(error) };
              }
            });
            state.diskPressure = measured.ok
              ? measured.status
              : {
                  level: "normal",
                  volumes: [],
                  ...priorDisk,
                  checkedAt: now,
                  error: measured.error,
                };
          }

          if (
            priorDisk?.level !== "critical" &&
            state.diskPressure?.level === "critical"
          )
            delete state.nextPressureSweepAt;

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
            const disk = state.diskPressure;
            const pressureDue =
              disk !== undefined &&
              !disk.error &&
              disk.level !== "normal" &&
              now >= (state.nextPressureSweepAt ?? 0);

            if (scheduleDue || pressureDue) {
              const request: SweepRequest = {
                runId: `${ctx.key}-${now}`,
                reason: pressureDue ? "pressure" : "schedule",
                startedAt: now,
              };
              if (scheduleDue) state.lastScheduledSlot = lastSlot;
              if (pressureDue)
                state.nextPressureSweepAt = now + checkIntervalMs;
              state.running = { ...request, dryRun: gc.dryRun };
              ctx.objectSendClient(sweep, ctx.key).run(request);
            }
          }

          ctx.set("status", state);
          return state.diskPressure?.level === "critical";
        },
      ),
      complete: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (
          ctx: r.ObjectContext,
          input: GarbageCollectorRunSummary,
        ): Promise<void> => {
          const state = await ctx.get<GarbageCollectorStatus>("status");
          if (!state || state.running?.runId !== input.runId) return;
          delete state.running;
          state.lastRun = input;

          const reclaimed =
            !input.dryRun && (input.result?.bytesDeleted ?? 0) > 0;
          if (input.reason === "pressure" && !reclaimed)
            state.nextPressureSweepAt = Math.max(
              state.nextPressureSweepAt ?? 0,
              input.finishedAt + IDLE_PRESSURE_BACKOFF_MS,
            );
          ctx.set("status", state);
        },
      ),
    },
  });

  return { collector, sweep };
}
