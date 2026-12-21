import { statfs } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import type { GarbageCollectionConfig } from "./config.ts";

export const DECIMAL_GB = 1_000_000_000;

export type DiskPressureConfig = GarbageCollectionConfig["diskPressure"];
export type DiskPressureLevel = "normal" | "low" | "critical";
export type DiskProbe = (path: string) => Promise<number>;

export type VolumeSpace = {
  label: "archive" | "work";
  path: string;
  resolvedPath: string;
  availableBytes: number;
  availableGB: number;
};

export type DiskPressureDecision = {
  level: DiskPressureLevel;
  paused: boolean;
  triggerGc: boolean;
};

export type DiskPressureEvaluation = DiskPressureDecision & {
  checkedAt: number;
  minAvailableBytes: number;
  minAvailableGB: number;
  volumes: VolumeSpace[];
};

export function evaluateDiskPressure({
  availableBytes,
  config,
  previouslyPaused,
}: {
  availableBytes: number;
  config: DiskPressureConfig;
  previouslyPaused: boolean;
}): DiskPressureDecision {
  if (!config.enabled)
    return { level: "normal", paused: false, triggerGc: false };
  const criticalBytes = config.criticalWatermarkGB * DECIMAL_GB;
  const resumeBytes = config.resumeWatermarkGB * DECIMAL_GB;
  const lowBytes = config.lowWatermarkGB * DECIMAL_GB;
  if (availableBytes < criticalBytes)
    return { level: "critical", paused: true, triggerGc: true };
  if (previouslyPaused && availableBytes < resumeBytes)
    return { level: "critical", paused: true, triggerGc: true };
  if (availableBytes < lowBytes)
    return { level: "low", paused: false, triggerGc: true };
  return { level: "normal", paused: false, triggerGc: false };
}

export async function availableBytesAt(
  targetPath: string,
): Promise<{ resolvedPath: string; availableBytes: number }> {
  let current = resolve(targetPath);
  for (;;) {
    try {
      const stats = await statfs(current, { bigint: true });
      const availableBytes = Number(stats.bavail * stats.bsize);
      if (!Number.isFinite(availableBytes) || availableBytes < 0)
        throw Error(`Invalid statfs available bytes for ${current}`);
      return { resolvedPath: current, availableBytes };
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      const parent = dirname(current);
      if (code === "ENOENT" && parent !== current) {
        current = parent;
        continue;
      }
      throw error;
    }
  }
}

export async function checkDiskPressure({
  archiveRoot,
  workRoot,
  config,
  previouslyPaused,
  now,
  probe,
}: {
  archiveRoot: string;
  workRoot: string;
  config: DiskPressureConfig;
  previouslyPaused: boolean;
  now: number;
  probe?: DiskProbe;
}): Promise<DiskPressureEvaluation> {
  const measure = async (
    label: "archive" | "work",
    targetPath: string,
  ): Promise<VolumeSpace> => {
    const measured = probe
      ? {
          resolvedPath: resolve(targetPath),
          availableBytes: await probe(targetPath),
        }
      : await availableBytesAt(targetPath);
    if (
      !Number.isFinite(measured.availableBytes) ||
      measured.availableBytes < 0
    )
      throw Error(`Invalid available bytes for ${label}: ${targetPath}`);
    return {
      label,
      path: targetPath,
      resolvedPath: measured.resolvedPath,
      availableBytes: measured.availableBytes,
      availableGB: Number((measured.availableBytes / DECIMAL_GB).toFixed(3)),
    };
  };
  const volumes = await Promise.all([
    measure("archive", archiveRoot),
    measure("work", workRoot),
  ]);
  const minAvailableBytes = Math.min(...volumes.map((v) => v.availableBytes));
  const decision = evaluateDiskPressure({
    availableBytes: minAvailableBytes,
    config,
    previouslyPaused,
  });
  return {
    checkedAt: now,
    ...decision,
    minAvailableBytes,
    minAvailableGB: Number((minAvailableBytes / DECIMAL_GB).toFixed(3)),
    volumes,
  };
}
