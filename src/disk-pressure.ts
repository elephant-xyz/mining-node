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
  availableBytes: number;
};

export type DiskPressureEvaluation = {
  level: DiskPressureLevel;
  minAvailableBytes: number;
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
}): DiskPressureLevel {
  const criticalBytes = config.criticalWatermarkGB * DECIMAL_GB;
  const resumeBytes = config.resumeWatermarkGB * DECIMAL_GB;
  const lowBytes = config.lowWatermarkGB * DECIMAL_GB;
  if (
    availableBytes < criticalBytes ||
    (previouslyPaused && availableBytes < resumeBytes)
  )
    return "critical";
  return availableBytes < lowBytes ? "low" : "normal";
}

export async function availableBytesAt(targetPath: string): Promise<number> {
  let current = resolve(targetPath);
  for (;;) {
    try {
      const stats = await statfs(current);
      return stats.bavail * stats.bsize;
    } catch (error) {
      const parent = dirname(current);
      if (
        (error as NodeJS.ErrnoException).code === "ENOENT" &&
        parent !== current
      ) {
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
  probe = availableBytesAt,
}: {
  archiveRoot: string;
  workRoot: string;
  config: DiskPressureConfig;
  previouslyPaused: boolean;
  probe?: DiskProbe;
}): Promise<DiskPressureEvaluation> {
  const measure = async (
    label: "archive" | "work",
    targetPath: string,
  ): Promise<VolumeSpace> => ({
    label,
    path: targetPath,
    availableBytes: await probe(targetPath),
  });
  const volumes = await Promise.all([
    measure("archive", archiveRoot),
    measure("work", workRoot),
  ]);
  const minAvailableBytes = Math.min(...volumes.map((v) => v.availableBytes));
  return {
    level: evaluateDiskPressure({
      availableBytes: minAvailableBytes,
      config,
      previouslyPaused,
    }),
    minAvailableBytes,
    volumes,
  };
}
