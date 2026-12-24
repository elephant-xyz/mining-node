import { join } from "node:path";
import { garbageCollectionConfig } from "./config.ts";
import type { LimitUpload } from "./upload-lanes.ts";
import { rm, stat, statfs } from "node:fs/promises";

// A second group may start materializing on this volume before the first
// build has allocated its files. Reserve both estimates until export finishes.
const reservations = new Map<number, number>();

export async function withBuildSpace<T>(
  work: string,
  estimatedBytes: number,
  reserveGB = publicationStorage().reserveGB,
  build: () => Promise<T>,
) {
  const [{ dev }, { bavail, bsize }] = await Promise.all([
    stat(work),
    statfs(work),
  ]);
  const reserved = reservations.get(dev) ?? 0;
  const available = bavail * bsize - reserved;
  const needed = estimatedBytes + reserveGB * 1e9;
  if (
    !Number.isSafeInteger(estimatedBytes) ||
    estimatedBytes < 0 ||
    available < needed
  )
    throw Error(
      `Insufficient disk space for publication: need ${needed} bytes including reserve, ${available} available`,
    );
  reservations.set(dev, reserved + estimatedBytes);
  try {
    return await build();
  } finally {
    const remaining = reservations.get(dev)! - estimatedBytes;
    if (remaining) reservations.set(dev, remaining);
    else reservations.delete(dev);
  }
}

export type PublicationStorage = {
  reserveGB?: number;
  cleanBuildFiles?: boolean;
  limitUpload?: LimitUpload;
};

export function publicationStorage(gc = garbageCollectionConfig({})) {
  const { enabled, diskPressure, dryRun } = gc;
  return {
    reserveGB:
      enabled && diskPressure.enabled ? diskPressure.criticalWatermarkGB : 0,
    cleanBuildFiles: enabled && !dryRun,
  };
}

// The proposal is durable. A late cleanup error must not repeat the upload.
export async function cleanPublishedFiles(out: string) {
  for (const name of ["hashed", "tables"])
    await rm(join(out, name), { recursive: true, force: true }).catch(() => {});
}
