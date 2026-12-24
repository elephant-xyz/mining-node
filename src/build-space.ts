import { join } from "node:path";
import { garbageCollectionConfig } from "./config.ts";
import type { LimitUpload } from "./upload-lanes.ts";
import { rm, stat, statfs } from "node:fs/promises";
import { setTimeout as wait } from "node:timers/promises";

// A second group may start materializing on this volume before the first
// build has allocated its files. Reserve both estimates until export finishes.
const reservations = new Map<number, number>();

export async function withBuildSpace<T>(
  work: string,
  estimatedBytes: number,
  { reserveGB = publicationStorage().reserveGB, signal }: PublicationStorage,
  build: () => Promise<T>,
) {
  const { dev } = await stat(work);
  const needed = estimatedBytes + reserveGB * 1e9;
  while (true) {
    const before = reservations.get(dev) ?? 0;
    const { bavail, bsize } = await statfs(work);
    signal?.throwIfAborted();
    const reserved = reservations.get(dev) ?? 0;
    // Files and reservations changed in the meantime: measure again.
    if (reserved !== before) continue;
    const free = bavail * bsize;
    if (
      !Number.isSafeInteger(estimatedBytes) ||
      estimatedBytes < 0 ||
      // Not even if the other builds had used none of their space yet.
      free + reserved < needed
    )
      throw Error(
        `Insufficient disk space for publication: need ${needed} bytes including reserve, ${free - reserved} available`,
      );
    if (free - reserved < needed) {
      await wait(1000, undefined, { signal });
      continue;
    }
    reservations.set(dev, reserved + estimatedBytes);
    break;
  }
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
  /** Ends with the attempt: it stops waiting for space or for its upload. */
  signal?: AbortSignal;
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
