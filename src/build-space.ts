import { join } from "node:path";
import { garbageCollectionConfig } from "./config.ts";
import type { LimitUpload } from "./upload-lanes.ts";
import { rm } from "node:fs/promises";

export type PublicationStorage = {
  /** What a build has to leave free. */
  reserveGB?: number;
  cleanBuildFiles?: boolean;
  /** Whether CARs are kept compressed, from the moment they are written. */
  packCars?: boolean;
  limitUpload?: LimitUpload;
  /** Ends with the attempt: it stops waiting for its upload. */
  signal?: AbortSignal;
};

export function publicationStorage(gc = garbageCollectionConfig({})) {
  const { enabled, diskPressure, dryRun, packCars } = gc;
  return {
    reserveGB:
      enabled && diskPressure.enabled ? diskPressure.criticalWatermarkGB : 0,
    cleanBuildFiles: enabled && !dryRun,
    packCars,
  };
}

// The proposal is durable. A late cleanup error must not repeat the upload.
export async function cleanPublishedFiles(out: string) {
  for (const name of ["hashed", "tables"])
    await rm(join(out, name), { recursive: true, force: true }).catch(() => {});
}
