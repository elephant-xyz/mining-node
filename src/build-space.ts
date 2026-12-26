import { join } from "node:path";
import { garbageCollectionConfig, type Config } from "./config.ts";
import { availableBytesAt } from "./disk-pressure.ts";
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

// Every build reads the whole CAR, so a full disk must not lead to many small
// ones. The CLI refuses a build that does not fit.
const MIN_BUILD_INPUT_BYTES = 5e9;

/** The bytes of new ZIPs that one build takes. */
export async function buildInputBytes(
  work: string,
  reserveBytes: number,
  configured: Config["buildInputGB"],
) {
  if (configured === false) return Infinity;
  if (configured) return configured * 1e9;
  const free = await availableBytesAt(work);
  return Math.max(MIN_BUILD_INPUT_BYTES, (free - reserveBytes) / 2);
}

// The proposal is durable. A late cleanup error must not repeat the upload.
export async function cleanPublishedFiles(out: string) {
  for (const name of ["hashed", "tables"])
    await rm(join(out, name), { recursive: true, force: true }).catch(() => {});
}
