import { stat } from "node:fs/promises";
import { createTransformLimiter } from "./record-workflow.ts";

// A 5 GB file uploads in 15 minutes at most, even at half of the 12 MB/s that
// two uploads get, so no small file holds the others back for long.
const LARGE_CAR_BYTES = 5e9;

/** Runs `upload` when the lane for the size of `car` is free. */
export type LimitUpload = <T>(
  car: string,
  upload: () => Promise<T>,
  signal?: AbortSignal,
) => Promise<T>;

/** One large and one small upload at a time, each lane first come, first served. */
export function createUploadLanes() {
  const large = createTransformLimiter(1);
  const small = createTransformLimiter(1);
  let pending = 0;
  const run: LimitUpload = async (car, upload, signal) => {
    const { size } = await stat(car);
    pending++;
    try {
      return await (size < LARGE_CAR_BYTES ? small : large).run(upload, signal);
    } finally {
      pending--;
    }
  };
  return {
    run,
    /** Uploads that run or wait. */
    pending: () => pending,
    setLimit(limit: number | null) {
      large.setLimit(limit);
      small.setLimit(limit);
    },
  };
}
