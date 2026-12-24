import { stat } from "node:fs/promises";
import { createTransformLimiter } from "./record-workflow.ts";

// Ordinary CARs are far below 1 GB, mortgage CARs reach 75 GB. One upload gets
// about 15 MB/s, two share about 12, so a small file holds the others back for
// 15 minutes at most even beside a large one.
const LARGE_CAR_BYTES = 5e9;

/** Runs `upload` when the lane for the size of `car` is free. */
export type LimitUpload = <T>(
  car: string,
  upload: () => Promise<T>,
) => Promise<T>;

/** One large and one small upload at a time, each lane first come, first served. */
export function createUploadLanes() {
  const large = createTransformLimiter(1);
  const small = createTransformLimiter(1);
  let pending = 0;
  const run: LimitUpload = async (car, upload) => {
    const { size } = await stat(car);
    pending++;
    try {
      return await (size < LARGE_CAR_BYTES ? small : large).run(upload);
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
