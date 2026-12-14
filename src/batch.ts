import { ArchiveMismatch, type Row } from "./archive.ts";
import type { Outcome } from "./ledger.ts";

export type BatchResult = {
  skipped: number;
  audit?: number[];
  result?: Outcome;
};

export async function processBatch(
  rows: Row[],
  has: (row: Row) => Promise<boolean>,
  download?: (row: Row) => Promise<Outcome>,
): Promise<BatchResult> {
  const batch: BatchResult = { skipped: rows.length };
  for (let start = 0; start < rows.length; start += 8) {
    // Start reads together, but only consume a contiguous prefix in queue order.
    const checks = rows
      .slice(start, start + 8)
      .map((row) =>
        has(row).catch((e) => (e instanceof ArchiveMismatch ? "audit" : null)),
      );
    for (const [i, check] of checks.entries()) {
      const hit = await check;
      if (hit === "audit") (batch.audit ??= []).push(start + i);
      if (hit) continue;
      const skipped = start + i;
      const result =
        hit === null ? "transient" : await download?.(rows[skipped]);
      await Promise.all(checks);
      batch.skipped = skipped;
      if (result) batch.result = result;
      return batch;
    }
  }
  return batch;
}
