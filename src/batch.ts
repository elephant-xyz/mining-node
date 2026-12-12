import type { Row } from "./archive.ts";
import type { Outcome } from "./ledger.ts";

export type BatchResult = { skipped: number; result?: Outcome };

export async function processBatch(
  rows: Row[],
  has: (row: Row) => Promise<boolean>,
  download?: (row: Row) => Promise<Outcome>,
): Promise<BatchResult> {
  for (let start = 0; start < rows.length; start += 8) {
    // Start reads together, but only consume a contiguous prefix in queue order.
    const checks = rows
      .slice(start, start + 8)
      .map((row) => has(row).catch(() => null));
    for (const [i, check] of checks.entries()) {
      const hit = await check;
      if (hit) continue;
      const skipped = start + i;
      const result =
        hit === null ? "transient" : await download?.(rows[skipped]);
      await Promise.all(checks);
      return result ? { skipped, result } : { skipped };
    }
  }
  return { skipped: rows.length };
}
