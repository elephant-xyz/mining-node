import type { Row } from "./archive.ts";
import type { Outcome } from "./ledger.ts";

export type BatchResult = { skipped: number; result?: Outcome };

export async function processBatch(
  rows: Row[],
  has: (row: Row) => Promise<boolean>,
  download?: (row: Row) => Promise<Outcome>,
): Promise<BatchResult> {
  for (const [skipped, row] of rows.entries()) {
    const hit = await has(row).catch(() => null);
    if (hit) continue;
    const result = hit === null ? "transient" : await download?.(row);
    return result ? { skipped, result } : { skipped };
  }
  return { skipped: rows.length };
}
