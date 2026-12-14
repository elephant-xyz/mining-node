import { prefix, type Row } from "./archive.ts";

export type Plan = ("skipped" | "fetch" | "transient")[];

export async function planBatch(
  rows: Row[],
  has: (row: Row) => Promise<boolean>,
  limit = 1,
): Promise<Plan> {
  const plan: Plan = [];
  const year = rows[0]?.recordDate.slice(0, 4);
  const scheduled = new Set<string>();
  for (const row of rows) {
    if (row.recordDate.slice(0, 4) !== year) break;
    const hit = await has(row).catch(() => null);
    if (hit === null) {
      plan.push("transient");
      break;
    }
    if (hit) plan.push("skipped");
    else {
      if (limit === 0) break;
      const key = prefix(row);
      if (scheduled.has(key)) break;
      scheduled.add(key);
      plan.push("fetch");
      if (scheduled.size === limit) break;
    }
  }
  return plan;
}
