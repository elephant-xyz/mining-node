import type { Reason } from "../../shared/contract.ts";

/** "INVALID_SITUS_ADDRESS" reads as "Invalid situs address". */
export const reasonName = (code: string) => {
  if (code === "VALIDATION_FAILED") return "Failed validation";
  if (code === "RETRY_EXHAUSTED") return "Gave up after errors";
  const words = code.toLowerCase().replaceAll("_", " ");
  return words.charAt(0).toUpperCase() + words.slice(1);
};

export type Cause = {
  key: string;
  code: string;
  kind: Reason["kind"];
  count: number;
  /** The same cause split by county, group and transform, biggest first. */
  places: Reason[];
};
export function causes(reasons: Reason[]): Cause[] {
  return [...Map.groupBy(reasons, (r) => `${r.kind} ${r.code}`).entries()]
    .map(([key, places]) => ({
      key,
      code: places[0]!.code,
      kind: places[0]!.kind,
      count: places.reduce((sum, r) => sum + r.count, 0),
      places: places.toSorted((a, b) => b.count - a.count),
    }))
    .toSorted((a, b) => b.count - a.count);
}
