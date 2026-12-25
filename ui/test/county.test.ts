import assert from "node:assert/strict";
import { test } from "node:test";
import type { Source } from "../shared/contract.ts";
import { sourceShare } from "../src/lib/county.ts";

test("a walk through dates counts the days behind it, and all at the end", () => {
  const share = (reached: string, complete: boolean) =>
    sourceShare({
      dates: { from: "2025-01-10", to: "2025-01-01", reached, failed: 0 },
      complete,
    } as Source);
  assert.equal(share("2025-01-05", false), 0.5);
  assert.equal(share("2025-01-01", true), 1);
});
