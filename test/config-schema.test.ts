import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { configSchema } from "../deploy/config-schema.ts";

test("the dashboard's editor knows the settings of this node", () => {
  assert.deepEqual(
    JSON.parse(
      readFileSync(
        new URL("../ui/shared/config-schema.json", import.meta.url),
        "utf8",
      ),
    ),
    JSON.parse(configSchema()),
    "Run `npm run schema:generate` and commit ui/shared/config-schema.json",
  );
});
