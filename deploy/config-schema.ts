// Writes ui/shared/config-schema.json: what the dashboard's editor knows about
// the settings. It cannot import src/config.ts itself, because it is built
// without the node's dependencies. test/config-schema.test.ts fails when the
// file is not up to date.
import { writeFileSync } from "node:fs";
import { z } from "zod";
import { schema } from "../src/config.ts";

type Json = { [key: string]: unknown };

export function configSchema() {
  const shared = z.toJSONSchema(schema, { io: "input" }) as Json & {
    properties: Record<string, Json>;
  };
  const county = shared.properties.counties!.additionalProperties as Json & {
    properties: Json;
  };
  // Every county has a file of its own, and start and stop decide `enabled`.
  shared.properties.counties = {};
  delete county.properties.enabled;
  delete shared.$schema;
  // 9007199254740991 is "no limit" for people.
  return JSON.stringify({ shared, county }, (key, value) =>
    key === "maximum" && value === Number.MAX_SAFE_INTEGER ? undefined : value,
  );
}

if (import.meta.main)
  writeFileSync(
    new URL("../ui/shared/config-schema.json", import.meta.url),
    configSchema() + "\n",
  );
