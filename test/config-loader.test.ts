import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { readConfig } from "../src/config.ts";
import { configLoader } from "../src/main.ts";

test("the config is parsed again only when the file changes, and callers never share it", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "config-loader-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, "config.yaml");
  const save = (nodeId: string) =>
    writeFile(
      path,
      `nodeId: ${nodeId}\nstorage: { provider: filesystem, root: ${root} }\ncounties: {}\n`,
    );
  let parsed = 0;
  const load = configLoader(path, (text) => {
    parsed++;
    return readConfig(text);
  });

  await save("one");
  const first = await load();
  first.nodeId = "changed by a caller";
  assert.equal((await load()).nodeId, "one");
  assert.equal(parsed, 1);

  await save("two");
  assert.equal((await load()).nodeId, "two");
  assert.equal(parsed, 2);

  await writeFile(path, "nodeId: [");
  await assert.rejects(load());
  await assert.rejects(load());
  await save("two");
  assert.equal((await load()).nodeId, "two");
});
