import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { mkdir, symlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import test from "node:test";
import { removeTree } from "../src/remove-tree.ts";
import { tmpRoot } from "./shared-input-harness.ts";

test("removeTree deletes folders, a missing one too, and never what a link points to", async (t) => {
  const root = await tmpRoot(t, "remove-tree-");
  const kept = join(root, "kept");
  await mkdir(kept);
  await writeFile(join(kept, "record.zip"), "zip");
  const dirs = ["-a", "b c"].map((name) => join(root, name));
  for (const dir of dirs) {
    await mkdir(join(dir, "records", "00"), { recursive: true });
    await writeFile(join(dir, "records", "00", "1.zip"), "zip");
    await symlink(kept, join(dir, "link"));
  }
  await Promise.all([...dirs, join(root, "missing")].map(removeTree));
  for (const dir of dirs) assert.equal(existsSync(dir), false);
  assert.ok(existsSync(join(kept, "record.zip")));
});

test("a failed deletion is reported and does not stop the next one", async (t) => {
  const root = await tmpRoot(t, "remove-tree-");
  const dir = join(root, "dir");
  await mkdir(dir);
  const failed = removeTree(join(root, "x".repeat(300)));
  const next = removeTree(dir);
  await assert.rejects(failed);
  await next;
  assert.equal(existsSync(dir), false);
});

test("a folder that is not there does not wait for the deletion of others", async (t) => {
  const root = await tmpRoot(t, "remove-tree-");
  const dir = join(root, "dir");
  await mkdir(dir);
  const order: string[] = [];
  await Promise.all([
    removeTree(dir).then(() => order.push("dir")),
    removeTree(join(root, "missing")).then(() => order.push("missing")),
  ]);
  assert.deepEqual(order, ["missing", "dir"]);
});
