import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdir, symlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { removeTree, removeTreeNow } from "../src/remove-tree.ts";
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

test("a slow deletion pauses again and again, and still deletes everything", async (t) => {
  const root = await tmpRoot(t, "remove-tree-");
  const dir = join(root, "dir");
  await mkdir(dir);
  for (let i = 0; i < 40_000; i += 1000)
    await Promise.all(
      Array.from({ length: 1000 }, (_, n) =>
        writeFile(join(dir, `${i + n}.zip`), ""),
      ),
    );
  let ended = false;
  const removed = removeTreeNow(dir, true).finally(() => (ended = true));
  let pauses = 0;
  while (!ended) {
    const processes = execFileSync("ps", ["-axo", "stat,command"], {
      encoding: "utf8",
    }).split("\n");
    if (processes.some((p) => p.startsWith("T") && p.endsWith("-- " + dir)))
      pauses++;
    await wait(10);
  }
  await removed;
  assert.ok(pauses > 0);
  assert.equal(existsSync(dir), false);
});
