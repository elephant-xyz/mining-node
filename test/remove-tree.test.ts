import assert from "node:assert/strict";
import { ChildProcess } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdir, symlink, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import test from "node:test";
import {
  removeBuildLinks,
  removeTree,
  removeTreeNow,
} from "../src/remove-tree.ts";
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

test("a slow deletion runs in bursts, unless it may not pause", async (t) => {
  const root = await tmpRoot(t, "remove-tree-");
  const dir = join(root, "dir");
  await mkdir(dir);
  const signals: unknown[] = [];
  t.mock.method(ChildProcess.prototype, "kill", (signal: NodeJS.Signals) => {
    signals.push(signal);
    return true;
  });
  t.mock.timers.enable({ apis: ["setInterval"] });
  let mayPause = true;
  const removed = removeTreeNow(dir, () => mayPause);
  const ticks = (n: number) => {
    signals.length = 0;
    for (let i = 0; i < n; i++) t.mock.timers.tick(100);
    return [...signals];
  };
  assert.deepEqual(ticks(3), ["SIGSTOP", "SIGCONT", "SIGSTOP"]);
  mayPause = false;
  assert.deepEqual(ticks(3), ["SIGCONT"]);
  await removed;
  assert.equal(existsSync(dir), false);
  mayPause = true;
  assert.deepEqual(ticks(3), []);
});

test("the folders of links that earlier releases left go, and no other file", async (t) => {
  const root = await tmpRoot(t, "remove-tree-");
  const kept = [
    "artifacts/group/1.zip",
    "publish-runs/pinal/county/group/1.zip",
    "publish-shared/04021/county/cars/a.car",
    "publish-shared/04021/county/legacy-validated/group/1.zip",
    "publish-shared/04021/group/legacy-validated/1.zip",
  ];
  const gone = [
    "publish-shared/04021/county/group/1.zip",
    "publish-shared/04021/group/group/1.zip",
  ];
  for (const path of [...kept, ...gone]) {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), "file");
  }
  await removeBuildLinks(root);
  for (const path of kept) assert.ok(existsSync(join(root, path)), path);
  for (const path of gone)
    assert.ok(!existsSync(dirname(join(root, path))), path);
  await removeBuildLinks(join(root, "missing"));
});
