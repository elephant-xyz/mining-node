import assert from "node:assert/strict";
import { mkdtemp, open, rm } from "node:fs/promises";
import { isBuiltin } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { Worker } from "node:worker_threads";
import {
  createSharedSync,
  startSyncThread,
  syncFile,
} from "../src/shared-sync.ts";

test("files that wait while a sync runs share the next one, and a failure stays in its round", async () => {
  const rounds: { fds: number[]; gate: PromiseWithResolvers<void> }[] = [];
  const sync = createSharedSync((fds) => {
    const gate = Promise.withResolvers<void>();
    rounds.push({ fds, gate });
    return gate.promise;
  });
  const done: number[] = [];
  const start = (fd: number) => sync(fd).then(() => void done.push(fd));

  const first = start(1);
  const second = [start(2), start(3)];
  assert.deepEqual(
    rounds.map((round) => round.fds),
    [[1]],
  );
  rounds[0].gate.resolve();
  await first;
  // They came too late for the first round.
  assert.deepEqual(done, [1]);
  assert.deepEqual(rounds[1].fds, [2, 3]);

  const third = start(4);
  rounds[1].gate.reject(Error("disk"));
  for (const waiting of second) await assert.rejects(waiting, /disk/);
  rounds[2].gate.resolve();
  await third;
  assert.deepEqual(done, [1, 4]);

  const fresh = start(5);
  rounds[3].gate.resolve();
  await fresh;
});

test(
  "the sync thread syncs files and folders, reports a bad one and goes on",
  { skip: !isBuiltin("node:ffi") && "no node:ffi" },
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), "shared-sync-"));
    t.after(() => rm(dir, { recursive: true }));
    const syncAll = startSyncThread();
    await using file = await open(join(dir, "a"), "w");
    await using folder = await open(dir, "r");
    await file.write("a");
    await syncAll([file.fd, folder.fd]);
    await assert.rejects(syncAll([file.fd, 1_000_000]), { code: "EBADF" });
    await syncAll([folder.fd]);
  },
);

test(
  "a disk error or a thread that stops fails its round, and later files are synced one by one",
  { skip: !isBuiltin("node:ffi") && "no node:ffi" },
  async (t) => {
    const { platform } = process;
    Object.defineProperty(process, "platform", { value: "darwin" });
    t.after(() =>
      Object.defineProperty(process, "platform", { value: platform }),
    );
    const own: string[] = [];
    const file = (fd: number) =>
      ({ fd, sync: async () => void own.push("synced") }) as never;
    await assert.rejects(syncFile(file(1_000_000)), {
      code: "EBADF",
      errorKind: "dependency_unavailable",
    });
    assert.deepEqual(own, []);

    const emit = t.mock.method(
      Worker.prototype,
      "postMessage",
      function (this: Worker) {
        void this.terminate();
      },
    );
    t.mock.method(console, "warn", () => {});
    await assert.rejects(syncFile(file(1)), {
      errorKind: "dependency_unavailable",
    });
    emit.mock.restore();
    assert.deepEqual(own, []);
    await syncFile(file(1));
    assert.deepEqual(own, ["synced"]);
  },
);
