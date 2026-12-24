import assert from "node:assert/strict";
import { mkdtemp, rm, statfs } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { withBuildSpace } from "../src/build-space.ts";

test("a build waits for space that other builds reserve, and fails at once if it cannot fit without them", async (t) => {
  const work = await mkdtemp(join(tmpdir(), "build-space-"));
  t.after(() => rm(work, { recursive: true, force: true }));
  const { bavail, bsize } = await statfs(work);
  const share = (part: number) => Math.floor(bavail * bsize * part);
  const events: string[] = [];
  const first = Promise.withResolvers<void>();
  const builds = [
    withBuildSpace(work, share(0.7), { reserveGB: 0 }, async () => {
      events.push("first starts");
      await first.promise;
      events.push("first ends");
    }),
  ];
  while (!events.length) await wait(1);
  builds.push(
    withBuildSpace(work, share(0.6), { reserveGB: 0 }, async () => {
      events.push("second runs");
    }),
  );
  await wait(20);
  // A smaller one still fits beside the first.
  await withBuildSpace(work, share(0.1), { reserveGB: 0 }, async () => {
    events.push("small runs");
  });
  await assert.rejects(
    withBuildSpace(work, share(2), { reserveGB: 0 }, async () => {}),
    /Insufficient disk space/,
  );
  first.resolve();
  await Promise.all(builds);
  assert.deepEqual(events, [
    "first starts",
    "small runs",
    "first ends",
    "second runs",
  ]);
});

test("an attempt that ends while it waits for space never builds", async (t) => {
  const work = await mkdtemp(join(tmpdir(), "build-space-"));
  t.after(() => rm(work, { recursive: true, force: true }));
  const { bavail, bsize } = await statfs(work);
  const bytes = Math.floor(bavail * bsize * 0.6);
  const attempt = new AbortController();
  await withBuildSpace(work, bytes, { reserveGB: 0 }, async () => {
    const waiting = withBuildSpace(
      work,
      bytes,
      { reserveGB: 0, signal: attempt.signal },
      async () => assert.fail("built"),
    );
    setTimeout(() => attempt.abort(), 20);
    await assert.rejects(waiting, { name: "AbortError" });
  });
  // Neither does one that ended just before the space was free.
  await assert.rejects(
    withBuildSpace(work, 0, { signal: attempt.signal }, async () =>
      assert.fail("built"),
    ),
    { name: "AbortError" },
  );
});
