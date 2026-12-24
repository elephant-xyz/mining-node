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
    withBuildSpace(work, share(0.7), 0, async () => {
      events.push("first starts");
      await first.promise;
      events.push("first ends");
    }),
  ];
  while (!events.length) await wait(1);
  builds.push(
    withBuildSpace(work, share(0.6), 0, async () => {
      events.push("second runs");
    }),
  );
  await wait(20);
  // A smaller one still fits beside the first.
  await withBuildSpace(work, share(0.1), 0, async () => {
    events.push("small runs");
  });
  await assert.rejects(
    withBuildSpace(work, share(2), 0, async () => {}),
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
