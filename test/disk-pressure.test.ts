import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { garbageCollectionConfig } from "../src/config.ts";
import {
  DECIMAL_GB,
  checkDiskPressure,
  evaluateDiskPressure,
} from "../src/disk-pressure.ts";

const defaultPressure = garbageCollectionConfig({}).diskPressure;

test("evaluateDiskPressure enforces decimal GB watermarks and pause hysteresis until >= resumeWatermarkGB", () => {
  // Exact 100 decimal GB (100e9) is normal; 1 byte below triggers immediate GC ("low").
  assert.equal(
    evaluateDiskPressure({
      availableBytes: 100 * DECIMAL_GB,
      config: defaultPressure,
      previouslyPaused: false,
    }),
    "normal",
  );
  assert.equal(
    evaluateDiskPressure({
      availableBytes: 100 * DECIMAL_GB - 1,
      config: defaultPressure,
      previouslyPaused: false,
    }),
    "low",
  );

  // Exact 10 decimal GB does not pause if not previously paused; 1 byte below pauses ("critical").
  assert.equal(
    evaluateDiskPressure({
      availableBytes: 10 * DECIMAL_GB,
      config: defaultPressure,
      previouslyPaused: false,
    }),
    "low",
  );
  assert.equal(
    evaluateDiskPressure({
      availableBytes: 10 * DECIMAL_GB - 1,
      config: defaultPressure,
      previouslyPaused: false,
    }),
    "critical",
  );

  // Once paused, remain paused between 10 GB and < 30 GB (even across restarts).
  assert.equal(
    evaluateDiskPressure({
      availableBytes: 29 * DECIMAL_GB,
      config: defaultPressure,
      previouslyPaused: true,
    }),
    "critical",
  );
  assert.equal(
    evaluateDiskPressure({
      availableBytes: 30 * DECIMAL_GB - 1,
      config: defaultPressure,
      previouslyPaused: true,
    }),
    "critical",
  );

  // At >= 30 decimal GB, pause clears; still "low" while < 100 GB.
  assert.equal(
    evaluateDiskPressure({
      availableBytes: 30 * DECIMAL_GB,
      config: defaultPressure,
      previouslyPaused: true,
    }),
    "low",
  );
});

test("checkDiskPressure inspects both archive root and local work using available bytes and ancestor fallback", async (t) => {
  const seen: string[] = [];
  const lowArchive = await checkDiskPressure({
    archiveRoot: "/mnt/archive",
    workRoot: "/var/work",
    config: defaultPressure,
    previouslyPaused: false,
    probe: async (p) => {
      seen.push(p);
      return p === "/mnt/archive" ? 80 * DECIMAL_GB : 250 * DECIMAL_GB;
    },
  });
  assert.deepEqual(seen, ["/mnt/archive", "/var/work"]);
  assert.equal(lowArchive.level, "low");
  assert.equal(lowArchive.minAvailableBytes, 80 * DECIMAL_GB);

  // Critical local work pauses even when archive root has plenty of free space.
  const criticalWork = await checkDiskPressure({
    archiveRoot: "/mnt/archive",
    workRoot: "/var/work",
    config: defaultPressure,
    previouslyPaused: false,
    probe: async (p) =>
      p === "/mnt/archive" ? 500 * DECIMAL_GB : 9 * DECIMAL_GB,
  });
  assert.equal(criticalWork.level, "critical");
  assert.equal(criticalWork.minAvailableBytes, 9 * DECIMAL_GB);

  // Real statfs probe walks up to the nearest existing ancestor if subdirs do not exist yet.
  const dir = await mkdtemp(join(tmpdir(), "disk-pressure-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const realResult = await checkDiskPressure({
    archiveRoot: join(dir, "not-yet-created", "archive"),
    workRoot: join(dir, "not-yet-created", "work"),
    config: defaultPressure,
    previouslyPaused: false,
  });
  assert.equal(realResult.volumes.length, 2);
  assert.ok(realResult.volumes[0].availableBytes > 0);
  assert.ok(realResult.volumes[1].availableBytes > 0);
  assert.ok(realResult.minAvailableBytes > 0);
});
