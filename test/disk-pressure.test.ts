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
  // Exact 100 decimal GB (100e9) is normal; 1 byte below triggers immediate GC.
  assert.deepEqual(
    evaluateDiskPressure({
      availableBytes: 100 * DECIMAL_GB,
      config: defaultPressure,
      previouslyPaused: false,
    }),
    { level: "normal", paused: false, triggerGc: false },
  );
  assert.deepEqual(
    evaluateDiskPressure({
      availableBytes: 100 * DECIMAL_GB - 1,
      config: defaultPressure,
      previouslyPaused: false,
    }),
    { level: "low", paused: false, triggerGc: true },
  );

  // Exact 10 decimal GB does not pause if not previously paused; 1 byte below pauses.
  assert.deepEqual(
    evaluateDiskPressure({
      availableBytes: 10 * DECIMAL_GB,
      config: defaultPressure,
      previouslyPaused: false,
    }),
    { level: "low", paused: false, triggerGc: true },
  );
  assert.deepEqual(
    evaluateDiskPressure({
      availableBytes: 10 * DECIMAL_GB - 1,
      config: defaultPressure,
      previouslyPaused: false,
    }),
    { level: "critical", paused: true, triggerGc: true },
  );

  // Once paused, remain paused between 10 GB and < 30 GB (even across restarts).
  assert.deepEqual(
    evaluateDiskPressure({
      availableBytes: 29 * DECIMAL_GB,
      config: defaultPressure,
      previouslyPaused: true,
    }),
    { level: "critical", paused: true, triggerGc: true },
  );
  assert.deepEqual(
    evaluateDiskPressure({
      availableBytes: 30 * DECIMAL_GB - 1,
      config: defaultPressure,
      previouslyPaused: true,
    }),
    { level: "critical", paused: true, triggerGc: true },
  );

  // At >= 30 decimal GB, pause clears; still triggers GC while < 100 GB.
  assert.deepEqual(
    evaluateDiskPressure({
      availableBytes: 30 * DECIMAL_GB,
      config: defaultPressure,
      previouslyPaused: true,
    }),
    { level: "low", paused: false, triggerGc: true },
  );

  // Disabled diskPressure never pauses or triggers GC even if previously paused.
  assert.deepEqual(
    evaluateDiskPressure({
      availableBytes: 1 * DECIMAL_GB,
      config: { ...defaultPressure, enabled: false },
      previouslyPaused: true,
    }),
    { level: "normal", paused: false, triggerGc: false },
  );
});

test("checkDiskPressure inspects both archive root and local work using available bytes and ancestor fallback", async (t) => {
  const seen: string[] = [];
  const lowArchive = await checkDiskPressure({
    archiveRoot: "/mnt/archive",
    workRoot: "/var/work",
    config: defaultPressure,
    previouslyPaused: false,
    now: 1700000000000,
    probe: async (p) => {
      seen.push(p);
      return p === "/mnt/archive" ? 80 * DECIMAL_GB : 250 * DECIMAL_GB;
    },
  });
  assert.deepEqual(seen, ["/mnt/archive", "/var/work"]);
  assert.equal(lowArchive.level, "low");
  assert.equal(lowArchive.paused, false);
  assert.equal(lowArchive.triggerGc, true);
  assert.equal(lowArchive.minAvailableBytes, 80 * DECIMAL_GB);

  // Critical local work pauses even when archive root has plenty of free space.
  const criticalWork = await checkDiskPressure({
    archiveRoot: "/mnt/archive",
    workRoot: "/var/work",
    config: defaultPressure,
    previouslyPaused: false,
    now: 1700000300000,
    probe: async (p) =>
      p === "/mnt/archive" ? 500 * DECIMAL_GB : 9 * DECIMAL_GB,
  });
  assert.equal(criticalWork.level, "critical");
  assert.equal(criticalWork.paused, true);
  assert.equal(criticalWork.triggerGc, true);
  assert.equal(criticalWork.minAvailableBytes, 9 * DECIMAL_GB);

  // Real statfs probe walks up to the nearest existing ancestor if subdirs do not exist yet.
  const dir = await mkdtemp(join(tmpdir(), "disk-pressure-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const realResult = await checkDiskPressure({
    archiveRoot: join(dir, "not-yet-created", "archive"),
    workRoot: join(dir, "not-yet-created", "work"),
    config: defaultPressure,
    previouslyPaused: false,
    now: 1700000600000,
  });
  assert.equal(realResult.volumes.length, 2);
  assert.equal(realResult.volumes[0].resolvedPath, dir);
  assert.equal(realResult.volumes[1].resolvedPath, dir);
  assert.ok(realResult.minAvailableBytes > 0);
});
