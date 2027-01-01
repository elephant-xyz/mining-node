import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  chmod,
  link,
  mkdir,
  mkdtemp,
  readdir,
  rm,
  stat,
  symlink,
  utimes,
  writeFile,
} from "node:fs/promises";
import { dirname, join } from "node:path";
import { tmpdir } from "node:os";
import { test, type TestContext } from "node:test";
import {
  collectGarbage,
  type GarbageCollectionConfig,
  type GarbageCollectionResult,
} from "../src/garbage-files.ts";
import { readConfig } from "../src/config.ts";
import { lock, type Cli } from "../src/mortgage-publish.ts";
import { SharedPublisherCatalog } from "../src/shared-publisher-catalog.ts";
import {
  cliFlag,
  COMMIT_A,
  fakeTransformReport,
  pinalConfig,
  pinalPlan,
  setupSharedNode,
  validateOk,
  openMigratedCounty,
  pinalMeta,
  seedRecords,
} from "./shared-input-harness.ts";

const HOUR = 3_600_000;
const DAY = 86_400_000;
const NOW = Date.UTC(2026, 6, 15, 12, 0, 0);

async function putFile(
  path: string,
  content: string | Buffer,
  mtimeMs: number = NOW - HOUR,
) {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, content);
  const when = new Date(mtimeMs);
  await utimes(path, when, when);
}

async function exists(path: string) {
  return stat(path).then(
    () => true,
    () => false,
  );
}

type ConfigOverrides = {
  enabled?: boolean;
  dryRun?: boolean;
  retention?: Partial<GarbageCollectionConfig["retention"]>;
  limits?: Partial<GarbageCollectionConfig["limits"]>;
};

function baseConfig(overrides: ConfigOverrides = {}): GarbageCollectionConfig {
  return {
    enabled: overrides.enabled ?? true,
    dryRun: overrides.dryRun ?? false,
    retention: {
      abandonedScratchHours: 24,
      temporaryFilesHours: 24,
      adoptedLegacyHours: 24,
      previousCarDays: 7,
      logsDays: 14,
      cliVersions: 2,
      nodeVersions: 2,
      failedInputsDays: null,
      ...overrides.retention,
    },
    limits: {
      maxConcurrentDeletes: 4,
      batchSize: 100,
      ...overrides.limits,
    },
  };
}

const EMPTY: GarbageCollectionResult = {
  scanned: 0,
  eligible: 0,
  deleted: 0,
  bytesEligible: 0,
  bytesDeleted: 0,
  skipped: 0,
  errors: [],
};

async function tempRoot(t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), "mining-gc-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

test("returns empty stats without touching disk when disabled or root is missing", async (t) => {
  const root = await tempRoot(t);
  const disabled = await collectGarbage({
    root,
    config: baseConfig({ enabled: false }),
    now: NOW,
  });
  assert.deepEqual(disabled, EMPTY);

  const missing = await collectGarbage({
    root: join(root, "does-not-exist"),
    config: baseConfig(),
    now: NOW,
  });
  assert.deepEqual(missing, EMPTY);
});

test("deletes disposable group/ and out/hashed/ ZIPs under publish-shared and publish-runs while protecting durable files", async (t) => {
  const root = await tempRoot(t);
  const sharedWork = join(root, "publish-shared", "12031", "sales_history");
  const legacyWork = join(root, "publish-runs", "duval-fl", "mortgage");

  // Disposable targets (including a real hardlink in publish-runs/group -> validated)
  await putFile(join(sharedWork, "group", "slot-1.zip"), "1234567890");
  await putFile(join(sharedWork, "out", "hashed", "slot-1.zip"), "12345");
  await putFile(
    join(legacyWork, "validated", "2026-01-01-0001.zip"),
    "abcdef",
    NOW - 30 * DAY,
  );
  await mkdir(join(legacyWork, "group"), { recursive: true });
  await link(
    join(legacyWork, "validated", "2026-01-01-0001.zip"),
    join(legacyWork, "group", "2026-01-01-0001.zip"),
  );
  await putFile(
    join(legacyWork, "out", "hashed", "2026-01-01-0001.zip"),
    "ghij",
  );

  // Protected durable files
  const protectedPaths = [
    join(sharedWork, "catalog.sqlite"),
    join(sharedWork, "catalog.sqlite-wal"),
    join(sharedWork, "catalog.sqlite-shm"),
    join(sharedWork, "verification-scope.json"),
    join(sharedWork, "legacy-validated", "old-0001.zip"),
    join(sharedWork, "out", "duval-sales_history.car"),
    join(sharedWork, "out", "tables", "sales.parquet"),
    join(sharedWork, "out", "atlas", "counties", "FL", "duval.json"),
    join(sharedWork, "out", "pr.md"),
    join(sharedWork, "out", "hash.csv"),
    join(legacyWork, "state.json"),
    join(legacyWork, "out", "duval-mortgage.car"),
    join(legacyWork, "out", "tables", "loans.parquet"),
  ];
  for (const p of protectedPaths) await putFile(p, "keep", NOW - 30 * DAY);

  const res = await collectGarbage({
    root,
    config: baseConfig(),
    now: NOW,
  });

  // Hardlink in publish-runs/group counts as 0 bytes freed (validated/ still owns the inode).
  assert.equal(res.eligible, 4);
  assert.equal(res.deleted, 4);
  assert.equal(res.bytesEligible, 19);
  assert.equal(res.bytesDeleted, 19);
  assert.deepEqual(res.errors, []);

  assert.equal(await exists(join(sharedWork, "group", "slot-1.zip")), false);
  assert.equal(
    await exists(join(sharedWork, "out", "hashed", "slot-1.zip")),
    false,
  );
  assert.equal(
    await exists(join(legacyWork, "group", "2026-01-01-0001.zip")),
    false,
  );
  assert.equal(
    await exists(join(legacyWork, "validated", "2026-01-01-0001.zip")),
    true,
  );
  assert.equal(
    await exists(join(legacyWork, "out", "hashed", "2026-01-01-0001.zip")),
    false,
  );
  for (const p of protectedPaths) {
    assert.equal(await exists(p), true, `must protect ${p}`);
  }
});

test("dryRun reports eligible counts and bytes without mutating files or creating lockfiles", async (t) => {
  const root = await tempRoot(t);
  const work = join(root, "publish-shared", "12031", "mortgage");
  const zip = join(work, "group", "slot-1.zip");
  const hashed = join(work, "out", "hashed", "slot-1.zip");
  await putFile(zip, "1234567");
  await putFile(hashed, "890");
  const beforeEntries = (await readdir(work)).sort();

  const res = await collectGarbage({
    root,
    config: baseConfig({ dryRun: true }),
    now: NOW,
  });

  assert.equal(res.eligible, 2);
  assert.equal(res.bytesEligible, 10);
  assert.equal(res.deleted, 0);
  assert.equal(res.bytesDeleted, 0);
  assert.deepEqual(res.errors, []);
  assert.equal(await exists(zip), true);
  assert.equal(await exists(hashed), true);
  assert.deepEqual((await readdir(work)).sort(), beforeEntries);
  assert.equal(await exists(join(work, ".lock")), false);
});

test("skips active locked publisher workspaces and safely recovers stale dead-PID locks only on real sweeps", async (t) => {
  const root = await tempRoot(t);
  const activeWork = join(root, "publish-shared", "12031", "mortgage");
  const staleWork = join(root, "publish-shared", "12099", "mortgage");

  await putFile(join(activeWork, "group", "slot-1.zip"), "active-zip");
  await putFile(join(staleWork, "group", "slot-2.zip"), "stale-zip");
  // Non-existent high PID for stale lock
  await putFile(join(staleWork, ".lock"), "99999999");

  const release = await lock(activeWork);
  try {
    const dry = await collectGarbage({
      root,
      config: baseConfig({ dryRun: true }),
      now: NOW,
    });
    assert.equal(dry.eligible, 1);
    assert.equal(dry.bytesEligible, "stale-zip".length);
    assert.equal(dry.deleted, 0);
    assert.ok(dry.skipped >= 1);
    assert.deepEqual(dry.errors, []);
    // Dry run must NOT remove stale .lock
    assert.equal(await exists(join(staleWork, ".lock")), true);

    const real = await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
    });
    assert.equal(real.eligible, 1);
    assert.equal(real.deleted, 1);
    assert.equal(real.bytesDeleted, "stale-zip".length);
    assert.ok(real.skipped >= 1);
    assert.deepEqual(real.errors, []);
    assert.equal(await exists(join(activeWork, "group", "slot-1.zip")), true);
    assert.equal(await exists(join(staleWork, "group", "slot-2.zip")), false);
    assert.equal(await exists(join(staleWork, ".lock")), false);
  } finally {
    await release();
  }
});

test("deletes only abandoned .tmp, .materialize-*, and .lock.<uuid> intermediates older than temporaryFilesHours", async (t) => {
  const root = await tempRoot(t);
  const sharedWork = join(root, "publish-shared", "12031", "sales_history");
  const legacyWork = join(root, "publish-runs", "duval-fl", "mortgage");

  const oldMtime = NOW - 25 * HOUR;
  const youngMtime = NOW - 2 * HOUR;
  const futureMtime = NOW + 1 * HOUR;

  // Eligible abandoned temps
  const oldRootTmp = join(sharedWork, "verification-scope.json.tmp");
  const oldOutTmp = join(sharedWork, "out", "report.json.tmp");
  const oldMaterialize = join(
    sharedWork,
    "group",
    ".materialize-12345678-1234-1234-1234-1234567890ab",
  );
  const oldLockTmp = join(
    sharedWork,
    ".lock.12345678-1234-1234-1234-1234567890ab",
  );
  const oldLegacyOutTmp = join(legacyWork, "out", "state.tmp");
  const oldLegacyRootTmp = join(legacyWork, "failed.json.tmp");

  // Protected / too young / future / active transform
  const youngTmp = join(sharedWork, "recent.tmp");
  const futureTmp = join(sharedWork, "future.tmp");
  const sqliteWal = join(sharedWork, "catalog.sqlite-wal");

  await putFile(oldRootTmp, "aaaa", oldMtime);
  await putFile(oldOutTmp, "bbbbb", oldMtime);
  await putFile(oldMaterialize, "cccccc", oldMtime);
  await putFile(oldLockTmp, "dd", oldMtime);
  await putFile(oldLegacyOutTmp, "eee", oldMtime);
  await putFile(oldLegacyRootTmp, "ffff", oldMtime);
  await putFile(youngTmp, "young", youngMtime);
  await putFile(futureTmp, "future", futureMtime);
  await putFile(sqliteWal, "wal", oldMtime);

  // Hold transform lock on publish-runs so legacyWork root failed.json.tmp must be skipped!
  const releaseTransform = await lock(join(legacyWork, "transform"));
  try {
    const res = await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
    });

    assert.equal(res.eligible, 5);
    assert.equal(res.deleted, 5);
    assert.equal(res.bytesDeleted, 4 + 5 + 6 + 2 + 3);
    assert.deepEqual(res.errors, []);

    assert.equal(await exists(oldRootTmp), false);
    assert.equal(await exists(oldOutTmp), false);
    assert.equal(await exists(oldMaterialize), false);
    assert.equal(await exists(oldLockTmp), false);
    assert.equal(await exists(oldLegacyOutTmp), false);

    // Must still exist!
    assert.equal(await exists(oldLegacyRootTmp), true);
    assert.equal(await exists(youngTmp), true);
    assert.equal(await exists(futureTmp), true);
    assert.equal(await exists(sqliteWal), true);
  } finally {
    await releaseTransform();
  }

  // Once transform lock is released, oldLegacyRootTmp is swept!
  const res2 = await collectGarbage({
    root,
    config: baseConfig(),
    now: NOW,
  });
  assert.equal(res2.deleted, 1);
  assert.equal(res2.bytesDeleted, 4);
  assert.equal(await exists(oldLegacyRootTmp), false);
});

test("blocks symlinks, unknown/unowned paths, and protected trees such as artifacts, prepare, assembly-work, and restate", async (t) => {
  const root = await tempRoot(t);
  const external = await tempRoot(t);
  const externalSecret = join(external, "important.zip");
  const externalDir = join(external, "outside-group");
  await putFile(externalSecret, "secret-data", NOW - 30 * DAY);
  await putFile(join(externalDir, "escape.zip"), "escape-data", NOW - 30 * DAY);

  // Symlinked file inside valid group/
  const ws1 = join(root, "publish-shared", "12031", "mortgage");
  await mkdir(join(ws1, "group"), { recursive: true });
  await symlink(externalSecret, join(ws1, "group", "link.zip"));

  // Symlinked group/ directory pointing outside root
  const ws2 = join(root, "publish-shared", "12032", "mortgage");
  await mkdir(ws2, { recursive: true });
  await symlink(externalDir, join(ws2, "group"));

  // Symlinked .lock
  const ws3 = join(root, "publish-shared", "12033", "mortgage");
  await putFile(join(ws3, "group", "a.zip"), "data", NOW - 30 * DAY);
  await symlink(externalSecret, join(ws3, ".lock"));

  // Unknown/unowned workspace names
  const badFips = join(
    root,
    "publish-shared",
    "custom-dir",
    "mortgage",
    "group",
    "a.zip",
  );
  const badGroup = join(
    root,
    "publish-shared",
    "12034",
    "BadGroup",
    "group",
    "a.zip",
  );
  await putFile(badFips, "data", NOW - 30 * DAY);
  await putFile(badGroup, "data", NOW - 30 * DAY);

  // Protected trees under root
  const protectedFiles = [
    join(
      root,
      "artifacts",
      "v1",
      "12031",
      "a".repeat(40),
      "sources",
      "src",
      "s-" + "b".repeat(64) + ".zip",
    ),
    join(root, "documents", "FL", "duval", "2026", "123", "document.pdf"),
    join(
      root,
      "prepare",
      "duval",
      "mortgage",
      "2026-01-01",
      "prepared",
      "0001.zip",
    ),
    join(
      root,
      "prepare-sources",
      "duval",
      "src",
      "a".repeat(40),
      ".completed",
      "list-fetched.jsonl",
    ),
    join(
      root,
      "assembly-work",
      "12031",
      "a".repeat(40),
      "ds",
      "run1",
      "inputs.json",
    ),
    join(root, "restate-data", "restate.db.tmp"),
    join(root, "counties", "12031.sqlite"),
    join(root, "counties", "12031.sqlite-wal"),
    join(root, "counties", "backups", "12031.sqlite"),
    join(root, "unowned", "group", "keep.zip"),
  ];
  for (const p of protectedFiles) await putFile(p, "keep", NOW - 30 * DAY);

  const res = await collectGarbage({ root, config: baseConfig(), now: NOW });
  assert.equal(res.eligible, 0);
  assert.equal(res.deleted, 0);
  assert.equal(res.bytesDeleted, 0);
  assert.ok(res.skipped >= 5);
  assert.deepEqual(res.errors, []);

  assert.equal(await exists(externalSecret), true);
  assert.equal(await exists(join(externalDir, "escape.zip")), true);
  assert.equal(await exists(join(ws3, "group", "a.zip")), true);
  assert.equal(await exists(badFips), true);
  assert.equal(await exists(badGroup), true);
  for (const p of protectedFiles) {
    assert.equal(await exists(p), true, `must protect ${p}`);
  }

  // Symlinked root itself must be skipped safely
  const rootLink = join(external, "root-symlink");
  await symlink(root, rootLink);
  const linkRes = await collectGarbage({
    root: rootLink,
    config: baseConfig(),
    now: NOW,
  });
  assert.equal(linkRes.deleted, 0);
  assert.equal(linkRes.skipped, 1);
  assert.deepEqual(linkRes.errors, []);
});

test("enforces batchSize and avoids starvation across workspaces via round-robin selection", async (t) => {
  const root = await tempRoot(t);
  const bigWork = join(root, "publish-shared", "01001", "mortgage");
  const smallWork = join(root, "publish-shared", "12031", "sales_history");
  const legacyWork = join(root, "publish-runs", "duval-fl", "mortgage");

  // Big workspace has 20 disposable ZIPs; smaller ones have 2 each
  for (let i = 0; i < 20; i++) {
    await putFile(
      join(bigWork, "group", `slot-${String(i).padStart(2, "0")}.zip`),
      "12345",
      NOW - (40 - i) * HOUR,
    );
  }
  await putFile(join(smallWork, "group", "s1.zip"), "12345", NOW - 10 * HOUR);
  await putFile(join(smallWork, "group", "s2.zip"), "12345", NOW - 9 * HOUR);
  await putFile(join(legacyWork, "group", "l1.zip"), "12345", NOW - 8 * HOUR);
  await putFile(join(legacyWork, "group", "l2.zip"), "12345", NOW - 7 * HOUR);

  const res = await collectGarbage({
    root,
    config: baseConfig({
      limits: { maxConcurrentDeletes: 2, batchSize: 6 },
    }),
    now: NOW,
  });

  assert.equal(res.eligible, 24);
  assert.equal(res.bytesEligible, 24 * 5);
  assert.equal(res.deleted, 6);
  assert.equal(res.bytesDeleted, 6 * 5);
  assert.deepEqual(res.errors, []);

  // Round-robin across the 3 buckets deletes 2 from each, so smallWork and legacyWork are NOT starved!
  assert.equal((await readdir(join(bigWork, "group"))).length, 18);
  assert.equal((await readdir(join(smallWork, "group"))).length, 0);
  assert.equal((await readdir(join(legacyWork, "group"))).length, 0);
});

test("reclaims only abandoned transform-work scratch older than abandonedScratchHours while protecting active, young, and unexpected scratch", async (t) => {
  const root = await tempRoot(t);
  const commit = "a".repeat(40);
  const base = join(
    root,
    "transform-work",
    "12031",
    commit,
    "sales",
    "tx_sales",
  );
  const uuid1 = "11111111-1111-1111-1111-111111111111";
  const uuid2 = "22222222-2222-2222-2222-222222222222";
  const uuid3 = "33333333-3333-3333-3333-333333333333";
  const uuid4 = "44444444-4444-4444-4444-444444444444";
  const archiveId = "s-" + "b".repeat(64);

  const oldMtime = NOW - 30 * HOUR;
  const youngMtime = NOW - 1 * HOUR;

  // 1. Abandoned attempt (stale lock + old files)
  const abandonedDir = join(base, `${archiveId}-${uuid1}`);
  await putFile(join(abandonedDir, "input.zip"), "123456", oldMtime);
  await putFile(join(abandonedDir, "output.zip"), "7890", oldMtime);
  await putFile(join(abandonedDir, "validate.csv"), "ab", oldMtime);
  // A restarted container can reuse the former worker PID.
  await putFile(join(abandonedDir, ".lock"), String(process.pid), oldMtime);
  await utimes(abandonedDir, new Date(oldMtime), new Date(oldMtime));

  // 2. Young attempt (old input.zip but young output.zip)
  const youngDir = join(base, `${archiveId}-${uuid2}`);
  await putFile(join(youngDir, "input.zip"), "1234", oldMtime);
  await putFile(join(youngDir, "output.zip"), "5678", youngMtime);

  // 3. Active locked attempt (even with old mtimes!)
  const activeDir = join(base, `${archiveId}-${uuid3}`);
  await putFile(join(activeDir, "input.zip"), "active", oldMtime);
  const releaseActive = await lock(activeDir);

  // 4. Unexpected/unowned file inside attempt
  const unsafeDir = join(base, `${archiveId}-${uuid4}`);
  await putFile(join(unsafeDir, "input.zip"), "123", oldMtime);
  await putFile(join(unsafeDir, "operator-notes.txt"), "keep", oldMtime);
  await utimes(unsafeDir, new Date(oldMtime), new Date(oldMtime));

  try {
    const res = await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
    });

    assert.equal(res.eligible, 1);
    assert.equal(res.deleted, 1);
    assert.equal(res.bytesEligible, 12);
    assert.equal(res.bytesDeleted, 12);
    assert.ok(res.skipped >= 2);
    assert.deepEqual(res.errors, []);

    assert.equal(await exists(abandonedDir), false);
    assert.equal(await exists(youngDir), true);
    assert.equal(await exists(activeDir), true);
    assert.equal(await exists(unsafeDir), true);
  } finally {
    await releaseActive();
  }
});

test("deletes only old rotated mining-node logs under root/logs while preserving active, young, unknown, and symlinked logs", async (t) => {
  const root = await tempRoot(t);
  const external = await tempRoot(t);
  const logsDir = join(root, "logs");
  const oldMtime = NOW - 20 * DAY;
  const youngMtime = NOW - 3 * DAY;

  const eligibleLogs = [
    join(logsDir, "xyz.elephant.miner.node.log.1"),
    join(logsDir, "xyz.elephant.miner.restate.log.2026-06-01.gz"),
    join(logsDir, "xyz.elephant.miner.proxy.us-east.log.0.bz2"),
  ];
  for (const p of eligibleLogs) await putFile(p, "oldlog", oldMtime);

  const keptLogs = [
    join(logsDir, "xyz.elephant.miner.node.log"), // active unrotated
    join(logsDir, "xyz.elephant.miner.restate.log"), // active unrotated
    join(logsDir, "xyz.elephant.miner.node.log.0.gz"), // too young
    join(logsDir, "other-service.log.1.gz"), // unowned
  ];
  await putFile(keptLogs[0], "active", oldMtime);
  await putFile(keptLogs[1], "active", oldMtime);
  await putFile(keptLogs[2], "recent", youngMtime);
  await putFile(keptLogs[3], "unowned", oldMtime);

  const extLog = join(external, "outside.log");
  await putFile(extLog, "secret", oldMtime);
  await symlink(extLog, join(logsDir, "xyz.elephant.miner.node.log.9.gz"));

  const res = await collectGarbage({
    root,
    config: baseConfig(),
    now: NOW,
  });

  assert.equal(res.eligible, 3);
  assert.equal(res.deleted, 3);
  assert.equal(res.bytesDeleted, 3 * "oldlog".length);
  assert.ok(res.skipped >= 4);
  assert.deepEqual(res.errors, []);

  for (const p of eligibleLogs) assert.equal(await exists(p), false);
  for (const p of keptLogs) assert.equal(await exists(p), true);
  assert.equal(await exists(extLog), true);
});

test("prunes old CLI cache versions beyond cliVersions while retaining newest versions, their archives, and skipping anomalies", async (t) => {
  const root = await tempRoot(t);
  const cliDir = join(root, "publish", ".elephant-cli");
  const h1 = "1".repeat(64);
  const h2 = "2".repeat(64);
  const h3 = "3".repeat(64);
  const h4 = "4".repeat(64);
  const hOrphan = "5".repeat(64);
  const oldMtime = NOW - 30 * HOUR;
  const youngMtime = NOW - 1 * HOUR;

  // Versions: 2.2.0, 2.9.0, 2.10.0, 2.11.0 (note 2.10.0 > 2.9.0 numerically!)
  const v220 = join(cliDir, `2.2.0-${h1}`);
  const a220 = join(cliDir, `${h1}.tar.gz`);
  const v290 = join(cliDir, `2.9.0-${h2}`);
  const a290 = join(cliDir, `${h2}.tar.gz`);
  const v2100 = join(cliDir, `2.10.0-${h3}`);
  const a2100 = join(cliDir, `${h3}.tar.gz`);
  const v2110 = join(cliDir, `2.11.0-${h4}`);
  const a2110 = join(cliDir, `${h4}.tar.gz`);

  // Abandoned temp & old orphan archive vs young orphan archive & unknown file
  const oldStageTmp = join(
    cliDir,
    `2.11.0-${h4}.12345678-1234-1234-1234-1234567890ab`,
  );
  const oldOrphanArchive = join(cliDir, `${hOrphan}.tar.gz`);
  const unknownFile = join(cliDir, "README.txt");

  for (const p of [v220, a220, v290, a290, v2100, a2100, v2110, a2110]) {
    await putFile(p, "cli-bytes", youngMtime);
  }
  await putFile(oldStageTmp, "tmp", oldMtime);
  await putFile(oldOrphanArchive, "orphan", oldMtime);
  await putFile(unknownFile, "keep", oldMtime);

  const res = await collectGarbage({
    root,
    config: baseConfig(),
    now: NOW,
  });

  // Should delete: 2.2.0 + its tar.gz, 2.9.0 + its tar.gz, oldStageTmp, oldOrphanArchive = 6 files
  assert.equal(res.eligible, 6);
  assert.equal(res.deleted, 6);
  assert.deepEqual(res.errors, []);

  assert.equal(await exists(v220), false);
  assert.equal(await exists(a220), false);
  assert.equal(await exists(v290), false);
  assert.equal(await exists(a290), false);
  assert.equal(await exists(oldStageTmp), false);
  assert.equal(await exists(oldOrphanArchive), false);

  // Retained newest 2 (2.10.0 and 2.11.0) + their archives + unknown file
  assert.equal(await exists(v2100), true);
  assert.equal(await exists(a2100), true);
  assert.equal(await exists(v2110), true);
  assert.equal(await exists(a2110), true);
  assert.equal(await exists(unknownFile), true);

  // Even with cliVersions: 0, newest 2 (2.11.0 + 2.10.0) stay protected so
  // in-flight/resumed publishes pinning the prior CLI never lose their binary.
  const resZero = await collectGarbage({
    root,
    config: baseConfig({ retention: { cliVersions: 0 } }),
    now: NOW,
  });
  assert.equal(resZero.deleted, 0);
  assert.equal(await exists(v2110), true);
  assert.equal(await exists(a2110), true);
  assert.equal(await exists(v2100), true);
  assert.equal(await exists(a2100), true);
  assert.ok(resZero.skipped >= 2);
});

test("prunes old node release versions under root/releases while protecting current, pending, staged upgrades, rollback dependency, and unsafe dirs", async (t) => {
  const root = await tempRoot(t);
  const releases = join(root, "releases");
  const oldMtime = NOW - 30 * HOUR;

  async function makeRelease(name: string) {
    await putFile(join(releases, name, "src", "app.ts"), "app-code", oldMtime);
    await putFile(
      join(releases, name, "package.json"),
      JSON.stringify({ version: name }),
      oldMtime,
    );
    // Real npm ci --omit=dev releases contain internal node_modules/.bin symlinks.
    await putFile(
      join(releases, name, "node_modules", "yaml", "bin.mjs"),
      "#!/usr/bin/env node\n",
      oldMtime,
    );
    await mkdir(join(releases, name, "node_modules", ".bin"), {
      recursive: true,
    });
    await symlink(
      "../yaml/bin.mjs",
      join(releases, name, "node_modules", ".bin", "yaml"),
    );
  }

  for (const v of ["0.1.10", "0.1.11", "0.1.12", "0.1.13", "0.1.14"]) {
    await makeRelease(v);
  }
  const bins = join(releases, "0.1.10", "node_modules", ".bin");
  const outside = join(root, "do-not-delete");
  await putFile(outside, "keep", oldMtime);
  await symlink(outside, join(bins, "external"));
  await putFile(join(releases, "current"), "0.1.13\n", oldMtime);
  // Unowned non-semver dir & abandoned .install-* dir
  await putFile(join(releases, "custom-backup", "note.txt"), "keep", oldMtime);
  const oldInstall = join(releases, ".install-abcdef");
  await putFile(join(oldInstall, "partial.zip"), "part", oldMtime);
  await utimes(oldInstall, new Date(oldMtime), new Date(oldMtime));

  // nodeVersions: 2 -> keep current (0.1.13) + rollback (0.1.12) + newer staged (0.1.14)
  // evict 0.1.10, 0.1.11, and oldInstall = 3 units!
  const res = await collectGarbage({
    root,
    config: baseConfig(),
    now: NOW,
  });

  assert.equal(res.eligible, 3);
  assert.equal(res.deleted, 3);
  assert.deepEqual(res.errors, []);

  assert.equal(await exists(outside), true);
  assert.equal(await exists(join(releases, "0.1.10")), false);
  assert.equal(await exists(join(releases, "0.1.11")), false);
  assert.equal(await exists(oldInstall), false);

  assert.equal(await exists(join(releases, "0.1.12")), true); // rollback
  assert.equal(await exists(join(releases, "0.1.13")), true); // current
  assert.equal(await exists(join(releases, "0.1.14")), true); // staged > current
  assert.equal(await exists(join(releases, "custom-backup")), true); // unowned
  assert.equal(await exists(join(releases, "current")), true);

  // Even with nodeVersions: 1, rollback (0.1.12) MUST be protected (skipped)!
  const resOne = await collectGarbage({
    root,
    config: baseConfig({ retention: { nodeVersions: 1 } }),
    now: NOW,
  });
  assert.equal(resOne.deleted, 0);
  assert.ok(resOne.skipped >= 1);
  assert.equal(await exists(join(releases, "0.1.12")), true);

  // Without a valid `current` file, releases/ must be skipped entirely
  const unsafeRoot = await tempRoot(t);
  await putFile(
    join(unsafeRoot, "releases", "0.1.1", "src", "app.ts"),
    "x",
    oldMtime,
  );
  await putFile(
    join(unsafeRoot, "releases", "0.1.1", "package.json"),
    "{}",
    oldMtime,
  );
  const unsafeRes = await collectGarbage({
    root: unsafeRoot,
    config: baseConfig(),
    now: NOW,
  });
  assert.equal(unsafeRes.deleted, 0);
  assert.ok(unsafeRes.skipped >= 1);
  assert.equal(await exists(join(unsafeRoot, "releases", "0.1.1")), true);
});

test("avoids starvation across all GC categories, protects CLI anomalies and symlinked releases, and validates config", async (t) => {
  const root = await tempRoot(t);
  const external = await tempRoot(t);
  const oldMtime = NOW - 30 * DAY;

  // Populate 5 distinct categories
  const sharedWork = join(root, "publish-shared", "12031", "mortgage");
  for (let i = 0; i < 10; i++) {
    await putFile(join(sharedWork, "group", `s-${i}.zip`), "1234", oldMtime);
  }
  const legacyWork = join(root, "publish-runs", "duval-fl", "mortgage");
  for (let i = 0; i < 5; i++) {
    await putFile(join(legacyWork, "group", `l-${i}.zip`), "1234", oldMtime);
  }
  const txAttempt = join(
    root,
    "transform-work",
    "12031",
    "a".repeat(40),
    "ds",
    "tx",
    `s-${"b".repeat(64)}-11111111-1111-1111-1111-111111111111`,
  );
  await putFile(join(txAttempt, "input.zip"), "1234", oldMtime);
  await utimes(txAttempt, new Date(oldMtime), new Date(oldMtime));

  const oldLog = join(root, "logs", "xyz.elephant.miner.node.log.1.gz");
  await putFile(oldLog, "1234", oldMtime);

  // CLI cache with duplicate-version anomaly (must skip both) + genuinely old version (evict)
  const cliDir = join(root, ".elephant-cli");
  const hDup1 = "a".repeat(64);
  const hDup2 = "b".repeat(64);
  const hOld = "c".repeat(64);
  const hMid = "e".repeat(64);
  const hNew = "d".repeat(64);
  await putFile(join(cliDir, `2.3.0-${hDup1}`), "d1", oldMtime);
  await putFile(join(cliDir, `2.3.0-${hDup2}`), "d2", oldMtime);
  await putFile(join(cliDir, `${hDup1}.tar.gz`), "a1", oldMtime);
  await putFile(join(cliDir, `2.2.0-${hOld}`), "old", oldMtime);
  await putFile(join(cliDir, `2.4.0-${hMid}`), "mid", oldMtime);
  await putFile(join(cliDir, `2.5.0-${hNew}`), "new", oldMtime);

  // Releases: 0.1.10 (eligible), 0.1.11 (pending -> protected!), 0.1.12 (rollback), 0.1.13 (current)
  // Include a symlink inside 0.1.10 pointing to external file to verify rm unlinks without following.
  const releases = join(root, "releases");
  for (const v of ["0.1.10", "0.1.11", "0.1.12", "0.1.13"]) {
    await putFile(join(releases, v, "src", "app.ts"), "app", oldMtime);
    await putFile(join(releases, v, "package.json"), "{}", oldMtime);
  }
  const extFile = join(external, "keep.txt");
  await putFile(extFile, "secret", oldMtime);
  await symlink(extFile, join(releases, "0.1.10", "link-to-ext"));
  await putFile(join(releases, "current"), "0.1.13", oldMtime);
  await putFile(join(releases, "pending"), "0.1.11", oldMtime);

  // batchSize: 6 across 6 categories -> 1 deleted from EVERY category!
  const res = await collectGarbage({
    root,
    config: baseConfig({
      retention: { cliVersions: 1 },
      limits: { maxConcurrentDeletes: 3, batchSize: 6 },
    }),
    now: NOW,
  });

  assert.equal(res.deleted, 6);
  assert.deepEqual(res.errors, []);
  // All 6 categories made progress!
  assert.equal((await readdir(join(sharedWork, "group"))).length, 9);
  assert.equal((await readdir(join(legacyWork, "group"))).length, 4);
  assert.equal(await exists(txAttempt), false);
  assert.equal(await exists(oldLog), false);
  assert.equal(await exists(join(cliDir, `2.2.0-${hOld}`)), false);
  assert.equal(await exists(join(releases, "0.1.10")), false);

  // Anomalies, pending release, and external symlink target all protected!
  assert.equal(await exists(join(cliDir, `2.3.0-${hDup1}`)), true);
  assert.equal(await exists(join(cliDir, `2.3.0-${hDup2}`)), true);
  assert.equal(await exists(join(cliDir, `${hDup1}.tar.gz`)), true);
  assert.equal(await exists(join(releases, "0.1.11")), true);
  assert.equal(await exists(extFile), true);

  // Config validation rejects invalid limits/clock
  await assert.rejects(
    collectGarbage({
      root,
      config: baseConfig({
        limits: { maxConcurrentDeletes: 0, batchSize: 10 },
      }),
      now: NOW,
    }),
    /maxConcurrentDeletes/,
  );
  await assert.rejects(
    collectGarbage({ root, config: baseConfig(), now: Number.NaN }),
    /clock/,
  );
  await assert.rejects(
    collectGarbage({
      root,
      config: baseConfig({ retention: { abandonedScratchHours: 0 } }),
      now: NOW,
    }),
    /abandonedScratchHours/,
  );
  await assert.rejects(
    collectGarbage({
      root,
      config: baseConfig({ retention: { temporaryFilesHours: 0 } }),
      now: NOW,
    }),
    /temporaryFilesHours/,
  );
  await assert.rejects(
    collectGarbage({
      root,
      config: baseConfig({ retention: { adoptedLegacyHours: 0 } }),
      now: NOW,
    }),
    /adoptedLegacyHours/,
  );
});

test("garbage collection leaves the files of a running transform alone", async (t) => {
  const root = await tempRoot(t);
  const plan = pinalPlan(COMMIT_A);
  const gcResults: GarbageCollectionResult[] = [];
  let activeInputZip = "";
  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "validate") return validateOk();
    const transform = cliFlag(args, "--transform");
    if (transform === "tax") {
      activeInputZip = cliFlag(args, "--input-zip");
      // Far enough in the future for an abandoned folder to be deleted.
      gcResults.push(
        await collectGarbage({
          root,
          config: baseConfig({ retention: { abandonedScratchHours: 1 } }),
          now: Date.now() + 100 * HOUR,
        }),
      );
      assert.equal(await exists(activeInputZip), true);
    }
    await writeFile(cliFlag(args, "--output-zip"), `tx:${transform}`);
    return fakeTransformReport(pinalMeta(transform, env));
  };
  const { c, h, runtime } = await setupSharedNode(
    root,
    "pinal",
    pinalConfig(join(root, "unused.csv")),
    cli,
  );
  t.after(() => runtime.close());
  const db = openMigratedCounty(t, root, plan);
  await seedRecords(root, db, plan, ["P-1"]);

  await h.invoke("RecordFeeder", plan.fips, "run", { c, plan });

  assert.equal(gcResults.length, 1);
  assert.equal(gcResults[0].deleted, 0);
  assert.ok(gcResults[0].skipped >= 1);
  assert.deepEqual(gcResults[0].errors, []);
  assert.equal(await exists(activeInputZip), false);
});

test("garbage collection protects an active lock-free transform even when swept through a symlinked root alias", async (t) => {
  const outer = await tempRoot(t);
  const physicalRoot = join(outer, "real-root");
  const aliasedRoot = join(outer, "alias-root");
  await mkdir(physicalRoot, { recursive: true });
  await symlink(physicalRoot, aliasedRoot);
  const plan = pinalPlan(COMMIT_A);
  const gcResults: GarbageCollectionResult[] = [];
  let activeInputZip = "";
  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "validate") return validateOk();
    const transform = cliFlag(args, "--transform");
    if (transform === "tax") {
      activeInputZip = cliFlag(args, "--input-zip");
      assert.equal(await exists(join(dirname(activeInputZip), ".lock")), false);
      for (const sweepRoot of [physicalRoot, aliasedRoot]) {
        gcResults.push(
          await collectGarbage({
            root: sweepRoot,
            config: baseConfig({ retention: { abandonedScratchHours: 1 } }),
            now: Date.now() + 100 * HOUR,
          }),
        );
      }
      assert.equal(await exists(activeInputZip), true);
    }
    await writeFile(cliFlag(args, "--output-zip"), `tx:${transform}`);
    return fakeTransformReport(pinalMeta(transform, env));
  };
  const { c, h, runtime } = await setupSharedNode(
    aliasedRoot,
    "pinal",
    pinalConfig(join(aliasedRoot, "unused.csv")),
    cli,
  );
  t.after(() => runtime.close());
  const db = openMigratedCounty(t, aliasedRoot, plan);
  await seedRecords(aliasedRoot, db, plan, ["P-1"]);

  await h.invoke("RecordFeeder", plan.fips, "drain", { c, plan });

  assert.equal(gcResults.length, 2);
  for (const res of gcResults) {
    assert.equal(res.deleted, 0);
    assert.ok(res.skipped >= 1);
    assert.deepEqual(res.errors, []);
  }
  assert.equal(await exists(activeInputZip), false);
});

test("only the supervised installation can reclaim sibling logs and retired releases next to data", async (t) => {
  const install = await tempRoot(t);
  const root = join(install, "data");
  const releases = join(install, "releases");
  const log = join(install, "logs", "xyz.elephant.miner.node.log.3.gz");
  await mkdir(root);
  await putFile(log, "old log", NOW - 21 * DAY);
  await putFile(join(releases, "current"), "0.1.3");
  for (const version of ["0.1.1", "0.1.2", "0.1.3"]) {
    await putFile(join(releases, version, "src", "app.ts"), "app");
    await putFile(
      join(releases, version, "package.json"),
      JSON.stringify({ version }),
    );
  }
  const args = { root, now: NOW, config: baseConfig() };
  const original = process.env.MINING_RELEASES;
  t.after(() => {
    if (original === undefined) delete process.env.MINING_RELEASES;
    else process.env.MINING_RELEASES = original;
  });
  process.env.MINING_RELEASES = join(install, "unrelated");
  assert.equal((await collectGarbage(args)).deleted, 0);
  process.env.MINING_RELEASES = releases;
  const result = await collectGarbage(args);
  assert.deepEqual(result.errors, []);
  assert.equal(result.deleted, 2);
  assert.equal(await exists(log), false);
  assert.equal(await exists(join(releases, "0.1.1")), false);
  assert.equal(await exists(join(releases, "0.1.2")), true);
});

test("CAR recovery scratch expires under the publisher lock without touching confirmed or pending roots", async (t) => {
  const root = await tempRoot(t);
  const work = join(root, "publish-shared", "04021", "county");
  const cars = join(work, "cars");
  const id = "12345678-1234-1234-1234-1234567890ab";
  const expired = [
    `.download-${id}.car`,
    `.tmp-${id}.car`,
    `.tmp-${id}.car.zst`,
    `.validate-${id}.csv`,
    `.retired-${id}.tmp`,
    ".tmp63TIq5",
  ];
  const keep = [
    "root.car",
    "pending.car",
    ".retired.json",
    ".unrecognized.tmp",
    ".tmp-notes",
  ];
  for (const name of [...expired, ...keep])
    await putFile(join(cars, name), "content", NOW - HOUR);
  const args = { root, config: baseConfig(), now: NOW };
  const release = await lock(work);
  try {
    assert.equal((await collectGarbage(args)).deleted, 0);
  } finally {
    await release();
  }
  const result = await collectGarbage(args);
  assert.equal(result.deleted, expired.length);
  assert.deepEqual((await readdir(cars)).sort(), keep.sort());
});

test("a resumed mortgage publisher can still use a journaled CLI path after restart", async (t) => {
  const root = await tempRoot(t);
  await mkdir(join(root, "publish", "duval"), { recursive: true });
  const cli = join(root, "publish", ".elephant-cli");
  const exe = (n: number) => join(cli, `2.${n}.0-${String(n).repeat(64)}`);
  for (const n of [3, 4, 5]) await putFile(exe(n), "binary", NOW - 30 * DAY);
  await collectGarbage({ root, config: baseConfig(), now: NOW });
  assert.ok(await exists(exe(3)));
});

test("evicts rejected release without displacing last known-good rollback and isolates scan permission errors", async (t) => {
  const root = await tempRoot(t);
  const oldMtime = NOW - 30 * DAY;

  // Rejected release 1.0.7 must be evicted while preserving last good 1.0.5 + current 1.0.9.
  const releases = join(root, "releases");
  for (const v of ["1.0.5", "1.0.7", "1.0.9"]) {
    await putFile(join(releases, v, "src", "app.ts"), "app", oldMtime);
    await putFile(join(releases, v, "package.json"), "{}", oldMtime);
  }
  await putFile(join(releases, "current"), "1.0.9", oldMtime);
  await putFile(join(releases, "rejected"), "1.0.7", oldMtime);

  // Unreadable work dir (000), unreadable group/ (000), and non-searchable group/ (600)
  // must not abort sibling counties or other categories.
  const badWorkDir = join(root, "publish-shared", "12030", "mortgage");
  const badGroup = join(root, "publish-shared", "12031", "mortgage", "group");
  const noSearchGroup = join(
    root,
    "publish-shared",
    "12033",
    "mortgage",
    "group",
  );
  const goodZip = join(
    root,
    "publish-shared",
    "12032",
    "mortgage",
    "group",
    "ok.zip",
  );
  await putFile(join(badWorkDir, "group", "blocked.zip"), "nope", oldMtime);
  await putFile(join(badGroup, "hidden.zip"), "nope", oldMtime);
  await putFile(join(noSearchGroup, "unstatable.zip"), "nope", oldMtime);
  await putFile(goodZip, "1234", oldMtime);
  await chmod(badWorkDir, 0o000);
  await chmod(badGroup, 0o000);
  await chmod(noSearchGroup, 0o600);
  try {
    const res = await collectGarbage({ root, config: baseConfig(), now: NOW });

    assert.equal(await exists(join(releases, "1.0.7")), false);
    assert.equal(await exists(join(releases, "1.0.5")), true);
    assert.equal(await exists(join(releases, "1.0.9")), true);
    assert.equal(await exists(join(releases, "rejected")), true);
    assert.equal(await exists(goodZip), false);
    assert.equal(res.deleted, 2);
    if (process.getuid?.() !== 0) {
      assert.equal(res.errors.length, 2);
      assert.ok(res.errors.every((e) => e.startsWith("scan ")));
      assert.ok(res.skipped >= 2);
    }
  } finally {
    await chmod(badWorkDir, 0o700).catch(() => {});
    await chmod(badGroup, 0o700).catch(() => {});
    await chmod(noSearchGroup, 0o700).catch(() => {});
  }
});

const sha256 = (data: string | Buffer) =>
  createHash("sha256").update(data).digest("hex");

async function setTreeMtime(dir: string, mtimeMs: number) {
  const when = new Date(mtimeMs);
  for (const entry of await readdir(dir, { withFileTypes: true })) {
    const full = join(dir, entry.name);
    if (entry.isDirectory()) await setTreeMtime(full, mtimeMs);
    else if (entry.isFile()) await utimes(full, when, when);
  }
  await utimes(dir, when, when);
}

async function seedAdoptedPublishRuns(o: {
  root: string;
  fips: string;
  entry: string;
  group: string;
  records: Record<string, string>;
  adoptedAt: number;
  mtimeMs: number;
  sourceWorkDir?: string;
  published?: string[];
  compacted?: boolean;
}) {
  const legacyWork = join(o.root, "publish-runs", o.entry, o.group);
  const sharedWork = join(o.root, "publish-shared", o.fips, o.group);
  const legacyRecords: Record<string, { sha256: string; bytes: number }> = {};

  await putFile(
    join(legacyWork, "state.json"),
    JSON.stringify({ cids: ["bafyold"], published: o.published ?? [] }),
    o.mtimeMs,
  );
  await putFile(join(legacyWork, "out", "county.car"), "car-data", o.mtimeMs);
  await mkdir(join(legacyWork, "group"), { recursive: true });
  await mkdir(join(legacyWork, "transform"), { recursive: true });

  for (const [name, body] of Object.entries(o.records)) {
    const validatedPath = join(legacyWork, "validated", name);
    await putFile(validatedPath, body, o.mtimeMs);
    await link(validatedPath, join(legacyWork, "group", name));
    if (!o.compacted) {
      await putFile(
        join(sharedWork, "legacy-validated", name),
        body,
        o.mtimeMs,
      );
    }
    legacyRecords[name] = {
      sha256: sha256(body),
      bytes: Buffer.byteLength(body),
    };
  }
  await setTreeMtime(legacyWork, o.mtimeMs);

  const catalog = (await SharedPublisherCatalog.open(sharedWork, {
    createIfMissing: true,
  }))!;
  try {
    const last = o.compacted
      ? {
          cid: "bafycompacted",
          snapshotHash: "snap-1",
          slotCount: Object.keys(o.records).length,
          publishedAt: o.adoptedAt,
        }
      : undefined;
    await catalog.saveLegacyAdoption({
      adoption: {
        checked: true,
        adopted: {
          sourceWorkDir: o.sourceWorkDir ?? legacyWork,
          recordCount: Object.keys(o.records).length,
          adoptedAt: o.adoptedAt,
        },
      },
      legacyRecords,
      publishedLegacyNames:
        o.published ?? (o.compacted ? Object.keys(o.records) : []),
      last,
    });
    if (o.compacted && last) {
      const builds = catalog.carBuilds(
        JSON.stringify(["elephant-xyz/atlas", `${o.fips}~${o.group}`, ["id"]]),
      );
      await builds.record(last.cid, last.snapshotHash, true);
      await builds.finish(last);
    }
  } finally {
    await catalog.close();
  }
  return { legacyWork, sharedWork };
}

const noLegacy = async () => ({});

test("sweeps verified adopted publish-runs directory past grace period, respects dryRun/disabled/overrides without creating WAL/lock sidecars, and removes empty parent", async (t) => {
  const root = await tempRoot(t);
  const oldMtime = NOW - 30 * HOUR;
  const { legacyWork, sharedWork } = await seedAdoptedPublishRuns({
    root,
    fips: "12031",
    entry: "duval",
    group: "mortgage",
    records: {
      "2026-01-01-0001.zip": "zip-one-bytes",
      "2026-01-01-0002.zip": "zip-two-bytes",
    },
    adoptedAt: oldMtime,
    mtimeMs: oldMtime,
  });

  const beforeSharedEntries = (await readdir(sharedWork)).sort();

  // Disabled does nothing.
  const disabled = await collectGarbage({
    root,
    config: baseConfig({ enabled: false }),
    now: NOW,
    loadCounties: noLegacy,
  });
  assert.deepEqual(disabled, EMPTY);
  assert.equal(await exists(legacyWork), true);

  // dryRun reports 1 eligible dir without deleting or creating lock/WAL/SHM sidecars.
  const dry = await collectGarbage({
    root,
    config: baseConfig({ dryRun: true }),
    now: NOW,
    loadCounties: noLegacy,
  });
  assert.equal(dry.eligible, 1);
  assert.equal(dry.deleted, 0);
  assert.ok(dry.bytesEligible > 0);
  assert.equal(dry.bytesDeleted, 0);
  assert.deepEqual(dry.errors, []);
  assert.equal(await exists(legacyWork), true);
  assert.deepEqual((await readdir(sharedWork)).sort(), beforeSharedEntries);

  // Explicit opt-out (adoptedLegacyHours: null) retains adopted legacy directories indefinitely
  // (only disposable group/ hardlinks may be swept; state.json and validated/ stay intact).
  await collectGarbage({
    root,
    config: baseConfig({ retention: { adoptedLegacyHours: null } }),
    now: NOW + 30 * DAY,
    loadCounties: noLegacy,
  });
  assert.equal(await exists(join(legacyWork, "state.json")), true);
  assert.equal(
    await exists(join(legacyWork, "validated", "2026-01-01-0001.zip")),
    true,
  );

  // Explicit override (adoptedLegacyHours: 48) keeps a 30h-old adopted legacy directory.
  await setTreeMtime(legacyWork, oldMtime);
  const longerGrace = await collectGarbage({
    root,
    config: baseConfig({ retention: { adoptedLegacyHours: 48 } }),
    now: NOW,
    loadCounties: noLegacy,
  });
  assert.equal(longerGrace.deleted, 0);
  assert.equal(await exists(join(legacyWork, "state.json")), true);

  // Real sweep removes the entire adopted publish-runs/<entry>/<group> and empty parent.
  const res = await collectGarbage({
    root,
    config: baseConfig(),
    now: NOW,
    loadCounties: noLegacy,
  });
  assert.equal(res.eligible, 1);
  assert.equal(res.deleted, 1);
  assert.equal(res.bytesDeleted, dry.bytesEligible);
  assert.deepEqual(res.errors, []);
  assert.equal(await exists(legacyWork), false);
  assert.equal(await exists(join(root, "publish-runs", "duval")), false);
  assert.equal(await exists(join(sharedWork, "catalog.sqlite")), true);
  assert.equal(
    await exists(join(sharedWork, "legacy-validated", "2026-01-01-0001.zip")),
    true,
  );
  assert.equal(
    await exists(join(sharedWork, "legacy-validated", "2026-01-01-0002.zip")),
    true,
  );
});

function legacyCountiesConfig(
  counties: Record<string, Record<string, unknown>>,
) {
  return readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/archive" },
      counties,
    }),
  ).counties;
}

test("never deletes adopted publish-runs when config is omitted, legacy county is configured, adoption is incomplete/corrupted, locked, young, symlinked, or raced via loadCounties", async (t) => {
  const oldMtime = NOW - 30 * HOUR;

  // 1. Omitted loadCounties fails closed.
  {
    const root = await tempRoot(t);
    const { legacyWork } = await seedAdoptedPublishRuns({
      root,
      fips: "12031",
      entry: "duval",
      group: "mortgage",
      records: { "2026-01-01-0001.zip": "zip1" },
      adoptedAt: oldMtime,
      mtimeMs: oldMtime,
    });
    await collectGarbage({ root, config: baseConfig(), now: NOW });
    assert.equal(
      await exists(join(legacyWork, "validated", "2026-01-01-0001.zip")),
      true,
    );
    assert.equal(await exists(join(legacyWork, "state.json")), true);
  }

  // 2. Configured legacy county (enabled OR disabled, by entry name OR resolved FIPS+group) protects it.
  {
    const root = await tempRoot(t);
    const { legacyWork } = await seedAdoptedPublishRuns({
      root,
      fips: "12031",
      entry: "duval",
      group: "mortgage",
      records: { "2026-01-01-0001.zip": "zip1" },
      adoptedAt: oldMtime,
      mtimeMs: oldMtime,
    });
    const disabledByName = legacyCountiesConfig({
      duval: {
        enabled: false,
        owner: "studio",
        state: "FL",
        site: "clerk",
        hosts: ["clerk.example"],
        prepare: {
          source: "clerk.example",
        },
      },
    });
    await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
      loadCounties: async () => disabledByName,
    });
    assert.equal(await exists(join(legacyWork, "state.json")), true);

    const enabledByFipsAlias = legacyCountiesConfig({
      "duval-rollback": {
        enabled: true,
        owner: "studio",
        state: "FL",
        fips: "12031",
        site: "clerk",
        hosts: ["clerk.example"],
        backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
        prepare: {
          source: "clerk.example",
        },
      },
    });
    await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
      loadCounties: async () => enabledByFipsAlias,
    });
    assert.equal(await exists(join(legacyWork, "state.json")), true);
  }

  // 3. Same-length SHA-256 mismatch, size mismatch, or missing legacy-validated file (uncompacted) blocks deletion.
  {
    const root = await tempRoot(t);
    const { legacyWork, sharedWork } = await seedAdoptedPublishRuns({
      root,
      fips: "12031",
      entry: "duval",
      group: "mortgage",
      records: { "2026-01-01-0001.zip": "zip-one-bytes" },
      adoptedAt: oldMtime,
      mtimeMs: oldMtime,
    });
    // Same byte length (13 bytes) but corrupted content -> delete-time SHA-256 check MUST block!
    await writeFile(
      join(sharedWork, "legacy-validated", "2026-01-01-0001.zip"),
      "CORRUPT-BYTES",
    );
    const corruptRes = await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
      loadCounties: noLegacy,
    });
    assert.equal(corruptRes.deleted, 0);
    assert.equal(await exists(join(legacyWork, "state.json")), true);

    await writeFile(
      join(sharedWork, "legacy-validated", "2026-01-01-0001.zip"),
      "short",
    );
    await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
      loadCounties: noLegacy,
    });
    assert.equal(await exists(join(legacyWork, "state.json")), true);

    await rm(join(sharedWork, "legacy-validated", "2026-01-01-0001.zip"));
    await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
      loadCounties: noLegacy,
    });
    assert.equal(await exists(join(legacyWork, "state.json")), true);
  }

  // 4. Extra un-adopted validated ZIP in publish-runs blocks deletion.
  {
    const root = await tempRoot(t);
    const { legacyWork } = await seedAdoptedPublishRuns({
      root,
      fips: "12031",
      entry: "duval",
      group: "mortgage",
      records: { "2026-01-01-0001.zip": "zip1" },
      adoptedAt: oldMtime,
      mtimeMs: oldMtime,
    });
    await putFile(
      join(legacyWork, "validated", "2026-01-02-0001.zip"),
      "unadopted",
      oldMtime,
    );
    await setTreeMtime(legacyWork, oldMtime);
    await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
      loadCounties: noLegacy,
    });
    assert.equal(
      await exists(join(legacyWork, "validated", "2026-01-02-0001.zip")),
      true,
    );
  }

  // 5. Within adoptedLegacyHours grace period (young adoptedAt OR young file mtime) blocks deletion.
  {
    const root = await tempRoot(t);
    const { legacyWork: youngAdoption } = await seedAdoptedPublishRuns({
      root,
      fips: "12031",
      entry: "duval",
      group: "mortgage",
      records: { "2026-01-01-0001.zip": "zip1" },
      adoptedAt: NOW - 2 * HOUR,
      mtimeMs: oldMtime,
    });
    const { legacyWork: youngFile } = await seedAdoptedPublishRuns({
      root,
      fips: "12099",
      entry: "palm-beach",
      group: "mortgage",
      records: { "2026-01-01-0001.zip": "zip2" },
      adoptedAt: oldMtime,
      mtimeMs: NOW - 2 * HOUR,
    });
    await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
      loadCounties: noLegacy,
    });
    assert.equal(await exists(join(youngAdoption, "state.json")), true);
    assert.equal(await exists(join(youngFile, "state.json")), true);
  }

  // 6. Active locks on shared dir, legacy dir, or legacy transform dir block deletion.
  {
    const root = await tempRoot(t);
    const { legacyWork, sharedWork } = await seedAdoptedPublishRuns({
      root,
      fips: "12031",
      entry: "duval",
      group: "mortgage",
      records: { "2026-01-01-0001.zip": "zip1" },
      adoptedAt: oldMtime,
      mtimeMs: oldMtime,
    });
    for (const lockTarget of [
      sharedWork,
      legacyWork,
      join(legacyWork, "transform"),
    ]) {
      const release = await lock(lockTarget);
      try {
        await collectGarbage({
          root,
          config: baseConfig(),
          now: NOW,
          loadCounties: noLegacy,
        });
        assert.equal(
          await exists(join(legacyWork, "state.json")),
          true,
          `lock on ${lockTarget} must protect legacy dir`,
        );
      } finally {
        await release();
      }
    }
  }

  // 7. Symlinks inside legacy dir or escaping sourceWorkDir block deletion.
  {
    const root = await tempRoot(t);
    const outside = await tempRoot(t);
    const secret = join(outside, "secret.txt");
    await putFile(secret, "secret", oldMtime);

    const { legacyWork } = await seedAdoptedPublishRuns({
      root,
      fips: "12031",
      entry: "duval",
      group: "mortgage",
      records: { "2026-01-01-0001.zip": "zip1" },
      adoptedAt: oldMtime,
      mtimeMs: oldMtime,
    });
    await symlink(secret, join(legacyWork, "out", "evil-link"));
    await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
      loadCounties: noLegacy,
    });
    assert.equal(await exists(join(legacyWork, "state.json")), true);
    assert.equal(await exists(secret), true);

    const { legacyWork: escaped } = await seedAdoptedPublishRuns({
      root,
      fips: "12099",
      entry: "palm-beach",
      group: "mortgage",
      records: { "2026-01-01-0001.zip": "zip2" },
      adoptedAt: oldMtime,
      mtimeMs: oldMtime,
      sourceWorkDir: `${root}/publish-runs/../publish-runs/palm-beach/mortgage`,
    });
    await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
      loadCounties: noLegacy,
    });
    assert.equal(await exists(join(escaped, "state.json")), true);
  }

  // 8. TOCTOU: loadCounties re-checks config under locks right before rm and aborts if legacy county reappears.
  {
    const root = await tempRoot(t);
    const { legacyWork } = await seedAdoptedPublishRuns({
      root,
      fips: "12031",
      entry: "duval",
      group: "mortgage",
      records: { "2026-01-01-0001.zip": "zip1" },
      adoptedAt: oldMtime,
      mtimeMs: oldMtime,
    });
    let calls = 0;
    const activeLegacy = legacyCountiesConfig({
      duval: {
        enabled: true,
        owner: "studio",
        state: "FL",
        site: "clerk",
        hosts: ["clerk.example"],
        backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
        prepare: { source: "clerk.example" },
      },
    });
    const res = await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
      loadCounties: async () => (++calls === 1 ? {} : activeLegacy),
    });
    assert.equal(calls, 2);
    assert.equal(res.deleted, 0);
    assert.equal(await exists(join(legacyWork, "state.json")), true);
  }
});

test("cleans adopted publish-runs after legacy-validated compaction and matches relative data/ sourceWorkDir", async (t) => {
  const oldMtime = NOW - 30 * HOUR;

  // Compacted legacy records (legacy-validated/ retired via car_builds.compacted = 1)
  const install = await tempRoot(t);
  const root = join(install, "data");
  await mkdir(root, { recursive: true });
  const { legacyWork } = await seedAdoptedPublishRuns({
    root,
    fips: "12031",
    entry: "duval",
    group: "mortgage",
    records: { "2026-01-01-0001.zip": "compacted-zip" },
    adoptedAt: oldMtime,
    mtimeMs: oldMtime,
    sourceWorkDir: "data/publish-runs/duval/mortgage",
    compacted: true,
  });
  const sharedWork = join(root, "publish-shared", "12031", "mortgage");

  // The CAR has the only other copy: while it is damaged, or cannot be read,
  // nothing goes.
  const asked: string[][] = [];
  const sweep = (carIntact?: () => Promise<boolean>) =>
    collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
      loadCounties: noLegacy,
      carIntact:
        carIntact &&
        ((...args) => {
          asked.push(args);
          return carIntact();
        }),
    });
  const bad = [undefined, async () => false, () => Promise.reject(Error("io"))];
  for (const carIntact of bad) {
    await sweep(carIntact);
    assert.equal(
      await exists(join(legacyWork, "validated", "2026-01-01-0001.zip")),
      true,
    );
    await setTreeMtime(legacyWork, oldMtime);
  }
  const res = await sweep(async () => true);
  assert.deepEqual(asked, Array(3).fill([sharedWork, "bafycompacted"]));
  assert.equal(res.deleted, 1);
  assert.deepEqual(res.errors, []);
  assert.equal(await exists(legacyWork), false);

  // Uncompacted build (car_builds.compacted = 0) with missing legacy-validated MUST NOT delete.
  const root2 = await tempRoot(t);
  const { legacyWork: uncompactedWork, sharedWork: uncompactedShared } =
    await seedAdoptedPublishRuns({
      root: root2,
      fips: "12031",
      entry: "duval",
      group: "mortgage",
      records: { "2026-01-01-0001.zip": "uncompacted-zip" },
      adoptedAt: oldMtime,
      mtimeMs: oldMtime,
      published: ["2026-01-01-0001.zip"],
    });
  await rm(join(uncompactedShared, "legacy-validated", "2026-01-01-0001.zip"));
  const catalog = (await SharedPublisherCatalog.open(uncompactedShared))!;
  try {
    const builds = catalog.carBuilds(
      JSON.stringify(["elephant-xyz/atlas", "12031~mortgage", ["id"]]),
    );
    await builds.record("bafyopen", "snap-open", true);
  } finally {
    await catalog.close();
  }
  const res2 = await collectGarbage({
    root: root2,
    config: baseConfig(),
    now: NOW,
    loadCounties: noLegacy,
  });
  assert.equal(await exists(join(uncompactedWork, "state.json")), true);
  assert.equal(res2.errors.length, 0);
});

test("cleans adopted publish-runs once a merged CAR replaced their copies, not before", async (t) => {
  const oldMtime = NOW - 30 * HOUR;
  const collect = async (merged: boolean) => {
    const root = await tempRoot(t);
    const name = "2026-01-01-0001.zip";
    const { legacyWork, sharedWork } = await seedAdoptedPublishRuns({
      root,
      fips: "12031",
      entry: "duval",
      group: "mortgage",
      records: { [name]: "in-the-car" },
      adoptedAt: oldMtime,
      mtimeMs: oldMtime,
      published: merged ? [name] : [],
    });
    const catalog = (await SharedPublisherCatalog.open(sharedWork))!;
    try {
      const car = { cid: "bafynewest", records: 1, atlasCid: null };
      catalog.carBuilds(undefined);
      await catalog.commitNewestCar(
        car,
        { snapshotHash: "snap", slotCount: 1, changedCount: 0 },
        NOW,
      );
    } finally {
      await catalog.close();
    }
    await rm(join(sharedWork, "legacy-validated", name));
    const res = await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
      loadCounties: noLegacy,
      carIntact: async (work, cid) =>
        work === sharedWork && cid === "bafynewest",
    });
    assert.deepEqual(res.errors, []);
    return exists(legacyWork);
  };
  assert.equal(await collect(true), false);
  assert.equal(await collect(false), true);
});

async function seedAdoptedMortgagePublish(o: {
  root: string;
  fips: string;
  entry: string;
  loans: Record<string, string>;
  erroredLoans?: Record<string, string>;
  adoptedAt: number;
  mtimeMs: number;
  sourceWorkDir?: string;
}) {
  const legacyWork = join(o.root, "publish", o.entry);
  const sharedWork = join(o.root, "publish-shared", o.fips, "mortgage");
  const legacyRecords: Record<string, { sha256: string; bytes: number }> = {};
  const loanStates: Record<string, { input: string; error?: string }> = {};

  for (const [key, body] of Object.entries(o.loans)) {
    await putFile(
      join(legacyWork, "loans", key, "transformed.zip"),
      body,
      o.mtimeMs,
    );
    await putFile(
      join(sharedWork, "legacy-validated", `${key}.zip`),
      body,
      o.mtimeMs,
    );
    legacyRecords[`${key}.zip`] = {
      sha256: sha256(body),
      bytes: Buffer.byteLength(body),
    };
    loanStates[key] = { input: "in-1" };
  }
  for (const [key, body] of Object.entries(o.erroredLoans ?? {})) {
    await putFile(
      join(legacyWork, "loans", key, "transformed.zip"),
      body,
      o.mtimeMs,
    );
    loanStates[key] = { input: "in-err", error: "bad pdf" };
  }
  await putFile(
    join(legacyWork, "state.json"),
    JSON.stringify({ loans: loanStates }),
    o.mtimeMs,
  );
  await putFile(
    join(legacyWork, "last.json"),
    JSON.stringify({ cid: "bafymortgage", keys: Object.keys(o.loans) }),
    o.mtimeMs,
  );
  await setTreeMtime(legacyWork, o.mtimeMs);

  const catalog = (await SharedPublisherCatalog.open(sharedWork, {
    createIfMissing: true,
  }))!;
  try {
    await catalog.saveLegacyAdoption({
      adoption: {
        checked: true,
        adopted: {
          sourceWorkDir: o.sourceWorkDir ?? legacyWork,
          recordCount: Object.keys(o.loans).length,
          adoptedAt: o.adoptedAt,
        },
      },
      legacyRecords,
      publishedLegacyNames: Object.keys(o.loans).map((k) => `${k}.zip`),
    });
  } finally {
    await catalog.close();
  }
  return { legacyWork, sharedWork };
}

test("sweeps verified adopted mortgage publish/<entry> while protecting sibling CLI cache, un-adopted loans, active legacy config, and corrupt state", async (t) => {
  const root = await tempRoot(t);
  const oldMtime = NOW - 30 * HOUR;

  // Adopted mortgage publish dir + sibling .elephant-cli cache
  const { legacyWork, sharedWork } = await seedAdoptedMortgagePublish({
    root,
    fips: "12031",
    entry: "duval",
    loans: { "loan-1": "mortgage-zip-1" },
    erroredLoans: { "loan-err": "partial" },
    adoptedAt: oldMtime,
    mtimeMs: oldMtime,
  });
  const cliBin = join(
    root,
    "publish",
    ".elephant-cli",
    `2.11.0-${"a".repeat(64)}`,
  );
  await putFile(cliBin, "binary", oldMtime);

  // Un-adopted mortgage dir must stay untouched
  const unadopted = join(root, "publish", "orange");
  await putFile(join(unadopted, "last.json"), "{}", oldMtime);
  await setTreeMtime(unadopted, oldMtime);

  // Active legacy config protects publish/duval
  const activeLegacy = legacyCountiesConfig({
    duval: {
      enabled: false,
      owner: "studio",
      state: "FL",
      site: "acclaim",
      hosts: ["or.duvalclerk.com"],
      docTypes: ["MTG"],
      packagePath: "/tmp/duval.zip",
      sha256: "a".repeat(64),
    },
  });
  await collectGarbage({
    root,
    config: baseConfig(),
    now: NOW,
    loadCounties: async () => activeLegacy,
  });
  assert.equal(await exists(legacyWork), true);

  // Extra un-adopted non-error loan zip protects publish/duval
  const extraLoan = join(legacyWork, "loans", "loan-2", "transformed.zip");
  await putFile(extraLoan, "unadopted-loan", oldMtime);
  await setTreeMtime(legacyWork, oldMtime);
  await collectGarbage({
    root,
    config: baseConfig(),
    now: NOW,
    loadCounties: noLegacy,
  });
  assert.equal(await exists(extraLoan), true);
  await rm(join(legacyWork, "loans", "loan-2"), { recursive: true });
  await setTreeMtime(legacyWork, oldMtime);

  // Corrupt state.json protects publish/duval
  const statePath = join(legacyWork, "state.json");
  const goodState = JSON.stringify({
    loans: {
      "loan-1": { input: "in-1" },
      "loan-err": { input: "in-err", error: "bad pdf" },
    },
  });
  await putFile(statePath, "{not-json", oldMtime);
  await setTreeMtime(legacyWork, oldMtime);
  await collectGarbage({
    root,
    config: baseConfig(),
    now: NOW,
    loadCounties: noLegacy,
  });
  assert.equal(await exists(legacyWork), true);
  await putFile(statePath, goodState, oldMtime);
  await setTreeMtime(legacyWork, oldMtime);

  // Once clean & unconfigured, publish/duval is swept while publish/, .elephant-cli, orange, and shared catalog remain.
  const res = await collectGarbage({
    root,
    config: baseConfig(),
    now: NOW,
    loadCounties: noLegacy,
  });
  assert.equal(res.deleted, 1);
  assert.deepEqual(res.errors, []);
  assert.equal(await exists(legacyWork), false);
  assert.equal(await exists(join(root, "publish")), true);
  assert.equal(await exists(cliBin), true);
  assert.equal(await exists(unadopted), true);
  assert.equal(
    await exists(join(sharedWork, "legacy-validated", "loan-1.zip")),
    true,
  );
});

test("sweeps adopted prepare/<entry>/<group> once all prepared ZIPs are transformed and adopted, even after publish-runs is already gone", async (t) => {
  const root = await tempRoot(t);
  const oldMtime = NOW - 30 * HOUR;

  // 1. Both publish-runs and prepare present; all prepared ZIPs are in legacy_records.
  const { legacyWork } = await seedAdoptedPublishRuns({
    root,
    fips: "12031",
    entry: "duval",
    group: "mortgage",
    records: { "2026-01-01-0001.zip": "validated-1" },
    adoptedAt: oldMtime,
    mtimeMs: oldMtime,
  });
  const prepareDuval = join(root, "prepare", "duval", "mortgage");
  await putFile(
    join(prepareDuval, "2026-01-01", "prepared", "0001.zip"),
    "raw-1",
    oldMtime,
  );
  await putFile(
    join(prepareDuval, ".completed", "list-fetched.jsonl"),
    '{"id":"1"}\n',
    oldMtime,
  );
  await putFile(join(prepareDuval, ".workflows", "wf.zip"), "wf", oldMtime);
  await setTreeMtime(prepareDuval, oldMtime);

  // 2. publish-runs already removed earlier; prepare still present with 0 ZIPs (all cleaned up).
  const { legacyWork: leeRuns } = await seedAdoptedPublishRuns({
    root,
    fips: "12071",
    entry: "lee",
    group: "county",
    records: { "2026-01-01-0001.zip": "validated-lee" },
    adoptedAt: oldMtime,
    mtimeMs: oldMtime,
  });
  await rm(leeRuns, { recursive: true, force: true });
  const prepareLee = join(root, "prepare", "lee", "county");
  await putFile(
    join(prepareLee, ".completed", "list-fetched.jsonl"),
    '{"id":"lee"}\n',
    oldMtime,
  );
  await setTreeMtime(prepareLee, oldMtime);

  const res = await collectGarbage({
    root,
    config: baseConfig(),
    now: NOW,
    loadCounties: noLegacy,
  });
  // Deletes: publish-runs/duval/mortgage, prepare/duval/mortgage, prepare/lee/county
  assert.equal(res.deleted, 3);
  assert.deepEqual(res.errors, []);
  assert.equal(await exists(legacyWork), false);
  assert.equal(await exists(prepareDuval), false);
  assert.equal(await exists(join(root, "prepare", "duval")), false);
  assert.equal(await exists(prepareLee), false);
});

test("never deletes prepare/<entry>/<group> with untransformed/failed/staged ZIPs, un-migrated state, active config, or locks", async (t) => {
  const root = await tempRoot(t);
  const oldMtime = NOW - 30 * HOUR;

  // 1. Adopted publish-runs, but prepare has an untransformed/failed ZIP not in legacy_records.
  await seedAdoptedPublishRuns({
    root,
    fips: "12031",
    entry: "duval",
    group: "mortgage",
    records: { "2026-01-01-0001.zip": "validated-1" },
    adoptedAt: oldMtime,
    mtimeMs: oldMtime,
  });
  const prepareDuval = join(root, "prepare", "duval", "mortgage");
  await putFile(
    join(prepareDuval, "2026-01-01", "prepared", "0001.zip"),
    "raw-1",
    oldMtime,
  );
  await putFile(
    join(prepareDuval, "2026-01-01", "prepared", "0002.zip"),
    "raw-untransformed",
    oldMtime,
  );
  await setTreeMtime(prepareDuval, oldMtime);

  // 2. Adopted publish-runs, but prepare has a staged ZIP under records/.
  await seedAdoptedPublishRuns({
    root,
    fips: "12071",
    entry: "lee",
    group: "mortgage",
    records: { "2026-01-01-0001.zip": "validated-lee" },
    adoptedAt: oldMtime,
    mtimeMs: oldMtime,
  });
  const prepareLee = join(root, "prepare", "lee", "mortgage");
  await putFile(
    join(prepareLee, "2026-01-01", "records", "0002.zip"),
    "staged",
    oldMtime,
  );
  await setTreeMtime(prepareLee, oldMtime);

  // 3. Un-migrated prepare dir with 0 ZIPs (only .completed/list-fetched.jsonl) -> must NOT delete!
  const prepareOrange = join(root, "prepare", "orange", "mortgage");
  await putFile(
    join(prepareOrange, ".completed", "list-fetched.jsonl"),
    '{"id":"keep"}\n',
    oldMtime,
  );
  await setTreeMtime(prepareOrange, oldMtime);

  // 4. Locked prepare dir -> must NOT delete!
  await seedAdoptedPublishRuns({
    root,
    fips: "12086",
    entry: "miami-dade",
    group: "mortgage",
    records: { "2026-01-01-0001.zip": "validated-md" },
    adoptedAt: oldMtime,
    mtimeMs: oldMtime,
  });
  const prepareMiami = join(root, "prepare", "miami-dade", "mortgage");
  await putFile(
    join(prepareMiami, "2026-01-01", "prepared", "0001.zip"),
    "raw-md",
    oldMtime,
  );
  await setTreeMtime(prepareMiami, oldMtime);

  const release = await lock(prepareMiami);
  try {
    await collectGarbage({
      root,
      config: baseConfig(),
      now: NOW,
      loadCounties: noLegacy,
    });
    assert.equal(
      await exists(join(prepareDuval, "2026-01-01", "prepared", "0002.zip")),
      true,
    );
    assert.equal(
      await exists(join(prepareLee, "2026-01-01", "records", "0002.zip")),
      true,
    );
    assert.equal(
      await exists(join(prepareOrange, ".completed", "list-fetched.jsonl")),
      true,
    );
    assert.equal(
      await exists(join(prepareMiami, "2026-01-01", "prepared", "0001.zip")),
      true,
    );
  } finally {
    await release();
  }
});
