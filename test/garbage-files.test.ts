import assert from "node:assert/strict";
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
import { lock, type Cli } from "../src/mortgage-publish.ts";
import {
  cliFlag,
  COMMIT_A,
  drainAll,
  fakeTransformReport,
  handleFakeFetch,
  pinalConfig,
  pinalPlan,
  pinAndAdvance,
  setupSharedNode,
  toCliPlanReport,
  validateOk,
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
});

test("transformWorker locks its transform-work scratch so concurrent collectGarbage never deletes active transform files", async (t) => {
  const root = await tempRoot(t);
  const list = join(root, "pinal.csv");
  await writeFile(list, "parcel\nP1\n");

  const plan = pinalPlan(COMMIT_A);
  const gcResults: GarbageCollectionResult[] = [];
  let activeInputZip = "";

  const cli: Cli = async (args, _timeout, env) => {
    if (args[0] === "prepare" && args.includes("--plan")) {
      return { ok: true, report: toCliPlanReport(plan) };
    }
    if (args[0] === "prepare" && args[1] === "fetch") {
      return handleFakeFetch(args, (row) => `raw:${row}`);
    }
    if (args[0] === "transform") {
      const inputZip = cliFlag(args, "--input-zip");
      const outputZip = cliFlag(args, "--output-zip");
      const transform = cliFlag(args, "--transform");
      if (!gcResults.length) {
        activeInputZip = inputZip;
        // Run GC far in the future so abandonedScratchHours would otherwise expire this dir!
        gcResults.push(
          await collectGarbage({
            root,
            config: baseConfig({ retention: { abandonedScratchHours: 1 } }),
            now: Date.now() + 100 * HOUR,
          }),
        );
        assert.equal(
          await exists(inputZip),
          true,
          "active transform input.zip must survive concurrent GC",
        );
      }
      await writeFile(outputZip, `tx:${transform}`);
      const group =
        transform === "county"
          ? "County"
          : transform === "tax"
            ? "Tax"
            : "Sales History";
      return fakeTransformReport({
        transform,
        dataset: "parcel_detail",
        dataGroup: group,
        state: "AZ",
        county: "Pinal",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF,
      });
    }
    if (args[0] === "validate") return validateOk();
    throw new Error("Unexpected CLI command: " + args.join(" "));
  };

  const { c, h, runtime } = await setupSharedNode(
    root,
    "pinal",
    pinalConfig(list),
    cli,
  );
  t.after(() => runtime.close());

  await pinAndAdvance(h, c);
  await drainAll(h);

  assert.equal(gcResults.length, 1);
  assert.equal(gcResults[0].deleted, 0);
  assert.ok(gcResults[0].skipped >= 1);
  assert.deepEqual(gcResults[0].errors, []);
  // After transform finishes, its own finally block removes the scratch dir cleanly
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
    `.validate-${id}.csv`,
    `.retired-${id}.tmp`,
  ];
  const keep = [
    "root.car",
    "pending.car",
    ".retired.json",
    ".unrecognized.tmp",
  ];
  for (const name of [...expired, ...keep])
    await putFile(join(cars, name), "content", NOW - 48 * HOUR);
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
