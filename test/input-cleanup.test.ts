import assert from "node:assert/strict";
import fs, { existsSync } from "node:fs";
import {
  chmod,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rename,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { createArtifactStore } from "../src/artifact-store.ts";
import {
  assembledArtifactKey,
  inputArchive,
  sourceArchiveKey,
  sourceArtifactKey,
  transformArtifactKey,
  transformConsumerId,
  type ClaimCleanupResult,
  type InputArchiveStatus,
  type StorageArchiveRef,
} from "../src/input-state.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import {} from "../src/publication-handoff.ts";
import { readConfig } from "../src/config.ts";
import { openCountyDb } from "../src/county-db.ts";
import { publications, records } from "../src/county-schema.ts";
import { canonicalCounty } from "../src/fips.ts";
import { start } from "../src/main.ts";
import {
  elephantCli,
  type AtlasClient,
  type Cli,
  type CountyPage,
} from "../src/mortgage-publish.ts";
import { sharedPublisherKey } from "../src/shared-publisher.ts";
import {
  COMMIT_A,
  COMMIT_B,
  cliFlag,
  countyRows,
  markCountyMigrated,
  outcome,
  type Answer,
  createRuntimeHarness,
  fakeTransformReport,
  handleFakeFetch,
  pacing,
  pinalConfig,
  pinalPlan,
  setupSharedNode,
  sha256,
  startRestate,
  validateOk,
  type ServiceDef,
} from "./shared-input-harness.ts";

test("filesystem deleteInputArchive deletes only exact verified source/assembled keys, handles already-missing, and rejects transform/legacy/malformed/tampered/symlink targets", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "cleanup-store-fs-"));
  const storageRoot = join(root, "storage");
  const staging = join(root, "staging");
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(staging, { recursive: true });

  const store = createArtifactStore({
    provider: "filesystem",
    root: storageRoot,
  });

  const srcFile = join(staging, "src.zip");
  const asmFile = join(staging, "asm.zip");
  const txFile = join(staging, "tx.zip");
  const revBFile = join(staging, "revb.zip");
  await writeFile(srcFile, Buffer.from("PK\x03\x04source-input-1"));
  await writeFile(asmFile, Buffer.from("PK\x03\x04assembled-input-1"));
  await writeFile(txFile, Buffer.from("PK\x03\x04validated-output-1"));
  await writeFile(revBFile, Buffer.from("PK\x03\x04other-revision-1"));

  const srcParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "list-1",
    recordIndex: 1,
  };
  const asmParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    datasetId: "parcel_enriched",
    runId: "asm-1",
    recordKey: "parcel-100",
  };
  const srcCommitted = await store.putSourceArchive(srcParams, srcFile);
  const asmCommitted = await store.putAssembledArchive(asmParams, asmFile);
  const revBCommitted = await store.putSourceArchive(
    { ...srcParams, configCommit: COMMIT_B },
    revBFile,
  );
  const txParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    datasetId: "parcel_detail",
    transformId: "county",
    publicationGroup: "County",
    inputArchiveId: srcCommitted.archive.location
      .split("/")
      .at(-1)!
      .replace(/\.zip$/, ""),
  };
  const txCommitted = await store.putTransformOutput(txParams, txFile);

  const legacyPath = join(storageRoot, "documents", "AZ", "pinal", "doc.pdf");
  await mkdir(dirname(legacyPath), { recursive: true });
  await writeFile(legacyPath, Buffer.from("%PDF-1.4\n%%EOF"));

  // Rejects transform outputs, legacy keys, prefixes, malformed keys, and mismatched refs.
  await assert.rejects(
    store.deleteInputArchive(
      txCommitted.archive,
      transformArtifactKey(txParams),
    ),
    /input artifact key|refus|invalid/i,
  );
  assert.equal(
    existsSync(join(storageRoot, txCommitted.archive.location)),
    true,
  );

  await assert.rejects(
    store.deleteInputArchive(
      {
        kind: "storage",
        location: "documents/AZ/pinal/doc.pdf",
        sha256: srcCommitted.archive.sha256,
        bytes: 14,
      },
      "documents/AZ/pinal/doc.pdf",
    ),
    /input artifact key|invalid/i,
  );
  assert.equal(existsSync(legacyPath), true);

  await assert.rejects(
    store.deleteInputArchive(
      {
        ...srcCommitted.archive,
        location: `artifacts/v1/04021/${COMMIT_A}/sources/assessor/`,
      },
      `artifacts/v1/04021/${COMMIT_A}/sources/assessor/`,
    ),
    /input artifact key|invalid/i,
  );

  await assert.rejects(
    store.deleteInputArchive(
      srcCommitted.archive,
      sourceArtifactKey({ ...srcParams, configCommit: COMMIT_B }),
    ),
    /mismatch/i,
  );

  await assert.rejects(
    store.deleteInputArchive(
      {
        kind: "local",
        location: srcFile,
      } as unknown as StorageArchiveRef,
      sourceArtifactKey(srcParams),
    ),
    /storage|invalid/i,
  );
  assert.equal(existsSync(srcFile), true);

  // Rejects integrity mismatch (tampered bytes) without deleting.
  const srcStoredPath = join(storageRoot, srcCommitted.archive.location);
  const originalSrc = await readFile(srcStoredPath);
  await writeFile(srcStoredPath, Buffer.from("PK\x03\x04tampered-input"));
  await assert.rejects(
    store.deleteInputArchive(
      srcCommitted.archive,
      sourceArtifactKey(srcParams),
    ),
    /integrity|mismatch/i,
  );
  assert.equal(existsSync(srcStoredPath), true);
  await writeFile(srcStoredPath, originalSrc);

  // Deletes exact owned source archive, then handles already-missing idempotently.
  const del1 = await store.deleteInputArchive(
    srcCommitted.archive,
    sourceArtifactKey(srcParams),
  );
  assert.deepEqual(del1, { alreadyMissing: false });
  assert.equal(existsSync(srcStoredPath), false);

  const del2 = await store.deleteInputArchive(
    srcCommitted.archive,
    sourceArtifactKey(srcParams),
  );
  assert.deepEqual(del2, { alreadyMissing: true });

  // Deletes exact owned assembled archive.
  const delAsm = await store.deleteInputArchive(
    asmCommitted.archive,
    assembledArtifactKey(asmParams),
  );
  assert.deepEqual(delAsm, { alreadyMissing: false });
  assert.equal(
    existsSync(join(storageRoot, asmCommitted.archive.location)),
    false,
  );

  // Unrelated revision, transform output, and legacy document remain untouched.
  assert.equal(
    existsSync(join(storageRoot, revBCommitted.archive.location)),
    true,
  );
  assert.equal(
    existsSync(join(storageRoot, txCommitted.archive.location)),
    true,
  );
  assert.equal(existsSync(legacyPath), true);

  // Rejects symlink replacement at target key without unlinking target or link.
  const outsideFile = join(root, "outside.zip");
  await writeFile(outsideFile, originalSrc);
  await symlink(outsideFile, srcStoredPath);
  await assert.rejects(
    store.deleteInputArchive(
      srcCommitted.archive,
      sourceArtifactKey(srcParams),
    ),
    /symlink/i,
  );
  assert.equal(existsSync(outsideFile), true);
});

function hookReadStreamEnd(t: TestContext) {
  const origReadStream = fs.createReadStream;
  let target = "";
  let onEnd: (() => void) | undefined;
  fs.createReadStream = function (path, ...args) {
    const stream = origReadStream(path, ...args);
    if (String(path) === target && onEnd) {
      const fn = onEnd;
      onEnd = undefined;
      stream.once("end", fn);
    }
    return stream;
  };
  syncBuiltinESMExports();
  t.after(() => {
    fs.createReadStream = origReadStream;
    syncBuiltinESMExports();
  });
  return (nextTarget: string, fn: () => void) => {
    target = nextTarget;
    onEnd = fn;
  };
}

test("filesystem deleteInputArchive guards inode identity, containment, and alreadyMissing when target changes after hashing before unlink", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "cleanup-store-fs-race-"));
  const storageRoot = join(root, "storage");
  const staging = join(root, "staging");
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(staging, { recursive: true });

  const store = createArtifactStore({
    provider: "filesystem",
    root: storageRoot,
  });
  const onStreamEnd = hookReadStreamEnd(t);

  const staged = join(staging, "src.zip");
  const original = "original";
  const replacement = "replaced";
  await writeFile(staged, original);
  const params = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "list-race-1",
    recordIndex: 1,
  };
  const { archive } = await store.putSourceArchive(params, staged);
  const target = join(storageRoot, archive.location);

  // 1. Atomic rename replacement after hashing finishes fails closed and leaves replacement intact.
  let swapped = false;
  onStreamEnd(target, () => {
    fs.writeFileSync(staged, replacement);
    fs.renameSync(staged, target);
    swapped = true;
  });
  await assert.rejects(
    store.deleteInputArchive(archive, archive.location),
    /changed|identity|integrity|mismatch/i,
  );
  assert.equal(swapped, true);
  assert.equal(await readFile(target, "utf8"), replacement);

  // 2. Replacing target with a symlink after hashing finishes fails closed without deleting target or symlink.
  await writeFile(target, original);
  const outsideFile = join(root, "outside-swap.zip");
  await writeFile(outsideFile, original);
  onStreamEnd(target, () => {
    fs.unlinkSync(target);
    fs.symlinkSync(outsideFile, target);
  });
  await assert.rejects(
    store.deleteInputArchive(archive, archive.location),
    /symlink|changed/i,
  );
  assert.equal(existsSync(outsideFile), true);
  assert.equal(fs.lstatSync(target).isSymbolicLink(), true);
  await rm(target);

  // 3. Replacing parent directory with a symlink after hashing finishes fails closed.
  await writeFile(target, original);
  const parentDir = dirname(target);
  const savedParent = parentDir + ".saved";
  const outsideDir = join(root, "outside-dir");
  await mkdir(outsideDir, { recursive: true });
  const outsideTarget = join(outsideDir, archive.location.split("/").at(-1)!);
  await writeFile(outsideTarget, replacement);
  onStreamEnd(target, () => {
    fs.renameSync(parentDir, savedParent);
    fs.symlinkSync(outsideDir, parentDir);
  });
  await assert.rejects(
    store.deleteInputArchive(archive, archive.location),
    /symlink|changed/i,
  );
  assert.equal(await readFile(outsideTarget, "utf8"), replacement);
  await rm(parentDir);
  await rename(savedParent, parentDir);

  // 4. Oversized file breaks out of hashStream early without double-closing fd.
  await writeFile(target, Buffer.alloc(128 * 1024, 65));
  await assert.rejects(
    store.deleteInputArchive(archive, archive.location),
    /integrity|mismatch/i,
  );
  assert.equal(existsSync(target), true);

  // 5. Disappearing after hashing finishes returns alreadyMissing: true.
  await writeFile(target, original);
  onStreamEnd(target, () => {
    fs.unlinkSync(target);
  });
  const gone = await store.deleteInputArchive(archive, archive.location);
  assert.deepEqual(gone, { alreadyMissing: true });
});

test("InputArchive serializes cleanup claim with consumer registration, preserves exact idempotent replays, rejects new readers after claim/delete, and excludes local refs", async () => {
  const h = createRuntimeHarness([inputArchive as unknown as ServiceDef]);
  const county = {
    state: "AZ",
    county: "Pinal",
    scriptCounty: "pinal",
    fips: "04021",
  };
  const params = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "list-1",
    recordIndex: 1,
  };
  const arcId = sourceArchiveKey(params);
  const location = sourceArtifactKey(params);
  const ref: StorageArchiveRef = {
    kind: "storage",
    location,
    sha256: sha256("payload-1"),
    bytes: 9,
  };
  const tx = (transformId: string, publicationGroup: string) => ({
    kind: "transform" as const,
    datasetId: "parcel_detail",
    transformId,
    publicationGroup,
  });

  const regInput = {
    kind: "source" as const,
    configCommit: COMMIT_A,
    county,
    sourceId: "assessor",
    runId: "list-1",
    recordIndex: 1,
    recordKey: "r-1",
    row: '{"parcel":"1"}',
    archive: ref,
    consumers: [tx("county", "County"), tx("tax", "Tax")],
  };
  await h.invoke("InputArchive", arcId, "register", regInput);

  // Retained while consumers are pending/ready.
  const s0 = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcId,
    "status",
  );
  assert.equal(s0.cleanupEligible, false);
  assert.equal(s0.cleanup.phase, "retained");
  const claimRetained = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: ref.sha256,
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimRetained.outcome, "retained");

  // Complete both consumers -> eligible (unclaimed).
  await h.invoke("InputArchive", arcId, "setConsumerStatus", {
    consumerId: transformConsumerId("parcel_detail", "county"),
    status: "completed",
  });
  await h.invoke("InputArchive", arcId, "setConsumerStatus", {
    consumerId: transformConsumerId("parcel_detail", "tax"),
    status: "completed",
  });
  const sEligible = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcId,
    "status",
  );
  assert.equal(sEligible.cleanupEligible, true);
  assert.equal(sEligible.cleanup.phase, "eligible");

  // Reference mismatch refuses claim harmlessly without locking archive.
  const claimMismatch = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: sha256("other"),
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimMismatch.outcome, "reference_mismatch");
  assert.equal(
    (await h.invoke<InputArchiveStatus>("InputArchive", arcId, "status"))
      .cleanup.phase,
    "eligible",
  );

  // Adding a consumer BEFORE claim succeeds and returns archive to retained.
  const expanded = await h.invoke<{
    created: boolean;
    status: InputArchiveStatus;
  }>("InputArchive", arcId, "register", {
    ...regInput,
    consumers: [
      tx("county", "County"),
      tx("tax", "Tax"),
      tx("sales_history", "Sales History"),
    ],
  });
  assert.equal(expanded.created, false);
  assert.equal(expanded.status.cleanup.phase, "retained");
  const claimAfterExpand = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: ref.sha256,
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimAfterExpand.outcome, "retained");

  // Complete the third consumer, then claim cleanup atomically.
  await h.invoke("InputArchive", arcId, "setConsumerStatus", {
    consumerId: transformConsumerId("parcel_detail", "sales_history"),
    status: "completed",
  });
  const claimed1 = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: ref.sha256,
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimed1.outcome, "claimed");
  assert.equal(claimed1.attempt, 1);

  // Adding a NEW consumer after claim MUST fail closed.
  await assert.rejects(
    h.invoke("InputArchive", arcId, "register", {
      ...regInput,
      consumers: [
        tx("county", "County"),
        tx("tax", "Tax"),
        tx("sales_history", "Sales History"),
        tx("deeds", "Deeds"),
      ],
    }),
    /deleting|cannot add consumer/i,
  );

  // Exact idempotent replay while deleting succeeds without resetting cleanup.
  const replayWhileDeleting = await h.invoke<{
    created: boolean;
    status: InputArchiveStatus;
  }>("InputArchive", arcId, "register", {
    ...regInput,
    consumers: [
      tx("county", "County"),
      tx("tax", "Tax"),
      tx("sales_history", "Sales History"),
    ],
  });
  assert.equal(replayWhileDeleting.created, false);
  assert.equal(replayWhileDeleting.status.cleanup.phase, "deleting");

  // Failure records backoff; early re-claim returns backoff; due re-claim increments attempt.
  const now = Date.parse("2026-12-19T10:00:00Z");
  await h.invoke("InputArchive", arcId, "failCleanup", {
    attempt: 1,
    error: "temporary filesystem error",
    nextRetryAt: now + 5000,
  });
  const claimTooEarly = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: ref.sha256,
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimTooEarly.outcome, "backoff");

  h.advanceClock(5000);
  const claimed2 = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: ref.sha256,
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimed2.outcome, "claimed");
  assert.equal(claimed2.attempt, 2);

  // Complete cleanup -> deleted; subsequent claims return already_deleted.
  const done = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcId,
    "completeCleanup",
    { attempt: 2, alreadyMissing: false },
  );
  assert.equal(done.cleanup.phase, "deleted");
  assert.equal(done.cleanup.alreadyMissing, false);

  const claimAfterDelete = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: ref.sha256,
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimAfterDelete.outcome, "already_deleted");

  // Adding a NEW consumer after deletion fails closed; exact replay succeeds harmlessly.
  await assert.rejects(
    h.invoke("InputArchive", arcId, "register", {
      ...regInput,
      consumers: [
        tx("county", "County"),
        tx("tax", "Tax"),
        tx("sales_history", "Sales History"),
        tx("deeds", "Deeds"),
      ],
    }),
    /deleted|cannot add consumer/i,
  );
  const replayAfterDelete = await h.invoke<{
    created: boolean;
    status: InputArchiveStatus;
  }>("InputArchive", arcId, "register", {
    ...regInput,
    consumers: [
      tx("county", "County"),
      tx("tax", "Tax"),
      tx("sales_history", "Sales History"),
    ],
  });
  assert.equal(replayAfterDelete.created, false);
  assert.equal(replayAfterDelete.status.cleanup.phase, "deleted");

  // Local compatibility archive reference is never claimed for durable deletion.
  const localParams = { ...params, recordIndex: 2 };
  const localArcId = sourceArchiveKey(localParams);
  await h.invoke("InputArchive", localArcId, "register", {
    ...regInput,
    recordIndex: 2,
    recordKey: "r-2",
    archive: { kind: "local", location: "/tmp/local-compat.zip" },
    consumers: [tx("county", "County")],
  });
  await h.invoke("InputArchive", localArcId, "setConsumerStatus", {
    consumerId: transformConsumerId("parcel_detail", "county"),
    status: "completed",
  });
  const localStatus = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    localArcId,
    "status",
  );
  assert.equal(localStatus.cleanupEligible, true);
  assert.equal(localStatus.cleanup.phase, "local");
  const claimLocal = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    localArcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: "/tmp/local-compat.zip",
      expectedSha256: ref.sha256,
      expectedBytes: 9,
    },
  );
  assert.equal(claimLocal.outcome, "not_storage");
});

function pinalCli(
  prefix: string,
  options?: {
    onTransform?: (args: string[]) => Answer | undefined;
    extra?: Cli;
  },
): Cli {
  return async (args, timeoutMs, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => `${prefix}-RAW:${row}`);
    if (args[0] === "transform") {
      const tx = cliFlag(args, "--transform");
      const failRes = options?.onTransform?.(args);
      if (failRes) return failRes;
      const inputBytes = await readFile(cliFlag(args, "--input-zip"), "utf8");
      await writeFile(
        cliFlag(args, "--output-zip"),
        `${prefix}-TX:${tx}:${inputBytes}`,
      );
      return fakeTransformReport({
        transform: tx,
        dataset: "parcel_detail",
        dataGroup:
          tx === "county" ? "County" : tx === "tax" ? "Tax" : "Sales History",
        state: "AZ",
        county: "Pinal",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF ?? COMMIT_A,
      });
    }
    if (args[0] === "validate" && args[1].endsWith(".car"))
      return {
        ok: true,
        report: {
          ...validateOk().report,
          root: "bagu" + sha256(await readFile(args[1])).slice(0, 16),
        },
      };
    if (args[0] === "validate") return validateOk();
    if (options?.extra) return options.extra(args, timeoutMs, env);
    throw Error("Unexpected CLI args: " + args.join(" "));
  };
}

test("County PR merge does not delete shared source input while Tax is unfinished, and validated transform outputs stay intact across publication retries and merges", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "cleanup-pub-retries-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const csvPath = join(root, "parcels.csv");
  await writeFile(csvPath, "parcel_id\nPUB-001\n");

  const plan = pinalPlan(COMMIT_A);
  const planReport = {
    command: "prepare",
    operation: "plan",
    input: { state: "AZ", county: "Pinal", data_groups: plan.dataGroups },
    version: 1,
    config_commit: COMMIT_A,
    sources: plan.sources,
    datasets: plan.datasets,
    transforms: plan.transforms,
    publications: plan.publications,
  };

  let failTax = true;
  let failProposeOnce = true;
  let prStatus: "open" | "merged" = "open";
  const pages = new Map<string, CountyPage>();
  const atlas: AtlasClient = {
    page: async (_repo, path) => structuredClone(pages.get(path) ?? null),
    propose: async (p) => {
      if (failProposeOnce) {
        failProposeOnce = false;
        throw Error("transient GitHub 502 during Atlas PR propose");
      }
      pages.set(p.path, JSON.parse(p.content) as CountyPage);
      return `https://github.com/${p.repo}/pull/1`;
    },
    status: async () => prStatus,
  };

  const { c, h, runtime } = await setupSharedNode(
    root,
    "pinal",
    {
      retryMs: 1000,
      ...pinalConfig(csvPath, 1),
      publish: {
        enabled: true,
        dryRun: false,
        schedule: { cron: "0 * * * *", timeZone: "UTC" },
      },
    },
    pinalCli("PUB", {
      onTransform: (args) =>
        failTax && cliFlag(args, "--transform") === "tax"
          ? outcome(args, "retryable", "TEMPORARY_UNAVAILABLE")
          : undefined,
      extra: async (args) => {
        if (args[0] === "prepare" && args.includes("--plan"))
          return { ok: true, report: planReport };
        if (args[0] === "hash") {
          const dir = args[1];
          const files = (await readdir(dir)).sort();
          const contents: string[] = [];
          for (const f of files)
            contents.push(`${f}:${sha256(await readFile(join(dir, f)))}`);
          await writeFile(cliFlag(args, "--output-car"), contents.join("\n"));
          await writeFile(
            cliFlag(args, "--output-csv"),
            "propertyCid,dataGroupCid,dataCid,filePath,uploadedAt\n",
          );
          return { ok: true, report: { command: "hash", ok: true } };
        }
        if (args[0] === "export-tables") {
          const car = await readFile(args[1], "utf8");
          const cid = "bagu" + sha256(car).slice(0, 16);
          const atlasPagePath = cliFlag(args, "--atlas-page");
          const page: CountyPage = {
            county: cliFlag(args, "--county"),
            state: cliFlag(args, "--state"),
            fips: cliFlag(args, "--fips"),
            groups: {
              county: { cid, schema: "bafkschema", tables: "bafktables" },
            },
          };
          await mkdir(cliFlag(args, "--output"), { recursive: true });
          await writeFile(join(cliFlag(args, "--output"), "data.parquet"), car);
          await writeFile(
            cliFlag(args, "--output-json"),
            JSON.stringify({ ok: true }),
          );
          await writeFile(atlasPagePath, JSON.stringify(page, null, 2) + "\n");
          return { ok: true, report: { command: "export-tables", ok: true } };
        }
        if (args[0] === "upload") {
          await writeFile(
            cliFlag(args, "--output-json"),
            JSON.stringify({ ok: true }),
          );
          return { ok: true, report: { command: "upload", ok: true } };
        }
        throw Error("Unexpected CLI args: " + args.join(" "));
      },
    }),
    undefined,
    atlas,
  );
  t.after(() => runtime.close());

  // Pin plan via HarvestFleet.reconcile, then acquire and run County + failing Tax.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pinnedPlan = (await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "pinal",
  ))!;
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan: pinnedPlan,
    sourceId: "assessor",
  });
  const feed = () =>
    h.invoke("RecordFeeder", "04021", "run", { c, plan: pinnedPlan });
  await feed();
  const db = runtime.countyDbs.get("04021");
  const rows = countyRows(db);
  const { archiveId, location } = db.select().from(records).get()!;
  const srcPath = join(root, location);
  assert.equal(rows.step(archiveId, "tax").status, "failed");

  // Publish County: ingest -> build fails once on Atlas propose -> retry succeeds -> PR merges!
  const pubKey = sharedPublisherKey("04021", "County");
  const runPub = () =>
    h.invoke<{ stage: string; counts: { publishedSlots: number } }>(
      "SharedPublisher",
      pubKey,
      "run",
      {},
    );
  let pubStatus = await runPub();
  if (pubStatus.stage === "ingesting") pubStatus = await runPub();
  assert.equal(pubStatus.stage, "failed", JSON.stringify(pubStatus));

  h.advanceClock(60000);
  pubStatus = await runPub();
  if (pubStatus.stage === "ingesting") pubStatus = await runPub();
  assert.equal(pubStatus.stage, "published");

  prStatus = "merged";
  h.advanceClock(3600000);
  await h.invoke("SharedPublisher", pubKey, "nudge", {
    expectedOwner: "studio",
    expectedGeneration: 1,
    expectedConfigCommit: COMMIT_A,
  });
  pubStatus = await h.invoke<{
    stage: string;
    counts: { publishedSlots: number };
  }>("SharedPublisher", pubKey, "status");
  assert.equal(pubStatus.counts.publishedSlots, 1);

  // Tax still needs the source ZIP, whatever happened to the County PR.
  assert.equal(existsSync(srcPath), true);

  failTax = false;
  h.advanceClock(rows.step(archiveId, "tax").nextRetryAt!);
  await feed();
  assert.equal(rows.record(archiveId).cleanupPhase, "deleted");
  assert.equal(existsSync(srcPath), false);
  for (const group of ["County", "Tax", "Sales History"]) {
    const outputs = rows.outputs(group);
    assert.equal(outputs.length, 1);
    assert.equal(existsSync(join(root, outputs[0].location)), true);
  }
});

const restateBin = process.env.RESTATE_SERVER;

test(
  "real local Restate automatically cleans up durable source and assembled inputs, and preserves validated outputs",
  {
    skip: !restateBin,
    timeout: 60000,
  },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "cleanup-restate-e2e-"));
    const { port, ingress, admin } = await startRestate(t, restateBin!, root);
    let app: Awaited<ReturnType<typeof start>> | undefined;
    t.after(async () => {
      await app?.close();
    });

    const pinalCsv = join(root, "pinal.csv");
    const hillsAssessorCsv = join(root, "hills-assessor.csv");
    const hillsPermitsCsv = join(root, "hills-permits.csv");
    await writeFile(pinalCsv, "parcel_id\nR-001\n");
    await writeFile(hillsAssessorCsv, "parcel_id\nH-501\n");
    await writeFile(hillsPermitsCsv, "parcel_id\nH-501\n");

    const fakeCliPath = join(root, "fake-cli.mjs");
    await writeFile(
      fakeCliPath,
      `#!${process.execPath}
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
const args = process.argv.slice(2).filter((a) => a !== "--json");
const flag = (k) => args[args.indexOf(k) + 1];
const sha = (v) => createHash("sha256").update(v).digest("hex");
if (args[0] === "prepare" && args.includes("--plan")) {
  const county = (flag("--county") ?? "").toLowerCase();
  if (county === "pinal") {
    process.stdout.write(JSON.stringify({
      command: "prepare",
      operation: "plan",
      input: { state: "AZ", county: "Pinal", data_groups: ["County", "Tax", "Sales History"] },
      version: 1,
      config_commit: ${JSON.stringify(COMMIT_A)},
      sources: { assessor: { mode: "direct", host: "assessor.pinal.example.org" } },
      datasets: { parcel_detail: { sources: ["assessor"] } },
      transforms: {
        county: { dataset: "parcel_detail" },
        tax: { dataset: "parcel_detail" },
        sales_history: { dataset: "parcel_detail" },
      },
      publications: { County: ["county"], Tax: ["tax"], "Sales History": ["sales_history"] },
    }));
    process.exit(0);
  }
  if (county === "hillsborough") {
    process.stdout.write(JSON.stringify({
      command: "prepare",
      operation: "plan",
      input: { state: "FL", county: "Hillsborough", data_groups: ["County", "Tax"] },
      version: 1,
      config_commit: ${JSON.stringify(COMMIT_B)},
      sources: {
        assessor: { mode: "direct", host: "assessor.hills.example.org" },
        permits: { mode: "direct", host: "permits.hills.example.org" },
      },
      datasets: {
        parcel_detail: { sources: ["assessor"] },
        parcel_enriched: { sources: ["assessor", "permits"], assemble: "by_parcel" },
      },
      transforms: {
        county: { dataset: "parcel_detail" },
        enriched_tax: { dataset: "parcel_enriched" },
      },
      publications: { County: ["county"], Tax: ["enriched_tax"] },
    }));
    process.exit(0);
  }
}
if (args[0] === "prepare" && args[1] === "fetch") {
  const row = readFileSync(flag("--input"), "utf8");
  writeFileSync(flag("--output-zip"), "RAW:" + flag("--source") + ":" + row);
  process.stdout.write(JSON.stringify({ command: "prepare", operation: "fetch" }));
  process.exit(0);
}
if (args[0] === "prepare" && args[1] === "assemble") {
  const inputsPath = flag("--inputs");
  const outDir = flag("--output");
  const manifest = JSON.parse(readFileSync(inputsPath, "utf8"));
  const key = "H-501";
  const digest = sha(key);
  const rel = "records/" + digest.slice(0, 2) + "/" + digest + ".zip";
  const abs = join(outDir, rel);
  mkdirSync(dirname(abs), { recursive: true });
  const bytes = Buffer.from("ASM:" + key);
  writeFileSync(abs, bytes);
  writeFileSync(join(outDir, "index.jsonl"), JSON.stringify({
    record_key: key,
    archive: rel,
    archive_sha256: sha(bytes),
    captures: manifest.inputs.length,
    sources: manifest.inputs.map((i) => ({ source_id: i.source_id, key: i.key, ref: i.ref ?? null, sha256: i.sha256 })),
  }) + "\\n");
  process.stdout.write(JSON.stringify({
    command: "prepare",
    operation: "assemble",
    input: { state: "FL", county: "Hillsborough", dataset: "parcel_enriched", inputs: inputsPath },
    config_commit: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF,
    script: {
      assembler: "by_parcel",
      step: "assemble",
      state: "FL",
      county: "Hillsborough",
      repository: "elephant-xyz/cli-configurations",
      commit: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF,
      path: "states/FL/Hillsborough/assemblers/by_parcel/handler.js",
      sha256: sha("by_parcel"),
    },
    output_dir: outDir,
    index: join(outDir, "index.jsonl"),
    count: 1,
    sources: { assessor: 1, permits: 1 },
  }));
  process.exit(0);
}
if (args[0] === "transform") {
  const tid = flag("--transform");
  const county = flag("--county");
  const state = flag("--state");
  const raw = readFileSync(flag("--input-zip"), "utf8");
  const ds = tid === "enriched_tax" ? "parcel_enriched" : "parcel_detail";
  const group = tid === "county" ? "County" : tid === "sales_history" ? "Sales History" : "Tax";
  writeFileSync(flag("--output-zip"), "TX:" + tid + ":" + raw);
  process.stdout.write(JSON.stringify({
    command: "transform",
    mode: "handler",
    script: {
      transform: tid,
      dataset: ds,
      data_group: group,
      step: "transform",
      state,
      county,
      commit: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF,
      path: "states/" + state + "/" + county + "/transforms/" + tid + "/handler.js",
      sha256: sha(tid),
    },
  }));
  process.exit(0);
}
if (args[0] === "validate") {
  process.stdout.write(JSON.stringify({ command: "validate", valid: true, error_count: 0, data_groups: 1 }));
  process.exit(0);
}
process.exit(2);
`,
    );
    await chmod(fakeCliPath, 0o755);

    const configPath = join(root, "config.yaml");
    await writeFile(
      configPath,
      JSON.stringify({
        nodeId: "testnode",
        storage: { provider: "filesystem", root },
        counties: {
          pinal: {
            enabled: true,
            owner: "testnode",
            retryMs: 1000,
            ...pinalConfig(pinalCsv, 1),
          },
          hillsborough: {
            enabled: true,
            owner: "testnode",
            retryMs: 1000,
            state: "FL",
            hosts: ["assessor.hills.example.org", "permits.hills.example.org"],
            dataGroups: ["County", "Tax"],
            sources: {
              assessor: {
                hosts: ["assessor.hills.example.org"],
                list: hillsAssessorCsv,
                batchSize: 1,
                pacing,
              },
              permits: {
                hosts: ["permits.hills.example.org"],
                list: hillsPermitsCsv,
                batchSize: 1,
                pacing,
              },
            },
          },
        },
      }),
    );

    const cfg = readConfig(await readFile(configPath, "utf8"));
    const dbs = ["pinal", "hillsborough"].map((name) => {
      markCountyMigrated(root, name, cfg);
      return openCountyDb(root, canonicalCounty(name, cfg.counties[name]).fips);
    });
    t.after(() => dbs.forEach((db) => db.$client.close()));
    const realCli = elephantCli(fakeCliPath);
    app = await start({
      config: configPath,
      admin,
      ingress,
      port: port + 3,
      interval: 150,
      serviceOptions: {
        root,
        resolve: async () => ({ cli: realCli, version: "2.11.0-local" }),
      },
    });

    const saved = () => dbs.map((db) => db.select().from(records).all());
    for (
      const end = Date.now() + 40_000;
      !(
        saved()
          .map((r) => r.length)
          .join() === "1,3" &&
        saved()
          .flat()
          .every((r) => r.cleanupPhase === "deleted")
      );
      await wait(100)
    )
      assert.ok(Date.now() < end, JSON.stringify(saved()));

    for (const record of saved().flat()) {
      assert.equal(record.cleanupAttempt, 1);
      assert.equal(record.cleanupAlreadyMissing, false);
      assert.equal(existsSync(join(root, record.location)), false);
    }
    const outputs = dbs.flatMap((db) => db.select().from(publications).all());
    assert.equal(outputs.length, 5);
    for (const { location } of outputs)
      assert.equal(existsSync(join(root, location)), true);
  },
);
