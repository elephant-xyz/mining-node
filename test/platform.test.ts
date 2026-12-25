import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { generateKeyPairSync, sign, createHash } from "node:crypto";
import AdmZip from "adm-zip";
import { stagePlatform } from "../src/platform.ts";
const keys = generateKeyPairSync("ed25519");
test("only signed, compatible, forward releases can request a drained restart", async (t) => {
  const directory = await mkdtemp(join(tmpdir(), "platform-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const cfg = {
    directory,
    repository: "example/node",
    publicKey: keys.publicKey
      .export({ type: "spki", format: "pem" })
      .toString(),
  };
  const zip = new AdmZip();
  zip.addFile("src/app.ts", Buffer.from("export {}"));
  zip.addFile(
    "package.json",
    Buffer.from(JSON.stringify({ version: "0.1.1", name: "example" })),
  );
  zip.addFile(
    "package-lock.json",
    Buffer.from(
      JSON.stringify({
        lockfileVersion: 3,
        packages: { "": { name: "example", version: "0.1.1" } },
      }),
    ),
  );
  const bytes = zip.toBuffer();
  const sha256 = createHash("sha256").update(bytes).digest("hex");
  function manifest(compatibility = 1, hash = sha256) {
    const payload = Buffer.from(
      JSON.stringify({
        repository: cfg.repository,
        compatibility,
        version: "0.1.1",
        sha256: hash,
      }),
    );
    return Buffer.from(
      JSON.stringify({
        payload: payload.toString("base64"),
        signature: sign(null, payload, keys.privateKey).toString("base64"),
      }),
    );
  }
  let metadata = manifest(2);
  const asset = async (name: string) =>
    name === "platform.json" ? metadata : bytes;
  await assert.rejects(stagePlatform(cfg, asset, "0.1.0"));
  metadata = manifest(1, "0".repeat(64));
  await assert.rejects(stagePlatform(cfg, asset, "0.1.0"));
  metadata = manifest();
  assert.equal(await stagePlatform(cfg, asset, "0.2.0"), null);
  assert.equal(await stagePlatform(cfg, asset, "0.1.0"), "0.1.1");
  assert.equal(
    await readFile(join(directory, "0.1.1/src/app.ts"), "utf8"),
    "export {}",
  );
  await writeFile(join(directory, "rejected"), "0.1.1");
  assert.equal(await stagePlatform(cfg, asset, "0.1.0"), null);
});

import { fork } from "node:child_process";
import { mkdir } from "node:fs/promises";
import { setTimeout as wait } from "node:timers/promises";
import { once } from "node:events";
for (const healthy of [true, false]) {
  test(
    `supervisor preserves downloads and state on ${healthy ? "upgrade" : "rollback"}`,
    { timeout: 12000 },
    async (t) => {
      const root = await mkdtemp(join(tmpdir(), "boot-"));
      const releases = join(root, "releases");
      const files = [
        "archive/documents/file.pdf",
        "data/prepare/input.zip",
        "data/publish-shared/12031/mortgage/catalog.sqlite",
        "restate-data/state",
        "config.yaml",
      ];
      for (const file of files) {
        await mkdir(dirname(join(root, file)), { recursive: true });
        await writeFile(join(root, file), Buffer.from(file + "\0"));
      }
      for (const name of ["stable", "0.1.1"])
        await mkdir(join(releases, name, "src"), { recursive: true });
      const ready = "process.send('healthy');setInterval(()=>{},1000);";
      await writeFile(
        join(releases, "stable/src/app.ts"),
        `import { existsSync, writeFileSync } from "node:fs";
         ${ready}
         if (existsSync("releases/rejected")) writeFileSync("restored", "stable");
         else process.send({ upgrade: "0.1.1" });`,
      );
      await writeFile(
        join(releases, "0.1.1/src/app.ts"),
        healthy ? ready : "process.exit(1)",
      );
      await writeFile(join(releases, "current"), "stable");
      const child = fork(resolve("deploy/supervisor.js"), [], {
        cwd: root,
        env: { ...process.env, MINING_RELEASES: releases },
        stdio: "ignore",
      });
      t.after(async () => {
        if (child.exitCode === null && child.signalCode === null) {
          const closed = once(child, "exit");
          child.kill();
          await closed;
        }
        await rm(root, { recursive: true, force: true });
      });
      const marker = (path: string) =>
        readFile(join(root, path), "utf8").catch(() => null);
      for (let i = 0; i < 100 && child.exitCode === null; i++) {
        const finished = healthy
          ? (await marker("releases/current")) === "0.1.1"
          : (await marker("restored")) === "stable";
        if (finished && !(await marker("releases/pending"))) break;
        await wait(50);
      }
      assert.equal(child.exitCode, null);
      assert.equal(
        await marker("releases/current"),
        healthy ? "0.1.1" : "stable",
      );
      assert.equal(await marker("releases/rejected"), healthy ? null : "0.1.1");
      assert.equal(await marker("releases/pending"), null);
      if (!healthy) assert.equal(await marker("restored"), "stable");
      for (const file of files)
        assert.deepEqual(
          await readFile(join(root, file)),
          Buffer.from(file + "\0"),
        );
    },
  );
}

import {
  nodeUpdater,
  platformCheckId,
  runningVersion,
} from "../src/updates.ts";
import type { ObjectContext, VirtualObject } from "@restatedev/restate-sdk";
test("Restate reports platform failures safely and throttles only checks of the same feed", async (t) => {
  const fetch = t.mock.method(globalThis, "fetch", async () => {
    throw Error("private failure text");
  });
  const state = new Map();
  const ctx = {
    date: { now: async () => 1000000 },
    get: async (k: string) => state.get(k),
    set: (k: string, v: unknown) => state.set(k, v),
    run: async (_: string, f: () => unknown) => f(),
  } as unknown as ObjectContext;
  const object = (
    nodeUpdater as unknown as { object: VirtualObject<typeof nodeUpdater> }
  ).object;
  const cfg = {
    repository: "org/node",
    publicKey: "unused",
    directory: "/tmp/unused",
  };
  await object.platform(ctx, cfg);
  assert.deepEqual(await object.platformStatus(ctx), {
    checkedAt: 1000000,
    checkId: platformCheckId(cfg),
    result: "failed",
  });
  await object.platform(ctx, cfg);
  assert.equal(fetch.mock.callCount(), 1);
  await object.platform(ctx, { ...cfg, publicKey: "changed" });
  assert.equal(fetch.mock.callCount(), 2);

  // A staged release survives a failed check of the same feed, no other.
  const version = async () =>
    ((await object.platformStatus(ctx)) as { version?: string }).version;
  const checkId = platformCheckId(cfg);
  state.set("platform", { checkedAt: 0, checkId, version: "9.9.9" });
  await object.platform(ctx, cfg);
  assert.equal(await version(), "9.9.9");
  await object.platform(ctx, { ...cfg, publicKey: "changed" });
  assert.equal(await version(), undefined);

  // The release before may have to end a check that this one begins right after
  // the update, so both skip it for the same time.
  const calls = fetch.mock.callCount();
  state.set("platform", {
    checkedAt: 1000000,
    checkId: "of the release before",
    version: runningVersion,
  });
  await object.platform(ctx, cfg);
  assert.equal(fetch.mock.callCount(), calls);
});

test("the release build signs the exact application archive accepted by the updater", async (t) => {
  const { promisify } = await import("node:util");
  const { execFile } = await import("node:child_process");
  const { verifiedPayload } = await import("../src/updates.ts");
  const directory = await mkdtemp(join(tmpdir(), "signing-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  await writeFile(join(directory, "mining-node.zip"), "application fixture");
  const info = JSON.parse(await readFile("package.json", "utf8"));
  await promisify(execFile)(process.execPath, [resolve("deploy/sign.js")], {
    cwd: directory,
    env: {
      GITHUB_REPOSITORY: "org/node",
      RELEASE_SIGNING_KEY: keys.privateKey
        .export({ type: "pkcs8", format: "pem" })
        .toString(),
    },
  });
  const bytes = verifiedPayload(
    {
      directory,
      repository: "org/node",
      publicKey: keys.publicKey
        .export({ type: "spki", format: "pem" })
        .toString(),
    },
    await readFile(join(directory, "platform.json")),
  );
  assert.deepEqual(JSON.parse(bytes.toString()), {
    repository: "org/node",
    version: info.version,
    compatibility: 1,
    sha256: createHash("sha256").update("application fixture").digest("hex"),
  });
});
