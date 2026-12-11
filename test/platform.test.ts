import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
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
test(
  "the OS supervisor restores the previous version when the candidate fails its startup check",
  { timeout: 12000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "boot-"));
    const releases = join(root, "releases");
    for (const name of ["stable", "0.1.1"])
      await mkdir(join(releases, name, "src"), { recursive: true });
    await writeFile(
      join(releases, "stable/src/app.ts"),
      "process.send('healthy');setInterval(()=>{},1000)",
    );
    await writeFile(join(releases, "0.1.1/src/app.ts"), "process.exit(1)");
    await writeFile(join(releases, "current"), "stable");
    await writeFile(join(releases, "pending"), "0.1.1");
    const child = fork("deploy/supervisor.js", [], {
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
    for (let i = 0; i < 60; i++) {
      if (child.exitCode !== null) break;
      if (await readFile(join(releases, "rejected"), "utf8").catch(() => null))
        break;
      await wait(75);
    }
    assert.equal(await readFile(join(releases, "current"), "utf8"), "stable");
    assert.equal(await readFile(join(releases, "rejected"), "utf8"), "0.1.1");
    assert.equal(child.exitCode, null);
  },
);

import { nodeUpdater } from "../src/updates.ts";
import type { ObjectContext, VirtualObject } from "@restatedev/restate-sdk";
test("Restate reports a platform fetch failure without switching applications or leaking credentials", async (t) => {
  t.mock.method(globalThis, "fetch", async () => {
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
    result: "failed",
  });
});

test("the tag build signs the exact application archive accepted by the updater", async (t) => {
  const { promisify } = await import("node:util");
  const { execFile } = await import("node:child_process");
  const { resolve } = await import("node:path");
  const { verifiedPayload } = await import("../src/updates.ts");
  const directory = await mkdtemp(join(tmpdir(), "signing-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  await writeFile(join(directory, "mining-node.zip"), "application fixture");
  const info = JSON.parse(await readFile("package.json", "utf8"));
  await promisify(execFile)(process.execPath, [resolve("deploy/sign.js")], {
    cwd: directory,
    env: {
      GITHUB_REPOSITORY: "org/node",
      GITHUB_REF_NAME: "v" + info.version,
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
