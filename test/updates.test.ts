import assert from "node:assert/strict";
import { createHash, sign, generateKeyPairSync } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import type { ObjectContext, VirtualObject } from "@restatedev/restate-sdk";
import AdmZip from "adm-zip";
import { test, type TestContext } from "node:test";
import { nodeUpdater, resolvePackage, updatesSchema } from "../src/updates.ts";

const { privateKey, publicKey } = generateKeyPairSync("ed25519");
const config = {
  repository: "team/handlers",
  directory: "/var/lib/handlers",
  publicKey: publicKey.export({ type: "spki", format: "pem" }).toString(),
};

test("updates require a GitHub repository, absolute cache and pinned Ed25519 public key", () => {
  assert.deepEqual(updatesSchema.parse(config), config);
  for (const invalid of [
    { repository: "../handlers" },
    { repository: "https://elsewhere.invalid/handlers" },
    { directory: "." },
    { token: "secret" },
    { publicKey: privateKey.export({ type: "pkcs8", format: "pem" }) },
    {
      publicKey: generateKeyPairSync("ed448").publicKey.export({
        type: "spki",
        format: "pem",
      }),
    },
  ])
    assert.equal(
      updatesSchema.safeParse({ ...config, ...invalid }).success,
      false,
    );
});

function zip(...names: string[]) {
  const archive = new AdmZip();
  for (const name of names)
    archive.addFile(name, Buffer.from("export function open(){}"));
  return archive.toBuffer();
}
const digest = (bytes: Buffer) =>
  createHash("sha256").update(bytes).digest("hex");
const api = "https://api.github.com/repos/team/handlers/releases";
const interval = 900_000;
async function fixture(t: TestContext) {
  const directory = await mkdtemp(join(tmpdir(), "updates-"));
  const cfg = { ...config, directory };
  const previous = process.env.GITHUB_TOKEN;
  delete process.env.GITHUB_TOKEN;
  t.after(async () => {
    if (previous !== undefined) process.env.GITHUB_TOKEN = previous;
    else delete process.env.GITHUB_TOKEN;
    await rm(directory, { recursive: true, force: true });
  });
  const assets = new Map<string, Buffer>();
  function publish(
    sequence: number,
    bytes = zip("handler.js"),
    overrides: object = {},
  ) {
    const payload = Buffer.from(
      JSON.stringify({
        repository: cfg.repository,
        sequence,
        handlerApi: 1,
        handlers: { duval: digest(bytes) },
        ...overrides,
      }),
    );
    assets.set(
      "mining-node.json",
      Buffer.from(
        JSON.stringify({
          payload: payload.toString("base64"),
          signature: sign(null, payload, privateKey).toString("base64"),
        }),
      ),
    );
    assets.set("duval.zip", bytes);
    return bytes;
  }
  const requests: { url: string; auth: string | null; redirect?: string }[] =
    [];
  const remote = {
    respond(url: string): Response {
      const names = [...assets.keys()];
      if (url === api + "/latest")
        return Response.json({
          assets: names.map((name, i) => ({ name, id: i + 1 })),
        });
      const index = names.findIndex(
        (_, i) => url === api + "/assets/" + (i + 1),
      );
      return index < 0
        ? new Response(null, { status: 404 })
        : new Response(new Uint8Array(assets.get(names[index])!));
    },
  };
  t.mock.method(
    globalThis,
    "fetch",
    async (url: URL | string, init: RequestInit) => {
      requests.push({
        url: String(url),
        auth: new Headers(init.headers).get("authorization"),
        redirect: init.redirect,
      });
      return remote.respond(String(url));
    },
  );
  let now = 1000000;
  const state = new Map<string, unknown>();
  const journal: unknown[] = [];
  const ctx = {
    date: { now: async () => now },
    get: async (key: string) => state.get(key) ?? null,
    set: (key: string, value: unknown) => state.set(key, value),
    run: async (name: string, fn: () => Promise<unknown>) => {
      const result = await fn();
      journal.push([name, result]);
      return result;
    },
  } as unknown as ObjectContext;
  const handlers = (
    nodeUpdater as unknown as { object: VirtualObject<typeof nodeUpdater> }
  ).object;
  return {
    cfg,
    assets,
    publish,
    requests,
    remote,
    journal,
    state,
    poll: async (elapsed = interval) => {
      now += elapsed;
      await handlers.reconcile(ctx, cfg);
    },
    status: () => handlers.status(ctx),
    active: () => resolvePackage(cfg, "duval"),
  };
}

test("a public GitHub release supplies the next batch with a content-addressed ZIP", async (t) => {
  const f = await fixture(t);
  assert.equal(await f.active(), undefined);
  const bytes = f.publish(1);
  await f.poll();
  const active = await f.active();
  assert.equal(active?.sha256, digest(bytes));
  assert.deepEqual(await readFile(active!.packagePath), bytes);
  assert.equal(await resolvePackage(f.cfg, "other"), undefined);
  assert.ok(f.requests.every((r) => r.auth === null));
  assert.equal((await f.status())?.sequence, 1);
});

test("GitHub outages preserve the last batch pin without journaling exception details", async (t) => {
  const f = await fixture(t);
  f.publish(1);
  await f.poll();
  const active = await f.active();
  f.remote.respond = () => {
    throw Error("sensitive transport details");
  };
  await f.poll();
  assert.deepEqual(await f.active(), active);
  assert.equal((await f.status())?.result, "failed");
  assert.equal((await f.status())?.sequence, 1);
  assert.doesNotMatch(
    JSON.stringify([f.journal, await f.status()]),
    /sensitive/,
  );
});

test("an invalid Ed25519 signature is rejected before any ZIP request", async (t) => {
  const f = await fixture(t);
  f.publish(1);
  const envelope = JSON.parse(f.assets.get("mining-node.json")!.toString());
  envelope.signature = Buffer.alloc(64).toString("base64");
  f.assets.set("mining-node.json", Buffer.from(JSON.stringify(envelope)));
  await f.poll();
  assert.equal(await f.active(), undefined);
  assert.ok(!f.requests.some((r) => r.url.endsWith("/assets/2")));
});

test("signed snapshots must target this repository and handler API", async (t) => {
  const f = await fixture(t);
  for (const incompatible of [
    { repository: "team/other" },
    { handlerApi: 2 },
  ]) {
    f.publish(1, undefined, incompatible);
    await f.poll();
    assert.equal((await f.status())?.result, "failed");
    assert.equal(await f.active(), undefined);
  }
});

test("a ZIP digest mismatch cannot corrupt the package used by a running batch", async (t) => {
  const f = await fixture(t);
  const original = f.publish(1);
  await f.poll();
  const active = await f.active();
  f.publish(2, zip("handler.js", "unexpected"));
  f.assets.set("duval.zip", Buffer.concat([original, Buffer.from("changed")]));
  await f.poll();
  assert.equal((await f.status())?.sequence, 1);
  assert.deepEqual(await readFile(active!.packagePath), original);
});

test("only one regular nonempty handler.js at the ZIP root is accepted", async (t) => {
  const f = await fixture(t);
  const symlink = new AdmZip();
  symlink.addFile("handler.js", Buffer.from("target"));
  symlink.getEntries()[0].attr = 0o120777 * 65536;
  for (const invalid of [
    zip("handler.js", "extra"),
    zip("folder/handler.js"),
    symlink.toBuffer(),
    Buffer.from("invalid"),
  ]) {
    f.publish(1, invalid);
    await f.poll();
    assert.equal(await f.active(), undefined);
  }
});

test("signed rollback and same-sequence substitutions fail even across Restate state loss", async (t) => {
  const f = await fixture(t);
  f.publish(4);
  await f.poll();
  const original = await f.active();
  f.state.clear();
  for (const sequence of [3, 4]) {
    const other = new AdmZip();
    other.addFile(
      "handler.js",
      Buffer.from("export function open(){ return 2 }"),
    );
    f.publish(sequence, other.toBuffer());
    await f.poll();
    assert.equal((await f.status())?.result, "failed");
    assert.deepEqual(await f.active(), original);
  }
});

test("the durable high-water mark survives cache loss and allows exact recovery", async (t) => {
  const f = await fixture(t);
  const bytes = f.publish(9);
  await f.poll();
  await rm(f.cfg.directory, { recursive: true });
  f.publish(8);
  await f.poll();
  assert.equal(await f.active(), undefined);
  f.publish(9, bytes);
  await f.poll();
  assert.deepEqual(await readFile((await f.active())!.packagePath), bytes);
});

test("a snapshot cannot drop an active county back to the static fallback", async (t) => {
  const f = await fixture(t);
  f.publish(1);
  await f.poll();
  const original = await f.active();
  f.publish(2, undefined, { handlers: {} });
  await f.poll();
  assert.deepEqual(await f.active(), original);
});

test("fleet checks throttle both failed and successful polls for 15 minutes", async (t) => {
  const f = await fixture(t);
  await f.poll();
  f.publish(1);
  await f.poll(interval - 1);
  assert.equal(await f.active(), undefined);
  await f.poll(1);
  assert.ok(await f.active());
  const count = f.requests.length;
  await f.poll(interval - 1);
  assert.equal(f.requests.length, count);
  await f.poll(1);
  assert.equal(f.requests.length, count + 2);
});

test("private release downloads send credentials only to the API and never journal signed URLs", async (t) => {
  const f = await fixture(t);
  process.env.GITHUB_TOKEN = "fixture-token";
  const bytes = f.publish(1);
  const cdn =
    "https://release-assets.githubusercontent.com/path?sig=fixture-signature";
  const original = f.remote.respond;
  f.remote.respond = (url) =>
    url === api + "/assets/2"
      ? Response.redirect(cdn, 302)
      : url === cdn
        ? new Response(new Uint8Array(bytes))
        : original(url);
  await f.poll();
  assert.ok(await f.active());
  assert.deepEqual(
    f.requests.map((r) => r.auth),
    [
      "Bearer fixture-token",
      "Bearer fixture-token",
      "Bearer fixture-token",
      null,
    ],
  );
  assert.ok(
    f.requests.every((r) => r.redirect === "manual" || r.redirect === "error"),
  );
  assert.doesNotMatch(
    JSON.stringify([f.journal, await f.status()]),
    /fixture-token|fixture-signature/,
  );
});

test("oversized release metadata is rejected even without a Content-Length", async (t) => {
  const f = await fixture(t);
  f.publish(1);
  f.assets.set(
    "mining-node.json",
    Buffer.concat([
      f.assets.get("mining-node.json")!,
      Buffer.alloc(1024 * 1024, 32),
    ]),
  );
  await f.poll();
  assert.equal(await f.active(), undefined);
});

test("a new snapshot reuses a verified ZIP from the previous release", async (t) => {
  const f = await fixture(t);
  const bytes = f.publish(1);
  await f.poll();
  f.publish(2, bytes);
  f.requests.length = 0;
  await f.poll();
  assert.equal((await f.status())?.sequence, 2);
  assert.equal(f.requests.length, 2);
});

test("an unchanged release repairs a missing local package", async (t) => {
  const f = await fixture(t);
  const bytes = f.publish(1);
  await f.poll();
  const active = await f.active();
  await rm(active!.packagePath);
  await f.poll();
  assert.deepEqual(await readFile((await f.active())!.packagePath), bytes);
});

test("a partial release leaves all counties on the earlier snapshot until all assets are present", async (t) => {
  const f = await fixture(t);
  const original = f.publish(1);
  await f.poll();
  const old = await f.active();
  const revised = new AdmZip();
  revised.addFile(
    "handler.js",
    Buffer.from("export function open(){ return 3 }"),
  );
  const replacement = revised.toBuffer();
  revised.updateFile(
    "handler.js",
    Buffer.from("export function open(){ return 4 }"),
  );
  const newCounty = revised.toBuffer();
  f.publish(2, replacement, {
    handlers: { duval: digest(replacement), baker: digest(newCounty) },
  });
  await f.poll();
  assert.deepEqual(await f.active(), old);
  assert.equal(await resolvePackage(f.cfg, "baker"), undefined);
  f.assets.set("baker.zip", newCounty);
  await f.poll();
  assert.equal((await f.active())?.sha256, digest(replacement));
  assert.equal(
    (await resolvePackage(f.cfg, "baker"))?.sha256,
    digest(newCounty),
  );
  assert.deepEqual(await readFile(old!.packagePath), original);
});

test("reject an asset redirect outside the HTTPS release hosts before contacting it", async (t) => {
  const f = await fixture(t);
  f.publish(1);
  const original = f.remote.respond;
  for (const location of [
    "blob:https://release-assets.githubusercontent.com/file",
    "https://objects.githubusercontent.com.example.org/path",
    "http://objects.githubusercontent.com/path",
  ]) {
    f.remote.respond = (url) =>
      url === api + "/assets/1"
        ? Response.redirect(location, 302)
        : original(url);
    await f.poll();
    assert.equal((await f.status())?.result, "failed");
    assert.ok(f.requests.every((r) => r.url.startsWith(api + "/")));
  }
});
