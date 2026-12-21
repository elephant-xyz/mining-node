import { collectGarbage } from "../src/garbage-files.ts";
import { garbageCollectionConfig } from "../src/config.ts";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { gzipSync } from "node:zlib";
import { packTar } from "modern-tar";
import { cliAsset, ensureElephantCli } from "../src/elephant-cli.ts";

test("selects native macOS and static Linux CLI builds", () => {
  assert.equal(
    cliAsset("darwin", "arm64"),
    "elephant-cli-aarch64-apple-darwin.tar.gz",
  );
  assert.equal(
    cliAsset("darwin", "x64"),
    "elephant-cli-x86_64-apple-darwin.tar.gz",
  );
  assert.equal(
    cliAsset("linux", "x64"),
    "elephant-cli-x86_64-unknown-linux-musl.tar.gz",
  );
  assert.equal(
    cliAsset("linux", "arm64"),
    "elephant-cli-aarch64-unknown-linux-musl.tar.gz",
  );
  assert.throws(() => cliAsset("linux", "arm"), /Unsupported/);
});

async function fixture(t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), "mining-cli-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const url = "https://api.github.com/repos/elephant-xyz/elephant-cli/releases";
  const name = cliAsset(process.platform, process.arch);
  const requests: string[] = [];
  const release = {
    tag_name: "v2.3.0",
    draft: false,
    prerelease: false,
    assets: [{ name, id: 42, digest: "" }],
  };
  let bytes: Uint8Array<ArrayBuffer>;
  const server = { offline: false };
  async function publish(version: string, entry = "elephant-cli") {
    const body = Buffer.from(
      `#!/bin/sh\ntest "$1" = --version || exit 1\necho elephant-cli ${version}\n`,
    );
    bytes = new Uint8Array(
      gzipSync(
        await packTar([{ header: { name: entry, size: body.length }, body }]),
      ),
    );
    release.tag_name = "v" + version;
    release.assets[0].digest =
      "sha256:" + createHash("sha256").update(bytes).digest("hex");
  }
  t.mock.method(globalThis, "fetch", async (input: string) => {
    requests.push(input);
    if (server.offline) return new Response(null, { status: 503 });
    if (input === url + "/latest") return Response.json(release);
    assert.equal(input, url + "/assets/42");
    return new Response(bytes);
  });
  await publish("2.3.0");
  return {
    root,
    release,
    server,
    requests,
    publish,
    install: () => ensureElephantCli(root),
  };
}

test("each run checks Latest, repairs its CLI and upgrades without disturbing a pinned run", async (t) => {
  const f = await fixture(t);
  const first = await f.install();
  const good = await readFile(first.binary);
  await writeFile(first.binary, "broken");
  assert.deepEqual(await f.install(), first);
  assert.deepEqual(await readFile(first.binary), good);
  assert.deepEqual(
    f.requests.map((url) => url.split("/").at(-1)),
    ["latest", "42", "latest"],
  );
  await f.publish("2.10.0");
  const next = await f.install();
  assert.equal(next.version, "2.10.0");
  assert.notEqual(next.binary, first.binary);
  assert.deepEqual(await readFile(first.binary), good);
  f.server.offline = true;
  await assert.rejects(f.install(), /Download failed/);
  f.server.offline = false;
  await f.publish("2.9.0");
  await assert.rejects(f.install(), /rollback/);
});

test("rejects pre-releases, missing or wrong digests, unexpected files and version mismatches", async (t) => {
  const f = await fixture(t);
  f.release.prerelease = true;
  await assert.rejects(f.install(), /stable/);
  f.release.prerelease = false;
  f.release.assets[0].digest = "";
  await assert.rejects(f.install(), /Missing/);
  f.release.assets[0].digest = "sha256:" + "0".repeat(64);
  await assert.rejects(f.install(), /SHA256 mismatch/);
  await f.publish("2.4.0", "other");
  await assert.rejects(f.install(), /Invalid elephant-cli release archive/);
  await f.publish("2.4.0");
  f.release.tag_name = "v2.5.0";
  await assert.rejects(f.install(), /Expected elephant-cli 2.5.0/);
  f.release.tag_name = "v2.4.0";
  assert.equal((await f.install()).version, "2.4.0");
});

test("a running batch keeps its resolved CLI after two newer releases arrive", async (t) => {
  const f = await fixture(t);
  const original = await f.install();
  for (const version of ["2.4.0", "2.5.0"]) {
    await f.publish(version);
    await f.install();
  }
  await collectGarbage({ root: f.root, config: garbageCollectionConfig({}) });
  assert.match(await readFile(original.binary, "utf8"), /2\.3\.0/);
});
