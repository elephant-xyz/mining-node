import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  S3Client,
  ListObjectsV2Command,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import { createArchive } from "../src/archive.ts";
import { planBatch } from "../src/batch.ts";

const config = {
  provider: "s3",
  bucket: "offline",
  region: "us-east-2",
} as const;
const row = (id: string) => ({
  state: "FL",
  county: "demo",
  recordDate: "2026-12-01",
  instrumentNumber: id,
  requestIdentifier: "demo-or:" + id,
});
const year = "documents/FL/demo/2026/";
async function directory(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), "inventory-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}
test("one bulk listing skips existing documents without reading individual files, including after restart", async (t) => {
  const dir = await directory(t);
  let calls = 0;
  t.mock.method(
    S3Client.prototype,
    "send",
    async (cmd: ListObjectsV2Command) => {
      calls++;
      assert.ok(cmd instanceof ListObjectsV2Command);
      assert.equal(cmd.input.Prefix, year);
      if (!cmd.input.ContinuationToken)
        return {
          Contents: [{ Key: year + "1/document.pdf" }],
          IsTruncated: true,
          NextContinuationToken: "more",
        };
      return {
        Contents: [{ Key: year + "2/index.json" }, { Key: year + "3/other" }],
      };
    },
  );
  for (let attempt = 0; attempt < 2; attempt++) {
    const archive = createArchive(config, dir);
    const plan = await planBatch(["1", "2", "3"].map(row), (r) =>
      archive.present(r, 1),
    );
    assert.deepEqual(plan, ["skipped", "skipped", "fetch"]);
    assert.equal(calls, 2);
  }
});

test("new S3 uploads become known across restart without a receipt GET or PDF HEAD", async (t) => {
  const dir = await directory(t);
  const archive = createArchive(config, dir);
  const calls: string[] = [];
  t.mock.method(
    S3Client.prototype,
    "send",
    async (cmd: ListObjectsV2Command | PutObjectCommand) => {
      calls.push(cmd.constructor.name);
      if (cmd instanceof ListObjectsV2Command) return {};
      assert.ok(cmd instanceof PutObjectCommand);
      assert.equal(cmd.input.IfNoneMatch, "*");
      return {};
    },
  );
  const r = row("99");
  assert.equal(await archive.present(r, 1), false);
  await archive.save(
    r,
    [{ name: "document.pdf", bytes: Buffer.from("%PDF-1.4\n%%EOF") }],
    "https://example.invalid",
    1,
    1,
    1,
  );
  assert.equal(await archive.present(r, 1), true);
  const restarted = createArchive(config, dir);
  assert.equal(await restarted.present(r, 1), true);
  assert.deepEqual(calls, [
    "ListObjectsV2Command",
    "PutObjectCommand",
    "PutObjectCommand",
  ]);
});

test("a conflicting PDF or interrupted receipt write never sends the document back to the county", async (t) => {
  const dir = await directory(t);
  const archive = createArchive(config, dir);
  const payload = [
    { name: "document.pdf", bytes: Buffer.from("%PDF-1.4\n%%EOF") },
  ];
  const writes: string[] = [];
  t.mock.method(
    S3Client.prototype,
    "send",
    async (cmd: ListObjectsV2Command | PutObjectCommand) => {
      if (cmd instanceof ListObjectsV2Command) return {};
      assert.ok(cmd instanceof PutObjectCommand);
      assert.equal(cmd.input.IfNoneMatch, "*");
      const key = cmd.input.Key!;
      writes.push(key);
      if (key.endsWith("1/document.pdf"))
        throw Object.assign(new Error(), {
          $metadata: { httpStatusCode: 412 },
        });
      if (key.endsWith("index.json")) throw Error("receipt unavailable");
      return {};
    },
  );
  for (const id of ["1", "2"]) {
    const r = row(id);
    await assert.rejects(
      archive.save(r, payload, "https://example.invalid", 1, 1, 1),
      /conflict|receipt/,
    );
    assert.equal(await createArchive(config, dir).present(r, 1), true);
  }
  assert.deepEqual(writes, [
    year + "1/document.pdf",
    year + "2/document.pdf",
    year + "2/index.json",
  ]);
});

test("a truncated listing without a token cannot be trusted as a complete snapshot", async (t) => {
  const dir = await directory(t);
  const archive = createArchive(config, dir);
  let calls = 0;
  t.mock.method(
    S3Client.prototype,
    "send",
    async (cmd: ListObjectsV2Command) => {
      assert.ok(cmd instanceof ListObjectsV2Command);
      calls++;
      if (calls === 1)
        return {
          IsTruncated: true,
          Contents: [{ Key: year + "1/document.pdf" }],
        };
      return { Contents: [{ Key: year + "2/document.pdf" }] };
    },
  );
  const check = () => planBatch([row("2")], (r) => archive.present(r, 1));
  assert.deepEqual(await check(), ["transient"]);
  assert.deepEqual(await check(), ["skipped"]);
  assert.equal(calls, 2);
  assert.equal(await createArchive(config, dir).present(row("2"), 1), true);
  assert.equal(calls, 2);
});

test("a failed network response after a PDF write refreshes the uncertain inventory before retry", async (t) => {
  const dir = await directory(t);
  const archive = createArchive(config, dir);
  let listed = 0;
  t.mock.method(
    S3Client.prototype,
    "send",
    async (cmd: ListObjectsV2Command | PutObjectCommand) => {
      if (cmd instanceof ListObjectsV2Command)
        return ++listed === 1
          ? {}
          : { Contents: [{ Key: year + "99/document.pdf" }] };
      throw new Error("lost response");
    },
  );
  const r = row("99");
  await assert.rejects(
    archive.save(
      r,
      [{ name: "document.pdf", bytes: Buffer.from("%PDF-1.4\n%%EOF") }],
      "https://example.invalid",
      1,
      1,
      1,
    ),
    /lost response/,
  );
  assert.equal(await createArchive(config, dir).present(r, 1), true);
  assert.equal(await archive.present(r, 1), true);
  assert.equal(listed, 2);
});

test("losing the local inventory before a write forces a new listing on retry", async (t) => {
  const dir = await directory(t);
  const archive = createArchive(config, dir);
  let listed = 0;
  t.mock.method(
    S3Client.prototype,
    "send",
    async (cmd: ListObjectsV2Command) => {
      assert.ok(cmd instanceof ListObjectsV2Command);
      return ++listed === 1
        ? {}
        : { Contents: [{ Key: year + "99/document.pdf" }] };
    },
  );
  const r = row("99");
  assert.equal(await archive.present(r, 1), false);
  await rm(dir, { recursive: true });
  await assert.rejects(
    archive.save(
      r,
      [{ name: "document.pdf", bytes: Buffer.from("%PDF-1.4\n%%EOF") }],
      "https://example.invalid",
      1,
      1,
      1,
    ),
    { code: "ENOENT" },
  );
  assert.equal(await archive.present(r, 1), true);
  assert.equal(listed, 2);
});

test("overlapping saves publish both receipts and one intact inventory across restart", async (t) => {
  const dir = await directory(t);
  const archive = createArchive(config, dir);
  const writes: string[] = [];
  let lists = 0;
  t.mock.method(
    S3Client.prototype,
    "send",
    async (cmd: ListObjectsV2Command | PutObjectCommand) => {
      if (cmd instanceof ListObjectsV2Command) {
        lists++;
        return {};
      }
      assert.ok(cmd instanceof PutObjectCommand);
      assert.equal(cmd.input.IfNoneMatch, "*");
      writes.push(cmd.input.Key!);
      await new Promise((resolve) => setImmediate(resolve));
      return {};
    },
  );
  const rows = [row("1"), row("2")];
  await Promise.all(
    rows.map((r) =>
      archive.save(
        r,
        [{ name: "document.pdf", bytes: Buffer.from("%PDF-1.4\n%%EOF") }],
        "https://example.invalid",
        1,
        1,
        1,
      ),
    ),
  );
  const restarted = createArchive(config, dir);
  for (const r of rows) {
    assert.equal(await restarted.present(r, 1), true);
    const base = year + r.instrumentNumber + "/";
    assert.deepEqual(
      writes.filter((key) => key.startsWith(base)),
      [base + "document.pdf", base + "index.json"],
    );
  }
  assert.equal(lists, 1);
});
