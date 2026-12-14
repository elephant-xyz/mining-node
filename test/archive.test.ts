import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, rm, symlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import {
  S3Client,
  PutObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
} from "@aws-sdk/client-s3";
import { createArchive } from "../src/archive.ts";
import { processBatch } from "../src/batch.ts";

async function collect(keys: AsyncIterable<string>) {
  const result = [];
  for await (const key of keys) result.push(key);
  return result;
}

async function local(t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), "archive-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  return createArchive({ provider: "filesystem", root });
}

test("filesystem supports absent, immutable, replayed and explicitly replaced objects", async (t) => {
  const archive = await local(t);
  const key = "runs/jobs/1.json";
  const data = Buffer.from("first");
  assert.equal(await archive.get(key), null);
  await archive.put(key, data);
  await archive.put(key, data);
  await assert.rejects(archive.put(key, Buffer.from("other")), /conflict/i);
  assert.deepEqual(await archive.get(key), data);
  await archive.put(key, Buffer.from("updated"), true);
  assert.equal((await archive.get(key))?.toString(), "updated");
});

test("lists nested objects for a partial prefix, including empty results", async (t) => {
  const archive = await local(t);
  for (const key of ["a/run/1", "a/run-2", "a/b", "b/run"])
    await archive.put(key, Buffer.from(key));
  assert.deepEqual((await collect(archive.list("a/ru"))).sort(), [
    "a/run-2",
    "a/run/1",
  ]);
  assert.deepEqual(await collect(archive.list("missing/")), []);
});

test("rejects ambiguous paths and parent references", async (t) => {
  const archive = await local(t);
  for (const key of [
    "../outside",
    "/abs",
    "a/./b",
    "a//b",
    "x\\y",
    ".archive-hidden",
    "",
  ]) {
    await assert.rejects(archive.get(key), /key/i);
    await assert.rejects(archive.put(key, Buffer.alloc(1)), /key/i);
  }
  await assert.rejects(collect(archive.list("../")), /key/i);
});

const row = {
  state: "FL",
  county: "orange",
  recordDate: "2026-11-02",
  instrumentNumber: "12/34",
  requestIdentifier: "FL-orange-1234",
};
const prefix = "documents/FL/orange/2026/12_34/";
const index = prefix + "index.json";
const url = "https://county.example/doc/12";
const pdf = {
  name: "document.pdf",
  bytes: Buffer.from("%PDF-1.7\n1 0 obj\n<<>>\nendobj\n%%EOF\n"),
};
const digest = (bytes: Uint8Array | string) =>
  createHash("sha256").update(bytes).digest("hex");

test("stores the flat EC2 receipt beside a single PDF without URL credentials, query or fragment", async (t) => {
  const archive = await local(t);
  assert.equal(await archive.has(row), false);
  await archive.save(
    row,
    [pdf],
    "https://u:pass@county.example/doc/12?token=secret#private",
    1.26,
  );
  const key = prefix + pdf.name;
  assert.deepEqual(await archive.get(key), pdf.bytes);
  const receipt = JSON.parse((await archive.get(index))!.toString());
  const sha256 = digest(pdf.bytes);
  const bytes = pdf.bytes.length;
  assert.deepEqual(receipt, {
    ...row,
    docType: null,
    sourceUrl: url,
    objectKey: key,
    contentType: "application/pdf",
    bytes,
    files: [{ key, bytes, sha256 }],
    sha256,
    fetchSeconds: 1.3,
    storedAt: new Date(receipt.storedAt).toISOString(),
  });
  assert.equal(await archive.has(row), true);
});

const pages = [
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAAAAAA6fptVAAAACklEQVR4nGNgAAAAAgABSK+kcQAAAABJRU5ErkJggg==",
  "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAAAAAA6fptVAAAACklEQVR4nGP4DwABAQEAsTj2FAAAAABJRU5ErkJggg==",
].map((data, i) => ({
  name: `page-000${i + 1}.png`,
  bytes: Buffer.from(data, "base64"),
}));

test("multipart hash covers ordered hex hashes and the receipt counts every PNG", async (t) => {
  const archive = await local(t);
  await archive.save({ ...row, docType: "MTG" }, pages, url, 1, 2);
  const receipt = JSON.parse((await archive.get(index))!.toString());
  const files = pages.map((p) => ({
    key: prefix + p.name,
    bytes: p.bytes.length,
    sha256: digest(p.bytes),
  }));
  assert.deepEqual(receipt.files, files);
  assert.equal(receipt.pages, 2);
  assert.equal(receipt.docType, "MTG");
  assert.equal(receipt.contentType, "image/png");
  assert.equal(receipt.bytes, files[0].bytes + files[1].bytes);
  assert.equal(receipt.sha256, digest(files[0].sha256 + files[1].sha256));
  for (const p of pages)
    assert.deepEqual(await archive.get(prefix + p.name), p.bytes);
});

test("accepts only a complete ordered page set or one PDF before publishing anything", async (t) => {
  const archive = await local(t);
  await assert.rejects(
    archive.save(row, pages.slice(0, 1), url, 0, 2),
    /missing|count/i,
  );
  for (const parts of [
    [],
    [pages[1]],
    [pages[0], pages[0]],
    [pdf, pages[1]],
    [{ ...pdf, name: "other.pdf" }],
  ]) {
    await assert.rejects(archive.save(row, parts, url, 0), /page|part|file/i);
  }
  assert.deepEqual(await collect(archive.list("")), []);
});

test("rejects disguised or truncated PDFs and damaged PNG chunks before storing any pages", async (t) => {
  const archive = await local(t);
  const damaged = Buffer.from(pages[1].bytes);
  damaged[42] ^= 1;
  for (const parts of [
    [{ ...pdf, bytes: Buffer.from("<html>challenge</html>") }],
    [{ ...pdf, bytes: pdf.bytes.subarray(0, -6) }],
    [{ ...pages[0], bytes: pdf.bytes }],
    [pages[0], { ...pages[1], bytes: damaged }],
    [{ ...pages[0], bytes: pages[0].bytes.subarray(0, -1) }],
  ])
    await assert.rejects(archive.save(row, parts, url, 0), /PDF|PNG/);
  assert.deepEqual(await collect(archive.list("")), []);
});

test("a sanitized path collision or changed request identity cannot claim another receipt", async (t) => {
  const archive = await local(t);
  await archive.save(row, [pdf], url, 1);
  for (const diff of [
    { instrumentNumber: "12_34" },
    { requestIdentifier: "different" },
    { recordDate: "2026-12-01" },
  ]) {
    await assert.rejects(archive.has({ ...row, ...diff }), /conflict/i);
    await assert.rejects(
      archive.save({ ...row, ...diff }, pages, url, 1),
      /conflict/i,
    );
  }
  assert.equal(await archive.get(prefix + pages[0].name), null);
  await assert.rejects(
    archive.has({ ...row, county: "other/location" }),
    /key|identity/i,
  );
});

test("resumes an interrupted upload, preserves original receipt on retries and rejects changed parts", async (t) => {
  const archive = await local(t);
  await archive.put(prefix + pages[0].name, pages[0].bytes);
  assert.equal(await archive.has(row), false);
  await archive.save(row, pages, url, 2);
  const original = await archive.get(index);
  await archive.save(row, pages, url, 3);
  assert.deepEqual(await archive.get(index), original);
  await assert.rejects(archive.save(row, [pdf], url, 1), /conflict/i);
  assert.equal(await archive.get(prefix + pdf.name), null);
  assert.equal((await collect(archive.list(prefix))).length, 3);
});

test("concurrent retries agree on a single immutable receipt", async (t) => {
  const archive = await local(t);
  await Promise.all([1, 2, 3].map((n) => archive.save(row, [pdf], url, n)));
  assert.equal(await archive.has(row), true);
});

test("malformed or inconsistent manifests stop both resume and save", async (t) => {
  const archive = await local(t);
  await archive.save(row, pages, url, 1);
  const receipt = JSON.parse((await archive.get(index))!.toString());
  for (const change of [
    { files: [] },
    { files: [receipt.files[1], receipt.files[0]] },
    { pages: 1 },
    { objectKey: "elsewhere" },
    { contentType: "application/pdf" },
    { sha256: "0".repeat(64) },
    { bytes: 1 },
    { fetchSeconds: -1 },
    { storedAt: "invalid" },
    { sourceUrl: null },
  ]) {
    const invalid = Buffer.from(JSON.stringify({ ...receipt, ...change }));
    await archive.put(index, invalid, true);
    await assert.rejects(archive.has(row), /manifest/i);
    await assert.rejects(archive.save(row, pages, url, 1), /manifest/i);
    assert.deepEqual(await archive.get(index), invalid);
  }
  await archive.put(index, Buffer.from("{"), true);
  await assert.rejects(archive.has(row), /manifest/i);
});

test("audit verifies individual content hashes, resume checks file metadata", async (t) => {
  const archive = await local(t);
  await archive.save(row, pages, url, 1);
  await archive.put(prefix + pages[1].name, pages[0].bytes, true);
  await assert.rejects(archive.audit(row), /corrupt|hash/i);
  await archive.put(prefix + pages[1].name, Buffer.alloc(1), true);
  await assert.rejects(archive.has(row), /corrupt/i);
  const empty = await local(t);
  await empty.put(index, (await archive.get(index))!);
  await assert.rejects(empty.has(row), { code: "ENOENT" });
});

const s3Config = {
  provider: "s3" as const,
  bucket: "offline-test",
  region: "us-east-2",
};

function pdfReceipt() {
  return {
    ...row,
    docType: "MORTGAGE",
    sourceUrl: url,
    fetchSeconds: 1,
    storedAt: new Date().toISOString(),
    contentType: "application/pdf",
    bytes: pdf.bytes.length,
    objectKey: prefix + pdf.name,
    sha256: digest(pdf.bytes),
  };
}

test("legacy PDF skips use only the receipt and S3 metadata, even after a label change", async (t) => {
  const archive = createArchive(s3Config);
  const receipt = pdfReceipt();
  const meta = {
    ContentLength: receipt.bytes,
    ChecksumSHA256: Buffer.from(receipt.sha256, "hex").toString("base64"),
    ChecksumType: "FULL_OBJECT",
  };
  const calls: string[] = [];
  t.mock.method(
    S3Client.prototype,
    "send",
    async (cmd: GetObjectCommand | HeadObjectCommand) => {
      calls.push(cmd.constructor.name);
      if (cmd instanceof HeadObjectCommand) {
        assert.equal(cmd.input.Key, receipt.objectKey);
        assert.equal(cmd.input.ChecksumMode, "ENABLED");
        return meta;
      }
      assert.equal(cmd.input.Key, index);
      return {
        Body: {
          transformToByteArray: async () =>
            Buffer.from(JSON.stringify(receipt)),
        },
      };
    },
  );
  assert.equal(
    await archive.has({ ...row, docType: "MORTGAGE NO INTANGIBLE TAXES" }),
    true,
  );
  assert.deepEqual(calls, ["GetObjectCommand", "HeadObjectCommand"]);
  // Old jobs may use a numeric label. It isn't part of the document key.
  Object.assign(receipt, { docType: 1 });
  assert.equal(await archive.has(row), true);
  meta.ChecksumSHA256 = "wrong";
  await assert.rejects(archive.has(row), /corrupt/i);
  meta.ChecksumType = "COMPOSITE";
  assert.equal(await archive.has(row), true);
  meta.ContentLength--;
  await assert.rejects(archive.has(row), /corrupt/i);
  Object.assign(receipt, { files: null });
  await assert.rejects(archive.has(row), /manifest/i);
});

test("S3 checksum mismatch skips the archived PDF and starts the next missing download", async (t) => {
  const archive = createArchive(s3Config);
  const missing = { ...row, instrumentNumber: "55", requestIdentifier: "new" };
  const receipt = pdfReceipt();
  const calls: string[] = [];
  t.mock.method(
    S3Client.prototype,
    "send",
    async (cmd: GetObjectCommand | HeadObjectCommand) => {
      const key = cmd.input.Key!;
      calls.push(cmd.constructor.name + " " + key);
      if (cmd instanceof HeadObjectCommand) {
        if (key === receipt.objectKey)
          return {
            ContentLength: receipt.bytes,
            ChecksumSHA256: "different",
            ChecksumType: "FULL_OBJECT",
          };
        throw Object.assign(new Error(), {
          name: "NotFound",
          $metadata: { httpStatusCode: 404 },
        });
      }
      if (key !== index)
        throw Object.assign(new Error(), { name: "NoSuchKey" });
      return {
        Body: {
          transformToByteArray: async () =>
            Buffer.from(JSON.stringify(receipt)),
        },
      };
    },
  );
  const downloads: string[] = [];
  const result = await processBatch(
    [row, missing],
    archive.has,
    async (item) => {
      downloads.push(item.requestIdentifier);
      return "stored";
    },
  );
  assert.deepEqual(downloads, ["new"]);
  assert.deepEqual(result, { skipped: 1, audit: [0], result: "stored" });
  assert.ok(
    calls.every(
      (call) =>
        call.startsWith("HeadObjectCommand ") ||
        (call.startsWith("GetObjectCommand ") && call.endsWith("/index.json")),
    ),
  );
});

test("an existing S3 PDF without a receipt is left in place for audit", async (t) => {
  const archive = createArchive(s3Config);
  let denied = false;
  t.mock.method(
    S3Client.prototype,
    "send",
    async (cmd: GetObjectCommand | HeadObjectCommand) => {
      if (cmd instanceof HeadObjectCommand) {
        assert.equal(cmd.input.Key, prefix + pdf.name);
        if (denied) throw Object.assign(new Error(), { name: "AccessDenied" });
        return { ContentLength: pdf.bytes.length };
      }
      assert.equal(cmd.input.Key, index);
      throw Object.assign(new Error(), { name: "NoSuchKey" });
    },
  );
  const check = () =>
    processBatch([row], archive.has, async () =>
      assert.fail("unexpected portal fetch"),
    );
  assert.deepEqual(await check(), { skipped: 1, audit: [0] });
  denied = true;
  assert.deepEqual(await check(), { skipped: 0, result: "transient" });
});

test("S3 publishes conditional, checksummed objects and reads them back on conflict", async (t) => {
  const objects = new Map<string, Buffer>();
  t.mock.method(
    S3Client.prototype,
    "send",
    async (cmd: PutObjectCommand | GetObjectCommand | HeadObjectCommand) => {
      assert.equal(cmd.input.Bucket, s3Config.bucket);
      const key = cmd.input.Key!;
      const current = objects.get(key);
      if (cmd instanceof PutObjectCommand) {
        const body = cmd.input.Body as Buffer;
        assert.equal(
          cmd.input.ChecksumSHA256,
          Buffer.from(digest(body), "hex").toString("base64"),
        );
        assert.equal(
          cmd.input.ContentType,
          key.endsWith(".pdf") ? "application/pdf" : "application/json",
        );
        if (key.endsWith(".pdf")) assert.equal(cmd.input.IfNoneMatch, "*");
        if (current && cmd.input.IfNoneMatch === "*")
          throw Object.assign(new Error(), {
            $metadata: { httpStatusCode: 412 },
          });
        objects.set(key, body);
        return {};
      }
      if (!current) throw Object.assign(new Error(), { name: "NoSuchKey" });
      if (cmd instanceof HeadObjectCommand)
        return { ContentLength: current.length };
      return { Body: { transformToByteArray: async () => current } };
    },
  );
  const archive = createArchive(s3Config);
  // A second writer can finish the PDF after our check, before our conditional PUT.
  const raced = { ...row, instrumentNumber: "56", requestIdentifier: "raced" };
  const racedKey = "documents/FL/orange/2026/56/document.pdf";
  const other = Buffer.from("%PDF-1.7\nother\n%%EOF");
  objects.set(racedKey, other);
  await assert.rejects(archive.save(raced, [pdf], url, 1), /conflict/i);
  assert.deepEqual(objects.get(racedKey), other);
  await archive.save(row, [pdf], url, 1);
  assert.equal(await archive.has(row), true);
  await archive.put(prefix + pdf.name, pdf.bytes);
  await assert.rejects(archive.put(index, Buffer.from("{}")), /conflict/i);
  await archive.put(index, Buffer.from("{}"), true);
  assert.equal((await archive.get(index))?.toString(), "{}");
});

test("S3 lists every continuation page for the requested prefix", async (t) => {
  t.mock.method(
    S3Client.prototype,
    "send",
    async (cmd: ListObjectsV2Command) => {
      assert.equal(cmd.input.Prefix, "runs/");
      if (!cmd.input.ContinuationToken)
        return {
          Contents: [{ Key: "runs/1" }],
          IsTruncated: true,
          NextContinuationToken: "more",
        };
      assert.equal(cmd.input.ContinuationToken, "more");
      return { Contents: [{ Key: "runs/2" }] };
    },
  );
  assert.deepEqual(await collect(createArchive(s3Config).list("runs/")), [
    "runs/1",
    "runs/2",
  ]);
});

test("omits the opaque Hillsborough key from the stored source URL", async (t) => {
  const archive = await local(t);
  const endpoint =
    "https://publicaccess.hillsclerk.com/Public/ORIUtilities/OverlayWatermark/api/Watermark/";
  await archive.save(row, [pdf], endpoint + "private%2B%2F%3D", 0);
  assert.equal(
    JSON.parse((await archive.get(index))!.toString()).sourceUrl,
    endpoint,
  );
});

test("never publishes an unreadable receipt for invalid fetch metadata", async (t) => {
  const archive = await local(t);
  for (const duration of [NaN, -1, Infinity]) {
    await assert.rejects(archive.save(row, [pdf], url, duration), /duration/i);
  }
  await assert.rejects(
    archive.save(row, [pdf], "data:text/plain,secret", 1),
    /source URL/i,
  );
  assert.deepEqual(await collect(archive.list("")), []);
});

test("filesystem keys cannot follow symlinks to another namespace", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "archive-link-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const archive = createArchive({ provider: "filesystem", root });
  await archive.put("private/file", Buffer.from("data"));
  await symlink(join(root, "private"), join(root, "alias"));
  await symlink(join(root, "private/file"), join(root, "direct"));
  await assert.rejects(archive.get("alias/file"), /symlink/i);
  await assert.rejects(archive.get("direct"), /symlink/i);
  await assert.rejects(
    archive.put("alias/new", Buffer.from("data")),
    /symlink/i,
  );
});

test("rejects sparse page arrays and non-byte file payloads from handlers", async (t) => {
  const archive = await local(t);
  const sparse = [...pages];
  delete sparse[1];
  await assert.rejects(archive.save(row, sparse, url, 1), /part|page/i);
  const malformed = {
    ...pdf,
    bytes: pdf.bytes.toString() as unknown as Buffer,
  };
  await assert.rejects(archive.save(row, [malformed], url, 1), /bytes/i);
  assert.deepEqual(await collect(archive.list("")), []);
});

test("a changed watermark can replace an interrupted PDF before the receipt commits", async (t) => {
  const archive = await local(t);
  const key = prefix + pdf.name;
  const older = Buffer.from("%PDF-1.7\nolder watermark\n%%EOF\n");
  await archive.put(key, older);
  await archive.save(row, [pdf], url, 1);
  assert.deepEqual(await archive.get(key), pdf.bytes);
  assert.equal(await archive.has(row), true);
  await assert.rejects(
    archive.save(row, [{ ...pdf, bytes: older }], url, 2),
    /conflict/i,
  );
  assert.equal(await archive.has(row), true);
});
