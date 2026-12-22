import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  mkdir,
  mkdtemp,
  rename,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import type { Context, Service } from "@restatedev/restate-sdk";
import {
  createArchive,
  pageCheckpoint,
  pathFor,
  pathForStat,
} from "../src/archive.ts";
import type { Config, County } from "../src/config.ts";
import { services } from "../src/services.ts";

async function collect(keys: AsyncIterable<string>) {
  const result = [];
  for await (const key of keys) result.push(key);
  return result;
}

async function local(t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), "archive-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  return createArchive({ provider: "filesystem", root }, join(root, ".merge"));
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
  assert.equal(await archive.present(row), false);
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
  assert.equal(await archive.present(row), true);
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
    await assert.rejects(archive.present({ ...row, ...diff }), /conflict/i);
    await assert.rejects(
      archive.save({ ...row, ...diff }, pages, url, 1),
      /conflict/i,
    );
  }
  assert.equal(await archive.get(prefix + pages[0].name), null);
  await assert.rejects(
    archive.present({ ...row, county: "other/location" }),
    /key|identity/i,
  );
});

test("resumes an interrupted upload, preserves original receipt on retries and rejects changed parts", async (t) => {
  const archive = await local(t);
  await archive.put(prefix + pages[0].name, pages[0].bytes);
  assert.equal(await archive.present(row), false);
  await archive.save(row, pages, url, 2);
  const original = await archive.get(index);
  await archive.save(row, pages, url, 3);
  assert.deepEqual(await archive.get(index), original);
  await assert.rejects(archive.save(row, [pdf], url, 1), /conflict/i);
  // document.pdf is the page set's merge, never the conflicting download.
  const merged = JSON.parse(
    (await archive.get(prefix + "merged.json"))!.toString(),
  );
  assert.equal(digest((await archive.get(prefix + pdf.name))!), merged.sha256);
  assert.equal((await collect(archive.list(prefix))).length, 5);
});

test("concurrent retries agree on a single immutable receipt", async (t) => {
  const archive = await local(t);
  await Promise.all([1, 2, 3].map((n) => archive.save(row, [pdf], url, n)));
  assert.equal(await archive.present(row), true);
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
    await assert.rejects(archive.present(row), /manifest/i);
    await assert.rejects(archive.save(row, pages, url, 1), /manifest/i);
    assert.deepEqual(await archive.get(index), invalid);
  }
  await archive.put(index, Buffer.from("{"), true);
  await assert.rejects(archive.present(row), /manifest/i);
});

test("audit verifies individual content hashes, resume checks file metadata", async (t) => {
  const archive = await local(t);
  await archive.save(row, pages, url, 1);
  await archive.put(prefix + pages[1].name, pages[0].bytes, true);
  await assert.rejects(archive.audit(row), /corrupt|hash/i);
  await archive.put(prefix + pages[1].name, Buffer.alloc(1), true);
  await assert.rejects(archive.present(row), /corrupt/i);
  const empty = await local(t);
  await empty.put(index, (await archive.get(index))!);
  await assert.rejects(empty.present(row), { code: "ENOENT" });
});

test("explicit audits accept legacy PDFs after a clerk label change", async (t) => {
  const archive = await local(t);
  await archive.save(row, [pdf], url, 1);
  const receipt = JSON.parse((await archive.get(index))!.toString());
  delete receipt.files;
  receipt.docType = 1;
  await archive.put(index, Buffer.from(JSON.stringify(receipt)), true);
  assert.equal(await archive.audit({ ...row, docType: "MORTGAGE" }), true);
  receipt.files = null;
  await archive.put(index, Buffer.from(JSON.stringify(receipt)), true);
  await assert.rejects(archive.audit(row), /manifest/i);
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

test("pathFor and pathForStat resolve deep keys under symlinked roots and reject newly inserted or broken symlinks", async (t) => {
  const base = await mkdtemp(join(tmpdir(), "pathfor-"));
  t.after(() => rm(base, { recursive: true, force: true }));
  const realRoot = join(base, "real-root");
  const linkedRoot = join(base, "linked-root");
  const outside = join(base, "outside");
  await mkdir(join(realRoot, "a", "b", "c", "d"), { recursive: true });
  await mkdir(outside, { recursive: true });
  await symlink(realRoot, linkedRoot);
  await writeFile(join(realRoot, "a", "b", "c", "d", "existing.zip"), "ok");

  // Warm resolution through a symlinked root (like macOS /var -> /private/var).
  const hit = await pathForStat(linkedRoot, "a/b/c/d/existing.zip");
  assert.equal(hit.path, join(linkedRoot, "a/b/c/d/existing.zip"));
  assert.equal(hit.parentExists, true);
  assert.equal(hit.stat?.isFile(), true);

  const miss = await pathForStat(linkedRoot, "a/b/c/d/missing.zip");
  assert.equal(miss.path, join(linkedRoot, "a/b/c/d/missing.zip"));
  assert.equal(miss.parentExists, true);
  assert.equal(miss.stat, null);

  // Broken leaf symlink and valid leaf symlink are both rejected.
  await symlink(
    join(outside, "nope"),
    join(realRoot, "a", "b", "c", "d", "broken-leaf"),
  );
  await assert.rejects(pathFor(linkedRoot, "a/b/c/d/broken-leaf"), /symlink/i);

  // Replacing an existing warm directory with a symlink is caught immediately.
  await rename(join(realRoot, "a", "b", "c"), join(base, "moved-c"));
  await symlink(join(base, "moved-c"), join(realRoot, "a", "b", "c"));
  await assert.rejects(pathFor(linkedRoot, "a/b/c/d/existing.zip"), /symlink/i);
  await assert.rejects(pathFor(linkedRoot, "a/b/c/d/missing.zip"), /symlink/i);

  // Symlink pointing to a regular file before another segment throws symlink, not ENOTDIR.
  await writeFile(join(outside, "regular"), "x");
  await symlink(join(outside, "regular"), join(realRoot, "a", "file-link"));
  await assert.rejects(pathFor(linkedRoot, "a/file-link/child"), /symlink/i);

  // Broken intermediate symlink is rejected even though realpath returns ENOENT.
  await symlink(join(outside, "missing-dir"), join(realRoot, "a", "dead-dir"));
  await assert.rejects(pathFor(linkedRoot, "a/dead-dir/child"), /symlink/i);

  // Regular file as intermediate parent (no symlink) still throws ENOTDIR.
  await writeFile(join(realRoot, "a", "plain-file"), "x");
  await assert.rejects(pathFor(linkedRoot, "a/plain-file/child"), {
    code: "ENOTDIR",
  });

  // Non-existent root resolves without error and warms once created.
  const futureRoot = join(base, "future-root");
  const notYet = await pathForStat(futureRoot, "x/y/z.zip");
  assert.equal(notYet.path, join(futureRoot, "x/y/z.zip"));
  assert.equal(notYet.parentExists, false);
  assert.equal(notYet.stat, null);
  await mkdir(join(futureRoot, "x", "y"), { recursive: true });
  const created = await pathForStat(futureRoot, "x/y/z.zip");
  assert.equal(created.parentExists, true);
  assert.equal(created.stat, null);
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
  assert.equal(await archive.present(row), true);
  await assert.rejects(
    archive.save(row, [{ ...pdf, bytes: older }], url, 2),
    /conflict/i,
  );
  assert.equal(await archive.present(row), true);
});

test("restart reuses complete PNGs of a partial document and clears the checkpoint only after publication", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "pages-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const checkpoint = () => pageCheckpoint(root, row, 1);
  let calls = 0;
  const fetchPage = async () => {
    calls++;
    return pages[0].bytes;
  };
  await checkpoint().page(pages[0].name, "/images/page-a.png", fetchPage);
  const retry = checkpoint();
  assert.deepEqual(
    await retry.page(pages[0].name, "/images/page-a.png", fetchPage),
    pages[0].bytes,
  );
  assert.equal(calls, 1);
  await retry.complete();
  await checkpoint().page(pages[0].name, "/images/page-a.png", fetchPage);
  assert.equal(calls, 2);
});

test("a worker retry skips the published document and clears only its generation's leftover pages", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "published-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const cfg: Config = {
    nodeId: "test",
    storage: { provider: "filesystem", root },
    heartbeat: false,
    counties: {},
  };
  const c = {
    county: row.county,
    generation: 1,
    browser: { engine: "camoucat" },
  } as County;
  const png = pages[0];
  const page = (generation: number, download: () => Promise<Buffer>) =>
    pageCheckpoint(join(root, ".pages"), row, generation).page(
      png.name,
      "/images/1.png",
      download,
    );
  await page(1, async () => png.bytes);
  await page(2, async () => png.bytes);
  // Simulate a crash after publication but before completing the checkpoint.
  await createArchive(cfg.storage, join(root, ".merge")).save(
    row,
    [png],
    url,
    1,
    1,
  );
  const app = services(cfg, "http://localhost", async () => cfg);
  t.after(async () => {
    await app.close();
  });
  const worker = app.definitions.find((d) => d.name === "DocumentWorker")!;
  const { service } = worker as unknown as { service: Service<typeof worker> };
  const ctx = {
    run: async (_: string, fn: () => unknown) => fn(),
  } as unknown as Context;
  assert.deepEqual(
    await service.fetch(ctx, { c, rows: [row], archiveOnly: true }),
    ["skipped"],
  );
  const uncached = async () => {
    throw Error("uncached");
  };
  await assert.rejects(page(1, uncached), /uncached/);
  assert.deepEqual(await page(2, uncached), png.bytes);
});

test("partial pages are private and isolated by generation, row and remote image path", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "pages-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const first = pageCheckpoint(root, row, 1);
  const png = pages[0];
  const file = "/images/1.png";
  const wrong = () => Promise.resolve(Buffer.from("forbidden"));
  await assert.rejects(first.page(png.name, file, wrong), /Invalid PNG/);
  await first.page(png.name, file, async () => png.bytes);
  await assert.rejects(
    pageCheckpoint(root, row, 2).page(png.name, file, wrong),
  );
  await assert.rejects(
    pageCheckpoint(root, { ...row, requestIdentifier: "new" }, 1).page(
      png.name,
      file,
      wrong,
    ),
  );
  await assert.rejects(first.page(png.name, "/images/different.png", wrong));
  await assert.rejects(
    first.page(png.name, file + "?token=x", async () => png.bytes),
    /identity/,
  );
});
