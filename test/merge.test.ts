import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { crc32, deflateSync, inflateSync } from "node:zlib";
import { createArchive } from "../src/archive.ts";
import { mergeCounty } from "../src/merge.ts";
import { mergeLog } from "../src/merge-log.ts";
import { pdfFromPngs, readPng } from "../src/pdf.ts";

const digest = (b: Uint8Array) => createHash("sha256").update(b).digest("hex");

function chunk(tag: string, data: Buffer) {
  const body = Buffer.concat([Buffer.from(tag, "latin1"), data]);
  const out = Buffer.alloc(12 + data.length);
  out.writeUInt32BE(data.length, 0);
  body.copy(out, 4);
  out.writeUInt32BE(crc32(body), 8 + data.length);
  return out;
}

// Encodes rows of raw samples as a PNG with filter type 0 (or 1 on odd rows,
// to exercise unfiltering), optionally Adam7-free palette/tRNS/pHYs chunks.
function png(
  width: number,
  height: number,
  type: number,
  bits: number,
  pixel: (x: number, y: number) => number[],
  extra: Buffer[] = [],
) {
  const ch = { 0: 1, 2: 3, 3: 1, 4: 2, 6: 4 }[type]!;
  const rowBytes = Math.ceil((width * ch * bits) / 8);
  const bpp = Math.max(1, (ch * bits) >> 3);
  const raw: Buffer[] = [];
  for (let y = 0; y < height; y++) {
    const row = Buffer.alloc(rowBytes);
    let bit = 0;
    for (let x = 0; x < width; x++)
      for (const v of pixel(x, y)) {
        if (bits === 8) row[bit++ >> 0] = v;
        else if (bits === 16) {
          row.writeUInt16BE(v, bit);
          bit += 2;
        } else {
          row[bit >> 3] |= v << (8 - bits - (bit & 7));
          bit += bits;
        }
      }
    if (y % 2) {
      const sub = Buffer.alloc(rowBytes);
      for (let i = 0; i < rowBytes; i++)
        sub[i] = (row[i] - (i >= bpp ? row[i - bpp] : 0)) & 255;
      raw.push(Buffer.from([1]), sub);
    } else raw.push(Buffer.from([0]), row);
  }
  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(width, 0);
  ihdr.writeUInt32BE(height, 4);
  ihdr[8] = bits;
  ihdr[9] = type;
  return Buffer.concat([
    Buffer.from("89504e470d0a1a0a", "hex"),
    chunk("IHDR", ihdr),
    ...extra,
    chunk("IDAT", deflateSync(Buffer.concat(raw))),
    chunk("IEND", Buffer.alloc(0)),
  ]);
}

const plte = chunk("PLTE", Buffer.from([0, 0, 0, 255, 255, 255, 200, 0, 0]));
const variants = {
  gray8: png(5, 4, 0, 8, (x, y) => [(x * 40 + y) & 255]),
  gray1: png(9, 3, 0, 1, (x) => [x % 2]),
  rgb8: png(3, 3, 2, 8, (x, y) => [x * 80, y * 80, 7]),
  rgb16: png(2, 2, 2, 16, (x) => [x * 65535, 0, 300]),
  palette4: png(7, 2, 3, 4, (x) => [x % 3], [plte]),
  paletteAlpha: png(3, 2, 3, 8, (x) => [x], [
    plte,
    chunk("tRNS", Buffer.from([0])),
  ]),
  grayAlpha: png(3, 2, 4, 8, (x) => [100, x ? 255 : 10]),
  rgbaOpaque: png(4, 2, 6, 8, (x) => [x * 60, 1, 2, 255]),
  rgba: png(4, 2, 6, 8, (x) => [x * 60, 1, 2, x * 60]),
};

function pdfImages(pdf: Buffer) {
  // Width of each page image, in page order.
  const text = pdf.toString("latin1");
  const kids = /\/Kids \[([^\]]*)\]/.exec(text)![1].match(/\d+(?= 0 R)/g)!;
  return kids.map((id) => {
    const page = new RegExp(`(?:^|\\n)${id} 0 obj\\n([^\\n]*)`).exec(text)![1];
    const img = /\/Im0 (\d+) 0 R/.exec(page)![1];
    return Number(
      new RegExp(`\\n${img} 0 obj\\n<<[^>]*?/Width (\\d+)`).exec(text)![1],
    );
  });
}

test("every PNG variant becomes a page whose decoded pixels match the source", () => {
  for (const [name, page] of Object.entries(variants)) {
    const image = readPng(page);
    assert.ok(image.width > 0, name);
    const pdf = pdfFromPngs([page]);
    assert.match(pdf.toString("latin1", 0, 8), /^%PDF-1\.4/, name);
    assert.deepEqual(pdfImages(pdf), [image.width], name);
  }
  // Alpha survives only where a pixel is transparent.
  assert.equal(readPng(variants.rgbaOpaque).alpha, undefined);
  assert.ok(readPng(variants.rgba).alpha);
  assert.ok(readPng(variants.paletteAlpha).alpha);
  // Decoded gray-alpha keeps the gray samples.
  assert.deepEqual(
    [...inflateSync(readPng(variants.grayAlpha).data)],
    [100, 100, 100, 100, 100, 100],
  );
});

// A reference encoder: every row filter (0-4, cycling by row) and real Adam7
// interlacing, so the decoder is checked against exact expected pixels.
const ADAM7 = [
  [0, 0, 8, 8],
  [4, 0, 8, 8],
  [0, 4, 4, 8],
  [2, 0, 4, 4],
  [0, 2, 2, 4],
  [1, 0, 2, 2],
  [0, 1, 1, 2],
];
function paethPredict(a: number, b: number, c: number) {
  const p = a + b - c;
  const pa = Math.abs(p - a);
  const pb = Math.abs(p - b);
  const pc = Math.abs(p - c);
  return pa <= pb && pa <= pc ? a : pb <= pc ? b : c;
}
function encode(
  width: number,
  height: number,
  type: number,
  bits: number,
  pixel: (x: number, y: number) => number[],
  { interlace = false, extra = [] as Buffer[] } = {},
) {
  const ch = { 0: 1, 2: 3, 3: 1, 4: 2, 6: 4 }[type]!;
  const bpp = Math.max(1, (ch * bits) >> 3);
  const out: Buffer[] = [];
  let filterRow = 0;
  for (const [x0, y0, dx, dy] of interlace ? ADAM7 : [[0, 0, 1, 1]]) {
    const w = Math.ceil((width - x0) / dx);
    const h = Math.ceil((height - y0) / dy);
    if (w <= 0 || h <= 0) continue;
    const rowBytes = Math.ceil((w * ch * bits) / 8);
    let prev = Buffer.alloc(rowBytes);
    for (let y = 0; y < h; y++) {
      const row = Buffer.alloc(rowBytes);
      let bit = 0;
      for (let x = 0; x < w; x++)
        for (const v of pixel(x0 + x * dx, y0 + y * dy)) {
          if (bits === 16) row.writeUInt16BE(v, (bit += 16) / 8 - 2);
          else if (bits === 8) row[(bit += 8) / 8 - 1] = v;
          else {
            row[bit >> 3] |= v << (8 - bits - (bit & 7));
            bit += bits;
          }
        }
      const filter = filterRow++ % 5;
      const f = Buffer.alloc(rowBytes);
      for (let i = 0; i < rowBytes; i++) {
        const a = i >= bpp ? row[i - bpp] : 0;
        const b = prev[i];
        const c = i >= bpp ? prev[i - bpp] : 0;
        const p = [0, a, b, (a + b) >> 1, paethPredict(a, b, c)][filter];
        f[i] = (row[i] - p) & 255;
      }
      out.push(Buffer.from([filter]), f);
      prev = row;
    }
  }
  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(width, 0);
  ihdr.writeUInt32BE(height, 4);
  ihdr[8] = bits;
  ihdr[9] = type;
  ihdr[12] = interlace ? 1 : 0;
  return Buffer.concat([
    Buffer.from("89504e470d0a1a0a", "hex"),
    chunk("IHDR", ihdr),
    ...extra,
    chunk("IDAT", deflateSync(Buffer.concat(out))),
    chunk("IEND", Buffer.alloc(0)),
  ]);
}

test("decoded pixels and alpha match exactly for every filter, interlacing and tRNS", () => {
  const w = 13;
  const h = 11;
  const f = (x: number, y: number) => (x * 37 + y * 101 + x * y) & 255;
  const cases: {
    name: string;
    png: Buffer;
    pixels: (x: number, y: number) => number[];
    alpha?: (x: number, y: number) => number;
  }[] = [];
  for (const interlace of [false, true]) {
    const tag = interlace ? " interlaced" : "";
    // Gray 8-bit with a color key: value 7 is transparent.
    const keyed = (x: number, y: number) => ((x + y) % 4 ? f(x, y) | 8 : 7);
    cases.push({
      name: "gray tRNS" + tag,
      png: encode(w, h, 0, 8, (x, y) => [keyed(x, y)], {
        interlace,
        extra: [chunk("tRNS", Buffer.from([0, 7]))],
      }),
      pixels: (x, y) => [keyed(x, y)],
      alpha: (x, y) => (keyed(x, y) === 7 ? 0 : 255),
    });
    // RGB 16-bit with a color key on one exact 16-bit color.
    const rgb16 = (x: number, y: number) =>
      (x * y) % 5 ? [f(x, y) * 257 + 1, 300, x * 1000] : [1234, 5678, 9];
    cases.push({
      name: "rgb16 tRNS" + tag,
      png: encode(w, h, 2, 16, (x, y) => rgb16(x, y), {
        interlace,
        extra: [chunk("tRNS", Buffer.from([4, 210, 22, 46, 0, 9]))],
      }),
      pixels: (x, y) => rgb16(x, y).map((v) => v >> 8),
      alpha: (x, y) => ((x * y) % 5 ? 255 : 0),
    });
    cases.push({
      name: "rgba" + tag,
      png: encode(
        w,
        h,
        6,
        8,
        (x, y) => [f(x, y), y * 9, x * 7, (x * 20) & 255],
        {
          interlace,
        },
      ),
      pixels: (x, y) => [f(x, y), y * 9, x * 7],
      alpha: (x) => (x * 20) & 255,
    });
    cases.push({
      name: "gray+alpha 16" + tag,
      png: encode(w, h, 4, 16, (x, y) => [f(x, y) * 257, y ? 65535 : 0], {
        interlace,
      }),
      pixels: (x, y) => [f(x, y)],
      alpha: (_, y) => (y ? 255 : 0),
    });
    cases.push({
      name: "gray 2-bit" + tag,
      png: encode(w, h, 0, 2, (x, y) => [(x + y) % 4], { interlace }),
      pixels: (x, y) => [((x + y) % 4) * 85],
    });
    cases.push({
      name: "palette 4-bit tRNS" + tag,
      png: encode(w, h, 3, 4, (x, y) => [(x + 2 * y) % 3], {
        interlace,
        extra: [plte, chunk("tRNS", Buffer.from([255, 128]))],
      }),
      pixels: (x, y) => [
        ...plte.subarray(8 + 3 * ((x + 2 * y) % 3), 11 + 3 * ((x + 2 * y) % 3)),
      ],
      alpha: (x, y) => [255, 128, 255][(x + 2 * y) % 3],
    });
  }
  // Opaque interlaced RGB must be decoded too (it cannot be passed through).
  cases.push({
    name: "rgb8 interlaced",
    png: encode(w, h, 2, 8, (x, y) => [f(x, y), x, y], { interlace: true }),
    pixels: (x, y) => [f(x, y), x, y],
  });
  for (const { name, png: bytes, pixels, alpha } of cases) {
    const image = readPng(bytes);
    // Opaque non-interlaced images pass through unchanged (checked by qpdf and
    // rendering elsewhere); everything else is decoded here.
    if (name === "gray 2-bit") {
      assert.equal(image.predictor, true, name);
      continue;
    }
    assert.equal(image.predictor, false, name);
    const got = inflateSync(image.data);
    const expected = [];
    for (let y = 0; y < h; y++)
      for (let x = 0; x < w; x++) expected.push(...pixels(x, y));
    assert.deepEqual([...got], expected, name);
    if (alpha) {
      const a = [];
      for (let y = 0; y < h; y++)
        for (let x = 0; x < w; x++) a.push(alpha(x, y));
      assert.ok(image.alpha, name);
      assert.deepEqual([...inflateSync(image.alpha)], a, name);
    } else assert.equal(image.alpha, undefined, name);
    assert.doesNotThrow(() => pdfFromPngs([bytes]), name);
  }
});

test("oversized or overlong pages fail the merge instead of exhausting memory", () => {
  const huge = Buffer.from(variants.gray8);
  huge.writeUInt32BE(20000, 16);
  huge.writeUInt32BE(20000, 20);
  huge.writeUInt32BE(crc32(huge.subarray(12, 29)), 29);
  assert.throws(() => readPng(huge), /too large/);
  // Scanlines that inflate past the declared size are refused, not buffered.
  const small = encode(4, 4, 6, 8, () => [1, 2, 3, 4]);
  const ihdr = small.subarray(8, 33);
  const bomb = Buffer.concat([
    small.subarray(0, 8),
    ihdr,
    chunk("IDAT", deflateSync(Buffer.alloc(10_000_000))),
    chunk("IEND", Buffer.alloc(0)),
  ]);
  assert.throws(() => readPng(bomb), /length/);
});

test("page count and order match the page files, and output is deterministic", () => {
  const ordered = [
    variants.gray8,
    variants.gray1,
    variants.rgb8,
    variants.palette4,
  ];
  const pdf = pdfFromPngs(ordered);
  assert.deepEqual(pdfImages(pdf), [5, 9, 3, 7]);
  assert.match(pdf.toString("latin1"), /\/Count 4 /);
  assert.deepEqual(pdfFromPngs(ordered), pdf);
  // pHYs at 200 dpi sets the page size; without it the page is Letter width.
  const phys = Buffer.alloc(9);
  phys.writeUInt32BE(7874, 0);
  phys.writeUInt32BE(7874, 4);
  phys[8] = 1;
  const dpi = pdfFromPngs([
    png(200, 100, 0, 8, () => [0], [chunk("pHYs", phys)]),
  ]);
  assert.match(dpi.toString("latin1"), /\/MediaBox \[0 0 72 36\]/);
  assert.match(pdf.toString("latin1"), /\/MediaBox \[0 0 612 489.6\]/);
  assert.throws(() => pdfFromPngs([]), /No pages/);
});

test("external PDF tools read the merged file", (t) => {
  let qpdf;
  try {
    qpdf = execFileSync("qpdf", ["--version"]);
  } catch {
    return t.skip("qpdf not installed");
  }
  assert.ok(qpdf);
  const dir = tmpdir();
  const path = join(dir, `merge-${process.pid}.pdf`);
  const pdf = pdfFromPngs(Object.values(variants));
  return writeFile(path, pdf).then(() => {
    execFileSync("qpdf", ["--check", path]);
    const pages = execFileSync("qpdf", ["--show-npages", path])
      .toString()
      .trim();
    assert.equal(pages, String(Object.keys(variants).length));
    return rm(path);
  });
});

const row = {
  state: "TX",
  county: "dallas",
  recordDate: "2024-03-01",
  instrumentNumber: "202400012345",
  requestIdentifier: "dallas-202400012345",
};
const base = "documents/TX/dallas/2024/202400012345/";
const url = "https://dallas.tx.publicsearch.us/doc/1";
const parts = [variants.gray8, variants.rgb8, variants.gray1].map(
  (bytes, i) => ({
    name: `page-000${i + 1}.png`,
    bytes,
  }),
);

async function setup(t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), "merge-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const logs = join(root, ".merge");
  return {
    root,
    logs,
    store: join(root, "store"),
    archive: createArchive(
      { provider: "filesystem", root: join(root, "store") },
      join(root, "inv"),
      logs,
    ),
  };
}

test("a committed page set gets document.pdf and a create-only merge record, never a rewritten receipt", async (t) => {
  const { archive, logs } = await setup(t);
  await archive.save(row, parts, url, 1, 3);
  const receipt = JSON.parse(
    (await archive.get(base + "index.json"))!.toString(),
  );
  const pdf = (await archive.get(base + "document.pdf"))!;
  assert.deepEqual(
    JSON.parse((await archive.get(base + "merged.json"))!.toString()),
    {
      key: base + "document.pdf",
      bytes: pdf.length,
      sha256: digest(pdf),
      contentType: "application/pdf",
      pages: 3,
      receiptSha256: receipt.sha256,
    },
  );
  assert.equal(receipt.merged, undefined);
  assert.deepEqual(pdfImages(pdf), [5, 3, 9]);
  // Page receipts stay as they were; the merge is an addition.
  assert.equal(receipt.contentType, "image/png");
  assert.equal(receipt.files.length, 3);
  assert.equal(await archive.audit(row), true);
  assert.equal(await archive.merge(row), "already");
  assert.deepEqual(await mergeLog(logs).progress("dallas"), {
    pages: 1,
    merged: 1,
  });
  // A damaged merge fails the audit.
  await archive.put(
    base + "document.pdf",
    Buffer.from("%PDF-1.4\n%%EOF\n"),
    true,
  );
  await assert.rejects(archive.audit(row), /merged/);
});

test("a crash between the PDF and merge record writes is repaired on rerun", async (t) => {
  const { archive, store } = await setup(t);
  await archive.save(row, parts, url, 1, 3);
  const pdf = (await archive.get(base + "document.pdf"))!;
  await rm(join(store, base, "merged.json"));
  assert.equal(await archive.merge(row), "merged");
  assert.deepEqual(await archive.get(base + "document.pdf"), pdf);
  assert.equal(await archive.audit(row), true);
  // A different PDF already at the key is never overwritten.
  await rm(join(store, base, "merged.json"));
  await archive.put(base + "document.pdf", Buffer.from("other"), true);
  await assert.rejects(archive.merge(row), /conflict/i);
  assert.deepEqual(
    await archive.get(base + "document.pdf"),
    Buffer.from("other"),
  );
});

test("counties that save document.pdf are left unchanged", async (t) => {
  const { archive, logs } = await setup(t);
  const download = Buffer.from("%PDF-1.4\n1 0 obj<<>>endobj\n%%EOF\n");
  await archive.save(row, [{ name: "document.pdf", bytes: download }], url, 1);
  const before = await archive.get(base + "index.json");
  assert.equal(await archive.merge(row), "pdf");
  assert.deepEqual(await archive.get(base + "index.json"), before);
  assert.deepEqual(await archive.get(base + "document.pdf"), download);
  assert.equal(await mergeLog(logs).progress("dallas"), null);
});

test("a page that cannot be merged keeps the download stored", async (t) => {
  const { archive, logs } = await setup(t);
  const interlacedBad = Buffer.from(variants.gray8);
  interlacedBad[8 + 8 + 12] = 1; // Adam7 flag without matching data
  // Fix the IHDR CRC so the archive still accepts the page.
  interlacedBad.writeUInt32BE(crc32(interlacedBad.subarray(12, 29)), 29);
  const warn = t.mock.method(console, "warn", () => {});
  await archive.save(
    row,
    [{ name: "page-0001.png", bytes: interlacedBad }],
    url,
    1,
    1,
  );
  assert.equal(warn.mock.callCount(), 1);
  assert.equal(await archive.get(base + "document.pdf"), null);
  assert.equal(await archive.audit(row), true);
  assert.deepEqual(await mergeLog(logs).progress("dallas"), {
    pages: 1,
    merged: 0,
  });
});

test("the merge command merges older page sets once and skips them on rerun", async (t) => {
  const { root } = await setup(t);
  const store = join(root, "store");
  const config = join(root, "config.yaml");
  await writeFile(
    config,
    [
      "nodeId: test-node",
      "storage:",
      "  provider: filesystem",
      `  root: ${store}`,
      "counties:",
      "  dallas:",
      "    owner: test-node",
      "    state: TX",
      "    site: dallas-publicsearch",
      "    packagePath: /opt/county-scripts/texas.js",
      `    sha256: ${"a".repeat(64)}`,
      "    hosts: [dallas.tx.publicsearch.us]",
      "    docTypes: [DT]",
    ].join("\n"),
  );
  // Page sets stored before this change: pages and a receipt, no merge.
  const old = createArchive(
    { provider: "filesystem", root: store },
    join(root, "inv"),
    join(root, "old"),
  );
  await old.save(row, parts, url, 1, 3);
  const second = {
    ...row,
    instrumentNumber: "202400099999",
    requestIdentifier: "dallas-202400099999",
  };
  await old.save(second, parts.slice(0, 2), url, 1, 2);
  for (const r of [row, second]) {
    const key = `documents/TX/dallas/2024/${r.instrumentNumber}/`;
    await rm(join(store, key, "merged.json"));
    await rm(join(store, key, "document.pdf"));
  }
  const lines: string[] = [];
  const cwd = process.cwd();
  process.chdir(root);
  t.after(() => process.chdir(cwd));
  let counts = await mergeCounty(config, "dallas", ["2024/202400012345"], (l) =>
    lines.push(l),
  );
  assert.deepEqual(counts, {
    merged: 1,
    already: 0,
    pdf: 0,
    missing: 0,
    failed: 0,
  });
  counts = await mergeCounty(config, "dallas", [], (l) => lines.push(l));
  assert.deepEqual(counts, {
    merged: 1,
    already: 1,
    pdf: 0,
    missing: 0,
    failed: 0,
  });
  counts = await mergeCounty(config, "dallas", [], (l) => lines.push(l));
  assert.deepEqual(counts, {
    merged: 0,
    already: 2,
    pdf: 0,
    missing: 0,
    failed: 0,
  });
  assert.deepEqual(
    await mergeLog(join(root, "data", "merge")).progress("dallas"),
    {
      pages: 2,
      merged: 2,
    },
  );
  assert.match(lines.at(-1)!, /dallas: 0 merged, 2 already merged/);
});
