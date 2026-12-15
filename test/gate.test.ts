// The node's part of the readiness gate: a reproducible sample, each document extracted into the
// gate's own prefix. The verdict is the mortgage package's (tested in county-scripts).
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { type Ocr, type OcrPage } from "../src/extraction.ts";
import { gateDocument, recordKey, sampleDocuments } from "../src/gate.ts";
import type { OcrItem } from "../src/mortgage-package.ts";
import { fakeLoaded, fakePackage } from "./fake-mortgage.ts";

// ---------- the gate, with a fake OCR engine ----------

function memoryStore(files: Record<string, string>) {
  const data = new Map<string, Buffer>(
    Object.entries(files).map(([k, v]) => [k, Buffer.from(v, "latin1")]),
  );
  return {
    data,
    async get(key: string) {
      return data.get(key) ?? null;
    },
    async put(key: string, value: Buffer, replace = false) {
      if (!replace && data.has(key)) throw Error("Archive conflict at " + key);
      data.set(key, value);
    },
    async *list(prefix: string) {
      for (const key of [...data.keys()].sort())
        if (key.startsWith(prefix)) yield key;
    },
  };
}
const lines = (text: string): OcrItem[] =>
  text.split("\n").map((t, i) => [t, 0.1, 0.05 + i * 0.03, 0.012, 0.8, 1]);

function county(texts: string[]) {
  const files: Record<string, string> = {};
  texts.forEach((t, i) => {
    const b = `documents/TX/sample/2026/D${i}/`;
    files[b + "index.json"] = JSON.stringify({
      requestIdentifier: "sample:D" + i,
      instrumentNumber: "D" + i,
      county: "sample",
      state: "TX",
      recordDate: "2026-04-05",
      contentType: "image/png",
      files: [{ key: b + "page-0001.png" }],
    });
    files[b + "page-0001.png"] = "\x89PNG\r\n\x1a\n" + t;
  });
  const store = memoryStore(files);
  // The fake engine "reads" the text written in the temporary page file it is given.
  const ocr: Ocr = async (paths) => ({
    pages: await Promise.all(
      paths.map(async (p): Promise<OcrPage> => {
        const items = lines((await readFile(p, "latin1")).slice(8));
        return { vision: items, livetext: items };
      }),
    ),
    livetext: true,
    seconds: 0.1,
  });
  return { store, ocr };
}

test("sample the same documents for the same seed", async () => {
  const { store } = county(["a", "b", "c", "d"]);
  const one = await sampleDocuments(
    store.list,
    "TX",
    "sample",
    [2026],
    2,
    "seed",
  );
  assert.equal(one.length, 2);
  assert.deepEqual(
    await sampleDocuments(store.list, "TX", "sample", [2026], 2, "seed"),
    one,
  );
  assert.equal(
    (await sampleDocuments(store.list, "TX", "sample", [2026, 2025], 10, "x"))
      .length,
    4,
  );
});

test("sample the same documents for the same seed", async () => {
  const { store } = county(["a", "b", "c", "d"]);
  const one = await sampleDocuments(
    store.list,
    "TX",
    "sample",
    [2026],
    2,
    "seed",
  );
  assert.equal(one.length, 2);
  assert.deepEqual(
    await sampleDocuments(store.list, "TX", "sample", [2026], 2, "seed"),
    one,
  );
  assert.equal(
    (await sampleDocuments(store.list, "TX", "sample", [2026, 2025], 10, "x"))
      .length,
    4,
  );
});

test("extract a sample into the gate's prefix, never the extraction output", async () => {
  const { store, ocr } = county([
    "AMOUNT 209000",
    "AMOUNT 209000",
    "no amount",
  ]);
  const bases = await sampleDocuments(
    store.list,
    "TX",
    "sample",
    [2026],
    50,
    "s",
  );
  const docs = [];
  for (const b of bases)
    docs.push(
      await gateDocument(store, ocr, fakeLoaded, b, "gates/sample/test-1/g1"),
    );
  assert.equal(docs.length, 3);
  assert.ok(store.data.has(recordKey("gates/sample/test-1/g1", bases[0])));
  assert.ok(![...store.data.keys()].some((k) => k.startsWith("extracted/")));
  // The package decides: two of three amounts filled passes its 50% fill threshold.
  assert.equal(
    fakePackage.gateReport(docs, fakePackage.gateThresholds).verdict,
    "PASS",
  );
  // A document whose page is gone is reported, not a crash.
  store.data.set(bases[0] + "page-0001.png", Buffer.from("not an image"));
  const unread = await gateDocument(
    store,
    ocr,
    fakeLoaded,
    bases[0],
    "gates/sample/test-1/g2",
  );
  assert.notEqual(unread.status, "extracted");
});
