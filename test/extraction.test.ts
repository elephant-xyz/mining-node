// The node's part of extraction: OCR the archived pages, hand them to the mortgage package and
// store what it returns. The package's rules are tested in county-scripts; a fake one stands in.
// Invented text only.
import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, writeFileSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  extractDocument,
  isPageFile,
  macOcr,
  pending,
  type Ocr,
  type OcrPage,
} from "../src/extraction.ts";
import type { OcrItem } from "../src/mortgage-package.ts";
import { readConfig } from "../src/config.ts";
import { fakeLoaded } from "./fake-mortgage.ts";

function memoryStore(files: Record<string, string | Buffer>) {
  const data = new Map<string, Buffer>(
    Object.entries(files).map(([k, v]) => [k, Buffer.from(v)]),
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
      for (const key of data.keys()) if (key.startsWith(prefix)) yield key;
    },
  };
}

const lines = (text: string): OcrItem[] =>
  text.split("\n").map((t, i) => [t, 0.1, 0.05 + i * 0.03, 0.012, 0.8, 1]);
const base = "documents/TX/sample/2026/D1/";
const manifest = {
  requestIdentifier: "sample:D1",
  instrumentNumber: "D1",
  county: "sample",
  state: "TX",
  recordDate: "2026-11-10",
  docType: "DEED OF TRUST",
  contentType: "image/png",
  files: [1, 2, 3, 4].map((n) => ({ key: base + `page-000${n}.png` })),
};
// A stored page starts with the PNG signature; the fake engine reads the text after it.
const PNG = "\x89PNG\r\n\x1a\n";
const png = (text: string) => Buffer.from(PNG + text, "latin1");
const store = () =>
  memoryStore({
    [base + "index.json"]: JSON.stringify(manifest),
    [base + "page-0001.png"]: png("DEED OF TRUST"),
    [base + "page-0002.png"]: png("AMOUNT 325000"),
    [base + "page-0003.png"]: png("PARCEL 01234-567"),
    [base + "page-0004.png"]: png("not read: the package reads three pages"),
  });
function fakeOcr(seen: string[][]): Ocr {
  return async (files, _pages, engines) => {
    seen.push(files.map((f) => f.split("/").at(-1)!));
    return {
      pages: await Promise.all(
        files.map(async (f): Promise<OcrPage> => {
          const items = lines((await readFile(f, "latin1")).slice(8));
          return Object.fromEntries(engines.map((e) => [e, items]));
        }),
      ),
      livetext: true,
      seconds: 0.5,
    };
  };
}

test("extract a stored document with the package and keep its page texts", async () => {
  const s = store();
  const seen: string[][] = [];
  const status = await extractDocument(s, base, fakeOcr(seen), fakeLoaded);
  assert.equal(status, "extracted");
  // One OCR call over the pages the package asks for.
  assert.deepEqual(seen, [["page-0001.png", "page-0002.png", "page-0003.png"]]);
  const record = JSON.parse(
    s.data.get("extracted/TX/sample/2026/D1.json")!.toString(),
  );
  assert.equal(record.instrumentNumber, "D1");
  assert.equal(record.recordDate, "2026-11-10");
  assert.equal(record.loan_amount, 325000);
  assert.equal(record.parcel_id, "01234-567");
  assert.equal(record.needs_review, false);
  assert.deepEqual(record.method.package, {
    name: "mortgage",
    version: "test-1",
    sha256: "b".repeat(64),
  });
  assert.deepEqual(record.method.engines, ["vision", "livetext"]);
  // The page texts, per engine, ordered by the package: the CLI's captures later.
  const pages = JSON.parse(
    s.data.get("extracted/TX/sample/2026/D1.pages.json")!.toString(),
  );
  assert.deepEqual(pages[1], {
    vision: "AMOUNT 325000",
    livetext: "AMOUNT 325000",
  });
  assert.equal(
    await extractDocument(s, base, fakeOcr([]), fakeLoaded),
    "exists",
  );
});

test("skip a stored page that is a county error text, not an image", async () => {
  const s = store();
  s.data.set(
    base + "page-0002.png",
    Buffer.from("Fatal System Error: <pre>System.Web.HttpException</pre>"),
  );
  const seen: string[][] = [];
  const status = await extractDocument(s, base, fakeOcr(seen), fakeLoaded);
  assert.deepEqual(seen[0], [
    "page-0001.png",
    "page-0003.png",
    "page-0004.png",
  ]);
  const record = JSON.parse(
    s.data.get("extracted/TX/sample/2026/D1.json")!.toString(),
  );
  assert.equal(status, "review");
  assert.ok(
    record.review.includes("stored pages are not images: page-0002.png"),
  );
  assert.ok(isPageFile(png("x")));
  assert.ok(isPageFile(Buffer.from("%PDF-1.7")));
  assert.ok(!isPageFile(Buffer.from("<html>")));
});

test("plan only documents without a record, newest instrument first", async () => {
  const s = memoryStore({
    "documents/TX/sample/2026/A1/index.json": "{}",
    "documents/TX/sample/2026/A1/page-0001.png": "x",
    "documents/TX/sample/2026/B2/index.json": "{}",
    "documents/TX/sample/2026/C3/index.json": "{}",
    "extracted/TX/sample/2026/B2.json": "{}",
    "extracted/TX/sample/2026/B2.pages.json": "[]",
    "extracted/TX/sample/2026/C3.pages.json": "[]", // page texts alone are not a record
  });
  assert.deepEqual(await pending(s.list, "TX", "sample", 2026), [
    "documents/TX/sample/2026/C3/",
    "documents/TX/sample/2026/A1/",
  ]);
});

test("validate the extraction block", () => {
  const cfg = {
    nodeId: "studio",
    storage: { provider: "filesystem", root: "/tmp/test" },
    counties: {
      sample: {
        state: "TX",
        site: "sample",
        owner: "studio",
        hosts: ["example.com"],
        docTypes: ["DT"],
        packagePath: "/tmp/sample.zip",
        sha256: "a".repeat(64),
      },
    },
  };
  const ok = readConfig(
    JSON.stringify({
      ...cfg,
      extraction: {
        enabled: true,
        counties: ["sample"],
        years: { from: 2026, through: 2020 },
        package: { packagePath: "/tmp/mortgage.zip", sha256: "c".repeat(64) },
      },
    }),
  );
  assert.deepEqual(ok.extraction?.engines, ["vision", "livetext"]);
  assert.equal(ok.extraction?.elephantCli, "elephant-cli");
  assert.equal(ok.extraction?.package?.packagePath, "/tmp/mortgage.zip");
  assert.throws(
    () =>
      readConfig(
        JSON.stringify({
          ...cfg,
          extraction: {
            counties: ["other"],
            years: { from: 2026, through: 2020 },
          },
        }),
      ),
    /county entry/,
  );
  assert.throws(
    () =>
      readConfig(
        JSON.stringify({
          ...cfg,
          extraction: {
            counties: ["sample"],
            years: { from: 2020, through: 2026 },
          },
        }),
      ),
    /newest first/,
  );
});

let swift = false;
try {
  execFileSync("swiftc", ["--version"], { stdio: "ignore" });
  swift = process.platform === "darwin";
} catch {}

test(
  "compile and run the macOS OCR helper",
  { skip: !swift && "needs macOS and swiftc" },
  async () => {
    const dir = mkdtempSync(join(tmpdir(), "mac-ocr-test-"));
    // A 1x1 white PNG: the helper must return one empty page per engine.
    const blank = join(dir, "blank.png");
    writeFileSync(
      blank,
      Buffer.from(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4//8/AAX+Av4N70a4AAAAAElFTkSuQmCC",
        "base64",
      ),
    );
    const ocr = await macOcr(join(dir, "bin"));
    const out = await ocr([blank], [], ["vision"]);
    assert.equal(out.pages.length, 1);
    assert.deepEqual(out.pages[0].vision, []);
  },
);
