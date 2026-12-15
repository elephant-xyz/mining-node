// Gate and check tests use invented text only.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { amountInWords, checkRecord } from "../src/checks.ts";
import { type Ocr, type OcrPage } from "../src/extraction.ts";
import {
  gateDocument,
  gateReport,
  defaultThresholds,
  recordKey,
  sampleDocuments,
} from "../src/gate.ts";
import type { OcrItem } from "../src/parser.ts";

test("read the loan amount written in words", () => {
  assert.equal(
    amountInWords(
      "pay Lender TWO HUNDRED NINE THOUSAND AND 00/100 Dollars (U.S. $209,000.00)",
    ),
    209000,
  );
  assert.equal(
    amountInWords(
      "Lender THREE HUNDRED NINETY-ONE THOUSAND FIVE HUNDRED TEN AND 00/100 Dollars (U.S",
    ),
    391510,
  );
  assert.equal(
    amountInWords(
      "Seventy Two Thousand One Hundred Fifty Six and 95/100 Dollars ($72,156.95)",
    ),
    72156.95,
  );
  assert.equal(
    amountInWords(
      "ONE MILLION FOUR HUNDRED FORTY-THREE THOUSAND SEVEN HUNDRED\nFIFTY AND 00/100 Dollars",
    ),
    1443750,
  );
  assert.equal(
    amountInWords(
      "TWO HUNDRED SIXTEEN THOUSAN NINE HUNDRED NINETY SEVEN AND NO/100******* Dollars",
    ),
    216997,
  );
  assert.equal(
    amountInWords("SIX HUNDRED TWO THOUSAND THREE HUNDRED AND 00/100 Dollars"),
    602300,
  );
  assert.equal(amountInWords("Dollars (U.S. $325,000.00)"), null);
  // OCR slips: "IWO" for TWO; cents written as "AND 85 CENTS".
  assert.equal(
    amountInWords("pay Lender IWO HUNDRED FOUR THOUSAND AND 00/100 Dollars"),
    204000,
  );
  assert.equal(
    amountInWords(
      "TWENTY-SEVEN THOUSAND, THREE HUNDRED SIXTY-FIVE DOLLARS AND 85 CENTS Dollars (U.S. $27,365.85)",
    ),
    27365.85,
  );
  assert.equal(amountInWords("no amount here"), null);
});

const base = {
  loan_amount: 209000,
  note_date: "2026-11-06",
  end_date: "2056-12-01",
  term_months: 360,
  review: [],
};
const words = ["TWO HUNDRED NINE THOUSAND AND 00/100 Dollars"];

test("label a record with consistency checks", () => {
  assert.deepEqual(checkRecord(base, words, "2026-11-10"), {
    amount_words: "pass",
    dates: "pass",
    term: "pass",
    engines: "pass",
  });
  const bad = checkRecord(
    {
      ...base,
      loan_amount: 290000,
      end_date: "2026-01-01",
      term_months: 349,
      review: ["engines disagree on note_date"],
    },
    words,
    "2026-11-10",
  );
  assert.deepEqual(bad, {
    amount_words: "fail",
    dates: "fail",
    term: "warn",
    engines: "fail",
  });
  // A note dated after its own recording is impossible.
  assert.equal(
    checkRecord({ ...base, note_date: "2026-12-20" }, words, "2026-11-10")
      .dates,
    "fail",
  );
  // Nothing to compare: skip, never guess.
  assert.deepEqual(
    checkRecord(
      {
        ...base,
        loan_amount: null,
        note_date: null,
        end_date: null,
        term_months: null,
      },
      [],
      "2026-11-10",
    ),
    {
      amount_words: "skip",
      dates: "skip",
      term: "skip",
      engines: "pass",
    },
  );
});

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
const doc = (amount: string, words: string) =>
  [
    "DEED OF TRUST",
    "DEFINITIONS",
    '(A) "Borrower" is JANE SAMPLE, currently residing at 1 Test Rd.',
    '(B) "Lender" is Example Home Loans, LLC.',
    "Fannie Mae/Freddie Mac UNIFORM INSTRUMENT",
    '(E) "Note" means the promissory note dated March 31, 2026, and signed',
    `to pay Lender ${words} Dollars (U.S. $${amount}) plus interest.`,
    "pay the debt in full not later than April 1, 2056.",
  ].join("\n");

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

test("pass a county whose documents read consistently, fail one that does not", async () => {
  const good = "TWO HUNDRED NINE THOUSAND AND 00/100";
  const { store, ocr } = county([
    doc("209,000.00", good),
    doc("209,000.00", good),
    doc("209,000.00", good),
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
    docs.push(await gateDocument(store, ocr, b, "gates/sample/v/g1"));
  const report = gateReport(docs, defaultThresholds);
  assert.equal(report.verdict, "PASS");
  assert.equal(report.fill.loan_amount, 1);
  assert.equal(report.checks.amount_words.pass, 3);
  assert.ok(store.data.has(recordKey("gates/sample/v/g1", bases[0])));
  assert.ok(![...store.data.keys()].some((k) => k.startsWith("extracted/")));

  // Figures and words disagree on two documents: more than the one allowed.
  const bad = county([
    doc("290,000.00", good),
    doc("209,500.00", good),
    doc("209,000.00", good),
  ]);
  const badDocs = [];
  for (const b of await sampleDocuments(
    bad.store.list,
    "TX",
    "sample",
    [2026],
    50,
    "s",
  ))
    badDocs.push(
      await gateDocument(bad.store, bad.ocr, b, "gates/sample/v/g2"),
    );
  const failed = gateReport(badDocs, defaultThresholds);
  assert.equal(failed.verdict, "FAIL");
  assert.match(failed.reasons[0], /2 loan amounts differ/);
  assert.equal(failed.failures.length, 2);

  // Replaying the passing sample against a baseline flags any field that got worse.
  const worse = docs.map((d) => ({
    ...d,
    record: { ...d.record!, loan_amount: null },
  }));
  const baseline = new Map(docs.map((d) => [d.base, d.record]));
  const regression = gateReport(worse, defaultThresholds, baseline);
  assert.equal(regression.verdict, "FAIL");
  assert.equal(regression.regressions.length, 3);
});
