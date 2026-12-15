// Extraction tests use invented text only. Real recorded documents carry borrowers' names and
// stay out of the repository.
import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  extract,
  luhn,
  instrumentFacts,
  orderPage,
  parcelId,
  riderTicked,
  parseDate,
  similarity,
  splitNames,
  termFromDates,
  type OcrItem,
} from "../src/parser.ts";
import {
  combine,
  extractDocument,
  isCoverSheet,
  macOcr,
  pending,
  type Ocr,
  type OcrPage,
} from "../src/extraction.ts";
import { readConfig } from "../src/config.ts";

// A valid 18-digit MIN (Luhn) used throughout.
const minWithCheck = (body: string) => {
  for (let d = 0; d < 10; d++) if (luhn(body + d)) return body + d;
  throw Error("no check digit");
};
const goodMin = minWithCheck("10012340000001234");

const uniform = (overrides: Partial<Record<string, string>> = {}) =>
  [
    "DEED OF TRUST",
    `MIN: ${overrides.min ?? goodMin}`,
    "DEFINITIONS",
    "Parties",
    `(A) "Borrower" is ${overrides.borrower ?? "JANE Q SAMPLE AND JOHN A EXAMPLE, WIFE AND HUSBAND"}, currently residing at 1 Test Road.`,
    `(B) "Lender" is ${overrides.lender ?? "Example Home Loans, LLC."} Lender is a Limited Liability Company organized and existing`,
    "TEXAS - Single Family - Fannie Mae/Freddie Mac UNIFORM INSTRUMENT Form 3044",
    `(E) "Note" means the promissory note dated ${overrides.note ?? "March 31, 2026"}, and signed by each Borrower`,
    `Borrower who signed the Note to pay Lender ${overrides.amount ?? "Dollars (U.S. $325,000.00) plus interest."}`,
    `in regular monthly payments and to pay the debt in full ${overrides.maturity ?? "not later than April 1, 2056."}`,
    `(F) "Riders" means all Riders ${overrides.riders ?? ""}`,
    "(M) E-SIGN means the Electronic Signatures Act (15 U.S.C. $ 7001 et seq.)",
  ].join("\n");

test("parse a standard uniform instrument", () => {
  assert.equal(goodMin.length, 18);
  assert.deepEqual(extract(uniform()), {
    borrowers: ["JANE Q SAMPLE", "JOHN A EXAMPLE"],
    lender: "Example Home Loans, LLC",
    loan_amount: 325000,
    note_date: "2026-03-31",
    maturity_date: "2056-04-01",
    term_months: 360,
    mers_min: goodMin,
    program: "GSE",
    prepayment_penalty: false,
    parcel_id: null,
    trustee_name: null,
    property_address: null,
    legal_description: null,
    condominium_rider: null,
    pud_rider: null,
    interest_rate_type: null,
    loan_purpose: null,
    lien_priority: null,
    occupancy: null,
  });
});

test("tolerate partial OCR reads without guessing", () => {
  // The "Dollars (U.S." label is lost but the figure sits inside the Note definition.
  const bare = extract(uniform({ amount: "**** $325,000.0" }));
  assert.equal(bare.loan_amount, 325000);
  // Junk words between "later" and the date.
  assert.equal(
    extract(uniform({ maturity: "later Ster her than hori, April 1, 2056." }))
      .maturity_date,
    "2056-04-01",
  );
  // Without any amount, the U.S.C. citation is never taken as the loan amount.
  assert.equal(extract(uniform({ amount: "Dollars" })).loan_amount, null);
  // OCR read "Inc." as "In"; a stray character after the label.
  assert.equal(
    extract(uniform({ lender: "All Credit Example Mortgage, In" })).lender,
    "All Credit Example Mortgage, Inc",
  );
  assert.equal(
    extract(uniform().replace('"Lender" is', '"Lender"i is')).lender,
    "Example Home Loans, LLC",
  );
});

test("reject numbers that are not MERS MINs and recognise programs and riders", () => {
  const notMin = extract(
    uniform({ min: "202620260006740204" }).replace(/MIN: /, "Doc "),
  );
  assert.equal(notMin.mers_min, null);
  const va = extract(uniform() + "\nCASE #: 62-62-6-1234567");
  assert.equal(va.program, "VA");
  const fha = extract(uniform() + "\nFHA Case No. 091-1234567-703");
  assert.equal(fha.program, "FHA");
  const prepay = extract(
    uniform({ riders: "Other(s) [specify] PREPAYMENT FEE RIDER" }),
  );
  assert.equal(prepay.prepayment_penalty, true);
});

test("read borrowers and lenders from non-uniform wording", () => {
  const commercial = extract(
    'This Deed of Trust (this "Instrument") is dated as of June 17, 2026, and is given by SAMPLE BROTHERS LLC, a Texas limited liability company, whose address is 1 Test St, as trustor ("Borrower"), to A TRUSTEE, as trustee, for the benefit of EXAMPLE REALTY INVESTMENTS, LLC, a Texas limited liability company, as beneficiary ("Lender").',
  );
  assert.deepEqual(commercial.borrowers, ["SAMPLE BROTHERS LLC"]);
  assert.equal(commercial.lender, "EXAMPLE REALTY INVESTMENTS, LLC");
  assert.equal(commercial.note_date, "2026-06-17");
  const homeEquity = extract(
    'THIS HOMESTEAD LIEN CONTRACT dated October 16, 2026, is made and executed between Jane Sample JR, whose address is 1 Test Ln and Joan Q Example, whose address is 1 Test Ln (referred to below as "Owner") and EXAMPLE BANK, whose address is P.O. BOX 1, (referred to below as "Lender").',
  );
  assert.deepEqual(homeEquity.borrowers, ["JANE SAMPLE JR", "JOAN Q EXAMPLE"]);
  assert.equal(homeEquity.lender, "EXAMPLE BANK");
  const agency = extract(
    'This Deed of Trust is made as of JANUARY 20 2026 by JANE SAMPLE\nJOHN EXAMPLE\n[NOTE: include each person] (individually and collectively, "Borrower")',
  );
  assert.deepEqual(agency.borrowers, ["JANE SAMPLE", "JOHN EXAMPLE"]);
});

test("strip vesting words and keep wrapped names whole", () => {
  assert.deepEqual(
    splitNames(
      "JANE SAMPLE, A MARRIED WOMAN AS HER SOLE AND SEPARATE PROPERTY",
    ),
    ["JANE SAMPLE"],
  );
  assert.deepEqual(
    splitNames(
      "JANE SAMPLE, AN\nUNMARRIED WOMAN, AND JOHN EXAMPLE, AN UNMARRIED MAN",
    ),
    ["JANE SAMPLE", "JOHN EXAMPLE"],
  );
  assert.deepEqual(splitNames("JOHN EXAMPLE, A SINGLÉ MAN"), ["JOHN EXAMPLE"]);
});

test("read parcel numbers under their different labels", () => {
  assert.equal(
    parcelId(
      "APN #: 05106-221-0350 which currently has the address of 1 Test Rd",
    ),
    "05106-221-0350",
  );
  assert.equal(parcelId("Parcel ID Number: 00001234567"), "00001234567");
  assert.equal(parcelId("Tax/Parcel ID Number: 231-217-86"), "231-217-86");
  assert.equal(parcelId("PARCEL ID:\n036704-0020"), "036704-0020");
  assert.equal(parcelId("Tax ID or PIN #: 379210024639"), "379210024639");
  assert.equal(
    parcelId("Assessor's Parcel No. 005-361-11. Neither the"),
    "005-361-11",
  );
  assert.equal(parcelId("Tax Parcel Number(s): R82220"), "R82220");
  assert.equal(parcelId(`MIN: ${goodMin}\nPIN: 205790-0000`), "205790-0000");
  // A specific label wins over the header PIN; a MIN is never a parcel number.
  assert.equal(parcelId("PIN: 111111\nAPN #: 222-333-44"), "222-333-44");
  assert.equal(parcelId(`PIN: ${goodMin}`), null);
  assert.equal(parcelId("PIN: 12"), null);
  assert.equal(parcelId("No parcel here, PINE STREET 1234"), null);
});

test("read what the instrument states about itself", () => {
  const facts = instrumentFacts(
    [
      "PURCHASE MONEY DEED OF TRUST",
      '(C) "Trustee" is A SAMPLE TRUSTEE. Trustee\'s address is 1 Test St.',
      '(F) "Riders" means all Riders signed by Borrower [check box as applicable]:',
      "[ ] Adjustable Rate Rider [X] Condominium Rider [J Planned Unit Development Rider",
      "• Second Home Rider",
      "the following described property located in the County of Sample: LOT 1, BLOCK 2, SAMPLE ADDITION",
      "which currently has the address of 1 Test Road [Street] Sampleton [City], Texas 75001 [Zip Code]",
      '("Property Address"):',
    ].join("\n"),
  );
  assert.deepEqual(facts, {
    trustee_name: "A SAMPLE TRUSTEE",
    property_address: "1 Test Road Sampleton , Texas 75001",
    legal_description: "LOT 1, BLOCK 2, SAMPLE ADDITION",
    condominium_rider: true,
    pud_rider: false,
    interest_rate_type: "Fixed",
    loan_purpose: "Purchase",
    lien_priority: null,
    occupancy: null,
  });
  // Unknown marks stay unknown; explicit wording sets purpose and lien priority.
  const other = instrumentFacts(
    'Subordinate Lien Deed of Trust given to SAMPLE TRUST CO, as trustee, a renewal and extension of the note. "Riders" means: Adjustable Rate Rider',
  );
  assert.equal(other.trustee_name, "SAMPLE TRUST CO");
  assert.equal(other.loan_purpose, "Refinance");
  assert.equal(other.lien_priority, "SecondLien");
  assert.equal(other.interest_rate_type, null);
  assert.equal(riderTicked("no riders section", "Condominium Rider"), null);
});

test("dates, terms and fuzzy month names", () => {
  assert.equal(parseDate("Octobar 1, 2056"), "2056-10-01");
  assert.equal(parseDate("DACEMBER 1, 2056"), "2056-12-01");
  assert.equal(parseDate("August 73, 2026"), null);
  assert.equal(termFromDates("2026-11-06", "2056-12-01"), 360);
  assert.equal(termFromDates("2026-11-03", "2041-12-01"), 180);
  assert.equal(similarity("ABCD", "ABCD"), 1);
});

test("order OCR boxes into lines, top to bottom and left to right", () => {
  const items: OcrItem[] = [
    ["world", 0.5, 0.1, 0.02, 0.2],
    ["Hello", 0.1, 0.101, 0.02, 0.2],
    ["next line", 0.1, 0.2, 0.02, 0.3],
  ];
  assert.equal(orderPage(items), "Hello world\nnext line");
});

test("prefer Vision, fill blanks from LiveText and flag gaps or disagreements", () => {
  const base = extract(uniform());
  const vision = { ...base, loan_amount: null, maturity_date: null };
  const livetext = { ...base, note_date: "2026-04-01" };
  const { fields, sources, review } = combine({ vision, livetext });
  assert.equal(fields.loan_amount, 325000);
  assert.equal(sources.loan_amount, "livetext");
  assert.equal(fields.note_date, "2026-03-31");
  assert.deepEqual(review, ["engines disagree on note_date"]);
  assert.deepEqual(combine({ vision }).review, [
    "missing loan_amount",
    "missing maturity_date",
  ]);
});

// ---------- one document end to end, with a fake OCR engine ----------

const lines = (text: string): OcrItem[] =>
  text.split("\n").map((t, i) => [t, 0.1, 0.05 + i * 0.03, 0.012, 0.8, 1]);

function memoryStore(files: Record<string, string>) {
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

const base = "documents/TX/sample/2026/D1/";
const manifest = {
  requestIdentifier: "sample:D1",
  instrumentNumber: "D1",
  county: "sample",
  state: "TX",
  recordDate: "2026-11-10",
  docType: "DEED OF TRUST",
  contentType: "image/png",
  files: [1, 2, 3].map((n) => ({ key: base + `page-000${n}.png` })),
};
const store = () =>
  memoryStore({
    [base + "index.json"]: JSON.stringify(manifest),
    [base + "page-0001.png"]: "p1",
    [base + "page-0002.png"]: "p2",
    [base + "page-0003.png"]: "p3",
  });

test("extract a stored document and write one record", async () => {
  const s = store();
  const body = uniform().split("\n");
  const page1 = lines(body.slice(0, 7).join("\n"));
  const page2 = lines(body.slice(7).join("\n"));
  const page3 = lines(
    'SEE LEGAL DESCRIPTION ATTACHED AS "EXHIBIT A".\nAPN #: 01234-567-0890\nwhich currently has the address of 1 Test Road',
  );
  const calls: string[][] = [];
  const ocr: Ocr = async (files, _pages, engines) => {
    calls.push(engines);
    const byName: Record<string, OcrItem[]> = {
      "page-0001.png": page1,
      "page-0002.png": page2,
      "page-0003.png": page3,
    };
    return {
      pages: files.map((f): OcrPage => {
        const items = byName[f.split("/").at(-1)!];
        return { vision: items, livetext: items };
      }),
      livetext: true,
      seconds: 0.5,
    };
  };
  assert.equal(await extractDocument(s, base, ocr, orderPage), "extracted");
  const record = JSON.parse(
    s.data.get("extracted/TX/sample/2026/D1.json")!.toString(),
  );
  assert.equal(record.loan_amount, 325000);
  assert.equal(record.note_amount, 325000);
  assert.equal(record.end_date, "2056-04-01");
  assert.equal(record.mortgage_type, "Conventional");
  assert.equal(record.needs_review, false);
  assert.deepEqual(record.method.pages, [1, 2]);
  // The parcel number was not on pages 1-2: page 3 is read for it.
  assert.equal(record.parcel_id, "01234-567-0890");
  assert.equal(record.method.parcelPage, 3);
  assert.equal(calls.length, 2);
  assert.equal(await extractDocument(s, base, ocr, orderPage), "exists");
});

test("skip a county cover sheet and flag a document with missing key fields", async () => {
  const s = store();
  const cover = lines(
    "ERecordings-RP\nDEED OF TRUST\nNumber of Pages: 25\nRecorded On: May 05, 2026\nParcel ID: 999-888-77",
  );
  const body = lines(uniform({ amount: "Dollars", maturity: "" }));
  const calls: string[][] = [];
  const ocr: Ocr = async (files) => {
    calls.push(files.map((f) => f.split("/").at(-1)!));
    const page = (name: string): OcrPage =>
      name === "page-0001.png" ? { vision: cover } : { vision: body };
    return {
      pages: files.map((f) => page(f.split("/").at(-1)!)),
      livetext: false,
      seconds: 0.2,
    };
  };
  assert.equal(await extractDocument(s, base, ocr, orderPage), "review");
  assert.deepEqual(calls, [
    ["page-0001.png", "page-0002.png"],
    ["page-0002.png", "page-0003.png"],
  ]);
  const record = JSON.parse(
    s.data.get("extracted/TX/sample/2026/D1.json")!.toString(),
  );
  assert.deepEqual(record.method.pages, [2, 3]);
  // The skipped cover sheet still supplies the parcel number.
  assert.equal(record.parcel_id, "999-888-77");
  assert.equal(record.method.parcelPage, 1);
  assert.deepEqual(record.method.engines, ["vision"]);
  assert.deepEqual(record.review, [
    "missing loan_amount",
    "missing maturity_date",
  ]);
  assert.ok(isCoverSheet("ERecordings-RP\nNumber of Pages: 25"));
  assert.ok(!isCoverSheet(uniform()));
});

test("plan only documents without a record, newest instrument first", async () => {
  const s = memoryStore({
    "documents/TX/sample/2026/A1/index.json": "{}",
    "documents/TX/sample/2026/A1/page-0001.png": "x",
    "documents/TX/sample/2026/B2/index.json": "{}",
    "documents/TX/sample/2026/C3/index.json": "{}",
    "extracted/TX/sample/2026/B2.json": "{}",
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
      },
    }),
  );
  assert.deepEqual(ok.extraction?.engines, ["vision", "livetext"]);
  assert.equal(ok.extraction?.pages, 2);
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

// ---------- the real macOS helper ----------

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
    const png = join(dir, "blank.png");
    writeFileSync(
      png,
      Buffer.from(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4//8/AAX+Av4N70a4AAAAAElFTkSuQmCC",
        "base64",
      ),
    );
    const ocr = await macOcr(join(dir, "bin"));
    const out = await ocr([png], [], ["vision"]);
    assert.equal(out.pages.length, 1);
    assert.deepEqual(out.pages[0].vision, []);
  },
);
