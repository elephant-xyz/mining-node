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
  namedBefore,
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
  isPageFile,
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
// A stored page starts with the PNG signature; the fake engines below ignore its content.
const PNG = "\x89PNG\r\n\x1a\n";
const store = () =>
  memoryStore({
    [base + "index.json"]: JSON.stringify(manifest),
    [base + "page-0001.png"]: Buffer.from(PNG + "p1", "latin1"),
    [base + "page-0002.png"]: Buffer.from(PNG + "p2", "latin1"),
    [base + "page-0003.png"]: Buffer.from(PNG + "p3", "latin1"),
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
  assert.deepEqual(record.method.pages, [1, 2, 3]);
  // The parcel number and address were not on pages 1-2: page 3 is read for them.
  assert.equal(record.property_address, "1 Test Road");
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

test("skip a stored page that is a county error text, not an image", async () => {
  const s = store();
  s.data.set(
    base + "page-0002.png",
    Buffer.from("Fatal System Error: <pre>System.Web.HttpException</pre>"),
  );
  const body = lines(uniform());
  const seen: string[][] = [];
  const ocr: Ocr = async (files) => {
    seen.push(files.map((f) => f.split("/").at(-1)!));
    return {
      pages: files.map((): OcrPage => ({ vision: body })),
      livetext: false,
      seconds: 0.1,
    };
  };
  await extractDocument(s, base, ocr, orderPage);
  assert.deepEqual(seen[0], ["page-0001.png", "page-0003.png"]);
  const record = JSON.parse(
    s.data.get("extracted/TX/sample/2026/D1.json")!.toString(),
  );
  assert.ok(
    record.review.includes("stored pages are not images: page-0002.png"),
  );
  assert.ok(isPageFile(Buffer.from(PNG + "x", "latin1")));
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

// ---------- wording seen across counties (invented values) ----------

test("read older and commercial wording for dates, amounts and parties", () => {
  const older = extract(
    [
      "THIS MORTGAGE is made on May 9, 2025. The mortgagor is JANE Q SAMPLE, A SINGLE WOMAN.",
      'This Mortgage is given to Example Credit Union, a State Chartered Credit Union, whose address is 1 Bay St, Testville, FL 32202 (herein "Lender").',
      'which has the address of 12 Oak Ave, Testville, Florida 32210 (herein "Property Address");',
    ].join("\n"),
  );
  assert.equal(older.note_date, "2025-05-09");
  assert.deepEqual(older.borrowers, ["JANE Q SAMPLE"]);
  assert.equal(older.lender, "Example Credit Union");
  assert.equal(older.property_address, "12 Oak Ave, Testville, Florida 32210");

  const texas = extract(
    'THIS DEED OF TRUST is dated June 22, 2026, among JOHN R SAMPLE, whose address is 1 Elm Rd, Testtown, TX 76028 and MARY SAMPLE, whose address is 1 Elm Rd, Testtown, TX 76028 ("Grantor"); Example State Bank ("Lender"). to secure a business loan (the "Loan") in the principal amou SIX MILLION THIRTY-SEVEN THOUSAND AND NO/100 DOLLARS ($6,037,000/00), maturing on June 1, 2055 (the "Maturity Date")',
  );
  assert.equal(texas.note_date, "2026-06-22");
  assert.deepEqual(texas.borrowers, ["JOHN R SAMPLE", "MARY SAMPLE"]);
  assert.equal(texas.lender, "Example State Bank");
  assert.equal(texas.loan_amount, 6037000);
  assert.equal(texas.maturity_date, "2055-06-01");

  const made = extract(
    'This Mortgage is made this 28th day of August, 2026, between the Mortgagor, ANN SAMPLE (herein "Borrower"), and EXAMPLE BANK, a Florida banking corporation, whose address is 2 Main St (herein "Lender").',
  );
  assert.equal(made.note_date, "2026-08-28");
  assert.deepEqual(made.borrowers, ["ANN SAMPLE"]);
  assert.equal(made.lender, "EXAMPLE BANK");

  // Words and figures agree: the amount is taken even without a principal label.
  const words = extract(
    "at any one time is Five Hundred Fifty Thousand & 00/100 Dollars ($550,000.00.)",
  );
  assert.equal(words.loan_amount, 550000);
  // Figures that disagree with the words are not taken.
  assert.equal(
    extract("is Five Hundred Thousand & 00/100 Dollars ($550,000.00.)")
      .loan_amount,
    null,
  );
  // A label: "(B) "Borrower" is NAME • Lender is a ..." ends at the lender definition.
  assert.deepEqual(
    extract(
      '(B) "Borrower" is Ann Sample, an unmarried woman • Lender is a Credit Union',
    ).borrowers,
    ["ANN SAMPLE"],
  );
  assert.equal(
    extract('Example Lending, LIC ("Lender") is organized and existing').lender,
    "Example Lending, LLC",
  );
  assert.equal(extract("TEXAS FHA DEED OF TRUST - MERS").program, "FHA");
});

test("name the party before its defined term, never a guess", () => {
  // OCR lost the ")" after "Owner": never take the owner's name as the lender.
  assert.equal(
    namedBefore(
      'between Jo Sample, whose address is 1 Bay Dr, Testtown, TX 76248 (referred to below as "Owner"/and EXAMPLE BANK, whose address is P. O. BOX 1, TESTTOWN, TX 78296 (referred to below as "Lender").',
      "Lender",
    ),
    "EXAMPLE BANK",
  );
  assert.equal(
    namedBefore(
      'Testtown, TX 76100: Example Title Co. d/b/a Example Trustee Services, as trustee ("Trustee") whose address',
      "Trustee",
    ),
    "Example Title Co. d/b/a Example Trustee Services",
  );
  assert.equal(
    namedBefore(
      'Bronx; New York 10466; Sample Law, as trustee ("Trustee"); and',
      "Trustee",
    ),
    "Sample Law",
  );
  // Only an address before the term: unknown.
  assert.equal(
    namedBefore(
      'PO Box 1, Testville, CT 06066, its successors and assigns ("Lender")',
      "Lender",
    ),
    null,
  );
  assert.equal(
    instrumentFacts(
      '(D) "Trustee" is Alex Sample with an address of 1 Way, Testville',
    ).trustee_name,
    "Alex Sample",
  );
});

test("read rider marks as OCR prints them", () => {
  const list = (marks: string) => '(J) "Riders" means all Riders. ' + marks;
  // OCR reads empty boxes as "]", "I", "L", "_", "•".
  const flat = list(
    "] Condominium Rider I Second Home Rider _ Adjustable Rate Rider X] V.A. Rider L Planned Unit Development Rider",
  );
  assert.equal(riderTicked(flat, "Condominium Rider"), false);
  assert.equal(riderTicked(flat, "Second Home Rider"), false);
  assert.equal(riderTicked(flat, "Adjustable Rate Rider"), false);
  assert.equal(riderTicked(flat, "V.A. Rider"), true);
  assert.equal(riderTicked(flat, "Planned Unit Development Rider"), false);
  // A box lost entirely: unknown, even when another rider is ticked.
  const lost = list(
    "Adjustable Rate Rider Condominium Rider XI Planned Unit Development Rider",
  );
  assert.equal(riderTicked(lost, "Condominium Rider"), null);
  assert.equal(riderTicked(lost, "Planned Unit Development Rider"), true);
  // No marks at all: unknown.
  const bare = list(
    "Adjustable Rate Rider Condominium Rider Second Home Rider",
  );
  assert.equal(riderTicked(bare, "Condominium Rider"), null);
});

test("read the legal description up to the address clause", () => {
  const facts = instrumentFacts(
    'convey to Lender, the following described property, situate, lying and being in Sample County, Florida: Lot 18, Sample Annex, according to the plat thereof, as recorded in Plat Book 17, Page 2. which has the address of 1 Oak Ave, Testville, FL 32210 (herein "Property Address")',
  );
  assert.equal(
    facts.legal_description,
    "Lot 18, Sample Annex, according to the plat thereof, as recorded in Plat Book 17, Page 2.",
  );
  assert.equal(facts.property_address, "1 Oak Ave, Testville, FL 32210");
  assert.equal(
    instrumentFacts("Property Address: 55 Pine Rd, Testville, NC 28202")
      .property_address,
    "55 Pine Rd, Testville, NC 28202",
  );
});

test("leave a value blank rather than take the wrong party or a parcel number", () => {
  // Several lenders under one term: no single lender name.
  assert.equal(
    namedBefore(
      'Sample LLC, as to a 37.55% undivided interest; Jo Sample, as to a 11.27% undivided interest, and its successors and assigns, (hereinafter collectively referred to, whether singular or plural, as the "Lender")',
      "Lender",
    ),
    null,
  );
  assert.equal(
    namedBefore(
      '(referred to below as "Beneficiary"); and Marin J. Sample, whose address is 1 Way (referred to below as "Trustee").',
      "Trustee",
    ),
    "Marin J. Sample",
  );
  assert.equal(
    namedBefore(
      'among the Grantor, (herein "Borrower"), Sample PA (herein "Trustee"), and the Beneficiary Example Federal Credit Union, a Federal Credit Union (herein "Lender")',
      "Lender",
    ),
    "Example Federal Credit Union",
  );
  // A parcel number after "Parcel ID Number:" is not the legal description.
  assert.equal(
    instrumentFacts(
      'the following described property located in the County of Sample. LEGAL DESCRIPTION IS ATTACHED AS EXHIBIT "A" Parcel ID Number: 2899876 which currently has the address of 1 Oak St',
    ).legal_description,
    'LEGAL DESCRIPTION IS ATTACHED AS EXHIBIT "A"',
  );
  assert.equal(
    instrumentFacts(
      "the following described property located in th SEE EXHIBIT A. APN #: 004258-0370 which currently has the address of 1 Oak St",
    ).legal_description,
    "SEE EXHIBIT A", // what the instrument says, not the parcel number
  );
  // OCR slips in "currently residing": the city after it is not a borrower.
  assert.deepEqual(
    extract(
      '(A) "Borrower" is JO Q SAMPLE, A SINGLE MAN curiently rosiding at 1 North St, Charlotte, NC 28206. (B) "Lender" is Example Inc.',
    ).borrowers,
    ["JO Q SAMPLE"],
  );
});

test("read parcel labels seen across counties", () => {
  assert.equal(
    parcelId("Book 3, Page 51. RE#: 013223-1600 Address: 1 Oak St"),
    "013223-1600",
  );
  assert.equal(
    parcelId("APN/Tax ID: 145173-2595 Recording Number: 3374992"),
    "145173-2595",
  );
  assert.equal(
    parcelId("See Exhibit A Parcel ID Numbers): 152593-3185 which currently"),
    "152593-3185",
  );
  assert.equal(
    parcelId("Parcel ID Number(s): 120709-0135 which currently"),
    "120709-0135",
  );
  assert.equal(
    parcelId(
      "The Real Property tax identification number is 04993721. REVOLVING",
    ),
    "04993721",
  );
  // A label with no number after it stays blank.
  assert.equal(
    parcelId("Parcel ID Number: which currently has the address of 1 Oak"),
    null,
  );
});

test("read the lender through OCR slips in its label", () => {
  assert.equal(
    extract(
      '(B) "Dender" is EXAMPLE MORTGAGE I. I. C.. Lender is a LIMITED LIABILITY COMPANY',
    ).lender,
    "EXAMPLE MORTGAGE, LLC",
  );
  assert.equal(
    extract(
      '(B) The Lender is Example Lending LLC dba Example ("Lender"), its successors',
    ).lender,
    "Example Lending LLC dba Example",
  );
  assert.equal(
    extract(
      'whose address is 1 Oak Rd, Testville, FL 32211and First Example Bank ("Lender") maintaining offices',
    ).lender,
    "First Example Bank",
  );
});

test("keep a company borrower whole and drop its description", () => {
  assert.deepEqual(
    splitNames(
      "EXAMPLE DEVELOPMENT, LLC, AND EXAMPLE HOLDINGS, LLC, A N FLORIDA LIMITED LIABILITY COMPANY",
    ),
    ["EXAMPLE DEVELOPMENT LLC", "EXAMPLE HOLDINGS LLC"],
  );
  assert.deepEqual(
    splitNames(
      "JO SAMPLE AND ANN SAMPLE, WHO ACQUIRED TITLE AS ANN OTHER, NOW",
    ),
    ["JO SAMPLE", "ANN SAMPLE"],
  );
});

test("find the riders list when its definition label is garbled", () => {
  const flat =
    "1) Notdead all ans alters to this Security Instrument. The following Riders are to be ] Condominium Rider I Second Home Rider * Planned Unit Development Rider X] V.A. Rider";
  assert.equal(riderTicked(flat, "Condominium Rider"), false);
  assert.equal(riderTicked(flat, "V.A. Rider"), true);
});

test("read the legal description when its lead-in is cut short", () => {
  const legal = (t: string) => instrumentFacts(t).legal_description;
  assert.equal(
    legal(
      'the following described property located in th SEE LEGAL DESCRIPTION ATTACHED HERETO AND MADE A PART HEREOF AS "EXHIBIT A". APN #: 004258-0370 which currently',
    ),
    'SEE LEGAL DESCRIPTION ATTACHED HERETO AND MADE A PART HEREOF AS "EXHIBIT A"',
  );
  assert.equal(
    legal(
      "the following described property located in the COUNTY of SAMPLE. PARCEL A: LOT 11, SAMPLE TERRACE, PLAT BOOK 4. which has the address of 1 Oak St",
    ),
    "PARCEL A: LOT 11, SAMPLE TERRACE, PLAT BOOK 4.",
  );
  assert.equal(
    legal(
      "the following described property located in the COUNTY of Sample [Type of Recording Jurisdiction] [Name of Recording Jurisdiction] Lot 24E, SAMPLE, Plat Book 9 which currently has the address of 2 Oak",
    ),
    "Lot 24E, SAMPLE, Plat Book 9",
  );
  assert.equal(
    legal(
      'situate in Sample County, Florida, more particularly described on Exhibit A attached hereto and incorporated herein (the "Land")',
    ),
    "Exhibit A attached hereto and incorporated herein",
  );
});

test("read lender labels and the beneficiary of a deed of trust", () => {
  const lender = (t: string) => extract(t).lender;
  assert.equal(
    lender(
      '(B) "Lender"; A& D MORTGAGE LLC Lender is a FLORIDA LIMITED LIABILITY COMPANY',
    ),
    "A& D MORTGAGE, LLC",
  );
  assert.equal(
    lender(
      '"Lender" is A & D MORTGAGE LLC Lender is a FLORIDA LIMITED LIABILITY COMPANY',
    ),
    "A & D MORTGAGE, LLC",
  );
  assert.equal(
    lender(
      '(B) "Lender" is The Federal Example Bank. ICE Mortgage Technology, inc. TE',
    ),
    "The Federal Example Bank",
  );
  assert.equal(
    lender(
      "(C) The Lender is The Example Store, Inc. whose address is 1 N Way",
    ),
    "The Example Store, Inc",
  );
  assert.equal(
    lender(
      "(Trustee). The beneficiary is ExampleBank, which is organized and existing",
    ),
    "ExampleBank",
  );
  assert.equal(
    lender(
      'as nominee for Example Funding, LUC and its successors and assigns ("Lender"), whose address',
    ),
    "Example Funding, LLC",
  );
  // Boilerplate stays blank.
  assert.equal(
    lender('(B) "Lender" is the beneficiary under this Security Instrument'),
    null,
  );
});

test("drop a page footer read into the legal description", () => {
  assert.equal(
    instrumentFacts(
      "the following described SEE LEGAL DESCRIPTION ATTACHED HERETO AS EXHIBIT NEXAS sing Family-Fannie Mac/reddie Mac UNIFORM INSTRUMENT Form 3044. which currently has the address of 1 Oak",
    ).legal_description,
    "SEE LEGAL DESCRIPTION ATTACHED HERETO AS EXHIBIT",
  );
});

test("take the amount in words when its figures were lost, never another note's amount", () => {
  assert.equal(
    extract(
      "the refinancing of the note in the original principal amount of $ 265,109.00 executed by Borrower. Lender made a loan to Borrower in the principal amount of TEN THOUSAND SIX HUNDRED FOUR DOLLARS AND 00/100 - Dollars (U.S. $ debt is evidenced by",
    ).loan_amount,
    10604,
  );
});

test("never read boilerplate or a watermark as a name or an address", () => {
  assert.equal(
    extract(
      'WHEREAS, the Mortgagor is justly indebted to Mortgagee and this Mortgage is given to secure (hereinafter "Indebtedness")',
    ).borrowers,
    null,
  );
  assert.deepEqual(
    splitNames("SAMPLE ESTATES LLC, AN ARIZONA LIMITED LIABILITY COMPANY"),
    ["SAMPLE ESTATES LLC"],
  );
  assert.equal(
    instrumentFacts(
      'which currently has the address of 4805 Sample Rose Ct, Lutz UNCERTIFIED COPY Florida 33558 ("Property Address")',
    ).property_address,
    "4805 Sample Rose Ct, Lutz Florida 33558",
  );
});

test("end the property address at its ZIP code or its defined term", () => {
  const address = (t: string) => instrumentFacts(t).property_address;
  assert.equal(
    address(
      'which currently has the address of 1 N 77TH DR, PHOENIX, AZ 85033-1153 (herein "Property\nAddress")',
    ),
    "1 N 77TH DR, PHOENIX, AZ 85033-1153",
  );
  assert.equal(
    address(
      "which currently has the address of 1 Sample Dr RIVERVIEW Florida 33579 _ Pg 2 of 7",
    ),
    "1 Sample Dr RIVERVIEW Florida 33579",
  );
  assert.equal(
    address(
      "which has the address of 2 Sample Way, Unit 4 This Property includes Borrower's unit",
    ),
    "2 Sample Way, Unit 4",
  );
  assert.equal(
    address(
      'which currently has the address of 22203 Sample Drive, Hockley [Street] [city] Texas 77447 ("Property Address")',
    ),
    "22203 Sample Drive, Hockley Texas 77447",
  );
  assert.equal(
    address(
      'Mortgage Electronic Registration Systems, Inc. ("MERS"), which has the address of P.O. Box 2026, Flint, MI 48501-2026. Property which currently has the address of 5 Oak Ln, Testville, TX 75001 ("Property Address")',
    ),
    "5 Oak Ln, Testville, TX 75001",
  );
  // The lender's own address is not the property's.
  assert.equal(
    address(
      "as nominee for EXAMPLE EQ, LLC hereinafter called Grantee (and Grantee's successors and assigns) which has the address of 1 SUITE 700, PHILADELPHIA, PA 19104 as party of the second part",
    ),
    null,
  );
});

test("read an LLC the OCR printed as ILC", () => {
  assert.equal(
    extract('(B) "Lender" is Example Mortgage, ILC. Lender is a').lender,
    "Example Mortgage, LLC",
  );
  assert.equal(
    extract('(B) "Lender" is EXAMPLE FUNDING ILC Lender is a').lender,
    "EXAMPLE FUNDING, LLC",
  );
});

test("read an amount whose dollar sign OCR lost, and a lender 'hereinafter called the Lender'", () => {
  const fields = extract(
    "to SAMPLE FUNDING LLC, a Florida Limited Liability Company, whose address is: 1 Sample Road, Testville, FL 32226, hereinafter called the Lender. Borrower owes Lender the principal sum of One Hundred Forty Six Thousand dollars & no cents (U.S. ) 146,000.00).",
  );
  assert.equal(fields.loan_amount, 146000);
  assert.equal(fields.lender, "SAMPLE FUNDING, LLC");
  // Words that disagree with the figures: no amount.
  assert.equal(
    extract(
      "the principal sum of One Hundred Forty Thousand dollars & no cents (U.S. ) 146,000.00).",
    ).loan_amount,
    null,
  );
});
