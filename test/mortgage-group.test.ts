// Mortgage group transform and IPFS pinning, with invented values and fake services only.
import { test } from "node:test";
import assert from "node:assert/strict";
import {
  mkdtempSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { gunzipSync } from "node:zlib";
import {
  countyParcelForm,
  countyParcelIdentifier,
  parcelKey,
} from "../src/parcel.ts";
import { ipfsPinner, pinConfigFromEnv, sha256Hex } from "../src/ipfs.ts";
import {
  buildMortgageGroup,
  personName,
  sourceRequest,
} from "../src/mortgage-group.ts";

test("split a source URL the way the lexicon wants it", () => {
  assert.deepEqual(
    sourceRequest(
      "https://recorder.example.gov/recdocdata/docs.aspx?rec=20250328201&suf=&pg=1",
    ),
    {
      method: "GET",
      url: "https://recorder.example.gov/recdocdata/docs.aspx",
      multiValueQueryString: { rec: ["20250328201"], suf: [""], pg: ["1"] },
    },
  );
  assert.deepEqual(sourceRequest("https://rod.example.gov/web/"), {
    method: "GET",
    url: "https://rod.example.gov/web",
  });
  // Path characters the pattern does not allow are percent-encoded.
  assert.equal(
    sourceRequest("https://clerk.example.gov/api/Watermark/A+b=").url,
    "https://clerk.example.gov/api/Watermark/A%2Bb%3D",
  );
});

test("split a borrower's printed name, or leave it out", () => {
  assert.deepEqual(personName("JOHN R SAMPLE JR"), {
    first_name: "John",
    middle_name: "R",
    last_name: "Sample",
    suffix_name: "Jr.",
  });
  assert.deepEqual(personName("MARY-ANN O'SAMPLE"), {
    first_name: "Mary-Ann",
    middle_name: null,
    last_name: "O'Sample",
    suffix_name: null,
  });
  assert.equal(personName("SAMPLE"), null);
  assert.equal(parcelKey("102-78-396"), parcelKey("10278396"));
});

test("pin a document and accept it only when the gateway serves the same bytes", async () => {
  const bytes = new Uint8Array([1, 2, 3, 4]);
  const seen: string[] = [];
  const fake = (serve: Uint8Array<ArrayBuffer>) =>
    (async (url: string | URL | Request, init?: RequestInit) => {
      seen.push(String(url));
      if (String(url).includes("/api/v0/add")) {
        assert.match(
          String((init!.headers as Record<string, string>).authorization),
          /^Bearer /,
        );
        return new Response(
          '{"Name":"x","Hash":"bafkreiexample","Size":"4"}\n',
        );
      }
      return new Response(new Uint8Array(serve));
    }) as typeof fetch;
  const config = {
    api: "https://rpc.example",
    gateway: "https://gw.example",
    token: "t",
  };
  const pinned = await ipfsPinner(config, { fetchImpl: fake(bytes) })(
    bytes,
    "D1.pdf",
    "application/pdf",
  );
  assert.deepEqual(pinned, {
    cid: "bafkreiexample",
    ipfsUrl: "ipfs://bafkreiexample",
    gatewayUrl: "https://gw.example/ipfs/bafkreiexample",
    bytes: 4,
    sha256: sha256Hex(bytes),
  });
  assert.equal(
    seen[0],
    "https://rpc.example/api/v0/add?cid-version=1&pin=true",
  );
  await assert.rejects(
    ipfsPinner(config, {
      fetchImpl: fake(new Uint8Array([9])),
      readbackTries: 1,
    })(bytes, "D1.pdf", "application/pdf"),
    /did not match/,
  );
  assert.throws(() => pinConfigFromEnv({}), /FILEBASE_ACCESS_KEY/);
  assert.equal(
    pinConfigFromEnv({
      FILEBASE_ACCESS_KEY: "a",
      FILEBASE_SECRET_KEY: "b",
      FILEBASE_BUCKET: "c",
    }).token,
    Buffer.from("a:b:c").toString("base64"),
  );
});

// ---------- one county, end to end with fakes ----------

const SEED = "bafkreiseedschema";
const MORTGAGE = "bafkreimortgageschema";

function county(mortgageGroup = false) {
  const dir = mkdtempSync(join(tmpdir(), "mortgage-group-"));
  mkdirSync(join(dir, "atlas", "counties", "FL"), { recursive: true });
  writeFileSync(
    join(dir, "atlas", "counties", "FL", "duval.json"),
    JSON.stringify({
      county: "duval",
      state: "FL",
      fips: "12031",
      groups: {
        county: { cid: "x", schema: "s", tables: "t" },
        ...(mortgageGroup
          ? { mortgage: { cid: "y", schema: "s", tables: "t" } }
          : {}),
      },
    }),
  );
  const data = new Map<string, Buffer>();
  const doc = (
    inst: string,
    parcel: string | null,
    address: string | null,
    names: string[],
  ) => {
    const base = `documents/FL/duval/2026/${inst}/`;
    data.set(
      base + "index.json",
      Buffer.from(
        JSON.stringify({
          requestIdentifier: "duval-or:" + inst,
          instrumentNumber: inst,
          sourceUrl: `https://clerk.example.gov/docs.aspx?rec=${inst}`,
          contentType: "image/png",
          files: [
            { key: base + "page-0001.png" },
            { key: base + "page-0002.png" },
          ],
        }),
      ),
    );
    data.set(base + "page-0001.png", Buffer.from("png-1-" + inst));
    data.set(base + "page-0002.png", Buffer.from("png-2-" + inst));
    data.set(
      `extracted/FL/duval/2026/${inst}.txt`,
      Buffer.from("OCR TEXT OF " + inst),
    );
    return {
      instrumentNumber: inst,
      requestIdentifier: "duval-or:" + inst,
      recordDate: "2026-09-24",
      state: "FL",
      county: "duval",
      parcel_id: parcel,
      property_address: address,
      borrower_names: names,
      loan_amount: 82770,
      note_amount: 82770,
      note_date: "2026-09-18",
      end_date: "2046-10-01",
      term_months: 240,
      mers_min: null,
      lender_name: "EXAMPLE EQ, LLC",
    };
  };
  const records = [
    doc("D1", "012916-0305", "1 OAK RD, TESTVILLE, FL 32210", [
      "JOHN R SAMPLE",
      "EXAMPLE HOLDINGS LLC",
    ]),
    doc("D2", "0129160305", "1 Oak Road, Testville, Florida 32210", [
      "ANN SAMPLE",
    ]), // same parcel
    doc("D3", "30293K-F-9", "2 ELM ST, TESTVILLE, FL 32210", ["JO SAMPLE"]), // not a Duval RE number
    doc("D4", null, "3 PINE ST", ["AL SAMPLE"]), // no parcel number
    doc("D5", "0574310000", null, ["BO SAMPLE"]), // no printed address
  ];
  const store = {
    async get(k: string) {
      return data.get(k) ?? null;
    },
    async put() {},
  };
  return {
    dir,
    store,
    records,
    atlas: {
      atlasDir: join(dir, "atlas"),
      schemas: { Seed: SEED, Mortgage: MORTGAGE },
    },
  };
}

test("write one property directory per parcel from the document, linked by content", async () => {
  const { dir, store, records, atlas } = county();
  const pins: string[] = [];
  const pin = async (bytes: Uint8Array, fileName: string) => {
    pins.push(fileName);
    const cid =
      "bafkrei" +
      sha256Hex(bytes)
        .slice(0, 20)
        .replace(/[0189]/g, "a");
    return {
      cid,
      ipfsUrl: "ipfs://" + cid,
      gatewayUrl: "",
      bytes: bytes.length,
      sha256: sha256Hex(bytes),
    };
  };
  const out = join(dir, "groups", "duval");
  const result = await buildMortgageGroup({
    store,
    records: records as never,
    state: "FL",
    county: "duval",
    fips: "12031",
    out,
    pin,
    atlas,
  });
  assert.equal(result.properties, 1);
  assert.equal(result.loans, 2);
  assert.deepEqual(result.held.map((h) => [h.instrument, h.reason]).sort(), [
    ["D3", "parcel 30293K-F-9 is not in duval's parcel number form"],
    ["D4", "no parcel number on the document"],
    [
      "D5",
      "no property address on the document (the property's Seed is its address and parcel)",
    ],
  ]);
  assert.deepEqual(pins, [
    "D1-page-0001.png",
    "D1-page-0002.png",
    "D2-page-0001.png",
    "D2-page-0002.png",
  ]);

  const p = join(out, "0129160305R");
  const read = (f: string) => JSON.parse(readFileSync(join(p, f), "utf8"));
  // The parcel exactly as the county publishes it: same content, same CID.
  assert.deepEqual(read("parcel.json"), { parcel_identifier: "0129160305R" });
  // The Seed: the printed address of the first loan, linked to that parcel.
  assert.deepEqual(read(SEED + ".json"), {
    label: "Seed",
    relationships: { address_has_parcel: { "/": "./address_has_parcel.json" } },
  });
  assert.deepEqual(read("address.json"), {
    unnormalized_address: "1 OAK RD, TESTVILLE, FL 32210",
  });
  assert.deepEqual(read("address_has_parcel.json"), {
    from: { "/": "./address.json" },
    to: { "/": "./parcel.json" },
  });
  const root = read(MORTGAGE + ".json");
  assert.equal(root.label, "Mortgage");
  assert.deepEqual(
    Object.fromEntries(
      Object.entries(root.relationships as Record<string, unknown[]>).map(
        ([k, v]) => [k, v.length],
      ),
    ),
    {
      parcel_has_loan: 2,
      loan_has_file: 4,
      person_has_loan: 2,
      company_has_loan: 1,
      source_http_request_has_source_document: 2,
    },
  );
  const loan = read("loan_1.json");
  assert.equal(loan.loan_identifier, "12031:D1");
  assert.equal(loan.source_http_request, undefined); // not part of the loan class
  const file = read("file_1_1.json");
  assert.match(file.ipfs_url, /^ipfs:\/\/bafkrei/);
  assert.equal(file.original_url, "https://clerk.example.gov/docs.aspx?rec=D1");
  assert.deepEqual(read("person_1_1.json").first_name, "John");
  assert.equal(read("company_1_2.json").name, "EXAMPLE HOLDINGS LLC");
  const source = read("source_document_1.json");
  assert.equal(
    gunzipSync(Buffer.from(source.content, "base64")).toString(),
    "OCR TEXT OF D1",
  );
  assert.deepEqual(read("parcel_has_loan_2_2.json"), {
    from: { "/": "./parcel.json" },
    to: { "/": "./loan_2.json" },
  });
  assert.equal(
    JSON.parse(readFileSync(join(dir, "groups", "duval.held.json"), "utf8"))
      .length,
    3,
  );
  assert.ok(readdirSync(p).length > 10);
});

test("refuse to replace a county's published mortgage group unless told to", async () => {
  const { dir, store, records, atlas } = county(true);
  await assert.rejects(
    buildMortgageGroup({
      store,
      records: records as never,
      state: "FL",
      county: "duval",
      fips: "12031",
      out: join(dir, "groups", "duval"),
      pin: null,
      atlas,
    }),
    /already publishes a mortgage group/,
  );
});

test("put a printed parcel number in the form the county publishes, or none", () => {
  const id = (p: string, st: string, c: string) =>
    countyParcelIdentifier(p, st, c);
  assert.equal(id("012916-0305", "FL", "duval"), "0129160305R"); // the roll adds R
  assert.equal(id("0129160305R", "FL", "duval"), "0129160305R");
  assert.equal(id("30293K-F-9", "TX", "tarrant"), null); // a lot/block code, not an account
  assert.equal(id("2899876", "TX", "tarrant"), "02899876"); // zero-padded account
  assert.equal(id("102-78-396", "AZ", "maricopa"), "10278396");
  assert.equal(id("211-74-139C", "AZ", "maricopa"), "21174139C");
  assert.equal(
    id("U-35-31-19-B82-000037-00012.0", "FL", "hillsborough"),
    "193135B82000037000120U",
  );
  assert.equal(id("080993-1140", "FL", "hillsborough"), null); // a folio, not the PIN
  assert.equal(id("1749.02-66-0219000", "NC", "wake"), "1749660219");
  assert.equal(id("0532699", "NC", "wake"), null); // a REID, not a PIN
  assert.equal(id("051-206-05", "NC", "mecklenburg"), "05120605");
  assert.equal(id("12-34-56", "TX", "somewhere"), "123456"); // a county not checked: as printed
  assert.equal(
    countyParcelForm("U-35-31-19-B82-000037-00012.0", "FL", "hillsborough"),
    "193135B82000037000120U",
  );
  assert.equal(parcelKey("102-78-396"), "10278396");
});
