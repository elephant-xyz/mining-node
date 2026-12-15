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
  findParcels,
  findParcelsByLegal,
  legalLotBlock,
  parcelKey,
} from "../src/atlas.ts";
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
const blocks: Record<string, unknown> = {
  baguqeeraseedroot: {
    label: "Seed",
    relationships: {
      property_has_address: { "/": "baguqeerarel" },
      // Lexicon #234: the county's Seed carries its source evidence.
      source_http_request_has_source_document: [{ "/": "baguqeerasrc" }],
    },
  },
  baguqeerasrc: { from: { "/": "baguqeerareq" }, to: { "/": "baguqeeradoc" } },
  baguqeerareq: { method: "GET", url: "https://county.example.gov/parcel" },
  baguqeeradoc: {
    name: "parcel",
    scope: "individual",
    content_type: "text/html",
    content_encoding: "identity",
    content: "<html/>",
  },
  // A Seed published before lexicon #234: no source evidence.
  baguqeeraoldseed: {
    label: "Seed",
    relationships: { property_has_address: { "/": "baguqeerarel" } },
  },
  baguqeerarel: {
    from: { "/": "baguqeeraprop" },
    to: { "/": "baguqeeraaddr" },
  },
  baguqeeraprop: { request_identifier: "P1" },
  baguqeeraaddr: { unnormalized_address: "1 OAK ST" },
  // The county archive's index: its first property names the Seed schema the county used.
  baguqeeracountyarchive: {
    label: "CountyIndex",
    shards: [{ "/": "baguqeerashard" }],
  },
  baguqeerashard: {
    properties: [
      {
        property_cid: { "/": "baguqeeraseedroot" },
        data_groups: {
          [SEED]: { "/": "baguqeeraseedroot" },
          bafkreicountyschema: { "/": "baguqeeracountyroot" },
        },
      },
    ],
  },
  baguqeeracountyroot: {
    label: "County",
    entities: {
      baguqeeraparcel: {
        parcel_identifier: "10278396",
        request_identifier: "10278396",
      },
    },
    relationships: {},
  },
};

function county(mortgageGroup = false, seedRoot = "baguqeeraseedroot") {
  const dir = mkdtempSync(join(tmpdir(), "mortgage-group-"));
  mkdirSync(join(dir, "atlas", "counties", "AZ"), { recursive: true });
  writeFileSync(
    join(dir, "atlas", "counties", "AZ", "sample.json"),
    JSON.stringify({
      county: "sample",
      state: "AZ",
      fips: "04013",
      groups: {
        county: {
          cid: "baguqeeracountyarchive",
          schema: "bafkreicountyschema",
          tables: "baguqeeratables",
        },
        ...(mortgageGroup
          ? { mortgage: { cid: "y", schema: "s", tables: "t" } }
          : {}),
      },
    }),
  );
  const data = new Map<string, Buffer>();
  const doc = (inst: string, parcel: string | null, names: string[]) => {
    const base = `documents/AZ/sample/2026/${inst}/`;
    data.set(
      base + "index.json",
      Buffer.from(
        JSON.stringify({
          requestIdentifier: "sample-or:" + inst,
          instrumentNumber: inst,
          sourceUrl: `https://recorder.example.gov/docs.aspx?rec=${inst}`,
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
      `extracted/AZ/sample/2026/${inst}.txt`,
      Buffer.from("OCR TEXT OF " + inst),
    );
    return {
      instrumentNumber: inst,
      requestIdentifier: "sample-or:" + inst,
      recordDate: "2026-09-24",
      state: "AZ",
      county: "sample",
      parcel_id: parcel,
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
    doc("D1", "102-78-396", ["JOHN R SAMPLE", "EXAMPLE HOLDINGS LLC"]),
    doc("D2", "102-78-396", ["ANN SAMPLE"]), // a second loan on the same parcel
    doc("D3", "999-99-999", ["JO SAMPLE"]), // not a published parcel
    doc("D4", null, ["AL SAMPLE"]), // no parcel number on the document
  ];
  const store = {
    async get(k: string) {
      return data.get(k) ?? null;
    },
    async put() {},
  };
  const fetchImpl = (async (url: string | URL | Request) => {
    const cid = /\/ipfs\/([^?]+)/.exec(String(url))?.[1] ?? "";
    return cid in blocks
      ? new Response(JSON.stringify(blocks[cid]))
      : new Response("not found", { status: 404 });
  }) as typeof fetch;
  const rows = async (_g: unknown, name: string) =>
    name === "parcel"
      ? [
          {
            parcel_identifier: "10278396",
            cid: "baguqeeraparcel",
            property_cid: seedRoot,
          },
          {
            parcel_identifier: "55500001",
            cid: "baguqeeraother",
            property_cid: "baguqeeraother",
          },
        ]
      : [
          {
            property_cid: seedRoot,
            bafkreicountyschema: "baguqeeracountyroot",
          },
        ];
  return {
    dir,
    store,
    records,
    atlas: {
      atlasDir: join(dir, "atlas"),
      fetchImpl,
      rows,
      gateways: ["https://gw.example"],
      schemas: { Seed: SEED, Mortgage: MORTGAGE },
    },
  };
}

test("build one property directory per linked parcel, with every edge and the pinned pages", async () => {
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
  const out = join(dir, "groups", "sample");
  const result = await buildMortgageGroup({
    store,
    records: records as never,
    state: "AZ",
    county: "sample",
    fips: "04013",
    out,
    pin,
    atlas,
  });
  assert.equal(result.properties, 1);
  assert.equal(result.loans, 2);
  assert.deepEqual(result.held.map((h) => [h.instrument, h.reason]).sort(), [
    [
      "D3",
      "parcel 999-99-999 not one published parcel of the county group, and no single lot/block match",
    ],
    ["D4", "no parcel number on the document, and no single lot/block match"],
  ]);
  assert.deepEqual(pins, [
    "D1-page-0001.png",
    "D1-page-0002.png",
    "D2-page-0001.png",
    "D2-page-0002.png",
  ]);

  const p = join(out, "10278396");
  const read = (f: string) => JSON.parse(readFileSync(join(p, f), "utf8"));
  // The Seed group, relinked to local files; the county's parcel record as published.
  assert.deepEqual(read(SEED + ".json"), {
    label: "Seed",
    relationships: {
      property_has_address: { "/": "./baguqeerarel.json" },
      source_http_request_has_source_document: [{ "/": "./baguqeerasrc.json" }],
    },
  });
  assert.deepEqual(read("baguqeerarel.json"), {
    from: { "/": "./baguqeeraprop.json" },
    to: { "/": "./baguqeeraaddr.json" },
  });
  assert.deepEqual(read("parcel.json"), {
    parcel_identifier: "10278396",
    request_identifier: "10278396",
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
  assert.equal(loan.loan_identifier, "04013:D1");
  assert.equal(loan.source_http_request, undefined); // not part of the loan class
  const file = read("file_1_1.json");
  assert.match(file.ipfs_url, /^ipfs:\/\/bafkrei/);
  assert.equal(file.file_format, "png");
  assert.equal(
    file.original_url,
    "https://recorder.example.gov/docs.aspx?rec=D1",
  );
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
  // Held-back list beside the group directory.
  assert.equal(
    JSON.parse(readFileSync(join(dir, "groups", "sample.held.json"), "utf8"))
      .length,
    2,
  );
  assert.ok(readdirSync(p).length > 10);
});

test("refuse to replace a county's published mortgage group unless told to", async () => {
  const { dir, store, records, atlas } = county(true);
  await assert.rejects(
    buildMortgageGroup({
      store,
      records: records as never,
      state: "AZ",
      county: "sample",
      fips: "04013",
      out: join(dir, "groups", "sample"),
      pin: null,
      atlas,
    }),
    /already publishes a mortgage group/,
  );
});

test("match a printed parcel number to the form the county publishes, never two parcels", async () => {
  assert.equal(
    countyParcelForm("U-35-31-19-B82-000037-00012.0", "FL", "hillsborough"),
    "193135B82000037000120U",
  );
  assert.equal(
    countyParcelForm("1749.02-66-0219000", "NC", "wake"),
    "1749660219",
  );
  assert.equal(countyParcelForm("080993-1140", "FL", "hillsborough"), null); // a folio
  const published = [
    "0437130000R", // Duval: a trailing letter
    "02899876", // Tarrant: zero-padded
    "21174139A",
    "21174139B", // Maricopa: lettered splits of one number
    "193135B82000037000120U",
    "1749660219",
  ].map((id, i) => ({
    parcel_identifier: id,
    cid: "c" + i,
    property_cid: "p" + i,
  }));
  const rows = async () => published;
  const group = { cid: "x", schema: "s", tables: "t" };
  const found = await findParcels(
    group,
    [
      "043713-0000",
      "2899876",
      "21174139",
      "211-74-139B",
      "U-35-31-19-B82-000037-00012.0",
      "999",
    ],
    { rows, state: "FL", county: "hillsborough" },
  );
  assert.equal(
    found.get(parcelKey("043713-0000"))?.parcel_identifier,
    "0437130000R",
  );
  assert.equal(found.get(parcelKey("2899876"))?.parcel_identifier, "02899876");
  assert.equal(found.get(parcelKey("21174139")), undefined); // A or B: ambiguous, held back
  assert.equal(
    found.get(parcelKey("211-74-139B"))?.parcel_identifier,
    "21174139B",
  );
  assert.equal(
    found.get(parcelKey("U-35-31-19-B82-000037-00012.0"))?.parcel_identifier,
    "193135B82000037000120U",
  );
  assert.equal(found.get(parcelKey("999")), undefined);
});

test("link by lot, block and subdivision when the printed number does not match", async () => {
  assert.deepEqual(
    legalLotBlock(
      "Lot 9, Block F, of SAMPLE POINTE PHASE 9, an addition to Sample County, Texas",
    ),
    { lot: "9", block: "F", name: "SAMPLE POINTE PH 9" },
  );
  assert.deepEqual(
    legalLotBlock(
      "BEING LOT 6, IN BLOCK 17/5244 OF SAMPLE TERRACE ADDITION, AN ADDITION TO THE CITY",
    ),
    { lot: "6", block: "17/5244", name: "SAMPLE TERRACE" },
  );
  assert.deepEqual(
    legalLotBlock(
      "LOT 36, BLOCK 4, SAMPLE GREEN, SEC 2, A SUBDIVISION IN SAMPLE COUNTY",
    ),
    { lot: "36", block: "4", name: "SAMPLE GREEN SEC 2" },
  );
  assert.equal(legalLotBlock("SEE EXHIBIT A"), null);
  const property = [
    ["11111111", "SAMPLE POINTE ADDITION - PH 9 Block F Lot 9"], // Tarrant layout
    ["22222222", "SAMPLE POINTE - PH 11 Block F Lot 9"],
    ["33333333", "SAMPLE AVE; BLK D/1846 LT 17"], // Dallas layout
    ["44444444", "LT 36 BLK 4 SAMPLE GREEN SEC 2"], // Harris layout
    ["55555555", "SAMPLE POINTE Block A Lot 10"],
    ["66666666", "SAMPLE POINTE Block A Lot 10 PLAT D2230"], // same lot twice: ambiguous
  ].map(([parcel_identifier, property_legal_description_text]) => ({
    parcel_identifier,
    property_legal_description_text,
  }));
  const rows = async (_g: unknown, name: string) =>
    name === "property"
      ? property
      : property.map((p) => ({
          parcel_identifier: p.parcel_identifier,
          cid: "c" + p.parcel_identifier,
          property_cid: "p" + p.parcel_identifier,
        }));
  const found = await findParcelsByLegal(
    { cid: "x", schema: "s", tables: "t" },
    new Map([
      [
        "D1",
        "Lot 9, Block F, of SAMPLE POINTE PHASE 9, an addition to Sample County",
      ],
      [
        "D2",
        "Lot 17 in Block D/ 1846 of Sample Avenue Addition to the City of Dallas",
      ],
      [
        "D3",
        "LOT 36, BLOCK 4, SAMPLE GREEN, SEC 2, A SUBDIVISION IN HARRIS COUNTY",
      ],
      ["D4", "Lot 10, Block A, of SAMPLE POINTE situated in Sample County"],
      ["D5", "Lot 9, Block F, of SAMPLE POINTE PHASE 10, an addition"],
    ]),
    { rows },
  );
  assert.equal(found.get("D1")?.parcel_identifier, "11111111");
  assert.equal(found.get("D2")?.parcel_identifier, "33333333");
  assert.equal(found.get("D3")?.parcel_identifier, "44444444");
  assert.equal(found.get("D4"), undefined); // two parcels fit: held back
  assert.equal(found.get("D5"), undefined); // no such phase: held back
});
