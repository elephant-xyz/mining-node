// The node's part of publishing: pin the documents, hand the Elephant CLI its prepared input and
// run transform, hash and validate. The mortgage package decides the seed and writes the records
// (tested in county-scripts); a fake package and a fake CLI stand in. Invented values only.
import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import AdmZip from "adm-zip";
import { ipfsPinner, pinConfigFromEnv, sha256Hex } from "../src/ipfs.ts";
import { buildMortgageGroup, type Cli } from "../src/mortgage-group.ts";
import { fakeLoaded } from "./fake-mortgage.ts";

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

function county(mortgageGroup = false) {
  const dir = mkdtempSync(join(tmpdir(), "mortgage-group-"));
  const pkgZip = new AdmZip();
  pkgZip.addFile("handler.js", Buffer.from("export const version = 'test-1';"));
  pkgZip.writeZip(join(dir, "mortgage.zip"));
  const mortgage = { ...fakeLoaded, packagePath: join(dir, "mortgage.zip") };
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
  const doc = (inst: string, parcel: string | null, address: string | null) => {
    const base = `documents/FL/duval/2026/${inst}/`;
    data.set(
      base + "index.json",
      Buffer.from(
        JSON.stringify({
          requestIdentifier: "duval-or:" + inst,
          instrumentNumber: inst,
          sourceUrl: `https://clerk.example.gov/doc/${inst}`,
          contentType: "application/pdf",
          files: [{ key: base + "document.pdf" }],
        }),
      ),
    );
    data.set(base + "document.pdf", Buffer.from("%PDF-1.7 " + inst));
    data.set(
      `extracted/FL/duval/2026/${inst}.pages.json`,
      Buffer.from(
        JSON.stringify([
          { vision: "page one of " + inst, livetext: "page one" },
          { vision: "page two" },
        ]),
      ),
    );
    return {
      instrumentNumber: inst,
      requestIdentifier: "duval-or:" + inst,
      recordDate: "2026-09-24",
      state: "FL",
      county: "duval",
      parcel_id: parcel,
      property_address: address,
    };
  };
  const records = [
    doc("D1", "012916-0305", "1 OAK RD, TESTVILLE, FL 32210"),
    doc("D2", "0129160305", "1 Oak Road"), // a second loan on the same parcel
    doc("D3", null, "2 ELM ST"), // the package holds it back
  ];
  const store = { get: async (k: string) => data.get(k) ?? null };
  return {
    dir,
    store,
    records,
    mortgage,
    atlas: { atlasDir: join(dir, "atlas") },
  };
}
const duvalRule = (printed: string) => {
  const id = printed.replace(/[^0-9A-Z]/g, "");
  return /^\d{10}$/.test(id) ? id + "R" : null;
};

test("prepare one CLI input per property and package it with the package's handler", async () => {
  const { dir, store, records, mortgage, atlas } = county();
  const calls: string[][] = [];
  const inputs: AdmZip[] = [];
  const cli: Cli = async (args) => {
    calls.push(args);
    inputs.push(new AdmZip(args[args.indexOf("--input-zip") + 1]));
    return {
      ok: true,
      report: { ok: true, property_cid: "bafyprop" + calls.length },
    };
  };
  const pins: string[] = [];
  const pin = async (bytes: Uint8Array, fileName: string) => {
    pins.push(fileName);
    return {
      cid: "bafkreix",
      ipfsUrl: "ipfs://bafkreix" + pins.length,
      gatewayUrl: "",
      bytes: bytes.length,
      sha256: sha256Hex(bytes),
    };
  };
  const out = join(dir, "out");
  const result = await buildMortgageGroup({
    store,
    records: records as never,
    state: "FL",
    county: "duval",
    fips: "12031",
    out,
    mortgage,
    cli,
    pin,
    atlas,
    parcelIdentifier: duvalRule,
  });
  assert.equal(result.properties, 1);
  assert.equal(result.loans, 2);
  assert.deepEqual(result.held, [
    { instrument: "D3", reason: "no parcel number on the document" },
  ]);
  assert.deepEqual(pins, ["D1-document.pdf", "D2-document.pdf"]);
  // One `package` per property, run with the handler.js taken from the signed package zip.
  assert.deepEqual(
    calls.map((c) => c[0]),
    ["package"],
  );
  const t = calls[0];
  assert.equal(
    readFileSync(t[t.indexOf("--handler") + 1], "utf8"),
    "export const version = 'test-1';",
  );
  assert.equal(t[t.indexOf("--data-group") + 1], "Mortgage");
  const dirOut = join(out, "properties", "0129160305R");
  assert.equal(t[t.indexOf("--output-dir") + 1], dirOut);
  assert.deepEqual(result.built, [
    {
      parcel: "0129160305R",
      loans: 2,
      propertyCid: "bafyprop1",
      car: join(dirOut, "property.car"),
    },
  ]);
  // The prepared input: the seed, the captures and the receipt.
  const zip = inputs[0];
  const json = (name: string) => JSON.parse(zip.readAsText(name));
  assert.deepEqual(json("parcel.json"), { parcel_identifier: "0129160305R" });
  assert.deepEqual(json("address.json"), {
    unnormalized_address: "1 OAK RD, TESTVILLE, FL 32210",
  });
  const captures = json("captures.json");
  assert.equal(captures.sourceUrl, "https://clerk.example.gov/doc/D1");
  assert.deepEqual(
    captures.captures.map((c: { name: string }) => c.name),
    [
      "receipt",
      "l1-vision-p1",
      "l1-livetext-p1",
      "l1-vision-p2",
      "l2-vision-p1",
      "l2-livetext-p1",
      "l2-vision-p2",
    ],
  );
  assert.equal(zip.readAsText("captures/l2-vision-p1.txt"), "page one of D2");
  const receipt = json("captures/receipt.json");
  assert.equal(receipt.fips, "12031");
  assert.deepEqual(receipt.loans[0].files, [
    {
      key: "documents/FL/duval/2026/D1/document.pdf",
      ipfsUrl: "ipfs://bafkreix1",
    },
  ]);
  assert.deepEqual(receipt.loans[1].pages[0], {
    vision: "l2-vision-p1",
    livetext: "l2-livetext-p1",
  });
  assert.equal(
    JSON.parse(readFileSync(join(out, "held.json"), "utf8")).length,
    1,
  );
});

test("hold every loan back without the county's parcel rule, and never replace a group by accident", async () => {
  const { dir, store, records, mortgage, atlas } = county();
  const cli: Cli = async () => ({ ok: true, report: {} });
  const none = await buildMortgageGroup({
    store,
    records: records as never,
    state: "FL",
    county: "duval",
    fips: "12031",
    out: join(dir, "out"),
    mortgage,
    cli,
    pin: null,
    atlas,
  });
  assert.equal(none.properties, 0);
  assert.equal(
    none.held.filter((h) => h.reason === "no parcel rule for this county")
      .length,
    2,
  );
  const published = county(true);
  await assert.rejects(
    buildMortgageGroup({
      store: published.store,
      records: published.records as never,
      state: "FL",
      county: "duval",
      fips: "12031",
      out: join(published.dir, "out"),
      mortgage: published.mortgage,
      cli,
      pin: null,
      atlas: published.atlas,
      parcelIdentifier: duvalRule,
    }),
    /already publishes a mortgage group/,
  );
});
