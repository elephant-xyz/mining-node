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
import {
  buildMortgageGroup,
  publishMortgageGroup,
  SEED_SCHEMA,
  type Cli,
} from "../src/mortgage-group.ts";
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

// A stand-in for the Elephant CLI: records each command and writes what the real one would.
function fakeCli(o: { failValidation?: string } = {}) {
  const calls: string[][] = [];
  const inputs: AdmZip[] = [];
  const arg = (args: string[], name: string) => args[args.indexOf(name) + 1];
  const cli: Cli = async (args) => {
    calls.push(args);
    if (args[0] === "transform") {
      inputs.push(new AdmZip(arg(args, "--input-zip")));
      const out = new AdmZip();
      out.addFile("data/mortgage-root.json", Buffer.from("{}"));
      out.addFile("data/parcel.json", Buffer.from('{"parcel_identifier":"x"}'));
      out.addFile("data/loan_1.json", Buffer.from("{}"));
      out.writeZip(arg(args, "--output-zip"));
    }
    if (
      args[0] === "validate" &&
      o.failValidation &&
      args.includes("--output-csv") &&
      args[1].endsWith("county")
    ) {
      writeFileSync(
        arg(args, "--output-csv"),
        "property_cid,data_group_cid,file_path,error_path,error_message,currentValue,timestamp\n" +
          `${o.failValidation},s,f,/loan_amount,must be number,SECRET NAME,t\n`,
      );
      return {
        ok: false,
        report: { valid: false, failed: [o.failValidation] },
      };
    }
    if (args[0] === "hash") writeFileSync(arg(args, "--output-car"), "CAR");
    if (args[0] === "export-tables") {
      const pagePath = arg(args, "--atlas-page");
      const page = JSON.parse(readFileSync(pagePath, "utf8"));
      page.groups.mortgage = {
        cid: "bafyroot",
        schema: "s",
        tables: "bafytables",
      };
      writeFileSync(pagePath, JSON.stringify(page));
      mkdirSync(arg(args, "--output"), { recursive: true });
    }
    return { ok: true, report: { ok: true } };
  };
  return { cli, calls, inputs, arg };
}
function fakePin() {
  const pins: string[] = [];
  const pin = async (bytes: Uint8Array, fileName: string) => {
    pins.push(fileName);
    return {
      cid: "bafkreix" + pins.length,
      ipfsUrl: "ipfs://bafkreix" + pins.length,
      gatewayUrl: "",
      bytes: bytes.length,
      sha256: sha256Hex(bytes),
    };
  };
  return { pin, pins };
}

test("build one county archive with the CLI: transform per parcel, validate, hash, validate, export-tables", async () => {
  const { dir, store, records, mortgage, atlas } = county();
  const { cli, calls, inputs, arg } = fakeCli();
  const { pin, pins } = fakePin();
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
  assert.deepEqual(
    calls.map((c) => c[0]),
    ["transform", "validate", "hash", "validate", "export-tables"],
  );
  // The package's own zip is the transform; the captures are embedded.
  const t = calls[0];
  assert.equal(arg(t, "--transform-zip"), mortgage.packagePath);
  assert.equal(arg(t, "--data-group"), "Mortgage");
  assert.ok(t.includes("--embed-captures"));
  // The county directory: the transform's records plus the Seed, one folder per parcel.
  const parcelDir = join(out, "county", "0129160305R");
  assert.equal(readFileSync(join(parcelDir, "loan_1.json"), "utf8"), "{}");
  assert.deepEqual(
    JSON.parse(readFileSync(join(parcelDir, SEED_SCHEMA + ".json"), "utf8")),
    {
      label: "Seed",
      relationships: {
        address_has_parcel: { "/": "./address_has_parcel.json" },
      },
    },
  );
  assert.deepEqual(
    JSON.parse(readFileSync(join(parcelDir, "address.json"), "utf8")),
    { unnormalized_address: "1 OAK RD, TESTVILLE, FL 32210" },
  );
  assert.equal(calls[1][1], join(out, "county"));
  assert.equal(calls[2][1], join(out, "county"));
  assert.equal(result.car, join(out, "duval-mortgage.car"));
  assert.equal(calls[3][1], result.car);
  assert.equal(arg(calls[4], "--fips"), "12031");
  assert.equal(result.root, "bafyroot");
  // The Atlas page starts as the county's own and gets only its mortgage entry.
  const page = JSON.parse(readFileSync(result.atlasPage!, "utf8"));
  assert.deepEqual(Object.keys(page.groups), ["county", "mortgage"]);
  assert.equal(page.groups.county.cid, "x");
  // The prepared input: the seed, the captures and the loans (in captures.json, not a capture).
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
      "l1-vision-p1",
      "l1-livetext-p1",
      "l1-vision-p2",
      "l2-vision-p1",
      "l2-livetext-p1",
      "l2-vision-p2",
    ],
  );
  assert.equal(zip.readAsText("captures/l2-vision-p1.txt"), "page one of D2");
  assert.equal(zip.getEntry("captures/receipt.json"), null);
  const receipt = captures;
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

test("set aside a parcel that fails validation, keeping the CLI's findings but never the value", async () => {
  const { dir, store, records, mortgage, atlas } = county();
  const { cli, calls } = fakeCli({ failValidation: "0129160305R" });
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
    pin: fakePin().pin,
    atlas,
    parcelIdentifier: duvalRule,
  });
  assert.equal(result.properties, 0);
  assert.equal(result.car, null);
  const failed = result.held.filter((h) =>
    h.reason.startsWith("failed validation"),
  );
  assert.deepEqual(
    failed.map((h) => h.instrument),
    ["D1", "D2"],
  );
  assert.equal(
    failed[0].reason,
    "failed validation: /loan_amount must be number",
  );
  assert.ok(!JSON.stringify(result.held).includes("SECRET"));
  assert.ok(readFileSync(join(out, "invalid", "0129160305R", "loan_1.json")));
  assert.deepEqual(
    calls.map((c) => c[0]),
    ["transform", "validate"],
  );
});

test("upload the county CAR and tables with the CLI, pin the CAR file and set the page's car", async () => {
  const { dir, store, records, mortgage, atlas } = county();
  const { cli, calls, arg } = fakeCli();
  const { pin, pins } = fakePin();
  const out = join(dir, "out");
  await buildMortgageGroup({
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
  calls.length = 0;
  const published = await publishMortgageGroup({
    out,
    state: "FL",
    county: "duval",
    cli,
    pin,
  });
  assert.deepEqual(
    calls.map((c) => [c[0], c[1]]),
    [
      ["upload", join(out, "duval-mortgage.car")],
      ["upload", join(out, "tables")],
    ],
  );
  assert.equal(arg(calls[0], "--api"), "https://rpc.filebase.io");
  assert.equal(pins.at(-1), "duval-mortgage.car");
  assert.deepEqual(published.group, {
    cid: "bafyroot",
    schema: "s",
    tables: "bafytables",
    car: "bafkreix3",
  });
  const page = JSON.parse(readFileSync(published.atlasPage, "utf8"));
  assert.equal(page.groups.mortgage.car, "bafkreix3");
  assert.equal(page.groups.county.cid, "x");
});
