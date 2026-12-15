import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import AdmZip from "adm-zip";
import {
  checkInputZip,
  inputZip,
  parseCsv,
  readChunk,
  seedRows,
  splitSeed,
} from "../src/seed.ts";
import { createArchive, prefix } from "../src/archive.ts";
import { heartbeatFor } from "../src/heartbeat.ts";
import { readConfig, type Config } from "../src/config.ts";

const where = { county: "polk", state: "FL" };
const csv = [
  "parcel_id,address,method,url,multiValueQueryString,source_identifier,county,longitude,latitude",
  `252901000000011010,"123 MAIN ST, LAKELAND, FL 33801",GET,https://www.polkflpa.gov/CamaDisplay.aspx,"{'OutputMode': ['Display'], 'ParcelID': ['252901000000011010']}",252901000000011010,Polk,-81.95,28.04`,
  `252901000000011020,"9 ""B"" AVE, LAKELAND, FL 33801",GET,https://www.polkflpa.gov/CamaDisplay.aspx,"{""ParcelID"": [""252901000000011020""]}",252901000000011020-x,Polk,,`,
].join("\r\n");

async function tempArchive(t: { after(fn: () => Promise<void>): void }) {
  const root = await mkdtemp(join(tmpdir(), "seed-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  return createArchive({ provider: "filesystem", root });
}

test("parses quoted fields with commas, doubled quotes, line breaks and a BOM", () => {
  assert.deepEqual(parseCsv('﻿a,b\r\n"x, y","say ""hi""\nthere"\n\n'), [
    ["a", "b"],
    ["x, y", 'say "hi"\nthere'],
  ]);
  assert.throws(() => parseCsv('a\n"open'), /Unterminated/);
});

test("reads seed rows as the CLI does, including Python-style query strings", () => {
  const [first, second] = seedRows(csv, where);
  assert.equal(first.requestIdentifier, "252901000000011010");
  assert.equal(first.instrumentNumber, "252901000000011010");
  assert.equal(first.dataGroup, "county");
  assert.deepEqual(first.request, {
    url: "https://www.polkflpa.gov/CamaDisplay.aspx",
    method: "GET",
    multiValueQueryString: {
      OutputMode: ["Display"],
      ParcelID: ["252901000000011010"],
    },
  });
  assert.equal(first.longitude, -81.95);
  assert.equal(second.address, '9 "B" AVE, LAKELAND, FL 33801');
  assert.equal(second.longitude, undefined);
  assert.equal(prefix(second), "property/FL/polk/252901000000011020/");
});

test("builds the address from street fields when the seed has no address column", () => {
  const [row] = seedRows(
    [
      "parcel_id,street_number,street_name,street_suffix,city_name,state_code,postal_code,plus_four_postal_code,method,url,source_identifier,county",
      "1,12,OAK,ST,LAKELAND,FL,33801,1234,POST,https://example.org/p,1,Polk",
    ].join("\n"),
    where,
  );
  assert.equal(row.address, "12 OAK ST, LAKELAND, FL 33801-1234");
  assert.equal(row.request.method, "POST");
});

test("rejects seeds the CLI could not transform", () => {
  const head = "parcel_id,method,url,source_identifier,county";
  assert.throws(() => seedRows("parcel_id,url\n1,x", where), /missing column/);
  assert.throws(
    () => seedRows(`${head}\n1,GET,http://example.org/,1,Polk`, where),
    /https/,
  );
  assert.throws(
    () => seedRows(`${head}\n1,GET,https://example.org/?a=1,1,Polk`, where),
    /multiValueQueryString/,
  );
  assert.throws(
    () => seedRows(`${head}\n1,PUT,https://example.org/,1,Polk`, where),
    /GET or POST/,
  );
  assert.throws(
    () =>
      seedRows(
        `${head}\n1,GET,https://example.org/,1,Polk\n2,GET,https://example.org/,1,Polk`,
        where,
      ),
    /repeats/,
  );
  assert.throws(
    () =>
      seedRows(
        `${head},json,body\n1,POST,https://example.org/,1,Polk,{},x`,
        where,
      ),
    /both json and body/,
  );
});

test("json bodies set the content type, as the CLI does", () => {
  const [row] = seedRows(
    'parcel_id,method,url,source_identifier,county,json\n1,POST,https://example.org/q,1,Polk,"{""id"":1}"',
    where,
  );
  assert.deepEqual(row.request.json, { id: 1 });
  assert.equal(row.request.headers?.["content-type"], "application/json");
});

test("input.zip holds the CLI seed files and the page, with stable bytes", () => {
  const [row] = seedRows(csv, where);
  const page = [{ name: "input.html", bytes: Buffer.from("<html>ok</html>") }];
  const zip = inputZip(row, page);
  assert.equal(zip.name, "input.zip");
  assert.ok(
    Buffer.from(zip.bytes).equals(Buffer.from(inputZip(row, page).bytes)),
  );
  const files = Object.fromEntries(
    new AdmZip(Buffer.from(zip.bytes))
      .getEntries()
      .map((e) => [e.entryName, e.getData().toString("utf8")]),
  );
  assert.deepEqual(Object.keys(files).sort(), [
    "address.json",
    "input.html",
    "parcel.json",
    "property_seed.json",
    "unnormalized_address.json",
  ]);
  assert.equal(files["input.html"], "<html>ok</html>");
  assert.deepEqual(JSON.parse(files["property_seed.json"]), {
    source_http_request: row.request,
    request_identifier: "252901000000011010",
    parcel_id: "252901000000011010",
  });
  assert.deepEqual(JSON.parse(files["unnormalized_address.json"]), {
    source_http_request: row.request,
    request_identifier: "252901000000011010",
    full_address: "123 MAIN ST, LAKELAND, FL 33801",
    county_jurisdiction: "Polk",
    longitude: -81.95,
    latitude: 28.04,
  });
  assert.deepEqual(JSON.parse(files["address.json"]).county_name, "Polk");
  assert.deepEqual(
    JSON.parse(files["parcel.json"]).parcel_identifier,
    "252901000000011010",
  );
  checkInputZip(Buffer.from(zip.bytes));
});

test("a handler must save exactly one page, and JSON pages must parse", () => {
  const [row] = seedRows(csv, where);
  const bytes = Buffer.from("x");
  assert.throws(() => inputZip(row, []), /one page/);
  assert.throws(
    () => inputZip(row, [{ name: "document.pdf", bytes }]),
    /one page/,
  );
  assert.throws(() => inputZip(row, [{ name: "input.json", bytes }]));
  assert.throws(
    () => checkInputZip(Buffer.from("not a zip")),
    /Invalid input.zip/,
  );
});

test("splits the seed into chunks once and reads them back", async (t) => {
  const archive = await tempArchive(t);
  const c = {
    ...where,
    generation: 3,
    seed: { key: "seeds/polk/seed.csv", chunkRows: 1 },
  };
  await assert.rejects(splitSeed(archive, c), /Missing seed/);
  await archive.put(c.seed.key, Buffer.from(csv));
  const plan = await splitSeed(archive, c);
  assert.equal(plan.rows, 2);
  assert.equal(plan.chunks, 2);
  assert.match(plan.prefix, /^seeds\/polk\/chunks\/3-[a-f0-9]{16}\/$/);
  assert.deepEqual(await splitSeed(archive, c), plan);
  const second = await readChunk(archive, plan.prefix, 1);
  assert.equal(second[0].requestIdentifier, "252901000000011020-x");
});

test("the archive stores a parcel's input.zip with a receipt and finds it again", async (t) => {
  const archive = await tempArchive(t);
  const [row] = seedRows(csv, where);
  const zip = inputZip(row, [
    { name: "input.html", bytes: Buffer.from("<p>1</p>") },
  ]);
  assert.equal(await archive.present(row, 1), false);
  await archive.save(
    row,
    [zip],
    "https://www.polkflpa.gov/CamaDisplay.aspx",
    1.2,
  );
  assert.equal(await archive.present(row, 1), true);
  assert.equal(await archive.audit(row), true);
  const receipt = JSON.parse(
    (await archive.get(
      "property/FL/polk/252901000000011010/index.json",
    ))!.toString(),
  );
  assert.equal(receipt.contentType, "application/zip");
  assert.equal(
    receipt.objectKey,
    "property/FL/polk/252901000000011010/input.zip",
  );
  // A document row cannot store an input.zip, nor a parcel row a PDF.
  const doc = { ...row, dataGroup: undefined, recordDate: "2026-01-02" };
  await assert.rejects(
    archive.save(doc, [zip], "https://example.org/", 1),
    /Invalid document part/,
  );
  await assert.rejects(
    archive.save(
      row,
      [{ name: "document.pdf", bytes: Buffer.from("%PDF-1.4\n%%EOF") }],
      "https://example.org/",
      1,
    ),
    /Invalid document part/,
  );
});

const polk = {
  enabled: true,
  owner: "studio",
  generation: 1,
  dataGroup: "county",
  state: "FL",
  site: "polk-pa",
  hosts: ["www.polkflpa.gov"],
  packagePath: "/tmp/polk.zip",
  sha256: "a".repeat(64),
  sourceUrl: "https://www.polkflpa.gov/",
  seed: { key: "seeds/polk/seed.csv" },
};

test("config: a county group needs a seed under its own folder and no date schedule", () => {
  const cfg = (counties: Record<string, unknown>) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: "/tmp/test" },
        counties,
      }),
    );
  const ok = cfg({ polk: polk });
  assert.equal(ok.counties.polk.seed?.chunkRows, 500);
  assert.equal(ok.counties.polk.dataGroup, "county");
  assert.throws(
    () => cfg({ polk: { ...polk, seed: undefined } }),
    /missing schedule/,
  );
  assert.throws(
    () => cfg({ polk: { ...polk, seed: { key: "seeds/lee/seed.csv" } } }),
    /seeds\/polk/,
  );
  assert.throws(
    () =>
      cfg({
        polk: {
          ...polk,
          recent: { timeZone: "UTC", runAt: "23:59", lookbackDays: 1 },
        },
      }),
    /reads its parcels from a seed/,
  );
  assert.throws(() => cfg({ polk: { ...polk, seed: { key: "../seed.csv" } } }));
  // Mortgage stays as it was: docTypes required, no seed.
  const { dataGroup: _, seed: __, sourceUrl: ___, ...mortgage } = polk;
  void [_, __, ___];
  assert.throws(
    () =>
      cfg({
        polk: {
          ...mortgage,
          backfill: {
            startFrom: "2026-02-01",
            through: "2026-01-01",
            pass: "a",
          },
        },
      }),
    /docTypes/,
  );
  assert.throws(
    () =>
      cfg({
        polk: {
          ...mortgage,
          docTypes: ["MTG"],
          seed: polk.seed,
          recent: { timeZone: "UTC", runAt: "23:59", lookbackDays: 1 },
        },
      }),
    /seed/,
  );
});

test("a county heartbeat counts stored parcels and completes when the seed is done", () => {
  const c = { ...polk, fips: "12105" } as unknown as Config["counties"][string];
  const now = Date.parse("2026-12-15T00:00:00Z");
  const counts = {
    stored: 40,
    delayed: 0,
    recent: 0,
    history: 60,
    recovery: 0,
  };
  assert.deepEqual(heartbeatFor("203.0.113.7", c, "running", {}, null, now), {
    ip_address: "203.0.113.7",
    data_group: "county",
    source: "https://www.polkflpa.gov/",
    county: "12105",
    status: "RUNNING",
  });
  assert.deepEqual(
    heartbeatFor("203.0.113.7", c, "running", { seedRows: 100 }, counts, now)
      ?.stages,
    {
      prepare: {
        status: "RUNNING",
        progress_type: "COUNT",
        done_count: 40,
        expected_count: 100,
      },
    },
  );
  const done = heartbeatFor(
    "203.0.113.7",
    c,
    "running",
    { seedRows: 100, seedDone: true },
    { ...counts, stored: 100, history: 0 },
    now,
  );
  assert.equal(done?.status, "COMPLETED");
  assert.equal(done?.stages?.prepare.status, "COMPLETED");
});
