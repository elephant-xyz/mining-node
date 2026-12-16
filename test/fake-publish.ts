// A tiny archive, mortgage package and Elephant CLI for publish tests.
import { createHash } from "node:crypto";
import { mkdir, readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import AdmZip from "adm-zip";
import type { Cli } from "../src/mortgage-publish.ts";

export const pdf = (n: number) =>
  Buffer.from(`%PDF-1.4\n% document ${n}\n%%EOF\n`);
const sha = (b: Buffer | string) =>
  createHash("sha256").update(b).digest("hex");

// documents/FL/duval/...: two stored PDFs (one with a clerk parcel), a page
// set merged into a PDF and a page set not merged yet.
export function fakeArchive() {
  const files = new Map<string, Buffer>();
  const put = (key: string, value: Buffer | object) =>
    files.set(
      key,
      Buffer.isBuffer(value) ? value : Buffer.from(JSON.stringify(value)),
    );
  const identity = (instrumentNumber: string, recordDate: string) => ({
    requestIdentifier: "duval-or:" + instrumentNumber,
    county: "duval",
    state: "FL",
    instrumentNumber,
    recordDate,
    sourceUrl: "https://or.duvalclerk.com/doc/" + instrumentNumber,
  });
  const stored = (
    instrument: string,
    date: string,
    n: number,
    clerk?: object,
  ) => {
    const base = `documents/FL/duval/${date.slice(0, 4)}/${instrument}/`;
    put(base + "document.pdf", pdf(n));
    put(base + "index.json", {
      ...identity(instrument, date),
      contentType: "application/pdf",
      files: [
        {
          key: base + "document.pdf",
          bytes: pdf(n).length,
          sha256: sha(pdf(n)),
        },
      ],
      ...(clerk ? { clerk } : {}),
    });
  };
  stored("2020000001", "2020-02-26", 1);
  stored("2021000002", "2021-03-01", 2, {
    parcelIdentifier: "1734090110R",
    propertyAddress: "1 MAIN ST, JACKSONVILLE FL",
  });
  // A page set with its merged PDF, and one without.
  for (const [instrument, merged] of [
    ["2022000003", true],
    ["2022000004", false],
  ] as const) {
    const base = `documents/FL/duval/2022/${instrument}/`;
    put(base + "page-0001.png", Buffer.from("png"));
    put(base + "index.json", {
      ...identity(instrument, "2022-05-05"),
      contentType: "image/png",
      files: [{ key: base + "page-0001.png", bytes: 3, sha256: sha("png") }],
    });
    if (merged) {
      put(base + "document.pdf", pdf(3));
      put(base + "merged.json", {
        key: base + "document.pdf",
        bytes: pdf(3).length,
        sha256: sha(pdf(3)),
        pages: 1,
      });
    }
  }
  return {
    files,
    put,
    async get(key: string) {
      return files.get(key) ?? null;
    },
    async *list(prefix: string) {
      for (const key of [...files.keys()].sort())
        if (key.startsWith(prefix)) yield key;
    },
  };
}

// A mortgage package whose seed needs a parcel and an address, like the real one.
export async function fakePackage(dir: string, version = "mortgage-test") {
  const zip = new AdmZip();
  zip.addFile(
    "handler.js",
    Buffer.from(`
export const version = ${JSON.stringify(version)}
export function seed(rec, rule) {
  if (!rec.parcel_id) return { held: "no parcel number on the document" }
  const parcel = rule ? rule(rec.parcel_id) : rec.parcel_id
  if (!parcel) return { held: "bad parcel" }
  if (typeof rec.property_address !== "string") return { held: "no address" }
  return { parcel, address: rec.property_address }
}
export async function handler() {}
`),
  );
  await mkdir(dir, { recursive: true });
  const packagePath = join(dir, "mortgage.zip");
  const bytes = zip.toBuffer();
  await writeFile(packagePath, bytes);
  return { packagePath, sha256: sha(bytes) };
}

type Call = { args: string[]; input?: Record<string, string> };
// The CLI: `package` fails for instruments in `fail`, otherwise writes a
// hashed ZIP with one loan; the county CID depends on the loans hashed.
export function fakeCli(fail: string[] = []) {
  const calls: Call[] = [];
  const cli: Cli = async (args) => {
    const call: Call = { args };
    calls.push(call);
    const opt = (name: string) => args[args.indexOf(name) + 1];
    switch (args[0]) {
      case "package": {
        const input = opt("--input-dir");
        call.input = {};
        for (const name of [
          "parcel.json",
          "address.json",
          "captures.json",
          "captures/receipt.json",
        ])
          try {
            call.input[name] = await readFile(join(input, name), "utf8");
          } catch {}
        const receipt = JSON.parse(call.input["captures/receipt.json"]);
        const instrument = receipt.loans[0].instrumentNumber;
        if (fail.includes(instrument))
          return { ok: false, report: { ok: false, error: "ocr failed" } };
        const out = opt("--output-dir");
        await mkdir(out, { recursive: true });
        const zip = new AdmZip();
        zip.addFile(
          `root-${instrument}/root-${instrument}.json`,
          Buffer.from(
            JSON.stringify({
              label: "Mortgage",
              entities: {
                loan1: {
                  lender_name: "BANK",
                  loan_amount: null,
                  request_identifier: "x",
                },
                addr1: { unnormalized_address: "1 MAIN" },
              },
              relationships: {
                loan_has_address: [{ from: "loan1", to: "addr1" }],
              },
            }),
          ),
        );
        zip.writeZip(join(out, "hashed.zip"));
        const seeded = !!call.input["parcel.json"];
        return {
          ok: true,
          report: seeded
            ? { property_cid: "prop-" + instrument }
            : { group_cid: "group-" + instrument },
        };
      }
      case "hash": {
        const loans = (await readdir(args[1])).sort();
        await writeFile(opt("--output-car"), loans.join(","));
        return { ok: true, report: { ok: true } };
      }
      case "validate":
        return { ok: true, report: { valid: true, error_count: 0 } };
      case "upload":
        return { ok: true, report: {} };
      case "export-tables": {
        const car = await readFile(args[1], "utf8");
        const path = opt("--atlas-page");
        let page;
        try {
          page = JSON.parse(await readFile(path, "utf8"));
        } catch {
          page = {
            county: opt("--county"),
            state: opt("--state"),
            fips: opt("--fips"),
            groups: {},
          };
        }
        page.groups.mortgage = {
          cid: "county-" + sha(car).slice(0, 8),
          schema: "schema-cid",
          tables: "tables-" + sha(car).slice(0, 8),
        };
        await mkdir(opt("--output"), { recursive: true });
        await writeFile(path, JSON.stringify(page));
        return { ok: true, report: { ok: true } };
      }
    }
    throw Error("unexpected command " + args[0]);
  };
  return { cli, calls };
}
