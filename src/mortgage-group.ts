// A county's Mortgage archive for Atlas, made entirely by the Elephant CLI running the shared
// mortgage package (county-scripts), the way the Oracle publishes a county group. The node pins
// the documents and prepares one CLI input per parcel from the stored extraction (the page texts
// as captures, the loans in captures.json, the seed from the package's `seed`). Then, all with the CLI:
//   transform (per parcel, the package's handler) -> validate (the county directory) ->
//   hash (one county CAR) -> validate (the CAR) -> export-tables (tables + the Atlas page entry)
// and, only when asked, `upload` of the CAR and the tables to Filebase (publishMortgageGroup).
// Which values are read, which loans are held back and how they map to the lexicon are all the
// package's (see county-scripts README "Mortgage package").
import { execFile } from "node:child_process";
import { cp, mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import AdmZip from "adm-zip";
import { countyPage } from "./atlas.ts";
import { pagesKey } from "./extraction.ts";
import { FILEBASE_RPC, type Pin } from "./ipfs.ts";
import type { LoadedPackage, PageText } from "./mortgage-package.ts";

type Store = { get(key: string): Promise<Buffer | null> };
type Manifest = {
  requestIdentifier: string;
  instrumentNumber: string;
  sourceUrl?: string;
  contentType: string;
  files?: { key: string }[];
  objectKey?: string;
};
export type ExtractionRecord = Record<string, unknown> & {
  instrumentNumber: string;
  requestIdentifier: string;
  recordDate: string;
  state: string;
  county: string;
};
export type Held = { instrument: string; reason: string };

// The Seed data group's schema (lexicon). Handler-mode `transform` does not write the Seed yet,
// so the node adds it from the same seed files, exactly as `elephant-cli package` writes it (same
// property CIDs; checked on Duval). Remove when the CLI writes it (asked of the CLI owner).
export const SEED_SCHEMA =
  "bafkreifwh2sg4o2jexdz2ivi6zvscujtw4fjrmlcbrg4h74j5l4rjoi74q";
async function writeSeed(dir: string, address: Buffer) {
  await writeFile(join(dir, "address.json"), address);
  await writeFile(
    join(dir, "address_has_parcel.json"),
    JSON.stringify({
      from: { "/": "./address.json" },
      to: { "/": "./parcel.json" },
    }),
  );
  await writeFile(
    join(dir, SEED_SCHEMA + ".json"),
    JSON.stringify({
      label: "Seed",
      relationships: {
        address_has_parcel: { "/": "./address_has_parcel.json" },
      },
    }),
  );
}

// One Elephant CLI command with --json: its parsed report, and whether it succeeded (exit 0).
export type Cli = (args: string[]) => Promise<{ ok: boolean; report: unknown }>;
export function elephantCli(binary: string): Cli {
  const run = promisify(execFile);
  return async (args) => {
    try {
      const { stdout } = await run(binary, [...args, "--json"], {
        maxBuffer: 256 * 1024 * 1024,
        timeout: 3600000,
      });
      return { ok: true, report: JSON.parse(stdout) };
    } catch (e) {
      const error = e as { code?: number; stdout?: string; stderr?: string };
      // Exit 1: the input failed its checks, with a report. Exit 2 or no report: it could not run.
      if (error.code === 1 && error.stdout) {
        try {
          return { ok: false, report: JSON.parse(error.stdout) };
        } catch {}
      }
      throw Error(
        `elephant-cli ${args[0]} could not run: ${String(error.stderr ?? e).slice(0, 300)}`,
      );
    }
  };
}

export type BuildOptions = {
  store: Store; // the document archive (records, page texts, manifests, pages)
  records: ExtractionRecord[];
  state: string;
  county: string;
  fips: string;
  out: string; // working directory: inputs/, transformed/, county/, the CAR, tables/, atlas/
  mortgage: LoadedPackage;
  cli: Cli;
  pin: Pin | null; // null: dry run, file.ipfs_url stays null (never publish that)
  recordsPrefix?: string; // where each record's .pages.json lives
  parcelIdentifier?: (printed: string) => string | null; // the county handler's rule
  allowReplace?: boolean; // the county already publishes a mortgage group
  atlas?: { fetchImpl?: typeof fetch; atlasDir?: string };
  log?: (line: string) => void;
};

export async function buildMortgageGroup(o: BuildOptions) {
  const log = o.log ?? (() => {});
  const { pkg } = o.mortgage;
  const page = await countyPage(o.state, o.county, o.atlas);
  if (page?.groups.mortgage && !o.allowReplace)
    throw Error(
      `${o.state}/${o.county} already publishes a mortgage group (${page.groups.mortgage.cid}); a new archive replaces it. Pass allowReplace after deciding how its loans carry over.`,
    );

  const held: Held[] = [];
  const properties = new Map<
    string,
    { address: string; records: ExtractionRecord[] }
  >();
  for (const r of o.records) {
    const s = pkg.seed(r, o.parcelIdentifier);
    if ("held" in s) {
      held.push({ instrument: r.instrumentNumber, reason: s.held });
      continue;
    }
    const entry = properties.get(s.parcel) ?? {
      address: s.address,
      records: [],
    };
    entry.records.push(r);
    properties.set(s.parcel, entry);
  }

  await rm(o.out, { recursive: true, force: true });
  for (const d of ["inputs", "transformed", "county"])
    await mkdir(join(o.out, d), { recursive: true });
  const groupDir = join(o.out, "county");
  const built = new Map<string, ExtractionRecord[]>();
  for (const [parcel, { address, records }] of properties) {
    try {
      const zip = new AdmZip();
      const captures: { name: string; path: string }[] = [];
      const receiptLoans = [];
      let sourceUrl: string | undefined;
      for (const [index, r] of records.entries()) {
        const k = index + 1;
        const year = /^\d{4}/.exec(r.recordDate)?.[0];
        const base = `documents/${r.state}/${r.county}/${year}/${r.instrumentNumber}/`;
        const manifest = JSON.parse(
          (await o.store.get(base + "index.json"))!.toString(),
        ) as Manifest;
        const recordKey = `${o.recordsPrefix ?? "extracted"}/${r.state}/${r.county}/${year}/${r.instrumentNumber}.json`;
        const texts = await o.store.get(pagesKey(recordKey));
        if (!texts) throw Error("page texts missing for " + r.instrumentNumber);
        const pageNames = (JSON.parse(texts.toString()) as PageText[]).map(
          (p, i) =>
            Object.fromEntries(
              Object.entries(p).map(([engine, text]) => {
                const name = `l${k}-${engine}-p${i + 1}`;
                const path = `captures/${name}.txt`;
                zip.addFile(path, Buffer.from(text ?? ""));
                captures.push({ name, path });
                return [engine, name];
              }),
            ),
        );
        const stored =
          manifest.files ??
          (manifest.objectKey ? [{ key: manifest.objectKey }] : []);
        const files = [];
        for (const f of stored) {
          const bytes = await o.store.get(f.key);
          if (!bytes) throw Error("stored page missing: " + f.key);
          const pinned = o.pin
            ? await o.pin(
                bytes,
                `${r.instrumentNumber}-${f.key.split("/").at(-1)}`,
                manifest.contentType === "application/pdf"
                  ? "application/pdf"
                  : "image/png",
              )
            : null;
          files.push({ key: f.key, ipfsUrl: pinned?.ipfsUrl ?? null });
        }
        sourceUrl ??= manifest.sourceUrl;
        receiptLoans.push({
          instrumentNumber: r.instrumentNumber,
          requestIdentifier: r.requestIdentifier,
          recordDate: r.recordDate,
          state: r.state,
          county: r.county,
          sourceUrl: manifest.sourceUrl,
          contentType: manifest.contentType,
          files,
          pages: pageNames,
        });
      }
      // The loans go in the manifest, not in a capture: the package reads them from there, and the
      // CLI embeds only captures, so they are never stored as a source_document.
      // The seed: the county's own parcel record (same content, same CID) and the printed address.
      zip.addFile(
        "parcel.json",
        Buffer.from(JSON.stringify({ parcel_identifier: parcel })),
      );
      zip.addFile(
        "address.json",
        Buffer.from(JSON.stringify({ unnormalized_address: address })),
      );
      zip.addFile(
        "captures.json",
        Buffer.from(
          JSON.stringify({ sourceUrl, captures, fips: o.fips, loans: receiptLoans }),
        ),
      );
      const input = join(o.out, "inputs", parcel + ".zip");
      await writeFile(input, zip.toBuffer());
      // The package's handler, run by the CLI: loan, file (ipfs_url), person/company and their
      // relationships to the parcel, with the captures embedded as source_document.
      const transformed = join(o.out, "transformed", parcel + ".zip");
      const result = await o.cli([
        "transform",
        "--input-zip",
        input,
        "--transform-zip",
        o.mortgage.packagePath,
        "--data-group",
        "Mortgage",
        "--embed-captures",
        "--output-zip",
        transformed,
      ]);
      if (!result.ok)
        throw Error(
          "transform failed: " + JSON.stringify(result.report).slice(0, 300),
        );
      const dir = join(groupDir, parcel);
      await mkdir(dir, { recursive: true });
      for (const entry of new AdmZip(transformed).getEntries())
        if (!entry.isDirectory && entry.entryName.startsWith("data/"))
          await writeFile(
            join(dir, entry.entryName.slice("data/".length)),
            entry.getData(),
          );
      await writeSeed(dir, zip.readFile("address.json")!);
      built.set(parcel, records);
      log(`${parcel}: ${records.length} loan(s)`);
    } catch (e) {
      for (const r of records)
        held.push({
          instrument: r.instrumentNumber,
          reason: "build failed: " + String(e).slice(0, 300),
        });
    }
  }
  const holdBack = (parcel: string, reason: string) => {
    for (const r of built.get(parcel) ?? [])
      held.push({ instrument: r.instrumentNumber, reason });
    built.delete(parcel);
  };
  const finish = async () => {
    await writeFile(join(o.out, "held.json"), JSON.stringify(held, null, 1));
    const loans = [...built.values()].reduce((n, r) => n + r.length, 0);
    return { properties: built.size, loans, held };
  };
  if (!built.size) return { ...(await finish()), car: null };

  // The county directory, checked against the lexicon. A property that fails is set aside
  // (invalid/<parcel>) and held back with the CLI's findings; the rest go on.
  const groupCheck = await o.cli([
    "validate",
    groupDir,
    "--output-csv",
    join(o.out, "group-validate.csv"),
  ]);
  if (!groupCheck.ok) {
    const failed = (groupCheck.report as { failed?: string[] }).failed ?? [];
    if (!failed.length)
      throw Error(
        "validate failed: " + JSON.stringify(groupCheck.report).slice(0, 300),
      );
    const findings = (await readFile(join(o.out, "group-validate.csv"), "utf8"))
      .split("\n")
      .slice(1)
      .map((line) => line.split(","));
    await mkdir(join(o.out, "invalid"), { recursive: true });
    for (const parcel of failed) {
      // Only where and what (never the value: it may be a borrower's name).
      const why = findings
        .filter((f) => f[0] === parcel)
        .map((f) => `${f[3]} ${f[4]}`)
        .slice(0, 3)
        .join("; ");
      await rename(join(groupDir, parcel), join(o.out, "invalid", parcel));
      holdBack(parcel, "failed validation: " + why);
    }
    if (!built.size) return { ...(await finish()), car: null };
    const again = await o.cli(["validate", groupDir]);
    if (!again.ok)
      throw Error(
        "validate failed: " + JSON.stringify(again.report).slice(0, 300),
      );
  }

  // One county archive, checked, then its tables and the county's Atlas page entry.
  const car = join(o.out, `${o.county}-mortgage.car`);
  const hashed = await o.cli([
    "hash",
    groupDir,
    "--output-zip",
    join(o.out, "hashed"),
    "--output-csv",
    join(o.out, "hash.csv"),
    "--output-car",
    car,
  ]);
  if (!hashed.ok)
    throw Error("hash failed: " + JSON.stringify(hashed.report).slice(0, 300));
  const carCheck = await o.cli([
    "validate",
    car,
    "--output-csv",
    join(o.out, "car-validate.csv"),
  ]);
  if (!carCheck.ok)
    throw Error(
      "the county CAR failed validation: " +
        JSON.stringify(carCheck.report).slice(0, 300),
    );
  const atlasPage = join(
    o.out,
    "atlas",
    "counties",
    o.state,
    o.county + ".json",
  );
  await mkdir(join(o.out, "atlas", "counties", o.state), { recursive: true });
  if (page) await writeFile(atlasPage, JSON.stringify(page, null, 2) + "\n");
  const tables = await o.cli([
    "export-tables",
    car,
    "--output",
    join(o.out, "tables"),
    "--output-json",
    join(o.out, "tables-export.json"),
    "--atlas-page",
    atlasPage,
    "--county",
    o.county,
    "--state",
    o.state,
    "--fips",
    o.fips,
  ]);
  if (!tables.ok)
    throw Error(
      "export-tables failed: " + JSON.stringify(tables.report).slice(0, 300),
    );
  const entry = JSON.parse(await readFile(atlasPage, "utf8")).groups
    ?.mortgage as { cid: string; schema: string; tables: string };
  return {
    ...(await finish()),
    car,
    root: entry.cid,
    group: entry,
    tables: join(o.out, "tables"),
    atlasPage,
  };
}

// Publish what buildMortgageGroup made in `out`: the CLI uploads the county CAR and the tables
// to Filebase and reads each back through the gateway; the CAR file itself is pinned as one
// file (read back and checked by sha256) for the page's `car`. Leaves the Atlas page ready for
// the Atlas pull request, which is reviewed and merged by people.
export async function publishMortgageGroup(o: {
  out: string;
  state: string;
  county: string;
  cli: Cli;
  pin: Pin;
  api?: string; // Kubo RPC; default Filebase (FILEBASE_* in the environment)
  log?: (line: string) => void;
}) {
  const log = o.log ?? (() => {});
  const api = o.api ?? FILEBASE_RPC;
  const car = join(o.out, `${o.county}-mortgage.car`);
  const atlasPage = join(
    o.out,
    "atlas",
    "counties",
    o.state,
    o.county + ".json",
  );
  const uploaded: Record<string, unknown> = {};
  for (const [name, input] of [
    ["car", car],
    ["tables", join(o.out, "tables")],
  ] as const) {
    const r = await o.cli([
      "upload",
      input,
      "--api",
      api,
      "--output-json",
      join(o.out, `upload-${name}.json`),
    ]);
    if (!r.ok)
      throw Error(
        `upload of the ${name} failed: ` +
          JSON.stringify(r.report).slice(0, 300),
      );
    uploaded[name] = r.report;
    log(`uploaded the ${name}`);
  }
  const carFile = await o.pin(
    await readFile(car),
    `${o.county}-mortgage.car`,
    "application/vnd.ipld.car",
  );
  const page = JSON.parse(await readFile(atlasPage, "utf8"));
  page.groups.mortgage.car = carFile.cid;
  await writeFile(atlasPage + ".tmp", JSON.stringify(page, null, 2) + "\n");
  await cp(atlasPage + ".tmp", atlasPage);
  await rm(atlasPage + ".tmp");
  log(`car ${carFile.cid}; Atlas page ready: ${atlasPage}`);
  return { uploaded, car: carFile.cid, atlasPage, group: page.groups.mortgage };
}
