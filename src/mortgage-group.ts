// A county's Mortgage group for Atlas, made by the Elephant CLI running the shared mortgage
// package (county-scripts). The node only prepares and runs: for each property it pins the
// documents to IPFS, writes the CLI's prepared input from the stored extraction (the page texts
// as captures, a receipt, the seed from the package's `seed`), and runs
// `elephant-cli transform --transform-zip <mortgage.zip> --data-group Mortgage`. Then it packs
// the county with `elephant-cli hash` and checks the archive with `elephant-cli validate`.
// Which values are read, which loans are held back and how they map to the lexicon are all the
// package's (see county-scripts README "Mortgage package").
import { execFile } from "node:child_process";
import { mkdir, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import AdmZip from "adm-zip";
import { countyPage } from "./atlas.ts";
import { pagesKey } from "./extraction.ts";
import type { Pin } from "./ipfs.ts";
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
  out: string; // working directory: inputs/, transformed/, the county CAR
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
  await mkdir(join(o.out, "inputs"), { recursive: true });
  // `package` takes the handler as a file: the package's own handler.js, as signed.
  const handlerPath = join(o.out, "mortgage-handler.js");
  await writeFile(
    handlerPath,
    new AdmZip(o.mortgage.packagePath).readFile("handler.js")!,
  );
  const built: {
    parcel: string;
    loans: number;
    propertyCid: string;
    car: string;
  }[] = [];
  let loans = 0;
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
      zip.addFile(
        "captures/receipt.json",
        Buffer.from(JSON.stringify({ fips: o.fips, loans: receiptLoans })),
      );
      captures.unshift({ name: "receipt", path: "captures/receipt.json" });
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
        Buffer.from(JSON.stringify({ sourceUrl, captures })),
      );
      const input = join(o.out, "inputs", parcel + ".zip");
      await writeFile(input, zip.toBuffer());
      // One property, end to end in the CLI: transform with the package's handler, build the
      // Seed from the seed files, embed the captures as source_document, validate against the
      // lexicon, hash (packed) and self-verify its CAR.
      const dir = join(o.out, "properties", parcel);
      const result = await o.cli([
        "package",
        "--input-zip",
        input,
        "--handler",
        handlerPath,
        "--data-group",
        "Mortgage",
        "--output-dir",
        dir,
      ]);
      const report = result.report as { property_cid?: string };
      if (!result.ok || !report.property_cid)
        throw Error(
          "package failed: " + JSON.stringify(result.report).slice(0, 300),
        );
      built.push({
        parcel,
        loans: records.length,
        propertyCid: report.property_cid,
        car: join(dir, "property.car"),
      });
      loans += records.length;
      log(`${parcel}: ${records.length} loan(s)`);
    } catch (e) {
      for (const r of records)
        held.push({
          instrument: r.instrumentNumber,
          reason: "build failed: " + String(e).slice(0, 300),
        });
    }
  }
  await writeFile(join(o.out, "held.json"), JSON.stringify(held, null, 1));
  // Each property is a validated, self-verified archive (properties/<parcel>/property.car,
  // hashed.zip, hash-results.csv). Combining them into the county's one Mortgage archive for
  // Atlas is the publication step's.
  return { properties: built.length, loans, held, built };
}
