// Loan-field extraction from stored mortgage documents with the free macOS OCR engines
// (Apple Vision and LiveText) and the rule-based parser. macOS only.
//
// For each archived document: read its first pages, OCR them with both engines, parse each
// engine's text, keep Vision's value for each field and fall back to LiveText's when Vision's
// is blank, then write extracted/<ST>/<county>/<year>/<instrument>.json next to the archive.
// Blank key fields or engine disagreements set needs_review; nothing is guessed.
import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { checkRecord } from "./checks.ts";
import {
  extract,
  fieldNames,
  parcelId,
  termFromDates,
  type Fields,
  type OcrItem,
} from "./parser.ts";

const run = promisify(execFile);
export const parserVersion = "mac-ocr-regex-3";
export type Engine = "vision" | "livetext";
export type OcrPage = Partial<Record<Engine, OcrItem[]>>;
export type Ocr = (
  files: string[],
  pages: number[],
  engines: Engine[],
) => Promise<{ pages: OcrPage[]; livetext: boolean; seconds: number }>;

type Store = {
  get(key: string): Promise<Buffer | null>;
  put(key: string, data: Buffer, replace?: boolean): Promise<void>;
};
type Manifest = {
  requestIdentifier: string;
  instrumentNumber: string;
  county: string;
  state: string;
  recordDate: string;
  docType?: string | null;
  contentType: string;
  files?: { key: string }[];
  objectKey?: string; // older receipts describe a single PDF at the top level
};

// ---------- OCR helper ----------

// Compile src/mac-ocr.swift once per source version with the Xcode command-line tools.
export async function macOcr(binDirectory = "data/bin"): Promise<Ocr> {
  if (process.platform !== "darwin") throw Error("Mac OCR needs macOS");
  const source = new URL("./mac-ocr.swift", import.meta.url);
  const code = await readFile(source);
  const hash = createHash("sha256").update(code).digest("hex").slice(0, 12);
  const binary = join(binDirectory, "mac-ocr-" + hash);
  try {
    await stat(binary);
  } catch {
    await mkdir(binDirectory, { recursive: true, mode: 0o700 });
    const temp = binary + "." + randomUUID();
    await run("swiftc", ["-O", "-o", temp, source.pathname], {
      timeout: 600000,
    });
    await run("mv", [temp, binary]);
  }
  return async (files, pages, engines) => {
    const started = Date.now();
    const { stdout } = await run(
      binary,
      ["--pages", pages.join(","), "--engines", engines.join(","), ...files],
      { timeout: 300000, maxBuffer: 64 * 1024 * 1024 },
    );
    const out = JSON.parse(stdout) as { pages: OcrPage[]; livetext: boolean };
    return { ...out, seconds: (Date.now() - started) / 1000 };
  };
}

// ---------- combining the engines ----------

const keyFields = ["loan_amount", "note_date", "maturity_date"] as const;
const mortgageType = {
  FHA: "Fha",
  VA: "Va",
  USDA: "UsdaRuralDevelopment",
  GSE: "Conventional",
};
// A stored page must be a real image or PDF: some county sites answer a page request with an
// error text that the archive saved under the page's name.
export function isPageFile(bytes: Buffer) {
  const head = bytes.subarray(0, 8);
  return (
    head.subarray(0, 4).equals(Buffer.from([0x89, 0x50, 0x4e, 0x47])) || // PNG
    head.subarray(0, 3).equals(Buffer.from([0xff, 0xd8, 0xff])) || // JPEG
    head.subarray(0, 4).toString("latin1") === "%PDF" ||
    ["II*\0", "MM\0*"].includes(head.subarray(0, 4).toString("latin1")) || // TIFF
    head.subarray(0, 3).toString("latin1") === "GIF"
  );
}

// Fields read again from the following page when the first pages left them blank: the
// property clause, parcel number and riders often continue there. Party names and the
// MERS MIN are defined on the first pages only.
const laterPage = [
  "loan_amount",
  "note_date",
  "maturity_date",
  "term_months",
  "program",
  "prepayment_penalty",
  "parcel_id",
  "trustee_name",
  "property_address",
  "legal_description",
  "condominium_rider",
  "pud_rider",
  "interest_rate_type",
  "loan_purpose",
  "lien_priority",
  "occupancy",
] as const;

const blank = (v: unknown) => v === null || (Array.isArray(v) && !v.length);
const same = (a: unknown, b: unknown) =>
  JSON.stringify(a) === JSON.stringify(b);

export function textOf(
  pages: OcrPage[],
  engine: Engine,
  orderPage: (i: OcrItem[]) => string,
) {
  return pages
    .map((p, i) => `=== PAGE ${i + 1} ===\n` + orderPage(p[engine] ?? []))
    .join("\n");
}

// Vision first; LiveText fills a field only when Vision left it blank.
export function combine(results: Partial<Record<Engine, Fields>>) {
  const order = (["vision", "livetext"] as const).filter((e) => results[e]);
  const fields = {} as Record<(typeof fieldNames)[number], unknown>;
  const sources: Record<string, Engine> = {};
  const review: string[] = [];
  for (const name of fieldNames) {
    const engine = order.find((e) => !blank(results[e]![name]));
    fields[name] = engine ? results[engine]![name] : null;
    if (engine) sources[name] = engine;
  }
  for (const name of keyFields) {
    if (blank(fields[name])) review.push("missing " + name);
    const [a, b] = order.map((e) => results[e]![name]);
    if (order.length === 2 && !blank(a) && !blank(b) && !same(a, b))
      review.push("engines disagree on " + name);
  }
  return { fields: fields as Fields, sources, review };
}

// A county cover sheet (e-recording receipt, return-to page) carries none of the instrument's
// own wording; the mortgage itself then starts on the next page.
// It is short; a full page of an instrument is not, whatever its wording.
export function isCoverSheet(text: string) {
  const lines = text.split("\n").filter((l) => l.trim()).length;
  return (
    lines < 40 &&
    !/Borrower\W{0,3}\s*(is|a|i)\b|DEFINITIONS|Security Instrument|promissory note|trustor|mortgagor|grantor|"Owner"|"Lender"/i.test(
      text,
    )
  );
}

// ---------- one document ----------

export async function extractDocument(
  store: Store,
  base: string, // documents/<ST>/<county>/<year>/<instrument>/
  ocr: Ocr,
  orderPage: (i: OcrItem[]) => string,
  {
    pages = 2,
    engines = ["vision", "livetext"] as Engine[],
    outputPrefix = "extracted",
    keepText = false, // also store the OCR text beside the record (gate review only)
  } = {},
): Promise<"extracted" | "review" | "exists" | "missing"> {
  const raw = await store.get(base + "index.json");
  if (!raw) return "missing";
  const manifest = JSON.parse(raw.toString()) as Manifest;
  const year = /^\d{4}/.exec(manifest.recordDate)?.[0] ?? "unknown-year";
  const instrument = base.split("/").at(-2)!;
  const key = `${outputPrefix}/${manifest.state}/${manifest.county}/${year}/${instrument}.json`;
  if (await store.get(key)) return "exists";

  const dir = join(tmpdir(), "mining-ocr-" + randomUUID());
  await mkdir(dir, { recursive: true, mode: 0o700 });
  try {
    const pdf = manifest.contentType === "application/pdf";
    // Fetch one page more than needed so a cover sheet can be skipped without a second fetch.
    const want = Array.from({ length: pages + 1 }, (_, i) => i + 1);
    const stored =
      manifest.files ??
      (manifest.objectKey ? [{ key: manifest.objectKey }] : []);
    if (!stored.length) return "missing";
    const files: string[] = [];
    const notPages: string[] = [];
    // Read past stored pages that are not images (see isPageFile), up to pages + 2 real ones.
    for (const file of pdf ? stored.slice(0, 1) : stored) {
      if (files.length === pages + 2) break;
      const bytes = await store.get(file.key);
      if (!bytes) return "missing";
      if (!isPageFile(bytes)) {
        notPages.push(file.key.split("/").at(-1)!);
        continue;
      }
      const path = join(dir, file.key.split("/").at(-1)!);
      await writeFile(path, bytes, { mode: 0o600 });
      files.push(path);
    }
    if (!files.length) return "missing";
    let out = await ocr(
      pdf ? files : files.slice(0, pages),
      pdf ? want.slice(0, pages) : [],
      engines,
    );
    let used = want.slice(0, out.pages.length);
    let cover: OcrPage | undefined;
    if (
      out.pages.length &&
      isCoverSheet(textOf(out.pages.slice(0, 1), "vision", orderPage))
    ) {
      const next = await ocr(
        pdf ? files : files.slice(1, pages + 1),
        pdf ? want.slice(1) : [],
        engines,
      );
      if (next.pages.length) {
        cover = out.pages[0];
        out = { ...next, seconds: out.seconds + next.seconds };
        used = want.slice(1, 1 + next.pages.length);
      }
    }
    const parsed: Partial<Record<Engine, Fields>> = {};
    for (const engine of engines) {
      if (engine === "livetext" && !out.livetext) continue;
      parsed[engine] = extract(textOf(out.pages, engine, orderPage));
    }
    const { fields, sources, review } = combine(parsed);
    // The property clause, parcel number and riders often continue on the next page; a
    // parcel number may also sit on a county cover sheet. Read the next page with both
    // engines and fill only what is still blank, Vision first, then LiveText.
    let extraPage: number | undefined;
    let extraPages: OcrPage[] = [];
    const next = used.at(-1)! + 1;
    const input = pdf ? files : files.slice(next - 1, next);
    if (laterPage.some((f) => blank(fields[f])) && input.length) {
      const more = await ocr(input, pdf ? [next] : [], engines);
      out.seconds += more.seconds;
      if (more.pages[0]) {
        extraPages = [more.pages[0]];
        extraPage = next;
      }
    }
    const allPages = [...out.pages, ...extraPages];
    const parcelBefore = fields.parcel_id;
    if (extraPages.length)
      for (const engine of Object.keys(parsed) as Engine[]) {
        const again = extract(textOf(allPages, engine, orderPage));
        for (const f of laterPage)
          if (blank(fields[f]) && !blank(again[f])) {
            (fields as Record<string, unknown>)[f] = again[f];
            sources[f] = engine;
          }
      }
    let parcelPage: number | undefined =
      !parcelBefore && fields.parcel_id ? extraPage : undefined;
    if (!fields.parcel_id && cover)
      for (const engine of ["vision", "livetext"] as const) {
        const id = cover[engine] ? parcelId(orderPage(cover[engine])) : null;
        if (id) {
          fields.parcel_id = id;
          sources.parcel_id = engine;
          parcelPage = 1;
          break;
        }
      }
    fields.term_months =
      termFromDates(fields.note_date, fields.maturity_date) ??
      fields.term_months;
    for (const f of ["loan_amount", "note_date", "maturity_date"] as const)
      if (!blank(fields[f])) {
        const i = review.indexOf("missing " + f);
        if (i >= 0) review.splice(i, 1);
      }
    if (notPages.length)
      review.push("stored pages are not images: " + notPages.join(", "));
    const record = {
      requestIdentifier: manifest.requestIdentifier,
      instrumentNumber: manifest.instrumentNumber,
      county: manifest.county,
      state: manifest.state,
      recordDate: manifest.recordDate,
      docType: manifest.docType ?? null,
      loan_amount: fields.loan_amount,
      note_amount: fields.loan_amount,
      note_date: fields.note_date,
      end_date: fields.maturity_date,
      term_months: fields.term_months,
      mortgage_type: fields.program ? mortgageType[fields.program] : null,
      prepayment_penalty_indicator: fields.prepayment_penalty,
      mers_min: fields.mers_min,
      parcel_id: fields.parcel_id,
      trustee_name: fields.trustee_name,
      property_address: fields.property_address,
      legal_description: fields.legal_description,
      condominium_rider: fields.condominium_rider,
      pud_rider: fields.pud_rider,
      interest_rate_type: fields.interest_rate_type,
      loan_purpose: fields.loan_purpose,
      lien_priority: fields.lien_priority,
      occupancy: fields.occupancy,
      // Names read from the document. The county index stays the source of truth for parties.
      lender_name: fields.lender,
      borrower_names: fields.borrowers,
      sources,
      needs_review: review.length > 0,
      review,
      checks: checkRecord(
        {
          loan_amount: fields.loan_amount,
          note_date: fields.note_date,
          end_date: fields.maturity_date,
          term_months: fields.term_months,
          review,
        },
        Object.keys(parsed).map((e) =>
          textOf(allPages, e as Engine, orderPage),
        ),
        manifest.recordDate,
      ),
      method: {
        parser: parserVersion,
        engines: Object.keys(parsed),
        pages: extraPage ? [...used, extraPage] : used,
        parcelPage,
        ocrSeconds: Math.round(out.seconds * 10) / 10,
      },
      extractedAt: new Date().toISOString(),
    };
    try {
      await store.put(key, Buffer.from(JSON.stringify(record, null, 2)), false);
      if (keepText)
        await store.put(
          key.replace(/\.json$/, ".txt"),
          Buffer.from(
            Object.keys(parsed)
              .map(
                (e) =>
                  `##### ${e}\n` + textOf(allPages, e as Engine, orderPage),
              )
              .join("\n"),
          ),
          true,
        );
    } catch (error) {
      // A replayed attempt may already have written this record with another timestamp.
      if (!(await store.get(key))) throw error;
      return "exists";
    }
    return review.length ? "review" : "extracted";
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

// ---------- planning ----------

// Archived documents of one county-year that have no extraction record yet, newest first.
export async function pending(
  list: (prefix: string) => AsyncIterable<string>,
  state: string,
  county: string,
  year: number,
  outputPrefix = "extracted",
) {
  const done = new Set<string>();
  for await (const key of list(`${outputPrefix}/${state}/${county}/${year}/`))
    if (key.endsWith(".json")) done.add(key.split("/").at(-1)!.slice(0, -5));
  const bases: string[] = [];
  for await (const key of list(`documents/${state}/${county}/${year}/`)) {
    const m = /^(documents\/[^/]+\/[^/]+\/\d{4}\/([^/]+)\/)index\.json$/.exec(
      key,
    );
    if (m && !done.has(m[2])) bases.push(m[1]);
  }
  return bases.sort().reverse();
}
