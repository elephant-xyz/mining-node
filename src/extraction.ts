// Loan-field extraction from stored mortgage documents with the free macOS OCR engines (Apple
// Vision and LiveText). macOS only.
//
// The node runs the engine: it reads a document's first pages from the archive, OCRs them with
// both engines, and stores what the shared mortgage package (county-scripts, see
// mortgage-package.ts) makes of them:
//   extracted/<ST>/<county>/<year>/<instrument>.json        the extraction record
//   extracted/<ST>/<county>/<year>/<instrument>.pages.json  each page's text per engine
// Every rule that decides a value is in the package; each record names the package that made
// it (method.package). The page texts are what the Elephant CLI transform reads later.
import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import {
  packageStamp,
  type Engine,
  type LoadedPackage,
  type OcrItem,
  type PageText,
} from "./mortgage-package.ts";

const run = promisify(execFile);
export type { Engine };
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

export const recordKey = (outputPrefix: string, manifest: Manifest) =>
  `${outputPrefix}/${manifest.state}/${manifest.county}/${/^\d{4}/.exec(manifest.recordDate)?.[0] ?? "unknown-year"}/${manifest.instrumentNumber}.json`;
export const pagesKey = (recordKey: string) =>
  recordKey.replace(/\.json$/, ".pages.json");

// ---------- one document ----------

export async function extractDocument(
  store: Store,
  base: string, // documents/<ST>/<county>/<year>/<instrument>/
  ocr: Ocr,
  mortgage: LoadedPackage,
  {
    engines = ["vision", "livetext"] as Engine[],
    outputPrefix = "extracted",
  } = {},
): Promise<"extracted" | "review" | "exists" | "missing"> {
  const { pkg } = mortgage;
  const raw = await store.get(base + "index.json");
  if (!raw) return "missing";
  const manifest = JSON.parse(raw.toString()) as Manifest;
  manifest.instrumentNumber ??= base.split("/").at(-2)!;
  const key = recordKey(outputPrefix, manifest);
  if (await store.get(key)) return "exists";

  const dir = join(tmpdir(), "mining-ocr-" + randomUUID());
  await mkdir(dir, { recursive: true, mode: 0o700 });
  try {
    const pdf = manifest.contentType === "application/pdf";
    const want = pkg.pagesToRead;
    const stored =
      manifest.files ??
      (manifest.objectKey ? [{ key: manifest.objectKey }] : []);
    if (!stored.length) return "missing";
    const files: string[] = [];
    const notPages: string[] = [];
    // Read past stored pages that are not images (see isPageFile).
    for (const file of pdf ? stored.slice(0, 1) : stored) {
      if (files.length === want) break;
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
    const out = await ocr(
      files,
      pdf ? Array.from({ length: want }, (_, i) => i + 1) : [],
      engines,
    );
    const used = engines.filter((e) => e !== "livetext" || out.livetext);
    const pages: PageText[] = out.pages.map((page) =>
      Object.fromEntries(used.map((e) => [e, pkg.orderPage(page[e] ?? [])])),
    );
    const read = pkg.record(pages, manifest.recordDate);
    const review = [...read.review];
    if (notPages.length)
      review.push("stored pages are not images: " + notPages.join(", "));
    const record = {
      requestIdentifier: manifest.requestIdentifier,
      instrumentNumber: manifest.instrumentNumber,
      county: manifest.county,
      state: manifest.state,
      recordDate: manifest.recordDate,
      docType: manifest.docType ?? null,
      ...read.fields,
      sources: read.sources,
      needs_review: review.length > 0,
      review,
      checks: read.checks,
      method: {
        package: packageStamp(mortgage),
        engines: used,
        pages: read.pages,
        ocrSeconds: Math.round(out.seconds * 10) / 10,
      },
      extractedAt: new Date().toISOString(),
    };
    try {
      await store.put(pagesKey(key), Buffer.from(JSON.stringify(pages)), true);
      await store.put(key, Buffer.from(JSON.stringify(record, null, 2)), false);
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
    if (key.endsWith(".json") && !key.endsWith(".pages.json"))
      done.add(key.split("/").at(-1)!.slice(0, -5));
  const bases: string[] = [];
  for await (const key of list(`documents/${state}/${county}/${year}/`)) {
    const m = /^(documents\/[^/]+\/[^/]+\/\d{4}\/([^/]+)\/)index\.json$/.exec(
      key,
    );
    if (m && !done.has(m[2])) bases.push(m[1]);
  }
  return bases.sort().reverse();
}
