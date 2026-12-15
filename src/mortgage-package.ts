// The shared mortgage package from county-scripts (dist/mortgage.zip): every rule applied to an
// archived mortgage, from OCR text to the lexicon. The node never reads a document itself; it
// runs OCR, calls the package, stores what it returns and hands the Elephant CLI the package's
// Transform v2 handler. Its interface is documented in county-scripts' README "Mortgage
// package" and types.d.ts (MortgagePackage); this is the part the node uses.
import type { Config } from "./config.ts";
import { loadHandler } from "./runner.ts";
import { resolvePackage } from "./updates.ts";

export type OcrItem = [string, number, number, number, number, number?];
export type Engine = "vision" | "livetext";
export type PageText = Partial<Record<Engine, string>>;
export type MortgageRecord = {
  fields: Record<string, unknown>;
  sources: Record<string, Engine>;
  review: string[];
  checks: Record<string, string>;
  pages: number[];
};
export type Seed = { parcel: string; address: string } | { held: string };
export type GateDocument = {
  base: string;
  status: string;
  record: Record<string, unknown> | null;
};
export type MortgagePackage = {
  version: string;
  pagesToRead: number;
  orderPage(items: OcrItem[]): string;
  record(pages: PageText[], recordDate: string): MortgageRecord;
  seed(
    record: Record<string, unknown> & {
      instrumentNumber: string;
      county: string;
    },
    parcelIdentifier?: (printed: string) => string | null,
  ): Seed;
  gateThresholds: Record<string, number>;
  gateReport(
    docs: GateDocument[],
    thresholds: Record<string, number>,
    baseline?: Map<string, Record<string, unknown> | null>,
  ): { verdict: "PASS" | "FAIL"; reasons: string[] } & Record<string, unknown>;
};
// The package as loaded, with what identifies it in every record.
export type LoadedPackage = {
  pkg: MortgagePackage;
  packagePath: string; // its ZIP; the CLI runs the handler.js inside
  sha256: string;
};

// The configured package (extraction.package, for a pinned or local build), otherwise the one
// the signed county-scripts release installed under the name "mortgage".
export async function loadMortgagePackage(cfg: Config): Promise<LoadedPackage> {
  const source =
    cfg.extraction?.package ??
    (cfg.updates ? await resolvePackage(cfg.updates, "mortgage") : undefined);
  if (!source)
    throw Error(
      "No mortgage package: install a county-scripts release with mortgage.zip, or set extraction.package",
    );
  const pkg = (await loadHandler(source)) as unknown as MortgagePackage;
  if (typeof pkg.record !== "function" || typeof pkg.version !== "string")
    throw Error("The mortgage package does not export record() and version");
  return { pkg, ...source };
}

// What every record carries about the rules that made it.
export const packageStamp = (p: LoadedPackage) => ({
  name: "mortgage",
  version: p.pkg.version,
  sha256: p.sha256,
});
