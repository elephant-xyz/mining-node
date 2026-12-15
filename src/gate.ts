// ExtractionGate: decide, without any model, whether the mortgage package can run on a county
// as-is.
//
// The node extracts a reproducible random sample of the county's archived documents into
// gates/<county>/<package version>/<gate>/records/ (never into the extraction output); the
// package's gateReport decides PASS or FAIL from how often each field was filled and how often
// a record contradicts itself or the county index. Replaying a saved sample against an earlier
// gate (`baseline`) lists every field that got worse after a package change.
import * as r from "@restatedev/restate-sdk";
import { createHash } from "node:crypto";
import type { Config } from "./config.ts";
import { extractDocument, macOcr, type Ocr } from "./extraction.ts";
import {
  loadMortgagePackage,
  type LoadedPackage,
  type MortgagePackage,
} from "./mortgage-package.ts";

type Store = {
  get(key: string): Promise<Buffer | null>;
  put(key: string, data: Buffer, replace?: boolean): Promise<void>;
  list(prefix: string): AsyncIterable<string>;
  dirs?(prefix: string): AsyncIterable<string>;
};
type Record_ = Record<string, unknown> & {
  checks?: Record<string, string>;
  needs_review?: boolean;
};
export type GateDocument = {
  base: string;
  status: string;
  record: Record_ | null;
};
// Reproducible sample: order every archived document of the given years by a hash of the
// seed and its folder, then take the first `size`.
export async function sampleDocuments(
  list: (prefix: string) => AsyncIterable<string>,
  state: string,
  county: string,
  years: number[],
  size: number,
  seed: string,
) {
  // `list` may yield document folders (fast on S3) or every file; either way one entry per
  // document. A folder without a receipt is skipped when the gate reads it.
  const found = new Set<string>();
  for (const year of years) {
    const prefix = `documents/${state}/${county}/${year}/`;
    for await (const key of list(prefix)) {
      const rest = key.slice(prefix.length);
      const cut = rest.indexOf("/");
      if (cut > 0) found.add(prefix + rest.slice(0, cut + 1));
    }
  }
  const bases = [...found];
  const rank = (b: string) =>
    createHash("sha256")
      .update(seed + "\n" + b)
      .digest("hex");
  return bases
    .map((b) => [rank(b), b] as const)
    .sort((x, y) => (x[0] < y[0] ? -1 : 1))
    .slice(0, size)
    .map(([, b]) => b);
}

export function recordKey(prefix: string, base: string) {
  const [, state, county, year, instrument] = base.split("/");
  return `${prefix}/records/${state}/${county}/${year}/${instrument}.json`;
}

export async function gateDocument(
  store: Store,
  ocr: Ocr,
  mortgage: LoadedPackage,
  base: string,
  prefix: string,
): Promise<GateDocument> {
  let status: string;
  try {
    status = await extractDocument(store, base, ocr, mortgage, {
      outputPrefix: prefix + "/records",
    });
  } catch {
    status = "failed";
  }
  const raw = await store.get(recordKey(prefix, base));
  return { base, status, record: raw ? JSON.parse(raw.toString()) : null };
}

export type GateReport = ReturnType<MortgagePackage["gateReport"]>;

type Input = {
  county: string;
  size?: number;
  years?: number[];
  seed?: string;
  bases?: string[]; // replay a saved sample
  baseline?: string; // an earlier gate's prefix, e.g. gates/duval/mac-ocr-regex-2/duval-1
  thresholds?: Record<string, number>;
};

export function extractionGate(
  archive: Store,
  load: () => Promise<Config>,
  ocrFactory: () => Promise<Ocr> = () => macOcr(),
  packageFactory: () => Promise<LoadedPackage> = async () =>
    loadMortgagePackage(await load()),
) {
  let ocr: Promise<Ocr> | undefined;
  const engine = () =>
    (ocr ??= ocrFactory().catch((e) => {
      ocr = undefined;
      throw e;
    }));
  let mortgage: Promise<LoadedPackage> | undefined;
  const rules = () =>
    (mortgage ??= packageFactory().catch((e) => {
      mortgage = undefined;
      throw e;
    }));
  return r.workflow({
    name: "ExtractionGate",
    handlers: {
      run: async (ctx: r.WorkflowContext, input: Input) => {
        if (!/^[a-z0-9][a-z0-9._-]{0,62}$/.test(ctx.key))
          throw new r.TerminalError("Gate key must be a lowercase slug");
        const state = await ctx.run("state", async () => {
          const cfg = await load().catch(() => null);
          return cfg?.counties[input.county]?.state ?? null;
        });
        if (!state) throw new r.TerminalError("Unknown county " + input.county);
        const version = await ctx.run(
          "package",
          async () => (await rules()).pkg.version,
        );
        const prefix = `gates/${input.county}/${version}/${ctx.key}`;
        const now = new Date(await ctx.date.now()).getUTCFullYear();
        const years = input.years ?? [now, now - 1, now - 2];
        const bases =
          input.bases ??
          (await ctx.run("sample", () =>
            sampleDocuments(
              archive.dirs ?? archive.list,
              state,
              input.county,
              years,
              input.size ?? 50,
              input.seed ?? ctx.key,
            ),
          ));
        if (!bases.length)
          throw new r.TerminalError("No archived documents to sample");
        const docs: GateDocument[] = [];
        for (let i = 0; i < bases.length; i += 2) {
          const wave = bases
            .slice(i, i + 2)
            .map((base) =>
              ctx.run("doc:" + base, async () =>
                gateDocument(
                  archive,
                  await engine(),
                  await rules(),
                  base,
                  prefix,
                ),
              ),
            );
          docs.push(...(await r.RestatePromise.all(wave)));
        }
        const report = await ctx.run("report", async () => {
          let baseline: Map<string, Record_ | null> | undefined;
          if (input.baseline) {
            baseline = new Map();
            for (const d of docs) {
              const raw = await archive.get(recordKey(input.baseline, d.base));
              baseline.set(d.base, raw ? JSON.parse(raw.toString()) : null);
            }
          }
          const { pkg } = await rules();
          const thresholds = { ...pkg.gateThresholds, ...input.thresholds };
          const out = {
            county: input.county,
            state,
            gate: ctx.key,
            package: pkg.version,
            ...pkg.gateReport(docs, thresholds, baseline),
          };
          await archive.put(
            prefix + "/report.json",
            Buffer.from(JSON.stringify(out, null, 2)),
            true,
          );
          return out;
        });
        ctx.set("report", report);
        return {
          verdict: report.verdict,
          reasons: report.reasons,
          report: prefix + "/report.json",
        };
      },
      status: async (ctx: r.WorkflowSharedContext) =>
        ctx.get<GateReport>("report"),
    },
  });
}
