// ExtractionGate: decide, without any model, whether the parser can run on a county as-is.
//
// It extracts a reproducible random sample of the county's archived documents into
// gates/<county>/<parserVersion>/<gate>/records/ (never into the extraction output), then
// reports how often each field was filled and how often the record contradicts itself or
// the county index (see checks.ts). Replaying a saved sample against an earlier gate
// (`baseline`) lists every field that got worse after a parser change.
import * as r from "@restatedev/restate-sdk";
import { createHash } from "node:crypto";
import type { Config } from "./config.ts";
import {
  extractDocument,
  macOcr,
  parserVersion,
  type Ocr,
} from "./extraction.ts";
import { orderPage } from "./parser.ts";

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
export type Thresholds = {
  maxAmountMismatch: number; // loan amount differs from the amount in words
  maxDateFailures: number; // impossible note/maturity/recording dates
  maxEngineDisagreements: number; // Vision and LiveText read a key field differently
  minFill: number; // share of documents with loan amount, note date and maturity
  maxFailedDocuments: number; // documents that could not be read at all
};
export const defaultThresholds: Thresholds = {
  maxAmountMismatch: 1,
  maxDateFailures: 1,
  maxEngineDisagreements: 3,
  minFill: 0.6,
  maxFailedDocuments: 2,
};
const reported = [
  "loan_amount",
  "note_date",
  "end_date",
  "term_months",
  "mers_min",
  "mortgage_type",
  "prepayment_penalty_indicator",
  "parcel_id",
  "lender_name",
  "borrower_names",
] as const;
const keyFields = ["loan_amount", "note_date", "end_date", "mers_min"] as const;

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
  base: string,
  prefix: string,
): Promise<GateDocument> {
  let status: string;
  try {
    status = await extractDocument(store, base, ocr, orderPage, {
      outputPrefix: prefix + "/records",
      keepText: true,
    });
  } catch {
    status = "failed";
  }
  const raw = await store.get(recordKey(prefix, base));
  return { base, status, record: raw ? JSON.parse(raw.toString()) : null };
}

export function gateReport(
  docs: GateDocument[],
  thresholds: Thresholds,
  baseline?: Map<string, Record_ | null>,
) {
  const read = docs.filter(
    (d) => d.record && d.status !== "missing" && d.status !== "failed",
  );
  const n = read.length || 1;
  const fill = Object.fromEntries(
    reported.map((f) => {
      const filled = read.filter((d) => {
        const v = d.record![f];
        return (
          v !== null && v !== undefined && !(Array.isArray(v) && !v.length)
        );
      }).length;
      return [f, Math.round((filled / n) * 100) / 100];
    }),
  );
  const checks: Record<string, Record<string, number>> = {};
  const failures: {
    base: string;
    check: string;
    values: Record<string, unknown>;
  }[] = [];
  for (const d of read) {
    for (const [name, verdict] of Object.entries(d.record!.checks ?? {})) {
      checks[name] ??= { pass: 0, fail: 0, warn: 0, skip: 0 };
      checks[name][verdict]++;
      if (verdict === "fail")
        failures.push({
          base: d.base,
          check: name,
          values: Object.fromEntries(
            ["loan_amount", "note_date", "end_date", "term_months"].map((k) => [
              k,
              d.record![k],
            ]),
          ),
        });
    }
  }
  const regressions: {
    base: string;
    field: string;
    before: unknown;
    after: unknown;
  }[] = [];
  if (baseline)
    for (const d of docs) {
      const before = baseline.get(d.base);
      if (!before) continue;
      for (const f of [
        ...keyFields,
        "parcel_id",
        "mortgage_type",
        "term_months",
      ]) {
        const [b, a] = [before[f] ?? null, d.record?.[f] ?? null];
        if (b !== null && JSON.stringify(a) !== JSON.stringify(b))
          regressions.push({ base: d.base, field: f, before: b, after: a });
      }
    }
  const count = (name: string) => checks[name]?.fail ?? 0;
  const failed = docs.length - read.length;
  const reasons: string[] = [];
  if (count("amount_words") > thresholds.maxAmountMismatch)
    reasons.push(
      `${count("amount_words")} loan amounts differ from the amount in words`,
    );
  if (count("dates") > thresholds.maxDateFailures)
    reasons.push(`${count("dates")} documents have impossible dates`);
  if (count("engines") > thresholds.maxEngineDisagreements)
    reasons.push(
      `${count("engines")} documents where Vision and LiveText disagree`,
    );
  for (const f of ["loan_amount", "note_date", "end_date"])
    if (fill[f] < thresholds.minFill)
      reasons.push(
        `${f} filled on ${Math.round(fill[f] * 100)}% of documents (wording the parser may not know)`,
      );
  if (failed > thresholds.maxFailedDocuments)
    reasons.push(`${failed} documents could not be read`);
  if (regressions.length)
    reasons.push(`${regressions.length} fields got worse than the baseline`);
  return {
    parserVersion,
    documents: docs.length,
    read: read.length,
    review: read.filter((d) => d.record!.needs_review).length,
    fill,
    checks,
    failures,
    regressions,
    thresholds,
    verdict: reasons.length ? ("FAIL" as const) : ("PASS" as const),
    reasons,
    sample: docs.map((d) => d.base),
  };
}
export type GateReport = ReturnType<typeof gateReport>;

type Input = {
  county: string;
  size?: number;
  years?: number[];
  seed?: string;
  bases?: string[]; // replay a saved sample
  baseline?: string; // an earlier gate's prefix, e.g. gates/duval/mac-ocr-regex-2/duval-1
  thresholds?: Partial<Thresholds>;
};

export function extractionGate(
  archive: Store,
  load: () => Promise<Config>,
  ocrFactory: () => Promise<Ocr> = () => macOcr(),
) {
  let ocr: Promise<Ocr> | undefined;
  const engine = () =>
    (ocr ??= ocrFactory().catch((e) => {
      ocr = undefined;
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
        const prefix = `gates/${input.county}/${parserVersion}/${ctx.key}`;
        const thresholds = { ...defaultThresholds, ...input.thresholds };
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
                gateDocument(archive, await engine(), base, prefix),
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
          const out = {
            county: input.county,
            state,
            gate: ctx.key,
            ...gateReport(docs, thresholds, baseline),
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
