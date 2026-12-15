// DocumentExtractor: one Restate object per county that walks the archive year by year (newest
// first), extracts loan fields from documents without a record, and then waits before the next
// pass so new downloads are picked up. Each document is one journaled step, so a restart resumes
// after the last finished document.
import * as r from "@restatedev/restate-sdk";
import type { Config } from "./config.ts";
import { extractDocument, macOcr, pending, type Ocr } from "./extraction.ts";
import { loadMortgagePackage, type LoadedPackage } from "./mortgage-package.ts";

type Archive = {
  get(key: string): Promise<Buffer | null>;
  put(key: string, data: Buffer, replace?: boolean): Promise<void>;
  list(prefix: string): AsyncIterable<string>;
};
type Counts = {
  extracted: number;
  review: number;
  exists: number;
  failed: number;
};
type Progress = Counts & {
  year: number;
  passes: number;
  lastRun?: number;
  lastError?: string;
};
type Result = "extracted" | "review" | "exists" | "missing" | "failed";
const maxAttempts = 3;

export function extractor(
  archive: Archive,
  load: () => Promise<Config>,
  ocrFactory: () => Promise<Ocr> = () => macOcr(),
  // The shared mortgage package (county-scripts) whose rules read each document.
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

  const object = r.object({
    name: "DocumentExtractor",
    handlers: {
      // Idempotent kick from the node's poll loop; starts the county's loop once.
      start: r.handlers.object.exclusive(async (ctx: r.ObjectContext) => {
        if (await ctx.get<boolean>("scheduled")) return false;
        ctx.set("scheduled", true);
        ctx.objectSendClient(object, ctx.key).run();
        return true;
      }),
      run: r.handlers.object.exclusive(
        { ingressPrivate: true },
        async (ctx: r.ObjectContext): Promise<void> => {
          const setup = await ctx.run("config", async () => {
            const cfg = await load().catch(() => null);
            const ex = cfg?.extraction;
            const state = cfg?.counties[ctx.key]?.state;
            return ex?.enabled && state && ex.counties.includes(ctx.key)
              ? { ex, state }
              : null;
          });
          if (!setup) {
            ctx.set("scheduled", false);
            return;
          }
          const { ex, state } = setup;
          const progress = (await ctx.get<Progress>("progress")) ?? {
            year: ex.years.from,
            passes: 0,
            extracted: 0,
            review: 0,
            exists: 0,
            failed: 0,
          };
          if (progress.year < ex.years.through || progress.year > ex.years.from)
            progress.year = ex.years.from;
          const year = progress.year;
          const plan = await ctx.run("plan:" + year, async () => {
            const bases = await pending(
              archive.list,
              state,
              ctx.key,
              year,
              ex.outputPrefix,
            );
            return {
              bases: bases.slice(0, ex.batch),
              more: bases.length > ex.batch,
            };
          });
          const results: Result[] = [];
          for (let i = 0; i < plan.bases.length; i += ex.concurrency) {
            const wave = plan.bases.slice(i, i + ex.concurrency).map((base) =>
              ctx.run("extract:" + base, async (): Promise<Result> => {
                try {
                  return await extractDocument(
                    archive,
                    base,
                    await engine(),
                    await rules(),
                    { engines: ex.engines, outputPrefix: ex.outputPrefix },
                  );
                } catch (e) {
                  console.warn(
                    "Extraction failed for",
                    base,
                    String(e).slice(0, 200),
                  );
                  return "failed";
                }
              }),
            );
            results.push(...(await r.RestatePromise.all(wave)));
          }
          for (const [i, result] of results.entries()) {
            const base = plan.bases[i];
            if (result === "failed" || result === "missing") {
              // Retry on later batches; after a few attempts record the document for review
              // so one unreadable file cannot hold its year forever.
              const attempts =
                ((await ctx.get<number>("fail:" + base)) ?? 0) + 1;
              if (attempts < maxAttempts) {
                ctx.set("fail:" + base, attempts);
                continue;
              }
              ctx.clear("fail:" + base);
              await ctx.run("give-up:" + base, () =>
                giveUp(archive, base, result, ex.outputPrefix),
              );
              progress.failed++;
              progress.lastError = base;
              continue;
            }
            ctx.clear("fail:" + base);
            progress[result]++;
          }
          let delay = 0;
          if (!plan.more) {
            progress.year--;
            if (progress.year < ex.years.through) {
              progress.year = ex.years.from;
              progress.passes++;
              delay = ex.idleMs;
            }
          }
          progress.lastRun = await ctx.date.now();
          ctx.set("progress", progress);
          ctx.objectSendClient(object, ctx.key).run(r.rpc.sendOpts({ delay }));
        },
      ),
      status: r.handlers.object.shared(async (ctx: r.ObjectSharedContext) =>
        ctx.get<Progress>("progress"),
      ),
    },
  });
  return object;
}

async function giveUp(
  archive: Archive,
  base: string,
  reason: string,
  outputPrefix: string,
) {
  const m = /^documents\/([^/]+)\/([^/]+)\/(\d{4})\/([^/]+)\/$/.exec(base);
  if (!m) return;
  const [, state, county, year, instrument] = m;
  const key = `${outputPrefix}/${state}/${county}/${year}/${instrument}.json`;
  if (await archive.get(key)) return;
  const record = {
    county,
    state,
    instrumentNumber: instrument,
    needs_review: true,
    review: [
      reason === "missing" ? "document files missing" : "extraction failed",
    ],
    extractedAt: new Date().toISOString(),
  };
  await archive.put(key, Buffer.from(JSON.stringify(record, null, 2)), false);
}
