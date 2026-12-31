// Fetches one listed row: a paced CLI call, the ZIP into the artifact store,
// then the record, its steps and the end of its request in one transaction.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, rm, writeFile } from "node:fs/promises";
import { basename, dirname, join, resolve } from "node:path";
import { setTimeout as wait } from "node:timers/promises";
import * as r from "@restatedev/restate-sdk";
import { and, eq, max, sql } from "drizzle-orm";
import { pathFor } from "./archive.ts";
import { StagedArtifactError, type ArtifactStore } from "./artifact-store.ts";
import {
  localCdpUrl,
  prepareCommand,
  stopReason,
  type SiteStop,
} from "./cli-prepare.ts";
import { CliTransportError, failureReason } from "./cli-serve.ts";
import { resolveSourceConfig, type SharedInputCountyConfig } from "./config.ts";
import { CATCH_UP_RUN, catchUpTarget, storeCatchUp } from "./catch-up.ts";
import {
  countyDbClient,
  isCurrentVersion,
  syncCountyDb,
  type CountyDb,
} from "./county-db.ts";
import type { CountyJob } from "./county-jobs.ts";
import {
  camoucatPython,
  pinnedCli,
  scriptsOf,
  type CountyPlan,
} from "./county-plan.ts";
import { records, requests, steps } from "./county-schema.ts";
import {
  buildConsumer,
  datasetsForSource,
  sourceArchiveKey,
  sourceConsumersFromPlan,
  type StorageArchiveRef,
} from "./input-state.ts";
import { failureClass, giveUpFor, retryDelay } from "./give-up.ts";
import { paced } from "./mining-worker.ts";
import { writeJson } from "./mortgage-publish.ts";
import { permitMs, type PacingTarget } from "./pacer.ts";
import type { ResolveCli } from "./publish-run.ts";
import type { Gate } from "./runner.ts";

export type SharedCounty = SharedInputCountyConfig & { county: string };

export type FetchDeps = {
  root: string;
  db: (fips: string) => CountyDb;
  job: CountyJob;
  artifacts: ArtifactStore;
  verify: (
    c: SharedCounty,
    sourceId?: string,
    sourceProxy?: string,
  ) => Promise<void>;
  gate: (target: PacingTarget, verify: () => Promise<void>) => Gate;
  resolve: ResolveCli;
};

export type SourceInput = {
  c: SharedCounty;
  plan: CountyPlan;
  sourceId: string;
  sourceProxy?: string;
  /** On a turn the source started itself: when the fleet's own one began. */
  assignedAt?: number;
};
export type FetchInput = SourceInput & { runId: string; recordIndex: number };

export type FetchResult = { recordIndex: number; at: number } & (
  | { outcome: "fetched" | "failed" | "gone" }
  /** The site pushed back: nothing is wrong with this row. */
  | { outcome: "stopped"; stopped: SiteStop }
  /** The node cannot go on with this source: reassigned, disk full... */
  | { outcome: "halted"; error: string }
);

type Prepare = Awaited<ReturnType<typeof prepareCommand>>;

const sharedParamsFiles = new Map<string, Promise<string>>();

function sharedParamsFile(
  root: string,
  params: Record<string, unknown>,
): Promise<string> {
  const json = JSON.stringify(params);
  const hash = createHash("sha256").update(json).digest("hex");
  const cacheKey = `${resolve(root)}\0${hash}`;
  const cached = sharedParamsFiles.get(cacheKey);
  if (cached) return cached;
  const pending = (async () => {
    const target = await pathFor(root, `source-params/${hash}.json`);
    await mkdir(dirname(target), { recursive: true });
    await writeJson(target, params);
    return target;
  })().catch((e) => {
    sharedParamsFiles.delete(cacheKey);
    throw e;
  });
  sharedParamsFiles.set(cacheKey, pending);
  return pending;
}

/** Runs `work` with the source's paced and pinned CLI in its own scratch folder. */
export async function withSourceCli<T>(
  deps: FetchDeps,
  { c, plan, sourceId, sourceProxy }: SourceInput,
  archiveId: string,
  work: (prepare: Prepare, dir: string) => Promise<T>,
): Promise<T> {
  const { fips, configCommit } = plan;
  // Laid out like a transform attempt, so garbage collection clears what a
  // crash leaves behind.
  const attempt = `${archiveId}-${randomUUID()}`;
  const resolved = resolveSourceConfig(c, sourceId);
  const { site, pacing, params, profileDir, timeoutMs } = resolved;
  const python = camoucatPython(plan.sources[sourceId], resolved);
  const [dir, paramsPath, { cli }] = await Promise.all([
    pathFor(
      deps.root,
      `transform-work/${fips}/${configCommit}/${sourceId}/fetch/${attempt}`,
    ),
    sharedParamsFile(deps.root, params),
    deps.resolve(),
  ]);
  await mkdir(dir, { recursive: true });
  try {
    const target = {
      county: c.county,
      sourceId,
      site,
      pacing,
      leaseMs: permitMs(timeoutMs),
    };
    const prepare = await prepareCommand({
      cli: paced(
        pinnedCli(cli, scriptsOf(plan)),
        deps.gate(target, () => deps.verify(c, sourceId, sourceProxy)),
      ),
      script: [
        "--state",
        c.state,
        "--county",
        plan.scriptCounty,
        "--source",
        sourceId,
      ],
      paramsPath,
      timeoutMs,
      env: python ? { ELEPHANT_CAMOUCAT_PYTHON: python } : undefined,
      cdpUrl: profileDir ? await localCdpUrl(profileDir) : undefined,
      sourceProxy,
    });
    return await work(prepare, dir);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

type Download =
  | {
      outcome: "fetched";
      archive: StorageArchiveRef;
      /** Stored before, maybe with older scripts. */
      found?: boolean;
    }
  | { outcome: "failed"; error: string; attempts: number }
  | { outcome: "gone" }
  | { outcome: "stopped"; stopped: SiteStop };

const fetchTransportRetry = {
  maxRetryAttempts: 3,
  initialRetryInterval: { seconds: 1 },
};

const thisRequest = ({ plan, sourceId, runId, recordIndex }: FetchInput) =>
  and(
    eq(requests.sourceId, sourceId),
    eq(requests.configCommit, plan.configCommit),
    eq(requests.runId, runId),
    eq(requests.recordIndex, recordIndex),
  );
const prepareRequest = (db: Pick<CountyDb, "select">) =>
  db
    .select()
    .from(requests)
    .where(
      and(
        eq(requests.sourceId, sql.placeholder("sourceId")),
        eq(requests.configCommit, sql.placeholder("configCommit")),
        eq(requests.runId, sql.placeholder("runId")),
        eq(requests.recordIndex, sql.placeholder("recordIndex")),
      ),
    )
    .prepare();
const requestQueries = new WeakMap<object, ReturnType<typeof prepareRequest>>();
/** Asked for every record, so the statement is kept with its database. */
function readRequest(db: Pick<CountyDb, "select">, input: FetchInput) {
  const key = countyDbClient(db);
  let query = requestQueries.get(key);
  if (!query) requestQueries.set(key, (query = prepareRequest(db)));
  return query.get(archiveKey(input));
}
const archiveKey = (input: FetchInput) => ({
  fips: input.plan.fips,
  configCommit: input.plan.configCommit,
  sourceId: input.sourceId,
  runId: input.runId,
  recordIndex: input.recordIndex,
});

/** Stores a finished download, or when to try it again. */
export function saveDownload(
  db: CountyDb,
  input: FetchInput,
  got: Extract<Download, { outcome: "fetched" | "failed" }>,
  at: number,
) {
  const { plan, sourceId, runId, recordIndex } = input;
  const { configCommit } = plan;
  if (got.outcome === "failed") {
    const { retryMs, giveUp } = resolveSourceConfig(input.c, sourceId);
    // A bulk file is all its source has, and a redo's record waits for its own.
    const mayEnd =
      runId !== CATCH_UP_RUN &&
      !runId.startsWith("bulk-") &&
      // A join starts once it has every record, and would go without this one.
      !datasetsForSource(input.plan, sourceId).some((d) => d.assemble);
    // Its run is over, so one that was given up before stays so: nothing else
    // would come back for it.
    const pause = readRequest(db, input)?.gaveUpAt
      ? giveUp
        ? failureClass(got.error).pause
        : retryDelay(got.attempts, retryMs)
      : giveUp && mayEnd
        ? giveUpFor(got.error, got.attempts, retryMs)
        : undefined;
    db.update(requests)
      .set({
        attempts: got.attempts + 1,
        lastError: got.error,
        nextRetryAt: at + (pause ?? retryDelay(got.attempts, retryMs)),
        gaveUpAt: pause === undefined ? null : at,
      })
      .where(thisRequest(input))
      .run();
    return;
  }
  const archiveId = sourceArchiveKey(archiveKey(input));
  const fetchedCommit = got.found ? undefined : plan.scriptsCommit;
  db.transaction(
    (tx) => {
      const found = readRequest(tx, input);
      // After a redo was stopped, its number can go to another record.
      const recordId = basename(got.archive.location, ".zip");
      const request =
        found?.archiveId && found.archiveId !== recordId ? undefined : found;
      // A redo was stopped meanwhile: nobody will read this ZIP. Its record
      // has to describe it, or the deletion would refuse another file.
      // The county's next version may still ask for the same ZIP.
      if (!request && runId === CATCH_UP_RUN) {
        const { sha256, bytes } = got.archive;
        if (!tx.$count(requests, eq(requests.archiveId, recordId)).sync())
          tx.update(records)
            .set({ sha256, bytes, cleanupPhase: "deleting" })
            .where(
              and(
                eq(records.archiveId, recordId),
                eq(records.cleanupPhase, "deleted"),
              ),
            )
            .run();
        return;
      }
      // Saved before a crash, or left to the county's next version.
      if (!request || !isCurrentVersion(tx, plan)) return;
      const { recordKey, row } = request;
      if (request.archiveId)
        return storeCatchUp(
          tx,
          request.archiveId,
          got.archive,
          at,
          fetchedCommit,
        );
      const known = tx
        .select()
        .from(records)
        .where(eq(records.archiveId, archiveId))
        .get();
      if (known && known.recordKey !== recordKey)
        throw Error("Conflicting record for archive " + archiveId);
      const { location, sha256, bytes } = got.archive;
      if (!known) {
        // Joins page through records by this time, so one that took long to
        // save must not land before a page that was already read.
        const last = tx
          .select({ at: max(records.registeredAt) })
          .from(records)
          .where(
            and(
              eq(records.sourceId, sourceId),
              eq(records.configCommit, configCommit),
            ),
          )
          .get();
        tx.insert(records)
          .values({
            archiveId,
            kind: "source",
            configCommit,
            sourceId,
            runId,
            recordIndex,
            recordKey,
            row,
            location,
            sha256,
            bytes,
            registeredAt: Math.max(at, (last?.at ?? 0) + 1),
            fetchedCommit,
          })
          .run();
      }
      // Once its ZIP is being deleted, a record can take no more readers.
      if (!known?.cleanupPhase)
        tx.insert(steps)
          .values(
            sourceConsumersFromPlan(plan, sourceId).map((spec) => ({
              archiveId,
              configCommit,
              ...buildConsumer(spec, at),
            })),
          )
          .onConflictDoNothing()
          .run();
      tx.delete(requests).where(thisRequest(input)).run();
    },
    { behavior: "immediate" },
  );
}

export function createRecordFetcher(deps: FetchDeps) {
  async function download(
    input: FetchInput,
    downloaded?: () => void,
  ): Promise<Download> {
    const { fips } = input.plan;
    const db = deps.db(fips);
    const request = readRequest(db, input);
    if (!request) return { outcome: "gone" };
    const key = request.archiveId
      ? catchUpTarget(db, fips, request.archiveId)
      : archiveKey(input);
    // A crash after storing the ZIP must not ask the site for it again.
    const stored = await deps.artifacts.storedSourceArchive(key);
    if (stored) return { outcome: "fetched", archive: stored, found: true };
    // After a power cut, the cleanup of the old ZIP must not meet the new one.
    if (request.archiveId) await syncCountyDb(db);
    return withSourceCli(
      deps,
      input,
      sourceArchiveKey(key),
      async (prepare, dir): Promise<Download> => {
        const failed = (error: string, logged = error) => {
          console.warn(
            `${input.c.county}.${input.sourceId}: ${input.runId} record ${input.recordIndex} failed: ${logged}`,
          );
          const { attempts } = request;
          return { outcome: "failed" as const, error, attempts };
        };
        const row = join(dir, "record.json");
        const zip = join(dir, "output.zip");
        await writeFile(row, request.row);
        const result = await prepare(
          "fetch",
          "--input",
          row,
          "--output-zip",
          zip,
        );
        if (!result.ok) {
          const stopped = await stopReason(result.report, input.sourceProxy);
          if (stopped) return { outcome: "stopped", stopped };
          // Heartbeats publish the log, so the reason stays in the database.
          return failed(
            failureReason(result.report),
            "see requests.last_error",
          );
        }
        downloaded?.();
        try {
          const { archive } = await deps.artifacts.putSourceArchive(
            key,
            zip,
            undefined,
            { consume: true, label: "fetched ZIP" },
          );
          return { outcome: "fetched", archive };
        } catch (e) {
          if (e instanceof StagedArtifactError) return failed(String(e));
          throw e;
        }
      },
    );
  }

  async function fetchOne(
    input: FetchInput,
    {
      now,
      signal,
      downloaded,
    }: {
      now: () => number;
      signal?: AbortSignal;
      /** The site has answered, and only storing the ZIP is left. */
      downloaded?: () => void;
    },
  ): Promise<FetchResult> {
    const { c, sourceId, sourceProxy, recordIndex } = input;
    const halt = (e: unknown): FetchResult => ({
      recordIndex,
      at: now(),
      outcome: "halted",
      error: String(e).slice(0, 200),
    });
    let got: Download;
    for (let attempt = 1; ; attempt++) {
      try {
        await deps.verify(c, sourceId, sourceProxy);
        got = await download(input, downloaded);
        break;
      } catch (e) {
        if (
          e instanceof CliTransportError &&
          attempt < fetchTransportRetry.maxRetryAttempts &&
          !signal?.aborted
        ) {
          await wait(
            fetchTransportRetry.initialRetryInterval.seconds *
              1000 *
              2 ** (attempt - 1),
            undefined,
            { signal, ref: false },
          ).catch(() => {});
          if (signal?.aborted) return halt(e);
          continue;
        }
        return halt(e);
      }
    }
    const at = now();
    const result = { recordIndex, at };
    if (got.outcome !== "fetched" && got.outcome !== "failed")
      return { ...result, ...got };
    try {
      await deps.job("saveDownload", input.plan.fips, input, got, at);
      return { ...result, outcome: got.outcome };
    } catch (e) {
      return halt(e);
    }
  }

  return { download, fetchOne };
}

// ponytail: kept for replay of in-flight FetchRecord workflows; remove once drained during planned maintenance.
export function fetchRecord(deps: FetchDeps) {
  const { download } = createRecordFetcher(deps);
  return r.workflow({
    name: "FetchRecord",
    options: {
      ingressPrivate: true,
      inactivityTimeout: { minutes: 30 },
      abortTimeout: { hours: 2 },
      // Hundreds of thousands of these run; the database is their history.
      workflowRetention: { hours: 1 },
      journalRetention: { hours: 1 },
    },
    handlers: {
      run: async (
        ctx: r.WorkflowContext,
        input: FetchInput,
      ): Promise<FetchResult> => {
        const { c, sourceId, sourceProxy, recordIndex } = input;
        const halt = (e: unknown) => ({
          outcome: "halted" as const,
          error: String(e).slice(0, 200),
        });
        const step = async <T>(
          name: string,
          work: () => T | Promise<T>,
          retry?: r.RunOptions<T | { outcome: "halted"; error: string }>,
        ): Promise<T | { outcome: "halted"; error: string }> => {
          const action = async () => {
            try {
              return await work();
            } catch (e) {
              if (retry && e instanceof CliTransportError) throw e;
              return halt(e);
            }
          };
          try {
            return await ctx.run(name, action, retry ?? {});
          } catch (e) {
            if (
              retry &&
              e instanceof r.TerminalError &&
              !(e instanceof r.CancelledError)
            )
              return halt(e);
            throw e;
          }
        };
        const got = await step(
          "fetch",
          async () => {
            await deps.verify(c, sourceId, sourceProxy);
            return download(input);
          },
          fetchTransportRetry,
        );
        const at = await ctx.date.now();
        const result = { recordIndex, at };
        if (got.outcome !== "fetched" && got.outcome !== "failed")
          return { ...result, ...got };
        const { outcome } = got;
        // Not checked again: a change of the configuration must not lose what is
        // already downloaded.
        const saved = await step("save", async () => {
          await deps.job("saveDownload", input.plan.fips, input, got, at);
          return { outcome };
        });
        return { ...result, ...saved };
      },
    },
  });
}
