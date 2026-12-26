// The database work of single records: which come next, and storing what they
// gave. There are hundreds a second and each looks up random ids on the disk,
// so threads do it while the main thread goes on, one for each county.
import {
  isMainThread,
  parentPort,
  Worker,
  workerData,
} from "node:worker_threads";
import { openCountyDb, threadsMayWrite, type CountyDb } from "./county-db.ts";
import { saveDownload } from "./fetch-record.ts";
import { releasedInputs, saveDeletions } from "./input-cleanup.ts";
import {
  hasNewerOutput,
  pickRecords,
  storeResults,
} from "./record-workflow.ts";

const jobs = {
  hasNewerOutput,
  pickRecords,
  releasedInputs,
  saveDeletions,
  saveDownload,
  storeResults,
};
type Jobs = typeof jobs;
type Args<J> = J extends (db: CountyDb, ...args: infer A) => unknown
  ? A
  : never;

/** Arguments and results are copied, so they must be plain data. */
export type CountyJob = <K extends keyof Jobs>(
  name: K,
  fips: string,
  ...args: Args<Jobs[K]>
) => Promise<ReturnType<Jobs[K]>>;

type Request = { id: number; name: keyof Jobs; args: unknown[] };
type Reply = { id: number; result?: unknown; error?: unknown };

const run = (db: CountyDb, name: keyof Jobs, args: unknown[]) =>
  (jobs[name] as (db: CountyDb, ...args: unknown[]) => unknown)(db, ...args);

/** Does the work on the calling thread. */
export const jobHere = (db: (fips: string) => CountyDb) =>
  (async (name, fips, ...args) => run(db(fips), name, args)) as CountyJob;

/**
 * Does the work in one thread per county, so that a county only ever waits for
 * its own database. The thread starts with the county's first job.
 */
export function countyJobs(root: string, db: (fips: string) => CountyDb) {
  type Thread = {
    worker: Worker;
    waiting: Map<number, PromiseWithResolvers<unknown>>;
  };
  // ponytail: a thread stays after its county has stopped, like the database
  // connection it holds. About 50 MB each.
  const threads = new Map<string, Thread>();
  let last = 0;
  let closed = false;

  const start = (fips: string) => {
    const worker = new Worker(new URL(import.meta.url), {
      workerData: { countyJobs: root, fips },
    });
    const waiting: Thread["waiting"] = new Map();
    worker.on("message", ({ id, result, error }: Reply) => {
      const job = waiting.get(id)!;
      waiting.delete(id);
      if (!waiting.size) worker.unref();
      if (error) job.reject(error);
      else job.resolve(result);
    });
    let cause: unknown;
    worker.on("error", (e) => (cause = e));
    // Whoever asked does the work again, which changes nothing if it was done.
    // The kind keeps it from counting as a failure of the record's transform.
    worker.on("exit", () => {
      threads.delete(fips);
      const error = Object.assign(
        Error("The county database thread stopped", { cause }),
        { errorKind: "dependency_unavailable" },
      );
      for (const job of waiting.values()) job.reject(error);
      waiting.clear();
    });
    const thread = { worker, waiting };
    threads.set(fips, thread);
    return thread;
  };

  const inThread = async (
    name: keyof Jobs,
    fips: string,
    ...args: unknown[]
  ) => {
    if (closed) throw Error("county databases are closed");
    const { worker, waiting } = threads.get(fips) ?? start(fips);
    const id = ++last;
    const job = Promise.withResolvers<unknown>();
    worker.postMessage({ id, name, args } satisfies Request);
    waiting.set(id, job);
    worker.ref();
    return job.promise;
  };

  return {
    job: threadsMayWrite() ? (inThread as CountyJob) : jobHere(db),
    async close() {
      closed = true;
      await Promise.all(
        [...threads.values()].map(async ({ worker, waiting }) => {
          await Promise.allSettled([...waiting.values()].map((j) => j.promise));
          await worker.terminate();
        }),
      );
    },
  };
}

if (!isMainThread && workerData?.countyJobs) {
  const { countyJobs: root, fips } = workerData;
  let db: CountyDb | undefined;
  parentPort!.on("message", ({ id, name, args }: Request) => {
    let reply: Reply;
    try {
      db ??= openCountyDb(root, fips);
      reply = { id, result: run(db, name, args) };
    } catch (error) {
      reply = { id, error };
    }
    parentPort!.postMessage(reply);
  });
}
