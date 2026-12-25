// The database work of single records: which come next, and storing what they
// gave. There are hundreds a second and each looks up random ids on the disk,
// so one thread does it for all counties while the main thread goes on.
import {
  isMainThread,
  parentPort,
  Worker,
  workerData,
} from "node:worker_threads";
import { openCountyDb, threadsMayWrite, type CountyDb } from "./county-db.ts";
import { saveDownload } from "./fetch-record.ts";
import {
  hasNewerOutput,
  pickRecords,
  storeResults,
} from "./record-workflow.ts";

const jobs = { hasNewerOutput, pickRecords, saveDownload, storeResults };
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

type Request = { id: number; name: keyof Jobs; fips: string; args: unknown[] };
type Reply = { id: number; result?: unknown; error?: unknown };

const run = (db: CountyDb, name: keyof Jobs, args: unknown[]) =>
  (jobs[name] as (db: CountyDb, ...args: unknown[]) => unknown)(db, ...args);

/** Does the work on the calling thread. */
export const jobHere = (db: (fips: string) => CountyDb) =>
  (async (name, fips, ...args) => run(db(fips), name, args)) as CountyJob;

/** Does the work in a thread that starts with the first job. */
export function countyJobs(root: string, db: (fips: string) => CountyDb) {
  const waiting = new Map<number, PromiseWithResolvers<unknown>>();
  let worker: Worker | undefined;
  let last = 0;
  let closed = false;

  const start = () => {
    const started = new Worker(new URL(import.meta.url), {
      workerData: { countyJobs: root },
    });
    started.on("message", ({ id, result, error }: Reply) => {
      const job = waiting.get(id)!;
      waiting.delete(id);
      if (!waiting.size) started.unref();
      if (error) job.reject(error);
      else job.resolve(result);
    });
    let cause: unknown;
    started.on("error", (e) => (cause = e));
    // Whoever asked does the work again, which changes nothing if it was done.
    // The kind keeps it from counting as a failure of the record's transform.
    started.on("exit", () => {
      worker = undefined;
      const error = Object.assign(
        Error("The county database thread stopped", { cause }),
        { errorKind: "dependency_unavailable" },
      );
      for (const job of waiting.values()) job.reject(error);
      waiting.clear();
    });
    return started;
  };

  const inThread = async (
    name: keyof Jobs,
    fips: string,
    ...args: unknown[]
  ) => {
    if (closed) throw Error("county databases are closed");
    worker ??= start();
    const id = ++last;
    const job = Promise.withResolvers<unknown>();
    worker.postMessage({ id, name, fips, args } satisfies Request);
    waiting.set(id, job);
    worker.ref();
    return job.promise;
  };

  return {
    job: threadsMayWrite() ? (inThread as CountyJob) : jobHere(db),
    async close() {
      closed = true;
      await Promise.allSettled([...waiting.values()].map((j) => j.promise));
      await worker?.terminate();
    },
  };
}

if (!isMainThread && workerData?.countyJobs) {
  const open = new Map<string, CountyDb>();
  parentPort!.on("message", ({ id, name, fips, args }: Request) => {
    let reply: Reply;
    try {
      let db = open.get(fips);
      if (!db) open.set(fips, (db = openCountyDb(workerData.countyJobs, fips)));
      reply = { id, result: run(db, name, args) };
    } catch (error) {
      reply = { id, error };
    }
    parentPort!.postMessage(reply);
  });
}
