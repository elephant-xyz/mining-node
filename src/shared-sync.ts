// Puts files on disk so that a power cut cannot undo it, many with one sync.
//
// On macOS every fs.fsync() is an F_FULLFSYNC: it writes the file to the drive
// and then makes the drive empty its cache. All other work on the disk waits
// meanwhile, and hundreds a second bring it to a halt. The cache only has to be
// emptied once, after the last file: the plain fsync(2) of each file writes it
// to the drive, and one F_FULLFSYNC puts "all buffered data" on permanent
// storage (see their man pages), once per disk. Node has the plain one only through node:ffi.
import type { FileHandle } from "node:fs/promises";
import { Worker } from "node:worker_threads";

const SYNC_THREAD = `
import { fstatSync, fsyncSync } from "node:fs";
import { dlopen } from "node:ffi";
import { parentPort } from "node:worker_threads";
const { fsync } = dlopen(null, {
  fsync: { arguments: ["int32"], return: "int32" },
}).functions;
parentPort.on("message", (fds) => {
  let error;
  try {
    const disks = new Map();
    for (const fd of fds) {
      if (fsync(fd) !== 0) throw Error("fsync failed");
      disks.set(fstatSync(fd).dev, fd);
    }
    for (const fd of disks.values()) fsyncSync(fd);
  } catch (e) {
    error = String(e);
  }
  parentPort.postMessage(error);
});
`;

/** Takes one list of open files at a time. */
export function startSyncThread() {
  const worker = new Worker(SYNC_THREAD, { eval: true });
  worker.unref();
  let stopped: Error | undefined;
  let waiting: PromiseWithResolvers<void> | undefined;
  const settle = (error?: Error) => {
    worker.unref();
    if (error) waiting?.reject(error);
    else waiting?.resolve();
    waiting = undefined;
  };
  worker.on("message", (error?: string) =>
    settle(error ? Error(error) : undefined),
  );
  worker.on("error", (e) => (stopped = e as Error));
  worker.on("exit", () => {
    stopped ??= Error("The sync thread stopped");
    console.warn("Every file is synced on its own from now on:", stopped);
    settle(stopped);
  });
  return async (fds: number[]) => {
    if (stopped) throw stopped;
    waiting = Promise.withResolvers<void>();
    worker.ref();
    worker.postMessage(fds);
    await waiting.promise;
  };
}

/** Files that arrive while a sync runs wait for the next one and share it. */
export function createSharedSync(syncAll: (fds: number[]) => Promise<void>) {
  type Round = { fds: number[]; done: PromiseWithResolvers<void> };
  let next: Round | undefined;
  let running = false;
  const run = async () => {
    running = true;
    while (next) {
      const { fds, done } = next;
      next = undefined;
      await syncAll(fds).then(done.resolve, done.reject);
    }
    running = false;
  };
  return (fd: number) => {
    next ??= { fds: [], done: Promise.withResolvers<void>() };
    next.fds.push(fd);
    const { promise } = next.done;
    if (!running) void run();
    return promise;
  };
}

const hasFfi = !!process.getBuiltinModule("node:ffi" as "node:fs");
let shared: ReturnType<typeof createSharedSync> | undefined;

/** Puts an open file or folder on disk, where a power cut cannot undo it. */
export async function syncFile(file: FileHandle) {
  if (process.platform !== "darwin" || !hasFfi) return file.sync();
  shared ??= createSharedSync(startSyncThread());
  await shared(file.fd).catch(() => file.sync());
}
