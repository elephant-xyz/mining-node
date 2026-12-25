// Puts files on disk so that a power cut cannot undo it, many with one sync.
//
// On macOS every fs.fsync() is an F_FULLFSYNC: it writes the file to the drive
// and then makes the drive empty its cache. All other work on the disk waits
// meanwhile, and hundreds a second bring it to a halt. The cache only has to be
// emptied once, after the last file: the plain fsync(2) of each file writes it
// to the drive, and one F_FULLFSYNC puts "all buffered data" on permanent
// storage (see their man pages), once per disk. Node has the plain one only through node:ffi.
import type { FileHandle } from "node:fs/promises";
import { isBuiltin } from "node:module";
import { Worker } from "node:worker_threads";

const SYNC_THREAD = `
import { fstatSync, fsyncSync } from "node:fs";
import { dlopen } from "node:ffi";
import { parentPort } from "node:worker_threads";
const { fsync, fcntl } = dlopen(null, {
  fsync: { arguments: ["int32"], return: "int32" },
  fcntl: { arguments: ["int32", "int32"], return: "int32" },
}).functions;
const F_FULLFSYNC = 51;
parentPort.on("message", (fds) => {
  let error;
  try {
    const disks = new Map();
    for (const fd of fds) {
      if (fsync(fd) !== 0) {
        fsyncSync(fd); // Only for its error code: the data can be lost already.
        throw Error("fsync failed");
      }
      disks.set(fstatSync(fd).dev, fd);
    }
    // Not with fsyncSync(): if the drive refuses, that one does less and stays
    // silent, for the whole round. Then every file gets its own, as without us.
    for (const fd of disks.values())
      if (fcntl(fd, F_FULLFSYNC) === -1) {
        fds.forEach((each) => fsyncSync(each));
        break;
      }
  } catch (e) {
    error = { message: e.message, code: e.code };
  }
  parentPort.postMessage(error);
});
`;

class ThreadStopped extends Error {}

/** It can be another file's fault, so it must not count as a failed attempt. */
const roundFailed = (error: { message: string; code?: string }) =>
  Object.assign(Error(error.message), {
    code: error.code,
    errorKind: "dependency_unavailable",
  });

/** Takes one list of open files at a time. */
export function startSyncThread() {
  let waiting: PromiseWithResolvers<void> | undefined;
  let stopped: ThreadStopped | undefined;
  const stop = (cause: unknown) => {
    if (stopped) return;
    stopped = new ThreadStopped("The sync thread stopped", { cause });
    console.warn("Every file is synced on its own from now on:", stopped);
    // Nobody knows how far it got, so its files have to be stored again.
    waiting?.reject(roundFailed(stopped));
  };
  let worker: Worker | undefined;
  try {
    worker = new Worker(SYNC_THREAD, { eval: true });
    worker.on("message", (error?: { message: string; code?: string }) => {
      worker!.unref();
      if (error) waiting!.reject(roundFailed(error));
      else waiting!.resolve();
    });
    worker.on("error", stop);
    worker.on("exit", stop);
    worker.unref();
  } catch (e) {
    stop(e);
  }
  return async (fds: number[]) => {
    if (stopped) throw stopped;
    waiting = Promise.withResolvers<void>();
    worker!.ref();
    worker!.postMessage(fds);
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

let shared: ReturnType<typeof createSharedSync> | undefined;

/** Puts an open file or folder on disk, where a power cut cannot undo it. */
export async function syncFile(file: FileHandle) {
  if (process.platform !== "darwin" || !isBuiltin("node:ffi"))
    return file.sync();
  shared ??= createSharedSync(startSyncThread());
  await shared(file.fd).catch((e) => {
    // After a disk error a second sync can succeed although data was lost.
    if (!(e instanceof ThreadStopped)) throw e;
    return file.sync();
  });
}
