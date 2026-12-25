import { execFile } from "node:child_process";
import { lstat } from "node:fs/promises";
import { promisify } from "node:util";

let last = Promise.resolve();

/**
 * Deletes a folder that can hold very many files, such as one ZIP per record.
 * `fs.rm` would keep every thread of the pool busy for minutes, and all other
 * file and DNS calls of the node with them. So a child process does it.
 */
export async function removeTreeNow(path: string): Promise<void> {
  const args = ["-n", "19", "rm", "-rf", "--", path];
  const removing = promisify(execFile)("nice", args);
  // The next node may fill the folder again.
  const stop = () => removing.child.kill();
  process.once("exit", stop);
  try {
    await removing;
  } finally {
    process.off("exit", stop);
  }
}

/**
 * The same, one folder at a time. Can wait minutes for the ones before it, but
 * not if there is nothing to delete.
 */
export async function removeTree(path: string): Promise<void> {
  const missing = await lstat(path).then(
    () => false,
    (e: NodeJS.ErrnoException) => e.code === "ENOENT",
  );
  if (missing) return;
  const removed = last.then(() => removeTreeNow(path));
  last = removed.catch(() => {});
  return removed;
}
