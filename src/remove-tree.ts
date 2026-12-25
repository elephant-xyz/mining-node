import { execFile } from "node:child_process";
import { promisify } from "node:util";

let last: Promise<unknown> = Promise.resolve();

/**
 * Deletes a folder that can hold very many files, such as one ZIP per record.
 * `fs.rm` would keep every thread of the pool busy for minutes, and all other
 * file and DNS calls of the node with them. So a child process does it, one
 * folder at a time.
 */
export function removeTree(path: string): Promise<void> {
  const removed = last.then(() =>
    promisify(execFile)("nice", ["-n", "19", "rm", "-rf", "--", path]),
  );
  last = removed.catch(() => {});
  return removed.then(() => {});
}
