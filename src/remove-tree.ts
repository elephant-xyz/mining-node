import { execFile } from "node:child_process";
import { glob, lstat } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";

let last = Promise.resolve();
let waiting = 0;

// While it deletes, every other link and deletion on the disk takes several
// times as long. For 500,000 files that is a quarter of an hour. APFS counts
// a folder's entries as links, up to 65,535; elsewhere nothing pauses.
const SLOW_ENTRIES = 50_000;
const BURST_MS = 100;

/**
 * Deletes a folder that can hold very many files, such as one ZIP per record.
 * `fs.rm` would keep every thread of the pool busy for minutes, and all other
 * file and DNS calls of the node with them. So a child process does it, which
 * pauses half of the time as long as `mayPause` allows it.
 */
export async function removeTreeNow(
  path: string,
  mayPause = () => false,
): Promise<void> {
  const args = ["-n", "19", "rm", "-rf", "--", path];
  const removing = promisify(execFile)("nice", args);
  let paused = false;
  const pace = setInterval(() => {
    if (paused) removing.child.kill("SIGCONT");
    paused = !paused && mayPause();
    if (paused) removing.child.kill("SIGSTOP");
  }, BURST_MS);
  // The next node may fill the folder again. A paused one hears only SIGKILL.
  const stop = () => removing.child.kill("SIGKILL");
  process.once("exit", stop);
  try {
    await removing;
  } finally {
    clearInterval(pace);
    process.off("exit", stop);
  }
}

/**
 * The same, one folder at a time. Can wait minutes for the ones before it, but
 * not if there is nothing to delete.
 */
export async function removeTree(path: string): Promise<void> {
  const found = await lstat(path).catch((e: NodeJS.ErrnoException) =>
    e.code === "ENOENT" ? null : undefined,
  );
  if (found === null) return;
  const isLarge = (found?.nlink ?? 0) > SLOW_ENTRIES;
  waiting++;
  const removed = last.then(() => {
    waiting--;
    return removeTreeNow(path, () => isLarge && !waiting);
  });
  last = removed.catch(() => {});
  return removed;
}

/**
 * Deletes the folders in which earlier releases linked the ZIPs of a build, up
 * to half a million in each. Nobody waits for it, so it goes slowly, and the
 * next start does what is left.
 */
export async function removeBuildLinks(root: string) {
  const found = glob("publish-shared/*/*/group", { cwd: root });
  for await (const path of found)
    await removeTreeNow(join(root, path), () => true);
}
