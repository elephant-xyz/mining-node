import { appendFile, mkdir, readFile } from "node:fs/promises";
import { join } from "node:path";

// Per-county record of page sets and which of them are merged into a PDF, for
// the heartbeat. Lines are appended (safe across the node and `npm run merge`)
// and deduplicated on read.
export function mergeLog(directory: string) {
  const file = (county: string, kind: "pages" | "merged") =>
    join(directory, `${encodeURIComponent(county)}.${kind}`);
  async function lines(path: string) {
    try {
      return new Set(
        (await readFile(path, "utf8")).split("\n").filter(Boolean),
      );
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code === "ENOENT")
        return new Set<string>();
      throw e;
    }
  }
  // What this process has seen, so repeated sweeps do not grow the files.
  const seen = new Map<string, Promise<Set<string>>>();
  async function add(county: string, kind: "pages" | "merged", base: string) {
    const path = file(county, kind);
    let known = seen.get(path);
    if (!known) seen.set(path, (known = lines(path)));
    const set = await known;
    if (set.has(base)) return;
    await mkdir(directory, { recursive: true, mode: 0o700 });
    await appendFile(path, base + "\n", { mode: 0o600 });
    set.add(base);
  }
  return {
    async record(county: string, base: string, merged: boolean) {
      await add(county, "pages", base);
      if (merged) await add(county, "merged", base);
    },
    // Null until the county has stored a page set: PDF counties report nothing.
    async progress(county: string) {
      const pages = await lines(file(county, "pages"));
      if (!pages.size) return null;
      const merged = await lines(file(county, "merged"));
      return {
        pages: pages.size,
        merged: [...merged].filter((b) => pages.has(b)).length,
      };
    },
  };
}
