import {
  mkdir,
  readFile,
  rename,
  writeFile,
  appendFile,
} from "node:fs/promises";
import { join } from "node:path";
import { randomUUID } from "node:crypto";

export function inventory(
  directory: string,
  bucket: string,
  list: (prefix: string) => AsyncIterable<string>,
) {
  const snapshots = new Map<string, Promise<Set<string>>>();
  async function load(year: string, path: string) {
    try {
      const data = await readFile(path, "utf8");
      if (data.endsWith("\n")) return new Set(data.split("\n"));
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
    }
    const ids = new Set<string>();
    for await (const key of list(year)) {
      const match =
        /^([A-Za-z0-9._-]+)\/(?:index\.json|document\.pdf|input\.zip)$/.exec(
          key.slice(year.length),
        );
      if (match) ids.add(match[1]);
    }
    await mkdir(directory, { recursive: true, mode: 0o700 });
    const tmp = path + "." + randomUUID();
    await writeFile(tmp, [...ids].join("\n") + "\n", {
      mode: 0o600,
      flush: true,
    });
    await rename(tmp, path);
    return ids;
  }
  return async (base: string, generation: number) => {
    const year = base.slice(0, base.lastIndexOf("/", base.length - 2) + 1);
    const id = base.slice(year.length, -1);
    const path = join(
      directory,
      encodeURIComponent(JSON.stringify([bucket, generation, year])) + ".txt",
    );
    let snapshot = snapshots.get(path);
    if (!snapshot) {
      snapshot = load(year, path).catch((e) => {
        snapshots.delete(path);
        throw e;
      });
      snapshots.set(path, snapshot);
    }
    const ids = await snapshot;
    return {
      present: ids.has(id),
      async record(write: () => Promise<boolean>) {
        // A county has one writer. A crash during a PUT leaves no published
        // snapshot, forcing a fresh bulk listing before the next download.
        const dirty = path + ".pending";
        try {
          await rename(path, dirty);
          const created = await write();
          await appendFile(dirty, id + "\n", { flush: true });
          await rename(dirty, path);
          ids.add(id);
          return created;
        } catch (e) {
          snapshots.delete(path);
          throw e;
        }
      },
    };
  };
}
