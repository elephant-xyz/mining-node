// How much a folder takes. Folders with a flat list of up to half a million
// files are counted and sampled; all others are read file by file.
import {
  lstat,
  open,
  opendir,
  readdir,
  type FileHandle,
} from "node:fs/promises";
import { extname, join } from "node:path";
import { setTimeout } from "node:timers/promises";
import { constants, gunzipSync, inflateRawSync } from "node:zlib";
import type { StoragePart } from "../../../shared/contract.ts";

export type Kind = StoragePart["kind"];

const SAMPLE = 1000;
const LOOK_INSIDE = 25;
const AT_ONCE = 50;

/** How many entries a folder has. */
export async function entries(folder: string): Promise<number> {
  const stat = await lstat(folder);
  if (!stat.isDirectory()) return 0;
  // APFS keeps 32 bytes per entry, "." and ".." included, so the size of the
  // folder is its count: exact, and free where reading the names takes seconds.
  return process.platform === "darwin"
    ? stat.size / 32 - 2
    : (await readdir(folder)).length;
}

const stats = async (paths: string[]) =>
  (
    await Promise.all(paths.map((path) => lstat(path).catch(() => null)))
  ).filter((stat) => stat !== null);

/**
 * The average size on disk and the usual content of the files in a folder.
 * A folder lists its files by the hash of their names, so the first thousand
 * are a fair sample. On clerk PDFs, the most uneven files, it is within 2 %.
 */
export async function sample(
  folder: string,
): Promise<{ average: number; kind: Kind }> {
  const paths: string[] = [];
  for await (const entry of await opendir(folder, { bufferSize: SAMPLE }))
    if (entry.isFile() && paths.push(join(folder, entry.name)) === SAMPLE)
      break;
  let bytes = 0;
  let files = 0;
  for (let i = 0; i < paths.length; i += AT_ONCE)
    for (const stat of await stats(paths.slice(i, i + AT_ONCE))) {
      bytes += stat.blocks * 512;
      files++;
    }
  return {
    average: files && bytes / files,
    kind: await contentOf(paths.slice(0, LOOK_INSIDE)),
  };
}

/**
 * Everything below a path, or null when it is gone. A file with several names
 * is shared out between them, so all its names together count it once.
 */
export async function weigh(
  path: string,
  { signal, perSecond }: { signal: AbortSignal; perSecond?: number },
): Promise<{ bytes: number; files: number; examples: string[] } | null> {
  const [top] = await stats([path]);
  if (!top) return null;
  if (!top.isDirectory())
    return {
      bytes: (top.blocks * 512) / top.nlink,
      files: 1 / top.nlink,
      examples: [path],
    };
  let bytes = 0;
  let files = 0;
  const examples: string[] = [];
  let since = 0;
  const count = async (batch: string[]) => {
    for (const { blocks, nlink } of await stats(batch)) {
      bytes += (blocks * 512) / nlink;
      files += 1 / nlink;
    }
    since += batch.length + 1;
    signal.throwIfAborted();
    if (perSecond && since >= AT_ONCE) {
      await setTimeout((since / perSecond) * 1000, undefined, { signal });
      since = 0;
    }
  };
  const folders = [path];
  for (let folder; (folder = folders.pop()) !== undefined;) {
    let batch: string[] = [];
    let example: string | undefined;
    try {
      for await (const entry of await opendir(folder)) {
        const child = join(folder, entry.name);
        if (entry.isDirectory()) folders.push(child);
        else {
          batch.push(child);
          if (entry.name.endsWith(".zip")) example ??= child;
        }
        if (batch.length === AT_ONCE) await count(batch.splice(0));
      }
    } catch (e) {
      // Removed while we looked.
      if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
    }
    await count(batch);
    if (example && examples.length < LOOK_INSIDE) examples.push(example);
  }
  return { bytes, files, examples };
}

const KINDS: Record<string, Kind> = {
  ".pdf": "PDF",
  ".html": "HTML",
  ".htm": "HTML",
  ".json": "JSON",
  ".jsonl": "JSON",
  ".csv": "CSV",
  ".zip": "ZIP",
};

/** What takes the most space inside these files. */
export async function contentOf(paths: string[]): Promise<Kind> {
  const sizes = new Map<Kind, number>();
  for (const path of paths)
    for (const { name, bytes } of path.endsWith(".zip")
      ? await zipContent(path).catch(() => [])
      : [{ name: path, bytes: 1 }]) {
      const kind =
        KINDS[extname(name.replace(/\.gz$/, "")).toLowerCase()] ?? "Other";
      sizes.set(kind, (sizes.get(kind) ?? 0) + bytes);
    }
  return [...sizes].toSorted((a, b) => b[1] - a[1])[0]?.[0] ?? "Other";
}

/** The list at the end of a ZIP; nothing is unpacked. */
async function zipContent(path: string) {
  await using file: FileHandle = await open(path);
  const { size } = await file.stat();
  // Room for a few thousand entries; a record has some dozens.
  const tail = Buffer.alloc(Math.min(size, 256 * 1024));
  await file.read(tail, 0, tail.length, size - tail.length);
  const end = tail.lastIndexOf("PK\x05\x06", undefined, "latin1");
  if (end < 0) return [];
  let at = tail.readUInt32LE(end + 16) - (size - tail.length);
  const content: { name: string; bytes: number }[] = [];
  while (at >= 0 && at < end && tail.readUInt32LE(at) === 0x02014b50) {
    const length = tail.readUInt16LE(at + 28);
    const name = tail.toString("utf8", at + 46, at + 46 + length);
    content.push({
      name: name.endsWith(".tar.gz")
        ? await packedName(file, tail.readUInt32LE(at + 42)).catch(() => name)
        : name,
      bytes: tail.readUInt32LE(at + 20),
    });
    at += 46 + length + tail.readUInt16LE(at + 30) + tail.readUInt16LE(at + 32);
  }
  return content;
}

/** The CLI packs each captured document alone in a .tar.gz: its own name. */
async function packedName(file: FileHandle, entry: number) {
  const { buffer, bytesRead } = await file.read(
    Buffer.alloc(4096),
    0,
    4096,
    entry,
  );
  const start = 30 + buffer.readUInt16LE(26) + buffer.readUInt16LE(28);
  // The name stands at the start; whatever swells to more than this is no
  // document, and an error leaves the entry its own name.
  const cut = {
    finishFlush: constants.Z_SYNC_FLUSH,
    maxOutputLength: 1024 * 1024,
  };
  const body = buffer.subarray(start, bytesRead);
  const packed =
    buffer.readUInt16LE(8) === 8 ? inflateRawSync(body, cut) : body;
  const [name] = gunzipSync(packed, cut).toString("latin1", 0, 100).split("\0");
  return name!;
}
