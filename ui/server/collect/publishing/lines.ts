import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";

/** By path: the lines up to where it was read. */
const counted = new Map<
  string,
  { made: number; bytes: number; lines: number }
>();

/**
 * How many lines a file has, or null when it is not there. The list of a large
 * build grows to 200 MB, so each time it reads only what is new.
 */
export async function linesOf(path: string): Promise<number | null> {
  const file = await stat(path).catch(() => null);
  if (!file) {
    counted.delete(path);
    return null;
  }
  const known = counted.get(path);
  const made = file.birthtimeMs;
  let { bytes, lines } =
    known?.made === made && known.bytes <= file.size
      ? known
      : { bytes: 0, lines: 0 };
  if (bytes < file.size)
    for await (const chunk of createReadStream(path, { start: bytes })) {
      const read = chunk as Buffer;
      bytes += read.length;
      for (let at = -1; (at = read.indexOf(10, at + 1)) >= 0;) lines++;
    }
  counted.set(path, { made, bytes, lines });
  return lines;
}
