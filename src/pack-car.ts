// Compresses the CARs that no build needs at the moment. `pack` runs in its own
// process, so that it gets a low CPU priority. `unpack` is for people: it brings
// every CAR back before a release that cannot read packed ones is started.
import { createHash } from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import { lstat, readdir, rename, rm, statfs, unlink } from "node:fs/promises";
import { constants as os, setPriority } from "node:os";
import { dirname, join } from "node:path";
import { pipeline } from "node:stream/promises";
import { constants, createZstdCompress, createZstdDecompress } from "node:zlib";
import { fsyncDir } from "./artifact-store.ts";

const CHUNK_BYTES = 1024 * 1024;
const DISK_RECHECK_BYTES = 16 * CHUNK_BYTES;
// Packing frees more than it takes, so it may use most of the reserve.
export const PACK_MIN_FREE_BYTES = 2e9;

export async function freeDiskBytes(dir: string): Promise<number> {
  const st = await statfs(dir);
  return st.bavail * st.bsize;
}

export class NoRoom extends Error {
  readonly free: number;
  constructor(free: number) {
    super(`Insufficient disk space: ${free} bytes available`);
    this.free = free;
  }
}

async function* withFreeSpace(
  body: AsyncIterable<Uint8Array>,
  dir: string,
  minFreeBytes: number,
) {
  let unchecked = DISK_RECHECK_BYTES;
  for await (const chunk of body) {
    unchecked += chunk.byteLength;
    if (unchecked >= DISK_RECHECK_BYTES) {
      const free = await freeDiskBytes(dir);
      // What comes before the next look at the disk has to fit as well.
      if (free - chunk.byteLength - DISK_RECHECK_BYTES < minFreeBytes)
        throw new NoRoom(free);
      unchecked = 0;
    }
    yield chunk;
  }
}

/** Reads a packed file to its end. A torn or damaged one ends in an error. */
export const readPacked = (
  path: string,
  use: (body: AsyncIterable<Buffer>) => Promise<void>,
) =>
  pipeline(
    createReadStream(path, { highWaterMark: CHUNK_BYTES }),
    // A damaged header can hide the checksum, which is then left over.
    createZstdDecompress({
      chunkSize: CHUNK_BYTES,
      rejectGarbageAfterEnd: true,
    }),
    use,
  );

export const unpackTo = (packed: string, path: string, minFreeBytes: number) =>
  readPacked(packed, (body) =>
    pipeline(
      withFreeSpace(body, dirname(path), minFreeBytes),
      createWriteStream(path, { flags: "wx", flush: true }),
    ),
  );

/** Writes a compressed copy to the disk and proves that it gives the same bytes. */
async function pack(car: string, path: string) {
  const { size } = await lstat(car);
  const original = createHash("sha256");
  await pipeline(
    createReadStream(car, { highWaterMark: CHUNK_BYTES }),
    async function* (body: AsyncIterable<Buffer>) {
      for await (const chunk of body) {
        original.update(chunk);
        yield chunk;
      }
    },
    createZstdCompress({
      chunkSize: CHUNK_BYTES,
      pledgedSrcSize: size,
      params: { [constants.ZSTD_c_checksumFlag]: 1 },
    }),
    (body: AsyncIterable<Buffer>) =>
      withFreeSpace(body, dirname(path), PACK_MIN_FREE_BYTES),
    createWriteStream(path, { flags: "wx", flush: true }),
  );
  const copy = createHash("sha256");
  await readPacked(path, async (body) => {
    for await (const chunk of body) copy.update(chunk);
  });
  if (copy.digest("hex") !== original.digest("hex"))
    throw new Error(`The packed copy of ${car} differs from it`);
}

/** Unpacks the CARs of all groups under `publish-shared`. */
async function unpackAll(root: string) {
  let left = 0;
  for (const name of await readdir(root, { recursive: true })) {
    if (!/(^|\/)cars\/[^./][^/]*\.car\.zst$/.test(name)) continue;
    const packed = join(root, name);
    const car = packed.slice(0, -4);
    const temp = car + ".unpacking";
    try {
      await rm(temp, { force: true });
      await unpackTo(packed, temp, PACK_MIN_FREE_BYTES);
      await rename(temp, car);
      await fsyncDir(dirname(car));
      await unlink(packed);
      console.log("Unpacked", car);
    } catch (error) {
      left++;
      await rm(temp, { force: true });
      console.error("Still packed:", packed, String(error));
    }
  }
  console.log(left ? `${left} CARs are still packed` : "No CAR is packed");
  return left;
}

if (import.meta.main) {
  const [command, from, to] = process.argv.slice(2);
  if (command === "pack" && from && to) {
    // Nobody would use the copy if the node is gone.
    process.once("disconnect", () => process.exit(1));
    setPriority(os.priority.PRIORITY_LOW);
    await pack(from, to);
    process.exit();
  } else if (command === "unpack" && from) {
    if (await unpackAll(from)) process.exitCode = 1;
  } else {
    console.error("Usage: node src/pack-car.ts unpack <data/publish-shared>");
    process.exitCode = 2;
  }
}
