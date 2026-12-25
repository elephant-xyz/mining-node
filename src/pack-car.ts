// Compresses the CARs that no build needs at the moment. `pack` runs in its own
// process, so that it gets a low CPU priority. `unpack` is for people: it brings
// every CAR back before a release that cannot read packed ones is started.
import { createHash, randomUUID } from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import { open, readdir, rename, rm, statfs, unlink } from "node:fs/promises";
import { constants as os, setPriority } from "node:os";
import { basename, dirname, join } from "node:path";
import { Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { promisify } from "node:util";
import { constants, zstdCompress, zstdDecompress } from "node:zlib";
import { fsyncDir } from "./artifact-store.ts";

const CHUNK_BYTES = 1024 * 1024;
const DISK_RECHECK_BYTES = 16 * CHUNK_BYTES;
// Packing frees more than it takes, so it may use most of the reserve.
export const PACK_MIN_FREE_BYTES = 2e9;

const compress = promisify(zstdCompress);
const decompress = promisify(zstdDecompress);

// A packed CAR is a normal zstd file. Each 1 MB of the CAR is a frame of its own,
// after a frame that zstd skips and that holds the length of the next one. So a
// reader can unpack just the part it needs. It also needs no stream decoder: the
// one of Node before 24.22 can lose the frames after the first ones.
const SKIPPED_FRAME = 0x184d2a50;
const FRAME_HEAD_BYTES = 12;

function frameHead(length: number) {
  const head = Buffer.alloc(FRAME_HEAD_BYTES);
  head.writeUInt32LE(SKIPPED_FRAME, 0);
  head.writeUInt32LE(4, 4);
  head.writeUInt32LE(length, 8);
  return head;
}

async function* unpackedFrames(path: string) {
  const file = await open(path);
  const read = async (length: number, at: number) => {
    const buffer = Buffer.alloc(length);
    let done = 0;
    for (let bytesRead = -1; bytesRead && done < length; done += bytesRead)
      ({ bytesRead } = await file.read(buffer, done, length - done, at + done));
    if (done && done < length)
      throw new DamagedCar(`${path} ends inside a frame`);
    return done ? buffer : null;
  };
  try {
    let at = 0;
    for (let head; (head = await read(FRAME_HEAD_BYTES, at));) {
      const length = head.readUInt32LE(8);
      const frame =
        length <= 2 * CHUNK_BYTES && head.equals(frameHead(length))
          ? await read(length, at + FRAME_HEAD_BYTES)
          : null;
      // `pack` gives every frame a checksum. Without the flag for it, some
      // versions of Node accept the frame and others do not.
      if (!frame || !(frame[4] & 4))
        throw new DamagedCar(`${path} has no good frame at ${at}`);
      yield await decompress(frame, { maxOutputLength: CHUNK_BYTES }).catch(
        (error: NodeJS.ErrnoException) => {
          if (error.code === "ZSTD_error_memory_allocation") throw error;
          throw new DamagedCar(`${path}: ${error.message}`);
        },
      );
      at += FRAME_HEAD_BYTES + length;
    }
  } finally {
    await file.close();
  }
}

/** Whether a CAR is compressed, by the CLI or by `pack`. */
export async function isCompressed(path: string) {
  const file = await open(path);
  try {
    const { buffer } = await file.read(Buffer.alloc(4), 0, 4, 0);
    return buffer.readUInt32LE() === SKIPPED_FRAME;
  } finally {
    await file.close();
  }
}

/** The size of a CAR, for a compressed one what it holds, to within 2 MB. */
export async function carBytes(path: string) {
  const file = await open(path);
  try {
    const { size } = await file.stat();
    const head = Buffer.alloc(FRAME_HEAD_BYTES);
    let at = 0;
    let bytes = 0;
    for (; at < size; at += FRAME_HEAD_BYTES + head.readUInt32LE(8)) {
      await file.read(head, 0, FRAME_HEAD_BYTES, at);
      if (head.readUInt32LE(0) !== SKIPPED_FRAME) return size;
      bytes += CHUNK_BYTES;
    }
    return bytes;
  } finally {
    await file.close();
  }
}

export async function freeDiskBytes(dir: string): Promise<number> {
  const st = await statfs(dir);
  return st.bavail * st.bsize;
}

export class NoRoom extends Error {
  constructor(free: number) {
    super(`Insufficient disk space: ${free} bytes available`);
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

// The name has a hash of the CID and the CAR, because damage can get past zstd's
// checksum. A copy that got the name of another CAR does not match either.
const PACKED_RE = /^([^.]+)\.([0-9a-f]{64})\.car\.zst$/;

/** The CID of a cached CAR, packed or not. */
export const cachedCid = (name: string) =>
  (PACKED_RE.exec(name) ?? /^([^.]+)\.car$/.exec(name))?.[1];

export class DamagedCar extends Error {}

/** The packed copies in a folder. Links and anything else are left out. */
export async function packedCars(carsDir: string) {
  return (await readdir(carsDir, { withFileTypes: true })).flatMap((entry) => {
    const [, cid, sha256] = PACKED_RE.exec(entry.name) ?? [];
    return cid && entry.isFile()
      ? [{ cid, sha256, path: join(carsDir, entry.name) }]
      : [];
  });
}

type PackedCar = { cid: string; sha256: string; path: string };

/** Reads a packed CAR to its end. It fails if that is not the original. */
export async function readPacked(
  { cid, path, sha256 }: PackedCar,
  to?: { path: string; minFreeBytes: number },
) {
  const hash = createHash("sha256").update(cid);
  async function* body() {
    const frames = unpackedFrames(path);
    for await (const chunk of to
      ? withFreeSpace(frames, dirname(to.path), to.minFreeBytes)
      : frames) {
      hash.update(chunk);
      yield chunk;
    }
  }
  await pipeline(
    body(),
    to
      ? // The stream would open it later, maybe after a caller has cleaned up.
        (await open(to.path, "wx")).createWriteStream({ flush: true })
      : new Writable({ write: (_chunk, _encoding, done) => done() }),
  );
  if (hash.digest("hex") !== sha256)
    throw new DamagedCar(`${path} does not hold the original CAR`);
}

/** Writes a compressed copy to the disk and proves that it gives the same bytes. */
async function pack(car: string, path: string) {
  const cid = cachedCid(basename(car))!;
  const original = createHash("sha256").update(cid);
  async function* frames() {
    const pieces = createReadStream(car, { highWaterMark: CHUNK_BYTES });
    for await (const piece of pieces) {
      original.update(piece);
      const frame = await compress(piece, {
        // More than a frame takes. If one ends right at the end of this buffer,
        // zlib adds another that holds nothing, which the CLI once refused.
        chunkSize: 2 * CHUNK_BYTES,
        pledgedSrcSize: piece.length,
        params: { [constants.ZSTD_c_checksumFlag]: 1 },
      });
      yield Buffer.concat([frameHead(frame.length), frame]);
    }
  }
  await pipeline(
    withFreeSpace(frames(), dirname(path), PACK_MIN_FREE_BYTES),
    createWriteStream(path, { flags: "wx", flush: true }),
  );
  const sha256 = original.digest("hex");
  await readPacked({ cid, path, sha256 });
  return sha256;
}

/** Unpacks the CARs of all groups under `publish-shared`. */
async function unpackAll(root: string) {
  let left = 0;
  let searched = 0;
  let links = 0;
  const folders = async (path: string) =>
    (await readdir(path, { withFileTypes: true })).flatMap((entry) => {
      const found = join(path, entry.name);
      if (entry.isSymbolicLink()) {
        links++;
        console.error("Not searched, because it is a link:", found);
      }
      return entry.isDirectory() ? [found] : [];
    });
  for (const county of await folders(root))
    for (const group of await folders(county)) {
      const carsDir = join(group, "cars");
      if (!(await folders(group)).includes(carsDir)) continue;
      searched++;
      for (const packed of await packedCars(carsDir)) {
        const car = join(carsDir, packed.cid + ".car");
        const temp = join(carsDir, `.tmp-${randomUUID()}.car`);
        try {
          await readPacked(packed, {
            path: temp,
            minFreeBytes: PACK_MIN_FREE_BYTES,
          });
          await rename(temp, car);
          await fsyncDir(carsDir);
          await unlink(packed.path);
          console.log("Unpacked", car);
        } catch (error) {
          await rm(temp, { force: true });
          console.error("Not unpacked:", packed.path, String(error));
        }
      }
      // Also the files with a name that is not understood.
      for (const name of await readdir(carsDir))
        if (name.endsWith(".zst") && !name.startsWith(".tmp-")) {
          left++;
          console.error("Still packed:", join(carsDir, name));
        }
    }
  if (!searched) throw new Error(`No <county>/<group>/cars folder in ${root}`);
  if (left) console.log(`${left} CARs are still packed`);
  else if (!links) console.log("No CAR is packed");
  return left + links;
}

if (import.meta.main) {
  const [command, from, to] = process.argv.slice(2);
  if (command === "pack" && from && to) {
    // Nobody would use the copy if the node is gone.
    process.once("disconnect", () => process.exit(1));
    setPriority(os.priority.PRIORITY_LOW);
    const sha256 = await pack(from, to);
    process.send!(sha256, () => process.exit());
  } else if (command === "unpack" && from) {
    if (await unpackAll(from)) process.exitCode = 1;
  } else {
    console.error("Usage: node src/pack-car.ts unpack <data/publish-shared>");
    process.exitCode = 2;
  }
}
