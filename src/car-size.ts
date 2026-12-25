// The dashboard reads sizes too, and it is built without the node's packages. So
// this file needs none.
import { open } from "node:fs/promises";

// A packed CAR is a normal zstd file. Each 1 MB of the CAR is a frame of its own,
// after a frame that zstd skips and that holds the length of the next one. So a
// reader can unpack just the part it needs. It also needs no stream decoder: the
// one of Node before 24.22 can lose the frames after the first ones.
export const CHUNK_BYTES = 1024 * 1024;
export const SKIPPED_FRAME = 0x184d2a50;
export const FRAME_HEAD_BYTES = 12;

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
