// Completes a CAR whose download was cut off. A gateway can stop in the middle
// of a large one, and it stops there again on the next try. All blocks before
// that point are good, and the gateway serves each missing part by its own CID.
import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { open } from "node:fs/promises";
import { setTimeout as sleep } from "node:timers/promises";

const MAX_BLOCK_BYTES = 64 * 1024 * 1024;
const DAG_JSON = 0x0129;
const DAG_PB = 0x70;
const SHA2_256 = 0x12;
const BASE32 = "abcdefghijklmnopqrstuvwxyz234567";
const PARALLEL = 2;
const TRIES = 5;
// So many parts in vain, and the gateway does not have the rest either.
const MAX_FAILED = 10;

/** Nothing in the file belongs to the CAR, so there is nothing to complete. */
export class NotACar extends Error {}

type Block = { cid: string; codec: number; data: Buffer; section: Buffer };

/** The number and where it ends, or null if the bytes end first. */
function varint(bytes: Buffer, at: number): [number, number] | null {
  let value = 0;
  for (let i = 0; i < 8 && at + i < bytes.length; i++) {
    value += (bytes[at + i] & 127) * 2 ** (7 * i);
    if (bytes[at + i] < 128) return [value, at + i + 1];
  }
  return null;
}

// CIDs are kept as their bytes, one character each, which needs little memory.
function cidBytes(text: string): string {
  let bits = 0;
  let value = 0;
  let out = "";
  for (const char of text.slice(1)) {
    value = ((value << 5) | BASE32.indexOf(char)) & 0xfff;
    bits += 5;
    if (bits >= 8) out += String.fromCharCode((value >> (bits -= 8)) & 255);
  }
  return out;
}

function cidText(cid: string): string {
  let bits = 0;
  let value = 0;
  let out = "b";
  for (const byte of Buffer.from(cid, "latin1")) {
    value = ((value << 8) | byte) & 0xfff;
    bits += 8;
    while (bits >= 5) out += BASE32[(value >> (bits -= 5)) & 31];
  }
  return bits ? out + BASE32[(value << (5 - bits)) & 31] : out;
}

function links({ codec, data }: Block): string[] {
  if (codec === DAG_JSON)
    return [...data.toString().matchAll(/\{"\/":"(b[a-z2-7]+)"\}/g)].map(
      (match) => cidBytes(match[1]),
    );
  const found: string[] = [];
  if (codec !== DAG_PB) return found;
  for (let at = 0; at < data.length;) {
    const size = varint(data, at + 1);
    if (!size) break;
    const field = data.subarray(size[1], size[1] + size[0]);
    // PBNode.Links holds PBLink messages, whose first field is the CID.
    if (data[at] === 0x12 && field[0] === 0x0a)
      found.push(field.toString("latin1", 2, 2 + field[1]));
    at = size[1] + size[0];
  }
  return found;
}

/** The blocks of a CAR up to the first one that is cut off or damaged. */
async function* blocks(source: AsyncIterable<Uint8Array>) {
  let held = Buffer.alloc(0);
  let header = true;
  const chunks = source[Symbol.asyncIterator]();
  const fill = async (size: number) => {
    const parts = [held];
    let length = held.length;
    while (length < size) {
      const next = await chunks.next();
      if (next.done) break;
      parts.push(Buffer.from(next.value));
      length += next.value.length;
    }
    if (parts.length > 1) held = Buffer.concat(parts);
    return length >= size;
  };
  try {
    for (;;) {
      await fill(8);
      const size = varint(held, 0);
      if (!size || !size[0] || size[0] > MAX_BLOCK_BYTES) return;
      const end = size[1] + size[0];
      if (!(await fill(end))) return;
      const section = held.subarray(0, end);
      held = held.subarray(end);
      if (header) {
        header = false;
        yield { header: section };
        continue;
      }
      const version = varint(section, size[1]);
      const codec = version && varint(section, version[1]);
      const hash = codec && varint(section, codec[1]);
      const length = hash && varint(section, hash[1]);
      if (version?.[0] !== 1 || hash?.[0] !== SHA2_256 || length?.[0] !== 32)
        return;
      const from = length[1] + 32;
      const data = section.subarray(from);
      const digest = createHash("sha256").update(data).digest();
      if (!digest.equals(section.subarray(length[1], from))) return;
      const cid = section.toString("latin1", size[1], from);
      yield { block: { cid, codec: codec![0], data, section } as Block };
    }
  } finally {
    await chunks.return?.();
  }
}

/**
 * Cuts off what is damaged at the end of the file, and adds every block that
 * is missing under the root. Returns how many it asked for: none if the file
 * was complete. If it fails, the file keeps what it has, so that a later call
 * goes on from there. The caller must validate the result.
 */
export async function completeCar(
  path: string,
  root: string,
  fetchPart: (cid: string, signal: AbortSignal) => Promise<Response>,
  o: {
    signal: AbortSignal;
    /** Throws if there is no room for this many more bytes. */
    room: (bytes: number) => Promise<void>;
    /** The pause after a refusal that does not say how long to wait. */
    waitMs?: number;
  },
): Promise<number> {
  const { signal, waitMs = 30_000 } = o;
  const have = new Set<string>();
  const missing = new Set([cidBytes(root)]);
  const add = (block: Block) => {
    have.add(block.cid);
    missing.delete(block.cid);
    for (const cid of links(block)) if (!have.has(cid)) missing.add(cid);
  };
  let end = 0;
  const source = createReadStream(path, { highWaterMark: 1024 * 1024, signal });
  for await (const { header, block } of blocks(source)) {
    end += (header ?? block.section).length;
    if (block) add(block);
  }
  if (!have.has(cidBytes(root)))
    throw new NotACar(`The download does not start with CAR ${root}`);

  const file = await open(path, "r+");
  let asked = 0;
  let lastError: unknown;
  let resumeAt = 0;
  let failed = 0;
  let noRoom: unknown;
  try {
    await file.truncate(end);
    const get = async (cid: string) => {
      for (let tries = 0; tries < TRIES && missing.has(cid);) {
        const wait = resumeAt - Date.now();
        if (wait > 0) await sleep(wait, undefined, { signal });
        signal.throwIfAborted();
        try {
          const res = await fetchPart(cidText(cid), signal);
          if (res.status !== 200 || !res.body) {
            await res.body?.cancel().catch(() => {});
            // The site asks for fewer requests. That says nothing of this part.
            if (res.status !== 429) tries++;
            const after = Number(res.headers.get("retry-after")) * 1000;
            resumeAt = Date.now() + (after > 0 ? after : waitMs);
            lastError = new Error(`HTTP ${res.status}`);
            continue;
          }
          for await (const { block } of blocks(res.body)) {
            if (!block || !missing.has(block.cid)) continue;
            const at = end;
            end += block.section.length;
            add(block);
            await o.room(block.section.length).catch((error) => {
              noRoom = error;
              throw error;
            });
            await file.write(block.section, 0, block.section.length, at);
          }
          if (missing.has(cid)) lastError = new Error("damaged response");
        } catch (error) {
          signal.throwIfAborted();
          if (noRoom) throw noRoom;
          lastError = error;
          resumeAt = Math.max(resumeAt, Date.now() + waitMs / 10);
        }
        tries++;
      }
      if (missing.has(cid)) failed++;
    };
    // A part can be cut off as well. What it still lacks is the next round.
    for (;;) {
      const before = have.size;
      const round = [...missing].filter((cid) => !have.has(cid));
      if (!round.length) break;
      asked += round.length;
      await Promise.all(
        Array.from({ length: PARALLEL }, async () => {
          for (let cid; failed < MAX_FAILED && (cid = round.pop());)
            await get(cid);
        }),
      );
      if (have.size === before || failed >= MAX_FAILED) break;
    }
  } catch (error) {
    if (noRoom) throw noRoom;
    lastError = error;
  } finally {
    await file.close();
  }
  if (missing.size)
    throw new Error(
      `CAR ${root} was cut off and still lacks ${missing.size} parts: ${lastError}`,
    );
  return asked;
}
