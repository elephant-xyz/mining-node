// Goes on with a CAR whose download from an IPFS gateway broke off. A gateway
// cannot continue such a stream, but it serves every part of the CAR under a CID
// of its own. So the blocks that arrived stay, and only the rest is fetched.
import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { open } from "node:fs/promises";
import { setTimeout as sleep } from "node:timers/promises";

const RAW = 0x55;
const DAG_PB = 0x70;
const DAG_JSON = 0x0129;
const SHA2_256 = 0x12;
// The CLI writes blocks of at most 2 MiB. A longer one is not from a CAR.
const MAX_BLOCK_BYTES = 32 * 1024 * 1024;
// Like the CLI: a gateway refuses more than a few requests per second.
const PARALLEL = 4;
const MAX_FAILURES = 12;
const MAX_WAIT_MS = 30_000;

type Block = { cid: string; codec: number; data: Buffer; section: Buffer };

/** The bytes end inside a block, or are no blocks of a CAR. */
class BrokenOff extends Error {}

/** A block that this code cannot follow. */
class Unsupported extends Error {}

function varint(bytes: Buffer, at: number): [value: number, next: number] {
  let value = 0;
  for (let i = 0; i < 7; i++) {
    const byte = bytes[at + i];
    if (byte === undefined) break;
    value += (byte & 0x7f) * 2 ** (7 * i);
    if (byte < 0x80) return [value, at + i + 1];
  }
  throw new BrokenOff("CAR ends inside a number");
}

function base32(bytes: Buffer): string {
  let text = "b";
  let bits = 0;
  let value = 0;
  for (const byte of bytes) {
    value = ((value << 8) | byte) & 0xfff;
    for (bits += 8; bits >= 5; bits -= 5)
      text += "abcdefghijklmnopqrstuvwxyz234567"[(value >> (bits - 5)) & 31];
  }
  return bits
    ? text + "abcdefghijklmnopqrstuvwxyz234567"[(value << (5 - bits)) & 31]
    : text;
}

/** Whether these bytes are the block with this CID. */
export function isBlock(cid: string, data: Buffer): boolean {
  const digest = createHash("sha256").update(data).digest();
  return [[RAW], [DAG_PB], [(DAG_JSON & 0x7f) | 0x80, DAG_JSON >> 7]].some(
    (codec) =>
      base32(
        Buffer.concat([Buffer.from([1, ...codec, SHA2_256, 32]), digest]),
      ) === cid,
  );
}

function readCid(bytes: Buffer, at = 0) {
  const [version, codecAt] = varint(bytes, at);
  const [codec, hashAt] = varint(bytes, codecAt);
  const [hash, lengthAt] = varint(bytes, hashAt);
  const [length, digestAt] = varint(bytes, lengthAt);
  const end = digestAt + length;
  if (version !== 1 || hash !== SHA2_256 || length !== 32 || end > bytes.length)
    throw new Unsupported("Unsupported CID in CAR");
  return {
    cid: base32(bytes.subarray(at, end)),
    codec,
    digest: bytes.subarray(digestAt, end),
    end,
  };
}

/** Every whole block of a CAR in order. Throws if the bytes end inside one. */
async function* readBlocks(
  source: AsyncIterable<Uint8Array>,
): AsyncGenerator<Block & { start: number }> {
  let rest: Buffer = Buffer.alloc(0);
  let start = 0;
  let header = true;
  for await (const chunk of source) {
    rest = rest.length ? Buffer.concat([rest, chunk]) : Buffer.from(chunk);
    for (;;) {
      // The length is complete once one of its bytes has no follow-up bit.
      if (!rest.subarray(0, 7).some((byte) => byte < 0x80)) {
        if (rest.length >= 7) throw new BrokenOff("Not a CAR");
        break;
      }
      const [length, from] = varint(rest, 0);
      if (!length || length > MAX_BLOCK_BYTES) throw new BrokenOff("Not a CAR");
      const end = from + length;
      if (rest.length < end) break;
      const section = rest.subarray(0, end);
      if (!header) {
        const { cid, codec, digest, end: dataAt } = readCid(section, from);
        const data = section.subarray(dataAt);
        if (!createHash("sha256").update(data).digest().equals(digest))
          throw new BrokenOff(`Block ${cid} is damaged`);
        yield { cid, codec, data, section, start };
      }
      header = false;
      start += end;
      rest = rest.subarray(end);
    }
  }
  if (rest.length) throw new BrokenOff("CAR ends inside a block");
}

/** The CIDs that a block links to, in order. */
function linksOf({ codec, data }: Block): string[] {
  const links: string[] = [];
  if (codec === DAG_JSON) {
    const walk = (value: unknown): void => {
      if (!value || typeof value !== "object") return;
      const link = (value as { "/"?: unknown })["/"];
      if (typeof link === "string") links.push(link);
      else Object.values(value).forEach(walk);
    };
    walk(JSON.parse(data.toString("utf8")));
  } else if (codec === DAG_PB) {
    // PBNode.Links is field 2, and PBLink.Hash is its field 1.
    for (const [field, node] of fieldsOf(data))
      if (field === 2)
        for (const [part, hash] of fieldsOf(node))
          if (part === 1) links.push(readCid(hash).cid);
  } else if (codec !== RAW)
    throw new Unsupported(`Unsupported CAR codec ${codec}`);
  return links;
}

function* fieldsOf(message: Buffer): Generator<[number, Buffer]> {
  for (let at = 0; at < message.length;) {
    const [tag, valueAt] = varint(message, at);
    const [value, next] = varint(message, valueAt);
    const bytes = tag % 8 === 2;
    if (!bytes && tag % 8) throw new Unsupported("Unsupported DAG-PB field");
    at = bytes ? next + value : next;
    if (bytes) yield [Math.floor(tag / 8), message.subarray(next, at)];
  }
}

export type Pieces = {
  /** Fetches the CAR of a CID: a whole part of the county or one record. */
  fetch(
    cid: string,
    kind: "part" | "record",
  ): Promise<AsyncIterable<Uint8Array>>;
  /** Throws if the file cannot grow to this size. */
  room(bytes: number): Promise<void>;
  /** Is told how much of the CAR had arrived, before the first fetch. */
  onStart?(bytes: number): void;
  /** Milliseconds before the first retry. It doubles with each one. */
  retryMs?: number;
};

/**
 * Adds the blocks that the CAR at `path` lacks. Returns false, and leaves the
 * file as it is, if it lacks none, does not start with `root` or is no such CAR.
 */
export async function completeCar(
  path: string,
  root: string,
  pieces: Pieces,
): Promise<boolean> {
  const file = await open(path, "r+").catch((error) => {
    if (error.code === "ENOENT") return null;
    throw error;
  });
  if (!file) return false;
  try {
    const have = new Set<string>();
    // How far below the root each missing block is.
    const missing = new Map([[root, 0]]);
    let end = 0;
    const take = (block: Block) => {
      const depth = missing.get(block.cid);
      if (depth === undefined) return false;
      const links = linksOf(block);
      missing.delete(block.cid);
      have.add(block.cid);
      for (const link of links)
        if (!have.has(link) && !missing.has(link)) missing.set(link, depth + 1);
      return true;
    };
    const add = async (block: Block) => {
      if (!take(block)) return false;
      await pieces.room(end + block.section.length);
      for (let done = 0; done < block.section.length;) {
        const left = block.section.subarray(done);
        done += (await file.write(left, 0, left.length, end + done))
          .bytesWritten;
      }
      end += block.section.length;
      return true;
    };

    try {
      // Not from `file`: the end of the stream would close it.
      const source = createReadStream(path, { highWaterMark: 1024 * 1024 });
      for await (const block of readBlocks(source)) {
        if (!take(block) && !have.has(block.cid)) return false;
        end = block.start + block.section.length;
      }
    } catch (error) {
      if (error instanceof Unsupported) return false;
      if (!(error instanceof BrokenOff)) throw error;
    }
    if (!end || !missing.size) return false;
    pieces.onStart?.(end);
    await file.truncate(end);

    let failures = 0;
    while (missing.size) {
      // First the rest of a record, then the records next to it, then the other
      // parts of the county. So the file keeps the order of a gateway.
      const depth = Math.max(...new Set(missing.values()));
      const next = [...missing]
        .filter(([, d]) => d === depth)
        .slice(0, depth > 1 ? PARALLEL : 1)
        .map(([cid]) => cid);
      let progress = false;
      let failure: unknown = new Error(`No block of ${next[0]} arrived`);
      if (depth > 1) {
        const fetched = await Promise.all(
          next.map(async (cid) => {
            const blocks: Block[] = [];
            try {
              const source = await pieces.fetch(cid, "record");
              for await (const block of readBlocks(source)) blocks.push(block);
            } catch (error) {
              failure = error;
            }
            return blocks;
          }),
        );
        for (const block of fetched.flat())
          if (await add(block)) progress = true;
      } else {
        // Too large to hold in memory.
        let local: unknown;
        try {
          const source = await pieces.fetch(next[0], "part");
          for await (const block of readBlocks(source))
            if (
              await add(block).catch((error) => Promise.reject((local = error)))
            )
              progress = true;
        } catch (error) {
          if (error === local) throw error;
          failure = error;
        }
      }
      // One that does not come must not hold up the others.
      for (const cid of next) if (missing.delete(cid)) missing.set(cid, depth);
      if (progress) failures = 0;
      else if (++failures === MAX_FAILURES) throw failure;
      else
        await sleep(
          Math.min(MAX_WAIT_MS, (pieces.retryMs ?? 1000) * 2 ** (failures - 1)),
        );
    }
    return true;
  } finally {
    await file.close();
  }
}
