import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import {
  requireBaseline,
  type RequireBaselineOptions,
} from "../src/car-cache.ts";
import type { Cli } from "../src/mortgage-publish.ts";

const varint = (value: number): Buffer =>
  value < 128
    ? Buffer.from([value])
    : Buffer.concat([Buffer.from([(value % 128) | 128]), varint(value >>> 7)]);

function base32(bytes: Buffer) {
  const bits = [...bytes].map((b) => b.toString(2).padStart(8, "0")).join("");
  return (
    "b" +
    (bits.match(/.{1,5}/g) ?? [])
      .map(
        (five) =>
          "abcdefghijklmnopqrstuvwxyz234567"[parseInt(five.padEnd(5, "0"), 2)],
      )
      .join("")
  );
}

type Node = { cid: string; bytes: Buffer; data: Buffer; children: Node[] };

function node(codec: number, data: Buffer, children: Node[] = []): Node {
  const digest = createHash("sha256").update(data).digest();
  const bytes = Buffer.concat([
    Buffer.from([1]),
    varint(codec),
    Buffer.from([0x12, 32]),
    digest,
  ]);
  return { cid: base32(bytes), bytes, data, children };
}

const raw = (text: string) => node(0x55, Buffer.from(text));
const json = (value: unknown, children: Node[]) =>
  node(0x129, Buffer.from(JSON.stringify(value)), children);
const link = ({ cid }: Node) => ({ "/": cid });
const field = (tag: number, bytes: Buffer) =>
  Buffer.concat([Buffer.from([tag]), varint(bytes.length), bytes]);
// A file in several blocks: each PBLink has a hash, a name and a size.
const pages = (children: Node[]) =>
  node(
    0x70,
    Buffer.concat([
      ...children.map((child) =>
        field(
          0x12,
          Buffer.concat([
            field(0x0a, child.bytes),
            field(0x12, Buffer.alloc(0)),
            Buffer.from([0x18]),
            varint(child.data.length),
          ]),
        ),
      ),
      field(0x0a, Buffer.from([8, 2])),
    ]),
    children,
  );

/** What `?format=car` answers: a block, then all below it, each one once. */
function carOf(root: Node): Buffer {
  const seen = new Set<string>();
  const parts = [
    Buffer.concat([Buffer.from("roots"), root.bytes]),
    ...(function* walk(at: Node): Generator<Buffer> {
      if (seen.has(at.cid)) return;
      seen.add(at.cid);
      yield Buffer.concat([at.bytes, at.data]);
      for (const child of at.children) yield* walk(child);
    })(root),
  ];
  return Buffer.concat(parts.flatMap((part) => [varint(part.length), part]));
}

// Three parts with six records. Each has a document of three blocks, and a
// page of the county's list that the records of a part share.
const parts = [0, 1, 2].map((p) => {
  const list = raw(`list ${p}`);
  const records = [0, 1, 2, 3, 4, 5].map((r) => {
    const document = pages(
      [0, 1, 2].map((b) => raw(`document ${p} ${r} ${b} `.repeat(20))),
    );
    return json(
      { entities: { a: { content: link(document) }, b: [link(list)] } },
      [document, list],
    );
  });
  return json({ groups: records.map(link) }, records);
});
const county = json({ shards: parts.map(link), version: 2 }, parts);
const whole = carOf(county);
const nodes = new Map<string, Node>();
(function add(at: Node) {
  nodes.set(at.cid, at);
  at.children.forEach(add);
})(county);

type Answer = (cid: string, car: Buffer, call: number) => Response | Buffer;

async function download(
  t: TestContext,
  answer: Answer,
  options: RequireBaselineOptions = {},
  gateway: string | null = "https://gateway.example",
) {
  const work = await mkdtemp(join(tmpdir(), "car-pieces-"));
  t.after(() => rm(work, { recursive: true, force: true }));
  t.mock.method(console, "warn", () => {});
  const asked: string[] = [];
  const cli: Cli = async (args) => {
    const found = blocks(await readFile(args[1]));
    const valid = found.join() === allBlocks.join();
    return { ok: valid, report: { valid, root: county.cid } };
  };
  const send: typeof fetch = async (input) => {
    const url = new URL(String(input));
    assert.equal(url.search, "?format=car");
    const cid = url.pathname.replace("/ipfs/", "");
    asked.push(cid);
    const calls = asked.filter((one) => one === cid).length;
    const got = answer(cid, carOf(nodes.get(cid)!), calls);
    return got instanceof Response ? got : new Response(new Uint8Array(got));
  };
  const result = await requireBaseline(
    work,
    county.cid,
    cli,
    gateway ?? undefined,
    {
      fetch: send,
      retryMs: 0,
      ...options,
    },
  ).then(
    async (path) => ({ bytes: await readFile(path), error: undefined }),
    (error: Error) => ({ bytes: undefined, error }),
  );
  return { ...result, asked, files: await readdir(join(work, "cars")) };
}

/** Sends this much and then loses the connection. */
const lost = (car: Buffer, bytes: number) => {
  let sent = false;
  return new Response(
    new ReadableStream(
      {
        pull(controller) {
          if (sent) return controller.error(new Error("terminated"));
          sent = true;
          controller.enqueue(new Uint8Array(car.subarray(0, bytes)));
        },
      },
      { highWaterMark: 0 },
    ),
  );
};

/** The blocks of a CAR, in any order. */
function blocks(car: Buffer) {
  const found: string[] = [];
  for (let at = 0; at < car.length;) {
    let length = 0;
    for (let shift = 0; ; shift += 7) {
      const byte = car[at++];
      length += (byte & 127) * 2 ** shift;
      if (!(byte >= 128)) break;
    }
    found.push(car.toString("latin1", at, (at += length)));
  }
  return found.sort();
}
const allBlocks = blocks(whole);

test("a download that breaks off anywhere goes on with only what is missing", async (t) => {
  // The first block has to be there, or nothing is known about the rest.
  const first = 1 + whole[0] + 2 + county.bytes.length + county.data.length;
  for (let at = first; at < whole.length; at += 149)
    for (const cut of [
      (car: Buffer) => car.subarray(0, at),
      (car: Buffer) => lost(car, at),
    ]) {
      const { bytes, asked, files, error } = await download(t, (cid, car) =>
        cid === county.cid ? cut(car) : car,
      );
      assert.ok(bytes?.equals(whole), `cut at ${at}: ${error}`);
      assert.equal(asked.filter((cid) => cid === county.cid).length, 1);
      const sent = asked
        .slice(1)
        .reduce((sum, cid) => sum + carOf(nodes.get(cid)!).length, 0);
      // The shared page comes again with every record that has it.
      assert.ok(sent < whole.length - at + 18 * 100 + 500, `cut at ${at}`);
      assert.deepEqual(files, [`${county.cid}.car`]);
    }
});

test("a part that breaks off, fails or comes late is asked for again", async (t) => {
  const { bytes, asked, error } = await download(t, (cid, car, call) => {
    if (cid === county.cid) return car.subarray(0, 1200);
    if (call === 1) return new Response("slow down", { status: 429 });
    if (call === 2) return lost(car, Math.ceil(car.length / 2));
    return car;
  });
  assert.ok(bytes, String(error));
  // Also a whole part of the county, whose records then came one by one.
  assert.equal(asked.filter((cid) => cid === parts[2].cid).length, 2);
});

test("a damaged block is fetched again, from the download or a part", async (t) => {
  const damage = (car: Buffer, { data }: Node) => {
    const copy = Buffer.from(car);
    const at = copy.indexOf(data);
    if (at >= 0) copy[at + 5] ^= 1;
    return copy;
  };
  const one = parts[0].children[1].children[0].children[1];
  const other = parts[2].children[3].children[0].children[0];
  const { bytes, error, asked } = await download(t, (cid, car, call) =>
    call === 1 ? damage(damage(car, one), other) : car,
  );
  assert.ok(bytes, String(error));
  assert.equal(asked.filter((cid) => cid === county.cid).length, 1);
});

test("records that do not come do not hold up the others", async (t) => {
  const records = parts[2].children.map(({ cid }) => cid);
  const { bytes, asked } = await download(t, (cid, car, call) => {
    if (cid === county.cid) return car.subarray(0, car.indexOf(parts[2].data));
    // The part itself arrives, but none of its records.
    if (cid === parts[2].cid)
      return car.subarray(0, car.indexOf(parts[2].children[0].data) - 38);
    return records.indexOf(cid) < 4 && call === 1
      ? new Response("busy", { status: 503 })
      : car;
  });
  assert.ok(bytes);
  // Four at a time, and the last two before the first ones again.
  assert.deepEqual(asked.slice(2, 8), records);
});

test("a block that no gateway has fails the download and names it", async (t) => {
  const gone = parts[1].children[2].children[0].children[1];
  const { error, asked, files } = await download(
    t,
    (cid, car) => {
      if (cid === gone.cid) return new Response("", { status: 504 });
      const at = car.indexOf(gone.bytes.subarray(4) /* its hash */);
      const block = car.indexOf(gone.data);
      return at < 0 || block < 0 ? car : car.subarray(0, block - 38);
    },
    {},
    null,
  );
  assert.match(String(error), /ipfs\.filebase\.io: .*HTTP 504.*ipfs\.io: /);
  assert.match(String(error), new RegExp(gone.cid));
  // Everything else came, so little is asked for in vain.
  assert.ok(asked.length < 60, String(asked.length));
  assert.deepEqual(files, []);
});

test("a whole CAR that is refused is not fetched in parts", async (t) => {
  const { error, asked } = await download(t, (_cid, car) =>
    Buffer.concat([car, Buffer.from(carOf(raw("more"))).subarray(42)]),
  );
  assert.match(String(error), /CAR validation failed/);
  assert.deepEqual(asked, [county.cid]);
});

test("the parts stop at the size and free space that the download has to keep", async (t) => {
  const cut = (cid: string, car: Buffer) =>
    cid === county.cid ? car.subarray(0, 1200) : car;
  const big = await download(t, cut, { maxBytes: whole.length - 100 });
  assert.match(String(big.error), /max size limit/);
  assert.deepEqual(big.files, []);
});
