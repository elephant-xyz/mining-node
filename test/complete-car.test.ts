import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  mkdtemp,
  readdir,
  readFile,
  rm,
  utimes,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { pruneCars, requireBaseline } from "../src/car-cache.ts";
import type { Cli } from "../src/mortgage-publish.ts";

// A small CAR as Atlas has them: an index in DAG-JSON over records in DAG-JSON,
// each with a source file in DAG-PB that is made of raw pieces.
const varint = (n: number) => {
  const out = [];
  for (; n > 127; n = Math.floor(n / 128)) out.push((n & 127) | 128);
  return Buffer.from([...out, n]);
};
const text = (cid: Buffer) => {
  const bits = [...cid].map((b) => b.toString(2).padStart(8, "0")).join("");
  return (
    "b" +
    (bits.match(/.{1,5}/g) ?? [])
      .map(
        (v) => "abcdefghijklmnopqrstuvwxyz234567"[+("0b" + v.padEnd(5, "0"))],
      )
      .join("")
  );
};
type Block = { cid: string; section: Buffer; children: Block[] };
function block(codec: number, data: Buffer, children: Block[] = []): Block {
  const cid = Buffer.concat([
    varint(1),
    varint(codec),
    Buffer.from([0x12, 32]),
    createHash("sha256").update(data).digest(),
  ]);
  const section = Buffer.concat([varint(cid.length + data.length), cid, data]);
  return { cid: text(cid), section, children };
}
const json = (value: object, children: Block[]) =>
  block(0x0129, Buffer.from(JSON.stringify(value)), children);
const file = (pieces: Block[]) =>
  block(
    0x70,
    Buffer.concat(
      pieces.map(({ section }) => {
        const cid = section.subarray(section.length - 200 - 36, -200);
        const link = Buffer.concat([Buffer.from([0x0a, cid.length]), cid]);
        return Buffer.concat([Buffer.from([0x12, link.length]), link]);
      }),
    ),
    pieces,
  );
const records = Array.from({ length: 12 }, (_, i) => {
  const source = file([
    block(0x55, Buffer.alloc(200, i + 1)),
    block(0x55, Buffer.alloc(200, i + 101)),
  ]);
  return json({ n: i, source: { "/": source.cid } }, [source]);
});
const root = json({ records: records.map((r) => ({ "/": r.cid })) }, records);
const all = (b: Block): Block[] => [b, ...b.children.flatMap(all)];
const byCid = new Map(all(root).map((b) => [b.cid, b]));
const header = Buffer.concat([varint(4), Buffer.from("head")]);
const car = (b: Block) =>
  Buffer.concat([header, ...all(b).map((v) => v.section)]);
const whole = car(root);
const NOTE = "[Gateway Error: CAR stream truncated, response is incomplete]";
const cut = (bytes: Buffer, at: number) =>
  Buffer.concat([bytes.subarray(0, at), Buffer.from(NOTE)]);

// Accepts a CAR that has exactly the blocks of the root, in any order.
const cli: Cli = async (args) => {
  const bytes = await readFile(args[1]);
  const size = [...byCid.values()].reduce(
    (n, b) => n + b.section.length,
    4 + 1,
  );
  const valid =
    bytes.length === size &&
    [...byCid.values()].every((b) => bytes.includes(b.section));
  return { ok: valid, report: { valid, root: valid ? root.cid : undefined } };
};

type Answer = (cid: string, nth: number) => Response | undefined;
async function setup(t: TestContext, answer: Answer) {
  const work = await mkdtemp(join(tmpdir(), "complete-car-"));
  t.after(() => rm(work, { recursive: true, force: true }));
  const asked: string[] = [];
  const send: typeof fetch = async (input) => {
    const cid = new URL(String(input)).pathname.split("/").pop()!;
    asked.push(cid);
    const nth = asked.filter((v) => v === cid).length;
    return (
      answer(cid, nth) ?? new Response(new Uint8Array(car(byCid.get(cid)!)))
    );
  };
  const run = (gateway?: string) =>
    requireBaseline(work, root.cid, cli, gateway, { fetch: send, waitMs: 5 });
  const files = () => readdir(join(work, "cars"));
  return { work, asked, run, files };
}
const bytes = (b: Buffer) => new Response(new Uint8Array(b));
const GATEWAY = "https://gateway.example";
const CAR = root.cid + ".car";
const PARTIAL = ".partial-" + CAR;

test("a CAR that the gateway cuts off is completed with only its missing parts", async (t) => {
  // In the middle of a block, and in the middle of a record.
  const { asked, run, files } = await setup(t, (cid) =>
    cid === root.cid ? bytes(cut(whole, whole.length - 900)) : undefined,
  );
  await run(GATEWAY);
  assert.deepEqual(await files(), [CAR]);
  assert.equal(asked.filter((cid) => cid === root.cid).length, 1);
  assert.ok(asked.length > 1 && asked.length < 6, String(asked.length));
});

test("parts that are cut off, damaged or refused are asked for again", async (t) => {
  const last = records.at(-1)!;
  const { asked, run, files } = await setup(t, (cid, nth) => {
    if (cid === root.cid) return bytes(cut(whole, whole.length / 2));
    if (cid === last.cid && nth === 1)
      return new Response("slow down", { status: 429 });
    if (cid === last.cid && nth === 2) {
      const damaged = car(last);
      damaged[header.length + 60] ^= 1;
      return bytes(damaged);
    }
    if (cid === last.cid) return bytes(cut(car(last), car(last).length - 100));
    return undefined;
  });
  await run(GATEWAY);
  assert.deepEqual(await files(), [CAR]);
  assert.equal(asked.filter((cid) => cid === last.cid).length, 3);
});

test("an attempt that fails keeps what it has, and the next one goes on from there", async (t) => {
  let down = true;
  const { asked, run, files } = await setup(t, (cid) => {
    if (cid === root.cid) return bytes(cut(whole, whole.length / 2));
    return down && cid !== records[8].cid
      ? new Response("no", { status: 504 })
      : undefined;
  });
  await assert.rejects(() => run(GATEWAY), /cut off and still lacks \d+ parts/);
  assert.deepEqual(await files(), [PARTIAL]);
  down = false;
  asked.length = 0;
  await run(GATEWAY);
  assert.deepEqual(await files(), [CAR]);
  assert.ok(!asked.includes(root.cid), "the good part is not loaded again");
  assert.ok(!asked.includes(records[8].cid));
});

test("a connection that breaks is completed, by the next gateway if needed", async (t) => {
  const { asked, run, files } = await setup(t, (cid, nth) => {
    if (cid !== root.cid)
      return nth <= 5 ? new Response("no", { status: 502 }) : undefined;
    let sent = false;
    return new Response(
      new ReadableStream({
        async pull(controller) {
          await sleep(20); // What came before is on the disk by then.
          if (sent) controller.error(new Error("socket closed"));
          else controller.enqueue(new Uint8Array(whole.subarray(0, 2000)));
          sent = true;
        },
      }),
    );
  });
  await run();
  assert.deepEqual(await files(), [CAR]);
  assert.equal(asked.filter((cid) => cid === root.cid).length, 1);
});

test("a complete CAR that fails the check, and what is no CAR, are not kept", async (t) => {
  for (const body of [
    Buffer.concat([whole, records[0].section]),
    Buffer.from("<html>"),
  ]) {
    const { asked, run, files } = await setup(t, () => bytes(body));
    await assert.rejects(() => run(GATEWAY), /validation failed/);
    assert.deepEqual(await files(), []);
    assert.equal(asked.length, 1);
  }
});

test("a limit of size or disk space stops the completion and frees the space", async (t) => {
  const half = whole.length / 2;
  const { work, asked, files } = await setup(t, () => undefined);
  const send: typeof fetch = async (input) => {
    const cid = new URL(String(input)).pathname.split("/").pop()!;
    asked.push(cid);
    return bytes(cid === root.cid ? cut(whole, half) : car(byCid.get(cid)!));
  };
  await assert.rejects(
    () =>
      requireBaseline(work, root.cid, cli, GATEWAY, {
        fetch: send,
        maxBytes: half + 100,
      }),
    /exceeds max size limit/,
  );
  assert.ok(asked.length < 5);
  assert.deepEqual(await files(), []);
});

test("a schema that fails stops the attempt, whichever gateway sent the CAR", async (t) => {
  const { work, asked, files } = await setup(t, () => undefined);
  const lexicon: Cli = async () => ({
    ok: false,
    report: {
      valid: false,
      root: root.cid,
      error_count: 1,
      errors: { lexicon: 1 },
    },
  });
  const send: typeof fetch = async () => (asked.push(root.cid), bytes(whole));
  await assert.rejects(
    () => requireBaseline(work, root.cid, lexicon, undefined, { fetch: send }),
    /lexicon validation failed/,
  );
  assert.equal(asked.length, 1);
  assert.deepEqual(await files(), []);
});

test("a partial download that nobody finishes is deleted after a week", async (t) => {
  const { work, run, files } = await setup(t, (cid) =>
    cid === root.cid
      ? bytes(cut(whole, whole.length / 2))
      : new Response("no", { status: 504 }),
  );
  await assert.rejects(() => run(GATEWAY));
  const now = Date.now();
  await pruneCars(work, new Set(), 0, now);
  assert.ok((await files()).includes(PARTIAL));
  const old = new Date(now - 8 * 86_400_000);
  await utimes(join(work, "cars", PARTIAL), old, old);
  await writeFile(join(work, "cars", "other.txt"), "");
  await pruneCars(work, new Set(), 0, now);
  assert.ok(!(await files()).includes(PARTIAL));
  assert.ok((await files()).includes("other.txt"));
});
