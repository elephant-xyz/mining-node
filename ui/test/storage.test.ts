import { NodeServices } from "@effect/platform-node";
import { Effect, Fiber, Layer, Stream } from "effect";
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import {
  linkSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { deflateRawSync, gzipSync } from "node:zlib";
import type { Storage, StoragePart } from "../shared/contract.ts";
import { addUp, limitsOf, storage } from "../server/collect/storage.ts";
import { Env } from "../server/env.ts";
import { Fleet } from "../server/fleet.ts";
import { History, HOUR, openHistory } from "../server/history.ts";
import { Live } from "../server/live.ts";
import { Restate } from "../server/restate.ts";

/** A ZIP with the fields a reader needs, and nothing else. */
function zip(files: Record<string, string | Buffer>) {
  const bodies: Buffer[] = [];
  const list: Buffer[] = [];
  let at = 0;
  for (const [name, content] of Object.entries(files)) {
    const body = deflateRawSync(content);
    const local = Buffer.alloc(30);
    local.writeUInt32LE(0x04034b50, 0);
    local.writeUInt16LE(8, 8);
    local.writeUInt16LE(name.length, 26);
    const entry = Buffer.alloc(46);
    entry.writeUInt32LE(0x02014b50, 0);
    entry.writeUInt32LE(body.length, 20);
    entry.writeUInt16LE(name.length, 28);
    entry.writeUInt32LE(at, 42);
    bodies.push(local, Buffer.from(name), body);
    list.push(entry, Buffer.from(name));
    at += local.length + name.length + body.length;
  }
  const directory = Buffer.concat(list);
  const end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50, 0);
  end.writeUInt32LE(directory.length, 12);
  end.writeUInt32LE(at, 16);
  return Buffer.concat([...bodies, directory, end]);
}

test("shows what takes the space, again after a restart", async (t) => {
  const root = mkdtempSync(join(tmpdir(), "storage-test-"));
  const home = process.env.HOME;
  process.env.HOME = root;
  t.after(() => {
    process.env.HOME = home;
    rmSync(root, { recursive: true, force: true });
  });
  const put = (path: string, content: string | Buffer) => {
    mkdirSync(dirname(join(root, path)), { recursive: true });
    writeFileSync(join(root, path), content, { flush: true });
  };
  const store = "data/shared-storage/artifacts/v1/12105";
  const noise = Buffer.alloc(30_000, "x").toString();
  put(
    "config.applied.json",
    JSON.stringify({
      nodeId: "test",
      storage: {
        provider: "filesystem",
        root: join(root, "data/shared-storage"),
      },
      counties: {
        "polk-mortgage": { state: "FL", fips: "12105" },
        polk: {
          state: "FL",
          fips: "12105",
          enabled: true,
          dataGroups: ["Tax"],
        },
      },
    }),
  );
  // The same source under two versions of the settings.
  for (const [version, record] of ["a1", "a2", "b1"].entries())
    put(
      `${store}/${version === 2 ? "bbb" : "aaa"}/sources/clerk/${record}.zip`,
      zip({ "captures/document.pdf": noise + version, "captures.json": "{}" }),
    );
  put(
    `${store}/aaa/transforms/deeds/mortgage/a1.zip`,
    zip({
      "data/deed_1.json": "{}",
      "data/source_document_document.tar.gz": gzipSync(
        Buffer.concat([
          Buffer.from("document.pdf"),
          Buffer.alloc(500),
          randomBytes(20_000),
        ]),
      ),
    }),
  );
  put("data/publish-shared/12105/tax/catalog.sqlite", noise);
  put("data/publish-shared/12105/tax/out/polk-tax.car", noise.repeat(10));
  mkdirSync(join(root, "data/publish-shared/12105/tax/cars"));
  linkSync(
    join(root, "data/publish-shared/12105/tax/out/polk-tax.car"),
    join(root, "data/publish-shared/12105/tax/cars/bagu.car"),
  );
  put("data/publish-shared/12105/tax/cars/bagc.0f.car.zst", "packed");
  put("data/publish-shared/12105/tax/cars/.tmp-1.car.zst", "part");
  put(
    "data/prepare/polk-mortgage/mortgage/2026-01-02/prepared/1.zip",
    zip({ "page.html": noise }),
  );
  put("data/counties/12105.sqlite", noise);
  for (const version of ["a", "b"])
    put(`.elephant-cli/cli-configurations/${version}/script.js`, noise);

  const base = Layer.mergeAll(Live.layer, History.layer, Fleet.layer).pipe(
    Layer.provideMerge(Restate.layer),
    Layer.provideMerge(
      Layer.succeed(Env, {
        root,
        config: join(root, "config.yaml"),
        data: join(root, "data"),
        own: join(root, "dashboard"),
        admin: "http://127.0.0.1:1",
        ingress: "http://127.0.0.1:1",
        workerPort: 1,
        port: 1,
        publicPort: 0,
        tlsPort: 0,
        readOnly: true,
        version: "test",
      }),
    ),
    Layer.provideMerge(NodeServices.layer),
  );
  /** What a viewer sees once a condition holds. */
  const watch = (enough: (parts: StoragePart[]) => boolean) =>
    Effect.gen(function* () {
      const live = yield* Live;
      const viewer = yield* Effect.forkChild(
        Stream.runDrain(live.events(true)),
      );
      const now = () => {
        const { parts = {}, ...rest } = live.get("storage") ?? {};
        return { ...(rest as Storage), parts: Object.values(parts) };
      };
      while (!enough(now().parts)) yield* Effect.sleep("50 millis");
      yield* Fiber.interrupt(viewer);
      return now();
    }).pipe(
      Effect.provide(storage.pipe(Layer.provideMerge(base))),
      Effect.timeout("30 seconds"),
      Effect.runPromise,
    );
  const has = (what: string) => (parts: StoragePart[]) =>
    parts.some((part) => part.what === what);

  const seen = await watch(
    (parts) =>
      has("Older downloads")(parts) && has("Transformed records")(parts),
  );
  // Every version is read and remembered alone, and shown as one.
  const scripts = seen.parts.filter(({ part }) => part === ".elephant-cli");
  assert.deepEqual(
    scripts.map(({ files }) => files),
    [2],
  );
  const brief = seen.parts
    .filter(
      ({ what }) => what !== "Not measured" && what !== "Releases and tools",
    )
    .map(({ stage, what, county, part, kind, files }) =>
      [stage, what, county, part, kind, files].join(" "),
    )
    .toSorted();
  assert.deepEqual(brief, [
    "prepare Downloads polk clerk PDF 3",
    "prepare Older downloads polk mortgage HTML 1",
    "system County databases polk  Database 1",
    // The document inside a .tar.gz inside the ZIP.
    "transform Transformed records polk mortgage PDF 1",
    // Two names of one file, and one that the node has compressed.
    "upload Built files polk tax CAR 2",
    "upload Publisher catalogs polk tax Database 1",
    "upload Work in progress polk tax CAR 1",
  ]);
  const car = seen.parts.find(({ what }) => what === "Built files")!;
  assert.equal(car.bytes >= 300_000 && car.bytes < 320_000, true);
  assert.equal(car.estimated, false);
  assert.equal(
    seen.parts.find(({ what }) => what === "Downloads")!.estimated,
    true,
  );
  // Everything together is what the disk has in use; the page gets free space
  // in steps of 0.1 GB.
  const used = seen.parts.reduce((sum, { bytes }) => sum + bytes, 0);
  assert.ok(Math.abs(seen.disk.total - used - seen.disk.free) <= 50e6);
  assert.equal(seen.disk.free % 100e6, 0);
  assert.ok(Math.abs(Date.now() - seen.measuredAt) < 60_000);
  assert.equal(seen.unmeasured, 0);

  // The old folders are not read again within a day, only remembered.
  const older = (s: { parts: StoragePart[] }) =>
    s.parts.find(({ what }) => what === "Older downloads");
  assert.deepEqual(older(await watch(has("County databases"))), older(seen));

  const remembered = openHistory(join(root, "dashboard/history.sqlite"));
  const { series } = remembered.ask({
    metrics: ["storage"],
    by: "part",
    county: "polk",
    from: Date.now() - HOUR,
    to: Date.now(),
  });
  remembered.close();
  assert.equal(
    series.find(({ key }) => key === "Built files")!.values.at(-1),
    car.bytes,
  );
});

test("adds the versions of one source up and never goes below nothing", () => {
  const one: StoragePart = {
    stage: "prepare",
    what: "Downloads",
    county: "polk",
    part: "clerk",
    kind: "PDF",
    bytes: 100,
    files: 1,
    estimated: true,
  };
  // Two halves of files with two names are one.
  const half = { ...one, bytes: 24.5, files: 0.5, estimated: false };
  assert.deepEqual(Object.values(addUp([one, half, half], 120)), [
    { ...one, bytes: 149, files: 2 },
  ]);
});

test("uses the node's own limits when nothing is set", () => {
  const off = { lowAt: null, stopAt: null };
  for (const garbageCollection of [
    { enabled: false },
    { diskPressure: { enabled: false } },
  ])
    assert.deepEqual(limitsOf({ nodeId: "test", garbageCollection }), off);
  assert.deepEqual(limitsOf({ nodeId: "test" }), {
    lowAt: 100e9,
    stopAt: 10e9,
  });
});
