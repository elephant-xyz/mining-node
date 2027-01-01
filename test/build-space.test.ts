import assert from "node:assert/strict";
import { chmod, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import {
  buildInputBytes,
  type PublicationStorage,
} from "../src/build-space.ts";
import { availableBytesAt } from "../src/disk-pressure.ts";
import {
  Blocked,
  elephantCli,
  keepFree,
  stepTimeoutMs,
} from "../src/mortgage-publish.ts";
import { NO_ROOM, noRoom, tmpRoot } from "./shared-input-harness.ts";

/** An executable that answers like elephant-cli and logs each call. */
async function binary(
  t: TestContext,
  body: string,
  storage: PublicationStorage = {},
) {
  const root = await tmpRoot(t, "build-space-");
  const path = join(root, "elephant-cli");
  const log = join(root, "calls");
  await writeFile(path, `#!/bin/sh\necho "$*" >> '${log}'\n${body}\n`);
  await chmod(path, 0o755);
  return {
    cli: keepFree(elephantCli(path), { reserveGB: 2.5, ...storage }),
    calls: async () => (await readFile(log, "utf8")).trim().split("\n"),
  };
}

test("only the commands that write a build get the reserve, and the CAR is compressed", async (t) => {
  const { cli, calls } = await binary(t, `echo '{"ok":true}'`);
  for (const args of [
    ["hash", "group", "--output-car", "a.car"],
    ["validate", "a.car"],
    ["export-tables", "a.car", "--output", "tables"],
  ])
    assert.deepEqual(await cli(args), { ok: true, report: { ok: true } });
  assert.deepEqual(await calls(), [
    "--json hash group --output-car a.car --compress-car --keep-free 2500000000",
    "--json validate a.car",
    "--json export-tables a.car --output tables --keep-free 2500000000",
  ]);
});

test("a build the CLI refuses for lack of space waits for the next schedule and names both numbers", async (t) => {
  for (const [needed_bytes, message] of [
    [90e9, NO_ROOM],
    // It can run short while it writes, against no estimate.
    [undefined, NO_ROOM.replace(", 90.0 GB needed", "")],
  ] as const) {
    const report = JSON.stringify({ ...noRoom.report, needed_bytes });
    const { cli, calls } = await binary(t, `echo '${report}'; exit 2`);
    await assert.rejects(
      cli(["hash", "group"]),
      (e) => e instanceof Blocked && e.message === message,
    );
    assert.equal((await calls()).length, 1);
  }
});

test("a CLI from before --compress-car writes the CAR as before", async (t) => {
  const { cli, calls } = await binary(
    t,
    `case "$*" in *--compress-car*)
      echo "error: unexpected argument '--compress-car' found" >&2
      exit 2;;
    esac
    echo '{"ok":true}'`,
  );
  await cli(["hash", "group"]);
  assert.equal(
    (await calls()).at(-1),
    "--json hash group --keep-free 2500000000",
  );
});

test("packCars: false leaves CARs uncompressed", async (t) => {
  const { cli, calls } = await binary(t, `echo '{"ok":true}'`, {
    packCars: false,
  });
  await cli(["hash", "group"]);
  assert.deepEqual(await calls(), ["--json hash group --keep-free 2500000000"]);
});

test("a CLI from before --keep-free still finishes the build it is pinned to", async (t) => {
  // What elephant-cli 2.17.1 prints.
  const { cli, calls } = await binary(
    t,
    `case "$*" in
    *--compress-car*)
      echo "error: unexpected argument '--compress-car' found" >&2
      exit 2;;
    *--keep-free*)
      echo '{"error":"unexpected argument '"'--keep-free'"' found"}'
      echo "error: unexpected argument '--keep-free' found" >&2
      exit 2;;
    esac
    echo '{"ok":true}'`,
  );
  assert.deepEqual(await cli(["hash", "group"]), {
    ok: true,
    report: { ok: true },
  });
  assert.equal((await calls()).at(-1), "--json hash group");
});

test("any other failure of the CLI is not run again", async (t) => {
  const { cli, calls } = await binary(t, `echo "disk error" >&2; exit 2`);
  await assert.rejects(cli(["hash", "group"]), /could not run: disk error/);
  assert.equal((await calls()).length, 1);
});

test("a cancelled attempt starts no build, also not without an option", async () => {
  const attempt = new AbortController();
  let calls = 0;
  const cli = keepFree(
    async () => {
      calls++;
      attempt.abort();
      throw new Error("unexpected argument '--compress-car' found");
    },
    { signal: attempt.signal },
  );
  for (const _ of ["cancelled meanwhile", "cancelled before"])
    await assert.rejects(cli(["hash", "group"]), { name: "AbortError" });
  assert.equal(calls, 1);
});

test("a build takes new ZIPs for half of the free space above the reserve", async (t) => {
  const root = await tmpRoot(t, "build-input-");
  const free = await availableBytesAt(root);
  // Other programs use the disk too.
  const near = (bytes: number, expected: number) =>
    assert.ok(Math.abs(bytes - expected) < 1e9, `${bytes} for ${expected}`);
  near(await buildInputBytes(root, free - 40e9, undefined), 20e9);
  assert.equal(await buildInputBytes(root, free, undefined), 5e9);
  assert.equal(await buildInputBytes(root, free, 3), 3e9);
  assert.equal(await buildInputBytes(root, free, false), Infinity);
});

test("a command that reads a whole CAR may take longer than an hour", () => {
  const hours = (...args: string[]) => stepTimeoutMs(args) / 3_600_000;
  assert.equal(hours("hash", "--base-car", "a.car"), 6);
  assert.equal(hours("export-tables", "a.car"), 6);
  assert.equal(hours("validate", "a.car", "--output-csv", "a.csv"), 6);
  assert.equal(hours("validate", "a.car.zst"), 6);
  assert.equal(hours("validate", "a.zip"), 1);
  assert.equal(hours("validate"), 1);
  assert.equal(hours("transform", "--input-zip", "a.zip"), 1);
});
