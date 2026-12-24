import assert from "node:assert/strict";
import { chmod, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { Blocked, elephantCli, keepFree } from "../src/mortgage-publish.ts";
import { tmpRoot } from "./shared-input-harness.ts";

/** An executable that answers like elephant-cli and logs each call. */
async function binary(t: TestContext, body: string) {
  const root = await tmpRoot(t, "build-space-");
  const path = join(root, "elephant-cli");
  const log = join(root, "calls");
  await writeFile(path, `#!/bin/sh\necho "$*" >> '${log}'\n${body}\n`);
  await chmod(path, 0o755);
  return {
    cli: keepFree(elephantCli(path), { reserveGB: 2.5 }),
    calls: async () => (await readFile(log, "utf8")).trim().split("\n"),
  };
}

test("only the commands that write a build get the reserve", async (t) => {
  const { cli, calls } = await binary(t, `echo '{"ok":true}'`);
  for (const args of [
    ["hash", "group", "--output-car", "a.car"],
    ["validate", "a.car"],
    ["export-tables", "a.car", "--output", "tables"],
  ])
    assert.deepEqual(await cli(args), { ok: true, report: { ok: true } });
  assert.deepEqual(await calls(), [
    "--json hash group --output-car a.car --keep-free 2500000000",
    "--json validate a.car",
    "--json export-tables a.car --output tables --keep-free 2500000000",
  ]);
});

test("a build the CLI refuses for lack of space waits for the next schedule and names both numbers", async (t) => {
  const refuse = async (report: object) => {
    const { cli, calls } = await binary(
      t,
      `echo '${JSON.stringify({ error: "the CAR does not fit", error_kind: "insufficient_disk_space", ...report })}'; exit 2`,
    );
    const error = await cli(["hash", "group"]).then(
      () => assert.fail("built"),
      (e: unknown) => e,
    );
    assert.ok(error instanceof Blocked);
    assert.equal((await calls()).length, 1);
    return error.message;
  };
  assert.equal(
    await refuse({ available_bytes: 45_600_000_000, needed_bytes: 9e10 }),
    "Insufficient disk space: 45.6 GB available, 90.0 GB needed. the CAR does not fit",
  );
  assert.equal(
    await refuse({ available_bytes: 45_600_000_000 }),
    "Insufficient disk space: 45.6 GB available. the CAR does not fit",
  );
});

test("a CLI from before --keep-free still finishes the build it is pinned to", async (t) => {
  // What elephant-cli 2.17.1 prints.
  const { cli, calls } = await binary(
    t,
    `case "$*" in *--keep-free*)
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
