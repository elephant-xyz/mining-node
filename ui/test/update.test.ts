import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { Effect, Layer } from "effect";
import { Env } from "../server/env.ts";
import { Live } from "../server/live.ts";
import { update } from "../server/update.ts";

/** Runs the updater of 0.1.4 under a supervisor that only listens. */
async function supervised(t: TestContext, body: string, sharing = false) {
  const directory = mkdtempSync(join(tmpdir(), "ui-releases-"));
  mkdirSync(join(directory, "0.1.5"));
  const { send } = process;
  const said: unknown[] = [];
  process.send = (message: unknown) => said.push(message) > 0;
  process.env.MINING_RELEASES = directory;
  t.after(() => {
    process.send = send;
    delete process.env.MINING_RELEASES;
    rmSync(directory, { recursive: true, force: true });
  });
  const fetch = t.mock.method(
    globalThis,
    "fetch",
    async () => new Response(body),
  );
  const env = Layer.succeed(Env, { version: "0.1.4" } as Env["Service"]);
  const live = Layer.effectDiscard(
    Effect.gen(function* () {
      if (sharing) yield* (yield* Live).set("share", { state: "starting" });
    }),
  ).pipe(Layer.provideMerge(Live.layer));
  const run = () =>
    Effect.runPromise(
      Effect.scoped(
        Layer.build(update.pipe(Layer.provide([env, live]))).pipe(
          Effect.andThen(Effect.sleep(500)),
        ),
      ),
    );
  await run();
  return { said, run, fetch, directory };
}

test("a started server says so, then asks for the newer release once per 15 minutes", async (t) => {
  const { said, run, fetch, directory } = await supervised(
    t,
    '[{"ref":"refs/tags/ui-v0.1.5"}]',
  );
  assert.deepEqual(said, ["healthy", { upgrade: "0.1.5" }]);
  assert.ok(statSync(join(directory, "checked")).isFile());
  // A crash right after the check must not cost another request.
  await run();
  assert.deepEqual(said.slice(2), ["healthy"]);
  assert.equal(fetch.mock.callCount(), 1);
});

test("a new release waits until the dashboard is no longer shared", async (t) => {
  const { said } = await supervised(t, '[{"ref":"refs/tags/ui-v0.1.5"}]', true);
  assert.deepEqual(said, ["healthy"]);
});

test("an answer that is not a release list changes nothing", async (t) => {
  const { said } = await supervised(t, "<html>");
  assert.deepEqual(said, ["healthy"]);
});
