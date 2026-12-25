// Takes new releases of the dashboard, when the supervisor runs this server.
// It is the node's supervisor: it starts the release we name, waits for its
// "healthy", and goes back to this one when that does not come.
import { Effect, Layer, Schedule } from "effect";
import { statSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { stageDashboard } from "../../src/dashboard.ts";
import { Env } from "./env.ts";
import { Live } from "./live.ts";

const EVERY = 900_000;

/** Provide the whole server to it: only a server that started is healthy. */
export const update = Layer.effectDiscard(
  Effect.gen(function* () {
    const directory = process.env.MINING_RELEASES;
    if (!process.send || !directory) return;
    const { version } = yield* Env;
    const live = yield* Live;
    process.send("healthy");

    // Survives restarts, so that a server that keeps crashing neither uses up
    // the requests GitHub allows this address nor stops looking for its fix.
    const checked = join(directory, "checked");
    const last = statSync(checked, { throwIfNoEntry: false })?.mtimeMs ?? 0;
    const check = Effect.gen(function* () {
      yield* Effect.try(() => writeFileSync(checked, ""));
      const next = yield* Effect.tryPromise(() =>
        stageDashboard(directory, version),
      );
      // A restart ends the sharing, which ends by itself within a day.
      const sharing = live.get("share");
      if (next && (!sharing || sharing.state === "off"))
        process.send?.({ upgrade: next });
    });
    yield* check.pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("Looking for a new dashboard failed", cause),
      ),
      Effect.repeat(Schedule.spaced(EVERY)),
      Effect.delay(Math.min(EVERY, Math.max(0, last + EVERY - Date.now()))),
      Effect.forkScoped,
    );
  }),
);
