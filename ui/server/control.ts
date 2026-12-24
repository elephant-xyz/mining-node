// Commands to the mining node: start, stop and apply.
import { Context, Effect, Layer, Semaphore } from "effect";
import { Refused } from "./api.ts";
import type { CountyCommand } from "../shared/requests.ts";
import { Fleet } from "./fleet.ts";
import { Restate } from "./restate.ts";

/** What NodeSettings answers. */
export type SettingsStatus = {
  shared: string;
  counties: Record<
    string,
    { state: "running" | "stopped" | "never started"; file: string }
  >;
};

export class Control extends Context.Service<
  Control,
  {
    /**
     * One change at a time, in the files and in the node: a command reads the
     * files, so it must not see half of a change to them.
     */
    alone<A, E, R>(work: Effect.Effect<A, E, R>): Effect.Effect<A, E, R>;
    /** Fails when the node does not listen. */
    readonly awake: Effect.Effect<void, Refused>;
    readonly status: Effect.Effect<SettingsStatus, Refused>;
    /** Named counties change together or not at all. */
    command(
      action: CountyCommand["action"],
      counties: readonly string[],
    ): Effect.Effect<SettingsStatus, Refused>;
  }
>()("dashboard/Control") {
  static readonly layer = Layer.effect(
    Control,
    Effect.gen(function* () {
      const restate = yield* Restate;
      const fleet = yield* Fleet;
      // Restate would keep a command and run it whenever the node returns.
      const awake = Effect.flatMap(restate.nodeUp, (up) =>
        up
          ? Effect.void
          : Effect.fail(
              new Refused({
                status: 503,
                message: "The mining node is not running, so nothing was sent.",
              }),
            ),
      );
      const ask = Effect.fnUntraced(
        function* (handler: string, body?: readonly string[]) {
          yield* awake;
          const { nodeId } = (yield* fleet.settings).shared;
          // Interruptible, so the timeout works inside a protected change.
          return yield* Effect.interruptible(
            restate.call<SettingsStatus>(
              `NodeSettings/${nodeId}/${handler}`,
              body,
              90_000,
            ),
          ).pipe(
            Effect.timeoutOrElse({
              duration: "60 seconds",
              orElse: () =>
                Effect.fail(
                  new Refused({
                    status: 504,
                    pending: true,
                    message:
                      "The node has not answered yet. The command is not lost: look at the county's state before you send it again.",
                  }),
                ),
            }),
          );
        },
        Effect.catchTag("FleetError", ({ message }) =>
          Effect.fail(new Refused({ status: 503, message })),
        ),
        Effect.catchTag("RestateError", ({ status, message }) =>
          Effect.fail(
            new Refused({
              // Only a 4xx says for certain that nothing has changed.
              status: status && status >= 400 && status < 500 ? status : 502,
              message,
            }),
          ),
        ),
      );
      const { withPermit: alone } = yield* Semaphore.make(1);
      return Control.of({ alone, awake, status: ask("status"), command: ask });
    }),
  );
}
