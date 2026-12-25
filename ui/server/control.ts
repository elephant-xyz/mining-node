// Commands to the mining node: start, stop and apply.
import { Context, Effect, Fiber, Layer, Semaphore } from "effect";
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
     * files, so it must not see half of a change to them, nor a later one.
     * Whoever asked waits a minute at most; the work goes on to its end.
     */
    alone<A, E, R>(
      work: Effect.Effect<A, E, R>,
    ): Effect.Effect<A, E | Refused, R>;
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
          // Interruptible, so the dashboard can stop inside a protected change.
          return yield* Effect.interruptible(
            restate.call<SettingsStatus>(
              `NodeSettings/${nodeId}/${handler}`,
              body,
              600_000,
            ),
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
      // Its answer may get lost, or somebody else has sent it. Only Restate
      // knows whether a command is still going to read the files.
      let lost = false;
      const settled = Effect.gen(function* () {
        const open = yield* restate.query(
          "SELECT id FROM sys_invocation_status WHERE target_service_name = 'NodeSettings' AND target_handler_name IN ('start', 'stop', 'apply') AND status != 'completed' LIMIT 1",
        );
        if (open.length)
          return yield* new Refused({
            status: 409,
            message:
              "The node still works on an earlier command. Try again when it is done.",
          });
        lost = false;
      }).pipe(
        Effect.catchTag("RestateError", () =>
          lost
            ? Effect.fail(
                new Refused({
                  status: 503,
                  message:
                    "An earlier command got no answer and may still run, so nothing was changed. Try again when Restate answers.",
                }),
              )
            : Effect.void,
        ),
      );
      const command = (
        action: CountyCommand["action"],
        counties: readonly string[],
      ) =>
        ask(action, counties).pipe(
          Effect.tapError(({ status }) =>
            Effect.sync(() => (lost ||= status >= 500)),
          ),
        );
      const { withPermit } = yield* Semaphore.make(1);
      const scope = yield* Effect.scope;
      const alone = <A, E, R>(work: Effect.Effect<A, E, R>) =>
        Effect.gen(function* () {
          const fiber = yield* Effect.forkIn(
            withPermit(Effect.andThen(settled, work)),
            scope,
          );
          return yield* Effect.interruptible(Fiber.join(fiber)).pipe(
            Effect.timeoutOrElse({
              duration: "60 seconds",
              orElse: () =>
                Effect.fail(
                  new Refused({
                    status: 504,
                    pending: true,
                    message:
                      "The node has not answered yet. The change is not lost: look at the county's state before you repeat it.",
                  }),
                ),
            }),
          );
        });
      return Control.of({ alone, awake, status: ask("status"), command });
    }),
  );
}
