// Questions to the node's Restate: SQL over its state, and handler calls.
import { Context, Effect, Layer, Schema } from "effect";
import { connect } from "node:net";
import { Env } from "./env.ts";

export class RestateError extends Schema.TaggedError<RestateError>()(
  "RestateError",
  { message: Schema.String, status: Schema.NullOr(Schema.Number) },
) {}

export class Restate extends Context.Service<
  Restate,
  {
    /** SQL over Restate's tables. Costs 0.2 to 1 second: ask rarely. */
    query<Row>(sql: string): Effect.Effect<Row[], RestateError>;
    /** Calls a handler. `null` as the key is for services without one. */
    call<Answer>(
      path: string,
      body?: unknown,
      timeoutMs?: number,
    ): Effect.Effect<Answer, RestateError>;
    /** Whether the mining node itself listens. */
    readonly nodeUp: Effect.Effect<boolean>;
  }
>()("dashboard/Restate") {
  static readonly layer = Layer.effect(
    Restate,
    Effect.gen(function* () {
      const env = yield* Env;
      const post = <A>(url: string, body: unknown, timeoutMs: number) =>
        Effect.tryPromise({
          try: async (signal) => {
            const response = await fetch(url, {
              method: "POST",
              headers: {
                accept: "application/json",
                ...(body === undefined
                  ? {}
                  : { "content-type": "application/json" }),
              },
              body: body === undefined ? undefined : JSON.stringify(body),
              signal: AbortSignal.any([signal, AbortSignal.timeout(timeoutMs)]),
            });
            const text = await response.text();
            if (response.ok) return (text ? JSON.parse(text) : null) as A;
            let message = text;
            try {
              message = JSON.parse(text).message ?? text;
            } catch {
              // Not JSON: the text itself is the message.
            }
            throw new RestateError({ message, status: response.status });
          },
          catch: (e) =>
            e instanceof RestateError
              ? e
              : new RestateError({
                  message:
                    e instanceof Error && e.name === "TimeoutError"
                      ? "The node did not answer in time"
                      : "The node's Restate server does not answer",
                  status: null,
                }),
        });
      return Restate.of({
        query: <Row>(query: string) =>
          post<{ rows: Row[] }>(`${env.admin}/query`, { query }, 15_000).pipe(
            Effect.map(({ rows }) => rows),
          ),
        call: (path, body, timeoutMs = 10_000) =>
          post(`${env.ingress}/${path}`, body, timeoutMs),
        nodeUp: Effect.callback<boolean>((resume) => {
          const socket = connect(env.workerPort, "127.0.0.1");
          const answer = (up: boolean) => {
            socket.destroy();
            resume(Effect.succeed(up));
          };
          socket.setTimeout(1000, () => answer(false));
          socket.once("connect", () => answer(true));
          socket.once("error", () => answer(false));
          return Effect.sync(() => socket.destroy());
        }),
      });
    }),
  );
}
