// The one HTTP server: the page, the event stream and the questions it asks.
import { NodeHttpServer } from "@effect/platform-node";
import { Effect, Layer, Stream } from "effect";
import { HttpRouter, HttpServerResponse, HttpStaticServer } from "effect/http";
import { createServer } from "node:http";
import { Env } from "./env.ts";
import { Live } from "./live.ts";

const events = HttpRouter.add(
  "GET",
  "/api/live",
  Effect.gen(function* () {
    const live = yield* Live;
    // A comment every 15 seconds: it finds dead connections on both ends.
    const beat = Stream.tick("15 seconds").pipe(Stream.map(() => ":\n\n"));
    return HttpServerResponse.stream(
      Stream.merge(live.events, beat).pipe(Stream.encodeText),
      {
        contentType: "text/event-stream",
        headers: { "cache-control": "no-store" },
      },
    );
  }),
);

export const web = (dist: string) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const { port } = yield* Env;
      return HttpRouter.serve(
        Layer.mergeAll(
          events,
          HttpStaticServer.layer({ root: dist, spa: true }),
        ),
        { disableLogger: true },
      ).pipe(
        Layer.provide(
          NodeHttpServer.layer(createServer, { port, host: "127.0.0.1" }),
        ),
      );
    }),
  );
