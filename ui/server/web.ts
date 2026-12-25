// The one HTTP server: the page, the event stream and everything a viewer may
// ask or change.
import {
  NodeHttpServer,
  NodeHttpServerRequest,
  NodeStream,
} from "@effect/platform-node";
import { ByteSize, Context, Effect, Layer, Semaphore, Stream } from "effect";
import { Zip } from "effect/encoding";
import {
  HttpIncomingMessage,
  HttpMiddleware,
  HttpRouter,
  HttpServer,
  HttpServerRequest,
  HttpServerResponse,
  HttpStaticServer,
} from "effect/http";
import { HttpApiBuilder, HttpApiError } from "effect/http-api";
import { ChildProcessSpawner } from "effect/process";
import type { Addresses } from "../shared/contract.ts";
import type { X509Certificate } from "node:crypto";
import { createServer } from "node:http";
import { createSecureServer } from "node:http2";
import { isIPv4, type Socket } from "node:net";
import { readFile } from "node:fs/promises";
import { networkInterfaces } from "node:os";
import { join } from "node:path";
import { constants, createGzip } from "node:zlib";
import { Access } from "./access.ts";
import { api, Gate, look, Refused, Viewer, type Asker } from "./api.ts";
import { find, samples } from "./collect/problems/samples.ts";
import { ConfigFiles, unzip } from "./config-files.ts";
import { Control } from "./control.ts";
import { Env } from "./env.ts";
import { Fleet } from "./fleet.ts";
import { History } from "./history.ts";
import { Live } from "./live.ts";
import { announce, findNodes } from "./names.ts";
import { GUEST, Share, type Door, type Pass } from "./share.ts";
import { openCertificates } from "./tls.ts";

const answer = ({ status, message, pending }: Refused) =>
  HttpServerResponse.jsonUnsafe({ message, pending }, { status });

const READ_ONLY = "This dashboard is attached for reading only.";

const gate = Layer.effect(
  Gate,
  Effect.gen(function* () {
    const { readOnly } = yield* Env;
    const access = yield* Access;
    return (handler, { group, endpoint }) =>
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        const asker = yield* access.admit(request);
        if (group.identifier === "operate") {
          if (!asker.trusted)
            return yield* new Refused({ status: 403, message: asker.reason! });
          if (readOnly && endpoint.method !== "GET")
            return yield* new Refused({ status: 403, message: READ_ONLY });
        }
        return yield* Effect.provideService(handler, Viewer, asker);
      }).pipe(
        Effect.catch((e) =>
          e instanceof Refused
            ? Effect.succeed(answer(e))
            : HttpApiError.HttpApiSchemaError.is(e) && e.kind !== "Body"
              ? Effect.succeed(
                  answer(
                    new Refused({ status: 400, message: e.cause.message }),
                  ),
                )
              : Effect.fail(e),
        ),
      );
  }),
);

/** What other computers can open. */
class Doors extends Context.Service<
  Doors,
  {
    readonly http: boolean;
    /** What a device must trust, and for which name. */
    readonly tls: { name: string; root: X509Certificate } | null;
  }
>()("dashboard/Doors") {}

const at = (host: string, port: number, scheme = "http") =>
  `${scheme}://${host}${port === (scheme === "http" ? 80 : 443) ? "" : `:${port}`}`;

/** The address on the mining computer itself. */
const homeOf = (name: string | null, env: Env["Service"], open: boolean) =>
  // `dev/attach.ts` takes any free port there, which nobody can open.
  env.version.startsWith("attached")
    ? ""
    : at(`${name ?? "miner"}.localhost`, open ? env.publicPort : env.port);

const view = HttpApiBuilder.group(
  api,
  "view",
  Effect.fnUntraced(function* (handlers) {
    const env = yield* Env;
    const history = yield* History;
    const access = yield* Access;
    const fleet = yield* Fleet;
    const live = yield* Live;
    const doors = yield* Doors;
    const addresses = Effect.fnUntraced(function* (trusted: boolean) {
      const { publicPort, tlsPort } = env;
      const name = yield* access.name;
      const found: Addresses = { here: homeOf(name, env, doors.http) };
      const near = yield* access.near;
      if (near?.length) {
        found.localIp = near.find(isIPv4);
        if (name && doors.http) found.network = at(name + ".local", publicPort);
        if (name && doors.tls?.name === name + ".local")
          found.secure = at(name + ".local", tlsPort, "https");
      }
      if (!trusted) return found;
      const self = yield* access.self;
      const heartbeat = yield* fleet.settings.pipe(
        Effect.map(({ shared }) => shared.heartbeat || undefined),
        Effect.orElseSucceed(() => undefined),
      );
      const publicIp = heartbeat?.ipAddress ?? self?.publicIp;
      if (publicIp) found.publicIp = publicIp;
      if (self?.ip) found.tailnetIp = self.ip;
      if (self?.name && doors.http) found.tailnet = at(self.name, publicPort);
      return found;
    });
    const nodes = yield* Effect.cachedWithTTL(
      Effect.provideService(
        Effect.flatMap(access.name, findNodes),
        ChildProcessSpawner.ChildProcessSpawner,
        yield* ChildProcessSpawner.ChildProcessSpawner,
      ),
      "1 minute",
    );
    // A question about a year can take a second, and nothing else runs then. All
    // who only look wait for each other, and get half of the time at most.
    const turn = Semaphore.makeUnsafe(1);
    let rested = 0;
    const gently = <A, E>(answer: Effect.Effect<A, E>) =>
      Effect.gen(function* () {
        yield* Effect.sleep(Math.max(0, rested - Date.now()));
        const start = Date.now();
        // Also when whoever asked does not wait for the answer.
        return yield* Effect.ensuring(
          answer,
          Effect.sync(() => (rested = 2 * Date.now() - start)),
        );
      }).pipe(turn.withPermit);
    // One at a time at each door: it can read every failing record of a county.
    const reading = yield* Semaphore.make(1);
    const records = Effect.fnUntraced(function* <A, E>(
      work: Effect.Effect<A, E, Fleet | Live>,
    ) {
      const { trusted } = yield* Viewer;
      const answer = reading.withPermit(work).pipe(
        Effect.provideService(Fleet, fleet),
        Effect.provideService(Live, live),
        Effect.catchCause((cause) =>
          Effect.andThen(
            // Strangers must not be able to fill the log.
            trusted
              ? Effect.logWarning("Failures cannot be read", cause)
              : Effect.void,
            new Refused({
              status: 503,
              message: "The county's records cannot be read now.",
            }),
          ),
        ),
      );
      return yield* trusted ? answer : gently(answer);
    });
    return handlers.handleAll({
      samples: ({ query: { county, ...question } }) =>
        records(samples(county, question)),
      find: ({ query: { county, text } }) => records(find(county, text)),
      // Their names lead nowhere from another network.
      nodes: () =>
        Effect.flatMap(Viewer, ({ via }) =>
          via === "tailscale" || via === "link" ? Effect.succeed([]) : nodes,
        ),
      session: Effect.fnUntraced(function* () {
        const { who, via, trusted, reason } = yield* Viewer;
        return {
          who,
          via,
          addresses: via === "link" ? { here: "" } : yield* addresses(trusted),
          canChange: trusted && !env.readOnly,
          reason: env.readOnly ? READ_ONLY : reason,
        };
      }),
      history: Effect.fnUntraced(function* ({ query }) {
        if (query.from >= query.to)
          return yield* new Refused({
            status: 400,
            message: "`from` must be before `to`.",
          });
        const { trusted } = yield* Viewer;
        const answer = history.ask({ ...query, metrics: [...query.metrics] });
        return yield* (trusted ? answer : gently(answer)).pipe(
          Effect.mapError(
            () =>
              new Refused({
                status: 500,
                message: "The history cannot be read.",
              }),
          ),
        );
      }),
    });
  }),
);

const operate = HttpApiBuilder.group(
  api,
  "operate",
  Effect.fnUntraced(function* (handlers) {
    const control = yield* Control;
    const files = yield* ConfigFiles;
    const share = yield* Share;
    // A change runs to its end even when the page goes away.
    const uninterruptible = { uninterruptible: true };
    return handlers
      .handle(
        "share",
        ({ payload }) => Effect.as(share.set(payload.hours), {}),
        uninterruptible,
      )
      .handle("files", () => files.list)
      .handle("raw", ({ query }) => files.raw(query.name))
      .handle("check", ({ query, payload }) =>
        files.check(query.name, payload.text),
      )
      .handle("knobs", ({ query }) => files.knobs(query.name))
      .handle(
        "command",
        ({ payload: { action, counties } }) =>
          Effect.map(
            control.alone(control.command(action, counties)),
            (status) => ({
              counties: Object.fromEntries(
                counties.map((name) => [
                  name,
                  status.counties[name]?.state ?? "removed",
                ]),
              ),
            }),
          ),
        uninterruptible,
      )
      .handle(
        "save",
        ({ query, payload }) => files.save(query.name, payload),
        uninterruptible,
      )
      .handle(
        "change",
        ({ query, payload }) => files.change(query.name, payload),
        uninterruptible,
      )
      .handle(
        "export",
        Effect.fnUntraced(function* () {
          const entries = [...(yield* files.all)].map(([name, text]) =>
            Zip.file(name ? `counties/${name}.yaml` : "config.yaml", text, {
              mode: 0o600,
            }),
          );
          const day = new Date().toISOString().slice(0, 10);
          return HttpServerResponse.stream(
            Stream.fromIterable(entries).pipe(
              Stream.pipeThroughChannel(Zip.encode()),
            ),
            {
              contentType: "application/zip",
              headers: {
                "content-disposition": `attachment; filename="mining-config-${day}.zip"`,
              },
            },
          );
        }),
      )
      .handle(
        "import",
        Effect.fnUntraced(function* ({ query, payload }) {
          if (typeof payload === "string" && query.name === undefined)
            return yield* new Refused({
              status: 400,
              message: "Say which file this is: ?name=<county>.",
            });
          if (query.names && query.preview)
            return yield* new Refused({
              status: 400,
              message:
                "Ask for a preview or name the files to write, not both.",
            });
          const { files: found, strange } =
            typeof payload === "string"
              ? {
                  // The page sends the file's own name.
                  files: new Map([
                    [query.name === "config" ? "" : query.name!, payload],
                  ]),
                  strange: [],
                }
              : yield* unzip(payload);
          const { etag, files: known } = yield* files.import(
            found,
            query.names && { names: query.names, etag: query.etag },
          );
          return {
            etag,
            files: [
              ...known,
              ...strange.map((name) => ({
                name,
                state: "invalid" as const,
                message:
                  "Only config.yaml and counties/<name>.yaml are taken from a ZIP.",
              })),
            ],
          };
        }),
        uninterruptible,
      );
  }),
);

const events = (
  watch: Door["watch"] | Effect.Effect<void> = Effect.void,
  /** Asked before each event, so that nothing goes out too late. */
  open: Door["open"] = () => true,
) =>
  HttpRouter.add(
    "GET",
    "/api/live",
    Effect.gen(function* () {
      const live = yield* Live;
      const access = yield* Access;
      const request = yield* HttpServerRequest.HttpServerRequest;
      const { trusted } = yield* access.admit(request);
      yield* watch;
      // Ends for somebody who may not look any more. Twice, because Tailscale may
      // miss one question.
      let missed = 0;
      const over = access.admit(request).pipe(
        Effect.isSuccess,
        Effect.delay("20 seconds"),
        Effect.repeat({
          until: (may) => (missed = may ? 0 : missed + 1) === 2,
        }),
      );
      const since =
        new URL(request.url, "http://x").searchParams.get("since") ?? "";
      const plain = live
        .events(trusted, request.headers["last-event-id"] ?? since)
        .pipe(
          Stream.interruptWhen(over),
          Stream.takeWhile(open),
          Stream.encodeText,
        );
      return /\bgzip\b/.test(request.headers["accept-encoding"] ?? "")
        ? HttpServerResponse.stream(
            NodeStream.pipeThroughSimple(plain, () =>
              createGzip({ flush: constants.Z_SYNC_FLUSH }),
            ),
            {
              contentType: "text/event-stream",
              headers: { "content-encoding": "gzip" },
            },
          )
        : HttpServerResponse.stream(plain, {
            contentType: "text/event-stream",
          });
    }).pipe(Effect.catchTag("Refused", (e) => Effect.succeed(answer(e)))),
  );
/** Whoever trusts this file trusts what it says, so it needs a safe way there. */
const certificate = HttpRouter.add(
  "GET",
  "/api/miner.crt",
  Effect.gen(function* () {
    const { via } = yield* (yield* Access).admit(
      yield* HttpServerRequest.HttpServerRequest,
    );
    const { tls } = yield* Doors;
    if (via === "network")
      return yield* new Refused({
        status: 403,
        message:
          "Somebody in this network could swap the certificate on its way. Save it on the mining computer or over Tailscale.",
      });
    if (!tls)
      return yield* new Refused({
        status: 404,
        message: "HTTPS is off, so there is no certificate.",
      });
    return HttpServerResponse.uint8Array(tls.root.raw, {
      contentType: "application/x-x509-ca-cert",
    });
  }).pipe(Effect.catchTag("Refused", (e) => Effect.succeed(answer(e)))),
);
const unknown = (status: number, message: string) =>
  HttpRouter.add(
    "*",
    "/api/*",
    Effect.succeed(answer(new Refused({ status, message }))),
  );

const SECURITY = {
  // Component libraries write style attributes and small inlined images.
  "content-security-policy":
    "default-src 'self'; img-src 'self' data:; font-src 'self' data:; style-src 'self' 'unsafe-inline'; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'",
  "x-frame-options": "DENY",
  "x-content-type-options": "nosniff",
  "referrer-policy": "no-referrer",
  "x-robots-tag": "noindex, nofollow",
  "cross-origin-resource-policy": "same-origin",
};
const compress = HttpMiddleware.compression({
  algorithms: ["gzip"],
  compressible: (type) =>
    /^(text\/(html|css|javascript)|application\/json|image\/svg)/.test(type),
});

/** The numbers come with the page, so they need no second round trip. */
const withState = Effect.fnUntraced(function* (
  page: HttpServerResponse.HttpServerResponse,
  file: string,
  via: Asker["via"],
  { id, state }: ReturnType<Live["Service"]["snapshot"]>,
) {
  if (
    page.status !== 200 ||
    !page.headers["content-type"]?.startsWith("text/html")
  )
    return page;
  const html = yield* Effect.promise(() => readFile(file, "utf8"));
  // Texts from outside must not end the script.
  const json = JSON.stringify(state).replaceAll("<", "\\u003c");
  return HttpServerResponse.text(
    html.replace(
      "</body>",
      () =>
        `<script type="application/json" id="live" data-via="${via}" data-since="${id}">${json}</script></body>`,
    ),
    { contentType: "text/html; charset=utf-8" },
  );
});

/** Stands before every route, also those that do not exist. */
const guard = <R>(dist: string, door: Effect.Effect<Pass, never, R>) =>
  HttpRouter.middleware(
    Effect.map(
      Effect.all([door, Live]),
      ([pass, live]) =>
        (handler) =>
          Effect.gen(function* () {
            const request = yield* HttpServerRequest.HttpServerRequest;
            // For televisions, see src/tv.
            const file = /^\/tv(\.html)?(\?|$)/.test(request.url)
              ? "tv.html"
              : "index.html";
            const response = yield* pass(request).pipe(
              Effect.matchEffect({
                onFailure: Effect.succeed,
                onSuccess: ({ trusted, via }) =>
                  compress(
                    Effect.flatMap(handler, (page) =>
                      withState(
                        page,
                        join(dist, file),
                        via,
                        live.snapshot(trusted),
                      ),
                    ),
                  ),
              }),
            );
            return HttpServerResponse.setHeaders(response, {
              ...SECURITY,
              // The page at http:// asks for it at https://, to see whether this
              // device trusts the certificate. See theme.js.
              ...(request.url === "/theme.js" && {
                "cross-origin-resource-policy": "cross-origin",
              }),
              // Private: Cloudflare would answer strangers from its cache.
              "cache-control":
                response.status >= 300
                  ? "no-store"
                  : request.url.startsWith("/assets/")
                    ? "private, max-age=31536000, immutable"
                    : /^\/(theme\.js|favicon\.svg)$/.test(request.url)
                      ? "private, max-age=86400"
                      : "no-store",
            });
          }).pipe(
            Effect.provideService(
              HttpIncomingMessage.MaxBodySize,
              ByteSize.mebibytes(16),
            ),
          ),
    ),
    { global: true },
  );

/** One set of routes behind every listener, and the addresses to open. */
const listeners = Layer.effectContext(
  Effect.gen(function* () {
    const env = yield* Env;
    const { self, name, near, mayConnect } = yield* Access;
    // An open event stream must not hold up the end of the process.
    const gracefulShutdownTimeout = "1 second" as const;
    // Node's own five seconds end before the next click.
    const http = () => createServer({ keepAliveTimeout: 75_000 });
    const local = yield* NodeHttpServer.make(http, {
      port: env.port,
      host: "127.0.0.1",
      gracefulShutdownTimeout,
    });
    const refuseStrangers = (socket: Socket) => {
      if (!mayConnect(socket.remoteAddress)) socket.destroy();
    };
    // macOS gives a port below 1024 without root only on this address.
    const everywhere = { host: "::", gracefulShutdownTimeout };
    const open = !env.publicPort
      ? null
      : yield* NodeHttpServer.make(
          () => http().prependListener("connection", refuseStrangers),
          { port: env.publicPort, ...everywhere },
        ).pipe(
          Effect.catch((e) =>
            Effect.as(
              Effect.logWarning(
                `Port ${env.publicPort} is not available (${(e.cause as Error).message}); only port ${env.port} is open`,
              ),
              null,
            ),
          ),
        );
    const own = yield* name;
    // ponytail: the name is read once; after a rename HTTPS waits for a restart.
    const secure =
      !env.tlsPort || !own
        ? null
        : yield* Effect.gen(function* () {
            const name = own + ".local";
            const { root, cert, key } = yield* Effect.try(() =>
              openCertificates(join(env.own, "tls", name + ".pem"), name),
            );
            const server = yield* NodeHttpServer.make(
              () =>
                createSecureServer({
                  key,
                  cert,
                  allowHTTP1: true,
                }).prependListener("connection", refuseStrangers),
              { port: env.tlsPort, ...everywhere },
            );
            return { server, name, root };
          }).pipe(
            Effect.catch((e) =>
              Effect.as(
                Effect.logWarning(
                  `There is no HTTPS on port ${env.tlsPort} (${(e.cause as Error).message})`,
                ),
                null,
              ),
            ),
          );
    if (open) {
      // The name and the access list can change while we run.
      const known = Effect.flatMap(near, (hosts) =>
        hosts?.length ? name : Effect.succeed(null),
      );
      yield* Effect.flatMap(known, (now) =>
        Effect.raceFirst(
          (now ? announce(now, env.publicPort) : Effect.void).pipe(
            Effect.ignore,
            Effect.andThen(Effect.never),
          ),
          known.pipe(
            Effect.delay("5 minutes"),
            Effect.repeat({ until: (next) => next !== now }),
          ),
        ),
      ).pipe(Effect.forever, Effect.forkScoped);
    }

    const port = open ? env.publicPort : env.port;
    const others = open
      ? [(yield* near)?.length && own && own + ".local", (yield* self)?.name]
      : [];
    yield* Effect.log(
      `Open ${[`${own ?? "miner"}.localhost`, ...others]
        .flatMap((host) => (host ? [at(host, port)] : []))
        .join(" or ")}`,
    );
    const servers = [local, open, secure?.server].filter((s) => !!s);
    return Context.make(
      HttpServer.HttpServer,
      HttpServer.make({
        address: local.address,
        serve: (app, middleware) =>
          Effect.forEach(
            servers,
            (server) =>
              middleware ? server.serve(app, middleware) : server.serve(app),
            { discard: true },
          ),
      }),
    ).pipe(
      Context.add(Doors, {
        http: open !== null,
        tls: secure && { name: secure.name, root: secure.root },
      }),
    );
  }),
);

/** For guests: only what shows something, and only past the door. */
const guests =
  (dist: string) =>
  ({ pass, watch, open }: Door) =>
    HttpRouter.serve(
      Layer.mergeAll(
        guard(dist, Effect.succeed(pass)),
        HttpApiBuilder.layer(look).pipe(
          Layer.provide(view),
          Layer.provide(gate),
        ),
        events(watch, open),
        unknown(403, GUEST.reason),
        HttpStaticServer.layer({ root: dist, spa: true }),
      ),
      { disableLogger: true, disableListenLog: true },
    ).pipe(Layer.provide(Layer.succeed(Doors, { http: false, tls: null })));

const isOwn = (address = "") =>
  Object.values(networkInterfaces()).some((all) =>
    all?.some((a) => a.address === address.replace(/^::ffff:|%.*$/g, "")),
  );
/**
 * The door for everybody but guests. On the mining computer the .local name
 * leads to the page where changes are possible, which has another name.
 */
const front = Effect.gen(function* () {
  const env = yield* Env;
  const access = yield* Access;
  const doors = yield* Doors;
  return Effect.fnUntraced(function* (
    request: HttpServerRequest.HttpServerRequest,
  ) {
    const { method, url, headers } = request;
    if (
      method !== "GET" ||
      !/^\/(?!api\/)/.test(url) ||
      !headers.accept?.includes("text/html")
    )
      return yield* Effect.mapError(access.admit(request), answer);
    const { remoteAddress } =
      NodeHttpServerRequest.toIncomingMessage(request).socket;
    const name = yield* access.name;
    if (
      name &&
      headers.host?.toLowerCase().replace(/:\d+$/, "") === name + ".local" &&
      isOwn(remoteAddress)
    )
      return yield* Effect.fail(
        HttpServerResponse.redirect(homeOf(name, env, doors.http) + url),
      );
    return yield* Effect.mapError(access.admit(request), (e) =>
      e.status === 503
        ? HttpServerResponse.text(e.message + " This page does it by itself.", {
            status: 503,
            headers: { refresh: "3" },
          })
        : HttpServerResponse.text(e.message, { status: e.status }),
    );
  });
});

export const web = (dist: string) =>
  HttpRouter.serve(
    Layer.mergeAll(
      guard(dist, front),
      HttpApiBuilder.layer(api).pipe(
        Layer.provide([view, operate]),
        Layer.provide(gate),
      ),
      events(),
      certificate,
      unknown(404, "There is no such question."),
      HttpStaticServer.layer({ root: dist, spa: true }),
    ),
    { disableLogger: true, disableListenLog: true },
  ).pipe(
    Layer.provide([listeners, NodeHttpServer.layerHttpServices]),
    Layer.provide(ConfigFiles.layer),
    Layer.provide(Control.layer),
    Layer.provide(Share.layer(guests(dist))),
    Layer.provide(NodeHttpServer.layerHttpServices),
    Layer.provide(Access.layer),
  );
