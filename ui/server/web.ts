// The one HTTP server: the page, the event stream and everything a viewer may
// ask or change.
import { NodeHttpServer, NodeStream } from "@effect/platform-node";
import { ByteSize, Context, Effect, Layer, Stream } from "effect";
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
import { join } from "node:path";
import { constants, createBrotliCompress, createGzip } from "node:zlib";
import { Access } from "./access.ts";
import { api, Gate, Refused, Viewer } from "./api.ts";
import { samples } from "./collect/problems/samples.ts";
import { ConfigFiles, unzip } from "./config-files.ts";
import { Control } from "./control.ts";
import { Env } from "./env.ts";
import { Fleet } from "./fleet.ts";
import { History } from "./history.ts";
import { Live } from "./live.ts";
import { announce, findNodes } from "./names.ts";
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

const view = HttpApiBuilder.group(
  api,
  "view",
  Effect.fnUntraced(function* (handlers) {
    const env = yield* Env;
    const history = yield* History;
    const access = yield* Access;
    const fleet = yield* Fleet;
    const doors = yield* Doors;
    const addresses = Effect.fnUntraced(function* (trusted: boolean) {
      const { publicPort, tlsPort } = env;
      const name = yield* access.name;
      const found: Addresses = {
        here: at(
          `${name ?? "miner"}.localhost`,
          doors.http ? publicPort : env.port,
        ),
      };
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
    return handlers.handleAll({
      // Their names lead nowhere from another network.
      nodes: () =>
        Effect.flatMap(Viewer, ({ via }) =>
          via === "tailscale" ? Effect.succeed([]) : nodes,
        ),
      session: Effect.fnUntraced(function* () {
        const { who, via, trusted, reason } = yield* Viewer;
        return {
          who,
          via,
          addresses: yield* addresses(trusted),
          canChange: trusted && !env.readOnly,
          reason: env.readOnly ? READ_ONLY : reason,
        };
      }),
      history: ({ query }) =>
        query.from < query.to
          ? history.ask({ ...query, metrics: [...query.metrics] }).pipe(
              Effect.mapError(
                () =>
                  new Refused({
                    status: 500,
                    message: "The history cannot be read.",
                  }),
              ),
            )
          : Effect.fail(
              new Refused({
                status: 400,
                message: "`from` must be before `to`.",
              }),
            ),
    });
  }),
);

const operate = HttpApiBuilder.group(
  api,
  "operate",
  Effect.fnUntraced(function* (handlers) {
    const control = yield* Control;
    const files = yield* ConfigFiles;
    const fleet = yield* Fleet;
    // A change runs to its end even when the page goes away.
    const uninterruptible = { uninterruptible: true };
    return handlers
      .handle("samples", ({ query: { county, transform, kind, code } }) =>
        samples(county, transform, kind, code).pipe(
          Effect.provideService(Fleet, fleet),
          Effect.catchCause((cause) =>
            Effect.andThen(
              Effect.logWarning("Samples cannot be read", cause),
              new Refused({
                status: 503,
                message: "The county's records cannot be read now.",
              }),
            ),
          ),
        ),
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

/**
 * Sections are sent whole and change little, so brotli, which remembers the
 * last megabytes, sends almost only the changes. Browsers ask for it on
 * localhost and HTTPS, and for gzip everywhere.
 */
const PACKERS = {
  br: () =>
    createBrotliCompress({
      flush: constants.BROTLI_OPERATION_FLUSH,
      params: {
        [constants.BROTLI_PARAM_QUALITY]: 4,
        [constants.BROTLI_PARAM_LGWIN]: 20,
      },
    }),
  gzip: () => createGzip({ flush: constants.Z_SYNC_FLUSH }),
};

const events = HttpRouter.add(
  "GET",
  "/api/live",
  Effect.gen(function* () {
    const live = yield* Live;
    // A comment every 15 seconds: it finds dead connections on both ends.
    const beat = Stream.tick("15 seconds").pipe(Stream.map(() => ":\n\n"));
    const { headers } = yield* HttpServerRequest.HttpServerRequest;
    const accepted = headers["accept-encoding"] ?? "";
    const packer = (["br", "gzip"] as const).find((p) =>
      new RegExp(`\\b${p}\\b`).test(accepted),
    );
    const { trusted } = yield* (yield* Access).admit(
      yield* HttpServerRequest.HttpServerRequest,
    );
    const plain = Stream.merge(live.events(trusted), beat).pipe(
      Stream.encodeText,
    );
    return packer
      ? HttpServerResponse.stream(
          NodeStream.pipeThroughSimple(plain, PACKERS[packer]),
          {
            contentType: "text/event-stream",
            headers: { "content-encoding": packer },
          },
        )
      : HttpServerResponse.stream(plain, { contentType: "text/event-stream" });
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
const unknown = HttpRouter.add(
  "*",
  "/api/*",
  Effect.succeed(
    answer(new Refused({ status: 404, message: "There is no such question." })),
  ),
);

const SECURITY = {
  // Component libraries write style attributes and small inlined images.
  "content-security-policy":
    "default-src 'self'; img-src 'self' data:; font-src 'self' data:; style-src 'self' 'unsafe-inline'; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'",
  "x-frame-options": "DENY",
  "x-content-type-options": "nosniff",
  "referrer-policy": "no-referrer",
  "cross-origin-resource-policy": "same-origin",
};
const compress = HttpMiddleware.compression({
  algorithms: ["gzip"],
  compressible: (type) => /^text\/(html|css|javascript)/.test(type),
});

/** Stands before every route, also those that do not exist. */
const guard = HttpRouter.middleware(
  Effect.map(
    Access,
    (access) => (handler) =>
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        const response = yield* access.admit(request).pipe(
          Effect.matchEffect({
            onFailure: (e) => Effect.succeed(answer(e)),
            onSuccess: () => compress(handler),
          }),
        );
        return HttpServerResponse.setHeaders(response, {
          ...SECURITY,
          // The page at http:// asks for it at https://, to see whether this
          // device trusts the certificate. See theme.js.
          ...(request.url === "/theme.js" && {
            "cross-origin-resource-policy": "cross-origin",
          }),
          "cache-control":
            request.url.startsWith("/assets/") && response.status < 300
              ? "public, max-age=31536000, immutable"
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
    const local = yield* NodeHttpServer.make(createServer, {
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
          () => createServer().prependListener("connection", refuseStrangers),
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

export const web = (dist: string) =>
  HttpRouter.serve(
    Layer.mergeAll(
      guard,
      HttpApiBuilder.layer(api).pipe(
        Layer.provide([view, operate]),
        Layer.provide(gate),
      ),
      events,
      certificate,
      unknown,
      HttpStaticServer.layer({ root: dist, spa: true }),
    ),
    { disableLogger: true, disableListenLog: true },
  ).pipe(
    Layer.provide([listeners, NodeHttpServer.layerHttpServices]),
    Layer.provide(ConfigFiles.layer),
    Layer.provide(Control.layer),
    Layer.provide(Access.layer),
  );
