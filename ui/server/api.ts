// Every question and change the page may send. Bad input is refused here,
// before any handler sees it.
import { Context, Schema, SchemaTransformation } from "effect";
import {
  HttpApi,
  HttpApiEndpoint,
  HttpApiGroup,
  HttpApiMiddleware,
  HttpApiSchema,
} from "effect/http-api";
import {
  FAILURES,
  METRICS,
  type Checked,
  type ConfigFile,
  type FailureKind,
  type Found,
  type History,
  type Knobs,
  type Metric,
  type Neighbour,
  type RawFile,
  type Sample,
  type Session,
} from "../shared/contract.ts";
import {
  ChangeKnobs,
  CheckFile,
  CountyCommand,
  SaveFile,
  ShareFor,
  type Imported,
} from "../shared/requests.ts";

/** Answered as {message, pending} with this status. */
export class Refused extends Schema.TaggedError<Refused>()("Refused", {
  status: Schema.Number,
  message: Schema.String,
  pending: Schema.optional(Schema.Boolean),
}) {}

/** Who asks. `reason` says how to get access when it is not trusted. */
export type Asker = {
  who: string;
  via: Session["via"];
  trusted: boolean;
  reason: string | null;
};
export class Viewer extends Context.Service<Viewer, Asker>()(
  "dashboard/Viewer",
) {}

/** Knows who asks, and lets only trusted people into the "operate" group. */
export class Gate extends HttpApiMiddleware.Service<
  Gate,
  { provides: Viewer }
>()("dashboard/Gate", { error: Refused }) {}

// Both ends ship together, so the contract's types are the only description.
const answer = <A>() => Schema.Any as unknown as Schema.Codec<A>;
const list = <T extends string>(item: Schema.Codec<T>) =>
  Schema.String.pipe(
    Schema.decodeTo(
      Schema.NonEmptyArray(item),
      SchemaTransformation.transform({
        decode: (text: string) =>
          text.split(",") as unknown as readonly [T, ...T[]],
        encode: (items) => items.join(","),
      }),
    ),
  );

/** "" is config.yaml. */
const FileName = Schema.String.check(
  Schema.isPattern(/^([a-z0-9][a-z0-9-]{0,62})?$/),
);
const Name = Schema.String.check(Schema.isMaxLength(200));
const Millis = Schema.Int.check(
  Schema.isBetween({ minimum: 0, maximum: 1e13 }),
);

const view = HttpApiGroup.make("view").add(
  HttpApiEndpoint.get("session", "/session", {
    success: answer<Session>(),
  }),
  HttpApiEndpoint.get("nodes", "/nodes", {
    success: answer<Neighbour[]>(),
  }),
  HttpApiEndpoint.get("history", "/history", {
    query: {
      metrics: list(Schema.Literals(Object.keys(METRICS) as Metric[])),
      by: Schema.Literals(["metric", "county", "part"]),
      county: Schema.optional(Name),
      part: Schema.optional(Name),
      from: Millis,
      to: Millis,
    },
    success: answer<History>(),
  }),
);

/** All that guests may ask. */
export const look = HttpApi.make("dashboard")
  .add(view)
  .prefix("/api")
  .middleware(Gate);

export const api = HttpApi.make("dashboard")
  .add(view)
  .add(
    HttpApiGroup.make("operate").add(
      // Errors can quote the record, so not everybody may see them.
      HttpApiEndpoint.get("samples", "/samples", {
        query: {
          county: Name,
          group: Name,
          transform: Name,
          kind: Schema.Literals(Object.keys(FAILURES) as FailureKind[]),
          /** Sometimes a whole error message. */
          code: Schema.String.check(Schema.isMaxLength(4000)),
        },
        success: answer<Sample[]>(),
      }),
      HttpApiEndpoint.get("find", "/failures", {
        query: {
          county: Name,
          text: Schema.String.check(
            Schema.isMinLength(3),
            Schema.isMaxLength(100),
          ),
        },
        success: answer<Found[]>(),
      }),
      HttpApiEndpoint.post("command", "/counties/command", {
        payload: CountyCommand,
        success: answer<{ counties: Record<string, string> }>(),
      }),
      HttpApiEndpoint.post("share", "/share", {
        payload: ShareFor,
        success: answer<object>(),
      }),
      HttpApiEndpoint.get("files", "/config", {
        success: answer<ConfigFile[]>(),
      }),
      HttpApiEndpoint.get("raw", "/config/raw", {
        query: { name: FileName },
        success: answer<RawFile>(),
      }),
      HttpApiEndpoint.put("save", "/config/raw", {
        query: { name: FileName },
        payload: SaveFile,
        success: answer<RawFile>(),
      }),
      HttpApiEndpoint.post("check", "/config/check", {
        query: { name: FileName },
        payload: CheckFile,
        success: answer<Checked>(),
      }),
      HttpApiEndpoint.get("knobs", "/config/knobs", {
        query: { name: FileName },
        success: answer<Knobs>(),
      }),
      HttpApiEndpoint.patch("change", "/config/knobs", {
        query: { name: FileName },
        payload: ChangeKnobs,
        success: answer<Knobs>(),
      }),
      HttpApiEndpoint.get("export", "/config/export", {
        success: HttpApiSchema.StreamUint8Array({
          contentType: "application/zip",
        }),
      }),
      HttpApiEndpoint.post("import", "/config/import", {
        query: {
          /** Which file a single YAML body is. */
          name: Schema.optional(FileName),
          preview: Schema.optional(Schema.Literal("true")),
          /** The files to write. */
          names: Schema.optional(list(FileName)),
          /** From the preview: refused when a file has changed since. */
          etag: Schema.optional(Name),
        },
        payload: [
          Schema.Uint8Array.pipe(
            HttpApiSchema.asUint8Array({ contentType: "application/zip" }),
          ),
          Schema.String.pipe(
            HttpApiSchema.asText({ contentType: "application/yaml" }),
          ),
        ],
        success: answer<Imported>(),
      }),
    ),
  )
  .prefix("/api")
  .middleware(Gate);
