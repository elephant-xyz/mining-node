// What the page may ask the server to change. Checked on arrival.
import { Schema } from "effect";

const CountyName = Schema.String.check(
  Schema.isPattern(/^[a-z0-9][a-z0-9-]{0,62}$/),
);

export const CountyCommand = Schema.Struct({
  action: Schema.Literals(["start", "stop", "apply"]),
  counties: Schema.Array(CountyName),
});
export type CountyCommand = typeof CountyCommand.Type;

export const SaveFile = Schema.Struct({
  text: Schema.String.check(Schema.isMaxLength(4_000_000)),
  /** null creates the file. */
  etag: Schema.NullOr(Schema.String),
  apply: Schema.Boolean,
});
export type SaveFile = typeof SaveFile.Type;

export const CheckFile = Schema.Struct({ text: SaveFile.fields.text });

export const ChangeKnobs = Schema.Struct({
  etag: Schema.String,
  changes: Schema.NonEmptyArray(
    Schema.Struct({
      path: Schema.NonEmptyArray(Schema.String),
      value: Schema.NullOr(Schema.Union([Schema.Number, Schema.String])),
    }),
  ),
});
export type ChangeKnobs = typeof ChangeKnobs.Type;

/** Show the dashboard outside for so many hours; 0 ends it. */
export const ShareFor = Schema.Struct({
  hours: Schema.Literals([0, 1, 8, 24]),
});
export type ShareFor = typeof ShareFor.Type;

/** One file of an import. */
export type ImportFile = {
  /** "" is config.yaml. */
  name: string;
  state: "new" | "changed" | "same" | "invalid";
  message: string | null;
};
/** What an import would change. The etag belongs into the one that writes. */
export type Imported = { etag: string; files: ImportFile[] };

/** What the server answers when it refuses or fails. */
export type Refusal = {
  message: string;
  /** The command was sent but the node has not answered yet. */
  pending?: boolean;
};
