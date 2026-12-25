// What is wrong with a settings file, at its place in the text, and what
// applying it would change. Only advice: the node has the last word.
import { isDeepStrictEqual } from "node:util";
import {
  isAlias,
  isMap,
  isScalar,
  isSeq,
  parseDocument,
  type Node,
  type ParsedNode,
} from "yaml";
import {
  accepts,
  inside,
  kinds,
  schemaOf,
  type Schema,
} from "../shared/config-schema.ts";
import type { Change, Remark } from "../shared/contract.ts";

/** The first mistake in the YAML itself: most others only follow from it. */
export const syntaxRemarks = (text: string): Remark[] =>
  parseDocument(text, { prettyErrors: false })
    .errors.slice(0, 1)
    .map(({ pos: [from, to], message }) => ({
      from: Math.min(from, text.length),
      to: Math.min(to, text.length),
      kind: "error",
      message,
    }));

/** Settings the node would not take, or that this dashboard does not know. */
export function schemaRemarks(name: string, text: string): Remark[] {
  const { contents } = parseDocument(text, { prettyErrors: false });
  return remarksIn(contents, schemaOf(name));
}

function remarksIn(node: ParsedNode | Node | null, schema: Schema): Remark[] {
  if (!node || isAlias(node)) return [];
  const all = kinds(schema);
  // A group with a mistake is still meant as one where "false" would do, too.
  const shape = isMap(node) ? "object" : isSeq(node) ? "array" : null;
  const own = all.filter(({ type }) => shape && (!type || type === shape));
  const tried = (own.length ? own : all).map((kind) =>
    remarksOf(node, kind, schema),
  );
  // The kind it was meant to be is the one it fits best.
  return tried.reduce((best, now) => (now.length < best.length ? now : best));
}

/** `whole` has every kind that the setting may be. */
function remarksOf(node: Node, schema: Schema, whole: Schema): Remark[] {
  const [from, to] = node.range!;
  const remark = (message: string, at = [from, to]): Remark[] => [
    { from: at[0]!, to: at[1]!, kind: "hint", message },
  ];
  const wrong = () =>
    remark(
      `The node takes ${accepts(whole)} here.` +
        (whole.description ? ` ${whole.description}.` : ""),
    );
  if (isMap<Node, Node | null>(node)) {
    // A schema without a type takes anything.
    if (schema.type !== "object") return schema.type ? wrong() : [];
    const start = node.items[0]?.key.range ?? node.range!;
    const missing = (schema.required ?? []).filter((key) => !node.has(key));
    return [
      ...(missing.length
        ? remark(`Missing: ${missing.join(", ")}.`, start.slice(0, 2))
        : []),
      ...node.items.flatMap(({ key, value }) => {
        const own = inside(schema, String(key));
        if (own)
          return value === null && own.type && own.type !== "null"
            ? remark(`${String(key)} has no value.`, key.range!.slice(0, 2))
            : remarksIn(value, own);
        return schema.additionalProperties === false
          ? remark(
              `This dashboard does not know ${String(key)}. Check the spelling.`,
              key.range!.slice(0, 2),
            )
          : [];
      }),
    ];
  }
  if (isSeq<Node>(node)) {
    if (schema.type !== "array") return schema.type ? wrong() : [];
    if (node.items.length < (schema.minItems ?? 0))
      return remark("This list needs at least one entry.");
    return node.items.flatMap((item) => remarksIn(item, schema.items ?? {}));
  }
  if (!isScalar(node)) return [];
  const { value } = node;
  if (schema.type === "string" && value !== null && typeof value !== "string")
    return remark("The node takes text here: put it in quotes.");
  const number = typeof value === "number" ? value : NaN;
  const fits =
    schema.const !== undefined
      ? value === schema.const
      : schema.enum
        ? schema.enum.includes(value as string)
        : schema.type === "string"
          ? typeof value === "string" &&
            new RegExp(schema.pattern ?? "").test(value)
          : schema.type === "integer" || schema.type === "number"
            ? (schema.type === "number" || Number.isInteger(number)) &&
              number >= (schema.minimum ?? -Infinity) &&
              number > (schema.exclusiveMinimum ?? -Infinity) &&
              number <= (schema.maximum ?? Infinity)
            : schema.type === "boolean"
              ? typeof value === "boolean"
              : schema.type === "null"
                ? value === null
                : !schema.type;
  return fits ? [] : wrong();
}

const isGroup = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);
/** With quotes, so "24027" and 24027 look as different as they are. */
const written = (value: unknown) =>
  value === undefined ? null : JSON.stringify(value);

/** Every single setting that differs. */
export function changesBetween(
  before: unknown,
  after: unknown,
  path: string[] = [],
): Change[] {
  if (isDeepStrictEqual(before, after)) return [];
  if (isGroup(before ?? {}) && isGroup(after ?? {})) {
    const [old, now] = [before ?? {}, after ?? {}] as Record<string, unknown>[];
    const inner = Object.keys({ ...old, ...now }).flatMap((key) =>
      changesBetween(old![key], now![key], [...path, key]),
    );
    if (inner.length) return inner;
  }
  return [
    { path: path.join("."), before: written(before), after: written(after) },
  ];
}
