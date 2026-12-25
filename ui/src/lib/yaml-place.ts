// Where the cursor is in a settings file, in the words of the settings. Works
// on half-written text, so it cannot use a finished YAML document.
import { ensureSyntaxTree, syntaxTree } from "@codemirror/language";
import type { EditorState } from "@codemirror/state";
import {
  accepts,
  inside,
  kinds,
  type Schema,
} from "../../shared/config-schema.ts";

type Path = string[];
const BLOCK_KEY = /^(\s*)(?:- )?["']?([\w.~-]+)["']?\s*:(?=\s|$)/;
const VALUE = /(?:^\s*|[{,]\s*)["']?([\w.~-]+)["']?\s*:\s+(["']?[\w./:-]*)$/;

const treeAt = (state: EditorState, pos: number, side: -1 | 0 | 1) =>
  (ensureSyntaxTree(state, pos, 50) ?? syntaxTree(state)).resolveInner(
    pos,
    side,
  );

/** The setting written at this place, from the outermost group inwards. */
export function settingAt(
  state: EditorState,
  pos: number,
): { path: Path; from: number; to: number; onKey: boolean } | null {
  const path: Path = [];
  let found: { from: number; to: number; onKey: boolean } | undefined;
  for (const side of [1, -1] as const) {
    for (
      let node: ReturnType<typeof treeAt> | null = treeAt(state, pos, side);
      node;
      node = node.parent
    ) {
      const key = node.name === "Pair" ? node.getChild("Key") : null;
      if (!key) continue;
      const { from, to } = key;
      found ??= { from, to, onKey: pos >= from && pos <= to };
      path.unshift(state.sliceDoc(from, to).replace(/^(["'])(.*)\1$/, "$2"));
    }
    if (found) return { path, ...found };
  }
  return null;
}

/** The groups around a line, by indentation alone. */
function groupsAbove(state: EditorState, line: number, indent: number): Path {
  const path: Path = [];
  for (let n = line - 1; n > 0 && indent > 0; n--) {
    const [, space, key] = BLOCK_KEY.exec(state.doc.line(n).text) ?? [];
    if (key === undefined || space!.length >= indent) continue;
    path.unshift(key);
    indent = space!.length;
  }
  return path;
}

/** What is being typed: a new key in `path`, or the value of `path`. */
export function typingAt(
  state: EditorState,
  pos: number,
): { path: Path; what: "key" | "value"; from: number; flow: boolean } | null {
  const line = state.doc.lineAt(pos);
  const before = line.text.slice(0, pos - line.from);
  if (/(^|\s)#/.test(before)) return null;
  const value = VALUE.exec(before);
  const word = value ? value[2]! : /[\w.~-]*$/.exec(before)![0];
  const from = pos - word.length;
  if (
    !value &&
    !/^\s*$|[{,]\s*$/.test(before.slice(0, -word.length || undefined))
  )
    return null;
  // Inside {…} the tree knows the place, elsewhere the indentation does.
  let flow = false;
  const path: Path = [];
  for (
    let node: ReturnType<typeof treeAt> | null = treeAt(state, from, -1);
    node;
    node = node.parent
  ) {
    if (node.name === "FlowMapping" && node.from < from) flow = true;
    if (node.name === "FlowSequence" && !flow) return null;
    const key = node.name === "Pair" ? node.getChild("Key") : null;
    if (key && key.to < from)
      path.unshift(state.sliceDoc(key.from, key.to).replace(/["']/g, ""));
  }
  if (flow) {
    // `{ key: ` without a value is not a pair of the tree yet.
    if (value && path.at(-1) !== value[1]) path.push(value[1]!);
  } else {
    const indent = value
      ? BLOCK_KEY.exec(line.text)?.[1]!.length
      : before.length - word.length;
    if (indent === undefined) return null;
    path.splice(
      0,
      Infinity,
      ...groupsAbove(state, line.number, indent),
      ...(value ? [value[1]!] : []),
    );
  }
  return { path, what: value ? "value" : "key", from, flow };
}

export const settingOf = (schema: Schema, path: Path) =>
  path.reduce<Schema | null>((s, key) => s && inside(s, key), schema);

/** A setting explained: meaning, limits, what it is without it. */
export function explain(setting: Schema): string {
  const { description, default: usual } = setting;
  const takes = accepts(setting);
  return [
    description,
    // That a name is text and a group is a group goes without saying.
    description && /^(text|a list|a group of settings)$/.test(takes)
      ? null
      : takes.charAt(0).toUpperCase() + takes.slice(1),
    usual === undefined || typeof usual === "object"
      ? null
      : `Default ${String(usual)}`,
  ]
    .filter(Boolean)
    .map((sentence) => `${sentence}.`)
    .join(" ");
}

/** The values worth offering. */
export const valuesOf = (setting: Schema): string[] => [
  ...new Set(
    kinds(setting)
      .flatMap((s) => [
        ...(s.enum ?? []),
        ...(s.const === undefined ? [] : [s.const]),
        ...(s.type === "boolean" && s.const === undefined ? [true, false] : []),
      ])
      .concat(
        typeof setting.default === "object"
          ? []
          : ((setting.default as string) ?? []),
      )
      .map((v) =>
        typeof v === "string" && !/^[a-z][\w-]*$/i.test(v)
          ? JSON.stringify(v)
          : String(v),
      ),
  ),
];
