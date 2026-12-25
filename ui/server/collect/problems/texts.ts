// The node keeps errors as JSON reports, often cut off in the middle.
import { redact } from "../../../../src/redact.ts";
import { alike } from "../../../shared/contract.ts";

const field = (text: string, name: string) => {
  // The closing quote is missing where the text was cut.
  const raw = new RegExp(`"${name}":"((?:[^"\\\\]|\\\\.)*)`).exec(text)?.[1];
  if (!raw) return null;
  try {
    return JSON.parse(`"${raw}"`) as string;
  } catch {
    return raw;
  }
};

/** What went wrong in words, or null when the cause was cut off. */
export function cause(text: string | null): string | null {
  if (!text) return null;
  const from = text.indexOf("{");
  if (from < 0 || !/^\{\s*["}]/.test(text.slice(from))) return text;
  const report = text.slice(from);
  const found =
    field(report, "error") ??
    field(report, "cause") ??
    field(report, "error_kind");
  // "Source proxy failed: {…}" says something before the report, too.
  if (!found) return text.slice(0, from).replace(/:?\s*$/, "") || null;
  return text.slice(0, from) + found.replace(/\n\s+at [\s\S]*$/, "");
}

/** The cause as it may leave the machine, short enough to name a row. */
export function causeName(text: string | null): string | null {
  const found = cause(text);
  // Cut last: half an address no longer looks like one with a password.
  return found && redact(found).slice(0, 500);
}

/** The most frequent kind of text, shown as one of its originals. */
export function commonest(texts: Iterable<string | null>): string | null {
  const kinds = new Map<string, { text: string; n: number }>();
  for (const text of texts) {
    if (text === null) continue;
    const kind = kinds.get(alike(text));
    if (kind) kind.n++;
    else kinds.set(alike(text), { text, n: 1 });
  }
  let best: { text: string; n: number } | undefined;
  for (const kind of kinds.values()) if (!best || kind.n > best.n) best = kind;
  return best?.text ?? null;
}

/** The two things only the node's log knows. */
export type LogNews =
  | { kind: "list"; source: string; error: string }
  | { kind: "update"; county: string; error: string };

export function readLogLine(line: string): LogNews | null {
  const list = /^\[local-cli\] ([\w.-]+): list \S+ failed: (.*)$/.exec(line);
  if (list) {
    const error = cause(list[2]!);
    return error ? { kind: "list", source: list[1]!, error } : null;
  }
  const update =
    /^Skipping cli-configurations update for ([\w-]+) \(\w+\): (.*)$/.exec(
      line,
    );
  return update
    ? { kind: "update", county: update[1]!, error: update[2]! }
    : null;
}
