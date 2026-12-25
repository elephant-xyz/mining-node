// The few settings a form may change. Each is written into the YAML in place,
// so comments, order and formatting stay as the operator left them.
import { availableParallelism } from "node:os";
import { isDeepStrictEqual } from "node:util";
import { isMap, isScalar, parse, parseDocument } from "yaml";
import type { Knob } from "../shared/contract.ts";
import type { CountySettings, SharedSettings } from "./fleet.ts";

/** As the node reads it. */
export const readYaml = (text: string): unknown =>
  parse(text, { maxAliasCount: 0, logLevel: "error" });

const mac = process.platform === "darwin";
const LIMITS: Record<string, [min: number, max: number]> = {
  concurrency: [1, Number.MAX_SAFE_INTEGER],
  minGapMs: [0, Number.MAX_SAFE_INTEGER],
  dailyCap: [1, Number.MAX_SAFE_INTEGER],
  batchSize: [1, 100],
  retryMs: [1000, 86_400_000],
};
/** Limits of the whole node, where "unlimited" stands for false. */
const NODE_LIMITS: Record<string, number | null> = {
  publishConcurrency: 6,
  transformConcurrency: mac ? availableParallelism() : null,
  ocrTransformConcurrency: mac ? 4 : null,
};

export const sharedKnobs = (settings: Partial<SharedSettings>): Knob[] =>
  Object.entries(NODE_LIMITS).map(([key, fallback]) => {
    const value = settings[key as "publishConcurrency"];
    return {
      path: [key],
      value: value === false ? "unlimited" : (value ?? null),
      fallback: fallback ?? "unlimited",
    };
  });

type Raw = Partial<CountySettings> & {
  login?: unknown;
  interactiveBrowser?: boolean;
};

/** `planned` adds sources the file does not mention because it has nothing to say about them. */
export function countyKnobs(county: Raw, planned: string[] = []): Knob[] {
  const knobs: Knob[] = [];
  const add = (
    path: string[],
    value: number | string | undefined,
    fallback: number | string | null,
  ) => knobs.push({ path, value: value ?? null, fallback });
  if (county.dataGroups)
    for (const id of new Set([
      ...Object.keys(county.sources ?? {}),
      ...planned,
    ])) {
      const source: NonNullable<CountySettings["sources"]>[string] =
        county.sources?.[id] ?? {};
      const { login, interactiveBrowser }: Raw = { ...county, ...source };
      const pacing = (
        key: "concurrency" | "minGapMs" | "dailyCap",
        or: number | null,
      ) =>
        add(
          ["sources", id, "pacing", key],
          source.pacing?.[key],
          county.pacing?.[key] ?? or,
        );
      pacing("concurrency", login || interactiveBrowser ? 1 : 2);
      pacing("minGapMs", 1000);
      pacing("dailyCap", null);
      add(["sources", id, "batchSize"], source.batchSize, 300);
    }
  add(["retryMs"], county.retryMs, 60_000);
  const { publish } = county;
  if (publish && !(publish.schedule && "weekday" in publish.schedule)) {
    add(
      ["publish", "schedule", "cron"],
      publish.schedule?.cron,
      county.dataGroups ? "0 * * * *" : null,
    );
    knobs.at(-1)!.timeZone = publish.schedule?.timeZone ?? "UTC";
  }
  return knobs;
}

/** What is wrong with a new value, or null. The node checks it once more. */
export function wrongValue({ path, value }: Omit<Knob, "fallback">) {
  const key = path.at(-1)!;
  if (key === "cron")
    return typeof value === "string" && /^[\d*,/-]+( [\d*,/-]+){4}$/.test(value)
      ? null
      : "The publish schedule needs five cron fields of numbers, such as 0 */6 * * *.";
  if (value === null) return null;
  if (key in NODE_LIMITS && value === "unlimited") return null;
  const [min, max] = LIMITS[key] ?? [1, Number.MAX_SAFE_INTEGER];
  return Number.isInteger(value) && Number(value) >= min && Number(value) <= max
    ? null
    : `${key} must be a whole number ${max === Number.MAX_SAFE_INTEGER ? `from ${min}` : `between ${min} and ${max}`}.`;
}

/**
 * The other sources on the same site. The node refuses different pacing for
 * them, except how many downloads run at once.
 */
export function sameSite(
  { county, id }: { county: string; id: string },
  counties: Record<string, Raw>,
) {
  const siteOf = (name: string, source: string) =>
    counties[name]?.sources?.[source]?.site ??
    `${counties[name]?.site ?? name}~${source}`;
  const site = siteOf(county, id);
  return Object.entries(counties).flatMap(([name, { sources = {} }]) =>
    Object.keys(sources)
      .filter(
        (source) =>
          siteOf(name, source) === site && !(name === county && source === id),
      )
      .map((source) => ({ county: name, id: source })),
  );
}

type Edit = { path: string[]; value: number | string | null };

export function edit(text: string, edits: Edit[]): string {
  const doc = parseDocument(text);
  const places: { from: number; to: number; text: string }[] = [];
  for (const { path, value: given } of edits) {
    const value = given === "unlimited" ? false : given;
    const node = doc.getIn(path, true);
    if (value === null) {
      doc.deleteIn(path);
      const parent = path.slice(0, -1);
      const left = doc.getIn(parent);
      if (parent.at(-1) === "pacing" && isMap(left) && !left.items.length)
        doc.deleteIn(parent);
    } else {
      if (isScalar(node) && node.range)
        places.push({
          from: node.range[0],
          to: node.range[1],
          text: JSON.stringify(value),
        });
      // A schedule needs its time zone, and the node's own is UTC.
      if (path.at(-1) === "cron" && !doc.hasIn(path.slice(0, -1)))
        doc.setIn([...path.slice(0, -1), "timeZone"], "UTC");
      doc.setIn(path, value);
    }
  }
  if (places.length === edits.length) {
    let spliced = text;
    for (const place of places.toSorted((a, b) => b.from - a.from))
      spliced =
        spliced.slice(0, place.from) + place.text + spliced.slice(place.to);
    try {
      if (isDeepStrictEqual(readYaml(spliced), doc.toJS())) return spliced;
    } catch {
      // Such as "key:" without a value: written out below instead.
    }
  }
  // Keys appear or go away: written in the style the file has already.
  // ponytail: one style for all brackets; "{ a: 1 }" beside "[a]" gets "[ a ]".
  return doc.toString({
    lineWidth: 0,
    indentSeq: !/^( *)[^\s#-].*:\n\1- /m.test(text),
    flowCollectionPadding: !(/\{/.test(text) ? /\{[^\s}]/ : /\[[^\s\]]/).test(
      text,
    ),
  });
}
