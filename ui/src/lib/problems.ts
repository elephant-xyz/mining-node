// Everything that is wrong as one list, sorted by what happens next.
import type {
  County,
  FailureKind,
  FailureStep,
  Millis,
  Live,
  Reason,
} from "../../shared/contract.ts";
import { NO_CAUSE, REST, short } from "../../shared/contract.ts";
import { count, readable } from "./format.ts";
import {
  causes,
  reasonName,
  sameAs,
  stepOf,
  stepOfProblem,
} from "./reasons.ts";

export type State = "stopped" | "slowed" | "rejected";
export const STATES: Record<State, { name: string; note: string }> = {
  stopped: { name: "Stopped", note: "No work is done here" },
  slowed: { name: "Slowed Down", note: "The node goes on and keeps trying" },
  rejected: {
    name: "Rejected Records",
    note: "Left out of what is published",
  },
};

export type Row = {
  key: string;
  state: State;
  /** Null when it is about the node itself. */
  step: FailureStep | null;
  title: string;
  /** Why, in the fewest words that are known. */
  why: string | null;
  /** What the operator can do. */
  hint: string | null;
  /** The whole error, where no record has it. */
  detail: string | null;
  since: Millis | null;
  retryAt: Millis | null;
  /** Of records that were rejected. */
  count: number | null;
  counties: string[];
  /** Sources, joins and data groups. */
  parts: string[];
  /** What leads to the records behind it. */
  reasons: Reason[];
};

const REJECTED: FailureKind[] = ["rejected", "invalid", "errored", "skipped"];
/** Fewer requests a day than this never catch up with failed dates. */
const FEW = 100;

const some = (n: number, one: string) =>
  `${count(n)} ${one}${n === 1 ? "" : "s"}`;
const uniq = <T>(values: T[]) => [...new Set(values)];

function sentence(kind: FailureKind, place: string, n: number) {
  switch (kind) {
    case "list":
      return `${place} cannot list ${some(n, "date")}`;
    case "download":
      return `${place} cannot download ${some(n, "record")}`;
    case "unavailable":
      return `${place} gave up on ${some(n, "record")}`;
    case "join":
      return `${place} cannot be joined`;
    case "publish":
      return `${place} cannot be published`;
    default:
      return `${place} cannot transform ${some(n, "record")}`;
  }
}

/** The most frequent cause that says something. */
const main = (reasons: Reason[]) =>
  reasonName(
    (reasons.find((r) => r.code !== NO_CAUSE && r.code !== REST) ?? reasons[0]!)
      .code,
  );

/** All problems, or those of one county, the most important first. */
export function problemRows(
  { items, reasons }: Pick<Live["problems"], "items" | "reasons">,
  counties: County[],
  only = "",
  /** One source, join or data group. */
  part = "",
): Row[] {
  const names = new Map(counties.map((c) => [c.name, short(c.title)]));
  const name = (county: string) => names.get(county) ?? county;
  const here = reasons.filter(
    (r) => (!only || r.county === only) && (!part || r.group === part),
  );
  const place = (r: Pick<Reason, "kind" | "county" | "group">) =>
    JSON.stringify([r.kind, r.county, r.group]);
  const places = Map.groupBy(here, place);

  const told = items
    // Of a problem that several counties share, only what is about this one.
    .flatMap((p) => (only && p.each.length ? p.each : [p]))
    .filter((p) => !only || p.counties.includes(only))
    .map((p): Row => {
      const own = p.about.flatMap((a) => places.get(place(a)) ?? []);
      for (const a of p.about) places.delete(place(a));
      const stopped = p.severity === "stop";
      const said =
        // A source that stopped has its own error beside those of its records.
        own.length === 1 && p.stage !== "source"
          ? main(own)
          : p.detail && !p.detail.includes("\n")
            ? readable(p.detail)
            : null;
      return {
        key: `${p.id} ${only}`,
        state: stopped
          ? "stopped"
          : // More records than usual come out as rejected, no work is slower.
            p.id.startsWith("rejects:")
            ? "rejected"
            : "slowed",
        step: stepOfProblem(p),
        title: p.title,
        why: stopped ? (p.hint ?? said) : (said ?? p.hint),
        hint: p.hint,
        detail: p.detail,
        since: p.since,
        retryAt: p.retryAt,
        count: null,
        counties: p.counties,
        parts: p.about.length
          ? uniq(p.about.map((a) => a.group))
          : p.where
            ? [p.where]
            : [],
        reasons: own,
      };
    });

  const row = {
    detail: null,
    since: null,
    retryAt: null,
    hint: null,
    count: null,
  };
  const failing = [...places.values()]
    .filter(([r]) => !REJECTED.includes(r!.kind))
    .map((own) => {
      const { kind, county, group } = own[0]!;
      const cap = counties
        .find((c) => c.name === county)
        ?.sources.find((s) => s.id === group)?.pace.dailyCap;
      const hint =
        kind === "list" && cap != null && cap < FEW
          ? `Its settings allow only ${some(cap, "request")} a day (dailyCap).`
          : null;
      const n = own.reduce((sum, r) => sum + r.count, 0);
      const sorted = own.toSorted((a, b) => b.count - a.count);
      return {
        n,
        row: {
          ...row,
          key: place(own[0]!),
          // Nothing waits for these any more.
          state: (kind === "unavailable" ? "rejected" : "slowed") as State,
          step: stepOf(kind),
          title: sentence(kind, `${name(county)} ${group}`, n),
          why: hint ?? main(sorted),
          hint,
          counties: [county],
          parts: [group],
          reasons: sorted,
        },
      };
    })
    .toSorted((a, b) => b.n - a.n);

  const rejected = causes(here.filter((r) => REJECTED.includes(r.kind))).map(
    (c): Row => {
      const groups = uniq(c.places.map((r) => r.group));
      const at = uniq(c.places.map((r) => r.county));
      const where = only
        ? groups.join(", ")
        : at.length === 1
          ? `${name(at[0]!)} ${groups.join(", ")}`
          : `${some(uniq(c.places.map((r) => `${r.county} ${r.group}`)).length, "data group")} in ${at.length} counties`;
      return {
        ...row,
        key: c.key,
        state: "rejected",
        step: "transform",
        title: reasonName(c.code),
        why: c.kind === "skipped" ? `Nothing to publish: ${where}` : where,
        count: c.count,
        counties: at,
        parts: groups,
        reasons: c.places,
      };
    },
  );
  return [...told, ...failing.map((f) => f.row), ...rejected]
    .filter((r) => !part || r.parts.includes(part))
    .toSorted((a, b) => ORDER.indexOf(a.state) - ORDER.indexOf(b.state));
}
const ORDER = Object.keys(STATES);

/** Everything a search looks at, but not the records. */
export const matches = (
  r: Row,
  text: string,
  titles: ReadonlyMap<string, string>,
) =>
  [
    r.title,
    r.why,
    r.hint,
    r.detail,
    ...r.parts,
    ...r.counties.map((c) => titles.get(c)),
    ...r.reasons.flatMap((x) => [x.code, reasonName(x.code)]),
  ]
    .join("\n")
    .toLowerCase()
    .includes(text.toLowerCase());

/** One of several causes at one place, or one of several places of a cause. */
export const partOfRow = (r: Reason) =>
  `${r.county} ${r.group} ${r.transform} ${sameAs(r)}`;
