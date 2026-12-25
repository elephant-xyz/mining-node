import {
  alike,
  FAILURES,
  NO_CAUSE,
  type FailureKind,
  type FailureStep,
  type Problem,
  type Reason,
} from "../../shared/contract.ts";
import { readable } from "./format.ts";

const NAMES: Record<string, string> = {
  VALIDATION_FAILED: "Failed validation",
  RETRY_EXHAUSTED: "Gave up after errors",
  [NO_CAUSE]: "Cause unknown until the next try",
};
/** "INVALID_SITUS_ADDRESS" reads as "Invalid situs address". */
export function reasonName(code: string) {
  if (NAMES[code]) return NAMES[code];
  // An error text is best as it is.
  if (!/^[A-Z][A-Z0-9_]*$/.test(code))
    return readable(code).replace(/^Error: /, "");
  const words = code.toLowerCase().replaceAll("_", " ");
  return words.charAt(0).toUpperCase() + words.slice(1);
}

/** The steps in the order a record takes them. */
export const STEPS: Record<FailureStep, string> = {
  download: "Download",
  join: "Join",
  transform: "Transform",
  publish: "Publish",
};
export const stepOf = (kind: FailureKind): FailureStep => FAILURES[kind];
/** Where a problem of the whole list belongs, or null: to the node itself. */
export const stepOfProblem = ({ stage }: Pick<Problem, "stage">) =>
  (
    {
      source: "download",
      prepare: "join",
      transform: "transform",
      upload: "publish",
      publish: "publish",
      node: null,
    } as const
  )[stage];

/** The address of the list of problems with only these in it. */
export function problemsAt(only: {
  county: string;
  step?: FailureStep;
  /** A source, a join or a data group. */
  part?: string;
}) {
  return `/problems?${new URLSearchParams(only as Record<string, string>)}`;
}

export type Cause = {
  key: string;
  code: string;
  kind: Reason["kind"];
  count: number;
  /** The same cause split by county, group and transform, biggest first. */
  places: Reason[];
};
/** An error text is the same with another number in it, a script's code is not. */
export const sameAs = ({ kind, code }: Pick<Reason, "kind" | "code">) =>
  `${kind} ${["rejected", "invalid", "errored", "skipped"].includes(kind) ? code : alike(code)}`;
export function causes(reasons: Reason[]): Cause[] {
  return [...Map.groupBy(reasons, sameAs).entries()]
    .map(([key, places]) => ({
      key,
      code: places[0]!.code,
      kind: places[0]!.kind,
      count: places.reduce((sum, r) => sum + r.count, 0),
      places: places.toSorted((a, b) => b.count - a.count),
    }))
    .toSorted((a, b) => b.count - a.count);
}
