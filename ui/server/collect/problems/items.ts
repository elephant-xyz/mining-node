// Turns everything known into a short list of what holds work up.
import {
  alike,
  type Live,
  type Pipeline,
  type Problem,
  type PublishGroup,
  type Reason,
} from "../../../shared/contract.ts";
import type { Facts } from "./facts.ts";

/** Fewer failures than this are the normal noise of old websites. */
const MANY = 100;

export type Known = {
  live: Partial<Live>;
  titles: ReadonlyMap<string, string>;
  /** The fleet's last word on every county. */
  verdicts: Readonly<Record<string, string>>;
  facts: ReadonlyMap<string, Facts>;
  /** "<county>.<source>" to the last error of its listing. */
  listing: ReadonlyMap<string, string>;
  /** Counties whose newer scripts were turned down, and why. */
  outdated: ReadonlyMap<string, string>;
  surges: Surge[];
};

type Single = Omit<Problem, "each">;
type Draft = Partial<Problem> &
  Pick<Problem, "id" | "severity" | "stage" | "title"> & { county?: string };

const n = (value: number) => value.toLocaleString("en-US");
/** "Volusia": the state would only be in the way inside a sentence. */
const short = (title: string) => title.replace(/, [A-Z]{2}$/, "");
const bytes = (value: number) => `${Math.round(value / 1e9)} GB`;
export const list = (names: string[]) =>
  names.length > 5
    ? `${names.slice(0, 4).join(", ")} and ${names.length - 4} more`
    : new Intl.ListFormat("en").format(names);

export function problemsOf(known: Known): Problem[] {
  const drafts = [
    // The most important first: finished work that cannot leave comes before
    // records that are still to come.
    ...node(known),
    ...pace(known),
    ...verdicts(known),
    ...publishing(known),
    ...transforms(known),
    ...joins(known),
    ...[...sources(known)].toSorted((a, b) => (b.count ?? 0) - (a.count ?? 0)),
    ...scripts(known),
  ];
  return drafts
    .map(({ county, ...draft }) => ({
      counties: county === undefined ? [] : [county],
      where: null,
      detail: null,
      hint: null,
      since: null,
      retryAt: null,
      count: null,
      each: [],
      ...draft,
    }))
    .toSorted(
      (a, b) => Number(b.severity === "stop") - Number(a.severity === "stop"),
    );
}

function* node({ live }: Known): Generator<Draft> {
  const { node, storage, machine } = live;
  if (node && !node.restateUp)
    yield {
      id: "restate",
      severity: "stop",
      stage: "node",
      title: "Restate does not answer",
      hint: "The node keeps all its work and goes on once Restate runs again.",
    };
  if (node && !node.up)
    yield {
      id: "node",
      severity: "stop",
      stage: "node",
      title: "The mining node is not running",
    };
  const disk = storage?.disk;
  const level =
    node?.diskLevel ??
    // Only the node knows that it has paused.
    (disk && disk.free < (disk.lowAt ?? 0) ? "low" : "normal");
  const detail = disk
    ? `${bytes(disk.free)} of ${bytes(disk.total)} are free`
    : null;
  if (level === "critical")
    yield {
      id: "disk",
      severity: "stop",
      stage: "node",
      title: "Mining is paused because the disk is full",
      detail,
      hint: "Free some space: mining goes on by itself.",
    };
  // A publish that lacks space says the same, and more precisely.
  else if (
    level === "low" &&
    !live.publishing?.groups.some((g) => isStuck(g) && NO_SPACE.test(g.error!))
  )
    yield {
      id: "disk",
      severity: "slow",
      stage: "node",
      title: "Free disk space is low",
      detail,
    };
  if (machine?.memory.pressure === "critical")
    yield {
      id: "memory",
      severity: "slow",
      stage: "node",
      title: "The computer is almost out of memory",
    };
}

/** Downloads and transforms take a while to get going after a start. */
const WARM_UP = 30 * 60_000;
const SWITCHING = "switching to the new configuration";

/** Work that goes on, but far slower than on the last day. */
function* pace({ live, verdicts }: Known): Generator<Draft> {
  const { node, pipeline } = live;
  if (
    !pipeline ||
    !node?.up ||
    // These have a notice of their own.
    node.draining ||
    node.diskLevel === "critical" ||
    pipeline.at - (node.startedAt ?? 0) < WARM_UP
  )
    return;
  const moving = Object.values(verdicts).filter((v) => v === SWITCHING).length;
  for (const { stage, perMinute, usual } of pipeline.slow)
    yield {
      id: `pace:${stage}`,
      severity: "slow",
      stage,
      title: `${stage === "prepare" ? "Prepare" : "Transform"} is slow: ${n(perMinute)} records a minute ${stage === "prepare" ? "from open sources" : "where records wait"}, usually about ${n(Number(usual.toPrecision(2)))}`,
      hint: moving
        ? `${moving === 1 ? "One county is" : `${moving} counties are`} switching to a new configuration and ${moving === 1 ? "waits" : "wait"} meanwhile.`
        : null,
    };
}

/** In the fleet's word for a county, or in what the pipeline says of a source. */
const CHALLENGE = /^challenge$|proof that a person/;
const PASS_CHECK =
  "Pass the check on the site yourself, then raise clearChallenge in the source's pacing by one.";

const VERDICTS: [start: string, title: string, hint: string | null][] = [
  ["challenge", "A site wants proof that a person is there", PASS_CHECK],
  [
    "owner mismatch",
    "This county is registered to another owner",
    "Put back the owner and generation it was first started with.",
  ],
  ["assignment error", "The county's owner record cannot be read", null],
  ["package error", "The county's script package cannot be used", null],
  ["plan error", "The county's plan cannot be made", null],
  ["config error", "The county's settings do not work", null],
];

function* verdicts({ verdicts, titles, live }: Known): Generator<Draft> {
  for (const [county, verdict] of Object.entries(verdicts)) {
    // Told below, with the name of the source.
    if (
      CHALLENGE.test(verdict) &&
      live.pipeline?.counties.some(
        (c) =>
          c.name === county &&
          c.sources.some((s) => s.error && CHALLENGE.test(s.error)),
      )
    )
      continue;
    const found = VERDICTS.find(([start]) => verdict.startsWith(start));
    if (!found) continue;
    const [start, title, hint] = found;
    yield {
      id: `verdict:${county}`,
      severity: "stop",
      stage: "source",
      county,
      title: `${short(titles.get(county) ?? county)}: ${title}`,
      detail: verdict.slice(start.length).replace(/^:\s*/, "") || null,
      hint: verdict.includes("not in consented hosts")
        ? "Add the named host to the county's hosts and apply its settings."
        : hint,
    };
  }
}

/** Whole data groups that stand still, for however few records. */
function* joins({ live }: Known): Generator<Draft> {
  for (const { name, title, running, joins, sources } of live.pipeline
    ?.counties ?? [])
    for (const join of joins)
      if (running && join.stuck)
        yield {
          id: `held:${name}/${join.id}`,
          severity: "slow",
          stage: "prepare",
          county: name,
          where: join.id,
          title: `${short(title)} ${join.stuck}`,
          detail: join.error,
          hint: sources.some(
            (s) => join.sources.includes(s.id) && s.kind === "bulk",
          )
            ? null
            : "The node keeps trying. A record that its site does not have must be taken off the source's list.",
        };
}

/** Errors the node writes down while everything goes as planned. */
const ROUTINE = /^Waiting to retry|Assignment changed/;

function* sources({ live, facts, listing }: Known): Generator<Draft> {
  for (const county of live.pipeline?.counties ?? []) {
    if (!county.running) continue;
    for (const source of county.sources) {
      const about = {
        stage: "source",
        county: county.name,
        where: source.id,
      } as const;
      const id = `${county.name}/${source.id}`;
      const name = `${short(county.title)} ${source.id}`;
      if (source.error && !ROUTINE.test(source.error))
        yield {
          ...about,
          id: `source:${id}`,
          severity: "stop",
          title: `${name} cannot download`,
          detail: source.error,
          hint: CHALLENGE.test(source.error)
            ? PASS_CHECK
            : source.error.startsWith("Source proxy unreachable")
              ? "Start the local proxy again."
              : null,
          retryAt: source.pausedUntil,
        };
      const failing = facts
        .get(county.name)
        ?.downloads.find((d) => d.source === source.id);
      // The node's list of dates to try again also holds the dates whose
      // listing worked and only some downloads failed.
      const dates = (source.dates?.failed ?? 0) - (failing?.runs ?? 0);
      const cap = source.pace.dailyCap;
      if (dates >= MANY)
        yield {
          ...about,
          id: `list:${id}`,
          severity: "slow",
          title: `${name} cannot list the records of ${n(dates)} dates`,
          detail: listing.get(`${county.name}.${source.id}`) ?? null,
          hint:
            cap !== null && cap < MANY
              ? `Its settings allow only ${n(cap)} ${cap === 1 ? "request" : "requests"} a day (dailyCap).`
              : null,
          count: dates,
        };
      if (failing && failing.stubborn >= MANY)
        yield {
          ...about,
          id: `download:${id}`,
          severity: "slow",
          title: `${n(failing.stubborn)} downloads from ${name} keep failing`,
          detail:
            failing.error ??
            "The node cut the error text off before its cause.",
          count: failing.stubborn,
        };
    }
  }
}

function* transforms({ facts, titles, surges }: Known): Generator<Draft> {
  for (const [county, { steps, joins }] of facts) {
    const title = short(titles.get(county) ?? county);
    for (const { group, transform, status, count, error, retryAt } of steps) {
      const about = {
        id: `${status}:${county}/${transform}`,
        stage: "transform",
        county,
        where: group,
        detail: error,
        count,
      } as const;
      if (status === "blocked")
        yield {
          ...about,
          severity: "stop",
          title: `${title} ${group} waits because of ${count === 1 ? "one blocked record" : `${n(count)} blocked records`}`,
        };
      else if (count >= MANY)
        yield {
          ...about,
          severity: "slow",
          title: `${n(count)} records of ${title} ${group} keep failing`,
          retryAt,
        };
    }
    for (const { id, error, retryAt } of joins)
      yield {
        id: `join:${county}/${id}`,
        severity: retryAt === null ? "stop" : "slow",
        stage: "prepare",
        county,
        where: id,
        title: `${title}: joining ${id} failed`,
        detail: error,
        retryAt,
      };
  }
  for (const { county, group, now, before, code, since, count } of surges)
    yield {
      id: `rejects:${county}/${group}`,
      severity: "slow",
      stage: "transform",
      county,
      where: group,
      title: `${short(titles.get(county) ?? county)} ${group} now rejects ${percent(now)} of records, before ${percent(before)}`,
      detail: code && `Mostly ${code}`,
      since,
      count,
    };
}
const percent = (share: number) => `${Math.round(share * 100)}%`;

const NO_SPACE = /insufficient disk space/i;
const CAUSES: {
  test: RegExp;
  title: (names: string) => string;
  stage: "upload" | "publish";
  /** Goes on by itself once the cause is gone. */
  slow?: boolean;
  hint: string;
}[] = [
  {
    test: NO_SPACE,
    title: (names) => `Not enough disk space to build ${names}`,
    stage: "upload",
    slow: true,
    hint: "Free the space it names: the next try starts by itself.",
  },
  {
    test: /allowReplace/,
    title: (names) =>
      `Atlas already has records this node did not publish: ${names}`,
    stage: "publish",
    hint: "If your sources have every record of the group there, name its CID under publish.replaceGroups in the county's settings. To keep its records as well, set publish.allowReplace; a group without record keys loses them either way.",
  },
  {
    test: /replaceGroups names|^Atlas changed: its /,
    title: (names) =>
      `Atlas now has another file than the one you agreed to replace: ${names}`,
    stage: "publish",
    hint: "Check the records of the file there, then put its CID under publish.replaceGroups in the county's settings.",
  },
];

/** Blocked, or failed often enough that one more try is no plan. */
const isStuck = (g: PublishGroup) =>
  !!g.error &&
  (g.phase === "blocked" || (g.phase === "failed" && g.attempt >= 3));

function* publishing({ live }: Known): Generator<Draft> {
  const stuck = (live.publishing?.groups ?? []).filter(isStuck);
  const causes = Map.groupBy(
    stuck,
    (g) =>
      CAUSES.find((c) => c.test.test(g.error!))?.test.source ??
      `${g.phase}:${alike(g.error!)}`,
  );
  const free = live.storage?.disk.free ?? 0;
  for (const [key, all] of causes) {
    const cause = CAUSES.find((c) => c.test.source === key);
    const id = `publish:${cause ? key : all.map((g) => g.id).join()}`;
    const tell = (groups: PublishGroup[]): Single => {
      const names = list(
        groups.map((g) => `${short(g.countyTitle)} ${g.group}`),
      );
      const first = groups[0]!;
      const blocked = groups.some((g) => g.phase === "blocked");
      const oldest = groups.flatMap((g) => g.since ?? []);
      const retries = groups.flatMap((g) => g.retryAt ?? []);
      const needs = groups.map((g) => Number(/need (\d+)/.exec(g.error!)?.[1]));
      return {
        id,
        severity: blocked && !cause?.slow ? "stop" : "slow",
        stage: cause?.stage ?? "publish",
        counties: [...new Set(groups.map((g) => g.county))],
        where: list([...new Set(groups.map((g) => g.group))]),
        title:
          cause?.title(names) ??
          `${names} ${blocked ? "cannot be published" : `failed to publish ${n(first.attempt)} times`}`,
        detail: [...new Set(groups.map((g) => g.error))].slice(0, 5).join("\n"),
        hint:
          cause?.test === NO_SPACE && Math.max(...needs) < free
            ? `${bytes(free)} are free by now, which is enough: the next try starts by itself.`
            : (cause?.hint ?? null),
        since: oldest.length ? Math.min(...oldest) : null,
        retryAt: retries.length ? Math.min(...retries) : null,
        count: groups.length,
      };
    };
    const own = [...Map.groupBy(all, (g) => g.county).values()];
    yield { ...tell(all), each: own.length > 1 ? own.map(tell) : [] };
  }
}

function* scripts({ outdated, titles }: Known): Generator<Draft> {
  const tell = (counties: string[]): Single => {
    const reasons = counties.map((c) => outdated.get(c)!).toSorted();
    return {
      id: "scripts",
      severity: "slow",
      stage: "node",
      counties,
      where: null,
      since: null,
      retryAt: null,
      title: `${list(counties.map((c) => short(titles.get(c) ?? c)))} cannot take newer scripts`,
      detail: reasons.join("\n"),
      hint: reasons.some((r) => r.includes("not in consented hosts"))
        ? "Add the named hosts to the county's hosts and apply its settings."
        : null,
      count: counties.length,
    };
  };
  const all = [...outdated.keys()].toSorted();
  if (all.length)
    yield {
      ...tell(all),
      each: all.length > 1 ? all.map((county) => tell([county])) : [],
    };
}

// ------------------------------------------------- sudden rejections

export type Surge = {
  county: string;
  group: string;
  /** Shares of the finished records, 0 to 1. */
  now: number;
  before: number;
  code: string | null;
  since: number;
  count: number;
};

type Tally = {
  finished: number;
  refused: number;
  codes: ReadonlyMap<string, number>;
};
export type Snapshot = { at: number; tallies: ReadonlyMap<string, Tally> };

export function snapshot(
  pipeline: Pipeline,
  reasons: readonly Reason[],
): Snapshot {
  const tallies = new Map<string, Tally>();
  for (const county of pipeline.counties)
    for (const { name, transform: t } of county.groups) {
      const refused = t.rejected + t.invalid + t.errored;
      const codes = new Map<string, number>();
      for (const r of reasons)
        if (
          r.county === county.name &&
          r.group === name &&
          ["rejected", "invalid", "errored"].includes(r.kind)
        )
          codes.set(r.code, (codes.get(r.code) ?? 0) + r.count);
      tallies.set(`${county.name}/${name}`, {
        finished: t.done + t.skipped + refused,
        refused,
        codes,
      });
    }
  return { at: pipeline.at, tallies };
}

/** Groups that lately refuse far more than they always did. */
export function surgesBetween(then: Snapshot, now: Snapshot): Surge[] {
  const found: Surge[] = [];
  for (const [key, b] of now.tallies) {
    const a = then.tallies.get(key);
    if (!a || a.finished < 1000) continue;
    const count = b.refused - a.refused;
    const finished = b.finished - a.finished;
    // A new configuration version tries refused records again: they leave the
    // count and come back, which says nothing about new ones.
    if (count < MANY || finished < count) continue;
    const before = a.refused / a.finished;
    const share = count / finished;
    if (share < Math.max(0.25, before * 2)) continue;
    let code: string | null = null;
    let most = 0;
    for (const [name, total] of b.codes) {
      const grown = total - (a.codes.get(name) ?? 0);
      if (grown > most) [code, most] = [name, grown];
    }
    const at = key.indexOf("/");
    found.push({
      county: key.slice(0, at),
      group: key.slice(at + 1),
      now: share,
      before,
      code,
      since: then.at,
      count,
    });
  }
  return found;
}
